use super::delete_timing::{Barrier as DeleteBarrier, Queued, Worker};
use super::*;
use crate::disk::{
    DELETE_RECOVERY_PROTOCOL_VERSION, DeleteRecoveryAction, DeleteRecoveryCursor, DeleteRecoveryDigest, DeleteRecoveryInspection,
    DeleteRecoveryJournal, DeleteRecoveryPage, DeleteRecoveryState, DeleteTransactionId, has_object_lock_metadata,
    is_unprotected_null_object,
};
use sha2::{Digest, Sha256};

pub(super) struct RecoveryOperationScope {
    pub(super) budget: Arc<crate::object_api::DeleteRecoveryWorkBudget>,
    may_publish_receipt: bool,
    receipt_published: std::sync::atomic::AtomicBool,
}

tokio::task_local! {
    static RECOVERY_OPERATION: Arc<RecoveryOperationScope>;
}

pub(super) fn recovery_operation_scope() -> Option<Arc<RecoveryOperationScope>> {
    RECOVERY_OPERATION.try_with(Arc::clone).ok()
}

impl RecoveryOperationScope {
    pub(super) fn receipt_published(&self) {
        if self.may_publish_receipt {
            self.receipt_published.store(true, std::sync::atomic::Ordering::Release);
        }
    }
}

pub(super) const PREPARED: &str = "delete-prepared";
pub(super) const TARGET: &str = "delete-target";
pub(super) const FINISHED: &str = "delete-commit-finished";
const MAX_METADATA: u64 = 64 * 1024 * 1024;
#[cfg(any(target_os = "linux", target_os = "macos"))]
type DiscoveryEntries = rustix::fs::Dir;
#[cfg(not(any(target_os = "linux", target_os = "macos")))]
type DiscoveryEntries = std::fs::ReadDir;

#[cfg(any(test, not(any(target_os = "linux", target_os = "macos"))))]
fn open_discovery_entries(path: &Path) -> std::io::Result<DiscoveryEntries> {
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    return rustix::fs::Dir::new(open_dir_fd(path)?).map_err(std::io::Error::from);
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    std::fs::read_dir(path)
}

#[cfg(target_os = "macos")]
fn open_macos_dir_component(parent: &impl std::os::fd::AsFd, name: &std::ffi::OsStr) -> std::io::Result<std::fs::File> {
    use rustix::fs::{AtFlags, FileType, Mode, OFlags, openat, statat};
    use rustix::io::Errno;
    let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    match openat(parent, name, flags, Mode::empty()) {
        Ok(fd) => Ok(fd.into()),
        Err(Errno::LOOP) => Err(std::io::Error::from(DiskError::InvalidPath)),
        // On macOS/XNU, O_DIRECTORY | O_NOFOLLOW on a symlink returns ENOTDIR
        // rather than ELOOP. Disambiguate symlinks so discovery rejects them as InvalidPath.
        Err(Errno::NOTDIR) => match statat(parent, name, AtFlags::SYMLINK_NOFOLLOW) {
            Ok(stat) if FileType::from_raw_mode(stat.st_mode) == FileType::Symlink => {
                Err(std::io::Error::from(DiskError::InvalidPath))
            }
            Err(Errno::NOENT) => Err(std::io::Error::from(Errno::NOENT)),
            _ => Err(std::io::Error::from(Errno::NOTDIR)),
        },
        Err(err) => Err(err.into()),
    }
}

#[cfg(target_os = "macos")]
fn open_macos_relative_dir(mount: &std::fs::File, relative: &Path) -> std::io::Result<std::fs::File> {
    use std::path::Component;
    let mut current: Option<std::fs::File> = None;
    for component in relative.components() {
        match component {
            Component::Normal(name) => {
                let parent = current.as_ref().unwrap_or(mount);
                current = Some(open_macos_dir_component(parent, name)?);
            }
            Component::CurDir => {}
            _ => return Err(std::io::Error::new(ErrorKind::InvalidInput, "invalid relative disk path")),
        }
    }
    match current {
        Some(dir) => Ok(dir),
        None => open_macos_dir_component(mount, std::ffi::OsStr::new(".")),
    }
}

#[derive(Default)]
enum DiscoveryScope {
    #[default]
    Bucket,
    Exact(Box<str>),
    Prefix(Box<str>),
}

impl DiscoveryScope {
    fn for_prefix(prefix: &str) -> Self {
        if prefix.is_empty() {
            Self::Bucket
        } else {
            Self::Prefix(prefix.into())
        }
    }

    fn object(&self) -> Option<&str> {
        match self {
            Self::Exact(object) => Some(object),
            _ => None,
        }
    }

    fn prefix(&self) -> &str {
        match self {
            Self::Prefix(prefix) => prefix,
            _ => "",
        }
    }
}

pub(crate) struct DiscoverySession {
    disk_root: PathBuf,
    #[cfg(target_os = "linux")]
    mount_identity: Option<ReplacementMountIdentity>,
    volume: String,
    scope: DiscoveryScope,
    root: PathBuf,
    _mount: std::fs::File,
    frames: Vec<(String, DiscoveryEntries)>,
    touched: Instant,
    unread_page: Option<(Vec<DeleteTransactionId>, bool)>,
    #[cfg(test)]
    metadata_stats: Arc<std::sync::atomic::AtomicUsize>,
}

/// Names an object-scoped scan skips without a stat (plain children of the
/// key's directory, and entries of a UUID child that cannot be delete evidence)
/// cost one budget entry per this many names: enough to bound a hostile prefix
/// without making a real folder prefix undeletable.
const PLAIN_CHILDREN_PER_BUDGET_ENTRY: u32 = 64;

/// Entries one step of the resumable (background) discovery may visit. The
/// foreground bounded protocol has its own, larger per-call allowance.
const DISCOVERY_STEP_ENTRIES: u32 = 4096;
const BACKGROUND_DISCOVERY_SLICE: Duration = Duration::from_millis(50);

/// Wall-clock allowance of one bounded discovery call: a third of the drive
/// timeout that wraps the call (including its wait for a lane worker), capped at
/// ten seconds, so an incomplete walk returns before the call can time out.
fn bounded_discovery_time_limit() -> std::time::Duration {
    (crate::disk::disk_store::get_max_timeout_duration() / 3).min(std::time::Duration::from_secs(10))
}

/// Whether an entry inside a UUID child of an object-scoped root can name one
/// of the key's delete transactions: a journal file of a rollback directory or
/// a data-directory marker. Every other name is inert to discovery.
fn may_be_delete_evidence(name: &str) -> bool {
    [PREPARED, STORAGE_FORMAT_FILE_BACKUP, DELETE_QUORUM_COMMITTED_FILE].contains(&name)
        || [
            DELETE_DATA_DIR_MARKER_PREFIX,
            RESERVED_DELETE_DATA_DIR_MARKER_PREFIX,
            RECOVERY_DELETE_DATA_DIR_MARKER_PREFIX,
        ]
        .iter()
        .any(|prefix| delete_transaction_marker_id(name, prefix).is_some())
}

/// A child can contain a matching key if it is an ancestor of the prefix
/// or its path already matches the prefix.
fn discovery_child_matches_prefix(parent: &str, name: &str, prefix: &str) -> bool {
    if parent.starts_with(prefix) {
        return true;
    }
    let remaining = if parent.is_empty() {
        Some(prefix)
    } else {
        prefix.strip_prefix(parent).and_then(|suffix| suffix.strip_prefix('/'))
    };
    remaining.is_some_and(|remaining| {
        name.starts_with(remaining) || remaining.strip_prefix(name).is_some_and(|suffix| suffix.starts_with('/'))
    })
}

impl DiscoverySession {
    /// Consume one bounded step, returning ownership only when traversal remains.
    fn advance(self, limit: u32) -> std::io::Result<(Vec<DeleteTransactionId>, Option<Self>)> {
        self.advance_bounded(limit, DISCOVERY_STEP_ENTRIES, &|| false)
            .map(|(transactions, next, _)| (transactions, next))
    }

    /// Walk until `limit` transactions, `max_entries` charged entries, the end
    /// of the scope, or `should_stop` (checked before every entry); any early
    /// stop returns the remaining traversal as continuation state.
    fn advance_bounded(
        self,
        limit: u32,
        max_entries: u32,
        should_stop: &dyn Fn() -> bool,
    ) -> std::io::Result<(Vec<DeleteTransactionId>, Option<Self>, u32)> {
        let (transactions, session, complete, visited) = self.advance_step(limit, max_entries, should_stop)?;
        Ok((transactions, (!complete).then_some(session), visited))
    }

    fn advance_step(
        mut self,
        limit: u32,
        max_entries: u32,
        should_stop: &dyn Fn() -> bool,
    ) -> std::io::Result<(Vec<DeleteTransactionId>, Self, bool, u32)> {
        if should_stop() {
            return Ok((Vec::new(), self, false, 0));
        }
        if self.frames.is_empty() {
            #[cfg(any(target_os = "linux", target_os = "macos"))]
            let entries = {
                let mut relative = PathBuf::from(&self.volume);
                if let Some(object) = self.scope.object() {
                    relative.push(object);
                }
                #[cfg(target_os = "linux")]
                let dir = {
                    use rustix::fs::{Mode, OFlags};
                    os::open_linux_relative(&self._mount, &relative, OFlags::RDONLY | OFlags::DIRECTORY, Mode::empty())
                };
                #[cfg(target_os = "macos")]
                let dir = open_macos_relative_dir(&self._mount, &relative);
                dir.and_then(|fd| rustix::fs::Dir::new(fd).map_err(std::io::Error::from))
            };
            #[cfg(not(any(target_os = "linux", target_os = "macos")))]
            let entries = open_discovery_entries(&self.root);
            match entries {
                Ok(entries) => self.frames.push((String::new(), entries)),
                Err(err) if err.kind() == ErrorKind::NotFound => {
                    return Ok((Vec::new(), self, true, 0));
                }
                Err(err) => return Err(err),
            }
        }
        let limit = usize::try_from(limit).map_err(|_| std::io::Error::from(ErrorKind::InvalidInput))?;
        let mut transactions = BTreeSet::new();
        let mut seen_candidates = HashSet::new();
        let mut visited = 0u32;
        let mut skipped_by_name = 0u32;
        let prefix = self.scope.prefix();
        // A prefix ending in slash also selects the directory object stored
        // beside that directory. Keep its exact encoded subtree for evidence.
        let marker_prefix = prefix
            .strip_suffix('/')
            .filter(|base| !base.is_empty() && !base.ends_with('/'))
            .map(|base| format!("{base}{}/", rustfs_utils::path::GLOBAL_DIR_SUFFIX));
        while !self.frames.is_empty() && transactions.len() < limit && visited < max_entries && !should_stop() {
            // A valid 1024-byte key can exceed 256 one-byte components.
            let can_descend = self.frames.len() < 1024;
            let (parent, entries) = self
                .frames
                .last_mut()
                .ok_or_else(|| std::io::Error::from(ErrorKind::InvalidData))?;
            let entry = match entries.next() {
                Some(entry) => entry?,
                None => {
                    self.frames.pop();
                    continue;
                }
            };
            let name = entry.file_name();
            #[cfg(any(target_os = "linux", target_os = "macos"))]
            if matches!(name.to_bytes(), b"." | b"..") {
                continue;
            }
            #[cfg(any(target_os = "linux", target_os = "macos"))]
            let name = name.to_str().ok();
            #[cfg(not(any(target_os = "linux", target_os = "macos")))]
            let name = name.to_str();
            let name = name.ok_or_else(|| std::io::Error::from(ErrorKind::InvalidData))?;
            if !safe_path(name, false) || name.contains('/') {
                return Err(std::io::Error::from(ErrorKind::InvalidData));
            }
            // An object-scoped scan only ever descends into transaction (UUID)
            // directories at the root, and inside them only journal files and
            // data-directory markers can be evidence. Every other name (plain
            // child keys of a prefix directory, and the `xl.meta`, data
            // directories or children of a UUID-named child key) is skipped by
            // name without a stat and charged at one entry per readdir batch, so
            // the work stays bounded while deleting a missing key that names a
            // folder prefix with many children, UUID-named or not, can complete.
            if self.scope.object().is_some()
                && if parent.is_empty() {
                    !canonical_uuid(name).is_some_and(|id| !id.is_nil())
                } else {
                    !may_be_delete_evidence(name)
                }
            {
                skipped_by_name += 1;
                if skipped_by_name.is_multiple_of(PLAIN_CHILDREN_PER_BUDGET_ENTRY) {
                    visited += 1;
                }
                continue;
            }
            visited += 1;
            // A logical key binds to its physical directory (allowing a trailing
            // slash). Keep only ancestors and descendants of matching paths.
            // Windows normalizes backslashes, so retain the full walk there.
            if !cfg!(windows)
                && !discovery_child_matches_prefix(parent, name, prefix)
                && !marker_prefix
                    .as_deref()
                    .is_some_and(|marker| discovery_child_matches_prefix(parent, name, marker))
            {
                continue;
            }
            #[cfg(any(target_os = "linux", target_os = "macos"))]
            let is_dir = {
                use rustix::fs::{AtFlags, FileType, statat};

                let kind = entry.file_type();
                #[cfg(test)]
                let kind = if FORCE_RAW_DIR_DT_UNKNOWN.with(std::cell::Cell::get) {
                    FileType::Unknown
                } else {
                    kind
                };
                let kind = if kind == FileType::Unknown {
                    #[cfg(test)]
                    self.metadata_stats.fetch_add(1, Ordering::Relaxed);
                    match statat(entries.fd()?, entry.file_name(), AtFlags::SYMLINK_NOFOLLOW) {
                        Ok(stat) => FileType::from_raw_mode(stat.st_mode),
                        Err(rustix::io::Errno::NOENT) => continue,
                        Err(err) => return Err(err.into()),
                    }
                } else {
                    kind
                };
                match kind {
                    FileType::Directory => true,
                    FileType::RegularFile => false,
                    FileType::Symlink => return Err(std::io::Error::from(DiskError::InvalidPath)),
                    _ => return Err(std::io::Error::from(ErrorKind::InvalidData)),
                }
            };
            #[cfg(not(any(target_os = "linux", target_os = "macos")))]
            let is_dir = {
                if self.scope.object().is_none() && !may_be_delete_evidence(name) {
                    let kind = match entry.file_type() {
                        Ok(kind) => kind,
                        Err(err) if err.kind() == ErrorKind::NotFound => continue,
                        Err(err) => return Err(err),
                    };
                    if kind.is_file() {
                        continue;
                    }
                    if kind.is_symlink() {
                        return Err(std::io::Error::from(DiskError::InvalidPath));
                    }
                    if !kind.is_dir() {
                        return Err(std::io::Error::from(ErrorKind::InvalidData));
                    }
                }

                let path = self.root.join(parent.as_str()).join(name);
                #[cfg(test)]
                self.metadata_stats.fetch_add(1, Ordering::Relaxed);
                reject_local_disk_symlink_components(&self.root, &path).map_err(std::io::Error::from)?;
                match std::fs::symlink_metadata(path) {
                    Ok(metadata) if metadata.is_dir() => true,
                    Ok(metadata) if metadata.is_file() => false,
                    Ok(_) => return Err(std::io::Error::from(ErrorKind::InvalidData)),
                    Err(err) if err.kind() == ErrorKind::NotFound => continue,
                    Err(err) => return Err(err),
                }
            };

            if is_dir {
                if self.scope.object().is_some() && (!parent.is_empty() || !canonical_uuid(name).is_some_and(|id| !id.is_nil())) {
                    continue;
                }
                if !can_descend {
                    return Err(std::io::Error::from(ErrorKind::InvalidData));
                }
                let relative = if parent.is_empty() {
                    name.to_owned()
                } else {
                    format!("{parent}/{name}")
                };
                #[cfg(any(target_os = "linux", target_os = "macos"))]
                let child = {
                    use rustix::fs::{Mode, OFlags, openat};
                    match openat(
                        entries.fd()?,
                        entry.file_name(),
                        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                        Mode::empty(),
                    ) {
                        Ok(fd) => rustix::fs::Dir::new(fd).map_err(std::io::Error::from),
                        Err(rustix::io::Errno::NOTDIR | rustix::io::Errno::LOOP) => {
                            return Err(std::io::Error::from(DiskError::InvalidPath));
                        }
                        Err(err) => Err(err.into()),
                    }
                };
                #[cfg(not(any(target_os = "linux", target_os = "macos")))]
                let child = open_discovery_entries(&self.root.join(&relative));
                match child {
                    Ok(entries) => self.frames.push((relative, entries)),
                    Err(err) if err.kind() == ErrorKind::NotFound => continue,
                    Err(err) => return Err(err),
                }
                continue;
            }

            if !may_be_delete_evidence(name) {
                // Ordinary data and metadata files cannot contribute a recovery hint.
                continue;
            }
            #[cfg(target_os = "linux")]
            {
                // Keep canonical, live-path validation for the sparse proof candidates.
                let path = self.root.join(parent.as_str()).join(name);
                #[cfg(test)]
                self.metadata_stats.fetch_add(1, Ordering::Relaxed);
                reject_local_disk_symlink_components(&self.root, &path).map_err(std::io::Error::from)?;
                match std::fs::symlink_metadata(path) {
                    Ok(metadata) if metadata.is_file() => {}
                    Ok(_) => return Err(std::io::Error::from(ErrorKind::InvalidData)),
                    Err(err) if err.kind() == ErrorKind::NotFound => continue,
                    Err(err) => return Err(err),
                }
            }
            #[cfg(target_os = "macos")]
            {
                use rustix::fs::{AtFlags, FileType, statat};
                use rustix::io::Errno;

                // Keep canonical, live-path validation for the sparse proof candidates
                // without full-path syscalls that would hit ENAMETOOLONG on >PATH_MAX
                // rollback directories.
                let mut parent_rel = PathBuf::from(&self.volume);
                if let Some(object) = self.scope.object() {
                    parent_rel.push(object);
                }
                if !parent.is_empty() {
                    parent_rel.push(parent.as_str());
                }
                #[cfg(test)]
                self.metadata_stats.fetch_add(1, Ordering::Relaxed);
                let parent_fd = match open_macos_relative_dir(&self._mount, &parent_rel) {
                    Ok(fd) => fd,
                    Err(err) if err.kind() == ErrorKind::NotFound => continue,
                    Err(err) => return Err(err),
                };
                match statat(&parent_fd, name, AtFlags::SYMLINK_NOFOLLOW) {
                    Ok(stat) => match FileType::from_raw_mode(stat.st_mode) {
                        FileType::RegularFile => {}
                        FileType::Symlink => return Err(std::io::Error::from(DiskError::InvalidPath)),
                        _ => return Err(std::io::Error::from(ErrorKind::InvalidData)),
                    },
                    Err(Errno::NOENT) => continue,
                    Err(err) => return Err(err.into()),
                }
            }
            let bound = match self.scope.object() {
                Some(object) if !parent.is_empty() && !parent.contains('/') => Some((object, parent.as_str())),
                Some(_) => None,
                None => parent.rsplit_once('/'),
            };
            if let Some((object, id)) = bound {
                let transaction = if [PREPARED, STORAGE_FORMAT_FILE_BACKUP, DELETE_QUORUM_COMMITTED_FILE].contains(&name) {
                    canonical_uuid(id).filter(|id| !id.is_nil())
                } else {
                    [
                        DELETE_DATA_DIR_MARKER_PREFIX,
                        RESERVED_DELETE_DATA_DIR_MARKER_PREFIX,
                        RECOVERY_DELETE_DATA_DIR_MARKER_PREFIX,
                    ]
                    .iter()
                    .find_map(|prefix| delete_transaction_marker_id(name, prefix))
                };
                if let Some(transaction) = transaction {
                    if !seen_candidates.insert((object.to_owned(), transaction)) {
                        continue;
                    }
                    let physical = match self.scope.object() {
                        Some(_) => self.root.clone(),
                        None => self.root.join(object),
                    };
                    #[cfg(target_os = "macos")]
                    {
                        let mut physical_rel = PathBuf::from(&self.volume);
                        physical_rel.push(object);
                        let physical_fd = match open_macos_relative_dir(&self._mount, &physical_rel) {
                            Ok(fd) => Some(fd),
                            Err(err) if err.kind() == ErrorKind::NotFound => None,
                            Err(err) => return Err(err),
                        };
                        if name == STORAGE_FORMAT_FILE_BACKUP
                            && let Some(ref physical_fd) = physical_fd
                            && live_write_backup_in_dir(physical_fd, transaction).map_err(std::io::Error::from)?
                        {
                            continue;
                        }
                        let tx_name = transaction.to_string();
                        let proof_root_fd = match physical_fd.as_ref() {
                            Some(fd) => match open_macos_dir_component(fd, std::ffi::OsStr::new(&tx_name)) {
                                Ok(dir) => Some(dir),
                                Err(err) if err.kind() == ErrorKind::NotFound => None,
                                Err(err) => return Err(err),
                            },
                            None => None,
                        };
                        if self.scope.object().is_some() {
                            if let Some(ref proof_dir) = proof_root_fd {
                                regular_file_exists_at(proof_dir, PREPARED).map_err(std::io::Error::from)?;
                                regular_file_exists_at(proof_dir, DELETE_QUORUM_COMMITTED_FILE).map_err(std::io::Error::from)?;
                            }
                            transactions.insert((object.to_owned(), transaction));
                            continue;
                        }
                        let prepared = match proof_root_fd.as_ref() {
                            Some(proof_dir) => {
                                regular_bytes_at(proof_dir, PREPARED, Some(MAX_METADATA)).map_err(std::io::Error::from)?
                            }
                            None => None,
                        };
                        // Only a fully bound journal can name a logical
                        // key. Other records remain discoverable by their
                        // physical key for canonical inspection to reject.
                        let record = match prepared {
                            Some(bytes) => serde_json::from_slice::<DeleteRecoveryJournal>(&bytes).ok(),
                            None => match proof_root_fd.as_ref() {
                                Some(proof_dir) => regular_bytes_at(proof_dir, DELETE_QUORUM_COMMITTED_FILE, Some(MAX_METADATA))
                                    .map_err(std::io::Error::from)?
                                    .filter(|bytes| !bytes.is_empty())
                                    .and_then(|bytes| parse_commit_receipt(&bytes).ok())
                                    .map(|receipt| receipt.journal),
                                None => None,
                            },
                        };
                        let logical = record
                            .filter(|journal| {
                                journal.protocol_version == DELETE_RECOVERY_PROTOCOL_VERSION
                                    && journal.volume == self.volume
                                    && journal.transaction == transaction
                                    && safe_path(&journal.object, false)
                                    && build_local_disk_object_path(&self.root, "", &journal.object).1 == physical
                            })
                            .map_or_else(|| object.to_owned(), |journal| journal.object);
                        if crate::disk::delete_recovery_key_matches_prefix(&logical, prefix) {
                            transactions.insert((logical, transaction));
                        }
                    }
                    #[cfg(not(target_os = "macos"))]
                    {
                        if name == STORAGE_FORMAT_FILE_BACKUP
                            && live_write_backup(&physical, transaction).map_err(std::io::Error::from)?
                        {
                            continue;
                        }
                        let proof_root = physical.join(transaction.to_string());
                        if self.scope.object().is_some() {
                            regular_file_exists(&proof_root.join(PREPARED)).map_err(std::io::Error::from)?;
                            regular_file_exists(&proof_root.join(DELETE_QUORUM_COMMITTED_FILE)).map_err(std::io::Error::from)?;
                            transactions.insert((object.to_owned(), transaction));
                            continue;
                        }
                        let prepared = regular_bytes(&proof_root.join(PREPARED)).map_err(std::io::Error::from)?;
                        // Only a fully bound journal can name a logical
                        // key. Other records remain discoverable by their
                        // physical key for canonical inspection to reject.
                        let record = match prepared {
                            Some(bytes) => serde_json::from_slice::<DeleteRecoveryJournal>(&bytes).ok(),
                            None => regular_bytes(&proof_root.join(DELETE_QUORUM_COMMITTED_FILE))
                                .map_err(std::io::Error::from)?
                                .filter(|bytes| !bytes.is_empty())
                                .and_then(|bytes| parse_commit_receipt(&bytes).ok())
                                .map(|receipt| receipt.journal),
                        };
                        let logical = record
                            .filter(|journal| {
                                journal.protocol_version == DELETE_RECOVERY_PROTOCOL_VERSION
                                    && journal.volume == self.volume
                                    && journal.transaction == transaction
                                    && safe_path(&journal.object, false)
                                    && match self.scope.object() {
                                        Some(scope) => scope == journal.object.as_str(),
                                        None => build_local_disk_object_path(&self.root, "", &journal.object).1 == physical,
                                    }
                            })
                            .map_or_else(|| object.to_owned(), |journal| journal.object);
                        if crate::disk::delete_recovery_key_matches_prefix(&logical, prefix) {
                            transactions.insert((logical, transaction));
                        }
                    }
                }
            }
        }

        let transactions = transactions
            .into_iter()
            .map(|(object, transaction)| DeleteTransactionId { object, transaction })
            .collect();
        let complete = self.frames.is_empty();
        Ok((transactions, self, complete, visited))
    }

    fn advance_background(
        self,
        limit: u32,
        cancel: &tokio_util::sync::CancellationToken,
        retired: &tokio_util::sync::CancellationToken,
    ) -> Result<(Vec<DeleteTransactionId>, Self, bool)> {
        let deadline = Instant::now() + BACKGROUND_DISCOVERY_SLICE;
        let should_stop = || cancel.is_cancelled() || retired.is_cancelled() || Instant::now() >= deadline;
        let (transactions, session, complete, _) = self
            .advance_step(limit, DISCOVERY_STEP_ENTRIES, &should_stop)
            .map_err(to_file_error)?;
        Ok((transactions, session, complete))
    }

    async fn has_evidence(mut self, disk: &LocalDisk, path: &Path) -> Result<bool> {
        loop {
            let (transactions, next) = disk.advance_delete_discovery(path, self, 1).await?;
            if !transactions.is_empty() {
                return Ok(true);
            }
            let Some(next) = next else {
                return Ok(false);
            };
            self = next;
        }
    }
}

const DISCOVERY_SESSION_TTL: Duration = Duration::from_secs(300);
const MAX_DISCOVERY_SESSIONS: usize = 128;

#[derive(Default)]
struct DiscoverySessions {
    slots: HashMap<Uuid, Option<DiscoverySession>>,
    // A removed or renewed session can leave an earlier deadline here. It
    // cannot hide a parked session that expires before this deadline.
    next_expiry: Option<Instant>,
}

impl DiscoverySessions {
    fn park(&mut self, token: Uuid, session: DiscoverySession) -> Option<DiscoverySession> {
        let expires = session.touched + DISCOVERY_SESSION_TTL;
        self.next_expiry = Some(self.next_expiry.map_or(expires, |previous| previous.min(expires)));
        self.slots.insert(token, Some(session)).flatten()
    }

    fn reap_expired(&mut self, now: Instant) -> Vec<DiscoverySession> {
        if self.next_expiry.is_none_or(|expires| now <= expires) {
            return Vec::new();
        }

        let mut next_expiry: Option<Instant> = None;
        let expired = self
            .slots
            .extract_if(|_, slot| {
                let Some(session) = slot.as_ref() else {
                    return false;
                };
                let expires = session.touched + DISCOVERY_SESSION_TTL;
                if now > expires {
                    return true;
                }
                next_expiry = Some(next_expiry.map_or(expires, |previous| previous.min(expires)));
                false
            })
            .filter_map(|(_, session)| session)
            .collect();
        self.next_expiry = next_expiry;
        expired
    }
}

static DISCOVERY_SESSIONS: std::sync::LazyLock<ParkingLotMutex<DiscoverySessions>> =
    std::sync::LazyLock::new(|| ParkingLotMutex::new(DiscoverySessions::default()));

// A continued scan reserves its cursor slot until the caller takes the page.
// If the waiter times out, its next call can replay the undelivered evidence.
pub(in crate::disk) struct PublicDeleteDiscoveryPage {
    scope: DiscoveryScope,
    token: Uuid,
    resumed: bool,
    session: Option<DiscoverySession>,
    page: Option<(Vec<DeleteTransactionId>, bool)>,
}

impl PublicDeleteDiscoveryPage {
    pub(in crate::disk) fn finish(mut self) -> Result<DeleteRecoveryPage> {
        let (transactions, complete) = self.page.take().ok_or(DiskError::FileCorrupt)?;
        let session = self.session.take().filter(|_| !complete);
        let result = LocalDisk::finish_delete_discovery_page(self.token, transactions, session);
        // An EOF has no next session. Drop releases an existing reservation.
        if !complete && result.is_ok() {
            self.resumed = false;
        }
        result
    }
}

impl Drop for PublicDeleteDiscoveryPage {
    fn drop(&mut self) {
        if !self.resumed {
            return;
        }
        if let Some(mut session) = self.session.take() {
            if let Some((mut transactions, mut complete)) = self.page.take() {
                if let Some((remainder, remainder_complete)) = session.unread_page.take() {
                    transactions.extend(remainder);
                    complete = remainder_complete;
                }
                session.unread_page = Some((transactions, complete));
                session.touched = Instant::now();
            }
            let displaced = DISCOVERY_SESSIONS.lock().park(self.token, session);
            drop(displaced);
        } else {
            let removed = DISCOVERY_SESSIONS.lock().slots.remove(&self.token);
            drop(removed);
        }
    }
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct CommitReceipt {
    journal: DeleteRecoveryJournal,
    finished: bool,
}

/// Parse a commit receipt from `delete-quorum-committed`.
/// A bare `DeleteRecoveryJournal` (from hardlinking `delete-prepared`) always
/// represents `finished = false`; `finished = true` is only persisted via the
/// `CommitReceipt` wrapper when replacing the receipt entry.
fn parse_commit_receipt(bytes: &[u8]) -> Result<CommitReceipt> {
    if let Ok(receipt) = serde_json::from_slice::<CommitReceipt>(bytes) {
        return Ok(receipt);
    }
    let journal = serde_json::from_slice::<DeleteRecoveryJournal>(bytes).map_err(|_| DiskError::FileCorrupt)?;
    Ok(CommitReceipt {
        journal,
        finished: false,
    })
}

pub(super) fn receipt_matches_logged_intent(bytes: &[u8], journal: &DeleteRecoveryJournal) -> Option<bool> {
    parse_commit_receipt(bytes).ok().map(|receipt| receipt.journal == *journal)
}

pub(super) struct DeletePreparationContext {
    pub transaction: Uuid,
    pub bucket_incarnation: Option<Uuid>,
    pub namespace_owner: Option<Arc<dyn Send + Sync>>,
}

pub(super) fn digest(bytes: &[u8]) -> DeleteRecoveryDigest {
    Sha256::digest(bytes).into()
}

pub(in crate::disk) fn generation(mut canonical: FileInfo) -> Result<crate::disk::DeleteRecoveryVersionIdentity> {
    canonical.data = None;
    canonical.erasure.index = 0;
    canonical.erasure.checksums.clear();
    canonical.is_latest = false;
    canonical.num_versions = 0;
    canonical.successor_mod_time = None;
    rustfs_filemeta::shard_integrity::clear_integrity_metadata(&mut canonical.metadata);
    // Only schema-declared string fields and the inline presence marker are
    // aliases here. Unknown suffixes and opaque binary fields stay distinct.
    use rustfs_utils::http::metadata_compat as compat;
    if canonical.metadata.keys().any(|k| compat::is_internal_key(k)) {
        for suffix in [
            compat::SUFFIX_INLINE_DATA,
            compat::SUFFIX_COMPRESSION,
            compat::SUFFIX_COMPRESSION_SIZE,
            compat::SUFFIX_ACTUAL_SIZE,
            compat::SUFFIX_ACTUAL_OBJECT_SIZE,
            compat::SUFFIX_ACTUAL_OBJECT_SIZE_CAP,
            compat::SUFFIX_TRANSITION_STATUS,
            compat::SUFFIX_TRANSITIONED_OBJECTNAME,
            compat::SUFFIX_TRANSITION_TIER,
            compat::SUFFIX_TRANSITIONED_VERSION_STATE,
            compat::SUFFIX_TRANSITION_TIER_DESTINATION_ID,
            compat::SUFFIX_PURGESTATUS,
            compat::SUFFIX_REPLICA_STATUS,
            compat::SUFFIX_REPLICATION_STATUS,
            compat::SUFFIX_REPLICA_TIMESTAMP,
            compat::SUFFIX_REPLICATION_TIMESTAMP,
            compat::SUFFIX_TAGGING_TIMESTAMP,
            compat::SUFFIX_OBJECTLOCK_RETENTION_TIMESTAMP,
            compat::SUFFIX_OBJECTLOCK_LEGALHOLD_TIMESTAMP,
        ] {
            // Identity compares persisted bytes, including a consistently empty field.
            // Conflicting aliases still cannot identify a unique generation.
            let mut value = None;
            let mut exact_rustfs = false;
            let mut exact_minio = false;
            for (key, candidate) in &canonical.metadata {
                let is_rustfs = key.len() == compat::RUSTFS_INTERNAL_PREFIX.len() + suffix.len()
                    && compat::starts_with_ignore_ascii_case(key, compat::RUSTFS_INTERNAL_PREFIX)
                    && key.as_bytes()[compat::RUSTFS_INTERNAL_PREFIX.len()..].eq_ignore_ascii_case(suffix.as_bytes());
                let is_minio = !is_rustfs
                    && key.len() == compat::MINIO_INTERNAL_PREFIX.len() + suffix.len()
                    && compat::starts_with_ignore_ascii_case(key, compat::MINIO_INTERNAL_PREFIX)
                    && key.as_bytes()[compat::MINIO_INTERNAL_PREFIX.len()..].eq_ignore_ascii_case(suffix.as_bytes());
                if !is_rustfs && !is_minio {
                    continue;
                }
                if value.is_some_and(|current: &String| current != candidate) {
                    return Err(DiskError::FileCorrupt);
                }
                value = Some(candidate);
                if is_rustfs
                    && key.starts_with(compat::RUSTFS_INTERNAL_PREFIX)
                    && &key[compat::RUSTFS_INTERNAL_PREFIX.len()..] == suffix
                {
                    exact_rustfs = true;
                } else if is_minio
                    && key.starts_with(compat::MINIO_INTERNAL_PREFIX)
                    && &key[compat::MINIO_INTERNAL_PREFIX.len()..] == suffix
                {
                    exact_minio = true;
                }
            }
            if let Some(value) = value
                && !(exact_rustfs && exact_minio && !matches!(suffix, compat::SUFFIX_COMPRESSION | compat::SUFFIX_ACTUAL_SIZE))
            {
                let value = value.clone();
                compat::insert_str(&mut canonical.metadata, suffix, value);
            }
        }
    }
    fn sort_json_in_place(value: &mut serde_json::Value) {
        match value {
            serde_json::Value::Object(map) => {
                map.sort_keys();
                map.values_mut().for_each(sort_json_in_place);
            }
            serde_json::Value::Array(values) => values.iter_mut().for_each(sort_json_in_place),
            _ => {}
        }
    }
    struct BufSha256Writer {
        hasher: Sha256,
        buf: [u8; 512],
        len: usize,
    }
    impl BufSha256Writer {
        #[inline]
        fn new() -> Self {
            Self {
                hasher: Sha256::new(),
                buf: [0u8; 512],
                len: 0,
            }
        }
        #[inline]
        fn finalize(mut self) -> [u8; 32] {
            if self.len > 0 {
                self.hasher.update(&self.buf[..self.len]);
            }
            self.hasher.finalize().into()
        }
    }
    impl std::io::Write for BufSha256Writer {
        #[inline]
        fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
            let n = data.len();
            if self.len + n <= self.buf.len() {
                self.buf[self.len..self.len + n].copy_from_slice(data);
                self.len += n;
            } else {
                if self.len > 0 {
                    self.hasher.update(&self.buf[..self.len]);
                    self.len = 0;
                }
                if n >= self.buf.len() {
                    self.hasher.update(data);
                } else {
                    self.buf[..n].copy_from_slice(data);
                    self.len = n;
                }
            }
            Ok(n)
        }
        #[inline]
        fn flush(&mut self) -> std::io::Result<()> {
            if self.len > 0 {
                self.hasher.update(&self.buf[..self.len]);
                self.len = 0;
            }
            Ok(())
        }
    }
    let mut json_value = serde_json::to_value(&canonical)?;
    sort_json_in_place(&mut json_value);
    let mut hasher = BufSha256Writer::new();
    serde_json::to_writer(&mut hasher, &json_value)?;
    Ok(crate::disk::DeleteRecoveryVersionIdentity {
        version_id: canonical.version_id,
        mod_time: canonical.mod_time,
        data_dir: canonical.data_dir,
        deleted: canonical.deleted,
        metadata_digest: hasher.finalize(),
    })
}

fn safe_path(path: &str, empty: bool) -> bool {
    (empty && path.is_empty())
        || (!path.is_empty() && !path.starts_with('/') && crate::bucket::utils::is_valid_object_prefix(path))
}

fn regular_metadata_bytes(path: &Path) -> Result<Option<Vec<u8>>> {
    match std::fs::symlink_metadata(path) {
        Ok(meta) if meta.is_file() => Ok(Some(std::fs::read(path).map_err(to_file_error)?)),
        Ok(_) => Err(DiskError::FileCorrupt),
        Err(err) if err.kind() == ErrorKind::NotFound => Ok(None),
        Err(err) => Err(to_file_error(err).into()),
    }
}

fn regular_file_exists(path: &Path) -> Result<bool> {
    match std::fs::symlink_metadata(path) {
        Ok(meta) if meta.is_file() && meta.len() <= MAX_METADATA => Ok(true),
        Ok(_) => Err(DiskError::FileCorrupt),
        Err(err) if err.kind() == ErrorKind::NotFound => Ok(false),
        Err(err) => Err(to_file_error(err).into()),
    }
}

fn regular_bytes(path: &Path) -> Result<Option<Vec<u8>>> {
    regular_file_exists(path)?
        .then(|| std::fs::read(path).map_err(|err| DiskError::from(to_file_error(err))))
        .transpose()
}

#[cfg(target_os = "macos")]
fn regular_file_exists_at(dir: &std::fs::File, name: &str) -> Result<bool> {
    use rustix::fs::{AtFlags, FileType, statat};
    match statat(dir, name, AtFlags::SYMLINK_NOFOLLOW) {
        Ok(stat)
            if FileType::from_raw_mode(stat.st_mode).is_file()
                && u64::try_from(stat.st_size).is_ok_and(|len| len <= MAX_METADATA) =>
        {
            Ok(true)
        }
        Ok(_) => Err(DiskError::FileCorrupt),
        Err(rustix::io::Errno::NOENT) => Ok(false),
        Err(err) => Err(to_file_error(err.into()).into()),
    }
}

#[cfg(target_os = "macos")]
fn regular_marker_at(dir: &std::fs::File, name: &str) -> Result<bool> {
    use rustix::fs::{AtFlags, FileType, statat};
    match statat(dir, name, AtFlags::SYMLINK_NOFOLLOW) {
        Ok(stat) if FileType::from_raw_mode(stat.st_mode).is_file() && stat.st_size == 0 => Ok(true),
        Ok(_) => Err(DiskError::FileCorrupt),
        Err(rustix::io::Errno::NOENT) => Ok(false),
        Err(err) => Err(to_file_error(err.into()).into()),
    }
}

#[cfg(target_os = "macos")]
fn open_object_root_fd(root: &Path) -> Result<Option<std::fs::File>> {
    match open_dir_fd(root) {
        Ok(fd) => Ok(Some(fd)),
        Err(err) if err.kind() == ErrorKind::NotFound => Ok(None),
        Err(err) if err.raw_os_error() == Some(libc::ENOTDIR) => {
            if std::fs::symlink_metadata(root).is_ok_and(|meta| meta.file_type().is_symlink()) {
                return Err(DiskError::InvalidPath);
            }
            Err(to_file_error(err).into())
        }
        Err(err) if err.raw_os_error() == Some(libc::ELOOP) => Err(DiskError::InvalidPath),
        Err(err) => Err(to_file_error(err).into()),
    }
}

#[cfg(target_os = "macos")]
fn recovery_entries_at<'a>(
    mut dir: rustix::fs::Dir,
    budget: Option<&'a crate::object_api::DeleteRecoveryWorkBudget>,
) -> impl Iterator<Item = std::io::Result<rustix::fs::DirEntry>> + 'a {
    let mut finished = false;
    std::iter::from_fn(move || {
        if finished {
            return None;
        }
        if let Some(budget) = budget
            && let Err(error) = budget.reserve(1)
        {
            finished = true;
            return Some(Err(error.into()));
        }
        loop {
            match dir.next() {
                Some(Ok(entry)) if matches!(entry.file_name().to_bytes(), b"." | b"..") => continue,
                Some(entry) => return Some(entry.map_err(std::io::Error::from)),
                None => {
                    finished = true;
                    return None;
                }
            }
        }
    })
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
fn regular_bytes_at(dir: &std::fs::File, name: &str, max_len: Option<u64>) -> Result<Option<Vec<u8>>> {
    use rustix::fs::{AtFlags, FileType, Mode, OFlags, openat, statat};
    use std::io::Read as _;
    match statat(dir, name, AtFlags::SYMLINK_NOFOLLOW) {
        Ok(stat)
            if FileType::from_raw_mode(stat.st_mode).is_file()
                && max_len.is_none_or(|limit| u64::try_from(stat.st_size).is_ok_and(|len| len <= limit)) =>
        {
            let file = match openat(
                dir,
                name,
                OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
                Mode::empty(),
            ) {
                Ok(fd) => std::fs::File::from(fd),
                Err(rustix::io::Errno::NOENT) => return Ok(None),
                Err(rustix::io::Errno::LOOP) => return Err(DiskError::FileCorrupt),
                Err(err) => return Err(to_file_error(err.into()).into()),
            };
            let meta = file.metadata().map_err(|err| DiskError::from(to_file_error(err)))?;
            if !meta.is_file() || max_len.is_some_and(|limit| meta.len() > limit) {
                return Err(DiskError::FileCorrupt);
            }
            let mut buf = Vec::new();
            if let Some(limit) = max_len {
                file.take(limit.saturating_add(1))
                    .read_to_end(&mut buf)
                    .map_err(|err| DiskError::from(to_file_error(err)))?;
                if (buf.len() as u64) > limit {
                    return Err(DiskError::FileCorrupt);
                }
            } else {
                let mut file = file;
                file.read_to_end(&mut buf)
                    .map_err(|err| DiskError::from(to_file_error(err)))?;
            }
            Ok(Some(buf))
        }
        Ok(_) => Err(DiskError::FileCorrupt),
        Err(rustix::io::Errno::NOENT) => Ok(None),
        Err(err) => Err(to_file_error(err.into()).into()),
    }
}

#[cfg(all(test, target_os = "macos"))]
fn live_write_backup_at(root: &Path, transaction: Uuid) -> Result<bool> {
    let root_fd = match open_dir_fd(root) {
        Ok(fd) => fd,
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(false),
        Err(err) if matches!(err.raw_os_error(), Some(libc::ELOOP | libc::ENOTDIR)) => return Err(DiskError::FileCorrupt),
        Err(err) => return Err(to_file_error(err).into()),
    };
    live_write_backup_in_dir(&root_fd, transaction)
}

#[cfg(target_os = "macos")]
fn live_write_backup_in_dir(root_fd: &std::fs::File, transaction: Uuid) -> Result<bool> {
    use rustix::fs::{Mode, OFlags, openat};
    let tx_name = transaction.to_string();
    let rollback_fd = match openat(
        root_fd,
        tx_name.as_str(),
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    ) {
        Ok(fd) => Some(std::fs::File::from(fd)),
        Err(rustix::io::Errno::NOENT) => None,
        Err(rustix::io::Errno::LOOP | rustix::io::Errno::NOTDIR) => return Err(DiskError::FileCorrupt),
        Err(err) => return Err(to_file_error(err.into()).into()),
    };
    if let Some(rollback) = rollback_fd.as_ref() {
        for name in [
            PREPARED,
            TARGET,
            FINISHED,
            DELETE_MARKER_ROLLBACK_FILE,
            DELETE_QUORUM_COMMITTED_FILE,
        ] {
            if regular_file_exists_at(rollback, name)? {
                return Ok(false);
            }
        }
    }
    for prefix in [
        DELETE_DATA_DIR_MARKER_PREFIX,
        RESERVED_DELETE_DATA_DIR_MARKER_PREFIX,
        RECOVERY_DELETE_DATA_DIR_MARKER_PREFIX,
    ] {
        let name = format!("{prefix}{transaction}");
        if regular_file_exists_at(root_fd, &name)? {
            return Ok(false);
        }
        if let Some(rollback) = rollback_fd.as_ref()
            && regular_file_exists_at(rollback, &name)?
        {
            return Ok(false);
        }
    }
    let Some(rollback_fd) = rollback_fd else {
        return Ok(false);
    };
    let Some(current) = regular_bytes_at(root_fd, STORAGE_FORMAT_FILE, None)? else {
        return Ok(false);
    };
    let Some(backup) = regular_bytes_at(&rollback_fd, STORAGE_FORMAT_FILE_BACKUP, None)? else {
        return Ok(false);
    };
    if regular_bytes_at(&rollback_fd, crate::disk::OVERWRITE_ABORT_RECEIPT, Some(MAX_METADATA))?.is_some_and(|receipt| {
        receipt.as_slice() == crate::disk::OverwriteRollbackProof::from_metadata(&current, &backup).receipt()
    }) {
        return Ok(true);
    }
    match (|| live_write_backup_matches(&FileMeta::load(&current)?, &FileMeta::load(&backup)?, transaction))() {
        Err(DiskError::FileCorrupt) => Ok(false),
        result => result,
    }
}

/// A write/heal backup is not a delete transaction when the live metadata
/// still owns its directory and retains every backed-up generation. Any delete
/// evidence wins; uncertain backups remain discoverable and fail closed.
#[cfg(any(test, not(target_os = "macos")))]
pub(super) fn live_write_backup(root: &Path, transaction: Uuid) -> Result<bool> {
    let rollback = root.join(transaction.to_string());
    #[cfg(target_os = "macos")]
    if rollback.as_os_str().len() + 80 > os::MACOS_PATH_LIMIT {
        return live_write_backup_at(root, transaction);
    }
    for name in [
        PREPARED,
        TARGET,
        FINISHED,
        DELETE_MARKER_ROLLBACK_FILE,
        DELETE_QUORUM_COMMITTED_FILE,
    ] {
        if regular_file_exists(&rollback.join(name))? {
            return Ok(false);
        }
    }
    for prefix in [
        DELETE_DATA_DIR_MARKER_PREFIX,
        RESERVED_DELETE_DATA_DIR_MARKER_PREFIX,
        RECOVERY_DELETE_DATA_DIR_MARKER_PREFIX,
    ] {
        let name = format!("{prefix}{transaction}");
        if regular_file_exists(&root.join(&name))? || regular_file_exists(&rollback.join(name))? {
            return Ok(false);
        }
    }
    let Some(current) = regular_metadata_bytes(&root.join(STORAGE_FORMAT_FILE))? else {
        return Ok(false);
    };
    let Some(backup) = regular_metadata_bytes(&rollback.join(STORAGE_FORMAT_FILE_BACKUP))? else {
        return Ok(false);
    };
    // The failed PUT bound this exact live/backup pair under the same target
    // metadata lease. Leave it for overwrite heal. Delete evidence checked
    // above always wins, even if a stale write receipt shares this directory.
    if regular_bytes(&rollback.join(crate::disk::OVERWRITE_ABORT_RECEIPT))?.is_some_and(|receipt| {
        receipt.as_slice() == crate::disk::OverwriteRollbackProof::from_metadata(&current, &backup).receipt()
    }) {
        return Ok(true);
    }
    // Corrupt decoded metadata cannot prove that this is a live write backup.
    // Keep it discoverable; filesystem and structural errors above still fail.
    match (|| live_write_backup_matches(&FileMeta::load(&current)?, &FileMeta::load(&backup)?, transaction))() {
        Err(DiskError::FileCorrupt) => Ok(false),
        result => result,
    }
}

fn live_write_backup_matches(current: &FileMeta, backup: &FileMeta, transaction: Uuid) -> Result<bool> {
    let mut owns_directory = false;
    let used_data_dirs: HashSet<_> = current.get_data_dirs()?.into_iter().flatten().collect();
    let mut live = HashMap::with_capacity(current.versions.len());
    for version in &current.versions {
        let mut info = version.into_fileinfo("", "", true)?;
        let id = info.version_id.unwrap_or_default();
        owns_directory |=
            info.data_dir == Some(transaction) || inline_metadata_rollback_dir_with_used_dirs(id, &used_data_dirs) == transaction;
        rustfs_utils::http::metadata_compat::remove_str(&mut info.metadata, rustfs_utils::http::metadata_compat::SUFFIX_HEALING);
        if live.insert(id, generation(info)?).is_some() {
            return Err(DiskError::FileCorrupt);
        }
    }
    if !owns_directory || backup.versions.is_empty() {
        return Ok(false);
    }
    let mut seen = HashSet::with_capacity(backup.versions.len());
    for version in &backup.versions {
        let mut info = version.into_fileinfo("", "", true)?;
        let id = info.version_id.unwrap_or_default();
        if !seen.insert(id) {
            return Err(DiskError::FileCorrupt);
        }
        rustfs_utils::http::metadata_compat::remove_str(&mut info.metadata, rustfs_utils::http::metadata_compat::SUFFIX_HEALING);
        if live.get(&id) != Some(&generation(info)?) {
            return Ok(false);
        }
    }
    Ok(true)
}

/// An overwrite interrupted after publishing its metadata leaves the previous
/// generation's backup behind a live successor. Every backed-up version is
/// still live here, and each one that differs was replaced in place by a
/// strictly newer unversioned object, so the residue records no removal.
///
/// This is only the drive-local half of the proof. The successor may itself be
/// an uncommitted write, so the set must establish it on every drive before
/// the backup may be discarded.
fn superseded_write_backup_matches(current: &FileMeta, backup: &FileMeta, transaction: Uuid) -> Result<bool> {
    if backup.versions.is_empty() {
        return Ok(false);
    }
    let mut live = HashMap::with_capacity(current.versions.len());
    let mut successor_mod_time = None;
    for version in &current.versions {
        let mut info = version.into_fileinfo("", "", true)?;
        let id = info.version_id.unwrap_or_default();
        if version.header.version_type == rustfs_filemeta::VersionType::Object {
            if info.data_dir == Some(transaction) {
                return Ok(false);
            }
            if is_unprotected_null_object(&info) {
                successor_mod_time = info.mod_time;
            }
        }
        rustfs_utils::http::metadata_compat::remove_str(&mut info.metadata, rustfs_utils::http::metadata_compat::SUFFIX_HEALING);
        if live.insert(id, generation(info)?).is_some() {
            return Err(DiskError::FileCorrupt);
        }
    }
    let Some(successor_mod_time) = successor_mod_time else {
        return Ok(false);
    };
    let mut seen = HashSet::with_capacity(backup.versions.len());
    let mut replaced = false;
    for version in &backup.versions {
        let mut info = version.into_fileinfo("", "", true)?;
        let id = info.version_id.unwrap_or_default();
        if !seen.insert(id) {
            return Err(DiskError::FileCorrupt);
        }
        let Some(live_generation) = live.get(&id) else {
            return Ok(false);
        };
        // Tiered and locked versions keep owners that an overwrite does not
        // obviously transfer; leave those to operator inspection.
        let replaceable =
            version.header.version_type == rustfs_filemeta::VersionType::Object && is_unprotected_null_object(&info);
        let mod_time = info.mod_time;
        rustfs_utils::http::metadata_compat::remove_str(&mut info.metadata, rustfs_utils::http::metadata_compat::SUFFIX_HEALING);
        if *live_generation == generation(info)? {
            continue;
        }
        if !replaceable || mod_time.is_none_or(|old| successor_mod_time <= old) {
            return Ok(false);
        }
        replaced = true;
    }
    Ok(replaced)
}

fn journal_bytes(journal: &DeleteRecoveryJournal) -> Result<Vec<u8>> {
    let bytes = serde_json::to_vec(journal)?;
    // The same journal is carried by adoption requests and decision receipts.
    if bytes.len() > usize::try_from(MAX_METADATA).map_err(|_| DiskError::FileCorrupt)? - 128 {
        return Err(DiskError::FileCorrupt);
    }
    // MessagePack encoding of `DeleteRecoveryRpcReply::Inspected` is more compact
    // than JSON; only construct and serialize `projected` when the JSON size plus
    // `current_versions` and fixed envelope could approach the RPC payload limit.
    let rpc_budget = rustfs_protos::DELETE_RECOVERY_MAX_PAYLOAD_BYTES.saturating_sub(4096);
    if bytes.len().saturating_mul(2).saturating_add(4096) <= rpc_budget {
        return Ok(bytes);
    }
    let projected = crate::disk::DeleteRecoveryRpcReply::Inspected(DeleteRecoveryInspection {
        protocol_version: DELETE_RECOVERY_PROTOCOL_VERSION,
        id: DeleteTransactionId {
            object: journal.object.clone(),
            transaction: journal.transaction,
        },
        state: DeleteRecoveryState::NewPrepared,
        journal: Some(journal.clone()),
        current_digest: journal.original_digest,
        current_versions: journal.original_versions.clone(),
        backup_digest: journal.original_digest,
        rollback_data_complete: true,
        commit_data_safe: true,
        explicit_delete_safe: false,
        fingerprint: [0; 32],
    });
    if rmp_serde::to_vec_named(&projected)?.len() > rpc_budget {
        return Err(DiskError::FileCorrupt);
    }
    Ok(bytes)
}

fn regular_marker(path: &Path) -> Result<bool> {
    match std::fs::symlink_metadata(path) {
        Ok(meta) if meta.is_file() && meta.len() == 0 => Ok(true),
        Ok(_) => Err(DiskError::FileCorrupt),
        Err(err) if err.kind() == ErrorKind::NotFound => Ok(false),
        Err(err) => Err(to_file_error(err).into()),
    }
}

fn complete_part_sources(live: &Path, staged: &Path, info: &FileInfo) -> Result<bool> {
    let layout = info.validate(ValidationMode::RequireErasure)?.ok_or(DiskError::FileCorrupt)?;
    for part in &info.parts {
        let expected = u64::try_from(layout.shard_file_size(part.size).ok_or(DiskError::FileCorrupt)?)
            .map_err(|_| DiskError::FileCorrupt)?;
        let name = format!("part.{}", part.number);
        if ![live, staged]
            .iter()
            .any(|root| std::fs::symlink_metadata(root.join(&name)).is_ok_and(|meta| meta.is_file() && meta.len() >= expected))
        {
            return Ok(false);
        }
        if let Some(integrity) = &part.integrity {
            let name = integrity.file_name();
            let length = u64::try_from(integrity.index_size()?).map_err(|_| DiskError::FileCorrupt)?;
            if ![live, staged]
                .iter()
                .any(|root| std::fs::symlink_metadata(root.join(&name)).is_ok_and(|meta| meta.is_file() && meta.len() == length))
            {
                return Ok(false);
            }
        }
    }
    Ok(true)
}

#[cfg(target_os = "macos")]
fn complete_part_sources_at(
    root_fd: Option<&std::fs::File>,
    rollback_fd: Option<&std::fs::File>,
    dir_name: &str,
    info: &FileInfo,
) -> Result<bool> {
    use rustix::fs::{AtFlags, FileType, statat};
    let layout = info.validate(ValidationMode::RequireErasure)?.ok_or(DiskError::FileCorrupt)?;
    let live_fd = root_fd.and_then(|fd| open_macos_dir_component(fd, std::ffi::OsStr::new(dir_name)).ok());
    let staged_fd = rollback_fd.and_then(|fd| open_macos_dir_component(fd, std::ffi::OsStr::new(dir_name)).ok());
    let roots = [live_fd.as_ref(), staged_fd.as_ref()];
    for part in &info.parts {
        let expected = u64::try_from(layout.shard_file_size(part.size).ok_or(DiskError::FileCorrupt)?)
            .map_err(|_| DiskError::FileCorrupt)?;
        let name = format!("part.{}", part.number);
        if !roots.iter().flatten().any(|dir| {
            statat(*dir, name.as_str(), AtFlags::SYMLINK_NOFOLLOW).is_ok_and(|st| {
                FileType::from_raw_mode(st.st_mode).is_file() && u64::try_from(st.st_size).is_ok_and(|l| l >= expected)
            })
        }) {
            return Ok(false);
        }
        if let Some(integrity) = &part.integrity {
            let name = integrity.file_name();
            let length = u64::try_from(integrity.index_size()?).map_err(|_| DiskError::FileCorrupt)?;
            if !roots.iter().flatten().any(|dir| {
                statat(*dir, name.as_str(), AtFlags::SYMLINK_NOFOLLOW).is_ok_and(|st| {
                    FileType::from_raw_mode(st.st_mode).is_file() && u64::try_from(st.st_size).ok() == Some(length)
                })
            }) {
                return Ok(false);
            }
        }
    }
    Ok(true)
}

#[allow(clippy::too_many_arguments)]
async fn verify_recovery_integrity_sources(
    live: &Path,
    staged: &Path,
    integrity: &rustfs_filemeta::shard_integrity::PartIntegrity,
    coding_index: usize,
    algorithm: HashAlgorithm,
    #[cfg_attr(not(target_os = "macos"), allow(unused_variables))] publication_root: &os::PublicationRoot,
    owner: Option<Arc<dyn Send + Sync>>,
) -> Result<()> {
    let lease = os::acquire_namespace_mutation_lease_with_owner(live, owner).await;
    let roots = [live.to_path_buf(), staged.to_path_buf()];
    let integrity = integrity.clone();
    #[cfg(target_os = "macos")]
    let publication_root = publication_root.clone();
    os::run_blocking_namespace_operation(lease, move || {
        Ok((|| {
            integrity.validate()?;
            if coding_index >= integrity.layout.shards()
                || !matches!(algorithm, HashAlgorithm::HighwayHash256S | HashAlgorithm::HighwayHash256SLegacy)
            {
                return Err(DiskError::FileCorrupt);
            }
            let codec = coding::Erasure::try_new_with_options(
                usize::from(integrity.layout.data),
                usize::from(integrity.layout.parity),
                usize::try_from(integrity.layout.block_size).map_err(|_| DiskError::FileCorrupt)?,
                integrity.layout.legacy,
            )
            .map_err(DiskError::from)?;
            let shard_size = codec.shard_size();
            let part_size =
                usize::try_from(codec.shard_file_size(i64::try_from(integrity.size).map_err(|_| DiskError::FileCorrupt)?))
                    .map_err(|_| DiskError::FileCorrupt)?;
            let encoded_size = u64::try_from(coding::bitrot_shard_file_size(part_size, shard_size, algorithm.clone()))
                .map_err(|_| DiskError::FileCorrupt)?;
            let expected = u64::try_from(integrity.index_size()?).map_err(|_| DiskError::FileCorrupt)?;
            let header = integrity.index_header();
            let mut checked = false;
            let open_exact = |root: &Path, child: &str, want_len: u64| -> Result<Option<std::fs::File>> {
                let path = root.join(child);
                #[cfg(target_os = "macos")]
                if path.as_os_str().len() > os::MACOS_PATH_LIMIT {
                    match macos_rollback::stat_child(root, child, &publication_root) {
                        Ok(Some((kind, len))) if kind.is_file() && len == want_len => {}
                        Ok(Some(_)) => return Err(DiskError::FileCorrupt),
                        Ok(None) => return Ok(None),
                        Err(err) => return Err(macos_rollback::map_io_error(err)),
                    }
                    let file = macos_rollback::open_readonly_child(root, child, &publication_root)
                        .map_err(macos_rollback::map_io_error)?;
                    if !file.metadata().map_err(to_file_error)?.is_file() {
                        return Err(DiskError::FileCorrupt);
                    }
                    return Ok(Some(file));
                }
                match std::fs::symlink_metadata(&path) {
                    Ok(metadata) if metadata.is_file() && metadata.len() == want_len => {
                        Ok(Some(std::fs::File::open(path).map_err(to_file_error)?))
                    }
                    Ok(_) => Err(DiskError::FileCorrupt),
                    Err(err) if err.kind() == ErrorKind::NotFound => Ok(None),
                    Err(err) => Err(to_file_error(err).into()),
                }
            };
            let integrity_name = integrity.file_name();
            let part_name = format!("part.{}", integrity.number);
            for root in &roots {
                let Some(mut file) = open_exact(root, &integrity_name, expected)? else {
                    continue;
                };
                let mut actual = [0u8; rustfs_filemeta::shard_integrity::INDEX_HEADER_SIZE];
                std::io::Read::read_exact(&mut file, &mut actual).map_err(to_file_error)?;
                if actual != header {
                    return Err(DiskError::FileCorrupt);
                }
                // An interrupted restore can split payload and proof between
                // live and staged roots. Verify every present payload copy
                // against the declared proof, independently of its location.
                let mut shards = Vec::new();
                for root in &roots {
                    if let Some(shard_file) = open_exact(root, &part_name, encoded_size)? {
                        shards.push(shard_file);
                    }
                }
                if shards.is_empty() {
                    return Err(DiskError::FileCorrupt);
                }
                let mut record = vec![0; integrity.record_size()];
                let mut payload = vec![0; shard_size];
                let mut bitrot_hash = vec![0; algorithm.size()];
                let mut remaining = part_size;
                for stripe in 0..integrity.stripes {
                    std::io::Read::read_exact(&mut file, &mut record).map_err(to_file_error)?;
                    integrity.verify_record(stripe, &record)?;
                    let length = remaining.min(shard_size);
                    if length == 0 {
                        return Err(DiskError::FileCorrupt);
                    }
                    for shard in &mut shards {
                        std::io::Read::read_exact(shard, &mut bitrot_hash).map_err(to_file_error)?;
                        std::io::Read::read_exact(shard, &mut payload[..length]).map_err(to_file_error)?;
                        integrity.verify_shard(stripe, coding_index, &payload[..length], &record)?;
                    }
                    remaining -= length;
                }
                if remaining != 0 {
                    return Err(DiskError::FileCorrupt);
                }
                if integrity.stripes == 0 && integrity.root != integrity.root_digest(&integrity.padding_digest(0)) {
                    return Err(DiskError::FileCorrupt);
                }
                checked = true;
            }
            if !checked {
                return Err(DiskError::FileCorrupt);
            }
            Ok(())
        })())
    })
    .await
    .map_err(to_file_error)?
}

struct ExplicitDeletePlan {
    data_dirs: Vec<PathBuf>,
    proof_files: Vec<PathBuf>,
}

/// Both directory walkers must validate the complete inventory before unlinking
/// any file. Payload removal is durable before the last ownership marker goes.
pub(super) struct RetiredDataCleanup<T> {
    transaction: Uuid,
    parts: smallvec::SmallVec<T, 1>,
    markers: smallvec::SmallVec<T, 1>,
    has_commit: bool,
    has_recovery: bool,
    has_legacy: bool,
    has_children: bool,
    has_backup: bool,
}

impl<T> RetiredDataCleanup<T> {
    pub(super) fn new(transaction: Uuid) -> Self {
        Self {
            transaction,
            parts: smallvec::SmallVec::new(),
            markers: smallvec::SmallVec::new(),
            has_commit: false,
            has_recovery: false,
            has_legacy: false,
            has_children: false,
            has_backup: false,
        }
    }

    pub(super) fn inspect(
        &mut self,
        name: &str,
        file: bool,
        directory: bool,
        user: bool,
        keep_witnesses: bool,
        path: impl FnOnce() -> T,
    ) -> std::io::Result<()> {
        if file && delete_recovery_part_file(name) {
            // Once a backup is seen the set owns the entire payload. Keep
            // validating later entries, but stop allocating their paths.
            if !self.has_backup {
                self.parts.push(path());
            }
            return Ok(());
        }
        let owned = |prefix: &str| name.strip_prefix(prefix).and_then(canonical_uuid) == Some(self.transaction);
        let reserved = owned(RESERVED_DELETE_DATA_DIR_MARKER_PREFIX);
        let recovery = owned(RECOVERY_DELETE_DATA_DIR_MARKER_PREFIX);
        let marker = reserved || recovery || owned(DELETE_DATA_DIR_MARKER_PREFIX);
        let legacy = !reserved && is_delete_transaction_marker(name, RESERVED_DELETE_DATA_DIR_MARKER_PREFIX);
        if user && !legacy && ((directory && !marker) || (file && name == STORAGE_FORMAT_FILE)) {
            self.has_children = true;
        } else if !file {
            return Err(ErrorKind::InvalidData.into());
        } else if legacy {
            self.has_legacy = true;
            self.parts.push(path());
        } else if marker {
            self.has_commit |= !reserved;
            self.has_recovery |= recovery;
            self.markers.push(path());
        } else if keep_witnesses
            && matches!(
                name,
                STORAGE_FORMAT_FILE_BACKUP | DELETE_MARKER_ROLLBACK_FILE | DELETE_QUORUM_COMMITTED_FILE
            )
        {
            // Explicit legacy deletion retains proof until snapshot readers release the payload.
        } else if user && name == STORAGE_FORMAT_FILE_BACKUP {
            self.has_backup = true;
        } else {
            return Err(ErrorKind::InvalidData.into());
        }
        Ok(())
    }

    pub(super) fn finish(
        mut self,
        data: &Path,
        retired_root: Option<&os::PublicationRoot>,
    ) -> std::io::Result<[smallvec::SmallVec<T, 1>; 2]> {
        if (self.has_legacy && self.has_children) || (!self.parts.is_empty() && !self.has_commit) {
            return Err(ErrorKind::InvalidData.into());
        }
        if self.has_backup {
            // The backup can belong to a different generation. Retire only
            // this receipt's private marker. Set-wide recovery must re-inspect
            // the backup and its parts together before discarding either.
            let root = retired_root.ok_or(ErrorKind::InvalidData)?;
            if !self.has_recovery
                || self.markers.len() != 1
                || self.has_legacy
                || self.has_children
                || !committed_absence_owns_data_dir(root, data, self.transaction)?
            {
                return Err(ErrorKind::InvalidData.into());
            }
            self.parts.clear();
        }
        Ok([self.parts, self.markers])
    }
}

fn committed_absence_owns_data_dir(root: &os::PublicationRoot, data: &Path, transaction: Uuid) -> std::io::Result<bool> {
    let parent = data.parent().ok_or(ErrorKind::InvalidInput)?;
    let Some(dir) = data.file_name().and_then(|name| name.to_str()).and_then(canonical_uuid) else {
        return Ok(false);
    };
    let rollback = parent.join(transaction.to_string());
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    let bytes = {
        #[cfg(target_os = "linux")]
        let opened = root.open_directory(&rollback);
        #[cfg(target_os = "macos")]
        let opened = macos_rollback::open_dir_below(root.path(), &rollback);
        let fd = match opened {
            Ok(fd) => fd,
            Err(error) if error.kind() == ErrorKind::NotFound => return Ok(false),
            Err(error) => return Err(error),
        };
        regular_bytes_at(&fd, DELETE_QUORUM_COMMITTED_FILE, Some(MAX_METADATA))
    };
    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    let bytes = regular_bytes(&rollback.join(DELETE_QUORUM_COMMITTED_FILE));
    let bytes = bytes?.ok_or(ErrorKind::InvalidData)?;
    let receipt = parse_commit_receipt(&bytes)?;
    let journal = receipt.journal;
    #[cfg(target_os = "linux")]
    let mount = root.io_path();
    #[cfg(not(target_os = "linux"))]
    let mount = root.path();
    Ok(!receipt.finished
        && journal.protocol_version == DELETE_RECOVERY_PROTOCOL_VERSION
        && journal.transaction == transaction
        && !transaction.is_nil()
        && !dir.is_nil()
        && journal.original_digest.is_some()
        && journal.target_digest.is_none()
        && journal.data_dirs == [dir]
        && journal.deleted_versions == [Uuid::nil()]
        && matches!(journal.original_versions.as_slice(), [original]
            if original.data_dir == Some(dir) && !original.deleted && original.version_id.unwrap_or_default().is_nil())
        && build_local_disk_object_path(mount, &journal.volume, &journal.object).1 == parent)
}

fn explicit_delete_referenced_data_dirs(
    original: Option<&FileMeta>,
    journal: Option<&DeleteRecoveryJournal>,
    current_missing: bool,
) -> Result<Option<HashSet<Uuid>>> {
    if !current_missing
        || journal
            .is_some_and(|journal| journal.target_digest.is_some() || (journal.original_digest.is_some() && original.is_none()))
    {
        return Ok(None);
    }
    let mut referenced = HashSet::new();
    if let Some(metadata) = original {
        if metadata.versions.len() != 1 || metadata.versions[0].header.version_type != rustfs_filemeta::VersionType::Object {
            return Ok(None);
        }
        let info = metadata.versions[0].into_fileinfo("", "", false)?;
        if info.version_id.is_some_and(|id| !id.is_nil()) || info.deleted || info.is_remote() || has_object_lock_metadata(&info) {
            return Ok(None);
        }
        referenced.extend(metadata.get_data_dirs()?.into_iter().flatten().filter(|id| !id.is_nil()));
    }
    Ok(Some(referenced))
}

pub(super) async fn next_recovery_entry(entries: &mut tokio::fs::ReadDir) -> std::io::Result<Option<tokio::fs::DirEntry>> {
    if let Some(scope) = recovery_operation_scope() {
        scope.budget.reserve(1).map_err(std::io::Error::from)?;
    }
    entries.next_entry().await
}

pub(super) fn recovery_entries(
    mut entries: std::fs::ReadDir,
    budget: Option<&crate::object_api::DeleteRecoveryWorkBudget>,
) -> impl Iterator<Item = std::io::Result<std::fs::DirEntry>> + '_ {
    let mut finished = false;
    std::iter::from_fn(move || {
        if finished {
            return None;
        }
        if let Some(budget) = budget
            && let Err(error) = budget.reserve(1)
        {
            finished = true;
            return Some(Err(error.into()));
        }
        let entry = entries.next();
        finished = entry.is_none();
        entry
    })
}

#[cfg(target_os = "macos")]
fn explicit_delete_plan_bounded_macos(
    root: &Path,
    transaction: Uuid,
    original: Option<&FileMeta>,
    referenced: &HashSet<Uuid>,
    budget: Option<&crate::object_api::DeleteRecoveryWorkBudget>,
) -> Result<Option<ExplicitDeletePlan>> {
    use rustix::fs::{AtFlags, Dir, FileType, statat};

    let tx_name = transaction.to_string();
    let rollback = root.join(&tx_name);
    let marker_names = [
        DELETE_DATA_DIR_MARKER_PREFIX,
        RESERVED_DELETE_DATA_DIR_MARKER_PREFIX,
        RECOVERY_DELETE_DATA_DIR_MARKER_PREFIX,
    ]
    .map(|prefix| format!("{prefix}{transaction}"));
    let root_fd = open_object_root_fd(root)?;
    let rollback_fd = match root_fd.as_ref() {
        Some(fd) => match open_macos_dir_component(fd, std::ffi::OsStr::new(&tx_name)) {
            Ok(dir) => Some(dir),
            Err(err) if err.kind() == ErrorKind::NotFound => None,
            Err(err) => return Err(to_file_error(err).into()),
        },
        None => None,
    };
    let mut data_dirs = Vec::new();
    let mut proof_files = Vec::new();
    let mut candidates = Vec::new();
    let entry_kind = |dir_fd: &std::fs::File, entry: &rustix::fs::DirEntry| -> Result<FileType> {
        match entry.file_type() {
            FileType::Unknown => match statat(dir_fd, entry.file_name(), AtFlags::SYMLINK_NOFOLLOW) {
                Ok(st) => Ok(FileType::from_raw_mode(st.st_mode)),
                Err(err) => Err(to_file_error(err.into()).into()),
            },
            kind => Ok(kind),
        }
    };
    if let Some(ref rb_fd) = rollback_fd {
        let entries = Dir::new(rb_fd.try_clone().map_err(to_file_error)?).map_err(|e| to_file_error(e.into()))?;
        for entry in recovery_entries_at(entries, budget) {
            let entry = entry.map_err(to_file_error)?;
            let kind = entry_kind(rb_fd, &entry)?;
            let name = entry.file_name().to_str().map_err(|_| DiskError::FileCorrupt)?.to_owned();
            if kind.is_dir() && canonical_uuid(&name).is_some_and(|id| referenced.contains(&id)) {
                candidates.push(rollback.join(name));
            } else if kind.is_file()
                && [
                    STORAGE_FORMAT_FILE_BACKUP,
                    DELETE_MARKER_ROLLBACK_FILE,
                    DELETE_QUORUM_COMMITTED_FILE,
                    PREPARED,
                    TARGET,
                    FINISHED,
                ]
                .contains(&name.as_str())
            {
                proof_files.push(rollback.join(name));
            } else if kind.is_file()
                && (marker_names.contains(&name) || (delete_recovery_part_file(&name) && referenced.contains(&transaction)))
            {
                candidates.push(rollback.clone());
            } else {
                return Ok(None);
            }
        }
    }
    if let Some(ref r_fd) = root_fd {
        let entries = Dir::new(r_fd.try_clone().map_err(to_file_error)?).map_err(|e| to_file_error(e.into()))?;
        for entry in recovery_entries_at(entries, budget) {
            let entry = entry.map_err(to_file_error)?;
            let name = entry.file_name().to_str().map_err(|_| DiskError::FileCorrupt)?.to_owned();
            let Some(id) = canonical_uuid(&name).filter(|id| !id.is_nil()) else {
                continue;
            };
            if !entry_kind(r_fd, &entry)?.is_dir() {
                continue;
            }
            let child_fd = match open_macos_dir_component(r_fd, std::ffi::OsStr::new(&name)) {
                Ok(fd) => Some(fd),
                Err(err) if err.kind() == ErrorKind::NotFound => None,
                Err(err) => return Err(to_file_error(err).into()),
            };
            let own_marker = child_fd.as_ref().is_some_and(|fd| {
                marker_names.iter().any(|marker| {
                    statat(fd, marker.as_str(), AtFlags::SYMLINK_NOFOLLOW)
                        .is_ok_and(|st| FileType::from_raw_mode(st.st_mode).is_file())
                })
            });
            if referenced.contains(&id) || own_marker {
                candidates.push(root.join(name));
            }
        }
    }
    candidates.sort();
    candidates.dedup();
    for dir in candidates {
        let Some(ref r_fd) = root_fd else {
            return Err(DiskError::FileNotFound);
        };
        let relative = dir.strip_prefix(root).map_err(|_| DiskError::InvalidPath)?;
        let mut current: Option<std::fs::File> = None;
        for component in relative.components() {
            let std::path::Component::Normal(part) = component else {
                return Err(DiskError::InvalidPath);
            };
            let parent = current.as_ref().unwrap_or(r_fd);
            current = Some(open_macos_dir_component(parent, part).map_err(to_file_error)?);
        }
        let dir_fd = current.ok_or(DiskError::InvalidPath)?;
        let mut has_parts = false;
        let entries = Dir::new(dir_fd.try_clone().map_err(to_file_error)?).map_err(|e| to_file_error(e.into()))?;
        for entry in recovery_entries_at(entries, budget) {
            let entry = entry.map_err(to_file_error)?;
            if !entry_kind(&dir_fd, &entry)?.is_file() {
                return Ok(None);
            }
            let name = entry.file_name().to_str().map_err(|_| DiskError::FileCorrupt)?.to_owned();
            if delete_recovery_part_file(&name) {
                has_parts = true;
            } else if !(marker_names.contains(&name)
                || (dir == rollback
                    && [
                        STORAGE_FORMAT_FILE_BACKUP,
                        DELETE_MARKER_ROLLBACK_FILE,
                        DELETE_QUORUM_COMMITTED_FILE,
                        PREPARED,
                        TARGET,
                        FINISHED,
                    ]
                    .contains(&name.as_str())))
            {
                return Ok(None);
            }
        }
        if has_parts && original.is_none() {
            return Ok(None);
        }
        data_dirs.push(dir);
    }
    data_dirs.sort_by_key(|path| std::cmp::Reverse(path.components().count()));
    Ok(Some(ExplicitDeletePlan { data_dirs, proof_files }))
}

fn explicit_delete_plan_bounded(
    root: &Path,
    transaction: Uuid,
    original: Option<&FileMeta>,
    journal: Option<&DeleteRecoveryJournal>,
    current_missing: bool,
    budget: Option<&crate::object_api::DeleteRecoveryWorkBudget>,
) -> Result<Option<ExplicitDeletePlan>> {
    let Some(referenced) = explicit_delete_referenced_data_dirs(original, journal, current_missing)? else {
        return Ok(None);
    };
    let rollback = root.join(transaction.to_string());
    #[cfg(target_os = "macos")]
    if rollback.as_os_str().len() + 128 > os::MACOS_PATH_LIMIT {
        return explicit_delete_plan_bounded_macos(root, transaction, original, &referenced, budget);
    }
    let marker_names = [
        DELETE_DATA_DIR_MARKER_PREFIX,
        RESERVED_DELETE_DATA_DIR_MARKER_PREFIX,
        RECOVERY_DELETE_DATA_DIR_MARKER_PREFIX,
    ]
    .map(|prefix| format!("{prefix}{transaction}"));
    let mut data_dirs = Vec::new();
    let mut proof_files = Vec::new();
    let mut candidates = Vec::new();
    match std::fs::read_dir(&rollback) {
        Ok(entries) => {
            for entry in recovery_entries(entries, budget) {
                let entry = entry.map_err(to_file_error)?;
                let kind = entry.file_type().map_err(to_file_error)?;
                let name = entry.file_name().into_string().map_err(|_| DiskError::FileCorrupt)?;
                if kind.is_dir() && canonical_uuid(&name).is_some_and(|id| referenced.contains(&id)) {
                    candidates.push(entry.path());
                } else if kind.is_file()
                    && [
                        STORAGE_FORMAT_FILE_BACKUP,
                        DELETE_MARKER_ROLLBACK_FILE,
                        DELETE_QUORUM_COMMITTED_FILE,
                        PREPARED,
                        TARGET,
                        FINISHED,
                    ]
                    .contains(&name.as_str())
                {
                    proof_files.push(entry.path());
                } else if kind.is_file()
                    && (marker_names.contains(&name) || (delete_recovery_part_file(&name) && referenced.contains(&transaction)))
                {
                    candidates.push(rollback.clone());
                } else {
                    return Ok(None);
                }
            }
        }
        Err(err) if err.kind() == ErrorKind::NotFound => {}
        Err(err) => return Err(to_file_error(err).into()),
    }
    match std::fs::read_dir(root) {
        Ok(entries) => {
            for entry in recovery_entries(entries, budget) {
                let entry = entry.map_err(to_file_error)?;
                let name = entry.file_name().into_string().map_err(|_| DiskError::FileCorrupt)?;
                let Some(id) = canonical_uuid(&name).filter(|id| !id.is_nil()) else {
                    continue;
                };
                if !entry.file_type().map_err(to_file_error)?.is_dir() {
                    continue;
                }
                let own_marker = marker_names
                    .iter()
                    .any(|name| std::fs::symlink_metadata(entry.path().join(name)).is_ok_and(|metadata| metadata.is_file()));
                if referenced.contains(&id) || own_marker {
                    candidates.push(entry.path());
                }
            }
        }
        Err(err) if err.kind() == ErrorKind::NotFound => {}
        Err(err) => return Err(to_file_error(err).into()),
    }
    candidates.sort();
    candidates.dedup();
    for dir in candidates {
        let mut has_parts = false;
        for entry in recovery_entries(std::fs::read_dir(&dir).map_err(to_file_error)?, budget) {
            let entry = entry.map_err(to_file_error)?;
            if !entry.file_type().map_err(to_file_error)?.is_file() {
                return Ok(None);
            }
            let name = entry.file_name().into_string().map_err(|_| DiskError::FileCorrupt)?;
            if delete_recovery_part_file(&name) {
                has_parts = true;
            } else if !(marker_names.contains(&name)
                || (dir == rollback
                    && [
                        STORAGE_FORMAT_FILE_BACKUP,
                        DELETE_MARKER_ROLLBACK_FILE,
                        DELETE_QUORUM_COMMITTED_FILE,
                        PREPARED,
                        TARGET,
                        FINISHED,
                    ]
                    .contains(&name.as_str())))
            {
                return Ok(None);
            }
        }
        if has_parts && original.is_none() {
            return Ok(None);
        }
        data_dirs.push(dir);
    }
    data_dirs.sort_by_key(|path| std::cmp::Reverse(path.components().count()));
    Ok(Some(ExplicitDeletePlan { data_dirs, proof_files }))
}

/// Protocol directories always use the canonical hyphenated spelling;
/// `Uuid::parse_str` also accepts simple, braced and URN forms, which can only
/// name independent child keys here.
fn canonical_uuid(name: &str) -> Option<Uuid> {
    let id = Uuid::parse_str(name).ok()?;
    (name == id.hyphenated().encode_lower(&mut Uuid::encode_buffer())).then_some(id)
}

pub(super) fn missing_marker_preserves_child_prefix(journal: &DeleteRecoveryJournal) -> bool {
    journal.original_digest.is_none()
        && journal.original_versions.is_empty()
        && journal.data_dirs.is_empty()
        && journal.target_digest.is_some()
        && !journal.requests.is_empty()
        && journal
            .requests
            .iter()
            .all(|request| request.deleted && request.version_id.is_some_and(|id| !id.is_nil()))
}

// After restoring markers, rollback removes and syncs the backup and
// target before retiring PREPARED. Recognize only that exact set of IDs.
// This permits inspection, not settlement: replay still needs the successor
// decision and the creation quorum for every marker.
fn published_marker_rollback(journal: &DeleteRecoveryJournal, current: &FileMeta) -> bool {
    if !(2..=1000).contains(&journal.requests.len())
        || current.versions.len() != journal.requests.len()
        || !journal.data_dirs.is_empty()
        || journal.bucket_incarnation.is_none_or(|id| id.is_nil())
        || !journal.original_versions.iter().any(|v| !v.deleted)
    {
        return false;
    }
    let mut ids = HashSet::with_capacity(journal.requests.len());
    for r in &journal.requests {
        if r.deleted || r.mark_deleted || r.tier_free_version() || !r.version_id.is_some_and(|id| !id.is_nil() && ids.insert(id))
        {
            return false;
        }
    }
    current.versions.iter().all(|v| {
        v.header.version_type == rustfs_filemeta::VersionType::Delete && v.header.version_id.is_some_and(|id| ids.remove(&id))
    })
}

enum RecoveryDataDirectory {
    Journal,
    Original,
    Current,
}

pub(super) fn inspection_with_markers_bounded(
    root: &Path,
    volume: &str,
    object: &str,
    transaction: Uuid,
    budget: Option<&crate::object_api::DeleteRecoveryWorkBudget>,
) -> Result<(DeleteRecoveryInspection, bool)> {
    inspection_with_discard_projection(root, volume, object, transaction, budget, None)
}

/// A legacy fingerprint includes sibling directory entries. Derive each later
/// fingerprint from the original snapshot, subtracting only the roots that
/// earlier, independently authorized plans will remove on this same disk.
#[derive(Default)]
struct LegacyDiscardProjection {
    removed: HashSet<String>,
    checks: Vec<(Uuid, DeleteRecoveryDigest)>,
}

fn inspection_with_discard_projection(
    root: &Path,
    volume: &str,
    object: &str,
    transaction: Uuid,
    budget: Option<&crate::object_api::DeleteRecoveryWorkBudget>,
    mut projection: Option<&mut LegacyDiscardProjection>,
) -> Result<(DeleteRecoveryInspection, bool)> {
    let rollback = root.join(transaction.to_string());
    #[cfg(target_os = "macos")]
    let (use_fd_relative, macos_root_fd, macos_rollback_fd) = if rollback.as_os_str().len() + 128 > os::MACOS_PATH_LIMIT {
        let root_fd = open_object_root_fd(root)?;
        let tx_name = transaction.to_string();
        let rollback_fd = match root_fd.as_ref() {
            Some(fd) => match open_macos_dir_component(fd, std::ffi::OsStr::new(&tx_name)) {
                Ok(dir) => Some(dir),
                Err(err) if err.kind() == ErrorKind::NotFound => None,
                Err(err) => return Err(to_file_error(err).into()),
            },
            None => None,
        };
        (true, root_fd, rollback_fd)
    } else {
        (false, None, None)
    };
    #[cfg(target_os = "macos")]
    let (before, prepared, target, receipt_bytes, finished_marker) = if use_fd_relative {
        let before = macos_rollback_fd
            .as_ref()
            .map(|fd| regular_bytes_at(fd, STORAGE_FORMAT_FILE_BACKUP, None))
            .transpose()?
            .flatten();
        let prepared = macos_rollback_fd
            .as_ref()
            .map(|fd| regular_bytes_at(fd, PREPARED, Some(MAX_METADATA)))
            .transpose()?
            .flatten();
        let target = macos_rollback_fd
            .as_ref()
            .map(|fd| regular_bytes_at(fd, TARGET, None))
            .transpose()?
            .flatten();
        let receipt_bytes = macos_rollback_fd
            .as_ref()
            .map(|fd| regular_bytes_at(fd, DELETE_QUORUM_COMMITTED_FILE, Some(MAX_METADATA)))
            .transpose()?
            .flatten();
        let finished_marker = macos_rollback_fd
            .as_ref()
            .map(|fd| regular_marker_at(fd, FINISHED))
            .transpose()?
            .unwrap_or(false);
        (before, prepared, target, receipt_bytes, finished_marker)
    } else {
        (
            regular_metadata_bytes(&rollback.join(STORAGE_FORMAT_FILE_BACKUP))?,
            regular_bytes(&rollback.join(PREPARED))?,
            regular_metadata_bytes(&rollback.join(TARGET))?,
            regular_bytes(&rollback.join(DELETE_QUORUM_COMMITTED_FILE))?,
            regular_marker(&rollback.join(FINISHED))?,
        )
    };
    #[cfg(not(target_os = "macos"))]
    let (before, prepared, target, receipt_bytes, finished_marker) = (
        regular_metadata_bytes(&rollback.join(STORAGE_FORMAT_FILE_BACKUP))?,
        regular_bytes(&rollback.join(PREPARED))?,
        regular_metadata_bytes(&rollback.join(TARGET))?,
        regular_bytes(&rollback.join(DELETE_QUORUM_COMMITTED_FILE))?,
        regular_marker(&rollback.join(FINISHED))?,
    );
    let receipt: Option<CommitReceipt> = receipt_bytes
        .as_deref()
        .filter(|bytes| !bytes.is_empty())
        .map(parse_commit_receipt)
        .transpose()?;
    let committed = receipt.is_some();
    let finished = finished_marker || receipt.as_ref().is_some_and(|receipt| receipt.finished);
    let journal: Option<DeleteRecoveryJournal> = prepared
        .as_deref()
        .map(serde_json::from_slice)
        .transpose()
        .map_err(|_| DiskError::FileCorrupt)?
        .or_else(|| receipt.as_ref().map(|receipt| receipt.journal.clone()));
    if receipt
        .as_ref()
        .is_some_and(|receipt| journal.as_ref() != Some(&receipt.journal))
    {
        return Err(DiskError::FileCorrupt);
    }
    if let Some(journal) = &journal
        && (journal.protocol_version != DELETE_RECOVERY_PROTOCOL_VERSION
            || journal.volume != volume
            || journal.object != object
            || journal.transaction != transaction
            || journal.transaction.is_nil()
            || journal.data_dirs.iter().any(|id| id.is_nil() || *id == transaction))
    {
        return Err(DiskError::FileCorrupt);
    }
    // A failed creation of a marker over a child named `xl.meta` did not
    // replace that directory. Older releases nevertheless left a journal.
    // Only this bound, originally absent generation may treat it as absence.
    let current_path = root.join(STORAGE_FORMAT_FILE);
    #[cfg(target_os = "macos")]
    let current = if use_fd_relative {
        use rustix::fs::{AtFlags, FileType, statat};
        let current_is_dir = macos_root_fd.as_ref().is_some_and(|fd| {
            statat(fd, STORAGE_FORMAT_FILE, AtFlags::SYMLINK_NOFOLLOW)
                .is_ok_and(|st| FileType::from_raw_mode(st.st_mode).is_dir())
        });
        if !committed
            && before.is_none()
            && (journal.as_ref().is_some_and(missing_marker_preserves_child_prefix)
                || (journal.is_none() && target.is_none() && receipt_bytes.is_none()))
            && current_is_dir
        {
            None
        } else {
            macos_root_fd
                .as_ref()
                .map(|fd| regular_bytes_at(fd, STORAGE_FORMAT_FILE, None))
                .transpose()?
                .flatten()
        }
    } else if !committed
        && before.is_none()
        && (journal.as_ref().is_some_and(missing_marker_preserves_child_prefix)
            || (journal.is_none() && target.is_none() && receipt_bytes.is_none()))
        && std::fs::symlink_metadata(&current_path).is_ok_and(|metadata| metadata.is_dir())
    {
        None
    } else {
        regular_metadata_bytes(&current_path)?
    };
    #[cfg(not(target_os = "macos"))]
    let current = if !committed
        && before.is_none()
        && (journal.as_ref().is_some_and(missing_marker_preserves_child_prefix)
            || (journal.is_none() && target.is_none() && receipt_bytes.is_none()))
        && std::fs::symlink_metadata(&current_path).is_ok_and(|metadata| metadata.is_dir())
    {
        None
    } else {
        regular_metadata_bytes(&current_path)?
    };
    let backup_digest = before.as_deref().map(digest);
    let current_digest = current.as_deref().map(digest);
    let prepared_digest = prepared.as_deref().map(digest);
    let target_digest = target.as_deref().map(digest);
    let receipt_digest = receipt_bytes.as_deref().map(digest);
    let finished = finished
        || (committed
            && prepared.is_none()
            && before.is_none()
            && target.is_none()
            && current_digest == journal.as_ref().and_then(|j| j.target_digest));
    let current_meta = current.as_deref().map(FileMeta::load).transpose()?;
    if let Some(journal) = &journal {
        if (!finished
            && journal.target_digest != target_digest
            && !(target.is_none()
                && !committed
                && before.is_none()
                && journal.original_digest.is_some()
                && (current_digest == journal.original_digest
                    || current_meta
                        .as_ref()
                        .is_some_and(|meta| published_marker_rollback(journal, meta)))))
            || target_digest.is_some_and(|hash| journal.target_digest != Some(hash))
            || backup_digest.is_some_and(|hash| journal.original_digest != Some(hash))
        {
            return Err(DiskError::FileCorrupt);
        }
        if let Some(bytes) = &target {
            FileMeta::load(bytes)?;
        }
    }
    let before_meta = before.as_deref().map(FileMeta::load).transpose()?;
    // A live reference identifies this key's directory but cannot authorize a
    // staged shard. Journal provenance also detects overlap with a later generation.
    let mut data_dirs = HashMap::new();
    if let Some(journal) = &journal {
        data_dirs.extend(journal.data_dirs.iter().map(|&id| (id, RecoveryDataDirectory::Journal)));
    }
    if let Some(meta) = &before_meta {
        for id in meta.get_data_dirs()?.into_iter().flatten() {
            data_dirs.entry(id).or_insert(RecoveryDataDirectory::Original);
        }
    }
    let mut current_references_journal_dirs = false;
    if let Some(meta) = &current_meta {
        for id in meta.get_data_dirs()?.into_iter().flatten() {
            let owner = data_dirs.entry(id).or_insert(RecoveryDataDirectory::Current);
            current_references_journal_dirs |= matches!(owner, RecoveryDataDirectory::Journal);
        }
    }
    let marker_names = [
        DELETE_DATA_DIR_MARKER_PREFIX,
        RESERVED_DELETE_DATA_DIR_MARKER_PREFIX,
        RECOVERY_DELETE_DATA_DIR_MARKER_PREFIX,
    ]
    .map(|prefix| format!("{prefix}{transaction}"));
    let mut fingerprint = Sha256::new();
    for hash in [prepared_digest, target_digest, backup_digest, current_digest, receipt_digest] {
        fingerprint.update([u8::from(hash.is_some())]);
        if let Some(hash) = hash {
            fingerprint.update(hash);
        }
    }
    fingerprint.update([u8::from(committed), u8::from(finished)]);
    let mut any_marker = false;
    let mut has_other_uuid_dir = false;
    let mut has_staged_dir = false;
    let mut descriptions = Vec::new();
    #[cfg(target_os = "macos")]
    let scanned_macos = if use_fd_relative {
        use rustix::fs::{AtFlags, Dir, FileType, statat};
        if let Some(ref root_fd) = macos_root_fd {
            let entries = Dir::new(root_fd.try_clone().map_err(to_file_error)?).map_err(|e| to_file_error(e.into()))?;
            for entry in recovery_entries_at(entries, budget) {
                let entry = entry.map_err(to_file_error)?;
                let raw_name = entry.file_name();
                let st = statat(root_fd, raw_name, AtFlags::SYMLINK_NOFOLLOW).map_err(|e| to_file_error(e.into()))?;
                let kind = FileType::from_raw_mode(st.st_mode);
                if !kind.is_file() && !kind.is_dir() {
                    return Err(DiskError::InvalidPath);
                }
                let name = raw_name.to_str().map_err(|_| DiskError::FileCorrupt)?.to_owned();
                let id = if kind.is_dir() {
                    let Some(id) = canonical_uuid(&name) else { continue };
                    Some(id)
                } else {
                    None
                };
                let is_transaction = id == Some(transaction);
                let child_dir_fd = if id.is_some() {
                    Some(open_macos_dir_component(root_fd, std::ffi::OsStr::new(&name)).map_err(to_file_error)?)
                } else {
                    None
                };
                if id.is_some_and(|id| !is_transaction && !data_dirs.contains_key(&id))
                    && let Some(ref child_fd) = child_dir_fd
                    && regular_file_exists_at(child_fd, STORAGE_FORMAT_FILE)?
                {
                    let mut marked = false;
                    for marker in &marker_names {
                        marked |= regular_marker_at(child_fd, marker)?;
                    }
                    if !marked {
                        continue;
                    }
                }
                descriptions.push((name.clone(), kind.is_dir(), u64::try_from(st.st_size).unwrap_or(0)));
                if id.is_none_or(|id| id.is_nil()) {
                    continue;
                }
                has_other_uuid_dir |= !is_transaction;
                let child_fd = child_dir_fd.as_ref().ok_or(DiskError::InvalidPath)?;
                let child_entries =
                    Dir::new(child_fd.try_clone().map_err(to_file_error)?).map_err(|e| to_file_error(e.into()))?;
                for child in recovery_entries_at(child_entries, budget) {
                    let child = child.map_err(to_file_error)?;
                    let child_raw = child.file_name();
                    let child_st = statat(child_fd, child_raw, AtFlags::SYMLINK_NOFOLLOW).map_err(|e| to_file_error(e.into()))?;
                    let kind = FileType::from_raw_mode(child_st.st_mode);
                    if !kind.is_dir() && !kind.is_file() {
                        return Err(DiskError::InvalidPath);
                    }
                    let child_name = child_raw.to_str().map_err(|_| DiskError::FileCorrupt)?.to_owned();
                    descriptions.push((
                        format!("{name}/{child_name}"),
                        kind.is_dir(),
                        u64::try_from(child_st.st_size).unwrap_or(0),
                    ));
                    any_marker = any_marker || (kind.is_file() && marker_names.contains(&child_name));
                    if !is_transaction {
                        continue;
                    }
                    if kind.is_dir() {
                        let owner = canonical_uuid(&child_name).and_then(|id| data_dirs.get(&id));
                        if !matches!(owner, Some(RecoveryDataDirectory::Journal | RecoveryDataDirectory::Original)) {
                            return Err(DiskError::FileCorrupt);
                        }
                        has_staged_dir = true;
                        let staged_fd =
                            open_macos_dir_component(child_fd, std::ffi::OsStr::new(&child_name)).map_err(to_file_error)?;
                        let staged_entries =
                            Dir::new(staged_fd.try_clone().map_err(to_file_error)?).map_err(|e| to_file_error(e.into()))?;
                        for file in recovery_entries_at(staged_entries, budget) {
                            let file = file.map_err(to_file_error)?;
                            let file_raw = file.file_name();
                            let file_st =
                                statat(&staged_fd, file_raw, AtFlags::SYMLINK_NOFOLLOW).map_err(|e| to_file_error(e.into()))?;
                            let kind = FileType::from_raw_mode(file_st.st_mode);
                            let file_name = file_raw.to_str().map_err(|_| DiskError::FileCorrupt)?.to_owned();
                            if !kind.is_file() || (!delete_recovery_part_file(&file_name) && !marker_names.contains(&file_name)) {
                                return Err(DiskError::FileCorrupt);
                            }
                            descriptions.push((
                                format!("{name}/{child_name}/{file_name}"),
                                false,
                                u64::try_from(file_st.st_size).unwrap_or(0),
                            ));
                        }
                    } else if !([
                        PREPARED,
                        TARGET,
                        FINISHED,
                        STORAGE_FORMAT_FILE_BACKUP,
                        DELETE_MARKER_ROLLBACK_FILE,
                        DELETE_QUORUM_COMMITTED_FILE,
                    ]
                    .contains(&child_name.as_str())
                        || (journal.is_none() && is_metadata_less_data_dir_entry(&child_name)))
                    {
                        return Err(DiskError::FileCorrupt);
                    }
                }
            }
        }
        true
    } else {
        false
    };
    #[cfg(not(target_os = "macos"))]
    let scanned_macos = false;
    let entries = if scanned_macos {
        None
    } else {
        match std::fs::read_dir(root) {
            Ok(entries) => Some(entries),
            Err(err) if err.kind() == ErrorKind::NotFound => None,
            Err(err) => return Err(to_file_error(err).into()),
        }
    };
    if let Some(entries) = entries {
        for entry in recovery_entries(entries, budget) {
            let entry = entry.map_err(to_file_error)?;
            let kind = entry.file_type().map_err(to_file_error)?;
            if !kind.is_file() && !kind.is_dir() {
                return Err(DiskError::InvalidPath);
            }
            let name = entry.file_name().into_string().map_err(|_| DiskError::FileCorrupt)?;
            let id = if kind.is_dir() {
                // Non-UUID prefixes belong to independent child keys.
                let Some(id) = canonical_uuid(&name) else { continue };
                Some(id)
            } else {
                None
            };
            let is_transaction = id == Some(transaction);
            if id.is_some_and(|id| !is_transaction && !data_dirs.contains_key(&id)) {
                let path = entry.path();
                // A UUID child with its own xl.meta is an independent object unless
                // this transaction also has evidence here. Keep ambiguous residue
                // in the conservative fingerprint used for legacy settlement.
                if regular_file_exists(&path.join(STORAGE_FORMAT_FILE))? {
                    let mut marked = false;
                    for marker in &marker_names {
                        marked |= regular_marker(&path.join(marker))?;
                    }
                    if !marked {
                        continue;
                    }
                }
            }
            descriptions.push((name.clone(), kind.is_dir(), entry.metadata().map_err(to_file_error)?.len()));
            if id.is_none_or(|id| id.is_nil()) {
                continue;
            }
            has_other_uuid_dir |= !is_transaction;
            for child in recovery_entries(std::fs::read_dir(entry.path()).map_err(to_file_error)?, budget) {
                let child = child.map_err(to_file_error)?;
                let kind = child.file_type().map_err(to_file_error)?;
                if !kind.is_dir() && !kind.is_file() {
                    return Err(DiskError::InvalidPath);
                }
                let child_name = child.file_name().into_string().map_err(|_| DiskError::FileCorrupt)?;
                let metadata = child.metadata().map_err(to_file_error)?;
                descriptions.push((format!("{name}/{child_name}"), kind.is_dir(), metadata.len()));
                any_marker = any_marker || (kind.is_file() && marker_names.contains(&child_name));
                if !is_transaction {
                    continue;
                }
                if kind.is_dir() {
                    let owner = canonical_uuid(&child_name).and_then(|id| data_dirs.get(&id));
                    if !matches!(owner, Some(RecoveryDataDirectory::Journal | RecoveryDataDirectory::Original)) {
                        return Err(DiskError::FileCorrupt);
                    }
                    has_staged_dir = true;
                    for file in recovery_entries(std::fs::read_dir(child.path()).map_err(to_file_error)?, budget) {
                        let file = file.map_err(to_file_error)?;
                        let kind = file.file_type().map_err(to_file_error)?;
                        let file_name = file.file_name().into_string().map_err(|_| DiskError::FileCorrupt)?;
                        if !kind.is_file() || (!delete_recovery_part_file(&file_name) && !marker_names.contains(&file_name)) {
                            return Err(DiskError::FileCorrupt);
                        }
                        descriptions.push((
                            format!("{name}/{child_name}/{file_name}"),
                            false,
                            file.metadata().map_err(to_file_error)?.len(),
                        ));
                    }
                } else if !([
                    PREPARED,
                    TARGET,
                    FINISHED,
                    STORAGE_FORMAT_FILE_BACKUP,
                    DELETE_MARKER_ROLLBACK_FILE,
                    DELETE_QUORUM_COMMITTED_FILE,
                ]
                .contains(&child_name.as_str())
                    || (journal.is_none() && is_metadata_less_data_dir_entry(&child_name)))
                {
                    return Err(DiskError::FileCorrupt);
                }
            }
        }
    }
    descriptions.sort_unstable();
    if let Some(projection) = projection.as_deref_mut() {
        let mut expected = fingerprint.clone();
        let remaining = descriptions
            .iter()
            .filter(|(name, _, _)| {
                let top = name.split_once('/').map_or(name.as_str(), |(top, _)| top);
                !projection.removed.contains(top)
            })
            .collect::<Vec<_>>();
        expected.update(serde_json::to_vec(&remaining)?);
        projection.checks.push((transaction, expected.finalize().into()));
    }
    fingerprint.update(serde_json::to_vec(&descriptions)?);
    let mut rollback_data_complete = false;
    let mut commit_data_safe = false;
    if let Some(journal) = &journal {
        rollback_data_complete = (journal.original_digest == backup_digest || current_digest == journal.original_digest)
            && (current_digest == journal.original_digest || current_digest == journal.target_digest);
        if let Some(meta) = before_meta
            .as_ref()
            .or_else(|| current_meta.as_ref().filter(|_| current_digest == journal.original_digest))
        {
            let inline: HashMap<&str, &[u8]> = if meta.data.as_slice().is_empty() {
                HashMap::new()
            } else {
                if !meta.data.version_ok() {
                    return Err(DiskError::FileCorrupt);
                }
                rmp_serde::from_slice(meta.data.after_version())?
            };
            for version in &meta.versions {
                if version.header.version_type != rustfs_filemeta::VersionType::Object {
                    continue;
                }
                let mut info = version.into_fileinfo(volume, object, true)?;
                info.hydrate_shard_integrity()?;
                if info.is_remote() {
                    continue;
                }
                if info.inline_data() {
                    let id = info.version_id.unwrap_or_default();
                    rollback_data_complete &=
                        inline.contains_key(id.to_string().as_str()) || (id.is_nil() && inline.contains_key("null"));
                    continue;
                }
                let Some(data_dir) = info.data_dir.filter(|id| !id.is_nil()) else {
                    rollback_data_complete = false;
                    continue;
                };
                let mut dir_buffer = Uuid::encode_buffer();
                let dir: &str = data_dir.hyphenated().encode_lower(&mut dir_buffer);
                #[cfg(target_os = "macos")]
                let complete = if use_fd_relative {
                    complete_part_sources_at(macos_root_fd.as_ref(), macos_rollback_fd.as_ref(), dir, &info)?
                } else {
                    complete_part_sources(&root.join(dir), &rollback.join(dir), &info)?
                };
                #[cfg(not(target_os = "macos"))]
                let complete = complete_part_sources(&root.join(dir), &rollback.join(dir), &info)?;
                rollback_data_complete &= complete;
            }
        }
        commit_data_safe = current_digest == journal.original_digest || current_digest == journal.target_digest;
        if current_digest != journal.original_digest && current_digest != journal.target_digest {
            // A later certified delete can remove the remaining metadata of
            // this committed version delete. Absence has no live references,
            // but cannot itself authorize an undecided transaction.
            commit_data_safe = (committed && current.is_none())
                || current_meta.as_ref().is_some_and(|meta| {
                    !current_references_journal_dirs
                        && !meta.versions.iter().any(|version| {
                            version
                                .header
                                .version_id
                                .is_some_and(|id| !id.is_nil() && journal.deleted_versions.contains(&id))
                        })
                });
        }
    }
    // In-place shard repair leaves a backup in the live data directory.
    // Preserve it without interpreting it as an unfinished delete.
    #[cfg(target_os = "macos")]
    let has_delete_marker_rollback = if use_fd_relative {
        macos_rollback_fd
            .as_ref()
            .map(|fd| regular_marker_at(fd, DELETE_MARKER_ROLLBACK_FILE))
            .transpose()?
            .unwrap_or(false)
    } else {
        regular_marker(&rollback.join(DELETE_MARKER_ROLLBACK_FILE))?
    };
    #[cfg(not(target_os = "macos"))]
    let has_delete_marker_rollback = regular_marker(&rollback.join(DELETE_MARKER_ROLLBACK_FILE))?;
    let no_delete_evidence = journal.is_none()
        && !any_marker
        && !has_delete_marker_rollback
        && prepared.is_none()
        && target.is_none()
        && receipt_bytes.is_none()
        && !finished;
    let live_write_backup = no_delete_evidence
        && match (current_meta.as_ref(), before_meta.as_ref()) {
            (Some(current), Some(backup)) => live_write_backup_matches(current, backup, transaction)?,
            _ => false,
        };
    // The backup of an overwritten generation stays ambiguous on this drive
    // alone; report that it is superseded so the set can decide.
    let commit_data_safe = commit_data_safe
        || (no_delete_evidence
            && !live_write_backup
            && match (current_meta.as_ref(), before_meta.as_ref()) {
                (Some(current), Some(backup)) => superseded_write_backup_matches(current, backup, transaction)?,
                _ => false,
            });
    let state = if live_write_backup {
        DeleteRecoveryState::Absent
    } else if journal.is_some() {
        if committed {
            if finished {
                DeleteRecoveryState::CommitFinished
            } else {
                DeleteRecoveryState::QuorumCommitted
            }
        } else {
            DeleteRecoveryState::NewPrepared
        }
    } else if before.is_some() || any_marker || receipt_bytes.is_some() || prepared.is_some() || target.is_some() {
        DeleteRecoveryState::LegacyAmbiguous
    } else {
        DeleteRecoveryState::Absent
    };
    let has_physical_data_dirs_or_markers = any_marker || has_other_uuid_dir || has_staged_dir;
    let explicit_delete_safe = match state {
        DeleteRecoveryState::NewPrepared if !has_physical_data_dirs_or_markers => {
            explicit_delete_referenced_data_dirs(before_meta.as_ref(), journal.as_ref(), current.is_none())?
                .is_some_and(|referenced| !referenced.contains(&transaction))
        }
        DeleteRecoveryState::LegacyAmbiguous | DeleteRecoveryState::NewPrepared => {
            let plan = explicit_delete_plan_bounded(
                root,
                transaction,
                before_meta.as_ref(),
                journal.as_ref(),
                current.is_none(),
                budget,
            )?;
            if let (Some(plan), Some(projection)) = (&plan, projection) {
                if !projection.removed.insert(transaction.to_string()) {
                    return Err(DiskError::FileCorrupt);
                }
                // Only whole top-level data directories selected by the plan may
                // disappear. Staged directories lie inside the rollback root.
                for dir in &plan.data_dirs {
                    if dir.parent() == Some(root) && dir != &rollback {
                        let name = dir.file_name().and_then(|name| name.to_str()).ok_or(DiskError::InvalidPath)?;
                        if !projection.removed.insert(name.to_owned()) {
                            return Err(DiskError::FileCorrupt);
                        }
                    }
                }
            }
            plan.is_some()
        }
        _ => false,
    };
    let mut inspection = DeleteRecoveryInspection {
        protocol_version: DELETE_RECOVERY_PROTOCOL_VERSION,
        id: DeleteTransactionId {
            object: object.to_owned(),
            transaction,
        },
        state,
        journal,
        current_digest,
        backup_digest,
        rollback_data_complete,
        commit_data_safe,
        explicit_delete_safe,
        current_versions: current_meta
            .as_ref()
            .map(|meta| {
                meta.versions
                    .iter()
                    .map(|version| generation(version.into_fileinfo(volume, object, true)?))
                    .collect::<Result<Vec<_>>>()
            })
            .transpose()?
            .unwrap_or_default(),
        fingerprint: fingerprint.finalize().into(),
    };
    inspection.commit_data_safe |= can_finish_below_markers(&inspection);
    Ok((inspection, has_physical_data_dirs_or_markers))
}

// Rolling back a later purge can put a marker above an adopted delete's
// original metadata. Only an exact source suffix permits reapplying that
// decision without replacing the newly restored markers with the old TARGET.
fn can_finish_below_markers(copy: &DeleteRecoveryInspection) -> bool {
    if copy.state != DeleteRecoveryState::QuorumCommitted {
        return false;
    }
    let Some(j) = &copy.journal else { return false };
    let [request] = j.requests.as_slice() else { return false };
    let id = request.version_id.unwrap_or_default();
    if request.deleted
        || request.mark_deleted
        || request.tier_free_version()
        || j.deleted_versions != [id]
        || !j.original_versions.iter().any(|v| v.version_id.unwrap_or_default() == id)
        || copy.current_versions.len() <= j.original_versions.len()
        || !copy.current_versions.ends_with(&j.original_versions)
    {
        return false;
    }
    copy.current_versions[..copy.current_versions.len() - j.original_versions.len()]
        .iter()
        .all(|v| v.deleted && v.version_id.is_some_and(|marker| !marker.is_nil() && marker != id))
}

pub(super) enum PreopenedDeleteDir {
    #[cfg(target_os = "linux")]
    Opened(Arc<std::fs::File>),
    #[cfg(target_os = "linux")]
    MissingOrNotDir,
    Unopened,
}

pub(super) struct PrevalidatedDeleteContext {
    pub(super) bucket_path: PathBuf,
    pub(super) file_path: PathBuf,
    pub(super) preopened_dir: PreopenedDeleteDir,
    pub(super) metadata_lock: os::MetadataMutationLockHandle,
    pub(super) volume_lock: Option<Arc<tokio::sync::RwLock<()>>>,
}

#[derive(Clone)]
struct PreparedDeleteReceiptEntry {
    bucket_path: PathBuf,
    file_path: PathBuf,
    staging_root: PathBuf,
    journal_raw: Vec<u8>,
    journal: DeleteRecoveryJournal,
    sole_transaction: bool,
    had_old_data_dir: bool,
    prepared_synced: bool,
    rollback_dir_fd: Option<Arc<std::fs::File>>,
    // Stage 1's directory scan consumes this FD's directory stream (`f_pos` at EOF);
    // downstream stages must only use it for `*at` operations and `fsync`, never re-scanning.
    file_path_dir: Option<Arc<std::fs::File>>,
    metadata_lock: os::MetadataMutationLockHandle,
    volume_lock: Arc<tokio::sync::RwLock<()>>,
}

#[derive(Clone)]
struct PublishedDeleteReceiptEntry {
    bucket_path: PathBuf,
    file_path: PathBuf,
    staging_root: PathBuf,
    journal_raw: Vec<u8>,
    had_old_data_dir: bool,
    rollback_dir_fd: Option<Arc<std::fs::File>>,
    // Stage 1's directory scan consumes this FD's directory stream (`f_pos` at EOF);
    // downstream stages must only use it for `*at` operations and `fsync`, never re-scanning.
    file_path_dir: Option<Arc<std::fs::File>>,
    metadata_lock: os::MetadataMutationLockHandle,
    volume_lock: Arc<tokio::sync::RwLock<()>>,
    receipt_namespace_lock: os::NamespaceMutationLockHandle,
}

pub(crate) type PreparedDeletePublishEntry = (DeleteRecoveryJournal, bool, bool, Option<LocalPublishedDeleteState>);

pub(crate) struct PreparedDeleteBatchPublishOutcome {
    pub results: Vec<Option<PreparedDeletePublishEntry>>,
    pub work_limit_exceeded: bool,
}

pub(crate) struct PreparedDeleteBatchFinalizeOutcome {
    pub results: Vec<bool>,
    pub work_limit_exceeded: bool,
}

const PREPARED_DELETE_BATCH_CONCURRENCY: usize = 8;

fn prepared_delete_batch_concurrency<'a>(objects: impl ExactSizeIterator<Item = &'a str>) -> usize {
    if !cfg!(any(target_os = "linux", target_os = "macos")) || objects.len() < 2 {
        return 1;
    }
    let mut names = HashSet::with_capacity(objects.len());
    for name in objects {
        #[cfg(target_os = "macos")]
        if !name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'/' | b'.' | b'-' | b'_'))
        {
            return 1;
        }
        if name.split('/').any(|segment| matches!(segment, "" | "." | "..")) || !names.insert(name) {
            return 1;
        }
    }
    for name in &names {
        for (separator, _) in name.match_indices('/') {
            if names.contains(&name[..separator]) {
                return 1;
            }
        }
    }
    PREPARED_DELETE_BATCH_CONCURRENCY
}

/// Holds the per-disk Stage 2 published receipt entry across the Stage 2 -> Stage 3
/// quorum check in `SetDisks::publish_delete_commit` so Stage 3 can consume it directly
/// without inserting/removing from `PUBLISHED_DELETE_RECEIPTS` or recomputing paths.
/// No lock or lease is held across the cross-disk barrier. If dropped without running
/// Stage 3, caches `entry` in `PUBLISHED_DELETE_RECEIPTS`.
pub(crate) struct LocalPublishedDeleteState {
    rollback: PathBuf,
    entry: Option<PublishedDeleteReceiptEntry>,
}

impl Drop for LocalPublishedDeleteState {
    fn drop(&mut self) {
        if let Some(entry) = self.entry.take() {
            put_published_delete_receipt(&self.rollback, entry);
        }
    }
}

#[cfg(any(unix, test))]
fn read_stream_with_stack_fast_path<R: std::io::Read>(reader: &mut R) -> std::io::Result<Vec<u8>> {
    let mut stack = [0u8; 8192];
    let mut filled = 0usize;
    while filled < stack.len() {
        match reader.read(&mut stack[filled..]) {
            Ok(0) => {
                let mut out = Vec::new();
                out.try_reserve_exact(filled)?;
                out.extend_from_slice(&stack[..filled]);
                return Ok(out);
            }
            Ok(n) => filled += n,
            Err(err) if err.kind() == ErrorKind::Interrupted => continue,
            Err(err) => return Err(err),
        }
    }
    let mut buf = Vec::new();
    buf.try_reserve(stack.len())?;
    buf.extend_from_slice(&stack);
    reader.read_to_end(&mut buf)?;
    Ok(buf)
}

fn read_child_regular_bytes(
    parent_fd: Option<&std::fs::File>,
    child_name: &str,
    fallback_path: &Path,
) -> std::io::Result<Vec<u8>> {
    #[cfg(unix)]
    if let Some(dir) = parent_fd {
        use rustix::fs::{Mode, OFlags, openat};
        let fd = openat(dir, child_name, OFlags::RDONLY | OFlags::CLOEXEC, Mode::empty()).map_err(std::io::Error::from)?;
        let mut file = std::fs::File::from(fd);
        return read_stream_with_stack_fast_path(&mut file);
    }
    #[cfg(not(unix))]
    let _ = (parent_fd, child_name);
    std::fs::read(fallback_path)
}

fn stage_recovery_file(root: &Path, bytes: &[u8], sync: bool, io: &Worker) -> std::io::Result<tempfile::NamedTempFile> {
    let mut file = match tempfile::NamedTempFile::new_in(root) {
        Err(err) if err.kind() == ErrorKind::NotFound => {
            std::fs::create_dir_all(root)?;
            tempfile::NamedTempFile::new_in(root)?
        }
        result => result?,
    };
    std::io::Write::write_all(file.as_file_mut(), bytes)?;
    if sync && !bytes.is_empty() {
        io.barrier(DeleteBarrier::File, || file.as_file().sync_data())?;
    }
    Ok(file)
}

fn create_and_write_child_file_in_dir(
    parent_fd: Option<&std::fs::File>,
    child_name: &str,
    fallback_dir: &Path,
    bytes: &[u8],
) -> std::io::Result<std::fs::File> {
    #[cfg(unix)]
    if let Some(dir) = parent_fd {
        use rustix::fs::{Mode, OFlags, openat};
        let fd = openat(
            dir,
            child_name,
            OFlags::WRONLY | OFlags::CREATE | OFlags::TRUNC | OFlags::CLOEXEC,
            Mode::from_raw_mode(0o666),
        )
        .map_err(std::io::Error::from)?;
        let mut file = std::fs::File::from(fd);
        std::io::Write::write_all(&mut file, bytes)?;
        return Ok(file);
    }
    #[cfg(not(unix))]
    let _ = parent_fd;
    let mut file = std::fs::File::create(fallback_dir.join(child_name))?;
    std::io::Write::write_all(&mut file, bytes)?;
    Ok(file)
}

fn link_child_files_in_dirs(
    src_dir_fd: Option<&std::fs::File>,
    src_name: &str,
    src_fallback_dir: &Path,
    dst_dir_fd: Option<&std::fs::File>,
    dst_name: &str,
    dst_fallback_dir: &Path,
) -> std::io::Result<()> {
    #[cfg(unix)]
    if let (Some(s_fd), Some(d_fd)) = (src_dir_fd, dst_dir_fd) {
        return rustix::fs::linkat(s_fd, src_name, d_fd, dst_name, rustix::fs::AtFlags::empty()).map_err(std::io::Error::from);
    }
    #[cfg(not(unix))]
    let _ = (src_dir_fd, dst_dir_fd);
    std::fs::hard_link(src_fallback_dir.join(src_name), dst_fallback_dir.join(dst_name))
}

#[cfg(unix)]
fn link_from_dir_fd(
    src_dir_fd: Option<&std::fs::File>,
    src_name: &str,
    src_fallback: &Path,
    dst_path: &Path,
) -> std::io::Result<()> {
    if let Some(s_fd) = src_dir_fd {
        return rustix::fs::linkat(s_fd, src_name, rustix::fs::CWD, dst_path, rustix::fs::AtFlags::empty())
            .map_err(std::io::Error::from);
    }
    std::fs::hard_link(src_fallback, dst_path)
}

#[cfg(not(unix))]
fn link_from_dir_fd(
    _src_dir_fd: Option<&std::fs::File>,
    _src_name: &str,
    src_fallback: &Path,
    dst_path: &Path,
) -> std::io::Result<()> {
    std::fs::hard_link(src_fallback, dst_path)
}

#[cfg(unix)]
pub(super) fn rename_into_dir_fd(
    src_path: &Path,
    dst_dir_fd: Option<&std::fs::File>,
    dst_name: &str,
    dst_fallback: &Path,
) -> std::io::Result<()> {
    if let Some(d_fd) = dst_dir_fd {
        return rustix::fs::renameat(rustix::fs::CWD, src_path, d_fd, dst_name).map_err(std::io::Error::from);
    }
    std::fs::rename(src_path, dst_fallback)
}

#[cfg(not(unix))]
pub(super) fn rename_into_dir_fd(
    src_path: &Path,
    _dst_dir_fd: Option<&std::fs::File>,
    _dst_name: &str,
    dst_fallback: &Path,
) -> std::io::Result<()> {
    std::fs::rename(src_path, dst_fallback)
}

fn child_regular_file_exists_in_dir(dir_fd: Option<&std::fs::File>, child_name: &str, fallback_dir: &Path) -> bool {
    #[cfg(unix)]
    if let Some(d_fd) = dir_fd {
        return rustix::fs::statat(d_fd, child_name, rustix::fs::AtFlags::SYMLINK_NOFOLLOW)
            .is_ok_and(|st| (st.st_mode & libc::S_IFMT) == libc::S_IFREG);
    }
    #[cfg(not(unix))]
    let _ = dir_fd;
    std::fs::symlink_metadata(fallback_dir.join(child_name)).is_ok_and(|m| m.file_type().is_file())
}

#[cfg(unix)]
pub(super) fn unlink_child_file(dir_fd: Option<&std::fs::File>, child_name: &str, fallback_path: &Path) -> std::io::Result<()> {
    if let Some(d_fd) = dir_fd {
        return rustix::fs::unlinkat(d_fd, child_name, rustix::fs::AtFlags::empty()).map_err(std::io::Error::from);
    }
    std::fs::remove_file(fallback_path)
}

#[cfg(not(unix))]
pub(super) fn unlink_child_file(_dir_fd: Option<&std::fs::File>, _child_name: &str, fallback_path: &Path) -> std::io::Result<()> {
    std::fs::remove_file(fallback_path)
}

#[cfg(unix)]
fn rmdir_child_dir(dir_fd: Option<&std::fs::File>, child_name: &str, fallback_path: &Path) -> std::io::Result<()> {
    if let Some(d_fd) = dir_fd {
        return rustix::fs::unlinkat(d_fd, child_name, rustix::fs::AtFlags::REMOVEDIR).map_err(std::io::Error::from);
    }
    std::fs::remove_dir(fallback_path)
}

#[cfg(not(unix))]
fn rmdir_child_dir(_dir_fd: Option<&std::fs::File>, _child_name: &str, fallback_path: &Path) -> std::io::Result<()> {
    std::fs::remove_dir(fallback_path)
}

enum ChildEntryKind {
    Directory,
    Symlink,
    Other,
}

fn stat_child_entry_kind(
    parent_fd: Option<&std::fs::File>,
    child_name: &str,
    fallback_path: &Path,
) -> std::io::Result<Option<ChildEntryKind>> {
    #[cfg(unix)]
    if let Some(dir_fd) = parent_fd {
        use rustix::fs::{AtFlags, FileType, statat};
        return match statat(dir_fd, child_name, AtFlags::SYMLINK_NOFOLLOW) {
            Ok(st) => Ok(Some(match FileType::from_raw_mode(st.st_mode) {
                FileType::Directory => ChildEntryKind::Directory,
                FileType::Symlink => ChildEntryKind::Symlink,
                _ => ChildEntryKind::Other,
            })),
            Err(rustix::io::Errno::NOENT) => Ok(None),
            Err(err) => Err(err.into()),
        };
    }
    #[cfg(not(unix))]
    let _ = (parent_fd, child_name);
    match std::fs::symlink_metadata(fallback_path) {
        Ok(meta) => Ok(Some(if meta.file_type().is_dir() {
            ChildEntryKind::Directory
        } else if meta.file_type().is_symlink() {
            ChildEntryKind::Symlink
        } else {
            ChildEntryKind::Other
        })),
        Err(err) if err.kind() == ErrorKind::NotFound => Ok(None),
        Err(err) => Err(err),
    }
}

fn child_dir_has_entry(
    parent_fd: Option<&std::fs::File>,
    child_dir_name: &str,
    entry_name: &str,
    fallback_dir: &Path,
) -> Result<bool> {
    #[cfg(unix)]
    if let Some(dir_fd) = parent_fd {
        use rustix::fs::{AtFlags, FileType, Mode, OFlags, openat, statat};
        use rustix::io::Errno;
        let child_fd = match openat(
            dir_fd,
            child_dir_name,
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        ) {
            Ok(fd) => std::fs::File::from(fd),
            Err(Errno::NOENT) => return Ok(false),
            Err(Errno::LOOP) => return Err(DiskError::InvalidPath),
            Err(Errno::NOTDIR) => {
                return match statat(dir_fd, child_dir_name, AtFlags::SYMLINK_NOFOLLOW) {
                    Ok(st) if FileType::from_raw_mode(st.st_mode) == FileType::Symlink => Err(DiskError::InvalidPath),
                    Ok(_) | Err(Errno::NOENT) => Ok(false),
                    Err(err) => Err(to_file_error(err.into()).into()),
                };
            }
            Err(err) => return Err(to_file_error(err.into()).into()),
        };
        return match statat(&child_fd, entry_name, AtFlags::SYMLINK_NOFOLLOW) {
            Ok(_) => Ok(true),
            Err(Errno::NOENT) => Ok(false),
            Err(err) => Err(to_file_error(err.into()).into()),
        };
    }
    #[cfg(not(unix))]
    let _ = (parent_fd, child_dir_name);
    match std::fs::symlink_metadata(fallback_dir.join(entry_name)) {
        Ok(_) => Ok(true),
        Err(err) if matches!(err.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory) => Ok(false),
        Err(err) => Err(to_file_error(err).into()),
    }
}

#[cfg(unix)]
fn remove_dir_contents_at_fd(dir_fd: &std::fs::File) -> std::io::Result<()> {
    use rustix::fs::{AtFlags, Dir, FileType, Mode, OFlags, openat, statat, unlinkat};
    use rustix::io::Errno;
    use std::ffi::CString;

    let mut entries = Dir::new(dir_fd.try_clone()?).map_err(std::io::Error::from)?;
    let mut children = Vec::new();
    for entry in &mut entries {
        let entry = entry.map_err(std::io::Error::from)?;
        let raw_name = entry.file_name();
        if matches!(raw_name.to_bytes(), b"." | b"..") {
            continue;
        }
        let kind = match entry.file_type() {
            FileType::Unknown => match statat(dir_fd, raw_name, AtFlags::SYMLINK_NOFOLLOW) {
                Ok(st) => FileType::from_raw_mode(st.st_mode),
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
                    let child = std::fs::File::from(child_fd);
                    remove_dir_contents_at_fd(&child)?;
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

fn remove_child_dir_all_if_exists(
    parent_fd: Option<&std::fs::File>,
    child_name: &str,
    fallback_path: &Path,
) -> std::io::Result<()> {
    #[cfg(unix)]
    if let Some(dir_fd) = parent_fd {
        use rustix::fs::{AtFlags, Mode, OFlags, openat, unlinkat};
        use rustix::io::Errno;
        let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
        return match openat(dir_fd, child_name, flags, Mode::empty()) {
            Ok(child_fd) => {
                let child = std::fs::File::from(child_fd);
                remove_dir_contents_at_fd(&child)?;
                drop(child);
                match unlinkat(dir_fd, child_name, AtFlags::REMOVEDIR) {
                    Ok(()) | Err(Errno::NOENT) => Ok(()),
                    Err(err) => Err(err.into()),
                }
            }
            Err(Errno::NOENT) => Ok(()),
            Err(Errno::NOTDIR | Errno::LOOP) => match unlinkat(dir_fd, child_name, AtFlags::empty()) {
                Ok(()) | Err(Errno::NOENT) => Ok(()),
                Err(err) => Err(err.into()),
            },
            Err(err) => Err(err.into()),
        };
    }
    #[cfg(not(unix))]
    let _ = (parent_fd, child_name);
    match std::fs::remove_dir_all(fallback_path) {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == ErrorKind::NotFound => Ok(()),
        Err(err) => Err(err),
    }
}

const PREPARED_DELETE_RECEIPTS_PER_SHARD: usize = 64;

static PREPARED_DELETE_RECEIPTS: std::sync::LazyLock<os::ShardedPathCache<PreparedDeleteReceiptEntry>> =
    std::sync::LazyLock::new(|| os::ShardedPathCache::new(PREPARED_DELETE_RECEIPTS_PER_SHARD));

static PUBLISHED_DELETE_RECEIPTS: std::sync::LazyLock<os::ShardedPathCache<PublishedDeleteReceiptEntry>> =
    std::sync::LazyLock::new(|| os::ShardedPathCache::new(PREPARED_DELETE_RECEIPTS_PER_SHARD));

fn put_prepared_delete_receipt(rollback: impl AsRef<Path>, entry: PreparedDeleteReceiptEntry) {
    PREPARED_DELETE_RECEIPTS.insert(rollback.as_ref(), entry);
}

fn take_prepared_delete_receipt(rollback: &Path) -> Option<PreparedDeleteReceiptEntry> {
    PREPARED_DELETE_RECEIPTS.remove(rollback)
}

fn put_published_delete_receipt(rollback: impl AsRef<Path>, entry: PublishedDeleteReceiptEntry) {
    PUBLISHED_DELETE_RECEIPTS.insert(rollback.as_ref(), entry);
}

fn take_published_delete_receipt(rollback: &Path) -> Option<PublishedDeleteReceiptEntry> {
    PUBLISHED_DELETE_RECEIPTS.remove(rollback)
}

pub(super) fn clear_delete_receipts_under(io_root: &Path, root: &Path) {
    for prefix in [io_root, root] {
        PREPARED_DELETE_RECEIPTS.retain_outside_prefix(prefix);
        PUBLISHED_DELETE_RECEIPTS.retain_outside_prefix(prefix);
    }
}

#[cfg(unix)]
fn open_child_dir_fd(parent_fd: Option<&std::fs::File>, child_name: &str, fallback_path: &Path) -> Option<std::fs::File> {
    if let Some(p_fd) = parent_fd {
        use rustix::fs::{Mode, OFlags, openat};
        return openat(
            p_fd,
            child_name,
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        )
        .ok()
        .map(std::fs::File::from);
    }
    open_dir_fd(fallback_path).ok()
}

#[cfg(not(unix))]
fn open_child_dir_fd(_parent_fd: Option<&std::fs::File>, _child_name: &str, _fallback_path: &Path) -> Option<std::fs::File> {
    None
}

fn rename_in_same_dir_fd_in_dir(
    dir_fd: Option<&std::fs::File>,
    src_name: &str,
    dst_name: &str,
    fallback_dir: &Path,
) -> std::io::Result<()> {
    #[cfg(unix)]
    if let Some(d_fd) = dir_fd {
        return rustix::fs::renameat(d_fd, src_name, d_fd, dst_name).map_err(std::io::Error::from);
    }
    #[cfg(not(unix))]
    let _ = dir_fd;
    std::fs::rename(fallback_dir.join(src_name), fallback_dir.join(dst_name))
}

#[cfg(any(target_os = "linux", all(unix, test)))]
fn dirent_is_dir<F>(ft: rustix::fs::FileType, stat_fn: F) -> Result<bool>
where
    F: FnOnce() -> Result<rustix::fs::FileType>,
{
    let resolved = match ft {
        rustix::fs::FileType::Unknown => stat_fn()?,
        other => other,
    };
    Ok(resolved == rustix::fs::FileType::Directory)
}

#[cfg(target_os = "linux")]
fn stat_dirent_type_at(dir_fd: &std::fs::File, name: &std::ffi::CStr) -> Result<rustix::fs::FileType> {
    use rustix::fs::{AtFlags, FileType, statat};
    let st = statat(dir_fd, name, AtFlags::SYMLINK_NOFOLLOW)
        .map_err(|err| DiskError::from(to_file_error(std::io::Error::from(err))))?;
    Ok(FileType::from_raw_mode(st.st_mode))
}

#[cfg(all(test, any(target_os = "linux", target_os = "macos")))]
std::thread_local! {
    static FORCE_RAW_DIR_DT_UNKNOWN: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

#[derive(Debug, PartialEq, Eq)]
struct DeleteObjectDirScanOutcome {
    predecessors: BTreeSet<Uuid>,
    sole_transaction: bool,
    destination_exists: bool,
    old_data_dir_exists: bool,
    scanned_file_path: bool,
}

// A broken symlink or an unreadable witness cannot prove the directory is plain.
fn backup_absent(dir: &Path) -> bool {
    std::fs::symlink_metadata(dir.join(STORAGE_FORMAT_FILE_BACKUP)).is_err_and(|error| error.kind() == ErrorKind::NotFound)
}

/// Scans the object directory during Stage 1 delete preparation.
///
/// Precondition: when `file_path_dir` is `Some` on Linux, its directory stream offset (`f_pos`)
/// must be at the start of the directory (`0`). Postcondition: `file_path_dir`'s directory stream
/// is consumed to EOF and must not be scanned again without rewinding or reopening.
#[allow(clippy::too_many_arguments)]
fn scan_delete_object_dir_entries(
    file_path_dir: Option<&std::fs::File>,
    file_path: &Path,
    volume_str: &str,
    object_str: &str,
    transaction: Uuid,
    incarnation: Option<Uuid>,
    old_dir: Option<Uuid>,
    original_versions: &[crate::disk::DeleteRecoveryVersionIdentity],
    budget: Option<&crate::object_api::DeleteRecoveryWorkBudget>,
    max_entries: usize,
) -> Result<DeleteObjectDirScanOutcome> {
    #[cfg(not(target_os = "linux"))]
    let _ = file_path_dir;

    let mut predecessors = BTreeSet::new();
    let mut sole_transaction = true;
    let mut destination_exists = false;
    let mut old_data_dir_exists = false;
    let mut scanned_file_path = false;

    let mut inspect_entry = |visited: usize, name_bytes: &[u8], is_dir_fn: &mut dyn FnMut() -> Result<bool>| -> Result<()> {
        if visited >= max_entries {
            return Err(DiskError::DiskOngoingReq);
        }
        let Ok(name_str) = std::str::from_utf8(name_bytes) else {
            sole_transaction = false;
            return Ok(());
        };
        let Some(id) = Uuid::parse_str(name_str).ok().filter(|id| !id.is_nil()) else {
            return Ok(());
        };
        if id == transaction {
            destination_exists = true;
            return Ok(());
        }
        if !is_dir_fn()? {
            return Err(DiskError::InvalidPath);
        }
        let is_canonical_hyphenated = name_str == id.hyphenated().to_string();
        if old_dir == Some(id) && is_canonical_hyphenated {
            old_data_dir_exists = true;
        }
        let dir_path = file_path.join(name_str);
        #[cfg(target_os = "macos")]
        let (prepared, receipt, has_backup) = if dir_path.as_os_str().len() + 80 > os::MACOS_PATH_LIMIT {
            let root_fd = open_object_root_fd(file_path)?;
            let child_fd = match root_fd.as_ref() {
                Some(fd) => match open_macos_dir_component(fd, std::ffi::OsStr::new(name_str)) {
                    Ok(dir) => Some(dir),
                    Err(err) if err.kind() == ErrorKind::NotFound => None,
                    Err(err) => return Err(to_file_error(err).into()),
                },
                None => None,
            };
            let prepared = child_fd
                .as_ref()
                .map(|fd| regular_bytes_at(fd, PREPARED, Some(MAX_METADATA)))
                .transpose()?
                .flatten();
            let receipt = child_fd
                .as_ref()
                .map(|fd| regular_bytes_at(fd, DELETE_QUORUM_COMMITTED_FILE, Some(MAX_METADATA)))
                .transpose()?
                .flatten();
            let has_backup = child_fd.as_ref().is_some_and(|fd| {
                !matches!(
                    rustix::fs::statat(fd, STORAGE_FORMAT_FILE_BACKUP, rustix::fs::AtFlags::SYMLINK_NOFOLLOW),
                    Err(rustix::io::Errno::NOENT)
                )
            });
            (prepared, receipt, has_backup)
        } else {
            (
                regular_bytes(&dir_path.join(PREPARED))?,
                regular_bytes(&dir_path.join(DELETE_QUORUM_COMMITTED_FILE))?,
                !backup_absent(&dir_path),
            )
        };
        #[cfg(not(target_os = "macos"))]
        let (prepared, receipt, has_backup) = (
            regular_bytes(&dir_path.join(PREPARED))?,
            regular_bytes(&dir_path.join(DELETE_QUORUM_COMMITTED_FILE))?,
            !backup_absent(&dir_path),
        );
        // Even a retired directory may hold a separately discoverable write backup.
        if sole_transaction && is_canonical_hyphenated {
            let is_plain_data_dir = (old_dir == Some(id) || original_versions.iter().any(|v| v.data_dir == Some(id)))
                && prepared.is_none()
                && receipt.is_none()
                && !has_backup;
            if !is_plain_data_dir {
                sole_transaction = false;
            }
        }
        let mut records = Vec::new();
        if let Some(bytes) = prepared {
            records.push(serde_json::from_slice::<DeleteRecoveryJournal>(&bytes).map_err(|_| DiskError::FileCorrupt)?);
        }
        if let Some(bytes) = receipt.filter(|bytes| !bytes.is_empty()) {
            records.push(parse_commit_receipt(&bytes)?.journal);
        }
        for record in records {
            if record.protocol_version != DELETE_RECOVERY_PROTOCOL_VERSION
                || record.volume != volume_str
                || record.object != object_str
                || record.transaction != id
                || incarnation.zip(record.bucket_incarnation).is_some_and(|(a, b)| a != b)
                || record.predecessors.iter().any(|before| before.is_nil() || *before == id)
            {
                return Err(DiskError::FileCorrupt);
            }
            predecessors.insert(id);
        }
        Ok(())
    };

    #[cfg(target_os = "linux")]
    if let Some(dir_fd) = file_path_dir {
        #[cfg(debug_assertions)]
        if let Ok(pos) = rustix::fs::seek(dir_fd, rustix::fs::SeekFrom::Current(0)) {
            debug_assert_eq!(pos, 0, "file_path_dir passed to scan_delete_object_dir_entries must have f_pos == 0");
        }
        scanned_file_path = true;
        let mut raw_buf = [std::mem::MaybeUninit::<u8>::uninit(); 4096];
        let mut raw_dir = rustix::fs::RawDir::new(dir_fd, &mut raw_buf);
        let mut visited = 0usize;
        loop {
            let Some(entry_res) = raw_dir.next() else {
                if let Some(budget) = budget {
                    budget.reserve(1)?;
                }
                break;
            };
            let entry = match entry_res {
                Ok(entry) => entry,
                Err(err) => {
                    if let Some(budget) = budget {
                        budget.reserve(1)?;
                    }
                    if visited >= max_entries {
                        return Err(DiskError::DiskOngoingReq);
                    }
                    return Err(to_file_error(std::io::Error::from(err)).into());
                }
            };
            let name_cstr = entry.file_name();
            let name_bytes = name_cstr.to_bytes();
            if name_bytes == b"." || name_bytes == b".." {
                continue;
            }
            if let Some(budget) = budget {
                budget.reserve(1)?;
            }
            #[cfg(test)]
            let entry_ft = if FORCE_RAW_DIR_DT_UNKNOWN.with(std::cell::Cell::get) {
                rustix::fs::FileType::Unknown
            } else {
                entry.file_type()
            };
            #[cfg(not(test))]
            let entry_ft = entry.file_type();
            inspect_entry(visited, name_bytes, &mut || {
                dirent_is_dir(entry_ft, || stat_dirent_type_at(dir_fd, name_cstr))
            })?;
            visited += 1;
        }
        return Ok(DeleteObjectDirScanOutcome {
            predecessors,
            sole_transaction,
            destination_exists,
            old_data_dir_exists,
            scanned_file_path,
        });
    }

    if let Ok(entries) = std::fs::read_dir(file_path) {
        scanned_file_path = true;
        for (visited, entry) in recovery_entries(entries, budget).enumerate() {
            if visited >= max_entries {
                return Err(DiskError::DiskOngoingReq);
            }
            let entry = entry.map_err(to_file_error)?;
            let file_name = entry.file_name();
            inspect_entry(visited, file_name.as_encoded_bytes(), &mut || {
                Ok(entry.file_type().map_err(to_file_error)?.is_dir())
            })?;
        }
    }

    Ok(DeleteObjectDirScanOutcome {
        predecessors,
        sole_transaction,
        destination_exists,
        old_data_dir_exists,
        scanned_file_path,
    })
}

#[cfg(unix)]
fn open_dir_fd(path: &Path) -> std::io::Result<std::fs::File> {
    use rustix::fs::{Mode, OFlags, open};
    open(
        path,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )
    .map(std::fs::File::from)
    .map_err(std::io::Error::from)
}

fn format_commit_receipt_bytes(journal_raw: &[u8], finished: bool) -> Vec<u8> {
    let suffix: &[u8] = if finished {
        b",\"finished\":true}"
    } else {
        b",\"finished\":false}"
    };
    let mut out = Vec::with_capacity(11 + journal_raw.len() + suffix.len());
    out.extend_from_slice(b"{\"journal\":");
    out.extend_from_slice(journal_raw);
    out.extend_from_slice(suffix);
    out
}

impl LocalDisk {
    // Native MPU source closure has its own conditional protocol. Generic
    // object recovery must never restore its head or acquire SourceRW under
    // an already-owned object metadata lease.
    fn reject_multipart_delete_recovery_mutation(&self, volume: &str, object: &str) -> Result<()> {
        multipart_staging::reject_noncanonical_scope(&self.root, self.io_root(), volume, object)?;
        if volume == RUSTFS_META_MULTIPART_BUCKET {
            return Err(DiskError::ConditionalDeleteConflict);
        }
        Ok(())
    }

    async fn delete_recovery_predecessors(
        &self,
        volume: &str,
        object: &str,
        transaction: Uuid,
        incarnation: Option<Uuid>,
        owner: Option<Arc<dyn Send + Sync>>,
    ) -> Result<Vec<Uuid>> {
        let root = self.io_get_object_path(volume, object)?;
        let volume = volume.to_owned();
        let object = object.to_owned();
        let lease = os::acquire_namespace_observation_lease(&root, owner).await;
        let recovery_scope = recovery_operation_scope();
        os::run_blocking_namespace_operation(lease, move || {
            Ok((|| {
                let entries = match std::fs::read_dir(&root) {
                    Ok(entries) => entries,
                    Err(err) if err.kind() == ErrorKind::NotFound => return Ok(Vec::new()),
                    Err(err) => return Err(to_file_error(err).into()),
                };
                let mut predecessors = BTreeSet::new();
                let mut visited = 0usize;
                for entry in recovery_entries(entries, recovery_scope.as_ref().map(|scope| scope.budget.as_ref())) {
                    visited += 1;
                    if visited > 65536 {
                        return Err(DiskError::DiskOngoingReq);
                    }
                    let entry = entry.map_err(to_file_error)?;
                    let Some(id) = entry
                        .file_name()
                        .to_str()
                        .and_then(|name| Uuid::parse_str(name).ok())
                        .filter(|id| !id.is_nil() && *id != transaction)
                    else {
                        continue;
                    };
                    if !entry.file_type().map_err(to_file_error)?.is_dir() {
                        return Err(DiskError::InvalidPath);
                    }
                    let entry_path = entry.path();
                    #[cfg(target_os = "macos")]
                    let (prepared, receipt) = if entry_path.as_os_str().len() + 80 > os::MACOS_PATH_LIMIT {
                        let root_fd = open_object_root_fd(&root)?;
                        let child_fd = match root_fd.as_ref() {
                            Some(fd) => match open_macos_dir_component(fd, &entry.file_name()) {
                                Ok(dir) => Some(dir),
                                Err(err) if err.kind() == ErrorKind::NotFound => None,
                                Err(err) => return Err(to_file_error(err).into()),
                            },
                            None => None,
                        };
                        (
                            child_fd
                                .as_ref()
                                .map(|fd| regular_bytes_at(fd, PREPARED, Some(MAX_METADATA)))
                                .transpose()?
                                .flatten(),
                            child_fd
                                .as_ref()
                                .map(|fd| regular_bytes_at(fd, DELETE_QUORUM_COMMITTED_FILE, Some(MAX_METADATA)))
                                .transpose()?
                                .flatten(),
                        )
                    } else {
                        (
                            regular_bytes(&entry_path.join(PREPARED))?,
                            regular_bytes(&entry_path.join(DELETE_QUORUM_COMMITTED_FILE))?,
                        )
                    };
                    #[cfg(not(target_os = "macos"))]
                    let (prepared, receipt) = (
                        regular_bytes(&entry_path.join(PREPARED))?,
                        regular_bytes(&entry_path.join(DELETE_QUORUM_COMMITTED_FILE))?,
                    );
                    let mut records = Vec::new();
                    if let Some(bytes) = prepared {
                        records
                            .push(serde_json::from_slice::<DeleteRecoveryJournal>(&bytes).map_err(|_| DiskError::FileCorrupt)?);
                    }
                    if let Some(bytes) = receipt.filter(|bytes| !bytes.is_empty()) {
                        records.push(parse_commit_receipt(&bytes)?.journal);
                    }
                    for record in records {
                        if record.protocol_version != DELETE_RECOVERY_PROTOCOL_VERSION
                            || record.volume != volume
                            || record.object != object
                            || record.transaction != id
                            || (incarnation.is_some()
                                && record.bucket_incarnation.is_some()
                                && record.bucket_incarnation != incarnation)
                            || record.predecessors.iter().any(|before| before.is_nil() || *before == id)
                        {
                            return Err(DiskError::FileCorrupt);
                        }
                        predecessors.insert(id);
                    }
                }
                Ok(predecessors.into_iter().collect())
            })())
        })
        .await
        .map_err(to_file_error)?
    }
    pub(crate) async fn lock_delete_discovery_bucket(&self, volume: &str) -> Result<Arc<os::NamespaceMutationLease>> {
        if !safe_path(volume, false) || volume.contains('/') {
            return Err(DiskError::InvalidPath);
        }
        let path = build_local_disk_bucket_path(self.io_root(), volume);
        Ok(os::acquire_namespace_observation_lease(&path, None).await)
    }

    pub(in crate::disk) fn advance_background_delete_discovery(
        &self,
        volume: &str,
        session: Option<DiscoverySession>,
        limit: u32,
        cancel: &tokio_util::sync::CancellationToken,
        retired: &tokio_util::sync::CancellationToken,
    ) -> Result<(Vec<DeleteTransactionId>, Option<DiscoverySession>)> {
        if retired.is_cancelled() {
            return Err(DiskError::DiskNotFound);
        }
        if cancel.is_cancelled() {
            return Ok((Vec::new(), session));
        }
        let path = self.delete_discovery_path(volume, None)?;
        let session = match session {
            Some(session) => session,
            None => self.new_delete_discovery_session(volume, None, &path)?,
        };
        self.validate_delete_discovery_owner(&session)?;
        let (transactions, session, complete) = session.advance_background(limit, cancel, retired)?;
        if retired.is_cancelled() {
            return Err(DiskError::DiskNotFound);
        }
        Ok((transactions, (!complete).then_some(session)))
    }

    pub(in crate::disk) fn reserve_public_delete_discovery(
        &self,
        volume: &str,
        prefix: &str,
        cursor: Option<DeleteRecoveryCursor>,
        limit: u32,
    ) -> Result<PublicDeleteDiscoveryPage> {
        if !safe_path(volume, false) || volume.contains('/') {
            return Err(DiskError::InvalidPath);
        }
        let resumed = cursor.is_some();
        let (token, session) = self.take_delete_discovery_cursor(volume, None, prefix, cursor, limit, true)?;
        Ok(PublicDeleteDiscoveryPage {
            scope: DiscoveryScope::for_prefix(prefix),
            token,
            resumed,
            session,
            page: None,
        })
    }

    pub(in crate::disk) fn advance_public_delete_discovery(
        &self,
        volume: &str,
        mut reply: PublicDeleteDiscoveryPage,
        limit: u32,
        cancel: &tokio_util::sync::CancellationToken,
        retired: &tokio_util::sync::CancellationToken,
    ) -> Result<PublicDeleteDiscoveryPage> {
        if retired.is_cancelled() {
            return Err(DiskError::DiskNotFound);
        }
        if cancel.is_cancelled() {
            return Err(DiskError::DiskOngoingReq);
        }
        let path = self.delete_discovery_path(volume, None)?;
        if let Some(session) = reply.session.as_ref() {
            self.validate_delete_discovery_owner(session)?;
        }
        if cancel.is_cancelled() {
            return Err(DiskError::DiskOngoingReq);
        }
        let mut session = match reply.session.take() {
            Some(session) => session,
            None => {
                let mut session = self.new_delete_discovery_session(volume, None, &path)?;
                session.scope = std::mem::take(&mut reply.scope);
                session
            }
        };
        let (transactions, session, complete) = match session.unread_page.take() {
            Some((mut transactions, complete)) => {
                let limit = usize::try_from(limit).map_err(|_| DiskError::InvalidPath)?;
                if transactions.len() > limit {
                    session.unread_page = Some((transactions.split_off(limit), complete));
                    (transactions, session, false)
                } else {
                    (transactions, session, complete)
                }
            }
            None => session.advance_background(limit, cancel, retired)?,
        };
        reply.session = Some(session);
        reply.page = Some((transactions, complete));
        if retired.is_cancelled() {
            return Err(DiskError::DiskNotFound);
        }
        Ok(reply)
    }

    fn delete_discovery_path(&self, volume: &str, object: Option<&str>) -> Result<PathBuf> {
        if !safe_path(volume, false) || volume.contains('/') || object.is_some_and(|object| !safe_path(object, false)) {
            return Err(DiskError::InvalidPath);
        }
        match object {
            Some(object) => self.io_get_object_path(volume, object),
            None => self.io_get_bucket_path(volume),
        }
    }

    fn new_delete_discovery_session(&self, volume: &str, object: Option<&str>, path: &Path) -> Result<DiscoverySession> {
        #[cfg(target_os = "linux")]
        let (mount, root) = {
            use std::os::fd::AsRawFd;
            let mount = self.mount_lease.try_clone().map_err(to_file_error)?;
            let root = PathBuf::from(format!("/proc/self/fd/{}/.", mount.as_raw_fd())).join(volume);
            let root = match object {
                Some(object) => root.join(object),
                None => root,
            };
            let _ = path;
            (mount, root)
        };
        #[cfg(windows)]
        let (mount, root) = {
            use std::os::windows::fs::OpenOptionsExt;
            use windows_sys::Win32::Storage::FileSystem::{
                FILE_FLAG_BACKUP_SEMANTICS, FILE_READ_ATTRIBUTES, FILE_SHARE_READ, FILE_SHARE_WRITE, FILE_TRAVERSE,
            };
            let mount = std::fs::OpenOptions::new()
                .access_mode(FILE_TRAVERSE | FILE_READ_ATTRIBUTES)
                .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE)
                .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
                .open(self.io_root())
                .map_err(to_file_error)?;
            (mount, path.to_owned())
        };
        #[cfg(all(not(target_os = "linux"), not(windows)))]
        let (mount, root) = (std::fs::File::open(self.io_root()).map_err(to_file_error)?, path.to_owned());
        Ok(DiscoverySession {
            disk_root: self.io_root().to_path_buf(),
            #[cfg(target_os = "linux")]
            mount_identity: self.mount_lease_identity,
            volume: volume.to_owned(),
            scope: object.map_or(DiscoveryScope::Bucket, |object| DiscoveryScope::Exact(object.into())),
            root,
            _mount: mount,
            frames: Vec::new(),
            touched: Instant::now(),
            unread_page: None,
            #[cfg(test)]
            metadata_stats: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        })
    }

    fn validate_delete_discovery_owner(&self, session: &DiscoverySession) -> Result<()> {
        if session.disk_root != self.io_root() {
            return Err(DiskError::InvalidPath);
        }
        #[cfg(target_os = "linux")]
        if session.mount_identity.is_some() && session.mount_identity == self.mount_lease_identity {
            // These identities belong to pinned directory descriptors, so a
            // replacement of the configured path cannot change either identity.
            return Ok(());
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            let before = session._mount.metadata().map_err(to_file_error)?;
            #[cfg(target_os = "linux")]
            let current = self.mount_lease.metadata().map_err(to_file_error)?;
            #[cfg(not(target_os = "linux"))]
            let current = std::fs::metadata(self.io_root()).map_err(to_file_error)?;
            if before.dev() != current.dev() || before.ino() != current.ino() {
                return Err(DiskError::InvalidPath);
            }
        }
        Ok(())
    }

    async fn advance_delete_discovery(
        &self,
        path: &Path,
        session: DiscoverySession,
        limit: u32,
    ) -> Result<(Vec<DeleteTransactionId>, Option<DiscoverySession>)> {
        let lease = os::acquire_namespace_observation_lease(path, None).await;
        self.validate_delete_discovery_owner(&session)?;
        // A discovery page can lstat thousands of entries on a cold tree. The
        // one-worker foreground lane also serves GET metadata reads, so a page
        // there stalls every read on this disk until the walk finishes.
        os::run_blocking_namespace_operation_with_sync(lease, true, move || session.advance(limit))
            .await
            .map_err(|error| to_file_error(error).into())
    }

    #[cfg(test)]
    pub(crate) fn public_delete_discovery_sessions_for_test(&self) -> usize {
        DISCOVERY_SESSIONS
            .lock()
            .slots
            .values()
            .flatten()
            .filter(|session| session.disk_root == self.io_root())
            .count()
    }

    pub(super) async fn delete_recovery_discover_bounded(
        &self,
        volume: &str,
        object: &str,
        max_entries: u32,
    ) -> Result<super::super::BoundedDeleteRecoveryDiscovery> {
        if !(1..=super::super::DELETE_RECOVERY_MAX_DISCOVERY_ENTRIES).contains(&max_entries) {
            return Err(DiskError::InvalidPath);
        }
        let path = self.delete_discovery_path(volume, Some(object))?;
        let session = self.new_delete_discovery_session(volume, Some(object), &path)?;
        let lease = os::acquire_namespace_observation_lease(&path, None).await;
        self.validate_delete_discovery_owner(&session)?;
        // The blocking owner drops every directory handle even if the RPC waiter disappears.
        // A partial inventory is never evidence of absence and never enters DISCOVERY_SESSIONS.
        // A large folder prefix may take a while to walk, so the probe rides the
        // durable-mutation lane like bounded inspection, never the one-worker
        // foreground lane that every other mutation on the drive queues behind.
        // It also stops, incomplete, when its waiter goes away or well before the
        // drive timeout, so a slow walk answers SlowDown instead of marking the
        // drive failed or holding a lane worker after the request is gone.
        let deadline = Instant::now() + bounded_discovery_time_limit();
        os::run_cancellable_blocking_namespace_operation_with_sync(lease, true, move |is_cancelled| {
            let should_stop = || is_cancelled() || Instant::now() >= deadline;
            let (transactions, next, visited) = session.advance_bounded(256, max_entries, &should_stop)?;
            Ok(super::super::BoundedDeleteRecoveryDiscovery {
                transactions: if next.is_none() { transactions } else { Vec::new() },
                visited,
                complete: next.is_none(),
            })
        })
        .await
        .map_err(|error| to_file_error(error).into())
    }

    pub(super) async fn delete_recovery_discover(
        &self,
        volume: &str,
        object: Option<&str>,
        prefix: &str,
        cursor: Option<DeleteRecoveryCursor>,
        limit: u32,
    ) -> Result<DeleteRecoveryPage> {
        let path = self.delete_discovery_path(volume, object)?;
        let (token, session) = self.take_delete_discovery_cursor(volume, object, prefix, cursor, limit, false)?;
        let session = match session {
            Some(session) => session,
            None => {
                let mut session = self.new_delete_discovery_session(volume, object, &path)?;
                if object.is_none() {
                    session.scope = DiscoveryScope::for_prefix(prefix);
                }
                session
            }
        };
        let (transactions, session) = self.advance_delete_discovery(&path, session, limit).await?;
        Self::finish_delete_discovery_page(token, transactions, session)
    }

    fn take_delete_discovery_cursor(
        &self,
        volume: &str,
        object: Option<&str>,
        prefix: &str,
        cursor: Option<DeleteRecoveryCursor>,
        limit: u32,
        reserve: bool,
    ) -> Result<(Uuid, Option<DiscoverySession>)> {
        if !(1..=256).contains(&limit) {
            return Err(DiskError::InvalidPath);
        }
        let Some(cursor) = cursor else {
            return Ok((Uuid::new_v4(), None));
        };
        let mut sessions = DISCOVERY_SESSIONS.lock();
        let slot = sessions.slots.get_mut(&cursor.token).ok_or(DiskError::FileNotFound)?;
        let session = slot.as_ref().ok_or(DiskError::DiskOngoingReq)?;
        if session.disk_root != self.io_root()
            || session.volume != volume
            || session.scope.object() != object
            || session.scope.prefix() != prefix
            || session.touched.elapsed() > DISCOVERY_SESSION_TTL
        {
            return Err(DiskError::InvalidPath);
        }
        #[cfg(target_os = "linux")]
        if let (Some(original), Some(current)) = (session.mount_identity, self.mount_lease_identity)
            && original != current
        {
            return Err(DiskError::InvalidPath);
        }
        let session = slot.take().ok_or(DiskError::FileNotFound)?;
        if !reserve {
            sessions.slots.remove(&cursor.token);
        }
        Ok((cursor.token, Some(session)))
    }

    fn finish_delete_discovery_page(
        token: Uuid,
        transactions: Vec<DeleteTransactionId>,
        session: Option<DiscoverySession>,
    ) -> Result<DeleteRecoveryPage> {
        let next = if let Some(mut session) = session {
            let now = Instant::now();
            session.touched = now;
            // Expired sessions can own directory descriptors. Keep their
            // destruction outside the shared cursor lock.
            let (retired, stored) = {
                let mut sessions = DISCOVERY_SESSIONS.lock();
                let mut retired = sessions.reap_expired(now);
                let stored = if sessions.slots.len() >= MAX_DISCOVERY_SESSIONS && !sessions.slots.contains_key(&token) {
                    Err(DiskError::Io(std::io::Error::from(ErrorKind::WouldBlock)))
                } else {
                    retired.extend(sessions.park(token, session));
                    Ok(())
                };
                (retired, stored)
            };
            drop(retired);
            stored?;
            Some(DeleteRecoveryCursor { token })
        } else {
            None
        };
        Ok(DeleteRecoveryPage { transactions, next })
    }

    /// Existence probes retain their traversal privately, including across cancellation.
    pub(super) async fn delete_recovery_has_evidence(&self, volume: &str, object: &str) -> Result<bool> {
        let path = self.delete_discovery_path(volume, Some(object))?;
        self.new_delete_discovery_session(volume, Some(object), &path)?
            .has_evidence(self, &path)
            .await
    }

    pub(super) async fn delete_recovery_inspect_bounded(
        &self,
        volume: &str,
        object: &str,
        transaction: Uuid,
        max_entries: u32,
    ) -> Result<super::super::BoundedDeleteRecoveryInspection> {
        if !(1..=super::super::DELETE_RECOVERY_MAX_INSPECTION_ENTRIES).contains(&max_entries) {
            return Err(DiskError::InvalidPath);
        }
        let budget = Arc::new(crate::object_api::DeleteRecoveryWorkBudget::new(max_entries));
        let inspection = self
            .observe_delete_recovery(volume, object, transaction, Some(Arc::clone(&budget)))
            .await?;
        Ok(super::super::BoundedDeleteRecoveryInspection {
            inspection,
            visited: max_entries - budget.remaining(),
        })
    }

    pub(super) async fn delete_recovery_inspect(
        &self,
        volume: &str,
        object: &str,
        transaction: Uuid,
    ) -> Result<DeleteRecoveryInspection> {
        self.observe_delete_recovery(volume, object, transaction, None).await
    }

    async fn observe_delete_recovery(
        &self,
        volume: &str,
        object: &str,
        transaction: Uuid,
        budget: Option<Arc<crate::object_api::DeleteRecoveryWorkBudget>>,
    ) -> Result<DeleteRecoveryInspection> {
        if !safe_path(object, false) || transaction.is_nil() {
            return Err(DiskError::InvalidPath);
        }
        let object_path = self.get_object_path(volume, object)?;
        let metadata = os::acquire_metadata_observation_lease(&object_path).await;
        let (inspection, _) = self
            .delete_recovery_inspect_owned_with_markers(volume, object, transaction, Some(metadata.clone()), budget)
            .await?;
        let committed = matches!(
            inspection.state,
            DeleteRecoveryState::QuorumCommitted | DeleteRecoveryState::CommitFinished
        );
        metadata.validate_delete_observation(transaction, committed)?;
        Ok(inspection)
    }

    pub(super) async fn delete_recovery_inspect_owned(
        &self,
        volume: &str,
        object: &str,
        transaction: Uuid,
        owner: Option<Arc<dyn Send + Sync>>,
    ) -> Result<DeleteRecoveryInspection> {
        Ok(self
            .delete_recovery_inspect_owned_with_markers(volume, object, transaction, owner, None)
            .await?
            .0)
    }

    fn validate_transaction_child_path(&self, volume: &str, object: &str, root: &Path, transaction: Uuid) -> Result<()> {
        #[cfg(target_os = "macos")]
        {
            let tx_name = transaction.to_string();
            if root.join(&tx_name).as_os_str().len() > os::MACOS_PATH_LIMIT {
                use rustix::fs::{AtFlags, FileType, statat};
                let Some(root_fd) = open_object_root_fd(root)? else {
                    return Ok(());
                };
                return match statat(&root_fd, tx_name.as_str(), AtFlags::SYMLINK_NOFOLLOW) {
                    Ok(st) if FileType::from_raw_mode(st.st_mode) == FileType::Symlink => Err(DiskError::InvalidPath),
                    Ok(_) | Err(rustix::io::Errno::NOENT) => Ok(()),
                    Err(err) => Err(to_file_error(err.into()).into()),
                };
            }
        }
        #[cfg(not(target_os = "macos"))]
        let _ = root;
        self.io_get_object_path(volume, &format!("{object}/{transaction}"))?;
        Ok(())
    }

    async fn read_delete_recovery_file(
        &self,
        volume: &str,
        object: &str,
        root: &Path,
        transaction: Uuid,
        file_name: &'static str,
    ) -> Result<Bytes> {
        #[cfg(target_os = "macos")]
        {
            let rollback = root.join(transaction.to_string());
            let full = rollback.join(file_name);
            if full.as_os_str().len() > os::MACOS_PATH_LIMIT {
                let (data, _) = read_file_all_macos_rollback(&rollback, file_name, &full, &self.publication_root).await?;
                return Ok(data);
            }
        }
        #[cfg(not(target_os = "macos"))]
        let _ = root;
        self.read_all(volume, &format!("{object}/{transaction}/{file_name}")).await
    }

    async fn delete_recovery_inspect_owned_with_markers(
        &self,
        volume: &str,
        object: &str,
        transaction: Uuid,
        owner: Option<Arc<dyn Send + Sync>>,
        budget: Option<Arc<crate::object_api::DeleteRecoveryWorkBudget>>,
    ) -> Result<(DeleteRecoveryInspection, bool)> {
        let root = self.io_get_object_path(volume, object)?;
        self.validate_transaction_child_path(volume, object, &root, transaction)?;
        let volume = volume.to_owned();
        let object = object.to_owned();
        let lease = os::acquire_namespace_observation_lease(&root, owner).await;
        let budget = budget.or_else(|| recovery_operation_scope().map(|scope| Arc::clone(&scope.budget)));
        // Bulk recovery snapshots share the fsync lane with discovery.
        os::run_blocking_namespace_operation_with_sync(lease, true, move || {
            Ok(inspection_with_markers_bounded(&root, &volume, &object, transaction, budget.as_deref()))
        })
        .await
        .map_err(to_file_error)?
    }

    async fn activate_delete_preparation(
        &self,
        journal: &DeleteRecoveryJournal,
        original: Option<Vec<u8>>,
        target: Option<Vec<u8>>,
        owner: Option<Arc<dyn Send + Sync>>,
    ) -> Result<Option<Vec<u8>>> {
        let volume = journal.volume.as_str();
        let object = journal.object.as_str();
        let transaction = journal.transaction;
        let journal = journal_bytes(journal)?;
        self.wait_for_startup_cleanup().await;
        let temporary = self.io_get_bucket_path(RUSTFS_META_TMP_BUCKET)?;
        let (bucket, root) = self.io_get_bucket_and_object_path(volume, object)?;
        let destination = root.join(transaction.to_string());
        let destination_was_absent = original.is_none();
        let sync = effective_durability(volume).syncs_recovery_protocol_state();
        #[cfg(test)]
        let record_destination = destination.clone();
        let staging_root = temporary;
        let lease = os::acquire_namespace_mutation_lease_with_owner(&destination, owner.clone()).await;
        let reserve = self.delete_reserve.clone();
        let (staged, target) = os::run_blocking_namespace_operation_with_sync(lease, sync, move || {
            let staged = reserve.retry_after_enospc(|| {
                std::fs::create_dir_all(&staging_root)?;
                let staged = Arc::new(
                    tempfile::Builder::new()
                        .prefix("delete-preparation-")
                        .tempdir_in(&staging_root)?,
                );
                let missing_marker = original.is_none() && target.is_some();
                for (name, bytes) in [
                    (STORAGE_FORMAT_FILE_BACKUP, original.as_deref()),
                    (TARGET, target.as_deref()),
                    (PREPARED, Some(journal.as_slice())),
                    (DELETE_MARKER_ROLLBACK_FILE, missing_marker.then_some(&[][..])),
                ] {
                    let Some(bytes) = bytes else {
                        continue;
                    };
                    #[cfg(test)]
                    run_owned_file_before_open(&record_destination.join(name));
                    let mut file = std::fs::File::create(staged.path().join(name))?;
                    std::io::Write::write_all(&mut file, bytes)?;
                    if sync && !bytes.is_empty() {
                        file.sync_data()?;
                    }
                }
                if sync {
                    os::fsync_dir_std(staged.path())?;
                }
                #[cfg(test)]
                preparation_io_fault::run(&record_destination)?;
                Ok(staged)
            })?;
            Ok((staged, target))
        })
        .await
        .map_err(to_file_error)?;
        self.delete_recovery_barrier(volume, object, transaction, "PREACTIVATION")
            .await?;
        #[cfg(target_os = "macos")]
        let long_destination = destination.as_os_str().len() > os::MACOS_PATH_LIMIT;
        #[cfg(not(target_os = "macos"))]
        let long_destination = false;
        if long_destination {
            #[cfg(target_os = "macos")]
            {
                let lease = os::acquire_namespace_mutation_lease_with_owner(&destination, owner.clone()).await;
                let dst_buf = destination.clone();
                let pub_root = self.publication_root.clone();
                os::run_blocking_namespace_operation(lease, move || {
                    Ok(macos_rollback::remove_empty_dir_only(&dst_buf, &pub_root))
                })
                .await
                .map_err(to_file_error)??;
            }
        } else {
            match fs::symlink_metadata(&destination).await {
                Ok(metadata) if metadata.is_dir() => {
                    // Proof GC may persist before its final rmdir. Only an empty
                    // leaf can be retired; nested prefixes and new evidence fail
                    // closed under the same namespace ownership as publication.
                    match os::remove_dir_with_owner(&destination, owner.clone()).await {
                        Ok(()) => {}
                        Err(err) if err.kind() == ErrorKind::NotFound => {}
                        Err(err) if is_dir_not_empty_error(&err) => return Err(DiskError::OutdatedXLMeta),
                        Err(err) => return Err(to_file_error(err).into()),
                    }
                }
                Ok(_) => return Err(DiskError::OutdatedXLMeta),
                Err(err) if err.kind() == ErrorKind::NotFound => {}
                Err(err) => return Err(to_file_error(err).into()),
            }
        }
        // The directory owner accompanies the blocking rename, so cancelling
        // its waiter cannot delete staged files while activation is running.
        let publication_owner: Option<Arc<dyn Send + Sync>> = Some(Arc::new((owner.clone(), staged.clone())));
        if long_destination {
            #[cfg(target_os = "macos")]
            {
                let mut ancestors = Vec::new();
                if sync && destination_was_absent {
                    let mut path = root.as_path();
                    while path != bucket {
                        path = path.parent().ok_or(DiskError::InvalidPath)?;
                        ancestors.push(path.to_path_buf());
                    }
                }
                let source = staged.path().to_path_buf();
                let publication_root = self.publication_root.clone();
                let root_buf = root.clone();
                let tx_name = transaction.to_string();
                os::record_native_publication(&destination);
                let lease = os::acquire_namespace_mutation_lease_with_owner(&destination, publication_owner).await;
                os::run_blocking_namespace_operation_with_sync(lease, sync, move || {
                    let _listing_ticket = dir_listing_cache::DirMutationTicket::begin([destination.as_path()]);
                    let guards = os::mkdir_all_below_existing_base_std(&root_buf, &bucket, &publication_root)?;
                    let root_fd = guards
                        .last()
                        .ok_or_else(|| std::io::Error::other("missing object parent guard"))?;
                    rustix::fs::renameat(rustix::fs::CWD, &source, root_fd, tx_name.as_str()).map_err(std::io::Error::from)?;
                    if sync {
                        let root_file = std::fs::File::from(std::os::fd::AsFd::as_fd(root_fd).try_clone_to_owned()?);
                        os::fsync_directory_handle_std(&root_buf, Some(&root_file))?;
                        for dir in ancestors {
                            os::fsync_dir_std(&dir)?;
                        }
                    }
                    Ok(())
                })
                .await
                .map_err(macos_rollback::map_io_error)?;
            }
        } else if sync {
            // Rename and its directory syncs share one fsync-lane closure; the
            // one-worker foreground lane serves metadata reads. The pinned
            // parent is `root`; a new object also persists its ancestors.
            let mut ancestors = Vec::new();
            if destination_was_absent {
                let mut path = root.as_path();
                while path != bucket {
                    path = path.parent().ok_or(DiskError::InvalidPath)?;
                    ancestors.push(path.to_path_buf());
                }
            }
            let source = staged.path().to_path_buf();
            let publication_root = self.publication_root.clone();
            os::record_native_publication(&destination);
            let lease = os::acquire_namespace_mutation_lease_with_owner(&destination, publication_owner).await;
            os::run_blocking_namespace_operation_with_sync(lease, true, move || {
                os::rename_all_with_precondition_and_parent_sync_std(
                    &source,
                    &destination,
                    &bucket,
                    &publication_root,
                    None,
                    true,
                )?;
                for dir in ancestors {
                    os::fsync_dir_std(&dir)?;
                }
                Ok(())
            })
            .await
            .map_err(to_file_error)?;
        } else {
            os::rename_all_with_owner(staged.path(), &destination, &bucket, &self.publication_root, publication_owner).await?;
        }
        self.delete_recovery_barrier(volume, object, transaction, "PREPARED").await?;
        Ok(target)
    }

    pub(super) async fn prepare_delete_recovery(
        &self,
        volume: &str,
        object: &str,
        original: Option<Vec<u8>>,
        requests: &[FileInfo],
        authority: Option<&DeleteRecoveryJournal>,
        context: DeletePreparationContext,
    ) -> Result<Option<Vec<u8>>> {
        self.reject_multipart_delete_recovery_mutation(volume, object)?;

        let DeletePreparationContext {
            transaction,
            bucket_incarnation: incarnation,
            namespace_owner: owner,
        } = context;
        let mut plan = original
            .as_deref()
            .map(FileMeta::load)
            .transpose()?
            .unwrap_or_else(FileMeta::new);
        let mut deleted_headers: Vec<_> = plan
            .versions
            .iter()
            .map(|version| (version.header.version_id, std::mem::discriminant(&version.header.version_type)))
            .collect();
        let mut original_versions = Vec::new();
        for version in &plan.versions {
            original_versions.push(generation(version.into_fileinfo(volume, object, true)?)?);
        }
        let data_dirs = if original.is_none() {
            for request in requests {
                plan.add_version(request.clone())?;
            }
            Vec::new()
        } else {
            plan.delete_versions(requests)?.into_iter().flatten().collect::<Vec<_>>()
        };
        if data_dirs.iter().any(|dir| *dir == transaction || dir.is_nil()) {
            return Err(DiskError::FileCorrupt);
        }
        let target = if plan.versions.is_empty() {
            None
        } else {
            Some(plan.marshal_msg()?)
        };
        let predecessors = match authority {
            Some(authority) => authority.predecessors.clone(),
            None => {
                self.delete_recovery_predecessors(volume, object, transaction, incarnation, owner.clone())
                    .await?
            }
        };
        if !plan.versions.is_empty() {
            if plan.versions.len() <= 8 {
                deleted_headers.retain(|header| {
                    !plan
                        .versions
                        .iter()
                        .any(|v| (v.header.version_id, std::mem::discriminant(&v.header.version_type)) == *header)
                });
            } else {
                let surviving: HashSet<_> = plan
                    .versions
                    .iter()
                    .map(|version| (version.header.version_id, std::mem::discriminant(&version.header.version_type)))
                    .collect();
                deleted_headers.retain(|header| !surviving.contains(header));
            }
        }
        let deleted_versions = deleted_headers.into_iter().map(|(id, _)| id.unwrap_or_default()).collect();
        let requests = requests
            .iter()
            .map(|request| {
                let mut sparse = request.clone();
                sparse.data = None;
                sparse
            })
            .collect();
        let mut journal = DeleteRecoveryJournal {
            protocol_version: DELETE_RECOVERY_PROTOCOL_VERSION,
            volume: volume.to_owned(),
            object: object.to_owned(),
            transaction,
            bucket_incarnation: incarnation,
            original_digest: original.as_deref().map(digest),
            target_digest: target.as_deref().map(digest),
            data_dirs,
            deleted_versions,
            requests,
            original_versions,
            predecessors,
        };
        // A split marker has no data reference. Journal only the exact
        // residual part admitted with it, on both preparation and replay.
        if let Some(dir) = journal.split_marker_dir() {
            if !journal.data_dirs.is_empty()
                || authority.is_some_and(|a| !a.matches_split_peer(&journal.original_versions) || a.data_dirs != [dir])
            {
                return Err(DiskError::OutdatedXLMeta);
            }
            match self.list_dir("", volume, &format!("{object}/{dir}"), 2).await {
                Ok(entries) if entries == ["part.1"] => journal.data_dirs.push(dir),
                Err(DiskError::FileNotFound) => {}
                Ok(_) => return Err(DiskError::OutdatedXLMeta),
                Err(error) => return Err(error),
            }
        }
        if let Some(authority) = authority {
            if authority.volume != volume
                || authority.object != object
                || authority.transaction != transaction
                || authority.bucket_incarnation != incarnation
            {
                return Err(DiskError::OutdatedXLMeta);
            }
            // An admitted split has two distinct physical originals. Retain
            // the one paired with this disk's immutable backup digest.
            if !authority.matches_split_peer(&journal.original_versions) {
                journal.original_versions.clone_from(&authority.original_versions);
            }
            journal.deleted_versions.clone_from(&authority.deleted_versions);
        }
        drop(plan);
        self.activate_delete_preparation(&journal, original, target, owner).await
    }

    pub(super) async fn delete_recovery_settle_bounded(
        &self,
        volume: &str,
        request: super::super::BoundedDeleteRecoverySettlement,
        owner: Option<Arc<dyn Send + Sync>>,
    ) -> Result<super::super::BoundedDeleteRecoverySettlementReply> {
        if !(1..=super::super::DELETE_RECOVERY_MAX_INSPECTION_ENTRIES).contains(&request.max_entries) {
            return Err(DiskError::InvalidPath);
        }
        let scope = Arc::new(RecoveryOperationScope {
            budget: Arc::new(crate::object_api::DeleteRecoveryWorkBudget::new(request.max_entries)),
            may_publish_receipt: matches!(
                &request.action,
                DeleteRecoveryAction::PublishCommit
                    | DeleteRecoveryAction::AdoptCommit { .. }
                    | DeleteRecoveryAction::AdoptMarkerAfterPurge { .. }
                    | DeleteRecoveryAction::AdoptHistoricalMarker { .. }
            ),
            receipt_published: std::sync::atomic::AtomicBool::new(false),
        });
        let result = RECOVERY_OPERATION
            .scope(
                Arc::clone(&scope),
                self.delete_recovery_settle(
                    volume,
                    &request.object,
                    request.transaction,
                    request.expected_fingerprint,
                    request.action,
                    owner,
                ),
            )
            .await;
        let outcome = match result {
            Ok(inspection) => super::super::DeleteRecoverySettlementOutcome::Inspected(Box::new(inspection)),
            Err(DiskError::DeleteRecoveryWorkLimit) if scope.receipt_published.load(std::sync::atomic::Ordering::Acquire) => {
                super::super::DeleteRecoverySettlementOutcome::ReceiptPublishedInspectionDeferred
            }
            Err(error) => return Err(error),
        };
        Ok(super::super::BoundedDeleteRecoverySettlementReply {
            outcome,
            visited: request.max_entries - scope.budget.remaining(),
        })
    }

    /// Read the format through the owning disk's pinned mount, bypassing cached IDs.
    pub(in crate::disk) async fn delete_residue_disk_id(&self, expected: Option<Uuid>) -> Result<Uuid> {
        let bytes = self.read_format_json().await?;
        let format = FormatV3::try_from(bytes.as_slice()).map_err(|_| DiskError::CorruptedBackend)?;
        let id = format.erasure.this;
        let (set, slot) = format.find_disk_index_by_disk_id(id)?;
        if id.is_nil()
            || usize::try_from(self.endpoint.set_idx).ok() != Some(set)
            || usize::try_from(self.endpoint.disk_idx).ok() != Some(slot)
        {
            return Err(DiskError::InconsistentDisk);
        }
        if expected.is_some_and(|expected| expected != id) {
            return Err(DiskError::OutdatedXLMeta);
        }
        Ok(id)
    }

    pub(crate) async fn delete_recovery_settle(
        &self,
        volume: &str,
        object: &str,
        transaction: Uuid,
        expected_fingerprint: DeleteRecoveryDigest,
        action: DeleteRecoveryAction,
        namespace_owner: Option<Arc<dyn Send + Sync>>,
    ) -> Result<DeleteRecoveryInspection> {
        self.reject_multipart_delete_recovery_mutation(volume, object)?;

        if !safe_path(object, false) || transaction.is_nil() {
            return Err(DiskError::InvalidPath);
        }
        if matches!(&action, DeleteRecoveryAction::DiscardLegacyGroupOnDisk { .. })
            && !action.valid_residue_target(transaction, recovery_operation_scope().is_some())
        {
            return Err(DiskError::InvalidPath);
        }
        let object_path = self.get_object_path(volume, object)?;
        // Keep the metadata lease, then the volume reader, through every group member.
        let metadata_owner = os::acquire_metadata_mutation_lease(&object_path, namespace_owner).await?;
        let volume_guard = os::disk_volume_mutation_lock(&self.root, volume).read_owned().await;
        let owner: Option<Arc<dyn Send + Sync>> = Some(Arc::new((metadata_owner, volume_guard)));
        if let DeleteRecoveryAction::DiscardLegacyGroupOnDisk { disk_id, siblings } = action {
            let requests = std::iter::once((transaction, expected_fingerprint)).chain(siblings).collect();
            return Box::pin(self.discard_legacy_group_owned(volume, object, disk_id, requests, owner)).await;
        }
        self.delete_recovery_settle_owned(volume, object, transaction, expected_fingerprint, action, owner)
            .await
    }

    pub(in crate::disk) async fn probe_legacy_discard_group(
        &self,
        volume: &str,
        request: super::super::BoundedDeleteRecoverySettlement,
    ) -> Result<u32> {
        let disk_id = request.residue_group_disk_id().ok_or(DiskError::InvalidPath)?;
        let DeleteRecoveryAction::DiscardLegacyGroupOnDisk { siblings, .. } = request.action else {
            return Err(DiskError::InvalidPath);
        };
        self.reject_multipart_delete_recovery_mutation(volume, &request.object)?;
        if !safe_path(&request.object, false) {
            return Err(DiskError::InvalidPath);
        }
        let path = self.get_object_path(volume, &request.object)?;
        let requests = std::iter::once((request.transaction, request.expected_fingerprint))
            .chain(siblings)
            .collect();
        let budget = Arc::new(crate::object_api::DeleteRecoveryWorkBudget::new(request.max_entries));
        // A probe must never hand over a logged delete or acquire the mutation lease.
        let observation = os::acquire_metadata_observation_lease(&path).await;
        self.preflight_legacy_group(volume, &request.object, disk_id, requests, Some(observation.clone()), Arc::clone(&budget))
            .await?;
        observation.validate_delete_observation(request.transaction, false)?;
        self.delete_residue_disk_id(Some(disk_id)).await?;
        Ok(request.max_entries - budget.remaining())
    }

    async fn preflight_legacy_group(
        &self,
        volume: &str,
        object: &str,
        disk_id: Uuid,
        requests: Vec<(Uuid, DeleteRecoveryDigest)>,
        owner: Option<Arc<dyn Send + Sync>>,
        budget: Arc<crate::object_api::DeleteRecoveryWorkBudget>,
    ) -> Result<Vec<(Uuid, DeleteRecoveryDigest)>> {
        self.delete_residue_disk_id(Some(disk_id)).await?;
        let root = self.io_get_object_path(volume, object)?;
        for (transaction, _) in &requests {
            self.validate_transaction_child_path(volume, object, &root, *transaction)?;
        }
        let lease = os::acquire_namespace_observation_lease(&root, owner).await;
        let bucket = volume.to_owned();
        let key = object.to_owned();
        // Preflight every original fingerprint before the first mutation. The
        // scheduled checks never adopt evidence read after a sibling was deleted.
        os::run_blocking_namespace_operation_with_sync(lease, true, move || {
            Ok((|| -> Result<_> {
                let mut projection = LegacyDiscardProjection::default();
                let initial = budget.remaining();
                for (transaction, original) in requests {
                    let (state, _) = inspection_with_discard_projection(
                        &root,
                        &bucket,
                        &key,
                        transaction,
                        Some(&budget),
                        Some(&mut projection),
                    )?;
                    if state.fingerprint != original
                        || state.state != DeleteRecoveryState::LegacyAmbiguous
                        || !state.explicit_delete_safe
                        || state.current_digest.is_some()
                        || state.journal.is_some()
                    {
                        return Err(DiskError::OutdatedXLMeta);
                    }
                }
                // Leave room for the single-copy checks, planning and terminal
                // inspections before starting any work that may change the disk.
                let remaining = budget.remaining();
                if remaining < (initial - remaining).saturating_mul(3) {
                    return Err(DiskError::DeleteRecoveryWorkLimit);
                }
                Ok(projection.checks)
            })())
        })
        .await
        .map_err(to_file_error)?
    }

    async fn discard_legacy_group_owned(
        &self,
        volume: &str,
        object: &str,
        disk_id: Uuid,
        requests: Vec<(Uuid, DeleteRecoveryDigest)>,
        owner: Option<Arc<dyn Send + Sync>>,
    ) -> Result<DeleteRecoveryInspection> {
        let scope = recovery_operation_scope().ok_or(DiskError::MethodNotAllowed)?;
        let primary = requests.first().ok_or(DiskError::InvalidPath)?.0;
        let checks = self
            .preflight_legacy_group(volume, object, disk_id, requests, owner.clone(), Arc::clone(&scope.budget))
            .await?;
        for (transaction, expected) in checks {
            let state = self
                .delete_recovery_settle_owned(
                    volume,
                    object,
                    transaction,
                    expected,
                    DeleteRecoveryAction::DiscardLegacyOnDisk { disk_id },
                    owner.clone(),
                )
                .await?;
            if state.state != DeleteRecoveryState::Absent || state.current_digest.is_some() {
                return Err(DiskError::OutdatedXLMeta);
            }
        }
        self.delete_recovery_inspect_owned(volume, object, primary, owner).await
    }

    pub(super) async fn rollback_prepared_delete(
        &self,
        volume: &str,
        object: &str,
        transaction: Uuid,
        owner: Option<Arc<dyn Send + Sync>>,
    ) -> Result<bool> {
        let root = self.io_get_object_path(volume, object)?;
        self.validate_transaction_child_path(volume, object, &root, transaction)?;
        #[cfg(target_os = "macos")]
        let has_prepared = {
            let prepared = root.join(transaction.to_string()).join(PREPARED);
            if prepared.as_os_str().len() > os::MACOS_PATH_LIMIT {
                use rustix::fs::{AtFlags, FileType, statat};
                let Some(root_fd) = open_object_root_fd(&root)? else {
                    return Ok(false);
                };
                let tx_name = transaction.to_string();
                let tx_fd = match open_macos_dir_component(&root_fd, std::ffi::OsStr::new(&tx_name)) {
                    Ok(fd) => fd,
                    Err(err) if err.kind() == ErrorKind::NotFound => return Ok(false),
                    Err(err) => return Err(to_file_error(err).into()),
                };
                if matches!(
                    statat(&tx_fd, PREPARED, AtFlags::SYMLINK_NOFOLLOW),
                    Ok(st) if FileType::from_raw_mode(st.st_mode) == FileType::Symlink
                ) {
                    return Err(DiskError::InvalidPath);
                }
                regular_bytes_at(&tx_fd, PREPARED, Some(MAX_METADATA))?.is_some()
            } else {
                self.io_get_object_path(volume, &format!("{object}/{transaction}/{PREPARED}"))?;
                regular_bytes(&prepared)?.is_some()
            }
        };
        #[cfg(not(target_os = "macos"))]
        let has_prepared = {
            let prepared = self.io_get_object_path(volume, &format!("{object}/{transaction}/{PREPARED}"))?;
            regular_bytes(&prepared)?.is_some()
        };
        if !has_prepared {
            return Ok(false);
        }
        let state = self
            .delete_recovery_inspect_owned(volume, object, transaction, owner.clone())
            .await?;
        self.delete_recovery_settle_owned(volume, object, transaction, state.fingerprint, DeleteRecoveryAction::Rollback, owner)
            .await?;
        Ok(true)
    }

    async fn delete_recovery_settle_owned(
        &self,
        volume: &str,
        object: &str,
        transaction: Uuid,
        expected_fingerprint: DeleteRecoveryDigest,
        action: DeleteRecoveryAction,
        owner: Option<Arc<dyn Send + Sync>>,
    ) -> Result<DeleteRecoveryInspection> {
        let owner = self.usage_watch_binding.owner(volume, owner);
        self.reject_multipart_delete_recovery_mutation(volume, object)?;
        if let DeleteRecoveryAction::DiscardLegacyOnDisk { disk_id } = action {
            self.delete_residue_disk_id(Some(disk_id)).await?;
        }
        if let Ok(root) = self.io_get_object_path(volume, object) {
            let tx_dir = root.join(transaction.to_string());
            let _ = take_prepared_delete_receipt(&tx_dir);
            let _ = take_published_delete_receipt(&tx_dir);
        }

        let (mut observed, mut has_data_dir_work) = self
            .delete_recovery_inspect_owned_with_markers(volume, object, transaction, owner.clone(), None)
            .await?;
        if observed.fingerprint != expected_fingerprint {
            return Err(DiskError::OutdatedXLMeta);
        }
        if let DeleteRecoveryAction::AdoptHistoricalMarker { authority, marker } = &action {
            if authority.volume != volume
                || authority.object != object
                || authority.transaction != transaction
                || observed.state != DeleteRecoveryState::Absent
                || !authority.matches_historical_marker_source(&observed.current_versions, marker)
            {
                return Err(DiskError::OutdatedXLMeta);
            }
            let bytes = self.read_all(volume, &format!("{object}/{STORAGE_FORMAT_FILE}")).await?;
            if observed.current_digest != Some(digest(&bytes)) {
                return Err(DiskError::OutdatedXLMeta);
            }
            let bytes = if observed.current_versions.contains(marker) {
                bytes.to_vec()
            } else {
                let (request, _) = authority.historical_marker_request().ok_or(DiskError::OutdatedXLMeta)?;
                let original = FileMeta::load(&bytes)?;
                let mut merged = original.clone();
                if merged.delete_version(request)?.is_some() {
                    return Err(DiskError::OutdatedXLMeta);
                }
                let index = merged
                    .versions
                    .iter()
                    .position(|version| version.header.version_id == marker.version_id)
                    .ok_or(DiskError::OutdatedXLMeta)?;
                let added = merged.versions.remove(index);
                if index == 0 || merged != original || generation(added.into_fileinfo(volume, object, true)?)? != *marker {
                    return Err(DiskError::OutdatedXLMeta);
                }
                merged.versions.insert(index, added);
                let merged = merged.marshal_msg()?;
                // The set already certified this exact creation. Publish the
                // merged metadata first, so an interruption can retry from
                // the observed marker without a receipt for an unapplied merge.
                self.write_all_meta_with_namespace_owner(
                    volume,
                    &format!("{object}/{STORAGE_FORMAT_FILE}"),
                    Bytes::copy_from_slice(&merged),
                    true,
                    owner.clone(),
                )
                .await?;
                merged
            };
            let mut witness = authority.as_ref().clone();
            let current = Some(digest(&bytes));
            witness.original_digest = current;
            witness.target_digest = current;
            self.activate_delete_preparation(&witness, Some(bytes.clone()), Some(bytes), owner.clone())
                .await?;
            let (_, root) = self.io_get_bucket_and_object_path(volume, object)?;
            let receipt = CommitReceipt {
                journal: witness,
                finished: false,
            };
            write_delete_rollback_file(
                &self.publication_root,
                volume,
                &root,
                transaction,
                DELETE_QUORUM_COMMITTED_FILE,
                &serde_json::to_vec(&receipt)?,
                owner.clone(),
            )
            .await?;
            self.delete_recovery_barrier(volume, object, transaction, "DECISION").await?;
            return self.delete_recovery_inspect_owned(volume, object, transaction, owner).await;
        }
        if let DeleteRecoveryAction::AdoptCommit { authority } | DeleteRecoveryAction::AdoptMarkerAfterPurge { authority, .. } =
            &action
        {
            if authority.protocol_version != DELETE_RECOVERY_PROTOCOL_VERSION
                || authority.volume != volume
                || authority.object != object
                || authority.transaction != transaction
            {
                return Err(DiskError::OutdatedXLMeta);
            }
            if let DeleteRecoveryAction::AdoptMarkerAfterPurge { purge, .. } = &action
                && (observed.state != DeleteRecoveryState::Absent
                    || observed.current_digest.is_none()
                    || !crate::disk::matches_purged_source(authority, purge, &observed.current_versions))
            {
                return Err(DiskError::OutdatedXLMeta);
            }
            if observed.state == DeleteRecoveryState::NewPrepared {
                let local = observed.journal.as_ref().ok_or(DiskError::FileCorrupt)?;
                if observed.current_digest.is_some() || !local.matches_prepared_authority(authority) {
                    return Err(DiskError::OutdatedXLMeta);
                }
                // The coordinator supplies an inspected same-transaction
                // receipt. Retain this drive's immutable hashes, data dirs and
                // causal history when completing its partial publication.
                let root = self.io_get_object_path(volume, object)?;
                let receipt = CommitReceipt {
                    journal: local.clone(),
                    finished: false,
                };
                write_delete_rollback_file(
                    &self.publication_root,
                    volume,
                    &root,
                    transaction,
                    DELETE_QUORUM_COMMITTED_FILE,
                    &serde_json::to_vec(&receipt)?,
                    owner.clone(),
                )
                .await?;
                self.delete_recovery_barrier(volume, object, transaction, "DECISION").await?;
                return self.delete_recovery_inspect_owned(volume, object, transaction, owner).await;
            }
            if observed.state != DeleteRecoveryState::Absent {
                return Err(DiskError::OutdatedXLMeta);
            }
            if observed.current_digest.is_none() {
                // A replay witness inherits the original decision's causal
                // history; observing later records cannot backdate new edges.
                let mut witness = authority.as_ref().clone();
                witness.original_digest = None;
                witness.target_digest = None;
                witness.data_dirs.clear();
                let root = self.io_get_object_path(volume, object)?;
                let _ = self.activate_delete_preparation(&witness, None, None, owner.clone()).await?;
                let receipt = CommitReceipt {
                    journal: witness,
                    finished: false,
                };
                write_delete_rollback_file(
                    &self.publication_root,
                    volume,
                    &root,
                    transaction,
                    DELETE_QUORUM_COMMITTED_FILE,
                    &serde_json::to_vec(&receipt)?,
                    owner.clone(),
                )
                .await?;
                self.delete_recovery_barrier(volume, object, transaction, "DECISION").await?;
                return self.delete_recovery_inspect_owned(volume, object, transaction, owner).await;
            }
            if matches!(action, DeleteRecoveryAction::AdoptCommit { .. })
                && !authority.matches_adoption_source(&observed.current_versions)
            {
                return Err(DiskError::OutdatedXLMeta);
            }
            let root = self.io_get_object_path(volume, object)?;
            let bytes = self.read_all(volume, &format!("{object}/{STORAGE_FORMAT_FILE}")).await?;
            if authority.uses_superseded_null_adoption(&observed.current_versions) {
                let local_meta = FileMeta::load(&bytes)?;
                let has_protected_null = local_meta
                    .versions
                    .iter()
                    .filter(|version| version.header.version_id.is_none_or(|id| id.is_nil()))
                    .any(|version| {
                        version
                            .into_fileinfo(volume, object, true)
                            .map(|info| !super::super::is_unprotected_null_object(&info))
                            .unwrap_or(true)
                    });
                if has_protected_null {
                    return Err(DiskError::OutdatedXLMeta);
                }
            }
            let _ = self
                .prepare_delete_recovery(
                    volume,
                    object,
                    Some(bytes.into()),
                    &authority.requests,
                    Some(authority.as_ref()),
                    DeletePreparationContext {
                        transaction,
                        bucket_incarnation: authority.bucket_incarnation,
                        namespace_owner: owner.clone(),
                    },
                )
                .await?;
            let adopted = self
                .delete_recovery_inspect_owned(volume, object, transaction, owner.clone())
                .await?;
            let adopted_journal = adopted.journal.ok_or(DiskError::FileCorrupt)?;
            let receipt = CommitReceipt {
                journal: adopted_journal,
                finished: false,
            };
            write_delete_rollback_file(
                &self.publication_root,
                volume,
                &root,
                transaction,
                DELETE_QUORUM_COMMITTED_FILE,
                &serde_json::to_vec(&receipt)?,
                owner.clone(),
            )
            .await?;
            self.delete_recovery_barrier(volume, object, transaction, "DECISION").await?;
            return self.delete_recovery_inspect_owned(volume, object, transaction, owner).await;
        }
        if observed.state == DeleteRecoveryState::Absent {
            if action == DeleteRecoveryAction::PublishCommit {
                if observed.current_digest.is_some() {
                    return Err(DiskError::OutdatedXLMeta);
                }
                self.prepare_delete_recovery(
                    volume,
                    object,
                    None,
                    &[],
                    None,
                    DeletePreparationContext {
                        transaction,
                        bucket_incarnation: None,
                        namespace_owner: owner.clone(),
                    },
                )
                .await?;
                (observed, has_data_dir_work) = self
                    .delete_recovery_inspect_owned_with_markers(volume, object, transaction, owner.clone(), None)
                    .await?;
            } else {
                return Ok(observed);
            }
        }
        if matches!(
            action,
            DeleteRecoveryAction::DiscardLegacy | DeleteRecoveryAction::DiscardLegacyOnDisk { .. }
        ) {
            // A superseded write backup is only reclaimable by internal recovery.
            let superseded_write_backup =
                action == DeleteRecoveryAction::DiscardLegacy && observed.journal.is_none() && observed.commit_data_safe;
            if observed.state != DeleteRecoveryState::LegacyAmbiguous
                || !(observed.explicit_delete_safe || superseded_write_backup)
            {
                return Err(DiskError::FileCorrupt);
            }
            if let DeleteRecoveryAction::DiscardLegacyOnDisk { disk_id } = action {
                self.delete_residue_disk_id(Some(disk_id)).await?;
            }
            let root = self.io_get_object_path(volume, object)?;
            let rollback = root.join(transaction.to_string());
            if superseded_write_backup {
                let lease = os::acquire_namespace_mutation_lease_with_owner(&root, owner.clone()).await;
                let sync = effective_durability(volume).syncs_recovery_protocol_state();
                let current_path = root.join(STORAGE_FORMAT_FILE);
                #[cfg(target_os = "macos")]
                let publication_root = self.publication_root.clone();
                // Only the backup is removed. The replaced generation's parts
                // become a plain orphan data directory, which the set reclaims
                // once no drive's metadata references it.
                os::run_blocking_namespace_operation_with_sync(lease, true, move || {
                    Ok((|| {
                        #[cfg(target_os = "macos")]
                        if rollback.as_os_str().len() + 80 > os::MACOS_PATH_LIMIT {
                            use rustix::fs::{AtFlags, unlinkat};
                            let (object_fd, rollback_fd) = macos_rollback::open_parent(&rollback, publication_root.path())
                                .map_err(macos_rollback::map_io_error)?;
                            let current = regular_bytes_at(&object_fd, STORAGE_FORMAT_FILE, None)?
                                .as_deref()
                                .map(FileMeta::load)
                                .transpose()?;
                            let backup = regular_bytes_at(&rollback_fd, STORAGE_FORMAT_FILE_BACKUP, None)?
                                .as_deref()
                                .map(FileMeta::load)
                                .transpose()?;
                            let (Some(current), Some(backup)) = (current, backup) else {
                                return Err(DiskError::FileCorrupt);
                            };
                            if !superseded_write_backup_matches(&current, &backup, transaction)? {
                                return Err(DiskError::FileCorrupt);
                            }
                            let backup_path = rollback.join(STORAGE_FORMAT_FILE_BACKUP);
                            let _listing_ticket =
                                dir_listing_cache::DirMutationTicket::begin([backup_path.as_path(), rollback.as_path()]);
                            unlinkat(&rollback_fd, STORAGE_FORMAT_FILE_BACKUP, AtFlags::empty())
                                .map_err(|e| to_file_error(e.into()))?;
                            let tx_name = transaction.to_string();
                            let removed_dir = match unlinkat(&object_fd, tx_name.as_str(), AtFlags::REMOVEDIR) {
                                Ok(()) => true,
                                Err(err) if is_benign_object_rmdir_error(&err.into()) => false,
                                Err(err) => return Err(to_file_error(err.into()).into()),
                            };
                            if sync {
                                if !removed_dir {
                                    match os::fsync_directory_handle_std(&rollback, Some(&rollback_fd)) {
                                        Ok(()) => {}
                                        Err(err) if err.kind() == ErrorKind::NotFound => {}
                                        Err(err) => return Err(to_file_error(err).into()),
                                    }
                                }
                                if let Some(parent) = rollback.parent() {
                                    os::fsync_directory_handle_std(parent, Some(&object_fd)).map_err(to_file_error)?;
                                }
                            }
                            drop(rollback_fd);
                            return Ok(());
                        }
                        let backup_path = rollback.join(STORAGE_FORMAT_FILE_BACKUP);
                        let load = |path: &Path| -> Result<Option<FileMeta>> {
                            Ok(regular_metadata_bytes(path)?.as_deref().map(FileMeta::load).transpose()?)
                        };
                        let (Some(current), Some(backup)) = (load(&current_path)?, load(&backup_path)?) else {
                            return Err(DiskError::FileCorrupt);
                        };
                        if !superseded_write_backup_matches(&current, &backup, transaction)? {
                            return Err(DiskError::FileCorrupt);
                        }
                        std::fs::remove_file(&backup_path).map_err(to_file_error)?;
                        match std::fs::remove_dir(&rollback) {
                            Ok(()) => {}
                            Err(err) if is_benign_object_rmdir_error(&err) => {}
                            Err(err) => return Err(to_file_error(err).into()),
                        }
                        if sync {
                            for dir in [rollback.as_path(), rollback.parent().unwrap_or(&rollback)] {
                                match os::fsync_dir_std(dir) {
                                    Ok(()) => {}
                                    Err(err) if err.kind() == ErrorKind::NotFound => {}
                                    Err(err) => return Err(to_file_error(err).into()),
                                }
                            }
                        }
                        Ok(())
                    })())
                })
                .await
                .map_err(to_file_error)??;
                return self.delete_recovery_inspect_owned(volume, object, transaction, owner).await;
            }
            let plan_root = root.clone();
            let missing = observed.current_digest.is_none();
            let lease = os::acquire_namespace_mutation_lease_with_owner(&root, owner.clone()).await;
            let scope = recovery_operation_scope();
            // Same durable-mutation lane as the journal inspection above: this
            // plan closure runs inside every settle on the bulk-delete publish
            // path.
            let plan = os::run_blocking_namespace_operation_with_sync(lease, true, move || {
                Ok((|| {
                    let plan_rollback = plan_root.join(transaction.to_string());
                    #[cfg(target_os = "macos")]
                    let before_bytes = if plan_rollback.as_os_str().len() + 80 > os::MACOS_PATH_LIMIT {
                        let root_fd = open_object_root_fd(&plan_root)?;
                        let rb_fd = match root_fd.as_ref() {
                            Some(fd) => match open_macos_dir_component(fd, std::ffi::OsStr::new(&transaction.to_string())) {
                                Ok(dir) => Some(dir),
                                Err(err) if err.kind() == ErrorKind::NotFound => None,
                                Err(err) => return Err(to_file_error(err).into()),
                            },
                            None => None,
                        };
                        rb_fd
                            .as_ref()
                            .map(|fd| regular_bytes_at(fd, STORAGE_FORMAT_FILE_BACKUP, None))
                            .transpose()?
                            .flatten()
                    } else {
                        regular_metadata_bytes(&plan_rollback.join(STORAGE_FORMAT_FILE_BACKUP))?
                    };
                    #[cfg(not(target_os = "macos"))]
                    let before_bytes = regular_metadata_bytes(&plan_rollback.join(STORAGE_FORMAT_FILE_BACKUP))?;
                    let before = before_bytes.as_deref().map(FileMeta::load).transpose()?;
                    explicit_delete_plan_bounded(
                        &plan_root,
                        transaction,
                        before.as_ref(),
                        None,
                        missing,
                        scope.as_ref().map(|scope| scope.budget.as_ref()),
                    )?
                    .ok_or(DiskError::FileCorrupt)
                })())
            })
            .await
            .map_err(to_file_error)??;
            let sync = effective_durability(volume).syncs_recovery_protocol_state();
            for dir in plan.data_dirs {
                let relative = dir.strip_prefix(&root).map_err(|_| DiskError::InvalidPath)?;
                let data_dir = relative
                    .file_name()
                    .and_then(|name| name.to_str())
                    .and_then(|name| Uuid::parse_str(name).ok())
                    .ok_or(DiskError::FileCorrupt)?;
                let parent = relative.parent().filter(|parent| !parent.as_os_str().is_empty());
                let staged_object =
                    parent.map_or_else(|| object.to_owned(), |parent| format!("{object}/{}", parent.to_string_lossy()));
                self.reserve_version_delete_with_namespace_owner(volume, &staged_object, data_dir, transaction, owner.clone())
                    .await?;
                let reserved_name = format!("{RESERVED_DELETE_DATA_DIR_MARKER_PREFIX}{transaction}");
                let private_name = format!("{RECOVERY_DELETE_DATA_DIR_MARKER_PREFIX}{transaction}");
                let reserved = dir.join(&reserved_name);
                let private = dir.join(&private_name);
                #[cfg(target_os = "macos")]
                let renamed_macos = if dir.as_os_str().len() + 80 > os::MACOS_PATH_LIMIT {
                    let lease = os::acquire_namespace_mutation_lease_with_owner(&private, owner.clone()).await;
                    let dir_buf = dir.clone();
                    let pub_root = self.publication_root.clone();
                    os::run_blocking_namespace_operation_with_sync(lease, sync, move || {
                        macos_rollback::rename_in_dir_and_fsync(&dir_buf, &reserved_name, &private_name, sync, &pub_root)?;
                        Ok(())
                    })
                    .await
                    .map_err(macos_rollback::map_io_error)?;
                    true
                } else {
                    false
                };
                #[cfg(not(target_os = "macos"))]
                let renamed_macos = false;
                if !renamed_macos {
                    match os::rename_with_namespace_owner(&reserved, &private, owner.clone()).await {
                        Ok(()) => {}
                        Err(err) if err.kind() == ErrorKind::NotFound => {}
                        Err(err) => return Err(to_file_error(err).into()),
                    }
                    if sync {
                        os::fsync_dir_with_owner(&dir, owner.clone()).await.map_err(to_file_error)?;
                    }
                }
                if self
                    .delete_data_dir_with_namespace_owner(
                        volume,
                        &format!("{object}/{}", relative.to_string_lossy()),
                        DeleteOptions {
                            recursive: true,
                            old_data_dir: Some(transaction),
                            recoverable_delete: true,
                            ..Default::default()
                        },
                        owner.clone(),
                    )
                    .await?
                    == DataDirDeleteStatus::Deferred
                {
                    return Err(DiskError::DiskOngoingReq);
                }
            }
            #[cfg(target_os = "macos")]
            let removed_proofs_macos = if rollback.as_os_str().len() + 80 > os::MACOS_PATH_LIMIT {
                let proof_names = plan
                    .proof_files
                    .iter()
                    .map(|file| {
                        file.file_name()
                            .and_then(|name| name.to_str())
                            .map(str::to_owned)
                            .ok_or(DiskError::InvalidPath)
                    })
                    .collect::<Result<Vec<_>>>()?;
                let lease = os::acquire_namespace_mutation_lease_with_owner(&rollback, owner.clone()).await;
                let rb_buf = rollback.clone();
                let pub_root = self.publication_root.clone();
                os::run_blocking_namespace_operation_with_sync(lease, sync, move || {
                    let refs: Vec<&str> = proof_names.iter().map(String::as_str).collect();
                    macos_rollback::remove_files_and_fsync(&rb_buf, &refs, sync, &pub_root)
                })
                .await
                .map_err(macos_rollback::map_io_error)?;
                true
            } else {
                false
            };
            #[cfg(not(target_os = "macos"))]
            let removed_proofs_macos = false;
            if !removed_proofs_macos {
                for file in plan.proof_files {
                    match os::remove_file_with_owner(file, owner.clone()).await {
                        Ok(()) => {}
                        Err(err) if err.kind() == ErrorKind::NotFound => {}
                        Err(err) => return Err(to_file_error(err).into()),
                    }
                }
                if sync && fs::try_exists(&rollback).await.map_err(to_file_error)? {
                    os::fsync_dir_with_owner(&rollback, owner.clone())
                        .await
                        .map_err(to_file_error)?;
                }
            }
            self.delete_unleased_with_namespace_owner(
                volume,
                &format!("{object}/{transaction}"),
                &DeleteOptions {
                    immediate: true,
                    ..Default::default()
                },
                owner.clone(),
                None,
            )
            .await?;
            return self.delete_recovery_inspect_owned(volume, object, transaction, owner).await;
        }
        let journal = observed.journal.as_ref().ok_or(DiskError::FileCorrupt)?;
        let root = self.io_get_object_path(volume, object)?;
        let rollback = root.join(transaction.to_string());
        match action {
            DeleteRecoveryAction::PublishCommit => {
                if !observed.commit_data_safe {
                    return Err(DiskError::OutdatedXLMeta);
                }
                if matches!(observed.state, DeleteRecoveryState::QuorumCommitted | DeleteRecoveryState::CommitFinished) {
                    return Ok(observed);
                }
                let receipt = CommitReceipt {
                    journal: journal.clone(),
                    finished: false,
                };
                let inspect_after = (!cfg!(feature = "e2e-test-hooks")).then_some(object);
                let inspected = write_delete_rollback_files(
                    &self.publication_root,
                    volume,
                    &root,
                    transaction,
                    &[],
                    &[(DELETE_QUORUM_COMMITTED_FILE, &serde_json::to_vec(&receipt)?)],
                    inspect_after,
                    owner.clone(),
                )
                .await?;
                self.delete_recovery_barrier(volume, object, transaction, "DECISION").await?;
                if let Some(inspected) = inspected {
                    return Ok(inspected);
                }
            }
            DeleteRecoveryAction::FinishCommit
            | DeleteRecoveryAction::FinishReplacedMarker { .. }
            | DeleteRecoveryAction::FinishSupersededMarker { .. } => {
                if !matches!(observed.state, DeleteRecoveryState::QuorumCommitted | DeleteRecoveryState::CommitFinished)
                    || !observed.commit_data_safe
                {
                    return Err(DiskError::OutdatedXLMeta);
                }
                if observed.state == DeleteRecoveryState::CommitFinished {
                    return Ok(observed);
                }
                let mut replacement_target = None;
                if matches!(action, DeleteRecoveryAction::FinishCommit) && can_finish_below_markers(&observed) {
                    let bytes = self.read_all(volume, &format!("{object}/{STORAGE_FORMAT_FILE}")).await?;
                    if Some(digest(&bytes)) != observed.current_digest {
                        return Err(DiskError::OutdatedXLMeta);
                    }
                    let mut merged = FileMeta::load(&bytes)?;
                    let dirs = merged.delete_versions(&journal.requests)?;
                    let id = journal.deleted_versions[0];
                    let mut retained = observed
                        .current_versions
                        .iter()
                        .filter(|v| v.version_id.unwrap_or_default() != id);
                    if !dirs.into_iter().flatten().eq(journal.data_dirs.iter().copied()) {
                        return Err(DiskError::OutdatedXLMeta);
                    }
                    for v in &merged.versions {
                        if retained.next() != Some(&generation(v.into_fileinfo(volume, object, true)?)?) {
                            return Err(DiskError::OutdatedXLMeta);
                        }
                    }
                    if retained.next().is_some() {
                        return Err(DiskError::OutdatedXLMeta);
                    }
                    replacement_target = Some(Some(Bytes::from(merged.marshal_msg()?)));
                } else if !matches!(action, DeleteRecoveryAction::FinishCommit) {
                    // Never replay TARGET over a later purge even when the
                    // live metadata happens to equal the original again.
                    let incarnation = journal
                        .bucket_incarnation
                        .filter(|id| !id.is_nil())
                        .ok_or(DiskError::OutdatedXLMeta)?;
                    let marker = crate::disk::marker_identity(journal, incarnation).ok_or(DiskError::OutdatedXLMeta)?;
                    if let DeleteRecoveryAction::FinishReplacedMarker { successor } = &action {
                        if !marker.version_id.unwrap_or_default().is_nil()
                            || successor.deleted
                            || !successor.version_id.unwrap_or_default().is_nil()
                            || !matches!((successor.mod_time, marker.mod_time), (Some(next), Some(old)) if next > old)
                        {
                            return Err(DiskError::OutdatedXLMeta);
                        }
                    } else if let DeleteRecoveryAction::FinishSupersededMarker { purge } = &action {
                        if purge.protocol_version != journal.protocol_version
                            || purge.transaction.is_nil()
                            || purge.transaction == transaction
                            || purge.volume != volume
                            || purge.object != object
                            || purge.bucket_incarnation != Some(incarnation)
                            || journal.predecessors.contains(&purge.transaction)
                        {
                            return Err(DiskError::OutdatedXLMeta);
                        }
                        let removed = crate::disk::superseded_marker_generation(purge, transaction, &marker)
                            .ok_or(DiskError::OutdatedXLMeta)?;
                        if removed != &marker {
                            // Never accept a modified remote proof against a
                            // different generation recorded by this drive.
                            let local = self
                                .delete_recovery_inspect_owned(volume, object, purge.transaction, owner.clone())
                                .await?;
                            if local.state != DeleteRecoveryState::Absent
                                && local.journal.as_ref().is_none_or(|j| {
                                    crate::disk::superseded_marker_generation(j, transaction, &marker) != Some(removed)
                                })
                            {
                                return Err(DiskError::OutdatedXLMeta);
                            }
                        }
                    }
                    if journal.deleted_versions == [Uuid::nil()]
                        && observed.current_digest.is_some()
                        && observed.current_digest == journal.original_digest
                    {
                        // Adoption recorded the replacement but never published
                        // it. Apply both decisions in memory before reclaiming
                        // the old object's data. Never expose the purged marker.
                        if !journal.matches_adoption_source(&observed.current_versions) {
                            return Err(DiskError::OutdatedXLMeta);
                        }
                        let target = self
                            .read_delete_recovery_file(volume, object, &root, transaction, TARGET)
                            .await?;
                        if Some(digest(&target)) != journal.target_digest {
                            return Err(DiskError::OutdatedXLMeta);
                        }
                        let mut final_meta = FileMeta::load(&target)?;
                        let mut versions = final_meta
                            .versions
                            .iter()
                            .filter(|v| v.header.version_id.unwrap_or_default().is_nil());
                        let local = versions.next().ok_or(DiskError::OutdatedXLMeta)?;
                        if versions.next().is_some() || generation(local.into_fileinfo(volume, object, true)?)? != marker {
                            return Err(DiskError::OutdatedXLMeta);
                        }
                        final_meta.delete_versions(&[FileInfo {
                            name: object.to_owned(),
                            ..Default::default()
                        }])?;
                        replacement_target = Some(if final_meta.versions.is_empty() {
                            None
                        } else {
                            Some(Bytes::from(final_meta.marshal_msg()?))
                        });
                    }
                }
                for dir in journal.data_dirs.iter().filter(|_| has_data_dir_work) {
                    self.reserve_version_delete_with_namespace_owner(volume, object, *dir, transaction, owner.clone())
                        .await?;
                }
                if replacement_target.is_some()
                    || (matches!(action, DeleteRecoveryAction::FinishCommit)
                        && observed.current_digest == journal.original_digest)
                {
                    let target = match replacement_target {
                        Some(combined) => combined,
                        None if journal.target_digest.is_some() => Some(
                            self.read_delete_recovery_file(volume, object, &root, transaction, TARGET)
                                .await?,
                        ),
                        None => None,
                    };
                    if let Some(target) = target {
                        self.write_all_meta_with_namespace_owner(
                            volume,
                            &format!("{object}/{STORAGE_FORMAT_FILE}"),
                            target,
                            true,
                            owner.clone(),
                        )
                        .await?;
                    } else {
                        self.delete_file_with_namespace_owner(
                            &self.io_get_bucket_path(volume)?,
                            &root.join(STORAGE_FORMAT_FILE),
                            false,
                            false,
                            owner.clone(),
                            None,
                        )
                        .await?;
                        if effective_durability(volume).syncs_recovery_protocol_state() {
                            os::fsync_dir_with_owner(&root, owner.clone()).await.map_err(to_file_error)?;
                        }
                    }
                }
                if has_data_dir_work {
                    self.commit_reserved_version_delete_with_namespace_owner(volume, object, transaction, owner.clone())
                        .await?;
                    let sync = effective_durability(volume).syncs_recovery_protocol_state();
                    #[cfg(target_os = "macos")]
                    let removed_macos = if rollback.as_os_str().len() + 80 > os::MACOS_PATH_LIMIT {
                        let lease = os::acquire_namespace_mutation_lease_with_owner(&rollback, owner.clone()).await;
                        let rb_buf = rollback.clone();
                        let pub_root = self.publication_root.clone();
                        os::run_blocking_namespace_operation_with_sync(lease, sync, move || {
                            macos_rollback::remove_files_and_fsync(
                                &rb_buf,
                                &[STORAGE_FORMAT_FILE_BACKUP, DELETE_MARKER_ROLLBACK_FILE],
                                sync,
                                &pub_root,
                            )
                        })
                        .await
                        .map_err(macos_rollback::map_io_error)?;
                        true
                    } else {
                        false
                    };
                    #[cfg(not(target_os = "macos"))]
                    let removed_macos = false;
                    if !removed_macos {
                        os::remove_files_and_fsync_with_owner(
                            &rollback,
                            &[STORAGE_FORMAT_FILE_BACKUP, DELETE_MARKER_ROLLBACK_FILE],
                            sync,
                            None,
                            owner.clone(),
                        )
                        .await
                        .map_err(to_file_error)?;
                    }
                    let (_, complete) = self
                        .finish_version_delete(volume, object, transaction, true, owner.clone(), None)
                        .await?;
                    if !complete {
                        return Err(DiskError::DiskOngoingReq);
                    }
                }
                let sync = effective_durability(volume).syncs_recovery_protocol_state();
                for dir in journal.data_dirs.iter().filter(|_| has_data_dir_work) {
                    let dir_name = dir.to_string();
                    let staged = rollback.join(&dir_name);
                    #[cfg(target_os = "macos")]
                    let staged_is_dir = if staged.as_os_str().len() + 80 > os::MACOS_PATH_LIMIT {
                        match macos_rollback::stat_child(&rollback, &dir_name, &self.publication_root) {
                            Ok(Some((rustix::fs::FileType::Directory, _))) => true,
                            Ok(Some(_)) => return Err(DiskError::FileCorrupt),
                            Ok(None) => false,
                            Err(err) => return Err(macos_rollback::map_io_error(err)),
                        }
                    } else {
                        match fs::symlink_metadata(&staged).await {
                            Ok(metadata) if metadata.is_dir() => true,
                            Ok(_) => return Err(DiskError::FileCorrupt),
                            Err(err) if err.kind() == ErrorKind::NotFound => false,
                            Err(err) => return Err(to_file_error(err).into()),
                        }
                    };
                    #[cfg(not(target_os = "macos"))]
                    let staged_is_dir = match fs::symlink_metadata(&staged).await {
                        Ok(metadata) if metadata.is_dir() => true,
                        Ok(_) => return Err(DiskError::FileCorrupt),
                        Err(err) if err.kind() == ErrorKind::NotFound => false,
                        Err(err) => return Err(to_file_error(err).into()),
                    };
                    if staged_is_dir {
                        let staged_object = format!("{object}/{transaction}");
                        self.reserve_version_delete_with_namespace_owner(
                            volume,
                            &staged_object,
                            *dir,
                            transaction,
                            owner.clone(),
                        )
                        .await?;
                        let source_name = format!("{RESERVED_DELETE_DATA_DIR_MARKER_PREFIX}{transaction}");
                        let destination_name = format!("{RECOVERY_DELETE_DATA_DIR_MARKER_PREFIX}{transaction}");
                        #[cfg(target_os = "macos")]
                        let renamed_macos = if staged.as_os_str().len() + 80 > os::MACOS_PATH_LIMIT {
                            let dest_path = staged.join(&destination_name);
                            let lease = os::acquire_namespace_mutation_lease_with_owner(&dest_path, owner.clone()).await;
                            let staged_buf = staged.clone();
                            let pub_root = self.publication_root.clone();
                            let src_name = source_name.clone();
                            let dst_name = destination_name.clone();
                            os::run_blocking_namespace_operation_with_sync(lease, sync, move || {
                                macos_rollback::rename_in_dir_and_fsync(&staged_buf, &src_name, &dst_name, sync, &pub_root)?;
                                Ok(())
                            })
                            .await
                            .map_err(macos_rollback::map_io_error)?;
                            true
                        } else {
                            false
                        };
                        #[cfg(not(target_os = "macos"))]
                        let renamed_macos = false;
                        if !renamed_macos {
                            let source = staged.join(&source_name);
                            let destination = staged.join(&destination_name);
                            match os::rename_with_namespace_owner(&source, &destination, owner.clone()).await {
                                Ok(()) => {}
                                Err(err) if err.kind() == ErrorKind::NotFound => {}
                                Err(err) => return Err(to_file_error(err).into()),
                            }
                            if sync {
                                os::fsync_dir_with_owner(&staged, owner.clone())
                                    .await
                                    .map_err(to_file_error)?;
                            }
                        }
                        if self
                            .delete_data_dir_with_namespace_owner(
                                volume,
                                &format!("{staged_object}/{dir}"),
                                DeleteOptions {
                                    recursive: true,
                                    old_data_dir: Some(transaction),
                                    ..Default::default()
                                },
                                owner.clone(),
                            )
                            .await?
                            == DataDirDeleteStatus::Deferred
                        {
                            return Err(DiskError::DiskOngoingReq);
                        }
                    }
                }
                let receipt = CommitReceipt {
                    journal: journal.clone(),
                    finished: true,
                };
                let receipt_bytes = serde_json::to_vec(&receipt)?;
                let remove_before_publish: &[&'static str] = if has_data_dir_work {
                    &[]
                } else {
                    &[STORAGE_FORMAT_FILE_BACKUP, DELETE_MARKER_ROLLBACK_FILE]
                };
                if let Some(inspected) = write_delete_rollback_files(
                    &self.publication_root,
                    volume,
                    &root,
                    transaction,
                    remove_before_publish,
                    &[(FINISHED, &[]), (DELETE_QUORUM_COMMITTED_FILE, &receipt_bytes)],
                    Some(object),
                    owner.clone(),
                )
                .await?
                {
                    return Ok(inspected);
                }
            }
            DeleteRecoveryAction::FinalizeCommit | DeleteRecoveryAction::RollbackMarkersAfterPurge { .. } => {
                let retire = if let DeleteRecoveryAction::RollbackMarkersAfterPurge { successor, markers } = &action {
                    Box::pin(async {
                        // Verify the local successor before publishing anything. Never
                        // copy xl.meta.bkp: it contains an already purged payload.
                        let decision = self
                            .delete_recovery_inspect_owned(volume, object, *successor, owner.clone())
                            .await?;
                        let purge = decision.journal.as_ref().ok_or(DiskError::OutdatedXLMeta)?;
                        if observed.state != DeleteRecoveryState::NewPrepared
                            || decision.state != DeleteRecoveryState::CommitFinished
                            || !decision.commit_data_safe
                            || !purge.predecessors.contains(&transaction)
                            || purge.bucket_incarnation.is_none_or(|id| id.is_nil())
                            || purge.bucket_incarnation != journal.bucket_incarnation
                            || purge.target_digest.is_some()
                            || !journal.data_dirs.is_empty()
                            || markers.len() != journal.requests.len()
                            || markers.len() < 2
                            || markers.len() > 1000
                            || observed.current_digest != decision.current_digest
                        {
                            return Err(DiskError::OutdatedXLMeta);
                        }
                        let mut meta = FileMeta::new();
                        for marker in markers {
                            let id = marker.version_id.filter(|v| !v.is_nil()).ok_or(DiskError::OutdatedXLMeta)?;
                            if !marker.is_canonical_delete_marker()
                                || !marker.mark_deleted
                                || marker.tier_free_version()
                                || marker
                                    .delete_marker_incarnation()
                                    .is_some_and(|id| Some(id) != journal.bucket_incarnation)
                                || purge.deleted_versions.contains(&id)
                                || !journal
                                    .requests
                                    .iter()
                                    .any(|r| r.version_id == Some(id) && !r.deleted && !r.mark_deleted && !r.tier_free_version())
                                || meta.delete_version(marker)?.is_some()
                            {
                                return Err(DiskError::OutdatedXLMeta);
                            }
                        }
                        let restored = meta
                            .versions
                            .iter()
                            .map(|v| generation(v.into_fileinfo(volume, object, true)?))
                            .collect::<Result<Vec<_>>>()?;
                        if restored.len() != markers.len()
                            || restored.iter().any(|v| !v.deleted)
                            || !journal.original_versions.iter().all(|v| {
                                crate::disk::purges_generation(purge, v)
                                    || (restored.contains(v) && crate::disk::purges_generation(journal, v))
                            })
                        {
                            return Err(DiskError::OutdatedXLMeta);
                        }
                        if observed.current_digest.is_none() {
                            if observed.backup_digest.is_none() || observed.backup_digest != journal.original_digest {
                                return Err(DiskError::OutdatedXLMeta);
                            }
                            self.write_all_meta_with_namespace_owner(
                                volume,
                                &format!("{object}/{STORAGE_FORMAT_FILE}"),
                                Bytes::from(meta.marshal_msg()?),
                                true,
                                owner.clone(),
                            )
                            .await?;
                        } else if observed.current_versions != restored {
                            return Err(DiskError::OutdatedXLMeta);
                        }
                        Ok::<_, DiskError>(())
                    })
                    .await?;
                    // Keep the preparation until backup removal is durable. A retry
                    // after publication recognizes exactly the same marker list.
                    PREPARED
                } else {
                    if observed.state != DeleteRecoveryState::CommitFinished {
                        return Err(DiskError::DiskOngoingReq);
                    }
                    DELETE_QUORUM_COMMITTED_FILE
                };
                let bucket_path = self.io_get_bucket_path(volume)?;
                let mut file_leases = Vec::with_capacity(5);
                for name in [
                    STORAGE_FORMAT_FILE_BACKUP,
                    DELETE_MARKER_ROLLBACK_FILE,
                    TARGET,
                    PREPARED,
                    FINISHED,
                ] {
                    if name == retire {
                        continue;
                    }
                    let path = rollback.join(name);
                    let lease = os::acquire_namespace_mutation_lease_with_owner(&path, owner.clone()).await;
                    file_leases.push((name, path, lease));
                }
                let receipt_path = rollback.join(retire);
                let receipt_lease = os::acquire_namespace_mutation_lease_with_owner(&receipt_path, owner.clone()).await;
                let prune_paths: Vec<_> = rollback
                    .ancestors()
                    .take_while(|dir| *dir != bucket_path.as_path() && dir.starts_with(&bucket_path))
                    .map(Path::to_path_buf)
                    .collect();
                let mut prune_dirs = Vec::with_capacity(prune_paths.len());
                for dir in prune_paths {
                    let lease = os::acquire_namespace_mutation_lease_with_owner(&dir, owner.clone()).await;
                    prune_dirs.push((dir, lease));
                }
                let sync = effective_durability(volume).syncs_recovery_protocol_state();
                let (rollback_buf, root_buf, volume_str, object_str) =
                    (rollback.clone(), root.clone(), volume.to_owned(), object.to_owned());
                let publication_root = self.publication_root.clone();
                let scope = recovery_operation_scope();
                return os::run_blocking_namespace_operation_with_sync(receipt_lease, sync, move || {
                    #[cfg(target_os = "linux")]
                    let rollback_fd = Some(publication_root.open_directory(&rollback_buf)?);
                    #[cfg(target_os = "macos")]
                    let (macos_object_fd, rollback_fd) = if rollback_buf.as_os_str().len() + 80 > os::MACOS_PATH_LIMIT {
                        let (object_fd, rb_fd) =
                            macos_rollback::open_parent(&rollback_buf, publication_root.path()).map_err(|err| {
                                if err.raw_os_error() == Some(libc::ELOOP) {
                                    DiskError::InvalidPath.into()
                                } else {
                                    err
                                }
                            })?;
                        (Some(object_fd), Some(rb_fd))
                    } else {
                        (None, None)
                    };
                    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
                    let (_publication_root, rollback_fd) = (publication_root, None);
                    for (name, path, _) in &file_leases {
                        #[cfg(all(any(test, feature = "test-util"), not(windows)))]
                        os::prepared_publication_test_hooks::run(os::prepared_publication_test_hooks::Stage::Remove, path);
                        match unlink_child_file(rollback_fd.as_ref(), name, path) {
                            Ok(()) => {}
                            Err(err) if err.kind() == ErrorKind::NotFound => {}
                            Err(err) => return Err(err),
                        }
                    }
                    if sync {
                        os::fsync_directory_handle_std(&rollback_buf, rollback_fd.as_ref())?;
                    }
                    #[cfg(all(any(test, feature = "test-util"), not(windows)))]
                    os::prepared_publication_test_hooks::run(os::prepared_publication_test_hooks::Stage::Remove, &receipt_path);
                    // The decision or preparation remains authoritative until proof removal is
                    // durable and the pinned directory still owns this path.
                    #[cfg(target_os = "linux")]
                    if let Some(fd) = &rollback_fd
                        && !os::same_inode(fd, &publication_root.open_directory(&rollback_buf)?)?
                    {
                        return Err(DiskError::OutdatedXLMeta.into());
                    }
                    unlink_child_file(rollback_fd.as_ref(), retire, &receipt_path)?;
                    drop(rollback_fd);
                    #[cfg(target_os = "macos")]
                    let tx_name = transaction.to_string();
                    for (dir_path, _) in &prune_dirs {
                        #[cfg(all(any(test, feature = "test-util"), not(windows)))]
                        os::prepared_publication_test_hooks::run(os::prepared_publication_test_hooks::Stage::Remove, dir_path);
                        #[cfg(target_os = "macos")]
                        let rmdir_res = if dir_path == &rollback_buf
                            && let Some(ref obj_fd) = macos_object_fd
                        {
                            rustix::fs::unlinkat(obj_fd, tx_name.as_str(), rustix::fs::AtFlags::REMOVEDIR)
                                .map_err(std::io::Error::from)
                        } else {
                            std::fs::remove_dir(dir_path)
                        };
                        #[cfg(not(target_os = "macos"))]
                        let rmdir_res = std::fs::remove_dir(dir_path);
                        if let Err(err) = rmdir_res {
                            if is_dir_not_empty_error(&err) {
                                break;
                            }
                            if !is_benign_object_rmdir_error(&err) {
                                return Err(std::io::Error::other(FileAccessDeniedWithContext {
                                    path: dir_path.clone(),
                                    source: err,
                                }));
                            }
                        }
                    }
                    #[cfg(target_os = "macos")]
                    drop(macos_object_fd);
                    let inspected = inspection_with_markers_bounded(
                        &root_buf,
                        &volume_str,
                        &object_str,
                        transaction,
                        scope.as_ref().map(|scope| scope.budget.as_ref()),
                    )
                    .map(|(state, _)| state);
                    drop((file_leases, prune_dirs));
                    Ok(inspected)
                })
                .await
                .map_err(to_file_error)?;
            }
            DeleteRecoveryAction::Rollback => {
                if observed.state != DeleteRecoveryState::NewPrepared || !observed.rollback_data_complete {
                    return Err(DiskError::FileCorrupt);
                }
                let source = if observed.backup_digest.is_some() {
                    format!("{object}/{transaction}/{STORAGE_FORMAT_FILE_BACKUP}")
                } else {
                    format!("{object}/{STORAGE_FORMAT_FILE}")
                };
                if journal.original_digest.is_some() {
                    let bytes = self.read_all(volume, &source).await?;
                    let metadata = FileMeta::load(&bytes)?;
                    for version in &metadata.versions {
                        if version.header.version_type != rustfs_filemeta::VersionType::Object {
                            continue;
                        }
                        let mut info = version.into_fileinfo(volume, object, true)?;
                        info.hydrate_shard_integrity()?;
                        if info.inline_data() || info.is_remote() {
                            continue;
                        }
                        let dir = info.data_dir.filter(|id| !id.is_nil()).ok_or(DiskError::FileCorrupt)?;
                        let codec = coding::Erasure::try_new_with_options(
                            info.erasure.data_blocks,
                            info.erasure.parity_blocks,
                            info.erasure.block_size,
                            info.uses_legacy_checksum,
                        )
                        .map_err(DiskError::from)?;
                        #[cfg(target_os = "macos")]
                        let (live, staged) = {
                            let dir_str = dir.to_string();
                            let live_candidate = root.join(&dir_str);
                            let live = if live_candidate.as_os_str().len() > os::MACOS_PATH_LIMIT {
                                self.validate_transaction_child_path(volume, object, &root, dir)?;
                                live_candidate
                            } else {
                                self.io_get_object_path(volume, &format!("{object}/{dir}"))?
                            };
                            let staged_candidate = rollback.join(&dir_str);
                            let staged = if staged_candidate.as_os_str().len() > os::MACOS_PATH_LIMIT {
                                self.validate_transaction_child_path(volume, object, &root, transaction)?;
                                match macos_rollback::stat_child(&rollback, &dir_str, &self.publication_root) {
                                    Ok(Some((rustix::fs::FileType::Symlink, _))) => return Err(DiskError::InvalidPath),
                                    Ok(_) => {}
                                    Err(err) => return Err(macos_rollback::map_io_error(err)),
                                }
                                staged_candidate
                            } else {
                                self.io_get_object_path(volume, &format!("{object}/{transaction}/{dir}"))?
                            };
                            (live, staged)
                        };
                        #[cfg(not(target_os = "macos"))]
                        let (live, staged) = (
                            self.io_get_object_path(volume, &format!("{object}/{dir}"))?,
                            self.io_get_object_path(volume, &format!("{object}/{transaction}/{dir}"))?,
                        );
                        for part in &info.parts {
                            let name = format!("part.{}", part.number);
                            let checksum = info.erasure.get_checksum_info(part.number);
                            let algo = if info.uses_legacy_checksum && checksum.algorithm == HashAlgorithm::HighwayHash256S {
                                HashAlgorithm::HighwayHash256SLegacy
                            } else {
                                checksum.algorithm
                            };
                            if let Some(integrity) = &part.integrity {
                                verify_recovery_integrity_sources(
                                    &live,
                                    &staged,
                                    integrity,
                                    info.erasure.index.checked_sub(1).ok_or(DiskError::FileCorrupt)?,
                                    algo.clone(),
                                    &self.publication_root,
                                    owner.clone(),
                                )
                                .await?;
                            }
                            let mut checked = false;
                            for part_root in [&live, &staged] {
                                let path = part_root.join(&name);
                                #[cfg(target_os = "macos")]
                                let exists = if path.as_os_str().len() > os::MACOS_PATH_LIMIT {
                                    match macos_rollback::stat_child(part_root, &name, &self.publication_root) {
                                        Ok(Some((kind, _))) if kind.is_file() => true,
                                        Ok(Some(_)) => return Err(DiskError::InvalidPath),
                                        Ok(None) => false,
                                        Err(err) => return Err(macos_rollback::map_io_error(err)),
                                    }
                                } else {
                                    match fs::symlink_metadata(&path).await {
                                        Ok(metadata) if metadata.is_file() => true,
                                        Ok(_) => return Err(DiskError::InvalidPath),
                                        Err(err) if err.kind() == ErrorKind::NotFound => false,
                                        Err(err) => return Err(to_file_error(err).into()),
                                    }
                                };
                                #[cfg(not(target_os = "macos"))]
                                let exists = match fs::symlink_metadata(&path).await {
                                    Ok(metadata) if metadata.is_file() => true,
                                    Ok(_) => return Err(DiskError::InvalidPath),
                                    Err(err) if err.kind() == ErrorKind::NotFound => false,
                                    Err(err) => return Err(to_file_error(err).into()),
                                };
                                if !exists {
                                    continue;
                                }
                                self.bitrot_verify(
                                    &path,
                                    usize::try_from(
                                        codec.shard_file_size(i64::try_from(part.size).map_err(|_| DiskError::FileCorrupt)?),
                                    )
                                    .map_err(|_| DiskError::FileCorrupt)?,
                                    algo.clone(),
                                    codec.shard_size(),
                                    Duration::ZERO,
                                )
                                .await?;
                                checked = true;
                            }
                            if !checked {
                                return Err(DiskError::FileCorrupt);
                            }
                        }
                    }
                }
                if journal.original_digest.is_none() && journal.target_digest.is_none() {
                    #[cfg(target_os = "macos")]
                    let removed_macos = if rollback.as_os_str().len() + 80 > os::MACOS_PATH_LIMIT {
                        let lease = os::acquire_namespace_mutation_lease_with_owner(&rollback, owner.clone()).await;
                        let rb_buf = rollback.clone();
                        let pub_root = self.publication_root.clone();
                        os::run_blocking_namespace_operation(lease, move || {
                            macos_rollback::remove_files_and_fsync(&rb_buf, &[TARGET, PREPARED, FINISHED], false, &pub_root)
                        })
                        .await
                        .map_err(macos_rollback::map_io_error)?;
                        true
                    } else {
                        false
                    };
                    #[cfg(not(target_os = "macos"))]
                    let removed_macos = false;
                    if !removed_macos {
                        for name in [TARGET, PREPARED, FINISHED] {
                            match os::remove_file_with_owner(rollback.join(name), owner.clone()).await {
                                Ok(()) => {}
                                Err(err) if err.kind() == ErrorKind::NotFound => {}
                                Err(err) => return Err(to_file_error(err).into()),
                            }
                        }
                    }
                    self.delete_unleased_with_namespace_owner(
                        volume,
                        &format!("{object}/{transaction}"),
                        &DeleteOptions {
                            immediate: true,
                            ..Default::default()
                        },
                        owner.clone(),
                        None,
                    )
                    .await?;
                } else {
                    restore_delete_rollback_with_namespace_owner(
                        volume,
                        &root,
                        &root.join(STORAGE_FORMAT_FILE),
                        transaction,
                        &self.publication_root,
                        owner.clone(),
                    )
                    .await?;
                }
            }
            DeleteRecoveryAction::AdoptCommit { .. }
            | DeleteRecoveryAction::AdoptMarkerAfterPurge { .. }
            | DeleteRecoveryAction::AdoptHistoricalMarker { .. } => {
                return Err(DiskError::MethodNotAllowed);
            }
            DeleteRecoveryAction::DiscardLegacy
            | DeleteRecoveryAction::DiscardLegacyOnDisk { .. }
            | DeleteRecoveryAction::DiscardLegacyGroupOnDisk { .. } => {
                return Err(DiskError::MethodNotAllowed);
            }
        }
        self.delete_recovery_inspect_owned(volume, object, transaction, owner).await
    }

    pub(super) async fn delete_recovery_barrier(&self, volume: &str, object: &str, transaction: Uuid, stage: &str) -> Result<()> {
        barrier(volume, object, transaction, stage, &self.root).await
    }

    #[cfg(test)]
    pub(super) async fn try_fused_recoverable_delete_version(
        &self,
        volume: &str,
        object: &str,
        fi: &FileInfo,
        opts: &DeleteOptions,
        transaction: Uuid,
        owner: Option<Arc<dyn Send + Sync>>,
    ) -> Result<Option<()>> {
        self.try_fused_recoverable_delete_version_with_paths(volume, object, fi, opts, transaction, owner, None, 1)
            .await
    }

    #[expect(clippy::too_many_arguments)]
    pub(super) async fn try_fused_recoverable_delete_version_with_paths(
        &self,
        volume: &str,
        object: &str,
        fi: &FileInfo,
        opts: &DeleteOptions,
        transaction: Uuid,
        owner: Option<Arc<dyn Send + Sync>>,
        prevalidated_paths: Option<PrevalidatedDeleteContext>,
        batch_width: usize,
    ) -> Result<Option<()>> {
        if !opts.recoverable_delete
            || (fi.data_dir.is_some()
                && rustfs_utils::http::metadata_compat::contains_key_str(&fi.metadata, crate::disk::SPLIT_DELETE_PROOF))
            || opts.undo_write
            || opts.expected_delete_marker.is_some()
            || pool_meta_native::is_object(&self.root, volume, object)
            || has_delete_version_test_failpoints()
        {
            return Ok(None);
        }
        self.reject_multipart_delete_recovery_mutation(volume, object)?;
        self.wait_for_startup_cleanup().await;

        let (bucket_path, file_path, preopened_dir, metadata_lock, volume_lock) = match prevalidated_paths {
            Some(ctx) => {
                #[cfg(target_os = "linux")]
                if matches!(ctx.preopened_dir, PreopenedDeleteDir::MissingOrNotDir) {
                    return Ok(None);
                }
                let volume_lock = ctx
                    .volume_lock
                    .unwrap_or_else(|| os::disk_volume_mutation_lock(&self.root, volume));
                (ctx.bucket_path, ctx.file_path, ctx.preopened_dir, ctx.metadata_lock, volume_lock)
            }
            None => {
                let obj = self.get_object_path(volume, object)?;
                let (b, f) = self.io_get_bucket_and_object_path(volume, object)?;
                check_path_length(f.to_string_lossy().as_ref())?;
                let metadata_lock = os::lookup_metadata_mutation_lock(&obj);
                let volume_lock = os::disk_volume_mutation_lock(&self.root, volume);
                (b, f, PreopenedDeleteDir::Unopened, metadata_lock, volume_lock)
            }
        };
        let xl_path = path_join(&[file_path.as_path(), Path::new(STORAGE_FORMAT_FILE)]);
        let tx_name = transaction.to_string();
        let destination = file_path.join(&tx_name);
        let staging_root = if cfg!(target_os = "linux") {
            self.io_root().join(RUSTFS_META_TMP_BUCKET)
        } else {
            self.io_get_bucket_path(RUSTFS_META_TMP_BUCKET)?
        };
        let sync = effective_durability(volume).syncs_recovery_protocol_state();
        let incarnation = opts.delete_recovery_bucket_incarnation;
        let lease = os::acquire_namespace_mutation_lease_with_queue(&destination, self.blocking_queue.clone(), owner).await;
        let fi_clone = fi.clone();
        let volume_str = volume.to_owned();
        let object_str = object.to_owned();

        let recovery_scope = recovery_operation_scope();
        let reserve = self.delete_reserve.clone();
        let delete_log = self
            .delete_log
            .as_ref()
            .filter(|_| sync)
            .map(|log| (Arc::clone(log), self.io_root().to_path_buf()));
        type FusedStage1Outcome = Option<(Option<Uuid>, PathBuf, PreparedDeleteReceiptEntry)>;
        let publication_root = self.publication_root.clone();
        let queued = Queued::capture();
        let res = os::run_blocking_namespace_operation_with_sync(
            lease,
            sync,
            move || -> std::io::Result<Result<FusedStage1Outcome>> {
                let io = queued.start();
                #[cfg(unix)]
                let file_path_dir = match preopened_dir {
                    #[cfg(target_os = "linux")]
                    PreopenedDeleteDir::Opened(dir) => Some(dir),
                    #[cfg(target_os = "linux")]
                    PreopenedDeleteDir::MissingOrNotDir => return Ok(Ok(None)),
                    PreopenedDeleteDir::Unopened => match open_dir_fd(&file_path) {
                        Ok(dir) => Some(Arc::new(dir)),
                        Err(err) if matches!(err.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory) => {
                            return Ok(Ok(None));
                        }
                        Err(_) => None,
                    },
                };
                #[cfg(not(unix))]
                let file_path_dir: Option<Arc<std::fs::File>> = {
                    let _ = preopened_dir;
                    None
                };
                let buf = match read_child_regular_bytes(file_path_dir.as_deref(), STORAGE_FORMAT_FILE, &xl_path) {
                    Ok(buf) if buf.is_empty() => return Ok(Ok(None)),
                    Ok(buf) => buf,
                    Err(err) if err.kind() == ErrorKind::NotFound => return Ok(Ok(None)),
                    Err(err) => return Err(err),
                };
                type PreparedDeleteTuple =
                    (Option<Uuid>, Option<Vec<u8>>, Vec<u8>, DeleteRecoveryJournal, bool, bool, Option<bool>);
                let (old_dir, target, journal_raw, journal, sole_transaction, destination_missing, old_data_dir_state) =
                    match (|| -> Result<Option<PreparedDeleteTuple>> {
                        let (mut meta, inline_buf) = FileMeta::load_with_borrowed_inline_data(&buf)?;
                        super::admin_publication::protect(&publication_root, &meta, fi_clone.version_id)?;
                        if meta.versions.len() > 1 && !inline_buf.is_empty() {
                            meta.data.update(inline_buf);
                        }
                        let mut deleted_headers: Vec<_> = meta
                            .versions
                            .iter()
                            .map(|v| (v.header.version_id, std::mem::discriminant(&v.header.version_type)))
                            .collect();
                        let original_versions: Vec<_> = meta
                            .versions
                            .iter()
                            .map(|v| generation(v.into_fileinfo(&volume_str, &object_str, true)?))
                            .collect::<Result<_>>()?;
                        let cleanup = match meta.delete_version_with_cleanup(&fi_clone) {
                            Ok(cleanup) => cleanup,
                            Err(rustfs_filemeta::Error::FileNotFound | rustfs_filemeta::Error::FileVersionNotFound) => {
                                return Ok(None);
                            }
                            Err(err) => return Err(err.into()),
                        };
                        let old_dir = cleanup.and_then(|removed| removed.data_dir);
                        if old_dir.is_some_and(|dir| dir == transaction || dir.is_nil()) {
                            return Err(DiskError::FileCorrupt);
                        }
                        if !meta.versions.is_empty() && meta.data.as_slice().is_empty() && !inline_buf.is_empty() {
                            meta.data.update(inline_buf);
                        }
                        if !meta.versions.is_empty()
                            && let Some(removed) = cleanup
                        {
                            removed.remove_inline(&mut meta.data)?;
                        }
                        let mut old_path_to_verify = None;
                        if let Some(uuid) = old_dir {
                            let old_name = uuid.to_string();
                            let old_path = path_join(&[file_path.as_path(), Path::new(old_name.as_str())]);
                            #[cfg(target_os = "macos")]
                            if old_path.as_os_str().len() > os::MACOS_PATH_LIMIT {
                                check_path_length(xl_path.to_string_lossy().as_ref())?;
                            } else {
                                check_path_length(old_path.to_string_lossy().as_ref())?;
                            }
                            #[cfg(not(target_os = "macos"))]
                            check_path_length(old_path.to_string_lossy().as_ref())?;
                            old_path_to_verify = Some((old_name, old_path));
                        }
                        if !meta.versions.is_empty() {
                            if meta.versions.len() <= 8 {
                                deleted_headers.retain(|header| {
                                    !meta
                                        .versions
                                        .iter()
                                        .any(|v| (v.header.version_id, std::mem::discriminant(&v.header.version_type)) == *header)
                                });
                            } else {
                                let surviving: HashSet<_> = meta
                                    .versions
                                    .iter()
                                    .map(|v| (v.header.version_id, std::mem::discriminant(&v.header.version_type)))
                                    .collect();
                                deleted_headers.retain(|header| !surviving.contains(header));
                            }
                        }
                        let deleted_versions = deleted_headers.into_iter().map(|(id, _)| id.unwrap_or_default()).collect();
                        let target = (!meta.versions.is_empty()).then(|| meta.marshal_msg()).transpose()?;
                        let DeleteObjectDirScanOutcome {
                            predecessors,
                            mut sole_transaction,
                            destination_exists,
                            old_data_dir_exists,
                            scanned_file_path,
                        } = scan_delete_object_dir_entries(
                            file_path_dir.as_deref(),
                            &file_path,
                            &volume_str,
                            &object_str,
                            transaction,
                            incarnation,
                            old_dir,
                            &original_versions,
                            recovery_scope.as_ref().map(|scope| scope.budget.as_ref()),
                            65536,
                        )?;
                        if let Some((old_name, old_path)) = old_path_to_verify
                            && (!scanned_file_path || old_data_dir_exists)
                            && child_dir_has_entry(file_path_dir.as_deref(), &old_name, STORAGE_FORMAT_FILE, &old_path)?
                        {
                            return Ok(None);
                        }
                        sole_transaction &= predecessors.is_empty();
                        let mut sparse = fi_clone;
                        sparse.data = None;
                        let journal = DeleteRecoveryJournal {
                            protocol_version: DELETE_RECOVERY_PROTOCOL_VERSION,
                            volume: volume_str,
                            object: object_str,
                            transaction,
                            bucket_incarnation: incarnation,
                            original_digest: Some(digest(&buf)),
                            target_digest: target.as_deref().map(digest),
                            data_dirs: old_dir.into_iter().collect(),
                            deleted_versions,
                            requests: vec![sparse],
                            original_versions,
                            predecessors: predecessors.into_iter().collect(),
                        };
                        let raw = journal_bytes(&journal)?;
                        Ok(Some((
                            old_dir,
                            target,
                            raw,
                            journal,
                            sole_transaction,
                            scanned_file_path && !destination_exists,
                            scanned_file_path.then_some(old_data_dir_exists),
                        )))
                    })() {
                        Ok(Some(tuple)) => tuple,
                        Ok(None) => return Ok(Ok(None)),
                        Err(err) => return Ok(Err(err)),
                    };
                let create_private_stage = || {
                    let staged = match tempfile::Builder::new().prefix("delete-prep-").tempdir_in(&staging_root) {
                        Ok(dir) => dir,
                        Err(err) if err.kind() == ErrorKind::NotFound => {
                            std::fs::create_dir_all(&staging_root)?;
                            tempfile::Builder::new().prefix("delete-prep-").tempdir_in(&staging_root)?
                        }
                        Err(err) => return Err(err),
                    };
                    let staged_dir = staged.path().to_path_buf();
                    #[cfg(unix)]
                    let rollback_dir_fd = open_dir_fd(&staged_dir).ok().map(Arc::new);
                    #[cfg(not(unix))]
                    let rollback_dir_fd: Option<Arc<std::fs::File>> = None;
                    let backup_to_sync = if link_child_files_in_dirs(
                        file_path_dir.as_deref(),
                        STORAGE_FORMAT_FILE,
                        &file_path,
                        rollback_dir_fd.as_deref(),
                        STORAGE_FORMAT_FILE_BACKUP,
                        &staged_dir,
                    )
                    .is_err()
                    {
                        let file = create_and_write_child_file_in_dir(
                            rollback_dir_fd.as_deref(),
                            STORAGE_FORMAT_FILE_BACKUP,
                            &staged_dir,
                            &buf,
                        )?;
                        sync.then_some(file)
                    } else {
                        None
                    };
                    // Dirty both private files before the first data barrier so
                    // the filesystem can write them back together. TARGET must
                    // still be durable before either the log intent or activation.
                    let write = |name: &str, bytes: &[u8]| -> std::io::Result<_> {
                        let file = create_and_write_child_file_in_dir(rollback_dir_fd.as_deref(), name, &staged_dir, bytes)?;
                        Ok((sync && !bytes.is_empty()).then_some(file))
                    };
                    let target_to_sync = match target.as_deref() {
                        Some(bytes) => write(TARGET, bytes)?,
                        None => None,
                    };
                    let prepared_to_sync = write(PREPARED, &journal_raw)?;
                    if let Some(file) = target_to_sync {
                        io.barrier(DeleteBarrier::File, || file.sync_data())?;
                    }
                    #[cfg(test)]
                    preparation_io_fault::run(&destination)?;
                    Ok((staged, rollback_dir_fd, [backup_to_sync, prepared_to_sync]))
                };
                let private_stage = reserve.retry_after_enospc(&create_private_stage)?;
                // Occupied or unscanned transaction directories use the legacy protocol.
                // Writes to private staging do not publish a transaction.
                let logged = match delete_log.as_ref().filter(|_| destination_missing) {
                    Some((log, log_root)) => match (bucket_path.strip_prefix(log_root), file_path.strip_prefix(log_root)) {
                        (Ok(bucket_dir), Ok(object_dir)) => {
                            let intent = delete_log::Intent {
                                transaction,
                                bucket_dir,
                                object_dir,
                                data_dir: old_dir,
                                prepared: &journal_raw,
                                original: &buf,
                                target: target.as_deref(),
                            };
                            match log.log_intent(&intent, &metadata_lock)? {
                                Some(lsn) => {
                                    // Independent preparations may share the sync. Each key still
                                    // waits for its own durable INTENT before changing the namespace.
                                    io.barrier(DeleteBarrier::Log, || log.wait_for_batch(lsn, batch_width))?;
                                    Some((log, object_dir))
                                }
                                None => None,
                            }
                        }
                        _ => None,
                    },
                    None => None,
                };
                let barrier = sync && logged.is_none();
                let (staged, rollback_dir_fd) = if barrier {
                    let mut first_stage = Some(private_stage);
                    reserve.retry_after_enospc(|| {
                        // A retry needs new files and fresh writes. A second sync
                        // on a file with failed writeback cannot repair lost data.
                        let (staged, dir, files) = match first_stage.take() {
                            Some(stage) => stage,
                            None => create_private_stage()?,
                        };
                        #[cfg(test)]
                        preparation_io_fault::run(&destination.join(PREPARED))?;
                        for file in files.into_iter().flatten() {
                            io.barrier(DeleteBarrier::File, || file.sync_data())?;
                        }
                        io.sync_dir(staged.path(), dir.as_deref())?;
                        Ok((staged, dir))
                    })?
                } else {
                    let (staged, dir, _) = private_stage;
                    (staged, dir)
                };

                if !destination_missing {
                    match stat_child_entry_kind(file_path_dir.as_deref(), &tx_name, &destination) {
                        Ok(Some(ChildEntryKind::Directory)) => {
                            match rmdir_child_dir(file_path_dir.as_deref(), &tx_name, &destination) {
                                Ok(()) => {}
                                Err(err) if err.kind() == ErrorKind::NotFound => {}
                                Err(err) if is_dir_not_empty_error(&err) => return Ok(Err(DiskError::OutdatedXLMeta)),
                                Err(err) => return Err(err),
                            }
                        }
                        Ok(Some(_)) => return Ok(Err(DiskError::OutdatedXLMeta)),
                        Ok(None) => {}
                        Err(err) => return Err(err),
                    }
                }
                let staged_dir = staged.keep();
                let mut directory_published = false;
                let publication = (|| -> std::io::Result<bool> {
                    os::record_native_publication(&destination);
                    if let Err(err) = reserve
                        .retry_after_enospc(|| rename_into_dir_fd(&staged_dir, file_path_dir.as_deref(), &tx_name, &destination))
                    {
                        let _ = std::fs::remove_dir_all(&staged_dir);
                        return Err(err);
                    }
                    directory_published = true;
                    let old_data_path = match (old_dir, old_data_dir_state) {
                        (None, _) | (_, Some(false)) => None,
                        (Some(uuid), Some(true)) => {
                            let name = uuid.to_string();
                            let path = file_path.join(&name);
                            Some((name, path))
                        }
                        (Some(uuid), None) => {
                            let name = uuid.to_string();
                            let path = file_path.join(&name);
                            match stat_child_entry_kind(file_path_dir.as_deref(), &name, &path)? {
                                Some(ChildEntryKind::Directory) => Some((name, path)),
                                Some(ChildEntryKind::Symlink) => return Err(DiskError::InvalidPath.into()),
                                Some(ChildEntryKind::Other) | None => None,
                            }
                        }
                    };
                    if barrier {
                        // The rename is visible even if its sync fails. Keep the
                        // prepared journal and backup for rollback in that case.
                        io.sync_dir(&file_path, file_path_dir.as_deref())?;
                    }
                    #[cfg(all(test, unix))]
                    fused_prepare_checkpoint::run(&file_path);
                    let mut reserved_data_path = None;
                    if let Some((old_dir_name, old_path)) = old_data_path {
                        let reserved_name = format!("{RESERVED_DELETE_DATA_DIR_MARKER_PREFIX}{transaction}");
                        #[cfg(unix)]
                        let old_dir_file = if let Some(parent_fd) = file_path_dir.as_deref() {
                            use rustix::fs::{AtFlags, FileType, Mode, OFlags, openat, statat};
                            use rustix::io::Errno;
                            match openat(
                                parent_fd,
                                old_dir_name.as_str(),
                                OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                                Mode::empty(),
                            ) {
                                Ok(fd) => Some(std::fs::File::from(fd)),
                                Err(err) => {
                                    let io_err = match err {
                                        Errno::LOOP => DiskError::InvalidPath.into(),
                                        Errno::NOTDIR => {
                                            match statat(parent_fd, old_dir_name.as_str(), AtFlags::SYMLINK_NOFOLLOW) {
                                                Ok(st) if FileType::from_raw_mode(st.st_mode) == FileType::Symlink => {
                                                    DiskError::InvalidPath.into()
                                                }
                                                Err(Errno::NOENT) => std::io::Error::from(Errno::NOENT),
                                                _ => std::io::Error::from(Errno::NOTDIR),
                                            }
                                        }
                                        other => std::io::Error::from(other),
                                    };
                                    if logged.is_none() {
                                        let _ = remove_child_dir_all_if_exists(file_path_dir.as_deref(), &tx_name, &destination);
                                    }
                                    return Err(io_err);
                                }
                            }
                        } else {
                            open_child_dir_fd(None, &old_dir_name, &old_path)
                        };
                        #[cfg(not(unix))]
                        let old_dir_file = open_child_dir_fd(file_path_dir.as_deref(), &old_dir_name, &old_path);
                        let reserve_res = reserve.retry_after_enospc(|| -> std::io::Result<()> {
                            #[cfg(test)]
                            preparation_io_fault::run(&old_path.join(&reserved_name))?;
                            let marker =
                                create_and_write_child_file_in_dir(old_dir_file.as_ref(), &reserved_name, &old_path, &[])?;
                            if barrier {
                                io.barrier(DeleteBarrier::File, || marker.sync_all())?;
                                io.sync_dir(&old_path, old_dir_file.as_ref())?;
                            }
                            Ok(())
                        });
                        if let Err(err) = reserve_res {
                            if logged.is_none() {
                                let _ = unlink_child_file(old_dir_file.as_ref(), &reserved_name, &old_path.join(&reserved_name));
                                let _ = remove_child_dir_all_if_exists(file_path_dir.as_deref(), &tx_name, &destination);
                            }
                            return Err(err);
                        }
                        reserved_data_path = Some((old_path, reserved_name, old_dir_file));
                    }
                    if let Some(ref target_bytes) = target {
                        // A provisional head must stay outside the published recovery transaction.
                        let target_in_rollback = destination.join(TARGET);
                        let linked_xl = staging_root.join(format!("delete-xl-{}", Uuid::new_v4()));
                        os::record_native_publication(&xl_path);
                        let linked = match link_from_dir_fd(rollback_dir_fd.as_deref(), TARGET, &target_in_rollback, &linked_xl) {
                            Ok(()) => true,
                            Err(err) if err.kind() == ErrorKind::AlreadyExists => {
                                let _ = std::fs::remove_file(&linked_xl);
                                link_from_dir_fd(rollback_dir_fd.as_deref(), TARGET, &target_in_rollback, &linked_xl).is_ok()
                            }
                            Err(_) => false,
                        };
                        let write_res = if linked {
                            let rename_res = reserve.retry_after_enospc(|| {
                                rename_into_dir_fd(&linked_xl, file_path_dir.as_deref(), STORAGE_FORMAT_FILE, &xl_path)
                            });
                            if rename_res.is_err() {
                                let _ = std::fs::remove_file(&linked_xl);
                            }
                            rename_res
                        } else {
                            (|| -> std::io::Result<()> {
                                let staged_xl =
                                    reserve.retry_after_enospc(|| stage_recovery_file(&staging_root, target_bytes, sync, &io))?;
                                reserve.retry_after_enospc(|| {
                                    rename_into_dir_fd(staged_xl.path(), file_path_dir.as_deref(), STORAGE_FORMAT_FILE, &xl_path)
                                })
                            })()
                        };
                        if let Err(err) = write_res {
                            if logged.is_none() {
                                if let Some((old_path, reserved_name, old_dir_file)) = &reserved_data_path {
                                    let _ =
                                        unlink_child_file(old_dir_file.as_ref(), reserved_name, &old_path.join(reserved_name));
                                }
                                let _ = remove_child_dir_all_if_exists(file_path_dir.as_deref(), &tx_name, &destination);
                            }
                            return Err(err);
                        }
                    } else if let Err(err) = unlink_child_file(file_path_dir.as_deref(), STORAGE_FORMAT_FILE, &xl_path)
                        && err.kind() != ErrorKind::NotFound
                    {
                        if logged.is_none() {
                            if let Some((old_path, reserved_name, old_dir_file)) = &reserved_data_path {
                                let _ = unlink_child_file(old_dir_file.as_ref(), reserved_name, &old_path.join(reserved_name));
                            }
                            let _ = remove_child_dir_all_if_exists(file_path_dir.as_deref(), &tx_name, &destination);
                        }
                        return Err(err);
                    }
                    if barrier {
                        io.sync_dir(&file_path, file_path_dir.as_deref())?;
                    }
                    let had_old_data_dir = reserved_data_path.is_some();
                    if let Some((old_path, reserved_name, old_dir_file)) = reserved_data_path {
                        let recovery_name = format!("{RECOVERY_DELETE_DATA_DIR_MARKER_PREFIX}{transaction}");
                        match rename_in_same_dir_fd_in_dir(old_dir_file.as_ref(), &reserved_name, &recovery_name, &old_path) {
                            Ok(()) if barrier => io.sync_dir(&old_path, old_dir_file.as_ref())?,
                            Ok(()) => {}
                            Err(err) if err.kind() == ErrorKind::NotFound => {}
                            Err(err) => return Err(err),
                        }
                    }
                    Ok(had_old_data_dir)
                })();
                let had_old_data_dir = match publication {
                    Ok(had_old_data_dir) => had_old_data_dir,
                    Err(err) => {
                        if let Some((log, relative)) = logged {
                            // An owned PREPARED record is sufficient for legacy recovery.
                            // An unpublished, unchanged key can be handed over with no journal.
                            let (can_handover, cancelled) =
                                match stat_child_entry_kind(file_path_dir.as_deref(), &tx_name, &destination) {
                                    Ok(Some(ChildEntryKind::Directory)) => {
                                        let published_dir = open_child_dir_fd(file_path_dir.as_deref(), &tx_name, &destination);
                                        let owns_transaction = if file_path_dir.is_some() && published_dir.is_none() {
                                            false
                                        } else {
                                            let transaction_file_matches = |name: &str, expected: &[u8]| {
                                                read_child_regular_bytes(published_dir.as_ref(), name, &destination.join(name))
                                                    .is_ok_and(|bytes| bytes == expected)
                                            };
                                            transaction_file_matches(PREPARED, &journal_raw)
                                                && transaction_file_matches(STORAGE_FORMAT_FILE_BACKUP, &buf)
                                                && match target.as_deref() {
                                                    Some(expected) => transaction_file_matches(TARGET, expected),
                                                    None => matches!(
                                                        read_child_regular_bytes(
                                                            published_dir.as_ref(),
                                                            TARGET,
                                                            &destination.join(TARGET),
                                                        ),
                                                        Err(error) if error.kind() == ErrorKind::NotFound
                                                    ),
                                                }
                                        };
                                        (owns_transaction, false)
                                    }
                                    Ok(None) => {
                                        let unchanged =
                                            read_child_regular_bytes(file_path_dir.as_deref(), STORAGE_FORMAT_FILE, &xl_path)
                                                .is_ok_and(|current| current == buf);
                                        // ENOSPC from the initial rename leaves the key untouched.
                                        // Other rename failures may have an indeterminate outcome.
                                        (unchanged, unchanged && !directory_published && err.kind() == ErrorKind::StorageFull)
                                    }
                                    Ok(Some(_)) | Err(_) => (false, false),
                                };
                            if cancelled {
                                log.cancel_unpublished(transaction, relative)
                                    .inspect_err(|error| log.fail(error))?;
                            } else if can_handover {
                                log.handover(transaction, relative).inspect_err(|error| log.fail(error))?;
                            } else {
                                // Preserve the INTENT when a write failure leaves ownership uncertain.
                                log.fail(&err);
                            }
                        }
                        return Err(err);
                    }
                };
                Ok(Ok(Some((
                    old_dir.filter(|_| had_old_data_dir),
                    destination,
                    PreparedDeleteReceiptEntry {
                        bucket_path,
                        file_path,
                        staging_root,
                        journal_raw,
                        journal,
                        sole_transaction,
                        had_old_data_dir,
                        prepared_synced: sync,
                        rollback_dir_fd,
                        file_path_dir,
                        metadata_lock,
                        volume_lock,
                    },
                ))))
            },
        )
        .await
        .map_err(to_file_error)??;

        let Some((old_dir, destination, receipt_entry)) = res else {
            return Ok(None);
        };
        put_prepared_delete_receipt(destination, receipt_entry);
        if let Some(uuid) = old_dir {
            self.io_backend
                .invalidate_cached_fds_under(volume, &format!("{object}/{uuid}"));
        }
        Ok(Some(()))
    }

    #[cfg(test)]
    pub(crate) async fn try_publish_prepared_delete_local(
        &self,
        volume: &str,
        object: &str,
        transaction: Uuid,
        namespace_owner: Option<Arc<dyn Send + Sync>>,
    ) -> Result<Option<(DeleteRecoveryJournal, bool, bool)>> {
        Ok(self
            .try_publish_prepared_delete_local_with_budget(volume, object, transaction, namespace_owner, None, 1)
            .await?
            .map(|(journal, sole, satisfied, _state)| (journal, sole, satisfied)))
    }

    pub(crate) async fn try_publish_prepared_delete_local_with_budget(
        &self,
        volume: &str,
        object: &str,
        transaction: Uuid,
        namespace_owner: Option<Arc<dyn Send + Sync>>,
        work_budget: Option<Arc<crate::object_api::DeleteRecoveryWorkBudget>>,
        batch_width: usize,
    ) -> Result<Option<(DeleteRecoveryJournal, bool, bool, Option<LocalPublishedDeleteState>)>> {
        let namespace_owner = self.usage_watch_binding.owner(volume, namespace_owner);
        if transaction.is_nil() {
            return Err(DiskError::InvalidPath);
        }
        let mut tx_buf = Uuid::encode_buffer();
        let tx_name: &str = transaction.hyphenated().encode_lower(&mut tx_buf);
        let rollback_open_path = if volume != RUSTFS_META_MULTIPART_BUCKET {
            self.io_get_object_open_path(volume, object).ok().map(|p| p.join(tx_name))
        } else {
            None
        };
        let cached_prepared = rollback_open_path.as_deref().and_then(take_prepared_delete_receipt);
        let (bucket_path, root, staging_root, metadata_lock, volume_lock, cached_receipt) = match cached_prepared {
            Some(entry) => (
                Some(entry.bucket_path),
                entry.file_path,
                entry.staging_root,
                entry.metadata_lock,
                entry.volume_lock,
                Some((
                    entry.journal_raw,
                    entry.journal,
                    entry.sole_transaction,
                    entry.had_old_data_dir,
                    entry.prepared_synced,
                    entry.rollback_dir_fd,
                    entry.file_path_dir,
                )),
            ),
            None => {
                self.reject_multipart_delete_recovery_mutation(volume, object)?;
                if !safe_path(object, false) {
                    return Err(DiskError::InvalidPath);
                }
                let obj_path = self.get_object_path(volume, object)?;
                let metadata_lock = os::lookup_metadata_mutation_lock(&obj_path);
                let volume_lock = os::disk_volume_mutation_lock(&self.root, volume);
                (
                    None,
                    self.io_get_object_path(volume, object)?,
                    self.io_get_bucket_path(RUSTFS_META_TMP_BUCKET)?,
                    metadata_lock,
                    volume_lock,
                    None,
                )
            }
        };
        // Lock ordering: metadata_lock -> volume_lock -> namespace_lock.
        // Only this request's own cached Stage 1 entry keeps a logged delete
        // on the log; any other caller hands it over first.
        let metadata_owner = os::acquire_metadata_mutation_lease_allowing(
            &metadata_lock,
            namespace_owner,
            cached_receipt.is_some().then_some(transaction),
        )
        .await?;
        let volume_guard = volume_lock.clone().read_owned().await;
        let owner: Option<Arc<dyn Send + Sync>> = Some(Arc::new((metadata_owner, volume_guard)));
        // The receipt cache normalizes aliases. Only reuse the lookup buffer
        // when it names the same root as the validated entry.
        let rollback = rollback_open_path
            .filter(|path| path.parent() == Some(root.as_path()))
            .unwrap_or_else(|| root.join(tx_name));
        let receipt_path = rollback.join(DELETE_QUORUM_COMMITTED_FILE);
        let sync = effective_durability(volume).syncs_recovery_protocol_state();
        let receipt_namespace_lock = os::lookup_namespace_mutation_lock(&receipt_path);
        let lease =
            os::acquire_namespace_mutation_lease_with_lock_and_queue(&receipt_namespace_lock, self.blocking_queue.clone(), owner)
                .await;
        let volume_str = volume.to_owned();
        let object_str = object.to_owned();

        let reserve = self.delete_reserve.clone();
        let delete_log = self
            .delete_log
            .clone()
            .filter(|_| sync && cached_receipt.is_some())
            .and_then(|log| {
                root.strip_prefix(self.io_root())
                    .ok()
                    .map(|relative| (log, relative.to_path_buf()))
            });
        type PublishDeleteFastReturn = (DeleteRecoveryJournal, bool, bool, Option<(PathBuf, PublishedDeleteReceiptEntry)>);
        let publication_root = self.publication_root.clone();
        let queued = Queued::capture();
        let res = os::run_blocking_namespace_operation_with_sync(
            lease,
            sync,
            move || -> std::io::Result<Result<Option<PublishDeleteFastReturn>>> {
                let io = queued.start();
                let _publication_root = publication_root;
                if let Some((
                    journal_raw,
                    journal,
                    sole_transaction,
                    had_old_data_dir,
                    prepared_synced,
                    rollback_dir_fd,
                    file_path_dir,
                )) = cached_receipt
                    && child_regular_file_exists_in_dir(rollback_dir_fd.as_deref(), PREPARED, &rollback)
                {
                    // Share the immutable Stage 1 PREPARED inode; any later receipt update must replace the entry by rename.
                    let logged = delete_log.filter(|(log, relative)| log.state(transaction, relative) == Some(false));
                    let barrier = sync && logged.is_none();
                    let linked = if !sync || prepared_synced {
                        os::record_native_publication(&receipt_path);
                        reserve
                            .retry_after_enospc(|| {
                                #[cfg(test)]
                                preparation_io_fault::run(&receipt_path)?;
                                link_child_files_in_dirs(
                                    rollback_dir_fd.as_deref(),
                                    PREPARED,
                                    &rollback,
                                    rollback_dir_fd.as_deref(),
                                    DELETE_QUORUM_COMMITTED_FILE,
                                    &rollback,
                                )
                            })
                            .is_ok()
                    } else {
                        false
                    };
                    if !linked {
                        let tmp_receipt = staging_root.join(format!("receipt-{}.tmp", Uuid::new_v4()));
                        let receipt_bytes = format_commit_receipt_bytes(&journal_raw, false);
                        let write_res = (|| -> std::io::Result<()> {
                            reserve.retry_after_enospc(|| {
                                let mut file = std::fs::File::create(&tmp_receipt)?;
                                std::io::Write::write_all(&mut file, &receipt_bytes)?;
                                if barrier && !receipt_bytes.is_empty() {
                                    io.barrier(DeleteBarrier::File, || file.sync_data())?;
                                }
                                #[cfg(test)]
                                preparation_io_fault::run(&receipt_path)?;
                                Ok(())
                            })?;
                            os::record_native_publication(&receipt_path);
                            reserve.retry_after_enospc(|| {
                                rename_into_dir_fd(
                                    &tmp_receipt,
                                    rollback_dir_fd.as_deref(),
                                    DELETE_QUORUM_COMMITTED_FILE,
                                    &receipt_path,
                                )
                            })?;
                            Ok(())
                        })();
                        if let Err(err) = write_res {
                            let _ = std::fs::remove_file(&tmp_receipt);
                            return Err(err);
                        }
                    }
                    if barrier {
                        io.sync_dir(&rollback, rollback_dir_fd.as_deref())?;
                    }
                    if let Some((log, relative)) = logged {
                        // The receipt's barrier: COMMIT is durable before the
                        // disk reports the receipt as published.
                        match log.log_commit(transaction, &relative)? {
                            Some(lsn) => io.barrier(DeleteBarrier::Log, || log.wait_for_batch(lsn, batch_width))?,
                            None => io.sync_dir(&rollback, rollback_dir_fd.as_deref())?,
                        }
                    }
                    let published_entry = bucket_path.map(|bucket_path| {
                        (
                            rollback,
                            PublishedDeleteReceiptEntry {
                                bucket_path,
                                file_path: root,
                                staging_root,
                                journal_raw,
                                had_old_data_dir,
                                rollback_dir_fd,
                                file_path_dir,
                                metadata_lock,
                                volume_lock,
                                receipt_namespace_lock,
                            },
                        )
                    });
                    return Ok(Ok(Some((journal, sole_transaction, true, published_entry))));
                }
                #[cfg(target_os = "macos")]
                let macos_rollback_fd = if rollback.as_os_str().len() + 80 > os::MACOS_PATH_LIMIT {
                    match open_object_root_fd(&root) {
                        Ok(Some(r_fd)) => match open_macos_dir_component(&r_fd, std::ffi::OsStr::new(&transaction.to_string())) {
                            Ok(fd) => Some(fd),
                            Err(err) if err.kind() == ErrorKind::NotFound => return Ok(Ok(None)),
                            Err(err) => return Ok(Err(to_file_error(err).into())),
                        },
                        Ok(None) => return Ok(Ok(None)),
                        Err(err) => return Ok(Err(err)),
                    }
                } else {
                    None
                };
                #[cfg(not(target_os = "macos"))]
                let macos_rollback_fd: Option<std::fs::File> = None;
                #[cfg(target_os = "macos")]
                let prepared_res = if let Some(ref rb_fd) = macos_rollback_fd {
                    regular_bytes_at(rb_fd, PREPARED, Some(MAX_METADATA))
                } else {
                    regular_bytes(&rollback.join(PREPARED))
                };
                #[cfg(not(target_os = "macos"))]
                let prepared_res = regular_bytes(&rollback.join(PREPARED));
                let prepared = match prepared_res {
                    Ok(Some(bytes)) => bytes,
                    Ok(None) => return Ok(Ok(None)),
                    Err(e) => return Ok(Err(e)),
                };
                let Ok(journal) = serde_json::from_slice::<DeleteRecoveryJournal>(&prepared) else {
                    return Ok(Err(DiskError::FileCorrupt));
                };
                if journal.protocol_version != DELETE_RECOVERY_PROTOCOL_VERSION
                    || journal.volume != volume_str
                    || journal.object != object_str
                    || journal.transaction != transaction
                    || journal.transaction.is_nil()
                    || journal.data_dirs.iter().any(|id| id.is_nil() || *id == transaction)
                {
                    return Ok(Err(DiskError::FileCorrupt));
                }
                let target_satisfied = match journal.target_digest {
                    None => match regular_file_exists(&root.join(STORAGE_FORMAT_FILE)) {
                        Ok(exists) => !exists,
                        Err(e) => return Ok(Err(e)),
                    },
                    Some(expected_target) => match regular_bytes(&root.join(STORAGE_FORMAT_FILE)) {
                        Ok(Some(bytes)) => digest(&bytes) == expected_target,
                        Ok(None) => false,
                        Err(e) => return Ok(Err(e)),
                    },
                };
                if !target_satisfied {
                    return Ok(Ok(None));
                }
                let mut sole_transaction = journal.predecessors.is_empty();
                if sole_transaction {
                    match std::fs::read_dir(&root) {
                        Ok(entries) => {
                            for entry in recovery_entries(entries, work_budget.as_deref()) {
                                let entry = entry?;
                                let Ok(name) = entry.file_name().into_string() else {
                                    sole_transaction = false;
                                    break;
                                };
                                if let Some(id) = canonical_uuid(&name).filter(|id| !id.is_nil())
                                    && id != transaction
                                {
                                    let dir_path = entry.path();
                                    #[cfg(target_os = "macos")]
                                    let is_surviving_data_dir = if dir_path.as_os_str().len() + 80 > os::MACOS_PATH_LIMIT {
                                        let child_fd = open_object_root_fd(&root)
                                            .ok()
                                            .flatten()
                                            .and_then(|r_fd| open_macos_dir_component(&r_fd, std::ffi::OsStr::new(&name)).ok());
                                        journal.original_versions.iter().any(|v| v.data_dir == Some(id))
                                            && child_fd.as_ref().is_some_and(|fd| {
                                                [PREPARED, DELETE_QUORUM_COMMITTED_FILE, STORAGE_FORMAT_FILE_BACKUP]
                                                    .iter()
                                                    .all(|marker| {
                                                        matches!(
                                                            rustix::fs::statat(
                                                                fd,
                                                                *marker,
                                                                rustix::fs::AtFlags::SYMLINK_NOFOLLOW
                                                            ),
                                                            Err(rustix::io::Errno::NOENT)
                                                        )
                                                    })
                                            })
                                    } else {
                                        journal.original_versions.iter().any(|v| v.data_dir == Some(id))
                                            && !dir_path.join(PREPARED).exists()
                                            && !dir_path.join(DELETE_QUORUM_COMMITTED_FILE).exists()
                                            && backup_absent(&dir_path)
                                    };
                                    #[cfg(not(target_os = "macos"))]
                                    let is_surviving_data_dir = journal.original_versions.iter().any(|v| v.data_dir == Some(id))
                                        && !dir_path.join(PREPARED).exists()
                                        && !dir_path.join(DELETE_QUORUM_COMMITTED_FILE).exists()
                                        && backup_absent(&dir_path);
                                    if !is_surviving_data_dir {
                                        sole_transaction = false;
                                        break;
                                    }
                                }
                            }
                        }
                        Err(err) if err.kind() == ErrorKind::NotFound => {}
                        Err(err) => return Err(err),
                    }
                }
                let receipt = CommitReceipt {
                    journal,
                    finished: false,
                };
                let receipt_bytes = serde_json::to_vec(&receipt).map_err(std::io::Error::other)?;
                let staged = reserve.retry_after_enospc(|| stage_recovery_file(&staging_root, &receipt_bytes, sync, &io))?;
                os::record_native_publication(&receipt_path);
                reserve.retry_after_enospc(|| {
                    rename_into_dir_fd(staged.path(), macos_rollback_fd.as_ref(), DELETE_QUORUM_COMMITTED_FILE, &receipt_path)
                })?;
                if sync {
                    io.sync_dir(&rollback, macos_rollback_fd.as_ref())?;
                }
                Ok(Ok(Some((receipt.journal, sole_transaction, target_satisfied, None))))
            },
        )
        .await
        .map_err(to_file_error)?;

        let Some((journal, sole_transaction, target_satisfied, published_entry)) = res? else {
            return Ok(None);
        };
        let state = published_entry.map(|(rollback, entry)| LocalPublishedDeleteState {
            rollback,
            entry: Some(entry),
        });
        Ok(Some((journal, sole_transaction, target_satisfied, state)))
    }

    #[cfg(test)]
    pub(crate) async fn try_finish_and_finalize_prepared_delete_local(
        &self,
        volume: &str,
        object: &str,
        transaction: Uuid,
        journal: &DeleteRecoveryJournal,
        namespace_owner: Option<Arc<dyn Send + Sync>>,
    ) -> Result<bool> {
        self.try_finish_and_finalize_prepared_delete_local_with_budget(
            volume,
            object,
            transaction,
            journal,
            namespace_owner,
            None,
            None,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn try_finish_and_finalize_prepared_delete_local_with_budget(
        &self,
        volume: &str,
        object: &str,
        transaction: Uuid,
        journal: &DeleteRecoveryJournal,
        namespace_owner: Option<Arc<dyn Send + Sync>>,
        work_budget: Option<Arc<crate::object_api::DeleteRecoveryWorkBudget>>,
        mut published_state: Option<LocalPublishedDeleteState>,
    ) -> Result<bool> {
        let namespace_owner = self.usage_watch_binding.owner(volume, namespace_owner);
        fn ignore_not_found(res: std::io::Result<()>) -> std::io::Result<()> {
            match res {
                Ok(()) => Ok(()),
                Err(err) if err.kind() == ErrorKind::NotFound => Ok(()),
                Err(err) => Err(err),
            }
        }
        if transaction.is_nil() {
            return Err(DiskError::InvalidPath);
        }
        let tx_name = transaction.to_string();
        let direct_entry = published_state.as_mut().and_then(|s| s.entry.take());
        let cached_published = match direct_entry {
            Some(entry) => Some(entry),
            None => {
                let rollback_open_path = if volume != RUSTFS_META_MULTIPART_BUCKET {
                    self.io_get_object_open_path(volume, object).ok().map(|p| p.join(&tx_name))
                } else {
                    None
                };
                let cached = rollback_open_path.as_deref().and_then(take_published_delete_receipt);
                if cached.is_none()
                    && let Some(ref tx_open) = rollback_open_path
                {
                    let _ = take_prepared_delete_receipt(tx_open);
                }
                cached
            }
        };
        let (
            bucket_path,
            staging_root,
            root,
            cached_journal_raw,
            cached_had_old_data_dir,
            mut rollback_dir_fd,
            mut file_path_dir,
            metadata_lock,
            volume_lock,
            cached_receipt_namespace_lock,
        ) = match cached_published {
            Some(entry) => (
                entry.bucket_path,
                entry.staging_root,
                entry.file_path,
                Some(entry.journal_raw),
                Some(entry.had_old_data_dir),
                entry.rollback_dir_fd,
                entry.file_path_dir,
                entry.metadata_lock,
                entry.volume_lock,
                Some(entry.receipt_namespace_lock),
            ),
            None => {
                self.reject_multipart_delete_recovery_mutation(volume, object)?;
                if !safe_path(object, false) {
                    return Err(DiskError::InvalidPath);
                }
                let obj_path = self.get_object_path(volume, object)?;
                let metadata_lock = os::lookup_metadata_mutation_lock(&obj_path);
                let volume_lock = os::disk_volume_mutation_lock(&self.root, volume);
                (
                    self.io_get_bucket_path(volume)?,
                    self.io_get_bucket_path(RUSTFS_META_TMP_BUCKET)?,
                    self.io_get_object_path(volume, object)?,
                    None,
                    None,
                    None,
                    None,
                    metadata_lock,
                    volume_lock,
                    None,
                )
            }
        };
        // Lock ordering: metadata_lock -> volume_lock -> namespace_lock.
        let fast_entry = cached_journal_raw.is_some();
        let metadata_owner =
            os::acquire_metadata_mutation_lease_allowing(&metadata_lock, namespace_owner, fast_entry.then_some(transaction))
                .await?;
        let volume_guard = volume_lock.read_owned().await;
        let owner: Option<Arc<dyn Send + Sync>> = Some(Arc::new((metadata_owner, volume_guard)));
        let rollback = root.join(&tx_name);
        let receipt_path = rollback.join(DELETE_QUORUM_COMMITTED_FILE);
        let sync = effective_durability(volume).syncs_recovery_protocol_state();
        // A committed logged delete needs no cleanup barriers: until the
        // next checkpoint syncs it, replay can repeat the cleanup.
        let logged = self.delete_log.clone().filter(|_| fast_entry && sync).and_then(|log| {
            let relative = root.strip_prefix(self.io_root()).ok()?;
            (log.state(transaction, relative) == Some(true)).then(|| (log, relative.to_path_buf()))
        });
        let barrier = sync && logged.is_none();

        let mut claims: Vec<SnapshotLeaseDeleteClaim> = Vec::with_capacity(journal.data_dirs.len());
        for data_dir in &journal.data_dirs {
            let key = SnapshotLeaseKey {
                volume: volume.to_owned(),
                path: format!("{object}/{data_dir}"),
            };
            let opts = DeleteOptions {
                recursive: true,
                old_data_dir: Some(transaction),
                ..Default::default()
            };
            let Some(claim) = self.claim_snapshot_delete(key, SnapshotPendingDelete::Ordinary(opts)) else {
                for prior in claims {
                    prior.finish(false);
                }
                return Ok(false);
            };
            claims.push(claim);
        }

        let data_dirs = if cached_had_old_data_dir == Some(false) {
            Vec::new()
        } else {
            journal.data_dirs.clone()
        };
        let has_original = journal.original_digest.is_some();
        let has_target = journal.target_digest.is_some();
        let journal_for_receipt = cached_journal_raw.is_none().then(|| journal.clone());
        let receipt_namespace_lock =
            cached_receipt_namespace_lock.unwrap_or_else(|| os::lookup_namespace_mutation_lock(&receipt_path));
        let lease =
            os::acquire_namespace_mutation_lease_with_lock_and_queue(&receipt_namespace_lock, self.blocking_queue.clone(), owner)
                .await;
        let reserve = self.delete_reserve.clone();
        let publication_root = self.publication_root.clone();
        let res = os::run_blocking_namespace_operation_with_sync(lease, sync, move || -> std::io::Result<bool> {
            #[cfg(not(target_os = "macos"))]
            let _publication_root = publication_root;
            #[cfg(target_os = "macos")]
            let long_macos_path = rollback.as_os_str().len() + 128 > os::MACOS_PATH_LIMIT;
            #[cfg(not(target_os = "macos"))]
            let long_macos_path = false;
            #[cfg(target_os = "macos")]
            if long_macos_path {
                if file_path_dir.is_none() {
                    match macos_rollback::open_dir_below(publication_root.path(), &root) {
                        Ok(fd) => file_path_dir = Some(Arc::new(fd)),
                        Err(err) if err.kind() == ErrorKind::NotFound => {}
                        Err(err) if err.raw_os_error() == Some(libc::ELOOP) => return Err(DiskError::InvalidPath.into()),
                        Err(err) => return Err(err),
                    }
                }
                if rollback_dir_fd.is_none()
                    && let Some(root_fd) = file_path_dir.as_deref()
                {
                    match macos_rollback::open_dir_component(root_fd, std::ffi::OsStr::new(&tx_name)) {
                        Ok(fd) => rollback_dir_fd = Some(Arc::new(std::fs::File::from(fd))),
                        Err(err) if err.kind() == ErrorKind::NotFound => {}
                        Err(err) if err.raw_os_error() == Some(libc::ELOOP) => return Err(DiskError::InvalidPath.into()),
                        Err(err) => return Err(err),
                    }
                }
            }
            let persist_receipt = |finished: bool, rb_fd: Option<&std::fs::File>| -> std::io::Result<()> {
                let receipt_bytes = match &cached_journal_raw {
                    Some(raw) => format_commit_receipt_bytes(raw, finished),
                    None => {
                        let receipt = CommitReceipt {
                            journal: journal_for_receipt
                                .clone()
                                .ok_or_else(|| std::io::Error::other("missing journal for receipt"))?,
                            finished,
                        };
                        serde_json::to_vec(&receipt).map_err(std::io::Error::other)?
                    }
                };
                if long_macos_path && rb_fd.is_none() {
                    return Err(std::io::Error::from(ErrorKind::NotFound));
                }
                let staged_receipt = reserve
                    .retry_after_enospc(|| stage_recovery_file(&staging_root, &receipt_bytes, barrier, &Worker::default()))?;
                os::record_native_publication(&receipt_path);
                reserve.retry_after_enospc(|| {
                    rename_into_dir_fd(staged_receipt.path(), rb_fd, DELETE_QUORUM_COMMITTED_FILE, &receipt_path)
                })?;
                if barrier {
                    let _ = os::fsync_directory_handle_std(&rollback, rb_fd);
                }
                Ok(())
            };
            let unlink_rollback_child = |rb_fd: Option<&std::fs::File>, name: &str, path: &Path| -> std::io::Result<()> {
                if long_macos_path && rb_fd.is_none() {
                    return Ok(());
                }
                ignore_not_found(unlink_child_file(rb_fd, name, path))
            };
            let mut had_physical_data_dirs = false;
            let fast_cleanup = cached_journal_raw.is_some();
            if !data_dirs.is_empty() {
                let committed = format!("{DELETE_DATA_DIR_MARKER_PREFIX}{transaction}");
                let recovery_committed = format!("{RECOVERY_DELETE_DATA_DIR_MARKER_PREFIX}{transaction}");
                let reserved = format!("{RESERVED_DELETE_DATA_DIR_MARKER_PREFIX}{transaction}");
                // A backup may appear after publication. Defer before unlinking
                // anything in that directory so recovery can verify the payload.
                let bases: &[(&Path, bool)] = if fast_cleanup {
                    &[(&root, true)]
                } else {
                    &[(&root, true), (&rollback, false)]
                };
                for data_dir in &data_dirs {
                    let data_dir_str = data_dir.to_string();
                    for &(base, is_root) in bases {
                        let dir_path = base.join(&data_dir_str);
                        let base_fd = if is_root {
                            file_path_dir.as_deref()
                        } else {
                            rollback_dir_fd.as_deref()
                        };
                        #[cfg(target_os = "macos")]
                        if long_macos_path {
                            use rustix::fs::{AtFlags, Dir, FileType, statat};
                            use rustix::io::Errno;
                            let Some(parent_fd) = base_fd else {
                                continue;
                            };
                            let data_dir_fd =
                                match macos_rollback::open_dir_component(parent_fd, std::ffi::OsStr::new(&data_dir_str)) {
                                    Ok(fd) => std::fs::File::from(fd),
                                    Err(err) if err.kind() == ErrorKind::NotFound => continue,
                                    Err(err) if err.raw_os_error() == Some(libc::ELOOP) => {
                                        return Err(DiskError::InvalidPath.into());
                                    }
                                    Err(err) => return Err(err),
                                };
                            had_physical_data_dirs = true;
                            let mut removable = Vec::new();
                            let mut preserve_dir = false;
                            let dir_stream = Dir::new(data_dir_fd.try_clone()?).map_err(std::io::Error::from)?;
                            for entry in recovery_entries_at(dir_stream, work_budget.as_deref()) {
                                let entry = entry?;
                                let raw_name = entry.file_name();
                                let Ok(name) = raw_name.to_str() else {
                                    preserve_dir = true;
                                    continue;
                                };
                                if name == STORAGE_FORMAT_FILE_BACKUP {
                                    return Ok(false);
                                }
                                let kind = match entry.file_type() {
                                    FileType::Unknown => match statat(&data_dir_fd, raw_name, AtFlags::SYMLINK_NOFOLLOW) {
                                        Ok(st) => FileType::from_raw_mode(st.st_mode),
                                        Err(Errno::NOENT) => continue,
                                        Err(err) => return Err(err.into()),
                                    },
                                    kind => kind,
                                };
                                if kind == FileType::RegularFile
                                    && (delete_recovery_part_file(name)
                                        || name == committed
                                        || name == recovery_committed
                                        || name == reserved
                                        || is_delete_transaction_marker(name, RESERVED_DELETE_DATA_DIR_MARKER_PREFIX))
                                {
                                    removable.push((name.to_owned(), dir_path.join(name)));
                                } else {
                                    preserve_dir = true;
                                }
                            }
                            for (name, path) in removable {
                                ignore_not_found(unlink_child_file(Some(&data_dir_fd), &name, &path))?;
                            }
                            let mut dir_removed = false;
                            if !preserve_dir {
                                drop(data_dir_fd);
                                match rmdir_child_dir(Some(parent_fd), &data_dir_str, &dir_path) {
                                    Ok(()) => dir_removed = true,
                                    Err(err) if err.kind() == ErrorKind::NotFound => dir_removed = true,
                                    Err(err) if is_dir_not_empty_error(&err) => {}
                                    Err(err) => return Err(err),
                                }
                                if !dir_removed && barrier {
                                    match macos_rollback::open_dir_component(parent_fd, std::ffi::OsStr::new(&data_dir_str)) {
                                        Ok(fd) => {
                                            let f = std::fs::File::from(fd);
                                            os::fsync_directory_handle_std(&dir_path, Some(&f))?;
                                        }
                                        Err(err) if err.kind() == ErrorKind::NotFound => {}
                                        Err(err) if err.raw_os_error() == Some(libc::ELOOP) => {
                                            return Err(DiskError::InvalidPath.into());
                                        }
                                        Err(err) => return Err(err),
                                    }
                                }
                            } else if barrier {
                                os::fsync_directory_handle_std(&dir_path, Some(&data_dir_fd))?;
                            }
                            continue;
                        }
                        match std::fs::read_dir(&dir_path) {
                            Ok(entries) => {
                                had_physical_data_dirs = true;
                                let data_dir_fd =
                                    base_fd.and_then(|parent_fd| open_child_dir_fd(Some(parent_fd), &data_dir_str, &dir_path));
                                let mut removable = Vec::new();
                                let mut preserve_dir = false;
                                for entry in recovery_entries(entries, work_budget.as_deref()) {
                                    let entry = entry?;
                                    let name = entry.file_name();
                                    let Some(name) = name.to_str() else {
                                        preserve_dir = true;
                                        continue;
                                    };
                                    if name == STORAGE_FORMAT_FILE_BACKUP {
                                        return Ok(false);
                                    }
                                    if entry.file_type()?.is_file()
                                        && (delete_recovery_part_file(name)
                                            || name == committed
                                            || name == recovery_committed
                                            || name == reserved
                                            || is_delete_transaction_marker(name, RESERVED_DELETE_DATA_DIR_MARKER_PREFIX))
                                    {
                                        removable.push((name.to_owned(), entry.path()));
                                    } else {
                                        preserve_dir = true;
                                    }
                                }
                                for (name, path) in removable {
                                    #[cfg(all(windows, feature = "test-util"))]
                                    os::prepared_publication_test_hooks::run(
                                        os::prepared_publication_test_hooks::Stage::Remove,
                                        &path,
                                    );
                                    ignore_not_found(unlink_child_file(data_dir_fd.as_ref(), &name, &path))?;
                                }
                                let mut dir_removed = false;
                                if !preserve_dir {
                                    drop(data_dir_fd);
                                    let rmdir_res = rmdir_child_dir(base_fd, &data_dir_str, &dir_path);
                                    match rmdir_res {
                                        Ok(()) => dir_removed = true,
                                        Err(err) if err.kind() == ErrorKind::NotFound => dir_removed = true,
                                        Err(err) if is_dir_not_empty_error(&err) => {}
                                        Err(err) => return Err(err),
                                    }
                                    if !dir_removed && barrier {
                                        os::fsync_dir_std(&dir_path)?;
                                    }
                                } else if barrier {
                                    os::fsync_directory_handle_std(&dir_path, data_dir_fd.as_ref())?;
                                }
                            }
                            Err(err) if err.kind() == ErrorKind::NotFound => {}
                            Err(err) => return Err(err),
                        }
                    }
                }
            }
            if had_physical_data_dirs && barrier && (file_path_dir.is_some() || (!long_macos_path && root.is_dir())) {
                os::fsync_directory_handle_std(&root, file_path_dir.as_deref())?;
            }
            if fast_cleanup {
                let backup_or_marker = if has_original {
                    Some(STORAGE_FORMAT_FILE_BACKUP)
                } else if has_target {
                    Some(DELETE_MARKER_ROLLBACK_FILE)
                } else {
                    None
                };
                if let Some(name) = backup_or_marker
                    && let Err(err) = unlink_rollback_child(rollback_dir_fd.as_deref(), name, &rollback.join(name))
                {
                    if has_target || had_physical_data_dirs {
                        let _ = persist_receipt(true, rollback_dir_fd.as_deref());
                    }
                    drop(rollback_dir_fd.take());
                    drop(file_path_dir.take());
                    return Err(err);
                }
                for name in [PREPARED, FINISHED].into_iter().chain(has_target.then_some(TARGET)) {
                    let path = rollback.join(name);
                    #[cfg(all(any(test, feature = "test-util"), not(windows)))]
                    os::prepared_publication_test_hooks::run(os::prepared_publication_test_hooks::Stage::Remove, &path);
                    if let Err(err) = unlink_rollback_child(rollback_dir_fd.as_deref(), name, &path) {
                        if has_target || had_physical_data_dirs {
                            let _ = persist_receipt(true, rollback_dir_fd.as_deref());
                        }
                        drop(rollback_dir_fd.take());
                        drop(file_path_dir.take());
                        return Err(err);
                    }
                }
            } else {
                for name in [STORAGE_FORMAT_FILE_BACKUP, DELETE_MARKER_ROLLBACK_FILE] {
                    if let Err(err) = unlink_rollback_child(rollback_dir_fd.as_deref(), name, &rollback.join(name)) {
                        if has_target || had_physical_data_dirs {
                            let _ = persist_receipt(true, rollback_dir_fd.as_deref());
                        }
                        drop(rollback_dir_fd.take());
                        drop(file_path_dir.take());
                        return Err(err);
                    }
                }
                for name in [PREPARED, TARGET, FINISHED] {
                    let path = rollback.join(name);
                    #[cfg(all(any(test, feature = "test-util"), not(windows)))]
                    os::prepared_publication_test_hooks::run(os::prepared_publication_test_hooks::Stage::Remove, &path);
                    if let Err(err) = unlink_rollback_child(rollback_dir_fd.as_deref(), name, &path) {
                        if has_target || had_physical_data_dirs {
                            let _ = persist_receipt(true, rollback_dir_fd.as_deref());
                        }
                        drop(rollback_dir_fd.take());
                        drop(file_path_dir.take());
                        return Err(err);
                    }
                }
            }
            if barrier {
                let sync_res = if long_macos_path && rollback_dir_fd.is_none() {
                    Err(std::io::Error::from(ErrorKind::NotFound))
                } else {
                    os::fsync_directory_handle_std(&rollback, rollback_dir_fd.as_deref())
                };
                if let Err(err) = sync_res {
                    if has_target || had_physical_data_dirs {
                        let _ = persist_receipt(true, rollback_dir_fd.as_deref());
                    }
                    drop(rollback_dir_fd.take());
                    drop(file_path_dir.take());
                    return Err(err);
                }
            }
            #[cfg(all(any(test, feature = "test-util"), not(windows)))]
            os::prepared_publication_test_hooks::run(os::prepared_publication_test_hooks::Stage::Remove, &receipt_path);
            let receipt_unlink_res =
                unlink_rollback_child(rollback_dir_fd.as_deref(), DELETE_QUORUM_COMMITTED_FILE, &receipt_path);
            if let Err(err) = receipt_unlink_res {
                if has_target || had_physical_data_dirs {
                    let _ = persist_receipt(true, rollback_dir_fd.as_deref());
                }
                drop(rollback_dir_fd.take());
                drop(file_path_dir.take());
                return Err(err);
            }
            drop(rollback_dir_fd.take());
            // Walk borrowed paths only as far as the first nonempty prefix.
            for dir_path in rollback
                .ancestors()
                .take_while(|dir| *dir != bucket_path.as_path() && dir.starts_with(&bucket_path))
            {
                #[cfg(all(any(test, feature = "test-util"), not(windows)))]
                os::prepared_publication_test_hooks::run(os::prepared_publication_test_hooks::Stage::Remove, dir_path);
                let rmdir_res = if dir_path == rollback {
                    let r = if long_macos_path && file_path_dir.is_none() {
                        Ok(())
                    } else {
                        rmdir_child_dir(file_path_dir.as_deref(), &tx_name, dir_path)
                    };
                    drop(file_path_dir.take());
                    r
                } else {
                    drop(file_path_dir.take());
                    std::fs::remove_dir(dir_path)
                };
                if let Err(err) = rmdir_res {
                    if is_dir_not_empty_error(&err) {
                        break;
                    }
                    if !is_benign_object_rmdir_error(&err) {
                        return Err(std::io::Error::other(FileAccessDeniedWithContext {
                            path: dir_path.to_path_buf(),
                            source: err,
                        }));
                    }
                }
                if has_target {
                    break;
                }
            }
            // A cancelled async waiter cannot strand the completed cleanup
            // in the log while the blocking finalizer still owns the leases.
            if let Some((log, relative)) = logged {
                log.finish(transaction, &relative);
            }
            Ok(true)
        })
        .await;

        let ok = matches!(res, Ok(true));
        for claim in claims {
            claim.finish(ok);
        }
        if ok && !self.delete_reserve.is_armed() {
            let reserve = self.delete_reserve.clone();
            let lease = os::acquire_namespace_mutation_lease_with_owner(self.io_root(), None).await;
            let _ = os::run_blocking_namespace_operation_with_sync(lease, true, move || reserve.replenish()).await;
        }
        res.map_err(|err| to_file_error(err).into())
    }

    pub(crate) async fn try_publish_prepared_delete_batch_local_with_budget(
        &self,
        volume: &str,
        items: &[crate::disk::PreparedDeleteBatchItem],
        namespace_owner: Option<Arc<dyn Send + Sync>>,
        work_budget: Option<Arc<crate::object_api::DeleteRecoveryWorkBudget>>,
    ) -> Result<PreparedDeleteBatchPublishOutcome> {
        use futures::stream::StreamExt as _;

        if items.is_empty() {
            return Ok(PreparedDeleteBatchPublishOutcome {
                results: Vec::new(),
                work_limit_exceeded: false,
            });
        }
        let concurrency = prepared_delete_batch_concurrency(items.iter().map(|item| item.object.as_str()));
        let mut results: Vec<Option<PreparedDeletePublishEntry>> = (0..items.len()).map(|_| None).collect();
        let mut work_limit_exceeded = false;
        // Put completed receipts straight into their original slots. A limit
        // of one retains alias ordering. Always drain the batch on errors.
        let mut invalid_path = false;
        let mut publications = futures::stream::iter((0..items.len()).map(|idx| {
            let item = &items[idx];
            let owner = namespace_owner.clone();
            let budget = work_budget.clone();
            async move {
                let outcome = self
                    .try_publish_prepared_delete_local_with_budget(
                        volume,
                        &item.object,
                        item.transaction,
                        owner,
                        budget,
                        concurrency.min(items.len()),
                    )
                    .await;
                (idx, outcome)
            }
        }))
        .buffer_unordered(concurrency);
        while let Some((idx, outcome)) = publications.next().await {
            match outcome {
                Ok(entry) => results[idx] = entry,
                Err(DiskError::InvalidPath) => invalid_path = true,
                Err(DiskError::DeleteRecoveryWorkLimit) => work_limit_exceeded = true,
                Err(_) => {}
            }
        }
        if invalid_path {
            return Err(DiskError::InvalidPath);
        }
        Ok(PreparedDeleteBatchPublishOutcome {
            results,
            work_limit_exceeded,
        })
    }

    pub(crate) async fn try_finish_and_finalize_prepared_delete_batch_local_with_budget(
        &self,
        volume: &str,
        items: &[crate::disk::FinishPreparedDeleteBatchItem],
        namespace_owner: Option<Arc<dyn Send + Sync>>,
        work_budget: Option<Arc<crate::object_api::DeleteRecoveryWorkBudget>>,
        published_states: Vec<Option<LocalPublishedDeleteState>>,
    ) -> Result<PreparedDeleteBatchFinalizeOutcome> {
        use futures::stream::StreamExt as _;

        if items.is_empty() {
            return Ok(PreparedDeleteBatchFinalizeOutcome {
                results: Vec::new(),
                work_limit_exceeded: false,
            });
        }
        let concurrency = prepared_delete_batch_concurrency(items.iter().map(|item| item.object.as_str()));
        let mut results = vec![false; items.len()];
        let mut work_limit_exceeded = false;
        let mut state_iter = published_states.into_iter();
        let indexed_states: Vec<(usize, Option<LocalPublishedDeleteState>)> =
            (0..items.len()).map(|idx| (idx, state_iter.next().flatten())).collect();
        let outcomes: Vec<_> =
            if concurrency > 1 {
                futures::stream::iter(indexed_states.into_iter().map(
                    |(idx, state): (usize, Option<LocalPublishedDeleteState>)| {
                        let item = &items[idx];
                        let namespace_owner = namespace_owner.clone();
                        let work_budget = work_budget.clone();
                        async move {
                            let res = self
                                .try_finish_and_finalize_prepared_delete_local_with_budget(
                                    volume,
                                    &item.object,
                                    item.transaction,
                                    &item.journal,
                                    namespace_owner,
                                    work_budget,
                                    state,
                                )
                                .await;
                            (idx, res)
                        }
                    },
                ))
                .buffer_unordered(concurrency)
                .collect()
                .await
            } else {
                let mut sequential = Vec::with_capacity(items.len());
                for (idx, state) in indexed_states {
                    let item = &items[idx];
                    let res = self
                        .try_finish_and_finalize_prepared_delete_local_with_budget(
                            volume,
                            &item.object,
                            item.transaction,
                            &item.journal,
                            namespace_owner.clone(),
                            work_budget.clone(),
                            state,
                        )
                        .await;
                    sequential.push((idx, res));
                }
                sequential
            };
        for (idx, outcome) in outcomes {
            match outcome {
                Ok(done) => results[idx] = done,
                Err(DiskError::InvalidPath) => return Err(DiskError::InvalidPath),
                Err(DiskError::DeleteRecoveryWorkLimit) => work_limit_exceeded = true,
                Err(_) => {}
            }
        }
        Ok(PreparedDeleteBatchFinalizeOutcome {
            results,
            work_limit_exceeded,
        })
    }
}

#[cfg(not(feature = "e2e-test-hooks"))]
async fn barrier(_volume: &str, _object: &str, _transaction: Uuid, _stage: &str, _drive: &Path) -> Result<()> {
    Ok(())
}

#[cfg(feature = "e2e-test-hooks")]
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct BarrierArm {
    nonce: String,
    bucket: String,
    object: String,
    stage: String,
    #[serde(default)]
    disk: Option<String>,
}

#[cfg(feature = "e2e-test-hooks")]
async fn barrier(volume: &str, object: &str, transaction: Uuid, stage: &str, drive: &Path) -> Result<()> {
    let Some(directory) = std::env::var_os("RUSTFS_DELETE_RECOVERY_BARRIER_DIR").map(PathBuf::from) else {
        return Ok(());
    };
    let bytes = match fs::read(directory.join("arm.json")).await {
        Ok(bytes) => bytes,
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(()),
        Err(err) => return Err(to_file_error(err).into()),
    };
    let arm: BarrierArm = serde_json::from_slice(&bytes)?;
    if arm.bucket != volume
        || arm.object != object
        || arm.stage != stage
        || arm.disk.as_deref().is_some_and(|disk| Path::new(disk) != drive)
    {
        return Ok(());
    }
    if arm.nonce.is_empty()
        || arm.nonce.len() > 64
        || !arm
            .nonce
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
    {
        return Err(DiskError::InvalidPath);
    }
    let drive_hash = rustfs_utils::crypto::hex(digest(drive.to_string_lossy().as_bytes()));
    let observation = serde_json::json!({"transaction": transaction, "bucket": volume, "object": object, "stage": stage, "pid": std::process::id(), "drive": drive});
    fs::write(
        directory.join(format!("reached.{}.{}.{}.json", arm.nonce, std::process::id(), &drive_hash[..16])),
        serde_json::to_vec(&observation)?,
    )
    .await
    .map_err(to_file_error)?;
    let deadline = Instant::now() + Duration::from_secs(60);
    while !fs::try_exists(directory.join(format!("release.{}", arm.nonce)))
        .await
        .map_err(to_file_error)?
    {
        if Instant::now() >= deadline {
            return Err(DiskError::Timeout);
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    if fs::read(directory.join(format!("release.{}", arm.nonce)))
        .await
        .map_err(to_file_error)?
        == b"io_error"
    {
        return Err(DiskError::Io(std::io::Error::other("injected delete recovery barrier failure")));
    }
    Ok(())
}

pub(super) async fn restore_barrier(volume: &str, object_dir: &Path, transaction: Uuid) -> Result<()> {
    #[cfg(feature = "e2e-test-hooks")]
    if let Some(directory) = std::env::var_os("RUSTFS_DELETE_RECOVERY_BARRIER_DIR").map(PathBuf::from) {
        let bytes = match fs::read(directory.join("arm.json")).await {
            Ok(bytes) => bytes,
            Err(err) if err.kind() == ErrorKind::NotFound => return Ok(()),
            Err(err) => return Err(to_file_error(err).into()),
        };
        let arm: BarrierArm = serde_json::from_slice(&bytes)?;
        if arm.bucket == volume && arm.stage == "RESTORE" && object_dir.ends_with(Path::new(volume).join(&arm.object)) {
            let suffix = Path::new(volume).join(&arm.object);
            let canonical = fs::canonicalize(object_dir).await.map_err(to_file_error)?;
            let mut drive = canonical;
            for _ in suffix.components() {
                drive.pop();
            }
            return barrier(volume, &arm.object, transaction, "RESTORE", &drive).await;
        }
    }
    let _ = (volume, object_dir, transaction);
    Ok(())
}

#[cfg(all(test, unix))]
mod fused_prepare_checkpoint {
    use std::collections::HashMap;
    use std::path::{Path, PathBuf};
    use std::sync::{LazyLock, Mutex};

    type Hook = Box<dyn FnOnce() + Send>;
    static HOOKS: LazyLock<Mutex<HashMap<PathBuf, Hook>>> = LazyLock::new(|| Mutex::new(HashMap::new()));

    pub(super) struct Guard(PathBuf);

    impl Drop for Guard {
        fn drop(&mut self) {
            HOOKS.lock().expect("checkpoint hooks").remove(&self.0);
        }
    }

    pub(super) fn install(root: &Path, hook: impl FnOnce() + Send + 'static) -> Guard {
        assert!(
            HOOKS
                .lock()
                .expect("checkpoint hooks")
                .insert(root.to_path_buf(), Box::new(hook))
                .is_none()
        );
        Guard(root.to_path_buf())
    }

    pub(super) fn run(root: &Path) {
        let hook = HOOKS.lock().expect("checkpoint hooks").remove(root);
        if let Some(hook) = hook {
            hook();
        }
    }
}

#[cfg(test)]
mod preparation_io_fault {
    use std::collections::HashMap;
    use std::path::{Path, PathBuf};
    use std::sync::{LazyLock, Mutex};

    type Hook = Box<dyn FnOnce() -> std::io::Result<()> + Send>;
    static HOOKS: LazyLock<Mutex<HashMap<PathBuf, Hook>>> = LazyLock::new(|| Mutex::new(HashMap::new()));

    pub(super) struct Guard(PathBuf);

    impl Drop for Guard {
        fn drop(&mut self) {
            HOOKS.lock().expect("checkpoint hooks").remove(&self.0);
        }
    }

    pub(super) fn install(root: &Path, hook: impl FnOnce() -> std::io::Result<()> + Send + 'static) -> Guard {
        assert!(
            HOOKS
                .lock()
                .expect("checkpoint hooks")
                .insert(root.to_path_buf(), Box::new(hook))
                .is_none()
        );
        Guard(root.to_path_buf())
    }

    pub(super) fn run(root: &Path) -> std::io::Result<()> {
        let hook = HOOKS.lock().expect("checkpoint hooks").remove(root);
        match hook {
            Some(hook) => hook(),
            None => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::disk::local::test::{ensure_test_volume, test_file_info, test_meta};
    use tokio::io::AsyncReadExt;

    #[test]
    fn delete_recovery_native_sidecar_classifier_is_bounded() {
        assert!(delete_recovery_part_file("part.1"));
        assert!(delete_recovery_part_file("part.1.meta"));
        assert!(delete_recovery_part_file(&format!("part.1.integrity.{}", Uuid::new_v4())));
        for name in [
            "part.0.meta",
            "part.1.meta.extra",
            "part.1.integrity.invalid",
            "xl.meta",
            "child/",
        ] {
            assert!(!delete_recovery_part_file(name), "unknown sidecar {name} must stay protected");
        }
        assert!(!delete_recovery_part_file(&format!("part.1.integrity.{}", Uuid::nil())));
        assert!(!metadata_less_part_file("part.1.meta"), "the heal shard classifier remains unchanged");
    }

    #[tokio::test]
    #[serial_test::serial(shard_integrity_rollout)]
    async fn delete_recovery_multipart_rollback_moves_native_sidecars_and_preserves_proofs() {
        use crate::bucket::metadata_sys::{init_bucket_metadata_sys, test_support::isolated_store_over_temp_disks};
        use crate::object_api::{ObjectOptions, PutObjReader};
        use crate::storage_api_contracts::bucket::{BucketOperations, MakeBucketOptions};
        use crate::storage_api_contracts::multipart::{CompletePart, MultipartOperations};
        use crate::storage_api_contracts::object::ObjectIO;
        use http::HeaderMap;

        temp_env::async_with_vars(
            [
                (rustfs_config::ENV_SHARD_INTEGRITY_WRITE, Some("true")),
                (rustfs_config::ENV_SHARD_INTEGRITY_FLEET_CONFIRMED, Some("true")),
            ],
            async {
                for damage in [None, Some("missing"), Some("corrupt"), Some("payload")] {
                    let (dirs, store) = isolated_store_over_temp_disks().await;
                    init_bucket_metadata_sys(store.clone(), Vec::new()).await;
                    let bucket = "recovery-multipart";
                    let object = "object";
                    store.make_bucket(bucket, &MakeBucketOptions::default()).await.unwrap();
                    let upload = store
                        .new_multipart_upload(bucket, object, &ObjectOptions::default())
                        .await
                        .unwrap();
                    let payload = vec![63; 6 * 1024 * 1024];
                    let mut reader = PutObjReader::from_vec(payload.clone());
                    let part = store
                        .put_object_part(bucket, object, &upload.upload_id, 1, &mut reader, &ObjectOptions::default())
                        .await
                        .unwrap();
                    store
                        .clone()
                        .complete_multipart_upload(
                            bucket,
                            object,
                            &upload.upload_id,
                            vec![CompletePart {
                                part_num: part.part_num,
                                etag: part.etag,
                                ..Default::default()
                            }],
                            &ObjectOptions::default(),
                        )
                        .await
                        .unwrap();
                    let disks = store.pools[0].disk_set[0].disks.read().await.clone();
                    let transaction = Uuid::new_v4();
                    let mut originals = Vec::new();
                    for (dir, disk) in dirs.iter().zip(&disks) {
                        let root = dir.path().join(bucket).join(object);
                        let original = fs::read(root.join(STORAGE_FORMAT_FILE)).await.unwrap();
                        let metadata = FileMeta::load(&original).unwrap();
                        let mut info = metadata.versions[0].into_fileinfo(bucket, object, true).unwrap();
                        info.hydrate_shard_integrity().unwrap();
                        let data = info.data_dir.unwrap();
                        let proof_name = info.parts[0]
                            .integrity
                            .as_ref()
                            .expect("real protected MPU proof")
                            .file_name();
                        assert!(root.join(data.to_string()).join("part.1.meta").is_file());
                        disk.as_ref()
                            .unwrap()
                            .delete_version_recoverable(
                                bucket,
                                object,
                                FileInfo {
                                    name: object.to_owned(),
                                    ..Default::default()
                                },
                                false,
                                DeleteOptions {
                                    old_data_dir: Some(transaction),
                                    ..Default::default()
                                },
                            )
                            .await
                            .unwrap();
                        let staged = root.join(transaction.to_string()).join(data.to_string());
                        fs::rename(root.join(data.to_string()), &staged).await.unwrap();
                        originals.push((root, data, proof_name, original));
                    }
                    let (root, data, proof, _) = &originals[0];
                    let proof_path = root.join(transaction.to_string()).join(data.to_string()).join(proof);
                    if let Some(damage) = damage {
                        if damage == "missing" {
                            fs::remove_file(&proof_path).await.unwrap();
                        } else if damage == "corrupt" {
                            let mut bytes = fs::read(&proof_path).await.unwrap();
                            bytes[rustfs_filemeta::shard_integrity::INDEX_HEADER_SIZE] ^= 1;
                            fs::write(&proof_path, bytes).await.unwrap();
                        } else {
                            let metadata = FileMeta::load(&originals[0].3).unwrap();
                            let info = metadata.versions[0].into_fileinfo(bucket, object, true).unwrap();
                            let codec = coding::Erasure::try_new_with_options(
                                info.erasure.data_blocks,
                                info.erasure.parity_blocks,
                                info.erasure.block_size,
                                info.uses_legacy_checksum,
                            )
                            .unwrap();
                            let algorithm = info.erasure.get_checksum_info(1).algorithm;
                            let path = proof_path.parent().unwrap().join("part.1");
                            let mut bytes = fs::read(&path).await.unwrap();
                            let hash_size = algorithm.size();
                            let part_size = usize::try_from(codec.shard_file_size(info.parts[0].size as i64)).unwrap();
                            let length = part_size.min(codec.shard_size());
                            bytes[hash_size] ^= 1;
                            let rewritten = algorithm.hash_encode(&bytes[hash_size..hash_size + length]).as_ref().to_vec();
                            bytes[..hash_size].copy_from_slice(&rewritten);
                            coding::bitrot_verify(
                                std::io::Cursor::new(bytes.clone()),
                                bytes.len(),
                                part_size,
                                algorithm,
                                codec.shard_size(),
                            )
                            .await
                            .expect("recomputed self-described bitrot checksum passes the former rollback gate");
                            fs::write(path, bytes).await.unwrap();
                        }
                        let disk = disks[0].as_ref().unwrap();
                        let observed = disk.inspect_delete_transaction(bucket, object, transaction).await.unwrap();
                        let backup = fs::read(root.join(transaction.to_string()).join(STORAGE_FORMAT_FILE_BACKUP))
                            .await
                            .unwrap();
                        assert!(matches!(
                            disk.settle_delete_transaction(
                                bucket,
                                object,
                                transaction,
                                observed.fingerprint,
                                DeleteRecoveryAction::Rollback
                            )
                            .await,
                            Err(DiskError::FileCorrupt)
                        ));
                        assert!(!root.join(STORAGE_FORMAT_FILE).exists());
                        assert!(root.join(transaction.to_string()).join(PREPARED).is_file());
                        assert_eq!(
                            fs::read(root.join(transaction.to_string()).join(STORAGE_FORMAT_FILE_BACKUP))
                                .await
                                .unwrap(),
                            backup
                        );
                        continue;
                    }
                    // Both directions of a partially restored native layout:
                    // proof still staged with live payload, and the inverse.
                    for (index, (root, data, proof, _)) in originals.iter().take(2).enumerate() {
                        let live = root.join(data.to_string());
                        fs::create_dir(&live).await.unwrap();
                        let name = if index == 0 { "part.1" } else { proof.as_str() };
                        fs::rename(root.join(transaction.to_string()).join(data.to_string()).join(name), live.join(name))
                            .await
                            .unwrap();
                    }
                    for (disk, (root, data, proof, original)) in disks.iter().zip(originals) {
                        let disk = disk.as_ref().unwrap();
                        let observed = disk.inspect_delete_transaction(bucket, object, transaction).await.unwrap();
                        assert!(observed.rollback_data_complete);
                        disk.settle_delete_transaction(
                            bucket,
                            object,
                            transaction,
                            observed.fingerprint,
                            DeleteRecoveryAction::Rollback,
                        )
                        .await
                        .expect("rollback restores native multipart sidecars");
                        assert_eq!(fs::read(root.join(STORAGE_FORMAT_FILE)).await.unwrap(), original);
                        assert!(root.join(data.to_string()).join("part.1.meta").is_file());
                        assert!(root.join(data.to_string()).join(proof).is_file());
                        assert!(!root.join(transaction.to_string()).exists());
                    }
                    let mut reader = store.pools[0].disk_set[0]
                        .get_object_reader(bucket, object, None, HeaderMap::new(), &ObjectOptions::default())
                        .await
                        .unwrap();
                    let mut restored = Vec::new();
                    reader.stream.read_to_end(&mut restored).await.unwrap();
                    assert_eq!(restored, payload, "restored protected MPU remains readable through integrity checks");
                }
            },
        )
        .await;
    }

    async fn fixture() -> (tempfile::TempDir, LocalDisk, FileInfo, Vec<u8>) {
        let temp = tempfile::tempdir().expect("temporary disk");
        let endpoint = Endpoint::try_from(temp.path().to_str().expect("UTF-8 disk path")).expect("endpoint");
        let disk = LocalDisk::new(&endpoint, false).await.expect("local disk");
        ensure_test_volume(&disk, "recovery").await;
        let mut info = test_file_info("object", Uuid::nil(), None, Some(Bytes::from_static(b"complete original inline payload")));
        info.set_inline_data();
        let bytes = test_meta(info.clone());
        let path = disk.io_get_object_path("recovery", "object/xl.meta").expect("metadata path");
        fs::create_dir_all(path.parent().expect("object directory"))
            .await
            .expect("object directory");
        fs::write(path, &bytes).await.expect("original metadata");
        (temp, disk, info, bytes)
    }

    #[test]
    fn delete_recovery_batch_parallelism_preserves_overlapping_key_order() {
        let opts = DeleteOptions {
            recoverable_delete: true,
            ..Default::default()
        };
        for names in [
            vec!["a", "a"],
            vec!["a", "a-0", "a/child"],
            vec!["a//b", "a/b"],
            vec!["a/./b", "a/b"],
            vec!["a/../b", "b"],
            #[cfg(target_os = "macos")]
            vec!["object", "OBJECT"],
            #[cfg(target_os = "macos")]
            vec!["prefix", "Prefix/child"],
            #[cfg(target_os = "macos")]
            vec!["café", "cafe\u{301}"],
        ] {
            let groups: Vec<_> = names
                .into_iter()
                .map(|name| super::super::FileInfoVersions {
                    name: name.to_owned(),
                    ..Default::default()
                })
                .collect();
            assert_eq!(
                super::super::delete_version_batch_concurrency(&groups, &opts),
                1,
                "overlapping or noncanonical keys retain serial execution"
            );
        }
        let groups: Vec<_> = ["a/one", "a/two"]
            .into_iter()
            .map(|name| super::super::FileInfoVersions {
                name: name.to_owned(),
                ..Default::default()
            })
            .collect();
        let expected = if cfg!(any(target_os = "linux", target_os = "macos")) {
            super::super::DELETE_VERSION_PREPARE_CONCURRENCY
        } else {
            1
        };
        assert_eq!(super::super::delete_version_batch_concurrency(&groups, &opts), expected);
        for options in [
            DeleteOptions::default(),
            DeleteOptions {
                undo_write: true,
                ..opts.clone()
            },
            DeleteOptions {
                undo_delete: true,
                ..opts
            },
        ] {
            assert_eq!(
                super::super::delete_version_batch_concurrency(&groups, &options),
                1,
                "legacy and rollback ordering is unchanged"
            );
        }
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[tokio::test]
    async fn delete_recovery_batch_prepares_independent_keys_while_one_metadata_lease_is_held() {
        let (temp, disk, info, _) = fixture().await;
        let disk = Arc::new(disk);
        let mut healthy = info.clone();
        healthy.name = "healthy".to_owned();
        let healthy_root = temp.path().join("recovery/healthy");
        fs::create_dir_all(&healthy_root).await.expect("healthy object directory");
        fs::write(healthy_root.join(STORAGE_FORMAT_FILE), test_meta(healthy))
            .await
            .expect("healthy source");
        let corrupt_root = temp.path().join("recovery/corrupt");
        fs::create_dir_all(&corrupt_root).await.expect("corrupt object directory");
        fs::write(corrupt_root.join(STORAGE_FORMAT_FILE), b"invalid xl.meta")
            .await
            .expect("corrupt source");
        let object_path = disk.get_object_path("recovery", "object").expect("object mutation path");
        let held = os::acquire_metadata_mutation_lease(&object_path, None)
            .await
            .expect("metadata lease");
        let groups = ["object", "corrupt", "healthy"]
            .into_iter()
            .map(|name| super::super::FileInfoVersions {
                name: name.to_owned(),
                versions: vec![FileInfo {
                    name: name.to_owned(),
                    ..Default::default()
                }],
                ..Default::default()
            })
            .collect();
        let worker_disk = disk.clone();
        let worker = tokio::spawn(async move {
            worker_disk
                .delete_versions_with_namespace_owner(
                    "recovery",
                    groups,
                    DeleteOptions {
                        recoverable_delete: true,
                        old_data_dir: Some(Uuid::new_v4()),
                        ..Default::default()
                    },
                    None,
                )
                .await
        });
        let prepared = tokio::time::timeout(Duration::from_secs(5), async {
            while fs::try_exists(healthy_root.join(STORAGE_FORMAT_FILE))
                .await
                .expect("inspect healthy metadata")
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
        assert!(temp.path().join("recovery/object/xl.meta").exists(), "the locked source must stay intact");
        drop(held);
        let results = worker.await.expect("complete every disk result");
        assert_eq!(
            results,
            vec![None, Some(DiskError::FileCorrupt), None],
            "completion order cannot change per-key error positions"
        );
        assert!(
            prepared.is_ok(),
            "one key's metadata lease cannot serialize unrelated transaction preparation"
        );
    }

    #[tokio::test]
    async fn delete_recovery_absent_publish_refreshes_prepared_witness() {
        let (_temp, disk, _info, _original) = fixture().await;
        let root = disk.io_get_object_path("recovery", "object").expect("object path");
        fs::remove_file(root.join(STORAGE_FORMAT_FILE)).await.expect("absent object");
        let transaction = Uuid::new_v4();
        let absent = disk
            .inspect_delete_transaction("recovery", "object", transaction)
            .await
            .expect("inspect absent transaction");
        assert_eq!(absent.state, DeleteRecoveryState::Absent);
        let mut observed = absent;
        for (action, expected) in [
            (DeleteRecoveryAction::PublishCommit, DeleteRecoveryState::QuorumCommitted),
            (DeleteRecoveryAction::PublishCommit, DeleteRecoveryState::QuorumCommitted),
            (DeleteRecoveryAction::FinishCommit, DeleteRecoveryState::CommitFinished),
            (DeleteRecoveryAction::FinalizeCommit, DeleteRecoveryState::Absent),
        ] {
            observed = disk
                .settle_delete_transaction("recovery", "object", transaction, observed.fingerprint, action)
                .await
                .expect("settle absent-key witness");
            assert_eq!(observed.state, expected);
            assert!(observed.current_digest.is_none());
            assert!(!root.join(STORAGE_FORMAT_FILE).exists(), "the witness cannot resurrect metadata");
            if let Some(journal) = &observed.journal {
                assert_eq!(journal.transaction, transaction);
                assert!(journal.original_digest.is_none() && journal.target_digest.is_none());
                assert!(journal.data_dirs.is_empty());
            } else {
                assert_eq!(expected, DeleteRecoveryState::Absent);
            }
        }
        assert!(!root.join(transaction.to_string()).exists(), "finalization retires the witness");
    }

    #[tokio::test]
    async fn delete_recovery_inspection_keeps_foreign_data_markers_inert() {
        for prefix in [
            DELETE_DATA_DIR_MARKER_PREFIX,
            RESERVED_DELETE_DATA_DIR_MARKER_PREFIX,
            RECOVERY_DELETE_DATA_DIR_MARKER_PREFIX,
        ] {
            for backup in [false, true] {
                let (_temp, disk, _info, original) = fixture().await;
                let root = disk.io_get_object_path("recovery", "object").expect("object path");
                fs::remove_file(root.join(STORAGE_FORMAT_FILE))
                    .await
                    .expect("hide current metadata");
                let candidate = Uuid::new_v4();
                let owner = Uuid::new_v4();
                let data = root.join(candidate.to_string());
                fs::create_dir(&data).await.expect("coincident data directory");
                fs::write(data.join("part.1"), b"retained shard").await.expect("retain data");
                let marker = data.join(format!("{prefix}{owner}"));
                fs::write(&marker, []).await.expect("foreign transaction marker");
                if backup {
                    fs::write(data.join(STORAGE_FORMAT_FILE_BACKUP), &original)
                        .await
                        .expect("retain ambiguous backup");
                }
                let before = fs::read(&marker).await.expect("marker before inspection");
                let state = disk
                    .inspect_delete_transaction("recovery", "object", candidate)
                    .await
                    .expect("foreign data marker is not corrupt transaction evidence");
                assert_eq!(
                    state.state,
                    if backup {
                        DeleteRecoveryState::LegacyAmbiguous
                    } else {
                        DeleteRecoveryState::Absent
                    }
                );
                assert!(!state.explicit_delete_safe, "foreign ownership cannot authorize legacy removal");
                assert_eq!(fs::read(&marker).await.expect("preserved marker"), before);
                assert_eq!(fs::read(data.join("part.1")).await.expect("preserved shard"), b"retained shard");
                if backup {
                    assert_eq!(
                        fs::read(data.join(STORAGE_FORMAT_FILE_BACKUP))
                            .await
                            .expect("preserved backup"),
                        original
                    );
                }
            }
        }
    }

    #[tokio::test]
    async fn delete_recovery_inspection_rejects_unsafe_foreign_data_entries() {
        for shape in ["malformed", "nil", "directory", "symlink", "child", "metadata", "unknown"] {
            let (_temp, disk, _info, _original) = fixture().await;
            let root = disk.io_get_object_path("recovery", "object").expect("object path");
            fs::remove_file(root.join(STORAGE_FORMAT_FILE))
                .await
                .expect("hide current metadata");
            let candidate = Uuid::new_v4();
            let data = root.join(candidate.to_string());
            fs::create_dir(&data).await.expect("coincident data directory");
            let marker = format!("{RECOVERY_DELETE_DATA_DIR_MARKER_PREFIX}{}", Uuid::new_v4());
            match shape {
                "malformed" => fs::write(data.join(format!("{RECOVERY_DELETE_DATA_DIR_MARKER_PREFIX}invalid")), [])
                    .await
                    .expect("malformed marker"),
                "nil" => fs::write(data.join(format!("{RECOVERY_DELETE_DATA_DIR_MARKER_PREFIX}{}", Uuid::nil())), [])
                    .await
                    .expect("nil marker"),
                "directory" => fs::create_dir(data.join(&marker)).await.expect("marker directory"),
                "symlink" => {
                    #[cfg(unix)]
                    std::os::unix::fs::symlink(root.join(STORAGE_FORMAT_FILE), data.join(&marker)).expect("marker symlink");
                    #[cfg(not(unix))]
                    continue;
                }
                "child" => fs::create_dir(data.join(Uuid::new_v4().to_string()))
                    .await
                    .expect("child key directory"),
                "metadata" => fs::write(data.join(STORAGE_FORMAT_FILE), b"child metadata")
                    .await
                    .expect("child metadata"),
                _ => fs::write(data.join("unknown"), []).await.expect("unknown file"),
            }
            assert!(
                matches!(
                    disk.inspect_delete_transaction("recovery", "object", candidate).await,
                    Err(DiskError::FileCorrupt | DiskError::InvalidPath)
                ),
                "{shape}"
            );
            assert!(
                fs::read_dir(&data)
                    .await
                    .expect("unsafe evidence preserved")
                    .next_entry()
                    .await
                    .expect("read evidence")
                    .is_some(),
                "{shape}"
            );
        }
    }

    #[tokio::test]
    async fn delete_recovery_discovery_runs_while_foreground_metadata_lane_is_busy() {
        let (_temp, disk, _info, _original) = fixture().await;
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let queue = disk.blocking_queue.clone();
        let foreground = tokio::spawn(async move {
            queue
                .run_cancellable(move |_| {
                    let _ = entered_tx.send(());
                    let _ = release_rx.recv();
                    Ok(())
                })
                .await
        });
        entered_rx.await.expect("foreground metadata worker entered");
        let page = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            disk.delete_recovery_discover("recovery", None, "", None, 128),
        )
        .await;
        release_tx.send(()).expect("release foreground metadata worker");
        foreground
            .await
            .expect("foreground metadata job joins")
            .expect("foreground metadata job succeeds");
        let page = page
            .expect("bucket discovery must not wait behind the foreground metadata lane")
            .expect("bucket discovery succeeds");
        assert!(page.transactions.is_empty(), "fixture holds no delete transactions");
    }

    #[tokio::test]
    async fn delete_recovery_live_write_backup_preserves_delete_evidence() {
        let (_temp, disk, info, original) = fixture().await;
        let root = disk.io_get_object_path("recovery", "object").unwrap();
        let meta = FileMeta::load(&original).unwrap();
        let transaction = inline_metadata_rollback_dir(Uuid::nil(), &meta);
        let rollback = root.join(transaction.to_string());
        fs::create_dir_all(&rollback).await.unwrap();
        fs::write(rollback.join(STORAGE_FORMAT_FILE_BACKUP), &original).await.unwrap();
        let mut healing = info.clone();
        healing.set_healing();
        fs::write(root.join(STORAGE_FORMAT_FILE), test_meta(healing)).await.unwrap();
        assert!(live_write_backup(&root, transaction).unwrap());
        let page = disk
            .delete_recovery_discover("recovery", Some("object"), "", None, 128)
            .await
            .unwrap();
        assert!(page.transactions.is_empty());
        assert_eq!(fs::read(rollback.join(STORAGE_FORMAT_FILE_BACKUP)).await.unwrap(), original);
        fs::write(rollback.join(DELETE_QUORUM_COMMITTED_FILE), []).await.unwrap();
        assert!(
            !live_write_backup(&root, transaction).unwrap(),
            "even an empty legacy receipt is delete evidence"
        );
        fs::remove_file(rollback.join(DELETE_QUORUM_COMMITTED_FILE)).await.unwrap();
        let mut changed_parts = info.clone();
        changed_parts.parts[0].actual_size += 1;
        fs::write(root.join(STORAGE_FORMAT_FILE), test_meta(changed_parts))
            .await
            .unwrap();
        assert!(
            !matches!(live_write_backup(&root, transaction), Ok(true)),
            "changed part metadata cannot hide recovery evidence"
        );
        let mut changed = info;
        changed.metadata.insert("x-amz-object-lock-legal-hold".into(), "ON".into());
        fs::write(root.join(STORAGE_FORMAT_FILE), test_meta(changed)).await.unwrap();
        assert!(
            !live_write_backup(&root, transaction).unwrap(),
            "protected metadata differences remain meaningful"
        );
        fs::remove_file(root.join(STORAGE_FORMAT_FILE)).await.unwrap();
        assert!(
            !live_write_backup(&root, transaction).unwrap(),
            "hidden legacy deletion remains discoverable"
        );
    }

    #[tokio::test]
    async fn delete_recovery_known_heal_backup_inspection_preserves_unproven_owners_after_reopen() {
        for change in [
            "unchanged",
            "generation",
            "tier-object",
            "tier-version",
            "missing-free-owner",
            "replaced-backup",
        ] {
            let (_temp, disk, mut info, _) = fixture().await;
            info.metadata.insert("etag".to_owned(), "same-visible-etag".to_owned());
            info.set_object_transaction_epoch(Uuid::new_v4());
            let free_id = Uuid::new_v4();
            info.set_tier_free_version_id(&free_id.to_string());
            let mut remote = test_file_info("object", Uuid::nil(), Some(Uuid::new_v4()), None);
            remote.mod_time = info.mod_time;
            remote.transition_status = rustfs_filemeta::TRANSITION_COMPLETE.to_owned();
            remote.transition_tier = "WARM".to_owned();
            remote.transitioned_objname = "remote/original".to_owned();
            remote.transition_version_state = rustfs_filemeta::TransitionVersionState::Exact;
            remote.transition_version = Some("original-provider-version".to_owned());
            rustfs_utils::http::metadata_compat::insert_str(
                &mut remote.metadata,
                rustfs_utils::http::metadata_compat::SUFFIX_TRANSITION_TIER_DESTINATION_ID,
                "ab".repeat(32),
            );
            let metadata = |remote: FileInfo, current: FileInfo| {
                let mut meta = FileMeta::new();
                meta.add_version(remote).expect("seed transitioned predecessor");
                meta.add_version(current)
                    .expect("commit local replacement and its free-version owner");
                meta
            };
            let original = metadata(remote.clone(), info.clone());
            let (_, free) = original.find_version(Some(free_id)).expect("original free-version owner");
            assert!(free.free_version(), "fixture must retain a separate remote cleanup owner");
            let backup_bytes = original.marshal_msg().expect("encode historical backup");
            let transaction = inline_metadata_rollback_dir(Uuid::nil(), &original);
            let root = disk.io_get_object_path("recovery", "object").expect("object path");
            let backup_path = root.join(transaction.to_string()).join(STORAGE_FORMAT_FILE_BACKUP);
            fs::create_dir_all(backup_path.parent().expect("backup parent"))
                .await
                .expect("create backup directory");
            fs::write(&backup_path, &backup_bytes)
                .await
                .expect("retain historical backup");

            let mut current = info.clone();
            match change {
                "generation" => current.set_object_transaction_epoch(Uuid::new_v4()),
                "tier-object" => remote.transitioned_objname = "remote/successor".to_owned(),
                "tier-version" => remote.transition_version = Some("successor-provider-version".to_owned()),
                _ => {}
            }
            let mut current_meta = metadata(remote, current);
            if change == "missing-free-owner" {
                current_meta
                    .versions
                    .retain(|version| version.header.version_id != Some(free_id));
            } else if change == "replaced-backup" {
                let replacement = root.join("replacement-backup");
                fs::write(&replacement, &backup_bytes).await.expect("write replacement inode");
                fs::rename(replacement, &backup_path)
                    .await
                    .expect("replace backup without changing its bytes");
            }
            let current_bytes = current_meta.marshal_msg().expect("encode current metadata");
            fs::write(root.join(STORAGE_FORMAT_FILE), &current_bytes)
                .await
                .expect("publish readable current object");
            let visible = disk
                .read_version(
                    "",
                    "recovery",
                    "object",
                    "",
                    &ReadOptions {
                        read_data: true,
                        ..Default::default()
                    },
                )
                .await
                .expect("current object remains physically readable");
            assert_eq!(visible.data, info.data, "{change}: current payload");
            assert_eq!(visible.mod_time, info.mod_time, "{change}: unchanged modification time");
            assert_eq!(visible.metadata.get("etag"), info.metadata.get("etag"), "{change}: unchanged ETag");

            let before = disk
                .inspect_delete_transaction("recovery", "object", transaction)
                .await
                .expect("query known backup without inferring commit authority");
            let endpoint = disk.endpoint();
            drop(disk);
            let reopened = LocalDisk::new(&endpoint, false).await.expect("reopen original disk endpoint");
            // Linux I/O paths belong to the open disk's mount descriptor.
            let root = reopened
                .io_get_object_path("recovery", "object")
                .expect("reopened object path");
            let backup_path = root.join(transaction.to_string()).join(STORAGE_FORMAT_FILE_BACKUP);
            let after = reopened
                .inspect_delete_transaction("recovery", "object", transaction)
                .await
                .expect("known historical backup remains queryable after reopen");
            assert_eq!(after, before, "{change}: inspection must preserve the complete evidence snapshot");
            assert!(after.journal.is_none(), "{change}: no historical success or delete authority exists");
            assert_eq!(after.backup_digest, Some(digest(&backup_bytes)), "{change}: retained C-class evidence");
            assert!(!after.explicit_delete_safe, "{change}: current data forbids legacy discard");
            let expected_state = if matches!(change, "unchanged" | "replaced-backup") {
                DeleteRecoveryState::Absent
            } else {
                DeleteRecoveryState::LegacyAmbiguous
            };
            assert_eq!(
                after.state, expected_state,
                "{change}: delete-owner semantics remain separate from C classification"
            );
            let page = reopened
                .discover_delete_transactions("recovery", Some("object"), None, 128)
                .await
                .expect("discover only delete-recovery work");
            assert_eq!(
                page.transactions.iter().any(|id| id.transaction == transaction),
                expected_state == DeleteRecoveryState::LegacyAmbiguous,
                "{change}: a live backup must not become a delete blocker"
            );
            assert_eq!(fs::read(&backup_path).await.expect("retained backup bytes"), backup_bytes, "{change}");
            assert_eq!(
                fs::read(root.join(STORAGE_FORMAT_FILE))
                    .await
                    .expect("retained current bytes"),
                current_bytes,
                "{change}"
            );
            let backup = FileMeta::load(&backup_bytes).expect("decode retained owner evidence");
            assert_eq!(
                backup.find_version(Some(free_id)).expect("retained free-version owner").1,
                free,
                "{change}: ordinary-object readability cannot release remote ownership"
            );
        }
    }

    /// rustfs/rustfs#9671: an interrupted overwrite leaves the replaced
    /// generation's backup behind live metadata that no longer names its
    /// directory. The drive reports that shape without resolving it alone.
    #[tokio::test]
    async fn delete_recovery_superseded_write_backup_is_reported_and_discarded_on_request() {
        for shape in [
            "superseded",
            "same-mod-time",
            "marker-successor",
            "versioned",
            "locked",
            "locked-successor",
            "tiered-successor",
            "restored-tiered-successor",
            "referenced-data-dir",
            "missing-version",
            "delete-evidence",
        ] {
            let (_temp, mut disk, _, _) = fixture().await;
            let root = disk.io_get_object_path("recovery", "object").expect("object path");
            let transaction = Uuid::new_v4();
            let id = if shape == "versioned" { Uuid::new_v4() } else { Uuid::nil() };
            let mut old = test_file_info("object", id, Some(transaction), None);
            old.mod_time = Some(OffsetDateTime::UNIX_EPOCH + std::time::Duration::from_secs(1_000));
            if shape == "locked" {
                old.metadata.insert("x-amz-object-lock-legal-hold".into(), "ON".into());
            }
            let mut backup = FileMeta::new();
            backup.add_version(old.clone()).expect("replaced generation");
            if shape == "missing-version" {
                let mut sibling = test_file_info("object", Uuid::new_v4(), Some(Uuid::new_v4()), None);
                sibling.mod_time = old.mod_time;
                backup.add_version(sibling).expect("backed-up sibling the live metadata lost");
            }
            let backup_bytes = backup.marshal_msg().expect("encode backup");
            let rollback = root.join(transaction.to_string());
            fs::create_dir_all(&rollback).await.expect("replaced data directory");
            fs::write(rollback.join("part.1"), b"replaced shard")
                .await
                .expect("replaced shard");
            fs::write(rollback.join(STORAGE_FORMAT_FILE_BACKUP), &backup_bytes)
                .await
                .expect("retained backup");
            if shape == "delete-evidence" {
                fs::write(rollback.join(DELETE_QUORUM_COMMITTED_FILE), [])
                    .await
                    .expect("legacy receipt");
            }

            let mut successor = test_file_info("object", id, Some(Uuid::new_v4()), None);
            successor.mod_time = old.mod_time.map(|time| time + std::time::Duration::from_secs(1));
            match shape {
                "same-mod-time" => successor.mod_time = old.mod_time,
                "marker-successor" => {
                    successor = FileInfo {
                        name: "object".to_owned(),
                        version_id: Some(id),
                        deleted: true,
                        mod_time: successor.mod_time,
                        ..Default::default()
                    };
                }
                "locked-successor" => {
                    successor
                        .metadata
                        .insert("X-Minio-Internal-ObjectLock-LegalHold-Timestamp".into(), "2026-01-01T00:00:00Z".into());
                }
                "tiered-successor" | "restored-tiered-successor" => {
                    successor.transition_status = rustfs_filemeta::TRANSITION_COMPLETE.to_owned();
                    successor.transition_tier = "WARM".to_owned();
                    successor.transitioned_objname = "remote/successor".to_owned();
                    if shape == "restored-tiered-successor" {
                        successor.metadata.insert(
                            rustfs_filemeta::metadata_keys::RESTORE.to_owned(),
                            "ongoing-request=\"false\", expiry-date=\"Fri, 01 Jan 9999 00:00:00 GMT\"".to_owned(),
                        );
                        assert!(!successor.is_remote(), "the restored copy must be readable locally");
                    }
                }
                "referenced-data-dir" => successor.data_dir = Some(transaction),
                _ => {}
            }
            let current_bytes = test_meta(successor);
            fs::write(root.join(STORAGE_FORMAT_FILE), &current_bytes)
                .await
                .expect("live successor");

            let state = disk
                .inspect_delete_transaction("recovery", "object", transaction)
                .await
                .expect("inspect overwrite residue");
            assert_eq!(
                state.state,
                DeleteRecoveryState::LegacyAmbiguous,
                "{shape}: one drive cannot prove its successor is committed"
            );
            assert!(state.journal.is_none(), "{shape}");
            assert!(!state.explicit_delete_safe, "{shape}: live metadata forbids explicit legacy discard");
            assert_eq!(state.commit_data_safe, shape == "superseded", "{shape}");
            assert!(
                disk.discover_delete_transactions("recovery", Some("object"), None, 128)
                    .await
                    .expect("discover residue")
                    .transactions
                    .iter()
                    .any(|found| found.transaction == transaction),
                "{shape}: the residue stays discoverable until the set decides"
            );

            if shape == "superseded" {
                let disk_id = format_delete_residue_fixture(&mut disk).await;
                let rejected = disk
                    .settle_delete_transaction(
                        "recovery",
                        "object",
                        transaction,
                        state.fingerprint,
                        DeleteRecoveryAction::DiscardLegacyOnDisk { disk_id },
                    )
                    .await;
                assert!(matches!(rejected, Err(DiskError::FileCorrupt)));
                assert_eq!(fs::read(rollback.join(STORAGE_FORMAT_FILE_BACKUP)).await.unwrap(), backup_bytes);
            }
            let discarded = disk
                .settle_delete_transaction(
                    "recovery",
                    "object",
                    transaction,
                    state.fingerprint,
                    DeleteRecoveryAction::DiscardLegacy,
                )
                .await;
            if shape != "superseded" {
                assert!(discarded.is_err(), "{shape}: unproven residue must not be discarded");
                assert_eq!(
                    fs::read(rollback.join(STORAGE_FORMAT_FILE_BACKUP))
                        .await
                        .expect("retained backup bytes"),
                    backup_bytes,
                    "{shape}"
                );
                continue;
            }
            let discarded = discarded.expect("discard superseded backup");
            assert_eq!(discarded.state, DeleteRecoveryState::Absent);
            assert!(!rollback.join(STORAGE_FORMAT_FILE_BACKUP).exists());
            assert_eq!(
                fs::read(rollback.join("part.1")).await.expect("replaced shard survives"),
                b"replaced shard",
                "only the set may reclaim the replaced generation's parts"
            );
            assert_eq!(fs::read(root.join(STORAGE_FORMAT_FILE)).await.expect("live metadata"), current_bytes);
            assert!(
                disk.discover_delete_transactions("recovery", Some("object"), None, 128)
                    .await
                    .expect("discover after discard")
                    .transactions
                    .is_empty()
            );
        }
    }

    #[tokio::test]
    async fn delete_recovery_live_external_backup_rejects_partial_version_delete() {
        let (_temp, disk, mut info, _) = fixture().await;
        let root = disk.io_get_object_path("recovery", "object").unwrap();
        let transaction = Uuid::new_v4();
        info.data = None;
        rustfs_utils::http::metadata_compat::remove_str(
            &mut info.metadata,
            rustfs_utils::http::metadata_compat::SUFFIX_INLINE_DATA,
        );
        info.data_dir = Some(transaction);
        info.version_id = Some(Uuid::new_v4());
        let mut meta = FileMeta::new();
        meta.add_version(info.clone()).unwrap();
        let original = meta.marshal_msg().unwrap();
        let rollback = root.join(transaction.to_string());
        fs::create_dir_all(&rollback).await.unwrap();
        fs::write(rollback.join(STORAGE_FORMAT_FILE_BACKUP), &original).await.unwrap();
        info.set_healing();
        fs::write(root.join(STORAGE_FORMAT_FILE), test_meta(info.clone()))
            .await
            .unwrap();
        assert!(live_write_backup(&root, transaction).unwrap());
        let mut sibling = info.clone();
        sibling.version_id = Some(Uuid::new_v4());
        sibling.data_dir = Some(Uuid::new_v4());
        meta.add_version(sibling).unwrap();
        fs::write(rollback.join(STORAGE_FORMAT_FILE_BACKUP), meta.marshal_msg().unwrap())
            .await
            .unwrap();
        assert!(
            !live_write_backup(&root, transaction).unwrap(),
            "a missing backed-up sibling retains delete recovery"
        );
        assert_eq!(
            disk.inspect_delete_transaction("recovery", "object", transaction)
                .await
                .unwrap()
                .state,
            DeleteRecoveryState::LegacyAmbiguous
        );
        assert!(
            disk.discover_delete_transactions("recovery", Some("object"), None, 128)
                .await
                .unwrap()
                .transactions
                .iter()
                .any(|id| id.transaction == transaction)
        );
    }

    fn request() -> FileInfo {
        FileInfo {
            name: "object".to_owned(),
            version_id: Some(Uuid::nil()),
            ..Default::default()
        }
    }

    #[test]
    fn delete_recovery_generation_known_aliases_are_equal_unknowns_stay_distinct() {
        use rustfs_utils::http::metadata_compat as compat;
        let mut legacy = request();
        legacy
            .metadata
            .insert(format!("{}{}", compat::MINIO_INTERNAL_PREFIX, compat::SUFFIX_INLINE_DATA), String::new());
        legacy
            .metadata
            .insert(format!("{}{}", compat::MINIO_INTERNAL_PREFIX, compat::SUFFIX_COMPRESSION), "gzip".into());
        legacy.metadata.insert(
            format!("{}{}", compat::MINIO_INTERNAL_PREFIX, compat::SUFFIX_REPLICA_STATUS),
            String::new(),
        );
        let mut modern = legacy.clone();
        compat::insert_str(&mut modern.metadata, compat::SUFFIX_REPLICA_STATUS, String::new());
        compat::insert_str(&mut modern.metadata, compat::SUFFIX_INLINE_DATA, String::new());
        compat::insert_str(&mut modern.metadata, compat::SUFFIX_COMPRESSION, "gzip".into());
        assert_eq!(
            generation(legacy.clone()).expect("legacy identity"),
            generation(modern.clone()).expect("modern identity")
        );
        modern.metadata.insert(
            format!("{}{}", compat::RUSTFS_INTERNAL_PREFIX, compat::SUFFIX_COMPRESSION),
            "different".into(),
        );
        assert!(matches!(generation(modern), Err(DiskError::FileCorrupt)));
        let mut unknown = legacy.clone();
        legacy
            .metadata
            .insert("x-minio-internal-unknown-extension".into(), "same".into());
        unknown
            .metadata
            .insert("x-rustfs-internal-unknown-extension".into(), "same".into());
        assert_ne!(
            generation(legacy).expect("legacy unknown field"),
            generation(unknown).expect("modern unknown field")
        );
    }

    #[tokio::test]
    async fn delete_recovery_inactive_preparation_artifacts_use_existing_tmp_cleanup() {
        let (_temp, disk, _, original) = fixture().await;
        let temporary = disk.io_get_bucket_path(RUSTFS_META_TMP_BUCKET).unwrap();
        fs::create_dir_all(temporary.join("delete-preparation-interrupted"))
            .await
            .unwrap();
        fs::write(temporary.join("delete-preparation-interrupted").join(TARGET), b"unfinished target")
            .await
            .unwrap();
        fs::create_dir_all(temporary.join(".delete-rollback-interrupted"))
            .await
            .unwrap();
        fs::write(
            temporary.join(".delete-rollback-interrupted").join("metadata"),
            b"unpublished replacement",
        )
        .await
        .unwrap();
        assert!(
            disk.discover_delete_transactions("recovery", Some("object"), None, 16)
                .await
                .unwrap()
                .transactions
                .is_empty()
        );
        let ready = Arc::new(std::sync::atomic::AtomicU32::new(0));
        let notify = Arc::new(Notify::new());
        LocalDisk::cleanup_tmp_on_startup(disk.io_root(), &disk.publication_root, ready.clone(), notify)
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while ready.load(Ordering::Acquire) == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(!temporary.join("delete-preparation-interrupted").exists());
        assert!(!temporary.join(".delete-rollback-interrupted").exists());
        assert!(!disk.io_root().join(RUSTFS_META_TMP_OLD_BUCKET).exists());
        assert!(temporary.join(".trash").is_dir(), "startup recreates the active trash directory");
        assert_eq!(disk.read_all("recovery", "object/xl.meta").await.unwrap().as_ref(), original);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn delete_recovery_cancelled_finalize_pins_root_after_last_disk_owner_drops() {
        use crate::disk::os::prepared_publication_test_hooks as hooks;
        use futures::FutureExt;

        struct ReleaseOnDrop(Option<std::sync::mpsc::Sender<()>>);
        impl Drop for ReleaseOnDrop {
            fn drop(&mut self) {
                if let Some(release) = self.0.take() {
                    let _ = release.send(());
                }
            }
        }

        let (temp, native, _info, _original) = fixture().await;
        let root_file = Arc::downgrade(native.publication_root.directory());
        assert!(Arc::ptr_eq(native.publication_root.directory(), &native.mount_lease));
        // The constructor's idle GC task also owns this FD. Drain that existing
        // task so it cannot mask a missing pin in the Finalize callback.
        let exit = native.exit_signal.as_ref().expect("fixture cleanup lifecycle");
        exit.send(()).expect("stop the existing idle cleanup task");
        tokio::time::timeout(Duration::from_secs(5), async {
            while exit.receiver_count() != 0 || root_file.strong_count() != 3 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("only LocalDisk's publication, mount and I/O backend fields may retain the initial root FD");
        let transaction = Uuid::new_v4();
        let applied = apply(&native, transaction).await;
        let committed = native
            .settle_delete_transaction(
                "recovery",
                "object",
                transaction,
                applied.fingerprint,
                DeleteRecoveryAction::PublishCommit,
            )
            .await
            .expect("publish actual delete decision");
        let finished = native
            .settle_delete_transaction(
                "recovery",
                "object",
                transaction,
                committed.fingerprint,
                DeleteRecoveryAction::FinishCommit,
            )
            .await
            .expect("finish actual committed deletion");
        assert_eq!(finished.state, DeleteRecoveryState::CommitFinished);
        let physical_object = temp.path().join("recovery/object");
        let physical_rollback = physical_object.join(transaction.to_string());
        assert!(physical_rollback.join(PREPARED).is_file());
        assert!(physical_rollback.join(DELETE_QUORUM_COMMITTED_FILE).is_file());
        let io_root = native.io_root().to_path_buf();
        assert!(io_root.starts_with("/proc/self/fd"), "exercise the real borrowed Linux FD path");
        let canonical_root = std::fs::canonicalize(temp.path()).expect("actual root identity");
        let fd_alias = io_root.components().collect::<PathBuf>();
        let io_rollback = native
            .io_get_object_path("recovery", &format!("object/{transaction}"))
            .expect("actual IO rollback path");
        let receipt_path = io_rollback.join(DELETE_QUORUM_COMMITTED_FILE);
        let (entered, reached) = tokio::sync::oneshot::channel();
        let (release, resumed) = std::sync::mpsc::channel::<()>();
        let release = ReleaseOnDrop(Some(release));
        let hook = hooks::install_at(hooks::Stage::Remove, &io_rollback.join(PREPARED), move || {
            let _ = entered.send(());
            let _ = resumed.recv();
        });
        let mut native = Some(Arc::new(native));
        let weak = Arc::downgrade(native.as_ref().expect("fixture disk owner"));
        let finalizing = native.as_ref().expect("fixture disk owner").clone();
        let mut task = Some(tokio::spawn(async move {
            finalizing
                .settle_delete_transaction(
                    "recovery",
                    "object",
                    transaction,
                    finished.fingerprint,
                    DeleteRecoveryAction::FinalizeCommit,
                )
                .await
        }));
        let observations = std::panic::AssertUnwindSafe(async {
            tokio::time::timeout(Duration::from_secs(10), reached)
                .await
                .expect("actual Finalize remove callback must pause")
                .expect("actual physical Remove hook");
            let cancelling = task.take().expect("live finalize waiter");
            cancelling.abort();
            assert!(cancelling.await.expect_err("cancel the real waiter").is_cancelled());
            drop(native.take());
            assert!(weak.upgrade().is_none(), "no test or cancelled future may retain a LocalDisk");
            assert_eq!(
                root_file.strong_count(),
                1,
                "only the actual callback may retain the root FD after disk retirement"
            );
            assert_eq!(
                std::fs::read_link(&fd_alias).expect("the physical callback must still own its root FD"),
                canonical_root,
                "the borrowed FD alias must keep the same actual disk identity"
            );
            assert!(
                physical_rollback.join(PREPARED).is_file(),
                "paused callback has not removed the actual prepared record"
            );
            assert!(
                physical_rollback.join(DELETE_QUORUM_COMMITTED_FILE).is_file(),
                "the actual final witness still exists before resume"
            );
        })
        .catch_unwind()
        .await;
        if let Some(task) = task.take() {
            task.abort();
            let _ = task.await;
        }
        drop(native.take());
        drop(release);
        drop(hook);
        // This path-only lease does not hold a root handle. Acquiring it proves
        // the actual callback, including its inline inspection, has returned.
        let drained = tokio::time::timeout(
            Duration::from_secs(5),
            os::acquire_namespace_mutation_lease_with_owner(&receipt_path, None),
        )
        .await
        .map(drop);
        if let Err(panic) = observations {
            std::panic::resume_unwind(panic);
        }
        drained.expect("cancelled physical Finalize callback must finish");
        for name in [TARGET, PREPARED, FINISHED, DELETE_QUORUM_COMMITTED_FILE] {
            assert!(
                !physical_rollback.join(name).exists(),
                "actual original-volume proof must be reclaimed: {name}"
            );
        }
        assert!(!physical_rollback.exists(), "the real rollback directory is pruned after proof removal");
        assert!(!physical_object.exists(), "completed deletion leaves no original-volume object residue");
        assert!(temp.path().join("recovery").is_dir(), "finalization must preserve its original volume");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn delete_recovery_activation_leaves_metadata_reads_on_foreground_lane() {
        assert_activation_leaves_metadata_reads_on_foreground_lane("object", |disk, transaction| async move {
            let result = disk
                .delete_versions_recoverable(
                    "recovery",
                    vec![super::super::FileInfoVersions {
                        name: "object".to_owned(),
                        versions: vec![request()],
                        ..Default::default()
                    }],
                    DeleteOptions {
                        old_data_dir: Some(transaction),
                        ..Default::default()
                    },
                )
                .await;
            if result.len() == 1 && result[0].is_none() {
                Ok(())
            } else {
                Err(format!("{result:?}"))
            }
        })
        .await;
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn delete_recovery_missing_original_activation_leaves_metadata_reads_on_foreground_lane() {
        assert_activation_leaves_metadata_reads_on_foreground_lane("prefix/missing", |disk, transaction| async move {
            let marker = FileInfo {
                name: "prefix/missing".to_owned(),
                version_id: Some(Uuid::new_v4()),
                deleted: true,
                mod_time: Some(OffsetDateTime::now_utc()),
                ..Default::default()
            };
            let context = DeletePreparationContext {
                transaction,
                bucket_incarnation: None,
                namespace_owner: None,
            };
            match disk
                .prepare_delete_recovery("recovery", "prefix/missing", None, &[marker], None, context)
                .await
            {
                Ok(Some(_)) => Ok(()),
                other => Err(format!("{other:?}")),
            }
        })
        .await;
    }

    /// Pause the actual activation rename and require an unrelated metadata
    /// read on the same disk to complete before the rename is released.
    #[cfg(unix)]
    async fn assert_activation_leaves_metadata_reads_on_foreground_lane<Fut>(
        object: &str,
        activate: impl FnOnce(Arc<LocalDisk>, Uuid) -> Fut,
    ) where
        Fut: std::future::Future<Output = std::result::Result<(), String>> + Send + 'static,
    {
        use crate::disk::os::prepared_publication_test_hooks as hooks;

        let _mode = durability_mode_override::set(DurabilityMode::Strict);
        let (temp, disk, _, _) = fixture().await;
        let disk = Arc::new(disk);
        let metadata = temp.path().join("unrelated-metadata");
        fs::write(&metadata, b"readable during activation")
            .await
            .expect("unrelated metadata fixture");
        let transaction = Uuid::new_v4();
        let destination = disk
            .io_get_object_path("recovery", &format!("{object}/{transaction}"))
            .expect("transaction path");
        let staging_root = disk.io_get_bucket_path(RUSTFS_META_TMP_BUCKET).expect("staging root");
        let (observer_tx, observer_rx) = tokio::sync::oneshot::channel();
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let expected_destination = destination.clone();
        set_owned_file_before_open(&destination.join(PREPARED), move || {
            let stages: Vec<_> = std::fs::read_dir(&staging_root)
                .expect("staging directory")
                .map(|entry| entry.expect("staging entry").path())
                .filter(|path| {
                    path.file_name()
                        .is_some_and(|name| name.to_string_lossy().starts_with("delete-preparation-"))
                })
                .collect();
            assert_eq!(stages.len(), 1, "the isolated fixture has one pending preparation");
            // Unlike a Stage::Rename pause, this observer does not add a replacement lane worker.
            let observer = hooks::observe_rename_destination(&stages[0], move |destination| {
                assert_eq!(destination, expected_destination);
                let _ = entered_tx.send(());
                let _ = release_rx.recv_timeout(Duration::from_secs(10));
            });
            let _ = observer_tx.send(observer);
        });
        let task = tokio::spawn(activate(Arc::clone(&disk), transaction));
        let observer = tokio::time::timeout(Duration::from_secs(5), observer_rx).await;
        let entered = tokio::time::timeout(Duration::from_secs(5), entered_rx).await;
        let read = tokio::time::timeout(
            Duration::from_secs(1),
            disk.run_metadata_read(None, metadata, |opened| {
                let mut file = opened?;
                let mut bytes = Vec::new();
                std::io::Read::read_to_end(&mut file, &mut bytes)?;
                Ok::<_, std::io::Error>(bytes)
            }),
        )
        .await;
        let _ = release_tx.send(());
        let activated = tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .expect("activation finishes after release")
            .expect("activation task joined");
        drop(observer.expect("preparation registered observer").expect("observer received"));
        entered.expect("actual rename reached").expect("rename observation received");
        activated.expect("recoverable activation succeeds");
        assert_eq!(
            read.expect("metadata reads must progress while activation is paused")
                .expect("metadata read queued")
                .expect("metadata read completed"),
            b"readable during activation"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn delete_recovery_activation_preserves_sync_modes_and_rollback() {
        for mode in [DurabilityMode::Strict, DurabilityMode::Relaxed, DurabilityMode::None] {
            let _mode = durability_mode_override::set(mode);
            let (_temp, disk, _, original) = fixture().await;
            let root = disk.io_get_object_path("recovery", "object").expect("object path");
            // The next fixture can reuse this disk's fd alias; compare physical paths.
            let recorded_root = root.canonicalize().expect("physical object path");
            assert!(!os::fsync_dir_recorder::was_fsynced(&recorded_root), "fresh object sync history");
            let transaction = Uuid::new_v4();
            let result = disk
                .delete_versions_recoverable(
                    "recovery",
                    vec![super::super::FileInfoVersions {
                        name: "object".to_owned(),
                        versions: vec![request()],
                        ..Default::default()
                    }],
                    DeleteOptions {
                        old_data_dir: Some(transaction),
                        ..Default::default()
                    },
                )
                .await;
            assert_eq!(result.len(), 1);
            assert!(result[0].is_none(), "prepare deletion in {mode:?}: {result:?}");
            assert_eq!(
                os::fsync_dir_recorder::was_fsynced(&recorded_root),
                mode == DurabilityMode::Strict,
                "activation must preserve the selected metadata sync mode"
            );
            let prepared = disk
                .inspect_delete_transaction("recovery", "object", transaction)
                .await
                .expect("inspect applied preparation");
            assert_eq!(prepared.state, DeleteRecoveryState::NewPrepared);
            assert_eq!(prepared.backup_digest, Some(digest(&original)));
            assert!(prepared.current_digest.is_none(), "delete is applied before its receipt is published");
            let restored = disk
                .settle_delete_transaction(
                    "recovery",
                    "object",
                    transaction,
                    prepared.fingerprint,
                    DeleteRecoveryAction::Rollback,
                )
                .await
                .expect("roll back unpublished deletion");
            assert_eq!(restored.state, DeleteRecoveryState::Absent);
            assert_eq!(fs::read(root.join(STORAGE_FORMAT_FILE)).await.expect("restored metadata"), original);
            assert!(!root.join(transaction.to_string()).exists(), "rollback removes its transaction");
        }
    }

    // Native publication history and pending delete failpoints outlive individual fixtures.
    // Run tests that need an empty registry without resetting the state of other tests.
    #[cfg(unix)]
    fn ran_in_fresh_process(test: &str) -> bool {
        const CHILD: &str = "RUSTFS_TEST_DELETE_RECOVERY_CHILD";
        if std::env::var_os(CHILD).is_some() {
            return false;
        }
        let output = std::process::Command::new(std::env::current_exe().expect("test executable"))
            .arg("--exact")
            .arg(format!("disk::local::delete_recovery::tests::{test}"))
            .arg("--test-threads=1")
            .env(CHILD, "1")
            .output()
            .expect("run delete recovery test in a fresh process");
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.contains("test result: ok. 1 passed; 0 failed;"),
            "{test} must run exactly once: {stdout}{}",
            String::from_utf8_lossy(&output.stderr)
        );
        true
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn delete_recovery_existing_activation_records_native_publication_before_rename() {
        use crate::disk::os::prepared_publication_test_hooks as hooks;
        use std::sync::atomic::{AtomicBool, Ordering};

        if ran_in_fresh_process("delete_recovery_existing_activation_records_native_publication_before_rename") {
            return;
        }

        let _mode = durability_mode_override::set(DurabilityMode::Strict);
        let (_temp, disk, _, original) = fixture().await;
        let bucket = format!("activation-history-{}", Uuid::new_v4());
        let object = "prefix/object";
        let witness = disk
            .publication_history
            .as_ref()
            .expect("native publication history")
            .witness(&bucket, Uuid::new_v4(), Arc::clone(&disk.io_backend))
            .expect("fresh bucket publication history");
        let root = disk.io_get_object_path(&bucket, object).expect("existing nested object path");
        // Seed existing parents without consuming the history being tested at activation.
        std::fs::create_dir_all(&root).expect("raw existing hierarchy");
        std::fs::write(root.join(STORAGE_FORMAT_FILE), &original).expect("raw original metadata");
        assert!(os::validate_native_creation_witnesses(std::slice::from_ref(&witness)));
        let transaction = Uuid::new_v4();
        let observed = Arc::new(AtomicBool::new(false));
        let hook_observed = Arc::clone(&observed);
        let _hook = hooks::install_at(hooks::Stage::Rename, &root.join(transaction.to_string()), move || {
            assert!(
                !os::validate_native_creation_witnesses(std::slice::from_ref(&witness)),
                "activation must consume history before the native rename runs"
            );
            hook_observed.store(true, Ordering::Release);
        });
        disk.prepare_delete_recovery(
            &bucket,
            object,
            Some(original),
            &[request()],
            None,
            DeletePreparationContext {
                transaction,
                bucket_incarnation: None,
                namespace_owner: None,
            },
        )
        .await
        .expect("activate existing nested object preparation");
        assert!(observed.load(Ordering::Acquire), "the actual activation rename hook must run");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn delete_recovery_activation_sync_failure_preserves_original_and_preparation() {
        let _mode = durability_mode_override::set(DurabilityMode::Strict);
        let (_temp, disk, _, original) = fixture().await;
        let root = disk.io_get_object_path("recovery", "object").expect("object path");
        let transaction = Uuid::new_v4();
        os::fsync_dir_recorder::set_failure(&root, ErrorKind::Other);
        let result = disk
            .delete_versions_recoverable(
                "recovery",
                vec![super::super::FileInfoVersions {
                    name: "object".to_owned(),
                    versions: vec![request()],
                    ..Default::default()
                }],
                DeleteOptions {
                    old_data_dir: Some(transaction),
                    ..Default::default()
                },
            )
            .await;
        assert_eq!(result.len(), 1);
        assert!(result[0].is_some(), "activation sync failure must reach the caller");
        assert!(os::fsync_dir_recorder::take_failure(&root).is_none(), "the injected failure was consumed");
        assert_eq!(fs::read(root.join(STORAGE_FORMAT_FILE)).await.expect("unchanged head"), original);
        let prepared = disk
            .inspect_delete_transaction("recovery", "object", transaction)
            .await
            .expect("inspect failed activation");
        assert_eq!(prepared.state, DeleteRecoveryState::NewPrepared);
        assert_eq!(prepared.backup_digest, Some(digest(&original)));
        assert_eq!(prepared.current_digest, Some(digest(&original)));
        let restored = disk
            .settle_delete_transaction("recovery", "object", transaction, prepared.fingerprint, DeleteRecoveryAction::Rollback)
            .await
            .expect("retry can settle failed activation");
        assert_eq!(restored.state, DeleteRecoveryState::Absent);
        assert_eq!(fs::read(root.join(STORAGE_FORMAT_FILE)).await.expect("settled head"), original);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn batch_delete_publish_directory_sync_failure_cannot_return_a_receipt() {
        for mode in [DurabilityMode::Strict, DurabilityMode::FileSync] {
            let _mode = durability_mode_override::set(mode);
            let (_temp, disk, _, original) = fixture().await;
            let tx = Uuid::new_v4();
            let root = disk.io_get_object_path("recovery", "object").expect("object path");
            let rollback = root.join(tx.to_string());
            let errors = disk
                .delete_versions_recoverable(
                    "recovery",
                    vec![FileInfoVersions {
                        name: "object".to_owned(),
                        versions: vec![request()],
                        ..Default::default()
                    }],
                    DeleteOptions {
                        old_data_dir: Some(tx),
                        ..Default::default()
                    },
                )
                .await;
            assert_eq!(errors, [None]);
            os::fsync_dir_recorder::set_failure(&rollback, ErrorKind::Other);
            let items = [crate::disk::PreparedDeleteBatchItem {
                object: "object".to_owned(),
                transaction: tx,
            }];
            let outcome = disk
                .try_publish_prepared_delete_batch_local_with_budget("recovery", &items, None, None)
                .await
                .expect("return the per-key failure");
            assert!(
                os::fsync_dir_recorder::take_failure(&rollback).is_none(),
                "receipt barrier must run in {mode:?}"
            );
            assert!(outcome.results[0].is_none(), "a visible receipt is not a durable vote");
            assert!(take_published_delete_receipt(&rollback).is_none());
            assert!(rollback.join(PREPARED).is_file());
            assert_eq!(
                fs::read(rollback.join(STORAGE_FORMAT_FILE_BACKUP))
                    .await
                    .expect("rollback evidence"),
                original
            );
            let retry = disk
                .try_publish_prepared_delete_batch_local_with_budget("recovery", &items, None, None)
                .await
                .expect("uncached retry");
            assert!(retry.results[0].is_some(), "retry must publish after the barrier succeeds");
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn delete_recovery_activation_owner_outlives_cancelled_parent_sync() {
        use crate::disk::os::prepared_publication_test_hooks as hooks;
        use futures::FutureExt;

        let _mode = durability_mode_override::set(DurabilityMode::Strict);
        let (temp, disk, _, original) = fixture().await;
        let disk = Arc::new(disk);
        let transaction = Uuid::new_v4();
        let root = disk.io_get_object_path("recovery", "object").expect("object path");
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let hook = hooks::install_at(hooks::Stage::DirFsync, &root, move || {
            let _ = entered_tx.send(());
            let _ = release_rx.recv_timeout(Duration::from_secs(10));
        });
        let deleting = Arc::clone(&disk);
        let task = tokio::spawn(async move {
            deleting
                .delete_versions_recoverable(
                    "recovery",
                    vec![super::super::FileInfoVersions {
                        name: "object".to_owned(),
                        versions: vec![request()],
                        ..Default::default()
                    }],
                    DeleteOptions {
                        old_data_dir: Some(transaction),
                        ..Default::default()
                    },
                )
                .await
        });
        let mut removal = None;
        let observations = std::panic::AssertUnwindSafe(async {
            tokio::time::timeout(Duration::from_secs(5), entered_rx)
                .await
                .expect("activation reached parent sync")
                .expect("parent sync observation received");
            assert!(root.join(transaction.to_string()).join(PREPARED).is_file());
            assert_eq!(fs::read(root.join(STORAGE_FORMAT_FILE)).await.expect("head before sync"), original);
            task.abort();
            assert!(task.await.expect_err("delete waiter was cancelled").is_cancelled());
            let removing = Arc::clone(&disk);
            removal = Some(tokio::spawn(async move { removing.delete_volume("recovery", true).await }));
            assert!(
                tokio::time::timeout(Duration::from_millis(100), removal.as_mut().expect("volume removal started"))
                    .await
                    .is_err(),
                "the active sync must retain the volume mutation owner after cancellation"
            );
            assert!(root.join(transaction.to_string()).join(STORAGE_FORMAT_FILE_BACKUP).is_file());
        })
        .catch_unwind()
        .await;
        let _ = release_tx.send(());
        drop(hook);
        if let Some(removal) = removal {
            tokio::time::timeout(Duration::from_secs(5), removal)
                .await
                .expect("volume removal resumes after sync")
                .expect("volume removal joined")
                .expect("volume removal succeeds");
        }
        if let Err(panic) = observations {
            std::panic::resume_unwind(panic);
        }
        disk.make_volume("recovery")
            .await
            .expect("recreate volume after sync drained");
        assert!(
            !temp.path().join("recovery/object").exists(),
            "cancelled activation cannot publish into the new volume"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn delete_recovery_missing_original_preparation_syncs_ancestors() {
        let _mode = durability_mode_override::set(DurabilityMode::Strict);
        let (_temp, disk, _, _) = fixture().await;
        let object = "prefix/missing";
        let root = disk.io_get_object_path("recovery", object).expect("missing object path");
        let transaction = Uuid::new_v4();
        let marker = FileInfo {
            name: object.to_owned(),
            version_id: Some(Uuid::new_v4()),
            deleted: true,
            mod_time: Some(OffsetDateTime::now_utc()),
            ..Default::default()
        };
        let target = disk
            .prepare_delete_recovery(
                "recovery",
                object,
                None,
                &[marker],
                None,
                DeletePreparationContext {
                    transaction,
                    bucket_incarnation: None,
                    namespace_owner: None,
                },
            )
            .await
            .expect("prepare missing-object marker");
        assert!(target.is_some(), "the marker has a planned metadata target");
        for directory in [
            &root,
            root.parent().expect("prefix"),
            root.parent().and_then(Path::parent).expect("bucket"),
        ] {
            // Physical paths: a reused fd alias from another test cannot match.
            let physical = directory.canonicalize().expect("physical ancestor path");
            assert!(os::fsync_dir_recorder::was_fsynced(&physical), "persist created ancestors: {physical:?}");
        }
        let prepared = disk
            .inspect_delete_transaction("recovery", object, transaction)
            .await
            .expect("inspect missing-object preparation");
        assert_eq!(prepared.state, DeleteRecoveryState::NewPrepared);
        assert!(prepared.backup_digest.is_none());
        assert!(prepared.current_digest.is_none());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn delete_recovery_activation_is_complete_before_metadata_mutation_even_after_cancel() {
        use crate::disk::os::prepared_publication_test_hooks as hooks;
        use futures::FutureExt;
        let (_temp, disk, _, original) = fixture().await;
        let disk = Arc::new(disk);
        let transaction = Uuid::new_v4();
        let destination = disk.io_get_object_path("recovery", &format!("object/{transaction}")).unwrap();
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let hook = hooks::install_at(hooks::Stage::Rename, &destination, move || {
            let _ = entered_tx.send(());
            let _ = release_rx.recv();
        });
        let deleting = disk.clone();
        let mut request = request();
        request.expire_restored = true;
        let task = tokio::spawn(async move {
            deleting
                .delete_version_recoverable(
                    "recovery",
                    "object",
                    request,
                    false,
                    DeleteOptions {
                        old_data_dir: Some(transaction),
                        ..Default::default()
                    },
                )
                .await
        });
        let observations = std::panic::AssertUnwindSafe(async {
            tokio::time::timeout(Duration::from_secs(10), entered_rx)
                .await
                .unwrap()
                .unwrap();
            assert!(!destination.exists());
            assert_eq!(disk.read_all("recovery", "object/xl.meta").await.unwrap().as_ref(), original);
            task.abort();
            assert!(task.await.unwrap_err().is_cancelled());
        })
        .catch_unwind()
        .await;
        let _ = release_tx.send(());
        drop(hook);
        tokio::time::timeout(Duration::from_secs(5), async {
            while !destination.exists() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        for name in [PREPARED, TARGET, STORAGE_FORMAT_FILE_BACKUP] {
            assert!(destination.join(name).is_file());
        }
        let state = disk
            .inspect_delete_transaction("recovery", "object", transaction)
            .await
            .unwrap();
        assert_eq!(state.state, DeleteRecoveryState::NewPrepared);
        assert_eq!(state.current_digest, Some(digest(&original)));
        if let Err(panic) = observations {
            std::panic::resume_unwind(panic);
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn delete_recovery_receiver_volume_guard_outlives_cancelled_restore() {
        use crate::disk::os::prepared_publication_test_hooks as hooks;
        use futures::FutureExt;
        let (_temp, disk, _, _) = fixture().await;
        let disk = Arc::new(disk);
        let transaction = Uuid::new_v4();
        let state = apply(&disk, transaction).await;
        let metadata = disk.io_get_object_path("recovery", "object/xl.meta").unwrap();
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let hook = hooks::install_at(hooks::Stage::Rename, &metadata, move || {
            let _ = entered_tx.send(());
            let _ = release_rx.recv();
        });
        let restoring = disk.clone();
        let task = tokio::spawn(async move {
            restoring
                .settle_delete_transaction("recovery", "object", transaction, state.fingerprint, DeleteRecoveryAction::Rollback)
                .await
        });
        let mut deletion = None;
        let observations = std::panic::AssertUnwindSafe(async {
            tokio::time::timeout(Duration::from_secs(10), entered_rx)
                .await
                .unwrap()
                .unwrap();
            task.abort();
            assert!(task.await.unwrap_err().is_cancelled());
            let removing = disk.clone();
            deletion = Some(tokio::spawn(async move { removing.delete_volume("recovery", true).await }));
            assert!(
                tokio::time::timeout(Duration::from_millis(100), deletion.as_mut().unwrap())
                    .await
                    .is_err()
            );
        })
        .catch_unwind()
        .await;
        let _ = release_tx.send(());
        drop(hook);
        if let Some(deletion) = deletion {
            tokio::time::timeout(Duration::from_secs(5), deletion)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
        }
        disk.make_volume("recovery").await.unwrap();
        assert!(!metadata.exists(), "late restore must finish before volume recreation");
        if let Err(panic) = observations {
            std::panic::resume_unwind(panic);
        }
    }

    async fn apply(disk: &LocalDisk, transaction: Uuid) -> DeleteRecoveryInspection {
        disk.delete_version_recoverable(
            "recovery",
            "object",
            request(),
            false,
            DeleteOptions {
                old_data_dir: Some(transaction),
                ..Default::default()
            },
        )
        .await
        .expect("prepared metadata application");
        let inspected = disk
            .inspect_delete_transaction("recovery", "object", transaction)
            .await
            .expect("inspect applied transaction");
        assert_eq!(
            inspected.current_digest,
            inspected.journal.as_ref().unwrap().target_digest,
            "planned target must match the unchanged mutation loop"
        );
        inspected
    }

    #[tokio::test]
    async fn batch_delete_publish_drains_later_receipts_after_invalid_input() {
        let (_temp, disk, _, _) = fixture().await;
        let tx = Uuid::new_v4();
        let _prepared = apply(&disk, tx).await;
        // Repeated names force serial execution. The invalid first item must
        // not cancel the already admitted publication of the second one.
        let items = [Uuid::nil(), tx].map(|transaction| crate::disk::PreparedDeleteBatchItem {
            object: "object".to_owned(),
            transaction,
        });
        let result = disk
            .try_publish_prepared_delete_batch_local_with_budget("recovery", &items, None, None)
            .await;
        assert!(matches!(result, Err(DiskError::InvalidPath)));
        let root = disk.io_get_object_path("recovery", "object").expect("object path");
        let receipt = fs::read(root.join(tx.to_string()).join(DELETE_QUORUM_COMMITTED_FILE))
            .await
            .expect("second receipt");
        assert_eq!(parse_commit_receipt(&receipt).expect("valid receipt").journal.transaction, tx);
    }

    #[tokio::test]
    async fn fused_delete_recovery_survives_interrupted_prepare_and_publication() {
        for published in [false, true] {
            let (_temp, disk, _info, original) = fixture().await;
            let transaction = Uuid::new_v4();
            let prepared = disk
                .try_fused_recoverable_delete_version(
                    "recovery",
                    "object",
                    &request(),
                    &DeleteOptions {
                        recoverable_delete: true,
                        old_data_dir: Some(transaction),
                        ..Default::default()
                    },
                    transaction,
                    None,
                )
                .await
                .expect("prepare fused deletion");
            assert_eq!(prepared, Some(()), "the test must exercise the fused path");

            if published {
                let (_, sole, target_absent) = disk
                    .try_publish_prepared_delete_local("recovery", "object", transaction, None)
                    .await
                    .expect("publish fused receipt")
                    .expect("fused publication must apply");
                assert!(sole && target_absent);
            }

            let mut state = disk
                .inspect_delete_transaction("recovery", "object", transaction)
                .await
                .expect("inspect persisted state after interruption");
            if published {
                assert_eq!(state.state, DeleteRecoveryState::QuorumCommitted);
                for action in [DeleteRecoveryAction::FinishCommit, DeleteRecoveryAction::FinalizeCommit] {
                    state = disk
                        .settle_delete_transaction("recovery", "object", transaction, state.fingerprint, action)
                        .await
                        .expect("finish published deletion through recovery");
                }
                assert_eq!(state.state, DeleteRecoveryState::Absent);
                assert!(disk.read_all("recovery", "object/xl.meta").await.is_err());
            } else {
                assert_eq!(state.state, DeleteRecoveryState::NewPrepared);
                state = disk
                    .settle_delete_transaction(
                        "recovery",
                        "object",
                        transaction,
                        state.fingerprint,
                        DeleteRecoveryAction::Rollback,
                    )
                    .await
                    .expect("roll back uncommitted fused deletion");
                assert_eq!(state.state, DeleteRecoveryState::Absent);
                assert_eq!(
                    disk.read_all("recovery", "object/xl.meta")
                        .await
                        .expect("restore original metadata")
                        .as_ref(),
                    original
                );
            }
        }
    }

    #[tokio::test]
    async fn fused_delete_recovery_preserves_or_removes_shard_after_interruption() {
        use crate::erasure::coding::BitrotWriter;

        for mode in 0..3 {
            let published = mode != 0;
            let (_temp, disk, _info, _) = fixture().await;
            let data_dir = Uuid::new_v4();
            let payload = Bytes::from_static(b"original shard");
            let mut info = test_file_info("object", Uuid::nil(), Some(data_dir), None);
            info.size = i64::try_from(payload.len()).expect("payload size");
            info.erasure.block_size = payload.len();
            info.parts[0].size = payload.len();
            info.parts[0].actual_size = info.size;
            let original = test_meta(info.clone());
            let mut writer = BitrotWriter::new(
                std::io::Cursor::new(Vec::new()),
                info.erasure.shard_size(),
                HashAlgorithm::HighwayHash256S,
            );
            writer.write(&payload).await.expect("encode shard");
            writer.shutdown().await.expect("finish shard encoding");
            let encoded = writer.into_inner().into_inner();
            let root = disk.io_get_object_path("recovery", "object").expect("object path");
            fs::write(root.join(STORAGE_FORMAT_FILE), &original)
                .await
                .expect("write shard metadata");
            let shard_dir = root.join(data_dir.to_string());
            fs::create_dir_all(&shard_dir).await.expect("create shard directory");
            fs::write(shard_dir.join("part.1"), &encoded)
                .await
                .expect("write original shard");
            let transaction = Uuid::new_v4();
            assert_eq!(
                disk.try_fused_recoverable_delete_version(
                    "recovery",
                    "object",
                    &request(),
                    &DeleteOptions {
                        recoverable_delete: true,
                        old_data_dir: Some(transaction),
                        ..Default::default()
                    },
                    transaction,
                    None,
                )
                .await
                .expect("prepare fused shard deletion"),
                Some(()),
                "the test must exercise the fused path"
            );
            if published {
                let (journal, sole, target_absent) = disk
                    .try_publish_prepared_delete_local("recovery", "object", transaction, None)
                    .await
                    .expect("publish fused receipt")
                    .expect("fused publication must apply");
                assert!(sole && target_absent);
                if mode == 2 {
                    assert!(
                        disk.try_finish_and_finalize_prepared_delete_local("recovery", "object", transaction, &journal, None)
                            .await
                            .expect("finish fused deletion"),
                        "the fused finalization must apply"
                    );
                    assert!(!shard_dir.exists(), "fused finalization must remove the shard");
                    assert!(!root.join(STORAGE_FORMAT_FILE).exists());
                    assert!(!root.join(transaction.to_string()).exists());
                    continue;
                }
            }
            let mut state = disk
                .inspect_delete_transaction("recovery", "object", transaction)
                .await
                .expect("inspect persisted state");
            let actions = if published {
                vec![DeleteRecoveryAction::FinishCommit, DeleteRecoveryAction::FinalizeCommit]
            } else {
                vec![DeleteRecoveryAction::Rollback]
            };
            for action in actions {
                state = disk
                    .settle_delete_transaction("recovery", "object", transaction, state.fingerprint, action)
                    .await
                    .expect("recover shard deletion");
            }
            assert_eq!(state.state, DeleteRecoveryState::Absent);
            if published {
                assert!(!shard_dir.exists(), "committed deletion must remove the shard");
            } else {
                assert_eq!(fs::read(root.join(STORAGE_FORMAT_FILE)).await.expect("restore metadata"), original);
                assert_eq!(fs::read(shard_dir.join("part.1")).await.expect("restore shard"), encoded);
            }
        }
    }

    #[tokio::test]
    async fn delete_recovery_uncommitted_inline_rolls_back_exact_bytes() {
        let (_temp, disk, _info, original) = fixture().await;
        let transaction = Uuid::new_v4();
        let observed = apply(&disk, transaction).await;
        assert_eq!(observed.state, DeleteRecoveryState::NewPrepared);
        assert!(observed.rollback_data_complete);
        let restored = disk
            .settle_delete_transaction("recovery", "object", transaction, observed.fingerprint, DeleteRecoveryAction::Rollback)
            .await
            .expect("rollback intact prepared metadata");
        assert_eq!(restored.state, DeleteRecoveryState::Absent);
        assert_eq!(
            disk.read_all("recovery", "object/xl.meta")
                .await
                .expect("readable original metadata")
                .as_ref(),
            original
        );
    }

    #[tokio::test]
    async fn delete_marker_collision_rejects_new_journals_and_recovers_legacy_proof() {
        let (temp, disk, _info, original) = fixture().await;
        let root = disk.io_get_object_path("recovery", "object").expect("object path");
        let staged_child = temp.path().join("child-fixture");
        fs::rename(&root, &staged_child).await.expect("move intact object");
        fs::create_dir(&root).await.expect("create parent prefix");
        fs::rename(staged_child, root.join(STORAGE_FORMAT_FILE))
            .await
            .expect("seed an independent object named object/xl.meta");
        let transaction = Uuid::new_v4();
        let marker = FileInfo {
            volume: "recovery".to_owned(),
            name: "object".to_owned(),
            version_id: Some(Uuid::new_v4()),
            deleted: true,
            mod_time: Some(OffsetDateTime::now_utc()),
            ..Default::default()
        };
        disk.delete_version_recoverable(
            "recovery",
            "object",
            marker.clone(),
            true,
            DeleteOptions {
                old_data_dir: Some(transaction),
                ..Default::default()
            },
        )
        .await
        .expect_err("a child xl.meta directory cannot be replaced by a marker");
        assert!(!root.join(transaction.to_string()).exists(), "rejection must precede journal publication");

        // Reproduce the durable evidence written by releases that prepared a
        // missing-object marker before attempting to replace the directory.
        disk.prepare_delete_recovery(
            "recovery",
            "object",
            None,
            &[marker],
            None,
            DeletePreparationContext {
                transaction,
                bucket_incarnation: None,
                namespace_owner: None,
            },
        )
        .await
        .expect("seed legacy prepared marker");
        let journal_path = root.join(transaction.to_string()).join(PREPARED);
        let journal_bytes = fs::read(&journal_path).await.expect("prepared journal");
        let mut incompatible: DeleteRecoveryJournal = serde_json::from_slice(&journal_bytes).expect("journal");
        incompatible.original_digest = Some([7; 32]);
        fs::write(&journal_path, serde_json::to_vec(&incompatible).expect("serialize journal"))
            .await
            .expect("write incompatible evidence");
        assert!(
            disk.inspect_delete_transaction("recovery", "object", transaction)
                .await
                .is_err(),
            "a journal that claims existing metadata cannot ignore a directory collision"
        );
        fs::write(&journal_path, journal_bytes)
            .await
            .expect("restore exact legacy proof");
        let observed = disk
            .inspect_delete_transaction("recovery", "object", transaction)
            .await
            .expect("inspect legacy proof");
        assert_eq!(observed.state, DeleteRecoveryState::NewPrepared);
        let recovered = disk
            .settle_delete_transaction("recovery", "object", transaction, observed.fingerprint, DeleteRecoveryAction::Rollback)
            .await
            .expect("rollback legacy marker without unlinking the child directory");
        assert_eq!(recovered.state, DeleteRecoveryState::Absent);
        assert!(!root.join(transaction.to_string()).exists());
        assert_eq!(
            disk.read_all("recovery", "object/xl.meta/xl.meta")
                .await
                .expect("child metadata")
                .as_ref(),
            original
        );
        assert!(
            disk.read_version("", "recovery", "object/xl.meta", "", &Default::default())
                .await
                .is_ok()
        );
        assert!(
            discover_all_keys(&disk, Some("object")).await.is_empty(),
            "no proof may keep replacement heal pending"
        );
    }

    // Data movement copies a delete marker onto a target that holds no
    // metadata yet. Rolling back that sub-quorum write removes the marker it
    // published, and must not report the backup it never wrote as missing:
    // that NotFound read as the first error of rustfs/backlog#2873 defect F.
    #[tokio::test]
    async fn delete_recovery_rollback_of_marker_on_missing_object_is_clean() {
        for applied in [true, false] {
            let (_temp, disk, _info, _original) = fixture().await;
            let root = disk.io_get_object_path("recovery", "object").expect("object path");
            fs::remove_file(root.join(STORAGE_FORMAT_FILE)).await.expect("absent object");
            let transaction = Uuid::new_v4();
            let marker = FileInfo {
                volume: "recovery".to_owned(),
                name: "object".to_owned(),
                version_id: Some(Uuid::new_v4()),
                deleted: true,
                mod_time: Some(OffsetDateTime::now_utc()),
                ..Default::default()
            };
            disk.delete_version_recoverable(
                "recovery",
                "object",
                marker,
                true,
                DeleteOptions {
                    old_data_dir: Some(transaction),
                    ..Default::default()
                },
            )
            .await
            .expect("prepared marker application");
            assert!(root.join(STORAGE_FORMAT_FILE).is_file());
            if !applied {
                // A drive that prepared the journal but never published.
                fs::remove_file(root.join(STORAGE_FORMAT_FILE)).await.unwrap();
            }
            let observed = disk
                .inspect_delete_transaction("recovery", "object", transaction)
                .await
                .expect("inspect prepared marker");
            assert_eq!(observed.state, DeleteRecoveryState::NewPrepared);
            assert!(observed.journal.as_ref().unwrap().original_digest.is_none());

            let restored = disk
                .settle_delete_transaction(
                    "recovery",
                    "object",
                    transaction,
                    observed.fingerprint,
                    DeleteRecoveryAction::Rollback,
                )
                .await
                .expect("rollback of a marker published on a missing object");
            assert_eq!(restored.state, DeleteRecoveryState::Absent);
            assert!(
                !root.join(STORAGE_FORMAT_FILE).exists(),
                "rollback removes the uncommitted marker (applied={applied})"
            );
            assert!(!root.join(transaction.to_string()).exists());
            // The NotFound this rename logged read as the first error of the
            // failed write. Assert the attempt rather than the log, which
            // tracing's process-wide callsite cache can hide under cargo test.
            let backup = root.join(transaction.to_string()).join(STORAGE_FORMAT_FILE_BACKUP);
            assert!(
                !crate::disk::local::DELETE_ROLLBACK_BACKUP_RESTORES
                    .lock()
                    .unwrap()
                    .contains(&backup),
                "a rollback must not restore a backup it never wrote (applied={applied})"
            );
        }
    }

    #[tokio::test]
    async fn delete_recovery_preparation_records_existing_decision_before_new_generation() {
        let (_temp, disk, info, original) = fixture().await;
        let first = Uuid::new_v4();
        let applied = apply(&disk, first).await;
        disk.settle_delete_transaction("recovery", "object", first, applied.fingerprint, DeleteRecoveryAction::PublishCommit)
            .await
            .expect("persist first decision");
        let mut newer = info;
        newer.mod_time = newer.mod_time.map(|time| time + time::Duration::seconds(1));
        let newer_bytes = test_meta(newer);
        assert_ne!(newer_bytes, original);
        fs::write(disk.io_get_object_path("recovery", "object/xl.meta").unwrap(), &newer_bytes)
            .await
            .unwrap();
        let second = Uuid::new_v4();
        let second_state = apply(&disk, second).await;
        assert_eq!(second_state.journal.unwrap().predecessors, vec![first]);
    }

    #[tokio::test]
    async fn delete_recovery_large_intent_fails_before_metadata_application() {
        let (_temp, disk, _info, original) = fixture().await;
        let transaction = Uuid::new_v4();
        let mut large = request();
        large
            .metadata
            .insert("oversized-intent".to_owned(), "x".repeat(usize::try_from(MAX_METADATA).unwrap()));
        assert!(
            disk.delete_version_recoverable(
                "recovery",
                "object",
                large,
                false,
                DeleteOptions {
                    old_data_dir: Some(transaction),
                    ..Default::default()
                }
            )
            .await
            .is_err()
        );
        assert_eq!(disk.read_all("recovery", "object/xl.meta").await.unwrap().as_ref(), original);
        assert!(
            !disk
                .io_get_object_path("recovery", &format!("object/{transaction}/{PREPARED}"))
                .unwrap()
                .exists()
        );
    }

    #[tokio::test]
    async fn delete_recovery_batch_inline_matches_sequential_and_survives_settlement() {
        for commit in [false, true] {
            let (_temp, disk, _, _) = fixture().await;
            let mut original = FileMeta::new();
            let mut requests = Vec::new();
            for id in 1_u128..=64 {
                let mut info = test_file_info(
                    "object",
                    Uuid::from_u128(id),
                    Some(Uuid::from_u128(1000 + id)),
                    Some(Bytes::from(vec![u8::try_from(id).expect("small id"); 9 * 1024])),
                );
                info.set_inline_data();
                original.add_version(info).expect("seed inline version");
                if id <= 48 {
                    requests.push(FileInfo {
                        name: "object".into(),
                        version_id: Some(Uuid::from_u128(id)),
                        ..Default::default()
                    });
                }
            }
            let original_bytes = original.marshal_msg().expect("encode original");
            let meta_path = disk.io_get_object_path("recovery", "object/xl.meta").expect("metadata path");
            fs::write(&meta_path, &original_bytes).await.expect("persist version chain");
            let mut expected = original;
            for request in &requests {
                if let Some(dir) = expected.delete_version(request).expect("sequential delete") {
                    expected
                        .data
                        .remove(vec![request.version_id.expect("explicit version"), dir])
                        .expect("sequential inline removal");
                }
            }
            let transaction = Uuid::new_v4();
            let errors = disk
                .delete_versions_recoverable(
                    "recovery",
                    vec![FileInfoVersions {
                        name: "object".into(),
                        volume: "recovery".into(),
                        versions: requests,
                        ..Default::default()
                    }],
                    DeleteOptions {
                        old_data_dir: Some(transaction),
                        ..Default::default()
                    },
                )
                .await;
            assert_eq!(errors, vec![None]);
            let applied = disk.read_all("recovery", "object/xl.meta").await.expect("applied metadata");
            assert_eq!(applied.as_ref(), expected.marshal_msg().expect("expected metadata"));
            let target = disk
                .read_all("recovery", &format!("object/{transaction}/{TARGET}"))
                .await
                .expect("prepared target");
            assert_eq!(applied, target, "publication must use the exact prepared target");
            let current = FileMeta::load(&applied).expect("load survivors");
            assert_eq!(current.versions.len(), 16);
            for id in 49_u128..=64 {
                let fi = current
                    .into_fileinfo("recovery", "object", &Uuid::from_u128(id).to_string(), true, false, true)
                    .expect("surviving version");
                assert_eq!(
                    fi.data.expect("surviving inline body").as_ref(),
                    vec![u8::try_from(id).expect("small id"); 9 * 1024]
                );
            }
            let observed = disk
                .inspect_delete_transaction("recovery", "object", transaction)
                .await
                .expect("inspect prepared batch");
            if commit {
                let committed = disk
                    .settle_delete_transaction(
                        "recovery",
                        "object",
                        transaction,
                        observed.fingerprint,
                        DeleteRecoveryAction::PublishCommit,
                    )
                    .await
                    .expect("publish commit");
                let finished = disk
                    .settle_delete_transaction(
                        "recovery",
                        "object",
                        transaction,
                        committed.fingerprint,
                        DeleteRecoveryAction::FinishCommit,
                    )
                    .await
                    .expect("finish cleanup");
                assert_eq!(finished.state, DeleteRecoveryState::CommitFinished);
                assert_eq!(fs::read(&meta_path).await.expect("committed survivors"), applied.as_ref());
            } else {
                let restored = disk
                    .settle_delete_transaction(
                        "recovery",
                        "object",
                        transaction,
                        observed.fingerprint,
                        DeleteRecoveryAction::Rollback,
                    )
                    .await
                    .expect("rollback batch");
                assert_eq!(restored.state, DeleteRecoveryState::Absent);
                assert_eq!(fs::read(&meta_path).await.expect("restored metadata"), original_bytes);
            }
        }
    }

    #[tokio::test]
    async fn delete_recovery_metadata_updates_publish_exact_prepared_target_bytes() {
        for batch in [false, true] {
            for transition in [false, true] {
                let (_temp, disk, mut info, _) = fixture().await;
                info.metadata.insert("x-amz-meta-first".into(), "retained-a".into());
                info.metadata.insert("x-amz-meta-second".into(), "retained-b".into());
                info.metadata
                    .insert(rustfs_filemeta::metadata_keys::RESTORE.into(), "ongoing-request=\"false\"".into());
                let original = test_meta(info);
                fs::write(disk.io_get_object_path("recovery", "object/xl.meta").unwrap(), &original)
                    .await
                    .unwrap();
                let transaction = Uuid::new_v4();
                let mut change = request();
                if transition {
                    change.transition_status = "complete".into();
                    change.transition_tier = "test-tier".into();
                    change.transitioned_objname = "remote/object".into();
                } else {
                    change.expire_restored = true;
                }
                let opts = DeleteOptions {
                    old_data_dir: Some(transaction),
                    ..Default::default()
                };
                if batch {
                    let errors = disk
                        .delete_versions_recoverable(
                            "recovery",
                            vec![FileInfoVersions {
                                name: "object".into(),
                                volume: "recovery".into(),
                                versions: vec![change],
                                ..Default::default()
                            }],
                            opts,
                        )
                        .await;
                    assert_eq!(errors, vec![None]);
                } else {
                    disk.delete_version_recoverable("recovery", "object", change, false, opts)
                        .await
                        .unwrap();
                }
                let observed = disk
                    .inspect_delete_transaction("recovery", "object", transaction)
                    .await
                    .unwrap();
                assert_eq!(observed.current_digest, observed.journal.unwrap().target_digest);
                let applied = disk.read_all("recovery", "object/xl.meta").await.unwrap();
                let prepared = disk
                    .read_all("recovery", &format!("object/{transaction}/{TARGET}"))
                    .await
                    .unwrap();
                assert_eq!(applied, prepared, "batch={batch}, transition={transition}");
                assert_ne!(applied.as_ref(), original);
            }
        }
    }

    async fn legacy_fixture(disk: &LocalDisk, original: &[u8], transaction: Uuid) -> PathBuf {
        let root = disk.io_get_object_path("recovery", "object").unwrap();
        fs::remove_file(root.join(STORAGE_FORMAT_FILE)).await.unwrap();
        fs::create_dir(root.join(transaction.to_string())).await.unwrap();
        fs::write(root.join(transaction.to_string()).join(STORAGE_FORMAT_FILE_BACKUP), original)
            .await
            .unwrap();
        root
    }

    #[tokio::test]
    async fn delete_recovery_live_repair_backup_preserves_legacy_delete_guards() {
        for shape in ["live", "rollback-marker", "missing-current", "foreign-backup"] {
            let (_temp, disk, mut info, _) = fixture().await;
            let transaction = Uuid::new_v4();
            info.data_dir = Some(transaction);
            let root = disk.io_get_object_path("recovery", "object").unwrap();
            let current = test_meta(info.clone());
            fs::write(root.join(STORAGE_FORMAT_FILE), &current).await.unwrap();
            let rollback = root.join(transaction.to_string());
            fs::create_dir(&rollback).await.unwrap();
            if shape == "foreign-backup" {
                info.data_dir = Some(Uuid::new_v4());
            }
            let backup = test_meta(info);
            fs::write(rollback.join(STORAGE_FORMAT_FILE_BACKUP), &backup).await.unwrap();
            if shape == "rollback-marker" {
                fs::write(rollback.join(DELETE_MARKER_ROLLBACK_FILE), []).await.unwrap();
            } else if shape == "missing-current" {
                fs::remove_file(root.join(STORAGE_FORMAT_FILE)).await.unwrap();
            }
            let inspection = disk
                .inspect_delete_transaction("recovery", "object", transaction)
                .await
                .unwrap();
            assert_eq!(
                inspection.state,
                if shape == "live" {
                    DeleteRecoveryState::Absent
                } else {
                    DeleteRecoveryState::LegacyAmbiguous
                },
                "{shape}"
            );
            assert_eq!(fs::read(rollback.join(STORAGE_FORMAT_FILE_BACKUP)).await.unwrap(), backup);
            if shape != "missing-current" {
                assert_eq!(fs::read(root.join(STORAGE_FORMAT_FILE)).await.unwrap(), current);
            }
        }
    }

    async fn format_delete_residue_fixture(disk: &mut LocalDisk) -> Uuid {
        disk.endpoint.set_idx = 0;
        disk.endpoint.disk_idx = 0;
        let mut format = FormatV3::new(1, 1);
        format.erasure.this = format.erasure.sets[0][0];
        fs::create_dir_all(disk.io_format_path.parent().expect("format directory"))
            .await
            .unwrap();
        fs::write(&disk.io_format_path, format.to_json().expect("disk format"))
            .await
            .unwrap();
        format.erasure.this
    }

    #[tokio::test]
    async fn delete_residue_group_projects_only_unambiguous_external_data_directories() {
        for shared in [false, true] {
            let (_temp, mut disk, _, inline) = fixture().await;
            let disk_id = format_delete_residue_fixture(&mut disk).await;
            let first = Uuid::from_u128(1);
            let second = Uuid::from_u128(2);
            let data_id = Uuid::new_v4();
            let external = test_meta(test_file_info("object", Uuid::nil(), Some(data_id), None));
            let root = legacy_fixture(&disk, &external, first).await;
            let sibling = root.join(second.to_string());
            fs::create_dir(&sibling).await.unwrap();
            fs::write(sibling.join(STORAGE_FORMAT_FILE_BACKUP), if shared { &external } else { &inline })
                .await
                .unwrap();
            let selected = root.join(data_id.to_string());
            let unrelated = root.join(Uuid::new_v4().to_string());
            for dir in [&selected, &unrelated] {
                fs::create_dir(dir).await.unwrap();
                fs::write(dir.join("part.1"), b"x").await.unwrap();
            }
            let head = disk.inspect_delete_transaction("recovery", "object", first).await.unwrap();
            let tail = disk.inspect_delete_transaction("recovery", "object", second).await.unwrap();
            assert!(head.explicit_delete_safe && tail.explicit_delete_safe);
            let request = crate::disk::BoundedDeleteRecoverySettlement {
                object: "object".to_owned(),
                transaction: first,
                expected_fingerprint: head.fingerprint,
                action: DeleteRecoveryAction::DiscardLegacyGroupOnDisk {
                    disk_id,
                    siblings: vec![(second, tail.fingerprint)],
                },
                max_entries: 65536,
            };
            let preview = disk.probe_legacy_discard_group("recovery", request.clone()).await;
            assert_eq!(fs::read(selected.join("part.1")).await.unwrap(), b"x");
            let result = disk.settle_delete_transaction_bounded("recovery", request, None).await;
            if shared {
                assert!(matches!(preview, Err(DiskError::FileCorrupt)));
                assert!(matches!(result, Err(DiskError::FileCorrupt)));
                assert_eq!(fs::read(selected.join("part.1")).await.unwrap(), b"x");
            } else {
                assert!(preview.expect("unique owners can be previewed") > 0);
                result.expect("unique data ownership");
                assert!(!selected.exists());
            }
            assert_eq!(fs::read(unrelated.join("part.1")).await.unwrap(), b"x");
            for tx in [first, second] {
                assert_eq!(root.join(tx.to_string()).join(STORAGE_FORMAT_FILE_BACKUP).exists(), shared);
            }
        }
    }

    #[tokio::test]
    async fn delete_residue_group_preflights_all_members_and_rejects_unbound_or_stale_work() {
        let (_temp, mut disk, _, original) = fixture().await;
        let disk_id = format_delete_residue_fixture(&mut disk).await;
        let first = Uuid::from_u128(1);
        let second = Uuid::from_u128(2);
        let root = legacy_fixture(&disk, &original, first).await;
        let sibling = root.join(second.to_string());
        fs::create_dir(&sibling).await.unwrap();
        fs::write(sibling.join(STORAGE_FORMAT_FILE_BACKUP), &original).await.unwrap();
        let head = disk.inspect_delete_transaction("recovery", "object", first).await.unwrap();
        let tail = disk.inspect_delete_transaction("recovery", "object", second).await.unwrap();
        assert!(head.explicit_delete_safe && tail.explicit_delete_safe);
        let request = |disk_id, siblings, max_entries| crate::disk::BoundedDeleteRecoverySettlement {
            object: "object".to_owned(),
            transaction: first,
            expected_fingerprint: head.fingerprint,
            action: DeleteRecoveryAction::DiscardLegacyGroupOnDisk { disk_id, siblings },
            max_entries,
        };
        let valid = || request(disk_id, vec![(second, tail.fingerprint)], 65536);
        let unbounded = disk
            .settle_delete_transaction("recovery", "object", first, head.fingerprint, valid().action)
            .await;
        assert!(matches!(unbounded, Err(DiskError::InvalidPath)));
        for siblings in [
            vec![],
            vec![(first, head.fingerprint)],
            vec![(Uuid::nil(), tail.fingerprint)],
            vec![(second, tail.fingerprint); 2],
            (2_u128..258).map(|id| (Uuid::from_u128(id), tail.fingerprint)).collect(),
        ] {
            let result = disk
                .settle_delete_transaction_bounded("recovery", request(disk_id, siblings, 65536), None)
                .await;
            assert!(matches!(result, Err(DiskError::InvalidPath)));
        }
        let mut stale = tail.fingerprint;
        stale[0] ^= 1;
        for refused in [
            request(Uuid::new_v4(), vec![(second, tail.fingerprint)], 65536),
            request(disk_id, vec![(second, stale)], 65536),
            request(disk_id, vec![(second, tail.fingerprint), (Uuid::from_u128(3), [0; 32])], 65536),
        ] {
            let result = disk.settle_delete_transaction_bounded("recovery", refused, None).await;
            assert!(matches!(result, Err(DiskError::OutdatedXLMeta)));
        }
        let limited = request(disk_id, vec![(second, tail.fingerprint)], 1);
        assert!(matches!(
            disk.probe_legacy_discard_group("recovery", limited.clone()).await,
            Err(DiskError::DeleteRecoveryWorkLimit)
        ));
        assert!(matches!(
            disk.settle_delete_transaction_bounded("recovery", limited, None).await,
            Err(DiskError::DeleteRecoveryWorkLimit)
        ));
        let extra = root.join(Uuid::from_u128(3).to_string());
        fs::create_dir(&extra).await.unwrap();
        fs::write(extra.join(STORAGE_FORMAT_FILE_BACKUP), &original).await.unwrap();
        assert!(matches!(
            disk.settle_delete_transaction_bounded("recovery", valid(), None).await,
            Err(DiskError::OutdatedXLMeta)
        ));
        for id in [first, second, Uuid::from_u128(3)] {
            assert_eq!(
                fs::read(root.join(id.to_string()).join(STORAGE_FORMAT_FILE_BACKUP))
                    .await
                    .unwrap(),
                original
            );
        }
        fs::remove_dir_all(extra).await.unwrap();
        let reply = disk
            .settle_delete_transaction_bounded("recovery", valid(), None)
            .await
            .expect("complete group");
        assert!(reply.visited > 0 && reply.visited <= 65536);
        assert!(!root.join(first.to_string()).exists());
        assert!(!sibling.exists());
    }

    #[tokio::test]
    async fn delete_residue_discard_rechecks_format_and_fingerprint_before_mutation() {
        let (_temp, mut disk, _info, original) = fixture().await;
        let previous = format_delete_residue_fixture(&mut disk).await;
        let transaction = Uuid::new_v4();
        let root = legacy_fixture(&disk, &original, transaction).await;
        let rollback = root.join(transaction.to_string());
        fs::write(rollback.join(DELETE_QUORUM_COMMITTED_FILE), []).await.unwrap();
        let state = disk
            .inspect_delete_transaction("recovery", "object", transaction)
            .await
            .unwrap();
        assert!(state.explicit_delete_safe);
        assert_eq!(disk.delete_residue_disk_id(None).await.unwrap(), previous);
        let current = format_delete_residue_fixture(&mut disk).await;
        let mut stale = state.fingerprint;
        stale[0] ^= 1;
        for (disk_id, fingerprint) in [
            (previous, state.fingerprint),
            (Uuid::nil(), state.fingerprint),
            (current, stale),
        ] {
            let rejected = disk
                .settle_delete_transaction(
                    "recovery",
                    "object",
                    transaction,
                    fingerprint,
                    DeleteRecoveryAction::DiscardLegacyOnDisk { disk_id },
                )
                .await;
            assert!(matches!(rejected, Err(DiskError::OutdatedXLMeta)));
            assert_eq!(fs::read(rollback.join(STORAGE_FORMAT_FILE_BACKUP)).await.unwrap(), original);
            assert!(rollback.join(DELETE_QUORUM_COMMITTED_FILE).is_file());
        }
        let cleared = disk
            .settle_delete_transaction(
                "recovery",
                "object",
                transaction,
                state.fingerprint,
                DeleteRecoveryAction::DiscardLegacyOnDisk { disk_id: current },
            )
            .await
            .expect("current disk and fingerprint");
        assert_eq!(cleared.state, DeleteRecoveryState::Absent);
        assert!(!rollback.exists());
    }

    #[tokio::test]
    async fn delete_recovery_explicit_legacy_discard_accepts_old_empty_receipt() {
        let (_temp, disk, _info, original) = fixture().await;
        let transaction = Uuid::new_v4();
        let root = legacy_fixture(&disk, &original, transaction).await;
        fs::write(root.join(transaction.to_string()).join(DELETE_QUORUM_COMMITTED_FILE), [])
            .await
            .unwrap();
        let state = disk
            .inspect_delete_transaction("recovery", "object", transaction)
            .await
            .unwrap();
        assert_eq!(state.state, DeleteRecoveryState::LegacyAmbiguous);
        assert!(state.explicit_delete_safe);
        let cleared = disk
            .settle_delete_transaction("recovery", "object", transaction, state.fingerprint, DeleteRecoveryAction::DiscardLegacy)
            .await
            .unwrap();
        assert_eq!(cleared.state, DeleteRecoveryState::Absent);
        assert!(!root.join(transaction.to_string()).exists());
    }

    #[tokio::test]
    async fn delete_recovery_prepared_explicit_delete_checks_original_header() {
        for protected in ["none", "version", "lock", "internal-lock"] {
            let (_temp, disk, mut info, _) = fixture().await;
            match protected {
                "version" => info.version_id = Some(Uuid::new_v4()),
                "lock" => {
                    info.metadata.insert("x-amz-object-lock-mode".into(), "COMPLIANCE".into());
                }
                "internal-lock" => rustfs_utils::http::metadata_compat::insert_str(
                    &mut info.metadata,
                    rustfs_utils::http::metadata_compat::SUFFIX_OBJECTLOCK_LEGALHOLD_TIMESTAMP,
                    "known-lock".to_owned(),
                ),
                _ => {}
            }
            fs::write(disk.io_get_object_path("recovery", "object/xl.meta").unwrap(), test_meta(info.clone()))
                .await
                .unwrap();
            let transaction = Uuid::new_v4();
            disk.delete_version_recoverable(
                "recovery",
                "object",
                FileInfo {
                    version_id: info.version_id,
                    ..request()
                },
                false,
                DeleteOptions {
                    old_data_dir: Some(transaction),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
            let state = disk
                .inspect_delete_transaction("recovery", "object", transaction)
                .await
                .unwrap();
            assert_eq!(state.state, DeleteRecoveryState::NewPrepared);
            assert_eq!(state.explicit_delete_safe, protected == "none", "original header {protected}");
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn delete_recovery_cancelled_restore_retains_actual_key_and_bucket_guards() {
        use crate::bucket::metadata_sys::{init_bucket_metadata_sys, test_support::isolated_store_over_temp_disks};
        use crate::disk::os::prepared_publication_test_hooks as hooks;
        use crate::object_api::{ObjectOptions, PutObjReader};
        use crate::storage_api_contracts::bucket::{BucketOperations, MakeBucketOptions};
        use crate::storage_api_contracts::object::ObjectIO;
        use futures::FutureExt;
        use rustfs_heal_contracts::heal_channel::HealOpts;

        let (_dirs, store) = isolated_store_over_temp_disks().await;
        // Only the explicit recovery below should own the rename hook and advance the generation.
        store.background_cancel_token().expect("fixture background token").cancel();
        tokio::task::yield_now().await;
        init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let bucket = "recover-owned-timeout";
        store.make_bucket(bucket, &MakeBucketOptions::default()).await.unwrap();
        store
            .put_object(bucket, "object", &mut PutObjReader::from_vec(vec![61; 4096]), &ObjectOptions::default())
            .await
            .unwrap();
        let disks = store.pools[0].disk_set[0].disk_inventory().await;
        let transaction = Uuid::new_v4();
        let incarnation = store.bucket_incarnation_id_from_disk(bucket).await.unwrap();
        for disk in disks.iter().flatten() {
            disk.delete_version_recoverable(
                bucket,
                "object",
                request(),
                false,
                DeleteOptions {
                    old_data_dir: Some(transaction),
                    delete_recovery_bucket_incarnation: Some(incarnation),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        }
        let metadata = disks[0]
            .as_ref()
            .unwrap()
            .get_object_path_for_io_if_local(bucket, "object/xl.meta")
            .unwrap()
            .unwrap();
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let hook = hooks::install_at(hooks::Stage::Rename, &metadata, move || {
            let _ = entered_tx.send(());
            let _ = release_rx.recv();
        });
        let before = store.ctx.namespace_commit_generation();
        let recovering = store.clone();
        let mut recovery =
            tokio::spawn(async move { recovering.recover_delete_transactions(bucket, &HealOpts::default()).await });
        let mut writer = None;
        let mut bucket_writer = None;
        let observations = std::panic::AssertUnwindSafe(async {
            tokio::time::timeout(Duration::from_secs(10), entered_rx)
                .await
                .unwrap()
                .unwrap();
            assert!(tokio::time::timeout(Duration::from_millis(100), &mut recovery).await.is_err());
            assert!(store.ctx.namespace_commits_pending());
            assert_eq!(store.ctx.namespace_commit_generation(), before + 1);
            recovery.abort();
            assert!(recovery.await.unwrap_err().is_cancelled());
            assert!(store.ctx.namespace_commits_pending(), "late restore must retain namespace accounting");
            let writing = store.clone();
            writer = Some(tokio::spawn(async move {
                writing
                    .put_object(bucket, "object", &mut PutObjReader::from_vec(vec![62; 4096]), &ObjectOptions::default())
                    .await
            }));
            assert!(
                tokio::time::timeout(Duration::from_millis(100), writer.as_mut().unwrap())
                    .await
                    .is_err(),
                "same-key PUT must wait for the late restore"
            );
            let removing = store.clone();
            bucket_writer = Some(tokio::spawn(async move { removing.acquire_bucket_lifecycle_write_lock(bucket).await }));
            assert!(
                tokio::time::timeout(Duration::from_millis(100), bucket_writer.as_mut().unwrap())
                    .await
                    .is_err(),
                "bucket incarnation mutation must wait for the late restore"
            );
        })
        .catch_unwind()
        .await;
        let _ = release_tx.send(());
        drop(hook);
        if let Some(writer) = writer {
            tokio::time::timeout(Duration::from_secs(10), writer)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
        }
        if let Some(writer) = bucket_writer {
            drop(
                tokio::time::timeout(Duration::from_secs(10), writer)
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap(),
            );
        }
        if let Err(panic) = observations {
            std::panic::resume_unwind(panic);
        }
    }

    #[tokio::test]
    async fn delete_recovery_explicit_legacy_discard_preserves_versions_locks_and_live_children() {
        for protected in ["version", "lock", "internal-lock", "child", "unknown"] {
            let (_temp, disk, mut info, original) = fixture().await;
            let transaction = Uuid::new_v4();
            let root = legacy_fixture(&disk, &original, transaction).await;
            let rollback = root.join(transaction.to_string());
            match protected {
                "version" => {
                    info.version_id = Some(Uuid::new_v4());
                }
                "lock" => {
                    info.metadata.insert("X-Amz-Object-Lock-Legal-Hold".into(), "ON".into());
                }
                "internal-lock" => {
                    rustfs_utils::http::metadata_compat::insert_str(
                        &mut info.metadata,
                        rustfs_utils::http::metadata_compat::SUFFIX_OBJECTLOCK_RETENTION_TIMESTAMP,
                        "old-lock-state".to_owned(),
                    );
                }
                "child" => {
                    fs::create_dir(rollback.join("live-child")).await.unwrap();
                }
                _ => {
                    fs::write(rollback.join("unknown"), b"preserve").await.unwrap();
                }
            }
            fs::write(rollback.join(STORAGE_FORMAT_FILE_BACKUP), test_meta(info))
                .await
                .unwrap();
            match disk.inspect_delete_transaction("recovery", "object", transaction).await {
                Ok(state) => {
                    assert!(!state.explicit_delete_safe, "protected shape {protected}");
                    assert!(
                        disk.settle_delete_transaction(
                            "recovery",
                            "object",
                            transaction,
                            state.fingerprint,
                            DeleteRecoveryAction::DiscardLegacy
                        )
                        .await
                        .is_err()
                    );
                }
                Err(error) => assert!(matches!(error, DiskError::FileCorrupt | DiskError::InvalidPath)),
            }
            assert!(rollback.join(STORAGE_FORMAT_FILE_BACKUP).exists());
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn delete_recovery_explicit_legacy_discard_rejects_selected_symlink() {
        let (temp, disk, _info, original) = fixture().await;
        let transaction = Uuid::new_v4();
        let root = legacy_fixture(&disk, &original, transaction).await;
        std::os::unix::fs::symlink(temp.path(), root.join(transaction.to_string()).join("linked")).unwrap();
        assert_eq!(
            disk.inspect_delete_transaction("recovery", "object", transaction)
                .await
                .unwrap_err(),
            DiskError::InvalidPath
        );
        assert!(root.join(transaction.to_string()).join(STORAGE_FORMAT_FILE_BACKUP).exists());
    }

    #[tokio::test]
    async fn delete_recovery_commit_retains_proof_until_explicit_finalization() {
        let (_temp, disk, _info, _original) = fixture().await;
        let transaction = Uuid::new_v4();
        let applied = apply(&disk, transaction).await;
        let committed = disk
            .settle_delete_transaction(
                "recovery",
                "object",
                transaction,
                applied.fingerprint,
                DeleteRecoveryAction::PublishCommit,
            )
            .await
            .expect("durable set decision");
        let finished = disk
            .settle_delete_transaction(
                "recovery",
                "object",
                transaction,
                committed.fingerprint,
                DeleteRecoveryAction::FinishCommit,
            )
            .await
            .expect("physical cleanup");
        assert_eq!(finished.state, DeleteRecoveryState::CommitFinished);
        assert_eq!(
            disk.finish_internal_delete_residue("recovery", "object", None).await,
            0,
            "legacy retry must not GC new decision proof"
        );
        let receipt = disk
            .io_get_object_path("recovery", &format!("object/{transaction}/{DELETE_QUORUM_COMMITTED_FILE}"))
            .expect("receipt path");
        assert!(receipt.is_file());
        let settled = disk
            .settle_delete_transaction(
                "recovery",
                "object",
                transaction,
                finished.fingerprint,
                DeleteRecoveryAction::FinalizeCommit,
            )
            .await
            .expect("finalize after coordinator convergence proof");
        assert_eq!(settled.state, DeleteRecoveryState::Absent);
        assert!(!disk.io_get_object_path("recovery", "object").expect("object path").exists());
    }

    #[tokio::test]
    async fn delete_recovery_fingerprint_ignores_prefix_child_keys() {
        // `object/child` is an independent key that only shares this key's
        // directory as a prefix. Its delete removes `object/child/` under its
        // own exact-key lock, so it can vanish (or appear) between this key's
        // inspection and settlement.
        // A content-addressed child key may look like a UUID in a spelling
        // that this protocol never writes.
        let names = [
            "child".to_owned(),
            Uuid::new_v4().simple().to_string(),
            Uuid::new_v4().to_string(),
        ];
        for (child_appears, name) in [false, true]
            .into_iter()
            .flat_map(|appears| names.iter().map(move |name| (appears, name)))
        {
            let (_temp, disk, _info, _original) = fixture().await;
            let root = disk.io_get_object_path("recovery", "object").expect("object path");
            let child = root.join(name);
            if !child_appears {
                std::fs::create_dir_all(&child).expect("create child key prefix");
                std::fs::write(child.join(STORAGE_FORMAT_FILE), b"child").expect("write child key metadata");
            }
            let transaction = Uuid::new_v4();
            let applied = apply(&disk, transaction).await;
            let committed = disk
                .settle_delete_transaction(
                    "recovery",
                    "object",
                    transaction,
                    applied.fingerprint,
                    DeleteRecoveryAction::PublishCommit,
                )
                .await
                .expect("durable set decision");
            let finished = disk
                .settle_delete_transaction(
                    "recovery",
                    "object",
                    transaction,
                    committed.fingerprint,
                    DeleteRecoveryAction::FinishCommit,
                )
                .await
                .expect("physical cleanup");
            assert_eq!(finished.state, DeleteRecoveryState::CommitFinished);
            let observed = disk
                .inspect_delete_transaction("recovery", "object", transaction)
                .await
                .expect("GC inspection");
            if child_appears {
                std::fs::create_dir_all(&child).expect("create child key prefix");
                std::fs::write(child.join(STORAGE_FORMAT_FILE), b"child").expect("write child key metadata");
            } else {
                std::fs::remove_dir_all(&child).expect("concurrent child key delete");
            }
            let settled = disk
                .settle_delete_transaction(
                    "recovery",
                    "object",
                    transaction,
                    observed.fingerprint,
                    DeleteRecoveryAction::FinalizeCommit,
                )
                .await
                .expect("a child key change is not a change of this key's protocol evidence");
            assert_eq!(settled.state, DeleteRecoveryState::Absent);
            assert!(!root.join(transaction.to_string()).exists(), "transaction proof must be finalized");
            assert_eq!(root.exists(), child_appears, "only a live child key may keep the prefix directory");
            if child_appears {
                assert_eq!(std::fs::read(child.join(STORAGE_FORMAT_FILE)).expect("child key survives"), b"child");
            }
        }
    }

    #[tokio::test]
    async fn delete_recovery_settlement_ignores_non_canonical_data_dir_spelling() {
        // `object/<simple hex>` names a child key, even when it spells a data
        // dir referenced by this key's metadata.
        for legacy in [false, true] {
            let (_temp, disk, _info, _original) = fixture().await;
            let root = disk.io_get_object_path("recovery", "object").expect("object path");
            let data_dir = Uuid::new_v4();
            let metadata = test_meta(test_file_info("object", Uuid::nil(), Some(data_dir), None));
            let alias = root.join(data_dir.simple().to_string());
            let transaction = Uuid::new_v4();
            if legacy {
                legacy_fixture(&disk, &metadata, transaction).await;
                std::fs::create_dir(&alias).expect("create child key prefix");
                let state = disk
                    .inspect_delete_transaction("recovery", "object", transaction)
                    .await
                    .expect("inspect legacy residue");
                assert_eq!(state.state, DeleteRecoveryState::LegacyAmbiguous);
                assert!(state.explicit_delete_safe);
                let cleared = disk
                    .settle_delete_transaction(
                        "recovery",
                        "object",
                        transaction,
                        state.fingerprint,
                        DeleteRecoveryAction::DiscardLegacy,
                    )
                    .await
                    .expect("discard legacy residue");
                assert_eq!(cleared.state, DeleteRecoveryState::Absent);
            } else {
                std::fs::write(root.join(STORAGE_FORMAT_FILE), &metadata).expect("write data dir metadata");
                std::fs::create_dir(root.join(data_dir.to_string())).expect("create data dir");
                std::fs::write(root.join(data_dir.to_string()).join("part.1"), b"x").expect("write part");
                std::fs::create_dir(&alias).expect("create child key prefix");
                let applied = apply(&disk, transaction).await;
                let committed = disk
                    .settle_delete_transaction(
                        "recovery",
                        "object",
                        transaction,
                        applied.fingerprint,
                        DeleteRecoveryAction::PublishCommit,
                    )
                    .await
                    .expect("durable set decision");
                let finished = disk
                    .settle_delete_transaction(
                        "recovery",
                        "object",
                        transaction,
                        committed.fingerprint,
                        DeleteRecoveryAction::FinishCommit,
                    )
                    .await
                    .expect("physical cleanup");
                assert_eq!(finished.state, DeleteRecoveryState::CommitFinished);
                assert!(!root.join(data_dir.to_string()).exists(), "the canonical data dir is deleted");
            }
            assert!(alias.is_dir(), "legacy={legacy}: a non-canonical spelling is not this key's data dir");
        }
    }

    #[tokio::test]
    async fn delete_recovery_current_generation_cannot_authorize_staged_data() {
        let (_temp, disk, _info, _original) = fixture().await;
        let root = disk.io_get_object_path("recovery", "object").expect("object path");
        let transaction = Uuid::new_v4();
        apply(&disk, transaction).await;

        let data_dir = Uuid::new_v4();
        let current = test_meta(test_file_info("object", Uuid::new_v4(), Some(data_dir), None));
        fs::write(root.join(STORAGE_FORMAT_FILE), &current)
            .await
            .expect("new live version");
        let staged = root.join(transaction.to_string()).join(data_dir.to_string());
        fs::create_dir(&staged).await.expect("unexpected staged directory");
        fs::write(staged.join("part.1"), b"staged shard")
            .await
            .expect("unexpected staged shard");
        assert!(matches!(
            disk.inspect_delete_transaction("recovery", "object", transaction).await,
            Err(DiskError::FileCorrupt)
        ));
        assert_eq!(fs::read(root.join(STORAGE_FORMAT_FILE)).await.expect("live generation"), current);
        assert_eq!(fs::read(staged.join("part.1")).await.expect("staged evidence"), b"staged shard");
    }

    #[tokio::test]
    async fn delete_recovery_fingerprint_still_rejects_own_evidence_changes() {
        #[derive(Clone, Copy, Debug)]
        enum Change {
            RootFile,
            DataDirPart,
            DataDir,
        }
        for change in [Change::RootFile, Change::DataDirPart, Change::DataDir] {
            for finalize in [false, true] {
                let (_temp, disk, _info, _original) = fixture().await;
                let root = disk.io_get_object_path("recovery", "object").expect("object path");
                // An unreferenced data dir that exists before inspection.
                let data_dir = root.join(Uuid::new_v4().to_string());
                std::fs::create_dir(&data_dir).expect("create data dir");
                let transaction = Uuid::new_v4();
                let mut observed = apply(&disk, transaction).await;
                if finalize {
                    let committed = disk
                        .settle_delete_transaction(
                            "recovery",
                            "object",
                            transaction,
                            observed.fingerprint,
                            DeleteRecoveryAction::PublishCommit,
                        )
                        .await
                        .expect("durable set decision");
                    let finished = disk
                        .settle_delete_transaction(
                            "recovery",
                            "object",
                            transaction,
                            committed.fingerprint,
                            DeleteRecoveryAction::FinishCommit,
                        )
                        .await
                        .expect("physical cleanup");
                    assert_eq!(finished.state, DeleteRecoveryState::CommitFinished);
                    observed = disk
                        .inspect_delete_transaction("recovery", "object", transaction)
                        .await
                        .expect("GC inspection");
                }
                match change {
                    Change::RootFile => std::fs::write(root.join("part.1"), b"x").expect("write root file"),
                    Change::DataDirPart => std::fs::write(data_dir.join("part.1"), b"x").expect("write data dir part"),
                    Change::DataDir => std::fs::create_dir(root.join(Uuid::new_v4().to_string())).expect("create data dir"),
                }
                let action = if finalize {
                    DeleteRecoveryAction::FinalizeCommit
                } else {
                    DeleteRecoveryAction::PublishCommit
                };
                assert_eq!(
                    disk.settle_delete_transaction("recovery", "object", transaction, observed.fingerprint, action)
                        .await
                        .expect_err("a change of this key's own evidence must invalidate the snapshot"),
                    DiskError::OutdatedXLMeta,
                    "{change:?} before {}",
                    if finalize { "FinalizeCommit" } else { "PublishCommit" }
                );
            }
        }
    }

    #[tokio::test]
    async fn delete_recovery_fast_cleanup_defers_late_backup() {
        let (_temp, disk, _, _) = fixture().await;
        let root = disk.io_get_object_path("recovery", "object").expect("object path");
        let transaction = Uuid::new_v4();
        let dir = Uuid::new_v4();
        let data = root.join(dir.to_string());
        fs::create_dir(&data).await.expect("external payload directory");
        fs::write(data.join("part.1"), b"x").await.expect("shard");
        let raw = test_meta(test_file_info("object", Uuid::nil(), Some(dir), None));
        fs::write(root.join(STORAGE_FORMAT_FILE), &raw).await.expect("original");
        let options = DeleteOptions {
            old_data_dir: Some(transaction),
            recoverable_delete: true,
            ..Default::default()
        };
        disk.try_fused_recoverable_delete_version("recovery", "object", &request(), &options, transaction, None)
            .await
            .expect("prepare")
            .expect("fused preparation");
        let (journal, sole, satisfied) = disk
            .try_publish_prepared_delete_local("recovery", "object", transaction, None)
            .await
            .expect("publish")
            .expect("prepared");
        assert!(sole && satisfied);
        fs::write(data.join(STORAGE_FORMAT_FILE_BACKUP), &raw)
            .await
            .expect("late backup");
        let before = disk
            .inspect_delete_transaction("recovery", "object", transaction)
            .await
            .expect("before cleanup");
        assert!(
            !disk
                .try_finish_and_finalize_prepared_delete_local("recovery", "object", transaction, &journal, None)
                .await
                .expect("defer")
        );
        let after = disk
            .inspect_delete_transaction("recovery", "object", transaction)
            .await
            .expect("retained decision");
        assert_eq!(after.state, DeleteRecoveryState::QuorumCommitted);
        assert_eq!(after.fingerprint, before.fingerprint);
        assert_eq!(fs::read(data.join(STORAGE_FORMAT_FILE_BACKUP)).await.expect("backup"), raw);
        assert_eq!(fs::read(data.join("part.1")).await.expect("shard"), b"x");
    }

    #[tokio::test]
    async fn delete_recovery_committed_backup_requires_set_verification() {
        for cached in [true, false] {
            let (_temp, disk, _, _) = fixture().await;
            let root = disk.io_get_object_path("recovery", "object").expect("object path");
            let transaction = Uuid::new_v4();
            let data_dir = Uuid::new_v4();
            let path = format!("object/{data_dir}");
            let data = root.join(data_dir.to_string());
            fs::create_dir(&data).await.expect("external payload directory");
            fs::write(data.join("part.1"), b"x").await.expect("shard");
            let mut info = test_file_info("object", Uuid::nil(), Some(data_dir), None);
            fs::write(root.join(STORAGE_FORMAT_FILE), test_meta(info.clone()))
                .await
                .expect("live generation");
            info.mod_time = info.mod_time.map(|time| time - time::Duration::seconds(1));
            let backup = test_meta(info);
            fs::write(data.join(STORAGE_FORMAT_FILE_BACKUP), &backup)
                .await
                .expect("older backup");
            let lease = if cached {
                None
            } else {
                Some(disk.acquire_snapshot_lease("recovery", &path).await.expect("active reader"))
            };
            let options = DeleteOptions {
                old_data_dir: Some(transaction),
                recoverable_delete: true,
                ..Default::default()
            };
            disk.try_fused_recoverable_delete_version("recovery", "object", &request(), &options, transaction, None)
                .await
                .expect("prepare")
                .expect("fused preparation");
            if !cached {
                take_prepared_delete_receipt(&root.join(transaction.to_string())).expect("evict prepared receipt");
            }
            let (journal, sole, satisfied) = disk
                .try_publish_prepared_delete_local("recovery", "object", transaction, None)
                .await
                .expect("publish decision")
                .expect("prepared transaction");
            assert!(satisfied);
            assert!(!sole, "fast finalization would retire the only proof covering the backup");
            assert_ne!(journal.original_digest, Some(digest(&backup)));
            let marker = data.join(format!("{RECOVERY_DELETE_DATA_DIR_MARKER_PREFIX}{transaction}"));
            let committed = disk
                .inspect_delete_transaction("recovery", "object", transaction)
                .await
                .expect("decision");
            let finish = disk
                .settle_delete_transaction(
                    "recovery",
                    "object",
                    transaction,
                    committed.fingerprint,
                    DeleteRecoveryAction::FinishCommit,
                )
                .await;
            if let Some(lease) = lease {
                assert_eq!(finish.expect_err("reader defers cleanup"), DiskError::DiskOngoingReq);
                assert!(marker.is_file());
                disk.release_snapshot_lease("recovery", &path, lease)
                    .await
                    .expect("replay deferred cleanup");
                let observed = disk
                    .inspect_delete_transaction("recovery", "object", transaction)
                    .await
                    .expect("refresh");
                let finished = disk
                    .settle_delete_transaction(
                        "recovery",
                        "object",
                        transaction,
                        observed.fingerprint,
                        DeleteRecoveryAction::FinishCommit,
                    )
                    .await
                    .expect("finish after release");
                assert_eq!(finished.state, DeleteRecoveryState::CommitFinished);
            } else {
                assert_eq!(finish.expect("finish committed delete").state, DeleteRecoveryState::CommitFinished);
            }
            assert!(!marker.exists());
            assert_eq!(
                fs::read(data.join(STORAGE_FORMAT_FILE_BACKUP))
                    .await
                    .expect("preserved proof"),
                backup
            );
            assert_eq!(fs::read(data.join("part.1")).await.expect("preserved shard"), b"x");
            let candidate = disk
                .inspect_delete_transaction("recovery", "object", data_dir)
                .await
                .expect("reinspect backup");
            assert_eq!(candidate.state, DeleteRecoveryState::LegacyAmbiguous);
            assert!(candidate.explicit_delete_safe, "the set may now verify this candidate");
        }
    }

    #[test]
    fn delete_recovery_backup_skips_payload_paths_but_still_checks_entries() {
        let transaction = Uuid::new_v4();
        let mut cleanup = RetiredDataCleanup::new(transaction);
        cleanup
            .inspect(STORAGE_FORMAT_FILE_BACKUP, true, false, true, false, || ())
            .expect("backup");
        for part in 1..=103 {
            cleanup
                .inspect(&format!("part.{part}"), true, false, true, false, || {
                    panic!("retained shard needs no unlink path")
                })
                .expect("shard");
        }
        assert!(cleanup.inspect("unexpected", true, false, true, false, || ()).is_err());
        for other in [Uuid::new_v4().to_string(), transaction.simple().to_string()] {
            let marker = format!("{RECOVERY_DELETE_DATA_DIR_MARKER_PREFIX}{other}");
            assert!(cleanup.inspect(&marker, true, false, true, false, || ()).is_err());
        }
    }

    #[tokio::test]
    async fn delete_recovery_committed_backup_rejects_unproven_marker() {
        let (_temp, disk, _, _) = fixture().await;
        let root = disk.io_get_object_path("recovery", "object").expect("object path");
        fs::remove_file(root.join(STORAGE_FORMAT_FILE))
            .await
            .expect("no live generation");
        let data_dir = Uuid::new_v4();
        let data = root.join(data_dir.to_string());
        fs::create_dir(&data).await.expect("payload directory");
        fs::write(data.join("part.1"), b"x").await.expect("shard");
        let backup = test_meta(test_file_info("object", Uuid::nil(), Some(data_dir), None));
        fs::write(data.join(STORAGE_FORMAT_FILE_BACKUP), &backup)
            .await
            .expect("backup");
        let transaction = Uuid::new_v4();
        let options = DeleteOptions {
            recursive: true,
            old_data_dir: Some(transaction),
            ..Default::default()
        };
        for prefix in [
            DELETE_DATA_DIR_MARKER_PREFIX,
            RESERVED_DELETE_DATA_DIR_MARKER_PREFIX,
            RECOVERY_DELETE_DATA_DIR_MARKER_PREFIX,
        ] {
            let marker = data.join(format!("{prefix}{transaction}"));
            fs::write(&marker, []).await.expect("unproven marker");
            let err = disk
                .delete_unleased("recovery", &format!("object/{data_dir}"), &options)
                .await
                .expect_err("no committed receipt");
            assert_eq!(err, DiskError::FileCorrupt);
            assert_eq!(fs::read(data.join(STORAGE_FORMAT_FILE_BACKUP)).await.expect("proof"), backup);
            assert_eq!(fs::read(data.join("part.1")).await.expect("shard"), b"x");
            fs::remove_file(marker).await.expect("marker must survive failed preflight");
        }
    }

    #[tokio::test]
    async fn delete_recovery_reclaims_legacy_reservation_after_commit_and_snapshot_release() {
        for batch in [false, true] {
            for snapshot in [false, true] {
                let (temp, disk, _, _) = fixture().await;
                let data_dir = Uuid::new_v4();
                let transaction = Uuid::new_v4();
                let root = disk.io_get_object_path("recovery", "object").expect("object path");
                let data = root.join(data_dir.to_string());
                fs::create_dir(&data).await.expect("external data directory");
                fs::write(data.join("part.1"), b"x").await.expect("external payload");
                let reservation = data.join(format!("{RESERVED_DELETE_DATA_DIR_MARKER_PREFIX}{}", Uuid::new_v4()));
                fs::write(&reservation, []).await.expect("interrupted legacy reservation");
                fs::write(
                    root.join(STORAGE_FORMAT_FILE),
                    test_meta(test_file_info("object", Uuid::nil(), Some(data_dir), None)),
                )
                .await
                .expect("live metadata still owns reserved data");
                let path = format!("object/{data_dir}");
                let lease = if snapshot {
                    Some(disk.acquire_snapshot_lease("recovery", &path).await.expect("active reader"))
                } else {
                    None
                };
                let options = DeleteOptions {
                    old_data_dir: Some(transaction),
                    ..Default::default()
                };
                if batch {
                    let errors = disk
                        .delete_versions_recoverable(
                            "recovery",
                            vec![FileInfoVersions {
                                name: "object".into(),
                                volume: "recovery".into(),
                                versions: vec![request()],
                                ..Default::default()
                            }],
                            options,
                        )
                        .await;
                    assert_eq!(errors, vec![None]);
                } else {
                    disk.delete_version_recoverable("recovery", "object", request(), false, options)
                        .await
                        .expect("apply single delete");
                }
                let applied = disk
                    .inspect_delete_transaction("recovery", "object", transaction)
                    .await
                    .expect("applied");
                let committed = disk
                    .settle_delete_transaction(
                        "recovery",
                        "object",
                        transaction,
                        applied.fingerprint,
                        DeleteRecoveryAction::PublishCommit,
                    )
                    .await
                    .expect("publish certified decision");
                let finish = disk
                    .settle_delete_transaction(
                        "recovery",
                        "object",
                        transaction,
                        committed.fingerprint,
                        DeleteRecoveryAction::FinishCommit,
                    )
                    .await;
                if let Some(lease) = lease {
                    assert_eq!(finish.expect_err("snapshot retains payload"), DiskError::DiskOngoingReq);
                    assert_eq!(fs::read(data.join("part.1")).await.expect("snapshot payload"), b"x");
                    assert!(reservation.is_file());
                    disk.release_snapshot_lease("recovery", &path, lease)
                        .await
                        .expect("release replays safe cleanup");
                } else {
                    assert_eq!(
                        finish.expect("old reservation must not block commit").state,
                        DeleteRecoveryState::CommitFinished
                    );
                }
                assert!(!data.exists(), "batch={batch}, snapshot={snapshot}");
                drop(disk);
                let endpoint = Endpoint::try_from(temp.path().to_str().expect("UTF-8 disk path")).expect("endpoint");
                let disk = LocalDisk::new(&endpoint, false).await.expect("reopen after cleanup");
                let root = disk.io_get_object_path("recovery", "object").expect("reopened object path");
                let observed = disk
                    .inspect_delete_transaction("recovery", "object", transaction)
                    .await
                    .expect("replay inspection");
                let finished = disk
                    .settle_delete_transaction(
                        "recovery",
                        "object",
                        transaction,
                        observed.fingerprint,
                        DeleteRecoveryAction::FinishCommit,
                    )
                    .await
                    .expect("idempotent finish after restart");
                disk.settle_delete_transaction(
                    "recovery",
                    "object",
                    transaction,
                    finished.fingerprint,
                    DeleteRecoveryAction::FinalizeCommit,
                )
                .await
                .expect("finalize converged transaction");
                assert!(!root.exists(), "committed deletion leaves no physical residue");
            }
        }
    }

    #[tokio::test]
    async fn delete_recovery_legacy_reservation_never_authorizes_unrelated_data() {
        for shape in [
            "no-proof",
            "foreign-commit",
            "nil",
            "invalid",
            "directory",
            "child",
            "metadata",
        ] {
            let (_temp, disk, _, _) = fixture().await;
            let transaction = Uuid::new_v4();
            let data_dir = Uuid::new_v4();
            let path = format!("object/{data_dir}");
            let data = disk.io_get_object_path("recovery", &path).expect("data path");
            fs::create_dir(&data).await.expect("data directory");
            fs::write(data.join("part.1"), b"preserve").await.expect("payload");
            let old = format!("{RESERVED_DELETE_DATA_DIR_MARKER_PREFIX}{}", Uuid::new_v4());
            fs::write(data.join(&old), []).await.expect("old reservation");
            if shape != "no-proof" {
                fs::write(data.join(format!("{RECOVERY_DELETE_DATA_DIR_MARKER_PREFIX}{transaction}")), [])
                    .await
                    .expect("current proof");
            }
            match shape {
                "foreign-commit" => fs::write(data.join(format!("{DELETE_DATA_DIR_MARKER_PREFIX}{}", Uuid::new_v4())), [])
                    .await
                    .expect("foreign proof"),
                "nil" => fs::write(data.join(format!("{RESERVED_DELETE_DATA_DIR_MARKER_PREFIX}{}", Uuid::nil())), [])
                    .await
                    .expect("nil reservation"),
                "invalid" => fs::write(data.join(format!("{RESERVED_DELETE_DATA_DIR_MARKER_PREFIX}invalid")), [])
                    .await
                    .expect("malformed reservation"),
                "directory" => {
                    fs::remove_file(data.join(&old)).await.expect("replace marker");
                    fs::create_dir(data.join(&old)).await.expect("marker is not a regular file");
                }
                "child" => {
                    fs::create_dir(data.join("child")).await.expect("UUID-prefix descendant");
                    fs::write(data.join("child").join(STORAGE_FORMAT_FILE), b"descendant metadata")
                        .await
                        .expect("descendant object");
                }
                "metadata" => fs::write(data.join(STORAGE_FORMAT_FILE), b"child metadata")
                    .await
                    .expect("UUID-prefix object"),
                _ => {}
            }
            let error = disk
                .delete_unleased(
                    "recovery",
                    &path,
                    &DeleteOptions {
                        recursive: true,
                        old_data_dir: Some(transaction),
                        ..Default::default()
                    },
                )
                .await
                .expect_err("unproven or non-regular entries must prevent all cleanup");
            assert_eq!(error, DiskError::FileCorrupt, "shape={shape}");
            assert_eq!(
                fs::read(data.join("part.1")).await.expect("payload survives"),
                b"preserve",
                "shape={shape}"
            );
            assert!(data.join(old).exists(), "reservation survives failed preflight");
            if shape != "no-proof" {
                assert!(
                    data.join(format!("{RECOVERY_DELETE_DATA_DIR_MARKER_PREFIX}{transaction}"))
                        .is_file(),
                    "current proof survives failed preflight: {shape}"
                );
            }
            match shape {
                "child" => assert_eq!(
                    fs::read(data.join("child").join(STORAGE_FORMAT_FILE))
                        .await
                        .expect("descendant survives"),
                    b"descendant metadata"
                ),
                "metadata" => assert_eq!(
                    fs::read(data.join(STORAGE_FORMAT_FILE))
                        .await
                        .expect("prefix object survives"),
                    b"child metadata"
                ),
                _ => {}
            }
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn delete_recovery_legacy_reservation_rejects_symlink() {
        let (temp, disk, _, _) = fixture().await;
        let transaction = Uuid::new_v4();
        let path = format!("object/{}", Uuid::new_v4());
        let data = disk.io_get_object_path("recovery", &path).expect("data path");
        fs::create_dir(&data).await.expect("data directory");
        let external = temp.path().join("external");
        fs::write(&external, b"external").await.expect("external payload");
        fs::write(data.join("part.1"), b"preserve").await.expect("payload");
        fs::write(data.join(format!("{RECOVERY_DELETE_DATA_DIR_MARKER_PREFIX}{transaction}")), [])
            .await
            .expect("current proof");
        std::os::unix::fs::symlink(
            &external,
            data.join(format!("{RESERVED_DELETE_DATA_DIR_MARKER_PREFIX}{}", Uuid::new_v4())),
        )
        .expect("symlink reservation");
        assert_eq!(
            disk.delete_unleased(
                "recovery",
                &path,
                &DeleteOptions {
                    recursive: true,
                    old_data_dir: Some(transaction),
                    ..Default::default()
                }
            )
            .await
            .expect_err("non-regular reservation must fail closed"),
            DiskError::FileCorrupt
        );
        assert_eq!(fs::read(data.join("part.1")).await.expect("payload survives"), b"preserve");
        assert_eq!(fs::read(external).await.expect("symlink target survives"), b"external");
    }

    #[tokio::test]
    async fn delete_recovery_fingerprint_rejects_new_generation() {
        let (_temp, disk, mut info, _original) = fixture().await;
        let transaction = Uuid::new_v4();
        let applied = apply(&disk, transaction).await;
        info.mod_time = Some(OffsetDateTime::now_utc());
        info.data = Some(Bytes::from_static(b"new generation"));
        let newer = test_meta(info);
        fs::write(disk.io_get_object_path("recovery", "object/xl.meta").expect("metadata path"), &newer)
            .await
            .expect("concurrent new generation");
        assert!(matches!(
            disk.settle_delete_transaction(
                "recovery",
                "object",
                transaction,
                applied.fingerprint,
                DeleteRecoveryAction::PublishCommit
            )
            .await,
            Err(DiskError::OutdatedXLMeta)
        ));
        assert_eq!(
            disk.read_all("recovery", "object/xl.meta")
                .await
                .expect("new generation remains")
                .as_ref(),
            newer
        );
    }

    #[tokio::test]
    async fn delete_recovery_untouched_peer_adopts_only_matching_generation() {
        let (_temp, source, info, original) = fixture().await;
        let (_peer_temp, peer, _peer_info, _) = fixture().await;
        fs::write(peer.io_get_object_path("recovery", "object/xl.meta").expect("peer metadata"), &original)
            .await
            .expect("same original generation");
        let transaction = Uuid::new_v4();
        let applied = apply(&source, transaction).await;
        let committed = source
            .settle_delete_transaction(
                "recovery",
                "object",
                transaction,
                applied.fingerprint,
                DeleteRecoveryAction::PublishCommit,
            )
            .await
            .expect("source durable decision");
        let authority = committed.journal.expect("source intent");
        let untouched = peer
            .inspect_delete_transaction("recovery", "object", transaction)
            .await
            .expect("untouched peer");
        let adopted = peer
            .settle_delete_transaction(
                "recovery",
                "object",
                transaction,
                untouched.fingerprint,
                DeleteRecoveryAction::AdoptCommit {
                    authority: Box::new(authority.clone()),
                },
            )
            .await
            .expect("generation-bound adoption");
        assert_eq!(adopted.state, DeleteRecoveryState::QuorumCommitted);
        let finished = peer
            .settle_delete_transaction("recovery", "object", transaction, adopted.fingerprint, DeleteRecoveryAction::FinishCommit)
            .await
            .expect("converge untouched peer");
        assert_eq!(finished.state, DeleteRecoveryState::CommitFinished);
        assert!(finished.current_digest.is_none());
        let (_foreign_temp, foreign, _, _) = fixture().await;
        let mut replacement = info;
        replacement.mod_time = Some(OffsetDateTime::now_utc());
        let newer = test_meta(replacement);
        fs::write(
            foreign
                .io_get_object_path("recovery", "object/xl.meta")
                .expect("foreign metadata"),
            &newer,
        )
        .await
        .expect("foreign generation");
        let observed = foreign
            .inspect_delete_transaction("recovery", "object", transaction)
            .await
            .expect("inspect foreign generation");
        assert!(matches!(
            foreign
                .settle_delete_transaction(
                    "recovery",
                    "object",
                    transaction,
                    observed.fingerprint,
                    DeleteRecoveryAction::AdoptCommit {
                        authority: Box::new(authority)
                    }
                )
                .await,
            Err(DiskError::OutdatedXLMeta)
        ));
        assert_eq!(
            foreign
                .read_all("recovery", "object/xl.meta")
                .await
                .expect("protected foreign generation")
                .as_ref(),
            newer
        );
    }

    #[tokio::test]
    async fn delete_recovery_adoption_preserves_unrelated_new_version() {
        let (_source_temp, source, original_info, original) = fixture().await;
        let (_peer_temp, peer, _, _) = fixture().await;
        let transaction = Uuid::new_v4();
        let applied = apply(&source, transaction).await;
        let committed = source
            .settle_delete_transaction(
                "recovery",
                "object",
                transaction,
                applied.fingerprint,
                DeleteRecoveryAction::PublishCommit,
            )
            .await
            .unwrap();
        let mut unrelated = original_info;
        unrelated.version_id = Some(Uuid::new_v4());
        unrelated.mod_time = unrelated.mod_time.map(|time| time + time::Duration::seconds(1));
        let mut peer_meta = FileMeta::load(&original).unwrap();
        peer_meta.add_version(unrelated.clone()).unwrap();
        fs::write(
            peer.io_get_object_path("recovery", "object/xl.meta").unwrap(),
            peer_meta.marshal_msg().unwrap(),
        )
        .await
        .unwrap();
        let observed = peer
            .inspect_delete_transaction("recovery", "object", transaction)
            .await
            .unwrap();
        let adopted = peer
            .settle_delete_transaction(
                "recovery",
                "object",
                transaction,
                observed.fingerprint,
                DeleteRecoveryAction::AdoptCommit {
                    authority: Box::new(committed.journal.unwrap()),
                },
            )
            .await
            .unwrap();
        peer.settle_delete_transaction(
            "recovery",
            "object",
            transaction,
            adopted.fingerprint,
            DeleteRecoveryAction::FinishCommit,
        )
        .await
        .unwrap();
        let remaining = FileMeta::load(&peer.read_all("recovery", "object/xl.meta").await.unwrap()).unwrap();
        assert_eq!(remaining.versions.len(), 1);
        assert_eq!(remaining.versions[0].header.version_id, unrelated.version_id);
    }

    #[tokio::test]
    async fn delete_recovery_absent_replay_witness_cannot_acquire_future_predecessors() {
        let (_source_temp, source, _, _) = fixture().await;
        let (_peer_temp, peer, _, _) = fixture().await;
        let transaction = Uuid::new_v4();
        let source_state = apply(&source, transaction).await;
        let committed = source
            .settle_delete_transaction(
                "recovery",
                "object",
                transaction,
                source_state.fingerprint,
                DeleteRecoveryAction::PublishCommit,
            )
            .await
            .unwrap();
        let authority = committed.journal.unwrap();
        assert!(authority.predecessors.is_empty());
        let future = Uuid::new_v4();
        apply(&peer, future).await;
        let absent = peer
            .inspect_delete_transaction("recovery", "object", transaction)
            .await
            .unwrap();
        assert_eq!(absent.state, DeleteRecoveryState::Absent);
        assert!(absent.current_digest.is_none());
        let adopted = peer
            .settle_delete_transaction(
                "recovery",
                "object",
                transaction,
                absent.fingerprint,
                DeleteRecoveryAction::AdoptCommit {
                    authority: Box::new(authority.clone()),
                },
            )
            .await
            .unwrap();
        let witness = adopted.journal.unwrap();
        assert_eq!(witness.predecessors, authority.predecessors);
        assert!(!witness.predecessors.contains(&future));
        assert_eq!(witness.original_versions, authority.original_versions);
        assert_eq!(witness.deleted_versions, authority.deleted_versions);
        assert_eq!(witness.bucket_incarnation, authority.bucket_incarnation);
        assert!(witness.original_digest.is_none() && witness.target_digest.is_none() && witness.data_dirs.is_empty());
    }

    #[tokio::test]
    async fn delete_recovery_activation_preserves_occupied_transaction_directory() {
        let (_source_temp, source, _, _) = fixture().await;
        let transaction = Uuid::new_v4();
        let applied = apply(&source, transaction).await;
        let mut witness = source
            .settle_delete_transaction(
                "recovery",
                "object",
                transaction,
                applied.fingerprint,
                DeleteRecoveryAction::PublishCommit,
            )
            .await
            .unwrap()
            .journal
            .unwrap();
        witness.original_digest = None;
        witness.target_digest = None;
        witness.data_dirs.clear();
        for nested in [false, true] {
            let (_peer_temp, peer, _, _) = fixture().await;
            let root = peer.io_get_object_path("recovery", "object").unwrap();
            fs::remove_file(root.join(STORAGE_FORMAT_FILE)).await.unwrap();
            let retained = root.join(transaction.to_string());
            fs::create_dir(&retained).await.unwrap();
            if nested {
                fs::create_dir(retained.join("prefix-child")).await.unwrap();
            } else {
                fs::write(retained.join("unknown-file"), b"retained").await.unwrap();
            }
            assert!(matches!(
                peer.activate_delete_preparation(&witness, None, None, None).await,
                Err(DiskError::OutdatedXLMeta)
            ));
            assert!(!retained.join(PREPARED).exists());
            if nested {
                assert!(retained.join("prefix-child").is_dir());
            } else {
                assert_eq!(fs::read(retained.join("unknown-file")).await.unwrap(), b"retained");
            }
            assert!(!root.join(STORAGE_FORMAT_FILE).exists());
        }
    }

    #[tokio::test]
    async fn delete_recovery_raw_discovery_keeps_malformed_records_and_later_keys() {
        let (temp, disk, _, _) = fixture().await;
        let transaction = Uuid::new_v4();
        apply(&disk, transaction).await;
        let bad = temp
            .path()
            .join("recovery/object")
            .join(transaction.to_string())
            .join(PREPARED);
        fs::write(&bad, b"{invalid journal").await.expect("corrupt prepared record");
        let legacy = Uuid::new_v4();
        let later = temp.path().join("recovery/later").join(legacy.to_string());
        fs::create_dir_all(&later).await.expect("another hidden key");
        fs::write(later.join(STORAGE_FORMAT_FILE_BACKUP), b"legacy backup")
            .await
            .expect("later transaction");
        let mut cursor = None;
        let mut found = BTreeSet::new();
        loop {
            let page = disk
                .discover_delete_transactions("recovery", None, cursor, 1)
                .await
                .expect("bounded discovery continues");
            found.extend(page.transactions.into_iter().map(|id| (id.object, id.transaction)));
            cursor = page.next;
            if cursor.is_none() {
                break;
            }
        }
        assert!(found.contains(&("object".to_owned(), transaction)));
        assert!(found.contains(&("later".to_owned(), legacy)));
        assert_eq!(
            disk.inspect_delete_transaction("recovery", "object", transaction)
                .await
                .expect_err("inspection still rejects corruption"),
            DiskError::FileCorrupt
        );
        assert_eq!(fs::read(bad).await.expect("corrupt evidence retained"), b"{invalid journal");
        assert_eq!(
            fs::read(later.join(STORAGE_FORMAT_FILE_BACKUP))
                .await
                .expect("legacy evidence retained"),
            b"legacy backup"
        );
    }

    async fn prepare_discovery_key(
        disk: &LocalDisk,
        object: &str,
        transaction: Uuid,
        metadata: &[u8],
    ) -> DeleteRecoveryInspection {
        let root = disk.io_get_object_path("recovery", object).expect("discovery fixture path");
        fs::create_dir_all(&root).await.expect("discovery fixture directory");
        fs::write(root.join(STORAGE_FORMAT_FILE), metadata)
            .await
            .expect("discovery fixture metadata");
        let mut request = request();
        request.name = object.to_owned();
        disk.delete_version_recoverable(
            "recovery",
            object,
            request,
            false,
            DeleteOptions {
                old_data_dir: Some(transaction),
                ..Default::default()
            },
        )
        .await
        .expect("prepare discoverable transaction");
        disk.inspect_delete_transaction("recovery", object, transaction)
            .await
            .expect("healthy prepared transaction")
    }

    async fn discover_all_keys(disk: &LocalDisk, object: Option<&str>) -> BTreeSet<(String, Uuid)> {
        let mut cursor = None;
        let mut found = BTreeSet::new();
        for _ in 0..64 {
            let page = disk
                .discover_delete_transactions("recovery", object, cursor, 1)
                .await
                .expect("record corruption must not stop bounded discovery");
            found.extend(page.transactions.into_iter().map(|id| (id.object, id.transaction)));
            cursor = page.next;
            if cursor.is_none() {
                return found;
            }
        }
        panic!("discovery did not finish the small fixture within its page bound");
    }

    #[tokio::test]
    async fn delete_recovery_raw_discovery_isolates_corrupt_record_bindings() {
        for record_name in [PREPARED, DELETE_QUORUM_COMMITTED_FILE] {
            for damage in ["protocol", "volume", "transaction", "object", "unsafe_object", "invalid_json"] {
                let (temp, disk, _, original) = fixture().await;
                let transaction = Uuid::new_v4();
                let prepared = apply(&disk, transaction).await;
                let root = temp.path().join("recovery/object").join(transaction.to_string());
                if record_name == DELETE_QUORUM_COMMITTED_FILE {
                    disk.settle_delete_transaction(
                        "recovery",
                        "object",
                        transaction,
                        prepared.fingerprint,
                        DeleteRecoveryAction::PublishCommit,
                    )
                    .await
                    .expect("write receipt fixture");
                    fs::remove_file(root.join(PREPARED))
                        .await
                        .expect("discover the receipt without its prepared journal");
                }
                let later = Uuid::new_v4();
                let later_before = prepare_discovery_key(&disk, "later", later, &original).await;
                let path = root.join(record_name);
                let mut record: serde_json::Value =
                    serde_json::from_slice(&fs::read(&path).await.expect("original record")).expect("valid fixture record");
                let journal = if record_name == PREPARED {
                    &mut record
                } else {
                    record.get_mut("journal").expect("receipt journal")
                };
                match damage {
                    "protocol" => journal["protocol_version"] = serde_json::json!(DELETE_RECOVERY_PROTOCOL_VERSION + 1),
                    "volume" => journal["volume"] = serde_json::json!("another-bucket"),
                    "transaction" => journal["transaction"] = serde_json::json!(Uuid::new_v4()),
                    "object" => journal["object"] = serde_json::json!("another-key"),
                    "unsafe_object" => journal["object"] = serde_json::json!("../another-key"),
                    "invalid_json" => {}
                    _ => unreachable!("fixture damage is exhaustive"),
                }
                let bytes = if damage == "invalid_json" {
                    b"{invalid record".to_vec()
                } else {
                    serde_json::to_vec(&record).expect("encode damaged record")
                };
                fs::write(&path, &bytes).await.expect("write corrupt record");

                let found = discover_all_keys(&disk, None).await;
                assert_eq!(
                    found,
                    BTreeSet::from([("object".to_owned(), transaction), ("later".to_owned(), later)]),
                    "{record_name}: {damage}"
                );
                assert_eq!(
                    discover_all_keys(&disk, Some("object")).await,
                    BTreeSet::from([("object".to_owned(), transaction)])
                );
                assert_eq!(
                    disk.inspect_delete_transaction("recovery", "object", transaction)
                        .await
                        .expect_err("canonical inspection must reject corrupt record bindings"),
                    DiskError::FileCorrupt,
                    "{record_name}: {damage}"
                );
                assert_eq!(fs::read(path).await.expect("retained corrupt evidence"), bytes);
                assert_eq!(
                    disk.inspect_delete_transaction("recovery", "later", later)
                        .await
                        .expect("later transaction remains healthy")
                        .fingerprint,
                    later_before.fingerprint,
                    "discovery does not mutate a later healthy transaction"
                );
            }
        }
    }

    #[tokio::test]
    async fn delete_recovery_raw_discovery_keeps_corrupt_write_backups() {
        for corrupt_current in [false, true] {
            let (temp, disk, _, original) = fixture().await;
            let transaction = Uuid::new_v4();
            let root = temp.path().join("recovery/object");
            let backup = root.join(transaction.to_string()).join(STORAGE_FORMAT_FILE_BACKUP);
            fs::create_dir_all(backup.parent().expect("rollback directory"))
                .await
                .expect("rollback directory");
            fs::write(&backup, &original).await.expect("valid write backup");
            let damaged = if corrupt_current {
                root.join(STORAGE_FORMAT_FILE)
            } else {
                backup
            };
            fs::write(&damaged, b"corrupt metadata")
                .await
                .expect("record-local metadata corruption");
            let later = Uuid::new_v4();
            prepare_discovery_key(&disk, "later", later, &original).await;

            assert!(!live_write_backup(&root, transaction).expect("corrupt decoded metadata is not a proven live backup"));
            assert_eq!(
                discover_all_keys(&disk, None).await,
                BTreeSet::from([("object".to_owned(), transaction), ("later".to_owned(), later)])
            );
            assert_eq!(
                disk.inspect_delete_transaction("recovery", "object", transaction)
                    .await
                    .expect_err("inspection rejects corrupt backup metadata"),
                DiskError::FileCorrupt
            );
            assert_eq!(fs::read(damaged).await.expect("corrupt metadata remains untouched"), b"corrupt metadata");
        }
    }

    #[tokio::test]
    async fn delete_recovery_raw_discovery_preserves_bound_directory_keys_and_exact_scope() {
        let (_temp, disk, _, original) = fixture().await;
        let directory_transaction = Uuid::new_v4();
        prepare_discovery_key(&disk, "directory/", directory_transaction, &original).await;
        let literal_transaction = Uuid::new_v4();
        prepare_discovery_key(&disk, "literal__XLDIR__", literal_transaction, &original).await;

        assert_eq!(
            discover_all_keys(&disk, None).await,
            BTreeSet::from([
                ("directory/".to_owned(), directory_transaction),
                ("literal__XLDIR__".to_owned(), literal_transaction),
            ])
        );
        assert_eq!(
            discover_all_keys(&disk, Some("directory/")).await,
            BTreeSet::from([("directory/".to_owned(), directory_transaction)])
        );
        assert_eq!(
            discover_all_keys(&disk, Some("directory")).await,
            BTreeSet::from([("directory".to_owned(), directory_transaction)]),
            "a journal cannot redirect an exact object scope to a trailing-slash alias"
        );
        assert_eq!(
            disk.inspect_delete_transaction("recovery", "directory", directory_transaction)
                .await
                .expect_err("the alternate scope is not journal authority"),
            DiskError::FileCorrupt
        );
        assert_eq!(
            disk.inspect_delete_transaction("recovery", "directory/", directory_transaction)
                .await
                .expect("the bound trailing-slash object remains valid")
                .state,
            DeleteRecoveryState::NewPrepared
        );

        let literal_record = disk
            .io_get_object_path("recovery", "literal__XLDIR__")
            .expect("literal key path")
            .join(literal_transaction.to_string())
            .join(PREPARED);
        let mut record: DeleteRecoveryJournal =
            serde_json::from_slice(&fs::read(&literal_record).await.expect("literal journal")).expect("valid literal journal");
        record.object = "literal/".to_owned();
        let damaged = serde_json::to_vec(&record).expect("encode invalid literal binding");
        fs::write(&literal_record, &damaged)
            .await
            .expect("inject invalid literal binding");
        let found = discover_all_keys(&disk, None).await;
        assert!(found.contains(&("literal__XLDIR__".to_owned(), literal_transaction)));
        assert!(
            !found.contains(&("literal/".to_owned(), literal_transaction)),
            "physical suffixes are never decoded into authority"
        );
        assert_eq!(
            disk.inspect_delete_transaction("recovery", "literal__XLDIR__", literal_transaction)
                .await
                .expect_err("the physical fallback cannot certify an invalid logical binding"),
            DiskError::FileCorrupt
        );
        assert_eq!(fs::read(literal_record).await.expect("retained invalid literal binding"), damaged);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn delete_recovery_raw_discovery_keeps_structural_backup_errors_fatal() {
        let (temp, disk, _, original) = fixture().await;
        let transaction = Uuid::new_v4();
        let root = temp.path().join("recovery/object");
        let rollback = root.join(transaction.to_string());
        fs::create_dir_all(&rollback).await.expect("backup directory");
        fs::write(rollback.join(STORAGE_FORMAT_FILE_BACKUP), &original)
            .await
            .expect("valid backup metadata");
        let outside = tempfile::tempdir().expect("external target");
        let sentinel = outside.path().join("sentinel");
        fs::write(&sentinel, b"external bytes").await.expect("external sentinel");
        std::os::unix::fs::symlink(&sentinel, rollback.join(TARGET)).expect("structurally invalid delete target");

        assert!(
            live_write_backup(&root, transaction).is_err(),
            "only decoded record corruption is isolated"
        );
        assert!(
            disk.discover_delete_transactions("recovery", Some("object"), None, 128)
                .await
                .is_err(),
            "a structural error must terminate discovery"
        );
        assert_eq!(fs::read(sentinel).await.expect("unchanged external sentinel"), b"external bytes");
        assert_eq!(
            fs::read(rollback.join(STORAGE_FORMAT_FILE_BACKUP))
                .await
                .expect("unchanged backup"),
            original
        );
    }

    #[tokio::test]
    async fn delete_recovery_bounded_inspection_charges_root_and_uuid_children() {
        let (_temp, disk, _, _) = fixture().await;
        let transaction = Uuid::new_v4();
        apply(&disk, transaction).await;
        let full = disk
            .inspect_delete_transaction_bounded("recovery", "object", transaction, 65536)
            .await
            .expect("full bounded inspection");
        assert!(full.visited > 1, "both root and transaction directory entries are charged");
        let error = disk
            .inspect_delete_transaction_bounded("recovery", "object", transaction, full.visited - 1)
            .await
            .expect_err("nested entry exceeds allowance");
        assert_eq!(error, DiskError::DeleteRecoveryWorkLimit);
        let unchanged = disk
            .inspect_delete_transaction("recovery", "object", transaction)
            .await
            .expect("unchanged proof");
        assert_eq!(full.inspection.fingerprint, unchanged.fingerprint);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn delete_recovery_receipt_publication_uses_unnamed_file_for_first_receipt() {
        for existing in [false, true] {
            let (temp, disk, _, _) = fixture().await;
            let probe = tempfile::tempdir_in(temp.path()).expect("probe the disk filesystem");
            let probe_fd = open_dir_fd(probe.path()).expect("open probe");
            let supports_unnamed =
                try_publish_unnamed_delete_receipt(&probe_fd, b"first", true).expect("probe unnamed publication");
            eprintln!("unnamed receipt publication supported: {supports_unnamed}");
            if supports_unnamed {
                assert!(
                    !try_publish_unnamed_delete_receipt(&probe_fd, b"second", true).expect("no replacement on link"),
                    "an existing name belongs to the atomic replacement path"
                );
                assert_eq!(
                    std::fs::read(probe.path().join(DELETE_QUORUM_COMMITTED_FILE)).expect("probe bytes"),
                    b"first"
                );
            }
            drop(probe);

            let transaction = Uuid::new_v4();
            let prepared = apply(&disk, transaction).await;
            let receipt = disk
                .io_get_object_path("recovery", &format!("object/{transaction}/{DELETE_QUORUM_COMMITTED_FILE}"))
                .expect("receipt path");
            if existing {
                std::fs::write(&receipt, []).expect("legacy empty commit receipt");
            }
            let observed = disk
                .inspect_delete_transaction("recovery", "object", transaction)
                .await
                .expect("inspect stage 1");
            let staging = disk.io_root().join(RUSTFS_META_TMP_BUCKET);
            let parked_staging = temp.path().join(format!("parked-{transaction}"));
            if staging.exists() {
                std::fs::rename(&staging, parked_staging).expect("park the shared staging root");
            }
            let result = disk
                .settle_delete_transaction(
                    "recovery",
                    "object",
                    transaction,
                    observed.fingerprint,
                    DeleteRecoveryAction::PublishCommit,
                )
                .await
                .expect("publish wrapped receipt");
            assert_eq!(result.state, DeleteRecoveryState::QuorumCommitted);
            let published: CommitReceipt =
                serde_json::from_slice(&std::fs::read(&receipt).expect("read receipt")).expect("wrapped receipt");
            assert_eq!(&published.journal, prepared.journal.as_ref().expect("prepared journal"));
            assert!(!published.finished);
            assert_eq!(
                staging.exists(),
                existing || !supports_unnamed,
                "only the replacement or unsupported path needs staging"
            );
        }
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn delete_recovery_finalize_preserves_receipt_when_transaction_directory_is_replaced() {
        let _strict = durability_mode_override::set(DurabilityMode::Strict);
        let (_temp, disk, _, _) = fixture().await;
        let transaction = Uuid::new_v4();
        let prepared = apply(&disk, transaction).await;
        let committed = disk
            .settle_delete_transaction(
                "recovery",
                "object",
                transaction,
                prepared.fingerprint,
                DeleteRecoveryAction::PublishCommit,
            )
            .await
            .expect("publish receipt");
        let finished = disk
            .settle_delete_transaction(
                "recovery",
                "object",
                transaction,
                committed.fingerprint,
                DeleteRecoveryAction::FinishCommit,
            )
            .await
            .expect("finish transaction");
        assert_eq!(finished.state, DeleteRecoveryState::CommitFinished);
        let rollback = disk
            .io_get_object_path("recovery", "object")
            .expect("object path")
            .join(transaction.to_string());
        let moved = rollback.with_extension("moved");
        let original = rollback.clone();
        let detached = moved.clone();
        let _hook = os::prepared_publication_test_hooks::install_at(
            os::prepared_publication_test_hooks::Stage::Remove,
            &rollback.join(STORAGE_FORMAT_FILE_BACKUP),
            move || {
                std::fs::rename(&original, &detached).expect("move finished transaction");
                std::fs::create_dir(&original).expect("create replacement directory");
                std::fs::write(original.join(PREPARED), b"replacement proof").expect("replacement evidence");
                std::fs::write(original.join(DELETE_QUORUM_COMMITTED_FILE), b"replacement receipt").expect("replacement receipt");
            },
        );
        let error = disk
            .settle_delete_transaction(
                "recovery",
                "object",
                transaction,
                finished.fingerprint,
                DeleteRecoveryAction::FinalizeCommit,
            )
            .await
            .expect_err("cleanup must stop before removing a detached receipt");
        assert_eq!(error, DiskError::OutdatedXLMeta);
        assert_eq!(
            std::fs::read(rollback.join(PREPARED)).expect("replacement proof remains"),
            b"replacement proof"
        );
        assert_eq!(
            std::fs::read(rollback.join(DELETE_QUORUM_COMMITTED_FILE)).expect("replacement receipt remains"),
            b"replacement receipt"
        );
        let durable: CommitReceipt =
            serde_json::from_slice(&std::fs::read(moved.join(DELETE_QUORUM_COMMITTED_FILE)).expect("original receipt remains"))
                .expect("wrapped durable receipt");
        assert!(durable.finished);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn delete_recovery_receipt_publication_rejects_replaced_transaction_directory() {
        let (_temp, disk, _, _) = fixture().await;
        let transaction = Uuid::new_v4();
        let prepared = apply(&disk, transaction).await;
        let rollback = disk
            .io_get_object_path("recovery", "object")
            .expect("object root")
            .join(transaction.to_string());
        let moved = rollback.with_extension("moved");
        let receipt = rollback.join(DELETE_QUORUM_COMMITTED_FILE);
        let original = rollback.clone();
        set_owned_file_before_open(&receipt, move || {
            std::fs::rename(&original, &moved).expect("move original transaction directory");
            std::fs::create_dir(&original).expect("create replacement directory");
        });
        let result = disk
            .settle_delete_transaction(
                "recovery",
                "object",
                transaction,
                prepared.fingerprint,
                DeleteRecoveryAction::PublishCommit,
            )
            .await;
        assert_eq!(result.expect_err("a detached transaction must not vote"), DiskError::OutdatedXLMeta);
        assert!(!receipt.exists(), "publication must never write into the replacement directory");
    }

    #[tokio::test]
    async fn delete_recovery_receipt_publication_distinguishes_deferred_inspection_from_write_failure() {
        for write_fails in [false, true] {
            let (_temp, disk, _, _) = fixture().await;
            let transaction = Uuid::new_v4();
            apply(&disk, transaction).await;
            let full = disk
                .inspect_delete_transaction_bounded("recovery", "object", transaction, 65536)
                .await
                .expect("measure preparation work");
            let receipt = disk
                .io_get_object_path("recovery", &format!("object/{transaction}/{DELETE_QUORUM_COMMITTED_FILE}"))
                .expect("receipt path");
            if write_fails {
                let destination = receipt.clone();
                set_owned_file_before_open(&receipt, move || std::fs::create_dir(&destination).expect("reject receipt rename"));
            }
            let result = disk
                .settle_delete_transaction_bounded(
                    "recovery",
                    super::super::super::BoundedDeleteRecoverySettlement {
                        object: "object".to_owned(),
                        transaction,
                        expected_fingerprint: full.inspection.fingerprint,
                        action: DeleteRecoveryAction::PublishCommit,
                        max_entries: full.visited,
                    },
                    None,
                )
                .await;
            if write_fails {
                assert!(result.is_err(), "a failed receipt write never counts as publication");
                assert!(receipt.is_dir());
            } else {
                let result = result.expect("persisted receipt is acknowledged independently of post-write inspection");
                assert!(matches!(
                    result.outcome,
                    super::super::super::DeleteRecoverySettlementOutcome::ReceiptPublishedInspectionDeferred
                ));
                assert_eq!(result.visited, full.visited);
                let state = disk
                    .inspect_delete_transaction("recovery", "object", transaction)
                    .await
                    .expect("durable receipt");
                assert_eq!(state.state, DeleteRecoveryState::QuorumCommitted);
            }
        }
    }

    #[tokio::test]
    async fn delete_recovery_bounded_discovery_charges_uuid_named_children_once_and_keeps_evidence() {
        let (_temp, disk, _, _) = fixture().await;
        let path = disk.delete_discovery_path("recovery", Some("prefix")).expect("prefix path");
        std::fs::create_dir_all(&path).expect("physical prefix");
        // UUID-named child keys of the folder: each holds its own `xl.meta` and a
        // data directory, neither of which can be evidence for the folder's key.
        const CHILDREN: u32 = 2000;
        for _ in 0..CHILDREN {
            let child = path.join(Uuid::new_v4().to_string());
            std::fs::create_dir_all(child.join(Uuid::new_v4().to_string())).expect("child key data dir");
            std::fs::write(child.join(STORAGE_FORMAT_FILE), b"meta").expect("child key metadata");
        }
        // A UUID-named sub-prefix with children of its own.
        const SUB_PREFIX_CHILDREN: u32 = 640;
        let sub_prefix = path.join(Uuid::new_v4().to_string());
        for index in 0..SUB_PREFIX_CHILDREN {
            std::fs::create_dir_all(sub_prefix.join(format!("child-{index}"))).expect("sub-prefix child");
        }
        // Evidence of two interrupted transactions of the key itself: a journaled
        // rollback directory, and a data-directory marker whose rollback is gone.
        let journaled = Uuid::new_v4();
        std::fs::create_dir_all(path.join(journaled.to_string())).expect("rollback directory");
        std::fs::write(path.join(journaled.to_string()).join(PREPARED), b"{}").expect("journal");
        let marker_only = Uuid::new_v4();
        let data_dir = path.join(Uuid::new_v4().to_string());
        std::fs::create_dir_all(&data_dir).expect("residual data directory");
        std::fs::write(data_dir.join(format!("{RESERVED_DELETE_DATA_DIR_MARKER_PREFIX}{marker_only}")), [])
            .expect("reservation marker");

        // Keep the probe and its blocking worker on the same clock. This
        // tests the entry budget independently of the drive's time limit.
        crate::disk::os::use_current_runtime_for_fsync();
        tokio::time::pause();
        let page = disk
            .discover_delete_transactions_bounded(
                "recovery",
                "prefix",
                super::super::super::DELETE_RECOVERY_MAX_DISCOVERY_ENTRIES,
            )
            .await
            .expect("bounded probe");
        assert!(page.complete, "a folder of UUID-named keys is a complete inventory");
        // One entry per descent (children, sub-prefix, rollback and data
        // directory) and per evidence file; inert names at 1/64.
        let inert = 2 * CHILDREN + SUB_PREFIX_CHILDREN;
        assert_eq!(page.visited, CHILDREN + 3 + 2 + inert / PLAIN_CHILDREN_PER_BUDGET_ENTRY);
        let found = page.transactions.iter().map(|id| id.transaction).collect::<BTreeSet<_>>();
        assert!(found.contains(&journaled), "a journaled rollback directory is evidence");
        assert!(found.contains(&marker_only), "a marker-only residue is evidence");
        assert_eq!(found.len(), 2, "no child key is mistaken for a transaction");
    }

    #[tokio::test]
    async fn delete_recovery_bounded_discovery_stops_on_request_and_skips_only_inert_irregular_entries() {
        let (_temp, disk, _, _) = fixture().await;
        let path = disk.delete_discovery_path("recovery", Some("prefix")).expect("prefix path");
        let child = path.join(Uuid::new_v4().to_string());
        std::fs::create_dir_all(&child).expect("UUID-named child key");
        // A stop request (cancellation or the wall-clock limit) ends the walk
        // before any entry, leaving continuation state: never evidence of absence.
        let session = disk
            .new_delete_discovery_session("recovery", Some("prefix"), &path)
            .expect("private session");
        let (transactions, next, visited) = session
            .advance_bounded(256, super::super::super::DELETE_RECOVERY_MAX_DISCOVERY_ENTRIES, &|| true)
            .expect("stopped walk");
        assert!(transactions.is_empty());
        assert_eq!(visited, 0);
        assert!(next.is_some(), "a stopped walk is incomplete");
        drop(next);
        #[cfg(unix)]
        {
            // An irregular entry whose name cannot be evidence is skipped unread.
            std::os::unix::fs::symlink(&path, child.join("inert-link")).expect("inert symlink");
            let page = disk
                .discover_delete_transactions_bounded("recovery", "prefix", 4096)
                .await
                .expect("inert irregular entries are not evidence");
            assert!(page.complete && page.transactions.is_empty());
            // One with an evidence name still fails closed.
            std::os::unix::fs::symlink(&path, child.join(PREPARED)).expect("evidence-named symlink");
            assert!(
                disk.discover_delete_transactions_bounded("recovery", "prefix", 4096)
                    .await
                    .is_err(),
                "an evidence-named symlink is corruption, not a skipped name"
            );
        }
    }

    #[tokio::test]
    async fn delete_recovery_bounded_discovery_refuses_partial_inventory_without_public_cursor() {
        let (_temp, disk, _, _) = fixture().await;
        let path = disk.delete_discovery_path("recovery", Some("prefix")).expect("prefix path");
        fs::create_dir_all(&path).await.expect("physical prefix");
        // Transaction-shaped children are the entries a bounded probe pays for.
        for _ in 0..64 {
            fs::create_dir(path.join(Uuid::new_v4().to_string()))
                .await
                .expect("legitimate child");
        }
        for _ in 0..140 {
            let page = disk
                .discover_delete_transactions_bounded("recovery", "prefix", 8)
                .await
                .expect("bounded probe");
            assert_eq!(page.visited, 8);
            assert!(!page.complete, "an empty partial page cannot establish absence");
            assert!(page.transactions.is_empty());
        }
        let page = disk
            .discover_delete_transactions_bounded("recovery", "prefix", 128)
            .await
            .expect("complete probe");
        assert!(page.complete);
        assert_eq!(page.visited, 64);
        assert!(page.transactions.is_empty());
        let transaction = Uuid::new_v4();
        apply(&disk, transaction).await;
        let before = disk
            .inspect_delete_transaction("recovery", "object", transaction)
            .await
            .expect("before probe");
        let page = disk
            .discover_delete_transactions_bounded("recovery", "object", 4096)
            .await
            .expect("complete evidence");
        assert!(page.complete);
        assert!(page.transactions.iter().any(|id| id.transaction == transaction));
        let after = disk
            .inspect_delete_transaction("recovery", "object", transaction)
            .await
            .expect("after probe");
        assert_eq!(before.fingerprint, after.fingerprint);
        assert!(
            DISCOVERY_SESSIONS
                .lock()
                .slots
                .values()
                .flatten()
                .all(|session| session.disk_root != disk.io_root())
        );
    }

    #[tokio::test]
    async fn delete_recovery_cancelled_bounded_discovery_drops_private_session() {
        let (_temp, disk, _, _) = fixture().await;
        let path = disk.delete_discovery_path("recovery", Some("object")).expect("probe scope");
        let lease = os::acquire_namespace_mutation_lease_with_owner(&path, None).await;
        let mut probe = Box::pin(disk.discover_delete_transactions_bounded("recovery", "object", 4096));
        assert!(futures::poll!(probe.as_mut()).is_pending());
        drop(probe);
        assert!(
            DISCOVERY_SESSIONS
                .lock()
                .slots
                .values()
                .flatten()
                .all(|session| session.disk_root != disk.io_root())
        );
        drop(lease);
        assert!(
            disk.discover_delete_transactions_bounded("recovery", "object", 4096)
                .await
                .expect("subsequent probe")
                .complete
        );
    }

    #[tokio::test]
    async fn delete_recovery_evidence_probes_do_not_register_public_cursors() {
        let (_temp, disk, _, _) = fixture().await;
        apply(&disk, Uuid::new_v4()).await;
        let root_slot = crate::disk::dir_listing_cache::directory_slot(disk.io_root()).expect("registered disk root");
        let before = crate::disk::dir_listing_cache::observe(root_slot);
        for _ in 0..256 {
            assert!(
                disk.delete_recovery_has_evidence("recovery", "object")
                    .await
                    .expect("positive private probe")
            );
        }
        assert!(
            DISCOVERY_SESSIONS
                .lock()
                .slots
                .values()
                .flatten()
                .all(|session| session.disk_root != disk.io_root()),
            "early positive probes must not consume any public cursor slots"
        );
        assert_eq!(
            crate::disk::dir_listing_cache::observe(root_slot),
            before,
            "evidence probes must not invalidate ancestor listings"
        );
    }

    #[tokio::test]
    async fn delete_recovery_evidence_probe_advances_empty_bounded_pages() {
        let (_temp, disk, _, _) = fixture().await;
        let path = disk.delete_discovery_path("recovery", Some("object")).expect("probe scope");
        let filler_id = Uuid::new_v4().to_string();
        let filler = path.join(&filler_id);
        fs::create_dir_all(&filler).await.expect("non-evidence directory");
        // Inert names are skipped at 1/64, so fill the step with entries that
        // pass the evidence-name filter but are directories: each costs a full
        // budget entry and names no transaction.
        for _ in 0..5000 {
            fs::create_dir(filler.join(format!("{DELETE_DATA_DIR_MARKER_PREFIX}{}", Uuid::new_v4())))
                .await
                .expect("non-evidence entry");
        }
        let session = disk
            .new_delete_discovery_session("recovery", Some("object"), &path)
            .expect("private session");
        let (first, next) = disk
            .advance_delete_discovery(&path, session, 1)
            .await
            .expect("bounded first step");
        assert!(first.is_empty());
        assert!(next.is_some(), "an empty 4096-entry step must retain real continuation state");
        drop(next);
        assert!(
            !disk
                .delete_recovery_has_evidence("recovery", "object")
                .await
                .expect("negative probe reaches EOF")
        );

        let transaction = Uuid::new_v4();
        let proof = path.join(transaction.to_string());
        fs::create_dir_all(&proof).await.expect("later evidence directory");
        fs::write(proof.join(PREPARED), b"{invalid journal")
            .await
            .expect("discoverable record-local corruption");
        let mut session = disk
            .new_delete_discovery_session("recovery", Some("object"), &path)
            .expect("private late-evidence session");
        // Seed a valid DFS continuation so this assertion is independent of
        // filesystem directory ordering: the large empty frame runs first.
        session.frames = vec![
            (transaction.to_string(), open_discovery_entries(&proof).expect("later evidence frame")),
            (filler_id, open_discovery_entries(&filler).expect("empty intermediate frame")),
        ];
        assert!(
            session
                .has_evidence(&disk, &path)
                .await
                .expect("late evidence survives an empty intermediate page")
        );
        assert!(
            DISCOVERY_SESSIONS
                .lock()
                .slots
                .values()
                .flatten()
                .all(|session| session.disk_root != disk.io_root()),
            "private continuation never enters the public cursor table"
        );
    }

    #[tokio::test]
    async fn delete_recovery_cancelled_evidence_probe_drops_private_session() {
        let (_temp, disk, _, _) = fixture().await;
        apply(&disk, Uuid::new_v4()).await;
        let path = disk.delete_discovery_path("recovery", Some("object")).expect("probe scope");
        let lease = os::acquire_namespace_mutation_lease_with_owner(&path, None).await;
        let mut probe = Box::pin(disk.delete_recovery_has_evidence("recovery", "object"));
        assert!(
            futures::poll!(probe.as_mut()).is_pending(),
            "the private session waits for the held namespace lease"
        );
        drop(probe);
        assert!(
            DISCOVERY_SESSIONS
                .lock()
                .slots
                .values()
                .flatten()
                .all(|session| session.disk_root != disk.io_root()),
            "cancelling before a page runs must not retain a global cursor"
        );
        drop(lease);
        assert!(
            disk.delete_recovery_has_evidence("recovery", "object")
                .await
                .expect("later probes remain live")
        );
        assert!(
            DISCOVERY_SESSIONS
                .lock()
                .slots
                .values()
                .flatten()
                .all(|session| session.disk_root != disk.io_root())
        );
    }

    #[cfg(not(windows))]
    #[tokio::test]
    async fn delete_recovery_prefix_discovery_prunes_unrelated_subtrees() {
        let (temp, disk, _, _) = fixture().await;
        let bucket = temp.path().join("recovery");
        // Include a partial final component, a nested key, and a sibling
        // that shares the first directory but lies outside the requested scope.
        for object in [
            "target/key",
            "target/key-more",
            "target/key/child",
            "target/other",
            "unrelated/key",
        ] {
            let proof = bucket.join(object).join(Uuid::new_v4().to_string());
            std::fs::create_dir_all(&proof).expect("transaction directory");
            std::fs::write(proof.join(STORAGE_FORMAT_FILE_BACKUP), b"legacy backup").expect("discoverable backup");
        }
        let path = disk.delete_discovery_path("recovery", None).expect("bucket path");
        let scan = |prefix: &str| {
            let mut session = disk
                .new_delete_discovery_session("recovery", None, &path)
                .expect("discovery session");
            session.scope = DiscoveryScope::for_prefix(prefix);
            let start = Instant::now();
            let mut visited = 0;
            let mut keys = BTreeSet::new();
            loop {
                let (ids, next, complete, count) = session.advance_step(1, DISCOVERY_STEP_ENTRIES, &|| false).expect("scan page");
                visited += count;
                keys.extend(ids.into_iter().map(|id| id.object));
                if complete {
                    break;
                }
                session = next;
            }
            (keys, visited, start.elapsed())
        };
        let (expected, small_scope, small_time) = scan("target/key");
        assert_eq!(
            expected,
            BTreeSet::from(["target/key".into(), "target/key-more".into(), "target/key/child".into()])
        );
        let (_, small_bucket, _) = scan("");
        for index in 0..4096 {
            let object = bucket.join("unrelated").join(format!("branch-{index}/nested/object"));
            std::fs::create_dir_all(&object).expect("unrelated object");
            std::fs::write(object.join("xl.meta"), b"inert").expect("ordinary metadata");
        }
        let (all, large_bucket, baseline_time) = scan("");
        assert!(large_bucket > small_bucket + 4096);
        let (matching, large_scope, candidate_time) = scan("target/key");
        assert_eq!(matching, expected);
        assert_eq!(large_scope, small_scope, "unrelated subtree growth must not add discovery work");
        assert_eq!(matching, all.into_iter().filter(|key| key.starts_with("target/key")).collect());
        let (missing, missing_entries, missing_time) = scan("absent/");
        assert!(missing.is_empty());
        assert!(missing_entries < large_scope);
        eprintln!(
            "prefix discovery: small={small_scope} entries {small_time:?}; full={large_bucket} entries {baseline_time:?}; scoped={large_scope} entries {candidate_time:?}; empty={missing_entries} entries {missing_time:?}"
        );
    }

    #[tokio::test]
    async fn delete_recovery_raw_discovery_paginates_and_binds_exact_key_scope() {
        let (temp, disk, _info, _original) = fixture().await;
        for index in 0..512 {
            let path = temp
                .path()
                .join("recovery")
                .join(format!("key-{index:04}"))
                .join(Uuid::new_v4().to_string());
            fs::create_dir_all(&path).await.expect("hidden transaction directory");
            fs::write(path.join(STORAGE_FORMAT_FILE_BACKUP), b"legacy backup")
                .await
                .expect("hidden backup");
        }
        let mut cursor = None;
        let mut found = BTreeSet::new();
        loop {
            let page = disk
                .discover_delete_transactions("recovery", None, cursor, 13)
                .await
                .expect("bounded raw discovery");
            found.extend(page.transactions.into_iter().map(|id| id.object));
            cursor = page.next;
            if cursor.is_none() {
                break;
            }
        }
        assert_eq!(found.len(), 512, "every hidden legacy transaction must be discovered across pages");
        let scoped = disk
            .discover_delete_transactions("recovery", Some("key-0000"), None, 1)
            .await
            .expect("shallow exact-key discovery");
        assert_eq!(scoped.transactions.len(), 1);
        assert_eq!(scoped.transactions[0].object, "key-0000");
        if let Some(cursor) = scoped.next {
            assert!(
                disk.discover_delete_transactions("recovery", Some("key-0001"), Some(cursor), 1)
                    .await
                    .is_err(),
                "a cursor cannot cross object scopes"
            );
        }
    }

    #[tokio::test]
    async fn raw_delete_discovery_cursor_reaps_only_due_parked_sessions() {
        let (_root, disk, _, _) = fixture().await;
        let path = disk.delete_discovery_path("recovery", None).expect("raw discovery path");
        let now = Instant::now();
        let old = Uuid::new_v4();
        let new = Uuid::new_v4();
        let in_flight = Uuid::new_v4();
        let mut older = disk
            .new_delete_discovery_session("recovery", None, &path)
            .expect("first session");
        older.touched = now;
        let mut newer = disk
            .new_delete_discovery_session("recovery", None, &path)
            .expect("second session");
        newer.touched = now + Duration::from_secs(10);

        let mut registry = DiscoverySessions::default();
        registry.slots.insert(in_flight, None);
        assert!(registry.park(old, older).is_none());
        assert!(registry.park(new, newer).is_none());
        assert!(registry.reap_expired(now + DISCOVERY_SESSION_TTL).is_empty());
        assert_eq!(
            registry
                .reap_expired(now + DISCOVERY_SESSION_TTL + Duration::from_secs(1))
                .len(),
            1
        );
        assert!(!registry.slots.contains_key(&old));
        assert!(registry.slots.get(&new).is_some_and(Option::is_some));
        assert!(registry.slots.get(&in_flight).is_some_and(Option::is_none));
        assert_eq!(registry.next_expiry, Some(now + DISCOVERY_SESSION_TTL + Duration::from_secs(10)));
        assert_eq!(
            registry
                .reap_expired(now + DISCOVERY_SESSION_TTL + Duration::from_secs(11))
                .len(),
            1
        );
        assert_eq!(registry.slots.len(), 1);
        assert!(registry.next_expiry.is_none());
    }

    #[tokio::test]
    async fn raw_delete_recovery_replays_an_undelivered_page() {
        let (temp, disk, _, _) = fixture().await;
        let cancel = tokio_util::sync::CancellationToken::new();
        for index in 0..4 {
            let proof = temp
                .path()
                .join("recovery")
                .join(format!("key-{index}"))
                .join(Uuid::new_v4().to_string());
            std::fs::create_dir_all(&proof).expect("transaction directory");
            std::fs::write(proof.join(STORAGE_FORMAT_FILE_BACKUP), b"legacy backup").expect("discoverable backup");
        }
        let first = disk
            .reserve_public_delete_discovery("recovery", "key-", None, 1)
            .expect("reserve new scan");
        let initial = disk
            .advance_public_delete_discovery("recovery", first, 1, &cancel, &cancel)
            .expect("first page")
            .finish()
            .expect("publish initial cursor");
        let cursor = initial.next.expect("there are more keys");
        assert!(matches!(
            disk.reserve_public_delete_discovery("recovery", "other", Some(cursor.clone()), 2),
            Err(DiskError::InvalidPath)
        ));
        assert!(matches!(
            disk.reserve_public_delete_discovery("recovery", "", Some(cursor.clone()), 2),
            Err(DiskError::InvalidPath)
        ));
        let (_other_root, other_disk, _, _) = fixture().await;
        assert!(matches!(
            other_disk.reserve_public_delete_discovery("recovery", "key-", Some(cursor.clone()), 2),
            Err(DiskError::InvalidPath)
        ));
        let reserved = disk
            .reserve_public_delete_discovery("recovery", "key-", Some(cursor.clone()), 2)
            .expect("reserve cursor");
        let abandoned = disk
            .advance_public_delete_discovery("recovery", reserved, 2, &cancel, &cancel)
            .expect("native walk completes before the caller receives it");
        let expected = abandoned.page.as_ref().expect("page was produced").0.clone();
        assert_eq!(expected.len(), 2);
        assert!(matches!(
            disk.reserve_public_delete_discovery("recovery", "key-", Some(cursor.clone()), 2),
            Err(DiskError::DiskOngoingReq)
        ));
        drop(abandoned);

        let reserved = disk
            .reserve_public_delete_discovery("recovery", "key-", Some(cursor), 1)
            .expect("reserve retry");
        let replay = disk
            .advance_public_delete_discovery("recovery", reserved, 1, &cancel, &cancel)
            .expect("retry the same cursor with a smaller page")
            .finish()
            .expect("publish replay");
        assert_eq!(replay.transactions, expected[..1]);
        let reserved = disk
            .reserve_public_delete_discovery("recovery", "key-", replay.next, 1)
            .expect("reserve remainder");
        let remainder = disk
            .advance_public_delete_discovery("recovery", reserved, 1, &cancel, &cancel)
            .expect("retry retains the remainder")
            .finish()
            .expect("publish the remainder");
        assert_eq!(remainder.transactions, expected[1..]);
        let reserved = disk
            .reserve_public_delete_discovery("recovery", "key-", remainder.next, 256)
            .expect("reserve final page");
        let last = disk
            .advance_public_delete_discovery("recovery", reserved, 256, &cancel, &cancel)
            .expect("continue the actual traversal")
            .finish()
            .expect("finish traversal");
        assert_eq!(last.transactions.len(), 1);
        assert!(last.next.is_none());
    }

    #[tokio::test]
    async fn delete_recovery_gc_interruption_replays_finished_receipt_without_journal() {
        let (_temp, disk, _info, _) = fixture().await;
        let transaction = Uuid::new_v4();
        let applied = apply(&disk, transaction).await;
        let committed = disk
            .settle_delete_transaction(
                "recovery",
                "object",
                transaction,
                applied.fingerprint,
                DeleteRecoveryAction::PublishCommit,
            )
            .await
            .expect("record decision");
        disk.settle_delete_transaction(
            "recovery",
            "object",
            transaction,
            committed.fingerprint,
            DeleteRecoveryAction::FinishCommit,
        )
        .await
        .expect("finish physical cleanup");
        let root = disk
            .io_get_object_path("recovery", &format!("object/{transaction}"))
            .expect("transaction root");
        fs::remove_file(root.join(PREPARED))
            .await
            .expect("simulate partially completed proof GC");
        fs::remove_file(root.join(FINISHED))
            .await
            .expect("simulate removed completion marker");
        let observed = disk
            .inspect_delete_transaction("recovery", "object", transaction)
            .await
            .expect("receipt preserves completed intent");
        assert_eq!(observed.state, DeleteRecoveryState::CommitFinished);
        let repeated = disk
            .settle_delete_transaction(
                "recovery",
                "object",
                transaction,
                observed.fingerprint,
                DeleteRecoveryAction::FinishCommit,
            )
            .await
            .expect("finish is idempotent after interrupted GC");
        let finalized = disk
            .settle_delete_transaction(
                "recovery",
                "object",
                transaction,
                repeated.fingerprint,
                DeleteRecoveryAction::FinalizeCommit,
            )
            .await
            .expect("finish proof GC");
        assert_eq!(finalized.state, DeleteRecoveryState::Absent);
    }

    #[tokio::test]
    async fn delete_recovery_completed_restore_without_backup_can_finish_rollback() {
        let (_temp, disk, _info, original) = fixture().await;
        let transaction = Uuid::new_v4();
        apply(&disk, transaction).await;
        let root = disk.io_get_object_path("recovery", "object").expect("object root");
        fs::rename(
            root.join(transaction.to_string()).join(STORAGE_FORMAT_FILE_BACKUP),
            root.join(STORAGE_FORMAT_FILE),
        )
        .await
        .expect("simulate crash after rollback metadata rename");
        let observed = disk
            .inspect_delete_transaction("recovery", "object", transaction)
            .await
            .expect("already restored generation");
        assert_eq!(observed.state, DeleteRecoveryState::NewPrepared);
        assert!(
            observed.rollback_data_complete,
            "restored original replaces consumed backup as rollback evidence"
        );
        disk.settle_delete_transaction("recovery", "object", transaction, observed.fingerprint, DeleteRecoveryAction::Rollback)
            .await
            .expect("finish interrupted rollback");
        assert_eq!(
            disk.read_all("recovery", "object/xl.meta")
                .await
                .expect("original remains readable")
                .as_ref(),
            original
        );
    }

    #[tokio::test]
    async fn delete_recovery_completed_restore_without_target_can_finish_versioned_rollback() {
        let (_temp, disk, info, original) = fixture().await;
        let mut remaining = info;
        remaining.version_id = Some(Uuid::new_v4());
        remaining.mod_time = remaining.mod_time.map(|time| time + time::Duration::seconds(1));
        let mut metadata = FileMeta::load(&original).unwrap();
        metadata.add_version(remaining).unwrap();
        let original = metadata.marshal_msg().unwrap();
        let root = disk.io_get_object_path("recovery", "object").unwrap();
        fs::write(root.join(STORAGE_FORMAT_FILE), &original).await.unwrap();
        let transaction = Uuid::new_v4();
        let observed = apply(&disk, transaction).await;
        assert!(observed.journal.as_ref().unwrap().target_digest.is_some());
        let rollback = root.join(transaction.to_string());
        let target = fs::read(rollback.join(TARGET)).await.unwrap();
        fs::remove_file(rollback.join(TARGET)).await.unwrap();
        assert!(matches!(
            disk.inspect_delete_transaction("recovery", "object", transaction).await,
            Err(DiskError::FileCorrupt)
        ));
        fs::write(rollback.join(TARGET), target).await.unwrap();
        fs::rename(rollback.join(STORAGE_FORMAT_FILE_BACKUP), root.join(STORAGE_FORMAT_FILE))
            .await
            .unwrap();
        fs::remove_file(rollback.join(TARGET)).await.unwrap();
        let receipt_path = rollback.join(DELETE_QUORUM_COMMITTED_FILE);
        fs::write(
            &receipt_path,
            serde_json::to_vec(&CommitReceipt {
                journal: observed.journal.unwrap(),
                finished: false,
            })
            .unwrap(),
        )
        .await
        .unwrap();
        assert!(matches!(
            disk.inspect_delete_transaction("recovery", "object", transaction).await,
            Err(DiskError::FileCorrupt)
        ));
        fs::remove_file(receipt_path).await.unwrap();
        let retry = disk
            .inspect_delete_transaction("recovery", "object", transaction)
            .await
            .unwrap();
        assert_eq!(retry.state, DeleteRecoveryState::NewPrepared);
        assert!(retry.rollback_data_complete);
        disk.settle_delete_transaction("recovery", "object", transaction, retry.fingerprint, DeleteRecoveryAction::Rollback)
            .await
            .expect("finish cleanup of an exactly restored versioned generation");
        assert_eq!(fs::read(root.join(STORAGE_FORMAT_FILE)).await.unwrap(), original);
        assert!(!rollback.exists());
    }

    #[tokio::test]
    async fn delete_recovery_absent_remaining_metadata_requires_existing_commit_receipt() {
        let (_temp, disk, info, original) = fixture().await;
        let mut remaining = info;
        remaining.version_id = Some(Uuid::new_v4());
        remaining.mod_time = remaining.mod_time.map(|time| time + time::Duration::seconds(1));
        let mut metadata = FileMeta::load(&original).unwrap();
        metadata.add_version(remaining).unwrap();
        let root = disk.io_get_object_path("recovery", "object").unwrap();
        fs::write(root.join(STORAGE_FORMAT_FILE), metadata.marshal_msg().unwrap())
            .await
            .unwrap();
        let transaction = Uuid::new_v4();
        let applied = apply(&disk, transaction).await;
        assert!(applied.journal.as_ref().unwrap().target_digest.is_some());
        let rollback = root.join(transaction.to_string());
        fs::remove_file(root.join(STORAGE_FORMAT_FILE)).await.unwrap();
        let undecided = disk
            .inspect_delete_transaction("recovery", "object", transaction)
            .await
            .unwrap();
        assert_eq!(undecided.state, DeleteRecoveryState::NewPrepared);
        assert!(
            !undecided.commit_data_safe,
            "absence cannot authorize a target-Some undecided transaction"
        );
        assert!(matches!(
            disk.settle_delete_transaction(
                "recovery",
                "object",
                transaction,
                undecided.fingerprint,
                DeleteRecoveryAction::PublishCommit
            )
            .await,
            Err(DiskError::OutdatedXLMeta)
        ));
        assert!(rollback.join(PREPARED).is_file());
        assert!(rollback.join(STORAGE_FORMAT_FILE_BACKUP).is_file());
        assert!(!rollback.join(DELETE_QUORUM_COMMITTED_FILE).exists());
        fs::copy(rollback.join(TARGET), root.join(STORAGE_FORMAT_FILE)).await.unwrap();
        let applied = disk
            .inspect_delete_transaction("recovery", "object", transaction)
            .await
            .unwrap();
        disk.settle_delete_transaction(
            "recovery",
            "object",
            transaction,
            applied.fingerprint,
            DeleteRecoveryAction::PublishCommit,
        )
        .await
        .unwrap();
        fs::remove_file(root.join(STORAGE_FORMAT_FILE)).await.unwrap();
        let certified = disk
            .inspect_delete_transaction("recovery", "object", transaction)
            .await
            .unwrap();
        assert_eq!(certified.state, DeleteRecoveryState::QuorumCommitted);
        assert!(certified.commit_data_safe);
        let finished = disk
            .settle_delete_transaction(
                "recovery",
                "object",
                transaction,
                certified.fingerprint,
                DeleteRecoveryAction::FinishCommit,
            )
            .await
            .expect("certified obsolete version cleanup has no live metadata references");
        assert_eq!(finished.state, DeleteRecoveryState::CommitFinished);
        assert!(
            !root.join(STORAGE_FORMAT_FILE).exists(),
            "cleanup must never republish the old remaining version"
        );
        assert!(
            rollback.join(DELETE_QUORUM_COMMITTED_FILE).is_file(),
            "set-wide GC still owns the final witness"
        );
    }

    #[tokio::test]
    async fn delete_recovery_partial_publication_adopts_same_intent_without_replacing_local_journal() {
        let (_temp, disk, mut original, _) = fixture().await;
        let (_peer_temp, peer, _, _) = fixture().await;
        let mut remaining = original.clone();
        remaining.version_id = Some(Uuid::new_v4());
        remaining.mod_time = remaining.mod_time.map(|time| time + time::Duration::seconds(1));
        for (index, target) in [(1, &disk), (2, &peer)] {
            original.erasure.index = index;
            remaining.erasure.index = index;
            let mut metadata = FileMeta::load(&test_meta(original.clone())).unwrap();
            metadata.add_version(remaining.clone()).unwrap();
            fs::write(
                target.io_get_object_path("recovery", "object/xl.meta").unwrap(),
                metadata.marshal_msg().unwrap(),
            )
            .await
            .unwrap();
        }
        let transaction = Uuid::new_v4();
        let local = apply(&disk, transaction).await;
        let root = disk.io_get_object_path("recovery", "object").unwrap();
        let rollback = root.join(transaction.to_string());
        let prepared = fs::read(rollback.join(PREPARED)).await.unwrap();
        let target = fs::read(rollback.join(TARGET)).await.unwrap();
        fs::remove_file(root.join(STORAGE_FORMAT_FILE)).await.unwrap();
        let applied = apply(&peer, transaction).await;
        let committed = peer
            .settle_delete_transaction(
                "recovery",
                "object",
                transaction,
                applied.fingerprint,
                DeleteRecoveryAction::PublishCommit,
            )
            .await
            .unwrap();
        let authority = committed.journal.unwrap();
        assert_ne!(
            local.journal.as_ref().unwrap().original_digest,
            authority.original_digest,
            "each drive owns distinct raw metadata"
        );
        let mut invalid = Vec::new();
        let mut changed = authority.clone();
        changed.bucket_incarnation = Some(Uuid::new_v4());
        invalid.push(changed);
        let mut changed = authority.clone();
        changed.deleted_versions.push(Uuid::new_v4());
        invalid.push(changed);
        let mut changed = authority.clone();
        changed.requests[0].version_id = Some(Uuid::new_v4());
        invalid.push(changed);
        let mut changed = authority.clone();
        changed
            .original_versions
            .iter_mut()
            .find(|version| version.version_id.unwrap_or_default().is_nil())
            .unwrap()
            .metadata_digest[0] ^= 1;
        invalid.push(changed);
        for authority in invalid {
            let observed = disk
                .inspect_delete_transaction("recovery", "object", transaction)
                .await
                .unwrap();
            assert!(matches!(
                disk.settle_delete_transaction(
                    "recovery",
                    "object",
                    transaction,
                    observed.fingerprint,
                    DeleteRecoveryAction::AdoptCommit {
                        authority: Box::new(authority)
                    }
                )
                .await,
                Err(DiskError::OutdatedXLMeta)
            ));
            assert!(!rollback.join(DELETE_QUORUM_COMMITTED_FILE).exists());
        }
        let observed = disk
            .inspect_delete_transaction("recovery", "object", transaction)
            .await
            .unwrap();
        assert!(!observed.commit_data_safe);
        let adopted = disk
            .settle_delete_transaction(
                "recovery",
                "object",
                transaction,
                observed.fingerprint,
                DeleteRecoveryAction::AdoptCommit {
                    authority: Box::new(authority),
                },
            )
            .await
            .expect("same-T certified intent completes partial publication");
        assert_eq!(
            adopted.journal, local.journal,
            "receipt preserves local hashes and data-directory ownership"
        );
        assert_eq!(fs::read(rollback.join(PREPARED)).await.unwrap(), prepared);
        assert_eq!(fs::read(rollback.join(TARGET)).await.unwrap(), target);
        disk.settle_delete_transaction(
            "recovery",
            "object",
            transaction,
            adopted.fingerprint,
            DeleteRecoveryAction::FinishCommit,
        )
        .await
        .unwrap();
        assert!(!root.join(STORAGE_FORMAT_FILE).exists());
        assert!(rollback.join(DELETE_QUORUM_COMMITTED_FILE).is_file());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn delete_recovery_rollback_marker_sync_failure_retains_journal() {
        for mode in [DurabilityMode::Strict, DurabilityMode::None] {
            let _mode = durability_mode_override::set(mode);
            let (_temp, disk, _info, original) = fixture().await;
            let transaction = Uuid::new_v4();
            apply(&disk, transaction).await;
            let root = disk.io_get_object_path("recovery", "object").unwrap();
            let data = root.join(Uuid::new_v4().to_string());
            fs::create_dir(&data).await.unwrap();
            let marker = data.join(format!("{RECOVERY_DELETE_DATA_DIR_MARKER_PREFIX}{transaction}"));
            fs::write(&marker, []).await.unwrap();
            let prepared = root.join(transaction.to_string()).join(PREPARED);
            let observed = disk
                .inspect_delete_transaction("recovery", "object", transaction)
                .await
                .unwrap();
            os::fsync_dir_recorder::set_failure(&data, ErrorKind::Other);
            let result = disk
                .settle_delete_transaction(
                    "recovery",
                    "object",
                    transaction,
                    observed.fingerprint,
                    DeleteRecoveryAction::Rollback,
                )
                .await;
            assert_eq!(fs::read(root.join(STORAGE_FORMAT_FILE)).await.unwrap(), original);
            assert!(!marker.exists(), "the unlink precedes the durability barrier");
            if mode == DurabilityMode::Strict {
                assert!(result.is_err(), "a failed marker-directory sync must stop proof removal");
                assert!(prepared.exists(), "rollback evidence survives the sync failure");
                let retry = disk
                    .inspect_delete_transaction("recovery", "object", transaction)
                    .await
                    .unwrap();
                disk.settle_delete_transaction(
                    "recovery",
                    "object",
                    transaction,
                    retry.fingerprint,
                    DeleteRecoveryAction::Rollback,
                )
                .await
                .expect("retry syncs the directory even though its marker is already absent");
                assert!(os::fsync_dir_recorder::was_fsynced(&data));
            } else {
                result.expect("none mode does not add a marker durability barrier");
                assert!(!os::fsync_dir_recorder::was_fsynced(&data));
                assert!(os::fsync_dir_recorder::take_failure(&data).is_some());
            }
            assert!(!prepared.exists());
        }
    }

    #[tokio::test]
    async fn delete_recovery_validates_staged_parts_before_restoring_metadata() {
        use crate::erasure::coding::BitrotWriter;
        let (_temp, disk, _info, _) = fixture().await;
        let data_dir = Uuid::new_v4();
        let payload = Bytes::from_static(b"complete staged external payload");
        let mut info = test_file_info("object", Uuid::nil(), Some(data_dir), None);
        info.size = i64::try_from(payload.len()).expect("payload length");
        info.erasure.block_size = payload.len();
        info.parts[0].size = payload.len();
        info.parts[0].actual_size = info.size;
        let mut second = info.parts[0].clone();
        second.number = 2;
        info.parts.push(second);
        info.size *= 2;
        let original = test_meta(info.clone());
        let root = disk.io_get_object_path("recovery", "object").expect("object root");
        fs::write(root.join(STORAGE_FORMAT_FILE), &original)
            .await
            .expect("external original metadata");
        let mut writer = BitrotWriter::new(
            std::io::Cursor::new(Vec::new()),
            info.erasure.shard_size(),
            HashAlgorithm::HighwayHash256S,
        );
        assert_eq!(writer.write(&payload).await.expect("encode intact external shard"), payload.len());
        writer.shutdown().await.expect("flush shard encoding");
        let encoded = writer.into_inner().into_inner();
        fs::create_dir_all(root.join(data_dir.to_string()))
            .await
            .expect("external data directory");
        fs::write(root.join(data_dir.to_string()).join("part.1"), &encoded)
            .await
            .expect("intact external part");
        fs::write(root.join(data_dir.to_string()).join("part.2"), &encoded)
            .await
            .unwrap();
        let transaction = Uuid::new_v4();
        let _ = disk
            .prepare_delete_recovery(
                "recovery",
                "object",
                Some(original.clone()),
                &[request()],
                None,
                DeletePreparationContext {
                    transaction,
                    bucket_incarnation: None,
                    namespace_owner: None,
                },
            )
            .await
            .expect("prepared intent");
        fs::rename(
            root.join(data_dir.to_string()),
            root.join(transaction.to_string()).join(data_dir.to_string()),
        )
        .await
        .expect("simulate staged legacy-compatible data");
        fs::create_dir(root.join(data_dir.to_string())).await.unwrap();
        fs::rename(
            root.join(transaction.to_string()).join(data_dir.to_string()).join("part.1"),
            root.join(data_dir.to_string()).join("part.1"),
        )
        .await
        .unwrap();
        fs::remove_file(root.join(STORAGE_FORMAT_FILE))
            .await
            .expect("simulate applied metadata removal");
        let observed = disk
            .inspect_delete_transaction("recovery", "object", transaction)
            .await
            .expect("inspect complete staged data");
        assert!(observed.rollback_data_complete);
        disk.settle_delete_transaction("recovery", "object", transaction, observed.fingerprint, DeleteRecoveryAction::Rollback)
            .await
            .expect("verified staged rollback");
        assert_eq!(
            disk.read_all("recovery", "object/xl.meta")
                .await
                .expect("restored metadata")
                .as_ref(),
            original
        );
        assert_eq!(
            disk.read_all("recovery", &format!("object/{data_dir}/part.1"))
                .await
                .expect("restored shard")
                .as_ref(),
            encoded
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn delete_recovery_raw_discovery_rejects_symlink_and_forged_cursor() {
        use std::os::unix::fs::symlink;
        let (temp, disk, _info, _) = fixture().await;
        let outside = tempfile::tempdir().expect("outside sentinel");
        fs::write(outside.path().join("sentinel"), b"outside bytes")
            .await
            .expect("outside sentinel");
        symlink(outside.path(), temp.path().join("recovery").join("untrusted-prefix")).expect("untrusted symlink");
        assert!(disk.discover_delete_transactions("recovery", None, None, 16).await.is_err());
        assert!(
            disk.discover_delete_transactions("recovery", None, Some(DeleteRecoveryCursor { token: Uuid::new_v4() }), 16)
                .await
                .is_err()
        );
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        {
            let prefix = temp.path().join("recovery/prefix");
            fs::create_dir_all(prefix.join("key")).await.expect("object directory");
            fs::create_dir(outside.path().join("key"))
                .await
                .expect("outside object directory");
            let path = disk
                .delete_discovery_path("recovery", Some("prefix/key"))
                .expect("validated key path");
            let session = disk
                .new_delete_discovery_session("recovery", Some("prefix/key"), &path)
                .expect("unopened key session");
            fs::remove_dir_all(&prefix).await.expect("remove original prefix");
            symlink(outside.path(), &prefix).expect("replace a parent after validation");
            assert!(session.advance(16).is_err(), "the real root open must reject a replaced ancestor");
        }
        assert_eq!(
            fs::read(outside.path().join("sentinel"))
                .await
                .expect("outside remains intact"),
            b"outside bytes"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn delete_recovery_bucket_wide_discovery_skips_inert_regular_files_without_stats_and_rejects_symlinks() {
        let (temp, disk, _info, _) = fixture().await;
        let bucket_root = temp.path().join("recovery");
        for idx in 0..32 {
            let obj_dir = bucket_root.join(format!("obj-{idx:02}"));
            let data_dir = obj_dir.join(Uuid::new_v4().to_string());
            std::fs::create_dir_all(&data_dir).expect("create object and data dir");
            std::fs::write(obj_dir.join(STORAGE_FORMAT_FILE), b"inert-meta").expect("write xl.meta");
            std::fs::write(data_dir.join("part.1"), b"inert-part").expect("write part.1");
        }

        let disc_path = disk.delete_discovery_path("recovery", None).expect("discovery path");
        let session = disk
            .new_delete_discovery_session("recovery", None, &disc_path)
            .expect("discovery session");
        let stats_counter = Arc::clone(&session.metadata_stats);
        let (transactions, next) = disk
            .advance_delete_discovery(&disc_path, session, 16)
            .await
            .expect("bucket-wide discovery over inert objects");
        assert!(transactions.is_empty());
        assert!(next.is_none());
        let stats = stats_counter.load(Ordering::Relaxed);
        // The fixture has 65 directories and 65 regular files. An ordinary
        // Linux/macOS walk uses d_type and opens directories relative to the parent FD.
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        {
            let expected = match open_discovery_entries(&bucket_root).expect("read dirents").find_map(|entry| {
                let entry = entry.expect("dirent");
                (!matches!(entry.file_name().to_bytes(), b"." | b"..")).then(|| entry.file_type())
            }) {
                Some(rustix::fs::FileType::Unknown) => 130,
                Some(_) => 0,
                None => panic!("the fixture contains directories"),
            };
            assert_eq!(stats, expected, "known directory types must skip path-based metadata checks");

            let session = disk
                .new_delete_discovery_session("recovery", None, &disc_path)
                .expect("discovery session with unknown dirent types");
            let fallback_stats = Arc::clone(&session.metadata_stats);
            let result = FORCE_RAW_DIR_DT_UNKNOWN.with(|flag| {
                let previous = flag.replace(true);
                let result = session.advance(16);
                flag.set(previous);
                result
            });
            let (transactions, next) = result.expect("unknown directory types use no-follow statat");
            assert!(transactions.is_empty() && next.is_none());
            assert_eq!(fallback_stats.load(Ordering::Relaxed), 130, "one parent-relative stat per unknown entry");
        }
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        assert_eq!(stats, 65, "the portable walk skips metadata checks for ordinary files");

        // A symlink with an inert file name ("part.1") inside a bucket-wide walk must still fail closed with InvalidPath.
        let outside = tempfile::tempdir().expect("outside dir");
        std::os::unix::fs::symlink(outside.path().join("target"), bucket_root.join("obj-00").join("part.1"))
            .expect("create inert-named symlink");
        let err = disk
            .discover_delete_transactions("recovery", None, None, 16)
            .await
            .expect_err("symlink in bucket-wide discovery must fail closed");
        assert_eq!(err, DiskError::InvalidPath);
    }

    #[tokio::test]
    async fn delete_recovery_fused_versioned_delete_marker_and_publish_fast_path() {
        let (_temp, disk, info, _) = fixture().await;
        let root = disk.io_get_object_path("recovery", "object").expect("object root");
        let transaction = Uuid::new_v4();
        let mut marker = FileInfo {
            name: "object".to_owned(),
            version_id: Some(Uuid::new_v4()),
            deleted: true,
            mark_deleted: true,
            mod_time: info.mod_time.map(|t| t + time::Duration::seconds(1)),
            ..Default::default()
        };
        let opts = DeleteOptions {
            old_data_dir: Some(transaction),
            recoverable_delete: true,
            ..Default::default()
        };
        let fused = disk
            .try_fused_recoverable_delete_version("recovery", "object", &marker, &opts, transaction, None)
            .await
            .expect("fused delete marker preparation must succeed");
        assert_eq!(fused, Some(()), "versioned delete marker must use fused path");
        assert!(root.join(transaction.to_string()).join(TARGET).is_file());
        assert!(root.join(STORAGE_FORMAT_FILE).is_file());

        let published = disk
            .try_publish_prepared_delete_local("recovery", "object", transaction, None)
            .await
            .expect("local publish must succeed")
            .expect("versioned target must satisfy local publish");
        assert!(published.1, "sole transaction must be true");
        assert!(published.2, "target_satisfied must be true");

        let finalized = disk
            .try_finish_and_finalize_prepared_delete_local("recovery", "object", transaction, &published.0, None)
            .await
            .expect("local finalize must succeed");
        assert!(finalized);
        assert!(!root.join(transaction.to_string()).exists());
        let final_meta = FileMeta::load(&fs::read(root.join(STORAGE_FORMAT_FILE)).await.expect("read final xl.meta"))
            .expect("decode final xl.meta");
        assert_eq!(final_meta.versions.len(), 2);
        assert_eq!(final_meta.versions[0].header.version_id, marker.version_id);
        marker.deleted = false;
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn delete_recovery_fused_prepare_checkpoint_reopens_before_head_publication() {
        use std::os::unix::fs::MetadataExt;

        let _mode = durability_mode_override::set(DurabilityMode::Strict);
        let (_temp, disk, mut first, _) = fixture().await;
        first.version_id = Some(Uuid::new_v4());
        let mut second = first.clone();
        second.version_id = Some(Uuid::new_v4());
        let mut meta = FileMeta::new();
        meta.add_version(first).expect("add surviving version");
        meta.add_version(second.clone()).expect("add deleted version");
        let original = meta.marshal_msg().expect("encode original versions");
        let (_, root) = disk.io_get_bucket_and_object_path("recovery", "object").expect("object path");
        fs::write(root.join(STORAGE_FORMAT_FILE), &original)
            .await
            .expect("write versions");

        let (checkpoint_temp, checkpoint_disk, _, _) = fixture().await;
        let checkpoint_root = checkpoint_temp.path().join("recovery/object");
        drop(checkpoint_disk);
        let transaction = Uuid::new_v4();
        let source_root = root.clone();
        let copy_root = checkpoint_root.clone();
        let _capture = fused_prepare_checkpoint::install(&root, move || {
            let source = source_root.join(transaction.to_string());
            let destination = copy_root.join(transaction.to_string());
            std::fs::create_dir(&destination).expect("create checkpoint transaction");
            let source_head = source_root.join(STORAGE_FORMAT_FILE);
            let source_head_meta = std::fs::metadata(&source_head).expect("stat source head");
            let copy_head = copy_root.join(STORAGE_FORMAT_FILE);
            std::fs::copy(&source_head, &copy_head).expect("capture head before publication");
            for entry in std::fs::read_dir(source).expect("read published preparation") {
                let entry = entry.expect("prepared file");
                assert!(entry.file_type().expect("prepared file type").is_file());
                let dst = destination.join(entry.file_name());
                if entry.file_name() == STORAGE_FORMAT_FILE_BACKUP {
                    let backup_meta = entry.metadata().expect("stat prepared backup");
                    assert_eq!(
                        (backup_meta.dev(), backup_meta.ino()),
                        (source_head_meta.dev(), source_head_meta.ino()),
                        "fused preparation must hardlink backup to live head"
                    );
                    std::fs::hard_link(&copy_head, &dst).expect("preserve hardlinked backup");
                } else {
                    std::fs::copy(entry.path(), dst).expect("capture prepared file");
                }
            }
        });
        let opts = DeleteOptions {
            recoverable_delete: true,
            ..Default::default()
        };
        assert_eq!(
            disk.try_fused_recoverable_delete_version("recovery", "object", &second, &opts, transaction, None)
                .await
                .expect("finish original preparation"),
            Some(())
        );
        assert!(checkpoint_root.join(transaction.to_string()).join(PREPARED).is_file());
        let endpoint =
            Endpoint::try_from(checkpoint_temp.path().to_str().expect("checkpoint path")).expect("checkpoint endpoint");
        let reopened = LocalDisk::new(&endpoint, false)
            .await
            .expect("reopen checkpoint as a fresh disk");
        let inspection = reopened
            .delete_recovery_inspect("recovery", "object", transaction)
            .await
            .expect("actual preparation checkpoint must remain recoverable");
        assert_eq!(inspection.state, DeleteRecoveryState::NewPrepared);
        let reopened_tx = reopened
            .io_get_object_path("recovery", &format!("object/{transaction}"))
            .expect("reopened transaction path");
        os::fsync_dir_recorder::set_failure(&reopened_tx, ErrorKind::Other);
        assert!(
            reopened
                .settle_delete_transaction(
                    "recovery",
                    "object",
                    transaction,
                    inspection.fingerprint,
                    DeleteRecoveryAction::Rollback
                )
                .await
                .is_err(),
            "failed transaction directory sync after backup removal must retain journal"
        );
        assert!(reopened_tx.join(PREPARED).is_file());
        assert!(!reopened_tx.join(STORAGE_FORMAT_FILE_BACKUP).exists());
        let retry_inspection = reopened
            .delete_recovery_inspect("recovery", "object", transaction)
            .await
            .expect("inspect interrupted rollback");
        assert_eq!(retry_inspection.state, DeleteRecoveryState::NewPrepared);
        let settled = reopened
            .settle_delete_transaction(
                "recovery",
                "object",
                transaction,
                retry_inspection.fingerprint,
                DeleteRecoveryAction::Rollback,
            )
            .await
            .expect("roll back interrupted preparation");
        assert_eq!(settled.state, DeleteRecoveryState::Absent, "same-inode backup must not survive rollback");
        assert!(!checkpoint_root.join(transaction.to_string()).exists());
        assert_eq!(
            fs::read(checkpoint_root.join(STORAGE_FORMAT_FILE))
                .await
                .expect("read rolled-back versions"),
            original
        );
    }

    #[tokio::test]
    async fn delete_recovery_fused_versioned_delete_with_surviving_version_and_interrupted_target_cleanup() {
        let (_temp, disk, mut v1, _) = fixture().await;
        let root = disk.io_get_object_path("recovery", "object").expect("object path");

        // Configure v1 and v2 with distinct physical data directories so deleting v2
        // exercises both `old_dir` reservation and `is_surviving_data_dir`.
        v1.data = None;
        rustfs_utils::http::metadata_compat::remove_str(
            &mut v1.metadata,
            rustfs_utils::http::metadata_compat::SUFFIX_INLINE_DATA,
        );
        let v1_dir = Uuid::new_v4();
        v1.data_dir = Some(v1_dir);
        fs::create_dir_all(root.join(v1_dir.to_string()))
            .await
            .expect("create v1 dir");
        fs::write(root.join(v1_dir.to_string()).join("part.1"), b"v1-data")
            .await
            .expect("write v1 part");

        let mut v2 = v1.clone();
        v2.version_id = Some(Uuid::new_v4());
        let v2_dir = Uuid::new_v4();
        v2.data_dir = Some(v2_dir);
        fs::create_dir_all(root.join(v2_dir.to_string()))
            .await
            .expect("create v2 dir");
        fs::write(root.join(v2_dir.to_string()).join("part.1"), b"v2-data")
            .await
            .expect("write v2 part");

        let mut meta = FileMeta::new();
        meta.add_version(v1.clone()).expect("add v1");
        meta.add_version(v2.clone()).expect("add v2");
        fs::write(root.join(STORAGE_FORMAT_FILE), meta.marshal_msg().expect("marshal meta"))
            .await
            .expect("write xl.meta");

        let transaction = Uuid::new_v4();
        let opts = DeleteOptions {
            recoverable_delete: true,
            ..Default::default()
        };
        let fused = disk
            .try_fused_recoverable_delete_version("recovery", "object", &v2, &opts, transaction, None)
            .await
            .expect("fused versioned delete preparation must succeed");
        assert_eq!(fused, Some(()));
        assert!(
            root.join(v2_dir.to_string())
                .join(format!("{RECOVERY_DELETE_DATA_DIR_MARKER_PREFIX}{transaction}"))
                .is_file(),
            "deleted version data_dir must have recovery marker"
        );

        let (journal, sole_transaction, target_satisfied) = disk
            .try_publish_prepared_delete_local("recovery", "object", transaction, None)
            .await
            .expect("local publish must succeed")
            .expect("versioned target must satisfy local publish");
        assert!(sole_transaction, "surviving v1 data_dir must not clear sole_transaction");
        assert!(target_satisfied);
        assert!(journal.target_digest.is_some());

        // Simulate interruption during finish-before-finalize right after TARGET is removed
        // (after finished receipt + FINISHED marker were persisted, before receipt_path is removed).
        let rollback = root.join(transaction.to_string());
        let finished_receipt = CommitReceipt {
            journal: journal.clone(),
            finished: true,
        };
        fs::remove_file(rollback.join(DELETE_QUORUM_COMMITTED_FILE))
            .await
            .expect("remove receipt before replacement");
        fs::write(
            rollback.join(DELETE_QUORUM_COMMITTED_FILE),
            serde_json::to_vec(&finished_receipt).expect("serialize finished receipt"),
        )
        .await
        .expect("write finished receipt");
        fs::write(rollback.join(FINISHED), []).await.expect("write FINISHED");
        fs::remove_file(rollback.join(STORAGE_FORMAT_FILE_BACKUP))
            .await
            .expect("remove backup");
        fs::remove_file(rollback.join(TARGET)).await.expect("remove TARGET");

        let inspected = disk
            .inspect_delete_transaction("recovery", "object", transaction)
            .await
            .expect("interrupted post-TARGET state must remain inspectable without FileCorrupt");
        assert_eq!(inspected.state, DeleteRecoveryState::CommitFinished);

        // Complete cleanup via try_finish_and_finalize_prepared_delete_local.
        let finalized = disk
            .try_finish_and_finalize_prepared_delete_local("recovery", "object", transaction, &journal, None)
            .await
            .expect("local finalize must succeed after interruption");
        assert!(finalized);
        assert!(!rollback.exists(), "rollback directory must be pruned");
        assert!(!root.join(v2_dir.to_string()).exists(), "deleted v2 data_dir must be removed");
        assert!(
            root.join(v1_dir.to_string()).join("part.1").is_file(),
            "surviving v1 data_dir must remain intact"
        );
    }

    #[tokio::test]
    async fn delete_recovery_fused_unversioned_physical_delete_retains_receipt_until_finalize() {
        assert_unversioned_delete_reserve_recovery(None).await;
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn delete_recovery_fused_enospc_recovers_scratch_marker_and_receipt_without_replaying_transaction() {
        for stage in ["scratch", "marker", "receipt"] {
            assert_unversioned_delete_reserve_recovery(Some(stage)).await;
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn delete_recovery_fallback_enospc_recovers_before_activation_and_preserves_original() {
        for kind in [ErrorKind::StorageFull, ErrorKind::PermissionDenied] {
            let (_temp, disk, info, _) = fixture().await;
            let root = disk.io_get_object_path("recovery", "object").expect("object path");
            let original = std::fs::read(root.join(STORAGE_FORMAT_FILE)).expect("original metadata");
            let transaction = Uuid::new_v4();
            let destination = root.join(transaction.to_string());
            let _fault = preparation_io_fault::install(&destination, move || Err(std::io::Error::from(kind)));
            let result = disk
                .prepare_delete_recovery(
                    "recovery",
                    "object",
                    Some(original.clone()),
                    &[info],
                    None,
                    DeletePreparationContext {
                        transaction,
                        bucket_incarnation: None,
                        namespace_owner: None,
                    },
                )
                .await;
            if kind == ErrorKind::StorageFull {
                assert!(result.is_ok(), "scratch ENOSPC must recover: {result:?}");
                assert!(destination.join(PREPARED).is_file());
                assert!(!disk.delete_reserve.is_armed());
            } else {
                assert!(result.is_err(), "non-capacity failures must not retry");
                assert!(!destination.exists());
                assert!(disk.delete_reserve.is_armed());
            }
            assert_eq!(std::fs::read(root.join(STORAGE_FORMAT_FILE)).expect("unchanged metadata"), original);
        }
    }

    async fn assert_unversioned_delete_reserve_recovery(fault: Option<&str>) {
        let (_temp, disk, mut info, _) = fixture().await;
        let root = disk.io_get_object_path("recovery", "object").expect("object path");

        info.data = None;
        rustfs_utils::http::metadata_compat::remove_str(
            &mut info.metadata,
            rustfs_utils::http::metadata_compat::SUFFIX_INLINE_DATA,
        );
        let data_dir = Uuid::new_v4();
        info.data_dir = Some(data_dir);
        fs::create_dir_all(root.join(data_dir.to_string()))
            .await
            .expect("create data_dir");
        fs::write(root.join(data_dir.to_string()).join("part.1"), b"physical-payload")
            .await
            .expect("write part.1");
        let mut meta = FileMeta::new();
        meta.add_version(info.clone()).expect("add version");
        fs::write(root.join(STORAGE_FORMAT_FILE), meta.marshal_msg().expect("marshal meta"))
            .await
            .expect("write xl.meta");

        #[cfg(unix)]
        let reserve_path = disk.io_root().join(".rustfs.sys/delete-reserve");
        #[cfg(unix)]
        assert_eq!(
            std::fs::metadata(&reserve_path).expect("initialized reserve").len(),
            super::super::delete_reserve::RESERVE_BYTES
        );
        let transaction = Uuid::new_v4();
        let rollback = root.join(transaction.to_string());
        let _fault = fault.map(|stage| {
            let path = match stage {
                "scratch" => rollback.clone(),
                "marker" => root
                    .join(data_dir.to_string())
                    .join(format!("{RESERVED_DELETE_DATA_DIR_MARKER_PREFIX}{transaction}")),
                "receipt" => rollback.join(DELETE_QUORUM_COMMITTED_FILE),
                _ => panic!("unknown fault stage"),
            };
            preparation_io_fault::install(&path, || Err(std::io::Error::from(ErrorKind::StorageFull)))
        });
        #[cfg(unix)]
        let checkpoints = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        #[cfg(unix)]
        let _checkpoint = {
            let checkpoints = checkpoints.clone();
            fused_prepare_checkpoint::install(&root, move || {
                checkpoints.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            })
        };
        let opts = DeleteOptions {
            recoverable_delete: true,
            ..Default::default()
        };
        let fused = disk
            .try_fused_recoverable_delete_version("recovery", "object", &info, &opts, transaction, None)
            .await
            .expect("fused unversioned physical delete must succeed");
        assert_eq!(fused, Some(()));
        #[cfg(unix)]
        assert_eq!(
            std::fs::metadata(&reserve_path).expect("released reserve").len(),
            if matches!(fault, Some("scratch" | "marker")) {
                0
            } else {
                super::super::delete_reserve::RESERVE_BYTES
            },
            "only an actual capacity failure should consume the reserve"
        );
        #[cfg(unix)]
        assert_eq!(
            checkpoints.load(std::sync::atomic::Ordering::Relaxed),
            1,
            "transaction publication must not replay"
        );
        assert!(
            std::fs::read_dir(disk.io_root().join(RUSTFS_META_TMP_BUCKET))
                .expect("staging root")
                .all(|entry| !entry
                    .expect("staging entry")
                    .file_name()
                    .to_string_lossy()
                    .starts_with("delete-prep-")),
            "failed scratch attempts must be cleaned up"
        );

        let (journal, sole_transaction, target_satisfied) = disk
            .try_publish_prepared_delete_local("recovery", "object", transaction, None)
            .await
            .expect("local publish must succeed")
            .expect("absent target must satisfy local publish");
        assert!(sole_transaction);
        assert!(target_satisfied);
        assert!(journal.target_digest.is_none());
        #[cfg(unix)]
        assert_eq!(
            std::fs::metadata(&reserve_path).expect("reserve after receipt").len(),
            if fault.is_some() {
                0
            } else {
                super::super::delete_reserve::RESERVE_BYTES
            }
        );

        let rollback = root.join(transaction.to_string());
        assert!(rollback.join(DELETE_QUORUM_COMMITTED_FILE).is_file());

        let finalized = disk
            .try_finish_and_finalize_prepared_delete_local("recovery", "object", transaction, &journal, None)
            .await
            .expect("local finalize must succeed");
        assert!(finalized);
        #[cfg(unix)]
        assert_eq!(
            std::fs::metadata(&reserve_path).expect("replenished reserve").len(),
            super::super::delete_reserve::RESERVE_BYTES
        );
        assert!(!rollback.exists(), "rollback directory must be pruned");
        assert!(!root.join(data_dir.to_string()).exists(), "physical data_dir must be removed");
        assert!(!root.exists(), "empty object directory must be pruned");
    }

    /// An object on a disk whose delete log is on: inline, or with a data dir
    /// (whose fake part only cleanup may touch: rollback validates parts).
    #[cfg(unix)]
    async fn logged_delete_fixture(physical: bool) -> (tempfile::TempDir, LocalDisk, FileInfo, PathBuf, Option<Uuid>, Vec<u8>) {
        let (temp, mut disk, mut info, original) = fixture().await;
        let root = temp.path().join("recovery/object");
        if !physical {
            disk.delete_log = super::super::delete_log::DeleteLog::open(disk.io_root(), true).expect("delete log");
            assert!(disk.delete_log.is_some());
            return (temp, disk, info, root, None, original);
        }
        info.data = None;
        rustfs_utils::http::metadata_compat::remove_str(
            &mut info.metadata,
            rustfs_utils::http::metadata_compat::SUFFIX_INLINE_DATA,
        );
        let data_dir = Uuid::new_v4();
        info.data_dir = Some(data_dir);
        std::fs::create_dir_all(root.join(data_dir.to_string())).expect("data dir");
        std::fs::write(root.join(data_dir.to_string()).join("part.1"), b"physical-payload").expect("part");
        let mut meta = FileMeta::new();
        meta.add_version(info.clone()).expect("version");
        let original = meta.marshal_msg().expect("metadata");
        std::fs::write(root.join(STORAGE_FORMAT_FILE), &original).expect("xl.meta");
        disk.delete_log = super::super::delete_log::DeleteLog::open(disk.io_root(), true).expect("delete log");
        assert!(disk.delete_log.is_some());
        (temp, disk, info, root, Some(data_dir), original)
    }

    /// Drops the disk and its log as a crash would, then opens it again.
    #[cfg(unix)]
    async fn reopen_after_crash(temp: &tempfile::TempDir, disk: LocalDisk) -> LocalDisk {
        let log = Arc::downgrade(disk.delete_log.as_ref().expect("log"));
        drop(disk);
        // The checkpoint thread may hold the log for an instant.
        while log.upgrade().is_some() {
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        let endpoint = Endpoint::try_from(temp.path().to_str().expect("UTF-8 disk path")).expect("endpoint");
        let disk = LocalDisk::new(&endpoint, false).await.expect("reopen replays the delete log");
        assert!(disk.delete_log.is_none(), "the log stays off unless enabled");
        let log_dir = disk.io_root().join(RUSTFS_META_BUCKET).join("delete-log");
        assert_eq!(std::fs::read_dir(log_dir).expect("log dir").count(), 0, "replay empties the log");
        disk
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn delete_log_legacy_sync_retry_rebuilds_the_private_stage() {
        use std::os::unix::fs::MetadataExt as _;

        let _mode = durability_mode_override::set(DurabilityMode::Strict);
        let (_temp, disk, info, _) = fixture().await;
        let transaction = Uuid::new_v4();
        let destination = disk
            .io_get_object_path("recovery", "object")
            .expect("object directory")
            .join(transaction.to_string());
        let staging = disk.io_get_bucket_path(RUSTFS_META_TMP_BUCKET).expect("staging root");
        let first = Arc::new(std::sync::Mutex::new(None));
        let old_directory = Arc::clone(&first);
        let _fault = preparation_io_fault::install(&destination.join(PREPARED), move || {
            let first_stage = std::fs::read_dir(&staging)?
                .filter_map(std::result::Result::ok)
                .find(|entry| entry.file_name().to_string_lossy().starts_with("delete-prep-"))
                .expect("one private preparation");
            *old_directory.lock().expect("stage handle") = Some(std::fs::File::open(first_stage.path())?);
            Err(std::io::Error::from(ErrorKind::StorageFull))
        });
        let opts = DeleteOptions {
            recoverable_delete: true,
            ..Default::default()
        };
        assert_eq!(
            disk.try_fused_recoverable_delete_version("recovery", "object", &info, &opts, transaction, None)
                .await
                .expect("retry from a rewritten private stage"),
            Some(())
        );
        let guard = first.lock().expect("stage handle");
        let discarded = guard.as_ref().expect("first sync encountered the error");
        assert_ne!(
            discarded.metadata().expect("discarded stage metadata").ino(),
            std::fs::metadata(destination).expect("published directory").ino(),
            "the sync retry must publish a different, newly written stage"
        );
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[tokio::test]
    async fn delete_log_independent_batch_prepares_both_keys_in_one_durable_extent() {
        let _mode = durability_mode_override::set(DurabilityMode::Strict);
        let (temp, mut disk, _, original) = fixture().await;
        // The test deadline is shorter than the collection timeout. Only the
        // actual two-key width can close this group without waiting for a timer.
        disk.delete_log =
            super::super::delete_log::DeleteLog::open_with(disk.io_root(), true, 1 << 20, Duration::from_secs(10), None)
                .expect("open delete log");
        let second = temp.path().join("recovery/second");
        fs::create_dir(&second).await.expect("second key");
        fs::write(second.join(STORAGE_FORMAT_FILE), original)
            .await
            .expect("second metadata");
        let transaction = Uuid::new_v4();
        let keys = ["object", "second"];
        let groups = keys
            .into_iter()
            .map(|name| FileInfoVersions {
                name: name.to_owned(),
                versions: vec![FileInfo {
                    name: name.to_owned(),
                    ..request()
                }],
                ..Default::default()
            })
            .collect();
        let options = DeleteOptions {
            recoverable_delete: true,
            old_data_dir: Some(transaction),
            ..Default::default()
        };
        let errors = tokio::time::timeout(
            Duration::from_secs(5),
            disk.delete_versions_with_namespace_owner("recovery", groups, options, None),
        )
        .await
        .expect("both intents close the group");
        assert_eq!(errors, vec![None, None]);
        let log = disk.delete_log.as_ref().expect("enabled log");
        assert_eq!(log.syncs_for_test(), 2, "one record and one extent sync");
        for key in keys {
            let relative = Path::new("recovery").join(key);
            assert_eq!(log.state(transaction, &relative), Some(false));
            assert!(!temp.path().join(relative).join(STORAGE_FORMAT_FILE).exists());
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn delete_log_replay_waits_for_disk_slot_validation() {
        let temp = tempfile::tempdir().expect("temporary disk");
        let mut endpoint = Endpoint::try_from(temp.path().to_str().expect("UTF-8 disk path")).expect("endpoint");
        endpoint.set_idx = 0;
        endpoint.disk_idx = 1;

        let metadata = temp.path().join(RUSTFS_META_BUCKET);
        let log_dir = metadata.join("delete-log");
        std::fs::create_dir_all(&log_dir).expect("metadata directory");
        let leftover = log_dir.join("seg-0000000000000001.tmp");
        std::fs::write(&leftover, b"interrupted preallocation").expect("temporary segment");

        let mut format = crate::layout::format::FormatV3::new(1, 2);
        format.erasure.this = format.erasure.sets[0][0];
        std::fs::write(metadata.join(crate::disk::FORMAT_CONFIG_FILE), format.to_json().expect("disk format"))
            .expect("persist format");

        assert!(matches!(LocalDisk::new(&endpoint, false).await, Err(DiskError::InconsistentDisk)));
        assert!(leftover.is_file(), "wrong-slot disk must not be changed by replay");

        endpoint.disk_idx = 0;
        let _disk = LocalDisk::new(&endpoint, false).await.expect("correct disk slot");
        assert!(!leftover.exists(), "admitted disk must replay with the writer disabled");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn delete_log_finishes_after_fast_cleanup_waiter_is_cancelled() {
        use crate::disk::os::prepared_publication_test_hooks as hooks;

        let _mode = durability_mode_override::set(DurabilityMode::Strict);
        let (_temp, disk, info, root, _, _) = logged_delete_fixture(false).await;
        let transaction = Uuid::new_v4();
        let opts = DeleteOptions {
            recoverable_delete: true,
            ..Default::default()
        };
        assert_eq!(
            disk.try_fused_recoverable_delete_version("recovery", "object", &info, &opts, transaction, None)
                .await
                .expect("logged fused delete"),
            Some(())
        );
        let (journal, sole, target) = disk
            .try_publish_prepared_delete_local("recovery", "object", transaction, None)
            .await
            .expect("publish")
            .expect("committed delete");
        assert!(sole && target);

        let log = disk.delete_log.clone().expect("log");
        let relative = Path::new("recovery/object");
        assert_eq!(log.state(transaction, relative), Some(true));
        let syncs = log.syncs_for_test();
        let committed = disk
            .inspect_delete_transaction("recovery", "object", transaction)
            .await
            .expect("observe a durable COMMIT");
        assert_eq!(committed.state, DeleteRecoveryState::QuorumCommitted);
        assert_eq!(log.state(transaction, relative), Some(true));
        assert_eq!(log.syncs_for_test(), syncs);
        let rollback = disk
            .io_get_object_path("recovery", &format!("object/{transaction}"))
            .expect("rollback");
        let receipt = rollback.join(DELETE_QUORUM_COMMITTED_FILE);
        let (entered, reached) = tokio::sync::oneshot::channel();
        let (release, resumed) = std::sync::mpsc::channel::<()>();
        let _hook = hooks::install_at(hooks::Stage::Remove, &rollback.join(PREPARED), move || {
            let _ = entered.send(());
            let _ = resumed.recv();
        });
        let task = tokio::spawn(async move {
            disk.try_finish_and_finalize_prepared_delete_local("recovery", "object", transaction, &journal, None)
                .await
        });
        tokio::time::timeout(Duration::from_secs(5), reached)
            .await
            .expect("cleanup reaches the blocking worker")
            .expect("cleanup unlink hook");
        task.abort();
        assert!(task.await.expect_err("finalizer waiter is cancelled").is_cancelled());
        release.send(()).expect("let blocking cleanup finish");
        let _drained =
            tokio::time::timeout(Duration::from_secs(5), os::acquire_namespace_mutation_lease_with_owner(&receipt, None))
                .await
                .expect("cancelled worker releases its namespace lease");

        assert!(!root.exists(), "physical cleanup finished");
        assert_eq!(log.state(transaction, relative), None, "finished delete must be eligible for checkpoint");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn delete_log_inspection_rejects_a_visible_receipt_after_commit_sync_failure() {
        let _mode = durability_mode_override::set(DurabilityMode::Strict);
        let (_temp, disk, info, root, _, _) = logged_delete_fixture(false).await;
        let transaction = Uuid::new_v4();
        let opts = DeleteOptions {
            recoverable_delete: true,
            ..Default::default()
        };
        let fused = disk
            .try_fused_recoverable_delete_version("recovery", "object", &info, &opts, transaction, None)
            .await;
        assert_eq!(fused.expect("logged fused delete"), Some(()));

        let log = disk.delete_log.as_ref().expect("log");
        log.fail_next_sync_for_test();
        assert!(
            disk.try_publish_prepared_delete_local("recovery", "object", transaction, None)
                .await
                .is_err()
        );
        assert!(
            root.join(transaction.to_string())
                .join(DELETE_QUORUM_COMMITTED_FILE)
                .is_file()
        );

        let syncs = log.syncs_for_test();
        assert!(
            disk.inspect_delete_transaction("recovery", "object", transaction)
                .await
                .is_err(),
            "a receipt alone cannot certify an unsuccessful WAL commit"
        );
        assert!(
            disk.inspect_delete_transaction_bounded("recovery", "object", Uuid::new_v4(), 256)
                .await
                .is_err(),
            "a different transaction cannot infer clean absence from the same key"
        );
        assert_eq!(log.syncs_for_test(), syncs);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn delete_log_prepare_failure_leaves_only_owned_recovery_evidence() {
        if ran_in_fresh_process("delete_log_prepare_failure_leaves_only_owned_recovery_evidence") {
            return;
        }

        let _mode = durability_mode_override::set(DurabilityMode::Strict);
        for fail_after_publication in [false, true] {
            let (temp, disk, info, root, data_dir, original) = logged_delete_fixture(true).await;
            let transaction = Uuid::new_v4();
            let opts = DeleteOptions {
                recoverable_delete: true,
                ..Default::default()
            };
            let object = disk.io_get_object_path("recovery", "object").expect("object path");
            let fault_path = if fail_after_publication {
                object
                    .join(data_dir.expect("shard directory").to_string())
                    .join(format!("{RESERVED_DELETE_DATA_DIR_MARKER_PREFIX}{transaction}"))
            } else {
                object.join(transaction.to_string())
            };
            let _fault = preparation_io_fault::install(&fault_path, || Err(std::io::Error::from(ErrorKind::PermissionDenied)));
            assert!(
                disk.try_fused_recoverable_delete_version("recovery", "object", &info, &opts, transaction, None)
                    .await
                    .is_err()
            );
            let log = disk.delete_log.as_ref().expect("log enabled");
            assert_eq!(log.state(transaction, Path::new("recovery/object")), None);
            assert_eq!(std::fs::read(root.join(STORAGE_FORMAT_FILE)).expect("original metadata"), original);
            let rollback = root.join(transaction.to_string());
            assert_eq!(rollback.join(PREPARED).exists(), fail_after_publication);

            let disk = reopen_after_crash(&temp, disk).await;
            assert_eq!(std::fs::read(root.join(STORAGE_FORMAT_FILE)).expect("metadata after replay"), original);
            assert_eq!(rollback.exists(), fail_after_publication);
            if fail_after_publication {
                let inspected = disk
                    .inspect_delete_transaction("recovery", "object", transaction)
                    .await
                    .expect("prepared evidence");
                assert_eq!(inspected.state, DeleteRecoveryState::NewPrepared);
            }
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn delete_log_replay_restores_the_protocol_state_that_unsynced_mutations_lost() {
        let _mode = durability_mode_override::set(DurabilityMode::Strict);
        for stage in ["intent", "intent-torn", "commit", "legacy-receipt", "torn-receipt", "done"] {
            let (temp, disk, info, root, data_dir, original) =
                logged_delete_fixture(!matches!(stage, "intent" | "intent-torn")).await;
            let transaction = Uuid::new_v4();
            let opts = DeleteOptions {
                recoverable_delete: true,
                ..Default::default()
            };
            let fused = disk
                .try_fused_recoverable_delete_version("recovery", "object", &info, &opts, transaction, None)
                .await
                .expect("logged fused delete");
            assert_eq!(fused, Some(()));
            let log = disk.delete_log.clone().expect("log");
            assert_eq!(
                log.state(transaction, Path::new("recovery/object")),
                Some(false),
                "INTENT logged before the mutations"
            );
            assert!(!root.join(STORAGE_FORMAT_FILE).exists());
            let mut journal = None;
            if matches!(stage, "commit" | "torn-receipt" | "done") {
                let (published, sole, target) = disk
                    .try_publish_prepared_delete_local("recovery", "object", transaction, None)
                    .await
                    .expect("publish")
                    .expect("published");
                assert!(sole && target);
                assert_eq!(
                    log.state(transaction, Path::new("recovery/object")),
                    Some(true),
                    "COMMIT logged with the receipt"
                );
                journal = Some(published);
            }
            if stage == "done" {
                let journal = journal.as_ref().expect("journal");
                assert!(
                    disk.try_finish_and_finalize_prepared_delete_local("recovery", "object", transaction, journal, None)
                        .await
                        .expect("finalize")
                );
                assert_eq!(log.state(transaction, Path::new("recovery/object")), None);
                assert!(!root.exists());
            }
            drop(log);

            // Power loss: none of the unsynced namespace changes reached the disk.
            let rollback = root.join(transaction.to_string());
            let legacy_prepared =
                (stage == "legacy-receipt").then(|| std::fs::read(rollback.join(PREPARED)).expect("prepared journal"));
            let _ = std::fs::remove_dir_all(&rollback);
            std::fs::create_dir_all(&root).expect("object dir");
            if let Some(bytes) = &legacy_prepared {
                std::fs::create_dir(&rollback).expect("legacy receipt directory");
                std::fs::write(rollback.join(DELETE_QUORUM_COMMITTED_FILE), bytes).expect("legacy receipt");
            }
            if matches!(stage, "intent-torn" | "torn-receipt") {
                std::fs::create_dir(&rollback).expect("torn receipt directory");
                for name in [PREPARED, STORAGE_FORMAT_FILE_BACKUP, DELETE_QUORUM_COMMITTED_FILE] {
                    std::fs::write(rollback.join(name), b"partial write").expect("torn journal file");
                }
            }
            if let Some(data_dir) = data_dir {
                let data_path = root.join(data_dir.to_string());
                std::fs::create_dir_all(&data_path).expect("data dir");
                std::fs::write(data_path.join("part.1"), b"physical-payload").expect("part");
                for prefix in [RESERVED_DELETE_DATA_DIR_MARKER_PREFIX, RECOVERY_DELETE_DATA_DIR_MARKER_PREFIX] {
                    let _ = std::fs::remove_file(data_path.join(format!("{prefix}{transaction}")));
                }
            }
            std::fs::write(root.join(STORAGE_FORMAT_FILE), &original).expect("xl.meta");
            let nested = data_dir.map(|data_dir| root.join(data_dir.to_string()).join("independent-child"));
            if stage == "done" {
                let nested = nested.as_ref().expect("child prefix");
                std::fs::create_dir_all(nested).expect("nested key");
                std::fs::write(nested.join(STORAGE_FORMAT_FILE), b"child metadata").expect("nested metadata");
            }
            let disk = reopen_after_crash(&temp, disk).await;

            match stage {
                "intent" | "intent-torn" => {
                    // The prepared journal is back exactly; the set decides.
                    let prepared: DeleteRecoveryJournal =
                        serde_json::from_slice(&std::fs::read(rollback.join(PREPARED)).expect("PREPARED")).expect("journal");
                    assert_eq!(prepared.transaction, transaction);
                    assert_eq!(std::fs::read(rollback.join(STORAGE_FORMAT_FILE_BACKUP)).expect("backup"), original);
                    assert!(!rollback.join(DELETE_QUORUM_COMMITTED_FILE).exists());
                    let inspected = disk
                        .inspect_delete_transaction("recovery", "object", transaction)
                        .await
                        .expect("inspect");
                    assert_eq!(inspected.state, DeleteRecoveryState::NewPrepared);
                    assert!(
                        disk.rollback_prepared_delete("recovery", "object", transaction, None)
                            .await
                            .expect("rollback")
                    );
                    assert_eq!(std::fs::read(root.join(STORAGE_FORMAT_FILE)).expect("restored"), original);
                    assert!(!rollback.exists());
                }
                "commit" | "legacy-receipt" | "torn-receipt" => {
                    let data_path = root.join(data_dir.expect("data dir").to_string());
                    assert!(
                        data_path
                            .join(format!("{RESERVED_DELETE_DATA_DIR_MARKER_PREFIX}{transaction}"))
                            .is_file()
                    );
                    // The decision survives: the original metadata stays gone.
                    assert!(!root.join(STORAGE_FORMAT_FILE).exists(), "a committed delete never comes back");
                    assert!(rollback.join(DELETE_QUORUM_COMMITTED_FILE).is_file());
                    let inspected = disk
                        .inspect_delete_transaction("recovery", "object", transaction)
                        .await
                        .expect("inspect");
                    assert_eq!(inspected.state, DeleteRecoveryState::QuorumCommitted);
                    let journal = journal.unwrap_or_else(|| {
                        serde_json::from_slice(legacy_prepared.as_deref().expect("legacy proof")).expect("journal")
                    });
                    assert!(
                        disk.try_finish_and_finalize_prepared_delete_local("recovery", "object", transaction, &journal, None)
                            .await
                            .expect("finalize")
                    );
                    assert!(!root.exists());
                }
                _ => {
                    let nested = nested.as_ref().expect("child prefix");
                    assert!(!root.join(STORAGE_FORMAT_FILE).exists());
                    assert!(rollback.join(DELETE_QUORUM_COMMITTED_FILE).is_file());
                    assert!(
                        disk.try_finish_and_finalize_prepared_delete_local(
                            "recovery",
                            "object",
                            transaction,
                            journal.as_ref().expect("journal"),
                            None,
                        )
                        .await
                        .expect("finalize through legacy cleanup")
                    );
                    assert_eq!(
                        std::fs::read(nested.join(STORAGE_FORMAT_FILE)).expect("child survives"),
                        b"child metadata"
                    );
                }
            }
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn delete_log_volume_handover_preserves_same_name_recreated_bucket() {
        let _mode = durability_mode_override::set(DurabilityMode::Strict);
        for complete_cleanup in [false, true] {
            let (temp, disk, info, root, _, original) = logged_delete_fixture(false).await;
            let transaction = Uuid::new_v4();
            let opts = DeleteOptions {
                recoverable_delete: true,
                ..Default::default()
            };
            assert_eq!(
                disk.try_fused_recoverable_delete_version("recovery", "object", &info, &opts, transaction, None)
                    .await
                    .expect("logged fused delete"),
                Some(())
            );
            let (journal, sole, target) = disk
                .try_publish_prepared_delete_local("recovery", "object", transaction, None)
                .await
                .expect("publish")
                .expect("published");
            assert!(sole && target);
            if complete_cleanup {
                assert!(
                    disk.try_finish_and_finalize_prepared_delete_local("recovery", "object", transaction, &journal, None)
                        .await
                        .expect("finalize")
                );
            }
            disk.delete_volume("recovery", true).await.expect("remove old bucket");
            std::fs::create_dir_all(&root).expect("recreate same-name bucket and object");
            std::fs::write(root.join(STORAGE_FORMAT_FILE), &original).expect("write byte-identical metadata");
            let _disk = reopen_after_crash(&temp, disk).await;
            assert_eq!(std::fs::read(root.join(STORAGE_FORMAT_FILE)).expect("new object"), original);
            assert!(!root.join(transaction.to_string()).exists(), "no old transaction may survive");
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn delete_log_hands_a_delete_over_before_another_metadata_mutation() {
        let _mode = durability_mode_override::set(DurabilityMode::Strict);
        let (temp, disk, info, root, _, original) = logged_delete_fixture(false).await;
        let transaction = Uuid::new_v4();
        let opts = DeleteOptions {
            recoverable_delete: true,
            ..Default::default()
        };
        let fused = disk
            .try_fused_recoverable_delete_version("recovery", "object", &info, &opts, transaction, None)
            .await
            .expect("logged fused delete");
        assert_eq!(fused, Some(()));
        let log = disk.delete_log.clone().expect("log");
        assert_eq!(log.state(transaction, Path::new("recovery/object")), Some(false));
        let syncs = log.syncs_for_test();
        let root_slot = crate::disk::dir_listing_cache::directory_slot(disk.io_root()).expect("registered disk root");
        let before = crate::disk::dir_listing_cache::observe(root_slot);
        let inspected = disk
            .inspect_delete_transaction("recovery", "object", transaction)
            .await
            .expect("inspect prepared delete");
        assert_eq!(inspected.state, DeleteRecoveryState::NewPrepared);
        let bounded = disk
            .inspect_delete_transaction_bounded("recovery", "object", transaction, 256)
            .await
            .expect("bounded inspection of prepared delete");
        assert_eq!(bounded.inspection, inspected);
        assert_eq!(log.state(transaction, Path::new("recovery/object")), Some(false));
        assert_eq!(log.syncs_for_test(), syncs, "inspection must not hand the transaction over");
        assert_eq!(
            crate::disk::dir_listing_cache::observe(root_slot),
            before,
            "read-only recovery must not invalidate ancestor listings"
        );

        // Settlement takes the mutating lease and persists the handover
        // before acting on the same inspection fingerprint.
        disk.delete_recovery_settle(
            "recovery",
            "object",
            transaction,
            inspected.fingerprint,
            DeleteRecoveryAction::Rollback,
            None,
        )
        .await
        .expect("rollback");
        assert_ne!(
            crate::disk::dir_listing_cache::observe(root_slot).0,
            before.0,
            "settlement must invalidate affected ancestor listings"
        );
        assert_eq!(log.state(transaction, Path::new("recovery/object")), None, "handed over");
        assert_eq!(std::fs::read(root.join(STORAGE_FORMAT_FILE)).expect("restored"), original);
        drop(log);
        // Replay ignores a handed-over delete, even with its journal gone.
        let disk = reopen_after_crash(&temp, disk).await;
        assert!(!root.join(transaction.to_string()).exists());
        assert_eq!(std::fs::read(root.join(STORAGE_FORMAT_FILE)).expect("metadata"), original);
        drop(disk);
    }

    #[cfg(all(any(test, feature = "test-util"), not(windows)))]
    #[tokio::test]
    async fn delete_recovery_receipt_formatting_and_post_finished_unlink_interruption() {
        let (_temp, disk, info, _) = fixture().await;
        let root = disk.io_get_object_path("recovery", "object").expect("object path");

        let mut v1 = info.clone();
        v1.version_id = Some(Uuid::new_v4());
        let mut v2 = info.clone();
        v2.version_id = Some(Uuid::new_v4());
        let mut meta = FileMeta::new();
        meta.add_version(v1.clone()).expect("add v1");
        meta.add_version(v2.clone()).expect("add v2");
        fs::write(root.join(STORAGE_FORMAT_FILE), meta.marshal_msg().expect("marshal meta"))
            .await
            .expect("write xl.meta");

        let mut rev_info = v1.clone();
        rev_info
            .metadata
            .extend([("x-amz-meta-z".into(), "1".into()), ("x-amz-meta-a".into(), "2".into())]);
        let mut fwd_info = v1.clone();
        fwd_info
            .metadata
            .extend([("x-amz-meta-a".into(), "2".into()), ("x-amz-meta-z".into(), "1".into())]);
        assert_eq!(
            generation(rev_info).expect("rev").metadata_digest,
            generation(fwd_info).expect("fwd").metadata_digest
        );

        let transaction = Uuid::new_v4();
        let opts = DeleteOptions {
            recoverable_delete: true,
            ..Default::default()
        };
        assert_eq!(
            disk.try_fused_recoverable_delete_version("recovery", "object", &v2, &opts, transaction, None)
                .await
                .expect("fused versioned delete preparation"),
            Some(())
        );
        let (journal, sole_transaction, target_satisfied) = disk
            .try_publish_prepared_delete_local("recovery", "object", transaction, None)
            .await
            .expect("local publish")
            .expect("versioned target satisfied");
        assert!(sole_transaction && target_satisfied && journal.target_digest.is_some());

        let rollback = root.join(transaction.to_string());
        // Real finalizer failure at the second fsync_dir_std(&rollback) (after [TARGET, PREPARED, FINISHED] unlink)
        // must leave a durable finished=true receipt that inspects as CommitFinished.
        let rollback_for_hook = rollback.clone();
        let _hook = os::prepared_publication_test_hooks::install_at(
            os::prepared_publication_test_hooks::Stage::Remove,
            &rollback.join(FINISHED),
            move || {
                os::fsync_dir_recorder::set_failure(&rollback_for_hook, std::io::ErrorKind::Other);
            },
        );
        assert!(
            disk.try_finish_and_finalize_prepared_delete_local("recovery", "object", transaction, &journal, None)
                .await
                .is_err()
        );
        assert!(!rollback.join(FINISHED).exists());
        assert_eq!(
            disk.inspect_delete_transaction("recovery", "object", transaction)
                .await
                .expect("post-FINISHED-unlink failure")
                .state,
            DeleteRecoveryState::CommitFinished
        );
        assert!(
            disk.try_finish_and_finalize_prepared_delete_local("recovery", "object", transaction, &journal, None)
                .await
                .expect("finalize")
        );
        assert!(!rollback.exists());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn delete_recovery_stage2_hardlinks_prepared_journal_and_falls_back_on_conflict() {
        use std::os::unix::fs::MetadataExt;

        let _strict = durability_mode_override::set(DurabilityMode::Strict);
        let (_temp, disk, info, _) = fixture().await;
        let root = disk.io_get_object_path("recovery", "object").expect("object path");
        let opts = DeleteOptions {
            recoverable_delete: true,
            ..Default::default()
        };

        #[cfg(target_os = "linux")]
        {
            let proc_vol = format!("{}/recovery", disk.io_root().display());
            assert!(matches!(
                disk.delete_version(&proc_vol, "object", info.clone(), false, opts.clone())
                    .await,
                Err(DiskError::InvalidPath)
            ));
        }

        let tx1 = Uuid::new_v4();
        assert_eq!(
            disk.try_fused_recoverable_delete_version("recovery", "object", &info, &opts, tx1, None)
                .await
                .expect("fused prepare tx1"),
            Some(())
        );
        let (journal1, sole1, satisfied1) = disk
            .try_publish_prepared_delete_local("recovery", "object", tx1, None)
            .await
            .expect("publish tx1")
            .expect("tx1 satisfied");
        assert!(sole1 && satisfied1);

        let rollback1 = root.join(tx1.to_string());
        assert!(
            os::fsync_dir_recorder::was_fsynced(&rollback1),
            "strict Stage 2 hardlink must fsync rollback directory"
        );
        let prep_meta1 = std::fs::metadata(rollback1.join(PREPARED)).expect("prepared metadata");
        let rec_meta1 = std::fs::metadata(rollback1.join(DELETE_QUORUM_COMMITTED_FILE)).expect("receipt metadata");
        assert_eq!(
            (prep_meta1.dev(), prep_meta1.ino()),
            (rec_meta1.dev(), rec_meta1.ino()),
            "Stage 2 fast path must hardlink PREPARED to DELETE_QUORUM_COMMITTED_FILE"
        );
        let raw_receipt1 = std::fs::read(rollback1.join(DELETE_QUORUM_COMMITTED_FILE)).expect("read bare receipt");
        let parsed_bare = parse_commit_receipt(&raw_receipt1).expect("parse bare journal receipt");
        assert!(!parsed_bare.finished && parsed_bare.journal == journal1);
        let wrapped_true = format_commit_receipt_bytes(&raw_receipt1, true);
        let parsed_wrapped = parse_commit_receipt(&wrapped_true).expect("parse wrapped finished receipt");
        assert!(parsed_wrapped.finished && parsed_wrapped.journal == journal1);
        assert!(matches!(parse_commit_receipt(b"{\"invalid\":1}"), Err(DiskError::FileCorrupt)));
        assert_eq!(
            disk.inspect_delete_transaction("recovery", "object", tx1)
                .await
                .expect("inspect QuorumCommitted")
                .state,
            DeleteRecoveryState::QuorumCommitted
        );

        // Verify DiscoverySession::advance_bounded (:212) extracts the bound logical key ("directory/")
        // from a bare-journal receipt when PREPARED is absent (physical dir name is "directory").
        let dir_root = disk.io_get_object_path("recovery", "directory/").expect("dir key path");
        let mut dir_info = info.clone();
        dir_info.name = "directory/".to_owned();
        let mut dir_meta = FileMeta::new();
        dir_meta.add_version(dir_info.clone()).expect("add dir version");
        fs::create_dir_all(&dir_root).await.expect("create dir_root");
        fs::write(dir_root.join(STORAGE_FORMAT_FILE), dir_meta.marshal_msg().expect("marshal dir meta"))
            .await
            .expect("write dir xl.meta");
        let tx_dir = Uuid::new_v4();
        assert_eq!(
            disk.try_fused_recoverable_delete_version("recovery", "directory/", &dir_info, &opts, tx_dir, None)
                .await
                .expect("fused prepare tx_dir"),
            Some(())
        );
        let (journal_dir, _, _) = disk
            .try_publish_prepared_delete_local("recovery", "directory/", tx_dir, None)
            .await
            .expect("publish tx_dir")
            .expect("tx_dir satisfied");
        let rollback_dir = dir_root.join(tx_dir.to_string());
        fs::remove_file(rollback_dir.join(PREPARED))
            .await
            .expect("unlink dir PREPARED");
        fs::remove_file(rollback_dir.join(STORAGE_FORMAT_FILE_BACKUP))
            .await
            .expect("unlink dir backup");
        let discovered_dir = disk
            .discover_delete_transactions("recovery", None, None, 16)
            .await
            .expect("bucket-wide discovery of directory/ bare-journal receipt");
        assert!(
            discovered_dir
                .transactions
                .iter()
                .any(|id| id.object == "directory/" && id.transaction == tx_dir),
            "DiscoverySession must parse logical key 'directory/' from bare-journal receipt"
        );
        let scoped = disk
            .discover_delete_prefix_transactions("recovery", "directory/", None, 16)
            .await
            .expect("prefix discovery of directory/ bare-journal receipt");
        assert!(
            scoped
                .transactions
                .iter()
                .any(|id| id.object == "directory/" && id.transaction == tx_dir)
        );
        assert!(
            disk.try_finish_and_finalize_prepared_delete_local("recovery", "directory/", tx_dir, &journal_dir, None)
                .await
                .expect("finalize tx_dir")
        );

        // Removing PREPARED and backup while retaining the bare-journal receipt infers CommitFinished
        // and exercises all bare-journal parse_commit_receipt sites (bucket-wide discovery + predecessor scans).
        fs::remove_file(rollback1.join(PREPARED)).await.expect("unlink PREPARED");
        fs::remove_file(rollback1.join(STORAGE_FORMAT_FILE_BACKUP))
            .await
            .expect("unlink backup");
        assert_eq!(
            disk.inspect_delete_transaction("recovery", "object", tx1)
                .await
                .expect("inspect CommitFinished from bare-journal receipt")
                .state,
            DeleteRecoveryState::CommitFinished
        );
        let discovered_bucket = disk
            .discover_delete_transactions("recovery", None, None, 16)
            .await
            .expect("bucket-wide discovery of bare-journal receipt");
        assert!(discovered_bucket.transactions.iter().any(|id| id.transaction == tx1));
        let preds = disk
            .delete_recovery_predecessors("recovery", "object", Uuid::new_v4(), None, None)
            .await
            .expect("predecessor scan of bare-journal receipt");
        assert_eq!(preds, vec![tx1]);

        // Re-create xl.meta while tx1's bare-journal receipt is still present so Stage 1's predecessor scan
        // parses tx1's bare-journal receipt, and pre-populate tx2's receipt before Stage 2 to force EEXIST fallback.
        let mut meta = FileMeta::new();
        meta.add_version(info.clone()).expect("add version");
        fs::create_dir_all(&root).await.expect("recreate object dir");
        fs::write(root.join(STORAGE_FORMAT_FILE), meta.marshal_msg().expect("marshal meta"))
            .await
            .expect("write xl.meta");

        let tx2 = Uuid::new_v4();
        assert_eq!(
            disk.try_fused_recoverable_delete_version("recovery", "object", &info, &opts, tx2, None)
                .await
                .expect("fused prepare tx2"),
            Some(())
        );
        let rollback2 = root.join(tx2.to_string());
        fs::write(rollback2.join(DELETE_QUORUM_COMMITTED_FILE), b"stale")
            .await
            .expect("pre-create conflicting receipt");
        let (journal2, sole2, satisfied2) = disk
            .try_publish_prepared_delete_local("recovery", "object", tx2, None)
            .await
            .expect("publish tx2 fallback")
            .expect("tx2 satisfied");
        assert!(!sole2 && satisfied2);
        assert_eq!(journal2.predecessors, vec![tx1]);
        let prep_meta2 = std::fs::metadata(rollback2.join(PREPARED)).expect("prepared2 metadata");
        let rec_meta2 = std::fs::metadata(rollback2.join(DELETE_QUORUM_COMMITTED_FILE)).expect("receipt2 metadata");
        assert_ne!(
            (prep_meta2.dev(), prep_meta2.ino()),
            (rec_meta2.dev(), rec_meta2.ino()),
            "EEXIST fallback must replace receipt with a distinct wrapper inode"
        );
        assert!(
            disk.try_finish_and_finalize_prepared_delete_local("recovery", "object", tx1, &journal1, None)
                .await
                .expect("finalize tx1")
        );
        assert!(
            disk.try_finish_and_finalize_prepared_delete_local("recovery", "object", tx2, &journal2, None)
                .await
                .expect("finalize tx2")
        );

        // Prepare tx3 under Relaxed (`prepared_synced == false`), then escalate to Strict before Stage 2:
        // Stage 2 must not hardlink the unsynced PREPARED inode and must instead write a fresh synced receipt.
        fs::create_dir_all(&root).await.expect("recreate object dir for tx3");
        fs::write(root.join(STORAGE_FORMAT_FILE), meta.marshal_msg().expect("marshal meta"))
            .await
            .expect("write xl.meta for tx3");
        drop(_strict);
        let tx3 = Uuid::new_v4();
        {
            let _relaxed = durability_mode_override::set(DurabilityMode::Relaxed);
            assert_eq!(
                disk.try_fused_recoverable_delete_version("recovery", "object", &info, &opts, tx3, None)
                    .await
                    .expect("fused prepare tx3 relaxed"),
                Some(())
            );
        }
        let _strict_again = durability_mode_override::set(DurabilityMode::Strict);
        let (journal3, sole3, satisfied3) = disk
            .try_publish_prepared_delete_local("recovery", "object", tx3, None)
            .await
            .expect("publish tx3 escalated to strict")
            .expect("tx3 satisfied");
        assert!(sole3 && satisfied3);
        let rollback3 = root.join(tx3.to_string());
        let prep_meta3 = std::fs::metadata(rollback3.join(PREPARED)).expect("prepared3 metadata");
        let rec_meta3 = std::fs::metadata(rollback3.join(DELETE_QUORUM_COMMITTED_FILE)).expect("receipt3 metadata");
        assert_ne!(
            (prep_meta3.dev(), prep_meta3.ino()),
            (rec_meta3.dev(), rec_meta3.ino()),
            "unsynced Stage 1 preparation must not be hardlinked when Stage 2 requires sync"
        );
        assert!(
            disk.try_finish_and_finalize_prepared_delete_local("recovery", "object", tx3, &journal3, None)
                .await
                .expect("finalize tx3")
        );
        drop(_strict_again);

        // Prepare and publish tx4 under Relaxed (`!sync`): Stage 2 must hardlink PREPARED without directory fsync.
        fs::create_dir_all(&root).await.expect("recreate object dir for tx4");
        fs::write(root.join(STORAGE_FORMAT_FILE), meta.marshal_msg().expect("marshal meta"))
            .await
            .expect("write xl.meta for tx4");
        let tx4 = Uuid::new_v4();
        {
            let _relaxed = durability_mode_override::set(DurabilityMode::Relaxed);
            assert_eq!(
                disk.try_fused_recoverable_delete_version("recovery", "object", &info, &opts, tx4, None)
                    .await
                    .expect("fused prepare tx4 relaxed"),
                Some(())
            );
            let (journal4, sole4, satisfied4) = disk
                .try_publish_prepared_delete_local("recovery", "object", tx4, None)
                .await
                .expect("publish tx4 relaxed")
                .expect("tx4 satisfied");
            assert!(sole4 && satisfied4);
            let rollback4 = root.join(tx4.to_string());
            assert!(
                !os::fsync_dir_recorder::was_fsynced(&rollback4),
                "relaxed Stage 2 hardlink must not fsync rollback directory"
            );
            let prep_meta4 = std::fs::metadata(rollback4.join(PREPARED)).expect("prepared4 metadata");
            let rec_meta4 = std::fs::metadata(rollback4.join(DELETE_QUORUM_COMMITTED_FILE)).expect("receipt4 metadata");
            assert_eq!(
                (prep_meta4.dev(), prep_meta4.ino()),
                (rec_meta4.dev(), rec_meta4.ino()),
                "relaxed Stage 2 must hardlink PREPARED to DELETE_QUORUM_COMMITTED_FILE"
            );
            assert!(
                disk.try_finish_and_finalize_prepared_delete_local("recovery", "object", tx4, &journal4, None)
                    .await
                    .expect("finalize tx4")
            );
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn delete_version_preopened_dir_rejects_symlinks_and_reuses_lock_handles() {
        use std::os::unix::fs::symlink;

        let (temp, disk, info, _) = fixture().await;
        let opts = DeleteOptions {
            old_data_dir: Some(Uuid::new_v4()),
            recoverable_delete: true,
            ..Default::default()
        };

        // 1. Leaf symlink at `<bucket>/<object>` pointing to an existing directory must return InvalidPath
        // on both the fused and non-fused paths.
        let outside = tempfile::tempdir().expect("outside target dir");
        let sentinel = outside.path().join("xl.meta");
        fs::write(&sentinel, b"outside-sentinel").await.expect("write sentinel");
        let symlink_obj_path = temp.path().join("recovery").join("symlink-leaf");
        symlink(outside.path(), &symlink_obj_path).expect("create leaf symlink");
        for check_opts in [opts.clone(), DeleteOptions::default()] {
            assert_eq!(
                disk.delete_version("recovery", "symlink-leaf", info.clone(), false, check_opts)
                    .await
                    .expect_err("leaf symlink must be rejected"),
                DiskError::InvalidPath
            );
        }
        assert_eq!(fs::read(&sentinel).await.expect("sentinel must survive"), b"outside-sentinel");

        // 2. Dangling leaf symlink at `<bucket>/<object>` must return InvalidPath.
        let dangling_obj_path = temp.path().join("recovery").join("dangling-leaf");
        symlink(outside.path().join("nonexistent-target"), &dangling_obj_path).expect("create dangling symlink");
        assert_eq!(
            disk.delete_version("recovery", "dangling-leaf", info.clone(), false, opts.clone())
                .await
                .expect_err("dangling leaf symlink must be rejected"),
            DiskError::InvalidPath
        );

        // 3. Symlinked bucket directory `<bucket>` must return InvalidPath.
        let symlink_bucket_path = temp.path().join("symlink-bucket");
        symlink(outside.path(), &symlink_bucket_path).expect("create bucket symlink");
        assert_eq!(
            disk.delete_version("symlink-bucket", "object", info.clone(), false, opts.clone())
                .await
                .expect_err("symlinked bucket must be rejected"),
            DiskError::InvalidPath
        );

        // 4. Regular file at `<bucket>/<object>` must fall back cleanly to FileAccessDenied (ENOTDIR on xl.meta).
        let regular_obj_path = temp.path().join("recovery").join("regular-file-obj");
        fs::write(&regular_obj_path, b"not-a-directory")
            .await
            .expect("create regular file at object path");
        assert_eq!(
            disk.delete_version("recovery", "regular-file-obj", info.clone(), false, opts.clone())
                .await
                .expect_err("regular file at object path must fail with FileAccessDenied"),
            DiskError::FileAccessDenied
        );

        // 5. Missing object at `<bucket>/<object>` must return FileVersionNotFound (when version_id is Some)
        // and FileNotFound (when version_id is None).
        assert_eq!(
            disk.delete_version("recovery", "missing-object-key", info.clone(), false, opts.clone())
                .await
                .expect_err("missing versioned object must fail with FileVersionNotFound"),
            DiskError::FileVersionNotFound
        );
        let mut unversioned_info = info.clone();
        unversioned_info.version_id = None;
        assert_eq!(
            disk.delete_version("recovery", "missing-object-key", unversioned_info, false, opts.clone())
                .await
                .expect_err("missing unversioned object must fail with FileNotFound"),
            DiskError::FileNotFound
        );

        // 6. Verify Stage 1 -> Stage 2 -> Stage 3 receipt entries preserve exact lock handle identity.
        let tx = Uuid::new_v4();
        let stage1_opts = DeleteOptions {
            old_data_dir: Some(tx),
            recoverable_delete: true,
            ..Default::default()
        };
        disk.delete_version("recovery", "object", info.clone(), false, stage1_opts)
            .await
            .expect("Stage 1 via delete_version must succeed");
        let tx_open_path = disk
            .io_get_object_open_path("recovery", "object")
            .expect("open path")
            .join(tx.to_string());
        let prepared_entry = take_prepared_delete_receipt(&tx_open_path).expect("Stage 1 must cache prepared receipt");
        let object_path = disk.get_object_path("recovery", "object").expect("object path");
        let expected_meta_lock = os::lookup_metadata_mutation_lock(&object_path);
        let expected_vol_lock = os::disk_volume_mutation_lock(&disk.root, "recovery");
        assert!(
            prepared_entry.metadata_lock.ptr_eq(&expected_meta_lock),
            "cached prepared metadata_lock must match registry lock"
        );
        assert!(
            Arc::ptr_eq(&prepared_entry.volume_lock, &expected_vol_lock),
            "cached prepared volume_lock must match registry lock"
        );
        put_prepared_delete_receipt(&tx_open_path, prepared_entry);

        let (journal, _, _) = disk
            .try_publish_prepared_delete_local("recovery", "object", tx, None)
            .await
            .expect("Stage 2 publish must succeed")
            .expect("Stage 2 must return journal");
        let published_entry = take_published_delete_receipt(&tx_open_path).expect("Stage 2 must cache published receipt");
        let receipt_path = disk
            .io_get_object_path("recovery", "object")
            .expect("io object path")
            .join(tx.to_string())
            .join(DELETE_QUORUM_COMMITTED_FILE);
        let expected_ns_lock = os::lookup_namespace_mutation_lock(&receipt_path);
        assert!(
            published_entry.metadata_lock.ptr_eq(&expected_meta_lock),
            "cached published metadata_lock must match registry lock"
        );
        assert!(
            Arc::ptr_eq(&published_entry.volume_lock, &expected_vol_lock),
            "cached published volume_lock must match registry lock"
        );
        assert!(
            published_entry.receipt_namespace_lock.ptr_eq(&expected_ns_lock),
            "cached published receipt_namespace_lock must match registry lock"
        );
        let path_lease = os::acquire_namespace_mutation_lease_with_owner(&receipt_path, None).await;
        assert!(
            Arc::ptr_eq(&disk.blocking_queue, &path_lease.blocking_queue_for_test()),
            "disk.blocking_queue must match path-resolved blocking queue for receipt_path"
        );
        drop(path_lease);
        put_published_delete_receipt(&tx_open_path, published_entry);

        assert!(
            disk.try_finish_and_finalize_prepared_delete_local("recovery", "object", tx, &journal, None)
                .await
                .expect("Stage 3 finalize must succeed")
        );
    }

    #[test]
    fn read_stream_with_stack_fast_path_and_child_helper_fallbacks() {
        struct ScriptedReader<'a> {
            data: &'a [u8],
            pos: usize,
            max_chunk: usize,
            interrupt_every: usize,
            calls: usize,
        }

        impl std::io::Read for ScriptedReader<'_> {
            fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
                self.calls += 1;
                if self.interrupt_every > 0 && self.calls.is_multiple_of(self.interrupt_every) {
                    return Err(std::io::Error::new(ErrorKind::Interrupted, "simulated EINTR"));
                }
                if self.pos >= self.data.len() {
                    return Ok(0);
                }
                let take = (self.data.len() - self.pos).min(buf.len()).min(self.max_chunk);
                buf[..take].copy_from_slice(&self.data[self.pos..self.pos + take]);
                self.pos += take;
                Ok(take)
            }
        }

        let temp = tempfile::tempdir().expect("tempdir");
        let dir_path = temp.path();
        #[cfg(unix)]
        let dir_fd = open_dir_fd(dir_path).expect("open_dir_fd");

        for size in [0usize, 1, 8191, 8192, 8193, 16384, 2 * 8192 + 1] {
            let expected: Vec<u8> = (0..size).map(|i| (i % 251) as u8).collect();
            for (max_chunk, interrupt_every) in [(1usize, 3usize), (7, 2), (4096, 5), (8191, 2), (8192, 0)] {
                let mut reader = ScriptedReader {
                    data: &expected,
                    pos: 0,
                    max_chunk,
                    interrupt_every,
                    calls: 0,
                };
                let got = read_stream_with_stack_fast_path(&mut reader).expect("scripted read");
                assert_eq!(got, expected, "size={size} max_chunk={max_chunk}");
            }

            let file_name = format!("size-{size}.bin");
            let file_path = dir_path.join(&file_name);
            create_and_write_child_file_in_dir(None, &file_name, dir_path, &expected).expect("create via None fallback");
            assert_eq!(
                read_child_regular_bytes(None, &file_name, &file_path).expect("read via None fallback"),
                expected
            );
            assert!(child_regular_file_exists_in_dir(None, &file_name, dir_path));
            #[cfg(unix)]
            {
                assert_eq!(
                    read_child_regular_bytes(Some(&dir_fd), &file_name, &file_path).expect("read via Some(dir_fd)"),
                    expected
                );
                assert!(child_regular_file_exists_in_dir(Some(&dir_fd), &file_name, dir_path));
                create_and_write_child_file_in_dir(Some(&dir_fd), &file_name, dir_path, &expected)
                    .expect("overwrite via Some(dir_fd)");
                assert_eq!(
                    read_child_regular_bytes(Some(&dir_fd), &file_name, &file_path).expect("re-read via Some(dir_fd)"),
                    expected
                );
            }
        }

        assert!(!child_regular_file_exists_in_dir(None, "missing.bin", dir_path));
        std::fs::create_dir(dir_path.join("subdir")).expect("create subdir");
        assert!(!child_regular_file_exists_in_dir(None, "subdir", dir_path));

        link_child_files_in_dirs(None, "size-1.bin", dir_path, None, "linked-none-none.bin", dir_path)
            .expect("link_child_files_in_dirs (None, None)");
        assert_eq!(std::fs::read(dir_path.join("linked-none-none.bin")).expect("read linked"), vec![0u8]);

        rename_in_same_dir_fd_in_dir(None, "linked-none-none.bin", "renamed-none.bin", dir_path)
            .expect("rename_in_same_dir_fd_in_dir None");
        assert!(!dir_path.join("linked-none-none.bin").exists());
        assert_eq!(std::fs::read(dir_path.join("renamed-none.bin")).expect("read renamed"), vec![0u8]);

        #[cfg(unix)]
        {
            assert!(!child_regular_file_exists_in_dir(Some(&dir_fd), "missing.bin", dir_path));
            assert!(!child_regular_file_exists_in_dir(Some(&dir_fd), "subdir", dir_path));
            std::os::unix::fs::symlink(dir_path.join("size-1.bin"), dir_path.join("symlink-file.bin")).expect("symlink");
            assert!(
                !child_regular_file_exists_in_dir(Some(&dir_fd), "symlink-file.bin", dir_path),
                "Some(dir_fd) must reject symlink"
            );
            assert!(
                !child_regular_file_exists_in_dir(None, "symlink-file.bin", dir_path),
                "None fallback must also reject symlink via symlink_metadata"
            );

            link_child_files_in_dirs(Some(&dir_fd), "size-1.bin", dir_path, None, "linked-some-none.bin", dir_path)
                .expect("link_child_files_in_dirs (Some, None)");
            link_child_files_in_dirs(None, "size-1.bin", dir_path, Some(&dir_fd), "linked-none-some.bin", dir_path)
                .expect("link_child_files_in_dirs (None, Some)");
            link_child_files_in_dirs(Some(&dir_fd), "size-1.bin", dir_path, Some(&dir_fd), "linked-some-some.bin", dir_path)
                .expect("link_child_files_in_dirs (Some, Some)");
            rename_in_same_dir_fd_in_dir(Some(&dir_fd), "linked-some-some.bin", "renamed-some.bin", dir_path)
                .expect("rename_in_same_dir_fd_in_dir Some");
            assert_eq!(std::fs::read(dir_path.join("renamed-some.bin")).expect("read renamed some"), vec![0u8]);
        }
    }

    #[cfg(unix)]
    #[test]
    fn dirent_is_dir_and_stat_dirent_type_at_semantics() {
        use rustix::fs::FileType;

        assert!(dirent_is_dir(FileType::Directory, || panic!("stat_fn must not run for Directory")).expect("Directory"));
        assert!(!dirent_is_dir(FileType::RegularFile, || panic!("stat_fn must not run for RegularFile")).expect("RegularFile"));
        assert!(!dirent_is_dir(FileType::Symlink, || panic!("stat_fn must not run for Symlink")).expect("Symlink"));

        let mut called = false;
        assert!(
            dirent_is_dir(FileType::Unknown, || {
                called = true;
                Ok(FileType::Directory)
            })
            .expect("Unknown -> Directory")
        );
        assert!(called);
        assert!(!dirent_is_dir(FileType::Unknown, || Ok(FileType::Symlink)).expect("Unknown -> Symlink"));
        assert!(matches!(
            dirent_is_dir(FileType::Unknown, || Err(DiskError::FileNotFound)),
            Err(DiskError::FileNotFound)
        ));

        #[cfg(target_os = "linux")]
        {
            use std::ffi::CString;
            let temp = tempfile::tempdir().expect("tempdir");
            let dir_path = temp.path();
            std::fs::create_dir(dir_path.join("real-dir")).expect("create real-dir");
            std::fs::write(dir_path.join("real-file"), b"x").expect("create real-file");
            std::os::unix::fs::symlink(dir_path.join("real-dir"), dir_path.join("sym-to-dir")).expect("symlink to dir");

            let dir_fd = open_dir_fd(dir_path).expect("open_dir_fd");
            assert_eq!(
                stat_dirent_type_at(&dir_fd, &CString::new("real-dir").unwrap()).expect("stat dir"),
                FileType::Directory
            );
            assert_eq!(
                stat_dirent_type_at(&dir_fd, &CString::new("real-file").unwrap()).expect("stat file"),
                FileType::RegularFile
            );
            assert_eq!(
                stat_dirent_type_at(&dir_fd, &CString::new("sym-to-dir").unwrap()).expect("stat symlink"),
                FileType::Symlink
            );
            assert!(matches!(
                stat_dirent_type_at(&dir_fd, &CString::new("missing").unwrap()),
                Err(DiskError::FileNotFound)
            ));
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn scan_delete_object_dir_entries_raw_dir_matches_std_read_dir() {
        use crate::object_api::DeleteRecoveryWorkBudget;
        use std::ffi::OsStr;
        use std::os::unix::ffi::OsStrExt;

        let temp = tempfile::tempdir().expect("tempdir");
        let dir_path = temp.path();
        let transaction = Uuid::new_v4();
        let old_dir = Uuid::new_v4();
        let surviving_dir = Uuid::new_v4();
        let pred_prepared = Uuid::new_v4();
        let pred_receipt = Uuid::new_v4();
        let uppercase_uuid = Uuid::new_v4();
        let simple_uuid = Uuid::new_v4();

        // Create transaction destination dir, old_dir, surviving_dir, nil UUID, uppercase UUID, simple UUID,
        // and >200 filler entries so RawDir refills its 4096-byte buffer multiple times.
        std::fs::create_dir(dir_path.join(transaction.to_string())).expect("tx dir");
        std::fs::create_dir(dir_path.join(old_dir.to_string())).expect("old_dir");
        std::fs::create_dir(dir_path.join(surviving_dir.to_string())).expect("surviving_dir");
        std::fs::write(dir_path.join(Uuid::nil().to_string()), b"nil-is-ignored").expect("nil uuid file");
        std::fs::create_dir(dir_path.join(uppercase_uuid.to_string().to_uppercase())).expect("uppercase uuid dir");
        std::fs::create_dir(dir_path.join(simple_uuid.simple().to_string())).expect("simple uuid dir");

        for i in 0..220 {
            std::fs::write(dir_path.join(format!("non-uuid-filler-entry-{i:04}-padding")), b"x").expect("filler");
        }

        let original_versions = vec![crate::disk::DeleteRecoveryVersionIdentity {
            version_id: Some(Uuid::new_v4()),
            mod_time: None,
            data_dir: Some(surviving_dir),
            deleted: false,
            metadata_digest: digest(b"surviving"),
        }];

        let run_both = |max_entries: usize, budget_credits: Option<u32>| {
            let fd = open_dir_fd(dir_path).expect("fresh fd");
            let b1 = budget_credits.map(DeleteRecoveryWorkBudget::new);
            let b2 = budget_credits.map(DeleteRecoveryWorkBudget::new);
            let res_raw = scan_delete_object_dir_entries(
                Some(&fd),
                dir_path,
                "vol",
                "obj",
                transaction,
                None,
                Some(old_dir),
                &original_versions,
                b1.as_ref(),
                max_entries,
            );
            let res_std = scan_delete_object_dir_entries(
                None,
                dir_path,
                "vol",
                "obj",
                transaction,
                None,
                Some(old_dir),
                &original_versions,
                b2.as_ref(),
                max_entries,
            );
            (res_raw, res_std, b1.map(|b| b.remaining()), b2.map(|b| b.remaining()))
        };

        // Phase 1: without predecessor directories or non-UTF-8 entries, sole_transaction is true.
        let (phase1_raw, phase1_std, phase1_rem_raw, phase1_rem_std) = run_both(65536, Some(1000));
        let p1_raw = phase1_raw.expect("phase1 raw ok");
        let p1_std = phase1_std.expect("phase1 std ok");
        assert_eq!(p1_raw, p1_std);
        assert_eq!(phase1_rem_raw, phase1_rem_std);
        assert!(p1_raw.scanned_file_path);
        assert!(p1_raw.destination_exists);
        assert!(p1_raw.old_data_dir_exists);
        assert!(p1_raw.sole_transaction);
        assert!(p1_raw.predecessors.is_empty());

        let backup = dir_path.join(old_dir.to_string()).join(STORAGE_FORMAT_FILE_BACKUP);
        std::os::unix::fs::symlink("missing", &backup).expect("dangling backup symlink");
        let (raw, std, _, _) = run_both(65536, None);
        assert!(!raw.expect("raw symlink scan").sole_transaction);
        assert!(!std.expect("std symlink scan").sole_transaction);
        std::fs::remove_file(backup).expect("remove backup symlink");

        // Phase 2: non-UTF-8 entry name flips sole_transaction from true to false on both arms.
        let non_utf8_path = dir_path.join(OsStr::from_bytes(b"invalid-\xff-name"));
        std::fs::write(&non_utf8_path, b"x").expect("write non-utf8 file");
        let (raw_non_utf8, std_non_utf8, _, _) = run_both(65536, None);
        let out_r = raw_non_utf8.expect("raw non-utf8");
        let out_s = std_non_utf8.expect("std non-utf8");
        assert_eq!(out_r, out_s);
        assert!(!out_r.sole_transaction);
        std::fs::remove_file(&non_utf8_path).expect("remove non-utf8 file");

        // Phase 3: add predecessor directories with PREPARED and bare-journal receipt.
        let make_journal = |tx: Uuid| DeleteRecoveryJournal {
            protocol_version: DELETE_RECOVERY_PROTOCOL_VERSION,
            volume: "vol".to_owned(),
            object: "obj".to_owned(),
            transaction: tx,
            bucket_incarnation: None,
            original_digest: None,
            target_digest: None,
            data_dirs: Vec::new(),
            deleted_versions: Vec::new(),
            requests: Vec::new(),
            original_versions: Vec::new(),
            predecessors: Vec::new(),
        };
        let pred_prep_dir = dir_path.join(pred_prepared.to_string());
        std::fs::create_dir(&pred_prep_dir).expect("pred_prep_dir");
        std::fs::write(
            pred_prep_dir.join(PREPARED),
            journal_bytes(&make_journal(pred_prepared)).expect("journal_bytes"),
        )
        .expect("write prepared");

        let pred_rec_dir = dir_path.join(pred_receipt.to_string());
        std::fs::create_dir(&pred_rec_dir).expect("pred_rec_dir");
        std::fs::write(
            pred_rec_dir.join(DELETE_QUORUM_COMMITTED_FILE),
            journal_bytes(&make_journal(pred_receipt)).expect("journal_bytes"),
        )
        .expect("write bare receipt");

        let (res_raw, res_std, rem_raw, rem_std) = run_both(65536, Some(1000));
        let out_raw = res_raw.expect("raw scan ok");
        let out_std = res_std.expect("std scan ok");
        assert_eq!(out_raw, out_std);
        assert_eq!(rem_raw, rem_std);
        assert!(out_raw.scanned_file_path);
        assert!(out_raw.destination_exists);
        assert!(out_raw.old_data_dir_exists);
        assert!(
            !out_raw.sole_transaction,
            "canonical hyphenated predecessor directories clear sole_transaction inside scan"
        );
        assert_eq!(out_raw.predecessors, BTreeSet::from([pred_prepared, pred_receipt]));

        // Exact entry count N: max_entries == N succeeds, max_entries == N - 1 returns DiskOngoingReq,
        // budget == N fails on EOF probe with DeleteRecoveryWorkLimit, budget == N + 1 succeeds with 0 remaining.
        let total_entries_u32 = 1000 - rem_raw.expect("remaining") - 1;
        let total_entries = total_entries_u32 as usize;
        let (ok_raw, ok_std, _, _) = run_both(total_entries, None);
        assert_eq!(ok_raw.expect("cap N raw"), ok_std.expect("cap N std"));
        let (err_raw, err_std, _, _) = run_both(total_entries - 1, None);
        assert!(matches!(err_raw, Err(DiskError::DiskOngoingReq)));
        assert!(matches!(err_std, Err(DiskError::DiskOngoingReq)));

        let (bud_ok_raw, bud_ok_std, rem_zero_raw, rem_zero_std) = run_both(65536, Some(total_entries_u32 + 1));
        assert_eq!(bud_ok_raw.expect("budget N+1 raw"), bud_ok_std.expect("budget N+1 std"));
        assert_eq!(rem_zero_raw, Some(0));
        assert_eq!(rem_zero_std, Some(0));

        let (bud_err_raw, bud_err_std, _, _) = run_both(65536, Some(total_entries_u32));
        assert!(matches!(bud_err_raw, Err(DiskError::DeleteRecoveryWorkLimit)));
        assert!(matches!(bud_err_std, Err(DiskError::DeleteRecoveryWorkLimit)));

        // End-to-end DT_UNKNOWN test: force RawDir to yield FileType::Unknown and verify both a valid directory
        // scan and rejection of a UUID-named symlink-to-directory.
        FORCE_RAW_DIR_DT_UNKNOWN.with(|c| c.set(true));
        let (unk_raw, unk_std, _, _) = run_both(65536, None);
        FORCE_RAW_DIR_DT_UNKNOWN.with(|c| c.set(false));
        assert_eq!(unk_raw.expect("DT_UNKNOWN raw"), unk_std.expect("DT_UNKNOWN std"));

        let sym_uuid = Uuid::new_v4();
        let sym_path = dir_path.join(sym_uuid.to_string());
        std::os::unix::fs::symlink(dir_path.join(old_dir.to_string()), &sym_path).expect("create uuid symlink to dir");
        let (sym_raw, sym_std, _, _) = run_both(65536, None);
        assert!(matches!(sym_raw, Err(DiskError::InvalidPath)));
        assert!(matches!(sym_std, Err(DiskError::InvalidPath)));
        FORCE_RAW_DIR_DT_UNKNOWN.with(|c| c.set(true));
        let (sym_unk_raw, _, _, _) = run_both(65536, None);
        FORCE_RAW_DIR_DT_UNKNOWN.with(|c| c.set(false));
        assert!(matches!(sym_unk_raw, Err(DiskError::InvalidPath)));
        std::fs::remove_file(&sym_path).expect("remove uuid symlink");

        // Unlinked directory FD returns Err(DiskError::FileNotFound) on RawDir scan (does not swallow ENOENT).
        let doomed_parent = tempfile::tempdir().expect("doomed parent");
        let doomed_dir = doomed_parent.path().join("doomed");
        std::fs::create_dir(&doomed_dir).expect("create doomed");
        let doomed_fd = open_dir_fd(&doomed_dir).expect("open doomed fd");
        std::fs::remove_dir(&doomed_dir).expect("remove doomed dir");
        let doomed_res = scan_delete_object_dir_entries(
            Some(&doomed_fd),
            &doomed_dir,
            "vol",
            "obj",
            transaction,
            None,
            None,
            &[],
            None,
            65536,
        );
        assert!(matches!(doomed_res, Err(DiskError::FileNotFound)));
    }

    #[cfg(all(any(test, feature = "test-util"), not(windows)))]
    #[tokio::test]
    async fn delete_recovery_stage3_fsyncs_root_after_physical_data_dir_removal_before_evidence_unlink() {
        let (_temp, disk, _, _) = fixture().await;
        let root = disk.io_get_object_path("recovery", "object").expect("object path");
        let data_dir = Uuid::new_v4();
        let info = test_file_info("object", Uuid::nil(), Some(data_dir), None);

        let mut meta = FileMeta::new();
        meta.add_version(info.clone()).expect("add version");
        let data_path = root.join(data_dir.to_string());
        fs::create_dir_all(&data_path).await.expect("create data_dir");
        fs::write(data_path.join("part.1"), b"data").await.expect("write part.1");
        fs::write(root.join(STORAGE_FORMAT_FILE), meta.marshal_msg().expect("marshal meta"))
            .await
            .expect("write xl.meta");

        let opts = DeleteOptions {
            recoverable_delete: true,
            ..Default::default()
        };
        let tx = Uuid::new_v4();
        let _strict = durability_mode_override::set(DurabilityMode::Strict);
        assert_eq!(
            disk.try_fused_recoverable_delete_version("recovery", "object", &info, &opts, tx, None)
                .await
                .expect("fused prepare"),
            Some(())
        );
        let (journal, _, _) = disk
            .try_publish_prepared_delete_local("recovery", "object", tx, None)
            .await
            .expect("publish")
            .expect("satisfied");
        let rollback = root.join(tx.to_string());

        // Inject a failure on root directory fsync right before Stage 3: in Strict mode, Stage 3 must fail
        // at the root fsync before unlinking PREPARED or backup.
        os::fsync_dir_recorder::set_failure(&root, std::io::ErrorKind::Other);
        assert!(
            disk.try_finish_and_finalize_prepared_delete_local("recovery", "object", tx, &journal, None)
                .await
                .is_err(),
            "Strict Stage 3 must fail when root directory fsync after physical data_dir removal fails"
        );
        assert!(
            os::fsync_dir_recorder::take_failure(&root).is_none(),
            "root fsync failure must have been consumed by Stage 3"
        );
        assert!(
            rollback.join(PREPARED).is_file() && rollback.join(STORAGE_FORMAT_FILE_BACKUP).is_file(),
            "PREPARED and backup must still exist when root fsync fails before evidence unlink"
        );

        // Recreate the physical data_dir and verify that under DurabilityMode::None, Stage 3 skips the root fsync
        // and leaves a configured root fsync failure unconsumed.
        drop(_strict);
        let _none = durability_mode_override::set(DurabilityMode::None);
        fs::create_dir_all(&data_path).await.expect("recreate data_dir");
        fs::write(data_path.join("part.1"), b"data").await.expect("rewrite part.1");
        os::fsync_dir_recorder::set_failure(&root, std::io::ErrorKind::Other);
        assert!(
            disk.try_finish_and_finalize_prepared_delete_local("recovery", "object", tx, &journal, None)
                .await
                .expect("Stage 3 under DurabilityMode::None must succeed")
        );
        assert!(
            os::fsync_dir_recorder::take_failure(&root).is_some(),
            "DurabilityMode::None must not consume the root fsync failure"
        );
        assert!(!rollback.exists());
    }

    #[tokio::test]
    async fn local_published_delete_state_direct_handoff_and_drop_cache_fallback() {
        let (_temp, disk, info, bytes) = fixture().await;
        let (loaded, borrowed_inline) = FileMeta::load_with_borrowed_inline_data(&bytes).expect("load_with_borrowed_inline_data");
        let full_loaded = FileMeta::load(&bytes).expect("full load");
        assert_eq!(loaded.versions, full_loaded.versions);
        assert_eq!(borrowed_inline, full_loaded.data.as_slice());

        let opts = DeleteOptions {
            recoverable_delete: true,
            ..Default::default()
        };

        // 1. Direct Stage 2 -> Stage 3 state handoff without touching PUBLISHED_DELETE_RECEIPTS.
        let tx1 = Uuid::new_v4();
        assert_eq!(
            disk.try_fused_recoverable_delete_version("recovery", "object", &info, &opts, tx1, None)
                .await
                .expect("prepare tx1"),
            Some(())
        );
        let (journal1, sole1, satisfied1, state1) = disk
            .try_publish_prepared_delete_local_with_budget("recovery", "object", tx1, None, None, 1)
            .await
            .expect("publish tx1")
            .expect("tx1 satisfied");
        assert!(sole1 && satisfied1 && state1.is_some());
        let tx1_open_path = disk
            .io_get_object_open_path("recovery", "object")
            .expect("open path")
            .join(tx1.to_string());
        assert!(
            take_published_delete_receipt(&tx1_open_path).is_none(),
            "PUBLISHED_DELETE_RECEIPTS must stay empty while LocalPublishedDeleteState is held"
        );
        assert!(
            disk.try_finish_and_finalize_prepared_delete_local_with_budget(
                "recovery", "object", tx1, &journal1, None, None, state1
            )
            .await
            .expect("finalize tx1 with direct state")
        );
        assert!(
            take_published_delete_receipt(&tx1_open_path).is_none(),
            "Stage 3 consumed the entry, so dropping the emptied state must not re-cache it"
        );

        // 2. Dropping LocalPublishedDeleteState without running Stage 3 flushes the entry into PUBLISHED_DELETE_RECEIPTS.
        let root = disk.io_get_object_path("recovery", "object").expect("object path");
        fs::create_dir_all(&root).await.expect("recreate root");
        fs::write(root.join(STORAGE_FORMAT_FILE), &bytes)
            .await
            .expect("rewrite xl.meta");
        let tx2 = Uuid::new_v4();
        assert_eq!(
            disk.try_fused_recoverable_delete_version("recovery", "object", &info, &opts, tx2, None)
                .await
                .expect("prepare tx2"),
            Some(())
        );
        let (journal2, sole2, satisfied2, state2) = disk
            .try_publish_prepared_delete_local_with_budget("recovery", "object", tx2, None, None, 1)
            .await
            .expect("publish tx2")
            .expect("tx2 satisfied");
        assert!(sole2 && satisfied2 && state2.is_some());
        drop(state2);
        let tx2_open_path = disk
            .io_get_object_open_path("recovery", "object")
            .expect("open path")
            .join(tx2.to_string());
        let cached = take_published_delete_receipt(&tx2_open_path)
            .expect("Drop must flush the unconsumed entry into PUBLISHED_DELETE_RECEIPTS");
        put_published_delete_receipt(&tx2_open_path, cached);
        assert!(
            disk.try_finish_and_finalize_prepared_delete_local("recovery", "object", tx2, &journal2, None)
                .await
                .expect("finalize tx2 from PUBLISHED_DELETE_RECEIPTS after drop")
        );
    }

    #[tokio::test]
    async fn batched_prepared_delete_local_publishes_finalizes_enforces_budget_and_serializes_overlaps() {
        use crate::disk::{FinishPreparedDeleteBatchItem, PreparedDeleteBatchItem};
        use crate::object_api::DeleteRecoveryWorkBudget;

        assert_eq!(
            prepared_delete_batch_concurrency(["a/1", "a/2", "b/1"].into_iter()),
            if cfg!(any(target_os = "linux", target_os = "macos")) {
                PREPARED_DELETE_BATCH_CONCURRENCY
            } else {
                1
            }
        );
        assert_eq!(prepared_delete_batch_concurrency(["dup", "dup"].into_iter()), 1);
        assert_eq!(prepared_delete_batch_concurrency(["dir", "dir/child"].into_iter()), 1);

        let (_temp, disk, info, bytes) = fixture().await;
        let opts = DeleteOptions {
            recoverable_delete: true,
            ..Default::default()
        };
        let tx = Uuid::new_v4();
        let keys = ["batch/empty/k0", "batch/keep/k1", "batch/keep/k2", "batch/empty/k3"];
        let sibling = disk.io_get_object_path("recovery", "batch/keep/live").expect("live sibling");
        fs::create_dir_all(&sibling).await.expect("create live sibling");
        fs::write(sibling.join(STORAGE_FORMAT_FILE), &bytes)
            .await
            .expect("seed live sibling");
        let mut groups = Vec::new();
        for key in keys {
            let root = disk.io_get_object_path("recovery", key).expect("object path");
            fs::create_dir_all(&root).await.expect("create object dir");
            fs::write(root.join(STORAGE_FORMAT_FILE), &bytes).await.expect("seed xl.meta");
            groups.push(FileInfoVersions {
                name: key.to_owned(),
                versions: vec![FileInfo {
                    name: key.to_owned(),
                    ..request()
                }],
                ..Default::default()
            });
        }
        let errors = disk
            .delete_versions_recoverable(
                "recovery",
                groups,
                DeleteOptions {
                    old_data_dir: Some(tx),
                    ..Default::default()
                },
            )
            .await;
        assert_eq!(errors, vec![None; keys.len()]);

        let pub_items: Vec<_> = keys
            .iter()
            .map(|key| PreparedDeleteBatchItem {
                object: (*key).to_owned(),
                transaction: tx,
            })
            .collect();
        let budget = Arc::new(DeleteRecoveryWorkBudget::new(1024));
        let pub_outcome = disk
            .try_publish_prepared_delete_batch_local_with_budget("recovery", &pub_items, None, Some(Arc::clone(&budget)))
            .await
            .expect("batch publish");
        assert!(!pub_outcome.work_limit_exceeded);
        assert_eq!(pub_outcome.results.len(), keys.len());
        assert_eq!(budget.remaining(), 1024, "prepared receipts must avoid rescanning every key");

        let mut finish_items = Vec::with_capacity(keys.len());
        let mut states = Vec::with_capacity(keys.len());
        for (key, entry) in keys.iter().zip(pub_outcome.results) {
            let (journal, sole, satisfied, state) = entry.expect("published entry");
            assert!(sole && satisfied);
            finish_items.push(FinishPreparedDeleteBatchItem {
                object: (*key).to_owned(),
                transaction: tx,
                journal,
            });
            states.push(state);
        }
        let fin_outcome = disk
            .try_finish_and_finalize_prepared_delete_batch_local_with_budget(
                "recovery",
                &finish_items,
                None,
                Some(Arc::clone(&budget)),
                states,
            )
            .await
            .expect("batch finalize");
        assert!(!fin_outcome.work_limit_exceeded);
        assert_eq!(fin_outcome.results, vec![true; keys.len()]);
        let empty_prefix = disk.io_get_object_path("recovery", "batch/empty").expect("pruned prefix");
        assert!(!fs::try_exists(empty_prefix).await.expect("inspect empty prefix"));
        assert_eq!(fs::read(sibling.join(STORAGE_FORMAT_FILE)).await.expect("read live sibling"), bytes);

        // Verify uncached directory scan enforces DeleteRecoveryWorkBudget and sets work_limit_exceeded.
        let uncached_key = "batch/uncached";
        let root = disk.io_get_object_path("recovery", uncached_key).expect("uncached path");
        fs::create_dir_all(&root).await.expect("create uncached dir");
        fs::write(root.join(STORAGE_FORMAT_FILE), &bytes)
            .await
            .expect("seed uncached xl.meta");
        let tx_uncached = Uuid::new_v4();
        assert_eq!(
            disk.try_fused_recoverable_delete_version("recovery", uncached_key, &info, &opts, tx_uncached, None)
                .await
                .expect("prepare uncached key"),
            Some(())
        );
        // Evict in-memory prepared receipt cache so publish must scan root with recovery_entries.
        let open_path = disk
            .io_get_object_open_path("recovery", uncached_key)
            .expect("open path")
            .join(tx_uncached.to_string());
        let _ = take_prepared_delete_receipt(&open_path);
        for i in 0..4 {
            fs::create_dir_all(root.join(format!("extra-entry-{i}")))
                .await
                .expect("extra dir entry");
        }
        let tight_budget = Arc::new(DeleteRecoveryWorkBudget::new(1));
        let tight_outcome = disk
            .try_publish_prepared_delete_batch_local_with_budget(
                "recovery",
                &[PreparedDeleteBatchItem {
                    object: uncached_key.to_owned(),
                    transaction: tx_uncached,
                }],
                None,
                Some(Arc::clone(&tight_budget)),
            )
            .await
            .expect("tight budget outcome");
        assert!(tight_outcome.work_limit_exceeded);
        assert!(tight_outcome.results[0].is_none());
        assert_eq!(tight_budget.remaining(), 0);
    }

    #[cfg(target_os = "macos")]
    #[tokio::test]
    async fn macos_long_fused_delete_rollback_and_delete_log_handover() {
        use rustix::fs::{AtFlags, Mode, OFlags, mkdirat, open, openat, statat};
        use std::io::Write as _;

        let _mode = durability_mode_override::set(DurabilityMode::Strict);
        let dir = tempfile::tempdir().expect("temporary disk");
        let endpoint = Endpoint::try_from(dir.path().to_str().expect("UTF-8 disk path")).expect("endpoint");
        let mut disk = LocalDisk::new(&endpoint, false).await.expect("disk");
        let bucket = "recovery";
        ensure_test_volume(&disk, bucket).await;
        ensure_test_volume(&disk, RUSTFS_META_TMP_BUCKET).await;
        let base = disk.io_root().join(bucket);
        let target_backup_bytes = libc::PATH_MAX as usize + 24;
        let template = base.join(Uuid::nil().to_string()).join(STORAGE_FORMAT_FILE_BACKUP);
        let segment = format!("{}/", "é".repeat(48));
        let key_size = target_backup_bytes - template.as_os_str().len() - 1;
        let mut key = String::from("fused-rb/");
        let remaining = key_size - key.len();
        key.push_str(&segment.repeat((remaining - 1) / segment.len()));
        key.push_str(&"k".repeat(key_size - key.len()));
        let object = base.join(&key);
        fs::create_dir_all(&object).await.expect("create object dir");

        let dd = Uuid::new_v4();
        let old_path = object.join(dd.to_string());
        assert!(old_path.as_os_str().len() > libc::PATH_MAX as usize);
        {
            let obj_fd = open(
                &object,
                OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                Mode::empty(),
            )
            .expect("open object dir");
            mkdirat(&obj_fd, dd.to_string(), Mode::RWXU).expect("mkdir data dir");
            let dd_fd = openat(
                &obj_fd,
                dd.to_string(),
                OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                Mode::empty(),
            )
            .expect("open data dir");
            let mut f = std::fs::File::from(
                openat(
                    &dd_fd,
                    "part.1",
                    OFlags::CREATE | OFlags::EXCL | OFlags::WRONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                    Mode::from_raw_mode(0o600),
                )
                .expect("create part.1"),
            );
            f.write_all(b"payload").expect("write part.1");
        }

        let info = test_file_info(&key, Uuid::new_v4(), Some(dd), None);
        let original = test_meta(info.clone());
        fs::write(object.join(STORAGE_FORMAT_FILE), &original)
            .await
            .expect("write xl.meta");

        let opts = DeleteOptions {
            recoverable_delete: true,
            ..Default::default()
        };

        // 1. Without delete log: failure after renaming >PATH_MAX destination must
        //    remove the uncommitted transaction directory cleanly (no ENAMETOOLONG leak).
        let tx_unlogged = Uuid::new_v4();
        let fault_path = old_path.join(format!("{RESERVED_DELETE_DATA_DIR_MARKER_PREFIX}{tx_unlogged}"));
        let _fault = preparation_io_fault::install(&fault_path, || Err(std::io::Error::from(ErrorKind::PermissionDenied)));
        disk.try_fused_recoverable_delete_version(bucket, &key, &info, &opts, tx_unlogged, None)
            .await
            .expect_err("injected reservation failure");
        drop(_fault);
        {
            let obj_fd = open(
                &object,
                OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                Mode::empty(),
            )
            .expect("open object dir");
            assert!(
                statat(&obj_fd, tx_unlogged.to_string(), AtFlags::SYMLINK_NOFOLLOW).is_err(),
                "unlogged rollback must remove >PATH_MAX destination dir"
            );
        }
        assert_eq!(fs::read(object.join(STORAGE_FORMAT_FILE)).await.expect("xl.meta intact"), original);

        // 2. With delete log enabled: failure after renaming >PATH_MAX destination must
        //    inspect destination via fd-relative statat/openat and hand over cleanly
        //    instead of permanently failing the delete log on ENAMETOOLONG.
        disk.delete_log = super::super::delete_log::DeleteLog::open(disk.io_root(), true).expect("open delete log");
        let log = Arc::clone(disk.delete_log.as_ref().expect("log enabled"));
        let tx_logged = Uuid::new_v4();
        let fault_path2 = old_path.join(format!("{RESERVED_DELETE_DATA_DIR_MARKER_PREFIX}{tx_logged}"));
        let _fault2 = preparation_io_fault::install(&fault_path2, || Err(std::io::Error::from(ErrorKind::PermissionDenied)));
        disk.try_fused_recoverable_delete_version(bucket, &key, &info, &opts, tx_logged, None)
            .await
            .expect_err("injected logged reservation failure");
        drop(_fault2);

        let relative = object.strip_prefix(disk.io_root()).expect("relative object path");
        assert_eq!(
            log.state(tx_logged, relative),
            None,
            "owned >PATH_MAX destination must be handed over cleanly, not left failed"
        );
        let inspected = disk
            .inspect_delete_transaction(bucket, &key, tx_logged)
            .await
            .expect("inspect handed-over >PATH_MAX tx (log must not be failed)");
        assert_eq!(inspected.state, DeleteRecoveryState::NewPrepared);

        // 3. Prepare a second logged >PATH_MAX delete (on a sibling >PATH_MAX key)
        //    and simulate a crash reopen so delete_log::replay (rebuild_transaction)
        //    runs on >PATH_MAX tx_dir and data_path without ENAMETOOLONG.
        let mut key_replay = String::from("fused-rp/");
        let remaining_replay = key_size - key_replay.len();
        key_replay.push_str(&segment.repeat((remaining_replay - 1) / segment.len()));
        key_replay.push_str(&"r".repeat(key_size - key_replay.len()));
        let object_replay = base.join(&key_replay);
        fs::create_dir_all(&object_replay).await.expect("create replay object dir");
        let dd_replay = Uuid::new_v4();
        assert!(object_replay.join(dd_replay.to_string()).as_os_str().len() > libc::PATH_MAX as usize);
        {
            let obj_fd = open(
                &object_replay,
                OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                Mode::empty(),
            )
            .expect("open replay object dir");
            mkdirat(&obj_fd, dd_replay.to_string(), Mode::RWXU).expect("mkdir replay data dir");
            let dd_fd = openat(
                &obj_fd,
                dd_replay.to_string(),
                OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                Mode::empty(),
            )
            .expect("open replay data dir");
            let mut f = std::fs::File::from(
                openat(
                    &dd_fd,
                    "part.1",
                    OFlags::CREATE | OFlags::EXCL | OFlags::WRONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                    Mode::from_raw_mode(0o600),
                )
                .expect("create replay part.1"),
            );
            f.write_all(b"payload").expect("write replay part.1");
        }
        let info_replay = test_file_info(&key_replay, Uuid::new_v4(), Some(dd_replay), None);
        let original_replay = test_meta(info_replay.clone());
        fs::write(object_replay.join(STORAGE_FORMAT_FILE), &original_replay)
            .await
            .expect("write replay xl.meta");

        let tx_replay = Uuid::new_v4();
        assert_eq!(
            disk.try_fused_recoverable_delete_version(bucket, &key_replay, &info_replay, &opts, tx_replay, None)
                .await
                .expect("prepare logged >PATH_MAX delete for replay"),
            Some(())
        );
        drop(log);
        let disk = reopen_after_crash(&dir, disk).await;
        let replayed = disk
            .inspect_delete_transaction(bucket, &key_replay, tx_replay)
            .await
            .expect("inspect replayed >PATH_MAX tx");
        assert_eq!(replayed.state, DeleteRecoveryState::NewPrepared);
        let handed_over = disk
            .inspect_delete_transaction(bucket, &key, tx_logged)
            .await
            .expect("inspect handed-over >PATH_MAX tx after reopen");
        assert_eq!(handed_over.state, DeleteRecoveryState::NewPrepared);
    }
}

#[cfg(test)]
mod multipart_scope_tests {
    include!("multipart_delete_recovery_scope_tests.rs");
}
