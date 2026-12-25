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

#[cfg(test)]
#[path = "local/read_path_tests.rs"]
mod read_path_tests;

#[cfg(test)]
use self::commit::lock_rename_commit_directories;

mod commit;
mod delete_log;
#[cfg(all(unix, any(test, feature = "test-util")))]
pub use delete_log::committed_paths_for_test;
#[cfg(feature = "fuzzing")]
pub(crate) use delete_log::fuzz_decode as fuzz_decode_delete_log;
pub(super) mod delete_recovery;
#[cfg(all(test, unix))]
pub(crate) use delete_log::force_enable_for_test as force_delete_log_for_test;
pub(crate) use delete_recovery::DiscoverySession;
mod delete_reserve;
mod delete_timing;
pub(crate) mod express;
pub(crate) mod express_checkpoint;
#[cfg(all(unix, test))]
#[path = "fd_cache_tests.rs"]
mod fd_cache_tests;
#[cfg(any(target_os = "linux", test))]
mod inline_sync;
#[cfg(target_os = "macos")]
mod macos_rollback;
mod multipart_index;
pub(in crate::disk) mod multipart_source_abort;
mod multipart_source_recovery;
pub(in crate::disk) mod multipart_source_state;
mod multipart_staging;
mod placement_claim;
pub(crate) mod pool_meta_native;
mod replacement_lease;
#[cfg(target_os = "linux")]
mod shard;
#[cfg(any(target_os = "linux", test))]
#[path = "uring_driver_budget.rs"]
mod uring_driver_budget;
#[cfg(any(target_os = "linux", test))]
#[path = "uring_probe.rs"]
mod uring_probe;
#[cfg(any(target_os = "linux", test))]
#[path = "uring_read_budget.rs"]
mod uring_read_budget;
#[cfg(any(target_os = "linux", test))]
#[path = "uring_read_chunks.rs"]
mod uring_read_chunks;
#[cfg(any(target_os = "linux", test))]
#[path = "uring_result_budget.rs"]
mod uring_result_budget;
pub use replacement_lease::ReplacementExecutionLease;
pub(crate) use replacement_lease::is_blank_target as is_blank_replacement_target;

use super::dir_listing_cache;
use crate::crash_inject::{self, CrashPoint};
use crate::data_usage::local_snapshot::ensure_data_usage_layout;
use crate::diagnostics::get::{
    GET_OBJECT_PATH_INTERNAL_META, GET_OBJECT_PATH_LEGACY_DUPLEX, GET_STAGE_READ_VERSION_DECODE,
    GET_STAGE_READ_VERSION_PATH_CHECK, GET_STAGE_READ_VERSION_PATH_RESOLVE, GET_STAGE_READ_VERSION_XLMETA_READ,
    get_stage_timer_if_enabled, record_get_stage_duration_if_enabled,
};
#[cfg(test)]
use crate::disk::HEALING_MARKER_PATH;
use crate::disk::RUSTFS_META_MULTIPART_BUCKET;
use crate::disk::disk_store::{get_drive_walkdir_stall_timeout, get_object_disk_read_timeout};
use crate::disk::io_admission::ResourceIoUnit;
use crate::disk::io_admission::{
    DiskIoClass, DiskIoPermit, current_disk_io_context, current_resource_unit, spawn_blocking_with_disk_io_permit,
    spawn_blocking_with_resource_ownership,
};
use crate::disk::{
    BUCKET_META_PREFIX, CHECK_PART_FILE_CORRUPT, CHECK_PART_FILE_NOT_FOUND, CHECK_PART_SUCCESS, CHECK_PART_UNKNOWN,
    CHECK_PART_VOLUME_NOT_FOUND, CheckPartsResp, ConditionalFileUpdate, CurrentDeleteGeneration, DataDirDeleteStatus,
    DeleteOptions, DiskAPI, DiskInfo, DiskInfoOptions, DiskLocation, DiskMetrics, FileInfoVersions, FileReader, FileWriter,
    GuardedFileInfoVersions, MmapCopyStageMetrics, OldCurrentSize, PART_TRANSACTION_NEW_META, PART_TRANSACTION_OLD_META,
    PART_TRANSACTION_ROLLBACK, PartTransactionAction, RUSTFS_META_BUCKET, RUSTFS_META_TMP_BUCKET, RUSTFS_META_TMP_DELETED_BUCKET,
    ReadMultipleReq, ReadMultipleResp, ReadOptions, RenameDataResp, STORAGE_FORMAT_FILE, STORAGE_FORMAT_FILE_BACKUP,
    SnapshotLeaseToken, UpdateMetadataOpts, VolumeInfo, WalkDirOptions, acquire_context_disk_io_permit, conv_part_err_to_int,
    endpoint::Endpoint,
    error::{DiskError, Error, FileAccessDeniedWithContext, Result},
    error_conv::{
        is_hardware_or_mount_io_error, is_timeout_io_error, to_access_error, to_file_error, to_unformatted_disk_error,
        to_volume_error,
    },
    format::FormatV3,
    fs::{O_RDONLY, access, cached_access, invalidate_bucket_cache, lstat, lstat_std, remove_all_std, remove_std, rename},
    is_quota_mutation_fence_path, os,
    os::{check_path_length, is_dir_not_empty_error, is_empty_dir, is_root_disk, rename_all_ignore_missing_source},
    quota_mutation_fence_path,
};
use crate::erasure::coding::{self, bitrot_verify};
use crate::runtime::sources as runtime_sources;
use bytes::Bytes;
use futures::{FutureExt as _, StreamExt, TryStreamExt, future::BoxFuture, stream};
use metrics::counter;
#[cfg(target_os = "linux")]
use metrics::gauge;
use parking_lot::{Mutex as ParkingLotMutex, RwLock as ParkingLotRwLock};
use rustfs_filemeta::{
    Cache, FileInfo, FileInfoOpts, FileMeta, MetaCacheEntry, MetacacheWriter, ObjectPartInfo, Opts, RawFileInfo, UpdateFn,
    ValidationMode, get_file_info, read_xl_meta_no_data_sync,
};
use rustfs_utils::HashAlgorithm;
use rustfs_utils::os::get_info;
use rustfs_utils::path::{
    GLOBAL_DIR_SUFFIX, GLOBAL_DIR_SUFFIX_WITH_SLASH, SLASH_SEPARATOR, clean, decode_dir_object, encode_dir_object, has_suffix,
    path_join, path_join_buf,
};
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::collections::HashSet;
use std::fmt::Debug;
use std::io::{Error as IoError, SeekFrom};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use std::{
    fs::Metadata,
    path::{Path, PathBuf},
};
use time::OffsetDateTime;
use tokio::fs::{self, File};
#[cfg(not(unix))]
use tokio::io::AsyncReadExt;
use tokio::io::{AsyncRead, AsyncSeekExt, AsyncWrite, ErrorKind, ReadBuf};
use tokio::sync::{Notify, RwLock, Semaphore};
use tokio::time::{Instant, Sleep, interval_at, timeout};
use tracing::{debug, error, info, warn};
use uuid::Uuid;

/// Validate the namespace guards shared by local and simulated file appends.
pub(crate) fn validate_append_scope(root: &Path, io_root: &Path, volume: &str, path: &str) -> Result<()> {
    multipart_staging::reject_native_control_write(root, io_root, volume, path)?;
    multipart_staging::reject_reserved_anchor(path)?;
    multipart_staging::reject_noncanonical_scope(root, io_root, volume, path)?;
    pool_meta_native::reject_raw_path(root, volume, path)?;
    if volume == RUSTFS_META_MULTIPART_BUCKET {
        return Err(DiskError::ConditionalDeleteConflict);
    }
    Ok(())
}

// Bound outstanding filesystem jobs and metadata buffers per disk request.
const PART_METADATA_READ_CONCURRENCY: usize = 8;
// Bound the per-disk memory of paths whose append directory chain is known durable.
const APPEND_DIRECTORY_SYNC_CACHE_LIMIT: usize = 4096;

// Keep independent forward transactions bounded without reordering aliases,
// parent/child keys, rollback, or legacy operations.
const DELETE_VERSION_PREPARE_CONCURRENCY: usize = 8;

fn delete_version_batch_concurrency(versions: &[FileInfoVersions], opts: &DeleteOptions) -> usize {
    if !cfg!(any(target_os = "linux", target_os = "macos"))
        || !opts.recoverable_delete
        || opts.undo_write
        || opts.undo_delete
        || versions.len() < 2
    {
        return 1;
    }
    let mut names = HashSet::with_capacity(versions.len());
    for version in versions {
        let name = version.name.as_str();
        // A macOS volume may fold case and normalize Unicode. Only schedule
        // names from an unambiguous on-disk alphabet concurrently there.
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
    DELETE_VERSION_PREPARE_CONCURRENCY
}

/// The fresh health path uses a synchronous capacity syscall. Keep the permit
/// inside the blocking closure so cancelling its async caller cannot admit a
/// second probe while the first syscall is still running.
static FRESH_CAPACITY_PROBE_PERMIT: std::sync::LazyLock<Arc<Semaphore>> =
    std::sync::LazyLock::new(|| Arc::new(Semaphore::new(1)));

const DELETED_OBJECTS_CLEANUP_INTERVAL: Duration = Duration::from_secs(60 * 5);
const STALE_TMP_OBJECT_EXPIRY: Duration = Duration::from_secs(24 * 60 * 60);
// Coalesce bursts of retired directories without adding a task or a timer per write.
// Bound each early pass so one busy disk cannot monopolize the shared GC worker.
const TRASH_BATCH_DELAY: Duration = Duration::from_millis(250);
const TRASH_BATCH_LIMIT: usize = 256;

enum DiskCleanup {
    Periodic,
    TrashBatch(Arc<Notify>),
}

impl DiskCleanup {
    async fn next(interval: &mut tokio::time::Interval, pending: &Arc<Notify>) -> Self {
        tokio::select! {
            biased;
            _ = interval.tick() => Self::Periodic,
            _ = async {
                pending.notified().await;
                tokio::time::sleep(TRASH_BATCH_DELAY).await;
            } => Self::TrashBatch(pending.clone()),
        }
    }
}

#[cfg(test)]
tokio::task_local! {
    static DIRECTORY_LISTING_ENTRY_PROBE_COUNT: Arc<AtomicUsize>;
    /// `(sampled, complete)` directory reads issued by the delete-residue probe.
    static DELETE_RESIDUE_PROBE_READS: Arc<(AtomicUsize, AtomicUsize)>;
}
const RUSTFS_META_TMP_OLD_BUCKET: &str = ".rustfs.sys/tmp-old";
const INLINE_METADATA_ROLLBACK_DIR_XOR: u128 = 0x7275737466735f696e6c696e655f7262;
const DELETE_MARKER_ROLLBACK_FILE: &str = "xl.meta.delete-marker.rollback";
pub(crate) const DELETE_QUORUM_COMMITTED_FILE: &str = "delete-quorum-committed";
pub(crate) const DELETE_DATA_DIR_MARKER_PREFIX: &str = "delete-data.";
pub(crate) const RESERVED_DELETE_DATA_DIR_MARKER_PREFIX: &str = "reserve-delete-data.";
pub(crate) const RECOVERY_DELETE_DATA_DIR_MARKER_PREFIX: &str = "recovery-delete-data.";
/// Largest directory read the delete-residue probe issues before it must
/// fall back to a complete read. Residue holds one or two data dirs, so an
/// under-filled batch settles the common case without materializing large
/// child sets; a full batch cannot prove no listable child hides behind it.
const DELETE_RESIDUE_PROBE_LIMIT: i32 = 8;
/// Most directory reads one delete-residue probe spends walking down through
/// the ancestors of a deleted key before it gives up and lets the prefix
/// surface. A genuine prefix settles within its depth (the first object's
/// `xl.meta` ends the walk), so the budget only caps the cost of hiding a
/// large residue tree, which then hides one level at a time instead.
const DELETE_RESIDUE_PROBE_READ_BUDGET: usize = 32;

/// What one bounded directory read found under a prefix.
enum PrefixListingProbe {
    Visible,
    Empty,
    Cut(Vec<MetaCacheEntry>),
}

/// One directory read owed by the delete-residue probe.
enum ResidueProbeStep {
    /// Read a bounded batch of `dir` and probe what it holds.
    Sample(String),
    /// Read all of `dir` once every child in `sampled` proved unlistable, and
    /// probe the rest.
    Remainder { dir: String, sampled: Vec<String> },
}

/// A `part.N` file with a positive part number, the shape erasure data takes
/// inside a version data dir.
pub(crate) fn metadata_less_part_file(entry: &str) -> bool {
    entry
        .strip_prefix("part.")
        .is_some_and(|part_number| part_number.parse::<usize>().is_ok_and(|part_number| part_number > 0))
}

/// Native multipart sidecars travel with their part during delete recovery.
/// Callers must additionally require a regular file inside a bound data dir.
pub(crate) fn delete_recovery_part_file(entry: &str) -> bool {
    entry == multipart_source_state::RETIREMENT_ANCHOR
        || metadata_less_part_file(entry)
        || entry.strip_suffix(".meta").is_some_and(metadata_less_part_file)
        || entry.split_once(".integrity.").is_some_and(|(part, generation)| {
            metadata_less_part_file(part) && Uuid::parse_str(generation).is_ok_and(|id| !id.is_nil())
        })
}

/// Classify the entire leaf before unlinking anything. UUID-shaped S3 prefixes
/// and transaction witnesses share this namespace with erasure data dirs.
fn orphan_data_dir_parts(path: &Path) -> std::io::Result<Vec<PathBuf>> {
    data_dir_parts(path, false).map(|(parts, _)| parts)
}

fn data_dir_parts(path: &Path, retired: bool) -> std::io::Result<(Vec<PathBuf>, Option<PathBuf>)> {
    let protected = || std::io::Error::new(ErrorKind::InvalidData, "orphan data directory contains protected entries");
    if !std::fs::symlink_metadata(path)?.file_type().is_dir() {
        return Err(protected());
    }
    let mut parts = Vec::new();
    let mut rollback = Vec::new();
    let mut committed = Vec::new();
    let mut receipt = None;
    let mut shared = false;
    for entry in std::fs::read_dir(path)? {
        let entry = entry?;
        let kind = entry.file_type()?;
        let name = entry.file_name();
        if retired && (kind.is_dir() || (kind.is_file() && name == STORAGE_FORMAT_FILE)) {
            shared = true;
            continue;
        }
        if retired && kind.is_file() && name == super::cleanup_runtime::OLD_DATA_CLEANUP_RECEIPT_FILE {
            receipt = Some(entry.path());
            continue;
        }
        if retired && kind.is_file() && (name == STORAGE_FORMAT_FILE_BACKUP || name == DELETE_MARKER_ROLLBACK_FILE) {
            rollback.push(entry.path());
            continue;
        }
        if retired
            && kind.is_file()
            && name
                .to_str()
                .is_some_and(|name| is_delete_transaction_marker(name, DELETE_DATA_DIR_MARKER_PREFIX))
        {
            committed.push(entry.path());
            continue;
        }
        if !kind.is_file() || !name.to_str().is_some_and(delete_recovery_part_file) {
            return Err(protected());
        }
        parts.push(entry.path());
    }
    // Only a dedicated payload directory unambiguously owns its rollback
    // files. A shared prefix retains all witnesses for transaction recovery.
    if !shared {
        parts.extend(rollback);
        parts.extend(committed);
    }
    Ok((parts, receipt))
}

// A snapshot or a detached quorum tail can outlive the original write.
// Check all generations under the parent metadata gate. The return value
// records whether a live metadata file prevents empty-prefix pruning.
fn check_retired_generation(root: &os::PublicationRoot, parent: &Path, retired: Uuid) -> std::io::Result<bool> {
    #[cfg(target_os = "macos")]
    {
        let meta_path = parent.join(STORAGE_FORMAT_FILE);
        if meta_path.as_os_str().len() > os::MACOS_PATH_LIMIT {
            use std::io::Read as _;
            let mut file = match macos_rollback::open_readonly_child(parent, STORAGE_FORMAT_FILE, root) {
                Ok(file) => file,
                Err(err) if err.kind() == ErrorKind::NotFound => return Ok(false),
                Err(err) => return Err(err),
            };
            if !file.metadata()?.is_file() {
                return Err(ErrorKind::InvalidData.into());
            }
            let mut bytes = Vec::new();
            file.read_to_end(&mut bytes)?;
            let meta = FileMeta::load(&bytes).map_err(|_| ErrorKind::InvalidData)?;
            for data_dir in meta.iter_data_dirs() {
                if data_dir.map_err(|_| ErrorKind::InvalidData)? == Some(retired) {
                    return Err(ErrorKind::InvalidData.into());
                }
            }
            return Ok(true);
        }
    }
    match read_published_file(root, &parent.join(STORAGE_FORMAT_FILE), read_listing_metadata_bytes_std) {
        Ok((bytes, _)) => {
            let meta = FileMeta::load(&bytes).map_err(|_| ErrorKind::InvalidData)?;
            for data_dir in meta.iter_data_dirs() {
                if data_dir.map_err(|_| ErrorKind::InvalidData)? == Some(retired) {
                    return Err(ErrorKind::InvalidData.into());
                }
            }
            Ok(true)
        }
        Err(ReadAllError::Open(err)) if err.kind() == ErrorKind::NotFound => Ok(false),
        Err(ReadAllError::Open(err)) => Err(err),
        Err(ReadAllError::Disk(_)) => Err(ErrorKind::InvalidData.into()),
    }
}

fn retired_user_data_dir<'a>(volume: &str, path: &'a str, opts: &DeleteOptions) -> Option<(&'a str, Uuid)> {
    if !opts.recursive || opts.orphan_data_dir || opts.old_data_dir.is_some() || crate::bucket::utils::is_meta_bucketname(volume)
    {
        return None;
    }
    let (object, data_dir) = path.rsplit_once('/')?;
    Some((object, Uuid::parse_str(data_dir).ok()?))
}

fn delete_transaction_marker_id(entry: &str, prefix: &str) -> Option<Uuid> {
    entry
        .strip_prefix(prefix)
        .and_then(|transaction| Uuid::parse_str(transaction).ok())
        .filter(|uuid| !uuid.is_nil())
}

fn is_delete_transaction_marker(entry: &str, prefix: &str) -> bool {
    delete_transaction_marker_id(entry, prefix).is_some()
}

/// Whether a `list_dir` entry inside a UUID data dir is erasure data, a rollback
/// metadata backup, or a delete-transaction marker. Anything else (a subdirectory,
/// an `xl.meta`, an unknown file) means the directory is not plain delete residue.
fn is_metadata_less_data_dir_entry(entry: &str) -> bool {
    !entry.ends_with(SLASH_SEPARATOR)
        && (delete_recovery_part_file(entry)
            || entry == STORAGE_FORMAT_FILE_BACKUP
            || entry == DELETE_QUORUM_COMMITTED_FILE
            || entry == delete_recovery::PREPARED
            || entry == delete_recovery::TARGET
            || entry == delete_recovery::FINISHED
            || is_delete_transaction_marker(entry, DELETE_DATA_DIR_MARKER_PREFIX)
            || is_delete_transaction_marker(entry, RESERVED_DELETE_DATA_DIR_MARKER_PREFIX)
            || is_delete_transaction_marker(entry, RECOVERY_DELETE_DATA_DIR_MARKER_PREFIX))
}
const STARTUP_CLEANUP_WAIT_TIMEOUT: Duration = Duration::from_secs(2);
const ENV_BITROT_SIZE_MISMATCH_RETRY_COUNT: &str = "RUSTFS_BITROT_SIZE_MISMATCH_RETRY_COUNT";
const ENV_BITROT_SIZE_MISMATCH_RETRY_DELAY_MS: &str = "RUSTFS_BITROT_SIZE_MISMATCH_RETRY_DELAY_MS";
const DEFAULT_BITROT_SIZE_MISMATCH_RETRY_COUNT: u64 = 2;
const DEFAULT_BITROT_SIZE_MISMATCH_RETRY_DELAY_MS: u64 = 100;
const PART_TRANSACTION_OLD_DATA: &str = "old.data";
const PART_TRANSACTION_OLD_DATA_ABSENT: &str = "old.data.absent";
const PART_TRANSACTION_OLD_META_ABSENT: &str = "old.meta.absent";
const PART_TRANSACTION_PUBLISH_META: &str = "publish.meta";
enum ReadAllError {
    Open(std::io::Error),
    Disk(DiskError),
}

// Only a reachable volume can vote that a part is absent. The quorum
// reducer recognizes a stable error marker, not localized OS text.
fn missing_part_data_error(volume: std::io::Result<std::fs::Metadata>) -> DiskError {
    match volume {
        Ok(meta) if meta.is_dir() => DiskError::FileNotFound,
        Ok(_) => DiskError::VolumeNotFound,
        Err(err) => match err.kind() {
            ErrorKind::NotFound => DiskError::VolumeNotFound,
            ErrorKind::PermissionDenied => DiskError::VolumeAccessDenied,
            _ => DiskError::Unexpected,
        },
    }
}

struct ListingMetadataRead {
    bytes: Vec<u8>,
    #[cfg(test)]
    file_meta: Option<FileMeta>,
    // Only exclusively internal data directories can be skipped.
    data_dirs: Vec<Uuid>,
    shared_data_dirs: Vec<Uuid>,
    has_namespace_child_candidate: bool,
    counts_toward_limit: bool,
}

type ListingMetadataItem = core::result::Result<ListingMetadataRead, ReadAllError>;

struct ListingMetadataBatch {
    volume_dir: PathBuf,
    rx: tokio::sync::mpsc::UnboundedReceiver<ListingMetadataItem>,
    remaining: usize,
}

/// Batches a walk keeps reading beyond the one it consumes, each on its own
/// blocking thread. One batch reads its objects one after the other while the
/// walk waits for each of them, so a single listing is bound to one core.
const LISTING_READ_AHEAD_BATCHES: usize = 3;

/// Objects per batch while a walk reads ahead: a 1,000-key page is spread over
/// all the batches in flight, which together read no further ahead than one
/// batch of [`WALK_DIR_BATCH_SIZE`] does.
#[cfg(not(test))]
const LISTING_READ_AHEAD_BATCH_SIZE: usize = 64;
#[cfg(test)]
const LISTING_READ_AHEAD_BATCH_SIZE: usize = 8;

#[cfg(test)]
thread_local! {
    /// Batches this thread's walks started ahead of the one they consumed.
    static LISTING_READ_AHEAD_STARTED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// Most batches read ahead that this thread's walks held at once, over the
    /// directory being read and every directory suspended above it.
    static LISTING_READ_AHEAD_MOST_HELD: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// The right of one walk on a disk to read ahead, released on drop. Only one
/// walk per disk reads ahead at a time: concurrent listings already keep every
/// core busy, and extra threads would only add handoffs.
struct ListingReadAhead<'a>(&'a AtomicBool);

impl<'a> ListingReadAhead<'a> {
    fn try_start(slot: &'a AtomicBool) -> Option<Self> {
        slot.compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
            .ok()
            .map(|_| Self(slot))
    }
}

impl Drop for ListingReadAhead<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

const LISTING_META_INITIAL_READ_BYTES: usize = 4 << 10;

#[cfg(target_os = "linux")]
fn classify_published_open_error(root: &os::PublicationRoot, path: &Path, error: IoError) -> IoError {
    use rustix::fs::{Access, AtFlags, accessat};

    // A failed lookup of xl.meta alone cannot distinguish a denied prefix from
    // a drive that lost search permission. Confirm the latter on the same
    // pinned mount before reporting an unavailable disk to the quorum reducer.
    if error.raw_os_error() == Some(libc::EACCES)
        && path.ends_with(STORAGE_FORMAT_FILE)
        && let Ok(relative) = path.strip_prefix(root.io_path())
        && let Some(bucket) = relative.iter().next().and_then(|name| name.to_str())
        && !crate::bucket::utils::is_meta_bucketname(bucket)
        && relative.iter().nth(2).is_some()
        && accessat(root.directory().as_ref(), ".", Access::EXEC_OK, AtFlags::EACCESS) == Err(rustix::io::Errno::ACCESS)
    {
        return DiskError::DiskAccessDenied.into();
    }
    error
}

fn read_published_file<T>(root: &os::PublicationRoot, path: &Path, read: impl FnOnce(std::io::Result<std::fs::File>) -> T) -> T {
    let opened = root.open_readonly(path);
    #[cfg(target_os = "linux")]
    let opened = opened.map_err(|error| classify_published_open_error(root, path, error));
    #[cfg(all(any(test, feature = "test-util"), not(windows)))]
    if opened.is_ok() {
        os::prepared_publication_test_hooks::run(os::prepared_publication_test_hooks::Stage::MetadataReadAfterOpen, path);
    }
    let result = read(opened);
    #[cfg(all(any(test, feature = "test-util"), not(windows)))]
    os::prepared_publication_test_hooks::run(os::prepared_publication_test_hooks::Stage::MetadataReadAfterRead, path);
    result
}

enum LocalVersionRead {
    Metadata(Vec<u8>),
    Payload(Box<VersionPayload>),
}

struct VersionPayload {
    info: Result<FileInfo>,
    part: Option<(PathBuf, core::result::Result<Vec<u8>, ReadAllError>)>,
    decode_timing: Option<(std::time::Instant, Duration)>,
}

fn decode_local_version(data: Vec<u8>, volume: &str, path: &str, version_id: &str, opts: ReadOptions) -> Result<FileInfo> {
    let fi = rustfs_filemeta::get_file_info_from_vec(
        data,
        volume,
        path,
        version_id,
        FileInfoOpts {
            data: opts.read_data,
            include_free_versions: opts.incl_free_versions,
            include_part_checksums: false,
        },
    )?;
    fi.validate_for_metadata_read()?;
    Ok(fi)
}

// Resolve legacy data without changing the persisted inline marker. Old maps can
// still contain bytes for a version whose authoritative part is on disk.
fn legacy_prefetch_path(fi: &mut FileInfo, path: &str, resolve: impl Fn(&str) -> Result<PathBuf>) -> Result<Option<PathBuf>> {
    if fi.is_canonical_delete_marker() {
        return Ok(None);
    }
    let part_path = |number| {
        resolve(&path_join_buf(&[
            path,
            fi.data_dir.map_or_else(String::new, |dir| dir.to_string()).as_str(),
            format!("part.{number}").as_str(),
        ]))
    };
    if fi.data.as_ref().is_some_and(|data| !data.is_empty()) || fi.size == 0 {
        if fi.inline_data() {
            return Ok(None);
        }
        if fi.size == 0 || fi.version_id.is_none_or(|v| v.is_nil()) {
            fi.set_inline_data();
            return Ok(None);
        }
        if let Some(part) = fi.parts.first() {
            let candidate = part_path(part.number)?;
            if lstat_std(&candidate).is_err() {
                fi.set_inline_data();
                return Ok(None);
            }
        }
        fi.data = None;
    }
    // Only single-block, eligible external shards may be prefetched.
    if !should_read_legacy_inline_part(fi, &runtime_sources::storage_class_config_snapshot()) {
        return Ok(None);
    }
    part_path(fi.parts[0].number).map(Some)
}

fn read_all_data_std(
    opened: std::io::Result<std::fs::File>,
) -> core::result::Result<(Vec<u8>, Option<OffsetDateTime>), ReadAllError> {
    let mut file = opened.map_err(ReadAllError::Open)?;
    let metadata = file.metadata().map_err(|err| ReadAllError::Disk(to_file_error(err).into()))?;

    if metadata.is_dir() {
        return Err(ReadAllError::Disk(DiskError::FileNotFound));
    }

    let size = usize::try_from(metadata.len()).map_err(|err| ReadAllError::Disk(DiskError::other(err)))?;
    let mut bytes = Vec::new();
    bytes
        .try_reserve_exact(size.saturating_add(1))
        .map_err(|err| ReadAllError::Disk(Error::other(err)))?;
    std::io::Read::read_to_end(&mut std::io::Read::take(&mut file, metadata.len()), &mut bytes)
        .map_err(|err| ReadAllError::Disk(to_file_error(err).into()))?;

    let modtime = metadata.modified().ok().map(OffsetDateTime::from);
    Ok((bytes, modtime))
}

fn read_metadata_only_from_reader<R: std::io::Read>(
    reader: &mut R,
    size_fn: impl FnOnce(&mut R) -> Result<usize>,
) -> Result<Vec<u8>> {
    let mut initial_buf = [0u8; LISTING_META_INITIAL_READ_BYTES];
    let mut n = 0;
    let mut reached_eof = false;

    while n < LISTING_META_INITIAL_READ_BYTES {
        match std::io::Read::read(reader, &mut initial_buf[n..]) {
            Ok(0) => {
                reached_eof = true;
                break;
            }
            Ok(read_bytes) => {
                n += read_bytes;
                if let Ok((tmp_buf, 1, minor @ 1..)) = FileMeta::check_xl2_v1(&initial_buf[..n])
                    && let Ok((sz, rest)) = FileMeta::read_bytes_header(tmp_buf)
                {
                    let header_len = n - rest.len();
                    let crc_len = if minor >= 2 { 5 } else { 0 };
                    if let Some(want) = (sz as usize).checked_add(header_len).and_then(|v| v.checked_add(crc_len))
                        && want <= n
                    {
                        return Ok(initial_buf[..want].to_vec());
                    }
                }
            }
            Err(err) if err.kind() == ErrorKind::Interrupted => continue,
            #[cfg(unix)]
            Err(err) if err.raw_os_error() == Some(libc::EISDIR) => {
                return Err(Error::FileNotFound);
            }
            Err(err) => {
                if err.kind() == ErrorKind::IsADirectory {
                    return Err(Error::FileNotFound);
                }
                return Err(Error::from(rustfs_filemeta::Error::from(err)));
            }
        }
    }

    if reached_eof {
        let mut cursor = std::io::Cursor::new(&initial_buf[..n]);
        return Ok(read_xl_meta_no_data_sync(&mut cursor, n)?);
    }

    let size = size_fn(reader)?;
    let mut chained = std::io::Read::chain(std::io::Cursor::new(&initial_buf[..n]), reader);
    Ok(read_xl_meta_no_data_sync(&mut chained, size)?)
}

fn read_metadata_only_std(opened: std::io::Result<std::fs::File>) -> Result<(Vec<u8>, Option<OffsetDateTime>)> {
    let mut f = opened.map_err(to_file_error)?;
    let res = read_metadata_only_from_reader(&mut f, |file| {
        let meta = file.metadata().map_err(to_file_error)?;
        if meta.is_dir() {
            return Err(Error::FileNotFound);
        }
        usize::try_from(meta.len()).map_err(Error::other)
    });
    #[cfg(not(unix))]
    if res.is_err() && f.metadata().is_ok_and(|m| m.is_dir()) {
        return Err(Error::FileNotFound);
    }
    Ok((res?, None))
}

/// Reads the `xl.meta` header/metadata envelope and 5-byte CRC for directory
/// walks (matching `read_xl_meta_no_data_sync`) without reading trailing
/// `InlineData` object bodies. If the header or metadata envelope is corrupt or
/// truncated, returns the read prefix so downstream `FileMeta::load` rejects it
/// without aborting the directory walk.
fn read_listing_metadata_bytes_std(
    opened: std::io::Result<std::fs::File>,
) -> core::result::Result<(Vec<u8>, Option<OffsetDateTime>), ReadAllError> {
    let mut file = opened.map_err(ReadAllError::Open)?;
    let mut initial_buf = [0u8; LISTING_META_INITIAL_READ_BYTES];
    let mut n = 0;
    let mut reached_eof = false;

    while n < LISTING_META_INITIAL_READ_BYTES {
        match std::io::Read::read(&mut file, &mut initial_buf[n..]) {
            Ok(0) => {
                reached_eof = true;
                break;
            }
            Ok(read_bytes) => {
                n += read_bytes;
                if let Ok((tmp_buf, 1, minor @ 1..)) = FileMeta::check_xl2_v1(&initial_buf[..n])
                    && let Ok((sz, rest)) = FileMeta::read_bytes_header(tmp_buf)
                {
                    let header_len = n - rest.len();
                    let crc_len = if minor >= 2 { 5 } else { 0 };
                    if let Some(want) = (sz as usize).checked_add(header_len).and_then(|v| v.checked_add(crc_len))
                        && want <= n
                    {
                        return Ok((initial_buf[..want].to_vec(), None));
                    }
                }
            }
            Err(err) if err.kind() == ErrorKind::Interrupted => continue,
            #[cfg(unix)]
            Err(err) if err.raw_os_error() == Some(libc::EISDIR) => {
                return Err(ReadAllError::Disk(DiskError::FileNotFound));
            }
            Err(err) => {
                #[cfg(not(unix))]
                if file.metadata().is_ok_and(|m| m.is_dir()) {
                    return Err(ReadAllError::Disk(DiskError::FileNotFound));
                }
                return Err(ReadAllError::Disk(to_file_error(err).into()));
            }
        }
    }

    if n == 0 {
        return Ok((Vec::new(), None));
    }

    if !reached_eof && let Ok((tmp_buf, major, minor)) = FileMeta::check_xl2_v1(&initial_buf) {
        let metadata = file.metadata().map_err(|err| ReadAllError::Disk(to_file_error(err).into()))?;
        let size = usize::try_from(metadata.len()).map_err(|err| ReadAllError::Disk(DiskError::other(err)))?;
        let want = match (major, minor) {
            (1, 0) => Some(size),
            (1, 1..) => FileMeta::read_bytes_header(tmp_buf).ok().and_then(|(sz, rest)| {
                let header_len = initial_buf.len() - rest.len();
                let crc_len = if minor >= 2 { 5 } else { 0 };
                (sz as usize).checked_add(header_len)?.checked_add(crc_len)
            }),
            _ => Some(size),
        };
        if let Some(want) = want
            && want <= size
            && want > initial_buf.len()
        {
            let mut bytes = Vec::new();
            bytes
                .try_reserve_exact(want.saturating_add(1))
                .map_err(|err| ReadAllError::Disk(Error::other(err)))?;
            bytes.extend_from_slice(&initial_buf);
            let extra = want - initial_buf.len();
            std::io::Read::read_to_end(&mut std::io::Read::take(&mut file, extra as u64), &mut bytes)
                .map_err(|err| ReadAllError::Disk(to_file_error(err).into()))?;
            return Ok((bytes, None));
        }
    }

    Ok((initial_buf[..n].to_vec(), None))
}

const LISTING_META_BATCH_MAX_BYTES: usize = 1 << 20;

// Deliver progress before starting another blocking read. A timer checked after a
// read cannot publish completed entries while the next filesystem call is stalled.
fn stream_listing_metadata_batch(
    object_names: &[String],
    tx: tokio::sync::mpsc::UnboundedSender<ListingMetadataItem>,
    mut read: impl FnMut(&str) -> ListingMetadataItem,
) {
    let mut buffered_bytes = 0usize;
    for object_name in object_names {
        if tx.is_closed() {
            break;
        }
        let res = read(object_name);
        if let Ok(read) = &res {
            buffered_bytes = buffered_bytes.saturating_add(read.bytes.len());
        }
        let stop = res.as_ref().map_or(true, |read| read.has_namespace_child_candidate)
            || buffered_bytes >= LISTING_META_BATCH_MAX_BYTES;
        if tx.send(res).is_err() || stop {
            break;
        }
    }
}

fn parse_listing_metadata_bytes(bytes: &[u8]) -> (Option<FileMeta>, Vec<Uuid>, bool) {
    let file_meta = FileMeta::load(bytes).ok();
    let mut data_dirs = Vec::new();
    if let Some(meta) = file_meta.as_ref()
        && let Ok(dirs) = meta.get_data_dirs()
    {
        data_dirs.extend(dirs.into_iter().flatten());
        data_dirs.sort_unstable();
        data_dirs.dedup();
    }
    let counts_toward_limit = file_meta.as_ref().is_none_or(file_meta_counts_toward_limit);
    (file_meta, data_dirs, counts_toward_limit)
}

/// A UUID can hold its own key or a user prefix alongside a version's parts.
/// Inspect only this directory. The walker checks whether a candidate prefix
/// has a visible descendant, with its normal listing and cancellation limits.
fn listing_data_dir_has_candidate(
    root: &os::PublicationRoot,
    dir: &Path,
    mut cancelled: impl FnMut() -> bool,
) -> std::io::Result<bool> {
    let mut check_cancelled = || {
        if cancelled() {
            return Err(std::io::Error::from(ErrorKind::Interrupted));
        }
        Ok(())
    };
    check_cancelled()?;
    #[cfg(target_os = "linux")]
    {
        use rustix::fs::{AtFlags, FileType, RawDir, statat};

        let fd = match root.open_directory(dir) {
            Ok(fd) => fd,
            Err(err) if err.kind() == ErrorKind::NotFound => return Ok(false),
            Err(err) => return Err(err),
        };
        let mut buffer = [std::mem::MaybeUninit::<u8>::uninit(); 4096];
        let mut entries = RawDir::new(&fd, &mut buffer);
        while let Some(entry) = entries.next() {
            check_cancelled()?;
            let entry = match entry {
                Ok(entry) => entry,
                Err(rustix::io::Errno::NOENT) => break,
                Err(err) => return Err(err.into()),
            };
            let name = entry.file_name();
            if matches!(name.to_bytes(), b"." | b"..") {
                continue;
            }
            let kind = match entry.file_type() {
                FileType::Unknown => match statat(&fd, name, AtFlags::SYMLINK_NOFOLLOW) {
                    Ok(stat) => FileType::from_raw_mode(stat.st_mode),
                    Err(rustix::io::Errno::NOENT) => continue,
                    Err(err) => return Err(err.into()),
                },
                kind => kind,
            };
            if kind == FileType::Directory || (kind == FileType::RegularFile && name.to_bytes() == STORAGE_FORMAT_FILE.as_bytes())
            {
                return Ok(true);
            }
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = root;
        match std::fs::symlink_metadata(dir) {
            Ok(meta) if meta.is_dir() => {}
            Ok(_) => return Err(std::io::Error::from(ErrorKind::NotADirectory)),
            Err(err) if err.kind() == ErrorKind::NotFound => return Ok(false),
            Err(err) => return Err(err),
        }
        let entries = match std::fs::read_dir(dir) {
            Ok(entries) => entries,
            Err(err) if err.kind() == ErrorKind::NotFound => return Ok(false),
            Err(err) => return Err(err),
        };
        for entry in entries {
            check_cancelled()?;
            let (entry, kind) = match entry.and_then(|entry| entry.file_type().map(|kind| (entry, kind))) {
                Ok(pair) => pair,
                Err(err) if err.kind() == ErrorKind::NotFound => continue,
                Err(err) => return Err(err),
            };
            if kind.is_dir() || (kind.is_file() && entry.file_name() == STORAGE_FORMAT_FILE) {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

fn read_listing_metadata_entry_std(
    root: &os::PublicationRoot,
    object_dir: &Path,
) -> core::result::Result<ListingMetadataRead, ReadAllError> {
    #[cfg(target_os = "linux")]
    {
        let (dir_fd, meta_file) = root
            .open_directory_and_readonly_child(object_dir, STORAGE_FORMAT_FILE)
            .map_err(ReadAllError::Open)?;
        let (bytes, _) = read_listing_metadata_bytes_std(Ok(meta_file))?;
        let mut parsed_counts: Option<bool> = None;
        let (data_dirs, has_namespace_child_candidate) = os::has_non_data_dir_entry_lazy_from_fd(&dir_fd, || {
            let (_, data_dirs, counts) = parse_listing_metadata_bytes(&bytes);
            parsed_counts = Some(counts);
            data_dirs
        })
        .map_err(|err| ReadAllError::Disk(to_file_error(err).into()))?;
        let counts_toward_limit = parsed_counts.unwrap_or_else(|| FileMeta::bytes_count_toward_listing_limit(&bytes));
        Ok(ListingMetadataRead {
            #[cfg(test)]
            file_meta: FileMeta::load(&bytes).ok(),
            bytes,
            data_dirs,
            shared_data_dirs: Vec::new(),
            has_namespace_child_candidate,
            counts_toward_limit,
        })
    }
    #[cfg(not(target_os = "linux"))]
    {
        let metadata_path = object_dir.join(STORAGE_FORMAT_FILE);
        let (bytes, _) = read_listing_metadata_bytes_std(root.open_readonly(&metadata_path))?;
        #[cfg(test)]
        let (file_meta, data_dirs, counts_toward_limit, has_namespace_child_candidate) = {
            let (file_meta, data_dirs, counts_toward_limit) = parse_listing_metadata_bytes(&bytes);
            let has_namespace_child_candidate = os::has_non_data_dir_entry(object_dir, &data_dirs)
                .map_err(|err| ReadAllError::Disk(to_file_error(err).into()))?;
            (file_meta, data_dirs, counts_toward_limit, has_namespace_child_candidate)
        };
        #[cfg(not(test))]
        let (data_dirs, counts_toward_limit, has_namespace_child_candidate) = {
            let mut parsed_counts: Option<bool> = None;
            let (data_dirs, has_namespace_child_candidate) = os::has_non_data_dir_entry_lazy(object_dir, || {
                let (_, data_dirs, counts) = parse_listing_metadata_bytes(&bytes);
                parsed_counts = Some(counts);
                data_dirs
            })
            .map_err(|err| ReadAllError::Disk(to_file_error(err).into()))?;
            let counts_toward_limit = parsed_counts.unwrap_or_else(|| FileMeta::bytes_count_toward_listing_limit(&bytes));
            (data_dirs, counts_toward_limit, has_namespace_child_candidate)
        };

        Ok(ListingMetadataRead {
            bytes,
            #[cfg(test)]
            file_meta,
            data_dirs,
            shared_data_dirs: Vec::new(),
            has_namespace_child_candidate,
            counts_toward_limit,
        })
    }
}

/// Stamps object directories for the listing cache, reusing one handle on
/// their parent directory while consecutive objects share it.
#[derive(Default)]
struct ListingStamper {
    #[cfg(target_os = "linux")]
    parent: Option<StamperParent>,
}

/// An `O_PATH` handle on a parent directory, the RustFS generations of its
/// path and of every ancestor below the disk root when it was opened, and
/// whether stamps on its filesystem can be trusted.
#[cfg(target_os = "linux")]
struct StamperParent {
    path: PathBuf,
    dir: std::fs::File,
    generations: Vec<(usize, u64)>,
    trusted: bool,
}

/// Attempts to stamp one object while RustFS keeps moving its parent or an
/// ancestor; after that the listing reads the object without the cache.
#[cfg(target_os = "linux")]
const STAMP_ATTEMPTS: usize = 2;

/// Whether no RustFS mutation has begun on these paths since their
/// generations were observed, and none is in flight.
#[cfg(target_os = "linux")]
fn generations_unchanged(generations: &[(usize, u64)]) -> bool {
    generations
        .iter()
        .all(|&(slot, generation)| dir_listing_cache::observe(slot) == (generation, 0))
}

impl ListingStamper {
    #[cfg(target_os = "linux")]
    fn stamps(&mut self, root: &os::PublicationRoot, object_dir: &Path) -> std::io::Result<dir_listing_cache::ObjectStamps> {
        let (Some(parent), Some(name)) = (object_dir.parent(), object_dir.file_name()) else {
            return Err(std::io::Error::new(ErrorKind::InvalidInput, "object directory without a parent"));
        };
        let mut meta_path = PathBuf::from(name);
        meta_path.push(STORAGE_FORMAT_FILE);
        // The handle follows the directory it was opened on. Once RustFS
        // renames or removes that directory or any directory above it (a
        // prefix delete moves it to the trash), the path may name another
        // directory or none, so stamps taken through the old handle would
        // describe objects the path no longer leads to. Such a mutation bumps
        // the generation of the path it moves and of its ancestors, never of
        // what lies below, so the generations of the parent's path and of
        // every ancestor below the disk root are checked like a seqlock:
        // observed before the handle is opened, again before it is reused,
        // and again after the stamps. Stamps are returned only if none
        // changed and nothing was in flight; otherwise the handle is dropped
        // and the next attempt opens the path afresh.
        for _ in 0..STAMP_ATTEMPTS {
            if !self
                .parent
                .as_ref()
                .is_some_and(|open| open.path.as_path() == parent && generations_unchanged(&open.generations))
            {
                self.parent = None;
                let generations = dir_listing_cache::path_generations(parent)
                    .ok_or_else(|| std::io::Error::new(ErrorKind::InvalidInput, "object parent outside a disk root"))?;
                let dir = root.open_path_directory(parent)?;
                let trusted = dir_listing_cache::stamps_trusted_on(&dir, parent);
                self.parent = Some(StamperParent {
                    path: parent.to_path_buf(),
                    dir,
                    generations,
                    trusted,
                });
            }
            let Some(open) = &self.parent else {
                return Err(std::io::Error::new(ErrorKind::NotFound, "object parent directory"));
            };
            if !open.trusted {
                return Err(std::io::Error::new(ErrorKind::Unsupported, "no stamps on this filesystem"));
            }
            #[cfg(test)]
            run_before_object_stamp(object_dir);
            let dir = dir_listing_cache::Stamp::at(&open.dir, Path::new(name))?;
            let meta = dir_listing_cache::Stamp::at(&open.dir, &meta_path)?;
            // The generation loads must not move before the stamps.
            std::sync::atomic::fence(std::sync::atomic::Ordering::SeqCst);
            if generations_unchanged(&open.generations) {
                return Ok(dir_listing_cache::ObjectStamps { dir, meta });
            }
            self.parent = None;
        }
        Err(std::io::Error::new(ErrorKind::Interrupted, "object parent moved while it was stamped"))
    }

    #[cfg(not(target_os = "linux"))]
    fn stamps(&mut self, _root: &os::PublicationRoot, _object_dir: &Path) -> std::io::Result<dir_listing_cache::ObjectStamps> {
        Err(std::io::Error::new(ErrorKind::Unsupported, "listing caches run on Linux only"))
    }
}

/// Runs once, right before the stamper stamps `object_dir`.
#[cfg(all(test, target_os = "linux"))]
pub(crate) fn set_before_object_stamp(object_dir: &Path, hook: impl FnOnce() + Send + 'static) {
    BEFORE_OBJECT_STAMP
        .lock()
        .expect("object stamp hooks")
        .push((object_dir.to_path_buf(), Box::new(hook)));
}

#[cfg(all(test, target_os = "linux"))]
type ObjectStampHook = (PathBuf, Box<dyn FnOnce() + Send>);

#[cfg(all(test, target_os = "linux"))]
static BEFORE_OBJECT_STAMP: std::sync::Mutex<Vec<ObjectStampHook>> = std::sync::Mutex::new(Vec::new());

#[cfg(all(test, target_os = "linux"))]
fn run_before_object_stamp(object_dir: &Path) {
    let hook = {
        let mut hooks = BEFORE_OBJECT_STAMP.lock().expect("object stamp hooks");
        hooks
            .iter()
            .position(|(dir, _)| dir == object_dir)
            .map(|index| hooks.swap_remove(index).1)
    };
    if let Some(hook) = hook {
        hook();
    }
}

/// [`read_listing_metadata_entry_std`], served from memory while the object
/// directory and its `xl.meta` keep the stamps and the generation they were
/// read under (see `dir_listing_cache`).
fn read_listing_metadata_entry_cached(
    root: &os::PublicationRoot,
    object_dir: &Path,
    stamper: &mut ListingStamper,
) -> core::result::Result<ListingMetadataRead, ReadAllError> {
    let Some(slot) = dir_listing_cache::directory_slot(object_dir) else {
        return read_listing_metadata_entry_std(root, object_dir);
    };
    // Ticket, then stamps, then the read: a change after the stamps either
    // shows in the generation or leaves the stamps behind.
    let ticket = dir_listing_cache::ReadTicket::start(slot);
    let stamps = stamper.stamps(root, object_dir).ok();
    // Tests freeze the stamps of an object that still exists, so only the
    // generation can tell a change, as after a wall-clock step back.
    #[cfg(test)]
    let stamps = stamps.map(|real| dir_listing_cache::frozen_object_stamps(object_dir).unwrap_or(real));
    if let Some(stamps) = &stamps
        && let Some(cached) = dir_listing_cache::lookup_object(object_dir, slot, stamps)
    {
        let cached = cached.read();
        return Ok(ListingMetadataRead {
            bytes: cached.bytes.to_vec(),
            #[cfg(test)]
            file_meta: FileMeta::load(&cached.bytes).ok(),
            data_dirs: cached.data_dirs.to_vec(),
            shared_data_dirs: Vec::new(),
            has_namespace_child_candidate: cached.has_namespace_child_candidate,
            counts_toward_limit: cached.counts_toward_limit,
        });
    }
    let read = read_listing_metadata_entry_std(root, object_dir)?;
    if let Some(stamps) = stamps {
        dir_listing_cache::install_object(object_dir, ticket, stamps, || dir_listing_cache::ObjectRead {
            bytes: read.bytes.as_slice().into(),
            data_dirs: read.data_dirs.as_slice().into(),
            has_namespace_child_candidate: read.has_namespace_child_candidate,
            counts_toward_limit: read.counts_toward_limit,
        });
    }
    Ok(read)
}

pub(crate) fn inline_metadata_rollback_dir(version_id: Uuid, meta: &FileMeta) -> Uuid {
    let mut data_dirs = smallvec::SmallVec::<[_; 4]>::with_capacity(meta.versions.len());
    if meta
        .iter_data_dirs()
        .try_for_each(|dir| dir.map(|dir| data_dirs.push(dir)))
        .is_err()
    {
        data_dirs.clear();
    }
    let first_candidate = Uuid::from_u128(version_id.as_u128() ^ INLINE_METADATA_ROLLBACK_DIR_XOR);
    if !first_candidate.is_nil() && !data_dirs.contains(&Some(first_candidate)) {
        return first_candidate;
    }

    let used_data_dirs = data_dirs.into_iter().flatten().collect();
    inline_metadata_rollback_dir_with_used_dirs(version_id, &used_data_dirs)
}

fn inline_metadata_rollback_dir_with_used_dirs(version_id: Uuid, used_data_dirs: &HashSet<Uuid>) -> Uuid {
    let base = version_id.as_u128() ^ INLINE_METADATA_ROLLBACK_DIR_XOR;
    let mut salt = 0u128;

    loop {
        let candidate = Uuid::from_u128(base ^ salt);
        if !candidate.is_nil() && !used_data_dirs.contains(&candidate) {
            return candidate;
        }
        salt = salt.wrapping_add(1);
    }
}

fn remove_file_if_exists(path: &Path) -> std::io::Result<()> {
    match std::fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == ErrorKind::NotFound => Ok(()),
        Err(err) => Err(err),
    }
}

fn remove_dir_all_if_exists(path: &Path) -> std::io::Result<()> {
    match std::fs::remove_dir_all(path) {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == ErrorKind::NotFound => Ok(()),
        Err(err) => Err(err),
    }
}

#[expect(clippy::too_many_arguments)]
fn snapshot_part_transaction_file(
    src: &Path,
    src_parent_fd: Option<&std::fs::File>,
    backup: &Path,
    txn_dir_fd: Option<&std::fs::File>,
    backup_name: &str,
    absent: &Path,
    absent_name: &str,
    link_absent_from: Option<(&str, &Path)>,
) -> std::io::Result<bool> {
    #[cfg(unix)]
    if let (Some(p_fd), Some(d_fd), Some(src_name)) = (src_parent_fd, txn_dir_fd, src.file_name().and_then(|n| n.to_str())) {
        use rustix::fs::{AtFlags, Mode, OFlags, linkat, openat, statat};
        return match statat(p_fd, src_name, AtFlags::SYMLINK_NOFOLLOW).map_err(std::io::Error::from) {
            Ok(st) if (st.st_mode & libc::S_IFMT) == libc::S_IFREG => linkat(p_fd, src_name, d_fd, backup_name, AtFlags::empty())
                .map(|()| true)
                .map_err(std::io::Error::from),
            Ok(st) if (st.st_mode & libc::S_IFMT) == libc::S_IFLNK => {
                Err(std::io::Error::new(ErrorKind::InvalidInput, "multipart transaction source is a symlink"))
            }
            Ok(_) => Err(std::io::Error::new(ErrorKind::InvalidData, "multipart transaction source is not a file")),
            Err(err) if err.kind() == ErrorKind::NotFound => {
                if let Some((from_name, _)) = link_absent_from
                    && linkat(d_fd, from_name, d_fd, absent_name, AtFlags::empty()).is_ok()
                {
                    return Ok(false);
                }
                openat(
                    d_fd,
                    absent_name,
                    OFlags::WRONLY | OFlags::CREATE | OFlags::TRUNC | OFlags::CLOEXEC,
                    Mode::from_raw_mode(0o666),
                )
                .map(|_| false)
                .map_err(std::io::Error::from)
            }
            Err(err) => Err(err),
        };
    }
    #[cfg(not(unix))]
    let _ = (src_parent_fd, txn_dir_fd, backup_name, absent_name);
    match std::fs::symlink_metadata(src) {
        Ok(metadata) if metadata.is_file() => std::fs::hard_link(src, backup).map(|()| true),
        Ok(metadata) if metadata.file_type().is_symlink() => {
            Err(std::io::Error::new(ErrorKind::InvalidInput, "multipart transaction source is a symlink"))
        }
        Ok(_) => Err(std::io::Error::new(ErrorKind::InvalidData, "multipart transaction source is not a file")),
        Err(err) if err.kind() == ErrorKind::NotFound => {
            if let Some((_, from_path)) = link_absent_from
                && std::fs::hard_link(from_path, absent).is_ok()
            {
                return Ok(false);
            }
            std::fs::write(absent, []).map(|()| false)
        }
        Err(err) => Err(err),
    }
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

#[cfg(target_os = "linux")]
fn open_part_dir_fd(publication_root: &os::PublicationRoot, path: &Path) -> std::io::Result<std::fs::File> {
    publication_root.open_directory(path)
}

#[cfg(all(unix, not(target_os = "linux")))]
fn open_part_dir_fd(_publication_root: &os::PublicationRoot, _path: &Path) -> std::io::Result<std::fs::File> {
    Err(std::io::Error::from(ErrorKind::Unsupported))
}

#[cfg(unix)]
fn create_and_open_part_dir_fd(publication_root: &os::PublicationRoot, path: &Path) -> std::io::Result<std::fs::File> {
    let (Some(parent), Some(name)) = (path.parent(), path.file_name()) else {
        return Err(std::io::Error::from(ErrorKind::NotFound));
    };
    let parent_fd = open_part_dir_fd(publication_root, parent)?;
    os::record_native_publication(path);
    use rustix::fs::{Mode, OFlags, mkdirat, openat};
    match mkdirat(&parent_fd, name, Mode::RWXU | Mode::RWXG | Mode::RWXO) {
        Ok(()) | Err(rustix::io::Errno::EXIST) => {}
        Err(mkdir_err) => return Err(std::io::Error::from(mkdir_err)),
    }
    openat(
        &parent_fd,
        name,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )
    .map(std::fs::File::from)
    .map_err(std::io::Error::from)
}

#[cfg(unix)]
fn mkdir_and_open_part_txn_dir(
    parent_fd: Option<&std::fs::File>,
    dir_name: &str,
    dir_path: &Path,
) -> std::io::Result<Option<Arc<std::fs::File>>> {
    if let Some(p_fd) = parent_fd {
        use rustix::fs::{Mode, OFlags, mkdirat, openat};
        mkdirat(p_fd, dir_name, Mode::from_raw_mode(0o777)).map_err(std::io::Error::from)?;
        let fd = openat(
            p_fd,
            dir_name,
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        )
        .ok()
        .map(std::fs::File::from)
        .map(Arc::new);
        return Ok(fd);
    }
    std::fs::create_dir(dir_path)?;
    Ok(open_dir_fd(dir_path).ok().map(Arc::new))
}

#[cfg(not(unix))]
fn mkdir_and_open_part_txn_dir(
    _parent_fd: Option<&std::fs::File>,
    _dir_name: &str,
    dir_path: &Path,
) -> std::io::Result<Option<Arc<std::fs::File>>> {
    std::fs::create_dir(dir_path)?;
    Ok(None)
}

#[cfg(unix)]
fn link_in_same_dir_fd(
    dir_fd: Option<&std::fs::File>,
    src_name: &str,
    src_fallback: &Path,
    dst_name: &str,
    dst_fallback: &Path,
) -> std::io::Result<()> {
    if let Some(d_fd) = dir_fd {
        return rustix::fs::linkat(d_fd, src_name, d_fd, dst_name, rustix::fs::AtFlags::empty()).map_err(std::io::Error::from);
    }
    std::fs::hard_link(src_fallback, dst_fallback)
}

#[cfg(not(unix))]
fn link_in_same_dir_fd(
    _dir_fd: Option<&std::fs::File>,
    _src_name: &str,
    src_fallback: &Path,
    _dst_name: &str,
    dst_fallback: &Path,
) -> std::io::Result<()> {
    std::fs::hard_link(src_fallback, dst_fallback)
}

#[cfg(unix)]
fn create_new_in_dir_fd(dir_fd: Option<&std::fs::File>, name: &str, fallback_path: &Path) -> std::io::Result<std::fs::File> {
    if let Some(d_fd) = dir_fd {
        use rustix::fs::{Mode, OFlags, openat};
        let fd = openat(
            d_fd,
            name,
            OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::CLOEXEC,
            Mode::from_raw_mode(0o666),
        )
        .map_err(std::io::Error::from)?;
        return Ok(std::fs::File::from(fd));
    }
    std::fs::OpenOptions::new().create_new(true).write(true).open(fallback_path)
}

#[cfg(not(unix))]
fn create_new_in_dir_fd(_dir_fd: Option<&std::fs::File>, _name: &str, fallback_path: &Path) -> std::io::Result<std::fs::File> {
    std::fs::OpenOptions::new().create_new(true).write(true).open(fallback_path)
}

#[cfg(unix)]
fn rename_in_same_dir_fd(
    parent_fd: Option<&std::fs::File>,
    src_name: Option<&str>,
    src_fallback: &Path,
    dst_name: Option<&str>,
    dst_fallback: &Path,
) -> std::io::Result<()> {
    if let (Some(p_fd), Some(s_name), Some(d_name)) = (parent_fd, src_name, dst_name) {
        return rustix::fs::renameat(p_fd, s_name, p_fd, d_name).map_err(std::io::Error::from);
    }
    std::fs::rename(src_fallback, dst_fallback)
}

#[cfg(not(unix))]
fn rename_in_same_dir_fd(
    _parent_fd: Option<&std::fs::File>,
    _src_name: Option<&str>,
    src_fallback: &Path,
    _dst_name: Option<&str>,
    dst_fallback: &Path,
) -> std::io::Result<()> {
    std::fs::rename(src_fallback, dst_fallback)
}

#[cfg(unix)]
fn part_txn_files_ready_with_stamp(
    txn_dir_fd: Option<&std::fs::File>,
    publish_meta_path: &Path,
    transaction_meta_path: &Path,
    expected_len: u64,
) -> Option<Option<multipart_source_state::FileStamp>> {
    if let Some(d_fd) = txn_dir_fd {
        use rustix::fs::{AtFlags, statat};
        let pub_st = statat(d_fd, PART_TRANSACTION_PUBLISH_META, AtFlags::SYMLINK_NOFOLLOW)
            .ok()
            .filter(|st| (st.st_mode & libc::S_IFMT) == libc::S_IFREG)?;
        let new_ok = statat(d_fd, PART_TRANSACTION_NEW_META, AtFlags::SYMLINK_NOFOLLOW)
            .is_ok_and(|st| (st.st_mode & libc::S_IFMT) == libc::S_IFREG && st.st_size as u64 == expected_len);
        return new_ok.then(|| multipart_source_state::FileStamp::from_stat(&pub_st));
    }
    (publish_meta_path.is_file()
        && std::fs::metadata(transaction_meta_path).is_ok_and(|m| m.is_file() && m.len() == expected_len))
    .then_some(None)
}

#[cfg(not(unix))]
fn part_txn_files_ready_with_stamp(
    _txn_dir_fd: Option<&std::fs::File>,
    publish_meta_path: &Path,
    transaction_meta_path: &Path,
    expected_len: u64,
) -> Option<Option<multipart_source_state::FileStamp>> {
    (publish_meta_path.is_file()
        && std::fs::metadata(transaction_meta_path).is_ok_and(|m| m.is_file() && m.len() == expected_len))
    .then_some(None)
}

#[cfg(test)]
fn part_txn_files_ready(
    txn_dir_fd: Option<&std::fs::File>,
    publish_meta_path: &Path,
    transaction_meta_path: &Path,
    expected_len: u64,
) -> bool {
    part_txn_files_ready_with_stamp(txn_dir_fd, publish_meta_path, transaction_meta_path, expected_len).is_some()
}

#[cfg(unix)]
fn check_part_txn_dir_in_parent_fd(
    parent_fd: Option<&std::fs::File>,
    dir_name: Option<&str>,
    fallback_path: &Path,
) -> std::io::Result<Result<bool>> {
    if let (Some(p_fd), Some(name)) = (parent_fd, dir_name) {
        return match rustix::fs::statat(p_fd, name, rustix::fs::AtFlags::SYMLINK_NOFOLLOW).map_err(std::io::Error::from) {
            Ok(st) if (st.st_mode & libc::S_IFMT) == libc::S_IFDIR => Ok(Ok(true)),
            Ok(_) => Ok(Err(DiskError::FileCorrupt)),
            Err(err) if err.kind() == ErrorKind::NotFound => Ok(Ok(false)),
            Err(err) => Ok(Err(to_file_error(err).into())),
        };
    }
    match std::fs::symlink_metadata(fallback_path) {
        Ok(metadata) if metadata.is_dir() => Ok(Ok(true)),
        Ok(_) => Ok(Err(DiskError::FileCorrupt)),
        Err(err) if err.kind() == ErrorKind::NotFound => Ok(Ok(false)),
        Err(err) => Ok(Err(to_file_error(err).into())),
    }
}

#[cfg(not(unix))]
fn check_part_txn_dir_in_parent_fd(
    _parent_fd: Option<&std::fs::File>,
    _dir_name: Option<&str>,
    fallback_path: &Path,
) -> std::io::Result<Result<bool>> {
    match std::fs::symlink_metadata(fallback_path) {
        Ok(metadata) if metadata.is_dir() => Ok(Ok(true)),
        Ok(_) => Ok(Err(DiskError::FileCorrupt)),
        Err(err) if err.kind() == ErrorKind::NotFound => Ok(Ok(false)),
        Err(err) => Ok(Err(to_file_error(err).into())),
    }
}

#[cfg(unix)]
fn unlink_in_dir_fd(dir_fd: Option<&std::fs::File>, name: &str, fallback_path: &Path) -> std::io::Result<()> {
    if let Some(d_fd) = dir_fd {
        return rustix::fs::unlinkat(d_fd, name, rustix::fs::AtFlags::empty()).map_err(std::io::Error::from);
    }
    std::fs::remove_file(fallback_path)
}

#[cfg(not(unix))]
fn unlink_in_dir_fd(_dir_fd: Option<&std::fs::File>, _name: &str, fallback_path: &Path) -> std::io::Result<()> {
    std::fs::remove_file(fallback_path)
}

#[cfg(unix)]
fn rmdir_in_dir_fd(dir_fd: Option<&std::fs::File>, name: &str, fallback_path: &Path) -> std::io::Result<()> {
    if let Some(d_fd) = dir_fd {
        return rustix::fs::unlinkat(d_fd, name, rustix::fs::AtFlags::REMOVEDIR).map_err(std::io::Error::from);
    }
    std::fs::remove_dir(fallback_path)
}

#[cfg(not(unix))]
fn rmdir_in_dir_fd(_dir_fd: Option<&std::fs::File>, _name: &str, fallback_path: &Path) -> std::io::Result<()> {
    std::fs::remove_dir(fallback_path)
}

struct PreparedPartTxnReceipt {
    src_volume_dir: PathBuf,
    dst_volume_dir: PathBuf,
    src_file_path: PathBuf,
    dst_file_path: PathBuf,
    dst_meta_path: PathBuf,
    transaction_path: PathBuf,
    meta: Bytes,
    part_info: ObjectPartInfo,
    had_old_data: bool,
    had_old_meta: bool,
    admission: Option<multipart_staging::MultipartSourceAdmission>,
    upload_lock: Option<multipart_staging::UploadLockHandle>,
    txn_namespace_lock: os::NamespaceMutationLockHandle,
    src_parent_fd: Option<Arc<std::fs::File>>,
    txn_dir_fd: Option<Arc<std::fs::File>>,
    txn_parent_fd: Option<Arc<std::fs::File>>,
}

struct PublishedPartTxnReceipt {
    current_data_path: PathBuf,
    current_meta_path: PathBuf,
    transaction_path: PathBuf,
    had_old_data: bool,
    had_old_meta: bool,
    admission: Option<multipart_staging::MultipartSourceAdmission>,
    upload_lock: Option<multipart_staging::UploadLockHandle>,
    txn_namespace_lock: os::NamespaceMutationLockHandle,
    txn_dir_fd: Option<Arc<std::fs::File>>,
    txn_parent_fd: Option<Arc<std::fs::File>>,
}

const PART_TXN_RECEIPTS_PER_SHARD: usize = 64;

static PREPARED_PART_TXN_RECEIPTS: std::sync::LazyLock<os::ShardedPathCache<PreparedPartTxnReceipt>> =
    std::sync::LazyLock::new(|| os::ShardedPathCache::new(PART_TXN_RECEIPTS_PER_SHARD));

static PUBLISHED_PART_TXN_RECEIPTS: std::sync::LazyLock<os::ShardedPathCache<PublishedPartTxnReceipt>> =
    std::sync::LazyLock::new(|| os::ShardedPathCache::new(PART_TXN_RECEIPTS_PER_SHARD));

fn put_prepared_part_txn_receipt(transaction_path: &Path, entry: PreparedPartTxnReceipt) {
    PREPARED_PART_TXN_RECEIPTS.insert(transaction_path, entry);
}

fn take_prepared_part_txn_receipt(transaction_path: &Path) -> Option<PreparedPartTxnReceipt> {
    PREPARED_PART_TXN_RECEIPTS.remove(transaction_path)
}

fn put_published_part_txn_receipt(transaction_path: &Path, entry: PublishedPartTxnReceipt) {
    PUBLISHED_PART_TXN_RECEIPTS.insert(transaction_path, entry);
}

fn take_published_part_txn_receipt(transaction_path: &Path) -> Option<PublishedPartTxnReceipt> {
    PUBLISHED_PART_TXN_RECEIPTS.remove(transaction_path)
}

fn clear_part_txn_receipts_under(io_root: &Path, root: &Path) {
    for prefix in [io_root, root] {
        PREPARED_PART_TXN_RECEIPTS.retain_outside_prefix(prefix);
        PUBLISHED_PART_TXN_RECEIPTS.retain_outside_prefix(prefix);
    }
}

fn restore_part_transaction_file(current: &Path, backup: &Path, absent: &Path, restore: &Path) -> std::io::Result<()> {
    os::record_native_publication(current);
    match std::fs::symlink_metadata(backup) {
        Ok(metadata) if metadata.is_file() => {
            remove_file_if_exists(restore)?;
            std::fs::hard_link(backup, restore)?;
            std::fs::rename(restore, current)
        }
        Ok(_) => Err(std::io::Error::new(ErrorKind::InvalidData, "multipart transaction backup is not a file")),
        Err(err) if err.kind() == ErrorKind::NotFound && absent.is_file() => remove_file_if_exists(current),
        Err(err) => Err(err),
    }
}

async fn write_delete_rollback_file(
    publication_root: &os::PublicationRoot,
    volume: &str,
    object_dir: &Path,
    rollback_dir: Uuid,
    name: &'static str,
    data: &[u8],
    namespace_owner: Option<Arc<dyn Send + Sync>>,
) -> Result<()> {
    write_delete_rollback_files(
        publication_root,
        volume,
        object_dir,
        rollback_dir,
        &[],
        &[(name, data)],
        None,
        namespace_owner,
    )
    .await
    .map(|_| ())
}

#[cfg(target_os = "linux")]
fn try_publish_unnamed_delete_receipt(directory: &std::fs::File, data: &[u8], sync: bool) -> std::io::Result<bool> {
    use rustix::{
        fs::{AtFlags, CWD, Mode, OFlags, linkat, openat},
        io::Errno,
    };
    use std::os::fd::AsRawFd as _;

    let mut file = match openat(
        directory,
        ".",
        OFlags::TMPFILE | OFlags::WRONLY | OFlags::CLOEXEC,
        Mode::RUSR | Mode::WUSR,
    ) {
        Ok(fd) => std::fs::File::from(fd),
        Err(Errno::NOTSUP | Errno::NOSYS | Errno::ISDIR | Errno::INVAL | Errno::NOENT | Errno::ACCESS | Errno::PERM) => {
            return Ok(false);
        }
        Err(err) => return Err(err.into()),
    };
    std::io::Write::write_all(&mut file, data)?;
    if sync {
        file.sync_data()?;
    }
    // Linking via procfs also works when the service user lacks CAP_DAC_READ_SEARCH.
    let source = format!("/proc/self/fd/{}", file.as_raw_fd());
    match linkat(CWD, source.as_str(), directory, DELETE_QUORUM_COMMITTED_FILE, AtFlags::SYMLINK_FOLLOW) {
        Ok(()) => Ok(true),
        Err(Errno::EXIST | Errno::NOSYS | Errno::NOTSUP | Errno::ACCESS | Errno::PERM | Errno::NOENT | Errno::XDEV) => Ok(false),
        Err(err) => Err(err.into()),
    }
}

#[allow(clippy::too_many_arguments)]
async fn write_delete_rollback_files(
    publication_root: &os::PublicationRoot,
    volume: &str,
    object_dir: &Path,
    rollback_dir: Uuid,
    remove_before_publish: &[&'static str],
    files: &[(&'static str, &[u8])],
    inspect_object: Option<&str>,
    namespace_owner: Option<Arc<dyn Send + Sync>>,
) -> Result<Option<crate::disk::DeleteRecoveryInspection>> {
    let backup_dir = object_dir.join(rollback_dir.to_string());
    os::record_native_publication(&backup_dir);
    let mut removed_entries = Vec::with_capacity(remove_before_publish.len());
    for &name in remove_before_publish {
        let path = backup_dir.join(name);
        let lease = os::acquire_namespace_mutation_lease_with_owner(&path, namespace_owner.clone()).await;
        removed_entries.push((name, path, lease));
    }
    let mut entries = Vec::with_capacity(files.len());
    // Publication and cleanup both acquire FINISHED before the quorum receipt.
    for &(name, data) in files {
        let path = backup_dir.join(name);
        let lease = os::acquire_namespace_mutation_lease_with_owner(&path, namespace_owner.clone()).await;
        entries.push((name, path, data.to_vec(), lease));
    }
    let inspect_lease = if inspect_object.is_some() {
        Some(os::acquire_namespace_mutation_lease_with_owner(object_dir, namespace_owner.clone()).await)
    } else {
        None
    };
    let Some(first_lease) = entries
        .first()
        .map(|(_, _, _, lease)| Arc::clone(lease))
        .or_else(|| removed_entries.first().map(|(_, _, lease)| Arc::clone(lease)))
    else {
        return Ok(None);
    };
    let sync = effective_durability(volume).syncs_recovery_protocol_state();
    #[cfg(target_os = "linux")]
    let io_root = publication_root.io_path();
    #[cfg(not(target_os = "linux"))]
    let io_root = publication_root.path();
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    let publication_root = publication_root.clone();
    let staging_root = io_root.join(RUSTFS_META_TMP_BUCKET);
    let io_root = io_root.to_path_buf();
    let object_dir_buf = object_dir.to_path_buf();
    let volume_str = volume.to_owned();
    let inspect_object = inspect_object.map(str::to_owned);
    let recovery_scope = delete_recovery::recovery_operation_scope();
    os::run_blocking_namespace_operation_with_sync(first_lease, sync, move || {
        #[cfg(target_os = "macos")]
        let use_relative_backup_fd = backup_dir.as_os_str().len() > os::MACOS_PATH_LIMIT
            || removed_entries
                .iter()
                .any(|(_, path, _)| path.as_os_str().len() > os::MACOS_PATH_LIMIT)
            || entries
                .iter()
                .any(|(_, path, _, _)| path.as_os_str().len() > os::MACOS_PATH_LIMIT);
        #[cfg(target_os = "linux")]
        let backup_fd = match publication_root.open_directory(&backup_dir) {
            Ok(dir) => Some(dir),
            Err(err) if err.kind() == ErrorKind::NotFound => None,
            Err(err) => return Err(err),
        };
        #[cfg(target_os = "macos")]
        let (mut macos_object_fd, mut backup_fd) = if use_relative_backup_fd {
            match macos_rollback::open_parent(&backup_dir, publication_root.path()) {
                Ok((object_fd, rollback_fd)) => (Some(object_fd), Some(rollback_fd)),
                Err(err) if err.kind() == ErrorKind::NotFound => (None, None),
                Err(err) if err.raw_os_error() == Some(libc::ELOOP) => return Err(DiskError::InvalidPath.into()),
                Err(err) => return Err(err),
            }
        } else {
            (None, None)
        };
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        let backup_fd: Option<std::fs::File> = None;
        #[cfg(target_os = "linux")]
        let mut receipt_missing = false;
        for (name, path) in removed_entries
            .iter()
            .map(|(name, path, _)| (*name, path))
            .chain(entries.iter().map(|(name, path, _, _)| (*name, path)))
        {
            #[cfg(any(target_os = "linux", target_os = "macos"))]
            if let Some(fd) = &backup_fd {
                use rustix::fs::{AtFlags, FileType, statat};
                match statat(fd, name, AtFlags::SYMLINK_NOFOLLOW) {
                    Ok(stat) if FileType::from_raw_mode(stat.st_mode) == FileType::Symlink => {
                        return Err(DiskError::InvalidPath.into());
                    }
                    Ok(_) => {}
                    Err(rustix::io::Errno::NOENT) => {
                        #[cfg(target_os = "linux")]
                        {
                            receipt_missing |= name == DELETE_QUORUM_COMMITTED_FILE;
                        }
                    }
                    Err(err) => return Err(err.into()),
                }
                continue;
            }
            #[cfg(target_os = "macos")]
            if use_relative_backup_fd {
                reject_local_disk_symlink_components(&io_root, &object_dir_buf).map_err(std::io::Error::from)?;
                continue;
            }
            #[cfg(not(any(target_os = "linux", target_os = "macos")))]
            let _ = name;
            reject_local_disk_symlink_components(&io_root, path).map_err(std::io::Error::from)?;
        }
        #[cfg(target_os = "macos")]
        let backup_dir_existed = if use_relative_backup_fd {
            backup_fd.is_some()
        } else {
            backup_dir.is_dir()
        };
        #[cfg(not(target_os = "macos"))]
        let backup_dir_existed = backup_fd.is_some() || backup_dir.is_dir();
        #[cfg(target_os = "linux")]
        let published = if receipt_missing
            && removed_entries.is_empty()
            && let (Some(fd), [(DELETE_QUORUM_COMMITTED_FILE, path, data, _)]) = (&backup_fd, entries.as_slice())
        {
            #[cfg(test)]
            run_owned_file_before_open(path);
            #[cfg(not(test))]
            let _ = path;
            try_publish_unnamed_delete_receipt(fd, data, sync)?
        } else {
            false
        };
        #[cfg(not(target_os = "linux"))]
        let published = false;
        let staging_dir = if published {
            None
        } else {
            reject_local_disk_symlink_components(&io_root, &staging_root).map_err(std::io::Error::from)?;
            for (name, path, _) in &removed_entries {
                #[cfg(all(any(test, feature = "test-util"), not(windows)))]
                os::prepared_publication_test_hooks::run(os::prepared_publication_test_hooks::Stage::Remove, path);
                #[cfg(target_os = "macos")]
                if use_relative_backup_fd && backup_fd.is_none() {
                    continue;
                }
                match delete_recovery::unlink_child_file(backup_fd.as_ref(), name, path) {
                    Ok(()) => {}
                    Err(err) if err.kind() == ErrorKind::NotFound => {}
                    Err(err) => return Err(err),
                }
            }
            if backup_fd.is_none() {
                #[cfg(target_os = "macos")]
                if use_relative_backup_fd {
                    os::mkdir_all_below_existing_base_std(&object_dir_buf, &io_root, &publication_root).map_err(|err| {
                        if err.raw_os_error() == Some(libc::ELOOP)
                            || (err.raw_os_error() == Some(libc::ENOTDIR)
                                && matches!(
                                    reject_local_disk_symlink_components(&io_root, &object_dir_buf),
                                    Err(DiskError::InvalidPath)
                                ))
                        {
                            DiskError::InvalidPath.into()
                        } else {
                            err
                        }
                    })?;
                    let (object_fd, rollback_fd, _) =
                        macos_rollback::create_and_open_parent(&backup_dir, publication_root.path()).map_err(|err| {
                            if err.raw_os_error() == Some(libc::ELOOP) {
                                DiskError::InvalidPath.into()
                            } else {
                                err
                            }
                        })?;
                    macos_object_fd = Some(object_fd);
                    backup_fd = Some(rollback_fd);
                } else {
                    std::fs::create_dir_all(&backup_dir)?;
                }
                #[cfg(not(target_os = "macos"))]
                std::fs::create_dir_all(&backup_dir)?;
            }
            std::fs::create_dir_all(&staging_root)?;
            // tempfile's Windows `persist` hands both the staged and the final path
            // straight to `MoveFileExW`, bypassing std's long-path handling, so a
            // deep object key failed every delete at MAX_PATH (rustfs#8545).
            let staging_root = rustfs_utils::extended_length_path(&staging_root)?;
            // Private directory staging is reclaimed by existing tmp cleanup after
            // a crash and cannot leave a regular artifact in the user's bucket.
            let staging_dir = tempfile::Builder::new()
                .prefix(".delete-rollback-")
                .tempdir_in(&staging_root)?;
            for (name, path, data, _) in &entries {
                #[cfg(test)]
                run_owned_file_before_open(path);
                let destination = rustfs_utils::extended_length_path(path)?;
                let staged_path = staging_dir.path().join(name);
                let mut staged_options = std::fs::OpenOptions::new();
                staged_options.write(true).create_new(true);
                #[cfg(unix)]
                {
                    use std::os::unix::fs::OpenOptionsExt;
                    staged_options.mode(0o600);
                }
                let mut staged = staged_options.open(&staged_path)?;
                std::io::Write::write_all(&mut staged, data)?;
                if sync && !data.is_empty() {
                    staged.sync_data()?;
                }
                // Close the writer before publishing via std::fs::rename, which applies
                // verbatim long-path normalization and POSIX-semantics replacement on Windows.
                drop(staged);
                delete_recovery::rename_into_dir_fd(&staged_path, backup_fd.as_ref(), name, &destination)?;
            }
            Some(staging_dir)
        };
        if sync {
            os::fsync_directory_handle_std(&backup_dir, backup_fd.as_ref())?;
            if !backup_dir_existed && let Some(parent) = backup_dir.parent() {
                #[cfg(target_os = "macos")]
                os::fsync_directory_handle_std(parent, macos_object_fd.as_ref())?;
                #[cfg(not(target_os = "macos"))]
                os::fsync_dir_std(parent)?;
            }
        }
        drop(staging_dir);
        let inspected = inspect_object
            .map(|object| {
                delete_recovery::inspection_with_markers_bounded(
                    &object_dir_buf,
                    &volume_str,
                    &object,
                    rollback_dir,
                    recovery_scope.as_ref().map(|scope| scope.budget.as_ref()),
                )
                .map(|(state, _)| state)
            })
            .transpose();
        // Rebind before a durable publication can vote in the coordinator.
        #[cfg(target_os = "linux")]
        if let Some(fd) = &backup_fd
            && !os::same_inode(fd, &publication_root.open_directory(&backup_dir)?)?
        {
            return Err(DiskError::OutdatedXLMeta.into());
        }
        if entries.iter().any(|(name, _, _, _)| *name == DELETE_QUORUM_COMMITTED_FILE)
            && let Some(scope) = recovery_scope.as_ref()
        {
            scope.receipt_published();
        }
        drop((removed_entries, entries, inspect_lease));
        Ok(inspected)
    })
    .await
    .map_err(to_file_error)?
}

#[cfg(test)]
async fn restore_metadata_backup(
    object_dir: &Path,
    xl_path: &Path,
    rollback_dir: Uuid,
    publication_root: &os::PublicationRoot,
) -> Result<()> {
    restore_metadata_backup_with_namespace_owner(object_dir, xl_path, rollback_dir, publication_root, None).await
}

async fn restore_metadata_backup_with_namespace_owner(
    object_dir: &Path,
    xl_path: &Path,
    rollback_dir: Uuid,
    publication_root: &os::PublicationRoot,
    namespace_owner: Option<Arc<dyn Send + Sync>>,
) -> Result<()> {
    let rollback_path = object_dir.join(rollback_dir.to_string());
    let backup_path = rollback_path.join(STORAGE_FORMAT_FILE_BACKUP);
    #[cfg(target_os = "macos")]
    if backup_path.as_os_str().len() > os::MACOS_PATH_LIMIT {
        os::record_native_publication(xl_path);
        let lease = os::acquire_namespace_mutation_lease_with_owner(xl_path, namespace_owner).await;
        let target = xl_path.to_path_buf();
        let root = publication_root.clone();
        return os::run_blocking_namespace_operation(lease, move || {
            dir_listing_cache::with_namespace_change([backup_path.as_path(), target.as_path()], || {
                #[cfg(any(test, feature = "test-util"))]
                {
                    use os::prepared_publication_test_hooks::{Stage, run};
                    run(Stage::Rename, &backup_path);
                    run(Stage::Rename, &target);
                }
                macos_rollback::restore(&rollback_path, root.path())
            })
        })
        .await
        .map_err(macos_rollback::map_io_error);
    }
    os::rename_all_with_owner(&backup_path, xl_path, object_dir, publication_root, namespace_owner.clone()).await?;
    // A synthetic inline rollback dir held only the backup the rename above
    // just consumed; reclaim it so the object dir can empty out. A real data
    // dir still holds its parts, so the non-recursive remove is a benign
    // no-op there (mirrors restore_delete_rollback).
    let _ = os::remove_dir_with_owner(&rollback_path, namespace_owner.clone()).await;
    Ok(())
}

#[cfg(target_os = "macos")]
async fn restore_delete_rollback_macos_with_namespace_owner(
    volume: &str,
    object_dir: &Path,
    xl_path: &Path,
    rollback_dir: Uuid,
    publication_root: &os::PublicationRoot,
    namespace_owner: Option<Arc<dyn Send + Sync>>,
) -> Result<()> {
    use rustix::fs::{AtFlags, Dir, FileType, Mode, mkdirat, renameat, statat, unlinkat};
    use rustix::io::Errno;
    use std::ffi::OsStr;
    use std::io::Read as _;

    let tx_name = rollback_dir.to_string();
    let rollback_path = object_dir.join(&tx_name);
    let (object_fd, rollback_fd) = match macos_rollback::open_parent(&rollback_path, publication_root.path()) {
        Ok(pair) => pair,
        Err(err) if err.kind() == ErrorKind::NotFound => {
            return remove_version_delete_markers(volume, object_dir, rollback_dir, namespace_owner).await;
        }
        Err(err) => return Err(macos_rollback::map_io_error(err)),
    };
    match statat(&rollback_fd, DELETE_QUORUM_COMMITTED_FILE, AtFlags::SYMLINK_NOFOLLOW) {
        Ok(_) => return Err(DiskError::FileCorrupt),
        Err(Errno::NOENT) => {}
        Err(err) => return Err(to_file_error(err.into()).into()),
    }
    let recovery_journal = match statat(&rollback_fd, delete_recovery::PREPARED, AtFlags::SYMLINK_NOFOLLOW) {
        Ok(st) if FileType::from_raw_mode(st.st_mode).is_file() => {
            let mut file = macos_rollback::open_regular_file_at(&rollback_fd, delete_recovery::PREPARED)
                .map_err(macos_rollback::map_io_error)?
                .ok_or(DiskError::FileNotFound)?;
            let mut bytes = Vec::new();
            file.read_to_end(&mut bytes).map_err(to_file_error)?;
            let journal: super::DeleteRecoveryJournal = serde_json::from_slice(&bytes)?;
            if journal.volume != volume || journal.transaction != rollback_dir {
                return Err(DiskError::FileCorrupt);
            }
            Some(journal)
        }
        Ok(_) => return Err(DiskError::InvalidPath),
        Err(Errno::NOENT) => None,
        Err(err) => return Err(to_file_error(err.into()).into()),
    };

    let scope = delete_recovery::recovery_operation_scope();
    let reserve_budget = || -> Result<()> {
        if let Some(ref scope) = scope {
            scope.budget.reserve(1)?;
        }
        Ok(())
    };
    let mut staged_names = Vec::new();
    let mut remove_new_metadata = false;
    {
        let mut entries = Dir::new(rollback_fd.try_clone().map_err(to_file_error)?).map_err(|e| to_file_error(e.into()))?;
        loop {
            reserve_budget()?;
            let next = loop {
                match entries.next() {
                    Some(Ok(entry)) if matches!(entry.file_name().to_bytes(), b"." | b"..") => continue,
                    other => break other,
                }
            };
            let Some(entry) = next else { break };
            let entry = entry.map_err(|e| to_file_error(e.into()))?;
            let raw_name = entry.file_name();
            let name = raw_name.to_str().map_err(|_| DiskError::FileCorrupt)?.to_owned();
            if name == DELETE_MARKER_ROLLBACK_FILE {
                remove_new_metadata = true;
            } else if name != STORAGE_FORMAT_FILE_BACKUP
                && name != DELETE_QUORUM_COMMITTED_FILE
                && name != delete_recovery::PREPARED
                && name != delete_recovery::TARGET
                && name != delete_recovery::FINISHED
            {
                if let Some(journal) = &recovery_journal {
                    let id = Uuid::parse_str(&name).map_err(|_| DiskError::FileCorrupt)?;
                    let kind = match entry.file_type() {
                        FileType::Unknown => FileType::from_raw_mode(
                            statat(&rollback_fd, raw_name, AtFlags::SYMLINK_NOFOLLOW)
                                .map_err(|e| to_file_error(e.into()))?
                                .st_mode,
                        ),
                        kind => kind,
                    };
                    if !journal.data_dirs.contains(&id) || !kind.is_dir() {
                        return Err(DiskError::FileCorrupt);
                    }
                }
                staged_names.push(name);
            }
        }
    }

    let sync = effective_durability(volume).syncs_recovery_protocol_state();
    let had_staged_paths = !staged_names.is_empty();
    for staged_name in staged_names {
        let src = rollback_path.join(&staged_name);
        let dst = object_dir.join(&staged_name);
        if recovery_journal.is_some() {
            let staged_fd = std::fs::File::from(
                macos_rollback::open_dir_component(&rollback_fd, OsStr::new(&staged_name))
                    .map_err(macos_rollback::map_io_error)?,
            );
            let mut file_names = Vec::new();
            {
                let mut entries = Dir::new(staged_fd.try_clone().map_err(to_file_error)?).map_err(|e| to_file_error(e.into()))?;
                loop {
                    reserve_budget()?;
                    let next = loop {
                        match entries.next() {
                            Some(Ok(entry)) if matches!(entry.file_name().to_bytes(), b"." | b"..") => continue,
                            other => break other,
                        }
                    };
                    let Some(entry) = next else { break };
                    let entry = entry.map_err(|e| to_file_error(e.into()))?;
                    let raw_name = entry.file_name();
                    let name = raw_name.to_str().map_err(|_| DiskError::FileCorrupt)?.to_owned();
                    let kind = match entry.file_type() {
                        FileType::Unknown => FileType::from_raw_mode(
                            statat(&staged_fd, raw_name, AtFlags::SYMLINK_NOFOLLOW)
                                .map_err(|e| to_file_error(e.into()))?
                                .st_mode,
                        ),
                        kind => kind,
                    };
                    if !kind.is_file()
                        || (!delete_recovery_part_file(&name)
                            && ![
                                DELETE_DATA_DIR_MARKER_PREFIX,
                                RESERVED_DELETE_DATA_DIR_MARKER_PREFIX,
                                RECOVERY_DELETE_DATA_DIR_MARKER_PREFIX,
                            ]
                            .iter()
                            .any(|prefix| name == format!("{prefix}{rollback_dir}")))
                    {
                        return Err(DiskError::FileCorrupt);
                    }
                    file_names.push(name);
                }
            }
            {
                let lease = os::acquire_namespace_mutation_lease_with_owner(&dst, namespace_owner.clone()).await;
                let obj_clone = object_fd.try_clone().map_err(to_file_error)?;
                let name_clone = staged_name.clone();
                let dst_clone = dst.clone();
                os::run_blocking_namespace_operation(lease, move || {
                    let _listing_ticket = dir_listing_cache::DirMutationTicket::begin([dst_clone.as_path()]);
                    match mkdirat(&obj_clone, name_clone.as_str(), Mode::RWXU | Mode::RWXG | Mode::RWXO) {
                        Ok(()) | Err(Errno::EXIST) => Ok(()),
                        Err(err) => Err(err.into()),
                    }
                })
                .await
                .map_err(to_file_error)?;
            }
            let dst_fd = std::fs::File::from(
                macos_rollback::open_dir_component(&object_fd, OsStr::new(&staged_name)).map_err(macos_rollback::map_io_error)?,
            );
            for file_name in file_names {
                let source_path = src.join(&file_name);
                let dest_path = dst.join(&file_name);
                let lease = os::acquire_namespace_mutation_lease_with_owner(&dest_path, namespace_owner.clone()).await;
                let staged_clone = staged_fd.try_clone().map_err(to_file_error)?;
                let dst_clone = dst_fd.try_clone().map_err(to_file_error)?;
                os::run_blocking_namespace_operation(lease, move || -> std::io::Result<Result<()>> {
                    match statat(&dst_clone, file_name.as_str(), AtFlags::SYMLINK_NOFOLLOW) {
                        Ok(st) if FileType::from_raw_mode(st.st_mode).is_file() => {
                            let Some(mut src_file) = macos_rollback::open_regular_file_at(&staged_clone, &file_name)? else {
                                return Ok(Err(DiskError::FileCorrupt));
                            };
                            let Some(mut dst_file) = macos_rollback::open_regular_file_at(&dst_clone, &file_name)? else {
                                return Ok(Err(DiskError::FileCorrupt));
                            };
                            let src_len = src_file.metadata()?.len();
                            let dst_len = dst_file.metadata()?.len();
                            if src_len != dst_len {
                                return Ok(Err(DiskError::FileCorrupt));
                            }
                            let mut left = [0u8; 65536];
                            let mut right = [0u8; 65536];
                            let mut remaining = src_len;
                            while remaining > 0 {
                                let length = usize::try_from(remaining.min(left.len() as u64)).map_err(std::io::Error::other)?;
                                src_file.read_exact(&mut left[..length])?;
                                dst_file.read_exact(&mut right[..length])?;
                                if left[..length] != right[..length] {
                                    return Ok(Err(DiskError::FileCorrupt));
                                }
                                remaining -= length as u64;
                            }
                            unlinkat(&staged_clone, file_name.as_str(), AtFlags::empty()).map_err(std::io::Error::from)?;
                            Ok(Ok(()))
                        }
                        Ok(_) => Ok(Err(DiskError::InvalidPath)),
                        Err(Errno::NOENT) => {
                            let _listing_ticket =
                                dir_listing_cache::DirMutationTicket::begin([source_path.as_path(), dest_path.as_path()]);
                            renameat(&staged_clone, file_name.as_str(), &dst_clone, file_name.as_str())
                                .map_err(std::io::Error::from)?;
                            Ok(Ok(()))
                        }
                        Err(err) => Err(err.into()),
                    }
                })
                .await
                .map_err(macos_rollback::map_io_error)??;
            }
            if sync {
                let dst_lease = os::acquire_namespace_mutation_lease_with_owner(&dst, namespace_owner.clone()).await;
                let dst_clone = dst_fd.try_clone().map_err(to_file_error)?;
                os::run_blocking_namespace_operation_with_sync(dst_lease, true, move || {
                    os::fsync_directory_handle_std(&dst, Some(&dst_clone))
                })
                .await
                .map_err(to_file_error)?;
                let src_lease = os::acquire_namespace_mutation_lease_with_owner(&src, namespace_owner.clone()).await;
                let src_buf = src.clone();
                let staged_clone = staged_fd.try_clone().map_err(to_file_error)?;
                os::run_blocking_namespace_operation_with_sync(src_lease, true, move || {
                    os::fsync_directory_handle_std(&src_buf, Some(&staged_clone))
                })
                .await
                .map_err(to_file_error)?;
            }
            drop(dst_fd);
            drop(staged_fd);
            let rmdir_lease = os::acquire_namespace_mutation_lease_with_owner(&src, namespace_owner.clone()).await;
            let rb_clone = rollback_fd.try_clone().map_err(to_file_error)?;
            let _ = os::run_blocking_namespace_operation(rmdir_lease, move || {
                let _listing_ticket = dir_listing_cache::DirMutationTicket::begin([src.as_path()]);
                unlinkat(&rb_clone, staged_name.as_str(), AtFlags::REMOVEDIR).map_err(std::io::Error::from)
            })
            .await;
        } else {
            let lease = os::acquire_namespace_mutation_lease_with_owner(&dst, namespace_owner.clone()).await;
            let rb_clone = rollback_fd.try_clone().map_err(to_file_error)?;
            let obj_clone = object_fd.try_clone().map_err(to_file_error)?;
            os::run_blocking_namespace_operation(lease, move || {
                let st = statat(&rb_clone, staged_name.as_str(), AtFlags::SYMLINK_NOFOLLOW).map_err(std::io::Error::from)?;
                if FileType::from_raw_mode(st.st_mode) == FileType::Symlink {
                    return Err(std::io::Error::from_raw_os_error(libc::ELOOP));
                }
                dir_listing_cache::with_namespace_change([src.as_path(), dst.as_path()], || {
                    renameat(&rb_clone, staged_name.as_str(), &obj_clone, staged_name.as_str()).map_err(std::io::Error::from)
                })
            })
            .await
            .map_err(macos_rollback::map_io_error)?;
        }
    }

    let backup_path = rollback_path.join(STORAGE_FORMAT_FILE_BACKUP);
    let restored = if recovery_journal
        .as_ref()
        .is_some_and(|journal| journal.original_digest.is_none())
    {
        Err(DiskError::FileNotFound)
    } else {
        #[cfg(test)]
        DELETE_ROLLBACK_BACKUP_RESTORES
            .lock()
            .expect("test rollback restore record lock should not be poisoned")
            .insert(backup_path.clone());
        let lease = os::acquire_namespace_mutation_lease_with_owner(xl_path, namespace_owner.clone()).await;
        let rb_clone = rollback_fd.try_clone().map_err(to_file_error)?;
        let obj_clone = object_fd.try_clone().map_err(to_file_error)?;
        let bkp_buf = backup_path.clone();
        let xl_buf = xl_path.to_path_buf();
        os::run_blocking_namespace_operation(lease, move || {
            dir_listing_cache::with_namespace_change([bkp_buf.as_path(), xl_buf.as_path()], || {
                let st =
                    statat(&rb_clone, STORAGE_FORMAT_FILE_BACKUP, AtFlags::SYMLINK_NOFOLLOW).map_err(std::io::Error::from)?;
                if !FileType::from_raw_mode(st.st_mode).is_file() {
                    return Err(std::io::Error::from(ErrorKind::InvalidData));
                }
                renameat(&rb_clone, STORAGE_FORMAT_FILE_BACKUP, &obj_clone, STORAGE_FORMAT_FILE).map_err(std::io::Error::from)
            })
        })
        .await
        .map_err(macos_rollback::map_io_error)
    };
    let restored_backup = restored.is_ok();
    match restored {
        Ok(()) => {}
        Err(DiskError::FileNotFound) if remove_new_metadata => {
            let preserves_child_prefix = recovery_journal
                .as_ref()
                .is_some_and(delete_recovery::missing_marker_preserves_child_prefix)
                && fs::symlink_metadata(xl_path).await.is_ok_and(|metadata| metadata.is_dir());
            if !preserves_child_prefix {
                match os::remove_file_with_owner(xl_path, namespace_owner.clone()).await {
                    Ok(()) => {}
                    Err(err) if err.kind() == ErrorKind::NotFound => {}
                    Err(err) => return Err(to_file_error(err).into()),
                }
            }
        }
        Err(DiskError::FileNotFound) if had_staged_paths => return Err(DiskError::FileNotFound),
        Err(DiskError::FileNotFound) => match fs::metadata(xl_path).await {
            Ok(_) => {}
            Err(err) if err.kind() == ErrorKind::NotFound => return Err(DiskError::FileNotFound),
            Err(err) => return Err(to_file_error(err).into()),
        },
        Err(err) => return Err(err),
    }
    delete_recovery::restore_barrier(volume, object_dir, rollback_dir).await?;
    if sync {
        os::fsync_dir_with_owner(object_dir, namespace_owner.clone())
            .await
            .map_err(to_file_error)?;
    }
    if restored_backup {
        let lease = os::acquire_namespace_mutation_lease_with_owner(&backup_path, namespace_owner.clone()).await;
        let rb_clone = rollback_fd.try_clone().map_err(to_file_error)?;
        os::run_blocking_namespace_operation(lease, move || {
            let _listing_ticket = dir_listing_cache::DirMutationTicket::begin([backup_path.as_path()]);
            match unlinkat(&rb_clone, STORAGE_FORMAT_FILE_BACKUP, AtFlags::empty()) {
                Ok(()) | Err(Errno::NOENT) => Ok(()),
                Err(err) => Err(err.into()),
            }
        })
        .await
        .map_err(to_file_error)?;
    }
    if sync {
        let rb_lease = os::acquire_namespace_mutation_lease_with_owner(&rollback_path, namespace_owner.clone()).await;
        let rb_buf = rollback_path.clone();
        let rb_clone = rollback_fd.try_clone().map_err(to_file_error)?;
        os::run_blocking_namespace_operation_with_sync(rb_lease, true, move || {
            os::fsync_directory_handle_std(&rb_buf, Some(&rb_clone))
        })
        .await
        .map_err(to_file_error)?;
    }
    remove_version_delete_markers(volume, object_dir, rollback_dir, namespace_owner.clone()).await?;
    let cleanup_lease = os::acquire_namespace_mutation_lease_with_owner(&rollback_path, namespace_owner).await;
    os::run_blocking_namespace_operation(cleanup_lease, move || {
        let _listing_ticket = dir_listing_cache::DirMutationTicket::begin([rollback_path.as_path()]);
        if remove_new_metadata {
            let _ = unlinkat(&rollback_fd, DELETE_MARKER_ROLLBACK_FILE, AtFlags::empty());
        }
        for name in [delete_recovery::TARGET, delete_recovery::PREPARED, delete_recovery::FINISHED] {
            match unlinkat(&rollback_fd, name, AtFlags::empty()) {
                Ok(()) | Err(Errno::NOENT) => {}
                Err(err) => return Err(err.into()),
            }
        }
        drop(rollback_fd);
        let _ = unlinkat(&object_fd, tx_name.as_str(), AtFlags::REMOVEDIR);
        Ok(())
    })
    .await
    .map_err(to_file_error)?;
    Ok(())
}

async fn restore_delete_rollback_with_namespace_owner(
    volume: &str,
    object_dir: &Path,
    xl_path: &Path,
    rollback_dir: Uuid,
    publication_root: &os::PublicationRoot,
    namespace_owner: Option<Arc<dyn Send + Sync>>,
) -> Result<()> {
    let rollback_path = object_dir.join(rollback_dir.to_string());
    #[cfg(target_os = "macos")]
    if rollback_path.as_os_str().len() + 128 > os::MACOS_PATH_LIMIT {
        return restore_delete_rollback_macos_with_namespace_owner(
            volume,
            object_dir,
            xl_path,
            rollback_dir,
            publication_root,
            namespace_owner,
        )
        .await;
    }
    match fs::symlink_metadata(rollback_path.join(DELETE_QUORUM_COMMITTED_FILE)).await {
        Ok(_) => return Err(DiskError::FileCorrupt),
        Err(err) if err.kind() == ErrorKind::NotFound => {}
        Err(err) => return Err(to_file_error(err).into()),
    }
    let recovery_journal = match fs::symlink_metadata(rollback_path.join(delete_recovery::PREPARED)).await {
        Ok(metadata) if metadata.is_file() => {
            let journal: super::DeleteRecoveryJournal = serde_json::from_slice(
                &fs::read(rollback_path.join(delete_recovery::PREPARED))
                    .await
                    .map_err(to_file_error)?,
            )?;
            if journal.volume != volume || journal.transaction != rollback_dir {
                return Err(DiskError::FileCorrupt);
            }
            Some(journal)
        }
        Ok(_) => return Err(DiskError::InvalidPath),
        Err(err) if err.kind() == ErrorKind::NotFound => None,
        Err(err) => return Err(to_file_error(err).into()),
    };
    let mut staged_paths = Vec::new();
    let mut remove_new_metadata = false;
    match fs::read_dir(&rollback_path).await {
        Ok(mut entries) => {
            while let Some(entry) = delete_recovery::next_recovery_entry(&mut entries)
                .await
                .map_err(to_file_error)?
            {
                let name = entry.file_name();
                if name == DELETE_MARKER_ROLLBACK_FILE {
                    remove_new_metadata = true;
                } else if name != STORAGE_FORMAT_FILE_BACKUP
                    && name != DELETE_QUORUM_COMMITTED_FILE
                    && name != delete_recovery::PREPARED
                    && name != delete_recovery::TARGET
                    && name != delete_recovery::FINISHED
                {
                    if let Some(journal) = &recovery_journal {
                        let id = name
                            .to_str()
                            .and_then(|name| Uuid::parse_str(name).ok())
                            .ok_or(DiskError::FileCorrupt)?;
                        if !journal.data_dirs.contains(&id) || !entry.file_type().await.map_err(to_file_error)?.is_dir() {
                            return Err(DiskError::FileCorrupt);
                        }
                    }
                    staged_paths.push((entry.path(), object_dir.join(name)));
                }
            }
        }
        Err(err) if err.kind() == ErrorKind::NotFound => {
            return remove_version_delete_markers(volume, object_dir, rollback_dir, namespace_owner).await;
        }
        Err(err) => return Err(to_file_error(err).into()),
    }

    let had_staged_paths = !staged_paths.is_empty();
    for (src, dst) in staged_paths {
        if recovery_journal.is_some() {
            let mut entries = fs::read_dir(&src).await.map_err(to_file_error)?;
            let mut files = Vec::new();
            while let Some(entry) = delete_recovery::next_recovery_entry(&mut entries)
                .await
                .map_err(to_file_error)?
            {
                let name = entry.file_name();
                let name = name.to_str().ok_or(DiskError::FileCorrupt)?;
                if !entry.file_type().await.map_err(to_file_error)?.is_file()
                    || (!delete_recovery_part_file(name)
                        && ![
                            DELETE_DATA_DIR_MARKER_PREFIX,
                            RESERVED_DELETE_DATA_DIR_MARKER_PREFIX,
                            RECOVERY_DELETE_DATA_DIR_MARKER_PREFIX,
                        ]
                        .iter()
                        .any(|prefix| name == format!("{prefix}{rollback_dir}")))
                {
                    return Err(DiskError::FileCorrupt);
                }
                files.push((entry.path(), dst.join(name)));
            }
            os::create_dir_all_with_namespace_owner(&dst, namespace_owner.clone())
                .await
                .map_err(to_file_error)?;
            for (source, destination) in files {
                match fs::symlink_metadata(&destination).await {
                    Ok(metadata) if metadata.is_file() => {
                        let lease = os::acquire_namespace_mutation_lease_with_owner(&destination, namespace_owner.clone()).await;
                        let identical = os::run_blocking_namespace_operation(lease, move || {
                            let source_meta = std::fs::symlink_metadata(&source)?;
                            let destination_meta = std::fs::symlink_metadata(&destination)?;
                            if !source_meta.is_file()
                                || !destination_meta.is_file()
                                || source_meta.len() != destination_meta.len()
                            {
                                return Ok(false);
                            }
                            let mut source_file = std::fs::File::open(&source)?;
                            let mut destination_file = std::fs::File::open(&destination)?;
                            let mut left = [0u8; 65536];
                            let mut right = [0u8; 65536];
                            let mut remaining = source_meta.len();
                            while remaining > 0 {
                                let length = usize::try_from(remaining.min(left.len() as u64)).map_err(std::io::Error::other)?;
                                std::io::Read::read_exact(&mut source_file, &mut left[..length])?;
                                std::io::Read::read_exact(&mut destination_file, &mut right[..length])?;
                                if left[..length] != right[..length] {
                                    return Ok(false);
                                }
                                remaining -= length as u64;
                            }
                            std::fs::remove_file(source)?;
                            Ok(true)
                        })
                        .await
                        .map_err(to_file_error)?;
                        if !identical {
                            return Err(DiskError::FileCorrupt);
                        }
                    }
                    Ok(_) => return Err(DiskError::InvalidPath),
                    Err(err) if err.kind() == ErrorKind::NotFound => {
                        os::rename_all_with_owner(&source, &destination, object_dir, publication_root, namespace_owner.clone())
                            .await?;
                    }
                    Err(err) => return Err(to_file_error(err).into()),
                }
            }
            if effective_durability(volume).syncs_recovery_protocol_state() {
                os::fsync_dir_with_owner(&dst, namespace_owner.clone())
                    .await
                    .map_err(to_file_error)?;
                os::fsync_dir_with_owner(&src, namespace_owner.clone())
                    .await
                    .map_err(to_file_error)?;
            }
            let _ = os::remove_dir_with_owner(&src, namespace_owner.clone()).await;
        } else {
            os::rename_all_with_owner(&src, &dst, object_dir, publication_root, namespace_owner.clone()).await?;
        }
    }

    let backup_path = rollback_path.join(STORAGE_FORMAT_FILE_BACKUP);
    // A journal that recorded no original metadata never wrote a backup (a
    // delete marker created on a missing key). Renaming it would only log a
    // NotFound that reads like the cause of the failed write it undoes.
    let restored = if recovery_journal
        .as_ref()
        .is_some_and(|journal| journal.original_digest.is_none())
    {
        Err(DiskError::FileNotFound)
    } else {
        #[cfg(test)]
        DELETE_ROLLBACK_BACKUP_RESTORES
            .lock()
            .expect("test rollback restore record lock should not be poisoned")
            .insert(backup_path.clone());
        os::rename_all_with_owner(&backup_path, xl_path, object_dir, publication_root, namespace_owner.clone()).await
    };
    let restored_backup = restored.is_ok();
    match restored {
        Ok(()) => {}
        Err(DiskError::FileNotFound) if remove_new_metadata => {
            let preserves_child_prefix = recovery_journal
                .as_ref()
                .is_some_and(delete_recovery::missing_marker_preserves_child_prefix)
                && fs::symlink_metadata(xl_path).await.is_ok_and(|metadata| metadata.is_dir());
            if !preserves_child_prefix {
                match os::remove_file_with_owner(xl_path, namespace_owner.clone()).await {
                    Ok(()) => {}
                    Err(err) if err.kind() == ErrorKind::NotFound => {}
                    Err(err) => return Err(to_file_error(err).into()),
                }
            }
        }
        Err(DiskError::FileNotFound) if had_staged_paths => return Err(DiskError::FileNotFound),
        Err(DiskError::FileNotFound) => match fs::metadata(xl_path).await {
            Ok(_) => {}
            Err(err) if err.kind() == ErrorKind::NotFound => return Err(DiskError::FileNotFound),
            Err(err) => return Err(to_file_error(err).into()),
        },
        Err(err) => return Err(err),
    }
    delete_recovery::restore_barrier(volume, object_dir, rollback_dir).await?;
    // Persist both sides of the restore rename before discarding its evidence.
    if effective_durability(volume).syncs_recovery_protocol_state() {
        os::fsync_dir_with_owner(object_dir, namespace_owner.clone())
            .await
            .map_err(to_file_error)?;
    }
    if restored_backup {
        // Renaming two hardlinks to the same inode can leave the backup in place.
        match os::remove_file_with_owner(&backup_path, namespace_owner.clone()).await {
            Ok(()) => {}
            Err(err) if err.kind() == ErrorKind::NotFound => {}
            Err(err) => return Err(to_file_error(err).into()),
        }
    }
    if effective_durability(volume).syncs_recovery_protocol_state() {
        os::fsync_dir_with_owner(&rollback_path, namespace_owner.clone())
            .await
            .map_err(to_file_error)?;
    }
    remove_version_delete_markers(volume, object_dir, rollback_dir, namespace_owner.clone()).await?;
    if remove_new_metadata {
        let _ = os::remove_file_with_owner(rollback_path.join(DELETE_MARKER_ROLLBACK_FILE), namespace_owner.clone()).await;
    }
    for name in [delete_recovery::TARGET, delete_recovery::PREPARED, delete_recovery::FINISHED] {
        match os::remove_file_with_owner(rollback_path.join(name), namespace_owner.clone()).await {
            Ok(()) => {}
            Err(err) if err.kind() == ErrorKind::NotFound => {}
            Err(err) => return Err(to_file_error(err).into()),
        }
    }
    let _ = os::remove_dir_with_owner(&rollback_path, namespace_owner).await;
    Ok(())
}

async fn remove_version_delete_markers(
    volume: &str,
    object_dir: &Path,
    rollback_dir: Uuid,
    namespace_owner: Option<Arc<dyn Send + Sync>>,
) -> Result<()> {
    let reserved_name = format!("{RESERVED_DELETE_DATA_DIR_MARKER_PREFIX}{rollback_dir}");
    let committed_name = format!("{DELETE_DATA_DIR_MARKER_PREFIX}{rollback_dir}");
    let recovery_name = format!("{RECOVERY_DELETE_DATA_DIR_MARKER_PREFIX}{rollback_dir}");
    let mut entries = match fs::read_dir(object_dir).await {
        Ok(entries) => entries,
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(()),
        Err(err) => return Err(to_file_error(err).into()),
    };
    while let Some(entry) = delete_recovery::next_recovery_entry(&mut entries)
        .await
        .map_err(to_file_error)?
    {
        if !entry.file_type().await.map_err(to_file_error)?.is_dir()
            || !entry.file_name().to_str().is_some_and(|name| Uuid::parse_str(name).is_ok())
        {
            continue;
        }
        let entry_path = entry.path();
        #[cfg(target_os = "macos")]
        if entry_path.as_os_str().len() + 80 > os::MACOS_PATH_LIMIT {
            use rustix::fs::{AtFlags, Mode, OFlags, open, unlinkat};
            use rustix::io::Errno;
            let lease = os::acquire_namespace_mutation_lease_with_owner(&entry_path, namespace_owner.clone()).await;
            let obj_dir = object_dir.to_path_buf();
            let dir_name = entry.file_name();
            let sync = effective_durability(volume).syncs_recovery_protocol_state();
            let markers = [reserved_name.clone(), committed_name.clone(), recovery_name.clone()];
            os::run_blocking_namespace_operation_with_sync(lease, sync, move || {
                let obj_fd = match open(
                    &obj_dir,
                    OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                    Mode::empty(),
                ) {
                    Ok(fd) => std::fs::File::from(fd),
                    Err(Errno::NOENT) => return Ok(()),
                    Err(Errno::LOOP) => return Err(std::io::Error::from_raw_os_error(libc::ELOOP)),
                    Err(Errno::NOTDIR) => {
                        if std::fs::symlink_metadata(&obj_dir).is_ok_and(|meta| meta.file_type().is_symlink()) {
                            return Err(std::io::Error::from_raw_os_error(libc::ELOOP));
                        }
                        return Err(Errno::NOTDIR.into());
                    }
                    Err(err) => return Err(err.into()),
                };
                let child_fd = match macos_rollback::open_dir_component(&obj_fd, &dir_name) {
                    Ok(fd) => std::fs::File::from(fd),
                    Err(err) if err.kind() == ErrorKind::NotFound => return Ok(()),
                    Err(err) => return Err(err),
                };
                for marker_name in &markers {
                    match unlinkat(&child_fd, marker_name.as_str(), AtFlags::empty()) {
                        Ok(()) | Err(Errno::NOENT) => {}
                        Err(err) => return Err(err.into()),
                    }
                }
                if sync {
                    os::fsync_directory_handle_std(&entry_path, Some(&child_fd))?;
                }
                Ok(())
            })
            .await
            .map_err(macos_rollback::map_io_error)?;
            continue;
        }
        for marker_name in [&reserved_name, &committed_name, &recovery_name] {
            match os::remove_file_with_owner(entry_path.join(marker_name), namespace_owner.clone()).await {
                Ok(()) => {}
                Err(err) if err.kind() == ErrorKind::NotFound => {}
                Err(err) => return Err(to_file_error(err).into()),
            }
        }
        // Also sync on retry: a previous unlink may have succeeded before its
        // directory sync failed. Keep the journal until those removals persist.
        if effective_durability(volume).syncs_recovery_protocol_state() {
            os::fsync_dir_with_owner(&entry_path, namespace_owner.clone())
                .await
                .map_err(to_file_error)?;
        }
    }
    Ok(())
}

enum DeleteBatchPreparation<'a> {
    Parallel(usize),
    Guarded(&'a CurrentDeleteGeneration),
}

struct DeleteVersionMutation {
    force_del_marker: bool,
    opts: DeleteOptions,
    namespace_owner: Option<Arc<dyn Send + Sync>>,
}

struct DeleteRollbackFailure {
    stage: &'static str,
    error: DiskError,
    namespace_owner: Option<Arc<dyn Send + Sync>>,
}

async fn restore_delete_rollback_after_error(
    object_dir: &Path,
    xl_path: &Path,
    rollback_dir: Option<Uuid>,
    volume: &str,
    path: &str,
    failure: DeleteRollbackFailure,
    publication_root: &os::PublicationRoot,
) -> DiskError {
    let DeleteRollbackFailure {
        stage,
        error,
        namespace_owner,
    } = failure;
    let Some(rollback_dir) = rollback_dir else {
        return error;
    };

    if let Err(restore_err) =
        restore_delete_rollback_with_namespace_owner(volume, object_dir, xl_path, rollback_dir, publication_root, namespace_owner)
            .boxed()
            .await
    {
        warn!(
            volume,
            path,
            rollback_dir = %rollback_dir,
            stage,
            cause = ?error,
            error = ?restore_err,
            "failed to restore delete rollback after local delete error"
        );
    }

    error
}

/// Whether a failed `remove_dir` while cleaning up an object path is benign.
///
/// The directory is either already gone (`NotFound`) or still holds sibling
/// entries owned by another step — e.g. the delete rollback-staging dir, which
/// the caller removes only after write quorum is confirmed — in which case it is
/// left intact. illumos/Solaris report the still-populated case as EEXIST rather
/// than ENOTEMPTY (see [`is_dir_not_empty_error`]), so matching `ErrorKind`
/// alone misclassifies it as a hard failure and turns a benign delete into a
/// spurious `FileAccessDenied` (rustfs/rustfs#4978).
fn is_benign_object_rmdir_error(err: &std::io::Error) -> bool {
    err.kind() == ErrorKind::NotFound || is_dir_not_empty_error(err)
}

/// Classify a `delete_volume` removal error. A non-force `remove_dir` on a
/// populated bucket must map to `VolumeNotEmpty`; illumos/Solaris report that as
/// EEXIST rather than ENOTEMPTY, which `to_volume_error` would otherwise pass
/// through as a raw OS error (rustfs/rustfs#4978).
fn classify_delete_volume_error(err: std::io::Error) -> DiskError {
    if is_dir_not_empty_error(&err) {
        DiskError::VolumeNotEmpty
    } else {
        to_volume_error(err).into()
    }
}

#[cfg(unix)]
struct EmptyDirectoryFrame {
    path: PathBuf,
    name_in_parent: std::ffi::CString,
    entries: rustix::fs::Dir,
}

#[cfg(unix)]
fn empty_tree_io_error(err: rustix::io::Errno) -> std::io::Error {
    match err {
        rustix::io::Errno::NOTDIR | rustix::io::Errno::LOOP => std::io::Error::from(ErrorKind::DirectoryNotEmpty),
        _ => err.into(),
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum EmptyDirectoryAction {
    Inspect,
    Remove,
}

#[cfg(unix)]
fn visit_empty_directory_tree_unix_at(
    root_parent: impl std::os::fd::AsFd,
    root_name: &std::ffi::CStr,
    root: &Path,
    action: EmptyDirectoryAction,
    mut before_descend: impl FnMut(&Path) -> std::io::Result<()>,
    mut before_remove: impl FnMut(&Path) -> std::io::Result<()>,
) -> std::io::Result<()> {
    use rustix::{
        fs::{AtFlags, Dir, Mode, OFlags, fstat, openat, statat, unlinkat},
        io::Errno,
    };
    use std::os::unix::ffi::OsStrExt;

    let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    let root_fd = match openat(&root_parent, root_name, flags, Mode::empty()) {
        Ok(fd) => fd,
        // A healthy disk may have missed the original quorum creation. The
        // pinned parent proves that this volume alone is absent on the disk.
        Err(Errno::NOENT) if action == EmptyDirectoryAction::Inspect => return Ok(()),
        Err(err) => return Err(empty_tree_io_error(err)),
    };
    // Each frame owns one directory iterator/FD, so memory and descriptors are
    // bounded by path depth rather than by the number of empty remnants.
    let mut stack = vec![EmptyDirectoryFrame {
        path: root.to_path_buf(),
        name_in_parent: root_name.to_owned(),
        entries: Dir::new(root_fd).map_err(empty_tree_io_error)?,
    }];

    while let Some(mut frame) = stack.pop() {
        let next_child = loop {
            let Some(entry) = frame.entries.next() else {
                break None;
            };
            let entry = entry.map_err(std::io::Error::from)?;
            let name = entry.file_name();
            if name.to_bytes() == b"." || name.to_bytes() == b".." {
                continue;
            }

            let name = name.to_owned();
            let child_path = frame.path.join(std::ffi::OsStr::from_bytes(name.as_bytes()));
            before_descend(&child_path)?;
            break Some((child_path, name));
        };

        if let Some((child_path, name)) = next_child {
            let parent = frame.entries.fd().map_err(std::io::Error::from)?;
            let child = match openat(parent, name.as_c_str(), flags, Mode::empty()) {
                Ok(child) => child,
                // A concurrent cleanup may remove an empty child after readdir
                // returns it. Resume the parent instead of treating the whole
                // bucket as missing and leaving its root behind.
                Err(Errno::NOENT) if action == EmptyDirectoryAction::Remove => {
                    stack.push(frame);
                    continue;
                }
                Err(err) => return Err(empty_tree_io_error(err)),
            };
            stack.push(frame);
            stack.push(EmptyDirectoryFrame {
                path: child_path,
                name_in_parent: name,
                entries: Dir::new(child).map_err(empty_tree_io_error)?,
            });
            continue;
        }
        before_remove(&frame.path)?;
        let parent = if let Some(parent) = stack.last() {
            parent.entries.fd().map_err(std::io::Error::from)?
        } else {
            root_parent.as_fd()
        };
        let expected = fstat(frame.entries.fd().map_err(std::io::Error::from)?).map_err(empty_tree_io_error)?;
        let current = statat(parent, frame.name_in_parent.as_c_str(), AtFlags::SYMLINK_NOFOLLOW).map_err(empty_tree_io_error)?;
        if current.st_dev != expected.st_dev || current.st_ino != expected.st_ino {
            return Err(std::io::Error::from(ErrorKind::DirectoryNotEmpty));
        }
        if action == EmptyDirectoryAction::Inspect {
            continue;
        }
        match unlinkat(parent, frame.name_in_parent.as_c_str(), AtFlags::REMOVEDIR).map_err(empty_tree_io_error) {
            Ok(()) => {}
            Err(err) if err.kind() == ErrorKind::NotFound => {}
            Err(err) => return Err(err),
        }
    }

    Ok(())
}

#[cfg(unix)]
fn visit_empty_directory_tree_unix_with(
    root: &Path,
    action: EmptyDirectoryAction,
    before_descend: impl FnMut(&Path) -> std::io::Result<()>,
    before_remove: impl FnMut(&Path) -> std::io::Result<()>,
) -> std::io::Result<()> {
    use rustix::fs::{Mode, OFlags, open};
    use std::os::unix::ffi::OsStrExt;

    let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    let root_parent_path = root
        .parent()
        .ok_or_else(|| std::io::Error::from(ErrorKind::DirectoryNotEmpty))?;
    let root_name = root
        .file_name()
        .ok_or_else(|| std::io::Error::from(ErrorKind::DirectoryNotEmpty))?
        .as_bytes();
    let root_name = std::ffi::CString::new(root_name).map_err(|_| std::io::Error::from(ErrorKind::DirectoryNotEmpty))?;
    let root_parent = open(root_parent_path, flags, Mode::empty()).map_err(empty_tree_io_error)?;
    visit_empty_directory_tree_unix_at(&root_parent, root_name.as_c_str(), root, action, before_descend, before_remove)
}

#[cfg(target_os = "linux")]
async fn visit_empty_directory_tree_under_mount_lease(
    mount_lease: &std::fs::File,
    volume: &str,
    root: PathBuf,
    action: EmptyDirectoryAction,
) -> std::io::Result<()> {
    let root_parent = mount_lease.try_clone()?;
    let root_name = std::ffi::CString::new(volume.as_bytes()).map_err(|_| std::io::Error::from(ErrorKind::DirectoryNotEmpty))?;
    tokio::task::spawn_blocking(move || {
        visit_empty_directory_tree_unix_at(&root_parent, root_name.as_c_str(), &root, action, |_| Ok(()), |_| Ok(()))
    })
    .await?
}

#[cfg(unix)]
#[allow(dead_code, reason = "asserted by this file's tests (backlog#1823)")]
async fn remove_empty_directory_tree_with(
    root: &Path,
    before_descend: impl FnMut(&Path) -> std::io::Result<()>,
    before_remove: impl FnMut(&Path) -> std::io::Result<()>,
) -> std::io::Result<()> {
    visit_empty_directory_tree_unix_with(root, EmptyDirectoryAction::Remove, before_descend, before_remove)
}

#[cfg(all(unix, not(target_os = "linux")))]
async fn visit_empty_directory_tree(root: &Path, action: EmptyDirectoryAction) -> std::io::Result<()> {
    let root = root.to_path_buf();
    tokio::task::spawn_blocking(move || visit_empty_directory_tree_unix_with(&root, action, |_| Ok(()), |_| Ok(()))).await?
}

#[cfg(windows)]
#[derive(Debug)]
struct LockedEmptyDirectory {
    handle: winapi_util::Handle,
}

#[cfg(windows)]
fn validate_windows_empty_directory(file_attributes: u64) -> std::io::Result<()> {
    const FILE_ATTRIBUTE_DIRECTORY: u64 = 0x10;
    const FILE_ATTRIBUTE_REPARSE_POINT: u64 = 0x400;

    if file_attributes & FILE_ATTRIBUTE_DIRECTORY == 0 || file_attributes & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
        return Err(std::io::Error::from(ErrorKind::DirectoryNotEmpty));
    }
    Ok(())
}

#[cfg(windows)]
async fn lock_windows_empty_directory(path: &Path, canonical_root: Option<&Path>) -> std::io::Result<LockedEmptyDirectory> {
    use std::os::windows::fs::OpenOptionsExt;
    use windows_sys::Win32::{
        Foundation::GENERIC_READ,
        Storage::FileSystem::{DELETE, FILE_SHARE_READ},
    };

    const FILE_FLAG_BACKUP_SEMANTICS: u32 = 0x0200_0000;
    const FILE_FLAG_OPEN_REPARSE_POINT: u32 = 0x0020_0000;

    let path = path.to_path_buf();
    let canonical_root = canonical_root.map(Path::to_path_buf);
    tokio::task::spawn_blocking(move || {
        let file = std::fs::OpenOptions::new()
            .access_mode(GENERIC_READ | DELETE)
            .share_mode(FILE_SHARE_READ)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
            .open(&path)?;
        let handle = winapi_util::Handle::from_file(file);
        let info = winapi_util::file::information(&handle)?;
        validate_windows_empty_directory(info.file_attributes())?;
        if let Some(canonical_root) = canonical_root {
            let canonical_path = std::fs::canonicalize(path)?;
            if !canonical_path.starts_with(canonical_root) {
                return Err(std::io::Error::from(ErrorKind::DirectoryNotEmpty));
            }
        }
        Ok::<_, std::io::Error>(LockedEmptyDirectory { handle })
    })
    .await?
}

#[cfg(windows)]
// SAFETY: This helper only passes an owned live handle and one initialized
// FILE_DISPOSITION_INFO to the synchronous Windows deletion API.
#[allow(unsafe_code)]
async fn remove_windows_empty_directory(directory: LockedEmptyDirectory) -> std::io::Result<()> {
    tokio::task::spawn_blocking(move || {
        use std::os::windows::io::AsRawHandle;
        use windows_sys::Win32::Storage::FileSystem::{FILE_DISPOSITION_INFO, FileDispositionInfo, SetFileInformationByHandle};

        let disposition = FILE_DISPOSITION_INFO { DeleteFile: 1 };
        let disposition_size = u32::try_from(std::mem::size_of_val(&disposition))
            .map_err(|_| std::io::Error::other("FILE_DISPOSITION_INFO size exceeds the Win32 API limit"))?;
        let handle = directory.handle.as_raw_handle();
        // SAFETY: `handle` is owned by `directory` and stays live for this synchronous
        // call. `disposition` is initialized with the exact structure and byte size
        // required by `FileDispositionInfo`; Windows does not retain the pointer.
        let deleted = unsafe {
            SetFileInformationByHandle(handle, FileDispositionInfo, std::ptr::from_ref(&disposition).cast(), disposition_size)
        };
        if deleted == 0 {
            Err(std::io::Error::last_os_error())
        } else {
            Ok(())
        }
    })
    .await?
}

#[cfg(windows)]
struct WindowsEmptyDirectoryFrame {
    path: PathBuf,
    directory: LockedEmptyDirectory,
    entries: fs::ReadDir,
}

#[cfg(windows)]
async fn visit_empty_directory_tree_with(
    root: &Path,
    action: EmptyDirectoryAction,
    mut before_descend: impl FnMut(&Path) -> std::io::Result<()>,
    mut before_remove: impl FnMut(&Path) -> std::io::Result<()>,
) -> std::io::Result<()> {
    let root_directory = match lock_windows_empty_directory(root, None).await {
        Ok(directory) => directory,
        Err(err) if action == EmptyDirectoryAction::Inspect && err.kind() == ErrorKind::NotFound => {
            let parent = root.parent().ok_or(err)?;
            let _parent = lock_windows_empty_directory(parent, None).await?;
            match lock_windows_empty_directory(root, None).await {
                Ok(directory) => directory,
                Err(err) if err.kind() == ErrorKind::NotFound => return Ok(()),
                Err(err) => return Err(err),
            }
        }
        Err(err) => return Err(err),
    };
    let canonical_root = fs::canonicalize(root).await?;
    let root_entries = fs::read_dir(root).await?;

    // Holding each validated directory without delete sharing keeps its path
    // generation stable until handle-relative deletion. State is O(depth).
    let mut stack = vec![WindowsEmptyDirectoryFrame {
        path: root.to_path_buf(),
        directory: root_directory,
        entries: root_entries,
    }];

    while let Some(mut frame) = stack.pop() {
        match frame.entries.next_entry().await {
            Ok(Some(entry)) => {
                let child = entry.path();
                before_descend(&child)?;
                let child_directory = match lock_windows_empty_directory(&child, Some(&canonical_root)).await {
                    Ok(directory) => directory,
                    Err(err) if action == EmptyDirectoryAction::Remove && err.kind() == ErrorKind::NotFound => {
                        stack.push(frame);
                        continue;
                    }
                    Err(err) => return Err(err),
                };
                let child_entries = match fs::read_dir(&child).await {
                    Ok(entries) => entries,
                    Err(err) if action == EmptyDirectoryAction::Remove && err.kind() == ErrorKind::NotFound => {
                        stack.push(frame);
                        continue;
                    }
                    Err(err) if err.kind() == ErrorKind::NotADirectory => {
                        return Err(std::io::Error::from(ErrorKind::DirectoryNotEmpty));
                    }
                    Err(err) => return Err(err),
                };
                stack.push(frame);
                stack.push(WindowsEmptyDirectoryFrame {
                    path: child,
                    directory: child_directory,
                    entries: child_entries,
                });
            }
            Ok(None) => {
                before_remove(&frame.path)?;
                drop(frame.entries);
                if action == EmptyDirectoryAction::Inspect {
                    continue;
                }
                match remove_windows_empty_directory(frame.directory).await {
                    Ok(()) => {}
                    Err(err) if err.kind() == ErrorKind::NotFound => {}
                    Err(err) if err.kind() == ErrorKind::NotADirectory => {
                        return Err(std::io::Error::from(ErrorKind::DirectoryNotEmpty));
                    }
                    Err(err) => return Err(err),
                }
            }
            Err(err) if action == EmptyDirectoryAction::Remove && err.kind() == ErrorKind::NotFound => {}
            Err(err) => return Err(err),
        }
    }

    Ok(())
}

#[cfg(all(test, windows))]
async fn remove_empty_directory_tree_with(
    root: &Path,
    before_descend: impl FnMut(&Path) -> std::io::Result<()>,
    before_remove: impl FnMut(&Path) -> std::io::Result<()>,
) -> std::io::Result<()> {
    visit_empty_directory_tree_with(root, EmptyDirectoryAction::Remove, before_descend, before_remove).await
}

#[cfg(windows)]
async fn visit_empty_directory_tree(root: &Path, action: EmptyDirectoryAction) -> std::io::Result<()> {
    visit_empty_directory_tree_with(root, action, |_| Ok(()), |_| Ok(())).await
}

#[cfg(all(not(unix), not(windows)))]
async fn visit_empty_directory_tree(root: &Path, action: EmptyDirectoryAction) -> std::io::Result<()> {
    match action {
        EmptyDirectoryAction::Inspect => {
            if !fs::symlink_metadata(root).await?.is_dir() || fs::read_dir(root).await?.next_entry().await?.is_some() {
                return Err(std::io::Error::from(ErrorKind::DirectoryNotEmpty));
            }
            Ok(())
        }
        EmptyDirectoryAction::Remove => fs::remove_dir(root).await,
    }
}

const LOG_COMPONENT_ECSTORE: &str = "ecstore";
const LOG_SUBSYSTEM_DISK_LOCAL: &str = "disk_local";
const EVENT_DISK_LOCAL_STARTUP_CLEANUP: &str = "disk_local_startup_cleanup";
const EVENT_DISK_LOCAL_BACKGROUND_CLEANUP: &str = "disk_local_background_cleanup";
const EVENT_DISK_LOCAL_SCAN_FAILED: &str = "disk_local_scan_failed";
const EVENT_DISK_LOCAL_RENAME_REJECTED: &str = "disk_local_rename_rejected";
const EVENT_DISK_LOCAL_READ_VERSION_FALLBACK: &str = "disk_local_read_version_fallback";
#[cfg(target_os = "linux")]
const EVENT_DISK_LOCAL_DIRECT_IO_FALLBACK: &str = "disk_local_direct_io_fallback";
/// A disk latched io_uring off at runtime and now reads via StdBackend
/// (rustfs/backlog#1172). The gray-release signal operators watch for.
#[cfg(target_os = "linux")]
const EVENT_DISK_LOCAL_URING_LATCH_OFF: &str = "disk_local_uring_latch_off";
#[cfg(target_os = "linux")]
const EVENT_DISK_LOCAL_URING_READ_CHUNKS: &str = "disk_local_uring_read_chunks";
#[cfg(target_os = "linux")]
const EVENT_DISK_LOCAL_URING_DRIVER_BUDGET: &str = "disk_local_uring_driver_budget";
#[cfg(target_os = "linux")]
const EVENT_DISK_LOCAL_URING_READ_BUDGET: &str = "disk_local_uring_read_budget";
#[cfg(target_os = "linux")]
const EVENT_DISK_LOCAL_URING_RESULT_BUDGET: &str = "disk_local_uring_result_budget";
const EVENT_DISK_LOCAL_DELETE_FAILED: &str = "disk_local_delete_failed";
const EVENT_DISK_LOCAL_DELETE_ROLLBACK_FAILED: &str = "disk_local_delete_rollback_failed";
/// A delete retry found committed delete residue of this object and ran its cleanup pass.
const EVENT_DISK_LOCAL_DELETE_RESIDUE_FINISHED: &str = "disk_local_delete_residue_finished";
const EVENT_DISK_LOCAL_CHECK_PARTS: &str = "disk_local_check_parts";
const EVENT_DISK_LOCAL_ACCESS_FAILED: &str = "disk_local_access_failed";
const EVENT_DISK_LOCAL_VOLUME_SETUP_FAILED: &str = "disk_local_volume_setup_failed";
const EVENT_DISK_LOCAL_FORMAT_DECODE_FAILED: &str = "disk_local_format_decode_failed";
/// A healing commit could not trash the stale destination data dir it is about
/// to replace. Best effort — the rename that follows fails closed — but a
/// recurring signal means heal is stuck on that drive.
const EVENT_DISK_LOCAL_HEAL_PURGE_FAILED: &str = "disk_local_heal_purge_failed";
/// Delete transactions whose committed residue a repeated delete finished on
/// a local disk (#6898), counted instead of logged per object.
const METRIC_DISK_DELETE_RESIDUE_FINISHED_TOTAL: &str = "rustfs_disk_delete_residue_finished_total";
#[cfg(unix)]
const METRIC_GET_OBJECT_MMAP_PAGE_FAULTS_TOTAL: &str = "rustfs_io_get_object_mmap_page_faults_total";
#[cfg(unix)]
const METRIC_GET_OBJECT_DIRECT_READ_PAGE_FAULTS_TOTAL: &str = "rustfs_io_get_object_direct_read_page_faults_total";
// io_uring read-backend gray-release observability (rustfs/backlog#1172).
#[cfg(target_os = "linux")]
const METRIC_URING_LATCH_TOTAL: &str = "rustfs_io_uring_latch_off_total";
#[cfg(target_os = "linux")]
const METRIC_URING_FALLBACK_TOTAL: &str = "rustfs_io_uring_read_fallback_total";
#[cfg(target_os = "linux")]
const METRIC_URING_IN_FLIGHT: &str = "rustfs_io_uring_in_flight";
#[cfg(target_os = "linux")]
const METRIC_URING_CQ_OVERFLOW: &str = "rustfs_io_uring_cq_overflow";
#[cfg(target_os = "linux")]
const METRIC_URING_CANCEL_ALREADY: &str = "rustfs_io_uring_cancel_already";
/// Read-side EINVAL/EOPNOTSUPP from a native O_DIRECT read that happened AFTER a
/// successful O_DIRECT open (rustfs/backlog#1214). Unlike an open-time refusal
/// (unsupported filesystem), this most likely means an alignment bug in the
/// aligned read path, so it is surfaced with a counter + warn instead of a
/// once-per-disk debug trace.
#[cfg(target_os = "linux")]
const METRIC_URING_DIRECT_READ_EINVAL_TOTAL: &str = "rustfs_io_uring_direct_read_einval_total";
/// How often the per-disk driver StatsSnapshot is exported to metrics
/// (rustfs/backlog#1172).
#[cfg(target_os = "linux")]
const URING_STATS_EXPORT_INTERVAL: std::time::Duration = std::time::Duration::from_secs(30);

#[inline(always)]
fn record_mmap_copy_stage(metrics: MmapCopyStageMetrics, stage: &'static str, started_at: Option<std::time::Instant>) {
    if let Some(started_at) = started_at {
        rustfs_io_metrics::record_get_object_stage_duration(metrics.path, stage, started_at.elapsed().as_secs_f64());
    }
}

#[cfg(unix)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct MmapPageFaultCounts {
    minor: libc::c_long,
    major: libc::c_long,
}

#[cfg(unix)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct MmapPageFaultDelta {
    minor: u64,
    major: u64,
}

#[cfg(all(unix, any(target_os = "linux", target_os = "android")))]
fn mmap_rusage_who() -> libc::c_int {
    libc::RUSAGE_THREAD
}

#[cfg(all(unix, not(any(target_os = "linux", target_os = "android"))))]
fn mmap_rusage_who() -> libc::c_int {
    libc::RUSAGE_SELF
}

#[cfg(unix)]
// SAFETY: this allowance is limited to reading kernel-provided rusage data via
// libc; each unsafe operation below documents pointer validity and initialization.
#[allow(unsafe_code)]
fn read_mmap_page_fault_counts(enabled: bool) -> Option<MmapPageFaultCounts> {
    if !enabled {
        return None;
    }

    let mut usage = std::mem::MaybeUninit::<libc::rusage>::uninit();
    // SAFETY: `getrusage` writes to the provided `rusage` pointer when it
    // returns 0. The pointer is valid for writes and initialized only on success.
    let rc = unsafe { libc::getrusage(mmap_rusage_who(), usage.as_mut_ptr()) };
    if rc != 0 {
        return None;
    }

    // SAFETY: `getrusage` returned success, so `usage` has been initialized.
    let usage = unsafe { usage.assume_init() };
    Some(MmapPageFaultCounts {
        minor: usage.ru_minflt,
        major: usage.ru_majflt,
    })
}

#[cfg(unix)]
fn non_negative_fault_delta(before: libc::c_long, after: libc::c_long) -> u64 {
    if after <= before {
        return 0;
    }

    u64::try_from(after - before).unwrap_or(u64::MAX)
}

#[cfg(unix)]
fn mmap_page_fault_delta(before: Option<MmapPageFaultCounts>, after: Option<MmapPageFaultCounts>) -> MmapPageFaultDelta {
    match (before, after) {
        (Some(before), Some(after)) => MmapPageFaultDelta {
            minor: non_negative_fault_delta(before.minor, after.minor),
            major: non_negative_fault_delta(before.major, after.major),
        },
        _ => MmapPageFaultDelta::default(),
    }
}

#[cfg(unix)]
fn record_mmap_page_fault_delta(path: &'static str, stage: &'static str, delta: MmapPageFaultDelta) {
    if delta.minor > 0 {
        counter!(
            METRIC_GET_OBJECT_MMAP_PAGE_FAULTS_TOTAL,
            "path" => path,
            "stage" => stage,
            "kind" => "minor",
        )
        .increment(delta.minor);
    }

    if delta.major > 0 {
        counter!(
            METRIC_GET_OBJECT_MMAP_PAGE_FAULTS_TOTAL,
            "path" => path,
            "stage" => stage,
            "kind" => "major",
        )
        .increment(delta.major);
    }
}

#[cfg(unix)]
fn record_direct_read_page_fault_delta(path: &'static str, stage: &'static str, delta: MmapPageFaultDelta) {
    if delta.minor > 0 {
        counter!(
            METRIC_GET_OBJECT_DIRECT_READ_PAGE_FAULTS_TOTAL,
            "path" => path,
            "stage" => stage,
            "kind" => "minor",
        )
        .increment(delta.minor);
    }

    if delta.major > 0 {
        counter!(
            METRIC_GET_OBJECT_DIRECT_READ_PAGE_FAULTS_TOTAL,
            "path" => path,
            "stage" => stage,
            "kind" => "major",
        )
        .increment(delta.major);
    }
}

/// Enable O_DIRECT for large sequential reads.
/// When enabled, shard reads bypass the page cache using O_DIRECT flag.
/// Requires aligned buffers (typically 512 bytes or 4096 bytes).
/// Default: false (uses page cache via mmap/pread).
#[allow(
    dead_code,
    reason = "platform-conditional: production callers are inside #[cfg(target_os = \"linux\")] blocks, so this reads as dead on non-Linux hosts (backlog#1823)"
)]
const ENV_RUSTFS_OBJECT_DIRECT_IO_READ_ENABLE: &str = "RUSTFS_OBJECT_DIRECT_IO_READ_ENABLE";
#[allow(
    dead_code,
    reason = "platform-conditional: production callers are inside #[cfg(target_os = \"linux\")] blocks, so this reads as dead on non-Linux hosts (backlog#1823)"
)]
const DEFAULT_RUSTFS_OBJECT_DIRECT_IO_READ_ENABLE: bool = false;

/// Minimum shard size threshold for O_DIRECT reads.
/// Only shards larger than this threshold will use O_DIRECT.
/// Default: 4MB.
#[allow(
    dead_code,
    reason = "platform-conditional: production callers are inside #[cfg(target_os = \"linux\")] blocks, so this reads as dead on non-Linux hosts (backlog#1823)"
)]
const ENV_RUSTFS_OBJECT_DIRECT_IO_READ_THRESHOLD: &str = "RUSTFS_OBJECT_DIRECT_IO_READ_THRESHOLD";
#[allow(
    dead_code,
    reason = "platform-conditional: production callers are inside #[cfg(target_os = \"linux\")] blocks, so this reads as dead on non-Linux hosts (backlog#1823)"
)]
const DEFAULT_RUSTFS_OBJECT_DIRECT_IO_READ_THRESHOLD: usize = 4 * 1024 * 1024;

/// Enable O_DIRECT for erasure shard / multipart part data writes (Linux only).
/// When enabled, `create_file` streams shard bytes straight to the device with
/// O_DIRECT, so the commit-point `sync_dir_files` fdatasync no longer flushes
/// ~2 MiB of dirty pages inside the `rename_data` critical section (it degrades
/// to a cheap metadata/device FLUSH). Aligned whole blocks are written direct;
/// the trailing sub-alignment remainder falls back to a buffered write after
/// clearing O_DIRECT (MinIO's recipe). Durability is unchanged: the file is
/// still fdatasynced at the commit point by the unchanged `sync_dir_files`.
/// EINVAL/EOPNOTSUPP (tmpfs, overlayfs, 9p, ...) latch the path off and fall
/// back to buffered writes for the whole disk. Non-Linux always falls back.
/// Default: false (buffered writes via the page cache, as before).
#[allow(
    dead_code,
    reason = "platform-conditional: production callers are inside #[cfg(target_os = \"linux\")] blocks, so this reads as dead on non-Linux hosts (backlog#1823)"
)]
const ENV_RUSTFS_OBJECT_DIRECT_IO_WRITE_ENABLE: &str = "RUSTFS_OBJECT_DIRECT_IO_WRITE_ENABLE";
#[allow(
    dead_code,
    reason = "platform-conditional: production callers are inside #[cfg(target_os = \"linux\")] blocks, so this reads as dead on non-Linux hosts (backlog#1823)"
)]
const DEFAULT_RUSTFS_OBJECT_DIRECT_IO_WRITE_ENABLE: bool = false;
#[cfg(any(unix, test))]
const ENV_RUSTFS_OBJECT_MMAP_POPULATE_ENABLE: &str = "RUSTFS_OBJECT_MMAP_POPULATE_ENABLE";
#[cfg(any(unix, test))]
const DEFAULT_RUSTFS_OBJECT_MMAP_POPULATE_ENABLE: bool = false;
#[cfg(any(unix, test))]
const ENV_RUSTFS_OBJECT_MMAP_READ_METHOD: &str = "RUSTFS_OBJECT_MMAP_READ_METHOD";
#[cfg(any(unix, test))]
const RUSTFS_OBJECT_MMAP_READ_METHOD_MMAP_COPY: &str = "mmap_copy";
#[cfg(any(unix, test))]
const RUSTFS_OBJECT_MMAP_READ_METHOD_DIRECT_READ_COPY: &str = "direct_read_copy";

/// Legacy binary switch for commit-point durability (fsync writes and renames).
/// Kept for compatibility: `true` maps to the `strict` durability mode (the
/// default), `false` keeps its historical semantics of disabling every fsync
/// on this disk, system-critical metadata included. Superseded by
/// `RUSTFS_DURABILITY_MODE`, which takes precedence when both are set.
/// Default: true.
const ENV_RUSTFS_DRIVE_SYNC_ENABLE: &str = "RUSTFS_DRIVE_SYNC_ENABLE";
const DEFAULT_RUSTFS_DRIVE_SYNC_ENABLE: bool = true;

/// Durability tier for object data-path writes: `strict` (default) | `file-sync` | `relaxed` | `none`.
/// See docs/operations/durability-modes.md for the power-loss guarantee matrix.
const ENV_RUSTFS_DURABILITY_MODE: &str = "RUSTFS_DURABILITY_MODE";

#[cfg(any(unix, test))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LocalReadCopyMethod {
    MmapCopy,
    DirectReadCopy,
}

/// Snapshot an env-sourced read-path switch once, then serve it from memory.
///
/// The value comes from the process environment, which is fixed at launch, so a
/// per-read `std::env::var` (a global lock plus a `String` allocation, and for
/// bools a `to_ascii_lowercase`) is pure hot-path tax at the IOPS these reads run
/// at. In production the closure runs once via `LazyLock`; under `cfg(test)` it
/// runs every call so `temp_env` overrides stay observable and tests keep their
/// isolation. Invalid-value fallback (backlog#1130) lives in the closure, so it
/// is identical on both paths.
macro_rules! cached_read_env {
    ($(#[$meta:meta])* fn $name:ident() -> $ty:ty = $read:expr;) => {
        $(#[$meta])*
        #[inline]
        fn $name() -> $ty {
            fn read_env() -> $ty {
                $read
            }
            #[cfg(test)]
            {
                read_env()
            }
            #[cfg(not(test))]
            {
                static VALUE: std::sync::LazyLock<$ty> = std::sync::LazyLock::new(read_env as fn() -> $ty);
                *VALUE
            }
        }
    };
}

cached_read_env! {
    /// Check if O_DIRECT reads are enabled.
    #[allow(dead_code, reason = "platform-conditional: production callers are inside #[cfg(target_os = \"linux\")] blocks, so this reads as dead on non-Linux hosts (backlog#1823)")]
    fn is_direct_io_read_enabled() -> bool =
        rustfs_utils::get_env_bool(ENV_RUSTFS_OBJECT_DIRECT_IO_READ_ENABLE, DEFAULT_RUSTFS_OBJECT_DIRECT_IO_READ_ENABLE);
}

cached_read_env! {
    /// Check if O_DIRECT shard/part data writes are enabled.
    #[allow(dead_code, reason = "platform-conditional: production callers are inside #[cfg(target_os = \"linux\")] blocks, so this reads as dead on non-Linux hosts (backlog#1823)")]
    fn is_direct_io_write_enabled() -> bool =
        rustfs_utils::get_env_bool(ENV_RUSTFS_OBJECT_DIRECT_IO_WRITE_ENABLE, DEFAULT_RUSTFS_OBJECT_DIRECT_IO_WRITE_ENABLE);
}

/// Enable the runtime-probed io_uring read backend (backlog#1104). Default:
/// false (gray-off). The backend is used only when this is set AND the per-disk
/// probe succeeds; otherwise, and on any per-read driver error, reads fall back
/// to `StdBackend` byte-for-byte.
#[cfg(target_os = "linux")]
const ENV_RUSTFS_IO_URING_READ_ENABLE: &str = "RUSTFS_IO_URING_READ_ENABLE";
#[cfg(target_os = "linux")]
const DEFAULT_RUSTFS_IO_URING_READ_ENABLE: bool = false;

/// io_uring submission-queue depth used when probing a disk (backlog#1104).
/// Backpressure caps in-flight at this value **per shard**, below that ring's CQ
/// capacity (2×), so CQ overflow is structurally unreachable.
#[cfg(target_os = "linux")]
const URING_QUEUE_DEPTH: u32 = 128;

#[cfg(target_os = "linux")]
const ENV_RUSTFS_IO_URING_READ_CHUNK_BYTES: &str = "RUSTFS_IO_URING_READ_CHUNK_BYTES";

// Snapshot on first enabled backend construction. Invalid configuration disables
// this backend rather than silently using a different logical read cap.
#[cfg(target_os = "linux")]
static URING_READ_CHUNK_SIZE: std::sync::LazyLock<Option<uring_read_chunks::ReadChunkSize>> = std::sync::LazyLock::new(|| {
    let value = std::env::var_os(ENV_RUSTFS_IO_URING_READ_CHUNK_BYTES);
    match uring_read_chunks::ReadChunkSize::from_env_value(value.as_deref()) {
        Ok(size) => Some(size),
        Err(error) => {
            warn!(
                event = EVENT_DISK_LOCAL_URING_READ_CHUNKS,
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
                state = "invalid_configuration",
                config = ENV_RUSTFS_IO_URING_READ_CHUNK_BYTES,
                reason = %error,
                "Invalid io_uring read chunk size; using StdBackend"
            );
            None
        }
    }
});

/// Number of independent io_uring rings (each with its own driver thread) to run
/// per disk (backlog#1145).
///
/// A buffered read that hits the page cache completes inline inside
/// `io_uring_enter`, so the thread driving a ring performs that read's memcpy;
/// one ring per disk therefore caps cache-hit reads at a single core's memory
/// bandwidth. Sharding lifts that ceiling roughly linearly. Measured on a
/// 16-core host: 1 MiB reads went from 4911 MB/s (1 shard) to 47361 MB/s (8),
/// and 64 KiB reads at concurrency 32 from 124k to 345k IOPS — while keeping
/// io_uring's tail-latency advantage.
///
/// Cost is `disks × shards` driver threads, each normally blocked in `poll(2)`.
/// The default stays modest for that reason; raise it on cache-heavy workloads.
#[cfg(target_os = "linux")]
const ENV_RUSTFS_IO_URING_SHARDS: &str = "RUSTFS_IO_URING_SHARDS";
#[cfg(target_os = "linux")]
const MAX_URING_SHARDS: usize = 16;

#[cfg(target_os = "linux")]
const ENV_RUSTFS_IO_URING_MAX_DRIVER_THREADS: &str = "RUSTFS_IO_URING_MAX_DRIVER_THREADS";

// Read once on first enabled backend initialization. Invalid configuration is
// explicitly disabled, never silently converted into unlimited admission.
#[cfg(target_os = "linux")]
static URING_DRIVER_THREAD_BUDGET: std::sync::LazyLock<Option<uring_driver_budget::DriverThreadBudget>> =
    std::sync::LazyLock::new(|| {
        let value = std::env::var_os(ENV_RUSTFS_IO_URING_MAX_DRIVER_THREADS);
        match uring_driver_budget::DriverThreadBudget::from_env_value(value.as_deref()) {
            Ok(budget) => Some(budget),
            Err(error) => {
                warn!(
                    event = EVENT_DISK_LOCAL_URING_DRIVER_BUDGET,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
                    state = "invalid_configuration",
                    config = ENV_RUSTFS_IO_URING_MAX_DRIVER_THREADS,
                    reason = %error,
                    "Invalid io_uring driver thread budget; using StdBackend"
                );
                None
            }
        }
    });

#[cfg(target_os = "linux")]
static URING_DRIVER_BUDGET_EXHAUSTION_LOGGED: AtomicBool = AtomicBool::new(false);

// Keep a single accounting domain alive across backend retirement and reconnect.
// A leaked library Pending retains its receipt even after the backend is gone.
#[cfg(target_os = "linux")]
static URING_READ_BUDGET: std::sync::LazyLock<Option<uring_read_budget::DriverReadBudget>> = std::sync::LazyLock::new(|| {
    let total = std::env::var_os(uring_read_budget::ENV_TOTAL);
    let per_driver = std::env::var_os(uring_read_budget::ENV_DRIVER);
    match uring_read_budget::ReadBudgetConfig::from_env_values(total.as_deref(), per_driver.as_deref())
        .and_then(uring_read_budget::DriverReadBudget::from_config)
    {
        Ok(budget) => Some(budget),
        Err(error) => {
            warn!(
                event = EVENT_DISK_LOCAL_URING_READ_BUDGET,
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
                state = "invalid_configuration",
                total_config = uring_read_budget::ENV_TOTAL,
                driver_config = uring_read_budget::ENV_DRIVER,
                reason = %error,
                "Invalid io_uring shared read budget; using StdBackend"
            );
            None
        }
    }
});

#[cfg(target_os = "linux")]
static URING_RESULT_BUDGET: std::sync::LazyLock<Option<uring_result_budget::ProcessResultBudget>> =
    std::sync::LazyLock::new(|| {
        let value = std::env::var_os(uring_result_budget::ENV_RESULT);
        match uring_result_budget::ResultBudgetConfig::from_env_value(value.as_deref()) {
            Ok(config) => Some(uring_result_budget::ProcessResultBudget::from_config(config)),
            Err(error) => {
                warn!(
                    event = EVENT_DISK_LOCAL_URING_RESULT_BUDGET,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
                    state = "invalid_configuration",
                    config = uring_result_budget::ENV_RESULT,
                    reason = %error,
                    "Invalid io_uring result budget; using StdBackend"
                );
                None
            }
        }
    });

#[cfg(target_os = "linux")]
static URING_READ_BUDGET_EXHAUSTION_LOGGED: AtomicBool = AtomicBool::new(false);

/// Shards per disk: `RUSTFS_IO_URING_SHARDS` when set, else a quarter of the
/// available parallelism clamped to `1..=4`. Clamped to `1..=MAX_URING_SHARDS`
/// so a mistyped env var cannot spawn an unbounded number of driver threads per
/// disk.
#[cfg(target_os = "linux")]
fn get_io_uring_shards() -> usize {
    let default = std::thread::available_parallelism()
        .map(|n| (n.get() / 4).clamp(1, 4))
        .unwrap_or(1);
    rustfs_utils::get_env_usize(ENV_RUSTFS_IO_URING_SHARDS, default).clamp(1, MAX_URING_SHARDS)
}

/// Check if the runtime-probed io_uring read backend is enabled.
#[cfg(target_os = "linux")]
fn is_io_uring_read_enabled() -> bool {
    rustfs_utils::get_env_bool(ENV_RUSTFS_IO_URING_READ_ENABLE, DEFAULT_RUSTFS_IO_URING_READ_ENABLE)
}

const EVENT_DISK_LOCAL_DURABILITY_MODE: &str = "disk_local_durability_mode";

/// Process-wide durability tier for commit-point fsync work on the local disk.
///
/// `Strict` is the default and preserves the historical (fully synced) write
/// path bit for bit. The other tiers are opt-in and only relax the object
/// data path; writes committing into system-critical namespaces stay pinned
/// to `Strict` (see [`effective_durability`]), except under `LegacyOff`,
/// which keeps the exact historical semantics of
/// `RUSTFS_DRIVE_SYNC_ENABLE=false` (no fsync anywhere, system metadata
/// included) so existing deployments keep their behavior unchanged.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DurabilityMode {
    /// Every commit point is fsynced: shard/part contents, xl.meta contents,
    /// rollback backups, and the directory entries of commit renames.
    Strict,
    /// Payload and metadata file contents are fdatasynced, while ordinary
    /// object commit and newly created ancestor directory entries are left to
    /// the filesystem. Recovery protocol state retains strict barriers.
    FileSync,
    /// Object payload bytes (erasure shard files, multipart part files) are
    /// still fdatasynced before the commit rename, but metadata commits
    /// (xl.meta contents, rollback backups, directory entries) are left to
    /// the page cache. This is weaker than MinIO's default for xl.meta, which
    /// syncs the metadata file contents but not each commit parent directory.
    Relaxed,
    /// No fsync on the object data path at all. System-critical namespaces
    /// are still pinned to `Strict`.
    None,
    /// Historical semantics of `RUSTFS_DRIVE_SYNC_ENABLE=false`: no fsync
    /// anywhere, without the system-critical pinning. Only reachable through
    /// the legacy switch; not exposed by `RUSTFS_DURABILITY_MODE`.
    LegacyOff,
}

impl DurabilityMode {
    pub(crate) fn parse(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "strict" => Some(Self::Strict),
            "file-sync" => Some(Self::FileSync),
            "relaxed" => Some(Self::Relaxed),
            "none" => Some(Self::None),
            _ => None,
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Strict => "strict",
            Self::FileSync => "file-sync",
            Self::Relaxed => "relaxed",
            Self::None => "none",
            Self::LegacyOff => "legacy-off",
        }
    }

    /// Whether object payload bytes (erasure shard files, multipart part
    /// files) must be fdatasynced at commit points.
    fn syncs_data_shards(self) -> bool {
        matches!(self, Self::Strict | Self::FileSync | Self::Relaxed)
    }

    /// Whether metadata file contents, including xl.meta and rollback
    /// backups, must be fdatasynced before publication.
    fn syncs_metadata_files(self) -> bool {
        matches!(self, Self::Strict | Self::FileSync)
    }

    /// Whether ordinary commit rename directory entries and newly created
    /// ancestor directories must be fsynced before acknowledgement.
    fn syncs_commit_directories(self) -> bool {
        matches!(self, Self::Strict)
    }

    /// A rollback directory's entry in the object directory is recovery state.
    fn syncs_metadata_commit_directory(self, has_recovery_backup: bool) -> bool {
        self.syncs_commit_directories() || (has_recovery_backup && self.syncs_recovery_protocol_state())
    }

    /// Whether a target has the complete file-and-directory durability proof
    /// required by recovery protocols that may otherwise resync it.
    fn fully_syncs_commit_target(self) -> bool {
        self.syncs_metadata_files() && self.syncs_commit_directories()
    }

    /// Whether recovery journals, witnesses, and protocol state must retain
    /// their complete barriers. This is independent from ordinary object
    /// namespace publication so a future file-only tier cannot weaken
    /// crash-recovery ordering.
    fn syncs_recovery_protocol_state(self) -> bool {
        matches!(self, Self::Strict | Self::FileSync)
    }

    fn recovery_sync_mode(self) -> SyncMode {
        if self.syncs_recovery_protocol_state() {
            SyncMode::FileAndDir
        } else {
            SyncMode::None
        }
    }

    fn metadata_sync_mode(self) -> SyncMode {
        match (self.syncs_metadata_files(), self.syncs_commit_directories()) {
            (true, true) => SyncMode::FileAndDir,
            (true, false) => SyncMode::FileOnly,
            (false, false) => SyncMode::None,
            (false, true) => SyncMode::FileAndDir,
        }
    }
}

/// Pure resolution of the durability mode from configuration values.
///
/// `RUSTFS_DURABILITY_MODE` wins when set to a valid value; otherwise the
/// legacy `RUSTFS_DRIVE_SYNC_ENABLE` switch keeps its historical mapping
/// (`true` -> strict, `false` -> the old full-off semantics). The default is
/// strict.
fn resolve_durability_mode(mode_env: Option<String>, legacy_drive_sync_enabled: bool) -> DurabilityMode {
    if let Some(raw) = mode_env {
        if let Some(mode) = DurabilityMode::parse(&raw) {
            return mode;
        }
        warn!(
            event = EVENT_DISK_LOCAL_DURABILITY_MODE,
            component = LOG_COMPONENT_ECSTORE,
            subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
            value = %raw,
            "Invalid RUSTFS_DURABILITY_MODE value; expected strict|file-sync|relaxed|none, falling back to the legacy drive-sync switch"
        );
    }
    if legacy_drive_sync_enabled {
        DurabilityMode::Strict
    } else {
        DurabilityMode::LegacyOff
    }
}

/// The configured durability mode, resolved from the environment once per
/// process and cached (the previous binary switch re-read the environment on
/// every call, i.e. a dozen times per PUT, and could even flip mid-operation).
pub(crate) fn durability_mode() -> DurabilityMode {
    #[cfg(test)]
    if let Some(mode) = durability_mode_override::get() {
        return mode;
    }
    static MODE: OnceLock<DurabilityMode> = OnceLock::new();
    *MODE.get_or_init(|| {
        let mode = resolve_durability_mode(
            rustfs_utils::get_env_opt_str(ENV_RUSTFS_DURABILITY_MODE),
            rustfs_utils::get_env_bool(ENV_RUSTFS_DRIVE_SYNC_ENABLE, DEFAULT_RUSTFS_DRIVE_SYNC_ENABLE),
        );
        if mode == DurabilityMode::Strict {
            info!(
                event = EVENT_DISK_LOCAL_DURABILITY_MODE,
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
                mode = mode.as_str(),
                "Storage durability mode resolved"
            );
        } else {
            warn!(
                event = EVENT_DISK_LOCAL_DURABILITY_MODE,
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
                state = "non_strict_mode_configured",
                mode = mode.as_str(),
                "Storage durability mode does not provide strict power-loss durability"
            );
        }
        mode
    })
}

/// Test-only override for [`durability_mode`].
///
/// The production value is resolved from the environment once per process, so
/// tests exercising non-default tiers need a process-level override hook.
/// Setting an override serializes callers on a mutex so a relaxed-tier test
/// can never leak its mode into a parallel strict-tier test.
#[cfg(test)]
pub(crate) mod durability_mode_override {
    use super::DurabilityMode;
    use std::sync::{Mutex, MutexGuard, PoisonError, RwLock};

    static OVERRIDE: RwLock<Option<DurabilityMode>> = RwLock::new(None);
    static SERIAL: Mutex<()> = Mutex::new(());

    pub(crate) fn get() -> Option<DurabilityMode> {
        *OVERRIDE.read().unwrap_or_else(PoisonError::into_inner)
    }

    /// Holds the override (and the serialization lock) until dropped.
    pub(crate) struct OverrideGuard {
        _serial: MutexGuard<'static, ()>,
    }

    impl Drop for OverrideGuard {
        fn drop(&mut self) {
            *OVERRIDE.write().unwrap_or_else(PoisonError::into_inner) = None;
        }
    }

    pub(crate) fn set(mode: DurabilityMode) -> OverrideGuard {
        let serial = SERIAL.lock().unwrap_or_else(PoisonError::into_inner);
        *OVERRIDE.write().unwrap_or_else(PoisonError::into_inner) = Some(mode);
        OverrideGuard { _serial: serial }
    }
}

/// Per-bucket durability overrides (HP-5 phase 2, rustfs/backlog#938).
///
/// The disk layer never loads bucket metadata itself: the bucket metadata
/// subsystem publishes the parsed override here whenever a bucket's cached
/// metadata is set, refreshed, or removed, so this registry follows exactly
/// the existing bucket-metadata cache invalidation semantics (immediate on
/// the node applying a config change, peer reload notification plus the
/// periodic refresh loop elsewhere). Lookups sit on the commit hot path, so
/// the empty-registry case (no bucket overrides configured anywhere — the
/// default) is a single relaxed atomic load and the phase 1 behavior is
/// preserved bit for bit.
pub(crate) mod bucket_durability {
    use super::{
        DurabilityMode, EVENT_DISK_LOCAL_DURABILITY_MODE, LOG_COMPONENT_ECSTORE, LOG_SUBSYSTEM_DISK_LOCAL, is_scratch_volume,
        is_system_critical_volume,
    };
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{OnceLock, PoisonError, RwLock};
    use tracing::{info, warn};

    static OVERRIDES: OnceLock<RwLock<HashMap<String, DurabilityMode>>> = OnceLock::new();
    /// Fast-path gate: false means "no override registered anywhere", which
    /// keeps default deployments off the map lookup entirely.
    static NON_EMPTY: AtomicBool = AtomicBool::new(false);

    fn overrides() -> &'static RwLock<HashMap<String, DurabilityMode>> {
        OVERRIDES.get_or_init(|| RwLock::new(HashMap::new()))
    }

    /// Publish (or clear, with `None`) the durability override for `bucket`.
    ///
    /// System namespaces can never carry an override: they are pinned to
    /// `strict` by [`super::effective_durability`], and any attempt to
    /// register one is rejected here as defense in depth.
    pub(crate) fn set(bucket: &str, mode: Option<DurabilityMode>) {
        if bucket.is_empty() {
            return;
        }
        if is_system_critical_volume(bucket) || is_scratch_volume(bucket) {
            if mode.is_some() {
                warn!(
                    event = EVENT_DISK_LOCAL_DURABILITY_MODE,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
                    bucket = %bucket,
                    "Rejected per-bucket durability override for a system namespace; it stays pinned to strict"
                );
            }
            return;
        }
        // The legacy full-off switch is process-wide only and deliberately
        // unreachable per bucket (`DurabilityMode::parse` never returns it).
        let mode = mode.filter(|m| *m != DurabilityMode::LegacyOff);

        let mut map = overrides().write().unwrap_or_else(PoisonError::into_inner);
        let changed = match mode {
            Some(mode) => map.insert(bucket.to_string(), mode) != Some(mode),
            None => map.remove(bucket).is_some(),
        };
        NON_EMPTY.store(!map.is_empty(), Ordering::Release);
        drop(map);

        if changed {
            info!(
                event = EVENT_DISK_LOCAL_DURABILITY_MODE,
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
                bucket = %bucket,
                mode = mode.map_or("inherit", |m| m.as_str()),
                "Per-bucket durability override updated"
            );
        }
    }

    /// The override registered for `volume`, if any. `volume` is the commit
    /// destination, so user buckets resolve by name while scratch and system
    /// namespaces never match (they are refused by [`set`]).
    pub(crate) fn lookup(volume: &str) -> Option<DurabilityMode> {
        if !NON_EMPTY.load(Ordering::Acquire) {
            return None;
        }
        overrides()
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .get(volume)
            .copied()
    }
}

/// Whether `volume` stages in-flight user object data (`.rustfs.sys/tmp`,
/// `.rustfs.sys/multipart`, and their subtrees). These namespaces follow the
/// configured durability mode: their contents commit into user buckets and
/// are exactly the writes the relaxed tiers exist for.
fn is_scratch_volume(volume: &str) -> bool {
    for scratch in [RUSTFS_META_TMP_BUCKET, super::RUSTFS_META_MULTIPART_BUCKET] {
        if volume == scratch || volume.strip_prefix(scratch).is_some_and(|rest| rest.starts_with('/')) {
            return true;
        }
    }
    false
}

/// Whether writes committing into `volume` carry system-critical state:
/// format.json, IAM and cluster config, bucket metadata, and everything else
/// under `.rustfs.sys` (or `.minio.sys` during migration) outside the scratch
/// namespaces. Losing these can take out the whole deployment and they are
/// far off the object hot path, so they never follow a relaxed tier.
fn is_system_critical_volume(volume: &str) -> bool {
    if is_scratch_volume(volume) {
        return false;
    }
    for meta in [RUSTFS_META_BUCKET, super::MIGRATING_META_BUCKET] {
        if volume == meta || volume.strip_prefix(meta).is_some_and(|rest| rest.starts_with('/')) {
            return true;
        }
    }
    false
}

/// Effective durability for writes that commit into `volume`.
///
/// Resolution order: system-critical volumes are pinned to `Strict`
/// regardless of any configuration; otherwise a per-bucket override
/// (published by the bucket metadata subsystem, see [`bucket_durability`])
/// wins over the process-wide mode; otherwise the process-wide mode applies.
/// The legacy full-off switch keeps its historical semantics: it is never
/// pinned and per-bucket overrides do not apply under it.
pub(crate) fn effective_durability(volume: &str) -> DurabilityMode {
    let global = durability_mode();
    if global == DurabilityMode::LegacyOff {
        return global;
    }
    if is_system_critical_volume(volume) {
        return DurabilityMode::Strict;
    }
    bucket_durability::lookup(volume).unwrap_or(global)
}

/// Read the cached process and effective volume modes without overriding either.
#[cfg(feature = "test-util")]
pub fn local_durability_modes(volume: &str) -> (&'static str, &'static str) {
    (durability_mode().as_str(), effective_durability(volume).as_str())
}

cached_read_env! {
    /// Get the O_DIRECT read threshold size.
    #[allow(dead_code, reason = "platform-conditional: production callers are inside #[cfg(target_os = \"linux\")] blocks, so this reads as dead on non-Linux hosts (backlog#1823)")]
    fn get_direct_io_read_threshold() -> usize =
        rustfs_utils::get_env_usize(ENV_RUSTFS_OBJECT_DIRECT_IO_READ_THRESHOLD, DEFAULT_RUSTFS_OBJECT_DIRECT_IO_READ_THRESHOLD);
}

cached_read_env! {
    /// Whether mmap reads should fault the mapping in with `MAP_POPULATE`.
    #[cfg(any(unix, test))]
    fn mmap_populate_enabled() -> bool =
        rustfs_utils::get_env_bool(ENV_RUSTFS_OBJECT_MMAP_POPULATE_ENABLE, DEFAULT_RUSTFS_OBJECT_MMAP_POPULATE_ENABLE);
}

#[cfg(any(unix, test))]
fn should_populate_mmap_read(length: usize) -> bool {
    length > 0 && mmap_populate_enabled()
}

cached_read_env! {
    #[cfg(any(unix, test))]
    fn local_read_copy_method() -> LocalReadCopyMethod = {
        let method = rustfs_utils::get_env_str(
            ENV_RUSTFS_OBJECT_MMAP_READ_METHOD,
            RUSTFS_OBJECT_MMAP_READ_METHOD_DIRECT_READ_COPY,
        );
        match method.as_str() {
            RUSTFS_OBJECT_MMAP_READ_METHOD_MMAP_COPY => LocalReadCopyMethod::MmapCopy,
            _ => LocalReadCopyMethod::DirectReadCopy,
        }
    };
}

#[cfg(unix)]
fn pread_exact_into_vec(file: &std::fs::File, mut offset: u64, length: usize, buf: &mut Vec<u8>) -> std::io::Result<()> {
    buf.clear();
    if buf.capacity() < length {
        buf.reserve_exact(length);
    }
    while buf.len() < length {
        let filled = buf.len();
        let remaining = length - filled;
        let spare = &mut buf.spare_capacity_mut()[..remaining];
        match rustix::io::pread(file, spare, offset) {
            Ok((init, _)) => {
                let n = init.len();
                if n == 0 {
                    return Err(std::io::Error::from(std::io::ErrorKind::UnexpectedEof));
                }
                offset = offset
                    .checked_add(n as u64)
                    .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::InvalidInput, "pread offset overflow"))?;
                // SAFETY: `rustix::io::pread` initialized the first `n` bytes of `spare`,
                // which begins at `buf.as_mut_ptr().add(filled)`, and `filled + n <= length <= buf.capacity()`.
                #[allow(unsafe_code)]
                unsafe {
                    buf.set_len(filled + n);
                }
            }
            Err(rustix::io::Errno::INTR) => continue,
            Err(err) => return Err(std::io::Error::from(err)),
        }
    }
    Ok(())
}

/// Runtime state for the true O_DIRECT read path (Linux only).
///
/// `supported` starts true and latches false on the first EINVAL/EOPNOTSUPP
/// from an O_DIRECT open/read (tmpfs, overlayfs, and 9p commonly reject the
/// flag); the path then permanently falls back to the buffered read methods
/// for this disk. `align` caches the DIO alignment probed from the backing
/// filesystem. O_DIRECT errors must never surface to callers: EINVAL maps to
/// `FileNotFound` in `to_file_error`, which would masquerade as a missing
/// shard and trigger spurious EC rebuilds.
#[cfg(target_os = "linux")]
#[derive(Debug)]
struct DirectIoReadState {
    supported: AtomicBool,
    align: OnceLock<usize>,
    fallback_logged: AtomicBool,
}

#[cfg(target_os = "linux")]
impl DirectIoReadState {
    fn new() -> Self {
        Self {
            supported: AtomicBool::new(true),
            align: OnceLock::new(),
            fallback_logged: AtomicBool::new(false),
        }
    }
}

#[cfg(target_os = "linux")]
const DEFAULT_DIRECT_IO_ALIGN: usize = 4096;

/// Probe the DIO alignment requirement for the file's filesystem via
/// statx STATX_DIOALIGN (kernel >= 6.1). Falls back to 4096, a safe upper
/// bound for 512e/4Kn devices, when the kernel or filesystem does not
/// report it.
#[cfg(target_os = "linux")]
fn probe_direct_io_align(file: &std::fs::File) -> usize {
    use rustix::fs::{AtFlags, StatxFlags};

    match rustix::fs::statx(file, "", AtFlags::EMPTY_PATH, StatxFlags::DIOALIGN) {
        Ok(stx) => {
            if StatxFlags::from_bits_retain(stx.stx_mask).contains(StatxFlags::DIOALIGN) {
                let align = stx.stx_dio_mem_align.max(stx.stx_dio_offset_align) as usize;
                if align.is_power_of_two() && align >= 512 {
                    return align;
                }
            }
            DEFAULT_DIRECT_IO_ALIGN
        }
        Err(_) => DEFAULT_DIRECT_IO_ALIGN,
    }
}

/// Heap buffer with explicit alignment for O_DIRECT reads.
#[cfg(target_os = "linux")]
struct AlignedBuf {
    ptr: std::ptr::NonNull<u8>,
    len: usize,
    layout: std::alloc::Layout,
}

#[cfg(target_os = "linux")]
#[allow(unsafe_code)]
impl AlignedBuf {
    fn new(len: usize, align: usize) -> std::io::Result<Self> {
        debug_assert!(len > 0, "AlignedBuf must not be zero-sized");
        let layout =
            std::alloc::Layout::from_size_align(len, align).map_err(|e| std::io::Error::new(ErrorKind::InvalidInput, e))?;
        // SAFETY: `layout` has non-zero size (callers guarantee len > 0) and a
        // valid power-of-two alignment enforced by Layout::from_size_align.
        let ptr = unsafe { std::alloc::alloc_zeroed(layout) };
        let ptr = std::ptr::NonNull::new(ptr).ok_or(ErrorKind::OutOfMemory)?;
        Ok(Self { ptr, len, layout })
    }

    fn as_slice(&self) -> &[u8] {
        // SAFETY: `ptr` is a live allocation of exactly `len` bytes owned by
        // self, initialized to zero at allocation and only written via
        // `as_mut_slice`.
        unsafe { std::slice::from_raw_parts(self.ptr.as_ptr(), self.len) }
    }

    fn as_mut_slice(&mut self) -> &mut [u8] {
        // SAFETY: as in `as_slice`, plus `&mut self` guarantees exclusivity.
        unsafe { std::slice::from_raw_parts_mut(self.ptr.as_ptr(), self.len) }
    }
}

#[cfg(target_os = "linux")]
#[allow(unsafe_code)]
impl Drop for AlignedBuf {
    fn drop(&mut self) {
        // SAFETY: `ptr`/`layout` come from the successful alloc_zeroed in new().
        unsafe { std::alloc::dealloc(self.ptr.as_ptr(), self.layout) }
    }
}

#[cfg(target_os = "linux")]
fn is_direct_io_unsupported(err: &std::io::Error) -> bool {
    matches!(err.raw_os_error(), Some(libc::EINVAL) | Some(libc::EOPNOTSUPP))
}

/// True O_DIRECT positioned read: open with O_DIRECT, read the aligned
/// superset range into an aligned bounce buffer, then slice out the exact
/// logical range. Alignment padding never leaks to callers — BitrotReader
/// reads exact shard_size and would flag padded output as corruption.
///
/// Short reads are legal for O_DIRECT; the loop stops at EOF (res == 0).
/// A read that ends before covering the logical range is an error (the
/// caller has already validated `offset + length <= file size`, so this
/// only happens on concurrent truncation) and makes the caller fall back
/// to the buffered path.
#[cfg(target_os = "linux")]
fn pread_direct_aligned(
    file_path: &Path,
    offset: u64,
    length: usize,
    state: &DirectIoReadState,
    memory: Option<&Arc<super::io_admission::BackgroundMemoryBudget>>,
) -> std::io::Result<Bytes> {
    use std::os::unix::fs::{FileExt, OpenOptionsExt};

    let file = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(rustix::fs::OFlags::DIRECT.bits() as i32)
        .open(file_path)?;

    let align = *state.align.get_or_init(|| probe_direct_io_align(&file));
    let align_u64 = align as u64;

    let aligned_offset = offset - (offset % align_u64);
    let logical_start = usize::try_from(offset - aligned_offset).map_err(|_| std::io::Error::from(ErrorKind::InvalidInput))?;
    let logical_end = logical_start.checked_add(length).ok_or(ErrorKind::InvalidInput)?;
    let aligned_len = logical_end.checked_add(align - 1).ok_or(ErrorKind::InvalidInput)? / align * align;

    // The returned logical range is charged by the caller; this additional
    // reservation covers the aligned allocation until its native read ends.
    let _reservation = memory.map(|memory| memory.reserve(aligned_len)).transpose()?;
    let mut buf = AlignedBuf::new(aligned_len, align)?;

    let mut filled = 0usize;
    while filled < aligned_len {
        // `filled` stays a multiple of `align` except possibly at EOF, so
        // both the buffer address and the file offset remain aligned.
        let n = file.read_at(&mut buf.as_mut_slice()[filled..], aligned_offset + filled as u64)?;
        if n == 0 {
            break;
        }
        filled += n;
    }
    if filled < logical_end {
        return Err(std::io::Error::new(ErrorKind::UnexpectedEof, "short O_DIRECT read"));
    }

    Ok(Bytes::copy_from_slice(&buf.as_slice()[logical_start..logical_end]))
}

// `AlignedBuf` uniquely owns a single heap allocation reached only through
// `&self`/`&mut self`; there is no interior mutability and no aliasing, so it
// is sound to move it across threads (into a `spawn_blocking` flush closure)
// and to share `&AlignedBuf` between threads.
#[cfg(target_os = "linux")]
#[allow(unsafe_code)]
// SAFETY: exclusive heap ownership, no aliasing (see the note above).
unsafe impl Send for AlignedBuf {}
#[cfg(target_os = "linux")]
#[allow(unsafe_code)]
// SAFETY: `&AlignedBuf` only exposes read-only access to an immutable buffer.
unsafe impl Sync for AlignedBuf {}

/// Runtime state for the true O_DIRECT write path (Linux only), mirroring
/// [`DirectIoReadState`].
///
/// `supported` starts true and latches false on the first EINVAL/EOPNOTSUPP
/// from an O_DIRECT open (tmpfs, overlayfs, and 9p commonly reject the flag);
/// `create_file` then permanently opens shard files buffered for this disk.
/// `align` caches the DIO alignment probed from the backing filesystem. As on
/// the read path, an O_DIRECT open error must never surface to callers: EINVAL
/// maps to `FileNotFound` in `to_file_error`, which would masquerade as a
/// missing shard and trigger spurious EC rebuilds.
#[cfg(target_os = "linux")]
#[derive(Debug)]
struct DirectIoWriteState {
    supported: AtomicBool,
    align: OnceLock<usize>,
    fallback_logged: AtomicBool,
}

#[cfg(target_os = "linux")]
impl DirectIoWriteState {
    fn new() -> Self {
        Self {
            supported: AtomicBool::new(true),
            align: OnceLock::new(),
            fallback_logged: AtomicBool::new(false),
        }
    }
}

/// Target staging size for O_DIRECT writes, rounded up to the DIO alignment.
/// Bounds the per-writer aligned bounce buffer and batches many shard blocks
/// into one positioned write to keep the syscall count low.
#[allow(
    dead_code,
    reason = "platform-conditional: production callers are inside #[cfg(target_os = \"linux\")] blocks, so this reads as dead on non-Linux hosts (backlog#1823)"
)]
const DIRECT_WRITE_STAGING_BYTES: usize = 1024 * 1024;

/// Aligned bounce-buffer capacity for a given DIO alignment: the target staging
/// size rounded up to a whole multiple of `align` so the buffer address, every
/// flushed batch length, and every write offset stay alignment-correct.
/// Platform-independent (no O_DIRECT), so it is unit-tested on any host.
#[allow(
    dead_code,
    reason = "platform-conditional: production callers are inside #[cfg(target_os = \"linux\")] blocks, so this reads as dead on non-Linux hosts (backlog#1823)"
)]
fn direct_write_staging_capacity(align: usize) -> usize {
    debug_assert!(align.is_power_of_two() && align >= 512);
    DIRECT_WRITE_STAGING_BYTES.div_ceil(align) * align
}

/// Split `filled` staged bytes into the alignment-sized prefix written with
/// O_DIRECT and the sub-alignment tail written buffered. Platform-independent,
/// so the tail-boundary math is unit-tested on any host.
#[allow(
    dead_code,
    reason = "platform-conditional: production callers are inside #[cfg(target_os = \"linux\")] blocks, so this reads as dead on non-Linux hosts (backlog#1823)"
)]
fn direct_write_tail_split(filled: usize, align: usize) -> (usize, usize) {
    let aligned = filled - (filled % align);
    (aligned, filled - aligned)
}

/// Positioned write-all helper: retries short writes at increasing offsets.
///
/// Under O_DIRECT the buffer address, `offset`, and length must all be aligned;
/// callers guarantee that. After O_DIRECT has been cleared (tail path) there is
/// no alignment requirement.
#[cfg(target_os = "linux")]
fn pwrite_all(file: &std::fs::File, mut buf: &[u8], mut offset: u64) -> std::io::Result<()> {
    use std::os::unix::fs::FileExt;

    while !buf.is_empty() {
        let n = file.write_at(buf, offset)?;
        if n == 0 {
            return Err(std::io::Error::new(ErrorKind::WriteZero, "O_DIRECT positioned write wrote 0 bytes"));
        }
        buf = &buf[n..];
        offset += n as u64;
    }
    Ok(())
}

/// Never let an O_DIRECT write error reach `to_file_error` as `InvalidInput`:
/// that maps to `FileNotFound` and would masquerade as a missing shard,
/// triggering a spurious EC rebuild (backlog#897 / issue correction #2). Any
/// EINVAL/EOPNOTSUPP surfacing from a flush is remapped to a generic error so
/// the write-quorum machinery treats it as the real write failure it is.
#[cfg(target_os = "linux")]
fn sanitize_direct_write_error(err: std::io::Error) -> std::io::Error {
    if is_direct_io_unsupported(&err) {
        std::io::Error::other(format!("O_DIRECT shard write failed: {err}"))
    } else {
        err
    }
}

/// Owned O_DIRECT write state moved in and out of the `spawn_blocking` flush
/// closures so the reactor is never blocked on synchronous device I/O.
#[cfg(target_os = "linux")]
struct DirectWriteInner {
    file: std::fs::File,
    /// Aligned bounce buffer; its capacity (`buf.len`) is a whole multiple of
    /// `align`.
    buf: AlignedBuf,
    // Free the payload before refunding it, including after a detached flush.
    _memory: Option<super::io_admission::memory::Reservation>,
    /// Bytes currently staged in `buf` and not yet written to the device.
    filled: usize,
    /// Next file offset for an O_DIRECT positioned write; always a multiple of
    /// `align` because every batch flushed before the tail is a whole multiple.
    write_offset: u64,
    align: usize,
    direct_cleared: bool,
    // Moves with the file and bounce buffer into every native flush.
    _resource_unit: Option<ResourceIoUnit>,
    _listing_ticket: WriteTicket,
    #[cfg(test)]
    before_write: Option<Box<dyn FnOnce() + Send + Sync>>,
}

#[cfg(target_os = "linux")]
impl DirectWriteInner {
    /// Flush a full staging batch (`filled == buf capacity`, a multiple of
    /// `align`) straight to the device with O_DIRECT.
    fn flush_batch(&mut self) -> std::io::Result<()> {
        if self.filled == 0 {
            return Ok(());
        }
        #[cfg(test)]
        if let Some(hook) = self.before_write.take() {
            hook();
        }
        debug_assert_eq!(self.filled % self.align, 0, "batch flush must be alignment-sized");
        pwrite_all(&self.file, &self.buf.as_slice()[..self.filled], self.write_offset).map_err(sanitize_direct_write_error)?;
        self.write_offset += self.filled as u64;
        self.filled = 0;
        Ok(())
    }

    /// Final flush at shutdown: write the aligned prefix with O_DIRECT, then the
    /// sub-alignment tail buffered after clearing O_DIRECT (MinIO's recipe; the
    /// tail is not separately fsynced — the commit-point `sync_dir_files`
    /// fdatasync covers the whole file, issue correction #5).
    fn finish(&mut self) -> std::io::Result<()> {
        #[cfg(test)]
        if let Some(hook) = self.before_write.take() {
            hook();
        }
        let (aligned, remainder) = direct_write_tail_split(self.filled, self.align);
        if aligned > 0 {
            pwrite_all(&self.file, &self.buf.as_slice()[..aligned], self.write_offset).map_err(sanitize_direct_write_error)?;
            self.write_offset += aligned as u64;
        }

        if remainder > 0 {
            self.clear_direct()?;
            // Snapshot the slice bounds first to avoid borrowing `self.buf`
            // while `self.file` is borrowed immutably below.
            let start = aligned;
            let end = self.filled;
            pwrite_all(&self.file, &self.buf.as_slice()[start..end], self.write_offset)?;
            self.write_offset += remainder as u64;
        }
        self.filled = 0;
        Ok(())
    }

    /// Drop the O_DIRECT flag from the open file so the unaligned tail can be
    /// written through the page cache without an alignment fault.
    fn clear_direct(&mut self) -> std::io::Result<()> {
        if self.direct_cleared {
            return Ok(());
        }
        let flags = rustix::fs::fcntl_getfl(&self.file).map_err(std::io::Error::from)?;
        rustix::fs::fcntl_setfl(&self.file, flags - rustix::fs::OFlags::DIRECT).map_err(std::io::Error::from)?;
        self.direct_cleared = true;
        Ok(())
    }
}

#[cfg(target_os = "linux")]
type DirectFlushHandle = tokio::task::JoinHandle<(DirectWriteInner, std::io::Result<()>)>;

#[cfg(target_os = "linux")]
enum DirectWriteState {
    Idle(Option<DirectWriteInner>),
    Busy(DirectFlushHandle),
}

/// Streaming O_DIRECT writer returned by `create_file` on Linux when the path
/// is enabled and supported.
///
/// Incoming bytes are memcpy'd into an aligned bounce buffer (cheap, on the
/// reactor); each full aligned batch and the shutdown tail are flushed on the
/// blocking pool so the reactor never stalls on synchronous device I/O — the
/// same offloading posture as the buffered `tokio::fs::File` writer it
/// replaces. Durability is unchanged: no fsync happens here; the commit-point
/// `sync_dir_files` fdatasync persists the file.
#[cfg(target_os = "linux")]
struct DirectWriter {
    state: DirectWriteState,
    shutdown_started: bool,
    shutdown_done: bool,
}

#[cfg(target_os = "linux")]
impl DirectWriter {
    fn new(
        file: std::fs::File,
        align: usize,
        capacity: usize,
        resource_unit: Option<ResourceIoUnit>,
        listing_ticket: WriteTicket,
    ) -> std::io::Result<Self> {
        let memory = resource_unit
            .as_ref()
            .and_then(ResourceIoUnit::memory_budget)
            .map(|budget| budget.reserve(capacity))
            .transpose()?;
        let inner = DirectWriteInner {
            file,
            buf: AlignedBuf::new(capacity, align)?,
            _memory: memory,
            filled: 0,
            write_offset: 0,
            align,
            direct_cleared: false,
            _resource_unit: resource_unit,
            _listing_ticket: listing_ticket,
            #[cfg(test)]
            before_write: None,
        };
        Ok(Self {
            state: DirectWriteState::Idle(Some(inner)),
            shutdown_started: false,
            shutdown_done: false,
        })
    }

    /// Build a writer over an already-open plain file with a caller-chosen
    /// alignment and staging capacity. Exercises the streaming/tail state
    /// machine deterministically on CI filesystems that reject O_DIRECT
    /// (tmpfs/overlayfs), where the production `open_direct_writer` would latch
    /// off; `write_at`/`fcntl` behave identically on a buffered file.
    #[cfg(test)]
    fn from_std_file_for_test(file: std::fs::File, align: usize, capacity: usize) -> Self {
        assert_eq!(capacity % align, 0, "test capacity must be an alignment multiple");
        let no_listing_mutation = Arc::new(dir_listing_cache::DirMutationTicket::begin(std::iter::empty::<&Path>()));
        Self::new(file, align, capacity, current_resource_unit(), no_listing_mutation).expect("aligned buffer allocation")
    }

    /// Drive an in-flight flush to completion, returning the recovered inner
    /// state. Returns `Pending`/errors verbatim; on success the state is left
    /// `Idle`.
    fn poll_drive_busy(&mut self, cx: &mut std::task::Context<'_>) -> std::task::Poll<std::io::Result<()>> {
        if let DirectWriteState::Busy(handle) = &mut self.state {
            let (inner, res) = match std::task::ready!(std::pin::Pin::new(handle).poll(cx)) {
                Ok(pair) => pair,
                Err(join_err) => {
                    return std::task::Poll::Ready(Err(std::io::Error::other(format!("O_DIRECT flush task failed: {join_err}"))));
                }
            };
            self.state = DirectWriteState::Idle(Some(inner));
            if self.shutdown_started {
                self.shutdown_done = true;
            }
            res?;
        }
        std::task::Poll::Ready(Ok(()))
    }
}

#[cfg(target_os = "linux")]
impl AsyncWrite for DirectWriter {
    fn poll_write(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        let this = self.get_mut();
        loop {
            match &mut this.state {
                DirectWriteState::Busy(_) => {
                    std::task::ready!(this.poll_drive_busy(cx))?;
                }
                DirectWriteState::Idle(inner_opt) => {
                    if buf.is_empty() {
                        return std::task::Poll::Ready(Ok(0));
                    }
                    let inner = inner_opt.as_mut().expect("idle direct writer must hold inner state");
                    let capacity = inner.buf.len;
                    let space = capacity - inner.filled;
                    let n = space.min(buf.len());
                    let start = inner.filled;
                    inner.buf.as_mut_slice()[start..start + n].copy_from_slice(&buf[..n]);
                    inner.filled += n;

                    if inner.filled == capacity {
                        let mut inner = inner_opt.take().expect("idle direct writer must hold inner state");
                        let handle = tokio::task::spawn_blocking(move || {
                            let res = inner.flush_batch();
                            (inner, res)
                        });
                        this.state = DirectWriteState::Busy(handle);
                    }
                    return std::task::Poll::Ready(Ok(n));
                }
            }
        }
    }

    fn poll_write_vectored(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        bufs: &[std::io::IoSlice<'_>],
    ) -> std::task::Poll<std::io::Result<usize>> {
        // Bitrot writes arrive as [hash, data]. Coalesce both slices into the
        // aligned bounce buffer so the O_DIRECT path has the same byte-stream
        // contract as the buffered writer instead of relying on the trait's
        // first-slice fallback.
        let this = self.get_mut();
        loop {
            match &mut this.state {
                DirectWriteState::Busy(_) => {
                    std::task::ready!(this.poll_drive_busy(cx))?;
                }
                DirectWriteState::Idle(inner_opt) => {
                    let inner = inner_opt.as_mut().expect("idle direct writer must hold inner state");
                    let capacity = inner.buf.len;
                    let space = capacity - inner.filled;
                    let mut remaining = space;
                    let mut written = 0;
                    for src in bufs {
                        if remaining == 0 {
                            break;
                        }
                        let take = src.len().min(remaining);
                        let start = inner.filled + written;
                        inner.buf.as_mut_slice()[start..start + take].copy_from_slice(&src[..take]);
                        written += take;
                        remaining -= take;
                    }

                    if written == 0 {
                        return std::task::Poll::Ready(Ok(0));
                    }
                    inner.filled += written;

                    if inner.filled == capacity {
                        let mut inner = inner_opt.take().expect("idle direct writer must hold inner state");
                        let handle = tokio::task::spawn_blocking(move || {
                            let res = inner.flush_batch();
                            (inner, res)
                        });
                        this.state = DirectWriteState::Busy(handle);
                    }
                    return std::task::Poll::Ready(Ok(written));
                }
            }
        }
    }

    fn is_write_vectored(&self) -> bool {
        true
    }

    fn poll_flush(self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<std::io::Result<()>> {
        // Only drive an in-flight batch to completion. Sub-alignment staged
        // bytes cannot be flushed mid-stream (they would misalign the next
        // O_DIRECT offset); they are written by `poll_shutdown`.
        self.get_mut().poll_drive_busy(cx)
    }

    fn poll_shutdown(self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<std::io::Result<()>> {
        let this = self.get_mut();
        loop {
            match &mut this.state {
                DirectWriteState::Busy(_) => {
                    std::task::ready!(this.poll_drive_busy(cx))?;
                }
                DirectWriteState::Idle(inner_opt) => {
                    if this.shutdown_done {
                        return std::task::Poll::Ready(Ok(()));
                    }
                    let mut inner = inner_opt.take().expect("idle direct writer must hold inner state");
                    this.shutdown_started = true;
                    let handle = tokio::task::spawn_blocking(move || {
                        let res = inner.finish();
                        (inner, res)
                    });
                    this.state = DirectWriteState::Busy(handle);
                }
            }
        }
    }
}

/// Open a shard file for an O_DIRECT streaming write, probing DIO alignment on
/// the freshly created file. Returns `Ok(None)` (with the state latched off and
/// a one-time warning) when the filesystem rejects O_DIRECT, so the caller can
/// fall back to the buffered writer without ever surfacing EINVAL.
#[cfg(target_os = "linux")]
fn open_direct_writer(
    file_path: &Path,
    state: &DirectIoWriteState,
    resource_unit: Option<ResourceIoUnit>,
    listing_ticket: &WriteTicket,
) -> Result<Option<DirectWriter>> {
    use std::os::unix::fs::OpenOptionsExt;

    #[cfg(test)]
    os::prepared_publication_test_hooks::run(os::prepared_publication_test_hooks::Stage::DirectWriteOpen, file_path);
    os::record_native_publication(file_path);
    #[cfg(test)]
    run_owned_file_before_open(file_path);

    let open_result = std::fs::OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .custom_flags(libc::O_DIRECT)
        .open(file_path);

    let file = match open_result {
        Ok(file) => file,
        Err(err) => {
            if is_direct_io_unsupported(&err) {
                state.supported.store(false, Ordering::Relaxed);
                if !state.fallback_logged.swap(true, Ordering::Relaxed) {
                    warn!(
                        event = EVENT_DISK_LOCAL_DIRECT_IO_FALLBACK,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
                        path = %file_path.display(),
                        error = ?err,
                        "O_DIRECT write unavailable; falling back to buffered writes"
                    );
                }
                return Ok(None);
            }
            // A genuine open failure (permissions, disk full, ...): map it as a
            // normal file error so callers see the real cause.
            return Err(to_file_error(err).into());
        }
    };

    let align = *state.align.get_or_init(|| probe_direct_io_align(&file));
    let capacity = direct_write_staging_capacity(align);
    Ok(Some(
        DirectWriter::new(file, align, capacity, resource_unit, Arc::clone(listing_ticket)).map_err(to_file_error)?,
    ))
}

#[cfg(unix)]
#[allow(unsafe_code)]
fn mmap_page_size() -> Result<u64> {
    static PAGE_SIZE: OnceLock<Option<u64>> = OnceLock::new();

    PAGE_SIZE
        .get_or_init(|| {
            // SAFETY: `sysconf(_SC_PAGESIZE)` has no pointer arguments and only
            // queries process-global OS configuration.
            let page_size = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
            if page_size <= 0 {
                return None;
            }
            u64::try_from(page_size).ok()
        })
        .ok_or_else(|| DiskError::other("failed to determine system page size"))
}

#[cfg(test)]
static RENAME_DATA_FAIL_BEFORE_OLD_METADATA_BACKUP: std::sync::Mutex<Option<String>> = std::sync::Mutex::new(None);
#[cfg(any(test, feature = "test-util"))]
static RENAME_DATA_FAIL_AFTER_METADATA_COMMIT: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());
#[cfg(test)]
static RENAME_DATA_FAIL_COMMIT_RENAME: std::sync::Mutex<Option<String>> = std::sync::Mutex::new(None);
#[cfg(test)]
static RENAME_DATA_REMOVE_STAGED_META_BEFORE_COMMIT: std::sync::Mutex<Option<String>> = std::sync::Mutex::new(None);
#[cfg(test)]
static LOCAL_INLINE_ROLLBACK_HARDLINK_FAILURE: std::sync::LazyLock<std::sync::Mutex<HashSet<PathBuf>>> =
    std::sync::LazyLock::new(|| std::sync::Mutex::new(HashSet::new()));
#[cfg(test)]
static RENAME_DATA_REMOVE_DST_BASE_BEFORE_COMMIT: std::sync::Mutex<Option<(String, PathBuf)>> = std::sync::Mutex::new(None);
#[cfg(test)]
type InlinePreparationHook = Box<dyn FnOnce() + Send>;
#[cfg(test)]
type RenameDataPublicationHookKey = (PathBuf, String, String);
#[cfg(test)]
static INLINE_PREPARATION_BEFORE_BACKUP: std::sync::LazyLock<std::sync::Mutex<HashMap<String, InlinePreparationHook>>> =
    std::sync::LazyLock::new(|| std::sync::Mutex::new(HashMap::new()));
#[cfg(test)]
static INLINE_BEFORE_FILE_SYNC_ADMISSION: std::sync::LazyLock<std::sync::Mutex<HashMap<String, InlinePreparationHook>>> =
    std::sync::LazyLock::new(|| std::sync::Mutex::new(HashMap::new()));
#[cfg(test)]
static RENAME_DATA_AFTER_FIRST_PUBLICATION: std::sync::LazyLock<
    std::sync::Mutex<HashMap<RenameDataPublicationHookKey, InlinePreparationHook>>,
> = std::sync::LazyLock::new(|| std::sync::Mutex::new(HashMap::new()));
/// Backups a delete rollback tried to restore, for tests that must prove a
/// rollback never touched a backup it did not write.
#[cfg(test)]
pub(super) static DELETE_ROLLBACK_BACKUP_RESTORES: std::sync::LazyLock<std::sync::Mutex<HashSet<PathBuf>>> =
    std::sync::LazyLock::new(|| std::sync::Mutex::new(HashSet::new()));
#[cfg(test)]
static OWNED_FILE_BEFORE_OPEN: std::sync::LazyLock<std::sync::Mutex<HashMap<PathBuf, InlinePreparationHook>>> =
    std::sync::LazyLock::new(|| std::sync::Mutex::new(HashMap::new()));
#[cfg(test)]
static OWNED_FILE_AFTER_READ: std::sync::LazyLock<std::sync::Mutex<HashMap<PathBuf, InlinePreparationHook>>> =
    std::sync::LazyLock::new(|| std::sync::Mutex::new(HashMap::new()));
#[cfg(all(test, windows))]
static DESTINATION_COMMIT_DIRECTORY_PREPARATION: std::sync::LazyLock<std::sync::Mutex<HashMap<PathBuf, InlinePreparationHook>>> =
    std::sync::LazyLock::new(|| std::sync::Mutex::new(HashMap::new()));
#[cfg(test)]
static DELETE_VERSION_FAIL_AFTER_DATA_STAGED: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());
#[cfg(test)]
static DELETE_VERSION_FAIL_AFTER_COMMIT: std::sync::Mutex<Vec<(PathBuf, String)>> = std::sync::Mutex::new(Vec::new());

#[cfg(test)]
fn set_rename_data_fail_before_old_metadata_backup(dst_path: &str) {
    *RENAME_DATA_FAIL_BEFORE_OLD_METADATA_BACKUP
        .lock()
        .expect("test failpoint lock should not be poisoned") = Some(dst_path.to_string());
}

#[cfg(any(test, feature = "test-util"))]
fn set_rename_data_fail_after_metadata_commit(dst_path: &str) {
    RENAME_DATA_FAIL_AFTER_METADATA_COMMIT
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .push(dst_path.to_string());
}

/// Fail one matching metadata publication after its rename, exercising rollback.
#[cfg(feature = "test-util")]
pub fn set_local_rename_data_fail_after_metadata_commit(dst_path: &str) {
    set_rename_data_fail_after_metadata_commit(dst_path);
}

#[cfg(test)]
fn set_rename_data_fail_commit_rename(dst_path: &str) {
    *RENAME_DATA_FAIL_COMMIT_RENAME
        .lock()
        .expect("test failpoint lock should not be poisoned") = Some(dst_path.to_string());
}

#[cfg(test)]
fn set_rename_data_remove_staged_meta_before_commit(dst_path: &str) {
    *RENAME_DATA_REMOVE_STAGED_META_BEFORE_COMMIT
        .lock()
        .expect("test failpoint lock should not be poisoned") = Some(dst_path.to_string());
}

#[cfg(test)]
fn set_local_inline_rollback_hardlink_failure(dst_path: &Path) {
    LOCAL_INLINE_ROLLBACK_HARDLINK_FAILURE
        .lock()
        .expect("test failpoint lock should not be poisoned")
        .insert(dst_path.to_path_buf());
}

#[cfg(test)]
fn set_rename_data_remove_dst_base_before_commit(dst_path: &str, dst_base: &Path) {
    *RENAME_DATA_REMOVE_DST_BASE_BEFORE_COMMIT
        .lock()
        .expect("test failpoint lock should not be poisoned") = Some((dst_path.to_string(), dst_base.to_path_buf()));
}

#[cfg(test)]
fn set_inline_preparation_before_backup(dst_path: &str, hook: impl FnOnce() + Send + 'static) {
    INLINE_PREPARATION_BEFORE_BACKUP
        .lock()
        .expect("test preparation hook lock should not be poisoned")
        .insert(dst_path.to_string(), Box::new(hook));
}

#[cfg(all(test, unix))]
fn set_inline_before_file_sync_admission(dst_path: &str, hook: impl FnOnce() + Send + 'static) {
    INLINE_BEFORE_FILE_SYNC_ADMISSION
        .lock()
        .expect("test admission hook lock should not be poisoned")
        .insert(dst_path.to_string(), Box::new(hook));
}

#[cfg(test)]
fn set_rename_data_after_first_publication(root: &Path, dst_volume: &str, dst_path: &str, hook: impl FnOnce() + Send + 'static) {
    RENAME_DATA_AFTER_FIRST_PUBLICATION
        .lock()
        .expect("test publication hook lock should not be poisoned")
        .insert((root.to_path_buf(), dst_volume.to_string(), dst_path.to_string()), Box::new(hook));
}

#[cfg(test)]
pub(crate) fn set_owned_file_before_open(path: &Path, hook: impl FnOnce() + Send + 'static) {
    OWNED_FILE_BEFORE_OPEN
        .lock()
        .expect("test file open hook lock should not be poisoned")
        .insert(path.to_path_buf(), Box::new(hook));
}

#[cfg(all(test, windows))]
fn set_destination_commit_directory_preparation(path: &Path, hook: impl FnOnce() + Send + 'static) {
    DESTINATION_COMMIT_DIRECTORY_PREPARATION
        .lock()
        .expect("test destination preparation hook lock should not be poisoned")
        .insert(path.to_path_buf(), Box::new(hook));
}

#[cfg(test)]
pub(crate) static INTERRUPT_OVERWRITE_UNDO_AFTER_RECEIPT: std::sync::LazyLock<std::sync::Mutex<HashSet<PathBuf>>> =
    std::sync::LazyLock::new(Default::default);

#[cfg(test)]
fn set_delete_version_fail_after_data_staged(path: &str) {
    DELETE_VERSION_FAIL_AFTER_DATA_STAGED
        .lock()
        .expect("test failpoint lock should not be poisoned")
        .push(path.to_string());
}

#[cfg(test)]
#[allow(dead_code, reason = "asserted by this file's tests (backlog#1823)")]
pub(crate) fn set_delete_version_fail_after_commit(root: &Path, path: &str) {
    DELETE_VERSION_FAIL_AFTER_COMMIT
        .lock()
        .expect("test failpoint lock should not be poisoned")
        .push((root.to_path_buf(), path.to_string()));
}

#[cfg(test)]
fn should_fail_before_old_metadata_backup(dst_path: &str) -> bool {
    let mut target = RENAME_DATA_FAIL_BEFORE_OLD_METADATA_BACKUP
        .lock()
        .expect("test failpoint lock should not be poisoned");
    if target.as_deref() == Some(dst_path) {
        target.take();
        true
    } else {
        false
    }
}

#[cfg(any(test, feature = "test-util"))]
fn should_fail_after_metadata_commit(dst_path: &str) -> bool {
    let mut targets = RENAME_DATA_FAIL_AFTER_METADATA_COMMIT
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if let Some(index) = targets.iter().position(|target| target == dst_path) {
        targets.remove(index);
        true
    } else {
        false
    }
}

#[cfg(test)]
fn should_fail_commit_rename(dst_path: &str) -> bool {
    let mut target = RENAME_DATA_FAIL_COMMIT_RENAME
        .lock()
        .expect("test failpoint lock should not be poisoned");
    if target.as_deref() == Some(dst_path) {
        target.take();
        true
    } else {
        false
    }
}

#[cfg(test)]
fn should_remove_staged_meta_before_commit(dst_path: &str) -> bool {
    let mut target = RENAME_DATA_REMOVE_STAGED_META_BEFORE_COMMIT
        .lock()
        .expect("test failpoint lock should not be poisoned");
    if target.as_deref() != Some(dst_path) {
        return false;
    }
    target.take();
    true
}

#[cfg(test)]
fn should_fail_local_inline_rollback_hardlink(dst_path: &Path) -> bool {
    LOCAL_INLINE_ROLLBACK_HARDLINK_FAILURE
        .lock()
        .expect("test failpoint lock should not be poisoned")
        .remove(dst_path)
}

#[cfg(all(test, target_os = "linux"))]
pub(super) fn remove_dst_base_before_commit_std(
    dst_path: &str,
    guard: os::RenameCommitGuard,
    source_parent: &Path,
    destination_parent: &Path,
    destination_base: &Path,
    publication_root: &os::PublicationRoot,
) -> Result<os::RenameCommitGuard> {
    let base = {
        let mut target = RENAME_DATA_REMOVE_DST_BASE_BEFORE_COMMIT
            .lock()
            .expect("test failpoint lock should not be poisoned");
        if target.as_ref().is_some_and(|(target_path, _)| target_path == dst_path) {
            target.take().map(|(_, base)| base)
        } else {
            None
        }
    };
    let Some(base) = base else {
        return Ok(guard);
    };

    #[cfg(windows)]
    drop(guard);
    std::fs::remove_dir_all(base).map_err(to_file_error)?;
    let result =
        os::prepare_rename_commit_guard(source_parent, destination_parent, destination_base, publication_root).map_err(|err| {
            match std::fs::symlink_metadata(destination_base) {
                Err(base_err) if base_err.kind() == ErrorKind::NotFound => base_err,
                _ => err,
            }
        });
    #[cfg(all(test, windows))]
    if result.is_ok() {
        run_destination_commit_directory_preparation(destination_parent);
    }
    result.map_err(to_file_error).map_err(DiskError::from)
}

#[cfg(test)]
async fn remove_dst_base_before_commit(
    dst_path: &str,
    guard: os::RenameCommitGuard,
    source_parent: &Path,
    destination_parent: &Path,
    destination_base: &Path,
    publication_root: &os::PublicationRoot,
    mutation_lease: Arc<os::NamespaceMutationLease>,
) -> Result<os::RenameCommitGuard> {
    let base = {
        let mut target = RENAME_DATA_REMOVE_DST_BASE_BEFORE_COMMIT
            .lock()
            .expect("test failpoint lock should not be poisoned");
        if target.as_ref().is_some_and(|(target_path, _)| target_path == dst_path) {
            target.take().map(|(_, base)| base)
        } else {
            None
        }
    };
    let Some(base) = base else {
        return Ok(guard);
    };

    #[cfg(windows)]
    drop(guard);
    std::fs::remove_dir_all(base).map_err(to_file_error)?;
    lock_rename_commit_directories(source_parent, destination_parent, destination_base, publication_root, mutation_lease).await
}

#[cfg(test)]
fn has_inline_commit_test_failpoints(dst_path: &str) -> bool {
    RENAME_DATA_REMOVE_DST_BASE_BEFORE_COMMIT
        .lock()
        .expect("test failpoint lock should not be poisoned")
        .as_ref()
        .is_some_and(|(target_path, _)| target_path == dst_path)
        || RENAME_DATA_REMOVE_STAGED_META_BEFORE_COMMIT
            .lock()
            .expect("test failpoint lock should not be poisoned")
            .as_deref()
            == Some(dst_path)
}

#[cfg(all(test, target_os = "linux"))]
pub(super) fn has_rename_data_test_failpoints(dst_path: &str) -> bool {
    has_inline_commit_test_failpoints(dst_path)
        || INLINE_PREPARATION_BEFORE_BACKUP
            .lock()
            .expect("test preparation hook lock should not be poisoned")
            .contains_key(dst_path)
        || !RENAME_DATA_AFTER_FIRST_PUBLICATION
            .lock()
            .expect("test publication hook lock should not be poisoned")
            .is_empty()
        || RENAME_DATA_FAIL_BEFORE_OLD_METADATA_BACKUP
            .lock()
            .expect("test failpoint lock should not be poisoned")
            .as_deref()
            == Some(dst_path)
        || RENAME_DATA_FAIL_AFTER_METADATA_COMMIT
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .any(|target| target == dst_path)
        || RENAME_DATA_FAIL_COMMIT_RENAME
            .lock()
            .expect("test failpoint lock should not be poisoned")
            .as_deref()
            == Some(dst_path)
        || os::has_dir_fsync_test_failures()
        || os::file_sync_probe::is_active()
        || os::prepared_publication_test_hooks::has_any_hooks()
        || !OWNED_FILE_BEFORE_OPEN
            .lock()
            .expect("test file open hook lock should not be poisoned")
            .is_empty()
}

#[cfg(all(not(test), feature = "test-util", target_os = "linux"))]
pub(super) fn has_rename_data_test_failpoints(dst_path: &str) -> bool {
    RENAME_DATA_FAIL_AFTER_METADATA_COMMIT
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .iter()
        .any(|target| target == dst_path)
        || os::has_dir_fsync_test_failures()
        || os::prepared_publication_test_hooks::has_any_hooks()
}

#[cfg(any(not(any(test, feature = "test-util")), not(target_os = "linux")))]
pub(super) fn has_rename_data_test_failpoints(_dst_path: &str) -> bool {
    false
}

#[cfg(test)]
fn run_inline_preparation_before_backup(dst_path: &str) {
    let hook = INLINE_PREPARATION_BEFORE_BACKUP
        .lock()
        .expect("test preparation hook lock should not be poisoned")
        .remove(dst_path);
    if let Some(hook) = hook {
        let _pause = os::enter_blocking_test_hook();
        hook();
    }
}

#[cfg(test)]
fn run_inline_before_file_sync_admission(dst_path: &str) {
    let hook = INLINE_BEFORE_FILE_SYNC_ADMISSION
        .lock()
        .expect("test admission hook lock should not be poisoned")
        .remove(dst_path);
    if let Some(hook) = hook {
        hook();
    }
}

#[cfg(test)]
fn run_rename_data_after_first_publication(root: &Path, dst_volume: &str, dst_path: &str) {
    let hook = RENAME_DATA_AFTER_FIRST_PUBLICATION
        .lock()
        .expect("test publication hook lock should not be poisoned")
        .remove(&(root.to_path_buf(), dst_volume.to_string(), dst_path.to_string()));
    if let Some(hook) = hook {
        hook();
    }
}

#[cfg(test)]
fn run_owned_file_before_open(path: &Path) {
    let hook = OWNED_FILE_BEFORE_OPEN
        .lock()
        .expect("test file open hook lock should not be poisoned")
        .remove(path);
    if let Some(hook) = hook {
        let _pause = os::enter_blocking_test_hook();
        hook();
    }
}

#[cfg(all(test, windows))]
fn run_destination_commit_directory_preparation(path: &Path) {
    let hook = DESTINATION_COMMIT_DIRECTORY_PREPARATION
        .lock()
        .expect("test destination preparation hook lock should not be poisoned")
        .remove(path);
    if let Some(hook) = hook {
        let _pause = os::enter_blocking_test_hook();
        hook();
    }
}

#[cfg(test)]
fn should_fail_after_delete_data_staged(path: &str) -> bool {
    let mut targets = DELETE_VERSION_FAIL_AFTER_DATA_STAGED
        .lock()
        .expect("test failpoint lock should not be poisoned");
    if let Some(index) = targets.iter().position(|target| target == path) {
        targets.remove(index);
        true
    } else {
        false
    }
}

#[cfg(test)]
pub(crate) fn has_delete_version_test_failpoints() -> bool {
    #[cfg(not(windows))]
    if os::prepared_publication_test_hooks::has_any_hooks() {
        return true;
    }
    #[cfg(feature = "e2e-test-hooks")]
    if std::env::var_os("RUSTFS_DELETE_RECOVERY_BARRIER_DIR").is_some() {
        return true;
    }
    !OWNED_FILE_BEFORE_OPEN
        .lock()
        .expect("test file write hook lock should not be poisoned")
        .is_empty()
        || !DELETE_VERSION_FAIL_AFTER_DATA_STAGED
            .lock()
            .expect("test failpoint lock should not be poisoned")
            .is_empty()
        || !DELETE_VERSION_FAIL_AFTER_COMMIT
            .lock()
            .expect("test failpoint lock should not be poisoned")
            .is_empty()
}

#[cfg(not(test))]
pub(crate) fn has_delete_version_test_failpoints() -> bool {
    #[cfg(all(feature = "test-util", not(windows)))]
    let prepared_hooks = os::prepared_publication_test_hooks::has_any_hooks();
    #[cfg(not(all(feature = "test-util", not(windows))))]
    let prepared_hooks = false;
    #[cfg(feature = "e2e-test-hooks")]
    {
        prepared_hooks || std::env::var_os("RUSTFS_DELETE_RECOVERY_BARRIER_DIR").is_some()
    }
    #[cfg(not(feature = "e2e-test-hooks"))]
    {
        prepared_hooks
    }
}

#[cfg(test)]
fn should_fail_after_delete_commit(root: &Path, path: &str) -> bool {
    let mut targets = DELETE_VERSION_FAIL_AFTER_COMMIT
        .lock()
        .expect("test failpoint lock should not be poisoned");
    if let Some(index) = targets
        .iter()
        .position(|(target_root, target_path)| target_root == root && target_path == path)
    {
        targets.remove(index);
        true
    } else {
        false
    }
}

#[cfg(not(test))]
fn should_fail_before_old_metadata_backup(_dst_path: &str) -> bool {
    false
}

#[cfg(not(any(test, feature = "test-util")))]
fn should_fail_after_metadata_commit(_dst_path: &str) -> bool {
    false
}

#[cfg(not(test))]
fn should_fail_commit_rename(_dst_path: &str) -> bool {
    false
}

#[cfg(not(test))]
fn should_remove_staged_meta_before_commit(_dst_path: &str) -> bool {
    false
}

#[cfg(all(not(test), not(windows)))]
fn should_fail_local_inline_rollback_hardlink(_dst_path: &Path) -> bool {
    false
}

#[cfg(all(not(test), target_os = "linux"))]
pub(super) fn remove_dst_base_before_commit_std(
    _dst_path: &str,
    guard: os::RenameCommitGuard,
    _source_parent: &Path,
    _destination_parent: &Path,
    _destination_base: &Path,
    _publication_root: &os::PublicationRoot,
) -> Result<os::RenameCommitGuard> {
    Ok(guard)
}

#[cfg(not(test))]
async fn remove_dst_base_before_commit(
    _dst_path: &str,
    guard: os::RenameCommitGuard,
    _source_parent: &Path,
    _destination_parent: &Path,
    _destination_base: &Path,
    _publication_root: &os::PublicationRoot,
    _mutation_lease: Arc<os::NamespaceMutationLease>,
) -> Result<os::RenameCommitGuard> {
    Ok(guard)
}

#[cfg(not(test))]
fn has_inline_commit_test_failpoints(_dst_path: &str) -> bool {
    false
}

#[cfg(not(test))]
fn run_inline_preparation_before_backup(_dst_path: &str) {}

#[cfg(not(test))]
fn should_fail_after_delete_data_staged(_path: &str) -> bool {
    false
}

#[cfg(not(test))]
fn should_fail_after_delete_commit(_root: &Path, _path: &str) -> bool {
    false
}

fn log_startup_disk_io_error(stage: &str, path: &Path, err: &IoError) {
    if err.kind() == ErrorKind::PermissionDenied {
        log_startup_disk_permission_error(stage, path);
    }
    warn!(
        event = EVENT_DISK_LOCAL_STARTUP_CLEANUP,
        component = LOG_COMPONENT_ECSTORE,
        subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
        stage,
        path = %path.display(),
        error_kind = ?err.kind(),
        raw_os_error = ?err.raw_os_error(),
        error = ?err,
        state = "io_failed",
        "Disk local startup filesystem operation failed"
    );
}

fn log_startup_disk_permission_error(stage: &str, path: &Path) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let metadata = std::fs::metadata(path).ok();
        error!(
            event = EVENT_DISK_LOCAL_STARTUP_CLEANUP,
            component = LOG_COMPONENT_ECSTORE,
            subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
            state = "permission_denied",
            stage,
            path = %path.display(),
            runtime_uid = rustix::process::geteuid().as_raw(),
            runtime_gid = rustix::process::getegid().as_raw(),
            path_owner_uid = metadata.as_ref().map(MetadataExt::uid),
            path_owner_gid = metadata.as_ref().map(MetadataExt::gid),
            remediation = "Stop RustFS and grant the runtime UID/GID access to the data directory and existing contents. For container upgrades from root to the default user, review ownership and run chown -R 10001:10001 <data-directory> on the host; account for ACLs and user-namespace mappings",
            "Disk local startup permission denied"
        );
    }
    #[cfg(not(unix))]
    error!(
        event = EVENT_DISK_LOCAL_STARTUP_CLEANUP,
        component = LOG_COMPONENT_ECSTORE,
        subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
        state = "permission_denied",
        stage,
        path = %path.display(),
        remediation = "Grant the RustFS service account write and delete access to the data directory and existing contents",
        "Disk local startup permission denied"
    );
}

fn log_startup_disk_error(stage: &str, path: &Path, err: &DiskError) {
    if let DiskError::Io(io_err) = err {
        log_startup_disk_io_error(stage, path, io_err);
        return;
    }

    if matches!(
        err,
        DiskError::DiskAccessDenied | DiskError::FileAccessDenied | DiskError::VolumeAccessDenied
    ) {
        log_startup_disk_permission_error(stage, path);
    }

    warn!(
        event = EVENT_DISK_LOCAL_STARTUP_CLEANUP,
        component = LOG_COMPONENT_ECSTORE,
        subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
        stage,
        path = %path.display(),
        error = ?err,
        state = "failed",
        "Disk local startup operation failed"
    );
}

#[cfg(test)]
type FormatProbeHook = Box<dyn FnOnce() + Send>;
#[cfg(test)]
static FORMAT_PROBE_HOOKS: std::sync::LazyLock<ParkingLotMutex<HashMap<(PathBuf, bool), FormatProbeHook>>> =
    std::sync::LazyLock::new(|| ParkingLotMutex::new(HashMap::new()));

#[cfg(test)]
fn run_format_probe_hook(path: &Path, read: bool) {
    let hook = FORMAT_PROBE_HOOKS.lock().remove(&(path.to_path_buf(), read));
    if let Some(hook) = hook {
        hook();
    }
}

#[derive(Debug, Clone)]
pub(crate) struct CachedSlotCohort {
    pub disk_id: Uuid,
    pub data: Bytes,
    pub set: usize,
    pub physical_slot: usize,
    pub disk_ids: Vec<Uuid>,
}

#[derive(Debug, Clone)]
pub struct FormatInfo {
    pub id: Option<Uuid>,
    pub data: Bytes,
    pub file_info: Option<Metadata>,
    pub last_check: Option<OffsetDateTime>,
    pub(crate) slot_cohort: Option<CachedSlotCohort>,
}

fn read_format_control_record(
    parent: &Path,
    name: &str,
    base: &Path,
    root: &os::PublicationRoot,
    pinned: &os::ExistingBaseDirectoryGuard,
) -> std::io::Result<Option<FormatV3>> {
    #[cfg(unix)]
    let bytes = {
        use rustix::fs::{Mode, OFlags, openat};

        let _ = (parent, base, root);
        let directory = pinned.last().ok_or(DiskError::InvalidPath)?;
        let file = match openat(
            directory,
            name,
            OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
            Mode::empty(),
        ) {
            Ok(file) => std::fs::File::from(file),
            Err(rustix::io::Errno::NOENT) => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        const MAX_BYTES: u64 = 16 * 1024 * 1024;
        let metadata = file.metadata()?;
        if !metadata.is_file() || metadata.len() > MAX_BYTES {
            return Err(DiskError::CorruptedFormat.into());
        }
        let mut bytes = Vec::with_capacity(usize::try_from(metadata.len()).map_err(|_| DiskError::CorruptedFormat)?);
        std::io::Read::read_to_end(&mut std::io::Read::take(file, MAX_BYTES + 1), &mut bytes)?;
        if u64::try_from(bytes.len()).map_err(|_| DiskError::CorruptedFormat)? > MAX_BYTES {
            return Err(DiskError::CorruptedFormat.into());
        }
        bytes
    };
    #[cfg(not(unix))]
    let bytes = {
        let _ = pinned;
        match os::read_multipart_source_metadata(&parent.join(name), base, root) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error),
        }
    };
    FormatV3::try_from(bytes.as_slice())
        .map(Some)
        .map_err(|_| DiskError::CorruptedFormat.into())
}

fn validate_format_control_publication(
    path: &Path,
    bytes: &[u8],
    base: &Path,
    root: &os::PublicationRoot,
) -> std::io::Result<os::ExistingBaseDirectoryGuard> {
    let incoming = FormatV3::try_from(bytes).map_err(|_| DiskError::CorruptedFormat)?;
    incoming
        .find_disk_index_by_disk_id(incoming.erasure.this)
        .map_err(|_| DiskError::CorruptedFormat)?;
    let parent = path.parent().ok_or(DiskError::InvalidPath)?;
    let pinned = os::pin_multipart_source_directory(parent, base, root)?;
    let done = read_format_control_record(parent, super::FORMAT_BOOTSTRAP_DONE_FILE, base, root, &pinned)?;
    if path.file_name().is_some_and(|name| name == super::FORMAT_BOOTSTRAP_FILE) && done.is_some() {
        return Err(DiskError::MethodNotAllowed.into());
    }
    for existing in [
        read_format_control_record(parent, super::FORMAT_CONFIG_FILE, base, root, &pinned)?,
        read_format_control_record(parent, super::FORMAT_BOOTSTRAP_FILE, base, root, &pinned)?,
        done,
    ]
    .into_iter()
    .flatten()
    {
        if existing.shared_identity() != incoming.shared_identity() || existing.erasure.this != incoming.erasure.this {
            return Err(DiskError::CorruptedFormat.into());
        }
    }
    Ok(pinned)
}

/// Durability mode for `write_all_internal`.
///
/// For strict durability, `FileOnly` is used for tmp files the caller
/// immediately renames away and follows with a destination-parent sync. The
/// tmp directory entry need not be durable because the rename removes it and
/// a crash before publication was never acknowledged. A file-only durability
/// tier may also deliberately omit the later namespace barrier while still
/// requiring the file inode contents to reach stable storage.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SyncMode {
    /// No fsync; durability is not required (or drive sync is disabled).
    None,
    /// fdatasync the file contents, then fsync its parent directory.
    FileAndDir,
    /// fdatasync only the file contents.
    FileOnly,
}

// Keep 2 MiB of shard data plus up to 128 32-byte hashes in one file buffer.
const SHARD_FILE_MAX_BUF_SIZE: usize = 2 * 1024 * 1024 + 4096;

#[allow(
    dead_code,
    reason = "reclaim bookkeeping fields written by Drop but never read back (backlog#1823)"
)]
struct FileCacheReclaimWriter {
    inner: File,
    reclaim_len: usize,
    reclaim_on_shutdown: bool,
    reclaimed: bool,
}

#[allow(
    dead_code,
    reason = "reclaim bookkeeping fields written by Drop but never read back (backlog#1823)"
)]
struct FileCacheReclaimReader {
    inner: File,
    reclaim_offset: u64,
    reclaim_len: usize,
    reclaim_on_drop: bool,
    reclaimed: bool,
    /// Current read position, advanced by every successful poll.
    pos: u64,
    /// End of the ranged read (`reclaim_offset + reclaim_len`).
    end: u64,
    /// Page-cache read-ahead has been requested up to here.
    advised_until: u64,
    /// Read-ahead window in bytes; `0` disables.
    read_ahead: u64,
}

/// Largest single read a ranged stream hands the blocking pool; one RDMA chunk.
const STREAM_READ_MAX_BUF_SIZE: usize = 4 * 1024 * 1024;

/// The next range to request page-cache read-ahead for, if less than half of
/// the window is still queued in front of `pos`.
#[cfg(any(target_os = "linux", test))]
fn next_read_ahead_range(pos: u64, advised_until: u64, end: u64, window: u64) -> Option<(u64, u64)> {
    if window == 0 || advised_until >= end {
        return None;
    }
    let queued = advised_until.saturating_sub(pos);
    if queued > window / 2 {
        return None;
    }
    let start = advised_until.max(pos);
    let stop = start.saturating_add(window).min(end);
    (stop > start).then_some((start, stop))
}

struct StallTimeoutReader<R> {
    inner: R,
    timeout: Duration,
    timer: Option<std::pin::Pin<Box<Sleep>>>,
}

impl<R> StallTimeoutReader<R> {
    fn new(inner: R, timeout: Duration) -> Self {
        Self {
            inner,
            timeout,
            timer: None,
        }
    }
}

impl<R: AsyncRead + Unpin> AsyncRead for StallTimeoutReader<R> {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        let filled_before = buf.filled().len();
        match std::pin::Pin::new(&mut self.inner).poll_read(cx, buf) {
            std::task::Poll::Ready(result) => {
                self.timer = None;
                std::task::Poll::Ready(result)
            }
            std::task::Poll::Pending => {
                if self.timeout.is_zero() {
                    return std::task::Poll::Pending;
                }

                if self.timer.is_none() {
                    self.timer = Some(Box::pin(tokio::time::sleep(self.timeout)));
                }

                if let Some(timer) = self.timer.as_mut()
                    && std::future::Future::poll(timer.as_mut(), cx).is_ready()
                {
                    self.timer = None;
                    return std::task::Poll::Ready(Err(std::io::Error::new(
                        ErrorKind::TimedOut,
                        "local disk read stall timeout",
                    )));
                }

                if buf.filled().len() > filled_before {
                    self.timer = None;
                }

                std::task::Poll::Pending
            }
        }
    }
}

#[allow(
    dead_code,
    reason = "reclaim metrics emitter reached only from the Linux-gated reclaim paths (backlog#1823)"
)]
fn record_file_cache_reclaim_success(kind: &'static str, reclaim_len: usize, started: std::time::Instant) {
    // Runs per read-stream page-cache reclaim window; skip the whole emission
    // (three metric-key constructions) when general metrics are disabled.
    if !rustfs_io_metrics::metrics_enabled() {
        return;
    }
    // `kind`, "ok" and "err" are all `&'static str`; the `metrics` macros take
    // static label values directly, so pass them as-is instead of allocating a
    // `String` per reclaim.
    counter!("rustfs_page_cache_reclaim_requests_total", "kind" => kind, "result" => "ok").increment(1);
    counter!("rustfs_page_cache_reclaim_bytes_total", "kind" => kind).increment(reclaim_len as u64);
    metrics::histogram!("rustfs_page_cache_reclaim_duration_seconds", "kind" => kind).record(started.elapsed().as_secs_f64());
}

fn record_file_cache_reclaim_error(kind: &'static str) {
    if !rustfs_io_metrics::metrics_enabled() {
        return;
    }
    counter!("rustfs_page_cache_reclaim_requests_total", "kind" => kind, "result" => "err").increment(1);
}

cached_read_env! {
    fn bitrot_size_mismatch_retry_count() -> usize =
        rustfs_utils::get_env_u64(ENV_BITROT_SIZE_MISMATCH_RETRY_COUNT, DEFAULT_BITROT_SIZE_MISMATCH_RETRY_COUNT) as usize;
}

cached_read_env! {
    fn bitrot_size_mismatch_retry_delay() -> Duration = Duration::from_millis(rustfs_utils::get_env_u64(
        ENV_BITROT_SIZE_MISMATCH_RETRY_DELAY_MS,
        DEFAULT_BITROT_SIZE_MISMATCH_RETRY_DELAY_MS,
    ));
}

fn is_bitrot_size_mismatch_error(err: &std::io::Error) -> bool {
    err.to_string().contains("bitrot shard file size mismatch")
}

fn is_bitrot_verification_error(err: &std::io::Error) -> bool {
    is_bitrot_size_mismatch_error(err) || err.to_string().contains("bitrot hash mismatch")
}

fn metacache_write_error(err: rustfs_filemeta::Error) -> DiskError {
    let err = DiskError::from(err);
    if err.contains_io_error_kind(ErrorKind::BrokenPipe) {
        DiskError::metacache_output_stream_closed()
    } else {
        err
    }
}

async fn write_metacache_obj<W>(out: &mut MetacacheWriter<W>, obj: &MetaCacheEntry) -> Result<()>
where
    W: AsyncWrite + Unpin,
{
    out.write_obj(obj).await.map_err(metacache_write_error)
}

async fn write_walk_directory_progress<W>(out: &mut MetacacheWriter<W>, directory: &str) -> Result<()>
where
    W: AsyncWrite + Unpin,
{
    // An empty entry name reserves this record for the opt-in stream reader.
    write_metacache_obj(
        out,
        &MetaCacheEntry {
            metadata: directory.as_bytes().to_vec(),
            ..Default::default()
        },
    )
    .await
}

fn duration_millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

/// Bound one drive read issued by a walk with the stall timeout.
///
/// A walk is not failed for taking a long time — a large directory tree is not a
/// fault. It is failed only when the drive stops answering, so the timeout wraps
/// each individual read rather than the walk as a whole. Time spent blocked
/// writing to a slow consumer is deliberately outside this budget.
///
/// Every filesystem call a walk makes must go through this, because the listing
/// path skips the wrapper-level total timeout: an unbounded read would leave the
/// walk with no liveness bound of its own.
async fn with_walk_stall_deadline<T, F>(stall: Option<Duration>, fut: F) -> Result<T>
where
    F: std::future::Future<Output = T>,
{
    match stall {
        Some(stall) if !stall.is_zero() => timeout(stall, fut).await.map_err(|_| DiskError::Timeout),
        _ => Ok(fut.await),
    }
}

/// [`with_walk_stall_deadline`] for reads that already yield a [`Result`].
async fn with_walk_stall_timeout<T, F>(stall: Option<Duration>, fut: F) -> Result<T>
where
    F: std::future::Future<Output = Result<T>>,
{
    with_walk_stall_deadline(stall, fut).await?
}

async fn await_walk_stall_progress<T>(
    stall: Option<Duration>,
    mut task: tokio::task::JoinHandle<Result<T>>,
    mut progress: tokio::sync::mpsc::UnboundedReceiver<()>,
) -> Result<T> {
    let Some(stall) = stall.filter(|stall| !stall.is_zero()) else {
        return task.await.map_err(DiskError::from)?;
    };

    let mut deadline = Box::pin(tokio::time::sleep(stall));
    loop {
        tokio::select! {
            result = &mut task => return result.map_err(DiskError::from)?,
            progress_update = progress.recv() => match progress_update {
                Some(()) => deadline.as_mut().reset(tokio::time::Instant::now() + stall),
                None => return task.await.map_err(DiskError::from)?,
            },
            _ = &mut deadline => return Err(DiskError::Timeout),
        }
    }
}

async fn read_dir_entries_with_walk_stall(
    path: &Path,
    count: i32,
    stall: Option<Duration>,
    progress: Option<&tokio::sync::watch::Sender<()>>,
) -> Result<Vec<String>> {
    if stall.is_none() {
        let path = path.to_path_buf();
        let io_permit = acquire_context_disk_io_permit().await.map_err(DiskError::Io)?;
        return spawn_blocking_with_disk_io_permit(io_permit, move || {
            let entries = std::fs::read_dir(&path).map_err(|err| DiskError::from(to_file_error(err)))?;
            let cap = if count > 0 {
                (count as usize).min(READ_DIR_BATCH_SIZE)
            } else {
                16
            };
            let mut names = Vec::with_capacity(cap);
            for entry in entries {
                if count > 0 && names.len() >= count as usize {
                    break;
                }
                let entry = entry.map_err(to_file_error)?;
                let name = entry.file_name().to_string_lossy().to_string();
                if name.is_empty() || name == "." || name == ".." {
                    continue;
                }
                let file_type = entry.file_type().map_err(to_file_error)?;
                if file_type.is_file() {
                    names.push(name);
                } else if file_type.is_dir() {
                    names.push(format!("{name}{SLASH_SEPARATOR}"));
                }
            }
            Ok(names)
        })
        .await
        .map_err(DiskError::from)?;
    }

    let mut entries = read_dir_with_walk_stall(path.to_path_buf(), stall).await?;
    let mut names = Vec::new();
    let mut remaining = count;

    loop {
        let result_limit = if remaining > 0 {
            (remaining as usize).min(READ_DIR_BATCH_SIZE)
        } else {
            READ_DIR_BATCH_SIZE
        };
        let (next_entries, next_names, reached_eof) = read_dir_entry_batch_with_walk_stall(entries, result_limit, stall).await?;
        entries = next_entries;
        remaining -= next_names.len() as i32;
        // Report completed I/O batches, never timer-based heartbeats. A watch
        // coalesces updates without accumulating messages for a slow consumer.
        if !next_names.is_empty()
            && let Some(progress) = progress
        {
            progress.send_replace(());
        }
        names.extend(next_names);
        if (count > 0 && remaining == 0) || reached_eof {
            break;
        }
    }

    Ok(names)
}

/// Kernel stamp of a directory, read off the async workers; an error where
/// the listing cache does not trust stamps.
async fn directory_stamp(path: &Path) -> Result<dir_listing_cache::Stamp> {
    let path = path.to_path_buf();
    let io_permit = acquire_context_disk_io_permit().await.map_err(DiskError::Io)?;
    spawn_blocking_with_disk_io_permit(io_permit, move || dir_listing_cache::Stamp::of_directory(&path).map_err(to_file_error))
        .await
        .map_err(DiskError::from)?
        .map_err(DiskError::from)
}

/// Sorted entries left in a cached directory listing for one scan frame.
///
/// Applies exactly the filters the uncached path applies to the raw entries
/// (`name/` for a subdirectory `name`): multipart data dirs to skip, the
/// filter prefix and the forward marker, then the forward remainder. Only the
/// entries the frame consumes are materialized, `CACHED_TAIL_CHUNK` at a time.
struct CachedDirTail {
    listing: Arc<dir_listing_cache::DirListing>,
    /// Keys below `forward` that still pass it: proper prefixes of the marker.
    head: Vec<usize>,
    head_pos: usize,
    next: usize,
    prefix: String,
    /// Every key that can match `prefix` starts with this.
    prefix_base: String,
    forward: Option<String>,
    forward_rest: Option<String>,
    skip: Option<HashSet<String>>,
}

const CACHED_TAIL_CHUNK: usize = 1024;

impl CachedDirTail {
    fn new(
        listing: Arc<dir_listing_cache::DirListing>,
        prefix: &str,
        forward: Option<&str>,
        forward_rest: Option<&str>,
        skip: Option<HashSet<String>>,
    ) -> Self {
        let prefix_base = prefix.split(SLASH_SEPARATOR).next().unwrap_or_default().to_owned();
        let mut head = Vec::new();
        let mut start = listing.lower_bound(&prefix_base);
        if let Some(forward) = forward {
            for (end, _) in forward.char_indices().skip(1) {
                let candidate = &forward[..end];
                if listing.contains(candidate) {
                    head.push(listing.lower_bound(candidate));
                }
            }
            start = start.max(listing.lower_bound(forward));
        }
        Self {
            listing,
            head,
            head_pos: 0,
            next: start,
            prefix: prefix.to_owned(),
            prefix_base,
            forward: forward.map(str::to_owned),
            forward_rest: forward_rest.map(str::to_owned),
            skip,
        }
    }

    /// Replaces `out` with the next accepted entries. False once exhausted.
    fn fill(&mut self, out: &mut Vec<String>) -> bool {
        out.clear();
        let keys = self.listing.keys();
        while out.len() < CACHED_TAIL_CHUNK {
            let idx = if let Some(&idx) = self.head.get(self.head_pos) {
                self.head_pos += 1;
                idx
            } else if let Some(key) = keys.get(self.next) {
                if !key.starts_with(self.prefix_base.as_str()) {
                    self.next = keys.len();
                    break;
                }
                self.next += 1;
                self.next - 1
            } else {
                break;
            };
            let key = &*keys[idx];
            if self.accepts(key) {
                out.push(key.to_owned());
            }
        }
        !out.is_empty()
    }

    fn accepts(&self, key: &str) -> bool {
        if self.skip.as_ref().is_some_and(|skip| skip.contains(key)) {
            return false;
        }
        if !self.prefix.is_empty() && !slashed_starts_with(key, &self.prefix) {
            return false;
        }
        if let Some(forward) = &self.forward
            && slashed_cmp(key, forward).is_lt()
        {
            return false;
        }
        if let Some(rest) = &self.forward_rest {
            let rest_extends_key =
                rest.len() > key.len() && rest.as_bytes()[key.len()] == b'/' && rest.as_bytes()[..key.len()] == *key.as_bytes();
            return !slashed_cmp(key, rest).is_lt() || rest_extends_key;
        }
        true
    }
}

/// Compares `{key}/` with `other` without building it.
fn slashed_cmp(key: &str, other: &str) -> std::cmp::Ordering {
    key.bytes().chain(std::iter::once(b'/')).cmp(other.bytes())
}

/// Whether `{key}/` starts with `prefix`.
fn slashed_starts_with(key: &str, prefix: &str) -> bool {
    match prefix.len().cmp(&(key.len() + 1)) {
        std::cmp::Ordering::Greater => false,
        std::cmp::Ordering::Equal => prefix.ends_with('/') && prefix.as_bytes()[..key.len()] == *key.as_bytes(),
        std::cmp::Ordering::Less => key.as_bytes().starts_with(prefix.as_bytes()),
    }
}

#[cfg(test)]
const WALK_DIR_BATCH_SIZE: usize = 32;
#[cfg(not(test))]
const WALK_DIR_BATCH_SIZE: usize = 256;

async fn read_identifier_tree_entries(path: &Path, leaf: &str, stall: Option<Duration>) -> Result<Vec<String>> {
    let mut entries = read_dir_with_walk_stall(path.to_path_buf(), stall).await?;
    let mut names = Vec::new();
    loop {
        let (next, batch, eof) = read_dir_entry_batch_with_walk_stall(entries, READ_DIR_BATCH_SIZE, stall).await?;
        entries = next;
        // Filter before retaining or sorting the inventory. A report flood
        // costs directory iteration, not one retained name/metadata read per report.
        names.extend(batch.into_iter().filter(|name| {
            name.strip_suffix(SLASH_SEPARATOR)
                .is_some_and(|component| component == leaf || super::is_identifier_tree_component(component))
        }));
        if eof {
            return Ok(names);
        }
    }
}

const READ_DIR_BATCH_SIZE: usize = 512;

async fn read_dir_with_walk_stall(path: PathBuf, stall: Option<Duration>) -> Result<std::fs::ReadDir> {
    let io_permit = acquire_context_disk_io_permit().await.map_err(DiskError::Io)?;
    let read_dir = spawn_blocking_with_disk_io_permit(io_permit, move || std::fs::read_dir(path).map_err(to_file_error));
    let read_dir = with_walk_stall_deadline(stall, read_dir).await?.map_err(DiskError::from)?;
    read_dir.map_err(|error| DiskError::from(to_file_error(error)))
}

async fn read_dir_entry_batch_with_walk_stall(
    mut entries: std::fs::ReadDir,
    result_limit: usize,
    stall: Option<Duration>,
) -> Result<(std::fs::ReadDir, Vec<String>, bool)> {
    let io_permit = acquire_context_disk_io_permit().await.map_err(DiskError::Io)?;
    let (progress_tx, progress_rx) = tokio::sync::mpsc::unbounded_channel();
    let batch = spawn_blocking_with_disk_io_permit(io_permit, move || {
        let mut names = Vec::with_capacity(result_limit);
        let mut reached_eof = false;
        for _ in 0..READ_DIR_BATCH_SIZE {
            if names.len() == result_limit {
                break;
            }
            let Some(entry) = entries.next() else {
                reached_eof = true;
                break;
            };
            let entry = entry.map_err(to_file_error)?;
            let _ = progress_tx.send(());
            let name = entry.file_name().to_string_lossy().to_string();
            if name.is_empty() || name == "." || name == ".." {
                continue;
            }
            let file_type = entry.file_type().map_err(to_file_error)?;
            let _ = progress_tx.send(());
            if file_type.is_file() {
                names.push(name);
            } else if file_type.is_dir() {
                names.push(format!("{name}{SLASH_SEPARATOR}"));
            }
        }
        Ok::<_, DiskError>((entries, names, reached_eof))
    });
    await_walk_stall_progress(stall, batch, progress_rx).await
}

impl FileCacheReclaimReader {
    fn new(mut inner: File, reclaim_offset: u64, reclaim_len: usize, reclaim_on_drop: bool, read_ahead: usize) -> Self {
        inner.set_max_buf_size(SHARD_FILE_MAX_BUF_SIZE);
        #[cfg(target_os = "macos")]
        if reclaim_on_drop {
            let _ = set_fd_nocache(&inner);
        }

        let mut reader = Self {
            inner,
            reclaim_offset,
            reclaim_len,
            reclaim_on_drop,
            reclaimed: false,
            pos: reclaim_offset,
            end: reclaim_offset.saturating_add(reclaim_len as u64),
            advised_until: reclaim_offset,
            read_ahead: read_ahead as u64,
        };
        reader.advise_read_ahead();
        reader
    }

    /// Queues page-cache read-ahead in front of the read position (Linux).
    ///
    /// `WILLNEED` allocates the pages and submits the reads before it
    /// returns (a few milliseconds per 16 MiB), so it runs on the blocking
    /// pool over a duplicate descriptor; the bookkeeping is optimistic.
    #[cfg(target_os = "linux")]
    fn advise_read_ahead(&mut self) {
        use core::num::NonZeroU64;
        use rustix::fs::{Advice, fadvise};
        use std::os::fd::AsFd;

        let Some((start, stop)) = next_read_ahead_range(self.pos, self.advised_until, self.end, self.read_ahead) else {
            return;
        };
        let Some(len) = NonZeroU64::new(stop - start) else {
            return;
        };
        let Ok(fd) = self.inner.as_fd().try_clone_to_owned() else {
            self.read_ahead = 0;
            return;
        };
        self.advised_until = stop;
        tokio::task::spawn_blocking(move || {
            // Best effort: a refused range only costs the read-ahead.
            let _ = fadvise(&fd, start, Some(len), Advice::WillNeed);
        });
    }

    #[cfg(not(target_os = "linux"))]
    fn advise_read_ahead(&mut self) {}

    #[cfg(target_os = "linux")]
    fn reclaim_file_cache(&mut self) -> std::io::Result<()> {
        if !self.reclaim_on_drop || self.reclaimed || self.reclaim_len == 0 {
            return Ok(());
        }
        reclaim_stream_file_cache(&self.inner, self.reclaim_offset, self.reclaim_len, "read")?;
        self.reclaimed = true;
        Ok(())
    }

    #[cfg(not(target_os = "linux"))]
    fn reclaim_file_cache(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[cfg(target_os = "macos")]
#[allow(unsafe_code)]
fn set_fd_nocache(file: &File) -> std::io::Result<()> {
    use std::os::fd::AsRawFd;

    // SAFETY: `fcntl` is called on a valid file descriptor owned by `file`.
    let ret = unsafe { libc::fcntl(file.as_raw_fd(), libc::F_NOCACHE, 1) };
    if ret == -1 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(())
}

#[cfg(target_os = "macos")]
#[allow(unsafe_code)]
fn set_std_fd_nocache(file: &std::fs::File) -> std::io::Result<()> {
    use std::os::fd::AsRawFd;

    // SAFETY: `fcntl` is called on a valid file descriptor owned by `file`.
    let ret = unsafe { libc::fcntl(file.as_raw_fd(), libc::F_NOCACHE, 1) };
    if ret == -1 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(())
}

impl Drop for FileCacheReclaimReader {
    fn drop(&mut self) {
        if let Err(err) = self.reclaim_file_cache() {
            record_file_cache_reclaim_error("read");
            debug!(error = ?err, reclaim_offset = self.reclaim_offset, reclaim_len = self.reclaim_len, "failed to reclaim file cache after read");
        }
    }
}

impl AsyncRead for FileCacheReclaimReader {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        let before = buf.filled().len();
        let polled = std::pin::Pin::new(&mut self.inner).poll_read(cx, buf);
        if let std::task::Poll::Ready(Ok(())) = &polled {
            self.pos = self.pos.saturating_add((buf.filled().len() - before) as u64);
            self.advise_read_ahead();
        }
        polled
    }
}

// Match Tokio File's maximum staging size and reuse allocations per stream.
const RESOURCE_FILE_MAX_BUFFER_SIZE: usize = 2 * 1024 * 1024;

struct ResourceReadInner {
    file: std::fs::File,
    buffer: super::io_admission::memory::BackgroundBuffer,
    position: usize,
    filled: usize,
    _resource_unit: ResourceIoUnit,
    #[cfg(target_os = "linux")]
    reclaim: Option<(u64, usize)>,
    #[cfg(test)]
    before_read: Option<Box<dyn FnOnce() + Send + Sync>>,
}

impl Drop for ResourceReadInner {
    fn drop(&mut self) {
        #[cfg(target_os = "linux")]
        if let Some((offset, length)) = self.reclaim
            && reclaim_stream_file_cache(&self.file, offset, length, "read").is_err()
        {
            record_file_cache_reclaim_error("read");
        }
    }
}

enum ResourceReadState {
    Idle(Option<ResourceReadInner>),
    Busy(tokio::task::JoinHandle<(ResourceReadInner, std::io::Result<usize>)>),
}

struct ResourceFileReader {
    state: ResourceReadState,
}

impl ResourceFileReader {
    fn new(file: std::fs::File, resources: ResourceIoUnit, reclaim: Option<(u64, usize)>) -> Self {
        #[cfg(target_os = "macos")]
        if reclaim.is_some() {
            let _ = set_std_fd_nocache(&file);
        }
        #[cfg(not(target_os = "linux"))]
        let _ = reclaim;
        Self {
            state: ResourceReadState::Idle(Some(ResourceReadInner {
                file,
                buffer: super::io_admission::memory::BackgroundBuffer::new(resources.memory_budget()),
                position: 0,
                filled: 0,
                _resource_unit: resources,
                #[cfg(target_os = "linux")]
                reclaim,
                #[cfg(test)]
                before_read: None,
            })),
        }
    }
}

impl AsyncRead for ResourceFileReader {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        if buf.remaining() == 0 {
            return std::task::Poll::Ready(Ok(()));
        }
        loop {
            match &mut self.state {
                ResourceReadState::Idle(slot) => {
                    let Some(inner) = slot.as_mut() else {
                        return std::task::Poll::Ready(Err(std::io::Error::new(
                            std::io::ErrorKind::BrokenPipe,
                            "background file reader is closed after a native task failure",
                        )));
                    };
                    if inner.position < inner.filled {
                        let len = buf.remaining().min(inner.filled - inner.position);
                        buf.put_slice(&inner.buffer.as_slice()[inner.position..inner.position + len]);
                        inner.position += len;
                        return std::task::Poll::Ready(Ok(()));
                    }
                    let Some(mut inner) = slot.take() else {
                        unreachable!("the closed-reader branch returned above");
                    };
                    let length = buf.remaining().min(RESOURCE_FILE_MAX_BUFFER_SIZE);
                    self.state = ResourceReadState::Busy(tokio::task::spawn_blocking(move || {
                        // Reserve before allocation and retain it with this job.
                        // Denied growth preserves the file position and buffer.
                        if let Err(error) = inner.buffer.ensure_len(length) {
                            return (inner, Err(error));
                        }
                        #[cfg(test)]
                        if let Some(hook) = inner.before_read.take() {
                            hook();
                        }
                        inner.position = 0;
                        inner.filled = 0;
                        let result = loop {
                            match std::io::Read::read(&mut inner.file, &mut inner.buffer.as_mut_slice()[..length]) {
                                Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
                                result => break result,
                            }
                        };
                        if let Ok(read) = result {
                            inner.filled = read;
                        }
                        (inner, result)
                    }));
                }
                ResourceReadState::Busy(task) => {
                    let result = std::task::ready!(std::pin::Pin::new(task).poll(cx));
                    self.state = ResourceReadState::Idle(None);
                    match result {
                        Ok((inner, result)) => {
                            self.state = ResourceReadState::Idle(Some(inner));
                            match result {
                                Ok(0) => return std::task::Poll::Ready(Ok(())),
                                Ok(_) => {}
                                Err(error) => return std::task::Poll::Ready(Err(error)),
                            }
                        }
                        Err(error) => return std::task::Poll::Ready(Err(std::io::Error::other(error))),
                    }
                }
            }
        }
    }
}

// Tokio File hides its blocking jobs. Background writes need the physical
// lease to travel with the file and staging buffer into those native jobs.
struct ResourceWriteInner {
    file: std::fs::File,
    buffer: super::io_admission::memory::BackgroundBuffer,
    _resource_unit: ResourceIoUnit,
    _listing_ticket: WriteTicket,
    #[cfg(test)]
    before_write: Option<Box<dyn FnOnce() + Send + Sync>>,
}

enum ResourceWriteState {
    Idle(Option<ResourceWriteInner>),
    Busy(tokio::task::JoinHandle<(ResourceWriteInner, std::io::Result<()>)>),
}

struct ResourceFileWriter {
    state: ResourceWriteState,
    #[cfg(target_os = "linux")]
    reclaim_len: usize,
    #[cfg(target_os = "linux")]
    reclaim_on_shutdown: bool,
}

impl ResourceFileWriter {
    fn new(
        file: std::fs::File,
        resource_unit: ResourceIoUnit,
        reclaim_len: usize,
        reclaim_on_shutdown: bool,
        listing_ticket: WriteTicket,
    ) -> Self {
        #[cfg(target_os = "macos")]
        if reclaim_on_shutdown {
            let _ = set_std_fd_nocache(&file);
        }
        #[cfg(not(target_os = "linux"))]
        let _ = (reclaim_len, reclaim_on_shutdown);
        Self {
            state: ResourceWriteState::Idle(Some(ResourceWriteInner {
                file,
                buffer: super::io_admission::memory::BackgroundBuffer::new(resource_unit.memory_budget()),
                _resource_unit: resource_unit,
                _listing_ticket: listing_ticket,
                #[cfg(test)]
                before_write: None,
            })),
            #[cfg(target_os = "linux")]
            reclaim_len,
            #[cfg(target_os = "linux")]
            reclaim_on_shutdown,
        }
    }

    fn poll_complete(&mut self, cx: &mut std::task::Context<'_>) -> std::task::Poll<std::io::Result<()>> {
        match &mut self.state {
            ResourceWriteState::Idle(Some(_)) => std::task::Poll::Ready(Ok(())),
            ResourceWriteState::Idle(None) => std::task::Poll::Ready(Err(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "background file writer is closed after a native failure",
            ))),
            ResourceWriteState::Busy(task) => {
                let result = std::task::ready!(std::pin::Pin::new(task).poll(cx));
                self.state = ResourceWriteState::Idle(None);
                match result {
                    Ok((inner, Ok(()))) => {
                        self.state = ResourceWriteState::Idle(Some(inner));
                        std::task::Poll::Ready(Ok(()))
                    }
                    Ok((_, Err(error))) => std::task::Poll::Ready(Err(error)),
                    Err(error) => std::task::Poll::Ready(Err(std::io::Error::other(error))),
                }
            }
        }
    }

    fn poll_write_slices(
        &mut self,
        cx: &mut std::task::Context<'_>,
        bufs: &[std::io::IoSlice<'_>],
    ) -> std::task::Poll<std::io::Result<usize>> {
        std::task::ready!(self.poll_complete(cx))?;
        let ResourceWriteState::Idle(inner) = &mut self.state else {
            unreachable!("poll_complete leaves a completed writer idle");
        };
        let Some(state) = inner.as_mut() else {
            unreachable!("poll_complete rejects closed writers");
        };
        let mut length = 0;
        for buf in bufs {
            length += buf.len().min(RESOURCE_FILE_MAX_BUFFER_SIZE - length);
            if length == RESOURCE_FILE_MAX_BUFFER_SIZE {
                break;
            }
        }
        // Failure happens before accepting bytes or moving the stream state.
        state.buffer.ensure_len(length)?;
        let Some(mut inner) = inner.take() else {
            unreachable!("the writer was checked above");
        };
        let mut len = 0;
        for buf in bufs {
            let count = buf.len().min(length - len);
            inner.buffer.as_mut_slice()[len..len + count].copy_from_slice(&buf[..count]);
            len += count;
            if len == length {
                break;
            }
        }
        if len == 0 {
            self.state = ResourceWriteState::Idle(Some(inner));
        } else {
            self.state = ResourceWriteState::Busy(tokio::task::spawn_blocking(move || {
                #[cfg(test)]
                if let Some(hook) = inner.before_write.take() {
                    hook();
                }
                let result = std::io::Write::write_all(&mut inner.file, &inner.buffer.as_slice()[..len]);
                (inner, result)
            }));
        }
        std::task::Poll::Ready(Ok(len))
    }
}

impl AsyncWrite for ResourceFileWriter {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        self.poll_write_slices(cx, &[std::io::IoSlice::new(buf)])
    }

    fn poll_write_vectored(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        bufs: &[std::io::IoSlice<'_>],
    ) -> std::task::Poll<std::io::Result<usize>> {
        self.poll_write_slices(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        true
    }

    fn poll_flush(mut self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<std::io::Result<()>> {
        self.poll_complete(cx)
    }

    fn poll_shutdown(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::task::ready!(self.poll_complete(cx))?;
        #[cfg(target_os = "linux")]
        if self.reclaim_on_shutdown {
            if let ResourceWriteState::Idle(Some(inner)) = &self.state
                && reclaim_stream_file_cache(&inner.file, 0, self.reclaim_len, "write").is_err()
            {
                record_file_cache_reclaim_error("write");
            }
            self.reclaim_on_shutdown = false;
        }
        std::task::Poll::Ready(Ok(()))
    }
}

#[cfg(target_os = "linux")]
fn reclaim_stream_file_cache(
    file: &impl std::os::fd::AsFd,
    offset: u64,
    reclaim_len: usize,
    operation: &'static str,
) -> std::io::Result<()> {
    use core::num::NonZeroU64;
    use rustix::fs::{Advice, fadvise};

    let Some(length) = NonZeroU64::new(reclaim_len as u64) else {
        return Ok(());
    };
    let started = std::time::Instant::now();
    fadvise(file, offset, Some(length), Advice::DontNeed).map_err(std::io::Error::from)?;
    record_file_cache_reclaim_success(operation, reclaim_len, started);
    Ok(())
}

#[cfg(target_os = "linux")]
fn reclaim_std_file_cache(file: &std::fs::File, reclaim_len: usize, reclaim_on_shutdown: bool) {
    use core::num::NonZeroU64;
    use rustix::fs::{Advice, fadvise};

    if !reclaim_on_shutdown || reclaim_len == 0 {
        return;
    }
    let started = std::time::Instant::now();
    if let Some(len) = u64::try_from(reclaim_len).ok().and_then(NonZeroU64::new) {
        if let Err(err) = fadvise(file, 0, Some(len), Advice::DontNeed) {
            record_file_cache_reclaim_error("write");
            debug!(error = ?err, reclaim_len, "failed to reclaim file cache after write");
        } else {
            record_file_cache_reclaim_success("write", reclaim_len, started);
        }
    }
}

#[cfg(not(target_os = "linux"))]
fn reclaim_std_file_cache(_file: &std::fs::File, _reclaim_len: usize, _reclaim_on_shutdown: bool) {}

const PRESYNCED_TMP_DATA_DIRS_PER_SHARD: usize = 64;
const PRESYNCED_TMP_FILES_PER_SHARD: usize = 128;

static PRESYNCED_TMP_DATA_DIRS: std::sync::LazyLock<os::ShardedPathCache<()>> =
    std::sync::LazyLock::new(|| os::ShardedPathCache::new(PRESYNCED_TMP_DATA_DIRS_PER_SHARD));

static PRESYNCED_TMP_FILES: std::sync::LazyLock<os::ShardedPathCache<()>> =
    std::sync::LazyLock::new(|| os::ShardedPathCache::new(PRESYNCED_TMP_FILES_PER_SHARD));

fn mark_presynced_tmp_data_dir(dir: impl AsRef<Path>) {
    PRESYNCED_TMP_DATA_DIRS.insert(dir.as_ref(), ());
}

fn unmark_presynced_tmp_data_dir(dir: &Path) -> bool {
    PRESYNCED_TMP_DATA_DIRS.remove(dir).is_some()
}

#[cfg(target_os = "linux")]
pub(in crate::disk) fn is_presynced_tmp_data_dir(dir: &Path) -> bool {
    PRESYNCED_TMP_DATA_DIRS.with_get(dir, |()| ()).is_some()
}

#[cfg(target_os = "linux")]
pub(in crate::disk) fn take_presynced_tmp_data_dir(dir: &Path) -> bool {
    PRESYNCED_TMP_DATA_DIRS.remove(dir).is_some()
}

fn mark_presynced_tmp_file(file: impl AsRef<Path>) {
    PRESYNCED_TMP_FILES.insert(file.as_ref(), ());
}

fn mark_presynced_after_lazy_write(file_path: &Path, volume_dir: &Path, mark_dir_presynced: bool) {
    if mark_dir_presynced && let Some(parent) = file_path.parent() {
        mark_presynced_tmp_data_dir(parent);
        if file_path.file_name() == Some(std::ffi::OsStr::new("part.1"))
            && let Some(grandparent) = parent.parent()
            && !volume_dir.as_os_str().is_empty()
            && grandparent != volume_dir
            && grandparent.parent() == Some(volume_dir)
        {
            return;
        }
    }
    mark_presynced_tmp_file(file_path);
}

fn unmark_presynced_tmp_file(file: &Path) {
    let _ = PRESYNCED_TMP_FILES.remove(file);
}

fn take_presynced_tmp_file(file: &Path) -> bool {
    PRESYNCED_TMP_FILES.remove(file).is_some()
}

/// A RustFS namespace mutation that a file writer holds for its whole life:
/// opening may create the file and its parent directories, and every write
/// changes the file. Each blocking task that touches the file moves a clone
/// along with it, so the mutation ends only after the last system call on
/// the file returns, even if the writer is dropped first.
type WriteTicket = Arc<dir_listing_cache::DirMutationTicket>;

fn write_ticket(file_path: &Path) -> WriteTicket {
    Arc::new(dir_listing_cache::DirMutationTicket::begin([file_path]))
}

/// Creates the file and possibly its parent directories, under the
/// writer's [`WriteTicket`].
fn open_lazy_local_file_std(
    file_path: &Path,
    volume_dir: &Path,
    _reclaim_on_shutdown: bool,
    parent_exists: bool,
) -> std::io::Result<std::fs::File> {
    let mut open_opts = std::fs::OpenOptions::new();
    open_opts.write(true).create(true).truncate(true);
    let file = match parent_exists.then(|| open_opts.open(file_path)) {
        Some(Ok(file)) => file,
        Some(Err(err)) if err.kind() != std::io::ErrorKind::NotFound => return Err(to_file_error(err)),
        _ => {
            if let Some(parent) = file_path.parent()
                && (volume_dir.as_os_str().is_empty() || !volume_dir.starts_with(parent))
            {
                if let Some(grandparent) = parent.parent()
                    && !volume_dir.as_os_str().is_empty()
                    && grandparent != volume_dir
                    && grandparent.parent() == Some(volume_dir)
                {
                    let _ = std::fs::create_dir(grandparent);
                }
                if let Err(err) = super::fs::create_dir_all_std(parent)
                    && err.kind() != std::io::ErrorKind::AlreadyExists
                {
                    return Err(to_file_error(err));
                }
            }
            open_opts.open(file_path).map_err(to_file_error)?
        }
    };
    #[cfg(target_os = "macos")]
    if _reclaim_on_shutdown {
        let _ = set_std_fd_nocache(&file);
    }
    Ok(file)
}

fn write_all_prefix_and_body_std(file: &mut std::fs::File, prefix: &[u8], body: &[u8]) -> std::io::Result<()> {
    if prefix.is_empty() {
        return std::io::Write::write_all(file, body);
    }
    let mut prefix_off = 0;
    let mut body_off = 0;
    while prefix_off < prefix.len() {
        let slices = [
            std::io::IoSlice::new(&prefix[prefix_off..]),
            std::io::IoSlice::new(&body[body_off..]),
        ];
        let n = match std::io::Write::write_vectored(file, &slices) {
            Ok(n) => n,
            Err(ref err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(err) => return Err(err),
        };
        if n == 0 {
            return Err(std::io::Error::new(std::io::ErrorKind::WriteZero, "failed to write whole buffer"));
        }
        let prefix_rem = prefix.len() - prefix_off;
        if n < prefix_rem {
            prefix_off += n;
        } else {
            prefix_off = prefix.len();
            body_off += n - prefix_rem;
        }
    }
    if body_off < body.len() {
        std::io::Write::write_all(file, &body[body_off..])?;
    }
    Ok(())
}

pub(crate) struct LazyLocalFileWriter {
    file_path: PathBuf,
    volume_dir: PathBuf,
    reclaim_len: usize,
    reclaim_on_shutdown: bool,
    sync_on_close: bool,
    mark_dir_presynced: bool,
    parent_exists: bool,
    bytes_written: usize,
    last_integrity_digest: Option<[u8; 32]>,
    pending_integrity_idx: Option<(String, Bytes)>,
    state: LazyLocalFileWriterState,
    listing_ticket: WriteTicket,
}

type LazyWriteResult = std::io::Result<(Option<std::fs::File>, usize, Option<[u8; 32]>)>;

enum LazyLocalFileWriterState {
    Unopened,
    Writing(tokio::task::JoinHandle<LazyWriteResult>),
    Open(std::fs::File),
    Closing(tokio::task::JoinHandle<std::io::Result<()>>),
    Closed,
}

impl LazyLocalFileWriter {
    #[expect(clippy::too_many_arguments)]
    fn new(
        file_path: PathBuf,
        volume_dir: PathBuf,
        reclaim_len: usize,
        reclaim_on_shutdown: bool,
        sync_on_close: bool,
        mark_dir_presynced: bool,
        parent_exists: bool,
        listing_ticket: WriteTicket,
    ) -> Self {
        Self {
            file_path,
            volume_dir,
            reclaim_len,
            reclaim_on_shutdown,
            sync_on_close,
            mark_dir_presynced,
            parent_exists,
            bytes_written: 0,
            last_integrity_digest: None,
            pending_integrity_idx: None,
            state: LazyLocalFileWriterState::Unopened,
            listing_ticket,
        }
    }

    /// A plain writer on a file already open, e.g. for appending.
    fn opened(file: std::fs::File, file_path: PathBuf, volume_dir: PathBuf, listing_ticket: WriteTicket) -> Self {
        Self {
            state: LazyLocalFileWriterState::Open(file),
            ..Self::new(file_path, volume_dir, 0, false, false, false, true, listing_ticket)
        }
    }

    fn start_write_payload(
        &mut self,
        payload: Bytes,
        hash_algo: Option<rustfs_utils::HashAlgorithm>,
        integrity_spec: Option<(rustfs_filemeta::shard_integrity::PartIntegrity, u32, usize)>,
    ) {
        let hash_len = hash_algo.as_ref().map_or(0, rustfs_utils::HashAlgorithm::size);
        let wire_len = hash_len.saturating_add(payload.len());
        let close_after =
            integrity_spec.is_none() && self.reclaim_len > 0 && self.bytes_written.saturating_add(wire_len) >= self.reclaim_len;
        let reclaim_len = self.bytes_written.saturating_add(wire_len).max(self.reclaim_len);
        let reclaim_on_shutdown = self.reclaim_on_shutdown;
        let sync_on_close = self.sync_on_close;
        let mark_dir_presynced = self.mark_dir_presynced;
        let parent_exists = self.parent_exists;
        let volume_dir_for_presync = (close_after && sync_on_close).then(|| self.volume_dir.clone());
        self.last_integrity_digest = None;
        let listing_ticket = Arc::clone(&self.listing_ticket);
        let write_and_finish = move |mut file: std::fs::File, file_path: PathBuf| {
            let _listing_ticket = listing_ticket;
            let digest = match integrity_spec {
                Some((part, stripe, coding_index)) => {
                    Some(part.shard_digest(stripe, coding_index, &payload).map_err(|_| {
                        std::io::Error::new(std::io::ErrorKind::InvalidData, "shard integrity verification failed")
                    })?)
                }
                None => None,
            };
            if hash_len > 0
                && let Some(algo) = hash_algo
            {
                let hash = algo.hash_encode(&payload);
                if hash.as_ref().is_empty() {
                    return Err(std::io::Error::new(std::io::ErrorKind::InvalidInput, "hash is empty"));
                }
                write_all_prefix_and_body_std(&mut file, hash.as_ref(), &payload).map_err(to_file_error)?;
            } else {
                std::io::Write::write_all(&mut file, &payload).map_err(to_file_error)?;
            }
            if close_after {
                if sync_on_close {
                    file.sync_data().map_err(to_file_error)?;
                }
                reclaim_std_file_cache(&file, reclaim_len, reclaim_on_shutdown);
                drop(file);
                if let Some(ref volume_dir) = volume_dir_for_presync {
                    mark_presynced_after_lazy_write(&file_path, volume_dir, mark_dir_presynced);
                }
                Ok((None, wire_len, digest))
            } else {
                Ok((Some(file), wire_len, digest))
            }
        };
        match std::mem::replace(&mut self.state, LazyLocalFileWriterState::Closed) {
            LazyLocalFileWriterState::Unopened => {
                let file_path = self.file_path.clone();
                let volume_dir = self.volume_dir.clone();
                self.state = LazyLocalFileWriterState::Writing(tokio::task::spawn_blocking(move || {
                    let file = open_lazy_local_file_std(&file_path, &volume_dir, reclaim_on_shutdown, parent_exists)?;
                    write_and_finish(file, file_path)
                }));
            }
            LazyLocalFileWriterState::Open(file) => {
                let file_path = self.file_path.clone();
                self.state =
                    LazyLocalFileWriterState::Writing(tokio::task::spawn_blocking(move || write_and_finish(file, file_path)));
            }
            other => self.state = other,
        }
    }

    pub(crate) async fn write_all_bytes(&mut self, payload: Bytes) -> std::io::Result<()> {
        if matches!(self.state, LazyLocalFileWriterState::Writing(_)) {
            std::future::poll_fn(|cx| self.poll_in_flight_write(cx)).await?;
        }
        if payload.is_empty() {
            return Ok(());
        }
        if matches!(self.state, LazyLocalFileWriterState::Closed | LazyLocalFileWriterState::Closing(_)) {
            return Err(std::io::Error::new(std::io::ErrorKind::BrokenPipe, "local file writer is already closed"));
        }
        self.start_write_payload(payload, None, None);
        std::future::poll_fn(|cx| self.poll_in_flight_write(cx)).await.map(|_| ())
    }

    pub(crate) async fn write_bitrot_shard(
        &mut self,
        shard: Bytes,
        hash_algo: rustfs_utils::HashAlgorithm,
        integrity_spec: Option<(rustfs_filemeta::shard_integrity::PartIntegrity, u32, usize)>,
    ) -> std::io::Result<(usize, Option<[u8; 32]>)> {
        if matches!(self.state, LazyLocalFileWriterState::Writing(_)) {
            std::future::poll_fn(|cx| self.poll_in_flight_write(cx)).await?;
        }
        let shard_len = shard.len();
        if shard_len == 0 {
            return Ok((0, None));
        }
        if matches!(self.state, LazyLocalFileWriterState::Closed | LazyLocalFileWriterState::Closing(_)) {
            return Err(std::io::Error::new(std::io::ErrorKind::BrokenPipe, "local file writer is already closed"));
        }
        self.start_write_payload(shard, Some(hash_algo), integrity_spec);
        std::future::poll_fn(|cx| self.poll_in_flight_write(cx)).await?;
        Ok((shard_len, self.last_integrity_digest.take()))
    }

    pub(crate) fn set_pending_integrity_index(&mut self, idx_file_name: &str, idx_payload: Bytes) -> bool {
        if !matches!(self.state, LazyLocalFileWriterState::Open(_) | LazyLocalFileWriterState::Writing(_)) {
            return false;
        }
        let Some(parent) = self.file_path.parent() else {
            return false;
        };
        let idx_path = parent.join(idx_file_name);
        if check_path_length(idx_path.to_string_lossy().as_ref()).is_err() {
            return false;
        }
        self.pending_integrity_idx = Some((idx_file_name.to_owned(), idx_payload));
        true
    }

    fn poll_in_flight_write(&mut self, cx: &mut std::task::Context<'_>) -> std::task::Poll<std::io::Result<usize>> {
        let LazyLocalFileWriterState::Writing(fut) = &mut self.state else {
            return std::task::Poll::Ready(Ok(0));
        };
        match std::pin::Pin::new(fut).poll(cx) {
            std::task::Poll::Pending => std::task::Poll::Pending,
            std::task::Poll::Ready(Err(join_err)) => {
                self.state = LazyLocalFileWriterState::Closed;
                std::task::Poll::Ready(Err(std::io::Error::other(join_err)))
            }
            std::task::Poll::Ready(Ok(Err(err))) => {
                self.state = LazyLocalFileWriterState::Closed;
                std::task::Poll::Ready(Err(err))
            }
            std::task::Poll::Ready(Ok(Ok((maybe_file, written, digest)))) => {
                self.bytes_written = self.bytes_written.saturating_add(written);
                self.last_integrity_digest = digest;
                self.state = maybe_file.map_or(LazyLocalFileWriterState::Closed, LazyLocalFileWriterState::Open);
                std::task::Poll::Ready(Ok(written))
            }
        }
    }
}

impl AsyncWrite for LazyLocalFileWriter {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        if matches!(self.state, LazyLocalFileWriterState::Writing(_)) {
            return self.poll_in_flight_write(cx);
        }
        if buf.is_empty() {
            return std::task::Poll::Ready(Ok(0));
        }
        if matches!(self.state, LazyLocalFileWriterState::Closed | LazyLocalFileWriterState::Closing(_)) {
            return std::task::Poll::Ready(Err(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "local file writer is already closed",
            )));
        }
        self.start_write_payload(Bytes::copy_from_slice(buf), None, None);
        self.poll_in_flight_write(cx)
    }

    fn poll_write_vectored(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        bufs: &[std::io::IoSlice<'_>],
    ) -> std::task::Poll<std::io::Result<usize>> {
        if matches!(self.state, LazyLocalFileWriterState::Writing(_)) {
            return self.poll_in_flight_write(cx);
        }
        let total_len: usize = bufs.iter().map(|b| b.len()).sum();
        if total_len == 0 {
            return std::task::Poll::Ready(Ok(0));
        }
        if matches!(self.state, LazyLocalFileWriterState::Closed | LazyLocalFileWriterState::Closing(_)) {
            return std::task::Poll::Ready(Err(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "local file writer is already closed",
            )));
        }
        let mut payload = Vec::with_capacity(total_len);
        for slice in bufs {
            payload.extend_from_slice(slice);
        }
        self.start_write_payload(Bytes::from(payload), None, None);
        self.poll_in_flight_write(cx)
    }

    fn is_write_vectored(&self) -> bool {
        true
    }

    fn poll_flush(mut self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<std::io::Result<()>> {
        if matches!(self.state, LazyLocalFileWriterState::Writing(_)) {
            std::task::ready!(self.poll_in_flight_write(cx))?;
        }
        std::task::Poll::Ready(Ok(()))
    }

    fn poll_shutdown(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        if matches!(self.state, LazyLocalFileWriterState::Writing(_)) {
            std::task::ready!(self.poll_in_flight_write(cx))?;
        }
        if !matches!(self.state, LazyLocalFileWriterState::Closing(_)) {
            match std::mem::replace(&mut self.state, LazyLocalFileWriterState::Closed) {
                LazyLocalFileWriterState::Closed => return std::task::Poll::Ready(Ok(())),
                LazyLocalFileWriterState::Unopened => {
                    let file_path = self.file_path.clone();
                    let volume_dir = self.volume_dir.clone();
                    let reclaim_on_shutdown = self.reclaim_on_shutdown;
                    let parent_exists = self.parent_exists;
                    let listing_ticket = Arc::clone(&self.listing_ticket);
                    self.state = LazyLocalFileWriterState::Closing(tokio::task::spawn_blocking(move || {
                        let _listing_ticket = listing_ticket;
                        open_lazy_local_file_std(&file_path, &volume_dir, reclaim_on_shutdown, parent_exists).map(drop)
                    }));
                }
                LazyLocalFileWriterState::Open(file) => {
                    let file_path = self.file_path.clone();
                    let volume_dir = self.volume_dir.clone();
                    let pending_idx = self.pending_integrity_idx.take();
                    let reclaim_len = self.bytes_written.max(self.reclaim_len);
                    let reclaim_on_shutdown = self.reclaim_on_shutdown;
                    let sync_on_close = self.sync_on_close;
                    let mark_dir_presynced = self.mark_dir_presynced;
                    let listing_ticket = Arc::clone(&self.listing_ticket);
                    self.state = LazyLocalFileWriterState::Closing(tokio::task::spawn_blocking(move || {
                        let _listing_ticket = listing_ticket;
                        let idx_written = if let Some((idx_file_name, idx_payload)) = pending_idx {
                            let parent = file_path.parent().ok_or_else(|| {
                                std::io::Error::new(std::io::ErrorKind::InvalidInput, "missing parent directory")
                            })?;
                            let idx_path = parent.join(idx_file_name);
                            if file_path.starts_with(&volume_dir) {
                                unmark_presynced_tmp_file(&idx_path);
                                let _ = unmark_presynced_tmp_data_dir(parent);
                            }
                            os::record_native_publication(&idx_path);
                            let mut open_opts = std::fs::OpenOptions::new();
                            open_opts.write(true).create(true).truncate(true);
                            let mut idx_file = open_opts.open(&idx_path).map_err(to_file_error)?;
                            std::io::Write::write_all(&mut idx_file, &idx_payload).map_err(to_file_error)?;
                            Some((idx_file, idx_path))
                        } else {
                            None
                        };
                        if sync_on_close {
                            file.sync_data().map_err(to_file_error)?;
                            if let Some((ref idx_file, _)) = idx_written {
                                idx_file.sync_data().map_err(to_file_error)?;
                            }
                        }
                        reclaim_std_file_cache(&file, reclaim_len, reclaim_on_shutdown);
                        drop(file);
                        if let Some((idx_file, idx_path)) = idx_written {
                            drop(idx_file);
                            if sync_on_close {
                                mark_presynced_tmp_file(idx_path);
                            }
                        }
                        if sync_on_close {
                            mark_presynced_after_lazy_write(&file_path, &volume_dir, mark_dir_presynced);
                        }
                        Ok(())
                    }));
                }
                other => {
                    self.state = other;
                }
            }
        }
        let LazyLocalFileWriterState::Closing(fut) = &mut self.state else {
            return std::task::Poll::Ready(Ok(()));
        };
        let res = std::task::ready!(std::pin::Pin::new(fut).poll(cx));
        self.state = LazyLocalFileWriterState::Closed;
        std::task::Poll::Ready(res.unwrap_or_else(|join_err| Err(std::io::Error::other(join_err))))
    }
}

#[cfg(test)]
impl FileCacheReclaimWriter {
    fn new(mut inner: File, reclaim_len: usize, reclaim_on_shutdown: bool) -> Self {
        inner.set_max_buf_size(SHARD_FILE_MAX_BUF_SIZE);
        #[cfg(target_os = "macos")]
        if reclaim_on_shutdown {
            let _ = set_fd_nocache(&inner);
        }

        Self {
            inner,
            reclaim_len,
            reclaim_on_shutdown,
            reclaimed: false,
        }
    }

    #[cfg(target_os = "linux")]
    fn reclaim_file_cache(&mut self) -> std::io::Result<()> {
        if !self.reclaim_on_shutdown || self.reclaimed || self.reclaim_len == 0 {
            return Ok(());
        }
        reclaim_stream_file_cache(&self.inner, 0, self.reclaim_len, "write")?;
        self.reclaimed = true;
        Ok(())
    }

    #[cfg(not(target_os = "linux"))]
    fn reclaim_file_cache(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
impl AsyncWrite for FileCacheReclaimWriter {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        std::pin::Pin::new(&mut self.inner).poll_write(cx, buf)
    }

    fn poll_flush(mut self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        match std::pin::Pin::new(&mut self.inner).poll_shutdown(cx) {
            std::task::Poll::Ready(Ok(())) => {
                if let Err(err) = self.reclaim_file_cache() {
                    record_file_cache_reclaim_error("write");
                    debug!(error = ?err, reclaim_len = self.reclaim_len, "failed to reclaim file cache after write");
                }
                std::task::Poll::Ready(Ok(()))
            }
            other => other,
        }
    }

    fn poll_write_vectored(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        bufs: &[std::io::IoSlice<'_>],
    ) -> std::task::Poll<std::io::Result<usize>> {
        std::pin::Pin::new(&mut self.inner).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }
}

cached_read_env! {
    fn file_cache_reclaim_write_enabled() -> bool = rustfs_utils::get_env_bool(
        rustfs_config::ENV_OBJECT_FILE_CACHE_RECLAIM_WRITE_ENABLE,
        rustfs_config::DEFAULT_OBJECT_FILE_CACHE_RECLAIM_WRITE_ENABLE,
    );
}

fn should_reclaim_file_cache_after_write(file_size: i64) -> bool {
    if file_size <= 0 {
        return false;
    }

    if !file_cache_reclaim_write_enabled() {
        return false;
    }

    // Same threshold as the read-side reclaim (backlog#1182): reuse its snapshot.
    file_size as usize >= file_cache_reclaim_threshold()
}

cached_read_env! {
    fn file_cache_reclaim_read_enabled() -> bool = rustfs_utils::get_env_bool(
        rustfs_config::ENV_OBJECT_FILE_CACHE_RECLAIM_READ_ENABLE,
        rustfs_config::DEFAULT_OBJECT_FILE_CACHE_RECLAIM_READ_ENABLE,
    );
}

cached_read_env! {
    fn file_cache_reclaim_threshold() -> usize = rustfs_utils::get_env_usize(
        rustfs_config::ENV_OBJECT_FILE_CACHE_RECLAIM_THRESHOLD,
        rustfs_config::DEFAULT_OBJECT_FILE_CACHE_RECLAIM_THRESHOLD,
    );
}

cached_read_env! {
    fn stream_read_ahead_bytes() -> usize = rustfs_utils::get_env_usize(
        rustfs_config::ENV_OBJECT_STREAM_READ_AHEAD_BYTES,
        rustfs_config::DEFAULT_OBJECT_STREAM_READ_AHEAD_BYTES,
    );
}

fn should_reclaim_file_cache_after_read(length: usize) -> bool {
    if length == 0 {
        return false;
    }

    if !file_cache_reclaim_read_enabled() {
        return false;
    }

    length >= file_cache_reclaim_threshold()
}

/// Write-open semantics for [`LocalIoBackend::open_write`].
///
/// `Truncate` mirrors `DiskAPI::create_file` (O_CREATE|O_WRONLY|O_TRUNC, no
/// volume access check, cache-reclaim writer); `Append` mirrors
/// `DiskAPI::append_file` (O_CREATE|O_APPEND|O_WRONLY, volume access check).
/// The access-check asymmetry is preserved historical behavior.
#[derive(Clone, Copy, Debug)]
pub(crate) enum WriteMode {
    Truncate {
        size_hint: i64,
    },
    TruncateReclaim {
        size_hint: i64,
    },
    TruncateSync {
        size_hint: i64,
        sync_parent_dir: bool,
        reclaim_cache_on_close: bool,
    },
    Append,
}

/// Local-disk file I/O backend behind [`LocalDisk`].
///
/// Models the real per-file operations of the `DiskAPI` hot path so an
/// alternative backend (e.g. a runtime-probed io_uring implementation) can be
/// swapped in without touching callers. The default [`StdBackend`] preserves
/// the pre-trait behavior byte-for-byte. Commit-point durability
/// (fdatasync -> rename -> fsync-dir in `rename_data`) is deliberately NOT
/// part of this trait.
#[async_trait::async_trait]
pub(crate) trait LocalIoBackend: Send + Sync + Debug + 'static {
    /// Positioned whole-range read returning owned bytes
    /// (mirrors `read_file_mmap_copy_with_metrics`).
    async fn pread_bytes(
        &self,
        volume: &str,
        path: &str,
        offset: usize,
        length: usize,
        metrics: Option<MmapCopyStageMetrics>,
    ) -> Result<Bytes>;

    /// Positioned whole-range read bound to `in_flight_permit` so pooled slab
    /// capacity is normalized at allocation time before attaching backend guards.
    async fn pread_bytes_budgeted(
        &self,
        volume: &str,
        path: &str,
        offset: usize,
        length: usize,
        in_flight_permit: crate::set_disk::read_budget::ReadMemoryPermit,
        metrics: Option<MmapCopyStageMetrics>,
    ) -> Result<Bytes> {
        let bytes = self.pread_bytes(volume, path, offset, length, metrics).await?;
        Ok(in_flight_permit.wrap_bytes(bytes))
    }

    /// Open a bounded streaming reader over `offset..offset+length`
    /// (mirrors `read_file_stream`).
    async fn open_read_stream(&self, volume: &str, path: &str, offset: usize, length: usize) -> Result<FileReader>;

    /// Open a whole-file streaming reader (mirrors `read_file`).
    async fn open_full_read(&self, volume: &str, path: &str) -> Result<FileReader>;

    /// Open a writer (mirrors `create_file`/`append_file` per [`WriteMode`]).
    async fn open_write(&self, volume: &str, path: &str, mode: WriteMode) -> Result<FileWriter>;

    /// Drop any descriptor this backend caches for exactly `volume`'s `path`
    /// (backlog#1145). Preferred wherever the caller knows the affected paths.
    ///
    /// MUST be called by every path that replaces a file a reader may have opened
    /// — `rename_data` (heal reuses a version's `data_dir` and lands a rebuilt
    /// shard on the same part path) and `rename_file`.
    async fn invalidate_cached_fd(&self, _volume: &str, _path: &str) {}

    /// Drop every descriptor for `volume`'s `path` and anything beneath it.
    /// For callers that cannot enumerate the affected paths (`delete`).
    ///
    /// Backends that hold no descriptors ignore both methods.
    fn invalidate_cached_fds_under(&self, _volume: &str, _path: &str) {}

    /// Drop every descriptor for `volume` — used when the whole bucket tree is
    /// removed (`delete_volume`), where the exact object paths are unknown
    /// (rustfs/backlog#1177).
    fn invalidate_cached_fds_for_volume(&self, _volume: &str) {}

    /// Drop ALL cached descriptors. Called when this disk instance is retired
    /// (`close`) so a replacement instance's invalidations are never defeated by
    /// this one continuing to serve stale fds (rustfs/backlog#1177).
    async fn clear_cached_fds(&self) {}
}

/// Default [`LocalIoBackend`]: tokio blocking-pool file I/O plus the
/// mmap-copy / direct-read-copy positioned read, moved verbatim from the
/// former `DiskAPI` method bodies on `LocalDisk`.
pub(crate) struct StdBackend {
    root: PathBuf,
    /// Keep proc-fd paths valid through cancelled native opens.
    #[cfg(target_os = "linux")]
    mount_lease: Option<Arc<std::fs::File>>,
    #[cfg(target_os = "linux")]
    direct_io: Arc<DirectIoReadState>,
    #[cfg(target_os = "linux")]
    direct_io_write: Arc<DirectIoWriteState>,
    /// Per-disk descriptor cache for buffered reads (rustfs/backlog#1801).
    /// `None` when disabled by env, blocked by a low `RLIMIT_NOFILE`, or on
    /// non-Linux (where the cache type is unavailable). Like the io_uring
    /// cache, only the buffered read path populates it; O_DIRECT reads keep
    /// opening their own aligned descriptors.
    #[cfg(target_os = "linux")]
    fd_cache: Option<FdCache>,
}

// Manual `Debug` mirrors `UringBackend`: the fd cache (and the Linux-only
// direct-IO state) hold types that do not implement `Debug`, so a derive would
// force `FdCache: Debug`. `finish_non_exhaustive` skips them.
impl std::fmt::Debug for StdBackend {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StdBackend").field("root", &self.root).finish_non_exhaustive()
    }
}

impl StdBackend {
    pub(crate) fn new(root: PathBuf) -> Self {
        Self::build(root, true)
    }

    /// Construct without the descriptor cache.
    ///
    /// `UringBackend` wraps a `StdBackend` and runs its own `FdCache` over the
    /// same positioned reads. If the inner `StdBackend` also built a cache, a
    /// fallback read (`UringBackend::pread_bytes` delegates to the inner backend
    /// on latch-off / O_DIRECT / buffered errors) would populate a *second*
    /// cache that `UringBackend`'s invalidation never touches — re-opening the
    /// stale-inode hazard `FdCache` exists to close (rustfs/backlog#1176/#1801).
    /// The wrapper therefore owns the only cache for the disk; the inner backend
    /// opens per read. This also avoids double-counting `FD_CACHE_CAPACITY`
    /// against `RLIMIT_NOFILE` (rustfs/backlog#1178).
    #[cfg(target_os = "linux")]
    pub(crate) fn new_without_fd_cache(root: PathBuf) -> Self {
        Self::build(root, false)
    }

    fn build(root: PathBuf, build_fd_cache: bool) -> Self {
        // Gate the fd cache on RLIMIT_NOFILE headroom (rustfs/backlog#1178):
        // 512 fds/disk with a low soft limit and several disks would hit EMFILE.
        // Fall back to open-per-read when the limit is too small.
        #[cfg(target_os = "linux")]
        let fd_cache = if build_fd_cache && is_local_fd_cache_enabled() {
            let nofile = rustix::process::getrlimit(rustix::process::Resource::Nofile);
            if rlimit_allows_fd_cache(nofile.current) {
                Some(FdCache::new())
            } else {
                warn!(
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
                    soft = %nofile_limit_label(nofile.current),
                    hard = %nofile_limit_label(nofile.maximum),
                    min_soft = FD_CACHE_MIN_SOFT_NOFILE,
                    "std fd cache disabled: RLIMIT_NOFILE soft limit too low for 512 fds/disk; using open-per-read"
                );
                None
            }
        } else {
            None
        };
        // `build_fd_cache` is only consulted on Linux (for the fd cache); on
        // other platforms it has no effect and would trip the unused-variable lint.
        #[cfg(not(target_os = "linux"))]
        let _ = build_fd_cache;
        Self {
            root,
            #[cfg(target_os = "linux")]
            mount_lease: None,
            #[cfg(target_os = "linux")]
            direct_io: Arc::new(DirectIoReadState::new()),
            #[cfg(target_os = "linux")]
            direct_io_write: Arc::new(DirectIoWriteState::new()),
            #[cfg(target_os = "linux")]
            fd_cache,
        }
    }

    fn io_root(&self) -> &Path {
        &self.root
    }

    fn resolve_bucket_and_object_path(&self, volume: &str, path: &str) -> Result<(PathBuf, PathBuf)> {
        local_disk_bucket_and_object_path_with_mount_lease(
            self.io_root(),
            #[cfg(target_os = "linux")]
            self.mount_lease.as_deref(),
            volume,
            path,
        )
    }

    async fn open_resource_reader(
        &self,
        path: PathBuf,
        range: Option<(usize, usize)>,
        resources: ResourceIoUnit,
    ) -> Result<ResourceFileReader> {
        #[cfg(target_os = "linux")]
        let mount_lease = self.mount_lease.clone();
        tokio::task::spawn_blocking(move || {
            #[cfg(target_os = "linux")]
            let _mount_lease = mount_lease;
            #[cfg(test)]
            run_owned_file_before_open(&path);
            #[cfg(all(any(test, feature = "test-util"), not(windows)))]
            os::prepared_publication_test_hooks::run(os::prepared_publication_test_hooks::Stage::NativeReadOpen, &path);
            let mut file = std::fs::File::open(&path).map_err(to_file_error)?;
            let mut reclaim = None;
            if let Some((offset, length)) = range {
                let end = offset.checked_add(length).ok_or(DiskError::FileCorrupt)?;
                let metadata = file.metadata()?;
                if metadata.len() < end as u64 {
                    error!(
                        event = EVENT_DISK_LOCAL_READ_VERSION_FALLBACK,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
                        result = "failed",
                        path = %path.display(),
                        offset,
                        length,
                        actual_size = metadata.len(),
                        reason = "read_file_stream_out_of_bounds",
                        "Disk local read fallback failed"
                    );
                    return Err(DiskError::FileCorrupt);
                }
                if offset > 0 {
                    std::io::Seek::seek(&mut file, SeekFrom::Start(offset as u64))?;
                }
                if should_reclaim_file_cache_after_read(length) {
                    reclaim = Some((offset as u64, length));
                }
            }
            Ok(ResourceFileReader::new(file, resources, reclaim))
        })
        .await
        .map_err(DiskError::from)?
    }

    async fn open_resource_writer(
        &self,
        path: PathBuf,
        mode: WriteMode,
        resources: ResourceIoUnit,
        listing_ticket: WriteTicket,
    ) -> Result<FileWriter> {
        #[cfg(target_os = "linux")]
        let mount_lease = self.mount_lease.clone();
        tokio::task::spawn_blocking(move || {
            #[cfg(target_os = "linux")]
            let _mount_lease = mount_lease;
            #[cfg(test)]
            run_owned_file_before_open(&path);
            let mut options = std::fs::OpenOptions::new();
            options.write(true).create(true);
            let (reclaim_len, reclaim_on_shutdown) = match mode {
                // Leaving the data directory unmarked keeps commit's full file sync.
                WriteMode::Truncate { size_hint } => {
                    options.truncate(true);
                    (size_hint.max(0) as usize, should_reclaim_file_cache_after_write(size_hint))
                }
                WriteMode::TruncateReclaim { size_hint } => {
                    options.truncate(true);
                    (size_hint.max(0) as usize, true)
                }
                WriteMode::TruncateSync {
                    size_hint,
                    reclaim_cache_on_close,
                    ..
                } => {
                    options.truncate(true);
                    (
                        size_hint.max(0) as usize,
                        reclaim_cache_on_close || should_reclaim_file_cache_after_write(size_hint),
                    )
                }
                WriteMode::Append => {
                    options.append(true);
                    (0, false)
                }
            };
            let file = options.open(path).map_err(to_file_error)?;
            let writer = ResourceFileWriter::new(file, resources, reclaim_len, reclaim_on_shutdown, listing_ticket);
            Ok(Box::new(writer) as FileWriter)
        })
        .await
        .map_err(DiskError::from)?
    }

    async fn open_file_read_only(&self, path: impl AsRef<Path>) -> Result<File> {
        let f = super::fs::open_file(path.as_ref(), O_RDONLY).await.map_err(to_file_error)?;
        Ok(f)
    }

    /// File read using positioned `pread` (default) or mmap-then-copy on Unix,
    /// normalizing `in_flight_permit` at buffer-checkout time.
    // SAFETY: Unix unsafe calls in this function only query page size and mmap
    // a read-only file region after bounds and alignment are validated.
    #[allow(unsafe_code)]
    #[expect(
        clippy::too_many_arguments,
        reason = "internal helper carries optional permit and pool policy"
    )]
    async fn pread_bytes_with_permit(
        &self,
        volume: &str,
        path: &str,
        offset: usize,
        length: usize,
        #[cfg_attr(not(unix), allow(unused_mut))] mut in_flight_permit: Option<crate::set_disk::read_budget::ReadMemoryPermit>,
        #[cfg_attr(not(unix), allow(unused_variables))] allow_pool: bool,
        metrics: Option<MmapCopyStageMetrics>,
    ) -> Result<(Bytes, Option<crate::set_disk::read_budget::ReadMemoryPermit>)> {
        let metrics = metrics.filter(|_| rustfs_io_metrics::get_stage_metrics_enabled());
        let metrics_enabled = metrics.is_some();

        let metadata_validate_start = metrics_enabled.then(std::time::Instant::now);
        let Some(end_offset) = offset.checked_add(length) else {
            if let Some(metrics) = metrics {
                record_mmap_copy_stage(metrics, metrics.metadata_validate_stage, metadata_validate_start);
            }
            return Err(DiskError::FileCorrupt);
        };

        // Unix: use mmap to read the data (copies into Bytes for safe ownership)
        // Non-Unix: fall back to efficient read
        #[cfg(unix)]
        {
            use memmap2::MmapOptions;
            use std::time::{Duration as StdDuration, Instant as StdInstant};

            #[allow(dead_code, reason = "mmap copy result slot kept beside the mapping it owns (backlog#1823)")]
            struct MmapCopyReadResult {
                bytes: Bytes,
                in_flight_permit: Option<crate::set_disk::read_budget::ReadMemoryPermit>,
                access_check_duration: StdDuration,
                path_resolve_duration: StdDuration,
                metadata_lookup_duration: StdDuration,
                metadata_validate_duration: StdDuration,
                file_open_duration: StdDuration,
                mmap_map_duration: StdDuration,
                mmap_copy_duration: StdDuration,
                direct_read_copy_duration: StdDuration,
                mmap_map_fault_delta: MmapPageFaultDelta,
                mmap_copy_fault_delta: MmapPageFaultDelta,
                direct_read_copy_fault_delta: MmapPageFaultDelta,
                blocking_task_duration: StdDuration,
                used_direct_io: bool,
                /// The descriptor and size snapshot opened by THIS call (None on a
                /// cache hit), handed back so the async caller can index it in the
                /// fd cache.
                opened_fd: Option<Arc<FdCacheEntry>>,
            }

            enum MmapCopyReadError {
                Disk(DiskError),
                OutOfBounds { actual_size: u64 },
            }

            impl From<DiskError> for MmapCopyReadError {
                fn from(err: DiskError) -> Self {
                    Self::Disk(err)
                }
            }

            let start = StdInstant::now();
            let root = self.root.clone();
            let volume_owned = volume.to_owned();
            let path_owned = path.to_owned();

            let should_reclaim_after_read = should_reclaim_file_cache_after_read(length);
            let should_populate_mmap_read = should_populate_mmap_read(length);
            let read_copy_method = local_read_copy_method();
            #[cfg(target_os = "linux")]
            let direct_io_eligible = is_direct_io_read_enabled() && length > 0 && length >= get_direct_io_read_threshold();
            #[cfg(target_os = "linux")]
            let direct_io_state = self.direct_io.clone();
            let offset_u64 = u64::try_from(offset).map_err(|_| DiskError::FileCorrupt)?;
            let end_offset_u64 = u64::try_from(end_offset).map_err(|_| DiskError::FileCorrupt)?;

            // Descriptor cache (rustfs/backlog#1801): on a hit the read reuses an
            // already-open descriptor by reference and skips `access` +
            // `File::open`. Linux-only — on other Unix `cached_fd` is None and the
            // read opens per call exactly as before. `fd_lookup` snapshots the
            // invalidation generation BEFORE the open so a heal/delete that lands
            // while the blocking open is in flight prevents the now-stale descriptor
            // from being inserted (rustfs/backlog#1176).
            #[cfg(target_os = "linux")]
            let fd_lookup = self.fd_cache.as_ref().map(|cache| {
                let key = FdKey {
                    volume: volume.to_owned(),
                    path: path.to_owned(),
                    direct: false,
                };
                let gen_at_open = cache.generation();
                (cache, key, gen_at_open)
            });
            #[cfg(target_os = "linux")]
            let cached_fd: Option<Arc<FdCacheEntry>> = match &fd_lookup {
                Some((cache, key, _)) => cache.get(key).await,
                None => None,
            };
            #[cfg(not(target_os = "linux"))]
            let cached_fd: Option<Arc<FdCacheEntry>> = None;

            let blocking_wait_start = metrics_enabled.then(std::time::Instant::now);
            let memory = current_resource_unit().and_then(|resources| resources.memory_budget());
            #[cfg(target_os = "linux")]
            let mount_lease = self.mount_lease.clone();
            let read_result = spawn_blocking_with_disk_io_permit(None, move || {
                #[cfg(target_os = "linux")]
                let _mount_lease = mount_lease;
                let blocking_task_start = metrics_enabled.then(StdInstant::now);

                // Resolve the part path unconditionally: the O_DIRECT branch (large
                // reads) opens its own aligned descriptor by path even on a cache hit.
                let path_resolve_start = metrics_enabled.then(StdInstant::now);
                let (volume_dir, file_path) = local_disk_bucket_and_object_path_with_mount_lease(
                    &root,
                    #[cfg(target_os = "linux")]
                    _mount_lease.as_deref(),
                    &volume_owned,
                    &path_owned,
                )?;
                check_path_length(file_path.to_string_lossy().as_ref())?;
                let path_resolve_duration = path_resolve_start.map_or(StdDuration::ZERO, |started_at| started_at.elapsed());

                let file_open_start = metrics_enabled.then(StdInstant::now);
                // Acquire the read handle (rustfs/backlog#1801). On a descriptor-cache
                // hit this borrows the cached descriptor without duplicating it
                // and skips the volume access probe;
                // on a miss it resolves the volume, access-checks, and opens the file.
                // Cached readers share the same descriptor, so
                // the read below is positioned (mmap offset argument / `read_exact_at`)
                // and never depends on the descriptor's current offset. `cached_fd` being
                // None also marks this call as a miss for the cache-insert side-channel.
                // The cached length is the metadata snapshot captured at open time;
                // all in-place/replacement writers invalidate this entry before
                // publishing a mutation, so cache hits avoid a redundant fstat.
                let mut opened_file = None;
                let (file, cached_len, access_check_duration) = if let Some(cached) = cached_fd.as_ref() {
                    (cached.file.as_ref(), Some(cached.len), StdDuration::ZERO)
                } else {
                    // Measure the volume access probe only — the part-path resolution
                    // above is accounted in `path_resolve_duration` (rustfs/backlog#1801).
                    let access_check_start = metrics_enabled.then(StdInstant::now);
                    if !skip_access_checks(&volume_owned) {
                        crate::disk::fs::access_std(&volume_dir)
                            .map_err(|e| DiskError::from(to_access_error(e, DiskError::VolumeAccessDenied)))?;
                    }
                    let access_check_duration = access_check_start.map_or(StdDuration::ZERO, |started_at| started_at.elapsed());
                    let file = opened_file.insert(std::fs::File::open(&file_path).map_err(DiskError::from)?);
                    (&*file, None, access_check_duration)
                };
                let file_open_duration = file_open_start.map_or(StdDuration::ZERO, |started_at| started_at.elapsed());

                let (metadata_len, metadata_lookup_duration) = if let Some(len) = cached_len {
                    // Reuse the open-time metadata snapshot on a cache hit. The
                    // generation fence and mutation invalidation keep this value
                    // tied to the inode held by `file`.
                    (len, StdDuration::ZERO)
                } else {
                    let metadata_lookup_start = metrics_enabled.then(StdInstant::now);
                    let meta = file.metadata().map_err(DiskError::from)?;
                    let duration = metadata_lookup_start.map_or(StdDuration::ZERO, |started_at| started_at.elapsed());
                    (meta.len(), duration)
                };

                let metadata_validate_start = metrics_enabled.then(StdInstant::now);
                if metadata_len < end_offset_u64 {
                    return Err(MmapCopyReadError::OutOfBounds {
                        actual_size: metadata_len,
                    });
                }
                let metadata_validate_duration =
                    metadata_validate_start.map_or(StdDuration::ZERO, |started_at| started_at.elapsed());

                let result_memory = memory
                    .as_ref()
                    .map(|memory| memory.reserve(length))
                    .transpose()
                    .map_err(DiskError::from)?;

                #[cfg(target_os = "macos")]
                if should_reclaim_after_read {
                    let _ = set_std_fd_nocache(file);
                }

                let mut mmap_map_duration = StdDuration::ZERO;
                let mut mmap_copy_duration = StdDuration::ZERO;
                let mut direct_read_copy_duration = StdDuration::ZERO;
                let mut mmap_map_fault_delta = MmapPageFaultDelta::default();
                let mut mmap_copy_fault_delta = MmapPageFaultDelta::default();
                let mut direct_read_copy_fault_delta = MmapPageFaultDelta::default();
                let mut _reclaim_offset = offset_u64;
                let mut _reclaim_len = length;

                #[cfg(target_os = "linux")]
                let mut direct_io_bytes: Option<Bytes> = None;
                #[cfg(not(target_os = "linux"))]
                let direct_io_bytes: Option<Bytes> = None;
                #[cfg(target_os = "linux")]
                if direct_io_eligible && direct_io_state.supported.load(Ordering::Relaxed) {
                    let direct_start = metrics_enabled.then(StdInstant::now);
                    let direct_faults_before = read_mmap_page_fault_counts(metrics_enabled);
                    match pread_direct_aligned(&file_path, offset_u64, length, &direct_io_state, memory.as_ref()) {
                        Ok(bytes) => {
                            let direct_faults_after = read_mmap_page_fault_counts(metrics_enabled);
                            direct_read_copy_duration = direct_start.map_or(StdDuration::ZERO, |started_at| started_at.elapsed());
                            direct_read_copy_fault_delta = mmap_page_fault_delta(direct_faults_before, direct_faults_after);
                            direct_io_bytes = Some(bytes);
                        }
                        Err(err) if err.kind() == ErrorKind::WouldBlock => return Err(DiskError::from(err).into()),
                        Err(err) => {
                            // Never surface O_DIRECT errors: EINVAL maps to
                            // FileNotFound in to_file_error and would trigger a
                            // spurious EC rebuild. Latch off on unsupported
                            // filesystems; otherwise retry buffered this once.
                            if is_direct_io_unsupported(&err) {
                                direct_io_state.supported.store(false, Ordering::Relaxed);
                            }
                            if !direct_io_state.fallback_logged.swap(true, Ordering::Relaxed) {
                                warn!(
                                    event = EVENT_DISK_LOCAL_DIRECT_IO_FALLBACK,
                                    component = LOG_COMPONENT_ECSTORE,
                                    subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
                                    path = %file_path.display(),
                                    error = ?err,
                                    "O_DIRECT read unavailable; falling back to buffered reads"
                                );
                            }
                        }
                    }
                }

                let used_direct_io = direct_io_bytes.is_some();
                let bytes = if let Some(bytes) = direct_io_bytes {
                    bytes
                } else {
                    match read_copy_method {
                        LocalReadCopyMethod::MmapCopy => {
                            // mmap offsets on Unix must be page-size aligned. Align the
                            // mapping down to the nearest page boundary, then slice out the
                            // originally requested logical range.
                            let page_size = mmap_page_size()?;
                            let aligned_offset = offset_u64 - (offset_u64 % page_size);
                            let logical_offset = usize::try_from(offset_u64 - aligned_offset)
                                .map_err(|_| DiskError::other("mmap offset overflow"))?;
                            let map_len = logical_offset
                                .checked_add(length)
                                .ok_or_else(|| DiskError::other("mmap length overflow"))?;
                            _reclaim_offset = aligned_offset;
                            _reclaim_len = map_len;

                            // SAFETY: The file is opened as read-only, and we're mapping a region
                            // that we've already verified exists and is within file bounds. The
                            // file offset passed to mmap is page-size aligned as required on Unix.
                            let mmap_map_start = metrics_enabled.then(StdInstant::now);
                            let mmap_map_faults_before = read_mmap_page_fault_counts(metrics_enabled);
                            let mut mmap_options = MmapOptions::new();
                            mmap_options.offset(aligned_offset).len(map_len);
                            if should_populate_mmap_read {
                                mmap_options.populate();
                            }
                            let mmap = unsafe { mmap_options.map(file) }.map_err(DiskError::other)?;
                            let mmap_map_faults_after = read_mmap_page_fault_counts(metrics_enabled);
                            mmap_map_duration = mmap_map_start.map_or(StdDuration::ZERO, |started_at| started_at.elapsed());
                            mmap_map_fault_delta = mmap_page_fault_delta(mmap_map_faults_before, mmap_map_faults_after);

                            // Copy only the requested logical range into a Bytes buffer. This
                            // avoids undefined behavior from treating OS-managed mmap memory as
                            // allocator-managed Vec storage, at the cost of an extra copy.
                            let end = logical_offset
                                .checked_add(length)
                                .ok_or_else(|| DiskError::other("mmap slice length overflow"))?;
                            let mmap_copy_start = metrics_enabled.then(StdInstant::now);
                            let mmap_copy_faults_before = read_mmap_page_fault_counts(metrics_enabled);
                            let bytes = Bytes::copy_from_slice(&mmap[logical_offset..end]);
                            let mmap_copy_faults_after = read_mmap_page_fault_counts(metrics_enabled);
                            mmap_copy_duration = mmap_copy_start.map_or(StdDuration::ZERO, |started_at| started_at.elapsed());
                            mmap_copy_fault_delta = mmap_page_fault_delta(mmap_copy_faults_before, mmap_copy_faults_after);
                            bytes
                        }
                        LocalReadCopyMethod::DirectReadCopy => {
                            let direct_read_copy_start = metrics_enabled.then(StdInstant::now);
                            let direct_read_copy_faults_before = read_mmap_page_fault_counts(metrics_enabled);
                            let mut use_pool = allow_pool && result_memory.is_none() && length > 0;
                            let mut buffer = if use_pool {
                                let candidate = crate::erasure::codec::buffer_pool::checkout_ec_vec(length);
                                if candidate.capacity() > length
                                    && let Some(permit) = in_flight_permit.as_mut()
                                    && !permit.try_grow(candidate.capacity() - length)
                                {
                                    // Budget admitted `length` but cannot absorb pooled slack:
                                    // return the pooled slab immediately and allocate exact
                                    // capacity before reading so backend reservations stay intact.
                                    crate::erasure::codec::buffer_pool::return_ec_vec(candidate);
                                    use_pool = false;
                                    Vec::with_capacity(length)
                                } else {
                                    candidate
                                }
                            } else {
                                Vec::with_capacity(length)
                            };
                            // Positioned read into uninitialized spare capacity: cache hits share
                            // the cached descriptor, so concurrent readers never touch the descriptor
                            // offset (rustfs/backlog#1801) and skip zero-filling `length` bytes first.
                            if let Err(err) = pread_exact_into_vec(file, offset_u64, length, &mut buffer) {
                                if use_pool {
                                    crate::erasure::codec::buffer_pool::return_ec_vec(buffer);
                                }
                                return Err(DiskError::from(err).into());
                            }
                            let direct_read_copy_faults_after = read_mmap_page_fault_counts(metrics_enabled);
                            direct_read_copy_duration =
                                direct_read_copy_start.map_or(StdDuration::ZERO, |started_at| started_at.elapsed());
                            direct_read_copy_fault_delta =
                                mmap_page_fault_delta(direct_read_copy_faults_before, direct_read_copy_faults_after);
                            if use_pool {
                                crate::erasure::codec::buffer_pool::into_bytes_from_pooled_vec(buffer)
                            } else {
                                Bytes::from(buffer)
                            }
                        }
                    }
                };

                let bytes = super::io_admission::memory::Reservation::wrap(bytes, result_memory);

                #[cfg(target_os = "linux")]
                if should_reclaim_after_read && _reclaim_len > 0 {
                    use core::num::NonZeroU64;
                    use rustix::fs::{Advice, fadvise};

                    let reclaim_len = NonZeroU64::new(
                        u64::try_from(_reclaim_len).map_err(|_| DiskError::other("read reclaim length overflow"))?,
                    )
                    .ok_or_else(|| DiskError::other("read reclaim length overflow"))?;
                    fadvise(file, _reclaim_offset, Some(reclaim_len), Advice::DontNeed)
                        .map_err(std::io::Error::from)
                        .map_err(DiskError::from)?;
                }

                let blocking_task_duration = blocking_task_start.map_or(StdDuration::ZERO, |started_at| started_at.elapsed());

                // Hand the freshly opened descriptor back so the async caller can index
                // the cache — None on a hit (the cache already holds it). mmap/reclaim
                // above only borrowed `file`, so it is still owned here and moves into the
                // Arc; `opened_file` is populated only when this call did the open.
                // Non-Linux has no fd cache, so skip the Arc allocation there.
                #[cfg(target_os = "linux")]
                let opened_fd: Option<Arc<FdCacheEntry>> = opened_file.map(|file| {
                    Arc::new(FdCacheEntry {
                        file: Arc::new(file),
                        len: metadata_len,
                        invalidated: AtomicBool::new(false),
                    })
                });
                #[cfg(not(target_os = "linux"))]
                let opened_fd: Option<Arc<FdCacheEntry>> = None;

                Ok::<MmapCopyReadResult, MmapCopyReadError>(MmapCopyReadResult {
                    bytes,
                    in_flight_permit,
                    access_check_duration,
                    path_resolve_duration,
                    metadata_lookup_duration,
                    metadata_validate_duration,
                    file_open_duration,
                    mmap_map_duration,
                    mmap_copy_duration,
                    direct_read_copy_duration,
                    mmap_map_fault_delta,
                    mmap_copy_fault_delta,
                    direct_read_copy_fault_delta,
                    blocking_task_duration,
                    used_direct_io,
                    opened_fd,
                })
            })
            .await
            .map_err(DiskError::from)
            .map_err(MmapCopyReadError::Disk)
            .and_then(|result| result);
            if let Some(metrics) = metrics {
                record_mmap_copy_stage(metrics, metrics.blocking_wait_stage, blocking_wait_start);
            }
            let read_result = match read_result {
                Ok(read_result) => read_result,
                Err(MmapCopyReadError::Disk(err)) => return Err(err),
                Err(MmapCopyReadError::OutOfBounds { actual_size }) => {
                    error!(
                        event = EVENT_DISK_LOCAL_READ_VERSION_FALLBACK,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
                        volume,
                        path,
                        offset,
                        length,
                        actual_size,
                        reason = "read_file_mmap_copy_out_of_bounds",
                        "Disk local read fallback failed"
                    );
                    return Err(DiskError::FileCorrupt);
                }
            };
            if metrics_enabled && let Some(metrics) = metrics {
                rustfs_io_metrics::record_get_object_stage_duration(
                    metrics.path,
                    metrics.blocking_task_stage,
                    read_result.blocking_task_duration.as_secs_f64(),
                );
                rustfs_io_metrics::record_get_object_stage_duration(
                    metrics.path,
                    metrics.access_check_stage,
                    read_result.access_check_duration.as_secs_f64(),
                );
                rustfs_io_metrics::record_get_object_stage_duration(
                    metrics.path,
                    metrics.path_resolve_stage,
                    read_result.path_resolve_duration.as_secs_f64(),
                );
                rustfs_io_metrics::record_get_object_stage_duration(
                    metrics.path,
                    metrics.metadata_lookup_stage,
                    read_result.metadata_lookup_duration.as_secs_f64(),
                );
                rustfs_io_metrics::record_get_object_stage_duration(
                    metrics.path,
                    metrics.metadata_validate_stage,
                    read_result.metadata_validate_duration.as_secs_f64(),
                );
                rustfs_io_metrics::record_get_object_stage_duration(
                    metrics.path,
                    metrics.file_open_stage,
                    read_result.file_open_duration.as_secs_f64(),
                );
                if read_result.used_direct_io {
                    rustfs_io_metrics::record_get_object_stage_duration(
                        metrics.path,
                        metrics.direct_read_copy_stage,
                        read_result.direct_read_copy_duration.as_secs_f64(),
                    );
                    record_direct_read_page_fault_delta(
                        metrics.path,
                        metrics.direct_read_copy_stage,
                        read_result.direct_read_copy_fault_delta,
                    );
                } else {
                    match read_copy_method {
                        LocalReadCopyMethod::MmapCopy => {
                            rustfs_io_metrics::record_get_object_stage_duration(
                                metrics.path,
                                metrics.mmap_map_stage,
                                read_result.mmap_map_duration.as_secs_f64(),
                            );
                            rustfs_io_metrics::record_get_object_stage_duration(
                                metrics.path,
                                metrics.mmap_copy_stage,
                                read_result.mmap_copy_duration.as_secs_f64(),
                            );
                            record_mmap_page_fault_delta(metrics.path, metrics.mmap_map_stage, read_result.mmap_map_fault_delta);
                            record_mmap_page_fault_delta(
                                metrics.path,
                                metrics.mmap_copy_stage,
                                read_result.mmap_copy_fault_delta,
                            );
                        }
                        LocalReadCopyMethod::DirectReadCopy => {
                            rustfs_io_metrics::record_get_object_stage_duration(
                                metrics.path,
                                metrics.direct_read_copy_stage,
                                read_result.direct_read_copy_duration.as_secs_f64(),
                            );
                            record_direct_read_page_fault_delta(
                                metrics.path,
                                metrics.direct_read_copy_stage,
                                read_result.direct_read_copy_fault_delta,
                            );
                        }
                    }
                }
            }
            // Index the freshly opened descriptor and metadata snapshot for future cache hits
            // (rustfs/backlog#1801). `insert_if_fresh` refuses to cache if an
            // invalidation (heal/delete/rename) bumped the generation between the
            // open snapshot and now, so a stale pre-mutation inode is never served
            // (rustfs/backlog#1176). On a cache hit `opened_fd` is None; on non-Linux
            // there is no fd cache, so this is gated out entirely.
            #[cfg(target_os = "linux")]
            if let (Some((cache, key, gen_at_open)), Some(opened)) = (fd_lookup, read_result.opened_fd) {
                cache.insert_if_fresh(key, opened, gen_at_open).await;
            }
            let bytes = read_result.bytes;
            let in_flight_permit = read_result.in_flight_permit;

            // Log successful mmap read metrics
            let duration_ms = start.elapsed().as_secs_f64() * 1000.0;

            // Record mmap read metrics
            rustfs_io_metrics::record_zero_copy_read(length, duration_ms);

            debug!(
                size = length,
                duration_ms = duration_ms,
                mmap_populate = should_populate_mmap_read,
                read_copy_method = ?read_copy_method,
                "mmap_read_success"
            );

            Ok((bytes, in_flight_permit))
        }

        // Non-Unix fallback: efficient read into Bytes
        #[cfg(not(unix))]
        {
            // Record zero-copy fallback
            rustfs_io_metrics::record_zero_copy_fallback("non_unix_platform");

            debug!(reason = "non_unix_platform", "zero_copy_fallback");

            let access_check_start = metrics_enabled.then(std::time::Instant::now);
            let volume_dir = local_disk_bucket_path(self.io_root(), volume)?;
            if !skip_access_checks(volume) {
                cached_access(&volume_dir)
                    .await
                    .map_err(|e| to_access_error(e, DiskError::VolumeAccessDenied))?;
            }
            if let Some(metrics) = metrics {
                record_mmap_copy_stage(metrics, metrics.access_check_stage, access_check_start);
            }

            let path_resolve_start = metrics_enabled.then(std::time::Instant::now);
            let file_path = local_disk_object_path(self.io_root(), volume, path)?;
            check_path_length(file_path.to_string_lossy().as_ref())?;
            if let Some(metrics) = metrics {
                record_mmap_copy_stage(metrics, metrics.path_resolve_stage, path_resolve_start);
            }

            let file_path_clone = file_path.clone();
            let metadata_lookup_start = metrics_enabled.then(std::time::Instant::now);
            let meta_result = tokio::task::spawn_blocking(move || std::fs::metadata(&file_path_clone).map_err(DiskError::from))
                .await
                .map_err(DiskError::from)
                .and_then(|result| result);
            if let Some(metrics) = metrics {
                record_mmap_copy_stage(metrics, metrics.metadata_lookup_stage, metadata_lookup_start);
            }
            let meta = meta_result?;

            let metadata_validate_start = metrics_enabled.then(std::time::Instant::now);
            if meta.len() < end_offset as u64 {
                if let Some(metrics) = metrics {
                    record_mmap_copy_stage(metrics, metrics.metadata_validate_stage, metadata_validate_start);
                }
                error!(
                    event = EVENT_DISK_LOCAL_READ_VERSION_FALLBACK,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
                    volume,
                    path,
                    offset,
                    length,
                    actual_size = meta.len(),
                    reason = "read_file_mmap_copy_out_of_bounds",
                    "Disk local read fallback failed"
                );
                return Err(DiskError::FileCorrupt);
            }
            if let Some(metrics) = metrics {
                record_mmap_copy_stage(metrics, metrics.metadata_validate_stage, metadata_validate_start);
            }

            let mut f = self.open_file_read_only(file_path).await?;

            if offset > 0 {
                f.seek(SeekFrom::Start(offset as u64)).await?;
            }

            let mut buffer = vec![0; length];
            f.read_exact(&mut buffer).await?;

            Ok((Bytes::from(buffer), in_flight_permit))
        }
    }
}

#[async_trait::async_trait]
impl LocalIoBackend for StdBackend {
    async fn pread_bytes(
        &self,
        volume: &str,
        path: &str,
        offset: usize,
        length: usize,
        metrics: Option<MmapCopyStageMetrics>,
    ) -> Result<Bytes> {
        self.pread_bytes_with_permit(volume, path, offset, length, None, true, metrics)
            .await
            .map(|(bytes, _)| bytes)
    }

    async fn pread_bytes_budgeted(
        &self,
        volume: &str,
        path: &str,
        offset: usize,
        length: usize,
        in_flight_permit: crate::set_disk::read_budget::ReadMemoryPermit,
        metrics: Option<MmapCopyStageMetrics>,
    ) -> Result<Bytes> {
        let (bytes, permit) = self
            .pread_bytes_with_permit(volume, path, offset, length, Some(in_flight_permit), true, metrics)
            .await?;
        Ok(match permit {
            Some(permit) => permit.wrap_bytes(bytes),
            None => bytes,
        })
    }

    async fn open_read_stream(&self, volume: &str, path: &str, offset: usize, length: usize) -> Result<FileReader> {
        let (volume_dir, file_path) = self.resolve_bucket_and_object_path(volume, path)?;
        if !skip_access_checks(volume) {
            cached_access(&volume_dir)
                .await
                .map_err(|e| to_access_error(e, DiskError::VolumeAccessDenied))?;
        }

        check_path_length(file_path.to_string_lossy().as_ref())?;

        if let Some(resources) = current_resource_unit() {
            let reader = self
                .open_resource_reader(file_path, Some((offset, length)), resources)
                .await?;
            return Ok(Box::new(StallTimeoutReader::new(reader, get_object_disk_read_timeout())));
        }

        let mut f = self.open_file_read_only(file_path).await?;

        let meta = f.metadata().await?;
        let end_offset = offset.checked_add(length).ok_or(DiskError::FileCorrupt)?;
        if meta.len() < end_offset as u64 {
            error!(
                event = EVENT_DISK_LOCAL_READ_VERSION_FALLBACK,
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
                volume,
                path,
                offset,
                length,
                actual_size = meta.len(),
                reason = "read_file_stream_out_of_bounds",
                "Disk local read fallback failed"
            );
            return Err(DiskError::FileCorrupt);
        }

        if offset > 0 {
            f.seek(SeekFrom::Start(offset as u64)).await?;
        }
        f.set_max_buf_size(STREAM_READ_MAX_BUF_SIZE);

        let reclaim_on_drop = should_reclaim_file_cache_after_read(length);
        let reader = FileCacheReclaimReader::new(f, offset as u64, length, reclaim_on_drop, stream_read_ahead_bytes());
        Ok(Box::new(StallTimeoutReader::new(reader, get_object_disk_read_timeout())))
    }

    async fn open_full_read(&self, volume: &str, path: &str) -> Result<FileReader> {
        let (volume_dir, file_path) = self.resolve_bucket_and_object_path(volume, path)?;
        if !skip_access_checks(volume) {
            cached_access(&volume_dir)
                .await
                .map_err(|e| to_access_error(e, DiskError::VolumeAccessDenied))?;
        }

        check_path_length(file_path.to_string_lossy().as_ref())?;

        if let Some(resources) = current_resource_unit() {
            return Ok(Box::new(self.open_resource_reader(file_path, None, resources).await?));
        }

        let f = self.open_file_read_only(file_path).await?;

        Ok(Box::new(f))
    }

    async fn open_write(&self, volume: &str, path: &str, mode: WriteMode) -> Result<FileWriter> {
        self.invalidate_cached_fd(volume, path).await;
        match mode {
            WriteMode::Truncate { size_hint }
            | WriteMode::TruncateReclaim { size_hint }
            | WriteMode::TruncateSync { size_hint, .. } => {
                let (sync_on_close, sync_parent_dir, force_reclaim_cache) = match mode {
                    WriteMode::TruncateSync {
                        sync_parent_dir,
                        reclaim_cache_on_close,
                        ..
                    } => (true, sync_parent_dir, reclaim_cache_on_close),
                    WriteMode::TruncateReclaim { .. } => (false, false, true),
                    _ => (false, false, false),
                };
                let (volume_dir, file_path) = self.resolve_bucket_and_object_path(volume, path)?;
                check_path_length(file_path.to_string_lossy().as_ref())?;
                let mut mark_dir_presynced = false;
                let mut parent_exists = false;
                if let Some(parent) = file_path.parent() {
                    check_path_length(parent.to_string_lossy().as_ref())?;
                    parent_exists = parent == volume_dir;
                    if volume == RUSTFS_META_TMP_BUCKET {
                        unmark_presynced_tmp_file(&file_path);
                        let parent_was_presynced = unmark_presynced_tmp_data_dir(parent);
                        parent_exists |= parent_was_presynced;
                        let file_name = file_path.file_name().and_then(|n| n.to_str()).unwrap_or_default();
                        parent_exists |= file_name.contains(".integrity.")
                            || (file_name.starts_with(".part.") && file_name.contains(".proof."));
                        mark_dir_presynced = sync_parent_dir
                            && (file_name == "part.1"
                                || (parent_was_presynced
                                    && (file_name.starts_with("part.1.integrity.")
                                        || (file_name.starts_with(".part.1.") && file_name.contains(".proof.")))));
                    }
                }
                // A namespace mutation of every directory above the file
                // until the writer and its last system call are done.
                let listing_ticket = write_ticket(&file_path);

                // O_DIRECT streaming write (Linux, opt-in): shard bytes stream
                // straight to the device so the commit-point fdatasync no longer
                // flushes the whole shard's dirty pages inside the rename_data
                // critical section. Latches off and falls back to the buffered
                // writer on filesystems that reject O_DIRECT; never surfaces the
                // EINVAL (which would masquerade as a missing shard).
                #[cfg(target_os = "linux")]
                if is_direct_io_write_enabled() && self.direct_io_write.supported.load(Ordering::Relaxed) {
                    if let Some(parent) = file_path.parent() {
                        os::make_dir_all(parent, &volume_dir).await?;
                    }
                    let write_state = self.direct_io_write.clone();
                    let direct_path = file_path.clone();
                    os::record_native_publication(&direct_path);
                    let resource_unit = current_resource_unit();
                    let mount_lease = self.mount_lease.clone();
                    let direct_ticket = Arc::clone(&listing_ticket);
                    let direct = tokio::task::spawn_blocking(move || {
                        let _mount_lease = mount_lease;
                        open_direct_writer(&direct_path, &write_state, resource_unit, &direct_ticket)
                    })
                    .await
                    .map_err(|err| DiskError::other(format!("O_DIRECT open task failed: {err}")))??;
                    if let Some(writer) = direct {
                        return Ok(Box::new(writer));
                    }
                }

                // The writer opens on first use, outside the fs helpers that record.
                os::record_native_publication(&file_path);
                if let Some(resources) = current_resource_unit() {
                    if let Some(parent) = file_path.parent() {
                        os::make_dir_all(parent, &volume_dir).await?;
                    }
                    return self.open_resource_writer(file_path, mode, resources, listing_ticket).await;
                }

                let reclaim_on_shutdown = force_reclaim_cache || should_reclaim_file_cache_after_write(size_hint);
                Ok(Box::new(LazyLocalFileWriter::new(
                    file_path,
                    volume_dir,
                    size_hint.max(0) as usize,
                    reclaim_on_shutdown,
                    sync_on_close,
                    mark_dir_presynced,
                    parent_exists,
                    listing_ticket,
                )))
            }
            WriteMode::Append => {
                let (volume_dir, file_path) = self.resolve_bucket_and_object_path(volume, path)?;
                if !skip_access_checks(volume) {
                    cached_access(&volume_dir)
                        .await
                        .map_err(|e| to_access_error(e, DiskError::VolumeAccessDenied))?;
                }

                check_path_length(file_path.to_string_lossy().as_ref())?;
                let listing_ticket = write_ticket(&file_path);

                if let Some(parent) = file_path.parent()
                    && parent != volume_dir
                {
                    os::make_dir_all(parent, &volume_dir).await?;
                }
                if let Some(resources) = current_resource_unit() {
                    return self.open_resource_writer(file_path, mode, resources, listing_ticket).await;
                }

                // The open task holds the ticket, so a caller cancelled while
                // the open is queued or running cannot end the mutation first.
                os::record_native_publication(&file_path);
                let open_ticket = Arc::clone(&listing_ticket);
                let open_path = file_path.clone();
                let file = super::io_admission::spawn_blocking_with_resource_ownership(move || {
                    let _listing_ticket = open_ticket;
                    #[cfg(all(test, not(windows)))]
                    os::prepared_publication_test_hooks::run(
                        os::prepared_publication_test_hooks::Stage::NativeCreateOpen,
                        &open_path,
                    );
                    std::fs::OpenOptions::new()
                        .create(true)
                        .append(true)
                        .open(&open_path)
                        .map_err(to_file_error)
                })
                .await
                .map_err(DiskError::from)??;
                Ok(Box::new(LazyLocalFileWriter::opened(file, file_path, volume_dir, listing_ticket)))
            }
        }
    }

    // Descriptor-cache invalidation for StdBackend (rustfs/backlog#1801). On
    // non-Linux `fd_cache` does not exist, so these overrides are absent and the
    // trait's default no-op impls apply. On Linux they mirror UringBackend so
    // the existing LocalDisk mutation hooks (rename_data/rename_file/delete/
    // delete_volume/close) drop stale descriptors on every inode swap.
    #[cfg(target_os = "linux")]
    async fn invalidate_cached_fd(&self, volume: &str, path: &str) {
        if let Some(cache) = self.fd_cache.as_ref() {
            cache.invalidate_exact(volume, path).await;
        }
    }

    #[cfg(target_os = "linux")]
    fn invalidate_cached_fds_under(&self, volume: &str, path: &str) {
        if let Some(cache) = self.fd_cache.as_ref() {
            cache.invalidate_under(volume, path);
        }
    }

    #[cfg(target_os = "linux")]
    fn invalidate_cached_fds_for_volume(&self, volume: &str) {
        if let Some(cache) = self.fd_cache.as_ref() {
            cache.invalidate_volume(volume);
        }
    }

    #[cfg(target_os = "linux")]
    async fn clear_cached_fds(&self) {
        if let Some(cache) = self.fd_cache.as_ref() {
            cache.clear();
        }
    }
}

/// Enable the per-disk descriptor cache for io_uring reads (backlog#1145).
#[cfg(target_os = "linux")]
const ENV_RUSTFS_IO_URING_FD_CACHE: &str = "RUSTFS_IO_URING_FD_CACHE";
#[cfg(target_os = "linux")]
const DEFAULT_RUSTFS_IO_URING_FD_CACHE: bool = true;

/// Open descriptors kept per disk. Each entry holds an fd, so this bounds the
/// cache's share of `RLIMIT_NOFILE`. moka evicts asynchronously, so the count may
/// briefly exceed this.
#[cfg(any(target_os = "linux", all(unix, test)))]
const FD_CACHE_CAPACITY: u64 = 512;

/// Backstop on how long a cached descriptor may serve reads. Explicit
/// invalidation (below) is the correctness mechanism; this only bounds the
/// blast radius if a future mutation path forgets to call it.
#[cfg(any(target_os = "linux", all(unix, test)))]
const FD_CACHE_TTL: std::time::Duration = std::time::Duration::from_secs(5);

#[cfg(any(target_os = "linux", all(unix, test)))]
const FD_CACHE_MAINTENANCE_INTERVAL: std::time::Duration = std::time::Duration::from_secs(1);

#[cfg(target_os = "linux")]
fn is_io_uring_fd_cache_enabled() -> bool {
    rustfs_utils::get_env_bool(ENV_RUSTFS_IO_URING_FD_CACHE, DEFAULT_RUSTFS_IO_URING_FD_CACHE)
}

/// Enable the per-disk descriptor cache for the default `StdBackend` reads
/// (rustfs/backlog#1801). Independent of the io_uring switch so each backend is
/// separately controllable; both share the same `rlimit_allows_fd_cache` guard
/// because each may hold up to `FD_CACHE_CAPACITY` (512) descriptors per disk.
#[cfg(target_os = "linux")]
const ENV_RUSTFS_LOCAL_FD_CACHE: &str = "RUSTFS_LOCAL_FD_CACHE";
#[cfg(target_os = "linux")]
const DEFAULT_RUSTFS_LOCAL_FD_CACHE: bool = true;

#[cfg(target_os = "linux")]
fn is_local_fd_cache_enabled() -> bool {
    rustfs_utils::get_env_bool(ENV_RUSTFS_LOCAL_FD_CACHE, DEFAULT_RUSTFS_LOCAL_FD_CACHE)
}

/// Soft `RLIMIT_NOFILE` headroom needed before enabling the per-disk fd cache.
#[cfg(target_os = "linux")]
const FD_CACHE_MIN_SOFT_NOFILE: u64 = 16 << 10;

/// Whether the soft `RLIMIT_NOFILE` has enough headroom to run the fd cache
/// safely (rustfs/backlog#1178). The cache holds up to `FD_CACHE_CAPACITY` (512)
/// descriptors PER DISK and `try_new` cannot know the disk count, so a low limit
/// (the common 1024 default on a bare-metal / non-systemd run) would exhaust fds
/// with just a couple of disks. Require ample headroom before enabling it;
/// otherwise fall back to open-per-read. The packaged systemd unit sets
/// 1,048,576, so tuned deployments are unaffected.
#[cfg(target_os = "linux")]
fn rlimit_allows_fd_cache(soft: Option<u64>) -> bool {
    soft.is_none_or(|soft| soft >= FD_CACHE_MIN_SOFT_NOFILE)
}

#[cfg(target_os = "linux")]
fn nofile_limit_label(limit: Option<u64>) -> String {
    limit.map_or_else(|| "unlimited".to_owned(), |value| value.to_string())
}

/// Drop `offset..offset+length` from the page cache after an io_uring read,
/// mirroring what `StdBackend::pread_bytes` does for the same range
/// (backlog#1145).
///
/// The reclaim is a deliberate policy — large object reads are usually cold, and
/// keeping them resident evicts everything else — gated by
/// `RUSTFS_OBJECT_FILE_CACHE_RECLAIM_READ_ENABLE` (on by default) above
/// `RUSTFS_OBJECT_FILE_CACHE_RECLAIM_THRESHOLD` (4 MiB). It is not an artifact of
/// how StdBackend happens to read, so enabling io_uring must not silently turn it
/// off. Errors surface exactly as they do on the StdBackend path.
#[cfg(target_os = "linux")]
fn reclaim_read_range(file: &std::fs::File, offset: u64, length: usize) -> Result<()> {
    use core::num::NonZeroU64;
    use rustix::fs::{Advice, fadvise};

    let length = u64::try_from(length).map_err(|_| DiskError::other("read reclaim length overflow"))?;
    if length == 0 {
        return Ok(());
    }
    // Page-align the reclaim window down to the containing page, matching
    // StdBackend's mmap reclaim `[aligned_offset, offset + length)`
    // (rustfs/backlog#1173). fadvise(DONTNEED) only drops fully-covered pages, so
    // reclaiming the raw unaligned range would leave the head partial page
    // resident that the mmap path drops — divergent residency for the same read
    // (bitrot shards' 32-byte block headers keep offsets off page boundaries, so
    // this is the common case, not a corner case).
    let page = mmap_page_size()?;
    let aligned_offset = offset - (offset % page);
    let end = offset
        .checked_add(length)
        .ok_or_else(|| DiskError::other("read reclaim range overflow"))?;
    let Some(aligned_len) = NonZeroU64::new(end - aligned_offset) else {
        return Ok(());
    };
    fadvise(file, aligned_offset, Some(aligned_len), Advice::DontNeed)
        .map_err(std::io::Error::from)
        .map_err(DiskError::from)
}

/// A cached descriptor is keyed by the open flags too: the O_DIRECT and buffered
/// read paths must never hand each other a descriptor opened the other way.
#[cfg(any(target_os = "linux", all(unix, test)))]
#[derive(PartialEq, Eq, Hash, Clone)]
struct FdKey {
    volume: String,
    path: String,
    direct: bool,
}

/// Descriptor and immutable size snapshot retained for one cached shard inode.
///
/// The generation fence and explicit mutation invalidation keep the snapshot
/// tied to the inode held by `file`, allowing cache hits to avoid a repeated
/// metadata syscall without weakening replacement/heal semantics.
#[cfg(unix)]
struct FdCacheEntry {
    /// An independently cloneable descriptor for the immutable shard inode.
    file: Arc<std::fs::File>,
    /// File length captured together with the descriptor.
    len: u64,
    #[cfg(any(target_os = "linux", all(unix, test)))]
    invalidated: AtomicBool,
}

#[cfg(any(target_os = "linux", all(unix, test)))]
const FD_CACHE_VOLUME_FILTER_SLOTS: usize = 256;
#[cfg(any(target_os = "linux", all(unix, test)))]
const FD_CACHE_EXACT_FILTER_SLOTS: usize = 8192;
#[cfg(any(target_os = "linux", all(unix, test)))]
const FD_CACHE_PREFIX_FILTER_SLOTS: usize = 16384;
#[cfg(any(target_os = "linux", all(unix, test)))]
const FD_CACHE_PREFIX_SHARDS: usize = 64;
#[cfg(any(target_os = "linux", all(unix, test)))]
const FD_CACHE_MAX_INDEXED_PREFIXES: usize = 12;

#[cfg(any(target_os = "linux", all(unix, test)))]
#[inline]
fn fd_cache_volume_hash_and_slot(volume: &str) -> (u64, u8) {
    let hash = xxhash_rust::xxh3::xxh3_64(volume.as_bytes());
    (hash, (hash as usize & (FD_CACHE_VOLUME_FILTER_SLOTS - 1)) as u8)
}

#[cfg(any(target_os = "linux", all(unix, test)))]
#[inline]
fn fd_cache_hash_and_quad_slots(volume_hash: u64, text: &str, slots: usize) -> (u64, [u16; 4]) {
    let h = xxhash_rust::xxh3::xxh3_64_with_seed(text.as_bytes(), volume_hash);
    let mask = (slots - 1) as u16;
    (
        h,
        [
            (h as u16) & mask,
            ((h >> 16) as u16) & mask,
            ((h >> 32) as u16) & mask,
            ((h >> 48) as u16) & mask,
        ],
    )
}

#[cfg(any(target_os = "linux", all(unix, test)))]
type FdTrackerEntryList = Vec<(u64, Arc<FdKey>, std::sync::Weak<CachedFdEntry>)>;

/// Tracks active descriptors and their volume/prefix hashes so unmatched
/// `invalidate_under`, `invalidate_volume`, and `invalidate_exact` calls return
/// without scanning `moka` or waking the background maintenance task.
///
/// Memory-ordering invariant:
/// - `CachedFdEntry::new` increments all volume/exact/prefix counters and then,
///   while holding `entry_shards[entry_shard]`, executes
///   `live_entries.fetch_add(1, Ordering::SeqCst)` before pushing the entry into
///   `entry_shards`. No thread can discover or retire the entry before it is counted.
/// - `insert_if_fresh` rechecks `generation.load(Ordering::SeqCst)` after
///   `CachedFdEntry::new` (`live_entries++`) and before publishing the entry into
///   `moka`, retiring and aborting on mismatch.
/// - Every `invalidate_*` bumps `generation.fetch_add(1, Ordering::SeqCst)` and then
///   calls `may_match_*`, which executes `live_entries.load(Ordering::SeqCst)` as its
///   first load. This Dekker `SeqCst` pair guarantees that an invalidation and a
///   concurrent `insert_if_fresh` cannot both miss each other.
///
/// Lock acquisition order:
/// 1. `invalidation_locks[i]` (outermost per-key shard lock, serializes cache insert vs removal)
/// 2. `CachedFdEntry::state` (per-entry RwLock)
/// 3. `prefix_shards[i]` and `entry_shards[i]` (leaf locks, acquired inside `CachedFdEntry::new` and `CachedFdLiveState::drop`)
///
/// `pending_invalidations` is an independent leaf lock and is never held while
/// acquiring `invalidation_locks`, `state`, `prefix_shards`, or `entry_shards`.
#[cfg(any(target_os = "linux", all(unix, test)))]
struct FdCacheTracker {
    live_entries: std::sync::atomic::AtomicUsize,
    next_entry_id: std::sync::atomic::AtomicU64,
    has_pending_invalidations: AtomicBool,
    idle: AtomicBool,
    invalidation_locks: [parking_lot::Mutex<()>; FD_CACHE_PREFIX_SHARDS],
    pending_invalidations: parking_lot::Mutex<Vec<(Arc<FdKey>, std::sync::Weak<CachedFdEntry>)>>,
    volume_counts: [std::sync::atomic::AtomicU32; FD_CACHE_VOLUME_FILTER_SLOTS],
    unindexed_counts: [std::sync::atomic::AtomicU32; FD_CACHE_VOLUME_FILTER_SLOTS],
    exact_counts: [std::sync::atomic::AtomicU32; FD_CACHE_EXACT_FILTER_SLOTS],
    prefix_counts: [std::sync::atomic::AtomicU32; FD_CACHE_PREFIX_FILTER_SLOTS],
    prefix_shards: [parking_lot::Mutex<Vec<(u64, usize)>>; FD_CACHE_PREFIX_SHARDS],
    entry_shards: [parking_lot::Mutex<FdTrackerEntryList>; FD_CACHE_PREFIX_SHARDS],
}

#[cfg(any(target_os = "linux", all(unix, test)))]
impl FdCacheTracker {
    fn new() -> Self {
        Self {
            live_entries: std::sync::atomic::AtomicUsize::new(0),
            next_entry_id: std::sync::atomic::AtomicU64::new(1),
            has_pending_invalidations: AtomicBool::new(false),
            idle: AtomicBool::new(false),
            invalidation_locks: std::array::from_fn(|_| parking_lot::Mutex::new(())),
            pending_invalidations: parking_lot::Mutex::new(Vec::new()),
            volume_counts: std::array::from_fn(|_| std::sync::atomic::AtomicU32::new(0)),
            unindexed_counts: std::array::from_fn(|_| std::sync::atomic::AtomicU32::new(0)),
            exact_counts: std::array::from_fn(|_| std::sync::atomic::AtomicU32::new(0)),
            prefix_counts: std::array::from_fn(|_| std::sync::atomic::AtomicU32::new(0)),
            prefix_shards: std::array::from_fn(|_| parking_lot::Mutex::new(Vec::new())),
            entry_shards: std::array::from_fn(|_| parking_lot::Mutex::new(Vec::new())),
        }
    }

    #[inline]
    fn lock_key(&self, volume: &str, path: &str) -> parking_lot::MutexGuard<'_, ()> {
        let vol_hash = xxhash_rust::xxh3::xxh3_64(volume.as_bytes());
        let h = xxhash_rust::xxh3::xxh3_64_with_seed(path.as_bytes(), vol_hash);
        self.invalidation_locks[(h as usize) & (FD_CACHE_PREFIX_SHARDS - 1)].lock()
    }

    #[inline]
    fn live_entries(&self) -> usize {
        self.live_entries.load(Ordering::SeqCst)
    }

    #[inline]
    fn is_idle_candidate(&self) -> bool {
        self.live_entries.load(Ordering::SeqCst) == 0 && !self.has_pending_invalidations.load(Ordering::SeqCst)
    }

    fn insert_prefix_hash(&self, hash: u64) {
        let mut shard = self.prefix_shards[(hash as usize) & (FD_CACHE_PREFIX_SHARDS - 1)].lock();
        if let Some((_, count)) = shard.iter_mut().find(|(h, _)| *h == hash) {
            *count += 1;
        } else {
            shard.push((hash, 1));
        }
    }

    fn remove_prefix_hash(&self, hash: u64) {
        let mut shard = self.prefix_shards[(hash as usize) & (FD_CACHE_PREFIX_SHARDS - 1)].lock();
        if let Some(pos) = shard.iter().position(|(h, _)| *h == hash) {
            if shard[pos].1 > 1 {
                shard[pos].1 -= 1;
            } else {
                shard.swap_remove(pos);
            }
        }
    }

    #[inline]
    fn has_prefix_hash(&self, hash: u64) -> bool {
        let shard = self.prefix_shards[(hash as usize) & (FD_CACHE_PREFIX_SHARDS - 1)].lock();
        shard.iter().any(|(h, _)| *h == hash)
    }

    fn matching_entries_in_volume(
        &self,
        volume: &str,
        matches: impl Fn(&FdKey) -> bool,
    ) -> Vec<(Arc<FdKey>, Arc<CachedFdEntry>)> {
        let (vol_hash, _) = fd_cache_volume_hash_and_slot(volume);
        let shard = self.entry_shards[(vol_hash as usize) & (FD_CACHE_PREFIX_SHARDS - 1)].lock();
        let mut out = Vec::new();
        for (_, key, weak) in shard.iter() {
            if matches(key)
                && let Some(cached) = weak.upgrade()
            {
                out.push((Arc::clone(key), cached));
            }
        }
        out
    }

    fn all_live_entries(&self) -> Vec<Arc<CachedFdEntry>> {
        let mut out = Vec::new();
        for shard in &self.entry_shards {
            let guard = shard.lock();
            for (_, _, weak) in guard.iter() {
                if let Some(cached) = weak.upgrade() {
                    out.push(cached);
                }
            }
        }
        out
    }

    #[inline]
    fn may_match_volume(&self, volume: &str) -> bool {
        if self.live_entries.load(Ordering::SeqCst) == 0 {
            return false;
        }
        let (_, vol_slot) = fd_cache_volume_hash_and_slot(volume);
        self.volume_counts[usize::from(vol_slot)].load(Ordering::Acquire) != 0
    }

    #[inline]
    fn may_match_exact(&self, volume: &str, path: &str) -> bool {
        if self.live_entries.load(Ordering::SeqCst) == 0 {
            return false;
        }
        let (vol_hash, vol_slot) = fd_cache_volume_hash_and_slot(volume);
        if self.volume_counts[usize::from(vol_slot)].load(Ordering::Acquire) == 0 {
            return false;
        }
        let (hash, [s0, s1, s2, s3]) = fd_cache_hash_and_quad_slots(vol_hash, path, FD_CACHE_EXACT_FILTER_SLOTS);
        if self.exact_counts[usize::from(s0)].load(Ordering::Acquire) == 0
            || self.exact_counts[usize::from(s1)].load(Ordering::Acquire) == 0
            || self.exact_counts[usize::from(s2)].load(Ordering::Acquire) == 0
            || self.exact_counts[usize::from(s3)].load(Ordering::Acquire) == 0
        {
            return false;
        }
        self.unindexed_counts[usize::from(vol_slot)].load(Ordering::Acquire) != 0 || self.has_prefix_hash(hash)
    }

    #[inline]
    fn may_match_prefix(&self, volume: &str, prefix: &str) -> bool {
        if self.live_entries.load(Ordering::SeqCst) == 0 {
            return false;
        }
        let (vol_hash, vol_slot) = fd_cache_volume_hash_and_slot(volume);
        if self.volume_counts[usize::from(vol_slot)].load(Ordering::Acquire) == 0 {
            return false;
        }
        if self.unindexed_counts[usize::from(vol_slot)].load(Ordering::Acquire) != 0 {
            return true;
        }
        let (hash, [s0, s1, s2, s3]) = fd_cache_hash_and_quad_slots(vol_hash, prefix, FD_CACHE_PREFIX_FILTER_SLOTS);
        self.prefix_counts[usize::from(s0)].load(Ordering::Acquire) != 0
            && self.prefix_counts[usize::from(s1)].load(Ordering::Acquire) != 0
            && self.prefix_counts[usize::from(s2)].load(Ordering::Acquire) != 0
            && self.prefix_counts[usize::from(s3)].load(Ordering::Acquire) != 0
            && self.has_prefix_hash(hash)
    }

    fn enqueue_invalidations(&self, entries: Vec<(Arc<FdKey>, std::sync::Weak<CachedFdEntry>)>) {
        let mut pending = self.pending_invalidations.lock();
        if pending.len() >= (FD_CACHE_CAPACITY as usize).saturating_mul(2) {
            pending.retain(|(_, weak)| weak.strong_count() > 0);
        }
        pending.extend(entries);
        self.has_pending_invalidations.store(true, Ordering::SeqCst);
    }

    fn take_pending_invalidations(&self) -> Vec<(Arc<FdKey>, std::sync::Weak<CachedFdEntry>)> {
        let mut pending = self.pending_invalidations.lock();
        let taken = std::mem::take(&mut *pending);
        self.has_pending_invalidations.store(false, Ordering::SeqCst);
        taken
    }

    fn clear_pending_invalidations(&self) {
        let mut pending = self.pending_invalidations.lock();
        pending.clear();
        self.has_pending_invalidations.store(false, Ordering::SeqCst);
    }
}

#[cfg(any(target_os = "linux", all(unix, test)))]
struct CachedFdLiveState {
    entry: Arc<FdCacheEntry>,
    tracker: Arc<FdCacheTracker>,
    entry_id: u64,
    entry_shard: u8,
    volume_slot: u8,
    prefix_slot_len: u8,
    exact_slots: [u16; 4],
    prefix_hashes: [u64; FD_CACHE_MAX_INDEXED_PREFIXES],
    prefix_slots: [[u16; 4]; FD_CACHE_MAX_INDEXED_PREFIXES],
}

#[cfg(any(target_os = "linux", all(unix, test)))]
impl Drop for CachedFdLiveState {
    fn drop(&mut self) {
        {
            let mut shard = self.tracker.entry_shards[usize::from(self.entry_shard)].lock();
            if let Some(pos) = shard.iter().position(|(id, _, _)| *id == self.entry_id) {
                shard.swap_remove(pos);
            }
        }
        if self.prefix_slot_len == u8::MAX {
            self.tracker.unindexed_counts[usize::from(self.volume_slot)].fetch_sub(1, Ordering::AcqRel);
        } else {
            for i in 0..usize::from(self.prefix_slot_len) {
                for &s in &self.prefix_slots[i] {
                    self.tracker.prefix_counts[usize::from(s)].fetch_sub(1, Ordering::AcqRel);
                }
                self.tracker.remove_prefix_hash(self.prefix_hashes[i]);
            }
        }
        for s in self.exact_slots {
            self.tracker.exact_counts[usize::from(s)].fetch_sub(1, Ordering::AcqRel);
        }
        self.tracker.volume_counts[usize::from(self.volume_slot)].fetch_sub(1, Ordering::AcqRel);
        self.tracker.live_entries.fetch_sub(1, Ordering::SeqCst);
    }
}

#[cfg(any(target_os = "linux", all(unix, test)))]
struct CachedFdEntry {
    active: AtomicBool,
    enqueued_for_removal: AtomicBool,
    state: std::sync::RwLock<Option<CachedFdLiveState>>,
}

#[cfg(any(target_os = "linux", all(unix, test)))]
impl CachedFdEntry {
    fn new(tracker: Arc<FdCacheTracker>, key: &FdKey, entry: Arc<FdCacheEntry>) -> Arc<Self> {
        let (vol_hash, volume_slot) = fd_cache_volume_hash_and_slot(&key.volume);
        let entry_shard = (vol_hash as usize) & (FD_CACHE_PREFIX_SHARDS - 1);
        let entry_id = tracker.next_entry_id.fetch_add(1, Ordering::Relaxed);
        let (_, exact_slots) = fd_cache_hash_and_quad_slots(vol_hash, &key.path, FD_CACHE_EXACT_FILTER_SLOTS);
        let mut prefix_hashes = [0u64; FD_CACHE_MAX_INDEXED_PREFIXES];
        let mut prefix_slots = [[0u16; 4]; FD_CACHE_MAX_INDEXED_PREFIXES];
        let mut prefix_slot_len = 0usize;
        let mut overflowed = false;

        for (idx, byte) in key.path.bytes().enumerate() {
            if byte == b'/' {
                if prefix_slot_len == FD_CACHE_MAX_INDEXED_PREFIXES {
                    overflowed = true;
                    break;
                }
                let (h, slots) = fd_cache_hash_and_quad_slots(vol_hash, &key.path[..idx], FD_CACHE_PREFIX_FILTER_SLOTS);
                prefix_hashes[prefix_slot_len] = h;
                prefix_slots[prefix_slot_len] = slots;
                prefix_slot_len += 1;
            }
        }
        if !overflowed {
            if prefix_slot_len == FD_CACHE_MAX_INDEXED_PREFIXES {
                overflowed = true;
            } else {
                let (h, slots) = fd_cache_hash_and_quad_slots(vol_hash, &key.path, FD_CACHE_PREFIX_FILTER_SLOTS);
                prefix_hashes[prefix_slot_len] = h;
                prefix_slots[prefix_slot_len] = slots;
                prefix_slot_len += 1;
            }
        }

        tracker.volume_counts[usize::from(volume_slot)].fetch_add(1, Ordering::AcqRel);
        for s in exact_slots {
            tracker.exact_counts[usize::from(s)].fetch_add(1, Ordering::AcqRel);
        }
        let encoded_len = if overflowed {
            tracker.unindexed_counts[usize::from(volume_slot)].fetch_add(1, Ordering::AcqRel);
            u8::MAX
        } else {
            for i in 0..prefix_slot_len {
                tracker.insert_prefix_hash(prefix_hashes[i]);
                for &s in &prefix_slots[i] {
                    tracker.prefix_counts[usize::from(s)].fetch_add(1, Ordering::AcqRel);
                }
            }
            prefix_slot_len as u8
        };

        let tracker_for_state = Arc::clone(&tracker);
        let cached = Arc::new(Self {
            active: AtomicBool::new(true),
            enqueued_for_removal: AtomicBool::new(false),
            state: std::sync::RwLock::new(Some(CachedFdLiveState {
                entry,
                tracker: tracker_for_state,
                entry_id,
                entry_shard: entry_shard as u8,
                volume_slot,
                prefix_slot_len: encoded_len,
                exact_slots,
                prefix_hashes,
                prefix_slots,
            })),
        });
        {
            let mut shard = tracker.entry_shards[entry_shard].lock();
            // Count the entry before publishing it to `entry_shards` so no thread
            // can discover and retire it before `live_entries` is incremented.
            // Pairs with `live_entries.load(Ordering::SeqCst)` in `may_match_*`.
            tracker.live_entries.fetch_add(1, Ordering::SeqCst);
            shard.push((entry_id, Arc::new(key.clone()), Arc::downgrade(&cached)));
        }

        cached
    }

    #[inline]
    fn get_entry(&self) -> Option<Arc<FdCacheEntry>> {
        if !self.active.load(Ordering::Acquire) {
            return None;
        }
        let guard = self.state.read().unwrap_or_else(|e| e.into_inner());
        let live = guard.as_ref()?;
        (!live.entry.invalidated.load(Ordering::Acquire)).then(|| Arc::clone(&live.entry))
    }

    fn mark_invalidated(&self) {
        self.active.store(false, Ordering::Release);
        if let Some(live) = self.state.read().unwrap_or_else(|e| e.into_inner()).as_ref() {
            live.entry.invalidated.store(true, Ordering::Release);
        }
    }

    fn retire(&self) {
        self.active.store(false, Ordering::Release);
        let live = self.state.write().unwrap_or_else(|e| e.into_inner()).take();
        if let Some(live) = live {
            live.entry.invalidated.store(true, Ordering::Release);
        }
    }
}

/// Per-disk cache of open descriptors for io_uring reads (backlog#1145).
///
/// Why this exists: both `pread_uring` and the native O_DIRECT path used to open
/// the file on the blocking pool for every read, so each read paid a
/// `spawn_blocking` round trip — the very thread hop io_uring exists to avoid.
/// Measured on a 16-core host with a 4-shard driver, removing that hop is worth
/// +36% to +180% IOPS and 3-5x better p999.
///
/// Why it is safe to cache a *part file* descriptor:
/// - only `<object>/<data_dir>/part.N` reaches this backend's `pread_bytes`;
///   `xl.meta` (the one path replaced in place) is read through `read_all` /
///   `read_metadata` and never gets here;
/// - part files are never rewritten in place — a replacement is always
///   write-new-tmp then `rename`, which swaps the inode, so a cached descriptor
///   can never observe a torn shard.
///
/// Why invalidation is nevertheless REQUIRED: heal reuses the existing version's
/// `data_dir` and renames a reconstructed shard onto the *same* part path. A
/// cached descriptor would keep serving the pre-heal (corrupt) inode, defeating
/// the heal and eroding read quorum. `delete` likewise unlinks the part while a
/// cached descriptor would keep the inode readable.
///
/// Backed by `moka`, already a dependency: its `get` is sharded rather than
/// behind one mutex (this cache is touched on every read, at >300k IOPS), and it
/// evicts by TinyLFU instead of arbitrarily. `time_to_live` supplies the backstop
/// TTL should a future mutation path forget to invalidate; `max_capacity` bounds
/// this cache's share of `RLIMIT_NOFILE`. Eviction drops the `Arc<File>`, closing
/// the descriptor once no in-flight read still holds it.
#[cfg(any(target_os = "linux", all(unix, test)))]
struct FdCache {
    cache: moka::sync::Cache<FdKey, Arc<CachedFdEntry>>,
    tracker: Arc<FdCacheTracker>,
    // The only sender belongs to this cache. Dropping it lets the worker finish
    // maintenance and release its cache clone without retaining the backend.
    maintenance_tx: tokio::sync::watch::Sender<()>,
    maintenance_task: std::sync::OnceLock<tokio::task::JoinHandle<()>>,
    /// Bumped by every invalidation. A miss-path open snapshots this before it
    /// opens and refuses to insert if it moved, so an fd opened before a
    /// heal/delete commit can never be resurrected into the cache after the
    /// commit's invalidation ran (open-then-insert race, rustfs/backlog#1176).
    generation: std::sync::atomic::AtomicU64,
}

#[cfg(any(target_os = "linux", all(unix, test)))]
impl Drop for FdCache {
    fn drop(&mut self) {
        self.tracker.clear_pending_invalidations();
        for cached in self.tracker.all_live_entries() {
            cached.retire();
        }
        self.cache.invalidate_all();
        self.cache.run_pending_tasks();
    }
}

#[cfg(any(target_os = "linux", all(unix, test)))]
impl FdCache {
    fn new() -> Self {
        Self::with_ttl(FD_CACHE_TTL)
    }

    /// Build a cache with an explicit TTL backstop. Production goes through
    /// `new` (`FD_CACHE_TTL`); tests inject a short TTL to exercise the backstop
    /// eviction (rustfs/backlog#1180) without a multi-second wait.
    fn with_ttl(ttl: std::time::Duration) -> Self {
        let (maintenance_tx, _) = tokio::sync::watch::channel(());
        Self {
            cache: moka::sync::Cache::builder()
                .max_capacity(FD_CACHE_CAPACITY)
                .time_to_live(ttl)
                .eviction_listener(|_key, cached: Arc<CachedFdEntry>, cause| {
                    if !matches!(cause, moka::notification::RemovalCause::Explicit) {
                        cached.retire();
                    }
                })
                .build(),
            tracker: Arc::new(FdCacheTracker::new()),
            maintenance_tx,
            maintenance_task: std::sync::OnceLock::new(),
            generation: std::sync::atomic::AtomicU64::new(0),
        }
    }

    fn ensure_maintenance_task(&self) {
        self.maintenance_task.get_or_init(|| {
            let cache = self.cache.clone();
            let tracker = Arc::clone(&self.tracker);
            let mut notifications = self.maintenance_tx.subscribe();
            // Invalidation runs on the disk API's Tokio runtime. Starting lazily
            // keeps construction runtime-independent and idle caches task-free.
            tokio::spawn(async move {
                let mut interval = tokio::time::interval_at(
                    tokio::time::Instant::now() + FD_CACHE_MAINTENANCE_INTERVAL,
                    FD_CACHE_MAINTENANCE_INTERVAL,
                );
                interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                loop {
                    let stopping = if tracker.is_idle_candidate() {
                        tracker.idle.store(true, Ordering::SeqCst);
                        if tracker.is_idle_candidate() {
                            let res = notifications.changed().await.is_err();
                            tracker.idle.store(false, Ordering::SeqCst);
                            interval.reset();
                            res
                        } else {
                            tracker.idle.store(false, Ordering::SeqCst);
                            tokio::select! {
                                changed = notifications.changed() => changed.is_err(),
                                _ = interval.tick() => false,
                            }
                        }
                    } else {
                        tokio::select! {
                            changed = notifications.changed() => changed.is_err(),
                            _ = interval.tick() => false,
                        }
                    };
                    if stopping {
                        tracker.clear_pending_invalidations();
                        let live = tracker.all_live_entries();
                        cache.invalidate_all();
                        cache.run_pending_tasks();
                        for cached in live {
                            cached.retire();
                        }
                        break;
                    }
                    let pending = tracker.take_pending_invalidations();
                    let mut retired_entries = Vec::with_capacity(pending.len());
                    for (key, weak_entry) in pending {
                        let Some(invalidated_entry) = weak_entry.upgrade() else {
                            continue;
                        };
                        {
                            let _guard = tracker.lock_key(&key.volume, &key.path);
                            if cache
                                .get(key.as_ref())
                                .is_some_and(|current| Arc::ptr_eq(&current, &invalidated_entry))
                            {
                                cache.invalidate(key.as_ref());
                            }
                        }
                        retired_entries.push(invalidated_entry);
                    }
                    cache.run_pending_tasks();
                    for entry in retired_entries {
                        entry.retire();
                    }
                }
            })
        });
    }

    fn schedule_maintenance(&self) {
        self.ensure_maintenance_task();
        self.maintenance_tx.send_replace(());
    }

    fn activate_maintenance(&self) {
        if self.maintenance_task.get().is_none() {
            self.ensure_maintenance_task();
        }
        if self.tracker.idle.load(Ordering::SeqCst) {
            self.maintenance_tx.send_replace(());
        }
    }

    fn invalidate_matching(&self, volume: &str, matches: impl Fn(&FdKey) -> bool) {
        for lock in &self.tracker.invalidation_locks {
            drop(lock.lock());
        }
        let matched = self.tracker.matching_entries_in_volume(volume, matches);
        let mut newly_invalidated = Vec::with_capacity(matched.len());
        for (key, cached) in matched {
            cached.mark_invalidated();
            if !cached.enqueued_for_removal.swap(true, Ordering::AcqRel) {
                newly_invalidated.push((key, Arc::downgrade(&cached)));
            }
        }
        if !newly_invalidated.is_empty() {
            self.tracker.enqueue_invalidations(newly_invalidated);
            self.schedule_maintenance();
        }
    }

    async fn get(&self, key: &FdKey) -> Option<Arc<FdCacheEntry>> {
        self.cache.get(key).and_then(|cached| cached.get_entry())
    }

    /// Current invalidation generation, snapshotted by the miss path before it
    /// opens a descriptor (rustfs/backlog#1176).
    fn generation(&self) -> u64 {
        self.generation.load(Ordering::SeqCst)
    }

    /// Insert a freshly-opened descriptor only if no invalidation happened since
    /// it was opened (rustfs/backlog#1176). An invalidate that ran during the
    /// open bumped the generation, so a stale pre-heal/pre-delete inode is never
    /// cached. The post-insert re-check closes the tiny window where an
    /// invalidate races the insert itself, by removing the entry we just added.
    async fn insert_if_fresh(&self, key: FdKey, entry: Arc<FdCacheEntry>, gen_at_open: u64) {
        if self.generation.load(Ordering::SeqCst) != gen_at_open {
            return;
        }
        let cached = {
            let _guard = self.tracker.lock_key(&key.volume, &key.path);
            if self.generation.load(Ordering::SeqCst) != gen_at_open {
                return;
            }
            let cached = CachedFdEntry::new(Arc::clone(&self.tracker), &key, entry);
            // Dekker partner: must stay after `CachedFdEntry::new` (`live_entries++`)
            // and before `previous.retire()` / `self.cache.insert`.
            if self.generation.load(Ordering::SeqCst) != gen_at_open {
                cached.retire();
                return;
            }
            if let Some(previous) = self.cache.get(&key) {
                previous.retire();
            }
            self.cache.insert(key.clone(), Arc::clone(&cached));
            if self.generation.load(Ordering::SeqCst) != gen_at_open {
                cached.retire();
                self.cache.invalidate(&key);
                return;
            }
            cached
        };
        self.activate_maintenance();
        if self.generation.load(Ordering::SeqCst) != gen_at_open {
            cached.retire();
            let _guard = self.tracker.lock_key(&key.volume, &key.path);
            if self.cache.get(&key).is_some_and(|current| Arc::ptr_eq(&current, &cached)) {
                self.cache.invalidate(&key);
            }
        }
    }

    /// Drop both buffered and direct-mode descriptors for exactly this path.
    /// Once awaited, both variants have been invalidated; the two operations
    /// are not an atomic pair. Unlike a predicate, this adds no later-read cost.
    async fn invalidate_exact(&self, volume: &str, path: &str) {
        // Bump BEFORE the moka invalidation so a concurrent miss-path insert
        // that snapshotted the old generation is refused (rustfs/backlog#1176).
        self.generation.fetch_add(1, Ordering::SeqCst);
        if !self.tracker.may_match_exact(volume, path) {
            return;
        }
        let mut key = FdKey {
            volume: volume.to_owned(),
            path: path.to_owned(),
            direct: false,
        };
        let mut removed_any = false;
        {
            let _guard = self.tracker.lock_key(volume, path);
            if let Some(cached) = self.cache.get(&key) {
                cached.retire();
                removed_any = true;
            }
            self.cache.invalidate(&key);
            key.direct = true;
            if let Some(cached) = self.cache.get(&key) {
                cached.retire();
                removed_any = true;
            }
            self.cache.invalidate(&key);
        }
        if removed_any {
            self.schedule_maintenance();
        }
    }

    /// Drop every descriptor for `volume` whose path is `prefix` or lies under it.
    /// A component-boundary check keeps `a/b` from invalidating `a/bc`.
    ///
    /// Mark matching entries immediately so reads reject them while maintenance
    /// removes them. The scan borrows its paths and retains no invalidation
    /// closures when the cache is empty or idle.
    fn invalidate_under(&self, volume: &str, prefix: &str) {
        // Bump before scanning the cache so a concurrent miss-path insert
        // that snapshotted the old generation is refused (rustfs/backlog#1176).
        self.generation.fetch_add(1, Ordering::SeqCst);
        let prefix = prefix.trim_end_matches('/');
        if !self.tracker.may_match_prefix(volume, prefix) {
            return;
        }
        self.invalidate_matching(volume, |k| {
            k.volume == volume && (k.path == prefix || k.path.strip_prefix(prefix).is_some_and(|r| r.starts_with('/')))
        });
    }

    /// Drop every descriptor for `volume` — the whole bucket is gone
    /// (rustfs/backlog#1177).
    fn invalidate_volume(&self, volume: &str) {
        self.generation.fetch_add(1, Ordering::SeqCst);
        if !self.tracker.may_match_volume(volume) {
            return;
        }
        self.invalidate_matching(volume, |k| k.volume == volume);
    }

    /// Drop ALL descriptors — this disk instance is being retired
    /// (rustfs/backlog#1177).
    fn clear(&self) {
        self.generation.fetch_add(1, Ordering::SeqCst);
        for lock in &self.tracker.invalidation_locks {
            drop(lock.lock());
        }
        let mut had_entries = self.tracker.live_entries() != 0 || self.tracker.has_pending_invalidations.load(Ordering::SeqCst);
        self.tracker.clear_pending_invalidations();
        let live = self.tracker.all_live_entries();
        if !live.is_empty() {
            had_entries = true;
        }
        self.cache.invalidate_all();
        self.cache.run_pending_tasks();
        for cached in live {
            cached.retire();
        }
        if had_entries || self.maintenance_task.get().is_some() {
            self.schedule_maintenance();
        }
    }

    /// Unconditional insert. Production reads go through `insert_if_fresh` (the
    /// generation guard, rustfs/backlog#1176); this bare primitive is only for
    /// tests that drive the cache directly.
    #[cfg(test)]
    async fn insert(&self, key: FdKey, file: Arc<std::fs::File>) {
        let len = file.metadata().map(|metadata| metadata.len()).unwrap_or_default();
        let entry = Arc::new(FdCacheEntry {
            file,
            len,
            invalidated: AtomicBool::new(false),
        });
        {
            let _guard = self.tracker.lock_key(&key.volume, &key.path);
            if let Some(previous) = self.cache.get(&key) {
                previous.retire();
            }
            let cached = CachedFdEntry::new(Arc::clone(&self.tracker), &key, entry);
            self.cache.insert(key, cached);
        }
        self.activate_maintenance();
    }

    #[cfg(test)]
    async fn entry_count(&self) -> u64 {
        self.cache.run_pending_tasks();
        self.cache.entry_count()
    }
}

#[cfg(target_os = "linux")]
struct UringReadOwner {
    _resource_unit: Option<ResourceIoUnit>,
    _mount_lease: Option<Arc<std::fs::File>>,
    _memory: Option<Arc<super::io_admission::memory::Reservation>>,
}

#[cfg(target_os = "linux")]
struct UringReadBuffer {
    // Free the entire native allocation before refunding its shared receipt.
    bytes: Vec<u8>,
    memory: Option<Arc<super::io_admission::memory::Reservation>>,
}

#[cfg(target_os = "linux")]
impl UringReadBuffer {
    fn into_bytes(self) -> Bytes {
        if self.memory.is_some() {
            Bytes::from_owner(self)
        } else {
            Bytes::from(self.bytes)
        }
    }
}

#[cfg(target_os = "linux")]
impl AsRef<[u8]> for UringReadBuffer {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

#[cfg(target_os = "linux")]
type BudgetedUringDriver = uring_driver_budget::BudgetedDriver<rustfs_uring::OwnedUringDriver<UringReadOwner>>;

/// Runtime-probed io_uring read backend (backlog#1104).
///
/// Wraps a [`StdBackend`] for everything except positioned reads, which go
/// through rustfs-uring's cancel-safe `UringDriver`. Constructed only when
/// `RUSTFS_IO_URING_READ_ENABLE` is set AND the per-disk probe succeeds; on any
/// per-read driver error a read falls back to the inner `StdBackend`, so
/// behavior never regresses. The read preamble (path resolution, access checks,
/// bounds) mirrors `StdBackend::pread_bytes` exactly — only the raw byte read
/// differs.
#[cfg(target_os = "linux")]
pub(crate) struct UringBackend {
    root: PathBuf,
    /// Per-operation logical read cap, excluding direct padding, concurrent
    /// requests and the full assembled/returned application result.
    read_chunk_size: uring_read_chunks::ReadChunkSize,
    /// Caches `root.display().to_string()` for the metric `"root"` label. `root`
    /// never changes after construction, so formatting the `Path` on every
    /// fallback emission is pure waste (rustfs/backlog#1185).
    root_label: String,
    inner: StdBackend,
    /// Wrapped in `ManuallyDrop` so `Drop` can move the (last) `Arc` onto a
    /// blocking thread: `UringDriver`'s own `Drop` joins its driver threads and
    /// can block up to the bounded-drain timeout on a hung disk, which must never
    /// run on a tokio worker during disk reconnect/shutdown (backlog#1170).
    /// `ManuallyDrop` derefs transparently, so read call sites are unchanged.
    driver: std::mem::ManuallyDrop<Arc<BudgetedUringDriver>>,
    /// Optional process-wide result/fallback reservation. The receipt is
    /// attached to returned `Bytes`, so retained result clones keep the budget
    /// charged instead of releasing it when the read future completes.
    result_budget: uring_result_budget::ProcessResultBudget,
    /// Runtime degradation latch (backlog#1101). Starts `true`; once a read
    /// returns a restriction-class errno (io_uring became unusable on this
    /// disk), it is set `false` and all further reads go straight to
    /// `StdBackend` — no more per-read io_uring attempts. Mirrors
    /// [`DirectIoReadState::supported`].
    active: std::sync::atomic::AtomicBool,
    fallback_logged: std::sync::atomic::AtomicBool,
    /// Per-disk O_DIRECT+io_uring state (backlog#1102). `supported` starts
    /// `true`; it latches `false` the first time the filesystem refuses
    /// O_DIRECT, after which O_DIRECT-eligible reads use `StdBackend`'s aligned
    /// path instead of retrying. `align` caches the probed device alignment so
    /// the `statx` probe runs at most once per disk. Independent of `active`:
    /// `active` gates io_uring as a whole, this gates only the native O_DIRECT
    /// read shape.
    direct_uring: DirectIoReadState,
    /// Count of reads that completed through the native io_uring + O_DIRECT path
    /// (`pread_uring_direct`) on this disk (rustfs/backlog#1213). Incremented only
    /// on success, so a value `> 0` is proof the native path actually executed
    /// rather than silently degrading to the StdBackend fallback. Tests assert on
    /// it to avoid a vacuous pass on filesystems that reject O_DIRECT; it also
    /// gives a gray release a positive signal that the O_DIRECT tier is serving
    /// reads instead of only ever counting fallbacks.
    native_direct_reads: std::sync::atomic::AtomicU64,
    /// Per-disk descriptor cache (backlog#1145). `None` when
    /// `RUSTFS_IO_URING_FD_CACHE` is off, which restores the open-per-read path.
    fd_cache: Option<FdCache>,
}

/// Disks whose io_uring probe failed, so `UringBackend::try_new` can skip
/// re-probing them on reconnect (per-disk probe cache, backlog#1101). A probe
/// creates a ring and spawns a driver thread; caching the negative result
/// avoids repeating that on every `LocalDisk` reconstruction of a disk that
/// does not support io_uring.
#[cfg(target_os = "linux")]
static URING_UNSUPPORTED_DISKS: std::sync::LazyLock<std::sync::Mutex<std::collections::HashSet<PathBuf>>> =
    std::sync::LazyLock::new(|| std::sync::Mutex::new(std::collections::HashSet::new()));

/// True when a runtime io_uring read error means the io_uring SUBSYSTEM is
/// unusable on this disk (→ latch off), as opposed to a per-read/file error
/// `StdBackend` would hit too (backlog#1101, narrowed in #1171). Data errors
/// (EIO), missing files, and parameter errors do NOT latch.
///
/// Deliberately narrower than the probe-time restriction class (C7 in the driver
/// warns the two must not be conflated): EACCES/EPERM at read time on an
/// already-open fd are usually per-file (an LSM hooks security_file_permission on
/// every read), and StdBackend would hit the same denial, so EACCES does NOT
/// latch the whole disk. EPERM is kept because a seccomp/LSM policy applied after
/// startup blocks io_uring_enter subsystem-wide. EOPNOTSUPP is classified
/// per-path by the caller (O_DIRECT shape vs subsystem), so it is not latched
/// here.
#[cfg(target_os = "linux")]
fn is_io_uring_unsupported(err: &std::io::Error) -> bool {
    matches!(err.raw_os_error(), Some(libc::ENOSYS) | Some(libc::EPERM))
}

/// Resolve `volume`/`path` to the on-disk object path, running the same volume
/// access and path-length checks `StdBackend::pread_bytes` does before opening
/// (backlog#1102/#1145).
///
/// Blocking (`access_std` stats the volume dir), so it is called inside the
/// `spawn_blocking` closures of both io_uring read paths. It is the one piece
/// they genuinely share; each caller opens the returned path its own way
/// (buffered vs `O_DIRECT`) and maps the error into its own type.
#[cfg(target_os = "linux")]
fn resolve_uring_object_path(root: &Path, mount_lease: Option<&std::fs::File>, volume: &str, path: &str) -> Result<PathBuf> {
    let (volume_dir, file_path) = local_disk_bucket_and_object_path_with_mount_lease(root, mount_lease, volume, path)?;
    if !skip_access_checks(volume) {
        crate::disk::fs::access_std(&volume_dir)
            .map_err(|e| DiskError::from(to_access_error(e, DiskError::VolumeAccessDenied)))?;
    }
    check_path_length(file_path.to_string_lossy().as_ref())?;
    Ok(file_path)
}

#[cfg(target_os = "linux")]
impl std::fmt::Debug for UringBackend {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UringBackend")
            .field("root", &self.root)
            .finish_non_exhaustive()
    }
}

#[cfg(target_os = "linux")]
impl Drop for UringBackend {
    fn drop(&mut self) {
        // Take the driver Arc out and, if we are on a tokio runtime, drop it on a
        // blocking thread. `UringDriver::Drop` sends Shutdown and joins each
        // driver thread; on a hung disk that join can block up to the bounded
        // drain timeout, which must not stall a runtime worker during disk
        // reconnect/shutdown (backlog#1170). Off-runtime (tests, plain threads) a
        // synchronous join is fine.
        // SAFETY: `ManuallyDrop::take` runs exactly once, here in `Drop`, and the
        // field is never used again.
        #[allow(unsafe_code)]
        let driver = unsafe { std::mem::ManuallyDrop::take(&mut self.driver) };
        match tokio::runtime::Handle::try_current() {
            Ok(handle) => {
                handle.spawn_blocking(move || drop(driver));
            }
            Err(_) => drop(driver),
        }
    }
}

#[cfg(target_os = "linux")]
impl UringBackend {
    /// Probe io_uring on `root`; `Some(backend)` if usable, `None` to fall back
    /// to `StdBackend`. A restricted-environment errno degrades quietly; an
    /// unexpected errno is surfaced as a warning (both still fall back).
    pub(crate) async fn try_new(root: PathBuf) -> Option<Self> {
        let budget = URING_DRIVER_THREAD_BUDGET.as_ref()?;
        let read_budget = URING_READ_BUDGET.as_ref()?;
        let result_budget = URING_RESULT_BUDGET.as_ref()?;
        let read_chunk_size = (*URING_READ_CHUNK_SIZE)?;
        Self::try_new_with_budgets_and_read_chunk_size(
            root,
            get_io_uring_shards(),
            budget,
            read_budget,
            result_budget,
            read_chunk_size,
        )
        .await
    }

    #[cfg(test)]
    async fn try_new_with_budgets(
        root: PathBuf,
        shards: usize,
        budget: &uring_driver_budget::DriverThreadBudget,
        read_budget: &uring_read_budget::DriverReadBudget,
    ) -> Option<Self> {
        let result_budget = URING_RESULT_BUDGET.as_ref()?;
        Self::try_new_with_budgets_and_read_chunk_size(
            root,
            shards,
            budget,
            read_budget,
            result_budget,
            (*URING_READ_CHUNK_SIZE)?,
        )
        .await
    }

    #[cfg(test)]
    async fn try_new_with_read_chunk_size(root: PathBuf, read_chunk_size: uring_read_chunks::ReadChunkSize) -> Option<Self> {
        let budget = URING_DRIVER_THREAD_BUDGET.as_ref()?;
        let read_budget = URING_READ_BUDGET.as_ref()?;
        let result_budget = URING_RESULT_BUDGET.as_ref()?;
        Self::try_new_with_budgets_and_read_chunk_size(
            root,
            get_io_uring_shards(),
            budget,
            read_budget,
            result_budget,
            read_chunk_size,
        )
        .await
    }

    async fn try_new_with_budgets_and_read_chunk_size(
        root: PathBuf,
        shards: usize,
        budget: &uring_driver_budget::DriverThreadBudget,
        read_budget: &uring_read_budget::DriverReadBudget,
        result_budget: &uring_result_budget::ProcessResultBudget,
        read_chunk_size: uring_read_chunks::ReadChunkSize,
    ) -> Option<Self> {
        // Per-disk probe cache: skip a disk already known not to support
        // io_uring (backlog#1101).
        if URING_UNSUPPORTED_DISKS
            .lock()
            .expect("uring probe cache mutex poisoned")
            .contains(&root)
        {
            return None;
        }
        let thread_slots = match budget.try_reserve(shards) {
            Ok(slots) => slots,
            Err(_) => {
                if !URING_DRIVER_BUDGET_EXHAUSTION_LOGGED.swap(true, Ordering::Relaxed) {
                    warn!(
                        event = EVENT_DISK_LOCAL_URING_DRIVER_BUDGET,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
                        state = "capacity_unavailable",
                        requested_shards = shards,
                        "io_uring driver thread budget exhausted; using StdBackend"
                    );
                }
                // Capacity can return after another driver retires. This is not
                // an io_uring restriction and must not enter the negative cache.
                return None;
            }
        };
        // Only the driver probe is detached into blocking work. `root` may be
        // rooted at a mount-lease fd owned by LocalDisk::new; keep all path-based
        // backend construction in this future so cancellation cannot outlive it.
        let read_budget = read_budget.clone();
        let probe = uring_probe::run(move || {
            read_budget
                .start_driver::<UringReadOwner>(URING_QUEUE_DEPTH, shards)
                .map(|driver| uring_driver_budget::BudgetedDriver::new(driver, thread_slots))
        })
        .await
        .unwrap_or_else(|error| Err(rustfs_uring::ProbeFailure::Setup(error)));
        match probe {
            Ok(driver) => {
                info!(
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
                    root = %root.display(),
                    shards,
                    "io_uring read backend enabled"
                );
                // Gate the fd cache on RLIMIT_NOFILE headroom (rustfs/backlog#1178):
                // 512 fds/disk with a low soft limit and several disks would hit
                // EMFILE. Fall back to open-per-read when the limit is too small.
                let fd_cache = if is_io_uring_fd_cache_enabled() {
                    let nofile = rustix::process::getrlimit(rustix::process::Resource::Nofile);
                    if rlimit_allows_fd_cache(nofile.current) {
                        Some(FdCache::new())
                    } else {
                        warn!(
                            component = LOG_COMPONENT_ECSTORE,
                            subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
                            root = %root.display(),
                            soft = %nofile_limit_label(nofile.current),
                            hard = %nofile_limit_label(nofile.maximum),
                            min_soft = FD_CACHE_MIN_SOFT_NOFILE,
                            "io_uring fd cache disabled: RLIMIT_NOFILE soft limit too low for 512 fds/disk; using open-per-read"
                        );
                        None
                    }
                } else {
                    None
                };
                let driver = Arc::new(driver);
                // Periodically export the driver StatsSnapshot to metrics so a
                // gray release is not flying blind (rustfs/backlog#1172).
                Self::spawn_stats_exporter(&driver, root.clone());
                // Compute the metric label once, before `root` moves into the
                // struct (rustfs/backlog#1185).
                let root_label = root.display().to_string();
                Some(Self {
                    inner: StdBackend::new_without_fd_cache(root.clone()),
                    root,
                    read_chunk_size,
                    root_label,
                    driver: std::mem::ManuallyDrop::new(driver),
                    result_budget: result_budget.clone(),
                    active: std::sync::atomic::AtomicBool::new(true),
                    fallback_logged: std::sync::atomic::AtomicBool::new(false),
                    direct_uring: DirectIoReadState::new(),
                    native_direct_reads: std::sync::atomic::AtomicU64::new(0),
                    fd_cache,
                })
            }
            Err(rustfs_uring::ProbeFailure::Setup(error))
                if error.kind() == std::io::ErrorKind::WouldBlock && error.raw_os_error().is_none() =>
            {
                if !URING_READ_BUDGET_EXHAUSTION_LOGGED.swap(true, Ordering::Relaxed) {
                    warn!(
                        event = EVENT_DISK_LOCAL_URING_READ_BUDGET,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
                        state = "capacity_unavailable",
                        "io_uring shared read budget exhausted; using StdBackend"
                    );
                }
                // This is temporary pool pressure, not a kernel restriction.
                // Construction can retry after retirement releases a reservation.
                None
            }
            Err(err) => {
                if err.is_expected_restriction() {
                    debug!(
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
                        root = %root.display(),
                        error = ?err,
                        "io_uring unavailable (restricted environment); using StdBackend"
                    );
                    // Only a genuine environment restriction is permanently
                    // negative-cached: it will not change without a restart.
                    URING_UNSUPPORTED_DISKS
                        .lock()
                        .expect("uring probe cache mutex poisoned")
                        .insert(root);
                } else {
                    // An unexpected error may be transient (ENOMEM/EMFILE under
                    // startup fd/memory pressure, ring/eventfd setup, a partial
                    // shard start). Do NOT latch the disk off io_uring forever;
                    // fall back for now and let the next LocalDisk reconstruction
                    // (disk reconnect) re-probe (rustfs/backlog#1171).
                    warn!(
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
                        root = %root.display(),
                        error = ?err,
                        "io_uring probe failed unexpectedly; using StdBackend (will re-probe on reconnect)"
                    );
                }
                None
            }
        }
    }

    /// Latch io_uring off for this whole disk, logging the transition once at
    /// warn (rustfs/backlog#1172). Without this the only signal operators ever
    /// see is the startup "backend enabled" line, which stays true on dashboards
    /// even after the first read latched the disk back to StdBackend forever.
    /// `swap` makes the log fire exactly once, on the true -> false edge.
    fn latch_active_off(&self, io_err: &std::io::Error) {
        if self.active.swap(false, Ordering::Relaxed) {
            counter!(METRIC_URING_LATCH_TOTAL, "root" => self.root.display().to_string()).increment(1);
            warn!(
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
                event = EVENT_DISK_LOCAL_URING_LATCH_OFF,
                root = %self.root.display(),
                error = ?io_err,
                "io_uring latched off for this disk; all reads now use StdBackend"
            );
        }
    }

    /// Count an io_uring -> StdBackend read fallback, so a gray release can see
    /// how much traffic is actually on io_uring vs falling back
    /// (rustfs/backlog#1172).
    fn record_uring_fallback(&self) {
        // Clone the cached label (one alloc of a short string) instead of
        // re-formatting the `Path` per read (rustfs/backlog#1185).
        counter!(METRIC_URING_FALLBACK_TOTAL, "root" => self.root_label.clone()).increment(1);
    }

    /// Spawn a low-frequency task that exports the per-disk driver StatsSnapshot
    /// (in-flight, cq_overflow, submit_errors, cancel_already) to metrics so the
    /// gray release has runtime signal (rustfs/backlog#1172). The task holds only
    /// a `Weak` reference, so it never keeps the driver alive; when the last
    /// strong reference is gone it stops on the next tick. Any temporary strong
    /// reference it takes to read stats is dropped on the blocking pool so that,
    /// if it turns out to be the last one, `UringDriver::Drop`'s thread join never
    /// runs on an async worker (rustfs/backlog#1170).
    fn spawn_stats_exporter(driver: &Arc<BudgetedUringDriver>, root: PathBuf) {
        // Export into the caller's runtime after the blocking probe completes;
        // backend construction remains in async LocalDisk::new's task.
        if tokio::runtime::Handle::try_current().is_err() {
            return;
        }
        let weak = Arc::downgrade(driver);
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(URING_STATS_EXPORT_INTERVAL);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                ticker.tick().await;
                let Some(driver) = weak.upgrade() else {
                    break;
                };
                let s = driver.stats();
                tokio::task::spawn_blocking(move || drop(driver));
                // submit_errors is exported once the pinned rustfs-uring is bumped
                // to a release that carries it (rustfs/backlog#1172, #1181).
                let root = root.display().to_string();
                gauge!(METRIC_URING_IN_FLIGHT, "root" => root.clone()).set(s.in_flight as f64);
                gauge!(METRIC_URING_CQ_OVERFLOW, "root" => root.clone()).set(s.cq_overflow as f64);
                gauge!(METRIC_URING_CANCEL_ALREADY, "root" => root).set(s.cancel_already as f64);
            }
        });
    }

    /// Classify an O_DIRECT read-side error and latch the right path off, matching
    /// StdBackend (rustfs/backlog#1171). An O_DIRECT-shape error (EINVAL/EOPNOTSUPP)
    /// latches only the native direct path; a genuine subsystem error latches
    /// io_uring as a whole. Shared by the single-op and chunked read paths so the
    /// classification lives in one place (rustfs/backlog#1174).
    fn classify_direct_read_error(&self, io_err: &std::io::Error) {
        if is_direct_io_unsupported(io_err) {
            // This helper is only ever reached from the READ side: the O_DIRECT
            // `open` in `pread_uring_direct` already succeeded, and an open-time
            // refusal is handled separately as `DirectOpenError::ODirectRefused`
            // before any read is issued. So an EINVAL/EOPNOTSUPP arriving here is
            // a *read-time* error on an fd the kernel accepted for O_DIRECT. That
            // is far more likely an alignment bug in the aligned read path than a
            // filesystem that does not support O_DIRECT -- yet the old code
            // latched the whole disk's native path off with only a once-per-disk
            // debug trace, making a real correctness bug effectively invisible
            // (rustfs/backlog#1214).
            //
            // Diagnostics only: the fallback behaviour is unchanged. The native
            // O_DIRECT path is still latched off and the caller still falls back
            // to StdBackend for this and every future eligible read. We only make
            // the event observable -- a counter plus a once-per-disk `warn!`
            // instead of a silent `debug!` -- so an operator can see an alignment
            // regression rather than a mystery latency/CPU shift from buffered
            // reads.
            counter!(METRIC_URING_DIRECT_READ_EINVAL_TOTAL, "root" => self.root_label.clone()).increment(1);
            if !self.direct_uring.fallback_logged.swap(true, Ordering::Relaxed) {
                warn!(
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
                    root = %self.root.display(),
                    error = ?io_err,
                    "io_uring O_DIRECT read returned EINVAL/EOPNOTSUPP AFTER a successful O_DIRECT open; \
                     this is more likely an alignment bug than an unsupported filesystem. Latching the \
                     native O_DIRECT path off and reading via StdBackend (logged once per disk)"
                );
            }
            self.direct_uring.supported.store(false, Ordering::Relaxed);
        } else if is_io_uring_unsupported(io_err) {
            self.latch_active_off(io_err);
        }
    }

    async fn read_native(
        &self,
        file: Arc<std::fs::File>,
        offset: u64,
        length: usize,
        direct_alignment: Option<usize>,
    ) -> std::io::Result<UringReadBuffer> {
        let memory = current_resource_unit()
            .and_then(|resources| resources.memory_budget())
            .map(|budget| {
                // The pinned driver returns its original Vec, retaining both
                // the aligned region and address-alignment padding after CQE.
                let align = direct_alignment.unwrap_or(1);
                if !align.is_power_of_two() {
                    return Err(std::io::Error::from(ErrorKind::InvalidInput));
                }
                let align_u64 = u64::try_from(align).map_err(|_| ErrorKind::InvalidInput)?;
                let head = usize::try_from(offset % align_u64).map_err(|_| ErrorKind::InvalidInput)?;
                let capacity = head
                    .checked_add(length)
                    .and_then(|size| size.checked_next_multiple_of(align))
                    .and_then(|size| size.checked_add(align - 1))
                    .ok_or(ErrorKind::InvalidInput)?;
                budget.reserve(capacity).map(Arc::new)
            })
            .transpose()?;
        // Only the submitted read owns these leases; the descriptor cache and
        // returned bytes must not retain a physical I/O slot.
        let owner = UringReadOwner {
            _resource_unit: current_resource_unit(),
            _mount_lease: self.inner.mount_lease.clone(),
            _memory: memory.clone(),
        };
        // Declare the handle after its memory receipt so cancellation frees a
        // queued result before refunding the caller's share of the allocation.
        let read = match direct_alignment {
            Some(align) => self.driver.read_at_direct_with_owner(file, offset, length, align, owner),
            None => self.driver.read_at_with_owner(file, offset, length, owner),
        };
        let bytes = read.await?;
        Ok(UringReadBuffer { bytes, memory })
    }

    /// Positioned read via io_uring. Mirrors `StdBackend::pread_bytes`'s
    /// resolution/access/bounds preamble, then reads the range with the driver
    /// (whole-range: the driver resubmits short reads for positioned reads).
    async fn pread_uring(&self, volume: &str, path: &str, offset: usize, length: usize) -> Result<Bytes> {
        let Some(end_offset) = offset.checked_add(length) else {
            return Err(DiskError::FileCorrupt);
        };
        let offset_u64 = u64::try_from(offset).map_err(|_| DiskError::FileCorrupt)?;

        // Descriptor-cache hit: no `open`, no `spawn_blocking`, so the read path
        // never leaves the runtime worker — which is the whole point of io_uring
        // (backlog#1145). The two preamble checks the miss path runs are not
        // silently lost:
        //   * bounds — a file shorter than `end_offset` short-reads, and the
        //     driver only short-reads at EOF (it resubmits otherwise), so the
        //     `bytes.len() != length` check below is exactly the old
        //     `meta.len() < end_offset` check and yields the same `FileCorrupt`;
        //   * volume access — skipped while an entry is live. A disk that became
        //     unreachable keeps serving its already-open descriptors for at most
        //     `FD_CACHE_TTL`, after which the re-open re-runs the check. Disk
        //     health is tracked independently of this per-read probe.
        // The cache handle and its lookup key travel together: `Some` exactly when
        // the fd cache is enabled, so neither use site below re-checks presence.
        let cache_entry = self.fd_cache.as_ref().map(|cache| {
            let key = FdKey {
                volume: volume.to_owned(),
                path: path.to_owned(),
                direct: false,
            };
            (cache, key)
        });
        let cached = match &cache_entry {
            Some((cache, key)) => cache.get(key).await,
            None => None,
        };

        let file = match cached {
            Some(entry) => {
                if entry.len < u64::try_from(end_offset).map_err(|_| DiskError::FileCorrupt)? {
                    return Err(DiskError::FileCorrupt);
                }
                Arc::clone(&entry.file)
            }
            None => {
                // Snapshot the cache generation BEFORE opening (rustfs/backlog#1176):
                // if a heal/delete invalidation runs while this open is in flight,
                // the generation moves and insert_if_fresh refuses to cache the
                // now-stale descriptor.
                let gen_at_open = cache_entry.as_ref().map(|(cache, _)| cache.generation());
                let root = self.root.clone();
                let volume_owned = volume.to_owned();
                let path_owned = path.to_owned();
                let mount_lease = self.inner.mount_lease.clone();
                let (file, len) = spawn_blocking_with_disk_io_permit(None, move || -> Result<(std::fs::File, u64)> {
                    let _mount_lease = mount_lease;
                    let file_path = resolve_uring_object_path(&root, _mount_lease.as_deref(), &volume_owned, &path_owned)?;
                    let file = std::fs::File::open(&file_path).map_err(DiskError::from)?;
                    let meta = file.metadata().map_err(DiskError::from)?;
                    let end_offset_u64 = u64::try_from(end_offset).map_err(|_| DiskError::FileCorrupt)?;
                    if meta.len() < end_offset_u64 {
                        return Err(DiskError::FileCorrupt);
                    }
                    Ok((file, meta.len()))
                })
                .await
                .map_err(|e| DiskError::other(format!("uring pread join error: {e}")))??;
                let file = Arc::new(FdCacheEntry {
                    file: Arc::new(file),
                    len,
                    invalidated: AtomicBool::new(false),
                });
                if let (Some((cache, key)), Some(gen_at_open)) = (cache_entry, gen_at_open) {
                    cache.insert_if_fresh(key, Arc::clone(&file), gen_at_open).await;
                }
                file.file.clone()
            }
        };

        if length == 0 {
            return Ok(Bytes::new());
        }

        // The driver consumes the handle; keep one for the post-read reclaim.
        let file_for_reclaim = Arc::clone(&file);
        let bytes = if length <= self.read_chunk_size.get() {
            // Fast path: one op. The driver's Vec becomes the result with no copy.
            match self.read_native(file, offset_u64, length, None).await {
                Ok(buffer) => buffer.into_bytes(),
                Err(io_err) => {
                    // Latch io_uring off for this disk if the errno says the
                    // subsystem is unusable (backlog#1101); the caller falls back
                    // to StdBackend for this and every future read.
                    if is_io_uring_unsupported(&io_err) {
                        self.latch_active_off(&io_err);
                    }
                    return Err(DiskError::from(io_err));
                }
            }
        } else {
            // Sequential chunks cap each driver operation's logical length.
            // The full assembled result below is a separate allocation and is
            // not bounded by the per-operation cap.
            let memory = current_resource_unit()
                .and_then(|resources| resources.memory_budget())
                .map(|budget| budget.reserve(length))
                .transpose()?;
            let mut assembled = Vec::new();
            assembled
                .try_reserve_exact(length)
                .map_err(|_| std::io::Error::from(ErrorKind::OutOfMemory))?;
            let mut done = 0usize;
            while done < length {
                let chunk = (length - done).min(self.read_chunk_size.get());
                let chunk_off = offset_u64 + done as u64;
                let part = match self.read_native(Arc::clone(&file), chunk_off, chunk, None).await {
                    Ok(part) => part,
                    Err(io_err) => {
                        if is_io_uring_unsupported(&io_err) {
                            self.latch_active_off(&io_err);
                        }
                        return Err(DiskError::from(io_err));
                    }
                };
                if part.bytes.len() != chunk {
                    // A short chunk before the end means EOF: the file is shorter
                    // than offset + length, same as the miss path's meta check.
                    return Err(DiskError::FileCorrupt);
                }
                assembled.extend_from_slice(&part.bytes);
                done += chunk;
            }
            super::io_admission::memory::Reservation::wrap(Bytes::from(assembled), memory)
        };
        if bytes.len() != length {
            // The driver resubmits short reads, so a short result means EOF: the
            // file is shorter than `offset + length`. That is precisely what the
            // miss path's `meta.len() < end_offset` check rejects, so report the
            // same error whether or not the descriptor came from the cache.
            return Err(DiskError::FileCorrupt);
        }
        // Same page-cache policy as StdBackend: an io_uring read must not leave a
        // large shard resident just because it took a different code path.
        if should_reclaim_file_cache_after_read(length) {
            reclaim_read_range(&file_for_reclaim, offset_u64, length)?;
        }
        Ok(bytes)
    }

    /// Native O_DIRECT positioned read through io_uring (backlog#1102): open the
    /// file with `O_DIRECT`, then let the driver read the block-aligned superset
    /// range into a block-aligned buffer and hand back exactly the requested
    /// logical range. This keeps BOTH io_uring's async submission AND O_DIRECT's
    /// page-cache bypass, instead of trading one for the other.
    ///
    /// Latching (so a failure is never re-attempted per-read):
    /// - the filesystem refusing O_DIRECT (`EINVAL`/`EOPNOTSUPP` on open) latches
    ///   [`Self::direct_uring`]`.supported` off — the caller then uses
    ///   `StdBackend`'s aligned path;
    /// - a restriction-class errno from the read latches [`Self::active`] off,
    ///   the whole-io_uring degradation from backlog#1101.
    ///
    /// Any other error is returned so the caller can fall back for this read
    /// without masking a genuine data problem as a permanent downgrade.
    async fn pread_uring_direct(&self, volume: &str, path: &str, offset: usize, length: usize) -> Result<Bytes> {
        let Some(end_offset) = offset.checked_add(length) else {
            return Err(DiskError::FileCorrupt);
        };
        // Probe the device alignment at most once per disk: pass the cached
        // value in so the blocking closure can skip `statx` when it is known.
        let cached_align = self.direct_uring.align.get().copied();

        let key = FdKey {
            volume: volume.to_owned(),
            path: path.to_owned(),
            direct: true,
        };
        let cache = self.fd_cache.as_ref();
        let cached = match cache {
            Some(cache) => cache.get(&key).await,
            None => None,
        };
        let (file, file_len, probed_align) = match cached {
            Some(entry) => {
                // Every direct cache entry is populated after the first alignment
                // probe. Never reintroduce a blocking statx call on a Tokio worker
                // if an entry outlives a future state change.
                let align = cached_align.ok_or_else(|| DiskError::other("direct fd cache entry missing alignment state"))?;
                (Arc::clone(&entry.file), entry.len, align)
            }
            None => {
                let root = self.root.clone();
                let volume_owned = volume.to_owned();
                let path_owned = path.to_owned();
                let gen_at_open = cache.map(FdCache::generation);
                let mount_lease = self.inner.mount_lease.clone();
                let opened = spawn_blocking_with_disk_io_permit(
                    None,
                    move || -> std::result::Result<(std::fs::File, u64, usize), DirectOpenError> {
                        let _mount_lease = mount_lease;
                        use std::os::unix::fs::OpenOptionsExt;
                        let file_path = resolve_uring_object_path(&root, _mount_lease.as_deref(), &volume_owned, &path_owned)
                            .map_err(DirectOpenError::Disk)?;
                        let file = match std::fs::OpenOptions::new()
                            .read(true)
                            .custom_flags(rustix::fs::OFlags::DIRECT.bits() as i32)
                            .open(&file_path)
                        {
                            Ok(file) => file,
                            // Filesystem refuses O_DIRECT: signal a latch, not a hard error.
                            Err(e) if is_direct_io_unsupported(&e) => return Err(DirectOpenError::ODirectRefused),
                            Err(e) => return Err(DirectOpenError::Disk(DiskError::from(e))),
                        };
                        let len = file.metadata().map_err(|e| DirectOpenError::Disk(DiskError::from(e)))?.len();
                        let end_offset_u64 =
                            u64::try_from(end_offset).map_err(|_| DirectOpenError::Disk(DiskError::FileCorrupt))?;
                        if len < end_offset_u64 {
                            return Err(DirectOpenError::Disk(DiskError::FileCorrupt));
                        }
                        let align = cached_align.unwrap_or_else(|| probe_direct_io_align(&file));
                        Ok((file, len, align))
                    },
                )
                .await
                .map_err(|e| DiskError::other(format!("uring O_DIRECT pread join error: {e}")))?;
                let (file, len, align) = match opened {
                    Ok(opened) => opened,
                    Err(DirectOpenError::ODirectRefused) => {
                        self.direct_uring.supported.store(false, Ordering::Relaxed);
                        if !self.direct_uring.fallback_logged.swap(true, Ordering::Relaxed) {
                            debug!(
                                component = LOG_COMPONENT_ECSTORE,
                                subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
                                "filesystem refused O_DIRECT under io_uring; using StdBackend aligned path (logged once per disk)"
                            );
                        }
                        return Err(DiskError::other("filesystem refused O_DIRECT"));
                    }
                    Err(DirectOpenError::Disk(error)) => return Err(error),
                };
                let entry = Arc::new(FdCacheEntry {
                    file: Arc::new(file),
                    len,
                    invalidated: AtomicBool::new(false),
                });
                if let (Some(cache), Some(gen_at_open)) = (cache, gen_at_open) {
                    cache.insert_if_fresh(key.clone(), Arc::clone(&entry), gen_at_open).await;
                }
                (entry.file.clone(), len, align)
            }
        };

        let end_offset_u64 = u64::try_from(end_offset).map_err(|_| DiskError::FileCorrupt)?;
        let offset_u64 = u64::try_from(offset).map_err(|_| DiskError::FileCorrupt)?;
        if file_len < end_offset_u64 {
            return Err(DiskError::FileCorrupt);
        }

        // Cache the alignment so the next read skips the statx probe.
        let align = *self.direct_uring.align.get_or_init(|| probed_align);

        if length == 0 {
            return Ok(Bytes::new());
        }

        let file_for_reclaim = Arc::clone(&file);
        let bytes = if length <= self.read_chunk_size.get() {
            // Fast path: one op. The driver's Vec becomes the result with no copy.
            match self.read_native(Arc::clone(&file), offset_u64, length, Some(align)).await {
                Ok(buffer) => buffer.into_bytes(),
                Err(io_err) => {
                    self.classify_direct_read_error(&io_err);
                    return Err(DiskError::from(io_err));
                }
            }
        } else {
            // The cap is logical: read_at_direct aligns each chunk internally.
            // A configured cap need not be block-aligned; adjacent chunks may
            // re-read a boundary block. Padding and the full assembled result
            // are not limited by this cap.
            let memory = current_resource_unit()
                .and_then(|resources| resources.memory_budget())
                .map(|budget| budget.reserve(length))
                .transpose()?;
            let mut assembled = Vec::new();
            assembled
                .try_reserve_exact(length)
                .map_err(|_| std::io::Error::from(ErrorKind::OutOfMemory))?;
            let mut done = 0usize;
            while done < length {
                let chunk = (length - done).min(self.read_chunk_size.get());
                let chunk_off = offset_u64 + done as u64;
                let part = match self.read_native(Arc::clone(&file), chunk_off, chunk, Some(align)).await {
                    Ok(part) => part,
                    Err(io_err) => {
                        self.classify_direct_read_error(&io_err);
                        return Err(DiskError::from(io_err));
                    }
                };
                if part.bytes.len() != chunk {
                    return Err(DiskError::other("io_uring O_DIRECT returned a short read"));
                }
                assembled.extend_from_slice(&part.bytes);
                done += chunk;
            }
            super::io_admission::memory::Reservation::wrap(Bytes::from(assembled), memory)
        };
        if bytes.len() != length {
            return Err(DiskError::other("io_uring O_DIRECT returned a short read"));
        }
        // O_DIRECT should leave nothing resident, but a filesystem that quietly
        // buffered the read still has to honour the reclaim policy.
        if should_reclaim_file_cache_after_read(length) {
            reclaim_read_range(&file_for_reclaim, offset_u64, length)?;
        }
        // The native io_uring + O_DIRECT read completed (rustfs/backlog#1213):
        // record it so callers/tests can distinguish this path from the
        // StdBackend fallback, which never reaches here.
        self.native_direct_reads.fetch_add(1, Ordering::Relaxed);
        Ok(bytes)
    }
}

/// Outcome of opening a file with `O_DIRECT` on the blocking pool for
/// [`UringBackend::pread_uring_direct`]. `ODirectRefused` is split out from a
/// generic disk error so the async side can latch the native direct path off
/// (rather than treating an unsupported filesystem as a hard read failure).
#[cfg(target_os = "linux")]
enum DirectOpenError {
    ODirectRefused,
    Disk(DiskError),
}

#[cfg(target_os = "linux")]
impl UringBackend {
    fn reserve_result_bytes(&self, length: usize) -> Result<Option<uring_result_budget::ResultBudgetReservation>> {
        self.result_budget.reserve(length).map_err(DiskError::Io)
    }

    fn wrap_result_bytes(&self, bytes: Bytes, reservation: Option<uring_result_budget::ResultBudgetReservation>) -> Bytes {
        uring_result_budget::BudgetedBytes::wrap(bytes, reservation)
    }

    fn wrap_with_in_flight_permit(
        bytes: Bytes,
        in_flight_permit: Option<crate::set_disk::read_budget::ReadMemoryPermit>,
    ) -> Bytes {
        match in_flight_permit {
            Some(permit) => permit.wrap_bytes(bytes),
            None => bytes,
        }
    }

    async fn pread_bytes_inner(
        &self,
        volume: &str,
        path: &str,
        offset: usize,
        length: usize,
        in_flight_permit: Option<crate::set_disk::read_budget::ReadMemoryPermit>,
        metrics: Option<MmapCopyStageMetrics>,
    ) -> Result<Bytes> {
        let result_reservation = self.reserve_result_bytes(length)?;
        // When `RUSTFS_IO_URING_READ_RESULT_BUDGET_BYTES` is active, disable pooled
        // slack on `StdBackend` fallbacks so live storage matches `result_reservation`
        // byte-for-byte without post-read copying or early reservation drop.
        let allow_pool = result_reservation.is_none();
        // Latched off (backlog#1101): io_uring proved unusable on this disk, so
        // skip it entirely and read via StdBackend.
        if !self.active.load(Ordering::Relaxed) {
            self.record_uring_fallback();
            let (bytes, permit) = self
                .inner
                .pread_bytes_with_permit(volume, path, offset, length, in_flight_permit, allow_pool, metrics)
                .await?;
            return Ok(Self::wrap_with_in_flight_permit(
                self.wrap_result_bytes(bytes, result_reservation),
                permit,
            ));
        }

        // O_DIRECT interop (backlog#1102): pick the read shape by eligibility
        // and per-disk capability, preferring the path that keeps io_uring's
        // async submission — never a blanket downgrade.
        let direct_eligible = is_direct_io_read_enabled() && length > 0 && length >= get_direct_io_read_threshold();
        if direct_eligible {
            if self.direct_uring.supported.load(Ordering::Relaxed) {
                // Best path: io_uring + native O_DIRECT (async submission AND no
                // page-cache pollution). On any error fall back to StdBackend
                // for this read; the latching errnos already flipped the
                // relevant per-disk latch inside `pread_uring_direct`.
                match self.pread_uring_direct(volume, path, offset, length).await {
                    Ok(bytes) => {
                        return Ok(Self::wrap_with_in_flight_permit(
                            self.wrap_result_bytes(bytes, result_reservation),
                            in_flight_permit,
                        ));
                    }
                    Err(DiskError::Io(error)) if super::io_admission::memory::is_memory_pressure(&error) => {
                        return Err(DiskError::Io(error));
                    }
                    Err(err) => {
                        if !self.fallback_logged.swap(true, Ordering::Relaxed) {
                            debug!(
                                component = LOG_COMPONENT_ECSTORE,
                                subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
                                error = ?err,
                                "io_uring O_DIRECT read fell back to StdBackend (logged once per disk)"
                            );
                        }
                        self.record_uring_fallback();
                        let (bytes, permit) = self
                            .inner
                            .pread_bytes_with_permit(volume, path, offset, length, in_flight_permit, allow_pool, metrics)
                            .await?;
                        return Ok(Self::wrap_with_in_flight_permit(
                            self.wrap_result_bytes(bytes, result_reservation),
                            permit,
                        ));
                    }
                }
            }
            // O_DIRECT proved unusable on this disk earlier: use StdBackend's
            // aligned path, which itself degrades to buffered if the filesystem
            // rejects O_DIRECT. Not an io_uring downgrade — io_uring cannot
            // serve an O_DIRECT read here without polluting the page cache.
            let (bytes, permit) = self
                .inner
                .pread_bytes_with_permit(volume, path, offset, length, in_flight_permit, allow_pool, metrics)
                .await?;
            return Ok(Self::wrap_with_in_flight_permit(
                self.wrap_result_bytes(bytes, result_reservation),
                permit,
            ));
        }

        // Non-O_DIRECT read: buffered io_uring, falling back to StdBackend on any
        // per-read error.
        match self.pread_uring(volume, path, offset, length).await {
            Ok(bytes) => Ok(Self::wrap_with_in_flight_permit(
                self.wrap_result_bytes(bytes, result_reservation),
                in_flight_permit,
            )),
            Err(DiskError::Io(error)) if super::io_admission::memory::is_memory_pressure(&error) => Err(DiskError::Io(error)),
            Err(err) => {
                if !self.fallback_logged.swap(true, Ordering::Relaxed) {
                    let latched = !self.active.load(Ordering::Relaxed);
                    debug!(
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
                        error = ?err,
                        latched_off = latched,
                        "io_uring read fell back to StdBackend (logged once per disk)"
                    );
                }
                self.record_uring_fallback();
                let (bytes, permit) = self
                    .inner
                    .pread_bytes_with_permit(volume, path, offset, length, in_flight_permit, allow_pool, metrics)
                    .await?;
                Ok(Self::wrap_with_in_flight_permit(
                    self.wrap_result_bytes(bytes, result_reservation),
                    permit,
                ))
            }
        }
    }
}

#[cfg(target_os = "linux")]
#[async_trait::async_trait]
impl LocalIoBackend for UringBackend {
    async fn pread_bytes(
        &self,
        volume: &str,
        path: &str,
        offset: usize,
        length: usize,
        metrics: Option<MmapCopyStageMetrics>,
    ) -> Result<Bytes> {
        self.pread_bytes_inner(volume, path, offset, length, None, metrics).await
    }

    async fn pread_bytes_budgeted(
        &self,
        volume: &str,
        path: &str,
        offset: usize,
        length: usize,
        in_flight_permit: crate::set_disk::read_budget::ReadMemoryPermit,
        metrics: Option<MmapCopyStageMetrics>,
    ) -> Result<Bytes> {
        self.pread_bytes_inner(volume, path, offset, length, Some(in_flight_permit), metrics)
            .await
    }

    async fn open_read_stream(&self, volume: &str, path: &str, offset: usize, length: usize) -> Result<FileReader> {
        self.inner.open_read_stream(volume, path, offset, length).await
    }

    async fn open_full_read(&self, volume: &str, path: &str) -> Result<FileReader> {
        self.inner.open_full_read(volume, path).await
    }

    async fn open_write(&self, volume: &str, path: &str, mode: WriteMode) -> Result<FileWriter> {
        self.invalidate_cached_fd(volume, path).await;
        self.inner.open_write(volume, path, mode).await
    }

    async fn invalidate_cached_fd(&self, volume: &str, path: &str) {
        if let Some(cache) = self.fd_cache.as_ref() {
            cache.invalidate_exact(volume, path).await;
        }
        self.inner.invalidate_cached_fd(volume, path).await;
    }

    fn invalidate_cached_fds_under(&self, volume: &str, path: &str) {
        if let Some(cache) = self.fd_cache.as_ref() {
            cache.invalidate_under(volume, path);
        }
        self.inner.invalidate_cached_fds_under(volume, path);
    }

    fn invalidate_cached_fds_for_volume(&self, volume: &str) {
        if let Some(cache) = self.fd_cache.as_ref() {
            cache.invalidate_volume(volume);
        }
        self.inner.invalidate_cached_fds_for_volume(volume);
    }

    async fn clear_cached_fds(&self) {
        if let Some(cache) = self.fd_cache.as_ref() {
            cache.clear();
        }
        self.inner.clear_cached_fds().await;
    }
}

/// Select the local read backend: the runtime-probed io_uring backend when
/// enabled and the per-disk probe succeeds, otherwise the default
/// [`StdBackend`] (backlog#1104). Enabling io_uring is opt-in and falls back
/// byte-for-byte, so the default build is unchanged.
async fn build_local_io_backend(
    root: PathBuf,
    #[cfg(target_os = "linux")] mount_lease: Arc<std::fs::File>,
) -> Arc<dyn LocalIoBackend> {
    #[cfg(target_os = "linux")]
    {
        if is_io_uring_read_enabled()
            && let Some(mut backend) = UringBackend::try_new(root.clone()).await
        {
            backend.inner.mount_lease = Some(mount_lease);
            return Arc::new(backend);
        }
        let mut backend = StdBackend::new(root);
        backend.mount_lease = Some(mount_lease);
        Arc::new(backend)
    }
    #[cfg(not(target_os = "linux"))]
    Arc::new(StdBackend::new(root))
}

#[allow(
    dead_code,
    reason = "path cache and cwd slots retained beside the disk root they derive from (backlog#1823)"
)]
pub struct LocalDisk {
    pub root: PathBuf,
    publication_root: os::PublicationRoot,
    publication_history: Option<os::NativePublicationRegistration>,
    delete_reserve: Arc<delete_reserve::DeleteReserve>,
    /// Group-committed delete log (`RUSTFS_DELETE_LOG_ENABLE`); `None` keeps
    /// the per-object barriers.
    delete_log: Option<Arc<delete_log::DeleteLog>>,
    multipart_proof_authority: parking_lot::RwLock<Option<crate::disk::multipart_source::ProofVerificationContext>>,
    missing_abort_fences: Arc<multipart_source_state::MissingAbortFenceSet>,
    pub(crate) usage_watch_binding: Arc<super::usage_watch::DiskUsageWatchBinding>,
    multipart_index: Arc<multipart_index::IndexOwner>,
    /// I/O root pinned to the mount instance that was opened while the disk
    /// was initialized. On Linux this is `/proc/self/fd/<dirfd>/.`; resolving
    /// paths beneath it keeps repair I/O on that mount even if the configured
    /// pathname is later covered by another mount.
    io_root: PathBuf,
    #[cfg(target_os = "linux")]
    mount_lease: Arc<std::fs::File>,
    // The descriptor pins this identity even if the configured path is remounted.
    #[cfg(target_os = "linux")]
    mount_lease_identity: Option<ReplacementMountIdentity>,
    /// Public path for callers that need the configured disk layout. Internal
    /// disk I/O uses `io_format_path`, which is rooted at `mount_lease`.
    pub format_path: PathBuf,
    io_format_path: PathBuf,
    pub format_info: Arc<RwLock<FormatInfo>>,
    // Registry-only key. Physical identity shares serialization across reopened
    // handles while separating replacement roots at the same configured path.
    format_control_key: PathBuf,
    pub endpoint: Endpoint,
    endpoint_pool_idx: std::sync::atomic::AtomicI32,
    pub disk_info_cache: Arc<Cache<DiskInfo>>,
    pub scanning: Arc<AtomicU32>,
    /// Held by the walk reading listing metadata ahead (see [`ListingReadAhead`]).
    listing_read_ahead: AtomicBool,
    pub rotational: bool,
    pub fstype: String,
    pub major: u64,
    pub minor: u64,
    pub nrrequests: u64,
    // Performance optimization fields
    path_cache: Arc<ParkingLotRwLock<HashMap<String, PathBuf>>>,
    current_dir: Arc<OnceLock<PathBuf>>,
    // pub id: Mutex<Option<Uuid>>,
    // pub format_data: Mutex<Vec<u8>>,
    // pub format_file_info: Mutex<Option<Metadata>>,
    // pub format_last_check: Mutex<Option<OffsetDateTime>>,
    startup_cleanup_ready: Arc<AtomicU32>,
    startup_cleanup_notify: Arc<Notify>,
    pending_trash: Arc<Notify>,
    exit_signal: Option<tokio::sync::broadcast::Sender<()>>,
    io_backend: Arc<dyn LocalIoBackend>,
    file_sync_permits: Arc<Semaphore>,
    #[cfg(target_os = "linux")]
    inline_sync: Option<Arc<inline_sync::InlineSync>>,
    blocking_queue: Arc<os::DiskBlockingQueue>,
    snapshot_leases: Arc<ParkingLotMutex<SnapshotLeaseRegistry>>,
    volume_mutation_fences: Arc<VolumeMutationFenceRegistry>,
    append_directory_synced: Arc<ParkingLotMutex<HashSet<PathBuf>>>,
    #[cfg(unix)]
    pool_meta_durable_head: ParkingLotMutex<Option<pool_meta_native::DurableHeadReceipt>>,
}

#[derive(Default)]
struct VolumeMutationFence {
    delete_epoch: u64,
    active_deletes: usize,
}

#[derive(Default)]
struct VolumeMutationFenceRegistry {
    volumes: ParkingLotMutex<HashMap<String, std::sync::Weak<ParkingLotMutex<VolumeMutationFence>>>>,
}

impl VolumeMutationFenceRegistry {
    fn fence_for(&self, volume: &str) -> Arc<ParkingLotMutex<VolumeMutationFence>> {
        let key = volume.trim_matches('/');
        let mut volumes = self.volumes.lock();
        if let Some(existing) = volumes.get(key).and_then(std::sync::Weak::upgrade) {
            return existing;
        }
        if volumes.len() >= 64 {
            volumes.retain(|_, weak| weak.strong_count() > 0);
        }
        let fence = Arc::new(ParkingLotMutex::new(VolumeMutationFence::default()));
        volumes.insert(key.to_owned(), Arc::downgrade(&fence));
        fence
    }
}

static VOLUME_MUTATION_FENCE_REGISTRIES: std::sync::LazyLock<
    ParkingLotMutex<HashMap<PathBuf, std::sync::Weak<VolumeMutationFenceRegistry>>>,
> = std::sync::LazyLock::new(|| ParkingLotMutex::new(HashMap::new()));

fn volume_mutation_fence_registry(root: &Path) -> Arc<VolumeMutationFenceRegistry> {
    let mut registries = VOLUME_MUTATION_FENCE_REGISTRIES.lock();
    if let Some(existing) = registries.get(root).and_then(std::sync::Weak::upgrade) {
        return existing;
    }
    registries.retain(|_, weak| weak.strong_count() > 0);
    let registry = Arc::new(VolumeMutationFenceRegistry::default());
    registries.insert(root.to_path_buf(), Arc::downgrade(&registry));
    registry
}

tokio::task_local! {
    pub(super) static SCOPED_CONDITIONAL_FILE_UPDATE: ();
}

struct MutationCancelOnDrop {
    cancelled: Arc<AtomicBool>,
    disarmed: bool,
}

impl MutationCancelOnDrop {
    fn new(cancelled: Arc<AtomicBool>) -> Self {
        Self {
            cancelled,
            disarmed: false,
        }
    }

    fn disarm(&mut self) {
        self.disarmed = true;
    }
}

impl Drop for MutationCancelOnDrop {
    fn drop(&mut self) {
        if !self.disarmed {
            self.cancelled.store(true, Ordering::Release);
        }
    }
}

struct VolumeDeleteFenceGuard {
    fence: Arc<ParkingLotMutex<VolumeMutationFence>>,
}

impl VolumeDeleteFenceGuard {
    fn enter(fence: Arc<ParkingLotMutex<VolumeMutationFence>>) -> Self {
        {
            let mut state = fence.lock();
            state.delete_epoch = state.delete_epoch.wrapping_add(1);
            state.active_deletes = state.active_deletes.saturating_add(1);
        }
        Self { fence }
    }
}

impl Drop for VolumeDeleteFenceGuard {
    fn drop(&mut self) {
        let mut state = self.fence.lock();
        state.active_deletes = state.active_deletes.saturating_sub(1);
        state.delete_epoch = state.delete_epoch.wrapping_add(1);
    }
}

fn reliable_mkdir_all_sync(path: &Path, mut base_dir: &Path) -> std::io::Result<()> {
    let mut attempt = 0;
    loop {
        if let Err(e) = os_mkdir_all_sync(path, base_dir) {
            if e.kind() == ErrorKind::NotFound && attempt == 0 {
                attempt += 1;
                if let Some(base_parent) = base_dir.parent()
                    && let Some(c) = base_parent.components().next()
                    && c != std::path::Component::RootDir
                {
                    base_dir = base_parent;
                }
                continue;
            }
            return Err(e);
        }
        break;
    }
    Ok(())
}

fn os_mkdir_all_sync(dir_path: &Path, base_dir: &Path) -> std::io::Result<()> {
    if !base_dir.as_os_str().is_empty() && base_dir.starts_with(dir_path) {
        return Ok(());
    }
    os::record_native_publication(dir_path);
    if let Err(err) = crate::disk::fs::create_dir_all_std(dir_path)
        && err.kind() != ErrorKind::AlreadyExists
    {
        return Err(err);
    }
    Ok(())
}

#[cfg(test)]
pub(crate) mod make_volume_native_worker_test_hooks {
    use parking_lot::Mutex;
    use std::collections::HashMap;
    use std::path::{Path, PathBuf};
    use std::sync::{Arc, LazyLock};

    #[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
    pub(crate) enum Stage {
        BeforeFence,
        AfterMkdirBeforeUnlock,
        AfterUnlock,
    }

    type HookKey = (Stage, PathBuf, String);
    type HookCallback = Arc<dyn Fn() + Send + Sync>;
    type HookMap = HashMap<HookKey, HookCallback>;

    static HOOKS: LazyLock<Mutex<HookMap>> = LazyLock::new(|| Mutex::new(HashMap::new()));

    pub(crate) struct Guard {
        key: HookKey,
    }

    impl Drop for Guard {
        fn drop(&mut self) {
            HOOKS.lock().remove(&self.key);
        }
    }

    pub(crate) fn install(stage: Stage, disk_root: &Path, volume: &str, callback: impl Fn() + Send + Sync + 'static) -> Guard {
        let key = (stage, disk_root.to_path_buf(), volume.trim_matches('/').to_owned());
        HOOKS.lock().insert(key.clone(), Arc::new(callback));
        Guard { key }
    }

    pub(super) fn run(stage: Stage, disk_root: &Path, volume: &str) {
        let key = (stage, disk_root.to_path_buf(), volume.trim_matches('/').to_owned());
        let callback = HOOKS.lock().get(&key).cloned();
        if let Some(callback) = callback {
            callback();
        }
    }
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
struct SnapshotLeaseKey {
    volume: String,
    path: String,
}

#[derive(Clone)]
enum SnapshotPendingDelete {
    Ordinary(DeleteOptions),
    OwnedMultipart(Arc<multipart_source_state::OwnedMultipartReclaim>),
}

#[derive(Default)]
struct SnapshotLeaseEntry {
    tokens: HashSet<SnapshotLeaseToken>,
    pending_delete: Option<SnapshotPendingDelete>,
    deleting: bool,
    mutation_fence: Option<Arc<QuotaMutationFenceState>>,
}

#[derive(Default)]
struct QuotaMutationFenceState {
    revoked: AtomicBool,
    running: AtomicUsize,
    notify: Notify,
}

struct QuotaMutationFenceClaim {
    state: Arc<QuotaMutationFenceState>,
}

impl Drop for QuotaMutationFenceClaim {
    fn drop(&mut self) {
        self.state.running.fetch_sub(1, Ordering::AcqRel);
        self.state.notify.notify_waiters();
    }
}

#[derive(Default)]
struct SnapshotLeaseRegistry {
    entries: HashMap<SnapshotLeaseKey, SnapshotLeaseEntry>,
}

/// Owns the `deleting` flag of one registry entry while its physical delete
/// runs. A delete future dropped before it finishes (a timeout or a cancelled
/// caller) clears the flag, so a later lease release or volume settle retries
/// the pending delete instead of skipping the entry forever.
struct SnapshotLeaseDeleteClaim {
    registry: Arc<ParkingLotMutex<SnapshotLeaseRegistry>>,
    key: SnapshotLeaseKey,
    finished: bool,
}

impl SnapshotLeaseDeleteClaim {
    /// The caller must have set `deleting` on `key` under the registry lock.
    fn new(registry: &Arc<ParkingLotMutex<SnapshotLeaseRegistry>>, key: SnapshotLeaseKey) -> Self {
        Self {
            registry: registry.clone(),
            key,
            finished: false,
        }
    }

    fn finish(mut self, deleted: bool) {
        self.finished = true;
        let mut registry = self.registry.lock();
        if deleted {
            registry.entries.remove(&self.key);
        } else if let Some(entry) = registry.entries.get_mut(&self.key) {
            entry.deleting = false;
        }
    }
}

impl Drop for SnapshotLeaseDeleteClaim {
    fn drop(&mut self) {
        if !self.finished
            && let Some(entry) = self.registry.lock().entries.get_mut(&self.key)
        {
            entry.deleting = false;
        }
    }
}

impl Drop for LocalDisk {
    fn drop(&mut self) {
        let io_root = self.io_root();
        clear_part_txn_receipts_under(io_root, &self.root);
        delete_recovery::clear_delete_receipts_under(io_root, &self.root);
        if let Some(exit_signal) = self.exit_signal.take() {
            let _ = exit_signal.send(());
        }
    }
}

impl Debug for LocalDisk {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LocalDisk")
            .field("root", &self.root)
            .field("format_path", &self.format_path)
            .field("format_info", &self.format_info)
            .field("endpoint", &self.endpoint)
            .finish()
    }
}

/// Resolve the local disk root path from an endpoint path.
///
/// Tries `canonicalize` first (fast path). On Windows, if canonicalization reports
/// `NotFound` for paths that may still be valid mount roots, falls back to
/// `absolutize` + metadata check to accept valid local directory roots that
/// don't support full canonicalization.
fn resolve_local_disk_root(ep_path: &str) -> Result<PathBuf> {
    match rustfs_utils::canonicalize(ep_path) {
        Ok(path) => Ok(path),
        Err(err) => {
            if err.kind() != ErrorKind::NotFound {
                return Err(to_file_error(err).into());
            }

            #[cfg(windows)]
            {
                // On Windows, canonicalize can fail for ZFS volumes, junction points,
                // subst drives, and other non-standard filesystem mounts. Try a fallback
                // path resolution using absolutize + metadata check.
                let absolute = match crate::disk::endpoint::windows_fallback_local_path(ep_path, &err, "local disk root") {
                    Ok(path) => path,
                    Err(_) => {
                        return Err(DiskError::VolumeNotFound);
                    }
                };

                match std::fs::metadata(&absolute) {
                    Ok(metadata) => {
                        if !metadata.is_dir() {
                            return Err(DiskError::DiskNotDir);
                        }
                        return Ok(absolute);
                    }
                    Err(meta_err) => {
                        if meta_err.kind() == ErrorKind::NotFound {
                            return Err(DiskError::VolumeNotFound);
                        }
                        return Err(to_file_error(meta_err).into());
                    }
                }
            }

            #[cfg(not(windows))]
            {
                Err(DiskError::VolumeNotFound)
            }
        }
    }
}

#[cfg(target_os = "linux")]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct ReplacementMountIdentity {
    device: u64,
    inode: u64,
    mount_id: u64,
}

#[cfg(any(target_os = "linux", all(unix, feature = "fuzzing")))]
pub(crate) fn configured_mount_root<R: AsRef<Path>>(
    configured_path: &Path,
    canonical_path: &Path,
    roots: impl Iterator<Item = R>,
) -> Option<R> {
    roots
        .filter(|root| {
            let root = root.as_ref();
            root.is_absolute() && (configured_path.starts_with(root) || canonical_path.starts_with(root))
        })
        .max_by_key(|root| root.as_ref().components().count())
}

#[cfg(target_os = "linux")]
fn mount_identity_at_boundary(
    configured_path: &Path,
    canonical_path: &Path,
    expected: &Path,
    pinned: Option<ReplacementMountIdentity>,
) -> Option<ReplacementMountIdentity> {
    use rustix::fs::{AtFlags, Mode, OFlags, open};

    let pinned = pinned?;
    if !canonical_path.starts_with(expected) {
        return None;
    }
    // Resolve both sides of the boundary relative to one parent descriptor.
    // A concurrent overmount of the parent cannot manufacture a boundary.
    let parent =
        std::fs::File::from(open(expected.parent()?, OFlags::PATH | OFlags::DIRECTORY | OFlags::CLOEXEC, Mode::empty()).ok()?);
    if replacement_mount_identity_for_fd(&parent)?.mount_id == pinned.mount_id {
        return None;
    }
    let boundary = replacement_mount_identity_at(&parent, Path::new(expected.file_name()?), AtFlags::SYMLINK_NOFOLLOW)?;
    // The relative lookup already observes the endpoint for a direct mount.
    // Child endpoints still need a full live identity check against the pin.
    let live_endpoint = if configured_path == expected {
        boundary
    } else {
        if boundary.mount_id != pinned.mount_id {
            return None;
        }
        replacement_mount_identity_for_path(configured_path)?
    };
    (live_endpoint == pinned).then_some(pinned)
}

#[cfg(target_os = "linux")]
fn statx_replacement_mount_identity(
    dir: impl std::os::fd::AsFd,
    path: &Path,
    flags: rustix::fs::AtFlags,
) -> Option<ReplacementMountIdentity> {
    use rustix::fs::{FileType, StatxFlags, makedev, statx};
    let fields = StatxFlags::TYPE | StatxFlags::INO | StatxFlags::MNT_ID;
    let stat = statx(dir, path, flags, fields).ok()?;
    (StatxFlags::from_bits_retain(stat.stx_mask).contains(fields) && FileType::from_raw_mode(stat.stx_mode.into()).is_dir())
        .then_some(ReplacementMountIdentity {
            device: makedev(stat.stx_dev_major, stat.stx_dev_minor),
            inode: stat.stx_ino,
            mount_id: stat.stx_mnt_id,
        })
}

#[cfg(target_os = "linux")]
fn replacement_mount_identity_for_fd(directory: &std::fs::File) -> Option<ReplacementMountIdentity> {
    statx_replacement_mount_identity(directory, Path::new(""), rustix::fs::AtFlags::EMPTY_PATH)
        .or_else(|| replacement_mount_identity_from_fdinfo(directory))
}

#[cfg(target_os = "linux")]
fn replacement_mount_identity_for_path(path: &Path) -> Option<ReplacementMountIdentity> {
    replacement_mount_identity_at(rustix::fs::CWD, path, rustix::fs::AtFlags::empty())
}

#[cfg(target_os = "linux")]
fn replacement_mount_identity_at(
    dir: impl std::os::fd::AsFd,
    path: &Path,
    flags: rustix::fs::AtFlags,
) -> Option<ReplacementMountIdentity> {
    use rustix::fs::{AtFlags, Mode, OFlags, openat};
    statx_replacement_mount_identity(&dir, path, flags).or_else(|| {
        let mut open_flags = OFlags::PATH | OFlags::DIRECTORY | OFlags::CLOEXEC;
        if flags.contains(AtFlags::SYMLINK_NOFOLLOW) {
            open_flags |= OFlags::NOFOLLOW;
        }
        let directory = std::fs::File::from(openat(dir, path, open_flags, Mode::empty()).ok()?);
        replacement_mount_identity_from_fdinfo(&directory)
    })
}

#[cfg(target_os = "linux")]
fn replacement_mount_identity_from_fdinfo(directory: &std::fs::File) -> Option<ReplacementMountIdentity> {
    use std::os::{fd::AsRawFd as _, unix::fs::MetadataExt as _};
    let fd = directory.as_raw_fd();
    let mount_id = std::fs::read_to_string(format!("/proc/self/fdinfo/{fd}"))
        .ok()?
        .lines()
        .find_map(|line| line.strip_prefix("mnt_id:")?.trim().parse().ok())?;
    let metadata = directory.metadata().ok()?;
    Some(ReplacementMountIdentity {
        device: metadata.dev(),
        inode: metadata.ino(),
        mount_id,
    })
}

impl LocalDisk {
    #[cfg(test)]
    pub(crate) fn install_format_probe_hook(&self, read: bool, hook: impl FnOnce() + Send + 'static) {
        FORMAT_PROBE_HOOKS
            .lock()
            .insert((self.io_format_path.clone(), read), Box::new(hook));
    }

    #[cfg(not(target_os = "linux"))]
    fn open_mount_lease(root: &Path) -> Result<PathBuf> {
        Ok(root.to_path_buf())
    }

    fn io_root(&self) -> &Path {
        &self.io_root
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn native_mount_lease(&self) -> Arc<std::fs::File> {
        self.mount_lease.clone()
    }

    pub(in crate::disk) fn multipart_proof_verification_context(
        &self,
    ) -> crate::disk::multipart_source::ProofVerificationContext {
        self.multipart_proof_authority
            .read()
            .clone()
            .unwrap_or(crate::disk::multipart_source::ProofVerificationContext::RpcOnly)
    }

    pub(crate) fn current_endpoint(&self) -> Endpoint {
        let mut ep = self.endpoint.clone();
        ep.pool_idx = self.endpoint_pool_idx.load(Ordering::Acquire);
        ep
    }

    pub(crate) fn set_pool_index(&self, pool_idx: i32) {
        self.endpoint_pool_idx.store(pool_idx, Ordering::Release);
    }

    pub(crate) fn bind_multipart_proof_authority(
        &self,
        authority: &crate::disk::multipart_source::ProofVerificationContext,
    ) -> Result<()> {
        if let Some(stored) = self.multipart_proof_authority.read().as_ref() {
            return if stored.same_authority(authority) {
                Ok(())
            } else {
                Err(DiskError::ConditionalDeleteConflict)
            };
        }
        authority.validate_endpoint(&self.current_endpoint())?;
        let mut guard = self.multipart_proof_authority.write();
        if let Some(stored) = guard.as_ref() {
            return if stored.same_authority(authority) {
                Ok(())
            } else {
                Err(DiskError::ConditionalDeleteConflict)
            };
        }
        *guard = Some(authority.clone());
        Ok(())
    }

    pub(crate) fn replace_multipart_proof_authority(
        &self,
        authority: &crate::disk::multipart_source::ProofVerificationContext,
    ) -> Result<()> {
        authority.validate_endpoint(&self.current_endpoint())?;
        *self.multipart_proof_authority.write() = Some(authority.clone());
        Ok(())
    }

    /// Auto-replacement is destructive, so it is admitted only when the
    /// configured endpoint still names the directory held by `mount_lease`.
    pub fn has_replacement_mount_lease(&self) -> bool {
        #[cfg(target_os = "linux")]
        return self
            .current_replacement_mount_identity(Path::new(&self.endpoint.get_file_path()))
            .is_some();

        #[cfg(not(target_os = "linux"))]
        false
    }

    #[cfg(target_os = "linux")]
    fn current_replacement_mount_identity(&self, configured_path: &Path) -> Option<ReplacementMountIdentity> {
        let pinned = self.mount_lease_identity?;
        (replacement_mount_identity_for_path(configured_path)? == pinned).then_some(pinned)
    }

    pub(super) fn replacement_mount(&self, _mount_roots: &[PathBuf]) -> Option<super::ReplacementMount> {
        #[cfg(target_os = "linux")]
        {
            let configured_path = self.endpoint.get_file_path();
            let configured_path = Path::new(&configured_path);
            let canonical_path = std::fs::canonicalize(&self.io_root).ok()?;
            let expected =
                configured_mount_root(configured_path, &canonical_path, _mount_roots.iter()).unwrap_or(&canonical_path);
            let identity = mount_identity_at_boundary(configured_path, &canonical_path, expected, self.mount_lease_identity)?;
            Some(super::ReplacementMount {
                canonical_path,
                physical_device_ids: rustfs_utils::os::get_physical_device_ids(self.io_root.to_str()?).ok()?,
                filesystem_identity: format!("{}:{}:{}", identity.mount_id, identity.device, identity.inode),
            })
        }

        #[cfg(not(target_os = "linux"))]
        None
    }

    /// Return the descriptor-rooted path for the mount instance admitted for
    /// automatic replacement. Callers must not derive destructive identity
    /// from the mutable endpoint pathname.
    pub fn replacement_mount_lease_root(&self) -> Option<PathBuf> {
        self.has_replacement_mount_lease().then(|| self.io_root.clone())
    }

    pub async fn acquire_replacement_execution_lease(&self) -> Result<Arc<ReplacementExecutionLease>> {
        let root = self
            .replacement_mount_lease_root()
            .ok_or_else(|| DiskError::other("replacement mount lease is no longer valid"))?;
        replacement_lease::acquire(root).await
    }

    pub async fn new(ep: &Endpoint, cleanup: bool) -> Result<Self> {
        debug!(
            event = EVENT_DISK_LOCAL_STARTUP_CLEANUP,
            component = LOG_COMPONENT_ECSTORE,
            subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
            endpoint = %ep,
            state = "create_started",
            cleanup,
            "Local disk creation started"
        );
        let endpoint_path = ep.get_file_path();
        let root = resolve_local_disk_root(&endpoint_path).inspect_err(|err| {
            log_startup_disk_error("resolve_local_disk_root", Path::new(&endpoint_path), err);
        })?;
        #[cfg(windows)]
        let publication_root_path = {
            // `resolve_local_disk_root` validates fallback mount roots. The
            // publication root must still retain the configured alias so paths
            // created before final-path normalization remain relative to it.
            drop(root);
            Path::new(&endpoint_path)
        };
        #[cfg(not(windows))]
        let publication_root_path = root.as_path();
        let map_startup_root_io_error = |err: IoError| match err.kind() {
            ErrorKind::PermissionDenied => DiskError::FileAccessDenied,
            ErrorKind::NotFound => DiskError::VolumeNotFound,
            _ => DiskError::from(err),
        };
        let publication_root = os::PublicationRoot::new(publication_root_path)
            .inspect_err(|err| {
                log_startup_disk_io_error("open_publication_root", publication_root_path, err);
            })
            .map_err(map_startup_root_io_error)?;
        // On Windows the configured endpoint may be a junction, subst drive, or
        // mapped path. Use the final path from the pinned root handle for every
        // subsequent path-based operation so retargeting the configured alias
        // cannot split ordinary IO from handle-relative publication.
        let root = publication_root.path().to_path_buf();
        let (format_device, format_file_id) = publication_root
            .physical_identity()
            .inspect_err(|err| {
                log_startup_disk_io_error("physical_identity", &root, err);
            })
            .map_err(map_startup_root_io_error)?;
        let format_control_key =
            PathBuf::from(format!(".rustfs-format-control/{format_device:x}/{}", Uuid::from_bytes(format_file_id)));

        #[cfg(target_os = "linux")]
        let (mount_lease, io_root, mount_lease_identity) = (
            publication_root.directory().clone(),
            publication_root.io_path().to_path_buf(),
            replacement_mount_identity_for_fd(publication_root.directory()),
        );
        #[cfg(not(target_os = "linux"))]
        let io_root = Self::open_mount_lease(&root)?;

        #[cfg(target_os = "linux")]
        if let Some(roots) = std::env::var_os(rustfs_config::ENV_HEAL_REPLACEMENT_MOUNT_ROOTS) {
            let configured_path = Path::new(&endpoint_path);
            if let Some(expected) = configured_mount_root(configured_path, &root, std::env::split_paths(&roots))
                && mount_identity_at_boundary(configured_path, &root, &expected, mount_lease_identity).is_none()
            {
                let err = DiskError::VolumeNotFound;
                log_startup_disk_error("configured_mount_unavailable", &root, &err);
                return Err(err);
            }
        }

        // A persisted reserve can also make a full disk writable after restart.
        let reserve_root = io_root.clone();
        let lease = os::acquire_namespace_mutation_lease_with_owner(&io_root, None).await;
        let delete_reserve = os::run_blocking_namespace_operation_with_sync(lease, true, move || {
            let reserve = delete_reserve::DeleteReserve::acquire(&reserve_root)?;
            let _ = reserve.release_if_low();
            Ok(reserve)
        })
        .await
        .inspect_err(|err| {
            log_startup_disk_io_error("delete_reserve_acquire", &root, err);
        })
        .map_err(map_startup_root_io_error)?;
        Self::check_startup_writable(&publication_root, &root).await?;
        multipart_source_state::invalidate_active_multipart_sources_under(&io_root);
        multipart_source_state::invalidate_active_multipart_sources_under(&root);

        let publication_history = os::register_native_publication_root(&root, &io_root);

        #[cfg(all(test, target_os = "linux"))]
        os::prepared_publication_test_hooks::run(os::prepared_publication_test_hooks::Stage::BeforeDataUsageLayout, &root);

        ensure_data_usage_layout(&io_root)
            .await
            .map_err(|e| e.narrow_to_disk().unwrap_or_else(DiskError::other))
            .inspect_err(|err| {
                log_startup_disk_error("ensure_data_usage_layout", &root, err);
            })?;

        let reserve = delete_reserve.clone();
        let lease = os::acquire_namespace_mutation_lease_with_owner(&io_root, None).await;
        os::run_blocking_namespace_operation_with_sync(lease, true, move || {
            // Reservation is best effort: a legacy full disk must remain readable.
            let _ = reserve.initialize();
            Ok(())
        })
        .await
        .map_err(DiskError::from)?;

        // Use optimized path resolution instead of absolutize_virtually
        let format_path = root.join(RUSTFS_META_BUCKET).join(super::FORMAT_CONFIG_FILE);
        let io_format_path = io_root.join(RUSTFS_META_BUCKET).join(super::FORMAT_CONFIG_FILE);
        debug!(
            event = EVENT_DISK_LOCAL_STARTUP_CLEANUP,
            component = LOG_COMPONENT_ECSTORE,
            subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
            root = ?root,
            format_path = ?format_path,
            state = "format_path_resolved",
            "Local disk format path resolved"
        );
        let (format_data, format_meta) = read_file_exists(&io_format_path, &publication_root)
            .await
            .inspect_err(|err| {
                log_startup_disk_error("read_format_json", &io_format_path, err);
            })?;

        let mut id = None;
        // let mut format_legacy = false;
        let mut format_last_check = None;
        let mut slot_cohort = None;

        if !format_data.is_empty() {
            let s = format_data.as_ref();
            let fm = FormatV3::try_from(s).map_err(Error::other)?;
            let (set_idx, disk_idx) = fm.find_disk_index_by_disk_id(fm.erasure.this)?;

            if set_idx as i32 != ep.set_idx || disk_idx as i32 != ep.disk_idx {
                return Err(DiskError::InconsistentDisk);
            }

            id = Some(fm.erasure.this);
            // format_legacy = fm.erasure.distribution_algo == DistributionAlgoVersion::V1;
            format_last_check = Some(OffsetDateTime::now_utc());
            if let Some(cohort) = fm.erasure.sets.get(set_idx) {
                slot_cohort = Some(CachedSlotCohort {
                    disk_id: fm.erasure.this,
                    data: format_data.clone(),
                    set: set_idx,
                    physical_slot: disk_idx,
                    disk_ids: cohort.clone(),
                });
            }
        }

        // Replay only after the disk format and slot have been checked,
        // before startup cleanup or requests can touch the namespace.
        let (log_root, log_enabled) = (io_root.clone(), delete_log::enabled());
        let log_publication_root = publication_root.clone();
        let lease = os::acquire_namespace_mutation_lease_with_owner(&io_root, None).await;
        let delete_log = os::run_blocking_namespace_operation_with_sync(lease, true, move || {
            // The async caller can be cancelled before the worker opens its own
            // handle. Keep the descriptor behind log_root alive until then.
            let _publication_root = log_publication_root;
            delete_log::DeleteLog::open(&log_root, log_enabled)
        })
        .await
        .inspect_err(|err| {
            log_startup_disk_io_error("delete_log_replay", &root, err);
        })
        .map_err(map_startup_root_io_error)?;

        let startup_cleanup_ready = Arc::new(AtomicU32::new(u32::from(!cleanup)));
        let startup_cleanup_notify = Arc::new(Notify::new());

        if cleanup
            && let Err(err) = Self::cleanup_tmp_on_startup(
                &io_root,
                &publication_root,
                startup_cleanup_ready.clone(),
                startup_cleanup_notify.clone(),
            )
            .await
        {
            startup_cleanup_ready.store(1, Ordering::Release);
            startup_cleanup_notify.notify_waiters();
            warn!(
                event = EVENT_DISK_LOCAL_STARTUP_CLEANUP,
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
                root = ?root,
                state = "failed",
                error = ?err,
                "Local disk startup cleanup failed"
            );
        }

        let format_info = FormatInfo {
            id,
            data: format_data,
            file_info: format_meta,
            last_check: format_last_check,
            slot_cohort,
        };
        let root_clone = root.clone();
        let cached_physical_device_ids: Arc<OnceLock<Vec<String>>> = Arc::new(OnceLock::new());
        let update_fn: UpdateFn<DiskInfo> = Box::new(move || {
            let disk_id = id;
            let root = root_clone.clone();
            let physical_device_ids_cell = Arc::clone(&cached_physical_device_ids);
            Box::pin(async move {
                let root_disk_threshold = runtime_sources::root_disk_threshold_for_erasure_disk().await;
                let probe =
                    tokio::task::spawn_blocking(move || -> Result<(rustfs_utils::os::DiskInfo, bool, Vec<String>, bool)> {
                        let drive_path = root.to_string_lossy().to_string();
                        check_path_length(&drive_path)?;
                        let disk_info = win32_volume_path(Path::new(&drive_path))
                            .and_then(|volume_path| get_info(&volume_path))
                            .inspect_err(|err| {
                                log_startup_disk_io_error("get_disk_info_stat", Path::new(&drive_path), err);
                            })?;
                        let is_root_disk = match root_disk_threshold {
                            Some(threshold) if threshold > 0 => disk_info.total <= threshold,
                            Some(_) => is_root_disk(&drive_path, SLASH_SEPARATOR).unwrap_or_default(),
                            None => false,
                        };
                        let physical_device_ids = physical_device_ids_cell
                            .get_or_init(|| {
                                match win32_volume_path(&root).and_then(|volume_path| {
                                    rustfs_utils::os::get_physical_device_ids(volume_path.to_string_lossy().as_ref())
                                }) {
                                    Ok(ids) => ids,
                                    Err(err) => {
                                        warn!(
                                            event = EVENT_DISK_LOCAL_STARTUP_CLEANUP,
                                            component = LOG_COMPONENT_ECSTORE,
                                            subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
                                            root = ?root,
                                            state = "physical_device_id_lookup_failed",
                                            error = ?err,
                                            "Disk local startup metadata lookup failed"
                                        );
                                        Vec::new()
                                    }
                                }
                            })
                            .clone();
                        // An erasure-set heal drops a marker on the disks it is
                        // rebuilding (see rustfs-heal); surface it so scanner
                        // coordination, lock selection and admin/metrics see
                        // the rebuild. Refreshed with this cache (~2s).
                        let healing = root
                            .join(RUSTFS_META_BUCKET)
                            .join(super::HEALING_MARKER_PATH)
                            .try_exists()
                            .unwrap_or(false);
                        Ok((disk_info, is_root_disk, physical_device_ids, healing))
                    })
                    .await
                    .map_err(DiskError::from)?;

                match probe {
                    Ok((info, is_root_disk, physical_device_ids, healing)) => Ok(DiskInfo {
                        total: info.total,
                        free: info.free,
                        used: info.used,
                        used_inodes: info.files.saturating_sub(info.ffree),
                        free_inodes: info.ffree,
                        major: info.major,
                        minor: info.minor,
                        fs_type: info.fstype,
                        root_disk: is_root_disk,
                        physical_device_ids,
                        id: disk_id,
                        healing,
                        ..Default::default()
                    }),
                    Err(err) => Err(err.into()),
                }
            })
        });

        let cache = Cache::new(
            update_fn,
            Duration::from_secs(2),
            Opts {
                return_last_good: true,
                no_wait: true,
            },
        );

        // TODO(backlog): add O_DIRECT I/O support for performance-critical paths
        // TODO(backlog): populate DiskInfo in constructor
        let multipart_index = multipart_index::IndexOwner::acquire(&publication_root, &root, &io_root)?;
        let blocking_queue = multipart_index.attach_blocking_queue(&root, &io_root);
        super::dir_listing_cache::register_disk_root(&[root.as_path(), io_root.as_path()]);
        let mut disk = Self {
            delete_reserve,
            delete_log,
            multipart_index,
            root: root.clone(),
            publication_root,
            publication_history,
            multipart_proof_authority: parking_lot::RwLock::new(None),
            missing_abort_fences: Arc::new(multipart_source_state::MissingAbortFenceSet::default()),
            usage_watch_binding: Arc::new(super::usage_watch::DiskUsageWatchBinding::default()),
            io_root: io_root.clone(),
            #[cfg(target_os = "linux")]
            mount_lease: mount_lease.clone(),
            #[cfg(target_os = "linux")]
            mount_lease_identity,
            endpoint: ep.clone(),
            endpoint_pool_idx: std::sync::atomic::AtomicI32::new(ep.pool_idx),
            format_path,
            io_format_path,
            format_info: Arc::new(RwLock::new(format_info)),
            format_control_key,
            disk_info_cache: Arc::new(cache),
            scanning: Arc::new(AtomicU32::new(0)),
            listing_read_ahead: AtomicBool::new(false),
            rotational: Default::default(),
            fstype: Default::default(),
            minor: Default::default(),
            major: Default::default(),
            nrrequests: Default::default(),
            // // format_legacy,
            // format_file_info: Mutex::new(format_meta),
            // format_data: Mutex::new(format_data),
            // format_last_check: Mutex::new(format_last_check),
            path_cache: Arc::new(ParkingLotRwLock::new(HashMap::with_capacity(2048))),
            current_dir: Arc::new(OnceLock::new()),
            startup_cleanup_ready,
            startup_cleanup_notify,
            pending_trash: Arc::new(Notify::new()),
            exit_signal: None,
            io_backend: build_local_io_backend(
                io_root.clone(),
                #[cfg(target_os = "linux")]
                mount_lease,
            )
            .await,
            file_sync_permits: os::disk_file_sync_limiter(&root),
            #[cfg(target_os = "linux")]
            inline_sync: None,
            blocking_queue,
            snapshot_leases: Arc::new(ParkingLotMutex::new(SnapshotLeaseRegistry::default())),
            volume_mutation_fences: volume_mutation_fence_registry(&root),
            append_directory_synced: Arc::new(ParkingLotMutex::new(HashSet::new())),
            #[cfg(unix)]
            pool_meta_durable_head: ParkingLotMutex::new(None),
        };
        let (info, _root) = get_disk_info(root.clone()).await.inspect_err(|err| {
            log_startup_disk_error("get_disk_info", &root, err);
        })?;
        disk.major = info.major;
        disk.minor = info.minor;
        disk.fstype = info.fstype;
        #[cfg(target_os = "linux")]
        {
            disk.inline_sync = inline_sync::InlineSync::for_filesystem(&disk.fstype);
        }

        // if root {
        //     return Err(Error::new(DiskError::DriveIsRoot));
        // }

        if info.nrrequests > 0 {
            disk.nrrequests = info.nrrequests;
        }

        if info.rotational {
            disk.rotational = true;
        }

        disk.make_meta_volumes().await.inspect_err(|err| {
            log_startup_disk_error("make_meta_volumes", &disk.root, err);
        })?;

        // Existing directories may be readable but owned by the UID of an old
        // container. mkdir_all alone does not establish that they are writable.
        for directory in [
            RUSTFS_META_BUCKET,
            ".rustfs.sys/buckets",
            RUSTFS_META_MULTIPART_BUCKET,
            ".rustfs.sys/config",
            RUSTFS_META_TMP_BUCKET,
            RUSTFS_META_TMP_DELETED_BUCKET,
            ".rustfs.sys/datausage",
            ".rustfs.sys/datausage/state",
        ] {
            Self::check_startup_writable(&disk.publication_root, &disk.root.join(directory)).await?;
        }

        let (exit_tx, exit_rx) = tokio::sync::broadcast::channel(1);
        disk.exit_signal = Some(exit_tx);

        let io_root = disk.io_root.clone();
        let publication_root = disk.publication_root.clone();
        tokio::spawn(Self::cleanup_deleted_objects_loop(
            io_root,
            publication_root,
            #[cfg(target_os = "linux")]
            disk.mount_lease.clone(),
            disk.multipart_index.clone(),
            disk.pending_trash.clone(),
            exit_rx,
        ));
        debug!(
            event = EVENT_DISK_LOCAL_STARTUP_CLEANUP,
            component = LOG_COMPONENT_ECSTORE,
            subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
            endpoint = %disk.endpoint,
            root = ?disk.root,
            state = "created",
            "Local disk created"
        );
        Ok(disk)
    }

    async fn cleanup_deleted_objects_loop(
        root: PathBuf,
        publication_root: os::PublicationRoot,
        #[cfg(target_os = "linux")] mount_lease: Arc<std::fs::File>,
        multipart_index: Arc<multipart_index::IndexOwner>,
        pending_trash: Arc<Notify>,
        mut exit_rx: tokio::sync::broadcast::Receiver<()>,
    ) {
        // The multipart index bootstrap rides this task instead of its own:
        // the disk lifecycle accounts for exactly this background task, and
        // stopping the disk abandons the scan (a reconnect resumes it).
        if let Some(bootstrap) = multipart_index.start() {
            tokio::select! {
                _ = bootstrap => {}
                _ = exit_rx.recv() => return,
            }
        }
        drop(multipart_index);
        let start_at = Instant::now() + DELETED_OBJECTS_CLEANUP_INTERVAL;
        let mut interval = interval_at(start_at, DELETED_OBJECTS_CLEANUP_INTERVAL);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                cleanup = DiskCleanup::next(&mut interval, &pending_trash) => {
                    let root = root.clone();
                    let publication_root = publication_root.clone();
                    #[cfg(target_os = "linux")]
                    let mount_lease = mount_lease.clone();
                    if let Err(err) = super::cleanup_runtime::run_gc(move |budget| async move {
                        // Queued/detached scans must keep /proc/self/fd paths
                        // attached to the original mount after LocalDisk drops.
                        #[cfg(target_os = "linux")]
                        let _mount_lease = mount_lease;
                        if let Err(err) = Self::cleanup_deleted_objects(root.clone(), &budget, &cleanup).await {
                            error!(
                                event = EVENT_DISK_LOCAL_BACKGROUND_CLEANUP,
                                component = LOG_COMPONENT_ECSTORE,
                                subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
                                task = "deleted_objects",
                                state = "failed",
                                error = ?err,
                                "Disk local background cleanup failed"
                            );
                        }
                        if matches!(cleanup, DiskCleanup::TrashBatch(_)) {
                            return Ok(());
                        }
                        if let Err(err) = Self::cleanup_stale_tmp_objects(root.clone(), &publication_root, &budget).await {
                            error!(
                                event = EVENT_DISK_LOCAL_BACKGROUND_CLEANUP,
                                component = LOG_COMPONENT_ECSTORE,
                                subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
                                task = "stale_tmp_objects",
                                state = "failed",
                                error = ?err,
                                "Disk local background cleanup failed"
                            );
                        }
                        Ok(())
                    }).await {
                        error!(
                            event = EVENT_DISK_LOCAL_BACKGROUND_CLEANUP,
                            component = LOG_COMPONENT_ECSTORE,
                            subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
                            task = "cleanup_dispatch",
                            state = "failed",
                            error = ?err,
                            "Disk local background cleanup failed"
                        );
                    }
                }
                _ = exit_rx.recv() => {
                    info!(
                        event = EVENT_DISK_LOCAL_BACKGROUND_CLEANUP,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
                        task = "deleted_objects_loop",
                        state = "stopped",
                        "Disk local background cleanup loop stopped"
                    );
                    break;
                }
            }
        }
    }

    fn meta_path(root: &Path, meta_path: &str) -> PathBuf {
        #[cfg(windows)]
        let meta_path = meta_path.replace('/', "\\");
        #[cfg(not(windows))]
        let meta_path = meta_path.to_string();

        root.join(meta_path)
    }

    async fn cleanup_tmp_on_startup(
        root: &Path,
        publication_root: &os::PublicationRoot,
        startup_cleanup_ready: Arc<AtomicU32>,
        startup_cleanup_notify: Arc<Notify>,
    ) -> Result<()> {
        let tmp_path = Self::meta_path(root, RUSTFS_META_TMP_BUCKET);
        let tmp_old_path = Self::meta_path(root, RUSTFS_META_TMP_OLD_BUCKET).join(Uuid::new_v4().to_string());

        rename_all_ignore_missing_source(&tmp_path, &tmp_old_path, root, publication_root)
            .await
            .inspect_err(|err| {
                log_startup_disk_error("cleanup_tmp_rename_all", &tmp_path, err);
            })?;

        let tmp_deleted_path = Self::meta_path(root, RUSTFS_META_TMP_DELETED_BUCKET);
        tokio::fs::create_dir_all(&tmp_deleted_path).await.inspect_err(|err| {
            log_startup_disk_io_error("cleanup_tmp_create_deleted_dir", &tmp_deleted_path, err);
        })?;

        let tmp_old_root = Self::meta_path(root, RUSTFS_META_TMP_OLD_BUCKET);
        tokio::spawn(async move {
            if let Err(err) = tokio::fs::remove_dir_all(&tmp_old_root).await
                && err.kind() != ErrorKind::NotFound
            {
                log_startup_disk_io_error("cleanup_tmp_remove_old_dir", &tmp_old_root, &err);
            }
            startup_cleanup_ready.store(1, Ordering::Release);
            startup_cleanup_notify.notify_waiters();
        });

        Ok(())
    }

    async fn wait_for_startup_cleanup(&self) {
        if self.startup_cleanup_ready.load(Ordering::Acquire) != 0 {
            return;
        }

        if wait_for_startup_cleanup_signal(
            self.startup_cleanup_ready.as_ref(),
            self.startup_cleanup_notify.as_ref(),
            STARTUP_CLEANUP_WAIT_TIMEOUT,
        )
        .await
        {
            debug!(disk = %self.endpoint, "startup cleanup barrier released before walk_dir");
        } else {
            warn!(
                event = EVENT_DISK_LOCAL_STARTUP_CLEANUP,
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
                disk = %self.endpoint,
                timeout_ms = STARTUP_CLEANUP_WAIT_TIMEOUT.as_millis(),
                state = "timed_out",
                "Disk local startup cleanup barrier timed out"
            );
        }
    }

    async fn cleanup_stale_tmp_objects(
        root: PathBuf,
        publication_root: &os::PublicationRoot,
        budget: &super::cleanup_runtime::GcBudget,
    ) -> Result<()> {
        Self::cleanup_stale_tmp_objects_with_expiry(root, publication_root, STALE_TMP_OBJECT_EXPIRY, budget).await
    }

    async fn cleanup_stale_tmp_objects_with_expiry(
        root: PathBuf,
        publication_root: &os::PublicationRoot,
        expiry: Duration,
        budget: &super::cleanup_runtime::GcBudget,
    ) -> Result<()> {
        let tmp_path = Self::meta_path(&root, RUSTFS_META_TMP_BUCKET);
        let mut entries = match budget.step(async { Ok(fs::read_dir(&tmp_path).await?) }).await {
            Ok(entries) => entries,
            Err(e) => {
                if matches!(&e, DiskError::Io(err) if err.kind() == ErrorKind::NotFound) {
                    return Ok(());
                }
                return Err(e);
            }
        };

        loop {
            let more = budget
                .step(async {
                    let Some(entry) = entries.next_entry().await? else {
                        return Ok(false);
                    };
                    Self::cleanup_stale_tmp_entry(entry, &root, publication_root, expiry).await?;
                    Ok(true)
                })
                .await?;
            if !more {
                break;
            }
        }

        Ok(())
    }

    async fn cleanup_stale_tmp_entry(
        entry: fs::DirEntry,
        root: &Path,
        publication_root: &os::PublicationRoot,
        expiry: Duration,
    ) -> Result<()> {
        let name = entry.file_name().to_string_lossy().to_string();
        if name.is_empty() || name == "." || name == ".." || name == ".trash" {
            return Ok(());
        }
        // An entry can disappear after `read_dir` enumerated it. Skip the
        // vanished path instead of aborting the whole sweep; other I/O errors
        // still fail the cleanup task.
        let file_type = match entry.file_type().await {
            Ok(file_type) => file_type,
            Err(error) if error.kind() == ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(error.into()),
        };
        if !file_type.is_dir() {
            return Ok(());
        }
        let metadata = match entry.metadata().await {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(error.into()),
        };
        let Some(age) = metadata.modified().ok().and_then(|modified| modified.elapsed().ok()) else {
            return Ok(());
        };
        if age <= expiry {
            return Ok(());
        }
        let staging = Self::meta_path(publication_root.path(), RUSTFS_META_TMP_BUCKET).join(entry.file_name());
        let owner = os::acquire_namespace_mutation_lease_with_owner(&staging, None).await;
        // An active publisher may have consumed or refreshed this entry while
        // GC waited. Recheck the actual path before moving the whole prefix.
        let metadata = match fs::symlink_metadata(entry.path()).await {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(error.into()),
        };
        if !metadata.is_dir()
            || metadata
                .modified()
                .ok()
                .and_then(|modified| modified.elapsed().ok())
                .is_none_or(|age| age <= expiry)
        {
            return Ok(());
        }
        let target_path = Self::meta_path(root, RUSTFS_META_TMP_DELETED_BUCKET).join(Uuid::new_v4().to_string());
        os::rename_all_with_owner(
            entry.path(),
            target_path,
            Self::meta_path(root, RUSTFS_META_BUCKET),
            publication_root,
            Some(owner),
        )
        .await?;
        Ok(())
    }

    async fn cleanup_deleted_objects(
        root: PathBuf,
        budget: &super::cleanup_runtime::GcBudget,
        cleanup: &DiskCleanup,
    ) -> Result<()> {
        let trash = Self::meta_path(&root, RUSTFS_META_TMP_DELETED_BUCKET);
        let mut entries = match budget.step(async { Ok(fs::read_dir(&trash).await?) }).await {
            Ok(entries) => entries,
            Err(e) => {
                if matches!(&e, DiskError::Io(err) if err.kind() == ErrorKind::NotFound) {
                    return Ok(());
                }
                return Err(e);
            }
        };

        let mut processed = 0;
        loop {
            let more = budget
                .step(async {
                    let Some(entry) = entries.next_entry().await? else {
                        return Ok(false);
                    };
                    Self::cleanup_trash_entry(entry, &trash).await?;
                    Ok(true)
                })
                .await?;
            if !more {
                break;
            }
            if let DiskCleanup::TrashBatch(pending) = cleanup {
                processed += 1;
                if processed == TRASH_BATCH_LIMIT {
                    // There may be a tail even if the last writer has already stopped.
                    pending.notify_one();
                    break;
                }
            }
        }

        Ok(())
    }

    async fn cleanup_trash_entry(entry: fs::DirEntry, trash: &Path) -> Result<()> {
        let name = entry.file_name().to_string_lossy().to_string();
        if name.is_empty() || name == "." || name == ".." {
            return Ok(());
        }
        let path = trash.join(name);
        let result = async {
            let is_dir = entry.file_type().await?.is_dir();
            #[cfg(windows)]
            {
                // Competing recursive deletions can deny each other's directory
                // handles. Keep ownership until the blocking operation returns.
                let lease = os::acquire_namespace_mutation_lease_with_owner(&path, None).await;
                let path = path.clone();
                os::run_blocking_namespace_operation(lease, move || {
                    if is_dir {
                        std::fs::remove_dir_all(path)
                    } else {
                        std::fs::remove_file(path)
                    }
                })
                .await
            }
            #[cfg(not(windows))]
            {
                if is_dir {
                    fs::remove_dir_all(&path).await
                } else {
                    fs::remove_file(&path).await
                }
            }
        }
        .await;
        match result {
            // Windows can report ERROR_ACCESS_DENIED while another remover
            // still holds the deleted entry open. Allow up to 150 ms for that
            // deletion to settle, but only explicit absence proves completion.
            #[cfg(windows)]
            Err(err) if err.raw_os_error() == Some(5) => {
                for delay_ms in [0, 10, 20, 40, 80] {
                    if delay_ms != 0 {
                        tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                    }
                    // Do not follow links or treat a failed probe as absence.
                    if fs::symlink_metadata(&path)
                        .await
                        .is_err_and(|probe| probe.kind() == ErrorKind::NotFound)
                    {
                        return Ok(());
                    }
                }
                Err(err.into())
            }
            Err(err) if err.kind() != ErrorKind::NotFound => Err(err.into()),
            _ => Ok(()),
        }
    }

    fn is_valid_volname(volname: &str) -> bool {
        if volname.len() < 3 {
            return false;
        }

        #[cfg(target_os = "windows")]
        {
            // Windows volume names must not include reserved characters.
            // This regular expression matches disallowed characters.
            if volname.contains('|')
                || volname.contains('<')
                || volname.contains('>')
                || volname.contains('?')
                || volname.contains('*')
                || volname.contains(':')
                || volname.contains('"')
                || volname.contains('\\')
            {
                return false;
            }
        }

        true
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn check_format_json(&self) -> Result<Metadata> {
        let path = self.io_format_path.clone();
        #[cfg(target_os = "linux")]
        let mount_lease = self.mount_lease.clone();
        Ok(spawn_blocking_with_disk_io_permit(None, move || {
            // The proc-fd path must survive cancellation and disk retirement.
            #[cfg(target_os = "linux")]
            let _mount_lease = mount_lease;
            #[cfg(test)]
            run_format_probe_hook(&path, false);
            #[cfg(all(any(test, feature = "test-util"), not(windows)))]
            os::prepared_publication_test_hooks::run(os::prepared_publication_test_hooks::Stage::NativeReadOpen, &path);
            std::fs::metadata(path)
        })
        .await
        .map_err(DiskError::from)?
        .map_err(to_unformatted_disk_error)?)
    }

    async fn read_format_json(&self) -> Result<Vec<u8>> {
        let path = self.io_format_path.clone();
        #[cfg(target_os = "linux")]
        let mount_lease = self.mount_lease.clone();
        Ok(spawn_blocking_with_disk_io_permit(None, move || {
            // The proc-fd path must survive cancellation and disk retirement.
            #[cfg(target_os = "linux")]
            let _mount_lease = mount_lease;
            #[cfg(test)]
            run_format_probe_hook(&path, true);
            #[cfg(all(any(test, feature = "test-util"), not(windows)))]
            os::prepared_publication_test_hooks::run(os::prepared_publication_test_hooks::Stage::NativeReadOpen, &path);
            std::fs::read(path)
        })
        .await
        .map_err(DiskError::from)?
        .map_err(to_unformatted_disk_error)?)
    }

    async fn check_startup_writable(publication_root: &os::PublicationRoot, path: &Path) -> Result<()> {
        let root = publication_root.clone();
        let probe_path = path.to_path_buf();
        let probe = tokio::task::spawn_blocking(move || root.check_writable(&probe_path));
        match timeout(crate::disk::disk_store::get_max_timeout_duration(), probe).await {
            Ok(result) => result
                .map_err(DiskError::other)?
                .inspect_err(|err| log_startup_disk_io_error("check_writable", path, err))
                .map_err(|err| {
                    if err.kind() == ErrorKind::PermissionDenied {
                        DiskError::FileAccessDenied
                    } else {
                        DiskError::from(err)
                    }
                }),
            Err(_) => {
                log_startup_disk_error("check_writable", path, &DiskError::Timeout);
                Err(DiskError::Timeout)
            }
        }
    }

    async fn make_meta_volumes(&self) -> Result<()> {
        let buckets = format!("{RUSTFS_META_BUCKET}/{BUCKET_META_PREFIX}");
        let multipart = format!("{}/{}", RUSTFS_META_BUCKET, "multipart");
        let config = format!("{}/{}", RUSTFS_META_BUCKET, "config");
        let tmp = format!("{}/{}", RUSTFS_META_BUCKET, "tmp");

        let defaults = vec![
            buckets.as_str(),
            multipart.as_str(),
            config.as_str(),
            tmp.as_str(),
            RUSTFS_META_TMP_DELETED_BUCKET,
        ];

        self.make_volumes(defaults).await
    }

    /// Resolve a caller-visible path beneath the configured disk root.
    pub fn resolve_abs_path(&self, path: impl AsRef<Path>) -> Result<PathBuf> {
        Ok(Self::resolve_abs_path_from(&self.root, path.as_ref()))
    }

    #[allow(dead_code, reason = "asserted by this file's tests (backlog#1823)")]
    fn io_resolve_abs_path(&self, path: impl AsRef<Path>) -> PathBuf {
        let path_ref = path.as_ref();
        let path_str = path_ref.to_string_lossy();

        // Fast cache read
        {
            let cache = self.path_cache.read();
            if let Some(cached_path) = cache.get(path_str.as_ref()) {
                return cached_path.clone();
            }
        }

        let normalized = Self::resolve_abs_path_from(self.io_root(), path_ref);

        // Cache the result
        {
            let mut cache = self.path_cache.write();

            // Simple cache size control
            if cache.len() >= 4096 {
                // Clear half the cache - simple eviction strategy
                let keys_to_remove: Vec<_> = cache.keys().take(cache.len() / 2).cloned().collect();
                for key in keys_to_remove {
                    cache.remove(&key);
                }
            }

            cache.insert(path_str.into_owned(), normalized.clone());
        }

        normalized
    }

    fn resolve_abs_path_from(root: &Path, path: &Path) -> PathBuf {
        let abs_path = if path.is_absolute() {
            path.to_path_buf()
        } else {
            #[cfg(windows)]
            {
                root.join(path.to_string_lossy().replace('/', "\\"))
            }
            #[cfg(not(windows))]
            {
                root.join(path)
            }
        };

        normalize_path_components(abs_path)
    }

    // Get the absolute path of an object
    pub fn get_object_path(&self, bucket: &str, key: &str) -> Result<PathBuf> {
        local_disk_object_path(&self.root, bucket, key)
    }

    // Get the absolute path of a bucket
    pub fn get_bucket_path(&self, bucket: &str) -> Result<PathBuf> {
        local_disk_bucket_path(&self.root, bucket)
    }

    /// Validate a shard read path before reserving staging capacity.
    ///
    /// # Errors
    /// Rejects noncanonical volume or key segments.
    #[cfg(target_os = "linux")]
    pub fn validate_shard_for_read(&self, volume: &str, key: &str) -> std::io::Result<()> {
        shard::validate(volume, key)
    }

    /// Open a shard relative to this disk's mount lease and a pinned volume.
    /// The caller must run the open and subsequent reads on a blocking thread.
    ///
    /// # Errors
    /// Rejects noncanonical paths, symlinks and escapes, and propagates I/O errors.
    #[cfg(target_os = "linux")]
    pub fn open_shard_for_read(&self, volume: &str, key: &str) -> std::io::Result<std::fs::File> {
        shard::open(&self.mount_lease, volume, key)
    }

    #[cfg(any(unix, test, feature = "test-util"))]
    pub(crate) fn get_object_path_for_io(&self, bucket: &str, key: &str) -> Result<PathBuf> {
        self.io_get_object_path(bucket, key)
    }

    pub(crate) fn get_bucket_path_for_io(&self, bucket: &str) -> Result<PathBuf> {
        self.io_get_bucket_path(bucket)
    }

    #[cfg(target_os = "macos")]
    pub(super) fn metadata_path_too_long(&self, bucket: &str, key: &str) -> bool {
        let root = self.io_root();
        // Avoid building paths for ordinary PUTs. Near the limit, use the
        // commit path builder so normalization and separators agree exactly.
        if root.as_os_str().len() + bucket.len() + key.len() + STORAGE_FORMAT_FILE.len() + 3 <= os::MACOS_PATH_LIMIT {
            return false;
        }
        let (_, path) = build_local_disk_object_path(root, bucket, &format!("{key}/{STORAGE_FORMAT_FILE}"));
        path.to_string_lossy().len() > os::MACOS_PATH_LIMIT
    }

    fn io_get_object_path(&self, bucket: &str, key: &str) -> Result<PathBuf> {
        Ok(self.io_get_bucket_and_object_path(bucket, key)?.1)
    }

    fn io_get_bucket_and_object_path(&self, bucket: &str, key: &str) -> Result<(PathBuf, PathBuf)> {
        self.local_disk_bucket_and_object_path(self.io_root(), bucket, key)
    }

    fn io_get_checked_read_paths(&self, bucket: &str, key: &str) -> Result<(PathBuf, PathBuf)> {
        let (bucket_path, path) = self.io_get_bucket_and_object_path(bucket, key)?;
        #[cfg(test)]
        read_path_tests::before_bucket_recheck();
        // Reuse the buffer, not the validation result: retain the bucket
        // recheck after the full object-path check and before queued IO.
        self.check_valid_path(&bucket_path)?;
        Ok((bucket_path, path))
    }

    /// Only for operations that open through PublicationRoot or a commit guard:
    /// Linux checks containment and symlinks at the actual open, off the runtime;
    /// other platforms retain their preflight checks.
    fn io_get_object_open_path(&self, bucket: &str, key: &str) -> Result<PathBuf> {
        #[cfg(target_os = "linux")]
        {
            if is_clean_relative_segment(bucket) && is_clean_relative_segment(key) {
                let root = self.io_root();
                let mut path = PathBuf::with_capacity(root.as_os_str().len() + bucket.len() + key.len() + 2);
                path.push(root);
                path.push(bucket);
                path.push(key);
                return Ok(path);
            }
            let (bucket_path, path) = build_local_disk_object_path(self.io_root(), bucket, key);
            check_local_disk_object_path_components(self.io_root(), &bucket_path, &path)?;
            Ok(path)
        }
        #[cfg(not(target_os = "linux"))]
        self.io_get_object_path(bucket, key)
    }

    /// Only for operations that open through PublicationRoot or a commit guard:
    /// Linux checks containment and symlinks at the actual open, off the runtime;
    /// other platforms retain their preflight checks.
    fn io_get_bucket_and_object_open_path(&self, bucket: &str, key: &str) -> Result<(PathBuf, PathBuf)> {
        #[cfg(target_os = "linux")]
        {
            if is_clean_relative_segment(bucket) && is_clean_relative_segment(key) {
                let bucket_path = self.io_root().join(bucket);
                let path = bucket_path.join(key);
                return Ok((bucket_path, path));
            }
            let (bucket_path, path) = build_local_disk_object_path(self.io_root(), bucket, key);
            let normalized = check_local_disk_object_path_components(self.io_root(), &bucket_path, &path)?;
            if matches!(normalized, std::borrow::Cow::Owned(_)) {
                reject_local_disk_symlink_components_at(self.io_root(), &self.mount_lease, &normalized)?;
            }
            Ok((bucket_path, path))
        }
        #[cfg(not(target_os = "linux"))]
        self.io_get_checked_read_paths(bucket, key)
    }

    fn io_get_bucket_path(&self, bucket: &str) -> Result<PathBuf> {
        self.local_disk_bucket_path(self.io_root(), bucket)
    }

    #[cfg(target_os = "linux")]
    fn stat_volume_linux(&self, volume: &str) -> Result<Option<Metadata>> {
        use rustix::fs::{Mode, OFlags, ResolveFlags, openat2};
        use rustix::io::Errno;

        let bucket_path = normalize_path_components(build_local_disk_bucket_path(self.io_root(), volume));
        let Ok(relative) = bucket_path.strip_prefix(self.io_root()) else {
            return Err(DiskError::InvalidPath);
        };
        if relative.as_os_str().is_empty() {
            return Ok(None);
        }
        match openat2(
            &self.mount_lease,
            relative,
            OFlags::PATH | OFlags::CLOEXEC,
            Mode::empty(),
            ResolveFlags::BENEATH | ResolveFlags::NO_SYMLINKS,
        ) {
            Ok(fd) => std::fs::File::from(fd)
                .metadata()
                .map(Some)
                .map_err(|e| to_volume_error(e).into()),
            Err(Errno::NOSYS) => Ok(None),
            Err(Errno::LOOP | Errno::XDEV) => Err(DiskError::InvalidPath),
            Err(Errno::NOENT) => {
                if let Some(parent) = relative.parent().filter(|parent| !parent.as_os_str().is_empty()) {
                    match validate_existing_local_disk_prefix_at(&self.mount_lease, parent) {
                        Ok(()) => {}
                        Err(LocalDiskPathValidationAtError::Unsupported) => return Ok(None),
                        Err(LocalDiskPathValidationAtError::InvalidPath) => return Err(DiskError::InvalidPath),
                        Err(LocalDiskPathValidationAtError::Io(err)) => return Err(to_file_error(err).into()),
                    }
                }
                Err(DiskError::VolumeNotFound)
            }
            Err(err) => Err(to_volume_error(std::io::Error::from(err)).into()),
        }
    }

    fn local_disk_bucket_and_object_path(&self, root: &Path, bucket: &str, key: &str) -> Result<(PathBuf, PathBuf)> {
        let (bucket_path, path) = build_local_disk_object_path(root, bucket, key);
        #[cfg(target_os = "linux")]
        {
            check_local_disk_valid_object_path_at(root, &self.mount_lease, &bucket_path, &path)?;
        }
        #[cfg(not(target_os = "linux"))]
        {
            check_local_disk_valid_object_path(root, &bucket_path, &path)?;
        }
        Ok((bucket_path, path))
    }

    fn local_disk_bucket_path(&self, root: &Path, bucket: &str) -> Result<PathBuf> {
        let bucket_path = build_local_disk_bucket_path(root, bucket);
        #[cfg(target_os = "linux")]
        {
            check_local_disk_valid_path_at(root, &self.mount_lease, &bucket_path)?;
        }
        #[cfg(not(target_os = "linux"))]
        {
            check_local_disk_valid_path(root, &bucket_path)?;
        }
        Ok(bucket_path)
    }

    // Check if a path is valid
    fn check_valid_path<P: AsRef<Path>>(&self, path: P) -> Result<()> {
        #[cfg(target_os = "linux")]
        {
            check_local_disk_valid_path_at(self.io_root(), &self.mount_lease, path)
        }
        #[cfg(not(target_os = "linux"))]
        {
            check_local_disk_valid_path(self.io_root(), path)
        }
    }

    #[allow(
        dead_code,
        reason = "method wrapper for reject_local_disk_symlink_components (backlog#1823)"
    )]
    fn reject_symlink_components(&self, path: &Path) -> Result<()> {
        #[cfg(target_os = "linux")]
        {
            reject_local_disk_symlink_components_at(self.io_root(), &self.mount_lease, path)
        }
        #[cfg(not(target_os = "linux"))]
        {
            reject_local_disk_symlink_components(self.io_root(), path)
        }
    }

    // Batch path generation with single lock acquisition
    #[allow(dead_code, reason = "asserted by this file's tests (backlog#1823)")]
    fn get_object_paths_batch(&self, requests: &[(String, String)]) -> Result<Vec<PathBuf>> {
        let mut results = Vec::with_capacity(requests.len());
        let mut cache_misses = Vec::new();

        // First attempt to get all paths from cache
        {
            let cache = self.path_cache.read();
            for (i, (bucket, key)) in requests.iter().enumerate() {
                let cache_key = path_join_buf(&[bucket, key]);
                if let Some(cached_path) = cache.get(&cache_key) {
                    results.push((i, cached_path.clone()));
                } else {
                    cache_misses.push((i, bucket, key, cache_key));
                }
            }
        }

        // Handle cache misses
        if !cache_misses.is_empty() {
            let mut new_entries = Vec::new();
            for (i, _bucket, _key, cache_key) in cache_misses {
                let path = self.io_resolve_abs_path(&cache_key);

                results.push((i, path.clone()));
                new_entries.push((cache_key, path));
            }

            // Batch update cache
            {
                let mut cache = self.path_cache.write();
                for (key, path) in new_entries {
                    cache.insert(key, path);
                }
            }
        }

        // Sort results back to original order
        results.sort_by_key(|(i, _)| *i);
        Ok(results.into_iter().map(|(_, path)| path).collect())
    }

    // /// Write to the filesystem atomically.
    // /// This is done by first writing to a temporary location and then moving the file.
    // pub(crate) async fn prepare_file_write<'a>(&self, path: &'a PathBuf) -> Result<FileWriter<'a>> {
    //     let tmp_path = self.io_get_object_path(RUSTFS_META_TMP_BUCKET, Uuid::new_v4().to_string().as_str())?;

    //     debug!("prepare_file_write tmp_path:{:?}, path:{:?}", &tmp_path, &path);

    //     let file = File::create(&tmp_path).await?;
    //     let writer = BufWriter::new(file);
    //     Ok(FileWriter {
    //         tmp_path,
    //         dest_path: path,
    //         writer,
    //         clean_tmp: true,
    //     })
    // }

    #[tracing::instrument(name = "delete_version", level = "trace", skip_all)]
    pub(in crate::disk) async fn delete_version_with_namespace_owner(
        &self,
        volume: &str,
        path: &str,
        fi: FileInfo,
        force_del_marker: bool,
        opts: DeleteOptions,
        namespace_owner: Option<Arc<dyn Send + Sync>>,
    ) -> Result<()> {
        // Keep the full delete state out of the tracing and disk dispatch futures.
        self.delete_version_inner(
            volume,
            path,
            fi,
            DeleteVersionMutation {
                force_del_marker,
                opts,
                namespace_owner,
            },
        )
        .boxed()
        .await
    }

    // Order metadata gates from the outermost possible data-dir owner to the
    // object itself. A parent repair can then inspect and replace a plain shard
    // directory without a child publication landing in it during the rename.
    // No ancestor metadata is read, and ordinary keys take no additional lock.
    async fn protect_data_dir_parents(
        &self,
        volume: &str,
        object_path: &Path,
        mut owner: Option<Arc<dyn Send + Sync>>,
    ) -> Option<Arc<dyn Send + Sync>> {
        if crate::bucket::utils::is_meta_bucketname(volume) {
            return owner;
        }
        let mut parents = smallvec::SmallVec::<[&Path; 2]>::new();
        for path in object_path.ancestors() {
            let Some(parent) = path.parent() else { break };
            if parent.parent() == Some(self.root.as_path()) {
                break;
            }
            if let Some(name) = path.file_name().and_then(|name| name.to_str())
                && name.len() == 36
                && Uuid::parse_str(name).is_ok()
            {
                parents.push(parent);
            }
        }
        for parent in parents.into_iter().rev() {
            let lease = os::acquire_metadata_observation_lease(parent).await;
            owner = Some(Arc::new((owner, lease)));
        }
        owner
    }

    #[tracing::instrument(name = "write_metadata", level = "trace", skip_all)]
    async fn write_metadata_with_namespace_owner(
        &self,
        volume: &str,
        path: &str,
        fi: FileInfo,
        namespace_owner: Option<Arc<dyn Send + Sync>>,
    ) -> Result<()> {
        let namespace_owner = self.usage_watch_binding.owner(volume, namespace_owner);
        if volume == RUSTFS_META_BUCKET {
            crate::bucket::metadata_sys::maybe_bump_local_meta_mutation_gen_for_path(volume, path);
        }
        if volume == RUSTFS_META_MULTIPART_BUCKET {
            crate::disk::multipart_source::native_source_protocol(&fi)?;
        }

        pool_meta_native::reject_raw_path(&self.root, volume, path)?;
        crate::hp_guard!("LocalDisk::write_metadata");
        let mut validated_multipart_recovery = None;
        if volume == super::RUSTFS_META_MULTIPART_BUCKET {
            let (volume_dir, recovery) =
                self.io_get_bucket_and_object_path(volume, &format!("{path}/{}", super::MULTIPART_RECOVERY_DIR))?;
            match std::fs::symlink_metadata(&recovery) {
                Ok(_) => return Err(DiskError::FileNotFound),
                Err(error) if error.kind() == ErrorKind::NotFound => {}
                Err(error) => return Err(to_file_error(error).into()),
            }
            validated_multipart_recovery = Some((volume_dir, recovery));
        }
        fi.validate_for_metadata_read()?;
        let initial_source = if volume == RUSTFS_META_MULTIPART_BUCKET {
            let no_native_state = !crate::disk::multipart_source::has_nonbirth_native_controls(&fi)?;
            fi.fresh
                && path.trim_end_matches('/') == multipart_staging::upload_scope_root(path, false)
                && !fi.deleted
                && fi.parts.is_empty()
                && fi.data.is_none()
                && fi.data_dir.is_some_and(|dir| !dir.is_nil())
                && no_native_state
        } else {
            false
        };
        let xl_rel_path = format!("{path}/{STORAGE_FORMAT_FILE}");
        let (source_admission, volume_dir, p) = if let Some((volume_dir, recovery)) = validated_multipart_recovery {
            let Some(upload_dir) = recovery.parent() else {
                return Err(DiskError::InvalidPath);
            };
            let admission =
                self.multipart_source_admission_with_validated_dir(volume, path, false, initial_source, upload_dir)?;
            if let Some(ref admission) = admission {
                multipart_source_state::invalidate_active_multipart_source_head(admission.source());
            }
            let p = recovery.with_file_name(STORAGE_FORMAT_FILE);
            if std::fs::symlink_metadata(&p).is_ok_and(|meta| meta.file_type().is_symlink()) {
                return Err(DiskError::InvalidPath);
            }
            #[cfg(debug_assertions)]
            if let Ok((expected_vol, expected_p)) = self.io_get_bucket_and_object_path(volume, &xl_rel_path) {
                debug_assert_eq!(volume_dir, expected_vol);
                debug_assert_eq!(p, expected_p);
            }
            (admission, volume_dir, p)
        } else {
            let admission = self.multipart_source_admission(volume, path, false, initial_source)?;
            let (volume_dir, p) = self.io_get_bucket_and_object_path(volume, &xl_rel_path)?;
            (admission, volume_dir, p)
        };

        let mut meta = FileMeta::new();
        if !fi.fresh {
            let (buf, _) = read_file_exists(&p, &self.publication_root).await?;
            if !buf.is_empty() {
                let _ = meta.unmarshal_msg(&buf).map_err(|_| {
                    meta = FileMeta::new();
                });
            }
        }

        meta.add_version(fi)?;

        let fm_bytes: Bytes = meta.marshal_msg()?.into();

        // Atomic temp+rename: this path also rewrites live xl.meta (delete markers,
        // decommission), where an in-place truncate would expose torn metadata.
        let precomputed_stamp = self
            .write_all_meta_with_source_admission_and_paths(
                volume,
                xl_rel_path.as_str(),
                fm_bytes.clone(),
                true,
                namespace_owner.clone(),
                source_admission.clone(),
                Some((volume_dir, p)),
                initial_source,
            )
            .await?;

        if initial_source
            && let Some(admission) = source_admission
            && let Ok(cached_fi) = get_file_info(
                &fm_bytes,
                volume,
                path,
                "",
                FileInfoOpts {
                    data: false,
                    include_free_versions: false,
                    include_part_checksums: true,
                },
            )
        {
            multipart_source_state::put_active_multipart_source_head_with_stamp(
                admission.source(),
                fm_bytes,
                cached_fi,
                precomputed_stamp,
            );
        }
        drop(namespace_owner);

        Ok(())
    }

    /// Keep the common GET completion on its caller. Only a last-reader
    /// release with pending reclamation needs an owned cleanup task. Leave
    /// that token untouched so the slow path owns the complete transition.
    pub(in crate::disk) async fn release_snapshot_lease_without_cleanup(
        &self,
        volume: &str,
        path: &str,
        token: SnapshotLeaseToken,
    ) -> bool {
        let key = SnapshotLeaseKey {
            volume: volume.to_owned(),
            path: path.to_owned(),
        };
        let mut registry = self.snapshot_leases.lock();
        let Some(entry) = registry.entries.get_mut(&key) else {
            return true;
        };
        if !entry.deleting
            && entry.pending_delete.is_some()
            && (entry.tokens.is_empty() || (entry.tokens.len() == 1 && entry.tokens.contains(&token)))
        {
            return false;
        }
        entry.tokens.remove(&token);
        if entry.tokens.is_empty() && !entry.deleting {
            registry.entries.remove(&key);
        }
        true
    }

    #[cfg(target_os = "macos")]
    fn io_get_macos_long_data_dir_path(&self, volume: &str, path: &str, old_data_dir: Option<Uuid>) -> Result<PathBuf> {
        if !crate::bucket::utils::is_meta_bucketname(volume)
            && self.io_root().as_os_str().len() + volume.len() + path.len() + 2 > os::MACOS_PATH_LIMIT
        {
            if let Some(tx) = old_data_dir
                && let Some((obj, tx_str, dd)) = macos_rollback::split_staged_data_dir(path, tx)
            {
                let obj_path = self.io_get_object_path(volume, obj)?;
                check_path_length(obj_path.to_string_lossy().as_ref())?;
                let full = obj_path.join(tx_str).join(dd);
                if full.as_os_str().len() <= os::MACOS_PATH_LIMIT {
                    self.check_valid_path(&full)?;
                }
                return Ok(full);
            }
            if let Some((obj, dd)) = macos_rollback::split_rollback_dir(path) {
                let obj_path = self.io_get_object_path(volume, obj)?;
                check_path_length(obj_path.to_string_lossy().as_ref())?;
                let full = obj_path.join(dd);
                if full.as_os_str().len() <= os::MACOS_PATH_LIMIT {
                    self.check_valid_path(&full)?;
                }
                return Ok(full);
            }
        }
        self.io_get_object_path(volume, path)
    }

    // A data dir can also be a user object or prefix. Unlink only the
    // generation's ordinary files, never move or recursively remove its tree.
    async fn remove_user_data_dir(
        &self,
        volume: &str,
        path: &PathBuf,
        retired: Option<Uuid>,
        namespace_owner: Option<Arc<dyn Send + Sync>>,
    ) -> Result<()> {
        if crate::bucket::utils::is_meta_bucketname(volume) {
            return self
                .move_to_trash_with_namespace_owner(path, true, false, namespace_owner)
                .await;
        }
        let lease = os::acquire_namespace_mutation_lease_with_owner(path, namespace_owner).await;
        let root = self.publication_root.clone();
        let bucket = self.io_root().join(volume);
        let path = path.clone();
        let sync = effective_durability(volume).syncs_recovery_protocol_state();
        os::run_blocking_namespace_operation_with_sync(lease, sync, move || {
            let parent = path.parent().ok_or(ErrorKind::InvalidInput)?;
            let prune = match retired {
                Some(retired) => !check_retired_generation(&root, parent, retired)?,
                None => false,
            };

            #[cfg(target_os = "macos")]
            if path.as_os_str().len() + 80 > os::MACOS_PATH_LIMIT {
                let removed = macos_rollback::remove_user_data_dir_std(parent, &path, &root, retired.is_some(), sync)?;
                if removed && prune {
                    let mut current = parent;
                    while current != bucket && current.starts_with(&bucket) {
                        match std::fs::remove_dir(current) {
                            Ok(()) => {}
                            Err(err) if is_benign_object_rmdir_error(&err) => break,
                            Err(err) => return Err(err),
                        }
                        let Some(next) = current.parent() else { break };
                        if sync {
                            os::fsync_dir_std(next)?;
                        }
                        current = next;
                    }
                }
                return Ok(());
            }

            let (parts, receipt) = match data_dir_parts(&path, true) {
                // A receipt alone never authorizes cleanup. Only the caller
                // that checked the retired generation can consume it.
                Ok((_, Some(_))) if retired.is_none() => return Err(ErrorKind::InvalidData.into()),
                Ok(parts) => parts,
                Err(err) if err.kind() == ErrorKind::NotFound => return Ok(()),
                Err(err) => return Err(err),
            };
            for part in parts {
                #[cfg(all(any(test, feature = "test-util"), not(windows)))]
                os::prepared_publication_test_hooks::run(os::prepared_publication_test_hooks::Stage::Remove, &part);
                remove_file_if_exists(&part)?;
            }
            if sync {
                os::fsync_dir_std(&path)?;
            }
            // Keep restart evidence until the payload unlinks have been synced.
            if let Some(receipt) = receipt {
                remove_file_if_exists(&receipt)?;
                if sync {
                    os::fsync_dir_std(&path)?;
                }
            }
            // Use only rmdir, stopping at the first occupied prefix and never
            // reaching the bucket. Keep this in the same disk job as unlink.
            let mut current = path.as_path();
            while current != bucket && current.starts_with(&bucket) {
                match std::fs::remove_dir(current) {
                    Ok(()) => {}
                    Err(err) if is_benign_object_rmdir_error(&err) => break,
                    Err(err) => return Err(err),
                }
                let Some(next) = current.parent() else { break };
                if sync {
                    os::fsync_dir_std(next)?;
                }
                if !prune {
                    break;
                }
                current = next;
            }
            Ok(())
        })
        .await
        .map_err(|err| match err.kind() {
            ErrorKind::InvalidData => DiskError::ConditionalDeleteConflict,
            _ => {
                #[cfg(target_os = "macos")]
                if err.raw_os_error() == Some(libc::ELOOP) {
                    return DiskError::InvalidPath;
                }
                to_file_error(err).into()
            }
        })
    }

    async fn reclaim_data_dir_unleased(
        &self,
        volume: &str,
        path: &str,
        opts: &DeleteOptions,
        source_owner: multipart_source_abort::MultipartDeleteOwner,
    ) -> Result<()> {
        if let Some((object, data_dir)) = retired_user_data_dir(volume, path, opts) {
            let owner = self.validate_multipart_delete_owner(&source_owner, volume, path)?;
            let object_path = self.get_object_path(volume, object)?;
            // As in publication: metadata gate before the data-dir namespace.
            let owner = os::acquire_metadata_mutation_lease(&object_path, owner).await?;
            #[cfg(target_os = "macos")]
            let data_path = self.io_get_macos_long_data_dir_path(volume, path, None)?;
            #[cfg(not(target_os = "macos"))]
            let data_path = self.io_get_object_path(volume, path)?;
            let result = self
                .remove_user_data_dir(volume, &data_path, Some(data_dir), Some(owner))
                .await;
            self.io_backend.invalidate_cached_fds_under(volume, path);
            if result.is_ok() {
                // Retirement also wakes the worker for previously detached payloads.
                self.pending_trash.notify_one();
            }
            return result;
        }
        self.delete_unleased_with_source_owner(volume, path, opts, source_owner, None)
            .await
    }

    async fn delete_data_dir_with_namespace_owner(
        &self,
        volume: &str,
        path: &str,
        opts: DeleteOptions,
        namespace_owner: Option<Arc<dyn Send + Sync>>,
    ) -> Result<DataDirDeleteStatus> {
        // Metadata-owned recovery callers cannot acquire SourceRW here.
        if volume == RUSTFS_META_MULTIPART_BUCKET {
            return Err(DiskError::ConditionalDeleteConflict);
        }

        let source_owner = self.acquire_multipart_delete_owner(volume, path, namespace_owner).await?;
        self.delete_data_dir_with_source_owner(volume, path, opts, source_owner).await
    }

    async fn delete_data_dir_with_source_owner(
        &self,
        volume: &str,
        path: &str,
        opts: DeleteOptions,
        source_owner: multipart_source_abort::MultipartDeleteOwner,
    ) -> Result<DataDirDeleteStatus> {
        let namespace_owner = self.validate_multipart_delete_owner(&source_owner, volume, path)?;
        let namespace_owner = self.pool_meta_cleanup_owner(volume, path, &opts, namespace_owner).await?;
        let key = SnapshotLeaseKey {
            volume: volume.to_string(),
            path: path.to_string(),
        };
        let Some(claim) = self.claim_snapshot_delete(key, SnapshotPendingDelete::Ordinary(opts.clone())) else {
            return Ok(DataDirDeleteStatus::Deferred);
        };

        let result = self
            .reclaim_data_dir_unleased(volume, path, &opts, source_owner.chain(namespace_owner))
            .await;
        claim.finish(result.is_ok());
        result.map(|()| DataDirDeleteStatus::Deleted)
    }

    fn claim_snapshot_delete(&self, key: SnapshotLeaseKey, pending: SnapshotPendingDelete) -> Option<SnapshotLeaseDeleteClaim> {
        {
            let mut registry = self.snapshot_leases.lock();
            let entry = registry.entries.entry(key.clone()).or_default();
            // Generic requests cannot downgrade an owned Undo. Only its
            // runtime-only proof may upgrade an earlier ordinary orphan request.
            if entry.pending_delete.is_none()
                || matches!(
                    (&entry.pending_delete, &pending),
                    (Some(SnapshotPendingDelete::Ordinary(_)), SnapshotPendingDelete::OwnedMultipart(_))
                )
            {
                entry.pending_delete = Some(pending);
            }
            if !entry.tokens.is_empty() || entry.deleting {
                return None;
            }
            entry.deleting = true;
        }
        Some(SnapshotLeaseDeleteClaim::new(&self.snapshot_leases, key))
    }

    async fn run_pending_snapshot_delete(&self, claim: SnapshotLeaseDeleteClaim, pending: &SnapshotPendingDelete) -> Result<()> {
        match pending {
            SnapshotPendingDelete::Ordinary(opts) => {
                let result = self.delete_unleased(&claim.key.volume, &claim.key.path, opts).await;
                claim.finish(result.is_ok());
                result
            }
            SnapshotPendingDelete::OwnedMultipart(proof) => {
                self.reclaim_owned_multipart_data_dir(proof.clone(), None, claim).await
            }
        }
    }

    pub(crate) async fn is_bucket_directory_empty(&self, volume: &str) -> Result<bool> {
        let path = self.io_get_bucket_path(volume)?;
        #[cfg(target_os = "linux")]
        let inspection =
            visit_empty_directory_tree_under_mount_lease(&self.mount_lease, volume, path, EmptyDirectoryAction::Inspect);
        #[cfg(not(target_os = "linux"))]
        let inspection = visit_empty_directory_tree(&path, EmptyDirectoryAction::Inspect);
        match inspection.await {
            Ok(()) => Ok(true),
            Err(err) if is_dir_not_empty_error(&err) => Ok(false),
            Err(err) => Err(classify_delete_volume_error(err)),
        }
    }

    pub(crate) async fn is_plain_orphan_data_dir(&self, volume: &str, path: &str) -> Result<bool> {
        #[cfg(target_os = "macos")]
        let path = self.io_get_macos_long_data_dir_path(volume, path, None)?;
        #[cfg(not(target_os = "macos"))]
        let path = self.io_get_object_path(volume, path)?;
        #[cfg(target_os = "macos")]
        let root = self.publication_root.clone();
        let permit = acquire_context_disk_io_permit().await.map_err(DiskError::Io)?;
        spawn_blocking_with_disk_io_permit(permit, move || {
            #[cfg(target_os = "macos")]
            if path.as_os_str().len() + 80 > os::MACOS_PATH_LIMIT {
                return macos_rollback::is_plain_orphan_data_dir_std(&path, &root).map_err(macos_rollback::map_io_error);
            }
            match orphan_data_dir_parts(&path) {
                Ok(_) => Ok(true),
                Err(err) if matches!(err.kind(), ErrorKind::NotFound | ErrorKind::InvalidData) => Ok(false),
                Err(err) => Err(to_file_error(err).into()),
            }
        })
        .await
        .map_err(DiskError::from)?
    }

    pub(crate) async fn delete_versions_with_namespace_owner(
        &self,
        volume: &str,
        versions: Vec<FileInfoVersions>,
        opts: DeleteOptions,
        namespace_owner: Option<Arc<dyn Send + Sync>>,
    ) -> Vec<Option<Error>> {
        let namespace_owner = self.usage_watch_binding.owner(volume, namespace_owner);
        let concurrency = delete_version_batch_concurrency(&versions, &opts);
        let batch_width = concurrency.min(versions.len());
        let mut errors = vec![None; versions.len()];
        let mut pending = stream::iter(
            versions
                .into_iter()
                .enumerate()
                .map(|(index, version): (usize, FileInfoVersions)| {
                    let owner = namespace_owner.clone();
                    let options = &opts;
                    async move {
                        let error = self
                            .delete_versions_guarded_internal(
                                volume,
                                &version.name,
                                &version.versions,
                                options,
                                owner,
                                (batch_width > 1).then_some(DeleteBatchPreparation::Parallel(batch_width)),
                            )
                            .await
                            .err();
                        (index, error)
                    }
                }),
        )
        .buffer_unordered(concurrency);
        while let Some((index, error)) = pending.next().await {
            errors[index] = error;
        }
        errors
    }

    pub(crate) async fn delete_versions_guarded_with_namespace_owner(
        &self,
        volume: &str,
        versions: Vec<GuardedFileInfoVersions>,
        opts: DeleteOptions,
        namespace_owner: Option<Arc<dyn Send + Sync>>,
    ) -> Vec<Option<DiskError>> {
        let namespace_owner = self.usage_watch_binding.owner(volume, namespace_owner);
        let payload = super::GuardedDeleteVersionsPayload {
            versions,
            opts,
            bounded_recovery_protocol: None,
        };
        if let Err(error) = payload.validate() {
            return vec![Some(error); payload.versions.len()];
        }
        let super::GuardedDeleteVersionsPayload { versions, mut opts, .. } = payload;
        opts.recoverable_delete = true;
        let mut errors = Vec::with_capacity(versions.len());
        for version in &versions {
            errors.push(
                self.delete_versions_guarded_internal(
                    volume,
                    &version.group.name,
                    &version.group.versions,
                    &opts,
                    namespace_owner.clone(),
                    Some(DeleteBatchPreparation::Guarded(&version.expected_current)),
                )
                .await
                .err(),
            );
        }
        errors
    }

    // A null version identifies a slot, not a particular PUT. Without a
    // predecessor backup, an undo may only remove the exact slot it installed.
    // Check the stored version directly. The public read projection filters
    // some metadata, and a suspended bucket can have a different latest UUID.
    fn check_fresh_null_undo(meta: &FileMeta, fi: &FileInfo) -> Result<()> {
        if fi.mod_time.is_none() || fi.mark_deleted {
            return Err(DiskError::DiskOngoingReq);
        }
        let mut slots = meta
            .versions
            .iter()
            .filter(|v| v.header.version_id.is_none_or(|id| id.is_nil()));
        let Some(slot) = slots.next() else {
            return Err(DiskError::FileVersionNotFound);
        };
        if slots.next().is_some() {
            return Err(DiskError::FileCorrupt);
        }
        let mut intent = fi.clone();
        intent.version_id = Some(Uuid::nil());
        rustfs_utils::http::metadata_compat::remove_str(&mut intent.metadata, super::QUOTA_MUTATION_FENCE_METADATA_SUFFIX);
        rustfs_utils::http::remove_str(&mut intent.metadata, rustfs_utils::http::SUFFIX_TIER_FV_ID);
        if slot.meta != rustfs_filemeta::FileMetaVersion::from(intent).marshal_msg()? {
            return Err(DiskError::DiskOngoingReq);
        }
        let current = meta.data.find(rustfs_filemeta::NULL_VERSION_ID)?;
        let legacy = meta.data.find(&Uuid::nil().to_string())?;
        if (current.is_some() && legacy.is_some()) || current.or(legacy).as_deref() != fi.data.as_deref() {
            return Err(DiskError::DiskOngoingReq);
        }
        Ok(())
    }

    async fn delete_version_inner(
        &self,
        volume: &str,
        path: &str,
        mut fi: FileInfo,
        mutation: DeleteVersionMutation,
    ) -> Result<()> {
        let mut mutation = mutation;
        mutation.namespace_owner = self.usage_watch_binding.owner(volume, mutation.namespace_owner.take());
        if volume == RUSTFS_META_BUCKET {
            crate::bucket::metadata_sys::maybe_bump_local_meta_mutation_gen_for_path(volume, path);
        }
        pool_meta_native::reject_noncanonical_object(&self.root, volume, path)?;
        let DeleteVersionMutation {
            force_del_marker,
            opts,
            namespace_owner,
        } = mutation;
        if (opts.original_overwrite.is_some() || opts.expected_overwrite.is_some())
            && (!opts.undo_write
                || opts.undo_delete
                || (opts.old_data_dir.is_none()
                    && opts.original_overwrite != Some(super::OriginalOverwriteUndo::CheckGeneration))
                || opts.recursive
                || opts.immediate
                || opts.recoverable_delete
                || opts.expected_delete_marker.is_some()
                || force_del_marker
                || fi.deleted
                || fi.version_id.is_some_and(|id| !id.is_nil())
                || path.starts_with(SLASH_SEPARATOR)
                || crate::bucket::utils::is_meta_bucketname(volume)
                || (opts.original_overwrite.is_some() && opts.expected_overwrite.is_some()))
        {
            return Err(DiskError::FileCorrupt);
        }
        if let Some(expected) = opts.expected_delete_marker.as_ref() {
            let expected_info = expected.into_fileinfo(volume, path, false)?;
            if force_del_marker
                || opts.recursive
                || opts.immediate
                || opts.undo_write
                || opts.undo_delete
                || opts.old_data_dir.is_some()
                || path.starts_with(SLASH_SEPARATOR)
                || fi.deleted
                || fi.mark_deleted
                || fi.version_id.is_none_or(|id| id.is_nil())
                || fi.version_id != expected.version_id
                || expected_info.delete_marker_incarnation().is_none()
                || !expected_info.is_canonical_delete_marker()
            {
                return Err(DiskError::FileCorrupt);
            }
        }
        if path.starts_with(SLASH_SEPARATOR) {
            return self
                .delete_with_namespace_owner(
                    volume,
                    path,
                    DeleteOptions {
                        recursive: false,
                        immediate: false,
                        ..Default::default()
                    },
                    namespace_owner,
                )
                .await;
        }

        #[cfg(target_os = "linux")]
        let (volume_dir, file_path, object_path) = {
            let (volume_dir, file_path) = build_local_disk_object_path(self.io_root(), volume, path);
            check_local_disk_object_path_components(self.io_root(), &volume_dir, &file_path)?;
            check_path_length(file_path.to_string_lossy().as_ref())?;
            let (root_bucket, object_path) = build_local_disk_object_path(&self.root, volume, path);
            check_local_disk_object_path_components(&self.root, &root_bucket, &object_path)?;
            (volume_dir, file_path, object_path)
        };
        #[cfg(not(target_os = "linux"))]
        let (volume_dir, file_path, object_path) = {
            let (volume_dir, file_path) = self.io_get_bucket_and_object_path(volume, path)?;
            check_path_length(file_path.to_string_lossy().as_ref())?;
            let object_path = self.get_object_path(volume, path)?;
            (volume_dir, file_path, object_path)
        };

        let xl_path = path_join(&[file_path.as_path(), Path::new(STORAGE_FORMAT_FILE)]);
        // Lock ordering: metadata_lock -> volume_lock -> namespace_lock.
        let namespace_owner = self.protect_data_dir_parents(volume, &object_path, namespace_owner).await;
        let metadata_lock = os::lookup_metadata_mutation_lock(&object_path);
        let mut namespace_owner: Option<Arc<dyn Send + Sync>> =
            Some(os::acquire_metadata_mutation_lease_with_lock(&metadata_lock, namespace_owner).await?);
        let mut volume_lock_opt = None;
        if opts.recoverable_delete || (opts.undo_write && opts.undo_delete) || opts.expected_overwrite.is_some() {
            let volume_lock = os::disk_volume_mutation_lock(&self.root, volume);
            let volume_guard = volume_lock.clone().read_owned().await;
            volume_lock_opt = Some(volume_lock);
            namespace_owner = Some(Arc::new((namespace_owner, volume_guard)));
        }
        #[cfg(target_os = "linux")]
        let preopened_delete_dir = {
            let fused_eligible = opts.old_data_dir.is_some()
                && opts.recoverable_delete
                && !opts.undo_write
                && opts.expected_delete_marker.is_none()
                && !pool_meta_native::is_object(&self.root, volume, path)
                && !has_delete_version_test_failpoints();
            if fused_eligible {
                validate_and_open_local_disk_object_dir_at(self.io_root(), &self.mount_lease, &file_path)?
            } else {
                reject_local_disk_symlink_components_at(self.io_root(), &self.mount_lease, &file_path)?;
                delete_recovery::PreopenedDeleteDir::Unopened
            }
        };
        #[cfg(not(target_os = "linux"))]
        let preopened_delete_dir = delete_recovery::PreopenedDeleteDir::Unopened;
        if pool_meta_native::is_object(&self.root, volume, path) {
            self.check_pool_meta_undo(&mut fi, &opts, &file_path).await?;
        } else if opts.undo_write && express_checkpoint::is_checkpoint(volume, path) {
            self.check_directory_checkpoint(&file_path, &mut fi, Some(&opts)).await?;
        }
        if opts.old_data_dir.is_some() && opts.undo_write {
            if opts.undo_delete
                && let Some(transaction) = opts.old_data_dir
                && self
                    .rollback_prepared_delete(volume, path, transaction, namespace_owner.clone())
                    .await?
            {
                return Ok(());
            }
            if let Some(dir) = opts
                .old_data_dir
                .filter(|_| opts.original_overwrite.is_some() || opts.expected_overwrite.is_some())
            {
                // The object metadata lease above excludes PUT and every other
                // metadata mutation through the restore, including detached IO.
                let backup_dir = file_path.join(dir.to_string());
                if let Some(expected) = &opts.expected_overwrite {
                    let live = self.read_all_data(volume, &volume_dir, &xl_path).await?;
                    let backup = self
                        .read_rollback_file(volume, &volume_dir, &backup_dir, STORAGE_FORMAT_FILE_BACKUP)
                        .await?;
                    let proof = super::OverwriteRollbackProof::from_metadata(&live, &backup);
                    let receipt = self
                        .read_rollback_file(volume, &volume_dir, &backup_dir, super::OVERWRITE_ABORT_RECEIPT)
                        .await?;
                    if expected != &proof || receipt.as_slice() != proof.receipt() {
                        return Err(DiskError::DiskOngoingReq);
                    }
                } else {
                    let live = self.read_all_data(volume, &volume_dir, &xl_path).await?;
                    let mut current = rustfs_filemeta::get_file_info(
                        &live,
                        volume,
                        path,
                        "",
                        rustfs_filemeta::FileInfoOpts {
                            data: false,
                            include_free_versions: false,
                            include_part_checksums: true,
                        },
                    )?;
                    // A shared data_dir is deliberately cleared on Undo to keep
                    // the predecessor's parts. Check the other generation fields
                    // even when the two versions legitimately share that dir.
                    let same_dir = current.data_dir == fi.data_dir || (fi.data_dir.is_none() && current.data_dir == Some(dir));
                    if current.version_id.unwrap_or_default() != fi.version_id.unwrap_or_default()
                        || fi.mod_time.is_none()
                        || current.mod_time != fi.mod_time
                        || current.size != fi.size
                        || current.get_etag() != fi.get_etag()
                        || !same_dir
                        || current.deleted
                    {
                        return Err(DiskError::DiskOngoingReq);
                    }
                    let mut intent = fi.clone();
                    intent.data_dir = current.data_dir;
                    intent.version_id = Some(intent.version_id.unwrap_or_default());
                    current.version_id = Some(current.version_id.unwrap_or_default());
                    rustfs_utils::http::metadata_compat::remove_str(
                        &mut intent.metadata,
                        super::QUOTA_MUTATION_FENCE_METADATA_SUFFIX,
                    );
                    rustfs_utils::http::remove_str(&mut intent.metadata, rustfs_utils::http::SUFFIX_TIER_FV_ID);
                    let version_count = current.num_versions;
                    // A tag/metadata-only mutation can keep the same payload,
                    // data_dir and mod_time. Compare the actual stored version
                    // fields before spending the failed writer's undo authority.
                    if rustfs_filemeta::FileMetaVersion::from(current) != rustfs_filemeta::FileMetaVersion::from(intent) {
                        return Err(DiskError::DiskOngoingReq);
                    }
                    if opts.original_overwrite == Some(super::OriginalOverwriteUndo::RecordAbort)
                        && version_count <= 1
                        && let Ok(backup) = self
                            .read_rollback_file(volume, &volume_dir, &backup_dir, STORAGE_FORMAT_FILE_BACKUP)
                            .await
                    {
                        let proof = super::OverwriteRollbackProof::from_metadata(&live, &backup);
                        // The incumbent coordinator owns the original undo. A missing
                        // hint can only prevent a later replay of that undo.
                        let _ = write_delete_rollback_file(
                            &self.publication_root,
                            volume,
                            &file_path,
                            dir,
                            super::OVERWRITE_ABORT_RECEIPT,
                            &proof.receipt(),
                            namespace_owner.clone(),
                        )
                        .await;
                        #[cfg(test)]
                        if INTERRUPT_OVERWRITE_UNDO_AFTER_RECEIPT
                            .lock()
                            .expect("overwrite undo hook")
                            .remove(&object_path)
                        {
                            return Err(DiskError::DiskOngoingReq);
                        }
                    }
                }
                if let Some(scope) = crate::store::bucket_heal_scope_for_object(volume, path) {
                    scope.check()?;
                }
                if fi.data_dir == Some(dir) {
                    // The restored metadata still owns these parts.
                    fi.data_dir = None;
                }
                self.undo_write(volume, file_path.as_path(), &fi, &opts, namespace_owner.clone())
                    .await?;
                let receipt_path = backup_dir.join(super::OVERWRITE_ABORT_RECEIPT);
                #[cfg(target_os = "macos")]
                if receipt_path.as_os_str().len() > os::MACOS_PATH_LIMIT {
                    let _ = macos_rollback::cleanup_abort_receipt(&backup_dir, &self.publication_root, namespace_owner).await;
                    return Ok(());
                }
                let _ = os::remove_file_with_owner(receipt_path, namespace_owner.clone()).await;
                let _ = os::remove_dir_with_owner(&backup_dir, namespace_owner).await;
                return Ok(());
            }
            return self
                .undo_write(volume, file_path.as_path(), &fi, &opts, namespace_owner)
                .await;
        }

        let rollback_dir = opts.old_data_dir;
        if let Some(rollback_dir) = rollback_dir
            && let Some(()) = self
                .try_fused_recoverable_delete_version_with_paths(
                    volume,
                    path,
                    &fi,
                    &opts,
                    rollback_dir,
                    namespace_owner.clone(),
                    Some(delete_recovery::PrevalidatedDeleteContext {
                        bucket_path: volume_dir.clone(),
                        file_path: file_path.clone(),
                        preopened_dir: preopened_delete_dir,
                        metadata_lock,
                        volume_lock: volume_lock_opt,
                    }),
                    1,
                )
                .await?
        {
            return Ok(());
        }
        let buf = match self.read_all_data(volume, &volume_dir, &xl_path).await {
            Ok(res) => res,
            Err(err) => {
                if err != DiskError::FileNotFound {
                    return Err(err);
                }
                self.finish_internal_delete_residue(volume, path, namespace_owner.clone())
                    .await;

                if fi.deleted && force_del_marker {
                    return self
                        .write_missing_delete_markers(
                            volume,
                            path,
                            std::slice::from_ref(&fi),
                            file_path.as_path(),
                            &opts,
                            namespace_owner.clone(),
                        )
                        .await;
                }

                return if fi.version_id.is_some() {
                    Err(DiskError::FileVersionNotFound)
                } else {
                    Err(DiskError::FileNotFound)
                };
            }
        };

        let mut meta = FileMeta::load(&buf)?;
        // Also protect legacy undo requests. Keep the metadata lease through
        // comparison and mutation, using the same snapshot for both.
        if opts.undo_write
            && !opts.undo_delete
            && rollback_dir.is_none()
            && !force_del_marker
            && !fi.deleted
            && fi.version_id.is_none_or(|id| id.is_nil())
            && !crate::bucket::utils::is_meta_bucketname(volume)
        {
            Self::check_fresh_null_undo(&meta, &fi)?;
        }
        if let Some(expected) = opts.expected_delete_marker.as_ref() {
            let Some(version) = meta
                .versions
                .iter()
                .find(|version| version.header.version_id == fi.version_id)
            else {
                return Err(DiskError::FileVersionNotFound);
            };
            let actual = version.parse_version_meta()?;
            if actual.version_type != rustfs_filemeta::VersionType::Delete
                || actual.object.is_some()
                || actual.legacy_object.is_some()
                || actual.delete_marker.as_ref() != Some(expected)
            {
                return Err(DiskError::FileCorrupt);
            }
        }
        let cleanup = meta.delete_version_with_cleanup(&fi)?;
        let mut reserved_version_delete = false;
        let mut recovery_target = None;
        if let Some(rollback_dir) = rollback_dir {
            if opts.recoverable_delete {
                recovery_target = self
                    .prepare_delete_recovery(
                        volume,
                        path,
                        Some(buf),
                        std::slice::from_ref(&fi),
                        None,
                        delete_recovery::DeletePreparationContext {
                            transaction: rollback_dir,
                            bucket_incarnation: opts.delete_recovery_bucket_incarnation,
                            namespace_owner: namespace_owner.clone(),
                        },
                    )
                    .await?;
            } else {
                write_delete_rollback_file(
                    &self.publication_root,
                    volume,
                    file_path.as_path(),
                    rollback_dir,
                    STORAGE_FORMAT_FILE_BACKUP,
                    &buf,
                    namespace_owner.clone(),
                )
                .await?;
            }
        }

        if let Some(removed) = cleanup
            && let Err(err) = removed.remove_inline(&mut meta.data)
        {
            let err: DiskError = err.into();
            return Err(restore_delete_rollback_after_error(
                file_path.as_path(),
                &xl_path,
                rollback_dir,
                volume,
                path,
                DeleteRollbackFailure {
                    stage: "delete_version_metadata_update",
                    error: err,
                    namespace_owner: namespace_owner.clone(),
                },
                &self.publication_root,
            )
            .await);
        }
        if let Some(uuid) = cleanup.and_then(|removed| removed.data_dir) {
            let old_path = path_join(&[file_path.as_path(), Path::new(uuid.to_string().as_str())]);
            #[cfg(target_os = "macos")]
            let old_path_check =
                if old_path.as_os_str().len() > os::MACOS_PATH_LIMIT && !crate::bucket::utils::is_meta_bucketname(volume) {
                    check_path_length(xl_path.to_string_lossy().as_ref())
                } else {
                    check_path_length(old_path.to_string_lossy().as_ref())
                };
            #[cfg(not(target_os = "macos"))]
            let old_path_check = check_path_length(old_path.to_string_lossy().as_ref());
            if let Err(err) = old_path_check {
                return Err(restore_delete_rollback_after_error(
                    file_path.as_path(),
                    &xl_path,
                    rollback_dir,
                    volume,
                    path,
                    DeleteRollbackFailure {
                        stage: "delete_version_data_path",
                        error: err,
                        namespace_owner: namespace_owner.clone(),
                    },
                    &self.publication_root,
                )
                .await);
            }

            if let Some(rollback_dir) = rollback_dir
                && (!os::rename_source_is_missing(&old_path, &self.publication_root)
                    || should_fail_after_delete_data_staged(path))
            {
                let rollback_path = file_path.join(rollback_dir.to_string());
                #[cfg(target_os = "macos")]
                let mkdir_res = if rollback_path.as_os_str().len() > os::MACOS_PATH_LIMIT {
                    macos_rollback::create_rollback_dir(&rollback_path, &self.publication_root, namespace_owner.clone())
                        .await
                        .map_err(macos_rollback::map_io_error)
                } else {
                    os::create_dir_all_with_namespace_owner(&rollback_path, namespace_owner.clone())
                        .await
                        .map_err(|err| to_file_error(err).into())
                };
                #[cfg(not(target_os = "macos"))]
                let mkdir_res = os::create_dir_all_with_namespace_owner(&rollback_path, namespace_owner.clone())
                    .await
                    .map_err(|err| to_file_error(err).into());
                if let Err(err) = mkdir_res {
                    return Err(restore_delete_rollback_after_error(
                        file_path.as_path(),
                        &xl_path,
                        Some(rollback_dir),
                        volume,
                        path,
                        DeleteRollbackFailure {
                            stage: "delete_version_rollback_dir",
                            error: err,
                            namespace_owner: namespace_owner.clone(),
                        },
                        &self.publication_root,
                    )
                    .await);
                }
                reserved_version_delete = match self
                    .reserve_version_delete_with_namespace_owner(volume, path, uuid, rollback_dir, namespace_owner.clone())
                    .await
                {
                    Ok(reserved) => reserved,
                    Err(err) => {
                        return Err(restore_delete_rollback_after_error(
                            file_path.as_path(),
                            &xl_path,
                            Some(rollback_dir),
                            volume,
                            path,
                            DeleteRollbackFailure {
                                stage: "delete_version_reserve_data",
                                error: err,
                                namespace_owner: namespace_owner.clone(),
                            },
                            &self.publication_root,
                        )
                        .await);
                    }
                };
                let rollback_data_path = rollback_path.join(uuid.to_string());
                if !reserved_version_delete
                    && let Err(err) = os::rename_all_ignore_missing_source_with_owner(
                        &old_path,
                        &rollback_data_path,
                        &rollback_path,
                        &self.publication_root,
                        namespace_owner.clone(),
                    )
                    .await
                {
                    return Err(restore_delete_rollback_after_error(
                        file_path.as_path(),
                        &xl_path,
                        Some(rollback_dir),
                        volume,
                        path,
                        DeleteRollbackFailure {
                            stage: "delete_version_stage_data",
                            error: err,
                            namespace_owner: namespace_owner.clone(),
                        },
                        &self.publication_root,
                    )
                    .await);
                }
                if should_fail_after_delete_data_staged(path) {
                    if reserved_version_delete {
                        return Err(self
                            .abort_reserved_version_delete_with_failure(
                                file_path.as_path(),
                                rollback_dir,
                                volume,
                                path,
                                DeleteRollbackFailure {
                                    stage: "delete_version_test_after_stage",
                                    error: DiskError::Unexpected,
                                    namespace_owner: namespace_owner.clone(),
                                },
                            )
                            .await);
                    }
                    return Err(restore_delete_rollback_after_error(
                        file_path.as_path(),
                        &xl_path,
                        Some(rollback_dir),
                        volume,
                        path,
                        DeleteRollbackFailure {
                            stage: "delete_version_test_after_stage",
                            error: DiskError::Unexpected,
                            namespace_owner: namespace_owner.clone(),
                        },
                        &self.publication_root,
                    )
                    .await);
                }
            } else if let Err(err) = self
                .remove_user_data_dir(volume, &old_path, None, namespace_owner.clone())
                .await
                && err != DiskError::FileNotFound
                && err != DiskError::VolumeNotFound
            {
                return Err(err);
            }

            // The version's data dir was staged for rollback or trashed, so its
            // `part.N` inodes no longer exist for readers. A cached io_uring
            // descriptor would keep serving them, so drop every cached fd under
            // this data dir (rustfs/backlog#1175). If a later rollback restores
            // the dir, the next read simply re-opens it.
            self.io_backend.invalidate_cached_fds_under(volume, &format!("{path}/{uuid}"));
        }

        let commit_result = if !meta.versions.is_empty() {
            let buf = match recovery_target.map(Ok).unwrap_or_else(|| meta.marshal_msg()) {
                Ok(buf) => buf,
                Err(err) => {
                    let err: DiskError = err.into();
                    if reserved_version_delete && let Some(rollback_dir) = rollback_dir {
                        return Err(self
                            .abort_reserved_version_delete_with_failure(
                                file_path.as_path(),
                                rollback_dir,
                                volume,
                                path,
                                DeleteRollbackFailure {
                                    stage: "delete_version_metadata_encode",
                                    error: err,
                                    namespace_owner: namespace_owner.clone(),
                                },
                            )
                            .await);
                    }
                    return Err(restore_delete_rollback_after_error(
                        file_path.as_path(),
                        &xl_path,
                        rollback_dir,
                        volume,
                        path,
                        DeleteRollbackFailure {
                            stage: "delete_version_metadata_encode",
                            error: err,
                            namespace_owner: namespace_owner.clone(),
                        },
                        &self.publication_root,
                    )
                    .await);
                }
            };
            self.write_all_meta_with_namespace_owner(
                volume,
                format!("{path}{SLASH_SEPARATOR}{STORAGE_FORMAT_FILE}").as_str(),
                buf.into(),
                true,
                namespace_owner.clone(),
            )
            .await
        } else {
            let delete_base = if rollback_dir.is_some() { &file_path } else { &volume_dir };
            self.delete_file_with_namespace_owner(delete_base, &xl_path, true, false, namespace_owner.clone(), None)
                .await
        };

        if let Err(err) = commit_result {
            if reserved_version_delete && let Some(rollback_dir) = rollback_dir {
                return Err(self
                    .abort_reserved_version_delete_with_failure(
                        file_path.as_path(),
                        rollback_dir,
                        volume,
                        path,
                        DeleteRollbackFailure {
                            stage: "delete_version_commit",
                            error: err,
                            namespace_owner: namespace_owner.clone(),
                        },
                    )
                    .await);
            }
            return Err(restore_delete_rollback_after_error(
                file_path.as_path(),
                &xl_path,
                rollback_dir,
                volume,
                path,
                DeleteRollbackFailure {
                    stage: "delete_version_commit",
                    error: err,
                    namespace_owner: namespace_owner.clone(),
                },
                &self.publication_root,
            )
            .await);
        }

        if let Some(transaction) = rollback_dir {
            self.delete_recovery_barrier(volume, path, transaction, "APPLIED").await?;
        }

        if reserved_version_delete
            && let Some(rollback_dir) = rollback_dir
            && let Err(err) = self
                .commit_reserved_version_delete_with_namespace_owner(volume, path, rollback_dir, namespace_owner.clone())
                .await
        {
            return Err(self
                .abort_reserved_version_delete_with_failure(
                    file_path.as_path(),
                    rollback_dir,
                    volume,
                    path,
                    DeleteRollbackFailure {
                        stage: "delete_version_commit_intent",
                        error: err,
                        namespace_owner: namespace_owner.clone(),
                    },
                )
                .await);
        }

        if should_fail_after_delete_commit(self.root.as_path(), path) {
            return Err(DiskError::Unexpected);
        }

        Ok(())
    }

    #[tracing::instrument(name = "delete_version", level = "trace", skip_all)]
    pub(in crate::disk) async fn undo_write_with_namespace_owner(
        &self,
        volume: &str,
        path: &str,
        fi: FileInfo,
        opts: DeleteOptions,
        namespace_owner: Option<Arc<dyn Send + Sync>>,
    ) -> Result<()> {
        // This entry is reserved for rollback, not general version deletion.
        if !opts.undo_write {
            return Err(DiskError::FileCorrupt);
        }
        self.delete_version_inner(
            volume,
            path,
            fi,
            DeleteVersionMutation {
                force_del_marker: false,
                opts,
                namespace_owner,
            },
        )
        .await
    }

    async fn undo_write(
        &self,
        volume: &str,
        file_path: &Path,
        fi: &FileInfo,
        opts: &DeleteOptions,
        namespace_owner: Option<Arc<dyn Send + Sync>>,
    ) -> Result<()> {
        let old_data_dir = opts.old_data_dir.ok_or(DiskError::FileCorrupt)?;
        let xl_path = path_join(&[file_path, Path::new(STORAGE_FORMAT_FILE)]);
        if opts.undo_delete {
            restore_delete_rollback_with_namespace_owner(
                volume,
                file_path,
                &xl_path,
                old_data_dir,
                &self.publication_root,
                namespace_owner.clone(),
            )
            .await?;
        } else {
            restore_metadata_backup_with_namespace_owner(
                file_path,
                &xl_path,
                old_data_dir,
                &self.publication_root,
                namespace_owner.clone(),
            )
            .await?;
        }

        if !opts.undo_delete
            && let Some(new_data_dir) = fi.data_dir
        {
            let new_data_path = path_join(&[file_path, Path::new(new_data_dir.to_string().as_str())]);
            #[cfg(target_os = "macos")]
            if new_data_path.as_os_str().len() + 80 > os::MACOS_PATH_LIMIT && !crate::bucket::utils::is_meta_bucketname(volume) {
                let lease = os::acquire_namespace_mutation_lease_with_owner(&new_data_path, namespace_owner).await;
                let object_dir = file_path.to_path_buf();
                let root = self.publication_root.clone();
                let sync = effective_durability(volume).syncs_recovery_protocol_state();
                let res = os::run_blocking_namespace_operation_with_sync(lease, sync, move || {
                    macos_rollback::remove_user_data_dir_std(&object_dir, &new_data_path, &root, false, sync).map(|_| ())
                })
                .await
                .map_err(|err| match err.kind() {
                    ErrorKind::InvalidData => DiskError::ConditionalDeleteConflict,
                    _ => macos_rollback::map_io_error(err),
                });
                if let Err(err) = res
                    && err != DiskError::FileNotFound
                    && err != DiskError::VolumeNotFound
                {
                    return Err(err);
                }
                return Ok(());
            }
            check_path_length(new_data_path.to_string_lossy().as_ref())?;
            if let Err(err) = self.remove_user_data_dir(volume, &new_data_path, None, namespace_owner).await
                && err != DiskError::FileNotFound
                && err != DiskError::VolumeNotFound
            {
                return Err(err);
            }
        }

        Ok(())
    }

    #[cfg(test)]
    async fn move_to_trash(&self, delete_path: &PathBuf, recursive: bool, immediate_purge: bool) -> Result<()> {
        self.move_to_trash_with_namespace_owner(delete_path, recursive, immediate_purge, None)
            .await
    }

    async fn move_to_trash_with_namespace_owner(
        &self,
        delete_path: &PathBuf,
        recursive: bool,
        immediate_purge: bool,
        namespace_owner: Option<Arc<dyn Send + Sync>>,
    ) -> Result<()> {
        self.move_to_trash_with_namespace_owner_and_options(delete_path, recursive, immediate_purge, namespace_owner, None, None)
            .await
            .map(|_| ())
    }

    async fn move_to_trash_with_namespace_owner_and_options(
        &self,
        delete_path: &PathBuf,
        recursive: bool,
        immediate_purge: bool,
        namespace_owner: Option<Arc<dyn Send + Sync>>,
        prechecked_multipart: Option<Option<multipart_source_abort::OrdinaryMultipartDeleteCheck>>,
        prune_until_base: Option<&Path>,
    ) -> Result<bool> {
        if let Some(name) = delete_path.file_name().and_then(|n| n.to_str())
            && let Some((_, gen_str)) = name.split_once(".integrity.")
            && let Ok(generation) = Uuid::parse_str(gen_str)
        {
            crate::io_support::shard_integrity::invalidate_verified_stripe_records(generation);
        }
        #[cfg(unix)]
        if !immediate_purge
            && !delete_path.to_string_lossy().ends_with(SLASH_SEPARATOR)
            && os::rename_source_is_missing(delete_path, &self.publication_root)
        {
            return Ok(false);
        }

        let multipart_check = match prechecked_multipart {
            Some(prechecked) => prechecked,
            None => self.multipart_delete_check(delete_path, true)?,
        };
        if let Some(check) = &multipart_check {
            multipart_source_state::invalidate_active_multipart_source_head(check.source());
        }
        let trash_key = Uuid::new_v4().to_string();
        let (trash_base_dir, trash_path) = if cfg!(target_os = "linux") && (recursive || multipart_check.is_some()) {
            self.io_get_bucket_and_object_open_path(RUSTFS_META_TMP_DELETED_BUCKET, &trash_key)?
        } else {
            self.io_get_bucket_and_object_path(RUSTFS_META_TMP_DELETED_BUCKET, &trash_key)?
        };
        let mut ancestors_pruned = false;
        let err = if let Some(check) = &multipart_check {
            if !recursive {
                let delete_path_owned = delete_path.clone();
                let trash_path_owned = trash_path.clone();
                let base_dir = trash_base_dir;
                let root = self.publication_root.clone();
                let callback = check.callback();
                let lease = os::acquire_namespace_mutation_lease_with_owner(&trash_path_owned, namespace_owner.clone()).await;
                os::run_blocking_namespace_operation(lease, move || {
                    // The lease covers the trash path; the source directory and
                    // any pruned ancestors change too.
                    let _listing_ticket =
                        dir_listing_cache::DirMutationTicket::begin([delete_path_owned.as_path(), trash_path_owned.as_path()]);
                    callback()?;
                    match std::fs::symlink_metadata(&delete_path_owned) {
                        Ok(meta) if meta.is_file() => {
                            #[cfg(all(any(test, feature = "test-util"), not(windows)))]
                            os::prepared_publication_test_hooks::run(
                                os::prepared_publication_test_hooks::Stage::Remove,
                                &delete_path_owned,
                            );
                            return match std::fs::remove_file(&delete_path_owned) {
                                Ok(()) => Ok(()),
                                Err(err) if err.kind() == ErrorKind::NotFound => Ok(()),
                                Err(err) => Err(err),
                            };
                        }
                        Err(err)
                            if err.kind() == ErrorKind::NotFound && os::rename_source_is_missing(&delete_path_owned, &root) =>
                        {
                            return Ok(());
                        }
                        _ => {}
                    }
                    os::rename_all_with_precondition_and_parent_sync_std(
                        &delete_path_owned,
                        &trash_path_owned,
                        &base_dir,
                        &root,
                        Some(callback.as_ref()),
                        false,
                    )
                })
                .await
                .map_err(|error| Error::from(to_file_error(error)))
                .err()
            } else {
                let delete_path_owned = delete_path.clone();
                let trash_path_owned = trash_path.clone();
                let base_dir = trash_base_dir;
                let root = self.publication_root.clone();
                let callback = check.callback();
                #[cfg(all(any(test, feature = "test-util"), not(windows)))]
                let has_hooks = os::prepared_publication_test_hooks::has_any_hooks();
                #[cfg(not(all(any(test, feature = "test-util"), not(windows))))]
                let has_hooks = false;
                let inline_prune_base = prune_until_base
                    .filter(|base| !has_hooks && !is_root_path(base) && delete_path.as_path() == check.source())
                    .map(Path::to_path_buf);
                let lease = os::acquire_namespace_mutation_lease_with_owner(&trash_path_owned, namespace_owner.clone()).await;
                match os::run_blocking_namespace_operation(lease, move || -> std::io::Result<Result<bool>> {
                    let _listing_ticket =
                        dir_listing_cache::DirMutationTicket::begin([delete_path_owned.as_path(), trash_path_owned.as_path()]);
                    if let Err(err) = os::rename_all_with_precondition_and_parent_sync_std(
                        &delete_path_owned,
                        &trash_path_owned,
                        &base_dir,
                        &root,
                        Some(callback.as_ref()),
                        false,
                    ) {
                        return Ok(Err(Error::from(to_file_error(err))));
                    }
                    let Some(prune_base) = inline_prune_base else {
                        return Ok(Ok(false));
                    };
                    #[cfg(all(any(test, feature = "test-util"), not(windows)))]
                    if os::prepared_publication_test_hooks::has_any_hooks() {
                        return Ok(Ok(false));
                    }
                    let mut current = delete_path_owned.parent();
                    while let Some(dir_path) = current.filter(|parent| *parent != prune_base && parent.starts_with(&prune_base)) {
                        if std::fs::symlink_metadata(dir_path.join(STORAGE_FORMAT_FILE)).is_ok() {
                            break;
                        }
                        match std::fs::remove_dir(dir_path) {
                            Ok(()) => current = dir_path.parent(),
                            Err(err) if is_dir_not_empty_error(&err) => break,
                            Err(err) if is_benign_object_rmdir_error(&err) => current = dir_path.parent(),
                            Err(err) => {
                                warn!(
                                    event = EVENT_DISK_LOCAL_DELETE_FAILED,
                                    component = LOG_COMPONENT_ECSTORE,
                                    subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
                                    path = ?dir_path,
                                    operation = "remove_dir",
                                    error_kind = %err.kind(),
                                    "Disk local delete failed"
                                );
                                return Ok(Err(Error::other(FileAccessDeniedWithContext {
                                    path: dir_path.to_path_buf(),
                                    source: err,
                                })));
                            }
                        }
                    }
                    Ok(Ok(true))
                })
                .await
                {
                    Ok(Ok(pruned)) => {
                        ancestors_pruned = pruned;
                        None
                    }
                    Ok(Err(disk_err)) => Some(disk_err),
                    Err(io_err) => Some(Error::from(to_file_error(io_err))),
                }
            }
        } else if recursive {
            os::rename_all_ignore_missing_source_with_owner(
                delete_path,
                trash_path,
                trash_base_dir,
                &self.publication_root,
                namespace_owner.clone(),
            )
            .await
            .err()
        } else {
            let renamed = if namespace_owner.is_some() {
                os::rename_with_namespace_owner(delete_path, &trash_path, namespace_owner.clone()).await
            } else {
                rename(delete_path, &trash_path).await
            };
            match renamed {
                Ok(()) => None,
                Err(err)
                    if err.kind() == ErrorKind::NotFound && os::rename_source_is_missing(delete_path, &self.publication_root) =>
                {
                    None
                }
                Err(err) => Some(to_file_error(err).into()),
            }
        };

        if multipart_check.is_none() && (immediate_purge || delete_path.to_string_lossy().ends_with(SLASH_SEPARATOR)) {
            let trash_key2 = Uuid::new_v4().to_string();
            let (trash_base_dir2, trash_path2) = if cfg!(target_os = "linux") {
                self.io_get_bucket_and_object_open_path(RUSTFS_META_TMP_DELETED_BUCKET, &trash_key2)?
            } else {
                self.io_get_bucket_and_object_path(RUSTFS_META_TMP_DELETED_BUCKET, &trash_key2)?
            };
            let _ = os::rename_all_ignore_missing_source_with_owner(
                encode_dir_object(delete_path.to_string_lossy().as_ref()),
                trash_path2,
                trash_base_dir2,
                &self.publication_root,
                namespace_owner.clone(),
            )
            .await;
        }

        if let Some(err) = err {
            if err == Error::DiskFull && multipart_check.is_none() {
                // Out of space to stage the trash rename: fall back to an in-place
                // remove and propagate any failure from that remove.
                if recursive {
                    #[cfg(target_os = "macos")]
                    if delete_path.as_os_str().len() + 80 > os::MACOS_PATH_LIMIT {
                        macos_rollback::remove_dir_all_if_exists(delete_path, &self.publication_root).map_err(to_volume_error)?;
                    } else {
                        remove_all_std(delete_path).map_err(to_volume_error)?;
                    }
                    #[cfg(not(target_os = "macos"))]
                    remove_all_std(delete_path).map_err(to_volume_error)?;
                } else {
                    remove_std(delete_path).map_err(to_file_error)?;
                }

                return Ok(false);
            }

            // Missing sources are folded into `None` above. Any remaining error is
            // a real failure, including a missing destination base.
            return Err(err);
        }

        if recursive {
            // Only the detached trash directory is swept. The worker never follows a
            // source path, which may already belong to a newer generation.
            self.pending_trash.notify_one();
        }
        Ok(ancestors_pruned)
    }

    #[tracing::instrument(name = "delete", level = "trace", skip_all)]
    pub(in crate::disk) async fn delete_with_namespace_owner(
        &self,
        volume: &str,
        path: &str,
        opt: DeleteOptions,
        namespace_owner: Option<Arc<dyn Send + Sync>>,
    ) -> Result<()> {
        let namespace_owner = self.usage_watch_binding.owner(volume, namespace_owner);
        if let Some((id, key)) = express::decode(volume, path, &opt)? {
            return self.delete_express_attempt(id, key, namespace_owner).await;
        }
        if volume == RUSTFS_META_BUCKET {
            crate::bucket::metadata_sys::maybe_bump_local_meta_mutation_gen_for_path(volume, path);
        }
        if let Some((_, gen_str)) = path.rsplit_once(".integrity.")
            && let Ok(generation) = Uuid::parse_str(gen_str)
        {
            crate::io_support::shard_integrity::invalidate_verified_stripe_records(generation);
        }
        if volume == RUSTFS_META_MULTIPART_BUCKET
            && let Ok(source_dir) = self.io_get_object_open_path(volume, multipart_staging::upload_scope_root(path, true))
        {
            multipart_source_state::invalidate_active_multipart_source_head(&source_dir);
        }
        multipart_staging::reject_native_control_write(&self.root, self.io_root(), volume, path)?;
        let mut source_owner = self.acquire_multipart_delete_owner(volume, path, namespace_owner).await?;
        let namespace_owner = source_owner.namespace_owner();
        let is_version_delete_path = opt.recursive
            && opt.immediate
            && path
                .rsplit_once('/')
                .and_then(|(_, id)| Uuid::parse_str(id).ok())
                .is_some_and(|id| !id.is_nil());
        if volume == RUSTFS_META_MULTIPART_BUCKET
            && (opt.orphan_data_dir || is_version_delete_path)
            && let Some(check) = self.multipart_delete_check(&self.io_get_object_path(volume, path)?, opt.recursive)?
        {
            self.validate_multipart_delete_admission(check, namespace_owner.clone())
                .await?;
            source_owner.mark_validated();
        }
        if pool_meta_native::reject_raw_path(&self.root, volume, path).is_err() {
            let owner = self.pool_meta_cleanup_owner(volume, path, &opt, namespace_owner).await?;
            return self
                .delete_unleased_with_namespace_owner(volume, path, &opt, owner, None)
                .await;
        }
        crate::hp_guard!("LocalDisk::delete");
        if opt.orphan_data_dir {
            return self
                .delete_data_dir_with_source_owner(volume, path, opt, source_owner)
                .await
                .and_then(|status| match status {
                    DataDirDeleteStatus::Deleted => Ok(()),
                    DataDirDeleteStatus::Deferred => Err(DiskError::DiskOngoingReq),
                });
        }
        let mut opt = opt;
        let mut namespace_owner = namespace_owner;
        let handled_version_delete = if opt.recursive
            && opt.immediate
            && let Some((object, transaction_id)) = path.rsplit_once('/')
            && let Ok(transaction_id) = Uuid::parse_str(transaction_id)
            && !transaction_id.is_nil()
        {
            if opt.old_data_dir == Some(transaction_id) {
                let object_path = self.get_object_path(volume, object)?;
                namespace_owner = Some(os::acquire_metadata_mutation_lease(&object_path, namespace_owner).await?);
                let handled = self
                    .finish_delete_transaction_with_namespace_owner(
                        volume,
                        object,
                        transaction_id,
                        namespace_owner.clone(),
                        Some(&source_owner),
                    )
                    .await?;
                // A key below the UUID prefix may be created concurrently with
                // cleanup. Never recursively remove newly published descendants.
                opt.recursive = false;
                handled
            } else {
                let owner: Option<Arc<dyn Send + Sync>> = if crate::bucket::utils::is_meta_bucketname(volume) {
                    namespace_owner.clone()
                } else {
                    let parent = self.get_object_path(volume, object)?;
                    Some(os::acquire_metadata_mutation_lease(&parent, namespace_owner.clone()).await?)
                };
                self.finish_version_delete(volume, object, transaction_id, false, owner, Some(&source_owner))
                    .await?
                    .0
            }
        } else {
            false
        };
        // Remote disks carry ordinary data-dir reclamation on the Delete
        // RPC. Use the same claim and non-recursive cleanup as local disks.
        if retired_user_data_dir(volume, path, &opt).is_some() {
            return match self
                .delete_data_dir_with_source_owner(volume, path, opt, source_owner)
                .await?
            {
                DataDirDeleteStatus::Deleted => Ok(()),
                DataDirDeleteStatus::Deferred => Err(DiskError::DiskOngoingReq),
            };
        }
        let staging_cleanup = if volume == RUSTFS_META_TMP_BUCKET && opt.recursive {
            let staging = tmp_staging_mutation_path(&self.root, path)?;
            let lease = os::acquire_namespace_mutation_lease_with_owner(&staging, namespace_owner.take()).await;
            namespace_owner = Some(lease.clone());
            Some(StagingCleanupLease {
                io_prefix: tmp_staging_mutation_path(self.io_root(), path)?,
                lease,
            })
        } else {
            None
        };
        match self
            .delete_unleased_with_source_owner(volume, path, &opt, source_owner.chain(namespace_owner), staging_cleanup.as_ref())
            .await
        {
            Err(DiskError::FileNotFound) if handled_version_delete => Ok(()),
            result => result,
        }
    }

    // The caller owns the object metadata lease; retry recovery must not
    // reacquire it while holding the same mutation domain.
    async fn finish_delete_transaction_with_namespace_owner(
        &self,
        volume: &str,
        object: &str,
        transaction_id: Uuid,
        namespace_owner: Option<Arc<dyn Send + Sync>>,
        source_owner: Option<&multipart_source_abort::MultipartDeleteOwner>,
    ) -> Result<bool> {
        if volume == RUSTFS_META_MULTIPART_BUCKET && source_owner.is_none() {
            return Err(DiskError::ConditionalDeleteConflict);
        }

        let path = format!("{object}/{transaction_id}");
        #[cfg(target_os = "macos")]
        let transaction_path = self.io_get_macos_long_data_dir_path(volume, &path, None)?;
        #[cfg(not(target_os = "macos"))]
        let transaction_path = self.io_get_object_path(volume, &path)?;
        #[cfg(target_os = "macos")]
        let long_tx_path = transaction_path.as_os_str().len() + 80 > os::MACOS_PATH_LIMIT;
        #[cfg(not(target_os = "macos"))]
        let long_tx_path = false;
        let mut transaction_cleanup = false;
        if long_tx_path {
            #[cfg(target_os = "macos")]
            {
                use rustix::fs::{AtFlags, Dir, FileType, statat};
                let scope = delete_recovery::recovery_operation_scope();
                match macos_rollback::open_parent(&transaction_path, self.publication_root.path()) {
                    Ok((_obj_fd, tx_fd)) => {
                        let mut entries =
                            Dir::new(tx_fd.try_clone().map_err(to_file_error)?).map_err(|e| to_file_error(e.into()))?;
                        loop {
                            if let Some(ref scope) = scope {
                                scope.budget.reserve(1)?;
                            }
                            let next = loop {
                                match entries.next() {
                                    Some(Ok(entry)) if matches!(entry.file_name().to_bytes(), b"." | b"..") => continue,
                                    other => break other,
                                }
                            };
                            let Some(entry) = next else { break };
                            let entry = entry.map_err(|e| to_file_error(e.into()))?;
                            let raw_name = entry.file_name();
                            let kind = match entry.file_type() {
                                FileType::Unknown => FileType::from_raw_mode(
                                    statat(&tx_fd, raw_name, AtFlags::SYMLINK_NOFOLLOW)
                                        .map_err(|e| to_file_error(e.into()))?
                                        .st_mode,
                                ),
                                kind => kind,
                            };
                            let name = raw_name.to_str().map_err(|_| DiskError::FileCorrupt)?;
                            if !kind.is_file()
                                || (name != STORAGE_FORMAT_FILE_BACKUP
                                    && name != DELETE_MARKER_ROLLBACK_FILE
                                    && name != DELETE_QUORUM_COMMITTED_FILE)
                            {
                                return Err(DiskError::FileCorrupt);
                            }
                            transaction_cleanup = true;
                        }
                    }
                    Err(err) if err.kind() == ErrorKind::NotFound => {}
                    Err(err) => return Err(macos_rollback::map_io_error(err)),
                }
            }
        } else {
            match fs::read_dir(&transaction_path).await {
                Ok(mut entries) => {
                    while let Some(entry) = delete_recovery::next_recovery_entry(&mut entries)
                        .await
                        .map_err(to_file_error)?
                    {
                        let name = entry.file_name();
                        if !entry.file_type().await.map_err(to_file_error)?.is_file()
                            || (name != STORAGE_FORMAT_FILE_BACKUP
                                && name != DELETE_MARKER_ROLLBACK_FILE
                                && name != DELETE_QUORUM_COMMITTED_FILE)
                        {
                            return Err(DiskError::FileCorrupt);
                        }
                        transaction_cleanup = true;
                    }
                }
                Err(err) if err.kind() == ErrorKind::NotFound => {}
                Err(err) => return Err(to_file_error(err).into()),
            }
        }
        if transaction_cleanup {
            // The set invokes transaction cleanup only after observing write
            // quorum. Unlike data-dir markers, this receipt proves that
            // decision and also covers inline objects with no data directory.
            let receipt_path = transaction_path.join(DELETE_QUORUM_COMMITTED_FILE);
            let lease = os::acquire_namespace_mutation_lease_with_owner(&receipt_path, namespace_owner.clone()).await;
            let sync = effective_durability(volume).syncs_recovery_protocol_state();
            if long_tx_path {
                #[cfg(target_os = "macos")]
                {
                    let tx_buf = transaction_path.clone();
                    let pub_root = self.publication_root.clone();
                    os::run_blocking_namespace_operation_with_sync(lease, sync, move || {
                        use rustix::fs::{AtFlags, FileType, Mode, OFlags, openat, statat};
                        use rustix::io::Errno;
                        let (obj_fd, tx_fd) = macos_rollback::open_parent(&tx_buf, pub_root.path())?;
                        let receipt = match openat(
                            &tx_fd,
                            DELETE_QUORUM_COMMITTED_FILE,
                            OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                            Mode::from_raw_mode(0o666),
                        ) {
                            Ok(fd) => std::fs::File::from(fd),
                            Err(Errno::EXIST) => {
                                let st = statat(&tx_fd, DELETE_QUORUM_COMMITTED_FILE, AtFlags::SYMLINK_NOFOLLOW)
                                    .map_err(std::io::Error::from)?;
                                if !FileType::from_raw_mode(st.st_mode).is_file() {
                                    return Err(std::io::Error::new(
                                        ErrorKind::InvalidData,
                                        "delete receipt is not a regular file",
                                    ));
                                }
                                let file = std::fs::File::from(
                                    openat(
                                        &tx_fd,
                                        DELETE_QUORUM_COMMITTED_FILE,
                                        OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
                                        Mode::empty(),
                                    )
                                    .map_err(std::io::Error::from)?,
                                );
                                if !file.metadata()?.is_file() {
                                    return Err(std::io::Error::new(
                                        ErrorKind::InvalidData,
                                        "delete receipt is not a regular file",
                                    ));
                                }
                                file
                            }
                            Err(err) => return Err(err.into()),
                        };
                        if sync {
                            receipt.sync_all()?;
                            os::fsync_directory_handle_std(&tx_buf, Some(&tx_fd))?;
                            if let Some(parent) = tx_buf.parent() {
                                os::fsync_directory_handle_std(parent, Some(&obj_fd))?;
                            }
                        }
                        Ok(())
                    })
                    .await
                    .map_err(macos_rollback::map_io_error)?;
                    let lease = os::acquire_namespace_mutation_lease_with_owner(&transaction_path, namespace_owner.clone()).await;
                    let tx_buf = transaction_path.clone();
                    let pub_root = self.publication_root.clone();
                    os::run_blocking_namespace_operation_with_sync(lease, sync, move || {
                        macos_rollback::remove_files_and_fsync(
                            &tx_buf,
                            &[STORAGE_FORMAT_FILE_BACKUP, DELETE_MARKER_ROLLBACK_FILE],
                            sync,
                            &pub_root,
                        )
                    })
                    .await
                    .map_err(macos_rollback::map_io_error)?;
                }
            } else {
                #[cfg(target_os = "macos")]
                let tx_buf = transaction_path.clone();
                #[cfg(not(target_os = "macos"))]
                let tx_buf = transaction_path;
                os::run_blocking_namespace_operation_with_sync(lease, sync, move || {
                    let receipt = match std::fs::OpenOptions::new().write(true).create_new(true).open(&receipt_path) {
                        Ok(receipt) => receipt,
                        Err(err) if err.kind() == ErrorKind::AlreadyExists => {
                            if !std::fs::symlink_metadata(&receipt_path)?.is_file() {
                                return Err(std::io::Error::new(ErrorKind::InvalidData, "delete receipt is not a regular file"));
                            }
                            os::open_file_for_sync_std(&receipt_path)?
                        }
                        Err(err) => return Err(err),
                    };
                    if sync {
                        receipt.sync_all()?;
                        os::fsync_dir_std(&tx_buf)?;
                        if let Some(parent) = tx_buf.parent() {
                            os::fsync_dir_std(parent)?;
                        }
                    }
                    Ok(())
                })
                .await
                .map_err(to_file_error)?;
                // Retain the receipt until both the backup and marked data are
                // gone. Every interrupted cleanup remains recognizable.
                for name in [STORAGE_FORMAT_FILE_BACKUP, DELETE_MARKER_ROLLBACK_FILE] {
                    match os::remove_file_with_owner(self.io_get_object_path(volume, &path)?.join(name), namespace_owner.clone())
                        .await
                    {
                        Ok(()) => {}
                        Err(err) if err.kind() == ErrorKind::NotFound => {}
                        Err(err) => return Err(to_file_error(err).into()),
                    }
                }
                if sync {
                    os::fsync_dir_with_owner(&self.io_get_object_path(volume, &path)?, namespace_owner.clone())
                        .await
                        .map_err(to_file_error)?;
                }
            }
        }
        let (found, physically_deleted) = self
            .finish_version_delete(volume, object, transaction_id, true, namespace_owner.clone(), source_owner)
            .await?;
        if !physically_deleted {
            // Snapshot readers still own these parts. Keep the quorum receipt
            // until their release finishes the physical data removal.
            return Err(DiskError::DiskOngoingReq);
        }
        if transaction_cleanup {
            if long_tx_path {
                #[cfg(target_os = "macos")]
                {
                    let lease = os::acquire_namespace_mutation_lease_with_owner(&transaction_path, namespace_owner).await;
                    let pub_root = self.publication_root.clone();
                    os::run_blocking_namespace_operation(lease, move || {
                        macos_rollback::remove_files_and_fsync(
                            &transaction_path,
                            &[DELETE_QUORUM_COMMITTED_FILE],
                            false,
                            &pub_root,
                        )
                    })
                    .await
                    .map_err(macos_rollback::map_io_error)?;
                }
            } else {
                match os::remove_file_with_owner(
                    self.io_get_object_path(volume, &path)?.join(DELETE_QUORUM_COMMITTED_FILE),
                    namespace_owner,
                )
                .await
                {
                    Ok(()) => {}
                    Err(err) if err.kind() == ErrorKind::NotFound => {}
                    Err(err) => return Err(to_file_error(err).into()),
                }
            }
        }
        Ok(found || transaction_cleanup)
    }

    async fn delete_unleased(&self, volume: &str, path: &str, opt: &DeleteOptions) -> Result<()> {
        // Snapshot release/settlement enters before any object metadata lease.
        let mut source_owner = self.acquire_multipart_delete_owner(volume, path, None).await?;
        if let Some(tx) = opt.old_data_dir
            && !crate::bucket::utils::is_meta_bucketname(volume)
        {
            #[cfg(target_os = "macos")]
            let parent = if self.root.as_os_str().len() + volume.len() + path.len() + 2 > os::MACOS_PATH_LIMIT
                && let Some((obj, tx_str, _)) = macos_rollback::split_staged_data_dir(path, tx)
            {
                self.get_object_path(volume, obj)?.join(tx_str)
            } else {
                let (object, _) = path.rsplit_once('/').ok_or(DiskError::InvalidPath)?;
                self.get_object_path(volume, object)?
            };
            #[cfg(not(target_os = "macos"))]
            let parent = {
                let _ = tx;
                let (object, _) = path.rsplit_once('/').ok_or(DiskError::InvalidPath)?;
                self.get_object_path(volume, object)?
            };
            let owner = os::acquire_metadata_mutation_lease(&parent, source_owner.namespace_owner()).await?;
            source_owner = source_owner.chain(Some(owner));
        }
        self.reclaim_data_dir_unleased(volume, path, opt, source_owner).await
    }

    async fn delete_unleased_with_namespace_owner(
        &self,
        volume: &str,
        path: &str,
        opt: &DeleteOptions,
        namespace_owner: Option<Arc<dyn Send + Sync>>,
        staging_cleanup: Option<&StagingCleanupLease>,
    ) -> Result<()> {
        // Legacy residue callers already hold object metadata ownership.
        // They cannot reverse the native SourceRW -> metadata lock order.
        if volume == RUSTFS_META_MULTIPART_BUCKET {
            return Err(DiskError::ConditionalDeleteConflict);
        }

        let source_owner = self.acquire_multipart_delete_owner(volume, path, namespace_owner).await?;
        self.delete_unleased_with_source_owner(volume, path, opt, source_owner, staging_cleanup)
            .await
    }

    async fn delete_unleased_with_source_owner(
        &self,
        volume: &str,
        path: &str,
        opt: &DeleteOptions,
        source_owner: multipart_source_abort::MultipartDeleteOwner,
        staging_cleanup: Option<&StagingCleanupLease>,
    ) -> Result<()> {
        let namespace_owner = self.validate_multipart_delete_owner(&source_owner, volume, path)?;
        #[cfg(target_os = "macos")]
        enum MacosLongDeleteTarget<'a> {
            Backup(&'a str, &'a str),
            DataDir(&'a str, &'a str),
            StagedDataDir(&'a str, &'a str, &'a str),
        }
        #[cfg(target_os = "macos")]
        let long_target = if staging_cleanup.is_none()
            && self.io_root().as_os_str().len() + volume.len() + path.len() + 2 > os::MACOS_PATH_LIMIT
            && !crate::bucket::utils::is_meta_bucketname(volume)
        {
            if !opt.recursive && !opt.orphan_data_dir && opt.old_data_dir.is_none() {
                if let Some((object, rollback)) = macos_rollback::split_backup(path) {
                    Some(MacosLongDeleteTarget::Backup(object, rollback))
                } else if opt.immediate {
                    macos_rollback::split_rollback_dir(path).map(|(obj, dd)| MacosLongDeleteTarget::DataDir(obj, dd))
                } else {
                    None
                }
            } else if opt.orphan_data_dir && !opt.recursive && opt.old_data_dir.is_none() && !opt.recoverable_delete {
                macos_rollback::split_rollback_dir(path).map(|(obj, dd)| MacosLongDeleteTarget::DataDir(obj, dd))
            } else if opt.recursive
                && let Some(tx) = opt.old_data_dir
            {
                if let Some((obj, tx_str, dd)) = macos_rollback::split_staged_data_dir(path, tx) {
                    Some(MacosLongDeleteTarget::StagedDataDir(obj, tx_str, dd))
                } else {
                    macos_rollback::split_rollback_dir(path).map(|(obj, dd)| MacosLongDeleteTarget::DataDir(obj, dd))
                }
            } else {
                None
            }
        } else {
            None
        };
        #[cfg(target_os = "macos")]
        let checked = match long_target {
            Some(
                MacosLongDeleteTarget::Backup(object, _)
                | MacosLongDeleteTarget::DataDir(object, _)
                | MacosLongDeleteTarget::StagedDataDir(object, _, _),
            ) => object,
            None => path,
        };
        #[cfg(not(target_os = "macos"))]
        let checked = path;
        let (volume_dir, file_path) = self.io_get_bucket_and_object_path(volume, checked)?;
        if !skip_access_checks(volume)
            && let Err(e) = cached_access(&volume_dir).await
        {
            return Err(to_access_error(e, DiskError::VolumeAccessDenied).into());
        }

        check_path_length(file_path.to_string_lossy().as_ref())?;
        #[cfg(target_os = "macos")]
        let file_path = match long_target {
            Some(MacosLongDeleteTarget::Backup(_, rollback)) => {
                let full = file_path.join(rollback).join(STORAGE_FORMAT_FILE_BACKUP);
                if full.as_os_str().len() <= os::MACOS_PATH_LIMIT {
                    self.check_valid_path(&full)?;
                }
                full
            }
            Some(MacosLongDeleteTarget::DataDir(_, dd)) => {
                let full = file_path.join(dd);
                if full.as_os_str().len() <= os::MACOS_PATH_LIMIT {
                    self.check_valid_path(&full)?;
                }
                full
            }
            Some(MacosLongDeleteTarget::StagedDataDir(_, tx_str, dd)) => {
                let full = file_path.join(tx_str).join(dd);
                if full.as_os_str().len() <= os::MACOS_PATH_LIMIT {
                    self.check_valid_path(&full)?;
                }
                full
            }
            None => file_path,
        };
        let mut multipart_check = self.multipart_delete_check_prevalidated(&file_path, opt.recursive)?;
        if !source_owner.is_validated()
            && (opt.orphan_data_dir || opt.old_data_dir.is_some() || !opt.recursive)
            && let Some(check) = &multipart_check
        {
            self.validate_multipart_delete_admission(check.clone(), namespace_owner.clone())
                .await?;
        }
        if opt.orphan_data_dir {
            if opt.recursive || opt.old_data_dir.is_some() || opt.recoverable_delete {
                return Err(DiskError::FileCorrupt);
            }
            let (object, data_dir) = path.rsplit_once('/').ok_or(DiskError::InvalidPath)?;
            let data_dir = Uuid::parse_str(data_dir).map_err(|_| DiskError::InvalidPath)?;
            if data_dir.is_nil() {
                return Err(DiskError::InvalidPath);
            }
            // A snapshot may postpone this mutation until after the caller's
            // object lock is released. Recheck metadata and recovery obligations
            // under the same metadata -> namespace order as normal publication.
            let owner = os::acquire_metadata_mutation_lease(&self.get_object_path(volume, object)?, namespace_owner).await?;
            if self.has_delete_transaction_evidence(volume, object).await? {
                return Err(DiskError::DiskOngoingReq);
            }
            let metadata_path = self.io_get_object_path(volume, &format!("{object}/{STORAGE_FORMAT_FILE}"))?;
            let lease = os::acquire_namespace_mutation_lease_with_owner(&file_path, Some(owner)).await;
            let sync = effective_durability(volume).syncs_recovery_protocol_state();
            #[cfg(target_os = "macos")]
            let publication_root = self.publication_root.clone();
            let result = os::run_blocking_namespace_operation_with_sync(lease, sync, move || {
                if let Some(check) = &multipart_check {
                    check.callback()()?;
                }
                let bytes = std::fs::read(metadata_path)?;
                let metadata = FileMeta::load(&bytes).map_err(|_| std::io::Error::from(ErrorKind::InvalidData))?;
                if metadata
                    .get_data_dirs()
                    .map_err(|_| std::io::Error::from(ErrorKind::InvalidData))?
                    .into_iter()
                    .flatten()
                    .any(|referenced| referenced == data_dir)
                {
                    return Err(std::io::Error::from(ErrorKind::InvalidData));
                }
                #[cfg(target_os = "macos")]
                if file_path.as_os_str().len() + 80 > os::MACOS_PATH_LIMIT {
                    return macos_rollback::remove_plain_orphan_data_dir_std(&file_path, &publication_root, sync);
                }
                let parts = orphan_data_dir_parts(&file_path)?;
                for part in parts {
                    #[cfg(all(any(test, feature = "test-util"), not(windows)))]
                    os::prepared_publication_test_hooks::run(os::prepared_publication_test_hooks::Stage::Remove, &part);
                    // A descendant may be published after preflight. Unlinking
                    // only the classified files and using rmdir never removes it.
                    match std::fs::remove_file(part) {
                        Ok(()) => {}
                        Err(err) if err.kind() == ErrorKind::NotFound => {}
                        Err(err) => return Err(err),
                    }
                }
                if sync {
                    os::fsync_dir_std(&file_path)?;
                }
                std::fs::remove_dir(&file_path)?;
                if sync && let Some(parent) = file_path.parent() {
                    os::fsync_dir_std(parent)?;
                }
                Ok(())
            })
            .await
            .map_err(|err| {
                if err.kind() == ErrorKind::InvalidData {
                    DiskError::FileCorrupt
                } else {
                    #[cfg(target_os = "macos")]
                    if err.raw_os_error() == Some(libc::ELOOP) {
                        return DiskError::InvalidPath;
                    }
                    to_file_error(err).into()
                }
            });
            self.io_backend.invalidate_cached_fds_under(volume, path);
            return result;
        }
        let mut recursive = opt.recursive;
        if recursive
            && let Some(transaction) = opt.old_data_dir
            && path
                .rsplit_once('/')
                .is_some_and(|(_, name)| Uuid::parse_str(name).is_ok_and(|id| id != transaction || opt.recoverable_delete))
        {
            // Snapshot release replays these same options. Remove only this
            // transaction's regular files; UUID-prefix child keys can appear
            // after classification and must never be recursively removed.
            let lease = os::acquire_namespace_mutation_lease_with_owner(&file_path, namespace_owner.clone()).await;
            let data_path = file_path.clone();
            let sync = effective_durability(volume).syncs_recovery_protocol_state();
            let keep_rollback_witnesses = opt.recoverable_delete;
            let user_data_dir = if crate::bucket::utils::is_meta_bucketname(volume) {
                None
            } else {
                let (_, name) = path.rsplit_once('/').ok_or(DiskError::InvalidPath)?;
                Some((self.publication_root.clone(), Uuid::parse_str(name).map_err(|_| DiskError::InvalidPath)?))
            };
            let recovery_scope = delete_recovery::recovery_operation_scope();
            let multipart_check_for_old = multipart_check.take();
            #[cfg(target_os = "macos")]
            let publication_root = self.publication_root.clone();
            os::run_blocking_namespace_operation_with_sync(lease, sync, move || {
                if let Some(check) = &multipart_check_for_old {
                    check.callback()()?;
                }
                if let Some((root, data_dir)) = &user_data_dir {
                    check_retired_generation(root, data_path.parent().ok_or(ErrorKind::InvalidInput)?, *data_dir)?;
                }
                #[cfg(target_os = "macos")]
                if data_path.as_os_str().len() + 80 > os::MACOS_PATH_LIMIT {
                    return macos_rollback::remove_old_data_dir_std(
                        &data_path,
                        &publication_root,
                        transaction,
                        user_data_dir.is_some(),
                        keep_rollback_witnesses,
                        sync,
                        recovery_scope.as_ref().map(|scope| scope.budget.as_ref()),
                    );
                }
                let entries = match std::fs::read_dir(&data_path) {
                    Ok(entries) => entries,
                    Err(err) if err.kind() == ErrorKind::NotFound => return Ok(()),
                    Err(err) => return Err(err),
                };
                let committed = format!("{DELETE_DATA_DIR_MARKER_PREFIX}{transaction}");
                let recovery_committed = format!("{RECOVERY_DELETE_DATA_DIR_MARKER_PREFIX}{transaction}");
                let reserved = format!("{RESERVED_DELETE_DATA_DIR_MARKER_PREFIX}{transaction}");
                let corrupt =
                    || std::io::Error::new(ErrorKind::InvalidData, "delete data directory contains unrecognized entries");
                let mut parts = Vec::new();
                let mut markers = Vec::new();
                let mut has_committed_marker = false;
                let mut has_legacy_reservation = false;
                let mut has_user_entries = false;
                for entry in
                    delete_recovery::recovery_entries(entries, recovery_scope.as_ref().map(|scope| scope.budget.as_ref()))
                {
                    let entry = entry?;
                    let name = entry.file_name();
                    let name = name.to_str().ok_or_else(corrupt)?;
                    let kind = entry.file_type()?;
                    let legacy_reservation =
                        name != reserved && is_delete_transaction_marker(name, RESERVED_DELETE_DATA_DIR_MARKER_PREFIX);
                    if user_data_dir.is_some()
                        && !legacy_reservation
                        && ((kind.is_dir() && name != committed && name != recovery_committed && name != reserved)
                            || (kind.is_file() && name == STORAGE_FORMAT_FILE))
                    {
                        has_user_entries = true;
                        continue;
                    }
                    if !kind.is_file() {
                        return Err(corrupt());
                    }
                    if delete_recovery_part_file(name) || legacy_reservation {
                        has_legacy_reservation |= legacy_reservation;
                        // An interrupted legacy delete can reserve a still-live
                        // data dir. Only this transaction's commit marker below
                        // authorizes reclaiming it; remove the old reservation
                        // with the payload before dropping that proof.
                        parts.push(entry.path());
                    } else if name == committed || name == recovery_committed || name == reserved {
                        has_committed_marker |= name == committed || name == recovery_committed;
                        markers.push(entry.path());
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
                // A current commit can retire its own parts beside child keys.
                // An older reservation also needs an unshared payload directory.
                if (has_legacy_reservation && has_user_entries) || (!parts.is_empty() && !has_committed_marker) {
                    return Err(corrupt());
                }
                for files in [parts, markers] {
                    for entry in files {
                        #[cfg(any(all(test, not(windows)), feature = "test-util"))]
                        os::prepared_publication_test_hooks::run(os::prepared_publication_test_hooks::Stage::Remove, &entry);
                        match std::fs::remove_file(entry) {
                            Ok(()) => {}
                            Err(err) if err.kind() == ErrorKind::NotFound => {}
                            Err(err) => return Err(err),
                        }
                    }
                    if sync {
                        os::fsync_dir_std(&data_path)?;
                    }
                }
                match std::fs::remove_dir(data_path) {
                    Ok(()) => Ok(()),
                    Err(err) if is_benign_object_rmdir_error(&err) => Ok(()),
                    Err(err) => Err(err),
                }
            })
            .await
            .map_err(|err| {
                if err.kind() == ErrorKind::InvalidData {
                    DiskError::FileCorrupt
                } else {
                    #[cfg(target_os = "macos")]
                    if err.raw_os_error() == Some(libc::ELOOP) {
                        return DiskError::InvalidPath;
                    }
                    to_file_error(err).into()
                }
            })?;
            recursive = false;
        }
        let prechecked_multipart = recursive.then_some(multipart_check);
        self.delete_file_with_namespace_owner_and_multipart_check(
            &volume_dir,
            &file_path,
            recursive,
            opt.immediate,
            namespace_owner,
            staging_cleanup,
            prechecked_multipart,
        )
        .await?;
        // A deleted shard must not remain readable through the io_uring fd cache.
        self.io_backend.invalidate_cached_fds_under(volume, path);
        Ok(())
    }

    #[cfg(test)]
    async fn delete_file(&self, base_path: &Path, delete_path: &PathBuf, recursive: bool, immediate_purge: bool) -> Result<()> {
        self.delete_file_with_namespace_owner(base_path, delete_path, recursive, immediate_purge, None, None)
            .await
    }

    #[tracing::instrument(name = "delete_file", level = "trace", skip_all)]
    fn delete_file_with_namespace_owner<'a>(
        &'a self,
        base_path: &'a Path,
        delete_path: &'a PathBuf,
        recursive: bool,
        immediate_purge: bool,
        namespace_owner: Option<Arc<dyn Send + Sync>>,
        staging_cleanup: Option<&'a StagingCleanupLease>,
    ) -> BoxFuture<'a, Result<()>> {
        self.delete_file_with_namespace_owner_and_multipart_check(
            base_path,
            delete_path,
            recursive,
            immediate_purge,
            namespace_owner,
            staging_cleanup,
            None,
        )
    }

    #[expect(clippy::too_many_arguments)]
    fn delete_file_with_namespace_owner_and_multipart_check<'a>(
        &'a self,
        base_path: &'a Path,
        delete_path: &'a PathBuf,
        recursive: bool,
        immediate_purge: bool,
        namespace_owner: Option<Arc<dyn Send + Sync>>,
        staging_cleanup: Option<&'a StagingCleanupLease>,
        prechecked_multipart: Option<Option<multipart_source_abort::OrdinaryMultipartDeleteCheck>>,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            // debug!("delete_file {:?}\n base_path:{:?}", &delete_path, &base_path);
            invalidate_append_directory_synced(&self.append_directory_synced, delete_path);

            if is_root_path(base_path) || is_root_path(delete_path) {
                // debug!("delete_file skip {:?}", &delete_path);
                return Ok(());
            }

            if !delete_path.starts_with(base_path) || base_path == delete_path {
                // debug!("delete_file skip {:?}", &delete_path);
                return Ok(());
            }

            if !recursive
                && staging_cleanup.is_none()
                && delete_path.file_name().and_then(|n| n.to_str()) == Some(STORAGE_FORMAT_FILE_BACKUP)
                && self.multipart_delete_check(delete_path, false)?.is_none()
            {
                let target_path = delete_path.clone();
                let root_base = base_path.to_path_buf();
                #[cfg(target_os = "macos")]
                let publication_root = self.publication_root.clone();
                let prune_op = move |is_cancelled: &dyn Fn() -> bool, check_cancel: bool| -> Result<()> {
                    if check_cancel && is_cancelled() {
                        return Err(DiskError::Io(std::io::Error::other("blocking namespace operation cancelled")));
                    }
                    // Without an owner there is no lease; the pruned directories
                    // are all ancestors of the target.
                    let _listing_ticket = dir_listing_cache::DirMutationTicket::begin([target_path.as_path()]);
                    #[cfg(all(any(test, feature = "test-util"), not(windows)))]
                    os::prepared_publication_test_hooks::run(os::prepared_publication_test_hooks::Stage::Remove, &target_path);
                    let remove_target = || -> Result<(Option<&Path>, Option<&Path>)> {
                        #[cfg(not(target_os = "linux"))]
                        let start_as_dir = target_path.is_dir();
                        #[cfg(target_os = "linux")]
                        let start_as_dir = false;
                        let current = if start_as_dir {
                            Some(target_path.as_path())
                        } else {
                            match std::fs::remove_file(&target_path) {
                                Ok(()) => target_path.parent(),
                                Err(err) if err.kind() == ErrorKind::NotFound => target_path.parent(),
                                Err(err)
                                    if err.kind() == ErrorKind::IsADirectory
                                        || (cfg!(not(target_os = "linux"))
                                            && err.kind() == ErrorKind::PermissionDenied
                                            && target_path.is_dir()) =>
                                {
                                    Some(target_path.as_path())
                                }
                                Err(err) => {
                                    warn!(
                                        event = EVENT_DISK_LOCAL_DELETE_FAILED,
                                        component = LOG_COMPONENT_ECSTORE,
                                        subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
                                        path = ?target_path,
                                        operation = "remove_file",
                                        error = ?err,
                                        "Disk local delete failed"
                                    );
                                    return Err(Error::other(FileAccessDeniedWithContext {
                                        path: target_path.clone(),
                                        source: err,
                                    }));
                                }
                            }
                        };
                        Ok((current, current))
                    };
                    #[cfg(target_os = "macos")]
                    let (mut current, first_dir) = if target_path.as_os_str().len() > os::MACOS_PATH_LIMIT {
                        let rollback_dir = target_path.parent();
                        if !macos_rollback::reclaim(&target_path, &publication_root)? {
                            return Ok(());
                        }
                        (rollback_dir.and_then(Path::parent), rollback_dir)
                    } else {
                        remove_target()?
                    };
                    #[cfg(not(target_os = "macos"))]
                    let (mut current, first_dir) = remove_target()?;
                    while let Some(dir_path) = current.filter(|parent| *parent != root_base && parent.starts_with(&root_base)) {
                        if Some(dir_path) != first_dir && std::fs::symlink_metadata(dir_path.join(STORAGE_FORMAT_FILE)).is_ok() {
                            return Ok(());
                        }
                        if dir_path != target_path.as_path() {
                            #[cfg(all(any(test, feature = "test-util"), not(windows)))]
                            os::prepared_publication_test_hooks::run(
                                os::prepared_publication_test_hooks::Stage::Remove,
                                dir_path,
                            );
                        }
                        match std::fs::remove_dir(dir_path) {
                            Ok(()) => current = dir_path.parent(),
                            Err(err) if is_dir_not_empty_error(&err) => return Ok(()),
                            Err(err) if is_benign_object_rmdir_error(&err) => current = dir_path.parent(),
                            Err(err) => {
                                warn!(
                                    event = EVENT_DISK_LOCAL_DELETE_FAILED,
                                    component = LOG_COMPONENT_ECSTORE,
                                    subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
                                    path = ?dir_path,
                                    operation = "remove_dir",
                                    error_kind = %err.kind(),
                                    "Disk local delete failed"
                                );
                                return Err(Error::other(FileAccessDeniedWithContext {
                                    path: dir_path.to_path_buf(),
                                    source: err,
                                }));
                            }
                        }
                    }
                    Ok(())
                };
                return match namespace_owner {
                    Some(owner) => {
                        let lease = os::acquire_namespace_mutation_lease_with_owner(delete_path, Some(owner)).await;
                        os::run_blocking_namespace_operation(lease, move || Ok(prune_op(&|| false, false)))
                            .await
                            .map_err(to_file_error)?
                    }
                    None => self
                        .blocking_queue
                        .run_cancellable(move |is_cancelled| Ok(prune_op(is_cancelled, true)))
                        .await
                        .map_err(to_file_error)?,
                };
            }

            let mut ancestors_pruned = false;
            #[cfg(target_os = "macos")]
            let handled_long_macos = if !recursive
                && staging_cleanup.is_none()
                && delete_path.as_os_str().len() > os::MACOS_PATH_LIMIT
                && self.multipart_delete_check(delete_path, false)?.is_none()
            {
                let path = delete_path.clone();
                let pub_root = self.publication_root.clone();
                let lease = os::acquire_namespace_mutation_lease_with_owner(delete_path, namespace_owner.clone()).await;
                let removed = os::run_blocking_namespace_operation(lease, move || {
                    macos_rollback::remove_empty_dir_or_file(&path, &pub_root)
                })
                .await
                .map_err(macos_rollback::map_io_error)?;
                if !removed {
                    return Ok(());
                }
                true
            } else {
                false
            };
            #[cfg(not(target_os = "macos"))]
            let handled_long_macos = false;
            if handled_long_macos {
            } else if recursive {
                ancestors_pruned = self
                    .move_to_trash_with_namespace_owner_and_options(
                        delete_path,
                        recursive,
                        immediate_purge,
                        namespace_owner.clone(),
                        prechecked_multipart,
                        staging_cleanup.is_none().then_some(base_path),
                    )
                    .await?;
            } else if staging_cleanup.is_some_and(|staging| staging.io_prefix == *delete_path) || delete_path.is_dir() {
                // debug!("delete_file remove_dir {:?}", &delete_path);
                // Pruning can reach the TMP prefix already held by this cleanup.
                // Reuse its lease in the executor rather than locking it again.
                let removal = match staging_cleanup.filter(|staging| staging.io_prefix == *delete_path) {
                    Some(staging) => os::remove_dir_with_lease(delete_path, staging.lease.clone()).await,
                    None => os::remove_dir_with_owner(delete_path, namespace_owner.clone()).await,
                };
                if let Err(err) = removal {
                    // debug!("remove_dir err {:?} when {:?}", &err, &delete_path);
                    // A missing or still-populated directory is benign here; see
                    // is_benign_object_rmdir_error (handles the illumos/Solaris EEXIST
                    // convention, rustfs/rustfs#4978).
                    if is_dir_not_empty_error(&err) {
                        // A populated directory keeps its ancestors populated; no further pruning is needed.
                        return Ok(());
                    }
                    if !is_benign_object_rmdir_error(&err) {
                        warn!(
                            event = EVENT_DISK_LOCAL_DELETE_FAILED,
                            component = LOG_COMPONENT_ECSTORE,
                            subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
                            path = ?delete_path,
                            operation = "remove_dir",
                            error_kind = %err.kind(),
                            "Disk local delete failed"
                        );
                        return Err(Error::other(FileAccessDeniedWithContext {
                            path: delete_path.clone(),
                            source: err,
                        }));
                    }
                }
                // debug!("delete_file remove_dir done {:?}", &delete_path);
            } else if let Err(err) = {
                if let Some(check) = self.multipart_delete_check(delete_path, false)? {
                    multipart_source_state::invalidate_active_multipart_source_head(check.source());
                    let path = delete_path.clone();
                    let lease = os::acquire_namespace_mutation_lease_with_owner(delete_path, namespace_owner.clone()).await;
                    os::run_blocking_namespace_operation(lease, move || {
                        check.callback()()?;
                        std::fs::remove_file(path)
                    })
                    .await
                } else {
                    os::remove_file_with_owner(delete_path, namespace_owner.clone()).await
                }
            } {
                // debug!("remove_file err {:?} when {:?}", &err, &delete_path);
                let err = match err.downcast::<DiskError>() {
                    Ok(disk_err) => return Err(disk_err),
                    Err(err) => err,
                };
                match err.kind() {
                    ErrorKind::NotFound => (),
                    _ => {
                        warn!(
                            event = EVENT_DISK_LOCAL_DELETE_FAILED,
                            component = LOG_COMPONENT_ECSTORE,
                            subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
                            path = ?delete_path,
                            operation = "remove_file",
                            error = ?err,
                            "Disk local delete failed"
                        );
                        return Err(Error::other(FileAccessDeniedWithContext {
                            path: delete_path.clone(),
                            source: err,
                        }));
                    }
                }
            }

            if !ancestors_pruned
                && let Some(dir_path) = delete_path
                    .parent()
                    .filter(|parent| *parent != base_path && parent.starts_with(base_path))
                && (!recursive || (std::fs::symlink_metadata(dir_path.join(STORAGE_FORMAT_FILE)).is_err() && dir_path.is_dir()))
            {
                self.delete_file_with_namespace_owner(
                    base_path,
                    &PathBuf::from(dir_path),
                    false,
                    false,
                    namespace_owner.clone(),
                    staging_cleanup,
                )
                .await?;
            }

            invalidate_append_directory_synced(&self.append_directory_synced, delete_path);
            // debug!("delete_file done {:?}", &delete_path);
            Ok(())
        })
    }

    /// read xl.meta raw data
    #[tracing::instrument(level = "trace", skip_all)]
    async fn read_raw(
        &self,
        bucket: &str,
        volume_dir: impl AsRef<Path>,
        file_path: impl AsRef<Path>,
        read_data: bool,
    ) -> Result<(Vec<u8>, Option<OffsetDateTime>)> {
        if file_path.as_ref().as_os_str().is_empty() {
            return Err(DiskError::FileNotFound);
        }

        let meta_path = file_path.as_ref().join(STORAGE_FORMAT_FILE);

        let res = {
            if read_data {
                let io_permit = acquire_context_disk_io_permit().await.map_err(DiskError::Io)?;
                self.read_all_data_with_dmtime(bucket, volume_dir, meta_path, io_permit).await
            } else {
                match self.read_metadata_with_dmtime(meta_path).await {
                    Ok(res) => Ok(res),
                    Err(err) => {
                        if err == Error::FileNotFound
                            && !skip_access_checks(volume_dir.as_ref().to_string_lossy().to_string().as_str())
                            && let Err(e) = access(volume_dir.as_ref()).await
                            && e.kind() == ErrorKind::NotFound
                        {
                            // warn!("read_metadata_with_dmtime os err {:?}", &aerr);
                            return Err(DiskError::VolumeNotFound);
                        }

                        Err(err)
                    }
                }
            }
        };

        let (buf, mtime) = res?;
        if buf.is_empty() {
            // A missing xl.meta is mapped by the open/read error above. A file
            // that exists but has no metadata bytes is corruption, not absence.
            return Err(DiskError::FileCorrupt);
        }

        Ok((buf, mtime))
    }

    #[hotpath::measure(impl_type = "LocalDisk")]
    async fn read_metadata_with_dmtime(&self, file_path: PathBuf) -> Result<(Vec<u8>, Option<OffsetDateTime>)> {
        let io_permit = acquire_context_disk_io_permit().await.map_err(DiskError::Io)?;

        // HP-12 item 1 (sub-change A): fold the open + fstat + bounded xl.meta
        // read into a single spawn_blocking dispatch instead of three separate
        // async fs hops. The closure mirrors the previous async body one-to-one,
        // including every error mapping, so the returned Result stays
        // byte-for-byte equivalent (see read_xl_meta_no_data_sync equivalence
        // tests in rustfs-filemeta):
        //  - open failure     -> to_file_error (was fs::open_file(..).map_err(to_file_error))
        //  - is_dir           -> Error::FileNotFound (NOT to_file_error(EISDIR))
        //  - metadata failure -> to_file_error
        //  - parse failure    -> propagated verbatim from read_xl_meta_no_data_sync (`?`)
        let (data, modtime) = self.run_metadata_read(io_permit, file_path, read_metadata_only_std).await??;

        Ok((data, modtime))
    }

    async fn run_metadata_read<T: Send + 'static>(
        &self,
        io_permit: Option<DiskIoPermit>,
        path: PathBuf,
        read_fn: impl FnOnce(std::io::Result<std::fs::File>) -> T + Send + 'static,
    ) -> Result<T> {
        self.run_metadata_job(io_permit, move |root, _| read_published_file(root, &path, read_fn))
            .await
    }

    async fn run_metadata_job<T: Send + 'static>(
        &self,
        io_permit: Option<DiskIoPermit>,
        job: impl FnOnce(&os::PublicationRoot, &dyn Fn() -> bool) -> T + Send + 'static,
    ) -> Result<T> {
        let root = self.publication_root.clone();
        self.blocking_queue
            .run_metadata_read_cancellable(move |is_cancelled| {
                if is_cancelled() {
                    return Err(std::io::Error::other("metadata read worker cancelled"));
                }
                let _io_permit = io_permit;
                Ok(job(&root, is_cancelled))
            })
            .await
            .map_err(|err| DiskError::other(err.to_string()))
    }

    /// A regular head rules out the clean-miss shortcut. Anything else still
    /// needs the normal all-drive version probes, including an xl.meta directory.
    pub(super) async fn precheck_delete_heads(
        &self,
        bucket: &str,
        objects: &[&str],
        io_permit: Option<DiskIoPermit>,
    ) -> Result<Vec<bool>> {
        let paths = objects
            .iter()
            .map(|object| {
                self.io_get_object_open_path(bucket, object)
                    .map(|path| path.join(STORAGE_FORMAT_FILE))
            })
            .collect::<Result<Vec<_>>>()?;
        self.run_metadata_job(io_permit, move |root, cancelled| {
            paths
                .into_iter()
                .map(|path| {
                    if cancelled() {
                        return Err(DiskError::Timeout);
                    }
                    match root.open_readonly(&path).and_then(|file| file.metadata()) {
                        Ok(meta) => Ok(meta.is_file()),
                        Err(err)
                            if matches!(
                                err.kind(),
                                ErrorKind::NotFound
                                    | ErrorKind::NotADirectory
                                    | ErrorKind::IsADirectory
                                    | ErrorKind::InvalidInput
                            ) =>
                        {
                            Ok(false)
                        }
                        #[cfg(unix)]
                        Err(err) if err.raw_os_error() == Some(libc::ELOOP) => Ok(false),
                        #[cfg(windows)]
                        Err(err)
                            if err.kind() == ErrorKind::PermissionDenied
                                && std::fs::symlink_metadata(&path).is_ok_and(|meta| meta.is_dir()) =>
                        {
                            Ok(false)
                        }
                        Err(err) => match DiskError::from(to_file_error(err)) {
                            DiskError::InvalidPath => Ok(false),
                            error => Err(error),
                        },
                    }
                })
                .collect::<Result<Vec<_>>>()
        })
        .await?
    }

    async fn read_version_payload(
        &self,
        (volume_dir, file_path): (&Path, &Path),
        volume: &str,
        path: &str,
        version_id: &str,
        opts: ReadOptions,
        timed: bool,
    ) -> Result<LocalVersionRead> {
        if !opts.read_data {
            return self
                .read_raw(volume, volume_dir, file_path, false)
                .await
                .map(|(bytes, _)| LocalVersionRead::Metadata(bytes));
        }
        if file_path.as_os_str().is_empty() {
            return Err(DiskError::FileNotFound);
        }
        let io_permit = acquire_context_disk_io_permit().await.map_err(DiskError::Io)?;
        let meta_path = file_path.join(STORAGE_FORMAT_FILE);
        let bucket = volume.to_owned();
        let path = path.to_owned();
        let version_id = version_id.to_owned();
        let resolve = self.part_path_resolver();
        let raw = self
            .run_metadata_job(io_permit, move |root, cancelled| {
                let (data, _) = read_published_file(root, &meta_path, read_all_data_std)?;
                if data.is_empty() {
                    return Err(ReadAllError::Disk(DiskError::FileCorrupt));
                }
                let started = get_stage_timer_if_enabled(timed);
                let decoded = decode_local_version(data, &bucket, &path, &version_id, opts);
                let decode_timing = started.map(|start| (start, start.elapsed()));
                // Keep part errors separate. Only an absent xl.meta means a missing version.
                let mut part = None;
                let info = decoded.and_then(|mut fi| {
                    if cancelled() {
                        return Err(DiskError::other("metadata read worker cancelled".to_owned()));
                    }
                    if let Some(file) = legacy_prefetch_path(&mut fi, &path, |part| resolve(&bucket, part))? {
                        if cancelled() {
                            return Err(DiskError::other("metadata read worker cancelled".to_owned()));
                        }
                        let bytes = read_published_file(root, &file, read_all_data_std).map(|(data, _)| data);
                        part = Some((file, bytes));
                    }
                    Ok(fi)
                });
                Ok(LocalVersionRead::Payload(Box::new(VersionPayload {
                    info,
                    part,
                    decode_timing,
                })))
            })
            .await?;
        self.resolve_read_all_result(volume, volume_dir, raw).await
    }

    #[hotpath::measure(impl_type = "LocalDisk")]
    async fn read_all_data(&self, volume: &str, volume_dir: impl AsRef<Path>, file_path: impl AsRef<Path>) -> Result<Vec<u8>> {
        // TODO(backlog): add configurable timeout for read_all_data operations
        let (data, _) = self.read_all_data_with_dmtime(volume, volume_dir, file_path, None).await?;
        Ok(data)
    }

    async fn read_rollback_file(
        &self,
        volume: &str,
        volume_dir: &Path,
        backup_dir: &Path,
        name: &'static str,
    ) -> Result<Vec<u8>> {
        let path = backup_dir.join(name);
        #[cfg(target_os = "macos")]
        if path.as_os_str().len() > os::MACOS_PATH_LIMIT {
            let backup_dir = backup_dir.to_path_buf();
            #[cfg(any(test, feature = "test-util"))]
            let hook_path = path.clone();
            let raw = self
                .run_metadata_job(None, move |root, _| {
                    let opened = macos_rollback::open_readonly_child(&backup_dir, name, root);
                    #[cfg(any(test, feature = "test-util"))]
                    if opened.is_ok() {
                        os::prepared_publication_test_hooks::run(
                            os::prepared_publication_test_hooks::Stage::MetadataReadAfterOpen,
                            &hook_path,
                        );
                    }
                    let result = match opened {
                        Err(err) if err.raw_os_error() == Some(libc::ELOOP) => Err(ReadAllError::Disk(DiskError::InvalidPath)),
                        opened => read_all_data_std(opened),
                    };
                    #[cfg(any(test, feature = "test-util"))]
                    os::prepared_publication_test_hooks::run(
                        os::prepared_publication_test_hooks::Stage::MetadataReadAfterRead,
                        &hook_path,
                    );
                    result
                })
                .await?;
            let (bytes, _) = self.resolve_read_all_result(volume, volume_dir, raw).await?;
            return Ok(bytes);
        }
        self.read_all_data(volume, volume_dir, &path).await
    }

    fn part_path_resolver(&self) -> impl Fn(&str, &str) -> Result<PathBuf> + Send + use<> {
        let root = self.io_root().to_owned();
        #[cfg(target_os = "linux")]
        let mount_lease = self.mount_lease.clone();
        move |bucket, key| {
            let (bucket_path, path) = build_local_disk_object_path(&root, bucket, key);
            #[cfg(target_os = "linux")]
            check_local_disk_valid_object_path_at(&root, &mount_lease, &bucket_path, &path)?;
            #[cfg(not(target_os = "linux"))]
            check_local_disk_valid_object_path(&root, &bucket_path, &path)?;
            Ok(path)
        }
    }

    async fn read_part_metadata(&self, bucket: &str, volume_dir: &Path, path_str: &str) -> Result<ObjectPartInfo> {
        let io_permit = acquire_context_disk_io_permit().await.map_err(DiskError::Io)?;
        let path = Path::new(path_str);
        let num = path
            .file_name()
            .and_then(|v| v.to_str())
            .unwrap_or_default()
            .strip_prefix("part.")
            .and_then(|v| v.strip_suffix(".meta"))
            .and_then(|v| v.parse::<usize>().ok())
            .unwrap_or_default();
        let parent_str = path.parent().unwrap_or_else(|| Path::new("")).to_string_lossy();
        let data_key = path_join_buf(&[parent_str.as_ref(), &format!("part.{num}")]);
        let metadata_key = path_str.to_owned();
        let volume = bucket.to_owned();
        let resolve = self.part_path_resolver();
        // A part's existence check, metadata read and decode share one dispatch.
        // Keep open errors unmapped for the existing missing-volume fallback.
        let root = self.publication_root.clone();
        let result = spawn_blocking_with_disk_io_permit(io_permit, move || -> Result<_> {
            let part_error = |error: String| ObjectPartInfo {
                number: num,
                error: Some(error),
                ..Default::default()
            };
            let data_path = resolve(&volume, &data_key)?;
            if let Err(err) = std::fs::metadata(data_path) {
                if err.kind() == ErrorKind::NotFound {
                    let error = missing_part_data_error(std::fs::metadata(resolve(&volume, "")?));
                    return Ok(Ok(part_error(error.to_string())));
                }
                return Ok(Ok(part_error(err.to_string())));
            }
            // Invalid metadata paths remain request errors, but missing data wins
            // first, as it does in the serial reader.
            let metadata_path = resolve(&volume, &metadata_key)?;
            Ok(read_all_data_std(root.open_readonly(&metadata_path))
                .map(|(data, _)| ObjectPartInfo::unmarshal(&data).unwrap_or_else(|err| part_error(err.to_string()))))
        })
        .await;
        let result = match result {
            Ok(result) => self.resolve_read_all_result(bucket, volume_dir, result?).await,
            Err(err) => Err(DiskError::from(err)),
        };
        Ok(result.unwrap_or_else(|err| ObjectPartInfo {
            number: num,
            error: Some(err.to_string()),
            ..Default::default()
        }))
    }

    async fn read_listing_metadata(&self, volume: &str, object_name: &str) -> Result<ListingMetadataRead> {
        let mut batch = self
            .spawn_listing_metadata_batch(volume, vec![object_name.to_owned()], None)
            .await?;
        let raw = batch
            .rx
            .recv()
            .await
            .ok_or_else(|| DiskError::other("listing metadata batch closed unexpectedly"))?;
        self.resolve_read_all_result(volume, &batch.volume_dir, raw).await
    }

    async fn spawn_listing_metadata_batch(
        &self,
        volume: &str,
        object_names: Vec<String>,
        stall: Option<Duration>,
    ) -> Result<ListingMetadataBatch> {
        let io_permit = with_walk_stall_deadline(stall, acquire_context_disk_io_permit())
            .await?
            .map_err(DiskError::Io)?;
        let volume_dir = self.io_get_bucket_path(volume)?;
        let io_root = self.io_root().to_path_buf();
        #[cfg(target_os = "linux")]
        let mount_lease = self.mount_lease.clone();
        let volume_str = volume.to_owned();
        let root = self.publication_root.clone();
        let use_object_cache = dir_listing_cache::objects_enabled();
        let remaining = object_names.len();
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        drop(spawn_blocking_with_disk_io_permit(io_permit, move || {
            let mut stamper = ListingStamper::default();
            let mut read_entry = |object_dir: &Path| {
                let mut read = if use_object_cache {
                    read_listing_metadata_entry_cached(&root, object_dir, &mut stamper)
                } else {
                    read_listing_metadata_entry_std(&root, object_dir)
                }?;
                // A child published under an existing UUID need not change either
                // parent stamp. Recheck even on a cache hit, on this same I/O worker.
                if !read.data_dirs.is_empty() && !crate::bucket::utils::is_meta_bucketname(&volume_str) {
                    for index in (0..read.data_dirs.len()).rev() {
                        let dir = object_dir.join(read.data_dirs[index].to_string());
                        if listing_data_dir_has_candidate(&root, &dir, || tx.is_closed())
                            .map_err(|err| ReadAllError::Disk(to_file_error(err).into()))?
                        {
                            read.shared_data_dirs.push(read.data_dirs.swap_remove(index));
                            read.has_namespace_child_candidate = true;
                        }
                    }
                }
                Ok(read)
            };
            stream_listing_metadata_batch(&object_names, tx.clone(), |object_name| {
                let (bucket_path, object_dir) = build_local_disk_object_path(&io_root, &volume_str, object_name);
                #[cfg(target_os = "linux")]
                {
                    if let Err(err) = check_local_disk_object_path_components(&io_root, &bucket_path, &object_dir) {
                        return Err(ReadAllError::Disk(err));
                    }
                    match read_entry(&object_dir) {
                        Ok(read) => Ok(read),
                        Err(err) => {
                            if let Err(path_err) =
                                check_local_disk_valid_object_path_at(&io_root, &mount_lease, &bucket_path, &object_dir)
                            {
                                Err(ReadAllError::Disk(path_err))
                            } else {
                                Err(err)
                            }
                        }
                    }
                }
                #[cfg(not(target_os = "linux"))]
                {
                    match check_local_disk_valid_object_path(&io_root, &bucket_path, &object_dir) {
                        Ok(()) => read_entry(&object_dir),
                        Err(err) => Err(ReadAllError::Disk(err)),
                    }
                }
            });
        }));
        Ok(ListingMetadataBatch {
            volume_dir,
            rx,
            remaining,
        })
    }

    async fn resolve_read_all_result<T>(
        &self,
        volume: &str,
        volume_dir: &Path,
        result: core::result::Result<T, ReadAllError>,
    ) -> Result<T> {
        match result {
            Ok(value) => Ok(value),
            Err(ReadAllError::Disk(err)) => Err(err),
            Err(ReadAllError::Open(err)) => {
                if err.kind() == ErrorKind::NotFound
                    && !skip_access_checks(volume)
                    && let Err(access_err) = access(volume_dir).await
                    && access_err.kind() == ErrorKind::NotFound
                {
                    // An absent legacy MinIO volume is expected: startup migrations probe it.
                    let migrating_meta = volume == super::MIGRATING_META_BUCKET
                        || volume
                            .strip_prefix(super::MIGRATING_META_BUCKET)
                            .is_some_and(|rest| rest.starts_with('/'));
                    if !migrating_meta {
                        warn!(
                            event = EVENT_DISK_LOCAL_READ_VERSION_FALLBACK,
                            component = LOG_COMPONENT_ECSTORE,
                            subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
                            reason = "read_all_data_with_dmtime_volume_not_found",
                            error = ?access_err,
                            "Disk local read fallback failed"
                        );
                    }
                    return Err(DiskError::VolumeNotFound);
                }

                Err(to_file_error(err).into())
            }
        }
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn read_all_data_with_dmtime(
        &self,
        volume: &str,
        volume_dir: impl AsRef<Path>,
        file_path: impl AsRef<Path>,
        io_permit: Option<DiskIoPermit>,
    ) -> Result<(Vec<u8>, Option<OffsetDateTime>)> {
        // HP-12 item 1 (sub-change A): fold open + fstat + is_dir + try_reserve +
        // read_to_end into a single spawn_blocking dispatch. The closure mirrors
        // the previous async body one-to-one so the returned Result stays
        // byte-for-byte equivalent. Post-open errors are mapped to their final
        // DiskError inside the closure (metadata/read -> to_file_error; is_dir ->
        // FileNotFound; try_reserve -> Error::other) exactly as before. The raw
        // open error is carried out unmapped so the async side can preserve the
        // original NotFound -> access(volume_dir) -> VolumeNotFound fallback.
        //
        // Only the open() call can yield ErrorKind::NotFound here: once open
        // succeeds the fd is valid, so fstat/read never return ENOENT. Hence
        // gating the volume fallback on the open error alone is equivalent to
        // the original code, where the fallback lived solely in the open match arm.
        let res = self
            .run_metadata_read(io_permit, file_path.as_ref().to_path_buf(), read_all_data_std)
            .await?;

        let (bytes, modtime) = self.resolve_read_all_result(volume, volume_dir.as_ref(), res).await?;

        Ok((bytes, modtime))
    }

    async fn write_missing_delete_markers(
        &self,
        volume: &str,
        path: &str,
        markers: &[FileInfo],
        object_dir: &Path,
        opts: &DeleteOptions,
        namespace_owner: Option<Arc<dyn Send + Sync>>,
    ) -> Result<()> {
        let rollback_dir = opts.old_data_dir;
        let incarnation = opts.delete_recovery_bucket_incarnation;
        let xl_path = object_dir.join(STORAGE_FORMAT_FILE);
        // An independent child key owns this directory. Reject before creating
        // recovery evidence that could otherwise make a harmless prefix unhealable.
        match fs::symlink_metadata(&xl_path).await {
            Ok(metadata) if metadata.is_dir() => return Err(DiskError::IsNotRegular),
            Ok(_) => {}
            Err(err) if err.kind() == ErrorKind::NotFound => {}
            Err(err) => return Err(to_file_error(err).into()),
        }
        for marker in markers {
            marker.validate_for_metadata_read()?;
        }
        let mut recovery_target = None;
        if let Some(rollback_dir) = rollback_dir {
            if opts.recoverable_delete {
                recovery_target = self
                    .prepare_delete_recovery(
                        volume,
                        path,
                        None,
                        markers,
                        None,
                        delete_recovery::DeletePreparationContext {
                            transaction: rollback_dir,
                            bucket_incarnation: incarnation,
                            namespace_owner: namespace_owner.clone(),
                        },
                    )
                    .await?;
            } else {
                write_delete_rollback_file(
                    &self.publication_root,
                    volume,
                    object_dir,
                    rollback_dir,
                    DELETE_MARKER_ROLLBACK_FILE,
                    &[],
                    namespace_owner.clone(),
                )
                .await?;
            }
        }
        let committed = async {
            let target = match (recovery_target, markers) {
                (Some(target), _) => target,
                (None, [marker]) => {
                    return self
                        .write_metadata_with_namespace_owner(volume, path, marker.clone(), namespace_owner.clone())
                        .await;
                }
                (None, _) => {
                    let mut meta = FileMeta::new();
                    for marker in markers {
                        meta.add_version(marker.clone())?;
                    }
                    meta.marshal_msg()?
                }
            };
            self.write_all_meta_with_namespace_owner(
                volume,
                &format!("{path}/{STORAGE_FORMAT_FILE}"),
                target.into(),
                true,
                namespace_owner.clone(),
            )
            .await
        }
        .await;
        if let Err(err) = committed {
            if let Some(rollback_dir) = rollback_dir
                && let Err(restore_err) = restore_delete_rollback_with_namespace_owner(
                    volume,
                    object_dir,
                    &xl_path,
                    rollback_dir,
                    &self.publication_root,
                    namespace_owner,
                )
                .await
            {
                warn!(
                    event = EVENT_DISK_LOCAL_DELETE_ROLLBACK_FAILED,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
                    result = "failed",
                    volume,
                    path,
                    rollback_dir = %rollback_dir,
                    error = ?restore_err,
                    "Disk local delete rollback failed"
                );
            }
            return Err(err);
        }
        if let Some(transaction) = rollback_dir {
            self.delete_recovery_barrier(volume, path, transaction, "APPLIED").await?;
        }
        Ok(())
    }

    #[cfg(test)]
    async fn delete_versions_internal(
        &self,
        volume: &str,
        path: &str,
        fis: &[FileInfo],
        opts: &DeleteOptions,
        namespace_owner: Option<Arc<dyn Send + Sync>>,
    ) -> Result<()> {
        self.delete_versions_guarded_internal(volume, path, fis, opts, namespace_owner, None)
            .await
    }

    async fn delete_versions_guarded_internal(
        &self,
        volume: &str,
        path: &str,
        fis: &[FileInfo],
        opts: &DeleteOptions,
        namespace_owner: Option<Arc<dyn Send + Sync>>,
        preparation: Option<DeleteBatchPreparation<'_>>,
    ) -> Result<()> {
        pool_meta_native::reject_noncanonical_object(&self.root, volume, path)?;
        let object_path = self.get_object_path(volume, path)?;
        // Keep the exact handles acquired in metadata -> volume -> namespace
        // order for the prepare receipt, just as in the single-key path.
        let namespace_owner = self.protect_data_dir_parents(volume, &object_path, namespace_owner).await;
        let metadata_lock = os::lookup_metadata_mutation_lock(&object_path);
        let mut namespace_owner: Option<Arc<dyn Send + Sync>> =
            Some(os::acquire_metadata_mutation_lease_with_lock(&metadata_lock, namespace_owner).await?);
        let volume_lock = (opts.recoverable_delete || (opts.undo_write && opts.undo_delete))
            .then(|| os::disk_volume_mutation_lock(&self.root, volume));
        if let Some(lock) = &volume_lock {
            let volume_guard = Arc::clone(lock).read_owned().await;
            namespace_owner = Some(Arc::new((namespace_owner, volume_guard)));
        }
        let (volume_dir, xlpath) =
            self.io_get_bucket_and_object_path(volume, format!("{path}/{STORAGE_FORMAT_FILE}").as_str())?;
        let object_dir = xlpath
            .parent()
            .ok_or_else(|| DiskError::other("missing object metadata parent"))?;

        if pool_meta_native::is_object(&self.root, volume, path) {
            let [fi] = fis else {
                return Err(DiskError::ConditionalDeleteConflict);
            };
            self.check_pool_meta_undo(&mut fi.clone(), opts, object_dir).await?;
        } else if opts.undo_write && express_checkpoint::is_checkpoint(volume, path) {
            let [fi] = fis else {
                return Err(DiskError::ConditionalDeleteConflict);
            };
            self.check_directory_checkpoint(object_dir, &mut fi.clone(), Some(opts))
                .await?;
        }

        if let Some(rollback_dir) = opts.old_data_dir
            && opts.undo_write
        {
            if opts.undo_delete {
                if self
                    .rollback_prepared_delete(volume, path, rollback_dir, namespace_owner.clone())
                    .await?
                {
                    return Ok(());
                }
                return restore_delete_rollback_with_namespace_owner(
                    volume,
                    object_dir,
                    &xlpath,
                    rollback_dir,
                    &self.publication_root,
                    namespace_owner.clone(),
                )
                .await;
            }

            return restore_metadata_backup_with_namespace_owner(
                object_dir,
                &xlpath,
                rollback_dir,
                &self.publication_root,
                namespace_owner.clone(),
            )
            .await;
        }

        // Reuse DeleteObject's preparation and receipt for one version per
        // key. Guarded deletes must compare the generation before staging.
        let (expected_current, batch_width) = match preparation {
            Some(DeleteBatchPreparation::Guarded(expected)) => (Some(expected), 1),
            Some(DeleteBatchPreparation::Parallel(width)) => (None, width),
            None => (None, 1),
        };
        if expected_current.is_none()
            && opts.recoverable_delete
            && let [fi] = fis
            && let Some(rollback_dir) = opts.old_data_dir
        {
            // For canonical keys the checked xl.meta parent is the object
            // directory. Keep the original normalization path for aliases.
            #[cfg(unix)]
            let paths = if is_clean_relative_segment(volume) && is_clean_relative_segment(path) {
                check_path_length(object_dir.to_string_lossy().as_ref())?;
                Some(delete_recovery::PrevalidatedDeleteContext {
                    bucket_path: volume_dir.clone(),
                    file_path: object_dir.to_owned(),
                    #[cfg(target_os = "linux")]
                    preopened_dir: validate_and_open_local_disk_object_dir_at(self.io_root(), &self.mount_lease, object_dir)?,
                    #[cfg(not(target_os = "linux"))]
                    preopened_dir: delete_recovery::PreopenedDeleteDir::Unopened,
                    metadata_lock,
                    volume_lock,
                })
            } else {
                None
            };
            #[cfg(not(unix))]
            let paths = None;
            if self
                .try_fused_recoverable_delete_version_with_paths(
                    volume,
                    path,
                    fi,
                    opts,
                    rollback_dir,
                    namespace_owner.clone(),
                    paths,
                    batch_width,
                )
                .await?
                .is_some()
            {
                return Ok(());
            }
        }

        let (data, _) = match self
            .read_all_data_with_dmtime(volume, volume_dir.as_path(), &xlpath, None)
            .await
        {
            Ok(data) => data,
            Err(DiskError::FileNotFound) => {
                if expected_current.is_some_and(|expected| *expected != CurrentDeleteGeneration::Absent) {
                    return Err(DiskError::ConditionalDeleteConflict);
                }
                self.finish_internal_delete_residue(volume, path, namespace_owner.clone())
                    .await;
                // `deleted` alone can be an explicit marker purge; only
                // `mark_deleted` may create metadata that was not present.
                let markers: Vec<_> = fis.iter().filter(|fi| fi.deleted && fi.mark_deleted).cloned().collect();
                if markers.is_empty() {
                    return Err(DiskError::FileNotFound);
                }
                return self
                    .write_missing_delete_markers(volume, path, &markers, object_dir, opts, namespace_owner.clone())
                    .await;
            }
            Err(err) => return Err(err),
        };

        if data.is_empty() {
            return Err(DiskError::FileNotFound);
        }

        let mut fm = FileMeta::default();

        fm.unmarshal_msg(&data)?;
        if let Some(expected) = expected_current {
            let actual = match fm.into_fileinfo(volume, path, "", false, false, false) {
                Ok(fi) => CurrentDeleteGeneration::from_file_info(&fi)?,
                Err(rustfs_filemeta::Error::FileNotFound) => CurrentDeleteGeneration::Absent,
                Err(error) => return Err(error.into()),
            };
            // Metadata mutation ownership is held from this comparison through
            // recovery preparation and publication, so a stale request cannot
            // stage a replacement generation for deletion.
            if &actual != expected {
                return Err(DiskError::ConditionalDeleteConflict);
            }
        }
        let data_dirs = fm.delete_versions(fis)?;
        let rollback_dir = opts.old_data_dir;
        let mut reserved_version_delete = false;
        let mut recovery_target = None;
        if let Some(rollback_dir) = rollback_dir {
            if opts.recoverable_delete {
                recovery_target = self
                    .prepare_delete_recovery(
                        volume,
                        path,
                        Some(data),
                        fis,
                        None,
                        delete_recovery::DeletePreparationContext {
                            transaction: rollback_dir,
                            bucket_incarnation: opts.delete_recovery_bucket_incarnation,
                            namespace_owner: namespace_owner.clone(),
                        },
                    )
                    .await?;
            } else {
                write_delete_rollback_file(
                    &self.publication_root,
                    volume,
                    object_dir,
                    rollback_dir,
                    STORAGE_FORMAT_FILE_BACKUP,
                    &data,
                    namespace_owner.clone(),
                )
                .await?;
            }
        }

        for dir in data_dirs.into_iter().flatten() {
            #[cfg(target_os = "macos")]
            let dir_path_res = self.io_get_macos_long_data_dir_path(volume, format!("{path}/{dir}").as_str(), None);
            #[cfg(not(target_os = "macos"))]
            let dir_path_res = self.io_get_object_path(volume, format!("{path}/{dir}").as_str());
            let dir_path = match dir_path_res {
                Ok(dir_path) => dir_path,
                Err(err) => {
                    if reserved_version_delete && let Some(rollback_dir) = rollback_dir {
                        return Err(self
                            .abort_reserved_version_delete_with_failure(
                                object_dir,
                                rollback_dir,
                                volume,
                                path,
                                DeleteRollbackFailure {
                                    stage: "delete_versions_data_path",
                                    error: err,
                                    namespace_owner: namespace_owner.clone(),
                                },
                            )
                            .await);
                    }
                    return Err(restore_delete_rollback_after_error(
                        object_dir,
                        &xlpath,
                        rollback_dir,
                        volume,
                        path,
                        DeleteRollbackFailure {
                            stage: "delete_versions_data_path",
                            error: err,
                            namespace_owner: namespace_owner.clone(),
                        },
                        &self.publication_root,
                    )
                    .await);
                }
            };
            if let Some(rollback_dir) = rollback_dir
                && (!os::rename_source_is_missing(&dir_path, &self.publication_root)
                    || should_fail_after_delete_data_staged(path))
            {
                let rollback_path = object_dir.join(rollback_dir.to_string());
                // A namespace mutation of the object directory, like the
                // single-version path: listings must not keep its old read.
                #[cfg(target_os = "macos")]
                let mkdir_res = if rollback_path.as_os_str().len() > os::MACOS_PATH_LIMIT {
                    macos_rollback::create_rollback_dir(&rollback_path, &self.publication_root, namespace_owner.clone())
                        .await
                        .map_err(macos_rollback::map_io_error)
                } else {
                    os::create_dir_all_with_namespace_owner(&rollback_path, namespace_owner.clone())
                        .await
                        .map_err(|err| to_file_error(err).into())
                };
                #[cfg(not(target_os = "macos"))]
                let mkdir_res = os::create_dir_all_with_namespace_owner(&rollback_path, namespace_owner.clone())
                    .await
                    .map_err(|err| to_file_error(err).into());
                if let Err(err) = mkdir_res {
                    if reserved_version_delete {
                        return Err(self
                            .abort_reserved_version_delete_with_failure(
                                object_dir,
                                rollback_dir,
                                volume,
                                path,
                                DeleteRollbackFailure {
                                    stage: "delete_versions_rollback_dir",
                                    error: err,
                                    namespace_owner: namespace_owner.clone(),
                                },
                            )
                            .await);
                    }
                    return Err(restore_delete_rollback_after_error(
                        object_dir,
                        &xlpath,
                        Some(rollback_dir),
                        volume,
                        path,
                        DeleteRollbackFailure {
                            stage: "delete_versions_rollback_dir",
                            error: err,
                            namespace_owner: namespace_owner.clone(),
                        },
                        &self.publication_root,
                    )
                    .await);
                }
                let reserved = match self
                    .reserve_version_delete_with_namespace_owner(volume, path, dir, rollback_dir, namespace_owner.clone())
                    .await
                {
                    Ok(reserved) => reserved,
                    Err(err) => {
                        return Err(self
                            .abort_reserved_version_delete_with_failure(
                                object_dir,
                                rollback_dir,
                                volume,
                                path,
                                DeleteRollbackFailure {
                                    stage: "delete_versions_reserve_data",
                                    error: err,
                                    namespace_owner: namespace_owner.clone(),
                                },
                            )
                            .await);
                    }
                };
                reserved_version_delete |= reserved;
                let rollback_data_path = rollback_path.join(dir.to_string());
                if !reserved
                    && let Err(err) = os::rename_all_ignore_missing_source_with_owner(
                        &dir_path,
                        &rollback_data_path,
                        &rollback_path,
                        &self.publication_root,
                        namespace_owner.clone(),
                    )
                    .await
                {
                    return Err(restore_delete_rollback_after_error(
                        object_dir,
                        &xlpath,
                        Some(rollback_dir),
                        volume,
                        path,
                        DeleteRollbackFailure {
                            stage: "delete_versions_stage_data",
                            error: err,
                            namespace_owner: namespace_owner.clone(),
                        },
                        &self.publication_root,
                    )
                    .await);
                }
                if should_fail_after_delete_data_staged(path) {
                    if reserved_version_delete {
                        return Err(self
                            .abort_reserved_version_delete_with_failure(
                                object_dir,
                                rollback_dir,
                                volume,
                                path,
                                DeleteRollbackFailure {
                                    stage: "delete_versions_test_after_stage",
                                    error: DiskError::Unexpected,
                                    namespace_owner: namespace_owner.clone(),
                                },
                            )
                            .await);
                    }
                    return Err(restore_delete_rollback_after_error(
                        object_dir,
                        &xlpath,
                        Some(rollback_dir),
                        volume,
                        path,
                        DeleteRollbackFailure {
                            stage: "delete_versions_test_after_stage",
                            error: DiskError::Unexpected,
                            namespace_owner: namespace_owner.clone(),
                        },
                        &self.publication_root,
                    )
                    .await);
                }
            } else if let Err(err) = self
                .remove_user_data_dir(volume, &dir_path, None, namespace_owner.clone())
                .await
                && !(err == DiskError::FileNotFound || err == DiskError::VolumeNotFound)
            {
                return Err(err);
            };

            // The version's data dir was staged or trashed; drop any cached
            // io_uring descriptors under it so a deleted `part.N` cannot keep
            // answering reads (rustfs/backlog#1175).
            self.io_backend.invalidate_cached_fds_under(volume, &format!("{path}/{dir}"));
        }

        // Remove xl.meta when no versions remain
        if fm.versions.is_empty() {
            let delete_base = if rollback_dir.is_some() {
                object_dir
            } else {
                volume_dir.as_path()
            };
            if let Err(err) = self
                .delete_file_with_namespace_owner(delete_base, &xlpath, true, false, namespace_owner.clone(), None)
                .await
            {
                if reserved_version_delete && let Some(rollback_dir) = rollback_dir {
                    return Err(self
                        .abort_reserved_version_delete_with_failure(
                            object_dir,
                            rollback_dir,
                            volume,
                            path,
                            DeleteRollbackFailure {
                                stage: "delete_versions_commit_delete",
                                error: err,
                                namespace_owner: namespace_owner.clone(),
                            },
                        )
                        .await);
                }
                return Err(restore_delete_rollback_after_error(
                    object_dir,
                    &xlpath,
                    rollback_dir,
                    volume,
                    path,
                    DeleteRollbackFailure {
                        stage: "delete_versions_commit_delete",
                        error: err,
                        namespace_owner: namespace_owner.clone(),
                    },
                    &self.publication_root,
                )
                .await);
            }
            if let Some(transaction) = rollback_dir {
                self.delete_recovery_barrier(volume, path, transaction, "APPLIED").await?;
            }
            if reserved_version_delete
                && let Some(rollback_dir) = rollback_dir
                && let Err(err) = self
                    .commit_reserved_version_delete_with_namespace_owner(volume, path, rollback_dir, namespace_owner.clone())
                    .await
            {
                return Err(self
                    .abort_reserved_version_delete_with_failure(
                        object_dir,
                        rollback_dir,
                        volume,
                        path,
                        DeleteRollbackFailure {
                            stage: "delete_versions_commit_intent",
                            error: err,
                            namespace_owner: namespace_owner.clone(),
                        },
                    )
                    .await);
            }
            if should_fail_after_delete_commit(self.root.as_path(), path) {
                return Err(DiskError::Unexpected);
            }
            return Ok(());
        }

        // Update xl.meta atomically: a concurrent reader or crash mid-write must
        // never observe a truncated xl.meta for versions that were not deleted.
        let buf = match recovery_target.map(Ok).unwrap_or_else(|| fm.marshal_msg()) {
            Ok(buf) => buf,
            Err(err) => {
                let err: DiskError = err.into();
                if reserved_version_delete && let Some(rollback_dir) = rollback_dir {
                    return Err(self
                        .abort_reserved_version_delete_with_failure(
                            object_dir,
                            rollback_dir,
                            volume,
                            path,
                            DeleteRollbackFailure {
                                stage: "delete_versions_metadata_encode",
                                error: err,
                                namespace_owner: namespace_owner.clone(),
                            },
                        )
                        .await);
                }
                return Err(restore_delete_rollback_after_error(
                    object_dir,
                    &xlpath,
                    rollback_dir,
                    volume,
                    path,
                    DeleteRollbackFailure {
                        stage: "delete_versions_metadata_encode",
                        error: err,
                        namespace_owner: namespace_owner.clone(),
                    },
                    &self.publication_root,
                )
                .await);
            }
        };

        if let Err(err) = self
            .write_all_meta_with_namespace_owner(
                volume,
                format!("{path}/{STORAGE_FORMAT_FILE}").as_str(),
                buf.into(),
                true,
                namespace_owner.clone(),
            )
            .await
        {
            if reserved_version_delete && let Some(rollback_dir) = rollback_dir {
                return Err(self
                    .abort_reserved_version_delete_with_failure(
                        object_dir,
                        rollback_dir,
                        volume,
                        path,
                        DeleteRollbackFailure {
                            stage: "delete_versions_commit_write",
                            error: err,
                            namespace_owner: namespace_owner.clone(),
                        },
                    )
                    .await);
            }
            return Err(restore_delete_rollback_after_error(
                object_dir,
                &xlpath,
                rollback_dir,
                volume,
                path,
                DeleteRollbackFailure {
                    stage: "delete_versions_commit_write",
                    error: err,
                    namespace_owner: namespace_owner.clone(),
                },
                &self.publication_root,
            )
            .await);
        }

        if let Some(transaction) = rollback_dir {
            self.delete_recovery_barrier(volume, path, transaction, "APPLIED").await?;
        }

        if reserved_version_delete
            && let Some(rollback_dir) = rollback_dir
            && let Err(err) = self
                .commit_reserved_version_delete_with_namespace_owner(volume, path, rollback_dir, namespace_owner.clone())
                .await
        {
            return Err(self
                .abort_reserved_version_delete_with_failure(
                    object_dir,
                    rollback_dir,
                    volume,
                    path,
                    DeleteRollbackFailure {
                        stage: "delete_versions_commit_intent",
                        error: err,
                        namespace_owner: namespace_owner.clone(),
                    },
                )
                .await);
        }

        if should_fail_after_delete_commit(self.root.as_path(), path) {
            return Err(DiskError::Unexpected);
        }

        Ok(())
    }

    async fn reconcile_transition_state_metadata(
        &self,
        volume: &str,
        object: &str,
        version_id: Option<Uuid>,
        condition: &super::TransitionStateReconcileCondition,
        namespace_owner: Option<Arc<dyn Send + Sync>>,
        authority: Arc<crate::bucket::lifecycle::legacy_transition_state_reconcile::TransitionStateReconcileAuthority>,
    ) -> Result<()> {
        condition.target.validate()?;
        if !authority.is_current()
            || [
                condition.expected_metadata_digest.as_str(),
                condition.unchanged_metadata_digest.as_str(),
            ]
            .iter()
            .any(|digest| {
                digest.len() != 64
                    || !digest
                        .bytes()
                        .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
            })
        {
            return Err(DiskError::OutdatedXLMeta);
        }
        let metadata_path = format!("{object}/{STORAGE_FORMAT_FILE}");
        let original = self.read_all(volume, &metadata_path).await?;
        let original_digest = rustfs_utils::crypto::hex(<sha2::Sha256 as sha2::Digest>::digest(&original));
        let mut metadata = FileMeta::load(&original)?;
        let (_, selected) = metadata.find_version(version_id)?;
        if selected.into_fileinfo(volume, object, true)?.transition_tier != condition.tier {
            return Err(DiskError::OutdatedXLMeta);
        }
        let generation = metadata.transition_reconcile_generation(version_id)?;
        if rustfs_utils::crypto::hex(<sha2::Sha256 as sha2::Digest>::digest(&generation)) != condition.unchanged_metadata_digest {
            return Err(DiskError::OutdatedXLMeta);
        }
        let changed = metadata.reconcile_transition_state(version_id, &condition.target)?;
        if !changed {
            return Ok(());
        }
        if condition.verify_only || original_digest != condition.expected_metadata_digest {
            return Err(DiskError::OutdatedXLMeta);
        }
        // fsync_dir_std is a no-op outside Unix, so those platforms cannot
        // yet prove this repair's durable publication requirement.
        if !cfg!(unix) || !effective_durability(volume).fully_syncs_commit_target() {
            return Err(DiskError::other(
                "transition reconciliation requires Unix directory sync and enabled bucket metadata durability",
            ));
        }
        // An outstanding rollback can still restore an older whole xl.meta.
        // Its preparation and execution share this mutation domain; refuse
        // repair until that transaction has settled and removed its backup.
        let mut entries = fs::read_dir(self.io_get_object_path(volume, object)?)
            .await
            .map_err(to_file_error)?;
        let mut remaining = 4096usize;
        while let Some(entry) = entries.next_entry().await.map_err(to_file_error)? {
            remaining = remaining.checked_sub(1).ok_or(DiskError::OutdatedXLMeta)?;
            if Uuid::parse_str(&entry.file_name().to_string_lossy()).is_err() {
                continue;
            }
            for marker in [STORAGE_FORMAT_FILE_BACKUP, DELETE_MARKER_ROLLBACK_FILE] {
                if fs::try_exists(entry.path().join(marker)).await.map_err(to_file_error)? {
                    return Err(DiskError::OutdatedXLMeta);
                }
            }
        }
        let replacement = metadata.marshal_msg()?;
        let tmp_volume = self.io_get_bucket_path(RUSTFS_META_TMP_BUCKET)?;
        let tmp_file = self.io_get_object_path(RUSTFS_META_TMP_BUCKET, &Uuid::new_v4().to_string())?;
        // Admission above requires metadata durability. Keep rename and its
        // directory sync in the same owned executor even after cancellation.
        self.write_all_internal(&tmp_file, replacement.into(), SyncMode::FileOnly, &tmp_volume)
            .await?;
        if crash_inject::should_crash_at(CrashPoint::MetaWriteAfterTmpBeforeRename, &metadata_path) {
            return Err(DiskError::Unexpected);
        }
        os::rename_reconciled_metadata(
            tmp_file,
            self.io_get_object_path(volume, &metadata_path)?,
            self.io_get_bucket_path(volume)?,
            self.publication_root.clone(),
            namespace_owner.clone(),
            authority,
        )
        .await?;
        // Keep the same mutation lease through strong readback. Response loss
        // leaves a monotonic subset for the coordinator's exact-copy retry.
        let committed = self.read_all(volume, &metadata_path).await?;
        let mut committed = FileMeta::load(&committed)?;
        if committed.reconcile_transition_state(version_id, &condition.target)?
            || committed.transition_reconcile_generation(version_id)? != generation
        {
            return Err(DiskError::OutdatedXLMeta);
        }
        Ok(())
    }

    #[cfg(test)]
    async fn write_all_meta(&self, volume: &str, path: &str, buf: &[u8], sync: bool) -> Result<()> {
        self.write_all_meta_with_namespace_owner(volume, path, Bytes::copy_from_slice(buf), sync, None)
            .await
    }

    async fn write_all_meta_with_namespace_owner(
        &self,
        volume: &str,
        path: &str,
        buf: Bytes,
        sync: bool,
        namespace_owner: Option<Arc<dyn Send + Sync>>,
    ) -> Result<()> {
        let admission = self.multipart_source_admission(volume, path, true, false)?;
        self.write_all_meta_with_source_admission(volume, path, buf, sync, namespace_owner, admission)
            .await
    }

    async fn write_all_meta_with_source_admission(
        &self,
        volume: &str,
        path: &str,
        buf: Bytes,
        sync: bool,
        namespace_owner: Option<Arc<dyn Send + Sync>>,
        admission: Option<multipart_staging::MultipartSourceAdmission>,
    ) -> Result<()> {
        self.write_all_meta_with_source_admission_and_paths(volume, path, buf, sync, namespace_owner, admission, None, false)
            .await
            .map(|_| ())
    }

    #[allow(clippy::too_many_arguments)]
    async fn write_all_meta_with_source_admission_and_paths(
        &self,
        volume: &str,
        path: &str,
        buf: Bytes,
        sync: bool,
        namespace_owner: Option<Arc<dyn Send + Sync>>,
        admission: Option<multipart_staging::MultipartSourceAdmission>,
        prevalidated_dst: Option<(PathBuf, PathBuf)>,
        capture_initial_stamp: bool,
    ) -> Result<Option<multipart_source_state::FileStamp>> {
        multipart_staging::reject_reserved_anchor(path)?;
        let fuse_with_admission = admission.is_some() && !crash_inject::is_armed(CrashPoint::MetaWriteAfterTmpBeforeRename, path);
        // Held until the staging root is published, by the filesystem work
        // itself, so a concurrent listing cannot prune the marker in between.
        let mut index_pin = None;
        let prepared_index = if volume == RUSTFS_META_MULTIPART_BUCKET {
            if fuse_with_admission {
                self.multipart_index.prepare_record_head(path, &buf).await
            } else {
                if let Some(ref admission) = admission {
                    admission.validate().map_err(to_file_error)?;
                }
                index_pin = self.multipart_index.record_head(path, &buf).await?;
                None
            }
        } else {
            None
        };
        let (volume_dir, file_path) = match prevalidated_dst {
            Some(paths) => paths,
            None => self.io_get_bucket_and_object_path(volume, path)?,
        };
        check_path_length(file_path.to_string_lossy().as_ref())?;

        let (tmp_volume_dir, tmp_file_path) =
            self.io_get_bucket_and_object_path(RUSTFS_META_TMP_BUCKET, Uuid::new_v4().to_string().as_str())?;

        let durability = effective_durability(volume);

        let sync_file = sync && durability.syncs_metadata_files();
        let sync_directory = sync && durability.syncs_commit_directories();
        let uses_sync_lane = sync_file || sync_directory;
        if let Some(ref admission) = admission
            && !admission.is_initial()
        {
            multipart_source_state::invalidate_active_multipart_source_head(admission.source());
        }
        if fuse_with_admission {
            let precondition = admission.as_ref().map(|a| a.precondition());
            let root = self.publication_root.clone();
            let lease = os::acquire_namespace_mutation_lease_with_owner(&file_path, namespace_owner).await;
            let precomputed_stamp = os::run_blocking_namespace_operation_with_sync(lease, uses_sync_lane, move || {
                if let Some(check) = precondition.as_deref() {
                    check()?;
                }
                let _index_pin = prepared_index.map(|record| record.run_std()).transpose()?;
                #[cfg(test)]
                if let Some(pin) = &_index_pin {
                    pin.pause_for_test();
                }
                super::fs::create_dir_all_std(&tmp_volume_dir)?;
                #[cfg(test)]
                run_owned_file_before_open(&tmp_file_path);
                let mut file = root.create_truncate(&tmp_file_path)?;
                std::io::Write::write_all(&mut file, buf.as_ref())?;
                if sync_file {
                    file.sync_data()?;
                }
                #[cfg(all(unix, any(test, feature = "test-util"), not(windows)))]
                let hooks_active = os::prepared_publication_test_hooks::has_any_hooks();
                #[cfg(not(all(unix, any(test, feature = "test-util"), not(windows))))]
                let hooks_active = false;
                #[cfg(unix)]
                let stamp = (capture_initial_stamp && !hooks_active)
                    .then(|| multipart_source_state::FileStamp::from_file(&file))
                    .flatten();
                #[cfg(not(unix))]
                let stamp = {
                    let _ = (capture_initial_stamp, hooks_active);
                    None
                };
                drop(file);
                os::rename_all_with_precondition_and_parent_sync_std(
                    &tmp_file_path,
                    &file_path,
                    &volume_dir,
                    &root,
                    precondition.as_deref(),
                    sync_directory,
                )?;
                Ok(stamp)
            })
            .await
            .map_err(to_file_error)?;
            return Ok(precomputed_stamp);
        }

        // The tmp file is renamed to its final location right below, so only
        // its contents must be durable here (SyncMode::FileOnly): the rename
        // drops the tmp directory entry, and the destination parent directory
        // is fsynced after the rename when the selected durability tier
        // requires namespace persistence.
        let tmp_sync = if sync_file { SyncMode::FileOnly } else { SyncMode::None };
        self.write_all_internal(&tmp_file_path, buf, tmp_sync, &tmp_volume_dir)
            .await?;

        // Crash-consistency injection: hard power loss after the replacement
        // xl.meta is staged in the tmp bucket but before the atomic rename that
        // publishes it. The destination xl.meta is untouched, so a crash here
        // must leave the object's metadata byte-for-byte the old version
        // (rustfs/backlog#864); the staged tmp file is a harmless orphan swept by
        // tmp-bucket GC. Compiles to a no-op outside `#[cfg(test)]`.
        if crash_inject::should_crash_at(CrashPoint::MetaWriteAfterTmpBeforeRename, path) {
            return Err(DiskError::Unexpected);
        }

        let publication_owner: Option<Arc<dyn Send + Sync>> = match index_pin {
            Some(pin) => Some(Arc::new((namespace_owner.clone(), pin))),
            None => namespace_owner.clone(),
        };
        os::rename_all_with_precondition_and_parent_sync(
            &tmp_file_path,
            &file_path,
            &volume_dir,
            &self.publication_root,
            publication_owner,
            admission.as_ref().map(|admission| admission.precondition()),
            admission.is_some() && sync_directory,
        )
        .await?;

        if sync
            && admission.is_none()
            && sync_directory
            && let Some(parent) = file_path.parent()
        {
            os::fsync_dir_with_owner(parent, namespace_owner)
                .await
                .map_err(to_file_error)?;
        }

        Ok(None)
    }

    // write_all_public for trail
    async fn write_all_public(&self, volume: &str, path: &str, data: Bytes) -> Result<()> {
        multipart_staging::reject_native_control_write(&self.root, self.io_root(), volume, path)?;
        multipart_staging::reject_reserved_anchor(path)?;
        pool_meta_native::reject_raw_path(&self.root, volume, path)?;
        multipart_staging::reject_noncanonical_scope(&self.root, self.io_root(), volume, path)?;
        if volume == RUSTFS_META_MULTIPART_BUCKET {
            let owner = self.multipart_source_owner(volume, path, true, false, None).await?;
            return self
                .write_all_meta_with_namespace_owner(volume, path, data, true, owner)
                .await;
        }
        if volume == RUSTFS_META_BUCKET && path == super::FORMAT_CONFIG_FILE {
            let mut format_info = self.format_info.write().await;
            format_info.data.clone_from(&data);
            format_info.slot_cohort = None;
        }

        let volume_dir = self.io_get_bucket_path(volume)?;

        // Files written here (format.json, ...) stay where they land — no
        // rename follows — so the new directory entry must be fsynced too.
        // System-critical volumes are pinned to strict by effective_durability;
        // A consumed shutdown receipt must never survive a later writer crash,
        // including when data-shard syncing is disabled.
        let sync = if volume == RUSTFS_META_BUCKET && path == super::UNCLEAN_SHUTDOWN_MARKER_PATH {
            SyncMode::FileAndDir
        } else {
            effective_durability(volume).metadata_sync_mode()
        };
        self.write_all_private(volume, path, data, sync, &volume_dir).await?;

        Ok(())
    }

    // write_all_private with check_path_length
    #[tracing::instrument(level = "trace", skip_all)]
    async fn write_all_private(&self, volume: &str, path: &str, buf: Bytes, sync: SyncMode, skip_parent: &Path) -> Result<()> {
        if volume == RUSTFS_META_BUCKET {
            crate::bucket::metadata_sys::maybe_bump_local_meta_mutation_gen_for_path(volume, path);
        }
        let file_path = self.io_get_object_path(volume, path)?;
        check_path_length(file_path.to_string_lossy().as_ref())?;

        self.io_backend.invalidate_cached_fd(volume, path).await;
        let res = self.write_all_internal(&file_path, buf, sync, skip_parent).await;
        self.io_backend.invalidate_cached_fd(volume, path).await;
        res
    }
    // write_all_internal do write file.
    // Executes the given SyncMode verbatim: durability policy (tier gating,
    // system-critical pinning) is resolved by callers via effective_durability.
    async fn write_all_internal(&self, file_path: &Path, data: Bytes, sync: SyncMode, skip_parent: &Path) -> Result<()> {
        let relative = file_path
            .strip_prefix(self.io_root())
            .or_else(|_| file_path.strip_prefix(&self.root));
        let bucket = relative
            .ok()
            .and_then(|path| path.components().next())
            .and_then(|component| component.as_os_str().to_str())
            .unwrap_or("");
        let usage_owner = self.usage_watch_binding.owner(bucket, None);
        let skip_parent = if skip_parent.as_os_str().is_empty() {
            self.io_root()
        } else {
            skip_parent
        };

        let path = file_path.to_path_buf();
        os::record_native_publication(&path);
        let create_parent = if let Some(parent) = path.parent()
            && parent != skip_parent
        {
            os::check_path_length(parent.to_string_lossy().as_ref())?;
            !(!skip_parent.as_os_str().is_empty() && skip_parent.starts_with(parent))
        } else {
            false
        };

        let root = self.publication_root.clone();
        let operation = move |is_cancelled: &dyn Fn() -> bool| {
            let _usage_owner = usage_owner;
            if is_cancelled() {
                return Err(std::io::Error::other("blocking namespace operation cancelled"));
            }
            os::record_native_publication(&path);
            if create_parent && let Some(parent) = path.parent() {
                super::fs::create_dir_all_std(parent)?;
            }
            #[cfg(test)]
            run_owned_file_before_open(&path);

            // Creating or rewriting a file in place (`xl.meta` through the
            // DiskAPI, say) changes what listings read from its directory.
            let (file, parent_handle) = dir_listing_cache::with_namespace_change([path.as_path()], || {
                let (mut file, parent_handle) = if sync == SyncMode::FileAndDir {
                    root.create_truncate_with_parent(&path)?
                } else {
                    (root.create_truncate(&path)?, None)
                };
                std::io::Write::write_all(&mut file, data.as_ref())?;
                Ok::<_, std::io::Error>((file, parent_handle))
            })?;
            if sync != SyncMode::None {
                file.sync_data()?;
                // FileOnly callers rename the file away, so the tmp
                // directory entry never needs to become durable.
                if sync == SyncMode::FileAndDir
                    && let Some(parent) = path.parent()
                {
                    os::fsync_directory_handle_std(parent, parent_handle.as_ref())?;
                }
            }
            Ok(())
        };
        let result = if sync == SyncMode::None {
            self.blocking_queue.run_cancellable(operation).await
        } else {
            self.blocking_queue.run_fsync_cancellable(operation).await
        };
        result.map_err(to_file_error)?;

        Ok(())
    }

    #[allow(dead_code, reason = "asserted by this file's tests (backlog#1823)")]
    async fn open_file_read_only(&self, path: impl AsRef<Path>) -> Result<File> {
        let f = super::fs::open_file(path.as_ref(), O_RDONLY).await.map_err(to_file_error)?;
        Ok(f)
    }

    async fn retire_format_bootstrap(&self) -> Result<()> {
        let base = self.io_root().to_path_buf();
        let parent = base.join(RUSTFS_META_BUCKET);
        let root = self.publication_root.clone();
        let backend = Arc::clone(&self.io_backend);
        let owner = os::acquire_namespace_mutation_lease_with_owner(&self.format_control_key, None).await;
        self.blocking_queue
            .run_fsync_cancellable(move |is_cancelled| {
                let _owner = owner;
                if is_cancelled() {
                    return Err(IoError::new(ErrorKind::Interrupted, "format bootstrap retirement cancelled"));
                }
                let invalidate = || {
                    backend.invalidate_cached_fds_under(RUSTFS_META_BUCKET, super::FORMAT_BOOTSTRAP_FILE);
                    backend.invalidate_cached_fds_under(RUSTFS_META_BUCKET, super::FORMAT_BOOTSTRAP_DONE_FILE);
                };
                invalidate();
                let retire = || -> std::io::Result<()> {
                    os::record_native_publication(&parent.join(super::FORMAT_BOOTSTRAP_DONE_FILE));
                    #[cfg(unix)]
                    {
                        use rustix::fs::{Mode, OFlags, openat, renameat};

                        let mut parents = os::pin_multipart_source_directory(&parent, &base, &root)?;
                        let directory = std::fs::File::from(parents.pop().ok_or(DiskError::InvalidPath)?);
                        let source = openat(
                            &directory,
                            super::FORMAT_BOOTSTRAP_FILE,
                            OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
                            Mode::empty(),
                        );
                        match source {
                            Ok(source) => {
                                let source = std::fs::File::from(source);
                                if !source.metadata()?.is_file() {
                                    return Err(DiskError::FileCorrupt.into());
                                }
                                renameat(
                                    &directory,
                                    super::FORMAT_BOOTSTRAP_FILE,
                                    &directory,
                                    super::FORMAT_BOOTSTRAP_DONE_FILE,
                                )?;
                            }
                            Err(rustix::io::Errno::NOENT) => {}
                            Err(error) => return Err(error.into()),
                        }
                        // Retry also synchronizes an already absent source. A visible
                        // rename whose prior fsync failed grants no durable proof.
                        os::fsync_directory_handle_std(&parent, Some(&directory))
                    }
                    #[cfg(not(unix))]
                    {
                        let source = parent.join(super::FORMAT_BOOTSTRAP_FILE);
                        let destination = parent.join(super::FORMAT_BOOTSTRAP_DONE_FILE);
                        let _parents = os::pin_multipart_source_directory(&parent, &base, &root)?;
                        match std::fs::symlink_metadata(&source) {
                            Ok(metadata) if !metadata.is_file() => return Err(DiskError::FileCorrupt.into()),
                            Ok(_) => {}
                            Err(error) if error.kind() == ErrorKind::NotFound => return os::fsync_dir_std(&parent),
                            Err(error) => return Err(error),
                        }
                        match os::rename_all_with_precondition_and_parent_sync_std(
                            &source,
                            &destination,
                            &base,
                            &root,
                            None,
                            true,
                        ) {
                            Err(error) if error.kind() == ErrorKind::NotFound => os::fsync_dir_std(&parent),
                            result => result,
                        }
                    }
                };
                let result = retire();
                invalidate();
                result
            })
            .await
            .map_err(to_file_error)
            .map_err(DiskError::from)
    }

    async fn open_format_bootstrap_reader(&self, offset: usize, length: usize) -> Result<FileReader> {
        use tokio::io::AsyncReadExt;

        let file_path = self.io_get_object_open_path(RUSTFS_META_BUCKET, super::FORMAT_BOOTSTRAP_FILE)?;
        let base = self.io_root().to_path_buf();
        let root = self.publication_root.clone();
        let offset = u64::try_from(offset).map_err(|_| DiskError::FileCorrupt)?;
        let length = u64::try_from(length).map_err(|_| DiskError::FileCorrupt)?;
        let end_offset = offset.checked_add(length).ok_or(DiskError::FileCorrupt)?;
        self.blocking_queue
            .run_metadata_read_cancellable(move |is_cancelled| {
                if is_cancelled() {
                    return Err(IoError::new(ErrorKind::Interrupted, "format bootstrap read cancelled"));
                }
                #[cfg(unix)]
                let (reader, size) = {
                    use rustix::fs::{Mode, OFlags, openat};

                    let parent = file_path.parent().ok_or(DiskError::InvalidPath)?;
                    let name = file_path.file_name().ok_or(DiskError::InvalidPath)?;
                    let parents = os::pin_multipart_source_directory(parent, &base, &root)?;
                    let directory = parents.last().ok_or(DiskError::InvalidPath)?;
                    // Validate the opened inode before returning a reader. NONBLOCK
                    // keeps a corrupt FIFO from occupying a native worker forever.
                    let mut file = std::fs::File::from(openat(
                        directory,
                        name,
                        OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
                        Mode::empty(),
                    )?);
                    let metadata = file.metadata()?;
                    if !metadata.is_file() {
                        return Err(DiskError::FileCorrupt.into());
                    }
                    std::io::Seek::seek(&mut file, SeekFrom::Start(offset))?;
                    (Box::new(File::from_std(file)) as FileReader, metadata.len())
                };
                #[cfg(not(unix))]
                let (reader, size) = {
                    let bytes = os::read_multipart_source_metadata(&file_path, &base, &root)?;
                    let size = u64::try_from(bytes.len()).map_err(|_| DiskError::FileCorrupt)?;
                    let mut cursor = std::io::Cursor::new(bytes);
                    cursor.set_position(offset);
                    (Box::new(cursor) as FileReader, size)
                };
                if size < end_offset {
                    return Err(DiskError::FileCorrupt.into());
                }
                if length == 0 {
                    Ok(reader)
                } else {
                    Ok(Box::new(reader.take(length)) as FileReader)
                }
            })
            .await
            .map_err(to_file_error)
            .map_err(DiskError::from)
    }

    #[allow(dead_code, reason = "local disk metrics accessor (backlog#1823)")]
    fn get_metrics(&self) -> DiskMetrics {
        DiskMetrics::default()
    }

    async fn open_bitrot_reader(&self, part_path: &Path) -> Result<(FileReader, std::fs::Metadata)> {
        #[cfg(target_os = "macos")]
        if part_path.as_os_str().len() > os::MACOS_PATH_LIMIT {
            let parent = part_path.parent().ok_or(DiskError::InvalidPath)?.to_path_buf();
            let file_name = part_path
                .file_name()
                .and_then(|name| name.to_str())
                .ok_or(DiskError::InvalidPath)?
                .to_owned();
            let pub_root = self.publication_root.clone();
            let resources = current_resource_unit();
            return tokio::task::spawn_blocking(move || -> Result<(FileReader, std::fs::Metadata)> {
                let file =
                    macos_rollback::open_readonly_child(&parent, &file_name, &pub_root).map_err(macos_rollback::map_io_error)?;
                let meta = file.metadata().map_err(to_file_error)?;
                if !meta.is_file() {
                    return Err(DiskError::FileCorrupt);
                }
                let reader: FileReader = match resources {
                    Some(resources) => Box::new(ResourceFileReader::new(file, resources, None)),
                    None => Box::new(tokio::fs::File::from_std(file)),
                };
                Ok((reader, meta))
            })
            .await
            .map_err(DiskError::from)?;
        }
        if let Some(resources) = current_resource_unit() {
            let path = part_path.to_owned();
            #[cfg(target_os = "linux")]
            let mount_lease = self.mount_lease.clone();
            tokio::task::spawn_blocking(move || -> Result<(FileReader, std::fs::Metadata)> {
                #[cfg(target_os = "linux")]
                let _mount_lease = mount_lease;
                #[cfg(test)]
                run_owned_file_before_open(&path);
                let file = std::fs::File::open(path).map_err(to_file_error)?;
                let meta = file.metadata().map_err(to_file_error)?;
                Ok((Box::new(ResourceFileReader::new(file, resources, None)), meta))
            })
            .await
            .map_err(DiskError::from)?
        } else {
            let file = super::fs::open_file(part_path, O_RDONLY).await.map_err(to_file_error)?;
            let meta = file.metadata().await.map_err(to_file_error)?;
            Ok((Box::new(file), meta))
        }
    }

    async fn bitrot_verify(
        &self,
        part_path: &Path,
        part_size: usize,
        algo: HashAlgorithm,
        shard_size: usize,
        read_stall: Duration,
    ) -> Result<()> {
        let retry_count = bitrot_size_mismatch_retry_count();
        let retry_delay = bitrot_size_mismatch_retry_delay();

        for attempt in 0..=retry_count {
            let open = self.open_bitrot_reader(part_path);
            let (reader, meta) = if read_stall.is_zero() {
                open.await?
            } else {
                timeout(read_stall, open).await.map_err(|_| DiskError::Timeout)??
            };
            let reader = StallTimeoutReader::new(reader, read_stall);
            let file_size = usize::try_from(meta.len()).map_err(|_| DiskError::FileCorrupt)?;

            match bitrot_verify(reader, file_size, part_size, algo.clone(), shard_size).await {
                Ok(()) => return Ok(()),
                Err(err) if attempt < retry_count && is_bitrot_size_mismatch_error(&err) => {
                    info!(
                        event = EVENT_DISK_LOCAL_CHECK_PARTS,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
                        path = %part_path.display(),
                        expected_size = part_size,
                        actual_size = file_size,
                        retry_attempt = attempt + 1,
                        retry_count,
                        retry_delay_ms = retry_delay.as_millis(),
                        state = "bitrot_retry",
                        "Disk local check_parts state changed"
                    );
                    tokio::time::sleep(retry_delay).await;
                }
                Err(err) if !read_stall.is_zero() && err.kind() == ErrorKind::TimedOut => return Err(DiskError::Timeout),
                Err(err) if is_bitrot_verification_error(&err) => return Err(DiskError::FileCorrupt),
                Err(err) => return Err(to_file_error(err).into()),
            }
        }

        Err(DiskError::FileCorrupt)
    }

    #[allow(clippy::too_many_arguments)]
    async fn scan_dir<W>(
        &self,
        current: String,
        prefix: String,
        opts: &WalkDirOptions,
        out: &mut MetacacheWriter<W>,
        objs_returned: &mut i32,
        skip_current_dir_object: bool,
        base_object: Option<ListingMetadataRead>,
    ) -> Result<bool>
    where
        W: AsyncWrite + Unpin + Send,
    {
        struct PendingDirectory {
            name: String,
            skip_object: bool,
            skip_data_dirs: Option<HashSet<String>>,
            scan_required: bool,
            verify_prefix: bool,
            emit_prefix: bool,
            verified_empty: bool,
        }

        struct ScanFrame {
            current: String,
            entries: Vec<String>,
            entry_idx: usize,
            dir_objes: HashSet<String>,
            dir_stack: Vec<PendingDirectory>,
            remaining_hidden: usize,
            prefetched_batch: Option<ListingMetadataBatch>,
            /// Batches read ahead, each with the index in `entries` of its first object.
            read_ahead: std::collections::VecDeque<(usize, ListingMetadataBatch)>,
            adaptive_batch_cap: usize,
            cached_tail: Option<CachedDirTail>,
        }

        // Explicit directory markers and real directories can resolve to the same logical path.
        let schedule_dir = |dir_stack: &mut Vec<PendingDirectory>, directory: PendingDirectory| {
            if let Some(existing) = dir_stack.last_mut()
                && existing.name == directory.name
            {
                existing.skip_object |= directory.skip_object;
                existing.scan_required |= directory.scan_required;
                existing.verify_prefix |= directory.verify_prefix;
                existing.emit_prefix |= directory.emit_prefix;
                existing.verified_empty |= directory.verified_empty;
                if let Some(existing_dirs) = &mut existing.skip_data_dirs {
                    if let Some(new_dirs) = directory.skip_data_dirs {
                        existing_dirs.extend(new_dirs);
                    }
                } else {
                    existing.skip_data_dirs = directory.skip_data_dirs;
                }
            } else {
                dir_stack.push(directory);
            }
        };

        let bounded_probe =
            !opts.recursive && !opts.incl_deleted && !opts.skip_hidden_prefix_check && opts.hidden_entry_budget > 0;
        let stall = opts.stall_timeout_duration();
        let may_read_ahead = !current_disk_io_context().is_some_and(|context| context.class == DiskIoClass::Background);
        let mut read_ahead_slot = None;
        let mut initial_prefix = prefix.as_str();
        let mut shared_data_dirs = HashSet::new();
        let multipart_dir_to_skip = base_object.and_then(|read| {
            if !opts.recursive && (opts.incl_deleted || opts.skip_hidden_prefix_check) {
                shared_data_dirs.extend(read.shared_data_dirs.into_iter().map(|dir| dir.to_string()));
            }
            (!read.data_dirs.is_empty()).then(|| read.data_dirs.into_iter().map(|dir| dir.to_string()).collect::<HashSet<_>>())
        });
        let mut next_dir = Some((current, skip_current_dir_object, multipart_dir_to_skip));
        let mut ancestors = Vec::new();

        'walk: loop {
            let mut frame = if let Some((current, skip_current_dir_object, multipart_dir_to_skip)) = next_dir.take() {
                if opts.identifier_tree_leaf.is_some() {
                    let relative = current
                        .strip_prefix(&opts.base_dir)
                        .ok_or_else(|| DiskError::other("identifier-tree walk escaped its root"))?;
                    if relative.split('/').filter(|component| !component.is_empty()).count() > 512 {
                        return Err(DiskError::other("identifier-tree walk exceeds its directory depth limit"));
                    }
                }
                // Strip the current directory before trimming its trailing slash.
                let forward_rest = opts.forward_to.as_deref().and_then(|marker| marker.strip_prefix(&current));
                let forward = forward_rest.map(|rest| rest.split_once('/').map_or(rest, |(component, _)| component));
                let prefix = std::mem::take(&mut initial_prefix);

                if opts.limit > 0 && *objs_returned >= opts.limit {
                    return Ok(true);
                }

                // TODO(backlog): add directory listing lock to prevent concurrent enumeration

                // Keep the existing in-memory sort contract, but bound each directory-entry
                // read rather than treating the whole enumeration as one stalled disk
                // operation. Object listing keeps using per-entry stall deadlines through
                // `read_dir_entries_with_walk_stall` so wide prefixes can still be handled
                // as a single logical read in API semantics.
                let dir_path_abs = self.io_get_object_path(&opts.bucket, current.trim_start_matches(SLASH_SEPARATOR))?;
                // Large plain directories are served from a sorted listing, shared
                // with later pages while the directory stays unchanged.
                let listing_slot = if opts.identifier_tree_leaf.is_none() && dir_listing_cache::enabled() {
                    dir_listing_cache::directory_slot(&dir_path_abs)
                } else {
                    None
                };
                let mut listing = None;
                if let Some(slot) = listing_slot
                    && let Some(candidate) = dir_listing_cache::lookup(&dir_path_abs, slot)
                    && let Ok(stamp) = with_walk_stall_timeout(stall, directory_stamp(&dir_path_abs)).await
                {
                    listing = candidate.validate(&stamp);
                }
                if listing_slot.is_some() && listing.is_none() {
                    dir_listing_cache::record_miss();
                }
                let read_ticket = listing_slot
                    .filter(|_| listing.is_none())
                    .map(dir_listing_cache::ReadTicket::start);
                let read_dir_started =
                    (listing.is_none() && rustfs_io_metrics::get_stage_metrics_enabled()).then(std::time::Instant::now);
                let read_dir_result = if listing.is_some() {
                    Ok(Vec::new())
                } else if let Some(leaf) = opts.identifier_tree_leaf.as_deref() {
                    read_identifier_tree_entries(&dir_path_abs, leaf, stall).await
                } else {
                    read_dir_entries_with_walk_stall(&dir_path_abs, -1, stall, opts.local_walk_progress.as_ref()).await
                };
                let read_dir_result = match read_dir_result {
                    Err(err) if err == Error::FileNotFound && !skip_access_checks(&opts.bucket) => {
                        let volume_dir = self.io_get_bucket_path(&opts.bucket)?;
                        if let Err(access_err) = cached_access(&volume_dir).await {
                            Err(to_access_error(access_err, DiskError::VolumeAccessDenied).into())
                        } else {
                            Err(err)
                        }
                    }
                    result => result,
                };
                if let Some(started) = read_dir_started {
                    rustfs_io_metrics::record_list_objects_local_read_dir(
                        rustfs_io_metrics::ListObjectsLocalReadDirObservation {
                            outcome: if read_dir_result.is_ok() {
                                rustfs_io_metrics::LIST_OBJECTS_LOCAL_READ_DIR_OUTCOME_OK
                            } else {
                                rustfs_io_metrics::LIST_OBJECTS_LOCAL_READ_DIR_OUTCOME_ERROR
                            },
                            requested_count: -1,
                            returned_entries: read_dir_result.as_ref().map_or(0, Vec::len),
                            duration_ms: started.elapsed().as_secs_f64() * 1000.0,
                            is_root: current.trim_matches('/').is_empty(),
                            has_filter_prefix: !prefix.is_empty(),
                            has_forward: forward.is_some(),
                        },
                    );
                }

                let mut entries = match read_dir_result {
                    Ok(res) => res,
                    Err(e) => {
                        if e != DiskError::VolumeNotFound && e != Error::FileNotFound {
                            error!(
                                event = EVENT_DISK_LOCAL_SCAN_FAILED,
                                component = LOG_COMPONENT_ECSTORE,
                                subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
                                path = %current,
                                operation = "list_dir",
                                error = ?e,
                                "Disk local scan failed"
                            );
                            return Err(e);
                        }

                        if opts.report_notfound && e == Error::FileNotFound && current == opts.base_dir {
                            return Err(DiskError::FileNotFound);
                        }

                        continue 'walk;
                    }
                };

                if opts.report_directory_progress {
                    let relative = current.trim_start_matches('/');
                    if !relative.is_empty() && relative.ends_with('/') {
                        write_walk_directory_progress(out, relative).await?;
                    }
                }

                if let Some(ticket) = read_ticket
                    && entries.len() >= dir_listing_cache::min_entries()
                    && let Some(fresh) = dir_listing_cache::DirListing::from_raw_entries(
                        &entries,
                        GLOBAL_DIR_SUFFIX_WITH_SLASH,
                        STORAGE_FORMAT_FILE,
                    )
                {
                    listing = Some(match with_walk_stall_timeout(stall, directory_stamp(&dir_path_abs)).await {
                        Ok(stamp) => dir_listing_cache::install(&dir_path_abs, ticket, stamp, fresh),
                        Err(_) => Arc::new(fresh),
                    });
                }
                let mut cached_tail = listing.map(|listing| {
                    CachedDirTail::new(
                        listing,
                        prefix,
                        forward,
                        forward_rest,
                        multipart_dir_to_skip.clone().filter(|_| skip_current_dir_object),
                    )
                });
                if let Some(tail) = cached_tail.as_mut() {
                    // The tail yields filtered, sorted directory names.
                    tail.fill(&mut entries);
                }

                if entries.is_empty() {
                    continue 'walk;
                }

                let current = current.trim_matches('/').to_owned();

                let bucket = opts.bucket.as_str();

                let mut dir_objes = HashSet::new();

                // First-level filtering
                let first_level: &mut [String] = if cached_tail.is_some() { &mut [] } else { &mut entries };
                for item in first_level.iter_mut() {
                    // check limit
                    if opts.limit > 0 && *objs_returned >= opts.limit {
                        return Ok(true);
                    }
                    // check multipart dir
                    if skip_current_dir_object
                        && let Some(ref dir_to_skip) = multipart_dir_to_skip
                        && dir_to_skip.contains(item.trim_end_matches(SLASH_SEPARATOR))
                    {
                        item.clear();
                        continue;
                    }
                    // check prefix
                    if !prefix.is_empty() && !item.starts_with(prefix) {
                        item.clear();
                        continue;
                    }

                    if let Some(forward) = forward
                        && item.as_str() < forward
                    {
                        item.clear();
                        continue;
                    }

                    if item.ends_with(SLASH_SEPARATOR) {
                        if item.ends_with(GLOBAL_DIR_SUFFIX_WITH_SLASH) {
                            let marker_name = item.trim_end_matches(GLOBAL_DIR_SUFFIX_WITH_SLASH);
                            // Directory markers must resolve to a child of the current directory.
                            if matches!(marker_name, "" | "." | "..") {
                                item.clear();
                                continue;
                            }
                            let entry = format!("{marker_name}{SLASH_SEPARATOR}");
                            dir_objes.insert(entry.clone());
                            *item = entry;
                            continue;
                        }

                        item.truncate(item.trim_end_matches(SLASH_SEPARATOR).len());
                        continue;
                    }

                    let entry = std::mem::take(item);

                    if entry.ends_with(STORAGE_FORMAT_FILE) {
                        if skip_current_dir_object {
                            continue;
                        }

                        let metadata = with_walk_stall_timeout(stall, self.read_listing_metadata(bucket, &current))
                            .await?
                            .bytes;

                        let entry = entry.strip_suffix(STORAGE_FORMAT_FILE).unwrap_or_default();
                        let name = entry.trim_end_matches(SLASH_SEPARATOR);
                        let name = decode_dir_object(format!("{}/{}", current, name).as_str());

                        if opts.limit <= 0
                            || (opts.forward_to.as_ref().is_none_or(|marker| &name >= marker)
                                && metadata_counts_toward_limit(&metadata))
                        {
                            *objs_returned += 1;
                        }

                        write_metacache_obj(
                            out,
                            &MetaCacheEntry {
                                name,
                                metadata,
                                ..Default::default()
                            },
                        )
                        .await?;

                        continue;
                    }
                }

                if cached_tail.is_none() {
                    entries.retain(|entry| !entry.is_empty());
                    entries.sort_unstable();
                }

                // Every entry left here is a directory. Compare it as the key prefix it
                // stands for, slash included: "s-x" sorts after "s" as a name, but all
                // of "s-x/..." sorts before "s/..." ('-' < '/'), so a scan resuming
                // inside "s/" has to leave "s-x" out even though it comes later.
                if let Some(forward) = forward_rest
                    && cached_tail.is_none()
                {
                    entries.retain(|entry| {
                        let key = if entry.ends_with(SLASH_SEPARATOR) {
                            std::borrow::Cow::Borrowed(entry.as_str())
                        } else {
                            std::borrow::Cow::Owned(format!("{entry}{SLASH_SEPARATOR}"))
                        };
                        key.as_ref() >= forward || forward.starts_with(key.as_ref())
                    });
                }

                ScanFrame {
                    current,
                    entries,
                    entry_idx: 0,
                    dir_objes,
                    dir_stack: Vec::new(),
                    remaining_hidden: opts.hidden_entry_budget,
                    prefetched_batch: None,
                    read_ahead: std::collections::VecDeque::new(),
                    adaptive_batch_cap: WALK_DIR_BATCH_SIZE,
                    cached_tail,
                }
            } else if let Some(parent) = ancestors.pop() {
                parent
            } else {
                return Ok(false);
            };

            loop {
                let ScanFrame {
                    current,
                    entries,
                    entry_idx,
                    dir_objes,
                    dir_stack,
                    remaining_hidden,
                    prefetched_batch,
                    read_ahead,
                    adaptive_batch_cap,
                    cached_tail,
                } = &mut frame;

                if *entry_idx >= entries.len()
                    && let Some(tail) = cached_tail.as_mut()
                    && tail.fill(entries)
                {
                    *entry_idx = 0;
                    read_ahead.clear();
                }

                let entry = entries.get(*entry_idx);
                let name = entry.map(|entry| path_join_buf(&[current.as_str(), entry.as_str()]));

                while let Some(PendingDirectory {
                    name: dir,
                    skip_object,
                    skip_data_dirs: dir_to_skip,
                    scan_required,
                    verify_prefix,
                    emit_prefix,
                    verified_empty,
                }) = dir_stack.pop_if(|pending| name.as_ref().is_none_or(|name| &pending.name < name))
                {
                    if opts.limit > 0 && *objs_returned >= opts.limit {
                        return Ok(true);
                    }

                    if verified_empty {
                        write_walk_directory_progress(out, &dir).await?;
                    }
                    if !emit_prefix {
                        continue;
                    }

                    if verify_prefix {
                        match self.probe_listing_prefix(opts, &dir, remaining_hidden).await? {
                            PrefixListingProbe::Empty => continue,
                            PrefixListingProbe::Visible => {}
                            PrefixListingProbe::Cut(entries) => {
                                for entry in entries {
                                    write_metacache_obj(out, &entry).await?;
                                }
                                return Ok(true);
                            }
                        }
                    }
                    let descend = opts.recursive && scan_required;
                    let more_ready_in_batch = entry.is_some()
                        && !descend
                        && prefetched_batch
                            .as_ref()
                            .is_some_and(|batch| batch.remaining > 0 && !batch.rx.is_empty());
                    let prefix = MetaCacheEntry {
                        name: dir,
                        ..Default::default()
                    };
                    if more_ready_in_batch {
                        out.write_obj_buffered(&prefix).await.map_err(metacache_write_error)?;
                    } else {
                        write_metacache_obj(out, &prefix).await?;
                    }
                    if descend {
                        next_dir = Some((prefix.name, skip_object, dir_to_skip));
                        // The final child needs no continuation for this directory.
                        if entry.is_some() || !dir_stack.is_empty() {
                            // A suspended directory keeps no batches read ahead: the
                            // walk's bound on them holds across the whole tree, and
                            // the dropped receivers stop their threads.
                            read_ahead.clear();
                            ancestors.push(frame);
                        }
                        continue 'walk;
                    }
                }

                let Some((entry, name)) = entry.zip(name) else {
                    continue 'walk;
                };
                if opts.limit > 0 && *objs_returned >= opts.limit {
                    return Ok(true);
                }

                let batch_start = *entry_idx;
                *entry_idx += 1;

                if let Some(leaf) = opts.identifier_tree_leaf.as_deref()
                    && entry != leaf
                {
                    // Identifier directories can be namespaces at any depth,
                    // including components named tables or maintenance. Their
                    // own object metadata is outside this selected leaf scan.
                    schedule_dir(
                        dir_stack,
                        PendingDirectory {
                            name: format!("{name}/"),
                            skip_object: true,
                            skip_data_dirs: None,
                            scan_required: true,
                            verify_prefix: false,
                            emit_prefix: true,
                            verified_empty: false,
                        },
                    );
                    continue;
                }

                let mut meta = MetaCacheEntry {
                    name,
                    ..Default::default()
                };

                let mut is_dir_obj = false;

                if let Some(_dir) = dir_objes.get(entry) {
                    is_dir_obj = true;
                    meta.name
                        .truncate(meta.name.len() - meta.name.chars().last().expect("operation should succeed").len_utf8());
                    meta.name.push_str(GLOBAL_DIR_SUFFIX_WITH_SLASH);
                }

                let metadata_read = if !is_dir_obj {
                    async {
                        let mut spawned = false;
                        let (volume_dir, raw_res) = loop {
                            if let Some(batch) = prefetched_batch.as_mut() {
                                let next_res = match batch.rx.try_recv() {
                                    Ok(res) => Some(res),
                                    Err(tokio::sync::mpsc::error::TryRecvError::Empty) => {
                                        with_walk_stall_deadline(stall, batch.rx.recv()).await?
                                    }
                                    Err(tokio::sync::mpsc::error::TryRecvError::Disconnected) => None,
                                };
                                if let Some(raw_res) = next_res {
                                    batch.remaining -= 1;
                                    let stop = batch.remaining == 0
                                        || raw_res.as_ref().map_or(true, |r| r.has_namespace_child_candidate);
                                    let volume_dir = batch.volume_dir.clone();
                                    if stop {
                                        *prefetched_batch = None;
                                    }
                                    break (volume_dir, raw_res);
                                }
                                *prefetched_batch = None;
                                if spawned {
                                    return Err(DiskError::other("listing metadata batch closed unexpectedly"));
                                }
                            }
                            spawned = true;
                            let limit_left = if opts.limit > 0 {
                                usize::try_from(opts.limit - *objs_returned).unwrap_or(1)
                            } else {
                                usize::MAX
                            };
                            let batch_limit = limit_left.min(*adaptive_batch_cap);
                            let batchable = opts.identifier_tree_leaf.is_none()
                                && batch_limit > 1
                                && dir_objes.is_empty()
                                && dir_stack.iter().all(|directory| !directory.scan_required);
                            if !batchable {
                                read_ahead.clear();
                                *prefetched_batch = Some(
                                    self.spawn_listing_metadata_batch(&opts.bucket, vec![meta.name.clone()], stall)
                                        .await?,
                                );
                                continue;
                            }
                            if read_ahead_slot.is_none() && may_read_ahead {
                                read_ahead_slot = ListingReadAhead::try_start(&self.listing_read_ahead);
                            }
                            let batch_size = if read_ahead_slot.is_some() {
                                batch_limit.min(LISTING_READ_AHEAD_BATCH_SIZE)
                            } else {
                                batch_limit
                            };
                            // A batch read ahead serves this entry only if it starts here.
                            if read_ahead.front().is_some_and(|(first, _)| *first == batch_start) {
                                *prefetched_batch = read_ahead.pop_front().map(|(_, batch)| batch);
                            } else {
                                read_ahead.clear();
                                let batch_names: Vec<String> = entries[batch_start..]
                                    .iter()
                                    .take_while(|c| !c.is_empty())
                                    .take(batch_size)
                                    .map(|c| path_join_buf(&[current.as_str(), c.as_str()]))
                                    .collect();
                                *prefetched_batch =
                                    Some(self.spawn_listing_metadata_batch(&opts.bucket, batch_names, stall).await?);
                            }
                            if read_ahead_slot.is_some() {
                                // Read the next entries ahead, never more than this
                                // page can still count, as the batch itself.
                                let mut next = read_ahead.back().map_or_else(
                                    || batch_start + prefetched_batch.as_ref().map_or(0, |batch| batch.remaining),
                                    |(first, batch)| first + batch.remaining,
                                );
                                let mut budget = limit_left.saturating_sub(next - batch_start);
                                while read_ahead.len() < LISTING_READ_AHEAD_BATCHES && budget > 0 {
                                    let batch_names: Vec<String> = entries
                                        .get(next..)
                                        .unwrap_or_default()
                                        .iter()
                                        .take_while(|c| !c.is_empty())
                                        .take(budget.min(LISTING_READ_AHEAD_BATCH_SIZE))
                                        .map(|c| path_join_buf(&[current.as_str(), c.as_str()]))
                                        .collect();
                                    if batch_names.is_empty() {
                                        break;
                                    }
                                    let len = batch_names.len();
                                    read_ahead.push_back((
                                        next,
                                        self.spawn_listing_metadata_batch(&opts.bucket, batch_names, stall).await?,
                                    ));
                                    #[cfg(test)]
                                    LISTING_READ_AHEAD_STARTED.with(|started| started.set(started.get() + 1));
                                    next += len;
                                    budget -= len;
                                }
                                #[cfg(test)]
                                {
                                    let held = read_ahead.len()
                                        + ancestors
                                            .iter()
                                            .map(|parent: &ScanFrame| parent.read_ahead.len())
                                            .sum::<usize>();
                                    LISTING_READ_AHEAD_MOST_HELD.with(|most| most.set(most.get().max(held)));
                                }
                            }
                        };
                        match raw_res {
                            Ok(read) => Ok(read),
                            Err(err) => {
                                with_walk_stall_timeout(stall, self.resolve_read_all_result(&opts.bucket, &volume_dir, Err(err)))
                                    .await
                            }
                        }
                    }
                    .await
                } else {
                    with_walk_stall_timeout(stall, self.read_listing_metadata(&opts.bucket, &meta.name)).await
                };

                match metadata_read {
                    Ok(read) => {
                        *adaptive_batch_cap = WALK_DIR_BATCH_SIZE;
                        if is_dir_obj {
                            meta.name = meta.name.trim_end_matches(GLOBAL_DIR_SUFFIX_WITH_SLASH).to_owned();
                            meta.name.push_str(SLASH_SEPARATOR);
                        }

                        meta.metadata = read.bytes;

                        if opts.limit <= 0
                            || (opts.forward_to.as_ref().is_none_or(|marker| &meta.name >= marker) && read.counts_toward_limit)
                        {
                            *objs_returned += 1;
                        }

                        let reached_limit = opts.limit > 0 && *objs_returned >= opts.limit;
                        let more_ready_in_batch = !reached_limit
                            && !read.has_namespace_child_candidate
                            && dir_stack.is_empty()
                            && prefetched_batch.as_ref().is_some_and(|b| b.remaining > 0 && !b.rx.is_empty());
                        if more_ready_in_batch {
                            out.write_obj_buffered(&meta).await.map_err(metacache_write_error)?;
                        } else {
                            write_metacache_obj(out, &meta).await?;
                        }

                        if opts.identifier_tree_leaf.is_some() {
                            // A dotted leaf cannot contain identifier-tree descendants.
                            continue;
                        }

                        let has_namespace_child_candidate = read.has_namespace_child_candidate;
                        let dir_to_skip: HashSet<String> =
                            if !is_dir_obj && (has_namespace_child_candidate || !dir_objes.is_empty()) {
                                read.data_dirs.into_iter().map(|dir| dir.to_string()).collect()
                            } else {
                                HashSet::new()
                            };

                        if opts.recursive {
                            let mut dir_name = meta.name.clone();
                            if !dir_name.ends_with(SLASH_SEPARATOR) {
                                dir_name.push_str(SLASH_SEPARATOR);
                            }
                            schedule_dir(
                                dir_stack,
                                PendingDirectory {
                                    name: dir_name,
                                    skip_object: true,
                                    skip_data_dirs: if dir_to_skip.is_empty() { None } else { Some(dir_to_skip) },
                                    scan_required: has_namespace_child_candidate,
                                    verify_prefix: false,
                                    emit_prefix: true,
                                    verified_empty: false,
                                },
                            );
                        } else if !is_dir_obj
                            && has_namespace_child_candidate
                            && (bounded_probe
                                || self
                                    .object_dir_has_listable_child(
                                        &opts.bucket,
                                        &meta.name,
                                        &dir_to_skip,
                                        opts.incl_deleted,
                                        stall,
                                    )
                                    .await?)
                        {
                            // A plain object `a` shares its backing directory with any
                            // children `a/...`, and non-recursive walks never descend into
                            // it — so the prefix `a/` must be produced here or delimiter
                            // listings lose the CommonPrefix (backlog#1042). Dir-marker
                            // objects are excluded: their logical children live in a
                            // separate real directory entry handled above.
                            let mut dir_name = meta.name.clone();
                            dir_name.push_str(SLASH_SEPARATOR);
                            schedule_dir(
                                dir_stack,
                                PendingDirectory {
                                    name: dir_name,
                                    skip_object: true,
                                    skip_data_dirs: None,
                                    scan_required: true,
                                    verify_prefix: bounded_probe,
                                    emit_prefix: true,
                                    verified_empty: false,
                                },
                            );
                        }
                    }
                    Err(err) => {
                        if err == Error::FileNotFound || err == Error::IsNotRegular {
                            if opts.identifier_tree_leaf.is_some() {
                                continue;
                            }
                            *adaptive_batch_cap = 1;
                            // A directory marker without metadata is not a physical prefix.
                            if is_dir_obj {
                                continue;
                            }
                            let empty = {
                                let _io_permit = acquire_context_disk_io_permit().await.map_err(DiskError::Io)?;
                                with_walk_stall_deadline(stall, is_empty_dir(self.io_get_object_path(&opts.bucket, &meta.name)?))
                                    .await?
                            };
                            meta.name.push_str(SLASH_SEPARATOR);
                            if empty {
                                if opts.report_directory_progress {
                                    schedule_dir(
                                        dir_stack,
                                        PendingDirectory {
                                            name: meta.name,
                                            skip_object: false,
                                            skip_data_dirs: None,
                                            scan_required: false,
                                            verify_prefix: false,
                                            emit_prefix: false,
                                            verified_empty: true,
                                        },
                                    );
                                }
                                continue;
                            }

                            // Require a real key inside a shared data directory. A UUID name
                            // alone does not establish that the parent owns this directory.
                            let listable = if shared_data_dirs.contains(entry) {
                                self.directory_has_listing_entry(&opts.bucket, &meta.name, opts.incl_deleted, stall)
                                    .await?
                            } else if opts.recursive || opts.incl_deleted || bounded_probe {
                                true
                            } else if opts.skip_hidden_prefix_check {
                                !self.directory_is_delete_residue(&opts.bucket, &meta.name, stall).await?
                            } else {
                                self.directory_has_listing_entry(&opts.bucket, &meta.name, opts.incl_deleted, stall)
                                    .await?
                            };
                            if listable {
                                schedule_dir(
                                    dir_stack,
                                    PendingDirectory {
                                        name: meta.name,
                                        skip_object: false,
                                        skip_data_dirs: None,
                                        scan_required: true,
                                        verify_prefix: bounded_probe,
                                        emit_prefix: true,
                                        verified_empty: false,
                                    },
                                );
                            }

                            continue;
                        }

                        let fname = format!("{}/{}", meta.name, STORAGE_FORMAT_FILE);
                        error!(
                            event = EVENT_DISK_LOCAL_SCAN_FAILED,
                            component = LOG_COMPONENT_ECSTORE,
                            subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
                            path = %fname,
                            operation = "read_metadata",
                            error = ?err,
                            "Disk local scan failed"
                        );
                        return Err(err);
                    }
                };
            }
        }
    }

    /// Whether the backing directory of plain object `object_name` also holds
    /// listable children (`object_name/...`), beyond the object's own storage
    /// internals: its `xl.meta` and the version data dirs in `data_dirs`.
    ///
    /// With `incl_deleted`, a child subtree counts as soon as it holds any
    /// object metadata (versioned listings surface delete markers too);
    /// otherwise the child must have a visible listing entry.
    async fn object_dir_has_listable_child(
        &self,
        bucket: &str,
        object_name: &str,
        data_dirs: &HashSet<String>,
        incl_deleted: bool,
        stall: Option<Duration>,
    ) -> Result<bool> {
        // The backing dir usually holds only the xl.meta plus the version data
        // dirs, so a read bounded just past that count decides the common case
        // without materializing large child sets: an under-filled batch proves
        // the listing is complete. Only an inconclusive full batch (candidates
        // present but none listable yet) falls back to the unbounded read.
        let bounded = i32::try_from(data_dirs.len() + 2).unwrap_or(-1);
        let mut probed = HashSet::new();

        for count in [bounded, -1] {
            let entries = match with_walk_stall_timeout(stall, self.list_dir("", bucket, object_name, count)).await {
                Ok(entries) => entries,
                Err(err) => {
                    if err == DiskError::VolumeNotFound || err == Error::FileNotFound {
                        return Ok(false);
                    }

                    return Err(err);
                }
            };

            let complete = count < 0 || entries.len() < count as usize;

            for entry in entries {
                let Some(child) = entry.strip_suffix(SLASH_SEPARATOR) else {
                    // Plain files (the object's own xl.meta) can never hold children.
                    continue;
                };

                if child.is_empty() || data_dirs.contains(child) || !probed.insert(child.to_owned()) {
                    continue;
                }

                let child_path = path_join_buf(&[object_name, child]);
                if self
                    .directory_has_listing_entry(bucket, &child_path, incl_deleted, stall)
                    .await?
                {
                    return Ok(true);
                }
            }

            if complete {
                break;
            }
        }

        Ok(false)
    }

    /// Whether the metadata-less directory `dir_name` holds nothing that a
    /// listing could show: every leaf under it is the data dir of a deleted
    /// version (a non-nil UUID directory of `part.N` files, rollback metadata
    /// backups, and delete-transaction markers) or an empty directory. That is
    /// what an interrupted or deferred version delete leaves behind once the `xl.meta`
    /// is gone, and neither the object directory nor the date-style ancestors
    /// above it may surface as prefixes (#6898). Real objects are directories
    /// carrying their own `xl.meta`, so the first file met outside a UUID data
    /// dir, or any stray entry inside one, proves a genuine prefix and ends the
    /// walk at the depth of the first object.
    ///
    /// Reads stay small on genuine prefixes: each directory is sampled with one
    /// bounded batch, the sampled children are probed depth-first, and the
    /// directory is only read in full once every sampled child proved to hold
    /// nothing listable. If the read budget is exhausted, verify the subtree
    /// before exposing the prefix. A directory that vanishes mid-probe holds
    /// nothing listable.
    async fn directory_is_delete_residue(&self, bucket: &str, dir_name: &str, stall: Option<Duration>) -> Result<bool> {
        let dir_name = dir_name.trim_end_matches(SLASH_SEPARATOR);
        let mut reads = 0usize;
        let mut pending = vec![ResidueProbeStep::Sample(dir_name.to_owned())];
        while let Some(step) = pending.pop() {
            if reads >= DELETE_RESIDUE_PROBE_READ_BUDGET {
                return self
                    .directory_has_listing_entry(bucket, dir_name, false, stall)
                    .await
                    .map(|listable| !listable);
            }
            reads += 1;

            let (dir, entries, complete) = match step {
                ResidueProbeStep::Sample(dir) => {
                    let Some((entries, complete)) = self.read_dir_for_residue_probe(bucket, &dir, stall, false).await? else {
                        continue;
                    };
                    (dir, entries, complete)
                }
                ResidueProbeStep::Remainder { dir, sampled } => {
                    let Some((entries, _)) = self.read_dir_for_residue_probe(bucket, &dir, stall, true).await? else {
                        continue;
                    };
                    let entries = entries
                        .into_iter()
                        .filter(|entry| !sampled.contains(entry))
                        .collect::<Vec<_>>();
                    (dir, entries, true)
                }
            };

            let is_data_dir = dir
                .rsplit(SLASH_SEPARATOR)
                .next()
                .is_some_and(|name| Uuid::parse_str(name).is_ok_and(|uuid| !uuid.is_nil()));
            if is_data_dir {
                if !entries.iter().all(|entry| is_metadata_less_data_dir_entry(entry)) {
                    // A subdirectory, an `xl.meta`, or an unknown file inside a
                    // UUID directory: not plain delete residue.
                    return Ok(false);
                }
                if !complete {
                    // Only the sampled part files were seen; the rest must be
                    // read before the data dir counts as plain residue.
                    pending.push(ResidueProbeStep::Remainder { dir, sampled: entries });
                }
                continue;
            }

            let mut children = Vec::with_capacity(entries.len());
            for entry in &entries {
                let Some(child) = entry.strip_suffix(SLASH_SEPARATOR) else {
                    // A file outside a plain data dir: `xl.meta` or something
                    // this probe does not understand. Either way, not residue.
                    return Ok(false);
                };
                children.push(path_join_buf(&[&dir, child]));
            }
            if !complete {
                // Revisit the unsampled siblings only after every sampled
                // child, probed first, turned out to hold nothing listable.
                pending.push(ResidueProbeStep::Remainder { dir, sampled: entries });
            }
            pending.extend(children.into_iter().map(ResidueProbeStep::Sample));
        }

        Ok(true)
    }

    /// Read `dir` for the residue probe: one bounded batch, or the complete
    /// directory when `complete` is set. The flag in the result says whether
    /// the batch held the whole directory. `None` when the directory does not
    /// exist any more.
    async fn read_dir_for_residue_probe(
        &self,
        bucket: &str,
        dir: &str,
        stall: Option<Duration>,
        complete: bool,
    ) -> Result<Option<(Vec<String>, bool)>> {
        let count = if complete { -1 } else { DELETE_RESIDUE_PROBE_LIMIT };
        #[cfg(test)]
        let _ = DELETE_RESIDUE_PROBE_READS.try_with(|reads| {
            let counter = if complete { &reads.1 } else { &reads.0 };
            counter.fetch_add(1, Ordering::Relaxed)
        });
        match with_walk_stall_timeout(stall, self.list_dir("", bucket, dir, count)).await {
            Ok(entries) => {
                let complete = complete || entries.len() < DELETE_RESIDUE_PROBE_LIMIT as usize;
                Ok(Some((entries, complete)))
            }
            Err(err) if err == DiskError::VolumeNotFound || err == Error::FileNotFound => Ok(None),
            Err(err) => Err(err),
        }
    }

    /// Probe a prefix in the same byte order as the listing stream. Keep the
    /// ordinary one-prefix result when a live object is found; only publish
    /// hidden entries when their budget forces a resumable stream cut.
    async fn probe_listing_prefix(
        &self,
        opts: &WalkDirOptions,
        prefix: &str,
        remaining: &mut usize,
    ) -> Result<PrefixListingProbe> {
        if opts.forward_to.as_ref().is_some_and(|marker| prefix <= marker.as_str())
            && opts.pending_prefix.as_deref() != Some(prefix)
        {
            return Ok(PrefixListingProbe::Empty);
        }
        let root = prefix.trim_end_matches('/').to_owned();
        let mut pending = std::collections::BTreeMap::from([(root.clone(), root.clone())]);
        let mut hidden = Vec::new();
        let mut bytes = 0usize;
        let stall = opts.stall_timeout_duration();
        while let Some((name, path)) = pending.pop_first() {
            #[cfg(test)]
            let _previous_probe_count =
                DIRECTORY_LISTING_ENTRY_PROBE_COUNT.try_with(|count| count.fetch_add(1, Ordering::Relaxed));
            let mut data_dirs = HashSet::new();
            match with_walk_stall_timeout(stall, self.read_listing_metadata(&opts.bucket, &path)).await {
                Ok(read) => {
                    data_dirs.extend(read.data_dirs.into_iter().map(|id| id.to_string()));
                    // The root object's visibility does not prove that its
                    // child prefix exists. Skip only exclusively internal data dirs.
                    if path != root && opts.forward_to.as_ref().is_none_or(|marker| &name > marker) {
                        if read.counts_toward_limit {
                            return Ok(PrefixListingProbe::Visible);
                        }
                        bytes = bytes.saturating_add(read.bytes.len());
                        hidden.push(MetaCacheEntry {
                            name: name.clone(),
                            metadata: read.bytes,
                            ..Default::default()
                        });
                        *remaining = remaining.saturating_sub(1);
                        if *remaining == 0 || bytes >= LISTING_META_BATCH_MAX_BYTES {
                            return Ok(PrefixListingProbe::Cut(hidden));
                        }
                    }
                    if !read.has_namespace_child_candidate {
                        continue;
                    }
                }
                Err(Error::FileNotFound | Error::IsNotRegular) => {}
                Err(err) => return Err(err),
            }
            let children = match with_walk_stall_timeout(stall, self.list_dir("", &opts.bucket, &path, -1)).await {
                Ok(children) => children,
                Err(Error::FileNotFound | Error::VolumeNotFound) => continue,
                Err(err) => return Err(err),
            };
            for child in children {
                let Some(child) = child.strip_suffix('/') else { continue };
                if child.is_empty() || data_dirs.contains(child) {
                    continue;
                }
                let path = path_join_buf(&[&path, child]);
                let name = decode_dir_object(&path);
                if name.is_empty() {
                    continue;
                }
                if opts
                    .forward_to
                    .as_ref()
                    .is_some_and(|marker| &name <= marker && !marker.starts_with(&format!("{name}/")))
                {
                    continue;
                }
                pending.insert(name, path);
            }
        }
        Ok(PrefixListingProbe::Empty)
    }

    /// Whether anything under `dir_name` would appear in a listing. With
    /// `incl_deleted`, any `xl.meta` counts (versioned listings surface
    /// delete-marker-only objects too); otherwise the metadata must hold a
    /// visible version.
    async fn directory_has_listing_entry(
        &self,
        bucket: &str,
        dir_name: &str,
        incl_deleted: bool,
        stall: Option<Duration>,
    ) -> Result<bool> {
        let mut stack = vec![dir_name.trim_matches('/').to_owned()];

        while let Some(current) = stack.pop() {
            if current.is_empty() {
                continue;
            }

            #[cfg(test)]
            let _previous_probe_count =
                DIRECTORY_LISTING_ENTRY_PROBE_COUNT.try_with(|probe_count| probe_count.fetch_add(1, Ordering::Relaxed));

            let entries = match with_walk_stall_timeout(stall, self.list_dir("", bucket, &current, -1)).await {
                Ok(entries) => entries,
                Err(err) => {
                    if err == DiskError::VolumeNotFound || err == Error::FileNotFound {
                        continue;
                    }

                    return Err(err);
                }
            };

            let mut data_dirs_to_skip = HashSet::new();
            let mut child_dirs = Vec::new();

            for entry in entries {
                if entry == STORAGE_FORMAT_FILE {
                    if incl_deleted {
                        return Ok(true);
                    }

                    match with_walk_stall_timeout(stall, self.read_listing_metadata(bucket, &current)).await {
                        Ok(metadata) => {
                            let file_meta = match FileMeta::load(&metadata.bytes) {
                                Ok(file_meta) => file_meta,
                                Err(_) => return Ok(true),
                            };

                            if file_meta_counts_toward_limit(&file_meta) {
                                return Ok(true);
                            }

                            data_dirs_to_skip.extend(metadata.data_dirs.into_iter().map(|dir| dir.to_string()));
                        }
                        Err(err) => {
                            if err != Error::FileNotFound && err != Error::IsNotRegular {
                                return Err(err);
                            }
                        }
                    }

                    continue;
                }

                if entry.ends_with(SLASH_SEPARATOR) {
                    let child = entry.trim_end_matches(SLASH_SEPARATOR);
                    if !child.is_empty() {
                        child_dirs.push(child.to_owned());
                    }
                }
            }

            for child in child_dirs {
                if !data_dirs_to_skip.contains(&child) {
                    stack.push(path_join_buf(&[current.as_str(), child.as_str()]));
                }
            }
        }

        Ok(false)
    }
}

pub struct ScanGuard(pub Arc<AtomicU32>);

impl Drop for ScanGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Release);
    }
}

fn rename_data_versions_signature(meta: &FileMeta) -> Option<Vec<u8>> {
    if meta.versions.len() > 10 {
        return None;
    }

    let mut signature = Vec::with_capacity(meta.versions.len() * 16);
    for version in meta.versions.iter() {
        signature.extend_from_slice(version.header.version_id.unwrap_or_default().as_bytes());
    }
    Some(signature)
}

/// rustfs/backlog#1009: observe the destination key's *current* (latest)
/// version in the dst `xl.meta` that `rename_data` already loaded, before
/// `add_version` commits the incoming one. Replicates the pre-PUT
/// `get_object_info` outcome bit for bit, as the per-disk `read_version`
/// pipeline (`get_file_info`) would report it:
///
/// - `dst_meta_existed == false` (no dst xl.meta on this disk): the lookup
///   errors FileNotFound → app-level `None` → `Absent`.
/// - Existing meta whose versions are all hidden free versions: the lookup
///   errors FileNotFound the same way → `Absent`.
/// - Existing meta with zero versions: `get_file_info` synthesizes a deleted
///   `FileInfo` with size 0 and the lookup returns `Ok` → `Present(0)`.
/// - A resolvable latest version — live object, delete marker, or a
///   purge-pending version flagged `deleted` — returns `Ok` with
///   `ObjectInfo.size == fi.size` (0 for markers) → `Present(fi.size)`.
///   Delete markers deliberately do NOT map to `Absent`: today's lookup
///   returns `Ok(size 0)` for them, and delete-marker creation never
///   decrements `objects_count`, so `Some(0)` is what keeps versioned
///   accounting bit-identical.
/// - A latest version that fails to decode — including the part-array length
///   guard that `all_parts=true` enables, the same flag the per-disk lookup
///   uses — yields `None` (unknown): the old lookup surfaced a per-disk error
///   there, so this disk must not vote in the set-level quorum reduction.
///
/// One deliberate divergence: `read_data` stays `false` (the lookup used
/// `true`), so a corrupt inline-data map that would have errored the old
/// lookup votes the version's own `size` here instead of abstaining. The
/// size field decodes independently of the inline data, so the vote carries
/// the same value healthy disks report, and skipping the lookup's inline
/// bytes clone keeps the observation allocation-light.
fn observe_old_current(
    dst_meta_existed: bool,
    dst_meta_unparsable: bool,
    xlmeta: &FileMeta,
    volume: &str,
    path: &str,
    version_id: Uuid,
) -> (Option<OldCurrentSize>, bool, Option<FileInfo>) {
    if dst_meta_existed && dst_meta_unparsable {
        return (None, false, None);
    }
    if !dst_meta_existed {
        return (Some(OldCurrentSize::Absent), true, None);
    }
    if xlmeta.versions.is_empty() {
        return (Some(OldCurrentSize::Present(0)), false, None);
    }
    match xlmeta.into_fileinfo("", "", "", false, false, true) {
        Ok(mut old_current) => {
            let size = Some(OldCurrentSize::Present(old_current.size));
            let source = (old_current.version_id.unwrap_or_default() == version_id
                && old_current.transition_status == rustfs_filemeta::TRANSITION_COMPLETE)
                .then(|| {
                    old_current.volume = volume.to_owned();
                    old_current.name = path.to_owned();
                    old_current
                });
            (size, true, source)
        }
        Err(rustfs_filemeta::Error::FileNotFound) => (Some(OldCurrentSize::Absent), false, None),
        Err(_) => (None, false, None),
    }
}

#[cfg(test)]
fn observe_old_current_size(dst_meta_existed: bool, xlmeta: &FileMeta) -> Option<OldCurrentSize> {
    observe_old_current(dst_meta_existed, false, xlmeta, "", "", Uuid::nil()).0
}

fn is_root_path(path: impl AsRef<Path>) -> bool {
    path.as_ref().components().count() == 1 && path.as_ref().has_root()
}

fn metadata_counts_toward_limit(metadata: &[u8]) -> bool {
    FileMeta::bytes_count_toward_listing_limit(metadata)
}

fn file_meta_counts_toward_limit(meta: &FileMeta) -> bool {
    meta.into_fileinfo_without_part_checksums("", "", "", false, true)
        .map_or_else(|_| !meta.all_hidden(true), |latest| !latest.deleted && !latest.tier_free_version())
}

// Filter std::io::ErrorKind::NotFound
async fn read_file_exists(path: impl AsRef<Path>, root: &os::PublicationRoot) -> Result<(Bytes, Option<Metadata>)> {
    let p = path.as_ref();
    let (data, meta) = match read_file_all(&p, root).await {
        Ok((data, meta)) => (data, Some(meta)),
        Err(e) => {
            if e == Error::FileNotFound {
                (Bytes::new(), None)
            } else {
                return Err(e);
            }
        }
    };

    // let mut data = Vec::new();
    // if meta.is_some() {
    //     data = fs::read(&p).await?;
    // }

    Ok((data, meta))
}

async fn read_file_all(path: impl AsRef<Path>, root: &os::PublicationRoot) -> Result<(Bytes, Metadata)> {
    let path = path.as_ref().to_path_buf();
    let root = root.clone();
    let memory = current_resource_unit().and_then(|resources| resources.memory_budget());
    spawn_blocking_with_disk_io_permit(None, move || {
        let result = (|| {
            #[cfg(test)]
            run_owned_file_before_open(&path);
            #[cfg(all(any(test, feature = "test-util"), not(windows)))]
            os::prepared_publication_test_hooks::run(os::prepared_publication_test_hooks::Stage::NativeReadOpen, &path);
            let file = root.open_readonly(&path)?;
            let metadata = file.metadata()?;
            let mut file = std::io::Read::take(file, metadata.len());
            if let Some(memory) = memory {
                let hint = usize::try_from(metadata.len()).map_err(|_| std::io::Error::from(ErrorKind::OutOfMemory))?;
                let data = super::io_admission::memory::BackgroundBuffer::new(Some(memory)).read_to_end(&mut file, hint)?;
                return Ok((data, metadata));
            }
            let size = usize::try_from(metadata.len()).map_err(std::io::Error::other)?;
            let mut data = Vec::with_capacity(size.saturating_add(1));
            std::io::Read::read_to_end(&mut file, &mut data)?;
            Ok::<_, std::io::Error>((Bytes::from(data), metadata))
        })();
        #[cfg(test)]
        if result.is_ok() {
            let hook = OWNED_FILE_AFTER_READ.lock().expect("whole-file result hook").remove(&path);
            if let Some(hook) = hook {
                hook();
            }
        }
        result
            .inspect_err(|err| {
                if !matches!(err.kind(), ErrorKind::NotFound | ErrorKind::WouldBlock) {
                    log_startup_disk_io_error("read_file_all", &path, err);
                }
            })
            .map_err(to_file_error)
            .map_err(DiskError::from)
    })
    .await
    .map_err(DiskError::from)?
}

#[cfg(target_os = "macos")]
async fn read_file_all_macos_rollback(
    backup_dir: &Path,
    file_name: &'static str,
    full_path: &Path,
    root: &os::PublicationRoot,
) -> Result<(Bytes, Metadata)> {
    let backup_dir = backup_dir.to_path_buf();
    let path = full_path.to_path_buf();
    let root = root.clone();
    let memory = current_resource_unit().and_then(|resources| resources.memory_budget());
    spawn_blocking_with_disk_io_permit(None, move || {
        let result = (|| {
            #[cfg(test)]
            run_owned_file_before_open(&path);
            #[cfg(any(test, feature = "test-util"))]
            os::prepared_publication_test_hooks::run(os::prepared_publication_test_hooks::Stage::NativeReadOpen, &path);
            let file = macos_rollback::open_readonly_child(&backup_dir, file_name, &root)?;
            let metadata = file.metadata()?;
            if metadata.is_dir() {
                return Err(std::io::Error::from_raw_os_error(libc::EISDIR));
            }
            let mut file = std::io::Read::take(file, metadata.len());
            if let Some(memory) = memory {
                let hint = usize::try_from(metadata.len()).map_err(|_| std::io::Error::from(ErrorKind::OutOfMemory))?;
                let data = super::io_admission::memory::BackgroundBuffer::new(Some(memory)).read_to_end(&mut file, hint)?;
                return Ok((data, metadata));
            }
            let size = usize::try_from(metadata.len()).map_err(std::io::Error::other)?;
            let mut data = Vec::with_capacity(size.saturating_add(1));
            std::io::Read::read_to_end(&mut file, &mut data)?;
            Ok::<_, std::io::Error>((Bytes::from(data), metadata))
        })();
        #[cfg(test)]
        if result.is_ok() {
            let hook = OWNED_FILE_AFTER_READ.lock().expect("whole-file result hook").remove(&path);
            if let Some(hook) = hook {
                hook();
            }
        }
        result
            .inspect_err(|err| {
                if !matches!(err.kind(), ErrorKind::NotFound | ErrorKind::WouldBlock) {
                    log_startup_disk_io_error("read_file_all", &path, err);
                }
            })
            .map_err(macos_rollback::map_io_error)
    })
    .await
    .map_err(DiskError::from)?
}

fn skip_access_checks(p: impl AsRef<str>) -> bool {
    let vols = [
        RUSTFS_META_TMP_DELETED_BUCKET,
        RUSTFS_META_TMP_BUCKET,
        super::RUSTFS_META_MULTIPART_BUCKET,
        RUSTFS_META_BUCKET,
    ];

    for v in vols.iter() {
        if p.as_ref().starts_with(v) {
            return true;
        }
    }

    false
}

struct StagingCleanupLease {
    io_prefix: PathBuf,
    lease: Arc<os::NamespaceMutationLease>,
}

// Use the configured root rather than per-handle /proc fd paths. A nested
// publication and cleanup of its top-level TMP entry must share one lease.
fn tmp_staging_mutation_path(root: &Path, key: &str) -> Result<PathBuf> {
    let (temporary, object) = build_local_disk_object_path(root, RUSTFS_META_TMP_BUCKET, key);
    let object = normalize_path_components(object);
    let relative = object.strip_prefix(&temporary).map_err(|_| DiskError::InvalidPath)?;
    Ok(relative
        .components()
        .next()
        .map_or_else(|| temporary.clone(), |first| temporary.join(first.as_os_str())))
}

fn local_disk_object_path(root: &Path, bucket: &str, key: &str) -> Result<PathBuf> {
    let (bucket_path, path) = build_local_disk_object_path(root, bucket, key);
    check_local_disk_valid_object_path(root, &bucket_path, &path)?;
    Ok(path)
}

fn local_disk_bucket_and_object_path_with_mount_lease(
    root: &Path,
    #[cfg(target_os = "linux")] mount_lease: Option<&std::fs::File>,
    bucket: &str,
    key: &str,
) -> Result<(PathBuf, PathBuf)> {
    let (bucket_path, path) = build_local_disk_object_path(root, bucket, key);
    #[cfg(target_os = "linux")]
    if let Some(mount_lease) = mount_lease {
        check_local_disk_valid_object_path_at(root, mount_lease, &bucket_path, &path)?;
        return Ok((bucket_path, path));
    }
    check_local_disk_valid_object_path(root, &bucket_path, &path)?;
    Ok((bucket_path, path))
}

#[cfg(not(windows))]
#[inline]
fn is_clean_relative_segment(s: &str) -> bool {
    !s.starts_with('/') && rustfs_utils::path::unix_is_canonical_ascii_path(s.as_bytes())
}

fn build_local_disk_object_path(root: &Path, bucket: &str, key: &str) -> (PathBuf, PathBuf) {
    #[cfg(not(windows))]
    if is_clean_relative_segment(bucket) && is_clean_relative_segment(key) {
        let bucket_path = root.join(bucket);
        let path = bucket_path.join(key);
        return (bucket_path, path);
    }

    let cache_key = if key.is_empty() {
        bucket.to_string()
    } else {
        path_join_buf(&[bucket, key])
    };

    #[cfg(windows)]
    let bucket_path = root.join(bucket.replace('/', "\\"));
    #[cfg(not(windows))]
    let bucket_path = root.join(bucket);

    #[cfg(windows)]
    let path = root.join(cache_key.replace('/', "\\"));
    #[cfg(not(windows))]
    let path = root.join(cache_key);

    (bucket_path, path)
}

fn local_disk_bucket_path(root: &Path, bucket: &str) -> Result<PathBuf> {
    let bucket_path = build_local_disk_bucket_path(root, bucket);
    check_local_disk_valid_path(root, &bucket_path)?;
    Ok(bucket_path)
}

fn build_local_disk_bucket_path(root: &Path, bucket: &str) -> PathBuf {
    #[cfg(test)]
    read_path_tests::record_bucket_rebuild();
    #[cfg(windows)]
    let bucket_path = root.join(bucket.replace('/', "\\"));
    #[cfg(not(windows))]
    let bucket_path = root.join(bucket);

    bucket_path
}

#[inline]
fn disk_path_starts_with_normalized(path: &Path, base: &Path) -> bool {
    #[cfg(not(windows))]
    return rustfs_utils::path::unix_normalized_path_starts_with(path, base);
    #[cfg(windows)]
    path.starts_with(base)
}

#[inline]
fn disk_path_strip_prefix_normalized<'a>(path: &'a Path, base: &Path) -> Result<&'a Path> {
    #[cfg(not(windows))]
    return rustfs_utils::path::unix_normalized_path_strip_prefix(path, base).ok_or(DiskError::InvalidPath);
    #[cfg(windows)]
    path.strip_prefix(base).map_err(|_| DiskError::InvalidPath)
}

fn check_local_disk_valid_object_path(root: &Path, bucket_path: &Path, path: &Path) -> Result<()> {
    let bucket_path = normalize_path_cow(bucket_path);
    let path = normalize_path_cow(path);
    if !disk_path_starts_with_normalized(&bucket_path, root) || !disk_path_starts_with_normalized(&path, &bucket_path) {
        return Err(DiskError::InvalidPath);
    }

    reject_local_disk_symlink_components(root, &path)
}

fn check_local_disk_valid_path(root: &Path, path: impl AsRef<Path>) -> Result<()> {
    let path = normalize_path_cow(path.as_ref());
    if !disk_path_starts_with_normalized(&path, root) {
        return Err(DiskError::InvalidPath);
    }

    reject_local_disk_symlink_components(root, &path)
}

#[cfg(target_os = "linux")]
fn check_local_disk_valid_object_path_at(root: &Path, root_fd: &std::fs::File, bucket_path: &Path, path: &Path) -> Result<()> {
    let normalized_path = check_local_disk_object_path_components(root, bucket_path, path)?;
    reject_local_disk_symlink_components_at(root, root_fd, &normalized_path)
}

#[cfg(target_os = "linux")]
fn check_local_disk_object_path_components<'a>(
    root: &Path,
    bucket_path: &Path,
    path: &'a Path,
) -> Result<std::borrow::Cow<'a, Path>> {
    let bucket_path = normalize_path_cow(bucket_path);
    let path = normalize_path_cow(path);
    if !disk_path_starts_with_normalized(&bucket_path, root) || !disk_path_starts_with_normalized(&path, &bucket_path) {
        return Err(DiskError::InvalidPath);
    }

    Ok(path)
}

#[cfg(target_os = "linux")]
fn check_local_disk_valid_path_at(root: &Path, root_fd: &std::fs::File, path: impl AsRef<Path>) -> Result<()> {
    let path = normalize_path_cow(path.as_ref());
    if !disk_path_starts_with_normalized(&path, root) {
        return Err(DiskError::InvalidPath);
    }

    reject_local_disk_symlink_components_at(root, root_fd, &path)
}

#[cfg(target_os = "linux")]
fn reject_local_disk_symlink_components_at(root: &Path, root_fd: &std::fs::File, path: &Path) -> Result<()> {
    let relative = disk_path_strip_prefix_normalized(path, root)?;
    match validate_existing_local_disk_prefix_at(root_fd, relative) {
        Ok(()) => Ok(()),
        Err(LocalDiskPathValidationAtError::Unsupported) => reject_local_disk_symlink_components(root, path),
        Err(LocalDiskPathValidationAtError::InvalidPath) => Err(DiskError::InvalidPath),
        Err(LocalDiskPathValidationAtError::Io(err)) => Err(to_file_error(err).into()),
    }
}

/// Validate `path` beneath `root_fd` with `RESOLVE_BENEATH | RESOLVE_NO_SYMLINKS`
/// and open the object directory (`O_RDONLY | O_DIRECTORY | O_CLOEXEC`) in a
/// single `openat2` syscall when it already exists as a directory.
///
/// Must be called after `metadata_mutation_lease` (and `volume_guard` for
/// recoverable deletes) has been acquired so the returned directory descriptor
/// cannot reference a pre-lease stale directory inode.
#[cfg(target_os = "linux")]
fn validate_and_open_local_disk_object_dir_at(
    root: &Path,
    root_fd: &std::fs::File,
    path: &Path,
) -> Result<delete_recovery::PreopenedDeleteDir> {
    use rustix::fs::{Mode, OFlags, ResolveFlags, openat2};
    use rustix::io::Errno;

    let path = normalize_path_cow(path);
    let relative = disk_path_strip_prefix_normalized(&path, root)?;
    if relative.as_os_str().is_empty() {
        return Ok(delete_recovery::PreopenedDeleteDir::Unopened);
    }
    let has_dotdot = rustfs_utils::path::unix_path_has_dotdot_segment(relative.as_os_str().as_encoded_bytes());
    if !has_dotdot {
        match openat2(
            root_fd,
            relative,
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC,
            Mode::empty(),
            ResolveFlags::BENEATH | ResolveFlags::NO_SYMLINKS,
        ) {
            Ok(fd) => {
                return Ok(delete_recovery::PreopenedDeleteDir::Opened(Arc::new(std::fs::File::from(fd))));
            }
            Err(Errno::LOOP | Errno::XDEV) => return Err(DiskError::InvalidPath),
            Err(Errno::NOENT) => return Ok(delete_recovery::PreopenedDeleteDir::MissingOrNotDir),
            Err(_) => {}
        }
    }
    reject_local_disk_symlink_components_at(root, root_fd, &path)?;
    Ok(delete_recovery::PreopenedDeleteDir::Unopened)
}

#[cfg(target_os = "linux")]
enum LocalDiskPathValidationAtError {
    Unsupported,
    InvalidPath,
    Io(std::io::Error),
}

#[cfg(target_os = "linux")]
fn validate_existing_local_disk_prefix_at(
    root_fd: &std::fs::File,
    relative: &Path,
) -> core::result::Result<(), LocalDiskPathValidationAtError> {
    use rustix::fs::{Mode, OFlags, ResolveFlags, openat2};
    use rustix::io::Errno;

    if relative.as_os_str().is_empty() {
        return Ok(());
    }

    let has_dotdot = rustfs_utils::path::unix_path_has_dotdot_segment(relative.as_os_str().as_encoded_bytes());
    let mut candidate = relative;
    loop {
        match openat2(
            root_fd,
            candidate,
            OFlags::PATH | OFlags::CLOEXEC,
            Mode::empty(),
            ResolveFlags::BENEATH | ResolveFlags::NO_SYMLINKS,
        ) {
            Ok(_) => return Ok(()),
            Err(Errno::NOSYS) => return Err(LocalDiskPathValidationAtError::Unsupported),
            Err(Errno::LOOP | Errno::XDEV) => return Err(LocalDiskPathValidationAtError::InvalidPath),
            Err(Errno::NOENT) => {
                if !has_dotdot {
                    return Ok(());
                }
                let Some(parent) =
                    rustfs_utils::path::unix_path_parent(candidate).filter(|parent| !parent.as_os_str().is_empty())
                else {
                    return Ok(());
                };
                candidate = parent;
            }
            Err(err) => return Err(LocalDiskPathValidationAtError::Io(err.into())),
        }
    }
}

fn reject_local_disk_symlink_components(root: &Path, path: &Path) -> Result<()> {
    let relative = disk_path_strip_prefix_normalized(path, root)?;
    let mut current = root.to_path_buf();

    for component in relative.components() {
        current.push(component.as_os_str());

        match lstat_std(&current) {
            Ok(metadata) => {
                if metadata.file_type().is_symlink() {
                    return Err(DiskError::InvalidPath);
                }
            }
            Err(err) if err.kind() == ErrorKind::NotFound => break,
            Err(err) => return Err(to_file_error(err).into()),
        }
    }

    Ok(())
}

#[inline]
fn normalize_path_cow(path: &Path) -> std::borrow::Cow<'_, Path> {
    // Windows prefixes retain the existing PathBuf reconstruction semantics.
    #[cfg(not(windows))]
    {
        let bytes = path.as_os_str().as_encoded_bytes();
        if bytes != b"." && !bytes.starts_with(b"./") && !rustfs_utils::path::unix_path_has_dotdot_segment(bytes) {
            return std::borrow::Cow::Borrowed(path);
        }
    }
    std::borrow::Cow::Owned(normalize_path_components(path))
}

// Lightweight path normalization without filesystem calls
fn normalize_path_components(path: impl AsRef<Path>) -> PathBuf {
    #[cfg(test)]
    read_path_tests::record_normalization();
    let path = path.as_ref();
    let mut result = PathBuf::new();

    for component in path.components() {
        match component {
            std::path::Component::Normal(name) => {
                result.push(name);
            }
            std::path::Component::ParentDir => {
                result.pop();
            }
            std::path::Component::CurDir => {
                // Ignore current directory components
            }
            std::path::Component::RootDir => {
                result.push(component);
            }
            std::path::Component::Prefix(_prefix) => {
                result.push(component);
            }
        }
    }

    result
}

impl LocalDisk {
    async fn claim_quota_mutation_fence(
        &self,
        volume: &str,
        path: &str,
        token: SnapshotLeaseToken,
    ) -> Result<Arc<QuotaMutationFenceClaim>> {
        let key = SnapshotLeaseKey {
            volume: RUSTFS_META_BUCKET.to_string(),
            path: quota_mutation_fence_path(volume, path),
        };
        let state = {
            let registry = self.snapshot_leases.lock();
            let entry = registry.entries.get(&key).ok_or(DiskError::FileNotFound)?;
            let state = entry.mutation_fence.as_ref().ok_or(DiskError::FileNotFound)?;
            if !entry.tokens.contains(&token) || state.revoked.load(Ordering::Acquire) {
                return Err(DiskError::FileNotFound);
            }
            state.running.fetch_add(1, Ordering::AcqRel);
            Arc::clone(state)
        };
        if state.revoked.load(Ordering::Acquire) {
            state.running.fetch_sub(1, Ordering::AcqRel);
            state.notify.notify_waiters();
            return Err(DiskError::FileNotFound);
        }
        Ok(Arc::new(QuotaMutationFenceClaim { state }))
    }

    #[cfg(test)]
    async fn reserve_version_delete(&self, volume: &str, object: &str, data_dir: Uuid, rollback_dir: Uuid) -> Result<bool> {
        self.reserve_version_delete_with_namespace_owner(volume, object, data_dir, rollback_dir, None)
            .await
    }

    async fn reserve_version_delete_with_namespace_owner(
        &self,
        volume: &str,
        object: &str,
        data_dir: Uuid,
        rollback_dir: Uuid,
        namespace_owner: Option<Arc<dyn Send + Sync>>,
    ) -> Result<bool> {
        let path = format!("{object}/{data_dir}");
        #[cfg(target_os = "macos")]
        let data_path = self.io_get_macos_long_data_dir_path(volume, &path, Some(rollback_dir))?;
        #[cfg(not(target_os = "macos"))]
        let data_path = self.io_get_object_path(volume, &path)?;
        let marker_name = format!("{RESERVED_DELETE_DATA_DIR_MARKER_PREFIX}{rollback_dir}");
        let marker_path = data_path.join(&marker_name);
        #[cfg(target_os = "macos")]
        if marker_path.as_os_str().len() > os::MACOS_PATH_LIMIT {
            let sync = effective_durability(volume).syncs_recovery_protocol_state();
            let pub_root = self.publication_root.clone();
            let data_buf = data_path.clone();
            let lease = os::acquire_namespace_mutation_lease_with_owner(&marker_path, namespace_owner).await;
            return os::run_blocking_namespace_operation_with_sync(lease, true, move || {
                macos_rollback::create_empty_marker_and_fsync(&data_buf, &marker_name, sync, &pub_root)
            })
            .await
            .map_err(macos_rollback::map_io_error);
        }
        match fs::metadata(&data_path).await {
            Ok(metadata) if metadata.is_dir() => {}
            Ok(_) => return Ok(false),
            Err(err) if err.kind() == ErrorKind::NotFound => return Ok(false),
            Err(err) => return Err(to_file_error(err).into()),
        }
        if namespace_owner.is_some() {
            let lease = os::acquire_namespace_mutation_lease_with_owner(&marker_path, namespace_owner.clone()).await;
            let volume = volume.to_string();
            // This operation resolves durability inside the worker, so reserve
            // the sync lane even if the current bucket override is relaxed.
            let sync = os::run_blocking_namespace_operation_with_sync(lease, true, move || {
                #[cfg(test)]
                run_owned_file_before_open(&marker_path);
                let marker = std::fs::File::create(marker_path)?;
                let sync = effective_durability(&volume).syncs_recovery_protocol_state();
                if sync {
                    marker.sync_all()?;
                }
                Ok(sync)
            })
            .await
            .map_err(to_file_error)?;
            if sync {
                os::fsync_dir_with_owner(&data_path, namespace_owner)
                    .await
                    .map_err(to_file_error)?;
            }
            return Ok(true);
        }
        let marker = File::create(marker_path).await.map_err(to_file_error)?;
        if effective_durability(volume).syncs_recovery_protocol_state() {
            marker.sync_all().await.map_err(to_file_error)?;
            os::fsync_dir(&data_path).await.map_err(to_file_error)?;
        }
        Ok(true)
    }

    #[cfg(test)]
    async fn commit_reserved_version_delete(&self, volume: &str, object: &str, rollback_dir: Uuid) -> Result<()> {
        self.commit_reserved_version_delete_with_namespace_owner(volume, object, rollback_dir, None)
            .await
    }

    async fn commit_reserved_version_delete_with_namespace_owner(
        &self,
        volume: &str,
        object: &str,
        rollback_dir: Uuid,
        namespace_owner: Option<Arc<dyn Send + Sync>>,
    ) -> Result<()> {
        let object_path = self.io_get_object_path(volume, object)?;
        let prepared_rel = format!("{object}/{rollback_dir}/{}", delete_recovery::PREPARED);
        #[cfg(target_os = "macos")]
        let prepared_path = {
            let candidate = object_path.join(rollback_dir.to_string()).join(delete_recovery::PREPARED);
            if candidate.as_os_str().len() > os::MACOS_PATH_LIMIT {
                candidate
            } else {
                self.io_get_object_path(volume, &prepared_rel)?
            }
        };
        #[cfg(not(target_os = "macos"))]
        let prepared_path = self.io_get_object_path(volume, &prepared_rel)?;
        let reserved_name = format!("{RESERVED_DELETE_DATA_DIR_MARKER_PREFIX}{rollback_dir}");
        let scan_object_path = object_path.clone();
        let scan_reserved_name = reserved_name.clone();
        let recovery_scope = delete_recovery::recovery_operation_scope();
        #[cfg(target_os = "macos")]
        let scan_pub_root = self.publication_root.clone();
        let (matching_dirs, recovery_owned) = self
            .blocking_queue
            .run_cancellable(move |is_cancelled| {
                let entries = match std::fs::read_dir(&scan_object_path) {
                    Ok(entries) => entries,
                    Err(err) if err.kind() == ErrorKind::NotFound => return Ok((Vec::new(), false)),
                    Err(err) => return Err(err),
                };
                let mut matching = Vec::new();
                for (idx, entry) in
                    delete_recovery::recovery_entries(entries, recovery_scope.as_ref().map(|scope| scope.budget.as_ref()))
                        .enumerate()
                {
                    if idx & 63 == 0 && is_cancelled() {
                        return Err(std::io::Error::other("blocking namespace operation cancelled"));
                    }
                    let entry = entry?;
                    if !entry.file_type()?.is_dir()
                        || !entry.file_name().to_str().is_some_and(|name| Uuid::parse_str(name).is_ok())
                    {
                        continue;
                    }
                    let path = entry.path();
                    #[cfg(target_os = "macos")]
                    if path.as_os_str().len() + 80 > os::MACOS_PATH_LIMIT {
                        if macos_rollback::stat_child(&path, &scan_reserved_name, &scan_pub_root)?.is_some() {
                            matching.push(path);
                        }
                        continue;
                    }
                    match std::fs::symlink_metadata(path.join(&scan_reserved_name)) {
                        Ok(_) => matching.push(path),
                        Err(err) if err.kind() == ErrorKind::NotFound => {}
                        Err(err) => return Err(err),
                    }
                }
                let recovery_owned = if matching.is_empty() {
                    false
                } else {
                    #[cfg(target_os = "macos")]
                    if prepared_path.as_os_str().len() > os::MACOS_PATH_LIMIT {
                        let rb_dir = scan_object_path.join(rollback_dir.to_string());
                        macos_rollback::stat_child(&rb_dir, delete_recovery::PREPARED, &scan_pub_root)?.is_some()
                    } else {
                        std::fs::exists(&prepared_path)?
                    }
                    #[cfg(not(target_os = "macos"))]
                    {
                        std::fs::exists(&prepared_path)?
                    }
                };
                Ok((matching, recovery_owned))
            })
            .await
            .map_err(to_file_error)?;
        if matching_dirs.is_empty() {
            return Ok(());
        }
        let prefix = if recovery_owned {
            RECOVERY_DELETE_DATA_DIR_MARKER_PREFIX
        } else {
            DELETE_DATA_DIR_MARKER_PREFIX
        };
        let committed_name = format!("{prefix}{rollback_dir}");
        let sync = effective_durability(volume).syncs_recovery_protocol_state();
        for entry_path in matching_dirs {
            let reserved_path = entry_path.join(&reserved_name);
            let committed_path = entry_path.join(&committed_name);
            #[cfg(target_os = "macos")]
            if reserved_path.as_os_str().len() > os::MACOS_PATH_LIMIT || committed_path.as_os_str().len() > os::MACOS_PATH_LIMIT {
                let lease = os::acquire_namespace_mutation_lease_with_owner(&committed_path, namespace_owner.clone()).await;
                let pub_root = self.publication_root.clone();
                let res_name = reserved_name.clone();
                let com_name = committed_name.clone();
                os::run_blocking_namespace_operation_with_sync(lease, sync, move || {
                    macos_rollback::rename_in_dir_and_fsync(&entry_path, &res_name, &com_name, sync, &pub_root)?;
                    Ok(())
                })
                .await
                .map_err(macos_rollback::map_io_error)?;
                continue;
            }
            match os::rename_with_namespace_owner(&reserved_path, &committed_path, namespace_owner.clone()).await {
                Ok(()) => {
                    if sync {
                        os::fsync_dir_with_owner(&entry_path, namespace_owner.clone())
                            .await
                            .map_err(to_file_error)?;
                    }
                }
                Err(err) if err.kind() == ErrorKind::NotFound => {}
                Err(err) => return Err(to_file_error(err).into()),
            }
        }
        Ok(())
    }

    /// Run the cleanup pass of delete transactions that committed on this disk
    /// but never cleaned up, for example because an older build stopped the
    /// delete when its client disconnected (#6898). Returns how many were
    /// finished.
    ///
    /// Called only where `path` was just found without `xl.meta`, under the
    /// object's metadata lease. A `delete-data.<T>` marker proves that `T`
    /// removed the object's metadata on this disk and committed, so the data
    /// it marked can no longer be read, healed or rolled back here. Finishing
    /// removes what `T`'s own cleanup pass would have removed. Reserved
    /// transaction receipts also prove quorum commitment for inline objects.
    /// Reserved markers, rollback backups without either proof, and object
    /// directories that hold `xl.meta` are left alone.
    async fn finish_internal_delete_residue(
        &self,
        volume: &str,
        path: &str,
        namespace_owner: Option<Arc<dyn Send + Sync>>,
    ) -> usize {
        // RUSTFS_COMPAT_TODO(backlog#2807): retain legacy cleanup for internal
        // maintenance until old system-bucket records drain. User-bucket
        // residue requires the explicit set-wide recovery decision.
        if !crate::bucket::utils::is_meta_bucketname(volume) {
            return 0;
        }
        let transactions = match self.committed_delete_transactions(volume, path).await {
            Ok(transactions) => transactions,
            Err(err) => {
                warn!(
                    event = EVENT_DISK_LOCAL_DELETE_FAILED,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
                    volume,
                    path,
                    operation = "scan_internal_delete_residue",
                    error = ?err,
                    "Disk local delete failed"
                );
                return 0;
            }
        };
        let opts = DeleteOptions {
            recursive: true,
            immediate: true,
            ..Default::default()
        };
        let mut finished = 0;
        for transaction in transactions {
            let transaction_path = format!("{path}/{transaction}");
            let receipt = self
                .io_get_object_path(volume, &transaction_path)
                .map(|transaction_path| transaction_path.join(DELETE_QUORUM_COMMITTED_FILE));
            let result = match receipt {
                Ok(receipt) => match fs::symlink_metadata(receipt).await {
                    Ok(metadata) if metadata.is_file() => {
                        match self
                            .finish_delete_transaction_with_namespace_owner(
                                volume,
                                path,
                                transaction,
                                namespace_owner.clone(),
                                None,
                            )
                            .await
                        {
                            Ok(_) => {
                                self.delete_unleased_with_namespace_owner(
                                    volume,
                                    &transaction_path,
                                    &DeleteOptions {
                                        recursive: false,
                                        ..opts.clone()
                                    },
                                    namespace_owner.clone(),
                                    None,
                                )
                                .await
                            }
                            Err(err) => Err(err),
                        }
                    }
                    Ok(_) => Err(DiskError::FileCorrupt),
                    Err(err) if err.kind() == ErrorKind::NotFound => {
                        // Preserve the legacy marker-only cleanup policy without
                        // upgrading disk-local evidence into a quorum receipt.
                        match self
                            .delete_unleased_with_namespace_owner(volume, &transaction_path, &opts, namespace_owner.clone(), None)
                            .await
                        {
                            Ok(()) | Err(DiskError::FileNotFound) => self
                                .finish_version_delete(volume, path, transaction, false, namespace_owner.clone(), None)
                                .await
                                .map(|_| ()),
                            Err(err) => Err(err),
                        }
                    }
                    Err(err) => Err(to_file_error(err).into()),
                },
                Err(err) => Err(err),
            };
            match result {
                Ok(()) => finished += 1,
                Err(err) => warn!(
                    event = EVENT_DISK_LOCAL_DELETE_FAILED,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
                    volume,
                    path,
                    transaction = %transaction,
                    operation = "finish_internal_delete_residue",
                    error = ?err,
                    "Disk local delete failed"
                ),
            }
        }
        if finished > 0 {
            counter!(METRIC_DISK_DELETE_RESIDUE_FINISHED_TOTAL).increment(u64::try_from(finished).unwrap_or(u64::MAX));
            debug!(
                event = EVENT_DISK_LOCAL_DELETE_RESIDUE_FINISHED,
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
                volume,
                path,
                state = "finished",
                transactions = finished,
                "Disk local delete residue finished"
            );
        }
        finished
    }

    /// Transactions with a committed `delete-data.<T>` marker in a data dir of
    /// the metadata-less object directory `path`. Empty when the directory is
    /// absent or holds anything but UUID data dirs, `xl.meta` included.
    async fn committed_delete_transactions(&self, volume: &str, path: &str) -> Result<BTreeSet<Uuid>> {
        let object_path = self.io_get_object_path(volume, path)?;
        let mut entries = match fs::read_dir(&object_path).await {
            Ok(entries) => entries,
            Err(err) if matches!(err.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory) => return Ok(BTreeSet::new()),
            Err(err) => return Err(to_file_error(err).into()),
        };
        let mut data_dirs = Vec::new();
        while let Some(entry) = entries.next_entry().await.map_err(to_file_error)? {
            // Residue holds only UUID data dirs: `xl.meta` is live metadata and
            // any other child makes `path` a prefix of other keys. Stop at the
            // first such child instead of walking a possibly large prefix.
            let is_data_dir_name = entry
                .file_name()
                .to_str()
                .is_some_and(|name| Uuid::parse_str(name).is_ok_and(|uuid| !uuid.is_nil()));
            if !is_data_dir_name {
                return Ok(BTreeSet::new());
            }
            match entry.file_type().await {
                Ok(file_type) if file_type.is_dir() => data_dirs.push(entry.path()),
                Ok(_) => return Ok(BTreeSet::new()),
                // Removed since the directory was read, e.g. by a racing purge.
                Err(err) if err.kind() == ErrorKind::NotFound => {}
                Err(err) => return Err(to_file_error(err).into()),
            }
        }

        let mut transactions = BTreeSet::new();
        for data_dir in data_dirs {
            let mut entries = match fs::read_dir(&data_dir).await {
                Ok(entries) => entries,
                Err(err) if err.kind() == ErrorKind::NotFound => continue,
                Err(err) => return Err(to_file_error(err).into()),
            };
            let mut has_quorum_receipt = false;
            let mut safe_receipt_dir = true;
            while let Some(entry) = entries.next_entry().await.map_err(to_file_error)? {
                let name = entry.file_name();
                let file_type = entry.file_type().await.map_err(to_file_error)?;
                if !file_type.is_file()
                    || (name != STORAGE_FORMAT_FILE_BACKUP
                        && name != DELETE_MARKER_ROLLBACK_FILE
                        && name != DELETE_QUORUM_COMMITTED_FILE)
                {
                    safe_receipt_dir = false;
                }
                if entry.file_name() == DELETE_QUORUM_COMMITTED_FILE {
                    has_quorum_receipt = file_type.is_file();
                    continue;
                }
                let Some(transaction) = entry
                    .file_name()
                    .to_str()
                    .and_then(|name| delete_transaction_marker_id(name, DELETE_DATA_DIR_MARKER_PREFIX))
                else {
                    continue;
                };
                match entry.file_type().await {
                    Ok(file_type) if file_type.is_file() => {
                        transactions.insert(transaction);
                    }
                    Ok(_) => {}
                    Err(err) if err.kind() == ErrorKind::NotFound => {}
                    Err(err) => return Err(to_file_error(err).into()),
                }
            }
            if has_quorum_receipt
                && safe_receipt_dir
                && let Some(transaction) = data_dir
                    .file_name()
                    .and_then(|name| name.to_str())
                    .and_then(|name| Uuid::parse_str(name).ok())
            {
                transactions.insert(transaction);
            }
        }
        let mut legacy = BTreeSet::new();
        for transaction in transactions {
            let rollback = object_path.join(transaction.to_string());
            let mut recovery_owned = false;
            for name in [delete_recovery::PREPARED, delete_recovery::TARGET, delete_recovery::FINISHED] {
                recovery_owned |= fs::try_exists(rollback.join(name)).await.map_err(to_file_error)?;
            }
            if let Ok(metadata) = fs::symlink_metadata(rollback.join(DELETE_QUORUM_COMMITTED_FILE)).await {
                recovery_owned |= metadata.len() > 0;
            }
            if !recovery_owned {
                legacy.insert(transaction);
            }
        }
        Ok(legacy)
    }

    async fn finish_version_delete(
        &self,
        volume: &str,
        object: &str,
        rollback_dir: Uuid,
        preserve_prefix_children: bool,
        namespace_owner: Option<Arc<dyn Send + Sync>>,
        source_owner: Option<&multipart_source_abort::MultipartDeleteOwner>,
    ) -> Result<(bool, bool)> {
        if volume == RUSTFS_META_MULTIPART_BUCKET && source_owner.is_none() {
            return Err(DiskError::ConditionalDeleteConflict);
        }

        let object_path = self.io_get_object_path(volume, object)?;
        let prepared_path = if preserve_prefix_children {
            let prepared_rel = format!("{object}/{rollback_dir}/{}", delete_recovery::PREPARED);
            #[cfg(target_os = "macos")]
            {
                let candidate = object_path.join(rollback_dir.to_string()).join(delete_recovery::PREPARED);
                if candidate.as_os_str().len() > os::MACOS_PATH_LIMIT {
                    Some(candidate)
                } else {
                    Some(self.io_get_object_path(volume, &prepared_rel)?)
                }
            }
            #[cfg(not(target_os = "macos"))]
            {
                Some(self.io_get_object_path(volume, &prepared_rel)?)
            }
        } else {
            None
        };
        let recovery_scope = delete_recovery::recovery_operation_scope();
        #[cfg(target_os = "macos")]
        let scan_pub_root = self.publication_root.clone();
        let matching_data_dirs = self
            .blocking_queue
            .run_cancellable(move |is_cancelled| {
                let entries = match std::fs::read_dir(&object_path) {
                    Ok(entries) => entries,
                    Err(err) if err.kind() == ErrorKind::NotFound => return Ok(Vec::new()),
                    Err(err) => return Err(err),
                };
                let recovery_owned = match prepared_path {
                    Some(ref path) => {
                        #[cfg(target_os = "macos")]
                        if path.as_os_str().len() > os::MACOS_PATH_LIMIT {
                            let rb_dir = object_path.join(rollback_dir.to_string());
                            macos_rollback::stat_child(&rb_dir, delete_recovery::PREPARED, &scan_pub_root)?.is_some()
                        } else {
                            std::fs::exists(path)?
                        }
                        #[cfg(not(target_os = "macos"))]
                        {
                            std::fs::exists(path)?
                        }
                    }
                    None => false,
                };
                let prefix = if recovery_owned {
                    RECOVERY_DELETE_DATA_DIR_MARKER_PREFIX
                } else {
                    DELETE_DATA_DIR_MARKER_PREFIX
                };
                let marker_name = format!("{prefix}{rollback_dir}");
                let mut matched = Vec::new();
                for (idx, entry) in
                    delete_recovery::recovery_entries(entries, recovery_scope.as_ref().map(|scope| scope.budget.as_ref()))
                        .enumerate()
                {
                    if idx & 63 == 0 && is_cancelled() {
                        return Err(std::io::Error::other("blocking namespace operation cancelled"));
                    }
                    let entry = entry?;
                    let Some(data_dir) = entry.file_name().to_str().and_then(|data_dir| Uuid::parse_str(data_dir).ok()) else {
                        continue;
                    };
                    let entry_path = entry.path();
                    #[cfg(target_os = "macos")]
                    if entry_path.as_os_str().len() + 80 > os::MACOS_PATH_LIMIT {
                        if let Some((kind, _)) = macos_rollback::stat_child(&entry_path, &marker_name, &scan_pub_root)?
                            && kind.is_file()
                        {
                            matched.push(data_dir);
                        }
                        continue;
                    }
                    match std::fs::metadata(entry_path.join(&marker_name)) {
                        Ok(metadata) if metadata.is_file() => matched.push(data_dir),
                        Ok(_) => continue,
                        Err(err) if err.kind() == ErrorKind::NotFound => continue,
                        Err(err) => return Err(err),
                    }
                }
                Ok(matched)
            })
            .await
            .map_err(to_file_error)?;
        let mut first_err = None;
        let found = !matching_data_dirs.is_empty();
        let mut deferred = false;
        for data_dir in matching_data_dirs {
            let path = format!("{object}/{data_dir}");
            let options = DeleteOptions {
                recursive: true,
                old_data_dir: (preserve_prefix_children || !crate::bucket::utils::is_meta_bucketname(volume))
                    .then_some(rollback_dir),
                ..Default::default()
            };
            let result = match source_owner {
                Some(owner) => {
                    self.delete_data_dir_with_source_owner(volume, &path, options, owner.clone().chain(namespace_owner.clone()))
                        .await
                }
                None => {
                    self.delete_data_dir_with_namespace_owner(volume, &path, options, namespace_owner.clone())
                        .await
                }
            };
            match result {
                Ok(DataDirDeleteStatus::Deferred) => deferred = true,
                Ok(DataDirDeleteStatus::Deleted) => {}
                Err(err) if err == DiskError::FileNotFound || err == DiskError::VolumeNotFound => {}
                Err(err) if first_err.is_none() => first_err = Some(err),
                Err(_) => {}
            }
        }
        first_err.map_or(Ok((found, !deferred)), Err)
    }

    async fn abort_reserved_version_delete_with_failure(
        &self,
        object_dir: &Path,
        rollback_dir: Uuid,
        volume: &str,
        object: &str,
        failure: DeleteRollbackFailure,
    ) -> DiskError {
        let xl_path = object_dir.join(STORAGE_FORMAT_FILE);
        restore_delete_rollback_after_error(
            object_dir,
            &xl_path,
            Some(rollback_dir),
            volume,
            object,
            failure,
            &self.publication_root,
        )
        .await
    }

    /// Execute every deferred data-dir deletion pending on `volume` right now,
    /// even while snapshot leases are still held. Bucket deletion requires it:
    /// a streaming reader defers the physical cleanup of an already-deleted
    /// version, and a non-force `delete_volume` would otherwise fail closed
    /// with `VolumeNotEmpty` on those remnants even though the bucket is
    /// logically empty. The still-active readers keep their open descriptors;
    /// only path-based reopens observe the removal.
    async fn settle_pending_snapshot_deletes(&self, volume: &str) {
        let pending: Vec<(SnapshotLeaseKey, SnapshotPendingDelete)> = {
            let mut registry = self.snapshot_leases.lock();
            registry
                .entries
                .iter_mut()
                .filter(|(key, entry)| key.volume == volume && !entry.deleting && entry.pending_delete.is_some())
                .map(|(key, entry)| {
                    entry.deleting = true;
                    (key.clone(), entry.pending_delete.clone().expect("filtered on Some"))
                })
                .collect()
        };
        let pending: Vec<(SnapshotLeaseDeleteClaim, SnapshotPendingDelete)> = pending
            .into_iter()
            .map(|(key, opts)| (SnapshotLeaseDeleteClaim::new(&self.snapshot_leases, key), opts))
            .collect();

        for (claim, opts) in pending {
            let key = claim.key.clone();
            let result = self.run_pending_snapshot_delete(claim, &opts).await;
            if let Err(err) = &result {
                warn!(
                    volume = %key.volume,
                    path = %key.path,
                    error = %err,
                    "failed to settle deferred data-dir deletion before volume removal"
                );
            }
        }
    }
}

/// Shard windows at least this large are copy-bound: reading them concurrently
/// beats one serial blocking pass, while smaller windows stay coalesced to save
/// blocking-pool round trips.
#[cfg(unix)]
const LOCAL_BATCH_PARALLEL_MIN_SHARD_BYTES: usize = 512 * 1024;

/// Positioned reads for local EC shard files, returned in request order.
///
/// Small windows share a single `spawn_blocking`, collapsing per-shard
/// blocking-pool round-trips that dominate warm GET fan-out on single-node
/// multi-disk topologies. When every window reaches
/// `LOCAL_BATCH_PARALLEL_MIN_SHARD_BYTES`, each shard gets its own dispatch so
/// copies and device reads proceed concurrently.
///
/// Enforces the process-wide in-flight read memory budget before allocating
/// shard buffers and binds each permit to the returned [`Bytes`] lifetime.
#[cfg(all(unix, test))]
pub(crate) async fn batch_shard_pread(requests: Vec<(std::path::PathBuf, usize, usize)>) -> Vec<Result<Bytes>> {
    let lengths: Vec<usize> = requests.iter().map(|(_, _, length)| *length).collect();
    let Some(permits) = crate::set_disk::read_budget::global_in_flight_read_budget().try_reserve_batch(&lengths) else {
        return (0..requests.len())
            .map(|_| Err(crate::set_disk::read_budget::in_flight_read_budget_exhausted_error()))
            .collect();
    };
    let permitted = requests
        .into_iter()
        .zip(permits)
        .map(|((path, offset, length), permit)| (path, offset, length, permit))
        .collect();
    batch_shard_pread_with_permits(permitted).await
}

#[cfg(unix)]
pub(crate) type PermittedShardPreadRequest = (std::path::PathBuf, usize, usize, crate::set_disk::read_budget::ReadMemoryPermit);

/// Positioned reads for local EC shard files with pre-reserved in-flight byte
/// permits, returned in request order.
#[cfg(unix)]
pub(crate) async fn batch_shard_pread_with_permits(requests: Vec<PermittedShardPreadRequest>) -> Vec<Result<Bytes>> {
    if requests.len() < 2
        || requests
            .iter()
            .any(|(_, _, length, _)| *length < LOCAL_BATCH_PARALLEL_MIN_SHARD_BYTES)
    {
        return batch_shard_pread_blocking(requests).await;
    }
    futures::future::join_all(requests.into_iter().map(|request| batch_shard_pread_blocking(vec![request])))
        .await
        .into_iter()
        .flatten()
        .collect()
}

/// Read every request in turn inside one `spawn_blocking`.
#[cfg(unix)]
async fn batch_shard_pread_blocking(requests: Vec<PermittedShardPreadRequest>) -> Vec<Result<Bytes>> {
    let n = requests.len();
    let metrics = rustfs_io_metrics::LocalBatchReadMetrics::capture();
    let submitted = metrics.as_ref().map(|_| std::time::Instant::now());
    #[cfg(feature = "diagnostic-local-batch")]
    let diagnostic = crate::diagnostics::batch_read_diagnostics::Sample::capture();
    tokio::task::spawn_blocking(move || {
        use rustfs_io_metrics::LocalBatchReadStage;
        use std::os::unix::fs::OpenOptionsExt;

        // The disabled build expands directly to the original operation.
        macro_rules! diagnostic_stage {
            ($stage:ident, $index:expr, $operation:expr) => {{
                #[cfg(feature = "diagnostic-local-batch")]
                {
                    crate::diagnostics::batch_read_diagnostics::measure(
                        diagnostic.as_ref(),
                        crate::diagnostics::batch_read_diagnostics::Stage::$stage,
                        $index,
                        $operation,
                    )
                }
                #[cfg(not(feature = "diagnostic-local-batch"))]
                {
                    $operation()
                }
            }};
        }
        #[cfg(feature = "diagnostic-local-batch")]
        let _dispatch = diagnostic
            .as_ref()
            .map(|sample| tracing::dispatcher::set_default(sample.dispatch()));
        #[cfg(feature = "diagnostic-local-batch")]
        let execution = diagnostic.as_ref().map(|sample| {
            sample.worker_started();
            sample.start()
        });
        let execution_started = metrics.as_ref().map(|_| std::time::Instant::now());
        if let (Some(metrics), Some(submitted)) = (&metrics, submitted) {
            metrics.record_stage(LocalBatchReadStage::QueueWait, true, submitted.elapsed());
            metrics.record_batch(n);
        }
        let mut results = Vec::with_capacity(n);
        for (file_path, offset, length, permit) in requests {
            #[cfg(feature = "diagnostic-local-batch")]
            let _index = results.len();
            let mut total = 0usize;
            let r = (|| -> Result<Bytes> {
                let end = offset.checked_add(length).ok_or(DiskError::FileCorrupt)?;
                let end = u64::try_from(end).map_err(|_| DiskError::FileCorrupt)?;
                // Bind validation and reads to one descriptor. Nonblocking open
                // lets corrupt non-regular entries fail without waiting on a FIFO.
                let file = diagnostic_stage!(Open, _index, || measure_local_batch_stage(
                    metrics.as_deref(),
                    LocalBatchReadStage::Open,
                    || std::fs::OpenOptions::new()
                        .read(true)
                        .custom_flags(libc::O_NONBLOCK)
                        .open(&file_path)
                        .map_err(DiskError::from),
                ))?;
                let meta = diagnostic_stage!(Metadata, _index, || measure_local_batch_stage(
                    metrics.as_deref(),
                    LocalBatchReadStage::Metadata,
                    || file.metadata().map_err(DiskError::from),
                ))?;
                if !meta.is_file() || meta.len() < end {
                    return Err(DiskError::FileCorrupt);
                }

                let mut buf = diagnostic_stage!(Allocation, _index, || Ok::<_, DiskError>(Vec::with_capacity(length)))?;
                if length > 0 {
                    diagnostic_stage!(Read, _index, || measure_local_batch_stage(
                        metrics.as_deref(),
                        LocalBatchReadStage::Read,
                        || {
                            // Preload just this window and disable automatic readahead
                            // on this descriptor. Leave the rest of the shard resident:
                            // a subsequent range read may need pages warmed by another request.
                            #[cfg(target_os = "linux")]
                            if let (Ok(start), Ok(len)) = (u64::try_from(offset), u64::try_from(length)) {
                                let _ = rustix::fs::fadvise(&file, 0, None, rustix::fs::Advice::Random);
                                let _ = rustix::fs::fadvise(
                                    &file,
                                    start,
                                    std::num::NonZeroU64::new(len),
                                    rustix::fs::Advice::WillNeed,
                                );
                            }
                            // `with_capacity` reserves exactly `length` bytes, so each
                            // positioned read fills only the remaining requested span
                            // without zero-initializing it first.
                            while total < length {
                                let position = u64::try_from(offset + total).map_err(|_| DiskError::FileCorrupt)?;
                                let nbytes = match rustix::io::pread(&file, rustix::buffer::spare_capacity(&mut buf), position) {
                                    Ok(nbytes) => nbytes,
                                    Err(rustix::io::Errno::INTR) => continue,
                                    Err(err) => return Err(DiskError::from(std::io::Error::from(err))),
                                };
                                if nbytes == 0 {
                                    return Err(DiskError::FileCorrupt);
                                }
                                total += nbytes;
                            }
                            // `Advice::Random` above already disables kernel
                            // sequential readahead on this descriptor so a cold
                            // window read only brings in its own pages without
                            // evicting subsequent hot stripes of multi-stripe
                            // objects via `Advice::DontNeed`.
                            Ok::<_, DiskError>(())
                        }
                    ))?;
                }
                Ok(permit.wrap_vec(buf))
            })();
            #[cfg(feature = "diagnostic-local-batch")]
            if let Some(sample) = &diagnostic {
                sample.shard_result(_index, length, total, r.is_ok());
            }
            if let Some(metrics) = &metrics {
                metrics.record_shard(r.is_ok(), length, total);
            }
            results.push(r);
        }
        #[cfg(feature = "diagnostic-local-batch")]
        if let (Some(sample), Some(started)) = (&diagnostic, execution) {
            sample.finish(
                crate::diagnostics::batch_read_diagnostics::Stage::Execution,
                None,
                started,
                results.iter().all(Result::is_ok),
            );
        }
        if let (Some(metrics), Some(started)) = (&metrics, execution_started) {
            metrics.record_stage(LocalBatchReadStage::Execution, results.iter().all(Result::is_ok), started.elapsed());
        }
        results
    })
    .await
    .unwrap_or_else(|e| {
        let msg = format!("spawn_blocking join: {e}");
        (0..n).map(|_| Err(DiskError::other(msg.clone()))).collect()
    })
}

#[cfg(unix)]
fn measure_local_batch_stage<T>(
    metrics: Option<&rustfs_io_metrics::LocalBatchReadMetrics>,
    stage: rustfs_io_metrics::LocalBatchReadStage,
    operation: impl FnOnce() -> Result<T>,
) -> Result<T> {
    let started = metrics.map(|_| std::time::Instant::now());
    let result = operation();
    if let (Some(metrics), Some(started)) = (metrics, started) {
        metrics.record_stage(stage, result.is_ok(), started.elapsed());
    }
    result
}

fn classify_check_parts_stat_error(err: std::io::Error) -> DiskError {
    let e: DiskError = to_file_error(err).into();
    match e {
        DiskError::Io(ref io_err) if is_timeout_io_error(io_err) => DiskError::Timeout,
        DiskError::Io(ref io_err) if is_hardware_or_mount_io_error(io_err) => DiskError::FaultyDisk,
        other => other,
    }
}

fn should_propagate_check_parts_error(err: &DiskError) -> bool {
    matches!(
        err,
        DiskError::FaultyDisk | DiskError::UnformattedDisk | DiskError::DiskNotFound | DiskError::Timeout
    )
}

impl LocalDisk {
    async fn check_deferred_org_volume(&self, org_volume: &str) -> Result<()> {
        let org_volume_path = self.io_get_bucket_path(org_volume)?;
        if !skip_access_checks(org_volume) {
            cached_access(&org_volume_path)
                .await
                .map_err(|e| to_access_error(e, DiskError::VolumeAccessDenied))?;
        }
        Ok(())
    }

    async fn check_parts_with_stat<F, Fut>(
        &self,
        volume: &str,
        path: &str,
        fi: &FileInfo,
        mut stat_part: F,
    ) -> Result<CheckPartsResp>
    where
        F: FnMut(PathBuf) -> Fut,
        Fut: std::future::Future<Output = std::io::Result<std::fs::Metadata>>,
    {
        let layout = fi.validate(ValidationMode::RequireErasure)?.ok_or(DiskError::FileCorrupt)?;
        let volume_dir = self.io_get_bucket_path(volume)?;
        let file_path = self.io_get_object_path(volume, path)?;
        check_path_length(file_path.to_string_lossy().as_ref())?;
        let mut resp = CheckPartsResp {
            results: vec![0; fi.parts.len()],
        };

        for (i, part) in fi.parts.iter().enumerate() {
            let part_path = self.io_get_object_path(
                volume,
                path_join_buf(&[
                    path,
                    &fi.data_dir.map_or_else(|| "".to_string(), |dir| dir.to_string()),
                    &format!("part.{}", part.number),
                ])
                .as_str(),
            )?;

            debug!(
                event = EVENT_DISK_LOCAL_CHECK_PARTS,
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
                path = ?part_path,
                part_number = part.number,
                state = "checking",
                "Disk local check_parts state changed"
            );

            match stat_part(part_path.clone()).await {
                Ok(st) => {
                    if st.is_dir() {
                        resp.results[i] = CHECK_PART_FILE_NOT_FOUND;
                        continue;
                    }
                    let expected_size = layout.shard_file_size(part.size).ok_or(DiskError::FileCorrupt)?;
                    let expected_size = u64::try_from(expected_size).map_err(|_| DiskError::FileCorrupt)?;
                    if st.len() < expected_size {
                        resp.results[i] = CHECK_PART_FILE_CORRUPT;
                        continue;
                    }

                    resp.results[i] = CHECK_PART_SUCCESS;
                }
                Err(err) => {
                    debug!(
                        event = EVENT_DISK_LOCAL_CHECK_PARTS,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
                        path = ?part_path,
                        part_number = part.number,
                        state = "part_stat_failed",
                        error = ?err,
                        "Disk local check_parts state changed"
                    );

                    let e = classify_check_parts_stat_error(err);

                    if e == DiskError::FileNotFound {
                        if !skip_access_checks(volume)
                            && let Err(access_err) = cached_access(&volume_dir).await
                        {
                            if access_err.kind() == ErrorKind::NotFound {
                                resp.results[i] = CHECK_PART_VOLUME_NOT_FOUND;
                                continue;
                            }
                            let volume_err = classify_check_parts_stat_error(access_err);
                            if should_propagate_check_parts_error(&volume_err) {
                                return Err(volume_err);
                            }
                        }
                        resp.results[i] = CHECK_PART_FILE_NOT_FOUND;
                    } else if should_propagate_check_parts_error(&e) {
                        // Propagate drive/mount/timeout faults directly so DiskStore health tracking
                        // isolates the failing drive and heal maps the error to offline
                        // (`CHECK_PART_DISK_NOT_FOUND`) instead of swallowing it as `CHECK_PART_UNKNOWN`.
                        return Err(e);
                    } else {
                        error!(
                            event = EVENT_DISK_LOCAL_CHECK_PARTS,
                            component = LOG_COMPONENT_ECSTORE,
                            subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
                            path = ?file_path,
                            part_number = part.number,
                            state = "file_stat_failed",
                            error = ?e,
                            "Disk local check_parts state changed"
                        );
                    }
                    continue;
                }
            }
        }

        Ok(resp)
    }
}

#[cfg(unix)]
// Consume the entire file, including a mismatched tail, so I/O errors still fail the update.
fn control_file_matches(mut file: impl std::io::Read, mut expected: Option<&[u8]>) -> std::io::Result<bool> {
    let mut chunk = [0; 32 * 1024];
    loop {
        match file.read(&mut chunk) {
            Ok(0) => return Ok(expected == Some(&[])),
            Ok(n) => expected = expected.and_then(|bytes| bytes.strip_prefix(&chunk[..n])),
            Err(err) if err.kind() == ErrorKind::Interrupted => continue,
            Err(err) => return Err(err),
        }
    }
}

fn invalidate_append_directory_synced(cache: &ParkingLotMutex<HashSet<PathBuf>>, path: &Path) {
    let mut synced = cache.lock();
    if !synced.is_empty() {
        synced.retain(|cached| !cached.starts_with(path));
    }
}

#[async_trait::async_trait]
impl DiskAPI for LocalDisk {
    async fn list_multipart_index_roots(
        &self,
        bucket: &str,
        marker: Option<&str>,
    ) -> Result<crate::disk::multipart_index::MultipartIndexPage> {
        self.multipart_index_page(bucket, marker).await
    }

    async fn supports_guarded_delete_versions(&self) -> Result<()> {
        Ok(())
    }
    async fn delete_versions_guarded_recoverable(
        &self,
        volume: &str,
        versions: Vec<GuardedFileInfoVersions>,
        opts: DeleteOptions,
    ) -> Vec<Option<DiskError>> {
        self.delete_versions_guarded_with_namespace_owner(volume, versions, opts, None)
            .await
    }
    async fn delete_version_recoverable(
        &self,
        volume: &str,
        object: &str,
        file_info: FileInfo,
        force_del_marker: bool,
        mut opts: DeleteOptions,
    ) -> Result<()> {
        super::validate_delete_recovery_options(&opts)?;
        if object.starts_with('/') {
            return Err(DiskError::InvalidPath);
        }
        opts.recoverable_delete = true;
        self.delete_version(volume, object, file_info, force_del_marker, opts).await
    }
    async fn delete_versions_recoverable(
        &self,
        volume: &str,
        versions: Vec<FileInfoVersions>,
        mut opts: DeleteOptions,
    ) -> Vec<Option<DiskError>> {
        if let Err(err) = super::validate_delete_recovery_options(&opts) {
            return vec![Some(err); versions.len()];
        }
        if versions.iter().any(|version| version.name.starts_with('/')) {
            return vec![Some(DiskError::InvalidPath); versions.len()];
        }
        opts.recoverable_delete = true;
        self.delete_versions(volume, versions, opts).await
    }
    async fn has_delete_transaction_evidence(&self, volume: &str, object: &str) -> Result<bool> {
        self.delete_recovery_has_evidence(volume, object).await
    }
    async fn discover_delete_transactions_bounded(
        &self,
        volume: &str,
        object: &str,
        max_entries: u32,
    ) -> Result<super::BoundedDeleteRecoveryDiscovery> {
        self.delete_recovery_discover_bounded(volume, object, max_entries).await
    }
    async fn discover_delete_transactions(
        &self,
        volume: &str,
        object: Option<&str>,
        cursor: Option<super::DeleteRecoveryCursor>,
        limit: u32,
    ) -> Result<super::DeleteRecoveryPage> {
        self.delete_recovery_discover(volume, object, cursor, limit).await
    }
    async fn settle_delete_transaction_bounded(
        &self,
        volume: &str,
        request: super::BoundedDeleteRecoverySettlement,
        namespace_owner: Option<Arc<dyn Send + Sync>>,
    ) -> Result<super::BoundedDeleteRecoverySettlementReply> {
        self.delete_recovery_settle_bounded(volume, request, namespace_owner).await
    }
    async fn inspect_delete_transaction_bounded(
        &self,
        volume: &str,
        object: &str,
        transaction: Uuid,
        max_entries: u32,
    ) -> Result<super::BoundedDeleteRecoveryInspection> {
        self.delete_recovery_inspect_bounded(volume, object, transaction, max_entries)
            .await
    }
    async fn inspect_delete_transaction(
        &self,
        volume: &str,
        object: &str,
        transaction: Uuid,
    ) -> Result<super::DeleteRecoveryInspection> {
        self.delete_recovery_inspect(volume, object, transaction).await
    }
    async fn settle_delete_transaction(
        &self,
        volume: &str,
        object: &str,
        transaction: Uuid,
        expected_fingerprint: super::DeleteRecoveryDigest,
        action: super::DeleteRecoveryAction,
    ) -> Result<super::DeleteRecoveryInspection> {
        self.delete_recovery_settle(volume, object, transaction, expected_fingerprint, action, None)
            .await
    }
    fn to_string(&self) -> String {
        self.root.to_string_lossy().to_string()
    }

    fn is_local(&self) -> bool {
        true
    }

    fn host_name(&self) -> String {
        self.endpoint.host_port()
    }

    async fn is_online(&self) -> bool {
        true
    }

    fn endpoint(&self) -> Endpoint {
        self.current_endpoint()
    }

    async fn close(&self) -> Result<()> {
        if let Some(history) = self.publication_history.as_ref() {
            history.invalidate();
        }
        let io_root = self.io_root();
        clear_part_txn_receipts_under(io_root, &self.root);
        delete_recovery::clear_delete_receipts_under(io_root, &self.root);
        // This disk instance is being retired (e.g. replaced by renew_disk on
        // reconnect). Drop its cached descriptors so a replacement instance's
        // invalidations are never defeated by this one continuing to serve stale
        // fds through operations still holding a snapshot of it
        // (rustfs/backlog#1177).
        self.io_backend.clear_cached_fds().await;
        Ok(())
    }

    fn path(&self) -> PathBuf {
        self.root.clone()
    }

    fn get_disk_location(&self) -> DiskLocation {
        let pool_idx = self.endpoint_pool_idx.load(Ordering::Acquire);
        DiskLocation {
            pool_idx: { if pool_idx < 0 { None } else { Some(pool_idx as usize) } },
            set_idx: {
                if self.endpoint.set_idx < 0 {
                    None
                } else {
                    Some(self.endpoint.set_idx as usize)
                }
            },
            disk_idx: {
                if self.endpoint.disk_idx < 0 {
                    None
                } else {
                    Some(self.endpoint.disk_idx as usize)
                }
            },
        }
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn get_disk_id(&self) -> Result<Option<Uuid>> {
        let (id, cached_file_info) = {
            let format_info = self.format_info.read().await;
            let id = format_info.id;
            if format_info.file_info.is_some()
                && id.is_some()
                && let Some(last_check) = format_info.last_check
                && last_check.unix_timestamp() + 1 >= OffsetDateTime::now_utc().unix_timestamp()
            {
                return Ok(id);
            }
            (id, format_info.file_info.clone())
        };

        let file_meta = match self.check_format_json().await {
            Ok(meta) => meta,
            Err(err) => {
                if matches!(err, DiskError::UnformattedDisk | DiskError::DiskNotFound) {
                    let mut format_info = self.format_info.write().await;
                    format_info.id = None;
                    format_info.data = Bytes::new();
                    format_info.file_info = None;
                    format_info.last_check = None;
                    format_info.slot_cohort = None;
                }
                return Err(err);
            }
        };

        if let Some(file_info) = &cached_file_info
            && super::fs::same_file(&file_meta, file_info)
        {
            let mut format_info = self.format_info.write().await;
            format_info.last_check = Some(OffsetDateTime::now_utc());
            drop(format_info);

            return Ok(id);
        }

        debug!("get_disk_id: read format.json");

        let b = self.read_format_json().await?;

        let fm = FormatV3::try_from(b.as_slice()).map_err(|e| {
            warn!(
                event = EVENT_DISK_LOCAL_FORMAT_DECODE_FAILED,
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
                error = ?e,
                "Disk local format decode failed"
            );
            DiskError::CorruptedBackend
        })?;

        let (m, n) = fm.find_disk_index_by_disk_id(fm.erasure.this)?;

        let disk_id = fm.erasure.this;

        if m as i32 != self.endpoint.set_idx || n as i32 != self.endpoint.disk_idx {
            return Err(DiskError::InconsistentDisk);
        }

        let data_bytes: Bytes = b.into();
        let slot_cohort = fm.erasure.sets.get(m).map(|cohort| CachedSlotCohort {
            disk_id,
            data: data_bytes.clone(),
            set: m,
            physical_slot: n,
            disk_ids: cohort.clone(),
        });

        let mut format_info = self.format_info.write().await;
        format_info.id = Some(disk_id);
        format_info.file_info = Some(file_meta);
        format_info.data = data_bytes;
        format_info.last_check = Some(OffsetDateTime::now_utc());
        format_info.slot_cohort = slot_cohort;
        drop(format_info);

        Ok(Some(disk_id))
    }

    async fn set_disk_id(&self, _id: Option<Uuid>) -> Result<()> {
        // No setup is required locally
        Ok(())
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn read_all(&self, volume: &str, path: &str) -> Result<Bytes> {
        crate::hp_guard!("LocalDisk::read_all");
        if volume == RUSTFS_META_BUCKET && path == super::FORMAT_CONFIG_FILE {
            let format_info = self.format_info.read().await;
            if !format_info.data.is_empty() {
                return Ok(format_info.data.clone());
            }
        }

        if volume == RUSTFS_META_BUCKET && pool_meta_native::is_placement_claim(&self.root, volume, path) {
            return placement_claim::read(self, volume, path).await;
        }
        #[cfg(target_os = "macos")]
        if !crate::bucket::utils::is_meta_bucketname(volume)
            && self.io_root().as_os_str().len() + volume.len() + path.len() + 2 > os::MACOS_PATH_LIMIT
            && let Some((object, rollback, file_name)) = macos_rollback::split_rollback_file(path)
        {
            let object_path = self.io_get_object_path(volume, object)?;
            check_path_length(object_path.to_string_lossy().as_ref())?;
            let backup_dir = object_path.join(rollback);
            let full = backup_dir.join(file_name);
            if full.as_os_str().len() > os::MACOS_PATH_LIMIT {
                let (data, _) = read_file_all_macos_rollback(&backup_dir, file_name, &full, &self.publication_root).await?;
                return Ok(data);
            }
            self.check_valid_path(&full)?;
            let (data, _) = read_file_all(&full, &self.publication_root).await?;
            return Ok(data);
        }
        let p = self.io_get_object_open_path(volume, path)?;

        let (data, _) = read_file_all(&p, &self.publication_root).await?;

        Ok(data)
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn write_all(&self, volume: &str, path: &str, data: Bytes) -> Result<()> {
        crate::hp_guard!("LocalDisk::write_all");
        self.write_all_public(volume, path, data).await
    }

    async fn append_file_synced(&self, volume: &str, path: &str, data: Bytes) -> Result<()> {
        validate_append_scope(&self.root, self.io_root(), volume, path)?;
        let (volume_dir, file_path) = self.io_get_bucket_and_object_path(volume, path)?;
        if !skip_access_checks(volume) {
            cached_access(&volume_dir)
                .await
                .map_err(|e| to_access_error(e, DiskError::VolumeAccessDenied))?;
        }
        check_path_length(file_path.to_string_lossy().as_ref())?;
        let parent = file_path.parent().map(Path::to_path_buf).ok_or(DiskError::InvalidPath)?;
        let root = self.publication_root.clone();
        let publication_volume_dir = volume_dir.clone();
        let crash_key = path.to_owned();
        let append_directory_synced = Arc::clone(&self.append_directory_synced);
        self.io_backend.invalidate_cached_fd(volume, path).await;
        let result = self
            .blocking_queue
            .run_fsync_cancellable(move |is_cancelled| {
                if is_cancelled() {
                    return Err(std::io::Error::other("blocking namespace operation cancelled"));
                }
                os::record_native_publication(&file_path);
                let directories = os::mkdir_all_below_existing_base_std(&parent, &publication_volume_dir, &root)?;
                dir_listing_cache::with_namespace_change([file_path.as_path()], || {
                    let directories_synced = append_directory_synced.lock().contains(&file_path);
                    let mut file = root.open_append(&file_path)?;
                    std::io::Write::write_all(&mut file, data.as_ref())?;
                    if crash_inject::should_crash_at(CrashPoint::AppendAfterWriteBeforeFsync, &crash_key) {
                        return Err(std::io::Error::other("injected append crash after write before fsync"));
                    }
                    file.sync_data()?;
                    drop(file);
                    if !directories_synced {
                        #[cfg(unix)]
                        os::fsync_directory_guard_std(&directories, &parent, &publication_volume_dir)?;
                        #[cfg(not(unix))]
                        {
                            let _ = &directories;
                            os::fsync_dir_std(&parent)?;
                        }
                        let mut synced = append_directory_synced.lock();
                        if synced.len() >= APPEND_DIRECTORY_SYNC_CACHE_LIMIT {
                            synced.clear();
                        }
                        synced.insert(file_path.clone());
                    }
                    Ok(())
                })
            })
            .await;
        self.io_backend.invalidate_cached_fd(volume, path).await;
        result.map_err(to_file_error)?;
        Ok(())
    }

    async fn write_format_control(&self, path: &str, data: Bytes) -> Result<()> {
        super::validate_format_control_path(path)?;
        let file_path = self.io_get_object_open_path(RUSTFS_META_BUCKET, path)?;
        let base = self.io_root().to_path_buf();
        let root = self.publication_root.clone();
        let backend = Arc::clone(&self.io_backend);
        let format_info = (path == super::FORMAT_CONFIG_FILE).then(|| Arc::clone(&self.format_info));
        let path = path.to_owned();
        let owner = os::acquire_namespace_mutation_lease_with_owner(&self.format_control_key, None).await;
        self.blocking_queue
            .run_fsync_cancellable(move |is_cancelled| {
                let _owner = owner;
                if is_cancelled() {
                    return Err(IoError::new(ErrorKind::Interrupted, "format control publication cancelled"));
                }
                let invalidate = || {
                    backend.invalidate_cached_fds_under(RUSTFS_META_BUCKET, &path);
                    if let Some(format_info) = &format_info {
                        let mut format_info = format_info.blocking_write();
                        format_info.data = Bytes::new();
                        format_info.id = None;
                        format_info.file_info = None;
                        format_info.last_check = None;
                        format_info.slot_cohort = None;
                    }
                };
                // The native owner outlives a cancelled RPC. Both invalidations
                // run there, with cache guards released throughout filesystem I/O.
                invalidate();
                let publish = || {
                    let pinned = validate_format_control_publication(&file_path, &data, &base, &root)?;
                    #[cfg(unix)]
                    let mut pinned = pinned;
                    #[cfg(unix)]
                    let leaf = pinned.pop().ok_or(DiskError::InvalidPath)?;
                    #[cfg(not(unix))]
                    let _pinned = pinned;
                    os::replace_multipart_source_metadata_with_leaf_fd(
                        &file_path,
                        &data,
                        &base,
                        &root,
                        #[cfg(unix)]
                        Some(leaf),
                    )
                };
                let result = publish();
                invalidate();
                crate::bucket::metadata_sys::bump_local_meta_mutation_gen();
                result
            })
            .await
            .map_err(to_file_error)
            .map_err(DiskError::from)
    }

    async fn compare_and_update_file(
        &self,
        volume: &str,
        path: &str,
        expected: Option<Bytes>,
        replacement: Option<Bytes>,
    ) -> Result<ConditionalFileUpdate> {
        multipart_staging::reject_native_control_write(&self.root, self.io_root(), volume, path)?;
        if volume == RUSTFS_META_MULTIPART_BUCKET {
            return Err(DiskError::ConditionalDeleteConflict);
        }
        multipart_staging::reject_reserved_anchor(path)?;
        if volume == RUSTFS_META_BUCKET && path.starts_with(super::version_placement::PREFIX) {
            return placement_claim::update(self, volume, path, expected, replacement).await;
        }
        pool_meta_native::reject_raw_path(&self.root, volume, path)?;
        let authority = crate::services::notification_sys::current_mrf_lifecycle_publication();
        let cancelled = SCOPED_CONDITIONAL_FILE_UPDATE
            .try_with(|_| Arc::new(AtomicBool::new(false)))
            .ok();
        let _cancel_on_drop = cancelled.as_ref().map(|flag| MutationCancelOnDrop::new(Arc::clone(flag)));
        let commit_allowed = move || {
            // Check at the commit point under the directory CAS lock. A native
            // worker delayed before the lock must not change a reused slot
            // even when its expected bytes happen to be current again.
            if cancelled.as_ref().is_some_and(|flag| flag.load(Ordering::Acquire)) {
                return Err(DiskError::conditional_file_not_committed(std::io::Error::new(
                    ErrorKind::Interrupted,
                    "conditional file write was cancelled before publication",
                )));
            }
            if authority
                .as_ref()
                .is_some_and(|proof| !crate::services::notification_sys::mrf_lifecycle_writer_fleet_proof_current(proof))
            {
                return Err(DiskError::conditional_file_not_committed(std::io::Error::new(
                    ErrorKind::PermissionDenied,
                    "MRF lifecycle writer authority expired or was revoked",
                )));
            }
            Ok(())
        };
        #[cfg(any(unix, windows))]
        let file_path = self.io_get_object_path(volume, path)?;
        #[cfg(any(unix, windows))]
        let sync_metadata = effective_durability(volume).syncs_recovery_protocol_state();

        #[cfg(unix)]
        let operation = {
            use std::io::Write as _;

            let path = path.to_string();
            os::record_native_publication(&file_path);
            #[cfg(target_os = "linux")]
            let mount_lease = self.mount_lease.clone();
            move |_: &dyn Fn() -> bool| {
                #[cfg(target_os = "linux")]
                let _mount_lease = mount_lease;
                let _listing_ticket = dir_listing_cache::DirMutationTicket::begin([file_path.as_path()]);
                commit_allowed()?;
                #[cfg(test)]
                run_owned_file_before_open(&file_path);
                // A persistent directory lock bounds metadata growth. Removing
                // per-target lock files can split flock ownership across inodes.
                let lock_path = file_path
                    .parent()
                    .ok_or_else(|| std::io::Error::new(ErrorKind::InvalidInput, "conditional file has no parent"))?
                    .join(".rustfs-cas.lock");
                let lock = std::fs::OpenOptions::new()
                    .create(true)
                    .truncate(false)
                    .read(true)
                    .write(true)
                    .open(&lock_path)
                    .map_err(DiskError::conditional_file_not_committed)?;
                os::lock_conditional_file(&lock)?;
                let result = (|| {
                    match std::fs::File::open(&file_path) {
                        Ok(file) => {
                            if !control_file_matches(file, expected.as_deref())? {
                                return Ok(ConditionalFileUpdate::Mismatch);
                            }
                        }
                        Err(err) if err.kind() == ErrorKind::NotFound => {
                            if expected.is_some() {
                                return Ok(ConditionalFileUpdate::Missing);
                            }
                        }
                        Err(err) => return Err(err),
                    }

                    // The comparison proved these are exactly the bytes to restore.
                    let rollback_after_fsync_failure = |parent: &Path| -> std::io::Result<()> {
                        match expected.as_deref() {
                            Some(previous) => {
                                let rollback_temporary =
                                    parent.join(format!(".{}.{}.rollback.tmp", path.replace('/', "_"), Uuid::new_v4()));
                                let rollback_result = (|| -> std::io::Result<()> {
                                    let mut staged = std::fs::OpenOptions::new()
                                        .create_new(true)
                                        .write(true)
                                        .open(&rollback_temporary)?;
                                    staged.write_all(previous)?;
                                    staged.sync_all()?;
                                    std::fs::rename(&rollback_temporary, &file_path)
                                })();
                                if let Err(err) = rollback_result {
                                    let _ = std::fs::remove_file(&rollback_temporary);
                                    return Err(err);
                                }
                            }
                            None => match std::fs::remove_file(&file_path) {
                                Ok(()) => {}
                                Err(err) if err.kind() == ErrorKind::NotFound => {}
                                Err(err) => return Err(err),
                            },
                        }
                        os::fsync_dir_std(parent)
                    };

                    match replacement {
                        Some(replacement) => {
                            let parent = file_path
                                .parent()
                                .ok_or_else(|| std::io::Error::new(ErrorKind::InvalidInput, "conditional file has no parent"))?;
                            let temporary = parent.join(format!(".{}.{}.tmp", path.replace('/', "_"), Uuid::new_v4()));
                            let write_result = (|| -> std::io::Result<()> {
                                let not_committed = DiskError::conditional_file_not_committed;
                                let mut staged = std::fs::OpenOptions::new()
                                    .create_new(true)
                                    .write(true)
                                    .open(&temporary)
                                    .map_err(not_committed)?;
                                staged.write_all(&replacement).map_err(not_committed)?;
                                if sync_metadata {
                                    staged.sync_all().map_err(not_committed)?;
                                }
                                #[cfg(any(test, feature = "test-util"))]
                                os::prepared_publication_test_hooks::run(
                                    os::prepared_publication_test_hooks::Stage::Rename,
                                    &file_path,
                                );
                                // The file CAS lock precedes the brief proof-slot
                                // read; proof updates never acquire disk locks.
                                commit_allowed()?;
                                std::fs::rename(&temporary, &file_path)?;
                                Ok(())
                            })();
                            if let Err(err) = write_result {
                                let _ = std::fs::remove_file(&temporary);
                                return Err(err);
                            }
                            if sync_metadata && let Err(err) = os::fsync_dir_std(parent) {
                                rollback_after_fsync_failure(parent)?;
                                return Err(err);
                            }
                        }
                        None => {
                            commit_allowed()?;
                            std::fs::remove_file(&file_path)?;
                            if sync_metadata
                                && let Some(parent) = file_path.parent()
                                && let Err(err) = os::fsync_dir_std(parent)
                            {
                                rollback_after_fsync_failure(parent)?;
                                return Err(err);
                            }
                        }
                    }
                    Ok(ConditionalFileUpdate::Updated)
                })();
                drop(lock);
                result
            }
        };

        #[cfg(windows)]
        let operation = {
            let publication_root = self.publication_root.clone();
            move |_: &dyn Fn() -> bool| {
                #[cfg(test)]
                run_owned_file_before_open(&file_path);
                os::compare_and_update_control_file(
                    &file_path,
                    expected.as_deref(),
                    replacement.as_deref(),
                    sync_metadata,
                    &publication_root,
                    commit_allowed,
                )
            }
        };

        #[cfg(any(unix, windows))]
        {
            // Only scoped writes are cancellable at commit_allowed. Ordinary CAS
            // must finish even when the queue's response receiver has gone away.
            let result = if sync_metadata {
                self.blocking_queue.run_fsync_cancellable(operation).await
            } else {
                self.blocking_queue.run_cancellable(operation).await
            };
            result.map_err(DiskError::from)
        }

        #[cfg(not(any(unix, windows)))]
        {
            let _ = (volume, path, expected, replacement, commit_allowed);
            Err(DiskError::MethodNotAllowed)
        }
    }

    fn has_replacement_mount_lease(&self) -> bool {
        LocalDisk::has_replacement_mount_lease(self)
    }

    async fn delete(&self, volume: &str, path: &str, opt: DeleteOptions) -> Result<()> {
        self.delete_with_namespace_owner(volume, path, opt, None).await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn verify_file(&self, volume: &str, path: &str, fi: &FileInfo) -> Result<CheckPartsResp> {
        let volume_dir = self.io_get_bucket_path(volume)?;
        if !skip_access_checks(volume)
            && let Err(e) = cached_access(&volume_dir).await
        {
            return Err(to_access_error(e, DiskError::VolumeAccessDenied).into());
        }

        let mut resp = CheckPartsResp {
            results: vec![0; fi.parts.len()],
        };

        let erasure = &fi.erasure;
        let codec_erasure = coding::Erasure::try_new_with_options(
            erasure.data_blocks,
            erasure.parity_blocks,
            erasure.block_size,
            fi.uses_legacy_checksum,
        )
        .map_err(DiskError::from)?;
        fi.validate(ValidationMode::RequireErasure)?;
        let frame_size = crate::object_api::persisted_ec_read_quantum(
            &fi.metadata,
            codec_erasure.block_size,
            codec_erasure.data_shards,
            codec_erasure.shard_size(),
        )
        .map_err(|_| DiskError::FileCorrupt)?
        .unwrap_or_else(|| codec_erasure.shard_size());
        // Staged writes wait for this scan before publication. Bound each stalled read
        // independently so a large shard can keep making progress.
        let read_stall = if volume == RUSTFS_META_TMP_BUCKET {
            get_object_disk_read_timeout()
        } else {
            Duration::ZERO
        };
        for (i, part) in fi.parts.iter().enumerate() {
            let checksum_info = erasure.get_checksum_info(part.number);
            let checksum_algo = if fi.uses_legacy_checksum && checksum_info.algorithm == HashAlgorithm::HighwayHash256S {
                HashAlgorithm::HighwayHash256SLegacy
            } else {
                checksum_info.algorithm
            };
            let part_path = self.io_get_object_path(
                volume,
                path_join_buf(&[
                    path,
                    &fi.data_dir.map_or_else(|| "".to_string(), |dir| dir.to_string()),
                    &format!("part.{}", part.number),
                ])
                .as_str(),
            )?;
            let err = self
                .bitrot_verify(
                    &part_path,
                    codec_erasure.shard_file_size(part.size as i64) as usize,
                    checksum_algo,
                    frame_size,
                    read_stall,
                )
                .await
                .err();
            if !read_stall.is_zero() && matches!(err, Some(DiskError::Timeout)) {
                return Err(DiskError::Timeout);
            }
            resp.results[i] = conv_part_err_to_int(&err);
            if resp.results[i] == CHECK_PART_UNKNOWN
                && let Some(err) = err
            {
                error!(
                    event = EVENT_DISK_LOCAL_CHECK_PARTS,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
                    path = ?part_path,
                    part_number = part.number,
                    state = "bitrot_verify_failed",
                    error = ?err,
                    "Disk local check_parts state changed"
                );
                if err == DiskError::FileAccessDenied {
                    continue;
                }
                info!(
                    event = EVENT_DISK_LOCAL_CHECK_PARTS,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
                    endpoint = %self.endpoint,
                    path = ?part_path,
                    part_number = part.number,
                    state = "unknown",
                    "Disk local check_parts state changed"
                );
            }
        }

        Ok(resp)
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn read_parts(&self, bucket: &str, paths: &[String]) -> Result<Vec<ObjectPartInfo>> {
        if bucket == RUSTFS_META_MULTIPART_BUCKET
            && let Some(first_key) = paths.first()
            && let Some((first_scope, first_dir, first_num)) = multipart_staging::parse_canonical_part_meta_key(first_key)
        {
            let (_, first_source) = build_local_disk_object_path(self.io_root(), RUSTFS_META_MULTIPART_BUCKET, first_scope);
            if multipart_source_state::has_cached_active_multipart_source_part(&first_source, first_dir, first_num) {
                let permit = acquire_context_disk_io_permit().await.map_err(DiskError::Io)?;
                let resolve = self.part_path_resolver();
                let keys = paths.to_owned();
                let cached = spawn_blocking_with_disk_io_permit(permit, move || {
                    let mut parts = Vec::with_capacity(keys.len());
                    let mut verified: Option<(&str, &str, PathBuf)> = None;
                    for key in &keys {
                        let (scope, dir_str, num) = multipart_staging::parse_canonical_part_meta_key(key)?;
                        let same_head = verified
                            .as_ref()
                            .is_some_and(|(prev_scope, prev_dir, _)| *prev_scope == scope && *prev_dir == dir_str);
                        if !same_head {
                            let resolved_data_dir = resolve(RUSTFS_META_MULTIPART_BUCKET, &format!("{scope}/{dir_str}")).ok()?;
                            let source = resolved_data_dir.parent()?.to_path_buf();
                            verified = Some((scope, dir_str, source));
                        }
                        let (_, expected_dir, source) = verified.as_ref()?;
                        parts.push(multipart_source_state::get_active_multipart_source_part_with_head_in_dir(
                            source,
                            Some(*expected_dir),
                            num,
                            same_head,
                        )?);
                    }
                    Some(parts)
                })
                .await
                .map_err(DiskError::from)?;
                if let Some(parts) = cached {
                    return Ok(parts);
                }
            }
        }
        let volume_dir = self.io_get_bucket_path(bucket)?;
        stream::iter(0..paths.len())
            .map(|index| self.read_part_metadata(bucket, &volume_dir, &paths[index]))
            .buffered(PART_METADATA_READ_CONCURRENCY)
            .try_fold(Vec::with_capacity(paths.len()), |mut parts, part| async move {
                parts.push(part);
                Ok(parts)
            })
            .await
    }
    #[tracing::instrument(level = "trace", skip_all)]
    async fn check_parts(&self, volume: &str, path: &str, fi: &FileInfo) -> Result<CheckPartsResp> {
        self.check_parts_with_stat(volume, path, fi, |part_path| async move { lstat(&part_path).await })
            .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn prepare_part_transaction(
        &self,
        src_volume: &str,
        src_path: &str,
        dst_volume: &str,
        dst_path: &str,
        meta: Bytes,
    ) -> Result<()> {
        multipart_staging::reject_native_control_write(&self.root, self.io_root(), src_volume, src_path)?;
        multipart_staging::reject_native_control_write(&self.root, self.io_root(), dst_volume, dst_path)?;
        multipart_staging::reject_noncanonical_scope(&self.root, self.io_root(), src_volume, src_path)?;
        let usage_owner = self.usage_watch_binding.owner(src_volume, None);
        let usage_owner = if src_volume == dst_volume {
            usage_owner
        } else {
            self.usage_watch_binding.owner(dst_volume, usage_owner)
        };
        // Lock ordering: usage_owner -> UploadEntry.lock -> NamespaceMutationLock.
        let upload_lock = self.lookup_multipart_upload_lock(dst_volume, dst_path, true)?;
        let source_owner = Self::acquire_multipart_source_owner_with_handle(upload_lock.as_ref(), false, usage_owner).await;
        let (src_volume_dir, src_file_path) = self.io_get_bucket_and_object_path(src_volume, src_path)?;
        let (dst_volume_dir, dst_file_path) = self.io_get_bucket_and_object_path(dst_volume, dst_path)?;
        let admission = self.multipart_source_admission_after_validated_part_path(dst_volume, dst_path)?;
        if !skip_access_checks(src_volume) {
            super::fs::access_std(&src_volume_dir).map_err(|err| to_access_error(err, DiskError::VolumeAccessDenied))?;
        }
        if !skip_access_checks(dst_volume) {
            super::fs::access_std(&dst_volume_dir).map_err(|err| to_access_error(err, DiskError::VolumeAccessDenied))?;
        }

        let dst_meta_path = self.io_get_object_open_path(dst_volume, &format!("{dst_path}.meta"))?;
        let transaction_path = self.io_get_object_open_path(dst_volume, &crate::disk::part_transaction_path(dst_path))?;
        for path in [&src_file_path, &dst_file_path, &dst_meta_path, &transaction_path] {
            check_path_length(path.to_string_lossy().as_ref())?;
        }

        let durability = effective_durability(dst_volume);
        let part = ObjectPartInfo::unmarshal(&meta)?;
        if part.number == 0
            || dst_file_path
                .file_name()
                .and_then(|name| name.to_str())
                .and_then(|name| name.strip_prefix("part."))
                .filter(|s| !s.starts_with('0') && s.bytes().all(|b| b.is_ascii_digit()))
                .and_then(|s| s.parse::<usize>().ok())
                != Some(part.number)
        {
            return Err(DiskError::FileCorrupt);
        }
        let integrity_prep = if let Some(integrity) = part.integrity.clone() {
            integrity.validate()?;
            if usize::try_from(integrity.number).map_err(|_| DiskError::FileCorrupt)? != part.number
                || usize::try_from(integrity.size).map_err(|_| DiskError::FileCorrupt)? != part.size
            {
                return Err(DiskError::FileCorrupt);
            }
            let proof_name = integrity.file_name();
            let source = src_file_path.parent().ok_or(DiskError::FileCorrupt)?.join(&proof_name);
            let destination = dst_file_path.parent().ok_or(DiskError::FileCorrupt)?.join(&proof_name);
            check_path_length(source.to_string_lossy().as_ref())?;
            check_path_length(destination.to_string_lossy().as_ref())?;
            let expected_len = u64::try_from(integrity.index_size()?).map_err(|_| DiskError::FileCorrupt)?;
            Some((integrity, source, destination, expected_len))
        } else {
            None
        };
        let sync = durability.syncs_data_shards() || durability.syncs_metadata_files() || durability.syncs_commit_directories();
        let publication_root = self.publication_root.clone();
        let admission_source = admission.as_ref().map(|a| a.source().to_path_buf());
        let admission_source_for_err = admission_source.clone();
        let part_number = part.number;
        os::record_native_publication(&transaction_path);
        let txn_namespace_lock = os::lookup_namespace_mutation_lock(&transaction_path);
        let lease = os::acquire_namespace_mutation_lease_with_lock_and_queue(
            &txn_namespace_lock,
            Arc::clone(&self.blocking_queue),
            source_owner,
        )
        .await;
        let res = match os::run_blocking_namespace_operation_with_sync(
            lease,
            sync,
            move || -> std::io::Result<Result<(PathBuf, PreparedPartTxnReceipt)>> {
                if let Some(ref source) = admission_source {
                    multipart_source_state::begin_active_multipart_part_transaction(source, part_number);
                }
                let inner_res: std::io::Result<Result<(PathBuf, PreparedPartTxnReceipt)>> = (|| {
                    if let Some(ref admission) = admission
                        && let Err(err) = admission.validate()
                    {
                        return Ok(Err(to_file_error(err).into()));
                    }
                    let Some(transaction_parent) = transaction_path.parent() else {
                        return Ok(Err(DiskError::InvalidPath));
                    };
                    #[cfg(all(any(test, feature = "test-util"), not(windows)))]
                    let has_hooks = os::prepared_publication_test_hooks::has_any_hooks();
                    #[cfg(not(all(any(test, feature = "test-util"), not(windows))))]
                    let has_hooks = false;
                    let precondition = has_hooks
                        .then(|| admission.as_ref().map(|check| check.precondition()))
                        .flatten();

                    #[cfg(unix)]
                    let src_parent_fd = (!has_hooks)
                        .then(|| {
                            src_file_path
                                .parent()
                                .and_then(|p| open_part_dir_fd(&publication_root, p).ok())
                        })
                        .flatten()
                        .map(Arc::new);
                    #[cfg(not(unix))]
                    let src_parent_fd: Option<Arc<std::fs::File>> = None;

                    #[cfg(unix)]
                    let (mut txn_parent_fd, txn_parent_missing) = if !has_hooks {
                        match open_part_dir_fd(&publication_root, transaction_parent) {
                            Ok(fd) => (Some(Arc::new(fd)), false),
                            Err(err) if err.kind() == ErrorKind::NotFound => (None, true),
                            Err(_) => (None, false),
                        }
                    } else {
                        (None, false)
                    };
                    #[cfg(not(unix))]
                    let (txn_parent_fd, txn_parent_missing): (Option<Arc<std::fs::File>>, bool) = (None, false);

                    #[cfg(unix)]
                    let src_is_file =
                        if let (Some(src_p_fd), Some(src_name)) = (src_parent_fd.as_deref(), src_file_path.file_name()) {
                            use rustix::fs::{AtFlags, FileType, statat};
                            match statat(src_p_fd, src_name, AtFlags::SYMLINK_NOFOLLOW) {
                                Ok(stat) => FileType::from_raw_mode(stat.st_mode).is_file(),
                                Err(err) => return Ok(Err(to_file_error(std::io::Error::from(err)).into())),
                            }
                        } else {
                            match std::fs::symlink_metadata(&src_file_path) {
                                Ok(source) => source.is_file(),
                                Err(err) => return Ok(Err(to_file_error(err).into())),
                            }
                        };
                    #[cfg(not(unix))]
                    let src_is_file = match std::fs::symlink_metadata(&src_file_path) {
                        Ok(source) => source.is_file(),
                        Err(err) => return Ok(Err(to_file_error(err).into())),
                    };
                    if !src_is_file {
                        return Ok(Err(DiskError::FileAccessDenied));
                    }

                    #[cfg(unix)]
                    if !txn_parent_missing {
                        if let (Some(txn_p_fd), Some(tx_name)) = (txn_parent_fd.as_deref(), transaction_path.file_name()) {
                            use rustix::fs::{AtFlags, FileType, statat};
                            match statat(txn_p_fd, tx_name, AtFlags::SYMLINK_NOFOLLOW) {
                                Err(rustix::io::Errno::NOENT) => {}
                                Ok(stat) if FileType::from_raw_mode(stat.st_mode).is_symlink() => {
                                    return Ok(Err(DiskError::InvalidPath));
                                }
                                Ok(_) => return Ok(Err(DiskError::FileAccessDenied)),
                                Err(err) => return Ok(Err(to_file_error(std::io::Error::from(err)).into())),
                            }
                        } else {
                            match std::fs::symlink_metadata(&transaction_path) {
                                Err(err) if err.kind() == ErrorKind::NotFound => {}
                                Ok(m) if m.file_type().is_symlink() => return Ok(Err(DiskError::InvalidPath)),
                                Ok(_) => return Ok(Err(DiskError::FileAccessDenied)),
                                Err(err) => return Ok(Err(to_file_error(err).into())),
                            }
                        }
                    }
                    #[cfg(not(unix))]
                    let _ = txn_parent_missing;
                    #[cfg(not(unix))]
                    match std::fs::symlink_metadata(&transaction_path) {
                        Err(err) if err.kind() == ErrorKind::NotFound => {}
                        Ok(m) if m.file_type().is_symlink() => return Ok(Err(DiskError::InvalidPath)),
                        Ok(_) => return Ok(Err(DiskError::FileAccessDenied)),
                        Err(err) => return Ok(Err(to_file_error(err).into())),
                    }
                    let mut created_transaction_parent = false;
                    if let Some((integrity, source, destination, expected_len)) = integrity_prep {
                        let presynced_proof = take_presynced_tmp_file(&source);
                        // A presync receipt skips the sync after validating the proof bound to this transaction.
                        let verify_and_sync = (|| -> std::io::Result<bool> {
                            #[cfg(unix)]
                            let mut file =
                                if let (Some(src_p_fd), Some(src_name)) = (src_parent_fd.as_deref(), source.file_name()) {
                                    use rustix::fs::{Mode, OFlags, openat};
                                    match openat(
                                        src_p_fd,
                                        src_name,
                                        OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
                                        Mode::empty(),
                                    ) {
                                        Ok(fd) => std::fs::File::from(fd),
                                        Err(rustix::io::Errno::LOOP | rustix::io::Errno::ISDIR) => return Ok(false),
                                        Err(err) => return Err(std::io::Error::from(err)),
                                    }
                                } else {
                                    let stat = std::fs::symlink_metadata(&source)?;
                                    if !stat.is_file() || stat.len() != expected_len {
                                        return Ok(false);
                                    }
                                    os::open_file_for_sync_std(&source)?
                                };
                            #[cfg(not(unix))]
                            let mut file = {
                                let stat = std::fs::symlink_metadata(&source)?;
                                if !stat.is_file() || stat.len() != expected_len {
                                    return Ok(false);
                                }
                                os::open_file_for_sync_std(&source)?
                            };
                            #[cfg(unix)]
                            if src_parent_fd.is_some() {
                                let stat = file.metadata()?;
                                if !stat.is_file() || stat.len() != expected_len {
                                    return Ok(false);
                                }
                            }
                            let mut header = [0u8; rustfs_filemeta::shard_integrity::INDEX_HEADER_SIZE];
                            std::io::Read::read_exact(&mut file, &mut header)?;
                            if header != integrity.index_header() {
                                return Ok(false);
                            }
                            if durability.syncs_data_shards() && !presynced_proof {
                                file.sync_all()?;
                            }
                            Ok(true)
                        })();
                        match verify_and_sync {
                            Ok(true) => {}
                            Ok(false) => return Ok(Err(DiskError::FileCorrupt)),
                            Err(err) => return Ok(Err(to_file_error(err).into())),
                        }
                        // Publish the immutable generation before preparing the part switch.
                        // Rollback retains the old generation; an unreferenced new index is
                        // reclaimed with the upload directory if preparation is interrupted.
                        // Defer the parent directory fsync to the transaction_parent fsync
                        // below when both live in the same parent directory.
                        let same_parent = destination.parent() == transaction_path.parent();
                        #[cfg(unix)]
                        if !has_hooks && same_parent && txn_parent_missing && txn_parent_fd.is_none() {
                            txn_parent_fd = create_and_open_part_dir_fd(&publication_root, transaction_parent)
                                .ok()
                                .map(Arc::new);
                        }
                        #[cfg(unix)]
                        let fast_idx_renamed = if !has_hooks
                            && same_parent
                            && let (Some(src_p_fd), Some(dst_p_fd), Some(src_name), Some(dst_name)) = (
                                src_parent_fd.as_deref(),
                                txn_parent_fd.as_deref(),
                                source.file_name(),
                                destination.file_name(),
                            ) {
                            #[cfg(test)]
                            if let Err(err) = os::multipart_source_syscall_failures::check(
                                os::multipart_source_syscall_failures::Stage::Rename,
                                &destination,
                            ) {
                                return Ok(Err(to_file_error(err).into()));
                            }
                            os::record_native_publication(&destination);
                            match rustix::fs::renameat(src_p_fd, src_name, dst_p_fd, dst_name) {
                                Ok(()) => true,
                                Err(err) => return Ok(Err(to_file_error(std::io::Error::from(err)).into())),
                            }
                        } else {
                            false
                        };
                        #[cfg(not(unix))]
                        let fast_idx_renamed = false;

                        if !fast_idx_renamed
                            && let Err(err) = os::rename_all_with_precondition_and_parent_sync_std(
                                &source,
                                &destination,
                                &dst_volume_dir,
                                &publication_root,
                                precondition.as_deref(),
                                durability.syncs_commit_directories() && !same_parent,
                            )
                        {
                            return Ok(Err(to_file_error(err).into()));
                        }
                        created_transaction_parent = same_parent;
                    }

                    #[cfg(unix)]
                    if txn_parent_fd.is_none() {
                        if !has_hooks && txn_parent_missing {
                            txn_parent_fd = create_and_open_part_dir_fd(&publication_root, transaction_parent)
                                .ok()
                                .map(Arc::new);
                        }
                        if txn_parent_fd.is_none() {
                            txn_parent_fd = match open_part_dir_fd(&publication_root, transaction_parent) {
                                Ok(fd) => Some(Arc::new(fd)),
                                Err(err) if err.kind() == ErrorKind::NotFound => {
                                    if let Err(err) = std::fs::create_dir_all(transaction_parent) {
                                        return Ok(Err(to_file_error(err).into()));
                                    }
                                    open_part_dir_fd(&publication_root, transaction_parent).ok().map(Arc::new)
                                }
                                Err(_) => {
                                    if !created_transaction_parent && let Err(err) = std::fs::create_dir_all(transaction_parent) {
                                        return Ok(Err(to_file_error(err).into()));
                                    }
                                    None
                                }
                            };
                        }
                    }
                    #[cfg(not(unix))]
                    if !created_transaction_parent && let Err(err) = std::fs::create_dir_all(transaction_parent) {
                        return Ok(Err(to_file_error(err).into()));
                    }
                    let staging_name = format!(".part-txn-{}", Uuid::new_v4());
                    let staging_path = transaction_parent.join(&staging_name);
                    let txn_dir_fd = match mkdir_and_open_part_txn_dir(txn_parent_fd.as_deref(), &staging_name, &staging_path) {
                        Ok(fd) => fd,
                        Err(err) => return Ok(Err(to_file_error(err).into())),
                    };

                    let prepare_result = (|| -> std::io::Result<(bool, bool)> {
                        // Create new.meta first inside the private staging directory (which is
                        // published atomically by rename_in_same_dir_fd below) so absent old-part
                        // markers can share its immutable inode via linkat instead of allocating
                        // a second inode with openat(O_CREAT) + close.
                        let new_meta_path = staging_path.join(PART_TRANSACTION_NEW_META);
                        let mut new_meta =
                            create_new_in_dir_fd(txn_dir_fd.as_deref(), PART_TRANSACTION_NEW_META, &new_meta_path)?;
                        std::io::Write::write_all(&mut new_meta, &meta)?;
                        if durability.syncs_metadata_files() {
                            new_meta.sync_data()?;
                        }
                        // Windows rejects renaming a directory while one of its children is
                        // still open, even when the child handle shares delete access.
                        drop(new_meta);
                        let _ = link_in_same_dir_fd(
                            txn_dir_fd.as_deref(),
                            PART_TRANSACTION_NEW_META,
                            &new_meta_path,
                            PART_TRANSACTION_PUBLISH_META,
                            &staging_path.join(PART_TRANSACTION_PUBLISH_META),
                        );

                        let old_data_absent = staging_path.join(PART_TRANSACTION_OLD_DATA_ABSENT);
                        let old_meta_absent = staging_path.join(PART_TRANSACTION_OLD_META_ABSENT);
                        let absent_link_source = Some((PART_TRANSACTION_NEW_META, new_meta_path.as_path()));
                        let had_old_data = snapshot_part_transaction_file(
                            &dst_file_path,
                            txn_parent_fd.as_deref(),
                            &staging_path.join(PART_TRANSACTION_OLD_DATA),
                            txn_dir_fd.as_deref(),
                            PART_TRANSACTION_OLD_DATA,
                            &old_data_absent,
                            PART_TRANSACTION_OLD_DATA_ABSENT,
                            absent_link_source,
                        )?;
                        let had_old_meta = snapshot_part_transaction_file(
                            &dst_meta_path,
                            txn_parent_fd.as_deref(),
                            &staging_path.join(PART_TRANSACTION_OLD_META),
                            txn_dir_fd.as_deref(),
                            PART_TRANSACTION_OLD_META,
                            &old_meta_absent,
                            PART_TRANSACTION_OLD_META_ABSENT,
                            absent_link_source,
                        )?;
                        let sync_overwrite_backup = durability.syncs_recovery_protocol_state() && (had_old_data || had_old_meta);
                        if sync_overwrite_backup {
                            os::fsync_directory_handle_std(&staging_path, txn_dir_fd.as_deref())?;
                        }
                        rename_in_same_dir_fd(
                            txn_parent_fd.as_deref(),
                            Some(&staging_name),
                            &staging_path,
                            transaction_path.file_name().and_then(|n| n.to_str()),
                            &transaction_path,
                        )?;
                        if sync_overwrite_backup {
                            os::fsync_directory_handle_std(transaction_parent, txn_parent_fd.as_deref())?;
                        }
                        Ok((had_old_data, had_old_meta))
                    })();

                    let (had_old_data, had_old_meta) = match prepare_result {
                        Ok(flags) => flags,
                        Err(err) => {
                            drop(src_parent_fd);
                            drop(txn_dir_fd);
                            drop(txn_parent_fd);
                            let _ = remove_dir_all_if_exists(&staging_path);
                            return Ok(Err(to_file_error(err).into()));
                        }
                    };
                    Ok(Ok((
                        transaction_path.clone(),
                        PreparedPartTxnReceipt {
                            src_volume_dir,
                            dst_volume_dir,
                            src_file_path,
                            dst_file_path,
                            dst_meta_path,
                            transaction_path,
                            meta,
                            part_info: part,
                            had_old_data,
                            had_old_meta,
                            admission,
                            upload_lock,
                            txn_namespace_lock,
                            src_parent_fd,
                            txn_dir_fd,
                            txn_parent_fd,
                        },
                    )))
                })();
                if !matches!(inner_res, Ok(Ok(_)))
                    && let Some(ref source) = admission_source
                {
                    multipart_source_state::invalidate_active_multipart_source_head(source);
                }
                inner_res
            },
        )
        .await
        {
            Ok(inner) => inner,
            Err(err) => {
                if let Some(ref source) = admission_source_for_err {
                    multipart_source_state::invalidate_active_multipart_source_head(source);
                }
                return Err(to_file_error(err).into());
            }
        };
        let (txn_path, entry) = res?;
        put_prepared_part_txn_receipt(&txn_path, entry);
        Ok(())
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn settle_part_transaction(&self, volume: &str, path: &str, action: PartTransactionAction) -> Result<()> {
        multipart_staging::reject_noncanonical_scope(&self.root, self.io_root(), volume, path)?;
        let usage_owner = self.usage_watch_binding.owner(volume, None);
        let txn_rel_path = crate::disk::part_transaction_path(path);
        let txn_open_path = self.io_get_object_open_path(volume, &txn_rel_path).ok();
        let cached_upload_lock = txn_open_path.as_deref().and_then(|txn_open| {
            PUBLISHED_PART_TXN_RECEIPTS
                .with_get(txn_open, |entry| entry.upload_lock.clone())
                .or_else(|| PREPARED_PART_TXN_RECEIPTS.with_get(txn_open, |entry| entry.upload_lock.clone()))
        });
        // Lock ordering: usage_owner -> UploadEntry.lock -> NamespaceMutationLock.
        let upload_lock = match cached_upload_lock {
            Some(lock) => lock,
            None => self.lookup_multipart_upload_lock(volume, path, true)?,
        };
        let source_owner = Self::acquire_multipart_source_owner_with_handle(upload_lock.as_ref(), false, usage_owner).await;
        let cached_published = txn_open_path.as_deref().and_then(take_published_part_txn_receipt);
        if cached_published.is_none()
            && let Some(ref txn_open) = txn_open_path
        {
            let _ = take_prepared_part_txn_receipt(txn_open);
        }
        let (
            current_data_path,
            current_meta_path,
            transaction_path,
            skip_obsolete_read_on_commit,
            cached_old_flags,
            admission,
            cached_txn_namespace_lock,
            mut txn_dir_fd,
            mut txn_parent_fd,
        ) = match cached_published {
            Some(entry) => (
                entry.current_data_path,
                entry.current_meta_path,
                entry.transaction_path,
                !entry.had_old_meta,
                Some((entry.had_old_data, entry.had_old_meta)),
                entry.admission,
                Some(entry.txn_namespace_lock),
                entry.txn_dir_fd,
                entry.txn_parent_fd,
            ),
            None => {
                let admission = self.multipart_source_admission(volume, path, true, false)?;
                let (_, current_data_path) = self.io_get_bucket_and_object_path(volume, path)?;
                let current_meta_path = self.io_get_object_path(volume, &format!("{path}.meta"))?;
                let transaction_path = self.io_get_object_path(volume, &txn_rel_path)?;
                for candidate in [&current_data_path, &current_meta_path, &transaction_path] {
                    check_path_length(candidate.to_string_lossy().as_ref())?;
                }
                (
                    current_data_path,
                    current_meta_path,
                    transaction_path,
                    false,
                    None,
                    admission,
                    None,
                    None,
                    None,
                )
            }
        };
        let admission_source = admission.as_ref().map(|a| a.source().to_path_buf());
        let admission_source_for_err = admission_source.clone();
        let durability = effective_durability(volume);
        let sync = durability.syncs_recovery_protocol_state();
        let part_number = current_data_path
            .file_name()
            .and_then(|name| name.to_str())
            .and_then(|name| name.strip_prefix("part."))
            .and_then(|num| num.parse::<usize>().ok());
        let lease = match cached_txn_namespace_lock {
            Some(ref lock) => {
                os::acquire_namespace_mutation_lease_with_lock_and_queue(lock, Arc::clone(&self.blocking_queue), source_owner)
                    .await
            }
            None => {
                os::acquire_namespace_mutation_lease_with_queue(&transaction_path, Arc::clone(&self.blocking_queue), source_owner)
                    .await
            }
        };

        os::record_native_publication(&current_data_path);
        let res = match os::run_blocking_namespace_operation_with_sync(lease, sync, move || -> std::io::Result<Result<bool>> {
            let inner_res: std::io::Result<Result<bool>> = (|| {
                match check_part_txn_dir_in_parent_fd(
                    txn_parent_fd.as_deref(),
                    transaction_path.file_name().and_then(|n| n.to_str()),
                    &transaction_path,
                )? {
                    Ok(true) => {}
                    Ok(false) => return Ok(Ok(false)),
                    Err(err) => return Ok(Err(err)),
                }

                if let Some(admission) = admission {
                    match admission.validate_part_settlement(&transaction_path) {
                        Ok(true) => {}
                        Ok(false) => return Ok(Ok(false)),
                        Err(err) => return Ok(Err(to_file_error(err).into())),
                    }
                }
                if action == PartTransactionAction::Rollback {
                    if let Err(err) = std::fs::write(transaction_path.join(PART_TRANSACTION_ROLLBACK), []) {
                        return Ok(Err(to_file_error(err).into()));
                    }
                    if durability.syncs_recovery_protocol_state()
                        && let Err(err) = os::fsync_directory_handle_std(&transaction_path, txn_dir_fd.as_deref())
                    {
                        return Ok(Err(to_file_error(err).into()));
                    }
                    if let Err(err) = restore_part_transaction_file(
                        &current_data_path,
                        &transaction_path.join(PART_TRANSACTION_OLD_DATA),
                        &transaction_path.join(PART_TRANSACTION_OLD_DATA_ABSENT),
                        &transaction_path.join("restore.data"),
                    ) {
                        return Ok(Err(to_file_error(err).into()));
                    }
                    if let Err(err) = restore_part_transaction_file(
                        &current_meta_path,
                        &transaction_path.join(PART_TRANSACTION_OLD_META),
                        &transaction_path.join(PART_TRANSACTION_OLD_META_ABSENT),
                        &transaction_path.join("restore.meta"),
                    ) {
                        return Ok(Err(to_file_error(err).into()));
                    }
                    if durability.syncs_recovery_protocol_state()
                        && let Some(parent) = current_data_path.parent()
                        && let Err(err) = os::fsync_directory_handle_std(parent, txn_parent_fd.as_deref())
                    {
                        return Ok(Err(to_file_error(err).into()));
                    }
                }

                let Some(parent) = transaction_path.parent() else {
                    return Ok(Err(DiskError::InvalidPath));
                };
                // Delete only the generation made obsolete by this settled switch.
                // Check the published metadata before removing either proof, so a
                // repeated or interrupted settlement cannot remove a live index.
                let (retained_name, obsolete_name) = match action {
                    PartTransactionAction::Commit => (PART_TRANSACTION_NEW_META, PART_TRANSACTION_OLD_META),
                    PartTransactionAction::Rollback => (PART_TRANSACTION_OLD_META, PART_TRANSACTION_NEW_META),
                };
                if !(action == PartTransactionAction::Commit && skip_obsolete_read_on_commit && !cfg!(test))
                    && let Ok(obsolete) = std::fs::read(transaction_path.join(obsolete_name))
                    && let Ok(obsolete) = ObjectPartInfo::unmarshal(&obsolete)
                    && let Some(integrity) = obsolete.integrity
                    && integrity.validate().is_ok()
                    && usize::try_from(integrity.number).ok() == Some(obsolete.number)
                    && current_data_path.file_name().and_then(|name| name.to_str())
                        == Some(format!("part.{}", obsolete.number).as_str())
                    && let (Ok(current), Ok(retained)) =
                        (std::fs::read(&current_meta_path), std::fs::read(transaction_path.join(retained_name)))
                    && current == retained
                    && ObjectPartInfo::unmarshal(&retained)
                        .ok()
                        .and_then(|part| part.integrity)
                        .as_ref()
                        != Some(&integrity)
                {
                    let obsolete_path = parent.join(integrity.file_name());
                    match unlink_in_dir_fd(txn_parent_fd.as_deref(), &integrity.file_name(), &obsolete_path) {
                        Ok(()) => {}
                        Err(error) if error.kind() == ErrorKind::NotFound => {}
                        Err(error) => return Ok(Err(to_file_error(error).into())),
                    }
                }
                let cleanup_name = format!(".part-txn-settled-{}", Uuid::new_v4());
                let cleanup_path = parent.join(&cleanup_name);
                if let Err(err) = rename_in_same_dir_fd(
                    txn_parent_fd.as_deref(),
                    transaction_path.file_name().and_then(|n| n.to_str()),
                    &transaction_path,
                    Some(&cleanup_name),
                    &cleanup_path,
                ) {
                    return Ok(Err(to_file_error(err).into()));
                }
                if durability.syncs_recovery_protocol_state()
                    && let Err(err) = os::fsync_directory_handle_std(parent, txn_parent_fd.as_deref())
                {
                    return Ok(Err(to_file_error(err).into()));
                }
                if let Some((had_old_data, had_old_meta)) = cached_old_flags.filter(|_| action == PartTransactionAction::Commit) {
                    let old_data_name = if had_old_data {
                        PART_TRANSACTION_OLD_DATA
                    } else {
                        PART_TRANSACTION_OLD_DATA_ABSENT
                    };
                    let old_meta_name = if had_old_meta {
                        PART_TRANSACTION_OLD_META
                    } else {
                        PART_TRANSACTION_OLD_META_ABSENT
                    };
                    for name in [PART_TRANSACTION_NEW_META, old_data_name, old_meta_name] {
                        let _ = unlink_in_dir_fd(txn_dir_fd.as_deref(), name, &cleanup_path.join(name));
                    }
                    drop(txn_dir_fd.take());
                    let rmdir_res = rmdir_in_dir_fd(txn_parent_fd.as_deref(), &cleanup_name, &cleanup_path);
                    drop(txn_parent_fd.take());
                    if rmdir_res.is_err()
                        && let Err(err) = remove_dir_all_if_exists(&cleanup_path)
                    {
                        return Ok(Err(to_file_error(err).into()));
                    }
                } else {
                    drop(txn_dir_fd.take());
                    drop(txn_parent_fd.take());
                    if let Err(err) = remove_dir_all_if_exists(&cleanup_path) {
                        return Ok(Err(to_file_error(err).into()));
                    }
                }
                Ok(Ok(true))
            })();
            if let Some(ref source) = admission_source {
                let retired_existing_txn = matches!(inner_res, Ok(Ok(true)));
                let committed = matches!(inner_res, Ok(Ok(_))) && action == PartTransactionAction::Commit;
                multipart_source_state::finish_active_multipart_part_transaction(
                    source,
                    part_number,
                    committed,
                    retired_existing_txn,
                );
            }
            inner_res
        })
        .await
        {
            Ok(inner) => inner,
            Err(err) => {
                if let Some(ref source) = admission_source_for_err {
                    multipart_source_state::invalidate_active_multipart_source_head(source);
                }
                return Err(to_file_error(err).into());
            }
        };
        res?;

        self.io_backend.invalidate_cached_fd(volume, path).await;
        Ok(())
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn rename_part(&self, src_volume: &str, src_path: &str, dst_volume: &str, dst_path: &str, meta: Bytes) -> Result<()> {
        multipart_staging::reject_native_control_write(&self.root, self.io_root(), src_volume, src_path)?;
        multipart_staging::reject_native_control_write(&self.root, self.io_root(), dst_volume, dst_path)?;
        multipart_staging::reject_noncanonical_scope(&self.root, self.io_root(), src_volume, src_path)?;
        let usage_owner = self.usage_watch_binding.owner(src_volume, None);
        let usage_owner = if src_volume == dst_volume {
            usage_owner
        } else {
            self.usage_watch_binding.owner(dst_volume, usage_owner)
        };
        let src_is_dir = has_suffix(src_path, SLASH_SEPARATOR);
        let dst_is_dir = has_suffix(dst_path, SLASH_SEPARATOR);
        let txn_open_path = (!src_is_dir)
            .then(|| {
                let txn_rel = crate::disk::part_transaction_path(dst_path);
                self.io_get_object_open_path(dst_volume, &txn_rel).ok()
            })
            .flatten();
        let cached_upload_lock = txn_open_path
            .as_deref()
            .and_then(|txn_open| PREPARED_PART_TXN_RECEIPTS.with_get(txn_open, |entry| entry.upload_lock.clone()));
        // Lock ordering: usage_owner -> UploadEntry.lock -> NamespaceMutationLock.
        let upload_lock = match cached_upload_lock {
            Some(lock) => lock,
            None => self.lookup_multipart_upload_lock(dst_volume, dst_path, true)?,
        };
        let source_owner = Self::acquire_multipart_source_owner_with_handle(upload_lock.as_ref(), false, usage_owner).await;
        multipart_staging::reject_reserved_anchor(dst_path)?;
        pool_meta_native::reject_raw_path(&self.root, src_volume, src_path)?;
        pool_meta_native::reject_raw_path(&self.root, dst_volume, dst_path)?;

        if !src_is_dir && dst_is_dir || src_is_dir && !dst_is_dir {
            warn!(
                event = EVENT_DISK_LOCAL_RENAME_REJECTED,
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
                reason = "src_dst_type_mismatch",
                src_is_dir,
                dst_is_dir,
                "Disk local rename rejected"
            );
            return Err(DiskError::FileAccessDenied);
        }

        let cached_prepared = txn_open_path
            .as_deref()
            .and_then(take_prepared_part_txn_receipt)
            .filter(|entry| {
                entry.meta == meta
                    && self
                        .io_get_object_open_path(src_volume, src_path)
                        .is_ok_and(|src_open| src_open == entry.src_file_path)
            });

        let (
            src_volume_dir,
            dst_volume_dir,
            src_file_path,
            dst_file_path,
            dst_meta_path,
            transaction_path,
            preverified_meta_and_old_flags,
            admission,
            cached_part_info,
            cached_txn_namespace_lock,
            mut src_parent_fd,
            txn_dir_fd,
            txn_parent_fd,
        ) = match cached_prepared {
            Some(entry) => (
                entry.src_volume_dir,
                entry.dst_volume_dir,
                entry.src_file_path,
                entry.dst_file_path,
                Some(entry.dst_meta_path),
                Some(entry.transaction_path),
                Some((entry.had_old_data, entry.had_old_meta)),
                entry.admission,
                Some(entry.part_info),
                Some(entry.txn_namespace_lock),
                entry.src_parent_fd,
                entry.txn_dir_fd,
                entry.txn_parent_fd,
            ),
            None => {
                let admission = self.multipart_source_admission(dst_volume, dst_path, true, false)?;
                let (src_volume_dir, src_file_path) = self.io_get_bucket_and_object_path(src_volume, src_path)?;
                let (dst_volume_dir, dst_file_path) = self.io_get_bucket_and_object_path(dst_volume, dst_path)?;
                if !skip_access_checks(src_volume) {
                    super::fs::access_std(&src_volume_dir).map_err(|e| to_access_error(e, DiskError::VolumeAccessDenied))?
                }
                if !skip_access_checks(dst_volume) {
                    super::fs::access_std(&dst_volume_dir).map_err(|e| to_access_error(e, DiskError::VolumeAccessDenied))?
                }

                check_path_length(src_file_path.to_string_lossy().as_ref())?;
                check_path_length(dst_file_path.to_string_lossy().as_ref())?;

                let dst_meta_path = if src_is_dir {
                    None
                } else {
                    let path = self.io_get_object_path(dst_volume, &format!("{dst_path}.meta"))?;
                    check_path_length(path.to_string_lossy().as_ref())?;
                    Some(path)
                };
                let transaction_path = if src_is_dir {
                    None
                } else {
                    Some(self.io_get_object_path(dst_volume, &crate::disk::part_transaction_path(dst_path))?)
                };
                (
                    src_volume_dir,
                    dst_volume_dir,
                    src_file_path,
                    dst_file_path,
                    dst_meta_path,
                    transaction_path,
                    None,
                    admission,
                    None,
                    None,
                    None,
                    None,
                    None,
                )
            }
        };
        let admission_source = admission.as_ref().map(|a| a.source().to_path_buf());

        // UploadPart is acknowledged once this rename lands, so the part data and
        // its directory entry must be durable before we return. Relaxed keeps the
        // part payload fdatasync but leaves the directory entry to the page cache.
        let durability = effective_durability(dst_volume);
        let sync = (durability.syncs_data_shards() && !src_is_dir)
            || durability.syncs_metadata_files()
            || durability.syncs_commit_directories();
        let publication_root = self.publication_root.clone();
        let src_file_for_cleanup = src_file_path.clone();
        let src_volume_for_cleanup = src_volume_dir.clone();
        let meta_for_legacy = meta.clone();
        let lease = os::acquire_namespace_mutation_lease_with_queue(
            &dst_file_path,
            Arc::clone(&self.blocking_queue),
            source_owner.clone(),
        )
        .await;

        type RenamePartOutcome = (
            bool,
            Option<multipart_source_state::FileStamp>,
            Option<(PathBuf, PublishedPartTxnReceipt)>,
        );
        let published_transaction_meta =
            os::run_blocking_namespace_operation_with_sync(lease, sync, move || -> std::io::Result<RenamePartOutcome> {
                if let Some(check) = &admission {
                    check.validate().map_err(to_file_error)?;
                }
                if src_is_dir {
                    let meta_op = lstat_std(&src_file_path).map_err(to_file_error)?;
                    if !meta_op.is_dir() {
                        warn!(
                            event = EVENT_DISK_LOCAL_RENAME_REJECTED,
                            component = LOG_COMPONENT_ECSTORE,
                            subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
                            reason = "src_expected_dir_missing",
                            path = ?src_file_path,
                            "Disk local rename rejected"
                        );
                        return Err(DiskError::FileAccessDenied.into());
                    }

                    // Clear any stale destination before the directory rename. An absent
                    // destination is the normal case when renaming a directory to a new
                    // location, so tolerate NotFound instead of aborting the whole rename
                    // (MinIO's RenameFile ignores osIsNotExist here).
                    if let Err(e) = remove_std(&dst_file_path)
                        && e.kind() != ErrorKind::NotFound
                    {
                        return Err(to_file_error(e));
                    }
                } else {
                    #[cfg(unix)]
                    let is_dir = if let (Some(src_p_fd), Some(src_name)) = (src_parent_fd.as_deref(), src_file_path.file_name()) {
                        use rustix::fs::{AtFlags, FileType, statat};
                        let stat = statat(src_p_fd, src_name, AtFlags::SYMLINK_NOFOLLOW)
                            .map_err(|e| to_file_error(std::io::Error::from(e)))?;
                        FileType::from_raw_mode(stat.st_mode).is_dir()
                    } else {
                        lstat_std(&src_file_path).map_err(to_file_error)?.is_dir()
                    };
                    #[cfg(not(unix))]
                    let is_dir = lstat_std(&src_file_path).map_err(to_file_error)?.is_dir();
                    if is_dir {
                        warn!(
                            event = EVENT_DISK_LOCAL_RENAME_REJECTED,
                            component = LOG_COMPONENT_ECSTORE,
                            subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
                            reason = "src_unexpected_dir",
                            path = ?src_file_path,
                            "Disk local rename rejected"
                        );
                        return Err(DiskError::FileAccessDenied.into());
                    }
                }

                let mut precomputed_publish_stamp = None;
                let transaction_publish_meta = if let Some(transaction_path) = transaction_path.as_ref() {
                    let transaction_meta_path = transaction_path.join(PART_TRANSACTION_NEW_META);
                    let publish_meta_path = transaction_path.join(PART_TRANSACTION_PUBLISH_META);
                    if !cfg!(test)
                        && preverified_meta_and_old_flags.is_some()
                        && let Some(stamp) = part_txn_files_ready_with_stamp(
                            txn_dir_fd.as_deref(),
                            &publish_meta_path,
                            &transaction_meta_path,
                            meta.len() as u64,
                        )
                    {
                        precomputed_publish_stamp = stamp;
                        Some(publish_meta_path)
                    } else {
                        match std::fs::File::open(&transaction_meta_path) {
                            Ok(mut file) => {
                                let file_len = file.metadata().map_err(to_file_error)?.len();
                                if file_len != meta.len() as u64 {
                                    return Err(DiskError::FileCorrupt.into());
                                }
                                let mut expected_meta = Vec::with_capacity(meta.len());
                                std::io::Read::read_to_end(&mut std::io::Read::take(&mut file, file_len), &mut expected_meta)
                                    .map_err(to_file_error)?;
                                drop(file);
                                if expected_meta.as_slice() != meta.as_ref() {
                                    return Err(DiskError::FileCorrupt.into());
                                }

                                remove_file_if_exists(&publish_meta_path).map_err(to_file_error)?;
                                std::fs::hard_link(&transaction_meta_path, &publish_meta_path).map_err(to_file_error)?;
                                Some(publish_meta_path)
                            }
                            // Old peers know only RenamePart. The new coordinator never
                            // reaches rename unless prepare succeeded, so an absent
                            // transaction directory identifies the rolling-upgrade legacy
                            // path. A present directory without new.meta is corruption.
                            Err(err) if err.kind() == ErrorKind::NotFound => match std::fs::metadata(transaction_path) {
                                Ok(_) => return Err(DiskError::FileCorrupt.into()),
                                Err(meta_err) if meta_err.kind() == ErrorKind::NotFound => None,
                                Err(meta_err) => return Err(to_file_error(meta_err)),
                            },
                            Err(err) => return Err(to_file_error(err)),
                        }
                    }
                } else {
                    None
                };

                if durability.syncs_data_shards() && !src_is_dir && !take_presynced_tmp_file(&src_file_path) {
                    os::sync_file(&src_file_path).map_err(to_file_error)?;
                }

                #[cfg(all(any(test, feature = "test-util"), not(windows)))]
                let has_hooks = os::prepared_publication_test_hooks::has_any_hooks();
                #[cfg(not(all(any(test, feature = "test-util"), not(windows))))]
                let has_hooks = false;
                let precondition = has_hooks
                    .then(|| admission.as_ref().map(|check| check.precondition()))
                    .flatten();

                #[cfg(unix)]
                if !has_hooks && !src_is_dir && src_parent_fd.is_none() {
                    src_parent_fd = src_file_path
                        .parent()
                        .and_then(|src_parent_path| open_part_dir_fd(&publication_root, src_parent_path).ok())
                        .map(Arc::new);
                }

                #[cfg(unix)]
                let fast_data_renamed = if !has_hooks
                    && !src_is_dir
                    && let (Some(parent_fd), Some(src_p_fd), Some(src_name), Some(dst_name)) = (
                        txn_parent_fd.as_deref(),
                        src_parent_fd.as_deref(),
                        src_file_path.file_name(),
                        dst_file_path.file_name(),
                    ) {
                    #[cfg(test)]
                    os::multipart_source_syscall_failures::check(
                        os::multipart_source_syscall_failures::Stage::Rename,
                        &dst_file_path,
                    )
                    .map_err(to_file_error)?;
                    os::record_native_publication(&dst_file_path);
                    let rename_started = rustfs_io_metrics::put_stage_timer();
                    let rename_res = rustix::fs::renameat(src_p_fd, src_name, parent_fd, dst_name).map_err(std::io::Error::from);
                    rustfs_io_metrics::record_put_object_stage_duration_from(
                        rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_RENAME_SYSCALL,
                        rename_started,
                    );
                    rename_res.map_err(to_file_error)?;
                    if durability.syncs_commit_directories() && transaction_publish_meta.is_none() {
                        let parent = dst_file_path
                            .parent()
                            .ok_or_else(|| std::io::Error::other("source metadata parent is missing"))
                            .map_err(to_file_error)?;
                        os::fsync_directory_handle_std(parent, Some(parent_fd)).map_err(to_file_error)?;
                    }
                    true
                } else {
                    false
                };
                #[cfg(not(unix))]
                let fast_data_renamed = false;

                if !fast_data_renamed {
                    os::rename_all_with_precondition_and_parent_sync_std(
                        &src_file_path,
                        &dst_file_path,
                        &dst_volume_dir,
                        &publication_root,
                        precondition.as_deref(),
                        durability.syncs_commit_directories() && transaction_publish_meta.is_none(),
                    )
                    .map_err(to_file_error)?;
                }

                if cfg!(test) || src_is_dir {
                    let dst_meta = lstat_std(&dst_file_path).map_err(to_file_error)?;
                    if src_is_dir != dst_meta.is_dir() {
                        warn!(
                            event = EVENT_DISK_LOCAL_RENAME_REJECTED,
                            component = LOG_COMPONENT_ECSTORE,
                            subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
                            reason = "dst_type_changed_after_rename",
                            path = ?dst_file_path,
                            "Disk local rename rejected"
                        );
                        return Err(DiskError::FileAccessDenied.into());
                    }
                }

                if let Some(transaction_publish_meta) = transaction_publish_meta {
                    let dst_meta_path = dst_meta_path.as_ref().ok_or(DiskError::InvalidPath)?;
                    #[cfg(unix)]
                    let fast_meta_renamed = if !has_hooks
                        && let (Some(dir_fd), Some(parent_fd), Some(dst_meta_name)) =
                            (txn_dir_fd.as_deref(), txn_parent_fd.as_deref(), dst_meta_path.file_name())
                    {
                        #[cfg(test)]
                        os::multipart_source_syscall_failures::check(
                            os::multipart_source_syscall_failures::Stage::Rename,
                            dst_meta_path,
                        )
                        .map_err(to_file_error)?;
                        os::record_native_publication(dst_meta_path);
                        let rename_started = rustfs_io_metrics::put_stage_timer();
                        let rename_res = rustix::fs::renameat(dir_fd, PART_TRANSACTION_PUBLISH_META, parent_fd, dst_meta_name)
                            .map_err(std::io::Error::from);
                        rustfs_io_metrics::record_put_object_stage_duration_from(
                            rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_RENAME_SYSCALL,
                            rename_started,
                        );
                        rename_res.map_err(to_file_error)?;
                        if durability.syncs_commit_directories() {
                            let parent = dst_meta_path
                                .parent()
                                .ok_or_else(|| std::io::Error::other("source metadata parent is missing"))
                                .map_err(to_file_error)?;
                            os::fsync_directory_handle_std(parent, Some(parent_fd)).map_err(to_file_error)?;
                        }
                        true
                    } else {
                        false
                    };
                    #[cfg(not(unix))]
                    let fast_meta_renamed = false;

                    if !fast_meta_renamed {
                        precomputed_publish_stamp = None;
                        os::rename_all_with_precondition_and_parent_sync_std(
                            &transaction_publish_meta,
                            dst_meta_path,
                            &dst_volume_dir,
                            &publication_root,
                            precondition.as_deref(),
                            durability.syncs_commit_directories(),
                        )
                        .map_err(to_file_error)?;
                    }

                    drop(src_parent_fd.take());
                    for dir in src_file_path.ancestors().skip(1) {
                        if dir == src_volume_dir.as_path() || !dir.starts_with(&src_volume_dir) || is_root_path(dir) {
                            break;
                        }
                        match std::fs::remove_dir(dir) {
                            Ok(()) => {}
                            Err(err) if is_dir_not_empty_error(&err) || is_benign_object_rmdir_error(&err) => break,
                            Err(err) => {
                                return Err(Error::other(FileAccessDeniedWithContext {
                                    path: dir.to_path_buf(),
                                    source: err,
                                })
                                .into());
                            }
                        }
                    }
                    let published_entry = if let (Some((had_old_data, had_old_meta)), Some(txn_path), Some(meta_path)) =
                        (preverified_meta_and_old_flags, transaction_path, dst_meta_path.as_path().into())
                    {
                        let txn_namespace_lock =
                            cached_txn_namespace_lock.unwrap_or_else(|| os::lookup_namespace_mutation_lock(&txn_path));
                        Some((
                            txn_path.clone(),
                            PublishedPartTxnReceipt {
                                current_data_path: dst_file_path,
                                current_meta_path: meta_path.to_path_buf(),
                                transaction_path: txn_path,
                                had_old_data,
                                had_old_meta,
                                admission,
                                upload_lock,
                                txn_namespace_lock,
                                txn_dir_fd,
                                txn_parent_fd,
                            },
                        ))
                    } else {
                        None
                    };
                    Ok((true, precomputed_publish_stamp, published_entry))
                } else {
                    Ok((false, None, None))
                }
            })
            .await
            .map_err(DiskError::from);
        let (published_transaction_meta, precomputed_publish_stamp) = match published_transaction_meta {
            Ok((published, stamp, maybe_entry)) => {
                if let Some((txn_path, entry)) = maybe_entry {
                    put_published_part_txn_receipt(&txn_path, entry);
                }
                (published, stamp)
            }
            Err(err) => {
                if let Some(ref source) = admission_source {
                    multipart_source_state::invalidate_active_multipart_source_head(source);
                }
                return Err(err);
            }
        };

        if !published_transaction_meta
            && let Err(err) = self
                .write_all_meta_with_namespace_owner(
                    dst_volume,
                    &format!("{dst_path}.meta"),
                    meta_for_legacy.clone(),
                    true,
                    source_owner.clone(),
                )
                .await
        {
            if let Some(ref source) = admission_source {
                multipart_source_state::invalidate_active_multipart_source_head(source);
            }
            return Err(err);
        }
        if !src_is_dir
            && let Some(ref source) = admission_source
            && let Some(part_info) = cached_part_info.or_else(|| ObjectPartInfo::unmarshal(&meta_for_legacy).ok())
        {
            multipart_source_state::record_active_multipart_part_committed(
                source,
                part_info,
                published_transaction_meta.then_some(precomputed_publish_stamp).flatten(),
            );
        }

        if src_is_dir {
            self.io_backend.invalidate_cached_fds_under(src_volume, src_path);
            self.io_backend.invalidate_cached_fds_under(dst_volume, dst_path);
        } else {
            self.io_backend.invalidate_cached_fd(src_volume, src_path).await;
            self.io_backend.invalidate_cached_fd(dst_volume, dst_path).await;
            self.io_backend
                .invalidate_cached_fd(dst_volume, &format!("{dst_path}.meta"))
                .await;
        }

        if !published_transaction_meta && let Some(parent) = src_file_for_cleanup.parent() {
            self.delete_file_with_namespace_owner(
                &src_volume_for_cleanup,
                &parent.to_path_buf(),
                false,
                false,
                source_owner,
                None,
            )
            .await?;
        }

        Ok(())
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn rename_file(&self, src_volume: &str, src_path: &str, dst_volume: &str, dst_path: &str) -> Result<()> {
        let usage_owner = self.usage_watch_binding.owner(src_volume, None);
        let usage_owner = if src_volume == dst_volume {
            usage_owner
        } else {
            self.usage_watch_binding.owner(dst_volume, usage_owner)
        };
        multipart_staging::reject_native_control_write(&self.root, self.io_root(), src_volume, src_path)?;
        multipart_staging::reject_native_control_write(&self.root, self.io_root(), dst_volume, dst_path)?;
        if src_volume == RUSTFS_META_MULTIPART_BUCKET || dst_volume == RUSTFS_META_MULTIPART_BUCKET {
            return Err(DiskError::ConditionalDeleteConflict);
        }
        multipart_staging::reject_reserved_anchor(dst_path)?;
        pool_meta_native::reject_raw_path(&self.root, src_volume, src_path)?;
        pool_meta_native::reject_raw_path(&self.root, dst_volume, dst_path)?;
        crate::hp_guard!("LocalDisk::rename_file");
        let src_volume_dir = self.io_get_bucket_path(src_volume)?;
        let dst_volume_dir = self.io_get_bucket_path(dst_volume)?;
        if !skip_access_checks(src_volume) {
            cached_access(&src_volume_dir)
                .await
                .map_err(|e| to_access_error(e, DiskError::VolumeAccessDenied))?;
        }
        if !skip_access_checks(dst_volume) {
            cached_access(&dst_volume_dir)
                .await
                .map_err(|e| to_access_error(e, DiskError::VolumeAccessDenied))?;
        }

        let src_is_dir = has_suffix(src_path, SLASH_SEPARATOR);
        let dst_is_dir = has_suffix(dst_path, SLASH_SEPARATOR);
        if (dst_is_dir || src_is_dir) && (!dst_is_dir || !src_is_dir) {
            return Err(Error::from(DiskError::FileAccessDenied));
        }

        let src_file_path = self.io_get_object_path(src_volume, src_path)?;
        check_path_length(src_file_path.to_string_lossy().as_ref())?;

        let dst_file_path = self.io_get_object_path(dst_volume, dst_path)?;
        check_path_length(dst_file_path.to_string_lossy().as_ref())?;

        if src_is_dir {
            let meta_op = match lstat(&src_file_path).await {
                Ok(meta) => Some(meta),
                Err(e) => {
                    let e: DiskError = to_file_error(e).into();
                    if e != DiskError::FileNotFound {
                        return Err(e);
                    } else {
                        None
                    }
                }
            };

            if let Some(meta) = meta_op
                && !meta.is_dir()
            {
                return Err(DiskError::FileAccessDenied);
            }

            // Clear any stale destination before the directory rename. An absent
            // destination is the normal case when renaming a directory to a new
            // location, so tolerate NotFound instead of aborting the whole rename
            // (MinIO's RenameFile ignores osIsNotExist here).
            if let Err(e) = os::remove_with_owner(&dst_file_path, usage_owner.clone()).await
                && e.kind() != ErrorKind::NotFound
            {
                return Err(to_file_error(e).into());
            }
        }

        os::rename_all_with_owner(
            &src_file_path,
            &dst_file_path,
            &dst_volume_dir,
            &self.publication_root,
            usage_owner.clone(),
        )
        .await?;

        // Both ends changed identity: the source path no longer exists and the
        // destination now resolves to a different inode (backlog#1145).
        if src_is_dir {
            self.io_backend.invalidate_cached_fds_under(src_volume, src_path);
            self.io_backend.invalidate_cached_fds_under(dst_volume, dst_path);
        } else {
            self.io_backend.invalidate_cached_fd(src_volume, src_path).await;
            self.io_backend.invalidate_cached_fd(dst_volume, dst_path).await;
        }

        if let Some(parent) = src_file_path.parent() {
            let _ = self
                .delete_file_with_namespace_owner(&src_volume_dir, &parent.to_path_buf(), false, false, usage_owner, None)
                .await;
        }

        Ok(())
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn create_file(&self, origvolume: &str, volume: &str, path: &str, file_size: i64) -> Result<FileWriter> {
        self.create_file_with_cache_reclaim(origvolume, volume, path, file_size, false)
            .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn create_file_with_cache_reclaim(
        &self,
        origvolume: &str,
        volume: &str,
        path: &str,
        _file_size: i64,
        reclaim_cache_on_close: bool,
    ) -> Result<FileWriter> {
        // Normal PUT streams into the internal staging volume and is covered
        // by rename_data. A raw stream into a live user volume has no retained
        // physical completion owner, so it revokes the watch capability.
        self.usage_watch_binding.mark_uncovered_user_stream(volume);
        multipart_staging::reject_native_control_write(&self.root, self.io_root(), volume, path)?;
        multipart_staging::reject_reserved_anchor(path)?;
        multipart_staging::reject_noncanonical_scope(&self.root, self.io_root(), volume, path)?;
        if volume == RUSTFS_META_MULTIPART_BUCKET {
            return Err(DiskError::ConditionalDeleteConflict);
        }
        pool_meta_native::reject_raw_path(&self.root, volume, path)?;
        crate::hp_guard!("LocalDisk::create_file");
        let is_tmp_part_or_proof = volume == RUSTFS_META_TMP_BUCKET
            && Path::new(path)
                .file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.starts_with("part.") || (name.starts_with(".part.") && name.contains(".proof.")));
        if !origvolume.is_empty() && !is_tmp_part_or_proof {
            let origvolume_dir = self.io_get_bucket_path(origvolume)?;
            if !skip_access_checks(origvolume) {
                cached_access(origvolume_dir)
                    .await
                    .map_err(|e| to_access_error(e, DiskError::VolumeAccessDenied))?;
            }
        }

        #[cfg(test)]
        let probe_active = os::file_sync_probe::is_active();
        #[cfg(not(test))]
        let probe_active = false;
        let sync_on_close = cfg!(target_os = "linux")
            && !origvolume.is_empty()
            && is_tmp_part_or_proof
            && effective_durability(origvolume).syncs_data_shards()
            && !os::file_fdatasync_group_commit_enabled()
            && !probe_active;
        let mode = if sync_on_close {
            WriteMode::TruncateSync {
                size_hint: _file_size,
                sync_parent_dir: origvolume != RUSTFS_META_MULTIPART_BUCKET,
                reclaim_cache_on_close,
            }
        } else if reclaim_cache_on_close {
            WriteMode::TruncateReclaim { size_hint: _file_size }
        } else {
            WriteMode::Truncate { size_hint: _file_size }
        };
        self.io_backend.open_write(volume, path, mode).await
    }

    async fn rename_file_durable(&self, src_volume: &str, src_path: &str, dst_volume: &str, dst_path: &str) -> Result<()> {
        if src_volume == RUSTFS_META_BUCKET
            && dst_volume == RUSTFS_META_BUCKET
            && src_path == super::FORMAT_BOOTSTRAP_FILE
            && dst_path == super::FORMAT_BOOTSTRAP_DONE_FILE
        {
            return self.retire_format_bootstrap().await;
        }
        let usage_owner = self.usage_watch_binding.owner(src_volume, None);
        let usage_owner = if src_volume == dst_volume {
            usage_owner
        } else {
            self.usage_watch_binding.owner(dst_volume, usage_owner)
        };
        let source = self.io_get_object_path(src_volume, src_path)?;
        let destination = self.io_get_object_path(dst_volume, dst_path)?;
        check_path_length(source.to_string_lossy().as_ref())?;
        check_path_length(destination.to_string_lossy().as_ref())?;
        let durability = effective_durability(dst_volume);
        let stat = fs::symlink_metadata(&source).await.map_err(to_file_error)?;
        if !stat.is_file() {
            return Err(DiskError::FileAccessDenied);
        }
        if durability.syncs_data_shards() {
            let sync_owner = usage_owner.clone();
            #[cfg(target_os = "linux")]
            let mount_lease = self.mount_lease.clone();
            spawn_blocking_with_disk_io_permit(None, move || {
                let _usage_owner = sync_owner;
                #[cfg(target_os = "linux")]
                let _mount_lease = mount_lease;
                os::sync_file(&source)
            })
            .await
            .map_err(DiskError::from)?
            .map_err(to_file_error)?;
        }
        self.rename_file(src_volume, src_path, dst_volume, dst_path).await?;
        if durability.syncs_commit_directories() {
            os::fsync_dir_with_owner(destination.parent().ok_or(DiskError::InvalidPath)?, usage_owner.clone())
                .await
                .map_err(to_file_error)?;
        }
        Ok(())
    }

    #[tracing::instrument(level = "trace", skip_all)]
    // async fn append_file(&self, volume: &str, path: &str, mut r: DuplexStream) -> Result<File> {
    async fn append_file(&self, volume: &str, path: &str) -> Result<FileWriter> {
        self.usage_watch_binding.mark_uncovered_user_stream(volume);
        multipart_staging::reject_native_control_write(&self.root, self.io_root(), volume, path)?;
        multipart_staging::reject_reserved_anchor(path)?;
        multipart_staging::reject_noncanonical_scope(&self.root, self.io_root(), volume, path)?;
        if volume == RUSTFS_META_MULTIPART_BUCKET {
            return Err(DiskError::ConditionalDeleteConflict);
        }
        pool_meta_native::reject_raw_path(&self.root, volume, path)?;
        self.io_backend.open_write(volume, path, WriteMode::Append).await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn read_file(&self, volume: &str, path: &str) -> Result<FileReader> {
        crate::hp_guard!("LocalDisk::read_file");
        if volume == RUSTFS_META_BUCKET && path == super::FORMAT_BOOTSTRAP_FILE {
            return self.open_format_bootstrap_reader(0, 0).await;
        }
        self.io_backend.open_full_read(volume, path).await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn read_file_stream(&self, volume: &str, path: &str, offset: usize, length: usize) -> Result<FileReader> {
        crate::hp_guard!("LocalDisk::read_file_stream");
        if volume == RUSTFS_META_BUCKET && path == super::FORMAT_BOOTSTRAP_FILE {
            return self.open_format_bootstrap_reader(offset, length).await;
        }
        self.io_backend.open_read_stream(volume, path, offset, length).await
    }

    /// File read using mmap-then-copy on Unix or efficient read on non-Unix.
    // SAFETY: Unix unsafe calls in this function only query page size and mmap
    // a read-only file region after bounds and alignment are validated.
    #[allow(unsafe_code)]
    #[tracing::instrument(level = "trace", skip_all)]
    async fn read_file_mmap_copy(&self, volume: &str, path: &str, offset: usize, length: usize) -> Result<Bytes> {
        self.read_file_mmap_copy_with_metrics(volume, path, offset, length, None)
            .await
    }

    /// File read using mmap-then-copy on Unix or efficient read on non-Unix.
    #[tracing::instrument(level = "trace", skip_all)]
    async fn read_file_mmap_copy_with_metrics(
        &self,
        volume: &str,
        path: &str,
        offset: usize,
        length: usize,
        metrics: Option<MmapCopyStageMetrics>,
    ) -> Result<Bytes> {
        if offset.checked_add(length).is_none() {
            return self.io_backend.pread_bytes(volume, path, offset, length, metrics).await;
        }
        let in_flight_permit = crate::set_disk::read_budget::global_in_flight_read_budget()
            .try_reserve(length)
            .ok_or_else(crate::set_disk::read_budget::in_flight_read_budget_exhausted_error)?;
        self.io_backend
            .pread_bytes_budgeted(volume, path, offset, length, in_flight_permit, metrics)
            .await
    }

    /// List a single directory. `count < 0` enumerates the *whole* directory in
    /// one `os::read_dir` call.
    ///
    /// Wide-directory stall hazard (rustfs/backlog#1216, a #2999 sub-class):
    /// the walk caller wraps this whole call in the per-read stall budget
    /// (`with_walk_stall_timeout`, default 5s via
    /// `RUSTFS_DRIVE_WALKDIR_STALL_TIMEOUT_SECS`) as if the entire directory
    /// enumeration were a single read. For a *wide, flat* directory -- one
    /// bucket prefix holding millions of immediate children -- a single
    /// `readdir` of the whole directory can itself exceed the stall budget on a
    /// healthy disk. That trips `DiskError::Timeout`, which the listing path can
    /// escalate to a quorum failure and surface to the client as a ListObjects
    /// 500, even though nothing is actually wrong with the drive.
    ///
    /// This path keeps the legacy one-shot call contract and does not attempt
    /// per-entry timeout segmentation for compatibility reasons. Wide prefix
    /// listing workarounds therefore remain operational: raise
    /// `RUSTFS_DRIVE_WALKDIR_STALL_TIMEOUT_SECS` or use the
    /// high-latency drive-timeout profile from
    /// `get_drive_walkdir_stall_timeout`.
    ///
    /// This is deliberately NOT fixed here by rewriting this one-shot
    /// `os::read_dir` into a streaming/batched readdir with per-chunk timeout
    /// refresh: that is an architecture-level change with high regression
    /// surface (ordering, the `count` contract, quorum merge semantics) and is
    /// tracked as a separate follow-up. Object listing now uses
    /// `scan_dir` + `read_dir_entries_with_walk_stall` to keep wide-prefix
    /// listing resilient while preserving existing full-enumeration behavior.
    #[tracing::instrument(level = "trace", skip_all)]
    async fn list_dir(&self, origvolume: &str, volume: &str, dir_path: &str, count: i32) -> Result<Vec<String>> {
        #[cfg(target_os = "macos")]
        let io_permit = acquire_context_disk_io_permit().await.map_err(DiskError::Io)?;
        #[cfg(not(target_os = "macos"))]
        let _io_permit = acquire_context_disk_io_permit().await.map_err(DiskError::Io)?;
        if !origvolume.is_empty() {
            let origvolume_dir = self.io_get_bucket_path(origvolume)?;
            if !skip_access_checks(origvolume)
                && let Err(e) = access(origvolume_dir).await
            {
                return Err(to_access_error(e, DiskError::VolumeAccessDenied).into());
            }
        }

        let volume_dir = self.io_get_bucket_path(volume)?;
        let dir_path_trimmed = dir_path.trim_start_matches(SLASH_SEPARATOR);
        #[cfg(target_os = "macos")]
        let entries_result = if !crate::bucket::utils::is_meta_bucketname(volume)
            && self.io_root().as_os_str().len() + volume.len() + dir_path_trimmed.len() + 2 > os::MACOS_PATH_LIMIT
            && let Some((object, rollback)) = macos_rollback::split_rollback_dir(dir_path_trimmed)
        {
            let object_path = self.io_get_object_path(volume, object)?;
            check_path_length(object_path.to_string_lossy().as_ref())?;
            let dir_path_abs = object_path.join(rollback);
            if dir_path_abs.as_os_str().len() > os::MACOS_PATH_LIMIT {
                let root = self.publication_root.clone();
                spawn_blocking_with_disk_io_permit(io_permit, move || macos_rollback::list_dir(&dir_path_abs, &root, count))
                    .await
                    .map_err(DiskError::from)?
            } else {
                self.check_valid_path(&dir_path_abs)?;
                read_dir_entries_with_walk_stall(&dir_path_abs, count, None, None).await
            }
        } else {
            let dir_path_abs = self.io_get_object_path(volume, dir_path_trimmed)?;
            read_dir_entries_with_walk_stall(&dir_path_abs, count, None, None).await
        };
        #[cfg(not(target_os = "macos"))]
        let entries_result = {
            let dir_path_abs = self.io_get_object_path(volume, dir_path_trimmed)?;
            read_dir_entries_with_walk_stall(&dir_path_abs, count, None, None).await
        };

        let entries = match entries_result {
            Ok(entries) => entries,
            Err(err)
                if err == DiskError::FileNotFound
                    && !skip_access_checks(volume)
                    && let Err(err) = cached_access(&volume_dir).await =>
            {
                return Err(to_access_error(err, DiskError::VolumeAccessDenied).into());
            }
            Err(err) => return Err(err),
        };

        Ok(entries)
    }

    // TODO(backlog): support io.writer cancellation and early termination in walk_dir
    #[tracing::instrument(level = "trace", skip_all)]
    async fn walk_dir<W: AsyncWrite + Unpin + Send>(&self, opts: WalkDirOptions, wr: &mut W) -> Result<()> {
        #[cfg(test)]
        super::lifecycle_test_io::observe(&opts.bucket, None);
        self.wait_for_startup_cleanup().await;

        if let Some(leaf) = opts.identifier_tree_leaf.as_deref()
            && (!opts.recursive || !opts.base_dir.ends_with('/') || !super::is_identifier_tree_leaf(leaf))
        {
            return Err(DiskError::other("invalid identifier-tree walk options"));
        }

        // Callers that do not pin a stall budget inherit the configured default, so
        // every local walk keeps a liveness bound even when the wrapper-level total
        // timeout is skipped.
        let mut opts = opts;
        if opts.stall_timeout_ms.is_none() {
            opts.stall_timeout_ms = Some(duration_millis(get_drive_walkdir_stall_timeout()));
        }
        let stall = opts.stall_timeout_duration();

        let volume_dir = self.io_get_bucket_path(&opts.bucket)?;

        if !skip_access_checks(&opts.bucket) {
            let _io_permit = acquire_context_disk_io_permit().await.map_err(DiskError::Io)?;
            if let Err(e) = with_walk_stall_deadline(stall, cached_access(&volume_dir)).await? {
                return Err(to_access_error(e, DiskError::VolumeAccessDenied).into());
            }
        }

        let mut wr = wr;

        let mut out = MetacacheWriter::new(&mut wr);

        let mut objs_returned = 0;

        let mut base_object = None;
        if opts.identifier_tree_leaf.is_none() && opts.base_dir.ends_with(SLASH_SEPARATOR) {
            match with_walk_stall_timeout(
                stall,
                self.read_listing_metadata(
                    &opts.bucket,
                    &format!("{}{}", opts.base_dir.trim_end_matches(SLASH_SEPARATOR), GLOBAL_DIR_SUFFIX),
                ),
            )
            .await
            {
                Ok(data) => {
                    let meta = MetaCacheEntry {
                        name: opts.base_dir.clone(),
                        metadata: data.bytes,
                        ..Default::default()
                    };
                    write_metacache_obj(&mut out, &meta).await?;
                    objs_returned += 1;
                }
                Err(Error::FileNotFound | Error::IsNotRegular) => {}
                Err(err) => return Err(err),
            }

            // A plain object shares this directory with its children even when
            // an explicit directory marker exists in the sibling encoded path.
            match with_walk_stall_timeout(stall, self.read_listing_metadata(&opts.bucket, &opts.base_dir)).await {
                Ok(read) => base_object = Some(read),
                Err(Error::FileNotFound | Error::IsNotRegular) => {}
                Err(err) => return Err(err),
            }
        }

        let limit_reached = self
            .scan_dir(
                opts.base_dir.clone(),
                opts.filter_prefix.clone().unwrap_or_default(),
                &opts,
                &mut out,
                &mut objs_returned,
                base_object.is_some(),
                base_object,
            )
            .await?;

        out.close_with_limit_reached(limit_reached).await?;
        Ok(())
    }

    async fn rename_data(
        &self,
        src_volume: &str,
        src_path: &str,
        fi: FileInfo,
        dst_volume: &str,
        dst_path: &str,
    ) -> Result<RenameDataResp> {
        self.rename_data_inner(src_volume, src_path, fi, dst_volume, dst_path, &mut Default::default())
            .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn make_volumes(&self, volumes: Vec<&str>) -> Result<()> {
        for vol in volumes {
            if let Err(e) = self.make_volume(vol).await
                && e != DiskError::VolumeExists
            {
                error!(
                    event = EVENT_DISK_LOCAL_VOLUME_SETUP_FAILED,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
                    volume = vol,
                    operation = "make_volumes",
                    error = %e,
                    "Disk local volume setup failed"
                );
                return Err(e);
            }
            // TODO(backlog): add post-setup disk health verification
        }
        Ok(())
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn bucket_creation_witness(&self, volume: &str) -> Result<Option<os::NativeBucketCreationWitness>> {
        let Some(history) = self.publication_history.as_ref() else {
            return Ok(None);
        };
        let Some(disk_id) = self.get_disk_id().await? else {
            return Ok(None);
        };
        Ok(history.witness(volume, disk_id, Arc::clone(&self.io_backend)))
    }

    async fn make_volume(&self, volume: &str) -> Result<()> {
        if !Self::is_valid_volname(volume) {
            return Err(Error::other("Invalid arguments specified"));
        }

        let volume_dir = self.io_get_bucket_path(volume)?;
        #[cfg(all(test, not(windows)))]
        os::prepared_publication_test_hooks::run(
            os::prepared_publication_test_hooks::Stage::CreateDirectory,
            &self.root.join(volume),
        );

        let fence = self.volume_mutation_fences.fence_for(volume);
        let captured_delete_epoch = fence.lock().delete_epoch;
        let cancelled = Arc::new(AtomicBool::new(false));
        let mut cancel_guard = MutationCancelOnDrop::new(Arc::clone(&cancelled));

        let io_root_worker = self.io_root().to_path_buf();
        #[cfg(test)]
        let hook_disk_root = self.root.clone();
        #[cfg(test)]
        let hook_volume = volume.to_owned();

        enum MakeVolumeWorkerOutcome {
            Created,
            AlreadyExists,
            Fenced,
            AccessError(IoError),
            PathTooLong(DiskError),
            CreateError(IoError),
        }

        let outcome = spawn_blocking_with_resource_ownership(move || {
            #[cfg(test)]
            make_volume_native_worker_test_hooks::run(
                make_volume_native_worker_test_hooks::Stage::BeforeFence,
                &hook_disk_root,
                &hook_volume,
            );

            let outcome = {
                let fence_state = fence.lock();
                if cancelled.load(Ordering::Acquire)
                    || fence_state.delete_epoch != captured_delete_epoch
                    || fence_state.active_deletes > 0
                {
                    MakeVolumeWorkerOutcome::Fenced
                } else {
                    // Volume creation is a mutation boundary, so it must observe the live
                    // filesystem rather than a potentially stale existence-cache entry.
                    match std::fs::metadata(&volume_dir) {
                        Ok(_) => MakeVolumeWorkerOutcome::AlreadyExists,
                        Err(e) if e.kind() == ErrorKind::NotFound => {
                            if let Err(err) = check_path_length(&volume_dir.to_string_lossy()) {
                                MakeVolumeWorkerOutcome::PathTooLong(err)
                            } else if let Err(err) = reliable_mkdir_all_sync(&volume_dir, &io_root_worker) {
                                MakeVolumeWorkerOutcome::CreateError(err)
                            } else {
                                invalidate_bucket_cache(&volume_dir);
                                #[cfg(test)]
                                make_volume_native_worker_test_hooks::run(
                                    make_volume_native_worker_test_hooks::Stage::AfterMkdirBeforeUnlock,
                                    &hook_disk_root,
                                    &hook_volume,
                                );
                                MakeVolumeWorkerOutcome::Created
                            }
                        }
                        Err(e) => MakeVolumeWorkerOutcome::AccessError(e),
                    }
                }
            };

            #[cfg(test)]
            make_volume_native_worker_test_hooks::run(
                make_volume_native_worker_test_hooks::Stage::AfterUnlock,
                &hook_disk_root,
                &hook_volume,
            );

            outcome
        })
        .await
        .map_err(|_| DiskError::Io(IoError::other("volume creation task failed")))?;
        cancel_guard.disarm();

        match outcome {
            MakeVolumeWorkerOutcome::Created => Ok(()),
            MakeVolumeWorkerOutcome::AlreadyExists => Err(DiskError::VolumeExists),
            MakeVolumeWorkerOutcome::Fenced => Err(DiskError::Io(IoError::new(
                ErrorKind::Interrupted,
                "volume creation fenced after cancellation or concurrent delete",
            ))),
            MakeVolumeWorkerOutcome::PathTooLong(err) => Err(err),
            MakeVolumeWorkerOutcome::CreateError(err) => Err(to_file_error(err).into()),
            MakeVolumeWorkerOutcome::AccessError(e) => {
                error!(
                    event = EVENT_DISK_LOCAL_VOLUME_SETUP_FAILED,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
                    volume,
                    operation = "make_volume",
                    error = %e,
                    "Disk local volume setup failed"
                );
                Err(to_volume_error(e).into())
            }
        }
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn list_volumes(&self) -> Result<Vec<VolumeInfo>> {
        let mut volumes = Vec::new();

        let entries = os::read_dir(self.io_root(), -1).await.map_err(to_volume_error)?;

        for entry in entries {
            if !has_suffix(&entry, SLASH_SEPARATOR) || !Self::is_valid_volname(clean(&entry).as_str()) {
                continue;
            }

            volumes.push(VolumeInfo {
                name: clean(&entry),
                created: None,
            });
        }

        Ok(volumes)
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn stat_volume(&self, volume: &str) -> Result<VolumeInfo> {
        #[cfg(target_os = "linux")]
        let meta = match self.stat_volume_linux(volume)? {
            Some(meta) => meta,
            None => {
                let volume_dir = self.io_get_bucket_path(volume)?;
                lstat(&volume_dir).await.map_err(to_volume_error)?
            }
        };
        #[cfg(not(target_os = "linux"))]
        let meta = {
            let volume_dir = self.io_get_bucket_path(volume)?;
            lstat(&volume_dir).await.map_err(to_volume_error)?
        };

        let modtime = match meta.modified() {
            Ok(md) => Some(OffsetDateTime::from(md)),
            Err(_) => None,
        };

        Ok(VolumeInfo {
            name: volume.to_string(),
            created: modtime,
        })
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn delete_paths(&self, volume: &str, paths: &[String]) -> Result<()> {
        super::validate_delete_volume(volume, true)?;
        for path in paths {
            pool_meta_native::reject_raw_path(&self.root, volume, path)?;
            multipart_staging::reject_native_control_write(&self.root, self.io_root(), volume, path)?;
        }
        let volume_dir = self.io_get_bucket_path(volume)?;
        if !skip_access_checks(volume) {
            cached_access(&volume_dir)
                .await
                .map_err(|e| to_access_error(e, DiskError::VolumeAccessDenied))?;
        }

        let mut cached_owner: Option<(String, Option<Arc<dyn Send + Sync>>)> = None;
        for path in paths.iter() {
            let file_path = self.io_get_object_path(volume, path)?;

            check_path_length(file_path.to_string_lossy().as_ref())?;

            let owner = if volume == RUSTFS_META_MULTIPART_BUCKET {
                let scope_key = multipart_staging::upload_scope_root(path, true).to_ascii_lowercase();
                if let Some((cached_key, cached)) = &cached_owner
                    && cached_key == &scope_key
                {
                    cached.clone()
                } else {
                    let acquired = self.multipart_source_owner(volume, path, true, true, None).await?;
                    cached_owner = Some((scope_key, acquired.clone()));
                    acquired
                }
            } else {
                self.multipart_source_owner(volume, path, true, true, None).await?
            };
            let owner = self.usage_watch_binding.owner(volume, owner);
            self.move_to_trash_with_namespace_owner(&file_path, false, false, owner)
                .await?;

            // A cached io_uring descriptor under a just-removed path would keep
            // its inode readable; drop it (rustfs/backlog#1175).
            self.io_backend.invalidate_cached_fds_under(volume, path);
        }

        Ok(())
    }

    async fn acquire_snapshot_lease(&self, volume: &str, path: &str) -> Result<SnapshotLeaseToken> {
        let key = SnapshotLeaseKey {
            volume: volume.to_string(),
            path: path.to_string(),
        };
        if volume == RUSTFS_META_BUCKET && is_quota_mutation_fence_path(path) {
            let mut registry = self.snapshot_leases.lock();
            let entry = registry.entries.entry(key).or_default();
            let state = entry
                .mutation_fence
                .get_or_insert_with(|| Arc::new(QuotaMutationFenceState::default()));
            if state.revoked.load(Ordering::Acquire) {
                return Err(DiskError::FileNotFound);
            }
            let token = SnapshotLeaseToken::new();
            entry.tokens.insert(token);
            return Ok(token);
        }

        let file_path = self.io_get_object_path(volume, path)?;
        let mutation_lease = os::acquire_rename_data_mutation_lease(&self.root, volume, &file_path).await;
        let token = {
            let mut registry = self.snapshot_leases.lock();
            if registry.entries.get(&key).is_some_and(|entry| entry.deleting) {
                return Err(DiskError::FileNotFound);
            }
            let token = SnapshotLeaseToken::new();
            registry.entries.entry(key).or_default().tokens.insert(token);
            token
        };
        let metadata = fs::metadata(file_path).await;
        // Releasing a failed pin can dispatch a parked deletion. That cleanup
        // takes this namespace lease itself, after its parent metadata gate.
        drop(mutation_lease);
        match metadata {
            Ok(metadata) if metadata.is_dir() => Ok(token),
            Ok(_) => {
                self.release_snapshot_lease(volume, path, token).await?;
                Err(DiskError::FileNotFound)
            }
            Err(err) => {
                self.release_snapshot_lease(volume, path, token).await?;
                Err(to_file_error(err).into())
            }
        }
    }

    async fn release_snapshot_lease(&self, volume: &str, path: &str, token: SnapshotLeaseToken) -> Result<()> {
        let key = SnapshotLeaseKey {
            volume: volume.to_string(),
            path: path.to_string(),
        };
        if volume == RUSTFS_META_BUCKET && is_quota_mutation_fence_path(path) {
            if !token.is_revoke_all() {
                let mut registry = self.snapshot_leases.lock();
                let Some(entry) = registry.entries.get_mut(&key) else {
                    return Ok(());
                };
                entry.tokens.remove(&token);
                let removable = entry.tokens.is_empty()
                    && entry
                        .mutation_fence
                        .as_ref()
                        .is_none_or(|state| state.running.load(Ordering::Acquire) == 0);
                if removable {
                    registry.entries.remove(&key);
                }
                return Ok(());
            }
            let state = {
                let mut registry = self.snapshot_leases.lock();
                let Some(entry) = registry.entries.get_mut(&key) else {
                    return Ok(());
                };
                let Some(state) = entry.mutation_fence.as_ref().cloned() else {
                    registry.entries.remove(&key);
                    return Ok(());
                };
                state.revoked.store(true, Ordering::Release);
                entry.tokens.clear();
                state
            };
            loop {
                let notified = state.notify.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if state.running.load(Ordering::Acquire) == 0 {
                    break;
                }
                notified.await;
            }
            self.snapshot_leases.lock().entries.remove(&key);
            return Ok(());
        }
        let opts = {
            let mut registry = self.snapshot_leases.lock();
            let Some(entry) = registry.entries.get_mut(&key) else {
                return Ok(());
            };
            entry.tokens.remove(&token);
            if !entry.tokens.is_empty() || entry.deleting {
                return Ok(());
            }

            let Some(opts) = entry.pending_delete.clone() else {
                registry.entries.remove(&key);
                return Ok(());
            };
            entry.deleting = true;
            opts
        };
        // Release the reader token even under saturation. A rejected reclaim
        // retains pending_delete (and its on-disk receipt) for a later retry.
        // Do not wait for execution while a releasing reader may own locks.
        let claim = SnapshotLeaseDeleteClaim::new(&self.snapshot_leases, key);
        match super::cleanup_runtime::try_disk_execution() {
            Ok(permit) => {
                let _permit = permit;
                self.run_pending_snapshot_delete(claim, &opts).await
            }
            Err(err) => Err(err.into()),
        }
    }

    async fn renew_snapshot_lease(&self, volume: &str, path: &str, token: SnapshotLeaseToken) -> Result<SnapshotLeaseToken> {
        let key = SnapshotLeaseKey {
            volume: volume.to_string(),
            path: path.to_string(),
        };
        let mut registry = self.snapshot_leases.lock();
        let Some(entry) = registry.entries.get_mut(&key) else {
            return Err(DiskError::FileNotFound);
        };
        if entry.deleting || !entry.tokens.remove(&token) {
            return Err(DiskError::FileNotFound);
        }
        let renewed = SnapshotLeaseToken::new();
        entry.tokens.insert(renewed);
        Ok(renewed)
    }

    async fn delete_data_dir(&self, volume: &str, path: &str, opts: DeleteOptions) -> Result<DataDirDeleteStatus> {
        let source_owner = self.acquire_multipart_delete_owner(volume, path, None).await?;
        self.delete_data_dir_with_source_owner(volume, path, opts, source_owner).await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn update_metadata(&self, volume: &str, path: &str, fi: FileInfo, opts: &UpdateMetadataOpts) -> Result<()> {
        if opts.audited_replica_patch.is_some()
            && (!fi.metadata.is_empty()
                || fi.checksum.is_some()
                || opts.no_persistence
                || opts.replace_user_metadata
                || opts.transition_reconcile.is_some())
        {
            return Err(DiskError::FileCorrupt);
        }
        let status_only_candidate = super::usage_watch::status_only_metadata_candidate(&fi, opts);
        multipart_staging::reject_native_control_write(&self.root, self.io_root(), volume, path)?;
        pool_meta_native::reject_raw_path(&self.root, volume, path)?;
        let object_path = self.get_object_path(volume, path)?;
        if let Some(condition) = &opts.transition_reconcile {
            if !fi.metadata.is_empty() || opts.no_persistence || opts.replace_user_metadata {
                return Err(DiskError::FileCorrupt);
            }
            let authority =
                crate::bucket::lifecycle::legacy_transition_state_reconcile::TransitionStateReconcileAuthority::for_disk(
                    condition,
                )
                .await?;
            let owner = self.usage_watch_binding.owner(volume, Some(authority.clone()));
            let owner: Option<Arc<dyn Send + Sync>> = Some(os::acquire_metadata_mutation_lease(&object_path, owner).await?);
            return self
                .reconcile_transition_state_metadata(volume, path, fi.version_id, condition, owner, authority)
                .await;
        }
        let source_owner = self.multipart_source_owner(volume, path, false, true, None).await?;
        // A status-only candidate takes usage ownership below, once the stored
        // version shows whether the update changes anything usage observes.
        let source_owner = if status_only_candidate {
            source_owner
        } else {
            self.usage_watch_binding.owner(volume, source_owner)
        };
        let source_owner = self.protect_data_dir_parents(volume, &object_path, source_owner).await;
        let namespace_owner: Option<Arc<dyn Send + Sync>> =
            Some(os::acquire_metadata_mutation_lease(&object_path, source_owner).await?);
        if !fi.metadata.is_empty() || opts.audited_replica_patch.is_some() {
            let file_path = self.io_get_object_path(volume, path)?;

            check_path_length(file_path.to_string_lossy().as_ref())?;

            let xl_rel_path = format!("{path}/{STORAGE_FORMAT_FILE}");
            // The common publisher indexes the merged owner metadata before
            // a multipart head becomes durable, including legacy source heads.
            if volume != RUSTFS_META_MULTIPART_BUCKET
                && self.multipart_source_admission(volume, &xl_rel_path, true, false)?.is_none()
                && !crash_inject::is_armed(CrashPoint::MetaWriteAfterTmpBeforeRename, &xl_rel_path)
                && !has_delete_version_test_failpoints()
                && !has_rename_data_test_failpoints(&xl_rel_path)
            {
                multipart_staging::reject_reserved_anchor(&xl_rel_path)?;
                let volume_dir = self.io_get_bucket_path(volume)?;
                let xl_file_path = self.io_get_object_path(volume, &xl_rel_path)?;
                check_path_length(xl_file_path.to_string_lossy().as_ref())?;
                let tmp_file_path = self.io_get_object_path(RUSTFS_META_TMP_BUCKET, Uuid::new_v4().to_string().as_str())?;
                let durability = effective_durability(volume);
                let sync_file = !opts.no_persistence && durability.syncs_metadata_files();
                let sync_directory = !opts.no_persistence && durability.syncs_commit_directories();
                let uses_sync_lane = sync_file || sync_directory;
                let replace_user_metadata = opts.replace_user_metadata;
                let audited_replica_patch = opts
                    .audited_replica_patch
                    .as_ref()
                    .map(|patch| (Box::clone(patch), path.to_owned()));
                let has_version_id = fi.version_id.is_some();
                let publication_root = self.publication_root.clone();
                let usage_watch_binding = Arc::clone(&self.usage_watch_binding);
                let usage_bucket = volume.to_string();
                let lease = os::acquire_namespace_mutation_lease_with_owner(&xl_file_path, namespace_owner).await;
                return os::run_blocking_namespace_operation_with_sync(
                    lease,
                    uses_sync_lane,
                    move || -> std::io::Result<Result<()>> {
                        let buf = match std::fs::read(&xl_file_path) {
                            Ok(buf) => buf,
                            Err(err) if err.kind() == ErrorKind::NotFound && has_version_id => {
                                return Ok(Err(DiskError::FileVersionNotFound));
                            }
                            Err(err) => return Err(err),
                        };
                        if !FileMeta::is_xl2_v1_format(&buf) {
                            return Ok(Err(DiskError::FileVersionNotFound));
                        }
                        let (wbuf, status_only) = match FileMeta::load(&buf).and_then(|mut xl_meta| {
                            let stored = status_only_candidate.then(|| xl_meta.clone());
                            if let Some((patch, key)) = &audited_replica_patch {
                                if !xl_meta.apply_replica_metadata_patch(&usage_bucket, key, fi.version_id, patch)? {
                                    return Ok(None);
                                }
                            } else {
                                xl_meta.update_object_version_with_opts(fi, replace_user_metadata)?;
                            }
                            let status_only =
                                stored.is_some_and(|stored| super::usage_watch::status_only_metadata_change(&stored, &xl_meta));
                            Ok(Some((xl_meta.marshal_msg()?, status_only)))
                        }) {
                            Ok(Some(update)) => update,
                            Ok(None) => return Ok(Ok(())),
                            Err(err) => return Ok(Err(err.into())),
                        };
                        // Held until the rename below has finished.
                        let _usage_owner = (status_only_candidate && !status_only)
                            .then(|| usage_watch_binding.owner(&usage_bucket, None))
                            .flatten();
                        if let Some(parent) = tmp_file_path.parent() {
                            std::fs::create_dir_all(parent)?;
                        }
                        let mut tmp_file = std::fs::File::create(&tmp_file_path)?;
                        std::io::Write::write_all(&mut tmp_file, &wbuf)?;
                        if sync_file && !wbuf.is_empty() {
                            tmp_file.sync_data()?;
                        }
                        drop(tmp_file);
                        os::rename_all_with_precondition_and_parent_sync_std(
                            &tmp_file_path,
                            &xl_file_path,
                            &volume_dir,
                            &publication_root,
                            None,
                            sync_directory,
                        )?;
                        Ok(Ok(()))
                    },
                )
                .await
                .map_err(to_file_error)?;
            }

            let buf = self.read_all(volume, xl_rel_path.as_str()).await.map_err(|e| {
                if e == DiskError::FileNotFound && fi.version_id.is_some() {
                    DiskError::FileVersionNotFound
                } else {
                    e
                }
            })?;

            if !FileMeta::is_xl2_v1_format(buf.as_ref()) {
                return Err(DiskError::FileVersionNotFound);
            }

            let mut xl_meta = FileMeta::load(buf.as_ref())?;
            let stored = status_only_candidate.then(|| xl_meta.clone());

            if let Some(patch) = &opts.audited_replica_patch {
                if !xl_meta.apply_replica_metadata_patch(volume, path, fi.version_id, patch)? {
                    return Ok(());
                }
            } else {
                xl_meta.update_object_version_with_opts(fi, opts.replace_user_metadata)?;
            }

            let namespace_owner = match stored {
                Some(stored) if !super::usage_watch::status_only_metadata_change(&stored, &xl_meta) => {
                    self.usage_watch_binding.owner(volume, namespace_owner)
                }
                _ => namespace_owner,
            };
            let wbuf = xl_meta.marshal_msg()?;

            return self
                .write_all_meta_with_namespace_owner(
                    volume,
                    xl_rel_path.as_str(),
                    wbuf.into(),
                    !opts.no_persistence,
                    namespace_owner,
                )
                .await;
        }

        Err(Error::other("Invalid Argument"))
    }

    async fn recover_multipart_source(
        &self,
        request: crate::disk::multipart_source::MultipartSourceRequest,
    ) -> Result<crate::disk::multipart_source::MultipartSourceResponse> {
        self.recover_multipart_source_native(request).await
    }

    async fn recover_multipart_source_v2(
        &self,
        request: crate::disk::multipart_source::MultipartSourceV2Request,
    ) -> Result<crate::disk::multipart_source::MultipartSourceV2Response> {
        self.recover_multipart_source_v2_native(request).await
    }

    async fn write_metadata(&self, _org_volume: &str, volume: &str, path: &str, fi: FileInfo) -> Result<()> {
        multipart_staging::reject_native_control_write(&self.root, self.io_root(), volume, path)?;
        let object_path = self.get_object_path(volume, path)?;
        let source_owner = self.multipart_source_owner(volume, path, false, true, None).await?;
        let source_owner = self.protect_data_dir_parents(volume, &object_path, source_owner).await;
        let namespace_owner: Option<Arc<dyn Send + Sync>> =
            Some(os::acquire_metadata_mutation_lease(&object_path, source_owner).await?);
        self.write_metadata_with_namespace_owner(volume, path, fi, namespace_owner)
            .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn read_version(
        &self,
        org_volume: &str,
        volume: &str,
        path: &str,
        version_id: &str,
        opts: &ReadOptions,
    ) -> Result<FileInfo> {
        crate::hp_guard!("LocalDisk::read_version");
        let stage_metrics_enabled = rustfs_io_metrics::get_stage_metrics_enabled();
        let metrics_path = if stage_metrics_enabled && crate::bucket::utils::is_meta_bucketname(volume) {
            GET_OBJECT_PATH_INTERNAL_META
        } else {
            GET_OBJECT_PATH_LEGACY_DUPLEX
        };
        #[cfg(target_os = "linux")]
        let defer_org_volume_check = !org_volume.is_empty()
            && org_volume == volume
            && volume != RUSTFS_META_MULTIPART_BUCKET
            && is_clean_relative_segment(volume);
        #[cfg(not(target_os = "linux"))]
        let defer_org_volume_check = false;

        if !org_volume.is_empty() && !defer_org_volume_check {
            self.check_deferred_org_volume(org_volume).await?;
        }

        let path_resolve_start = get_stage_timer_if_enabled(stage_metrics_enabled);
        let resolved_paths = self.io_get_bucket_and_object_open_path(volume, path);
        record_get_stage_duration_if_enabled(metrics_path, GET_STAGE_READ_VERSION_PATH_RESOLVE, path_resolve_start);
        let (volume_dir, file_path) = match resolved_paths {
            Ok(paths) => paths,
            Err(err) => {
                if defer_org_volume_check {
                    self.check_deferred_org_volume(org_volume).await?;
                }
                return Err(err);
            }
        };

        let path_check_start = get_stage_timer_if_enabled(stage_metrics_enabled);
        let len_check = check_path_length(file_path.to_string_lossy().as_ref());
        record_get_stage_duration_if_enabled(metrics_path, GET_STAGE_READ_VERSION_PATH_CHECK, path_check_start);
        if let Err(err) = len_check {
            if defer_org_volume_check {
                self.check_deferred_org_volume(org_volume).await?;
            }
            return Err(err);
        }

        if volume == RUSTFS_META_MULTIPART_BUCKET
            && !opts.read_data
            && version_id.is_empty()
            && let Some((_, mut cached_fi)) = multipart_source_state::get_active_multipart_source_head(&file_path)
        {
            cached_fi.name = path.to_owned();
            return Ok(cached_fi);
        }

        let xlmeta_read_start = get_stage_timer_if_enabled(stage_metrics_enabled);
        let raw = self
            .read_version_payload((&volume_dir, &file_path), volume, path, version_id, *opts, stage_metrics_enabled)
            .await;
        // Report on the caller's recorder. The optional second read is outside both stages.
        if let (Some(start), Ok(LocalVersionRead::Payload(payload))) = (xlmeta_read_start, &raw)
            && let Some((decode_start, elapsed)) = payload.decode_timing
        {
            rustfs_io_metrics::record_get_object_stage_duration(
                metrics_path,
                GET_STAGE_READ_VERSION_XLMETA_READ,
                decode_start.duration_since(start).as_secs_f64(),
            );
            rustfs_io_metrics::record_get_object_stage_duration(
                metrics_path,
                GET_STAGE_READ_VERSION_DECODE,
                elapsed.as_secs_f64(),
            );
        } else {
            record_get_stage_duration_if_enabled(metrics_path, GET_STAGE_READ_VERSION_XLMETA_READ, xlmeta_read_start);
        }
        let payload = match raw {
            Ok(LocalVersionRead::Metadata(data)) => {
                let start = get_stage_timer_if_enabled(stage_metrics_enabled);
                let info = decode_local_version(data, volume, path, version_id, *opts);
                record_get_stage_duration_if_enabled(metrics_path, GET_STAGE_READ_VERSION_DECODE, start);
                return info;
            }
            Ok(LocalVersionRead::Payload(payload)) => payload,
            Err(e) => {
                if defer_org_volume_check {
                    self.check_deferred_org_volume(org_volume).await?;
                }
                return Err(if e == DiskError::FileNotFound && !version_id.is_empty() {
                    DiskError::FileVersionNotFound
                } else {
                    e
                });
            }
        };
        let mut fi = payload.info?;
        if let Some((part_path, read)) = payload.part {
            let data = self
                .resolve_read_all_result(volume, &volume_dir, read)
                .await
                .inspect_err(|e| {
                    warn!(
                        event = EVENT_DISK_LOCAL_READ_VERSION_FALLBACK,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
                        path = ?part_path,
                        reason = "inline_data_read_failed",
                        error = %e,
                        "Disk local read_version fallback failed"
                    );
                })?;
            fi.data = Some(Bytes::from(data));
        }
        Ok(fi)
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn read_xl(&self, volume: &str, path: &str, read_data: bool) -> Result<RawFileInfo> {
        #[cfg(test)]
        super::lifecycle_test_io::observe(volume, Some(path));
        crate::hp_guard!("LocalDisk::read_xl");
        let file_path = self.io_get_object_path(volume, path)?;
        if volume == RUSTFS_META_MULTIPART_BUCKET
            && !read_data
            && let Some((raw, _)) = multipart_source_state::get_active_multipart_source_head(&file_path)
        {
            return Ok(RawFileInfo { buf: raw.to_vec() });
        }
        let file_dir = self.io_get_bucket_path(volume)?;

        let (buf, _) = self.read_raw(volume, file_dir, file_path, read_data).await?;

        Ok(RawFileInfo { buf })
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn delete_version(
        &self,
        volume: &str,
        path: &str,
        fi: FileInfo,
        force_del_marker: bool,
        opts: DeleteOptions,
    ) -> Result<()> {
        if volume == RUSTFS_META_MULTIPART_BUCKET
            && let Ok(source) = self.io_get_object_path(volume, multipart_staging::upload_scope_root(path, false))
        {
            multipart_source_state::invalidate_active_multipart_source_head(&source);
        }
        self.delete_version_inner(
            volume,
            path,
            fi,
            DeleteVersionMutation {
                force_del_marker,
                opts,
                namespace_owner: None,
            },
        )
        .await
    }
    #[tracing::instrument(level = "trace", skip_all)]
    async fn delete_versions(&self, volume: &str, versions: Vec<FileInfoVersions>, opts: DeleteOptions) -> Vec<Option<Error>> {
        self.delete_versions_with_namespace_owner(volume, versions, opts, None).await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn read_multiple(&self, req: ReadMultipleReq) -> Result<Vec<ReadMultipleResp>> {
        let mut results = Vec::new();
        let mut found = 0;

        for v in req.files.iter() {
            let fpath = self.io_get_object_path(&req.bucket, format!("{}/{}", req.prefix, v).as_str())?;
            let mut res = ReadMultipleResp {
                bucket: req.bucket.clone(),
                prefix: req.prefix.clone(),
                file: v.clone(),
                ..Default::default()
            };

            // if req.metadata_only {}
            match read_file_all(&fpath, &self.publication_root).await {
                Ok((data, meta)) => {
                    found += 1;

                    if req.max_size > 0 && data.len() > req.max_size {
                        res.exists = true;
                        res.error = format!("max size ({}) exceeded: {}", req.max_size, data.len());
                        results.push(res);
                        break;
                    }

                    res.exists = true;
                    res.data = data.into();
                    res.mod_time = match meta.modified() {
                        Ok(md) => Some(OffsetDateTime::from(md)),
                        Err(_) => {
                            warn!(
                                event = EVENT_DISK_LOCAL_FORMAT_DECODE_FAILED,
                                component = LOG_COMPONENT_ECSTORE,
                                subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
                                reason = "modified_time_unsupported",
                                "Disk local modified time is unsupported on this platform"
                            );
                            None
                        }
                    };
                    results.push(res);

                    if req.max_results > 0 && found >= req.max_results {
                        break;
                    }
                }
                Err(e) => {
                    if e != DiskError::FileNotFound && e != DiskError::VolumeNotFound {
                        res.exists = true;
                        res.error = e.to_string();
                    }

                    if req.abort404 && !res.exists {
                        results.push(res);
                        break;
                    }

                    results.push(res);
                }
            }
        }

        Ok(results)
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn delete_volume(&self, volume: &str, force_delete: bool) -> Result<()> {
        super::validate_delete_volume(volume, false)?;
        let p = self.io_get_bucket_path(volume)?;
        invalidate_append_directory_synced(&self.append_directory_synced, &p);
        // Deferred cleanup can recheck a retired generation under its metadata
        // gate. Drain it before taking the volume write lock, never in reverse
        // publication order. The empty-tree check below still runs exclusively.
        self.settle_pending_snapshot_deletes(volume).await;
        let volume_mutation_guard = Arc::new(os::disk_volume_mutation_lock(&self.root, volume).write_owned().await);

        // Fence any in-flight native `make_volume` worker for this volume: wait for
        // an already-executing `mkdir` to finish so removal below deletes it, and
        // advance `delete_epoch` so any paused or cancelled native worker refuses
        // to recreate the directory after `delete_volume` completes.
        let volume_fence = self.volume_mutation_fences.fence_for(volume);
        let delete_fence_guard = spawn_blocking_with_resource_ownership(move || VolumeDeleteFenceGuard::enter(volume_fence))
            .await
            .map_err(|_| DiskError::Io(IoError::other("volume delete fence task failed")))?;

        if let Some(log) = &self.delete_log {
            let bucket_dir = p
                .strip_prefix(self.io_root())
                .map_err(|_| DiskError::InvalidPath)?
                .to_path_buf();
            let log = Arc::clone(log);
            // The fsync worker retains the guard even if the caller is
            // cancelled. The volume lock precedes the namespace lease; do
            // not take an object metadata lock from the volume write side.
            let lease = os::acquire_namespace_mutation_lease_with_queue(
                &p,
                self.blocking_queue.clone(),
                Some(volume_mutation_guard.clone()),
            )
            .await;
            os::run_blocking_namespace_operation_with_sync(lease, true, move || log.handover_bucket(&bucket_dir))
                .await
                .map_err(to_file_error)?;
        }

        // Non-force removes empty directory remnants children-first with
        // non-recursive rmdir calls. A file that exists during the scan, or
        // appears before its parent is removed, fails closed with
        // VolumeNotEmpty. Only an explicit force delete removes recursively.
        let usage_owner = self.usage_watch_binding.owner(volume, None);
        let physical_path = p.clone();
        let root_volume_path = self.root.join(volume);
        let physical_volume = volume.to_owned();
        let backend = Arc::clone(&self.io_backend);
        #[cfg(target_os = "linux")]
        let mount_lease = Arc::clone(&self.mount_lease);
        let res = tokio::spawn(async move {
            let _usage_owner = usage_owner;
            let _volume_mutation_guard = volume_mutation_guard;
            let _delete_fence_guard = delete_fence_guard;
            let _listing_ticket = dir_listing_cache::DirMutationTicket::begin([physical_path.as_path()]);
            let result = if force_delete {
                fs::remove_dir_all(&physical_path).await
            } else {
                #[cfg(target_os = "linux")]
                {
                    visit_empty_directory_tree_under_mount_lease(
                        &mount_lease,
                        &physical_volume,
                        physical_path.clone(),
                        EmptyDirectoryAction::Remove,
                    )
                    .await
                }
                #[cfg(not(target_os = "linux"))]
                {
                    visit_empty_directory_tree(&physical_path, EmptyDirectoryAction::Remove).await
                }
            };
            if result.is_ok() {
                backend.invalidate_cached_fds_for_volume(&physical_volume);
                invalidate_bucket_cache(&physical_path);
                multipart_source_state::invalidate_active_multipart_sources_under(&physical_path);
                clear_part_txn_receipts_under(&physical_path, &root_volume_path);
            }
            result
        })
        .await
        .map_err(DiskError::from)?;

        if let Err(err) = res {
            let e: DiskError = classify_delete_volume_error(err);
            if e != DiskError::VolumeNotFound {
                return Err(e);
            }
        }

        // The whole bucket tree is gone; drop every cached io_uring descriptor
        // for it so a cache hit cannot keep serving a removed object (the read
        // hit path skips the volume-access check, so nothing else would notice)
        // (rustfs/backlog#1177).
        self.io_backend.invalidate_cached_fds_for_volume(volume);
        invalidate_bucket_cache(&p);
        multipart_source_state::invalidate_active_multipart_sources_under(&p);
        clear_part_txn_receipts_under(&p, &self.root.join(volume));

        Ok(())
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn disk_info(&self, opts: &DiskInfoOptions) -> Result<DiskInfo> {
        if opts.fresh_capacity {
            let permit = FRESH_CAPACITY_PROBE_PERMIT
                .clone()
                .acquire_owned()
                .await
                .map_err(|_| DiskError::other("fresh capacity probe unavailable"))?;
            let root = self.root.clone();
            let info = tokio::task::spawn_blocking(move || {
                let _permit = permit;
                let drive_path = root.to_string_lossy().to_string();
                check_path_length(&drive_path)?;
                get_info(&drive_path).map_err(DiskError::from)
            })
            .await
            .map_err(|_| DiskError::other("fresh capacity probe failed"))??;
            let healing = fs::try_exists(self.root.join(RUSTFS_META_BUCKET).join(super::HEALING_MARKER_PATH))
                .await
                .unwrap_or(false);
            return Ok(DiskInfo {
                total: info.total,
                free: info.free,
                used: info.used,
                healing,
                fresh_capacity: true,
                ..Default::default()
            });
        }
        let mut info = Cache::get(self.disk_info_cache.clone()).await?;
        info.nr_requests = self.nrrequests;
        info.rotational = self.rotational;
        info.mount_path = self.path().to_str().expect("operation should succeed").to_string();
        info.endpoint = self.endpoint.to_string();
        info.scanning = self.scanning.load(Ordering::Acquire) == 1;

        if info.id.is_none() {
            info.id = self.get_disk_id().await.unwrap_or(None);
        }

        Ok(info)
    }
    #[tracing::instrument(level = "trace", skip_all)]
    fn start_scan(&self) -> ScanGuard {
        self.scanning.fetch_add(1, Ordering::Release);
        ScanGuard(Arc::clone(&self.scanning))
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn read_metadata(&self, volume: &str, path: &str) -> Result<Bytes> {
        self.read_metadata_with_permit(volume, path, None).await
    }
}

/// Whether a legacy object without the inline marker should have its external
/// part materialized into `FileInfo.data` for compatibility with the old GET
/// fast path. The marker-bearing path is handled by `read_raw`/`get_file_info`;
/// this is only a conservative fallback for old metadata.
fn should_read_legacy_inline_part(fi: &FileInfo, storage_class_config: &crate::config::storageclass::Config) -> bool {
    if !fi.transition_status.is_empty() || fi.data_dir.is_none() || fi.parts.len() != 1 || fi.inline_data() {
        return false;
    }

    let part = &fi.parts[0];
    if part.size > fi.erasure.block_size || !usize::try_from(part.actual_size).is_ok_and(|size| size <= fi.erasure.block_size) {
        return false;
    }
    let Ok(stored_size) = i64::try_from(part.size) else {
        return false;
    };
    let shard_size = fi.shard_file_size(stored_size.max(part.actual_size));
    let versioned = fi.versioned || fi.version_id.is_some_and(|version_id| !version_id.is_nil());
    storage_class_config.should_inline(shard_size, fi.erasure.data_blocks, versioned)
}

impl LocalDisk {
    pub(crate) async fn read_metadata_with_permit(
        &self,
        volume: &str,
        path: &str,
        io_permit: Option<DiskIoPermit>,
    ) -> Result<Bytes> {
        crate::hp_guard!("LocalDisk::read_metadata");
        let io_permit = match io_permit {
            Some(io_permit) => Some(io_permit),
            None => acquire_context_disk_io_permit().await.map_err(DiskError::Io)?,
        };
        let (volume_dir, file_path) = self.io_get_checked_read_paths(volume, path)?;
        let (data, _) = self
            .read_all_data_with_dmtime(volume, volume_dir, file_path, io_permit)
            .await?;
        Ok(data.into())
    }

    pub(crate) async fn rename_data_borrowed(
        &self,
        src_volume: &str,
        src_path: &str,
        fi: &FileInfo,
        dst_volume: &str,
        dst_path: &str,
    ) -> Result<RenameDataResp> {
        <Self as DiskAPI>::rename_data(self, src_volume, src_path, fi.clone(), dst_volume, dst_path).await
    }
}

async fn wait_for_startup_cleanup_signal(
    startup_cleanup_ready: &AtomicU32,
    startup_cleanup_notify: &Notify,
    wait_timeout: Duration,
) -> bool {
    if startup_cleanup_ready.load(Ordering::Acquire) != 0 {
        return true;
    }

    timeout(wait_timeout, async {
        loop {
            if startup_cleanup_ready.load(Ordering::Acquire) != 0 {
                return;
            }
            let notified = startup_cleanup_notify.notified();
            if startup_cleanup_ready.load(Ordering::Acquire) != 0 {
                return;
            }
            notified.await;
        }
    })
    .await
    .is_ok()
}

#[tracing::instrument(level = "trace", skip_all)]
/// The disk root stays non-verbatim for `/`-joined IO, but the Win32 volume
/// APIs behind `rustfs_utils::os` only accept a path past the legacy limit in
/// extended-length form. Shorter roots are passed unchanged so the volume
/// identities those APIs report keep their conventional `C:\` form.
fn win32_volume_path(path: &Path) -> std::io::Result<std::borrow::Cow<'_, Path>> {
    // CreateDirectoryW's 248-unit limit, the lowest of the legacy path limits.
    const LEGACY_MAX_PATH: usize = 248;
    if path.to_string_lossy().encode_utf16().count() < LEGACY_MAX_PATH {
        return Ok(std::borrow::Cow::Borrowed(path));
    }
    rustfs_utils::extended_length_path(path)
}

async fn get_disk_info(drive_path: PathBuf) -> Result<(rustfs_utils::os::DiskInfo, bool)> {
    let drive_path = drive_path.to_string_lossy().to_string();
    check_path_length(&drive_path)?;

    let disk_info = win32_volume_path(Path::new(&drive_path))
        .and_then(|volume_path| get_info(&volume_path))
        .inspect_err(|err| {
            log_startup_disk_io_error("get_disk_info_stat", Path::new(&drive_path), err);
        })?;
    let root_drive = if let Some(root_disk_threshold) = runtime_sources::root_disk_threshold_for_erasure_disk().await {
        if root_disk_threshold > 0 {
            disk_info.total <= root_disk_threshold
        } else {
            is_root_disk(&drive_path, SLASH_SEPARATOR).unwrap_or_default()
        }
    } else {
        false
    };

    Ok((disk_info, root_drive))
}

#[cfg(all(test, not(windows)))]
mod usage_watch_tests;

#[cfg(test)]
#[path = "local_tests.rs"]
mod test;

#[cfg(test)]
mod read_ahead_tests {
    use super::next_read_ahead_range;

    #[test]
    fn read_ahead_queues_a_window_then_tops_up_past_the_half_mark() {
        // A fresh stream queues one full window from the start offset.
        assert_eq!(next_read_ahead_range(100, 100, 1_000, 200), Some((100, 300)));
        // More than half the window still queued: nothing to do.
        assert_eq!(next_read_ahead_range(150, 300, 1_000, 200), None);
        // At the half mark the next window is queued from where advice stopped.
        assert_eq!(next_read_ahead_range(200, 300, 1_000, 200), Some((300, 500)));
        // The last window is clipped to the end of the range and then stops.
        assert_eq!(next_read_ahead_range(850, 900, 1_000, 200), Some((900, 1_000)));
        assert_eq!(next_read_ahead_range(950, 1_000, 1_000, 200), None);
    }

    #[test]
    fn read_ahead_is_disabled_by_a_zero_window_and_never_lags_the_position() {
        assert_eq!(next_read_ahead_range(0, 0, 1_000, 0), None);
        // Advice that fell behind the read position restarts at the position.
        assert_eq!(next_read_ahead_range(400, 100, 1_000, 200), Some((400, 600)));
    }
}
