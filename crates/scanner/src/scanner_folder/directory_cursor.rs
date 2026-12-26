// Copyright 2026 RustFS Team
// Licensed under the Apache License, Version 2.0.

//! Cycle-local execution can borrow an interrupted physical directory stream.
//! Only the current scanner owns admission and classification; parked streams
//! have no task, budget or authority to update a bucket cache.

use std::collections::HashMap;

mod checkpoint;
mod pages;
pub use checkpoint::DirectoryCheckpoint;
pub(super) use checkpoint::Saved;
pub(crate) use checkpoint::{DirectoryProgress, DirectoryReadProgress};
use checkpoint::{Physical, Recorder, Scope};
use pages::NamePages;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, Mutex, Weak};
use std::time::{Duration, Instant, SystemTime};

use super::{DirectoryStream, Disk, FolderScanMode, ScannerBucketPrefixScanScope, native_io};
use crate::data_usage_define::{
    DataUsageCacheInfo, DataUsageCacheSource, DataUsageScanIdentity, DataUsageScanPlanDigest, DataUsageScanProgress,
};
use crate::scanner_budget::ScannerCycleBudget;

pub(super) const PARKED_DIRECTORIES_PER_DISK: usize = 32;

/// Typed marker attached to `io::ErrorKind::Interrupted` errors raised when a
/// directory's `DirectoryStamp` changes during traversal (`rustfs/rustfs#10641`),
/// distinguishing live namespace mutations from unrelated OS `EINTR` or cancellation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct DirectoryChangedError(&'static str);

impl std::fmt::Display for DirectoryChangedError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}

impl std::error::Error for DirectoryChangedError {}

pub(crate) fn directory_changed_io_error(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::Interrupted, DirectoryChangedError(message))
}

pub(crate) fn is_directory_changed_io_error(err: &io::Error) -> bool {
    err.kind() == io::ErrorKind::Interrupted && err.get_ref().is_some_and(|inner| inner.is::<DirectoryChangedError>())
}

/// Only a positively identified disk can re-adopt a linked tree. A missing
/// format on an otherwise visible local drive uses its directory generation;
/// genuine format I/O errors propagate before any cached subtotals are used.
pub(super) async fn physical_source(disk: &Arc<Disk>, info: &DataUsageCacheInfo) -> Result<String, super::ScannerError> {
    use crate::storage_api::owner::EcstoreDiskAPI;
    use sha2::{Digest, Sha256};
    let endpoint = disk.endpoint().to_string();
    let generation = match disk.get_disk_id().await {
        Ok(Some(id)) if !id.is_nil() => id.to_string(),
        Ok(None) | Err(super::DiskError::UnformattedDisk) => {
            if crate::is_virtual_or_non_local_disk(disk) {
                return Ok(format!("virtual|{endpoint}"));
            }
            let path = disk.path();
            let stamp = DirectoryStamp::at(path.to_str().ok_or_else(|| io::Error::from(io::ErrorKind::InvalidInput))?).await?;
            // Bucket creation and scanner startup can change the volume root's
            // mtime/ctime. Birth time distinguishes inode reuse without making
            // ordinary directory content changes appear to replace the disk.
            if let Some(generation) = stamp.volume_generation() {
                let bytes = rmp_serde::to_vec_named(&(std::env::consts::OS, generation)).map_err(io::Error::other)?;
                hex_simd::encode_to_string(Sha256::digest(bytes), hex_simd::AsciiCase::Lower)
            } else {
                // The platform cannot attest the generation across processes.
                uuid::Uuid::new_v4().to_string()
            }
        }
        Ok(Some(_)) => return Err(io::Error::new(io::ErrorKind::InvalidData, "scanner disk format contains a nil ID").into()),
        Err(error) => return Err(io::Error::other(error).into()),
    };
    Ok(info.directory_source_key(&generation, &endpoint))
}

#[derive(Clone)]
pub(super) struct DirectoryScope {
    disk: Weak<Disk>,
    bucket: Arc<str>,
    source: DataUsageCacheSource,
    identity: DataUsageScanIdentity,
    sweep_id: Option<uuid::Uuid>,
    progress: DataUsageScanProgress,
    mutation_origin: Option<DataUsageScanPlanDigest>,
    mode: FolderScanMode,
    prefix_scope: Option<ScannerBucketPrefixScanScope>,
    owner: (u64, u64),
    endpoint: String,
    watch: Option<[u8; 32]>,
    continuing: bool,
    turn_mutated: Option<Arc<AtomicBool>>,
}

impl DirectoryScope {
    pub(super) fn new(
        disk: &Arc<Disk>,
        cache: &super::DataUsageCache,
        mode: FolderScanMode,
        prefix_scope: Option<ScannerBucketPrefixScanScope>,
    ) -> Option<Self> {
        use crate::storage_api::owner::EcstoreDiskAPI;
        let info = &cache.info;
        Some(Self {
            disk: Arc::downgrade(disk),
            bucket: Arc::from(info.name.as_str()),
            source: info.source?,
            identity: info.scan_identity.filter(DataUsageScanIdentity::is_valid)?,
            sweep_id: info.scan_sweep_id,
            progress: info.scan_progress?,
            mutation_origin: info.scan_mutation_origin,
            mode,
            prefix_scope,
            owner: (info.leader_epoch, info.next_cycle),
            endpoint: format!("|{}", disk.endpoint()),
            watch: info
                .scan_usage_watch
                .as_ref()
                .filter(|proof| proof.is_well_formed())
                .map(|proof| proof.digest().0),
            continuing: cache.has_scan_position(),
            turn_mutated: None,
        })
    }

    pub(super) fn bind_source(&mut self, source: Option<&str>) {
        if let Some(source) = source {
            self.endpoint = source.to_owned();
        }
    }
    pub(super) fn endpoint(&self) -> &str {
        &self.endpoint
    }
    pub(super) fn track_mutations(&mut self, turn_mutated: &Arc<AtomicBool>) {
        self.turn_mutated = Some(Arc::clone(turn_mutated));
    }

    fn freeze_for_parking(&mut self) {
        // A descendant can downgrade the turn after this reader opened. Its
        // subtotal must not be restored by a retry of the prior clean cache.
        if self.turn_mutated.take().is_some_and(|flag| flag.load(Ordering::Relaxed)) {
            self.progress = self.progress.downgrade_after_mutation(self.mutation_origin);
        }
    }

    fn supersedes(&self, parked: &Self) -> bool {
        self.owner > parked.owner
            && self.disk.ptr_eq(&parked.disk)
            && self.bucket == parked.bucket
            && self.source == parked.source
            && self.endpoint == parked.endpoint
            && self.sweep_id.is_some_and(|id| !id.is_nil() && Some(id) != parked.sweep_id)
    }

    fn matches(&self, other: &Self) -> bool {
        let compatible_plan = self.progress.started_plan == other.progress.started_plan
            || (other.mutation_origin == Some(self.progress.started_plan)
                && other.progress.started_plan == self.progress.started_plan.unverified_after_mutation());
        self.endpoint == other.endpoint
            && self.disk.ptr_eq(&other.disk)
            && self.bucket == other.bucket
            && self.source == other.source
            && self.identity == other.identity
            && self.mode == other.mode
            && self.prefix_scope == other.prefix_scope
            && self.sweep_id.is_some_and(|id| !id.is_nil() && Some(id) == other.sweep_id)
            && compatible_plan
            && self.watch == other.watch
            && (self.progress == other.progress || other.progress.started_plan != other.progress.requested_plan)
            && (other.continuing || self.owner == other.owner)
    }
}

#[derive(PartialEq, Eq)]
struct DirectoryStamp {
    modified: SystemTime,
    birth: Option<SystemTime>,
    #[cfg(unix)]
    device: u64,
    #[cfg(unix)]
    inode: u64,
    #[cfg(unix)]
    changed: (i64, i64),
    #[cfg(windows)]
    identity: same_file::Handle,
    #[cfg(windows)]
    physical: Option<(u64, u64, i64)>,
}

#[cfg(target_os = "macos")]
fn system_time_from_unix(secs: i64, nsecs: i64) -> io::Result<SystemTime> {
    let nanos = u32::try_from(nsecs)
        .ok()
        .filter(|&n| n < 1_000_000_000)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "invalid unix timestamp nanoseconds"))?;
    if secs >= 0 {
        SystemTime::UNIX_EPOCH
            .checked_add(Duration::new(secs.unsigned_abs(), nanos))
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "unix timestamp overflow"))
    } else {
        let abs_secs = secs.unsigned_abs();
        let before = if nanos == 0 {
            Duration::new(abs_secs, 0)
        } else {
            Duration::new(abs_secs - 1, 1_000_000_000 - nanos)
        };
        SystemTime::UNIX_EPOCH
            .checked_sub(before)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "unix timestamp underflow"))
    }
}

impl DirectoryStamp {
    #[cfg(target_os = "macos")]
    fn from_stat(stat: rustix::fs::Stat) -> io::Result<Self> {
        if rustix::fs::FileType::from_raw_mode(stat.st_mode) != rustix::fs::FileType::Directory {
            return Err(io::ErrorKind::NotADirectory.into());
        }
        Ok(Self {
            modified: system_time_from_unix(stat.st_mtime, stat.st_mtime_nsec)?,
            birth: system_time_from_unix(stat.st_birthtime, stat.st_birthtime_nsec).ok(),
            device: stat.st_dev as u64,
            inode: stat.st_ino,
            changed: (stat.st_ctime, stat.st_ctime_nsec),
        })
    }

    fn volume_generation(&self) -> Option<(u64, u64, SystemTime)> {
        #[cfg(unix)]
        {
            Some((self.device, self.inode, self.birth?))
        }
        #[cfg(windows)]
        {
            let (volume, file, _) = self.physical?;
            Some((volume, file, self.birth?))
        }
        #[cfg(not(any(unix, windows)))]
        {
            None
        }
    }
    fn same_instance(&self, current: &Self) -> bool {
        self == current
            || self
                .volume_generation()
                .zip(current.volume_generation())
                .is_some_and(|(previous, current)| previous == current)
    }

    async fn at(path: &str) -> io::Result<Self> {
        let path = PathBuf::from(path);
        crate::storage_api::ecstore_spawn_blocking_with_resource_ownership(move || {
            let meta = match std::fs::symlink_metadata(&path) {
                Ok(meta) => meta,
                #[cfg(target_os = "macos")]
                Err(error) if native_io::is_name_too_long(&error) => {
                    return Self::from_stat(native_io::stat_no_follow(&path)?);
                }
                Err(error) => return Err(error),
            };
            if !meta.is_dir() {
                return Err(io::ErrorKind::NotADirectory.into());
            }
            #[cfg(unix)]
            use std::os::unix::fs::MetadataExt;
            #[cfg(windows)]
            let identity = same_file::Handle::from_path(&path)?;
            #[cfg(windows)]
            let physical = winapi_util::file::information(identity.as_file()).ok().and_then(|info| {
                let created = i64::try_from(info.creation_time()?).ok()?;
                (info.file_index() != 0).then_some((info.volume_serial_number(), info.file_index(), created))
            });
            Ok(Self {
                modified: meta.modified()?,
                birth: meta.created().ok(),
                #[cfg(unix)]
                device: meta.dev(),
                #[cfg(unix)]
                inode: meta.ino(),
                #[cfg(unix)]
                changed: (meta.ctime(), meta.ctime_nsec()),
                #[cfg(windows)]
                identity,
                #[cfg(windows)]
                physical,
            })
        })
        .await
        .map_err(io::Error::other)?
    }
}

#[derive(Default)]
pub(super) struct DirectoryWork {
    names: NamePages,
    // For a prefix tree the canonical child values live in the bucket cache.
    // The final compaction threshold caps how many paths this list can hold.
    pub(super) linked: Vec<String>,
    pub(super) compacted_total: super::DataUsageEntry,
    pub(super) measured_at: Option<u64>,
    pub(super) gap: bool,
    compacted: bool,
    recorder: Option<Recorder>,
}

impl DirectoryWork {
    pub(super) fn restore_mode(&mut self, compacted: bool) {
        if self.compacted && !compacted {
            self.rewind();
        }
    }
    fn maybe_checkpoint(&mut self) {
        if let Some(recorder) = &mut self.recorder
            && recorder.last_update.elapsed() >= Duration::from_secs(1)
        {
            recorder.last_update = Instant::now();
            self.checkpoint();
        }
    }
    pub(super) fn checkpoint(&self) {
        if let Some(recorder) = &self.recorder {
            recorder.save(self);
        }
    }
    fn counted_through(&self) -> Option<&str> {
        if self.compacted && !self.gap {
            self.names.through()
        } else {
            None
        }
    }
    pub(super) fn next_name(&mut self) -> Option<String> {
        self.names.next()
    }
    pub(super) fn acknowledge(&mut self, name: &str, linked: bool, compacted: bool) {
        if self.names.acknowledge() {
            self.compacted = compacted;
            if compacted {
                self.measured_at = crate::data_usage_define::scan_measurement_time_millis(std::time::SystemTime::now());
            }
            if linked && !compacted {
                self.linked.push(name.to_owned());
            }
            self.maybe_checkpoint();
        }
    }
    pub(super) fn rewind(&mut self) {
        self.compacted = false;
        self.names.rewind();
        self.linked.clear();
        self.compacted_total = super::DataUsageEntry::default();
        self.measured_at = None;
        self.gap = false;
    }
}

struct Listing {
    reader: Option<DirectoryStream>,
    pending: Option<native_io::DirEntry>,
    delivery: Option<(native_io::DirEntry, bool)>,
    classified: Option<Option<native_io::EntryFileType>>,
    markers: [Option<native_io::DirEntry>; 2],
    abandoned: Option<super::DataUsageHashMap>,
    work: DirectoryWork,
    failed: bool,
}

struct Parked {
    scope: DirectoryScope,
    parked_at: Instant,
    serial: u64,
    stamp: DirectoryStamp,
    listing: Box<Listing>,
}

impl Parked {
    fn replaced_or_reclassified(&self, current: &DirectoryStamp) -> bool {
        !self.stamp.same_instance(current)
            || (self.stamp != *current && matches!(self.scope.mode, FolderScanMode::ErasureCandidate { .. }))
    }

    fn needs_relisting(&self, current: &DirectoryStamp) -> bool {
        self.replaced_or_reclassified(current)
            || (self.stamp != *current
                && self.listing.work.names.pivot.is_some()
                && self.listing.work.counted_through().is_none())
    }
}

static PARKED: LazyLock<Mutex<HashMap<PathBuf, Parked>>> = LazyLock::new(|| Mutex::new(HashMap::new()));

fn expired_slots(slots: &mut HashMap<PathBuf, Parked>) -> Vec<(PathBuf, Parked)> {
    slots
        .extract_if(|_, parked| {
            parked.scope.disk.strong_count() == 0 || parked.parked_at.elapsed() > Duration::from_secs(24 * 3600)
        })
        .collect()
}

/// A routing hint only. The admitted walker revalidates the physical source,
/// bucket instance, coverage plan and directory before using a parked stream.
pub(crate) fn parked_bucket_disks(bucket: &str) -> Vec<Weak<Disk>> {
    let mut slots = PARKED.lock().unwrap_or_else(|p| p.into_inner());
    let expired = expired_slots(&mut slots);
    let matches = slots
        .values()
        .filter(|entry| entry.scope.bucket.as_ref() == bucket)
        .map(|entry| entry.scope.disk.clone())
        .collect();
    drop(slots);
    drop(expired);
    matches
}

pub(super) fn is_parked(path: &str) -> bool {
    PARKED.lock().unwrap_or_else(|p| p.into_inner()).contains_key(Path::new(path))
}

pub(super) fn forget_bucket(info: &DataUsageCacheInfo) {
    let mut slots = PARKED.lock().unwrap_or_else(|p| p.into_inner());
    let removed = slots
        .extract_if(|_, parked| {
            Some(parked.scope.source) == info.source
                && parked.scope.bucket.as_ref() == info.name
                && parked.scope.owner <= (info.leader_epoch, info.next_cycle)
        })
        .collect::<Vec<_>>();
    drop(slots);
    drop(removed);
}

// Prefer existing active work over cyclic LRU eviction. Under pressure, a
// retired sweep or unusable directory must not monopolize a physical slot.
async fn reclaim_retired(scope: &DirectoryScope, path: &Path) {
    static NEXT_PROBE: AtomicUsize = AtomicUsize::new(0);
    let candidate = {
        let mut slots = PARKED.lock().unwrap_or_else(|p| p.into_inner());
        if slots.contains_key(path) {
            return;
        }
        let disk_slots: Vec<_> = slots
            .iter()
            .filter(|(_, parked)| parked.scope.disk.ptr_eq(&scope.disk))
            .collect();
        if disk_slots.len() < PARKED_DIRECTORIES_PER_DISK {
            return;
        }
        if let Some((retired, _)) = disk_slots.iter().find(|(_, parked)| scope.supersedes(&parked.scope)) {
            let retired = (*retired).clone();
            let removed = slots.remove(&retired);
            drop(slots);
            drop(removed);
            return;
        }
        let (path, parked) = disk_slots[NEXT_PROBE.fetch_add(1, Ordering::Relaxed) % disk_slots.len()];
        (path.clone(), parked.serial)
    };
    let Some(candidate_path) = candidate.0.to_str() else { return };
    let current = DirectoryStamp::at(candidate_path).await;
    let mut slots = PARKED.lock().unwrap_or_else(|p| p.into_inner());
    let stale = slots.get(&candidate.0).is_some_and(|parked| {
        parked.serial == candidate.1
            && match &current {
                Ok(stamp) => parked.needs_relisting(stamp),
                Err(error) => matches!(error.kind(), io::ErrorKind::NotFound | io::ErrorKind::NotADirectory),
            }
    });
    let retired = stale.then(|| slots.remove(&candidate.0));
    drop(slots);
    drop(retired);
}

fn valid_component(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 4096
        && name != "."
        && name != ".."
        && !name.as_bytes().contains(&0)
        && std::path::Path::new(name)
            .file_name()
            .is_some_and(|part| part == std::ffi::OsStr::new(name))
}

pub(super) struct ScannerDirectory {
    path: Arc<Path>,
    scope: Option<(DirectoryScope, DirectoryStamp)>,
    directory_name: Arc<str>,
    budget: Arc<ScannerCycleBudget>,
    listing: Option<Box<Listing>>,
    marker: usize,
    pub(super) enumeration_only: bool,
    resumed: bool,
    pub(super) directory_replaced: bool,
    pub(super) resumed_after_mutation: bool,
    pub(super) batch_entries: usize,
}

impl ScannerDirectory {
    pub(super) async fn open_for_disk(
        disk: &Arc<Disk>,
        path: &str,
        directory_name: &str,
        scope: Option<DirectoryScope>,
        budget: Arc<ScannerCycleBudget>,
        saved: Option<Saved>,
    ) -> io::Result<Self> {
        if crate::is_virtual_or_non_local_disk(disk) {
            let reader = DirectoryStream::open_virtual(disk, path, directory_name).await?;
            let listing = Box::new(Listing {
                reader: Some(reader),
                pending: None,
                delivery: None,
                classified: None,
                markers: [None, None],
                abandoned: None,
                work: DirectoryWork::default(),
                failed: false,
            });
            return Ok(Self {
                path: Arc::from(Path::new(path)),
                scope: None,
                directory_name: Arc::from(directory_name),
                budget,
                listing: Some(listing),
                marker: 0,
                enumeration_only: false,
                resumed: false,
                directory_replaced: false,
                resumed_after_mutation: false,
                batch_entries: 0,
            });
        }
        Self::open(path, directory_name, scope, budget, saved).await
    }

    pub(super) async fn open(
        path: &str,
        directory_name: &str,
        scope: Option<DirectoryScope>,
        budget: Arc<ScannerCycleBudget>,
        saved: Option<Saved>,
    ) -> io::Result<Self> {
        // A different physical directory must never inherit old names. Directory
        // timestamps supplement (and cannot replace) the scanner's plan fences.
        let mut stamp = if scope.is_some() {
            Some(DirectoryStamp::at(path).await?)
        } else {
            None
        };
        if let Some(scope) = &scope {
            reclaim_retired(scope, Path::new(path)).await;
        }
        let parked = scope
            .as_ref()
            .and_then(|current| {
                let mut slots = PARKED.lock().unwrap_or_else(|p| p.into_inner());
                let key = Path::new(path);
                if slots
                    .get(key)
                    .is_some_and(|p| p.scope.disk.ptr_eq(&current.disk) && p.scope.owner > current.owner)
                {
                    return None;
                }
                slots.remove(key)
            })
            .filter(|entry| scope.as_ref().is_some_and(|current| entry.scope.matches(current)));
        let directory_replaced = parked
            .as_ref()
            .zip(stamp.as_ref())
            .is_some_and(|(entry, current)| entry.replaced_or_reclassified(current));
        let parked = parked.filter(|entry| stamp.as_ref().is_some_and(|current| !entry.needs_relisting(current)));
        let mut resumed = parked.is_some();
        let mut previous = saved
            .as_ref()
            .and_then(|slot| slot.lock().unwrap_or_else(|p| p.into_inner()).clone());
        let durable_scope = scope.as_ref().map(Scope::new);
        let endpoint = scope.as_ref().map(|s| s.endpoint.clone()).unwrap_or_default();
        let mut physical = scope
            .as_ref()
            .zip(stamp.as_ref())
            .and_then(|(scope, stamp)| Physical::of(&scope.endpoint, stamp));
        // Completed membership does not depend on a native read position. Keep
        // it, and the counts it validates, for the rest of this sweep when only
        // the directory's contents changed. Retain the times it was listed at,
        // so every later turn still observes the change.
        let mut restored_after_mutation = false;
        if parked.is_none()
            && let (Some(old), Some(current), Some(source), Some(stamp)) = (&previous, &durable_scope, &physical, &mut stamp)
            && let Some(listed) = old.listed_before_mutation(directory_name, current, source, stamp.birth)
        {
            listed.apply_times(stamp);
            physical = Some(listed.clone());
            restored_after_mutation = true;
        }
        let birth = stamp.as_ref().and_then(|stamp| stamp.birth);
        let mut replaced = directory_replaced
            || (parked.is_none()
                && previous.as_ref().is_some_and(|old| {
                    old.endpoint() == endpoint
                        && old.physical.is_some()
                        && (old.physical != physical || old.birth_conflicts(birth))
                }));
        previous = previous.filter(|old| {
            durable_scope
                .as_ref()
                .is_some_and(|current| old.restore_allowed(directory_name, current, &physical, birth))
        });
        let resumed_after_mutation =
            restored_after_mutation || parked.as_ref().is_some_and(|entry| Some(&entry.stamp) != stamp.as_ref());
        let mut listing = if let Some(parked) = parked {
            // The accepted names and anchor belong to the original stamp, not
            // the re-open time. A cold reader must still reject that anchor.
            stamp = Some(parked.stamp);
            parked.listing
        } else {
            let mut reader = None;
            if let Some(checkpoint) = &previous {
                if checkpoint.sealed {
                    resumed = true;
                } else if let Some(anchor) = &checkpoint.anchor {
                    match DirectoryStream::open_at(path, anchor).await {
                        Ok(restored) => {
                            reader = Some(restored);
                            resumed = true;
                        }
                        Err(error)
                            if matches!(
                                error.kind(),
                                io::ErrorKind::InvalidData
                                    | io::ErrorKind::Unsupported
                                    | io::ErrorKind::NotFound
                                    | io::ErrorKind::InvalidInput
                            ) =>
                        {
                            previous = None;
                            replaced = true;
                        }
                        Err(error) => return Err(error),
                    }
                }
            }
            if !resumed {
                reader = Some(DirectoryStream::open(path, scope.is_some()).await?);
            }
            let mut work = DirectoryWork::default();
            let mut markers = [None, None];
            if let Some(saved) = &previous {
                if resumed && let Some(owner) = &scope {
                    super::global_metrics().record_scanner_checkpoint_used();
                    tracing::debug!(
                        event = super::EVENT_SCANNER_FOLDER_STATE,
                        component = super::LOG_COMPONENT_SCANNER,
                        subsystem = super::LOG_SUBSYSTEM_FOLDER,
                        state = "directory_checkpoint_restored",
                        bucket = %owner.bucket,
                        directory = directory_name,
                        disk = %endpoint,
                        leader_epoch = owner.owner.0,
                        cycle = owner.owner.1,
                        restore_mode = if saved.sealed { "sealed_membership" } else { "native_position" },
                        entries_read = saved.entries_read,
                        revalidation_start_after = saved.pivot.as_deref(),
                        revalidation_retry_used = saved.revalidation_retry_used(),
                        completed_objects = saved.aggregate.as_ref().map(|aggregate| aggregate.value.objects),
                        completed_through = saved.aggregate.as_ref().map(|aggregate| aggregate.through.as_str()),
                        "Restored directory checkpoint"
                    );
                }
                work.names = NamePages::restore(&saved.pages, saved.sealed, saved.aggregate.as_ref().map(|a| a.through.as_str()));
                if let Some(pivot) = &saved.pivot {
                    work.names
                        .resume_circular(pivot, saved.aggregate.as_ref().map(|a| a.through.as_str()));
                    work.compacted = true;
                }
                if let Some(aggregate) = &saved.aggregate {
                    work.compacted = true;
                    work.compacted_total = aggregate.value.clone();
                    work.measured_at = saved.measured_at;
                }
                let physical_path: Arc<Path> = Arc::from(Path::new(path));
                if let Some(part) = &saved.part {
                    markers[0] = Some(native_io::DirEntry::recorded(physical_path.clone(), part.into(), None));
                }
                if saved.metadata {
                    markers[1] = Some(native_io::DirEntry::recorded(physical_path, super::STORAGE_FORMAT_FILE.into(), None));
                }
            }
            Box::new(Listing {
                reader,
                pending: None,
                delivery: None,
                classified: None,
                markers,
                abandoned: None,
                work,
                failed: false,
            })
        };
        if let (Some(slot), Some(durable_scope)) = (saved, durable_scope) {
            if let Some(recorder) = &mut listing.work.recorder {
                recorder.slot = slot;
                recorder.scope = durable_scope;
            } else {
                let physical = if resumed_after_mutation {
                    stamp.as_ref().and_then(|stamp| Physical::of(&endpoint, stamp))
                } else {
                    physical
                };
                let recorder = Recorder::new(
                    slot,
                    directory_name,
                    durable_scope,
                    endpoint,
                    physical,
                    stamp.as_ref().and_then(|stamp| stamp.birth),
                    previous.as_ref(),
                );

                listing.work.recorder = Some(recorder);
            }
        }
        Ok(Self {
            path: Arc::from(Path::new(path)),
            scope: scope.zip(stamp),
            directory_name: Arc::from(directory_name),
            budget,
            listing: Some(listing),
            marker: 0,
            enumeration_only: false,
            resumed,
            directory_replaced: replaced,
            resumed_after_mutation,
            batch_entries: 0,
        })
    }

    pub(super) fn continues_stream(&self) -> bool {
        self.resumed
    }
    pub(super) fn indexed(&self) -> bool {
        self.scope.is_some()
    }
    pub(super) async fn verify_current(&mut self) -> io::Result<()> {
        let Some((_, original)) = &self.scope else { return Ok(()) };
        let path = self.path.to_str().ok_or(io::ErrorKind::InvalidInput)?;
        let current = DirectoryStamp::at(path).await?;
        if *original == current {
            return Ok(());
        }
        if let Some(listing) = &mut self.listing {
            listing.failed = true;
        }
        Err(directory_changed_io_error("scanner directory changed during traversal"))
    }

    pub(super) fn folder_count(&self) -> Option<usize> {
        self.indexed()
            .then(|| self.listing.as_ref().map_or(0, |l| l.work.names.len()))
    }
    pub(super) fn finished_listing(&self) -> bool {
        self.listing.as_ref().is_some_and(|l| l.work.names.ready())
    }
    pub(super) fn work(&mut self) -> Option<&mut DirectoryWork> {
        if !self.indexed() {
            return None;
        }
        self.listing.as_mut().map(|listing| &mut listing.work)
    }
    pub(super) fn resolve_abandoned(&mut self, path: &str) {
        if let Some(abandoned) = self.listing.as_mut().and_then(|l| l.abandoned.as_mut()) {
            abandoned.remove(path);
        }
    }
    pub(super) fn hold_abandoned(&mut self, baseline: &mut super::DataUsageHashMap) {
        if self.indexed()
            && let Some(listing) = &mut self.listing
            && listing.abandoned.is_none()
        {
            if !baseline.is_empty() && self.resumed {
                // Cold restore carries classified members, not the previous
                // process's transient unresolved heal candidates.
                for page in listing.work.names.snapshot() {
                    for name in page.names() {
                        baseline.remove(&super::path_join_buf(&[&self.directory_name, name]));
                    }
                }
            }
            listing.abandoned = Some(std::mem::take(baseline));
        }
    }
    pub(super) fn restore_abandoned(&self, baseline: &mut super::DataUsageHashMap) {
        if let Some(abandoned) = self.listing.as_ref().and_then(|listing| listing.abandoned.as_ref()) {
            baseline.clone_from(abandoned);
        }
    }

    pub(super) async fn peek_entry(&mut self) -> io::Result<Option<native_io::DirEntry>> {
        if let Some((entry, enumeration_only)) = self.listing.as_ref().and_then(|listing| listing.delivery.as_ref()) {
            self.enumeration_only = *enumeration_only;
            return Ok(Some(entry.clone()));
        }
        let entry = self.next_entry().await?;
        if let (Some(listing), Some(entry)) = (&mut self.listing, &entry) {
            listing.delivery = Some((entry.clone(), self.enumeration_only));
        }
        Ok(entry)
    }

    pub(super) fn accept_entry(&mut self) {
        let Some(listing) = &mut self.listing else { return };
        let Some((entry, _)) = listing.delivery.take() else { return };
        // Discovering a name can precede the I/O admission wait. Commit its
        // classification and native position together only after admission;
        // a cold retry then re-reads any name still pending on cancellation.
        let Some(kind) = listing.classified.take() else { return };
        let name = entry.file_name();
        let text = name.to_string_lossy();
        if let Some(state) = &mut listing.work.recorder {
            state.anchor = entry.anchor().cloned();
            state.entries_read = state.entries_read.saturating_add(1);
            state.valid_names &= name.to_str().is_some_and(valid_component);
        }
        if let Some(kind) = kind {
            let direct_part = kind.is_file() && super::is_erasure_part_name(&text);
            if kind.is_dir() {
                if let Some(abandoned) = &mut listing.abandoned
                    && !abandoned.is_empty()
                {
                    abandoned.remove(&super::path_join_buf(&[&self.directory_name, &text]));
                }
                listing.work.names.add(text.into_owned());
            } else if direct_part {
                if let Some(state) = &mut listing.work.recorder {
                    state.part.get_or_insert_with(|| text.to_string());
                }
                listing.markers[0].get_or_insert_with(|| native_io::DirEntry::recorded(self.path.clone(), name, Some(kind)));
            } else if text == super::STORAGE_FORMAT_FILE {
                if let Some(state) = &mut listing.work.recorder {
                    state.metadata = true;
                }
                listing.markers[1] = Some(native_io::DirEntry::recorded(self.path.clone(), name, Some(kind)));
            }
        }
        listing.work.maybe_checkpoint();
    }

    async fn next_entry(&mut self) -> io::Result<Option<native_io::DirEntry>> {
        let erasure_candidate = self
            .scope
            .as_ref()
            .is_some_and(|(scope, _)| scope.mode != FolderScanMode::Namespace);
        let indexed = self.indexed();
        let listing = self
            .listing
            .as_mut()
            .ok_or_else(|| io::Error::other("scanner directory already returned"))?;
        self.enumeration_only = false;
        if let Some(reader) = listing.reader.as_mut() {
            if !indexed {
                return reader.next_entry().await;
            }
            listing.work.names.flush_full().await?;
            if listing.pending.is_none() {
                listing.pending = match reader.next_entry().await {
                    Ok(entry) => entry,
                    Err(error) => {
                        listing.failed = true;
                        return Err(error);
                    }
                };
            }
            if let Some(entry) = &listing.pending {
                let kind = match entry.file_type().await {
                    Ok(kind) => Some(kind),
                    Err(error) if matches!(error.kind(), io::ErrorKind::NotFound | io::ErrorKind::TooManyLinks) => None,
                    Err(error) => {
                        listing.failed = true;
                        return Err(error);
                    }
                };
                let name = entry.file_name();
                let text = name.to_string_lossy();
                self.enumeration_only = kind.is_none_or(|kind| {
                    (!kind.is_symlink() || text == super::STORAGE_FORMAT_FILE)
                        && !(erasure_candidate && kind.is_file() && super::is_erasure_part_name(&text))
                });
                listing.classified = Some(kind);
                return Ok(listing.pending.take());
            }
            listing.reader = None;
            listing.work.names.finish();
            listing.work.maybe_checkpoint();
        }
        while self.marker < listing.markers.len() {
            let marker = self.marker;
            self.marker += 1;
            if let Some(entry) = &listing.markers[marker] {
                return Ok(Some(entry.clone()));
            }
        }
        Ok(None)
    }
}

impl Drop for ScannerDirectory {
    fn drop(&mut self) {
        let Some((mut scope, stamp)) = self.scope.take() else { return };
        let Some(listing) = self.listing.take() else { return };
        if listing.failed {
            if let Some(recorder) = &listing.work.recorder {
                *recorder.slot.lock().unwrap_or_else(|p| p.into_inner()) = None;
            }
            return;
        }
        // An owner cancellation can still persist a partial cache. Keep its
        // last accepted native position while releasing the live reader.
        listing.work.checkpoint();
        if self.budget.reason().is_none() {
            return;
        }
        scope.freeze_for_parking();
        let mut slots = PARKED.lock().unwrap_or_else(|p| p.into_inner());
        let expired = expired_slots(&mut slots);
        let key = self.path.to_path_buf();
        let replaced = slots
            .get(&key)
            .is_some_and(|p| !p.scope.disk.ptr_eq(&scope.disk) || p.scope.owner < scope.owner)
            .then(|| slots.remove(&key));
        if slots.values().filter(|p| p.scope.disk.ptr_eq(&scope.disk)).count() < PARKED_DIRECTORIES_PER_DISK
            && let std::collections::hash_map::Entry::Vacant(slot) = slots.entry(key)
        {
            static NEXT_SERIAL: AtomicU64 = AtomicU64::new(0);
            slot.insert(Parked {
                scope,
                parked_at: Instant::now(),
                serial: NEXT_SERIAL.fetch_add(1, Ordering::Relaxed),
                stamp,
                listing,
            });
        }
        drop(slots);
        drop((expired, replaced));
    }
}

#[cfg(all(test, target_os = "macos"))]
mod tests {
    use super::*;
    use rustix::fs::{Mode, OFlags, mkdirat, openat, symlinkat};

    #[tokio::test]
    async fn directory_stamp_handles_macos_paths_beyond_path_max() {
        let root = tempfile::tempdir().expect("temp dir");
        let base = std::fs::canonicalize(root.path()).expect("canonical root");

        // Short path: verify stat_no_follow -> from_stat matches std::fs::symlink_metadata exactly.
        let short_stamp = DirectoryStamp::at(base.to_str().expect("base path"))
            .await
            .expect("short directory stamp");
        let stat_stamp =
            DirectoryStamp::from_stat(native_io::stat_no_follow(&base).expect("stat_no_follow short")).expect("stamp from stat");
        assert!(short_stamp == stat_stamp, "from_stat must match symlink_metadata stamp");

        // Construct a >= PATH_MAX directory, symlink, regular file, and missing path.
        let available = 1008_usize
            .checked_sub(base.as_os_str().len().saturating_add(1))
            .filter(|&len| len >= 2)
            .expect("temp dir leaves room under PATH_MAX");
        let mut key = format!("{}/", "a".repeat(95)).repeat((available - 1) / 96);
        key.push_str(&"z".repeat(available - key.len()));
        let parent_path = base.join(&key);
        std::fs::create_dir_all(&parent_path).expect("create parent");
        let parent_fd = std::fs::File::open(&parent_path).expect("open parent");

        let dir_name = "01234567-89ab-cdef-0123-456789abcdef";
        mkdirat(&parent_fd, dir_name, Mode::RWXU).expect("create long dir");
        symlinkat(dir_name, &parent_fd, "11111111-89ab-cdef-0123-456789abcdef").expect("create long symlink");
        let file_fd = openat(
            &parent_fd,
            "22222222-89ab-cdef-0123-456789abcdef",
            OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL,
            Mode::RUSR | Mode::WUSR,
        )
        .expect("create long file");
        drop(file_fd);

        let long_dir = parent_path.join(dir_name);
        assert!(long_dir.as_os_str().len() >= 1024);
        let stamp1 = DirectoryStamp::at(long_dir.to_str().expect("long dir path"))
            .await
            .expect("stamp long directory");
        let stamp2 = DirectoryStamp::at(long_dir.to_str().expect("long dir path"))
            .await
            .expect("re-stamp long directory");
        assert!(stamp1 == stamp2);

        let long_link = parent_path.join("11111111-89ab-cdef-0123-456789abcdef");
        assert_eq!(
            DirectoryStamp::at(long_link.to_str().expect("long symlink path"))
                .await
                .err()
                .expect("symlink must be rejected")
                .kind(),
            io::ErrorKind::NotADirectory
        );

        let long_file = parent_path.join("22222222-89ab-cdef-0123-456789abcdef");
        assert_eq!(
            DirectoryStamp::at(long_file.to_str().expect("long file path"))
                .await
                .err()
                .expect("regular file must be rejected")
                .kind(),
            io::ErrorKind::NotADirectory
        );

        let long_missing = parent_path.join("33333333-89ab-cdef-0123-456789abcdef");
        assert_eq!(
            DirectoryStamp::at(long_missing.to_str().expect("long missing path"))
                .await
                .err()
                .expect("missing path must fail")
                .kind(),
            io::ErrorKind::NotFound
        );
    }
}
