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

//! In-memory listing state for large object-namespace directories.
//!
//! Every ListObjectsV2 page resumes inside the same directory, and without a
//! cache each page re-reads and re-sorts the whole directory before it skips to
//! the marker, then opens and reads the `xl.meta` of every listed object. This
//! module keeps two things:
//!
//! - the sorted names of large directories, so later pages binary-search to
//!   the marker instead;
//! - per object, what a listing reads from its directory: the `xl.meta`
//!   header and metadata, the data dirs they name and whether the directory
//!   holds anything else.
//!
//! A cached entry is served only while BOTH of these hold:
//!
//! 1. **Kernel stamp.** `stat` returns exactly the device, inode, size, mtime
//!    and ctime recorded at install time: of the listed directory for a
//!    listing, of the object directory and of its `xl.meta` for an object.
//!    Every entry creation, removal or rename in a directory updates its
//!    mtime/ctime, a rename over `xl.meta` changes its inode and an in-place
//!    write its mtime and ctime (which nobody can set back), whoever does it
//!    (another RustFS path, a recovery task or an external process). An
//!    entry is installed only if what it was read from was already quiet for
//!    a "racy" margin before the read started (the git index rule), so a
//!    change made in the same timestamp tick as the snapshot cannot hide
//!    behind an equal stamp.
//! 2. **RustFS generation.** Every RustFS namespace mutation holds a
//!    [`DirMutationTicket`] for the paths it touches: namespace mutation
//!    leases take one for their paths, and each primitive that creates,
//!    removes or renames an entry takes one for both ends through
//!    [`with_namespace_change`], with or without a lease or owner, and a
//!    file writer holds one for its file from the open until its last write
//!    returns. A ticket bumps a generation for each path and all its
//!    ancestors below the disk root, before and after the mutation, and keeps
//!    an in-flight count while it runs, so a rename or removal invalidates
//!    the directory it leaves as well as the one it enters. An entry is
//!    installed only if no ticket
//!    started or was in flight on its directory while it was read, and served
//!    only while the generation is unchanged and nothing is in flight. The
//!    stamp alone is not enough: a change in the same timestamp tick as the
//!    last one, or after the wall clock stepped back (NTP, VM resume), can
//!    leave the device, inode, mtime and ctime identical.
//!
//! Sorted listings expire after a TTL without successful stamp/generation
//! validation; active pagination renews them. Object entries retain a fixed
//! TTL. Each cache is bounded in bytes. Both
//! caches run only on Linux, and only on filesystems known to be local (see
//! `LOCAL_FILESYSTEMS`): elsewhere every listing reads the directory and
//! `xl.meta`.

#[cfg(target_os = "linux")]
pub(super) mod ssd;

use parking_lot::{Mutex, RwLock};
use std::collections::HashMap;
use std::hash::{BuildHasher, Hasher};
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant, SystemTime};

pub(crate) const ENV_LIST_DIR_CACHE_ENABLE: &str = "RUSTFS_LIST_DIR_CACHE_ENABLE";
pub(crate) const ENV_LIST_DIR_CACHE_MIN_ENTRIES: &str = "RUSTFS_LIST_DIR_CACHE_MIN_ENTRIES";
pub(crate) const ENV_LIST_DIR_CACHE_MAX_BYTES: &str = "RUSTFS_LIST_DIR_CACHE_MAX_BYTES";
pub(crate) const ENV_LIST_DIR_CACHE_TTL_SECS: &str = "RUSTFS_LIST_DIR_CACHE_TTL_SECS";
pub(crate) const ENV_LIST_OBJECT_CACHE_ENABLE: &str = "RUSTFS_LIST_OBJECT_CACHE_ENABLE";
pub(crate) const ENV_LIST_OBJECT_CACHE_MAX_BYTES: &str = "RUSTFS_LIST_OBJECT_CACHE_MAX_BYTES";

const DEFAULT_MIN_ENTRIES: usize = 1024;
const DEFAULT_MAX_BYTES: usize = 128 << 20;
const DEFAULT_OBJECT_MAX_BYTES: usize = 128 << 20;
const DEFAULT_TTL_SECS: u64 = 30;

/// Quiet period required before a read when the filesystem stores sub-second
/// timestamps. Kernel timestamps come from the coarse clock, which lags the
/// wall clock by at most one scheduler tick (10 ms at HZ=100).
const RACY_MARGIN_FINE: Duration = Duration::from_millis(100);
/// Quiet period when both timestamps have zero nanoseconds, which is what
/// filesystems with one- or two-second granularity report.
const RACY_MARGIN_COARSE: Duration = Duration::from_secs(3);

const GENERATION_SLOTS: usize = 1 << 16;

struct Config {
    enabled: bool,
    min_entries: usize,
    max_bytes: usize,
    objects_enabled: bool,
    object_max_bytes: usize,
    ttl: Duration,
}

static CONFIG: LazyLock<Config> = LazyLock::new(|| Config {
    enabled: rustfs_utils::get_env_bool(ENV_LIST_DIR_CACHE_ENABLE, true),
    min_entries: rustfs_utils::get_env_usize(ENV_LIST_DIR_CACHE_MIN_ENTRIES, DEFAULT_MIN_ENTRIES).max(1),
    max_bytes: rustfs_utils::get_env_usize(ENV_LIST_DIR_CACHE_MAX_BYTES, DEFAULT_MAX_BYTES),
    objects_enabled: rustfs_utils::get_env_bool(ENV_LIST_OBJECT_CACHE_ENABLE, true),
    object_max_bytes: rustfs_utils::get_env_usize(ENV_LIST_OBJECT_CACHE_MAX_BYTES, DEFAULT_OBJECT_MAX_BYTES),
    ttl: Duration::from_secs(rustfs_utils::get_env_u64(ENV_LIST_DIR_CACHE_TTL_SECS, DEFAULT_TTL_SECS)),
});

fn config() -> &'static Config {
    &CONFIG
}

pub(crate) fn enabled() -> bool {
    #[cfg(test)]
    if BYPASS.with(std::cell::Cell::get) {
        return false;
    }
    cfg!(target_os = "linux") && config().enabled
}

/// Whether listings may serve object metadata from memory. Read it where the
/// request runs: the reads themselves happen on blocking threads.
pub(crate) fn objects_enabled() -> bool {
    #[cfg(test)]
    if BYPASS.with(std::cell::Cell::get) {
        return false;
    }
    cfg!(target_os = "linux") && config().objects_enabled
}

#[cfg(test)]
thread_local! {
    static BYPASS: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Runs `f` with both caches disabled on this thread, to compare against.
#[cfg(all(test, target_os = "linux"))]
pub(crate) async fn bypassed<T>(f: impl Future<Output = T>) -> T {
    BYPASS.with(|bypass| bypass.set(true));
    let out = f.await;
    BYPASS.with(|bypass| bypass.set(false));
    out
}

/// Smallest directory, in raw entries, worth a sorted listing.
pub(crate) fn min_entries() -> usize {
    config().min_entries
}

// ---------------------------------------------------------------------------
// Generations
// ---------------------------------------------------------------------------

struct Slot {
    generation: AtomicU64,
    in_flight: AtomicU64,
}

static SLOTS: LazyLock<Box<[Slot]>> = LazyLock::new(|| {
    (0..GENERATION_SLOTS)
        .map(|_| Slot {
            generation: AtomicU64::new(0),
            in_flight: AtomicU64::new(0),
        })
        .collect()
});

static HASHER: LazyLock<std::collections::hash_map::RandomState> = LazyLock::new(Default::default);

/// Disk roots, in both configured and I/O form (on Linux the I/O root is
/// `/proc/self/fd/<n>/.`), so a path names the same slot whichever form a
/// caller used. Only paths below a registered root get generations.
static ROOTS: RwLock<Vec<(Vec<u8>, u32)>> = RwLock::new(Vec::new());

fn normalized(path: &Path) -> Vec<u8> {
    let mut out = Vec::with_capacity(path.as_os_str().len());
    for component in path.components() {
        match component {
            Component::RootDir => out.push(b'/'),
            Component::CurDir | Component::Prefix(_) => {}
            Component::ParentDir => push_component(&mut out, b".."),
            Component::Normal(part) => push_component(&mut out, part.as_encoded_bytes()),
        }
    }
    out
}

fn push_component(out: &mut Vec<u8>, part: &[u8]) {
    if !out.is_empty() && out.last() != Some(&b'/') {
        out.push(b'/');
    }
    out.extend_from_slice(part);
}

/// Registers every form of one disk root under a shared identity.
pub(crate) fn register_disk_root(forms: &[&Path]) {
    let keys: Vec<Vec<u8>> = forms.iter().map(|path| normalized(path)).collect();
    let mut roots = ROOTS.write();
    let id = keys
        .iter()
        .find_map(|key| roots.iter().find(|(root, _)| root == key).map(|(_, id)| *id))
        .unwrap_or(roots.len() as u32);
    for key in keys {
        if !roots.iter().any(|(root, _)| *root == key) {
            roots.push((key, id));
        }
    }
    // Longest root first, so nested roots resolve to the innermost disk.
    roots.sort_by_key(|(root, _)| std::cmp::Reverse(root.len()));
}

/// Root identity and the root-relative remainder of `path`.
fn split_root(path: &Path) -> Option<(u32, Vec<u8>)> {
    let key = normalized(path);
    let roots = ROOTS.read();
    roots.iter().find_map(|(root, id)| {
        let rest = key.strip_prefix(root.as_slice())?;
        match rest {
            [] => Some((*id, Vec::new())),
            [b'/', rest @ ..] => Some((*id, rest.to_vec())),
            _ if root.ends_with(b"/") => Some((*id, rest.to_vec())),
            _ => None,
        }
    })
}

fn slot_index(root: u32, relative: &[u8]) -> usize {
    let mut hasher = HASHER.build_hasher();
    hasher.write_u32(root);
    hasher.write(relative);
    (hasher.finish() as usize) % GENERATION_SLOTS
}

/// Slots of `path` and every ancestor up to and including its disk root.
fn ancestor_slots(path: &Path, out: &mut Vec<usize>) {
    let Some((root, relative)) = split_root(path) else {
        return;
    };
    out.push(slot_index(root, &[]));
    for (i, byte) in relative.iter().enumerate() {
        if *byte == b'/' {
            out.push(slot_index(root, &relative[..i]));
        }
    }
    if !relative.is_empty() {
        out.push(slot_index(root, &relative));
    }
}

/// Generation slot of one directory, if it lies below a registered disk root.
pub(crate) fn directory_slot(path: &Path) -> Option<usize> {
    split_root(path).map(|(root, relative)| slot_index(root, &relative))
}

/// Current `(generation, in_flight)` of a directory slot.
pub(crate) fn observe(slot: usize) -> (u64, u64) {
    let slot = &SLOTS[slot];
    // Read in the opposite order of `begin`, which increments in_flight first:
    // a mutation that has begun either shows in the generation or is in flight.
    let generation = slot.generation.load(Ordering::SeqCst);
    let in_flight = slot.in_flight.load(Ordering::SeqCst);
    (generation, in_flight)
}

/// Generation slots of `path` and of each of its ancestors below the disk
/// root, with their current generations; `None` outside a registered root.
/// The disk root itself is left out: every mutation on the disk bumps it.
#[cfg(target_os = "linux")]
pub(crate) fn path_generations(path: &Path) -> Option<Vec<(usize, u64)>> {
    let mut slots = Vec::new();
    ancestor_slots(path, &mut slots);
    let (_root, below_root) = slots.split_first()?;
    Some(below_root.iter().map(|&slot| (slot, observe(slot).0)).collect())
}

/// Marks a namespace mutation of some paths, from creation until drop. Hold
/// it for as long as the mutating system calls can still run, including after
/// the async caller is cancelled.
pub(crate) struct DirMutationTicket {
    slots: Vec<usize>,
}

impl DirMutationTicket {
    pub(crate) fn begin<'a>(paths: impl IntoIterator<Item = &'a Path>) -> Self {
        let mut slots = Vec::new();
        for path in paths {
            ancestor_slots(path, &mut slots);
        }
        slots.sort_unstable();
        slots.dedup();
        for &slot in &slots {
            let slot = &SLOTS[slot];
            slot.in_flight.fetch_add(1, Ordering::SeqCst);
            slot.generation.fetch_add(1, Ordering::SeqCst);
        }
        Self { slots }
    }
}

impl Drop for DirMutationTicket {
    fn drop(&mut self) {
        for &slot in &self.slots {
            let slot = &SLOTS[slot];
            slot.generation.fetch_add(1, Ordering::SeqCst);
            slot.in_flight.fetch_sub(1, Ordering::SeqCst);
        }
    }
}

/// Runs `op`, which creates, removes or renames entries at `paths`, as one
/// RustFS namespace mutation for directory listings. Pass both ends of a
/// rename: the directory an entry leaves changes as much as the one it
/// enters. Call it inside the blocking closure that makes the system calls,
/// so a cancelled async caller cannot end the mutation before they return.
pub(crate) fn with_namespace_change<'a, T>(paths: impl IntoIterator<Item = &'a Path>, op: impl FnOnce() -> T) -> T {
    let _ticket = DirMutationTicket::begin(paths);
    op()
}

// ---------------------------------------------------------------------------
// Filesystems
// ---------------------------------------------------------------------------

/// Filesystems whose stamps the caches trust, by `statfs` magic number
/// (include/uapi/linux/magic.h; ZFS from OpenZFS). On each of them the
/// kernel that serves RustFS is the only one that changes the files and
/// sets their times, from the clock the racy margin is measured against.
/// Anything else is left out, known or not: network and cluster filesystems
/// (NFS, SMB, Ceph, Lustre, GPFS, BeeGFS, ...), whose times come from other
/// clocks and whose same-tick changes show only in a change attribute that
/// `statx` does not report; FUSE, whose attributes are whatever the daemon
/// returns, cached for a timeout; and overlayfs, whose `statfs` does not
/// tell which filesystems lie under it (an upper layer can be FUSE, e.g.
/// virtiofs, and a lower one NFS).
#[cfg(target_os = "linux")]
const LOCAL_FILESYSTEMS: [u64; 7] = [
    0xEF53,      // ext2, ext3, ext4
    0x5846_5342, // XFS
    0x9123_683E, // Btrfs
    0x2FC1_2FC1, // ZFS
    0x0102_1994, // tmpfs
    0xF2F5_2010, // F2FS
    0xCA45_1A4E, // bcachefs
];

/// Whether stamps taken through `dir`, an open directory at `path`, can be
/// trusted (see `LOCAL_FILESYSTEMS`).
#[cfg(target_os = "linux")]
pub(crate) fn stamps_trusted_on(dir: &std::fs::File, path: &Path) -> bool {
    local_filesystem(path, || rustix::fs::fstatfs(dir))
}

/// Whether stamps of the directory at `path` can be trusted.
#[cfg(target_os = "linux")]
fn stamps_trusted_at(path: &Path) -> bool {
    local_filesystem(path, || rustix::fs::statfs(path))
}

#[cfg(target_os = "linux")]
fn local_filesystem(_path: &Path, statfs: impl FnOnce() -> rustix::io::Result<rustix::fs::StatFs>) -> bool {
    #[cfg(test)]
    if let Some(f_type) = reported_filesystem_type(_path) {
        return LOCAL_FILESYSTEMS.contains(&f_type);
    }
    // `f_type` is signed on some targets; magic numbers are 32 bits.
    statfs().is_ok_and(|stat| LOCAL_FILESYSTEMS.contains(&((stat.f_type as u64) & 0xFFFF_FFFF)))
}

/// `statfs` magic numbers that tests report instead of the real one, by
/// disk root identity.
#[cfg(all(test, target_os = "linux"))]
static REPORTED_FILESYSTEM_TYPES: Mutex<Vec<(u32, u64)>> = Mutex::new(Vec::new());

#[cfg(all(test, target_os = "linux"))]
fn reported_filesystem_type(path: &Path) -> Option<u64> {
    let (root, _) = split_root(path)?;
    REPORTED_FILESYSTEM_TYPES
        .lock()
        .iter()
        .find(|(reported, _)| *reported == root)
        .map(|(_, f_type)| *f_type)
}

/// Makes `statfs` report `f_type` for every path below the registered disk
/// root `root` until dropped.
#[cfg(all(test, target_os = "linux"))]
pub(crate) struct ReportedFilesystemType(u32);

#[cfg(all(test, target_os = "linux"))]
pub(crate) fn report_filesystem_type(root: &Path, f_type: u64) -> ReportedFilesystemType {
    let (id, _) = split_root(root).expect("a registered disk root");
    let mut reported = REPORTED_FILESYSTEM_TYPES.lock();
    reported.retain(|(root, _)| *root != id);
    reported.push((id, f_type));
    ReportedFilesystemType(id)
}

#[cfg(all(test, target_os = "linux"))]
impl Drop for ReportedFilesystemType {
    fn drop(&mut self) {
        REPORTED_FILESYSTEM_TYPES.lock().retain(|(root, _)| *root != self.0);
    }
}

/// The disk below `root` reports ext4, whatever the test machine's
/// temporary directory sits on (overlayfs in many CI containers), for tests
/// of how the caches invalidate rather than of where they run.
#[cfg(all(test, target_os = "linux"))]
pub(crate) fn assume_local_filesystem(root: &Path) -> ReportedFilesystemType {
    report_filesystem_type(root, 0xEF53)
}

// ---------------------------------------------------------------------------
// Kernel stamp
// ---------------------------------------------------------------------------

/// Identity and change times of one file or directory, as `stat` reports them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Stamp {
    dev: u64,
    ino: u64,
    size: u64,
    mtime: (i64, i64),
    ctime: (i64, i64),
}

impl Stamp {
    #[cfg(all(unix, any(test, target_os = "linux")))]
    pub(crate) fn of(path: &Path) -> std::io::Result<Self> {
        use std::os::unix::fs::MetadataExt;
        #[cfg(test)]
        if let Some(stamp) = frozen_stamp(path) {
            return Ok(stamp);
        }
        let meta = std::fs::symlink_metadata(path)?;
        Ok(Self {
            dev: meta.dev(),
            ino: meta.ino(),
            size: meta.size(),
            mtime: (meta.mtime(), meta.mtime_nsec()),
            ctime: (meta.ctime(), meta.ctime_nsec()),
        })
    }

    #[cfg(all(not(unix), test))]
    pub(crate) fn of(_path: &Path) -> std::io::Result<Self> {
        Err(std::io::Error::new(std::io::ErrorKind::Unsupported, "stamps need unix metadata"))
    }

    /// Stamp of a directory to list, or `Unsupported` on a filesystem whose
    /// stamps the caches do not trust (see `LOCAL_FILESYSTEMS`).
    #[cfg(target_os = "linux")]
    pub(crate) fn of_directory(path: &Path) -> std::io::Result<Self> {
        if !stamps_trusted_at(path) {
            return Err(std::io::Error::new(std::io::ErrorKind::Unsupported, "no stamps on this filesystem"));
        }
        Self::of(path)
    }

    #[cfg(not(target_os = "linux"))]
    pub(crate) fn of_directory(_path: &Path) -> std::io::Result<Self> {
        Err(std::io::Error::new(std::io::ErrorKind::Unsupported, "listing caches run on Linux only"))
    }

    /// Stamp of `path` below the directory `dir`, without following a final
    /// symlink. Only comparable with stamps taken the same way.
    ///
    /// Network filesystems answer `stat` from attributes cached for up to a
    /// minute, while opening the file revalidates them (close-to-open), so a
    /// cached stamp could hide a change that a fresh read would see. The
    /// stamp asks for current attributes; local filesystems ignore the flag.
    #[cfg(target_os = "linux")]
    pub(crate) fn at(dir: &std::fs::File, path: &Path) -> std::io::Result<Self> {
        use rustix::fs::{AtFlags, StatxFlags, statx};
        let wanted = StatxFlags::INO | StatxFlags::SIZE | StatxFlags::MTIME | StatxFlags::CTIME;
        let st = statx(dir, path, AtFlags::SYMLINK_NOFOLLOW | AtFlags::STATX_FORCE_SYNC, wanted)?;
        if !StatxFlags::from_bits_retain(st.stx_mask).contains(wanted) {
            // Without these fields a stamp cannot tell a changed file apart.
            return Err(std::io::Error::new(
                std::io::ErrorKind::Unsupported,
                "filesystem does not report inode, size and change times",
            ));
        }
        Ok(Self::from_statx(&st))
    }

    #[cfg(target_os = "linux")]
    fn from_statx(st: &rustix::fs::Statx) -> Self {
        Self {
            dev: (u64::from(st.stx_dev_major) << 32) | u64::from(st.stx_dev_minor),
            ino: st.stx_ino,
            size: st.stx_size,
            mtime: (st.stx_mtime.tv_sec, i64::from(st.stx_mtime.tv_nsec)),
            ctime: (st.stx_ctime.tv_sec, i64::from(st.stx_ctime.tv_nsec)),
        }
    }

    /// Whether the file had been unchanged for the racy margin when a read
    /// that started at `read_started` began.
    pub(crate) fn quiet_before(&self, read_started: SystemTime) -> bool {
        let coarse = self.mtime.1 == 0 && self.ctime.1 == 0;
        let margin = if coarse { RACY_MARGIN_COARSE } else { RACY_MARGIN_FINE };
        let Ok(since_epoch) = read_started.duration_since(SystemTime::UNIX_EPOCH) else {
            return false;
        };
        let Some(deadline) = since_epoch.checked_sub(margin) else {
            return false;
        };
        let newest = self.mtime.max(self.ctime);
        let Ok(secs) = u64::try_from(newest.0) else {
            // Pre-epoch timestamps are always older than the deadline.
            return true;
        };
        let newest = Duration::new(secs, u32::try_from(newest.1).unwrap_or(0).min(999_999_999));
        newest < deadline
    }
}

/// Frozen stamps of directories, by disk root identity and relative path.
#[cfg(test)]
static FROZEN_STAMPS: Mutex<Vec<(u32, Vec<u8>, Stamp)>> = Mutex::new(Vec::new());

#[cfg(test)]
fn frozen_stamp(path: &Path) -> Option<Stamp> {
    let (root, relative) = split_root(path)?;
    FROZEN_STAMPS
        .lock()
        .iter()
        .find(|(frozen_root, frozen, _)| *frozen_root == root && *frozen == relative)
        .map(|(_, _, stamp)| *stamp)
}

/// Until dropped, the stamp of one directory stays what it was when frozen,
/// back-dated an hour: the directory looks quiet, and no change to it shows
/// in its stamp, as after a wall-clock step back. Only the RustFS generation
/// can then invalidate its listing.
#[cfg(all(test, target_os = "linux"))]
pub(crate) struct FrozenStamp {
    root: u32,
    relative: Vec<u8>,
}

#[cfg(all(test, target_os = "linux"))]
pub(crate) fn freeze_stamp(dir: &Path) -> FrozenStamp {
    let (root, relative) = split_root(dir).expect("frozen directory below a registered disk root");
    let mut stamp = Stamp::of(dir).expect("stamp of the frozen directory");
    stamp.mtime = (stamp.mtime.0 - 3600, stamp.mtime.1);
    stamp.ctime = stamp.mtime;
    FROZEN_STAMPS.lock().push((root, relative.clone(), stamp));
    FrozenStamp { root, relative }
}

#[cfg(all(test, target_os = "linux"))]
impl Drop for FrozenStamp {
    fn drop(&mut self) {
        FROZEN_STAMPS
            .lock()
            .retain(|(root, relative, _)| *root != self.root || *relative != self.relative);
    }
}

// ---------------------------------------------------------------------------
// Listings
// ---------------------------------------------------------------------------

/// Sorted plain names and the encoded directory markers from the same snapshot.
pub(crate) struct DirListing {
    keys: Box<[Box<str>]>,
    pub(crate) markers: Box<[Box<str>]>,
    stamp: Option<Stamp>,
    generation: u64,
    installed: Instant,
    last_validated_ms: AtomicU64,
    bytes: usize,
    last_used: AtomicU64,
}

impl DirListing {
    /// Builds a listing from raw directory entries, as read by the walker
    /// (directories carry a trailing slash). Keep markers in disk form: prefix
    /// filtering precedes decoding, but ordering uses the decoded name.
    pub(crate) fn from_raw_entries(entries: &[String], dir_suffix: &str, meta_file: &str) -> Option<Self> {
        let mut keys = Vec::with_capacity(entries.len());
        let mut markers = Vec::new();
        let mut bytes = std::mem::size_of::<Self>();
        for entry in entries {
            if entry.ends_with(meta_file) {
                return None;
            }
            let Some(name) = entry.strip_suffix('/') else {
                // Other plain files never produce listing entries.
                continue;
            };
            if name.is_empty() || name.contains('/') {
                return None;
            }
            let (target, stored) = if entry.ends_with(dir_suffix) {
                (&mut markers, entry.as_str())
            } else {
                (&mut keys, name)
            };
            bytes += std::mem::size_of::<Box<str>>() + stored.len();
            target.push(Box::<str>::from(stored));
        }
        keys.sort_unstable();
        Some(Self {
            keys: keys.into_boxed_slice(),
            markers: markers.into_boxed_slice(),
            stamp: None,
            generation: 0,
            installed: Instant::now(),
            last_validated_ms: AtomicU64::new(0),
            bytes,
            last_used: AtomicU64::new(0),
        })
    }

    pub(crate) fn keys(&self) -> &[Box<str>] {
        &self.keys
    }

    fn idle_for(&self) -> Duration {
        self.installed
            .elapsed()
            .saturating_sub(Duration::from_millis(self.last_validated_ms.load(Ordering::Relaxed)))
    }

    pub(crate) fn lower_bound(&self, key: &str) -> usize {
        self.keys.partition_point(|candidate| &**candidate < key)
    }

    pub(crate) fn contains(&self, key: &str) -> bool {
        self.keys.binary_search_by(|candidate| (**candidate).cmp(key)).is_ok()
    }
}

#[derive(Default)]
struct CacheState {
    entries: HashMap<PathBuf, Arc<DirListing>>,
    bytes: usize,
    clock: u64,
}

static CACHE: LazyLock<Mutex<CacheState>> = LazyLock::new(Default::default);

/// Outcome counters, for tests and diagnostics.
#[derive(Default)]
pub(crate) struct Stats {
    pub hits: AtomicU64,
    pub misses: AtomicU64,
    pub installs: AtomicU64,
    pub rejected: AtomicU64,
}

pub(crate) static STATS: LazyLock<Stats> = LazyLock::new(Default::default);

/// A cached listing still bound to its generation, before its stamp is checked.
pub(crate) struct Candidate {
    listing: Arc<DirListing>,
    slot: usize,
}

impl Candidate {
    /// Accepts the listing if `current` matches and the generation is still
    /// the installed one with nothing in flight.
    pub(crate) fn validate(self, current: &Stamp) -> Option<Arc<DirListing>> {
        let (generation, in_flight) = observe(self.slot);
        if self.listing.stamp.as_ref() != Some(current) || generation != self.listing.generation || in_flight != 0 {
            return None;
        }
        // Renew only after both freshness checks succeed. Concurrent readers
        // must not move the last validation time backwards.
        self.listing.last_validated_ms.fetch_max(
            u64::try_from(self.listing.installed.elapsed().as_millis()).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
        STATS.hits.fetch_add(1, Ordering::Relaxed);
        Some(self.listing)
    }
}

/// Cached listing of `dir` whose generation still matches; the caller must
/// then confirm the kernel stamp with [`Candidate::validate`].
pub(crate) fn lookup(dir: &Path, slot: usize) -> Option<Candidate> {
    let mut cache = CACHE.lock();
    let listing = cache.entries.get(dir)?.clone();
    let (generation, in_flight) = observe(slot);
    if generation != listing.generation || in_flight != 0 || listing.idle_for() >= config().ttl {
        if let Some(removed) = cache.entries.remove(dir) {
            cache.bytes -= removed.bytes;
        }
        return None;
    }
    cache.clock += 1;
    listing.last_used.store(cache.clock, Ordering::Relaxed);
    Some(Candidate { listing, slot })
}

/// Generation snapshot taken before a directory read.
#[derive(Clone, Copy)]
pub(crate) struct ReadTicket {
    slot: usize,
    generation: u64,
    clean: bool,
    started: SystemTime,
}

impl ReadTicket {
    pub(crate) fn start(slot: usize) -> Self {
        let (generation, in_flight) = observe(slot);
        Self {
            slot,
            generation,
            clean: in_flight == 0,
            started: SystemTime::now(),
        }
    }
}

/// Installs `listing` read under `ticket` if no RustFS mutation touched the
/// directory meanwhile and its kernel stamp shows it was quiet before the
/// read. Returns the listing for use by the current request either way.
pub(crate) fn install(dir: &Path, ticket: ReadTicket, stamp: Stamp, mut listing: DirListing) -> Arc<DirListing> {
    let (generation, in_flight) = observe(ticket.slot);
    let accept = ticket.clean && in_flight == 0 && generation == ticket.generation && stamp.quiet_before(ticket.started);
    listing.stamp = Some(stamp);
    listing.generation = ticket.generation;
    let listing = Arc::new(listing);
    let max_bytes = config().max_bytes;
    if !accept || listing.bytes > max_bytes {
        STATS.rejected.fetch_add(1, Ordering::Relaxed);
        return listing;
    }
    let mut cache = CACHE.lock();
    cache.clock += 1;
    listing.last_used.store(cache.clock, Ordering::Relaxed);
    if let Some(previous) = cache.entries.insert(dir.to_path_buf(), Arc::clone(&listing)) {
        cache.bytes -= previous.bytes;
    }
    cache.bytes += listing.bytes;
    while cache.bytes > max_bytes {
        let Some(victim) = cache
            .entries
            .iter()
            .min_by_key(|(_, entry)| entry.last_used.load(Ordering::Relaxed))
            .map(|(path, _)| path.clone())
        else {
            break;
        };
        if let Some(removed) = cache.entries.remove(&victim) {
            cache.bytes -= removed.bytes;
        }
    }
    STATS.installs.fetch_add(1, Ordering::Relaxed);
    listing
}

/// Whether `dir` currently has a listing that would pass its generation check.
#[cfg(all(test, target_os = "linux"))]
pub(crate) fn is_cached(dir: &Path) -> bool {
    directory_slot(dir).is_some_and(|slot| lookup(dir, slot).is_some())
}

pub(crate) fn record_miss() {
    STATS.misses.fetch_add(1, Ordering::Relaxed);
}

// ---------------------------------------------------------------------------
// Object metadata
// ---------------------------------------------------------------------------

const OBJECT_SHARDS: usize = 64;
/// Hash table and allocator overhead charged to every cached object.
const OBJECT_ENTRY_OVERHEAD: usize = 64;

/// What a listing reads from one object directory: the `xl.meta` header and
/// metadata, the data dirs they name and whether the directory holds anything
/// besides `xl.meta` and those data dirs.
pub(crate) struct ObjectRead {
    pub(crate) bytes: Box<[u8]>,
    pub(crate) data_dirs: Box<[uuid::Uuid]>,
    pub(crate) has_namespace_child_candidate: bool,
    pub(crate) counts_toward_limit: bool,
}

/// Kernel stamps of an object directory and of its `xl.meta`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ObjectStamps {
    pub(crate) dir: Stamp,
    pub(crate) meta: Stamp,
}

/// Frozen stamps of object directories, by path.
#[cfg(test)]
static FROZEN_OBJECTS: Mutex<Vec<(PathBuf, ObjectStamps)>> = Mutex::new(Vec::new());

#[cfg(test)]
pub(crate) fn frozen_object_stamps(dir: &Path) -> Option<ObjectStamps> {
    FROZEN_OBJECTS
        .lock()
        .iter()
        .find(|(frozen, _)| frozen == dir)
        .map(|(_, stamps)| *stamps)
}

/// Until dropped, listings see the object directory `dir`, while it exists,
/// with `stamps` back-dated an hour: it looks quiet, and no change to it
/// shows in its stamps, as after a wall-clock step back. Only the RustFS
/// generation can then invalidate its cached read.
#[cfg(all(test, target_os = "linux"))]
pub(crate) struct FrozenObject(PathBuf);

#[cfg(all(test, target_os = "linux"))]
pub(crate) fn freeze_object_stamps(dir: &Path, mut stamps: ObjectStamps) -> FrozenObject {
    for stamp in [&mut stamps.dir, &mut stamps.meta] {
        stamp.mtime = (stamp.mtime.0 - 3600, stamp.mtime.1);
        stamp.ctime = stamp.mtime;
    }
    FROZEN_OBJECTS.lock().push((dir.to_path_buf(), stamps));
    FrozenObject(dir.to_path_buf())
}

#[cfg(all(test, target_os = "linux"))]
impl Drop for FrozenObject {
    fn drop(&mut self) {
        FROZEN_OBJECTS.lock().retain(|(frozen, _)| *frozen != self.0);
    }
}

pub(crate) struct CachedObject {
    read: ObjectRead,
    stamps: ObjectStamps,
    generation: u64,
    installed: Instant,
    bytes: usize,
}

impl CachedObject {
    pub(crate) fn read(&self) -> &ObjectRead {
        &self.read
    }
}

#[derive(Default)]
struct ObjectShard {
    entries: HashMap<PathBuf, Arc<CachedObject>>,
    bytes: usize,
}

static OBJECTS: LazyLock<Box<[Mutex<ObjectShard>]>> = LazyLock::new(|| (0..OBJECT_SHARDS).map(|_| Mutex::default()).collect());

/// Object outcome counters, for tests and diagnostics.
pub(crate) static OBJECT_STATS: LazyLock<Stats> = LazyLock::new(Default::default);

fn object_shard(dir: &Path) -> &'static Mutex<ObjectShard> {
    let mut hasher = HASHER.build_hasher();
    hasher.write(dir.as_os_str().as_encoded_bytes());
    &OBJECTS[(hasher.finish() as usize) % OBJECT_SHARDS]
}

/// Whether the object listing cache holds an entry for `dir`, without
/// validating it. Lets a single-object read skip `statx` stamping for an
/// object that was never cached, while still serving one that was.
pub(crate) fn has_object(dir: &Path) -> bool {
    object_shard(dir).lock().entries.contains_key(dir)
}

/// Cached read of the object directory `dir` (generation slot `slot`), if
/// `current`, taken after the caller's [`ReadTicket`], still matches the
/// stamps it was read under and no RustFS mutation touched it since.
pub(crate) fn lookup_object(dir: &Path, slot: usize, current: &ObjectStamps) -> Option<Arc<CachedObject>> {
    let shard = object_shard(dir);
    let entry = shard.lock().entries.get(dir)?.clone();
    // Read after the stamps, in the order `begin` publishes: a mutation that
    // could have changed what the stamps saw shows here.
    let (generation, in_flight) = observe(slot);
    if generation != entry.generation || in_flight != 0 || entry.installed.elapsed() >= config().ttl {
        let mut shard = shard.lock();
        if shard.entries.get(dir).is_some_and(|cached| Arc::ptr_eq(cached, &entry))
            && let Some(removed) = shard.entries.remove(dir)
        {
            shard.bytes -= removed.bytes;
        }
        OBJECT_STATS.misses.fetch_add(1, Ordering::Relaxed);
        return None;
    }
    if entry.stamps != *current {
        OBJECT_STATS.misses.fetch_add(1, Ordering::Relaxed);
        return None;
    }
    OBJECT_STATS.hits.fetch_add(1, Ordering::Relaxed);
    Some(entry)
}

/// Installs what was read from the object directory `dir` under `ticket`, if
/// no RustFS mutation touched it meanwhile and both `stamps`, taken after the
/// ticket and before the read, show it was quiet before the read began.
pub(crate) fn install_object(dir: &Path, ticket: ReadTicket, stamps: ObjectStamps, read: impl FnOnce() -> ObjectRead) {
    let (generation, in_flight) = observe(ticket.slot);
    if !ticket.clean
        || in_flight != 0
        || generation != ticket.generation
        || !stamps.dir.quiet_before(ticket.started)
        || !stamps.meta.quiet_before(ticket.started)
    {
        OBJECT_STATS.rejected.fetch_add(1, Ordering::Relaxed);
        return;
    }
    let read = read();
    let bytes = std::mem::size_of::<CachedObject>()
        + OBJECT_ENTRY_OVERHEAD
        + dir.as_os_str().len()
        + read.bytes.len()
        + std::mem::size_of_val(&*read.data_dirs);
    let budget = config().object_max_bytes / OBJECT_SHARDS;
    if bytes > budget {
        OBJECT_STATS.rejected.fetch_add(1, Ordering::Relaxed);
        return;
    }
    let entry = Arc::new(CachedObject {
        read,
        stamps,
        generation: ticket.generation,
        installed: Instant::now(),
        bytes,
    });
    let mut shard = object_shard(dir).lock();
    if let Some(previous) = shard.entries.insert(dir.to_path_buf(), entry) {
        shard.bytes -= previous.bytes;
    }
    shard.bytes += bytes;
    if shard.bytes > budget {
        // Drop arbitrary entries down to three quarters of the budget. Unlike
        // LRU, this keeps part of a cyclic scan larger than the cache.
        let mut excess = shard.bytes - (budget - budget / 4);
        let mut freed = 0;
        shard.entries.retain(|key, cached| {
            if excess == 0 || key.as_path() == dir {
                return true;
            }
            excess = excess.saturating_sub(cached.bytes);
            freed += cached.bytes;
            false
        });
        shard.bytes -= freed;
    }
    OBJECT_STATS.installs.fetch_add(1, Ordering::Relaxed);
}

/// Whether `dir` has a cached object read that would pass its generation check.
#[cfg(test)]
pub(crate) fn is_object_cached(dir: &Path) -> bool {
    let Some(slot) = directory_slot(dir) else {
        return false;
    };
    let Some(entry) = object_shard(dir).lock().entries.get(dir).cloned() else {
        return false;
    };
    let (generation, in_flight) = observe(slot);
    generation == entry.generation && in_flight == 0
}

#[cfg(test)]
mod tests {
    use super::*;

    fn listing(names: &[&str]) -> DirListing {
        let raw: Vec<String> = names.iter().map(|name| format!("{name}/")).collect();
        DirListing::from_raw_entries(&raw, "__XLDIR__/", "xl.meta").expect("plain directories")
    }

    #[test]
    fn listing_sorts_by_name_without_the_slash() {
        // Raw order puts "a-b/" before "a/" ('-' < '/'); names sort "a" first.
        let listing = listing(&["a-b", "a", "b"]);
        let keys: Vec<&str> = listing.keys().iter().map(|key| &**key).collect();
        assert_eq!(keys, ["a", "a-b", "b"]);
    }

    #[test]
    fn listing_refuses_object_metadata_but_preserves_raw_markers() {
        let raw = vec!["a/".to_string(), "xl.meta".to_string()];
        assert!(DirListing::from_raw_entries(&raw, "__XLDIR__/", "xl.meta").is_none());
        let raw = vec!["a/".to_string(), "m__XLDIR__/".to_string()];
        let mixed = DirListing::from_raw_entries(&raw, "__XLDIR__/", "xl.meta").expect("mixed directory");
        assert_eq!(mixed.keys.as_ref(), [Box::<str>::from("a")]);
        assert_eq!(mixed.markers.as_ref(), [Box::<str>::from("m__XLDIR__/")]);
        assert_eq!(mixed.bytes - listing(&["a"]).bytes, std::mem::size_of::<Box<str>>() + "m__XLDIR__/".len());
        let raw = vec!["a/".to_string(), "notes.txt".to_string()];
        assert_eq!(DirListing::from_raw_entries(&raw, "__XLDIR__/", "xl.meta").map(|l| l.keys.len()), Some(1));
    }

    #[test]
    fn ticket_bumps_ancestors_below_the_root_only() {
        let root = tempfile::tempdir().expect("tempdir");
        let io_form = root.path().join(".");
        register_disk_root(&[root.path(), &io_form]);
        let bucket = root.path().join("bucket");
        let object = bucket.join("photos/2026/a.jpg");
        let sibling = bucket.join("videos");
        let slots = [
            directory_slot(root.path()).expect("root"),
            directory_slot(&bucket).expect("bucket"),
            directory_slot(&bucket.join("photos")).expect("photos"),
            directory_slot(&object).expect("object"),
            directory_slot(&sibling).expect("sibling"),
        ];
        let before: Vec<_> = slots.iter().map(|slot| observe(*slot)).collect();
        let ticket = DirMutationTicket::begin([object.as_path()]);
        for (i, slot) in slots[..4].iter().enumerate() {
            let (generation, in_flight) = observe(*slot);
            assert!(generation > before[i].0, "ancestor {i} must change generation");
            assert!(in_flight >= 1, "ancestor {i} must be in flight");
        }
        drop(ticket);
        // The I/O form of the same path names the same slot.
        assert_eq!(directory_slot(&io_form.join("bucket")), Some(slots[1]));
        // A sibling outside the mutated chain is untouched (unless its hash collides).
        if !slots[..4].contains(&slots[4]) {
            assert_eq!(observe(slots[4]), before[4]);
        }
    }

    #[test]
    fn install_rejects_mutation_during_read_and_recent_stamps() {
        let root = tempfile::tempdir().expect("tempdir");
        register_disk_root(&[root.path()]);
        let dir = root.path().join("bucket");
        std::fs::create_dir(&dir).expect("mkdir");
        let slot = directory_slot(&dir).expect("slot");

        // Changed in the racy window: must not install.
        let stamp = Stamp::of(&dir).expect("stamp");
        let ticket = ReadTicket::start(slot);
        install(&dir, ticket, stamp, listing(&["a"]));
        assert!(
            lookup(&dir, slot).is_none(),
            "a directory changed just before the read must not be cached"
        );

        std::thread::sleep(RACY_MARGIN_FINE + Duration::from_millis(50));
        // A RustFS mutation that begins while the directory is read.
        let ticket = ReadTicket::start(slot);
        let mutation = DirMutationTicket::begin([dir.join("b").as_path()]);
        install(&dir, ticket, Stamp::of(&dir).expect("stamp"), listing(&["a"]));
        drop(mutation);
        assert!(lookup(&dir, slot).is_none(), "a read concurrent with a mutation must not be cached");

        // Quiet directory, no mutation: installs, and a later mutation invalidates it.
        let ticket = ReadTicket::start(slot);
        install(&dir, ticket, Stamp::of(&dir).expect("stamp"), listing(&["a"]));
        let candidate = lookup(&dir, slot).expect("installed");
        assert!(candidate.validate(&Stamp::of(&dir).expect("stamp")).is_some());
        drop(DirMutationTicket::begin([dir.join("c").as_path()]));
        assert!(lookup(&dir, slot).is_none(), "a finished mutation must invalidate the listing");
    }

    #[test]
    fn sorted_listing_reuses_validated_pages_beyond_creation_ttl_and_expires_when_idle() {
        let root = tempfile::tempdir().expect("cache root");
        register_disk_root(&[root.path()]);
        let dir = root.path().join("bucket");
        std::fs::create_dir(&dir).expect("cache directory");
        let slot = directory_slot(&dir).expect("registered directory slot");
        let stamp = Stamp {
            mtime: (0, 0),
            ctime: (0, 0),
            ..Stamp::of(&dir).expect("directory stamp")
        };
        let mut fresh = listing(&["a", "b"]);
        // Model an old listing validated within the last TTL, without sleeping.
        fresh.installed = Instant::now() - config().ttl * 2;
        fresh.last_validated_ms.store(
            u64::try_from((config().ttl + config().ttl / 2).as_millis()).expect("test duration fits u64"),
            Ordering::Relaxed,
        );
        let cached = install(&dir, ReadTicket::start(slot), stamp, fresh);
        let candidate = lookup(&dir, slot).expect("recently validated pages must reuse an old listing");
        let validated = candidate.validate(&stamp).expect("unchanged stamp and generation");
        assert!(Arc::ptr_eq(&cached, &validated), "continuation must reuse the same sorted keys");
        assert!(validated.idle_for() < config().ttl);

        let last_validated = validated.last_validated_ms.load(Ordering::Relaxed);
        let changed = Stamp {
            ino: stamp.ino + 1,
            ..stamp
        };
        assert!(lookup(&dir, slot).expect("live cache candidate").validate(&changed).is_none());
        assert_eq!(
            validated.last_validated_ms.load(Ordering::Relaxed),
            last_validated,
            "failed validation must not renew the listing"
        );

        validated.last_validated_ms.store(0, Ordering::Relaxed);
        assert!(lookup(&dir, slot).is_none(), "an idle listing must expire");
    }

    #[test]
    fn object_install_needs_quiet_stamps_and_no_mutation() {
        let root = tempfile::tempdir().expect("tempdir");
        register_disk_root(&[root.path()]);
        let dir = root.path().join("bucket/object");
        std::fs::create_dir_all(&dir).expect("mkdir");
        std::fs::write(dir.join("xl.meta"), b"meta").expect("xl.meta");
        let slot = directory_slot(&dir).expect("slot");
        let stamps = || ObjectStamps {
            dir: Stamp::of(&dir).expect("dir stamp"),
            meta: Stamp::of(&dir.join("xl.meta")).expect("meta stamp"),
        };
        let read = || ObjectRead {
            bytes: Box::from(&b"meta"[..]),
            data_dirs: Box::default(),
            has_namespace_child_candidate: false,
            counts_toward_limit: true,
        };

        install_object(&dir, ReadTicket::start(slot), stamps(), read);
        assert!(!is_object_cached(&dir), "an object written just before the read must not be cached");

        std::thread::sleep(RACY_MARGIN_FINE + Duration::from_millis(50));
        let ticket = ReadTicket::start(slot);
        let mutation = DirMutationTicket::begin([dir.join("xl.meta").as_path()]);
        install_object(&dir, ticket, stamps(), read);
        drop(mutation);
        assert!(!is_object_cached(&dir), "a read concurrent with a mutation must not be cached");

        install_object(&dir, ReadTicket::start(slot), stamps(), read);
        assert!(lookup_object(&dir, slot, &stamps()).is_some(), "a quiet object must be served");
        let mut changed = stamps();
        changed.meta.size += 1;
        assert!(lookup_object(&dir, slot, &changed).is_none(), "any stamp change must miss");
        drop(DirMutationTicket::begin([dir.join("xl.meta").as_path()]));
        assert!(
            lookup_object(&dir, slot, &stamps()).is_none(),
            "a finished mutation must invalidate the object"
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn only_known_local_filesystems_are_trusted() {
        let root = tempfile::tempdir().expect("tempdir");
        register_disk_root(&[root.path()]);
        for (f_type, name, trusted) in [
            (0xEF53, "ext4", true),
            (0x5846_5342, "XFS", true),
            (0x9123_683E, "Btrfs", true),
            (0x2FC1_2FC1, "ZFS", true),
            (0x0102_1994, "tmpfs", true),
            (0x6969, "NFS", false),
            (0xFE53_4D42, "SMB2", false),
            (0x00C3_6400, "Ceph", false),
            (0x0BD0_0BD0, "Lustre", false),
            (0x4750_4653, "GPFS", false),
            (0x1983_0326, "BeeGFS", false),
            (0x6573_5546, "FUSE", false),
            (0x794C_7630, "overlayfs", false),
            (0x1234_5678, "an unknown filesystem", false),
        ] {
            let _reported = report_filesystem_type(root.path(), f_type);
            assert_eq!(Stamp::of_directory(root.path()).is_ok(), trusted, "{name}");
        }
    }
}
