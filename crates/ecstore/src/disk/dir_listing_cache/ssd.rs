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

//! Optional, disposable listing metadata index. One pre-sized, private file on
//! operator-provided fast storage. Only the envelope read by LIST is indexed.
//! No names, inline data, directory decisions or absence proofs are stored.
//! A lookup still requires a successful confined open of the real xl.meta.
//! All I/O runs on the walk's existing blocking worker, outside cache locks.

use super::{ObjectStamps, ReadTicket, Stamp, observe, split_root};
use rustfs_filemeta::FileMeta;
use rustix::fs::{AtFlags, CWD, Mode, OFlags, ResolveFlags, StatxFlags, openat2, statx};
use sha2::{Digest, Sha256};
use std::fs::File;
use std::os::unix::fs::{FileExt, MetadataExt};
use std::path::Path;
use std::sync::LazyLock;
use uuid::Uuid;

const LOG_COMPONENT_ECSTORE: &str = "ecstore";
const LOG_SUBSYSTEM_DISK_LOCAL: &str = "disk_local";
const EVENT_LIST_INDEX_OPEN: &str = "disk_local_listing_index_open";
const MAGIC: &[u8] = b"RustFS-list-metadata-v1\n";
mod record;
use record::{END, GENERATION, HEADER, KEY, PAGE, PAGE_BYTES, SESSION, WAY, decode, envelope};

static INDEX: LazyLock<Option<Index>> = LazyLock::new(|| {
    let path = std::env::var_os("RUSTFS_LIST_METADATA_INDEX_FILE")?;
    let index = Index::open(Path::new(&path));
    if index.is_none() {
        tracing::warn!(
            event = EVENT_LIST_INDEX_OPEN,
            component = LOG_COMPONENT_ECSTORE,
            subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
            result = "fallback",
            "Listing metadata index unavailable"
        );
    }
    index
});

pub(in crate::disk) fn enabled() -> bool {
    INDEX.is_some()
}

enum Probe {
    Hit(Vec<u8>),
    Vacant(u64),
}

struct Index {
    file: File,
    pages: u64,
    session: Uuid,
}

impl Index {
    fn open(path: &Path) -> Option<Self> {
        if !path.is_absolute() {
            return None;
        }
        let file = File::from(
            openat2(
                CWD,
                path,
                OFlags::RDWR | OFlags::CLOEXEC | OFlags::NONBLOCK | OFlags::NOCTTY,
                Mode::empty(),
                ResolveFlags::NO_SYMLINKS,
            )
            .ok()?,
        );
        let meta = file.metadata().ok()?;
        if !meta.is_file()
            || meta.uid() != rustix::process::geteuid().as_raw()
            || meta.mode() & 0o7777 != 0o600
            || meta.nlink() != 1
            || meta.len() < PAGE_BYTES * 2
            || !meta.len().is_multiple_of(PAGE_BYTES)
        {
            return None;
        }
        file.try_lock().ok()?;
        let mut magic = [0; MAGIC.len()];
        file.read_exact_at(&mut magic, 0).ok()?;
        // Hash probes have no spatial locality. Avoid fetching neighbouring pages.
        let _ = rustix::fs::fadvise(&file, 0, None, rustix::fs::Advice::Random);
        (magic == MAGIC).then(|| Self {
            file,
            pages: meta.len() / PAGE_BYTES - 1,
            session: Uuid::new_v4(),
        })
    }

    fn offset(&self, key: &[u8; KEY]) -> u64 {
        let mut word = [0; 8];
        word.copy_from_slice(&key[..8]);
        (1 + u64::from_le_bytes(word) % self.pages) * PAGE_BYTES
    }

    fn probe(&self, key: &[u8; KEY], generation: u64) -> Option<Probe> {
        let offset = self.offset(key);
        let mut page = [0; PAGE];
        if self.file.read_exact_at(&mut page, offset).is_err() {
            metrics::counter!("rustfs_listing_metadata_index_errors_total").increment(1);
            return None;
        }
        let mut victim = usize::from(key[8] & 1);
        for (i, way) in page.as_chunks::<WAY>().0.iter().enumerate() {
            if way[..KEY] == *key {
                if let Some(bytes) = decode(way, self.session, generation) {
                    return Some(Probe::Hit(bytes.to_vec()));
                }
                victim = i;
                break;
            }
            if way[..KEY] == [0; KEY] {
                victim = i;
            }
        }
        Some(Probe::Vacant(offset + u64::try_from(victim * WAY).ok()?))
    }

    fn store(&self, offset: u64, key: &[u8; KEY], generation: u64, bytes: &[u8]) {
        if bytes.len() > END - HEADER || !envelope(bytes) || FileMeta::load(bytes).is_err() {
            return;
        }
        let Ok(len) = u16::try_from(bytes.len()) else { return };
        let mut way = [0; WAY];
        way[..KEY].copy_from_slice(key);
        way[KEY..SESSION].copy_from_slice(self.session.as_bytes());
        way[SESSION..GENERATION].copy_from_slice(&generation.to_le_bytes());
        way[GENERATION..HEADER].copy_from_slice(&len.to_le_bytes());
        way[HEADER..HEADER + bytes.len()].copy_from_slice(bytes);
        let checksum = Sha256::digest(&way[..END]);
        way[END..].copy_from_slice(&checksum);
        // No fsync or publication dependency. The source remains authoritative.
        if self.file.write_all_at(&way, offset).is_err() {
            metrics::counter!("rustfs_listing_metadata_index_errors_total").increment(1);
        }
    }
}

fn add_stamp(hash: &mut Sha256, stamp: Stamp) {
    for word in [stamp.dev, stamp.ino, stamp.size] {
        hash.update(word.to_le_bytes());
    }
    for word in [stamp.mtime.0, stamp.mtime.1, stamp.ctime.0, stamp.ctime.1] {
        hash.update(word.to_le_bytes());
    }
}

fn identity(dir: &Path, file: &File, stamps: ObjectStamps) -> Option<[u8; KEY]> {
    // Bind the live file handle as well as the pre-open path observations.
    // The pinned root's /proc/self/fd number can change on restart.
    let (_, relative) = split_root(dir)?;
    let wanted =
        StatxFlags::BTIME | StatxFlags::TYPE | StatxFlags::INO | StatxFlags::SIZE | StatxFlags::MTIME | StatxFlags::CTIME;
    let st = statx(file, "", AtFlags::EMPTY_PATH, wanted).ok()?;
    if !StatxFlags::from_bits_retain(st.stx_mask).contains(wanted)
        || rustix::fs::FileType::from_raw_mode(u32::from(st.stx_mode)) != rustix::fs::FileType::RegularFile
        || Stamp::from_statx(&st) != stamps.meta
    {
        return None;
    }
    let mut hash = Sha256::new();
    hash.update(MAGIC);
    add_stamp(&mut hash, stamps.dir);
    add_stamp(&mut hash, stamps.meta);
    hash.update(st.stx_btime.tv_sec.to_le_bytes());
    hash.update(st.stx_btime.tv_nsec.to_le_bytes());
    hash.update(relative);
    Some(hash.finalize().into())
}

pub(in crate::disk) fn read<E>(
    dir: &Path,
    file: File,
    ticket: ReadTicket,
    stamps: ObjectStamps,
    source: impl FnOnce(&File) -> Result<Vec<u8>, E>,
) -> Result<Vec<u8>, E> {
    let Some((index, key, probe)) = lookup(dir, &file, ticket, stamps) else { return source(&file) };
    match probe {
        Probe::Hit(bytes) => {
            metrics::counter!("rustfs_listing_metadata_index_hits_total").increment(1);
            Ok(bytes)
        }
        Probe::Vacant(offset) => {
            metrics::counter!("rustfs_listing_metadata_index_misses_total").increment(1);
            let bytes = source(&file)?;
            if observe(ticket.slot) == (ticket.generation, 0) && identity(dir, &file, stamps) == Some(key) {
                index.store(offset, &key, ticket.generation, &bytes);
            }
            Ok(bytes)
        }
    }
}

fn lookup(dir: &Path, file: &File, ticket: ReadTicket, stamps: ObjectStamps) -> Option<(&'static Index, [u8; KEY], Probe)> {
    let index = INDEX.as_ref()?;
    if !ticket.clean || !stamps.dir.quiet_before(ticket.started) || !stamps.meta.quiet_before(ticket.started) {
        return None;
    }
    // A nested mount may differ from the batch parent's filesystem.
    if stamps.dir.dev != stamps.meta.dev || !super::stamps_trusted_on(file, dir) {
        return None;
    }
    let key = identity(dir, file, stamps)?;
    let probe = index.probe(&key, ticket.generation)?;
    (observe(ticket.slot) == (ticket.generation, 0)).then_some((index, key, probe))
}

/// Never read content for ineligible, resident or unprobeable records.
pub(in crate::disk) fn warm(
    dir: &Path,
    file: &File,
    ticket: ReadTicket,
    stamps: ObjectStamps,
    source: impl FnOnce() -> Option<Vec<u8>>,
) {
    let Some((index, key, Probe::Vacant(offset))) = lookup(dir, file, ticket, stamps) else { return };
    metrics::counter!("rustfs_listing_metadata_warmup_reads_total").increment(1);
    if let Some(bytes) = source()
        && observe(ticket.slot) == (ticket.generation, 0)
        && identity(dir, file, stamps) == Some(key)
    {
        index.store(offset, &key, ticket.generation, &bytes);
    }
}
