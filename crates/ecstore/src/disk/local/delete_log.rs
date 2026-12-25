// Copyright 2026 RustFS Team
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

//! Per-disk delete log: group-committed data and extent syncs replace the
//! per-object directory barriers of the recoverable delete fast path.
//!
//! The fast path keeps every namespace mutation of the legacy protocol (the
//! `<object>/<tx>/` journal, the data-dir marker, the `xl.meta` unlink, the
//! receipt link and the cleanup). The log replaces the transaction barriers;
//! any surviving versioned target is still synced before publication. The
//! log records are stored in `.rustfs.sys/delete-log/`:
//!
//! * `INTENT` carries the exact journal (`PREPARED`), the original `xl.meta`
//!   bytes (instance identity and rollback evidence), the optional `TARGET`
//!   and the data dir. It is durable before the first mutation of the key.
//! * `COMMIT` is the receipt (quorum decision). It is durable before the disk
//!   reports the receipt as published, so before any client sees success.
//! * `HANDOVER` records that the legacy namespace is durable. Cleanup
//!   completion is tracked in memory until checkpoint syncs the namespace.
//!
//! Group commit: the leader closes a batch under the append lock, syncs its
//! records, then syncs its new durable extent. Each segment keeps two extent
//! slots so an interrupted publication leaves the previous extent intact.
//! Waiters return only after their extent is durable. On a write or sync
//! failure the log fails permanently and no subsequent batch is
//! retried. Segments are zero-filled when created, so record writes overwrite
//! allocated blocks and `fdatasync` needs no journal commit, only a flush.
//!
//! Replay (before the disk serves) turns every live transaction back into a
//! state the legacy protocol could have left behind, with every barrier
//! honoured: `INTENT` alone becomes a prepared journal (the set decides),
//! `COMMIT` restores the committed target and retain a legacy receipt
//! whenever there is still physical cleanup to settle.
//! Everything replay writes is synced before the log is reset.
//!
//! While a transaction depends on the log, the object's metadata mutation
//! lock is tagged (`os::register_logged_delete`). Any other actor that takes
//! that lock first hands the transaction over: it syncs the transaction's
//! files and directories and logs `HANDOVER`, so legacy recovery, rollback,
//! PUT or another delete only ever see legacy-durable state.

use super::delete_recovery::{PREPARED, TARGET, digest, receipt_matches_logged_intent};
use super::*;
use hashbrown::{Equivalent, hash_map::EntryRef};
use sha2::{Digest, Sha256};
#[cfg(unix)]
use std::sync::atomic::AtomicBool;
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    fs::File,
    hash::RandomState,
    io::{self, Read},
    sync::{Weak, mpsc},
    time::{Duration, Instant},
};

const LOG_DIR: &str = "delete-log";
const SEGMENT_PREFIX: &str = "seg-";
const SEGMENT_TMP_SUFFIX: &str = ".tmp";
const REPLAY_STAGE_PREFIX: &str = "replay-";
const SEGMENT_MAGIC: &[u8; 8] = b"RFSDLOG\0";
pub(super) const FORMAT_VERSION: u32 = 3;
const EXTENT_SLOT_SIZE: usize = 4096;
const EXTENT_OFFSETS: [usize; 2] = [EXTENT_SLOT_SIZE, 2 * EXTENT_SLOT_SIZE];
const HEADER_LEN: u64 = (3 * EXTENT_SLOT_SIZE) as u64;
const EXTENT_LEN: usize = 24;
const ACTIVE_MAGIC: &[u8; 8] = b"RFSACTV\0";
const SEAL_MAGIC: &[u8; 8] = b"RFSSEAL\0";
const MAX_SEGMENT_MIB: usize = 64;
const RECORD_MAGIC: u32 = 0x314c_4452; // "RDL1"
const RECORD_HEADER_LEN: usize = 4 + 4 + 8 + 8;
const MARKER_FIXED_PAYLOAD_LEN: usize = 1 + 16 + 4;
/// Larger intents (big inline objects) keep the legacy barriers.
pub(super) const MAX_RECORD_PAYLOAD: usize = 1 << 20;
const GROUP_MAX_RECORDS: usize = 128;
const GROUP_MAX_BYTES: usize = 4 << 20;
const MAX_RETAINED_SEALED_SEGMENTS: usize = 8;
const MAX_LIVE_LOGGED_TRANSACTIONS: usize = 4096;
const CHECKPOINT_INTERVAL: Duration = Duration::from_millis(250);
const EVENT_DELETE_LOG: &str = "delete_log";
const LOG_SUBSYSTEM_DELETE_LOG: &str = "delete_log";
const ENV_ENABLE: &str = "RUSTFS_DELETE_LOG_ENABLE";
const ENV_GROUP_WAIT: &str = "RUSTFS_DELETE_LOG_GROUP_WAIT_MICROS";
const ENV_SEGMENT_MIB: &str = "RUSTFS_DELETE_LOG_SEGMENT_MIB";

const KIND_INTENT: u8 = 1;
const KIND_COMMIT: u8 = 2;
const KIND_HANDOVER: u8 = 4;

/// The log serves new deletes only when enabled and on Linux, where the
/// checkpoint uses `syncfs`. Replay always runs, so disabling it is safe.
pub(crate) fn enabled() -> bool {
    #[cfg(all(test, unix))]
    if FORCE_ENABLE.with(std::cell::Cell::get) {
        return true;
    }
    cfg!(target_os = "linux") && rustfs_utils::get_env_bool(ENV_ENABLE, false)
}

#[cfg(all(test, unix))]
thread_local! {
    static FORCE_ENABLE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Disks opened afterwards on this thread (current-thread test runtimes) log their deletes.
#[cfg(all(test, unix))]
pub(crate) fn force_enable_for_test(enable: bool) {
    FORCE_ENABLE.with(|force| force.set(enable));
}

fn segment_len() -> u64 {
    rustfs_utils::get_env_usize(ENV_SEGMENT_MIB, 64).clamp(1, MAX_SEGMENT_MIB) as u64 * (1 << 20)
}

fn group_wait() -> Option<Duration> {
    rustfs_utils::get_env_opt_usize(ENV_GROUP_WAIT).map(|us| Duration::from_micros(us.min(10_000) as u64))
}

/// What one delete appends before its first mutation.
pub(super) struct Intent<'a> {
    pub(super) transaction: Uuid,
    /// Bucket and object directories, relative to the disk's IO root.
    pub(super) bucket_dir: &'a Path,
    pub(super) object_dir: &'a Path,
    pub(super) data_dir: Option<Uuid>,
    pub(super) prepared: &'a [u8],
    pub(super) original: &'a [u8],
    pub(super) target: Option<&'a [u8]>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct OwnedIntent {
    transaction: Uuid,
    bucket_dir: PathBuf,
    object_dir: PathBuf,
    data_dir: Option<Uuid>,
    prepared: Vec<u8>,
    original: Vec<u8>,
    target: Option<Vec<u8>>,
}

/// A transaction id is per batch, so a record names its object directory too.
type TxKey = (Uuid, PathBuf);

#[derive(Debug, PartialEq, Eq)]
enum Record {
    Intent(OwnedIntent),
    Commit(TxKey),
    Handover(TxKey),
}

fn checksum(parts: &[&[u8]]) -> [u8; 8] {
    let mut hasher = Sha256::new();
    for part in parts {
        hasher.update(part);
    }
    let digest = hasher.finalize();
    let mut out = [0u8; 8];
    out.copy_from_slice(&digest[..8]);
    out
}

fn put_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
    out.extend_from_slice(bytes);
}

#[cfg(unix)]
fn path_bytes(path: &Path) -> &[u8] {
    use std::os::unix::ffi::OsStrExt;
    path.as_os_str().as_bytes()
}

#[cfg(not(unix))]
fn path_bytes(path: &Path) -> &[u8] {
    path.to_str().map(str::as_bytes).unwrap_or_default()
}

#[cfg(unix)]
fn bytes_path(bytes: &[u8]) -> PathBuf {
    use std::os::unix::ffi::OsStrExt;
    PathBuf::from(std::ffi::OsStr::from_bytes(bytes))
}

#[cfg(not(unix))]
fn bytes_path(bytes: &[u8]) -> PathBuf {
    PathBuf::from(String::from_utf8_lossy(bytes).into_owned())
}

struct RecordFrame(Vec<u8>);

impl RecordFrame {
    fn with_payload_capacity(len: usize) -> Self {
        let mut bytes = Vec::with_capacity(RECORD_HEADER_LEN + len);
        bytes.resize(RECORD_HEADER_LEN, 0);
        Self(bytes)
    }

    fn payload(&self) -> &[u8] {
        &self.0[RECORD_HEADER_LEN..]
    }
}

fn encode_intent(intent: &Intent<'_>, max_payload: usize) -> Option<RecordFrame> {
    let fields = [
        path_bytes(intent.bucket_dir),
        path_bytes(intent.object_dir),
        intent.prepared,
        intent.original,
    ];
    // Kind, transaction UUID, flags, and optional data directory UUID.
    let prefix = 18 + if intent.data_dir.is_some() { 16 } else { 0 };
    let payload_len = fields
        .iter()
        .copied()
        .chain(intent.target)
        .try_fold(prefix, |len: usize, field| len.checked_add(4)?.checked_add(field.len()))?;
    if payload_len > max_payload {
        return None;
    }
    let mut record = RecordFrame::with_payload_capacity(payload_len);
    let out = &mut record.0;
    out.push(KIND_INTENT);
    out.extend_from_slice(intent.transaction.as_bytes());
    out.push(u8::from(intent.data_dir.is_some()) | (u8::from(intent.target.is_some()) << 1));
    if let Some(data_dir) = intent.data_dir {
        out.extend_from_slice(data_dir.as_bytes());
    }
    for field in fields.into_iter().chain(intent.target) {
        put_bytes(out, field);
    }
    Some(record)
}

fn encode_marker(kind: u8, transaction: Uuid, object_dir: &Path) -> RecordFrame {
    let object_dir = path_bytes(object_dir);
    let mut record = RecordFrame::with_payload_capacity(MARKER_FIXED_PAYLOAD_LEN + object_dir.len());
    let out = &mut record.0;
    out.push(kind);
    out.extend_from_slice(transaction.as_bytes());
    put_bytes(out, object_dir);
    record
}

struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    fn take(&mut self, len: usize) -> Option<&'a [u8]> {
        if self.0.len() < len {
            return None;
        }
        let (head, tail) = self.0.split_at(len);
        self.0 = tail;
        Some(head)
    }
    fn u8(&mut self) -> Option<u8> {
        self.take(1).map(|b| b[0])
    }
    fn uuid(&mut self) -> Option<Uuid> {
        self.take(16).map(|b| Uuid::from_bytes(b.try_into().expect("16 bytes")))
    }
    fn bytes(&mut self) -> Option<&'a [u8]> {
        let len = u32::from_le_bytes(self.take(4)?.try_into().expect("4 bytes")) as usize;
        self.take(len)
    }
}

fn decode_record(payload: &[u8]) -> Option<Record> {
    let mut reader = Reader(payload);
    let kind = reader.u8()?;
    let transaction = reader.uuid().filter(|id| !id.is_nil())?;
    let record = match kind {
        KIND_INTENT => {
            let flags = reader.u8()?;
            if flags & !3 != 0 {
                return None;
            }
            let data_dir = if flags & 1 != 0 {
                Some(reader.uuid().filter(|id| !id.is_nil() && *id != transaction)?)
            } else {
                None
            };
            let bucket_dir = bytes_path(reader.bytes()?);
            let object_dir = bytes_path(reader.bytes()?);
            if !safe_intent_paths(&bucket_dir, &object_dir) {
                return None;
            }
            let prepared = reader.bytes()?.to_vec();
            let original = reader.bytes()?.to_vec();
            let target = if flags & 2 != 0 {
                Some(reader.bytes()?.to_vec())
            } else {
                None
            };
            Record::Intent(OwnedIntent {
                transaction,
                bucket_dir,
                object_dir,
                data_dir,
                prepared,
                original,
                target,
            })
        }
        KIND_COMMIT => Record::Commit((transaction, decode_marker_path(&mut reader)?)),
        KIND_HANDOVER => Record::Handover((transaction, decode_marker_path(&mut reader)?)),
        _ => return None,
    };
    reader.0.is_empty().then_some(record)
}

fn decode_marker_path(reader: &mut Reader<'_>) -> Option<PathBuf> {
    let path = bytes_path(reader.bytes()?);
    (safe_relative(&path) && path.components().take(2).count() == 2).then_some(path)
}

fn frame(seq: u64, mut record: RecordFrame) -> Vec<u8> {
    let len = (record.payload().len() as u32).to_le_bytes();
    let seq = seq.to_le_bytes();
    let digest = checksum(&[&len, &seq, record.payload()]);
    record.0[..4].copy_from_slice(&RECORD_MAGIC.to_le_bytes());
    record.0[4..8].copy_from_slice(&len);
    record.0[8..16].copy_from_slice(&seq);
    record.0[16..RECORD_HEADER_LEN].copy_from_slice(&digest);
    record.0
}

#[cfg(any(unix, feature = "fuzzing"))]
fn segment_header(seq: u64) -> [u8; 28] {
    let mut header = [0u8; 28];
    header[..8].copy_from_slice(SEGMENT_MAGIC);
    header[8..12].copy_from_slice(&FORMAT_VERSION.to_le_bytes());
    header[12..20].copy_from_slice(&seq.to_le_bytes());
    let sum = checksum(&[&header[..20]]);
    header[20..].copy_from_slice(&sum);
    header
}

#[cfg(any(unix, feature = "fuzzing"))]
fn segment_extent(seq: u64, end: u64, sealed: bool) -> [u8; EXTENT_LEN] {
    let mut seal = [0u8; EXTENT_LEN];
    let magic = if sealed { SEAL_MAGIC } else { ACTIVE_MAGIC };
    seal[..8].copy_from_slice(magic);
    seal[8..16].copy_from_slice(&end.to_le_bytes());
    let sum = checksum(&[&seq.to_le_bytes(), &seal[..16]]);
    seal[16..].copy_from_slice(&sum);
    seal
}

fn record_payload(bytes: &[u8], seq: u64) -> Option<&[u8]> {
    let (header, rest) = bytes.split_first_chunk::<RECORD_HEADER_LEN>()?;
    if header[..4] != RECORD_MAGIC.to_le_bytes() || header[8..16] != seq.to_le_bytes() {
        return None;
    }
    let len = u32::from_le_bytes(*header[4..8].first_chunk::<4>()?) as usize;
    if len > MAX_RECORD_PAYLOAD + 64 {
        return None;
    }
    let payload = rest.get(..len)?;
    (header[16..] == checksum(&[&header[4..8], &header[8..16], payload])).then_some(payload)
}

#[cfg(any(all(test, unix), feature = "fuzzing"))]
#[derive(Debug)]
struct DecodedSegment {
    records: Vec<Record>,
    sealed: bool,
    occupied: bool,
}

/// Only the most recent checksummed extent is replayable. The next slot can
/// contain a torn update after a crash, so it cannot invalidate the previous
/// extent. An intact extent always requires intact frames, including its tail.
fn read_segment_extent(bytes: &[u8], file_len: u64, seq: u64) -> io::Result<(usize, bool)> {
    if bytes.len() < 28 || &bytes[..8] != SEGMENT_MAGIC {
        return Err(io::Error::new(ErrorKind::InvalidData, "delete log segment without header"));
    }
    let version = u32::from_le_bytes(bytes[8..12].try_into().expect("4 bytes"));
    if version != FORMAT_VERSION {
        return Err(io::Error::new(
            ErrorKind::Unsupported,
            format!("delete log format {version} is not supported by this binary"),
        ));
    }
    if bytes[20..28] != checksum(&[&bytes[..20]]) || u64::from_le_bytes(bytes[12..20].try_into().expect("8 bytes")) != seq {
        return Err(io::Error::new(ErrorKind::InvalidData, "delete log segment header mismatch"));
    }
    if bytes.len() < HEADER_LEN as usize {
        return Err(io::Error::new(ErrorKind::InvalidData, "truncated delete log segment header"));
    }
    let (end, sealed) = EXTENT_OFFSETS
        .iter()
        .filter_map(|offset| {
            let extent = &bytes[*offset..*offset + EXTENT_LEN];
            let sealed = &extent[..8] == SEAL_MAGIC;
            let valid =
                (sealed || &extent[..8] == ACTIVE_MAGIC) && extent[16..] == checksum(&[&seq.to_le_bytes(), &extent[..16]]);
            valid.then(|| (u64::from_le_bytes(extent[8..16].try_into().expect("8 bytes")), sealed))
        })
        .max()
        .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "delete log has no valid durable extent"))?;
    let end = usize::try_from(end)
        .ok()
        .filter(|end| (HEADER_LEN..=file_len).contains(&(*end as u64)))
        .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "invalid durable delete log extent"))?;
    Ok((end, sealed))
}

fn visit_segment_records(mut tail: &[u8], seq: u64, mut visit: impl FnMut(Record) -> io::Result<()>) -> io::Result<()> {
    while !tail.is_empty() {
        let payload = record_payload(tail, seq)
            .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "damaged record inside durable delete log extent"))?;
        let record = decode_record(payload)
            .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "invalid checksummed delete log record"))?;
        visit(record)?;
        tail = &tail[RECORD_HEADER_LEN + payload.len()..];
    }
    Ok(())
}

#[cfg(any(all(test, unix), feature = "fuzzing"))]
fn read_segment(bytes: &[u8], seq: u64) -> io::Result<DecodedSegment> {
    let (end, sealed) = read_segment_extent(bytes, bytes.len() as u64, seq)?;
    let frames = &bytes[HEADER_LEN as usize..end];
    let mut records = Vec::new();
    visit_segment_records(frames, seq, |record| {
        records.push(record);
        Ok(())
    })?;
    Ok(DecodedSegment {
        records,
        sealed,
        occupied: sealed || !frames.is_empty(),
    })
}

#[cfg(feature = "fuzzing")]
pub(crate) fn fuzz_decode(data: &[u8]) {
    let _ = decode_record(data);
    if let Some(generation) = data.get(12..20).and_then(<[u8]>::first_chunk::<8>) {
        let _ = read_segment(data, u64::from_le_bytes(*generation));
    }

    let Some((&mode, raw_payload)) = data.split_first() else {
        return;
    };
    let seq = 7;
    let transaction = Uuid::from_bytes([mode | 1; 16]);
    let object = Path::new("bucket/key");
    let payload = &raw_payload[..raw_payload.len().min(4096)];
    let intent = Intent {
        transaction,
        bucket_dir: Path::new("bucket"),
        object_dir: object,
        data_dir: (mode & 1 != 0).then(|| Uuid::from_bytes([(mode ^ 0x80) | 1; 16])),
        prepared: payload,
        original: b"xl.meta",
        target: (mode & 2 != 0).then_some(b"target"),
    };

    let peer = Path::new("bucket/peer");
    let peer_committed = mode & 4 != 0;
    let mut segment = vec![0; HEADER_LEN as usize];
    segment[..28].copy_from_slice(&segment_header(seq));
    for intent in [
        &intent,
        &Intent {
            object_dir: peer,
            ..intent
        },
    ] {
        segment.extend(frame(seq, encode_intent(intent, MAX_RECORD_PAYLOAD).expect("bounded intent")));
    }
    segment.extend(frame(seq, encode_marker(KIND_COMMIT, transaction, object)));
    if peer_committed {
        segment.extend(frame(seq, encode_marker(KIND_COMMIT, transaction, peer)));
    }
    let old_end = segment.len();
    let handover = frame(seq, encode_marker(KIND_HANDOVER, transaction, object));
    segment.extend_from_slice(&handover);
    // A late terminal record for the handed-over key cannot revive it.
    segment.extend(frame(seq, encode_marker(KIND_COMMIT, transaction, object)));
    let end = segment.len();
    let [old_slot, new_slot] = EXTENT_OFFSETS;
    segment[old_slot..old_slot + EXTENT_LEN].copy_from_slice(&segment_extent(seq, old_end as u64, false));
    segment[new_slot..new_slot + EXTENT_LEN].copy_from_slice(&segment_extent(seq, end as u64, false));

    let replay_batch = |bytes: &[u8]| {
        let decoded = read_segment(bytes, seq).expect("well-formed durable prefix");
        assert!(!decoded.sealed && decoded.occupied);
        let mut replay = ReplayIndex::default();
        for record in decoded.records {
            replay.apply(record).expect("valid batch replay");
        }
        replay
            .into_live()
            .map(|(intent, committed)| (intent.object_dir, committed))
            .collect::<Vec<_>>()
    };
    assert_eq!(replay_batch(&segment), [(peer.to_owned(), peer_committed)]);

    let record_offset = HEADER_LEN as usize;
    let changed_byte = raw_payload
        .iter()
        .take(2)
        .fold(usize::from(mode), |offset, &byte| (offset << 8) | usize::from(byte));
    let changed_byte = record_offset + changed_byte % (end - record_offset);
    segment[changed_byte] ^= 1;
    assert!(read_segment(&segment, seq).is_err());
    segment[changed_byte] ^= 1;
    segment[new_slot + EXTENT_LEN - 1] ^= 1;
    segment.truncate(old_end + handover.len() / 2);
    assert_eq!(
        replay_batch(&segment),
        [(object.to_owned(), true), (peer.to_owned(), peer_committed)],
        "a torn HANDOVER must leave both keys at the older durable frontier"
    );

    let aliased = Intent {
        data_dir: Some(transaction),
        ..intent
    };
    assert!(decode_record(encode_intent(&aliased, MAX_RECORD_PAYLOAD).expect("bounded intent").payload()).is_none());

    let unsafe_path = Path::new(match mode % 4 {
        0 => "../outside",
        1 => "bucket/../outside",
        2 => "bucket",
        _ => "/absolute/path",
    });
    assert!(decode_record(encode_marker(KIND_COMMIT, transaction, unsafe_path).payload()).is_none());
    let intent = Intent {
        object_dir: unsafe_path,
        ..intent
    };
    assert!(decode_record(encode_intent(&intent, MAX_RECORD_PAYLOAD).expect("bounded intent").payload()).is_none());
}

fn segment_name(seq: u64) -> String {
    format!("{SEGMENT_PREFIX}{seq:016x}")
}

#[cfg(unix)]
fn open_dir_at(parent: &File, name: &str) -> io::Result<Option<File>> {
    use rustix::fs::{AtFlags, FileType, Mode, OFlags, openat, statat};
    use rustix::io::Errno;
    match openat(
        parent,
        name,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    ) {
        Ok(fd) => Ok(Some(File::from(fd))),
        Err(Errno::NOENT) => Ok(None),
        Err(Errno::NOTDIR) => match statat(parent, name, AtFlags::SYMLINK_NOFOLLOW) {
            Ok(st) if FileType::from_raw_mode(st.st_mode) == FileType::Symlink => Err(io::Error::from_raw_os_error(libc::ELOOP)),
            Err(Errno::NOENT) => Ok(None),
            _ => Err(io::Error::from(Errno::NOTDIR)),
        },
        Err(err) => Err(err.into()),
    }
}

#[cfg(unix)]
fn fsync_file_at(dir: &File, name: &str) -> io::Result<()> {
    use rustix::fs::{AtFlags, FileType, Mode, OFlags, openat, statat};
    use rustix::io::Errno;
    match statat(dir, name, AtFlags::SYMLINK_NOFOLLOW) {
        Ok(st) if FileType::from_raw_mode(st.st_mode) == FileType::RegularFile => {
            match openat(
                dir,
                name,
                OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
                Mode::empty(),
            ) {
                Ok(fd) => {
                    let file = File::from(fd);
                    if file.metadata()?.is_file() {
                        file.sync_all()?;
                    }
                    Ok(())
                }
                Err(Errno::NOENT) => Ok(()),
                Err(err) => Err(err.into()),
            }
        }
        Ok(_) | Err(Errno::NOENT) => Ok(()),
        Err(err) => Err(err.into()),
    }
}

#[cfg(unix)]
fn read_regular_at(dir: &File, name: &str) -> io::Result<Option<Vec<u8>>> {
    use rustix::fs::{AtFlags, FileType, Mode, OFlags, openat, statat};
    use rustix::io::Errno;
    use std::io::Read as _;
    match statat(dir, name, AtFlags::SYMLINK_NOFOLLOW) {
        Ok(st) if FileType::from_raw_mode(st.st_mode) == FileType::RegularFile => {
            match openat(
                dir,
                name,
                OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
                Mode::empty(),
            ) {
                Ok(fd) => {
                    let mut file = File::from(fd);
                    if !file.metadata()?.is_file() {
                        return Err(io::Error::new(ErrorKind::InvalidData, format!("{name} is not a regular file")));
                    }
                    let mut bytes = Vec::new();
                    file.read_to_end(&mut bytes)?;
                    Ok(Some(bytes))
                }
                Err(Errno::NOENT) => Ok(None),
                Err(err) => Err(err.into()),
            }
        }
        Ok(_) => Err(io::Error::new(ErrorKind::InvalidData, format!("{name} is not a regular file"))),
        Err(Errno::NOENT) => Ok(None),
        Err(err) => Err(err.into()),
    }
}

#[cfg(unix)]
fn install_replay_file_at(log_dir: &Path, dir: &File, name: &str, bytes: &[u8]) -> io::Result<()> {
    if let Some(existing) = read_regular_at(dir, name)?
        && existing == bytes
    {
        return fsync_file_at(dir, name);
    }
    let mut staged = tempfile::Builder::new().prefix(REPLAY_STAGE_PREFIX).tempfile_in(log_dir)?;
    std::io::Write::write_all(&mut staged, bytes)?;
    staged.as_file().sync_all()?;
    rustix::fs::renameat(rustix::fs::CWD, staged.path(), dir, name).map_err(io::Error::from)?;
    Ok(())
}

fn fsync_dir(path: &Path) -> io::Result<()> {
    match File::open(path) {
        Ok(dir) => dir.sync_all(),
        Err(err) if err.kind() == ErrorKind::NotFound => Ok(()),
        Err(err) => Err(err),
    }
}

fn fsync_file(path: &Path) -> io::Result<()> {
    match std::fs::symlink_metadata(path) {
        Ok(meta) if meta.is_file() => File::open(path)?.sync_all(),
        Ok(_) => Ok(()),
        Err(err) if err.kind() == ErrorKind::NotFound => Ok(()),
        Err(err) => Err(err),
    }
}

fn read_regular(path: &Path) -> io::Result<Option<Vec<u8>>> {
    match std::fs::symlink_metadata(path) {
        Ok(meta) if meta.is_file() => std::fs::read(path).map(Some),
        Ok(_) => Err(io::Error::new(
            ErrorKind::InvalidData,
            format!("{} is not a regular file", path.display()),
        )),
        Err(err) if err.kind() == ErrorKind::NotFound => Ok(None),
        Err(err) => Err(err),
    }
}

fn write_synced(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let mut file = File::create(path)?;
    std::io::Write::write_all(&mut file, bytes)?;
    file.sync_all()
}

/// Relative path of plain components only.
fn safe_relative(path: &Path) -> bool {
    !path.as_os_str().is_empty() && path.components().all(|c| matches!(c, std::path::Component::Normal(_)))
}

fn safe_intent_paths(bucket_dir: &Path, object_dir: &Path) -> bool {
    safe_relative(bucket_dir)
        && bucket_dir.components().count() == 1
        && safe_relative(object_dir)
        && object_dir != bucket_dir
        && object_dir.starts_with(bucket_dir)
}

struct Segment {
    seq: u64,
    #[cfg(unix)]
    file: File,
    #[cfg(unix)]
    next_extent_slot: AtomicBool,
}

struct Chunk {
    segment: Arc<Segment>,
    #[cfg(unix)]
    offset: u64,
    bytes: Vec<u8>,
    sealed: bool,
}

#[derive(Clone)]
struct Failure {
    kind: ErrorKind,
    message: String,
}

impl Failure {
    fn error(&self) -> io::Error {
        io::Error::new(self.kind, format!("delete log failed: {}", self.message))
    }
}

struct AppendState {
    active: Arc<Segment>,
    active_end: u64,
    spare: Option<Arc<Segment>>,
    /// Segments no longer appended to, with the LSN at which they were sealed.
    sealed: Vec<(u64, u64)>,
    pending: Vec<Chunk>,
    pending_records: usize,
    pending_bytes: usize,
    next_lsn: u64,
    durable_lsn: u64,
    leader: bool,
    collect_until: Option<usize>,
    failed: Option<Failure>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum TxStatus {
    Prepared,
    Committed,
    Finished,
}

struct TxState {
    bucket_dir: PathBuf,
    data_dir: Option<Uuid>,
    segment: u64,
    /// End of the INTENT or COMMIT that backs the current namespace state.
    record_lsn: u64,
    status: TxStatus,
    reserved_bytes: u64,
    handover_lsn: Option<u64>,
    lock: os::MetadataMutationLockHandle,
}

/// The registry and metadata handover tag share the stored path. Lookups
/// borrow it using the same hash and equality as the owned key.
#[derive(Clone, Hash, PartialEq, Eq)]
struct LiveTxKey<P>(Uuid, P);

impl LiveTxKey<Arc<Path>> {
    fn borrowed(&self) -> LiveTxKey<&Path> {
        LiveTxKey(self.0, self.1.as_ref())
    }
}

impl Equivalent<LiveTxKey<Arc<Path>>> for LiveTxKey<&Path> {
    fn equivalent(&self, other: &LiveTxKey<Arc<Path>>) -> bool {
        *self == other.borrowed()
    }
}

#[derive(Default)]
struct Registry {
    /// Keyed by transaction and object directory relative to the pinned root.
    txs: hashbrown::HashMap<LiveTxKey<Arc<Path>>, TxState, RandomState>,
    /// Segment -> transactions whose INTENT it holds and that still depend on the log.
    open_segments: BTreeMap<u64, usize>,
    /// Bytes set aside in the active segment for admitted transactions.
    reserved_bytes: u64,
}

impl Registry {
    fn release_segment(&mut self, segment: u64) {
        if let Some(count) = self.open_segments.get_mut(&segment) {
            *count -= 1;
            if *count == 0 {
                self.open_segments.remove(&segment);
            }
        }
    }

    fn close(&mut self, key: &LiveTxKey<&Path>) -> Option<TxState> {
        let state = self.txs.remove(key)?;
        self.reserved_bytes -= state.reserved_bytes;
        if state.status != TxStatus::Finished {
            self.release_segment(state.segment);
        }
        Some(state)
    }
}

pub(super) struct DeleteLog {
    io_root: PathBuf,
    queue_root: Arc<PathBuf>,
    dir_path: PathBuf,
    // Serialize filesystem-wide barriers on this open description. On Linux
    // a syncfs call consumes pending writeback errors for the description.
    root: Mutex<File>,
    _directory: File,
    segment_len: u64,
    group_wait: Option<Duration>,
    append: Mutex<AppendState>,
    durable: Condvar,
    batch: Condvar,
    spare_needed: mpsc::SyncSender<()>,
    #[cfg(test)]
    spare_ready: Condvar,
    registry: Mutex<Registry>,
    #[cfg(test)]
    syncs: std::sync::atomic::AtomicUsize,
    #[cfg(test)]
    fail_sync_at: std::sync::atomic::AtomicUsize,
}

use parking_lot::{Condvar, Mutex};

/// One log per filesystem root (device, inode) and process.
type LogOwners = Mutex<HashMap<(u64, u64), Weak<DeleteLog>>>;
static OWNERS: std::sync::LazyLock<LogOwners> = std::sync::LazyLock::new(Mutex::default);

#[cfg(unix)]
fn root_identity(root: &File) -> io::Result<(u64, u64)> {
    use std::os::unix::fs::MetadataExt;
    let meta = root.metadata()?;
    Ok((meta.dev(), meta.ino()))
}

#[cfg(not(unix))]
fn root_identity(_root: &File) -> io::Result<(u64, u64)> {
    Err(io::Error::new(ErrorKind::Unsupported, "delete log needs unix"))
}

#[cfg(target_os = "linux")]
fn require_syncfs_writeback_errors() -> io::Result<()> {
    let release = std::fs::read_to_string("/proc/sys/kernel/osrelease")?;
    let mut components = release.split(['.', '-']);
    let major = components.next().and_then(|part| part.parse::<u32>().ok());
    let minor = components.next().and_then(|part| part.parse::<u32>().ok());
    if major.zip(minor).is_some_and(|version| version >= (5, 8)) {
        return Ok(());
    }
    Err(io::Error::new(
        ErrorKind::Unsupported,
        "delete log requires Linux 5.8 or newer to detect syncfs writeback errors",
    ))
}

fn syncfs(root: &File) -> io::Result<()> {
    #[cfg(target_os = "linux")]
    {
        // Linux >= 5.8 reports writeback errors here.
        rustix::fs::syncfs(root).map_err(io::Error::from)
    }
    #[cfg(all(unix, not(target_os = "linux")))]
    {
        // The log is only enabled on Linux; tests elsewhere rely on sync(2).
        let _ = root;
        rustix::fs::sync();
        Ok(())
    }
    #[cfg(not(unix))]
    {
        let _ = root;
        Err(io::Error::new(ErrorKind::Unsupported, "delete log needs unix"))
    }
}

#[cfg(target_os = "linux")]
fn owned_io_path(directory: &File, _fallback: &Path) -> PathBuf {
    use std::os::fd::AsRawFd;
    PathBuf::from(format!("/proc/self/fd/{}/.", directory.as_raw_fd()))
}

#[cfg(not(target_os = "linux"))]
fn owned_io_path(_directory: &File, fallback: &Path) -> PathBuf {
    fallback.to_path_buf()
}

#[cfg(unix)]
fn lock_log_directory(root: &File, enable: bool) -> io::Result<Option<File>> {
    use rustix::fs::{FlockOperation, Mode, OFlags, flock, mkdirat, openat};
    use rustix::io::Errno;

    let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    let mode = Mode::from_raw_mode(0o777);
    if enable {
        match mkdirat(root, RUSTFS_META_BUCKET, mode) {
            Ok(()) => root.sync_all()?,
            Err(Errno::EXIST) => {}
            Err(err) => return Err(err.into()),
        }
    }
    let meta = match openat(root, RUSTFS_META_BUCKET, flags, Mode::empty()) {
        Ok(fd) => File::from(fd),
        Err(Errno::NOENT) if !enable => return Ok(None),
        Err(err) => return Err(err.into()),
    };
    if enable {
        match mkdirat(&meta, LOG_DIR, mode) {
            Ok(()) | Err(Errno::EXIST) => {}
            Err(err) => return Err(err.into()),
        }
    }
    let directory = match openat(&meta, LOG_DIR, flags, Mode::empty()) {
        Ok(fd) => File::from(fd),
        Err(Errno::NOENT) if !enable => return Ok(None),
        Err(err) => return Err(err.into()),
    };
    flock(&directory, FlockOperation::NonBlockingLockExclusive)?;
    if enable {
        meta.sync_all()?;
    }
    Ok(Some(directory))
}

#[cfg(not(unix))]
fn lock_log_directory(_root: &File, _enable: bool) -> io::Result<Option<File>> {
    Ok(None)
}

impl Drop for DeleteLog {
    fn drop(&mut self) {
        for (LiveTxKey(transaction, _), tx) in self.registry.get_mut().txs.drain() {
            os::unregister_logged_delete(&tx.lock, transaction);
        }
    }
}

impl DeleteLog {
    /// Replays any log left by an earlier process on this disk and, if
    /// `enable`, returns the disk's log (one per filesystem root and process).
    pub(super) fn open(io_root: &Path, enable: bool) -> io::Result<Option<Arc<Self>>> {
        Self::open_with(io_root, enable, segment_len(), group_wait(), Some(CHECKPOINT_INTERVAL))
    }

    pub(super) fn open_with(
        io_root: &Path,
        enable: bool,
        segment_len: u64,
        group_wait: impl Into<Option<Duration>>,
        checkpoint_interval: Option<Duration>,
    ) -> io::Result<Option<Arc<Self>>> {
        if !cfg!(unix) {
            return Ok(None);
        }
        #[cfg(target_os = "linux")]
        if enable {
            require_syncfs_writeback_errors()?;
        }
        let root = File::open(io_root)?;
        let identity = root_identity(&root)?;
        if let Some(log) = OWNERS.lock().get(&identity).and_then(Weak::upgrade) {
            // A second wrapper must share the active log. Refuse an
            // inconsistent configuration rather than bypassing its handover.
            return if enable {
                Ok(Some(log))
            } else {
                Err(io::Error::new(ErrorKind::WouldBlock, "delete log is already active on the disk"))
            };
        }
        let Some(directory) = lock_log_directory(&root, enable)? else {
            return Ok(None);
        };
        // Both proc aliases belong to handles retained by the log, so
        // replacing or dropping a LocalDisk cannot rebind them.
        let io_root = owned_io_path(&root, io_root);
        let dir_path = owned_io_path(&directory, &io_root.join(RUSTFS_META_BUCKET).join(LOG_DIR));
        let last_seq = replay(&io_root, &dir_path)?;
        if !enable {
            return Ok(None);
        }
        // The disk queue is registered by its canonical path, not by this
        // log's private proc alias. All publication still uses pinned handles.
        let queue_root = Arc::new(io_root.canonicalize()?);
        // Two zero-filled segments up front: rotation never waits for one.
        let spare_seq = last_seq
            .checked_add(2)
            .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "delete log segment sequence exhausted"))?;
        let active = create_segment(&dir_path, spare_seq - 1, segment_len)?;
        let spare = create_segment(&dir_path, spare_seq, segment_len)?;
        let (spare_needed, spare_request) = mpsc::sync_channel(1);
        let log = Arc::new(Self {
            io_root,
            queue_root,
            dir_path,
            root: Mutex::new(root),
            _directory: directory,
            segment_len,
            group_wait: group_wait.into(),
            append: Mutex::new(AppendState {
                active,
                active_end: HEADER_LEN,
                spare: Some(spare),
                sealed: Vec::new(),
                pending: Vec::new(),
                pending_records: 0,
                pending_bytes: 0,
                next_lsn: 0,
                durable_lsn: 0,
                leader: false,
                collect_until: None,
                failed: None,
            }),
            durable: Condvar::new(),
            batch: Condvar::new(),
            spare_needed,
            #[cfg(test)]
            spare_ready: Condvar::new(),
            registry: Mutex::new(Registry::default()),
            #[cfg(test)]
            syncs: std::sync::atomic::AtomicUsize::new(0),
            #[cfg(test)]
            fail_sync_at: std::sync::atomic::AtomicUsize::new(0),
        });
        if let Some(interval) = checkpoint_interval {
            let weak = Arc::downgrade(&log);
            std::thread::Builder::new()
                .name("rustfs-delete-log".to_owned())
                .spawn(move || {
                    let mut checkpoint_at = Instant::now() + interval;
                    loop {
                        let remaining = checkpoint_at.saturating_duration_since(Instant::now());
                        if spare_request.recv_timeout(remaining) == Err(mpsc::RecvTimeoutError::Disconnected) {
                            return;
                        }
                        let Some(log) = weak.upgrade() else {
                            return;
                        };
                        if Instant::now() >= checkpoint_at {
                            log.checkpoint();
                            checkpoint_at = Instant::now() + interval;
                        } else {
                            log.prepare_spare();
                        }
                    }
                })?;
        }
        {
            let mut owners = OWNERS.lock();
            owners.retain(|_, log| log.strong_count() != 0);
            owners.insert(identity, Arc::downgrade(&log));
        }
        Ok(Some(log))
    }

    /// Appends the INTENT and tags the object's metadata lock. `None` means
    /// the delete must keep the legacy barriers (record too large or no
    /// segment could be prepared); nothing was appended then.
    pub(super) fn log_intent(
        self: &Arc<Self>,
        intent: &Intent<'_>,
        lock: &os::MetadataMutationLockHandle,
    ) -> io::Result<Option<u64>> {
        if intent.transaction.is_nil()
            || intent.data_dir.is_some_and(|dir| dir.is_nil() || dir == intent.transaction)
            || !safe_intent_paths(intent.bucket_dir, intent.object_dir)
        {
            return Ok(None);
        }
        let marker_len = (RECORD_HEADER_LEN + MARKER_FIXED_PAYLOAD_LEN + path_bytes(intent.object_dir).len()) as u64;
        let reservation = 2 * marker_len;
        let Some(max_payload) = self
            .segment_len
            .checked_sub(HEADER_LEN + reservation + RECORD_HEADER_LEN as u64)
        else {
            return Ok(None);
        };
        let Some(record) = encode_intent(intent, MAX_RECORD_PAYLOAD.min(max_payload as usize)) else {
            return Ok(None);
        };
        let mut registry = self.registry.lock();
        let live = registry.open_segments.values().sum::<usize>();
        let required = record.0.len() as u64 + registry.reserved_bytes + reservation;
        let lookup = LiveTxKey(intent.transaction, intent.object_dir);
        let EntryRef::Vacant(entry) = registry.txs.entry_ref(&lookup) else {
            return Err(io::Error::new(ErrorKind::AlreadyExists, "delete log transaction already exists"));
        };
        let mut append = self.append.lock();
        if let Some(failure) = &append.failed {
            return Err(failure.error());
        }
        // Rotate only at admission and carry every outstanding reservation
        // into the new segment. Completion must need no filesystem allocation.
        if live >= MAX_LIVE_LOGGED_TRANSACTIONS
            || append.sealed.len() >= MAX_RETAINED_SEALED_SEGMENTS
            || append.pending_bytes >= GROUP_MAX_BYTES
            || HEADER_LEN + required > self.segment_len
        {
            return Ok(None);
        }
        let rotated = append.active_end + required > self.segment_len;
        if rotated {
            let Some(next) = append.spare.take() else {
                return Ok(None);
            };
            Self::rotate(&mut append, next);
        }
        let lsn = self.append_record(&mut append, record)?;
        let segment = append.active.seq;
        drop(append);
        let key = LiveTxKey(intent.transaction, Arc::from(intent.object_dir));
        entry.insert_with_key(
            key.clone(),
            TxState {
                bucket_dir: intent.bucket_dir.to_path_buf(),
                data_dir: intent.data_dir,
                segment,
                record_lsn: lsn,
                status: TxStatus::Prepared,
                reserved_bytes: reservation,
                handover_lsn: None,
                lock: lock.clone(),
            },
        );
        registry.reserved_bytes += reservation;
        *registry.open_segments.entry(segment).or_default() += 1;
        drop(registry);
        if rotated {
            // A queued wake already covers an empty spare. Admission and
            // completion keep using their existing capacity rules.
            let _ = self.spare_needed.try_send(());
        }
        os::register_logged_delete(
            lock,
            Arc::new(PendingHandover {
                log: Arc::downgrade(self),
                key,
                queue_root: Arc::clone(&self.queue_root),
            }),
        );
        Ok(Some(lsn))
    }

    /// Whether the transaction still depends on the log (and if so, committed).
    pub(super) fn state(&self, transaction: Uuid, object_dir: &Path) -> Option<bool> {
        self.registry
            .lock()
            .txs
            .get(&LiveTxKey(transaction, object_dir))
            .filter(|tx| tx.handover_lsn.is_none())
            .and_then(|tx| match tx.status {
                TxStatus::Prepared => Some(false),
                TxStatus::Committed => Some(true),
                TxStatus::Finished => None,
            })
    }

    fn validate_observation(&self, transaction: Uuid, object_dir: &Path, observed_commit: bool) -> io::Result<()> {
        let registry = self.registry.lock();
        let Some(tx) = registry.txs.get(&LiveTxKey(transaction, object_dir)) else {
            // Handover or checkpoint has already persisted the legacy state.
            return Ok(());
        };
        let append = self.append.lock();
        if let Some(failure) = &append.failed {
            return Err(failure.error());
        }
        // The receipt file can be visible before the COMMIT is durable.
        if tx.record_lsn > append.durable_lsn || (observed_commit && tx.status == TxStatus::Prepared) {
            return Err(io::Error::new(ErrorKind::WouldBlock, "delete log does not yet cover the observed state"));
        }
        Ok(())
    }

    /// Appends the receipt. `None`: the transaction no longer depends on the log.
    pub(super) fn log_commit(&self, transaction: Uuid, object_dir: &Path) -> io::Result<Option<u64>> {
        let mut registry = self.registry.lock();
        let Some((key, tx)) = registry.txs.get_key_value_mut(&LiveTxKey(transaction, object_dir)) else {
            return Ok(None);
        };
        if tx.status != TxStatus::Prepared || tx.handover_lsn.is_some() {
            return Ok(None);
        }
        let mut append = self.append.lock();
        if let Some(failure) = &append.failed {
            return Err(failure.error());
        }
        let record = encode_marker(KIND_COMMIT, transaction, &key.1);
        let marker_len = record.0.len() as u64;
        let lsn = self.append_record(&mut append, record)?;
        tx.record_lsn = lsn;
        tx.status = TxStatus::Committed;
        tx.reserved_bytes -= marker_len;
        registry.reserved_bytes -= marker_len;
        Ok(Some(lsn))
    }

    /// The cleanup finished in the page cache. The next checkpoint makes it
    /// durable (`syncfs`) before the INTENT's segment may go.
    pub(super) fn finish(&self, transaction: Uuid, object_dir: &Path) {
        let mut registry = self.registry.lock();
        let Some(tx) = registry.txs.get_mut(&LiveTxKey(transaction, object_dir)) else {
            return;
        };
        if tx.status == TxStatus::Finished {
            return;
        }
        tx.status = TxStatus::Finished;
        let segment = tx.segment;
        registry.release_segment(segment);
        // Keep the mutation tag until handover or retirement makes the
        // namespace durable. Replay can repeat committed cleanup if needed.
    }

    /// Makes the transaction's current state durable the legacy way and logs
    /// HANDOVER. Afterwards replay ignores it.
    pub(super) fn handover(&self, transaction: Uuid, object_dir: &Path) -> io::Result<()> {
        let key = LiveTxKey(transaction, object_dir);
        let namespace = {
            let registry = self.registry.lock();
            let Some(tx) = registry.txs.get(&key) else {
                return Ok(());
            };
            tx.handover_lsn.is_none().then(|| (tx.bucket_dir.clone(), tx.data_dir))
        };
        if let Some((bucket_dir, data_dir)) = namespace
            && let Err(err) =
                sync_transaction_state(&self.io_root.join(object_dir), &self.io_root.join(bucket_dir), transaction, data_dir)
        {
            self.fail(&err);
            return Err(err);
        }
        self.publish_handover(&key)
    }

    /// Retires a durable INTENT after the caller proves that no transaction
    /// directory or object metadata change was published.
    pub(super) fn cancel_unpublished(&self, transaction: Uuid, object_dir: &Path) -> io::Result<()> {
        self.publish_handover(&LiveTxKey(transaction, object_dir))
    }

    fn publish_handover(&self, key: &LiveTxKey<&Path>) -> io::Result<()> {
        let lsn = {
            let mut registry = self.registry.lock();
            let mut append = self.append.lock();
            self.append_handover(&mut registry, &mut append, key)?
        };
        if let Some(lsn) = lsn {
            self.wait(lsn)?;
            if let Some(tx) = self.registry.lock().close(key) {
                os::unregister_logged_delete(&tx.lock, key.0);
            }
        }
        Ok(())
    }

    // Take the registry before the append lock. The volume and key handovers
    // can overlap, so both must wait for the same terminal record.
    fn append_handover(
        &self,
        registry: &mut Registry,
        append: &mut AppendState,
        key: &LiveTxKey<&Path>,
    ) -> io::Result<Option<u64>> {
        let Some((key, tx)) = registry.txs.get_key_value_mut(key) else {
            return Ok(None);
        };
        if let Some(lsn) = tx.handover_lsn {
            return Ok(Some(lsn));
        }
        if let Some(failure) = &append.failed {
            return Err(failure.error());
        }
        let lsn = self.append_record(append, encode_marker(KIND_HANDOVER, key.0, &key.1))?;
        tx.handover_lsn = Some(lsn);
        registry.reserved_bytes -= std::mem::take(&mut tx.reserved_bytes);
        Ok(Some(lsn))
    }

    /// Runs under the volume write guard, which excludes admission of new
    /// logged deletes for the bucket until the directory has been removed.
    pub(super) fn handover_bucket(&self, bucket_dir: &Path) -> io::Result<()> {
        let keys = self
            .registry
            .lock()
            .txs
            .iter()
            .filter(|(_, tx)| tx.bucket_dir == bucket_dir)
            .map(|(key, _)| key.clone())
            .collect::<Vec<_>>();
        if keys.is_empty() {
            return Ok(());
        }
        {
            let root = self.root.lock();
            self.sync_namespace(&root).inspect_err(|error| self.fail(error))?;
        }
        let mut last_lsn: Option<u64> = None;
        {
            let mut registry = self.registry.lock();
            let mut append = self.append.lock();
            for key in &keys {
                last_lsn = last_lsn.max(self.append_handover(&mut registry, &mut append, &key.borrowed())?);
            }
        }
        if let Some(lsn) = last_lsn {
            self.wait(lsn)?;
            let mut registry = self.registry.lock();
            for key in keys {
                if let Some(tx) = registry.close(&key.borrowed()) {
                    os::unregister_logged_delete(&tx.lock, key.0);
                }
            }
        }
        Ok(())
    }

    fn release_finished_transactions(&self, retired: &[u64]) {
        let mut registry = self.registry.lock();
        let mut released = 0;
        registry.txs.retain(|LiveTxKey(transaction, _), tx| {
            if tx.status == TxStatus::Finished && retired.contains(&tx.segment) {
                os::unregister_logged_delete(&tx.lock, *transaction);
                released += tx.reserved_bytes;
                false
            } else {
                true
            }
        });
        registry.reserved_bytes -= released;
    }

    pub(super) fn fail(&self, err: &io::Error) {
        let mut append = self.append.lock();
        if append.failed.is_none() {
            error!(event = EVENT_DELETE_LOG, component = LOG_COMPONENT_ECSTORE, subsystem = LOG_SUBSYSTEM_DELETE_LOG, root = ?self.io_root, error = ?err, "delete log failed; no further delete is acknowledged through it");
            append.failed = Some(Failure {
                kind: err.kind(),
                message: err.to_string(),
            });
        }
        self.batch.notify_one();
        self.durable.notify_all();
    }

    fn rotate(append: &mut AppendState, next: Arc<Segment>) {
        let old = std::mem::replace(&mut append.active, next);
        let sealed_seq = old.seq;
        match append.pending.last_mut() {
            Some(chunk) if Arc::ptr_eq(&chunk.segment, &old) => chunk.sealed = true,
            _ => append.pending.push(Chunk {
                segment: old,
                #[cfg(unix)]
                offset: append.active_end,
                bytes: Vec::new(),
                sealed: true,
            }),
        }
        append.sealed.push((sealed_seq, append.next_lsn));
        append.active_end = HEADER_LEN;
    }

    fn append_record(&self, append: &mut AppendState, record: RecordFrame) -> io::Result<u64> {
        let len = record.0.len() as u64;
        if append.active_end + len > self.segment_len {
            return Err(io::Error::other("delete log record exceeds reserved segment space"));
        }
        let bytes = frame(append.active.seq, record);
        #[cfg(unix)]
        let offset = append.active_end;
        append.active_end += len;
        match append.pending.last_mut() {
            Some(last) if Arc::ptr_eq(&last.segment, &append.active) => last.bytes.extend_from_slice(&bytes),
            _ => append.pending.push(Chunk {
                segment: Arc::clone(&append.active),
                #[cfg(unix)]
                offset,
                bytes,
                sealed: false,
            }),
        }
        append.next_lsn += len;
        append.pending_records += 1;
        append.pending_bytes += len as usize;
        if append
            .collect_until
            .is_some_and(|target| append.pending_records >= target || append.pending_bytes >= GROUP_MAX_BYTES)
        {
            self.batch.notify_one();
        }
        Ok(append.next_lsn)
    }

    /// Returns once a sync that started after `lsn` was appended succeeded.
    pub(super) fn wait(&self, lsn: u64) -> io::Result<()> {
        self.wait_for_batch(lsn, 1)
    }

    /// Let concurrently scheduled intents or receipts share a record and extent sync.
    /// The width is only a hint: a sibling can fall back or be cancelled.
    pub(super) fn wait_for_batch(&self, lsn: u64, width: usize) -> io::Result<()> {
        let (target, wait) = if width > 1 {
            (width.min(GROUP_MAX_RECORDS), self.group_wait.unwrap_or(Duration::from_micros(250)))
        } else {
            (GROUP_MAX_RECORDS, self.group_wait.unwrap_or_default())
        };
        let mut append = self.append.lock();
        loop {
            if append.durable_lsn >= lsn {
                return Ok(());
            }
            if let Some(failure) = &append.failed {
                return Err(failure.error());
            }
            if append.leader {
                self.durable.wait(&mut append);
                continue;
            }
            append.leader = true;
            if !wait.is_zero() && append.pending_records < target && append.pending_bytes < GROUP_MAX_BYTES {
                let deadline = Instant::now() + wait;
                append.collect_until = Some(target);
                while append.pending_records < target && append.pending_bytes < GROUP_MAX_BYTES && append.failed.is_none() {
                    if self.batch.wait_until(&mut append, deadline).timed_out() {
                        break;
                    }
                }
                append.collect_until = None;
                if let Some(error) = append.failed.as_ref().map(Failure::error) {
                    append.leader = false;
                    self.durable.notify_all();
                    return Err(error);
                }
            }
            // The batch closes here: later appends wait for the next sync.
            let chunks = std::mem::take(&mut append.pending);
            let target = append.next_lsn;
            append.pending_records = 0;
            append.pending_bytes = 0;
            let written = parking_lot::MutexGuard::unlocked(&mut append, || self.write_batch(&chunks));
            append.leader = false;
            match written {
                Ok(()) if append.failed.is_none() => append.durable_lsn = append.durable_lsn.max(target),
                Ok(()) => {}
                Err(err) => {
                    error!(event = EVENT_DELETE_LOG, component = LOG_COMPONENT_ECSTORE, subsystem = LOG_SUBSYSTEM_DELETE_LOG, root = ?self.io_root, error = ?err, "delete log write or sync failed; no further delete is acknowledged through it");
                    append.failed = Some(Failure {
                        kind: err.kind(),
                        message: err.to_string(),
                    });
                }
            }
            self.durable.notify_all();
        }
    }

    fn write_batch(&self, chunks: &[Chunk]) -> io::Result<()> {
        #[cfg(unix)]
        {
            use std::os::unix::fs::FileExt;
            for chunk in chunks {
                let segment = &chunk.segment;
                if !chunk.bytes.is_empty() {
                    segment.file.write_all_at(&chunk.bytes, chunk.offset)?;
                    self.sync_chunk(&segment.file)?;
                }
                let end = chunk.offset + chunk.bytes.len() as u64;
                let slot = usize::from(segment.next_extent_slot.fetch_xor(true, std::sync::atomic::Ordering::Relaxed));
                let extent = segment_extent(segment.seq, end, chunk.sealed);
                segment.file.write_all_at(&extent, EXTENT_OFFSETS[slot] as u64)?;
                self.sync_chunk(&segment.file)?;
            }
        }
        #[cfg(not(unix))]
        if !chunks.is_empty() {
            return Err(io::Error::new(ErrorKind::Unsupported, "delete log needs unix"));
        }
        Ok(())
    }

    #[cfg(unix)]
    fn sync_chunk(&self, file: &File) -> io::Result<()> {
        #[cfg(test)]
        {
            let ordinal = self.syncs.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
            if self.fail_sync_at.load(std::sync::atomic::Ordering::Acquire) == ordinal {
                return Err(io::Error::from_raw_os_error(5));
            }
        }
        file.sync_data()
    }

    fn sync_namespace(&self, root: &File) -> io::Result<()> {
        if let Some(failure) = &self.append.lock().failed {
            return Err(failure.error());
        }
        syncfs(root)
    }

    /// Retires sealed segments whose transactions no longer depend on the
    /// log (after `syncfs`) and keeps a fresh spare ready.
    /// Runs on its own thread: appenders and waiters never wait for it.
    fn checkpoint(&self) {
        if self.append.lock().failed.is_some() {
            return;
        }
        let retire: Vec<u64> = {
            let registry = self.registry.lock();
            let append = self.append.lock();
            let oldest_open = registry.open_segments.keys().next().copied().unwrap_or(u64::MAX);
            append
                .sealed
                .iter()
                .filter(|(seq, sealed_at)| *seq < oldest_open && *sealed_at <= append.durable_lsn)
                .map(|(seq, _)| *seq)
                .collect()
        };
        if !retire.is_empty() {
            // Keep a bucket sync from observing and advancing the root's
            // writeback error cursor between this barrier and retirement.
            {
                let root = self.root.lock();
                if let Err(err) = self
                    .sync_namespace(&root)
                    .and_then(|()| retire_segments(&self.dir_path, &retire))
                {
                    self.fail(&err);
                    return;
                }
            }
            self.release_finished_transactions(&retire);
            let mut append = self.append.lock();
            append.sealed.retain(|(seq, _)| !retire.contains(seq));
        }
        self.prepare_spare();
    }

    fn prepare_spare(&self) {
        let seq = {
            let append = self.append.lock();
            if append.spare.is_some() || append.failed.is_some() {
                return;
            }
            append.active.seq.checked_add(1)
        };
        // Keep retrying the same empty successor. Its rename can succeed
        // before the directory sync fails, but rotation has not seen it yet.
        let Some(seq) = seq else {
            return;
        };
        let prepared = create_segment(&self.dir_path, seq, self.segment_len);
        match prepared {
            Ok(segment) => {
                let mut append = self.append.lock();
                // Only the maintenance worker publishes a spare.
                debug_assert!(append.spare.is_none());
                append.spare = Some(segment);
                #[cfg(test)]
                self.spare_ready.notify_all();
            }
            Err(err) => {
                warn!(event = EVENT_DELETE_LOG, component = LOG_COMPONENT_ECSTORE, subsystem = LOG_SUBSYSTEM_DELETE_LOG, root = ?self.io_root, error = ?err, "delete log could not prepare a segment")
            }
        }
    }

    #[cfg(test)]
    pub(super) fn syncs_for_test(&self) -> usize {
        self.syncs.load(std::sync::atomic::Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(super) fn fail_next_sync_for_test(&self) {
        self.fail_sync_at
            .store(self.syncs_for_test() + 1, std::sync::atomic::Ordering::Release);
    }

    #[cfg(test)]
    pub(super) fn segments_for_test(&self) -> Vec<u64> {
        let mut segments: Vec<u64> = std::fs::read_dir(&self.dir_path)
            .expect("log dir")
            .filter_map(|entry| {
                let name = entry.ok()?.file_name().into_string().ok()?;
                u64::from_str_radix(name.strip_prefix(SEGMENT_PREFIX)?, 16).ok()
            })
            .collect();
        segments.sort_unstable();
        segments
    }

    #[cfg(test)]
    pub(super) fn checkpoint_for_test(&self) {
        self.checkpoint();
    }
}

struct PendingHandover {
    log: Weak<DeleteLog>,
    key: LiveTxKey<Arc<Path>>,
    queue_root: Arc<PathBuf>,
}

impl os::LoggedDeleteHandover for PendingHandover {
    fn transaction(&self) -> Uuid {
        self.key.0
    }

    fn path(&self) -> &Path {
        &self.queue_root
    }

    fn validate_observation(&self, observed_commit: bool) -> io::Result<()> {
        let log = self
            .log
            .upgrade()
            .ok_or_else(|| io::Error::new(ErrorKind::NotConnected, "delete log is closed before replay"))?;
        log.validate_observation(self.key.0, &self.key.1, observed_commit)
    }

    fn handover(&self) -> io::Result<()> {
        match self.log.upgrade() {
            Some(log) => log.handover(self.key.0, &self.key.1),
            // The disk was closed: the next open replays the transaction.
            None => Ok(()),
        }
    }
}

/// Syncs every file and directory the fast path may have touched for the
/// transaction, so the state is what the legacy barriers would have left.
fn sync_transaction_state(object_dir: &Path, bucket_dir: &Path, transaction: Uuid, data_dir: Option<Uuid>) -> io::Result<()> {
    #[cfg(unix)]
    {
        use rustix::fs::{Mode, OFlags, open};
        use rustix::io::Errno;
        match open(
            object_dir,
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        ) {
            Ok(fd) => {
                let object_fd = File::from(fd);
                let tx_name = transaction.to_string();
                if let Some(tx_fd) = open_dir_at(&object_fd, &tx_name)? {
                    for name in [PREPARED, STORAGE_FORMAT_FILE_BACKUP, TARGET, DELETE_QUORUM_COMMITTED_FILE] {
                        fsync_file_at(&tx_fd, name)?;
                    }
                    tx_fd.sync_all()?;
                }
                if let Some(data_dir) = data_dir
                    && let Some(data_fd) = open_dir_at(&object_fd, &data_dir.to_string())?
                {
                    for prefix in [RESERVED_DELETE_DATA_DIR_MARKER_PREFIX, RECOVERY_DELETE_DATA_DIR_MARKER_PREFIX] {
                        fsync_file_at(&data_fd, &format!("{prefix}{transaction}"))?;
                    }
                    data_fd.sync_all()?;
                }
                fsync_file_at(&object_fd, STORAGE_FORMAT_FILE)?;
            }
            Err(Errno::NOENT) => {}
            Err(err) => return Err(err.into()),
        }
        for dir in object_dir.ancestors().take_while(|dir| dir.starts_with(bucket_dir)) {
            fsync_dir(dir)?;
        }
        Ok(())
    }
    #[cfg(not(unix))]
    {
        let tx_dir = object_dir.join(transaction.to_string());
        for name in [PREPARED, STORAGE_FORMAT_FILE_BACKUP, TARGET, DELETE_QUORUM_COMMITTED_FILE] {
            fsync_file(&tx_dir.join(name))?;
        }
        fsync_dir(&tx_dir)?;
        if let Some(data_dir) = data_dir {
            let data_path = object_dir.join(data_dir.to_string());
            for prefix in [RESERVED_DELETE_DATA_DIR_MARKER_PREFIX, RECOVERY_DELETE_DATA_DIR_MARKER_PREFIX] {
                fsync_file(&data_path.join(format!("{prefix}{transaction}")))?;
            }
            fsync_dir(&data_path)?;
        }
        fsync_file(&object_dir.join(STORAGE_FORMAT_FILE))?;
        for dir in object_dir.ancestors().take_while(|dir| dir.starts_with(bucket_dir)) {
            fsync_dir(dir)?;
        }
        Ok(())
    }
}

fn create_segment(dir: &Path, seq: u64, len: u64) -> io::Result<Arc<Segment>> {
    if seq == 0 || !(HEADER_LEN + RECORD_HEADER_LEN as u64..=(MAX_SEGMENT_MIB as u64) << 20).contains(&len) {
        return Err(io::Error::new(ErrorKind::InvalidInput, "invalid delete log segment bounds"));
    }
    let name = segment_name(seq);
    let tmp = dir.join(format!("{name}{SEGMENT_TMP_SUFFIX}"));
    let _ = std::fs::remove_file(&tmp);
    let file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .open(&tmp)?;
    let filled = (|| -> io::Result<()> {
        // Zero-fill: later record writes overwrite allocated blocks, so their
        // fdatasync is a data write plus flush, without a journal commit.
        let zeros = vec![0u8; 1 << 20];
        let mut written = 0u64;
        while written < len {
            let n = zeros.len().min((len - written) as usize);
            std::io::Write::write_all(&mut &file, &zeros[..n])?;
            written += n as u64;
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::FileExt;
            file.write_all_at(&segment_header(seq), 0)?;
            // Keep a valid empty extent in the other slot even if the
            // first batch's extent update is interrupted.
            let empty_extent = segment_extent(seq, HEADER_LEN, false);
            for offset in EXTENT_OFFSETS {
                file.write_all_at(&empty_extent, offset as u64)?;
            }
        }
        file.sync_all()?;
        std::fs::rename(&tmp, dir.join(&name))?;
        os::fsync_dir_std(dir)
    })();
    if let Err(err) = filled {
        let _ = std::fs::remove_file(&tmp);
        return Err(err);
    }
    Ok(Arc::new(Segment {
        seq,
        #[cfg(unix)]
        file,
        #[cfg(unix)]
        next_extent_slot: AtomicBool::new(false),
    }))
}

enum ReplayTx {
    Live { intent: OwnedIntent, committed: bool },
    Superseded,
    HandedOver,
}

#[derive(Default)]
struct ReplayIndex {
    txs: HashMap<TxKey, ReplayTx>,
    latest: HashMap<PathBuf, Uuid>,
    order: Vec<TxKey>,
}

impl ReplayIndex {
    fn apply(&mut self, record: Record) -> io::Result<()> {
        use std::collections::hash_map::Entry;

        match record {
            Record::Intent(intent) => {
                let key = (intent.transaction, intent.object_dir.clone());
                let entry = self.txs.entry(key.clone());
                if matches!(&entry, Entry::Occupied(entry) if !matches!(entry.get(), ReplayTx::HandedOver)) {
                    return Err(io::Error::new(ErrorKind::InvalidData, "duplicate live delete log intent"));
                }
                let previous = self
                    .latest
                    .insert(intent.object_dir.clone(), intent.transaction)
                    .filter(|previous| *previous != intent.transaction)
                    .map(|previous| (previous, intent.object_dir.clone()));
                let current = ReplayTx::Live {
                    intent,
                    committed: false,
                };
                match entry {
                    Entry::Vacant(entry) => {
                        self.order.push(key);
                        entry.insert(current);
                    }
                    Entry::Occupied(mut entry) => {
                        entry.insert(current);
                    }
                }
                // Keep the identity until HANDOVER so a duplicate INTENT is
                // rejected, while dropping the superseded metadata immediately.
                if let Some(previous) = previous
                    && let Some(state @ ReplayTx::Live { .. }) = self.txs.get_mut(&previous)
                {
                    *state = ReplayTx::Superseded;
                }
            }
            // Terminal markers may outlive their retired INTENT segment.
            Record::Commit(tx) => {
                if let Some(ReplayTx::Live { committed, .. }) = self.txs.get_mut(&tx) {
                    *committed = true;
                }
            }
            Record::Handover(tx) => {
                if let Some(state) = self.txs.get_mut(&tx) {
                    if matches!(state, ReplayTx::Live { .. }) {
                        self.latest.remove(&tx.1);
                    }
                    *state = ReplayTx::HandedOver;
                }
            }
        }
        Ok(())
    }

    fn into_live(self) -> impl Iterator<Item = (OwnedIntent, bool)> {
        let Self { mut txs, order, .. } = self;
        order.into_iter().filter_map(move |key| match txs.remove(&key) {
            Some(ReplayTx::Live { intent, committed }) => Some((intent, committed)),
            _ => None,
        })
    }
}

#[derive(Debug)]
struct SegmentContents {
    frames: Vec<u8>,
    sealed: bool,
}

fn read_segment_contents(reader: &mut impl Read, file_len: u64, seq: u64) -> io::Result<SegmentContents> {
    let mut header = [0; HEADER_LEN as usize];
    reader.read_exact(&mut header)?;
    let (end, sealed) = read_segment_extent(&header, file_len, seq)?;
    // The durable extent bounds record reads, including empty spare segments.
    let mut frames = vec![0; end - header.len()];
    reader.read_exact(&mut frames)?;
    Ok(SegmentContents { frames, sealed })
}

fn read_segment_file(directory: &File, _dir: &Path, seq: u64) -> io::Result<SegmentContents> {
    let name = segment_name(seq);
    #[cfg(unix)]
    let mut file = {
        use rustix::fs::{Mode, OFlags, openat};
        File::from(openat(
            directory,
            name.as_str(),
            OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK,
            Mode::empty(),
        )?)
    };
    #[cfg(not(unix))]
    let mut file = {
        let _ = directory;
        File::open(_dir.join(name))?
    };
    let metadata = file.metadata()?;
    let maximum = (MAX_SEGMENT_MIB as u64) << 20;
    if !metadata.is_file() || !(HEADER_LEN..=maximum).contains(&metadata.len()) {
        return Err(io::Error::new(ErrorKind::InvalidData, "invalid delete log segment file"));
    }
    let segment = read_segment_contents(&mut file, metadata.len(), seq)?;
    if file.metadata()?.len() != metadata.len() {
        return Err(io::Error::new(ErrorKind::InvalidData, "delete log segment length changed during replay"));
    }
    Ok(segment)
}

/// Persist removal of the oldest segment before removing its successors.
fn retire_segments(dir: &Path, segments: &[u64]) -> io::Result<()> {
    for seq in segments {
        std::fs::remove_file(dir.join(segment_name(*seq)))?;
        fsync_dir(dir)?;
    }
    Ok(())
}

/// Return the object paths whose COMMIT records are in the durable extent.
#[cfg(all(unix, any(test, feature = "test-util")))]
pub fn committed_paths_for_test(io_root: &Path) -> io::Result<Vec<PathBuf>> {
    let dir = io_root.join(RUSTFS_META_BUCKET).join(LOG_DIR);
    let directory = File::open(&dir)?;
    let mut paths = Vec::new();
    for entry in std::fs::read_dir(&dir)? {
        let entry = entry?;
        if let Some(seq) = entry
            .file_name()
            .to_str()
            .and_then(|name| name.strip_prefix(SEGMENT_PREFIX))
            .and_then(|hex| u64::from_str_radix(hex, 16).ok())
        {
            let segment = read_segment_file(&directory, &dir, seq)?;
            visit_segment_records(&segment.frames, seq, |record| {
                if let Record::Commit((_, path)) = record {
                    paths.push(path);
                }
                Ok(())
            })?;
        }
    }
    Ok(paths)
}

/// Applies every segment in dir, syncs the result and empties the log.
/// Returns the highest segment number seen.
fn replay(io_root: &Path, dir: &Path) -> io::Result<u64> {
    let mut segments = Vec::new();
    let mut leftovers = Vec::new();
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        if let Some(seq) = name
            .strip_prefix(SEGMENT_PREFIX)
            .filter(|rest| rest.len() == 16)
            .and_then(|hex| u64::from_str_radix(hex, 16).ok())
        {
            segments.push(seq);
        } else if name.starts_with(SEGMENT_PREFIX) || name.starts_with(REPLAY_STAGE_PREFIX) {
            leftovers.push(entry.path());
        }
    }
    segments.sort_unstable();
    let mut index = ReplayIndex::default();
    let mut unsealed_prefix = false;
    let segment_directory = File::open(dir)?;
    for seq in &segments {
        let segment = read_segment_file(&segment_directory, dir, *seq)?;
        let occupied = segment.sealed || !segment.frames.is_empty();
        if unsealed_prefix && occupied {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                "occupied delete log segment follows an unsealed segment",
            ));
        }
        unsealed_prefix |= occupied && !segment.sealed;
        visit_segment_records(&segment.frames, *seq, |record| index.apply(record))?;
    }
    let mut touched = BTreeSet::new();
    let (mut committed, mut prepared) = (0usize, 0usize);
    for (intent, commit_recorded) in index.into_live() {
        match rebuild_transaction(io_root, dir, &intent, commit_recorded, &mut touched)? {
            Some(true) => committed += 1,
            Some(false) => prepared += 1,
            None => {}
        }
    }
    // Deepest first is not required: every directory is synced before the log goes.
    for path in &touched {
        fsync_dir(path)?;
    }
    retire_segments(dir, &segments)?;
    for path in leftovers {
        if path.is_dir() {
            let _ = std::fs::remove_dir_all(&path);
        } else {
            let _ = std::fs::remove_file(&path);
        }
    }
    fsync_dir(dir)?;
    if committed + prepared > 0 {
        // Deletes were in flight at an unclean stop; recovery settles them.
        warn!(event = EVENT_DELETE_LOG, component = LOG_COMPONENT_ECSTORE, subsystem = LOG_SUBSYSTEM_DELETE_LOG, root = ?io_root, committed, prepared, "delete log replayed");
    } else if !segments.is_empty() {
        info!(event = EVENT_DELETE_LOG, component = LOG_COMPONENT_ECSTORE, subsystem = LOG_SUBSYSTEM_DELETE_LOG, root = ?io_root, "delete log replayed");
    }
    Ok(segments.last().copied().unwrap_or(0))
}

/// Materialize a legacy journal and leave cleanup to its owner-scoped
/// recovery path. A UUID directory can also have independently written keys
/// beneath it. Replay never reclaims that subtree or replaces a valid receipt.
fn rebuild_transaction(
    io_root: &Path,
    log_dir: &Path,
    intent: &OwnedIntent,
    committed: bool,
    touched: &mut BTreeSet<PathBuf>,
) -> io::Result<Option<bool>> {
    let journal: crate::disk::DeleteRecoveryJournal =
        serde_json::from_slice(&intent.prepared).map_err(|err| io::Error::new(ErrorKind::InvalidData, err))?;
    let (bucket, object) = build_local_disk_object_path(Path::new(""), &journal.volume, &journal.object);
    if journal.protocol_version != crate::disk::DELETE_RECOVERY_PROTOCOL_VERSION
        || journal.transaction != intent.transaction
        || bucket != intent.bucket_dir
        || object != intent.object_dir
        || journal.original_digest != Some(digest(&intent.original))
        || journal.target_digest != intent.target.as_deref().map(digest)
        || journal.data_dirs.as_slice() != intent.data_dir.as_slice()
    {
        return Err(io::Error::new(ErrorKind::InvalidData, "delete log intent does not match its journal"));
    }
    let object = io_root.join(&intent.object_dir);
    reject_local_disk_symlink_components(io_root, &object).map_err(io::Error::other)?;
    match std::fs::symlink_metadata(&object) {
        Ok(meta) if meta.is_dir() => {}
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(None),
        Ok(_) => return Err(io::Error::new(ErrorKind::InvalidData, "delete log object is not a directory")),
        Err(err) => return Err(err),
    }

    let xl = object.join(STORAGE_FORMAT_FILE);
    let current = read_regular(&xl)?;
    if current
        .as_deref()
        .is_some_and(|bytes| bytes != intent.original.as_slice() && intent.target.as_deref() != Some(bytes))
    {
        return Ok(None);
    }

    let tx_name = intent.transaction.to_string();
    #[cfg(unix)]
    let object_fd = File::from(
        rustix::fs::open(
            &object,
            rustix::fs::OFlags::RDONLY
                | rustix::fs::OFlags::DIRECTORY
                | rustix::fs::OFlags::NOFOLLOW
                | rustix::fs::OFlags::CLOEXEC,
            rustix::fs::Mode::empty(),
        )
        .map_err(io::Error::from)?,
    );
    #[cfg(unix)]
    let committed = {
        use rustix::fs::{AtFlags, FileType, Mode, OFlags, openat, renameat, statat, unlinkat};
        use rustix::io::Errno;
        let existing = match statat(&object_fd, tx_name.as_str(), AtFlags::SYMLINK_NOFOLLOW) {
            Ok(st) if FileType::from_raw_mode(st.st_mode) == FileType::Directory => true,
            Err(Errno::NOENT) => false,
            Ok(_) => return Err(io::Error::new(ErrorKind::InvalidData, "delete log transaction is not a directory")),
            Err(err) => return Err(err.into()),
        };
        let committed = if existing {
            let tx_fd = open_dir_at(&object_fd, &tx_name)?
                .ok_or_else(|| io::Error::new(ErrorKind::NotFound, "delete log transaction directory disappeared"))?;
            let receipt = read_regular_at(&tx_fd, DELETE_QUORUM_COMMITTED_FILE)?;
            let mut torn_receipt = false;
            let matching_receipt = match receipt.as_deref() {
                None => false,
                Some(bytes) => match receipt_matches_logged_intent(bytes, &journal) {
                    Some(true) => true,
                    None => {
                        torn_receipt = true;
                        false
                    }
                    _ => return Err(io::Error::new(ErrorKind::InvalidData, "delete log conflicts with a legacy receipt")),
                },
            };
            let committed = committed || matching_receipt;
            if let Some(bytes) = read_regular_at(&tx_fd, PREPARED)?
                && let Ok(existing) = serde_json::from_slice::<crate::disk::DeleteRecoveryJournal>(&bytes)
                && existing != journal
            {
                return Err(io::Error::new(ErrorKind::InvalidData, "delete log conflicts with a legacy journal"));
            }
            for (name, bytes) in [
                (PREPARED, Some(intent.prepared.as_slice())),
                (STORAGE_FORMAT_FILE_BACKUP, Some(intent.original.as_slice())),
                (TARGET, intent.target.as_deref()),
            ] {
                if let Some(bytes) = bytes {
                    // A prior valid journal was checked above. Preserve a
                    // different, readable metadata file as conflicting evidence.
                    if name != PREPARED
                        && read_regular_at(&tx_fd, name)?
                            .is_some_and(|existing| existing != bytes && FileMeta::load(&existing).is_ok())
                    {
                        return Err(io::Error::new(ErrorKind::InvalidData, "delete log conflicts with legacy metadata"));
                    }
                    install_replay_file_at(log_dir, &tx_fd, name, bytes)?;
                }
            }
            if matching_receipt {
                fsync_file_at(&tx_fd, DELETE_QUORUM_COMMITTED_FILE)?;
            } else if committed {
                install_replay_file_at(log_dir, &tx_fd, DELETE_QUORUM_COMMITTED_FILE, &intent.prepared)?;
            } else if torn_receipt {
                unlinkat(&tx_fd, DELETE_QUORUM_COMMITTED_FILE, AtFlags::empty()).map_err(io::Error::from)?;
            }
            tx_fd.sync_all()?;
            committed
        } else {
            let stage = tempfile::Builder::new().prefix(REPLAY_STAGE_PREFIX).tempdir_in(log_dir)?;
            write_synced(&stage.path().join(PREPARED), &intent.prepared)?;
            write_synced(&stage.path().join(STORAGE_FORMAT_FILE_BACKUP), &intent.original)?;
            if let Some(target) = &intent.target {
                write_synced(&stage.path().join(TARGET), target)?;
            }
            if committed {
                std::fs::hard_link(stage.path().join(PREPARED), stage.path().join(DELETE_QUORUM_COMMITTED_FILE))?;
            }
            fsync_dir(stage.path())?;
            renameat(rustix::fs::CWD, stage.path(), &object_fd, tx_name.as_str()).map_err(io::Error::from)?;
            committed
        };
        touched.insert(log_dir.to_path_buf());
        touched.insert(object);
        if committed {
            match (&intent.target, current.as_deref()) {
                (None, Some(_)) => std::fs::remove_file(&xl)?,
                (Some(target), present) if present != Some(target.as_slice()) => install_replay_file(log_dir, &xl, target, true)?,
                _ => {}
            }
        }
        if let Some(data_dir) = intent.data_dir {
            let dd_name = data_dir.to_string();
            if statat(&object_fd, dd_name.as_str(), AtFlags::SYMLINK_NOFOLLOW)
                .is_ok_and(|st| FileType::from_raw_mode(st.st_mode) == FileType::Directory)
                && let Some(data_fd) = open_dir_at(&object_fd, &dd_name)?
            {
                let reserved = format!("{RESERVED_DELETE_DATA_DIR_MARKER_PREFIX}{}", intent.transaction);
                let recovery = format!("{RECOVERY_DELETE_DATA_DIR_MARKER_PREFIX}{}", intent.transaction);
                let has_reserved = statat(&data_fd, reserved.as_str(), AtFlags::SYMLINK_NOFOLLOW).is_ok();
                let has_recovery = statat(&data_fd, recovery.as_str(), AtFlags::SYMLINK_NOFOLLOW).is_ok();
                if !has_reserved && !has_recovery {
                    let marker = File::from(
                        openat(
                            &data_fd,
                            reserved.as_str(),
                            OFlags::WRONLY | OFlags::CREATE | OFlags::TRUNC | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                            Mode::from_raw_mode(0o666),
                        )
                        .map_err(io::Error::from)?,
                    );
                    marker.sync_all()?;
                }
                fsync_file_at(&data_fd, &reserved)?;
                fsync_file_at(&data_fd, &recovery)?;
                data_fd.sync_all()?;
            }
        }
        committed
    };
    #[cfg(not(unix))]
    let committed = {
        let tx_dir = object.join(&tx_name);
        let existing = match std::fs::symlink_metadata(&tx_dir) {
            Ok(meta) if meta.is_dir() => true,
            Err(err) if err.kind() == ErrorKind::NotFound => false,
            Ok(_) => return Err(io::Error::new(ErrorKind::InvalidData, "delete log transaction is not a directory")),
            Err(err) => return Err(err),
        };
        let receipt_path = tx_dir.join(DELETE_QUORUM_COMMITTED_FILE);
        let receipt = read_regular(&receipt_path)?;
        let mut torn_receipt = false;
        let matching_receipt = match receipt.as_deref() {
            None => false,
            Some(bytes) => match receipt_matches_logged_intent(bytes, &journal) {
                Some(true) => true,
                None => {
                    torn_receipt = true;
                    false
                }
                _ => return Err(io::Error::new(ErrorKind::InvalidData, "delete log conflicts with a legacy receipt")),
            },
        };
        let committed = committed || matching_receipt;
        if existing {
            let prepared_path = tx_dir.join(PREPARED);
            if let Some(bytes) = read_regular(&prepared_path)?
                && let Ok(existing) = serde_json::from_slice::<crate::disk::DeleteRecoveryJournal>(&bytes)
                && existing != journal
            {
                return Err(io::Error::new(ErrorKind::InvalidData, "delete log conflicts with a legacy journal"));
            }
            for (name, bytes) in [
                (PREPARED, Some(intent.prepared.as_slice())),
                (STORAGE_FORMAT_FILE_BACKUP, Some(intent.original.as_slice())),
                (TARGET, intent.target.as_deref()),
            ] {
                if let Some(bytes) = bytes {
                    let path = tx_dir.join(name);
                    // A prior valid journal was checked above. Preserve a
                    // different, readable metadata file as conflicting evidence.
                    if name != PREPARED
                        && read_regular(&path)?.is_some_and(|existing| existing != bytes && FileMeta::load(&existing).is_ok())
                    {
                        return Err(io::Error::new(ErrorKind::InvalidData, "delete log conflicts with legacy metadata"));
                    }
                    install_replay_file(log_dir, &path, bytes, true)?;
                }
            }
            if matching_receipt {
                fsync_file(&receipt_path)?;
            } else if committed {
                install_replay_file(log_dir, &receipt_path, &intent.prepared, true)?;
            } else if torn_receipt {
                std::fs::remove_file(&receipt_path)?;
            }
            fsync_dir(&tx_dir)?;
        } else {
            let stage = tempfile::Builder::new().prefix(REPLAY_STAGE_PREFIX).tempdir_in(log_dir)?;
            write_synced(&stage.path().join(PREPARED), &intent.prepared)?;
            write_synced(&stage.path().join(STORAGE_FORMAT_FILE_BACKUP), &intent.original)?;
            if let Some(target) = &intent.target {
                write_synced(&stage.path().join(TARGET), target)?;
            }
            if committed {
                std::fs::hard_link(stage.path().join(PREPARED), stage.path().join(DELETE_QUORUM_COMMITTED_FILE))?;
            }
            fsync_dir(stage.path())?;
            std::fs::rename(stage.path(), &tx_dir)?;
        }
        touched.insert(log_dir.to_path_buf());
        touched.insert(object.clone());
        if committed {
            match (&intent.target, current.as_deref()) {
                (None, Some(_)) => std::fs::remove_file(&xl)?,
                (Some(target), present) if present != Some(target.as_slice()) => install_replay_file(log_dir, &xl, target, true)?,
                _ => {}
            }
        }
        if let Some(data_dir) = intent.data_dir {
            let data_path = object.join(data_dir.to_string());
            if std::fs::symlink_metadata(&data_path).is_ok_and(|meta| meta.is_dir()) {
                let reserved = data_path.join(format!("{RESERVED_DELETE_DATA_DIR_MARKER_PREFIX}{}", intent.transaction));
                let recovery = data_path.join(format!("{RECOVERY_DELETE_DATA_DIR_MARKER_PREFIX}{}", intent.transaction));
                if !reserved.exists() && !recovery.exists() {
                    write_synced(&reserved, &[])?;
                }
                fsync_file(&reserved)?;
                fsync_file(&recovery)?;
                touched.insert(data_path);
            }
        }
        committed
    };
    Ok(Some(committed))
}

fn install_replay_file(log_dir: &Path, path: &Path, bytes: &[u8], replace: bool) -> io::Result<()> {
    match read_regular(path)? {
        Some(existing) if existing == bytes => return fsync_file(path),
        Some(_) if !replace => {
            return Err(io::Error::new(ErrorKind::InvalidData, "delete log conflicts with a legacy journal file"));
        }
        _ => {}
    }
    let mut staged = tempfile::Builder::new().prefix(REPLAY_STAGE_PREFIX).tempfile_in(log_dir)?;
    std::io::Write::write_all(&mut staged, bytes)?;
    staged.as_file().sync_all()?;
    if replace {
        staged.persist(path).map_err(|error| error.error)?;
    } else {
        staged.persist_noclobber(path).map_err(|error| error.error)?;
    }
    Ok(())
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    fn intent_for<'a>(transaction: Uuid, object_dir: &'a Path, prepared: &'a [u8], original: &'a [u8]) -> Intent<'a> {
        Intent {
            transaction,
            bucket_dir: Path::new("bucket"),
            object_dir,
            data_dir: None,
            prepared,
            original,
            target: None,
        }
    }

    #[test]
    fn delete_log_records_round_trip_and_stop_at_a_torn_tail() {
        let data_dir = Uuid::new_v4();
        let intent = Intent {
            transaction: Uuid::new_v4(),
            bucket_dir: Path::new("bucket"),
            object_dir: Path::new("bucket/a/b"),
            data_dir: Some(data_dir),
            prepared: b"{\"journal\":1}",
            original: b"xl-original",
            target: Some(b"xl-target"),
        };
        let mut segment = vec![0u8; HEADER_LEN as usize];
        segment[..28].copy_from_slice(&segment_header(7));
        segment.extend_from_slice(&frame(7, encode_intent(&intent, MAX_RECORD_PAYLOAD).expect("bounded intent")));
        segment.extend_from_slice(&frame(7, encode_marker(KIND_COMMIT, intent.transaction, intent.object_dir)));
        let intact = segment.len();
        let slot = EXTENT_OFFSETS[0];
        segment[slot..slot + EXTENT_LEN].copy_from_slice(&segment_extent(7, intact as u64, false));
        segment.extend_from_slice(&frame(7, encode_marker(KIND_HANDOVER, intent.transaction, intent.object_dir)));
        let records = read_segment(&segment, 7).expect("segment").records;
        assert_eq!(records.len(), 2);
        assert_eq!(
            records[0],
            Record::Intent(OwnedIntent {
                transaction: intent.transaction,
                bucket_dir: "bucket".into(),
                object_dir: "bucket/a/b".into(),
                data_dir: Some(data_dir),
                prepared: intent.prepared.to_vec(),
                original: intent.original.to_vec(),
                target: Some(b"xl-target".to_vec()),
            })
        );
        // A torn last record and a stale record of another segment number are not replayed.
        segment[intact + RECORD_HEADER_LEN] ^= 1;
        assert_eq!(read_segment(&segment, 7).expect("segment").records.len(), 2);
        let mut stale = segment[..intact].to_vec();
        stale.extend_from_slice(&frame(6, encode_marker(KIND_HANDOVER, intent.transaction, intent.object_dir)));
        assert_eq!(read_segment(&stale, 7).expect("segment").records.len(), 2);
        // A future format is refused rather than ignored.
        let mut future = segment.clone();
        future[8..12].copy_from_slice(&(FORMAT_VERSION + 1).to_le_bytes());
        assert_eq!(read_segment(&future, 7).expect_err("future").kind(), ErrorKind::Unsupported);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn delete_log_reopen_keeps_one_owner_after_original_mount_handle_closes() {
        let temp = tempfile::tempdir().expect("root");
        let first_mount = File::open(temp.path()).expect("first mount");
        let first_alias = owned_io_path(&first_mount, temp.path());
        let log = DeleteLog::open_with(&first_alias, true, HEADER_LEN + 4096, Duration::ZERO, None)
            .expect("open")
            .expect("enabled");
        assert_ne!(log.io_root, first_alias);
        let next_mount = File::open(temp.path()).expect("next mount");
        let next_alias = owned_io_path(&next_mount, temp.path());
        let reopened = DeleteLog::open_with(&next_alias, true, HEADER_LEN + 4096, Duration::ZERO, None)
            .expect("reopen")
            .expect("enabled");
        assert!(Arc::ptr_eq(&log, &reopened));
        let blocked = match lock_log_directory(&next_mount, false) {
            Ok(_) => panic!("independent replay must not open an active log"),
            Err(err) => err,
        };
        assert_eq!(blocked.kind(), ErrorKind::WouldBlock);

        drop(first_mount);
        drop(log);
        assert_eq!(
            root_identity(&File::open(&reopened.io_root).expect("pinned log root")).expect("identity"),
            root_identity(&next_mount).expect("identity")
        );
        let tx = Uuid::new_v4();
        let path = Path::new("bucket/a");
        let lock = os::lookup_metadata_mutation_lock(&temp.path().join(path));
        let lsn = reopened
            .log_intent(&intent_for(tx, path, b"prepare", b"original"), &lock)
            .expect("append")
            .expect("logged");
        reopened.wait(lsn).expect("durable intent");
        assert_eq!(reopened.state(tx, path), Some(false));
        reopened.handover(tx, path).expect("handover through pinned root");
        assert_eq!(reopened.state(tx, path), None);
    }

    #[test]
    fn delete_log_parallel_receipts_share_one_durable_extent() {
        let temp = tempfile::tempdir().expect("root");
        // Give the test thread time to observe the leader before appending the second receipt.
        let log = DeleteLog::open_with(temp.path(), true, 1 << 20, Duration::from_secs(10), None)
            .expect("open")
            .expect("enabled");
        let tx = Uuid::new_v4();
        let paths = [Path::new("bucket/first"), Path::new("bucket/second")];
        let mut last = 0;
        for path in paths {
            let lock = os::lookup_metadata_mutation_lock(&temp.path().join(path));
            last = log
                .log_intent(&intent_for(tx, path, b"p", b"o"), &lock)
                .expect("intent")
                .expect("logged");
        }
        log.wait_for_batch(last, 2).expect("durable intents");
        let before = log.syncs_for_test();
        let first = log.log_commit(tx, paths[0]).expect("first commit").expect("logged");
        let leader = Arc::clone(&log);
        let waiter = std::thread::spawn(move || leader.wait_for_batch(first, 2));
        let deadline = Instant::now() + Duration::from_secs(5);
        while log.append.lock().collect_until != Some(2) {
            assert!(Instant::now() < deadline, "first receipt did not enter collection");
            std::thread::yield_now();
        }
        assert_eq!(log.syncs_for_test(), before);
        assert!(!waiter.is_finished());
        let second = log.log_commit(tx, paths[1]).expect("second commit").expect("logged");
        log.wait_for_batch(second, 2).expect("durable second commit");
        waiter.join().expect("leader joined").expect("durable first commit");
        assert!(log.append.lock().durable_lsn >= second);
        assert_eq!(log.syncs_for_test() - before, 2, "one record sync and one extent sync");
    }

    #[test]
    fn delete_log_missing_batch_peer_does_not_block_or_hide_a_sync_error() {
        let temp = tempfile::tempdir().expect("root");
        let log = DeleteLog::open_with(temp.path(), true, 1 << 20, None, None)
            .expect("open")
            .expect("enabled");
        let lock = os::lookup_metadata_mutation_lock(&temp.path().join("bucket/key"));
        let tx = Uuid::new_v4();
        let path = Path::new("bucket/key");
        let intent = log
            .log_intent(&intent_for(tx, path, b"p", b"o"), &lock)
            .expect("intent")
            .expect("logged");
        log.wait(intent).expect("durable intent");
        let commit = log.log_commit(tx, path).expect("commit").expect("logged");
        log.fail_next_sync_for_test();
        assert!(log.wait_for_batch(commit, 8).is_err());
        assert!(log.append.lock().durable_lsn < commit);
        assert!(log.wait(commit).is_err());
    }

    #[test]
    fn delete_log_group_commit_acknowledges_only_after_a_later_sync() {
        let temp = tempfile::tempdir().expect("root");
        let log = DeleteLog::open_with(temp.path(), true, 1 << 20, Duration::ZERO, None)
            .expect("open")
            .expect("enabled");
        let lock = os::lookup_metadata_mutation_lock(&temp.path().join("bucket/a"));
        let object = Path::new("bucket/a");
        let first = log
            .log_intent(&intent_for(Uuid::new_v4(), object, b"p", b"o"), &lock)
            .expect("append")
            .expect("logged");
        assert_eq!(log.syncs_for_test(), 0, "appending does not sync");
        log.wait(first).expect("durable");
        let after_first = log.syncs_for_test();
        assert_eq!(after_first, 2);
        log.wait(first).expect("already durable");
        assert_eq!(log.syncs_for_test(), after_first, "a durable record needs no new sync");

        // Many concurrent appenders share syncs, and each one is acknowledged
        // only by a sync of a batch that already held its record.
        let threads: Vec<_> = (0..64)
            .map(|_| {
                let log = log.clone();
                let lock = lock.clone();
                std::thread::spawn(move || {
                    let tx = Uuid::new_v4();
                    let lsn = log
                        .log_intent(&intent_for(tx, Path::new("bucket/a"), b"p", b"o"), &lock)
                        .expect("append")
                        .expect("logged");
                    log.wait(lsn).expect("durable");
                    assert!(log.append.lock().durable_lsn >= lsn);
                })
            })
            .collect();
        for thread in threads {
            thread.join().expect("appender");
        }
        assert!(log.syncs_for_test() - after_first <= 128);

        // A failed sync fails the batch and every later waiter: no retry.
        let doomed = log
            .log_intent(&intent_for(Uuid::new_v4(), object, b"p", b"o"), &lock)
            .expect("append")
            .expect("logged");
        log.fail_next_sync_for_test();
        assert!(log.wait(doomed).is_err());
        let syncs = log.syncs_for_test();
        assert!(log.wait(doomed).is_err(), "the failed batch is never acknowledged later");
        assert!(
            log.log_intent(&intent_for(Uuid::new_v4(), object, b"p", b"o"), &lock)
                .is_err()
        );
        assert_eq!(log.syncs_for_test(), syncs, "nothing is synced again after a failure");
    }

    #[test]
    fn delete_log_failed_prepare_and_publish_barriers_reject_all_sixteen_waiters() {
        for publish in [false, true] {
            for barrier in [1, 2] {
                let temp = tempfile::tempdir().expect("root");
                let log = DeleteLog::open_with(temp.path(), true, 1 << 20, Duration::ZERO, None)
                    .expect("open")
                    .expect("enabled");
                let keys: Vec<_> = (0..16)
                    .map(|i| (Uuid::new_v4(), PathBuf::from(format!("bucket/key-{i}"))))
                    .collect();
                let mut lsns = Vec::new();
                for (tx, path) in &keys {
                    let lock = os::lookup_metadata_mutation_lock(&temp.path().join(path));
                    lsns.push(
                        log.log_intent(&intent_for(*tx, path, b"p", b"o"), &lock)
                            .expect("append intent")
                            .expect("logged"),
                    );
                }
                if publish {
                    log.wait(lsns[15]).expect("durable prepare group");
                    lsns.clear();
                    for (tx, path) in &keys {
                        lsns.push(log.log_commit(*tx, path).expect("append commit").expect("logged"));
                    }
                }
                let before = log.syncs_for_test();
                let durable = log.append.lock().durable_lsn;
                log.fail_sync_at.store(before + barrier, std::sync::atomic::Ordering::Release);
                let start = std::sync::Barrier::new(16);
                std::thread::scope(|scope| {
                    for lsn in &lsns {
                        scope.spawn(|| {
                            start.wait();
                            assert!(log.wait(*lsn).is_err());
                        });
                    }
                });
                assert_eq!(log.append.lock().durable_lsn, durable);
                assert!(log.wait(lsns[0]).is_err());
                assert_eq!(log.syncs_for_test(), before + barrier);

                // A failed extent sync may leave a readable update in the page cache.
                // Decode the visible image and simulate losing that last slot on power loss.
                let seq = log.segments_for_test()[0];
                let mut bytes = std::fs::read(log.dir_path.join(segment_name(seq))).expect("segment image");
                let check = |bytes: &[u8], advanced: bool| {
                    let mut index = ReplayIndex::default();
                    for record in read_segment(bytes, seq).expect("decode extent").records {
                        index.apply(record).expect("apply record");
                    }
                    let live: std::collections::BTreeMap<_, _> = index
                        .into_live()
                        .map(|(intent, committed)| ((intent.transaction, intent.object_dir), committed))
                        .collect();
                    assert_eq!(live.len(), if publish || advanced { 16 } else { 0 });
                    for key in &keys {
                        assert_eq!(live.get(key).copied(), (publish || advanced).then_some(publish && advanced));
                    }
                };
                check(&bytes, barrier == 2);
                if barrier == 2 {
                    bytes[EXTENT_OFFSETS[usize::from(publish)] + EXTENT_LEN - 1] ^= 1;
                    check(&bytes, false);
                }
            }
        }
    }

    #[test]
    fn delete_log_initial_extent_survives_an_interrupted_first_batch() {
        let temp = tempfile::tempdir().expect("log directory");
        let seq = 7;
        let segment = create_segment(temp.path(), seq, HEADER_LEN + 4096).expect("publish new segment");
        let path = temp.path().join(segment_name(seq));
        let mut bytes = std::fs::read(&path).expect("read published segment");
        let empty = read_segment(&bytes, seq).expect("read durable empty extent");
        assert!(!empty.sealed && !empty.occupied);
        assert!(empty.records.is_empty());

        let slot = usize::from(segment.next_extent_slot.load(std::sync::atomic::Ordering::Relaxed));
        let tx = Uuid::new_v4();
        let route = Path::new("bucket/a");
        let record = frame(seq, encode_marker(KIND_COMMIT, tx, route));
        let end = HEADER_LEN as usize + record.len();
        bytes[HEADER_LEN as usize..end].copy_from_slice(&record);

        let first_update = EXTENT_OFFSETS[slot];
        bytes[first_update..first_update + EXTENT_LEN].copy_from_slice(&segment_extent(seq, end as u64, false));
        bytes[first_update + EXTENT_LEN - 1] ^= 1;
        let recovered = read_segment(&bytes, seq).expect("the other slot still has a durable empty extent");
        assert!(!recovered.sealed && !recovered.occupied);
        assert!(recovered.records.is_empty());

        let other_slot = EXTENT_OFFSETS[1 - slot];
        bytes[other_slot + EXTENT_LEN - 1] ^= 1;
        std::fs::write(&path, bytes).expect("persist both damaged slots");
        assert_eq!(
            replay(temp.path(), temp.path())
                .expect_err("the segment cannot be treated as empty")
                .kind(),
            ErrorKind::InvalidData
        );
        assert!(path.exists(), "a failed replay keeps the damaged log for recovery");
    }

    #[test]
    fn delete_log_rejects_damage_at_the_end_of_an_acknowledged_batch() {
        let tx = Uuid::new_v4();
        let route = Path::new("bucket/a");
        let start = HEADER_LEN as usize;
        let first = frame(7, encode_marker(KIND_COMMIT, tx, route));
        let second = frame(7, encode_marker(KIND_HANDOVER, tx, route));
        let mut bytes = vec![0; start];
        bytes[..28].copy_from_slice(&segment_header(7));
        bytes.extend_from_slice(&first);
        bytes.extend_from_slice(&second);
        let end = bytes.len();
        let first_slot = EXTENT_OFFSETS[0];
        let second_slot = EXTENT_OFFSETS[1];
        bytes[first_slot..first_slot + EXTENT_LEN].copy_from_slice(&segment_extent(7, (start + first.len()) as u64, false));
        bytes[second_slot..second_slot + EXTENT_LEN].copy_from_slice(&segment_extent(7, end as u64, false));
        assert_eq!(read_segment(&bytes, 7).expect("active segment").records.len(), 2);
        bytes[end - 1] ^= 1;
        assert!(read_segment(&bytes, 7).is_err(), "the active extent includes the damaged final frame");
        bytes[second_slot + EXTENT_LEN - 1] ^= 1;
        assert_eq!(read_segment(&bytes, 7).expect("interrupted extent update").records.len(), 1);
    }

    #[test]
    fn delete_log_replay_reads_only_the_durable_prefix() {
        let temp = tempfile::tempdir().expect("log directory");
        let seq = 1;
        let len = 1 << 20;
        create_segment(temp.path(), seq, len).expect("create a preallocated segment");
        let mut bytes = std::fs::read(temp.path().join(segment_name(seq))).expect("read segment fixture");
        assert_eq!(bytes.len() as u64, len);
        let mut empty = std::io::Cursor::new(bytes.as_slice());
        let segment = read_segment_contents(&mut empty, len, seq).expect("read empty reserve");
        assert!(segment.frames.is_empty());
        assert!(!segment.sealed);
        assert_eq!(empty.position(), HEADER_LEN);

        let record = frame(seq, encode_marker(KIND_COMMIT, Uuid::new_v4(), Path::new("bucket/key")));
        let end = HEADER_LEN as usize + record.len();
        bytes[HEADER_LEN as usize..end].copy_from_slice(&record);
        bytes[EXTENT_OFFSETS[0]..EXTENT_OFFSETS[0] + EXTENT_LEN].copy_from_slice(&segment_extent(seq, end as u64, false));
        let mut written = std::io::Cursor::new(bytes);
        let segment = read_segment_contents(&mut written, len, seq).expect("read durable record");
        assert_eq!(segment.frames, record);
        assert_eq!(written.position(), end as u64);
    }

    #[test]
    fn delete_log_replay_discards_superseded_and_handed_over_intents() {
        let mut index = ReplayIndex::default();
        let object = Path::new("bucket/key");
        let sibling = Path::new("bucket/sibling");
        let older = (Uuid::new_v4(), object.to_path_buf());
        let newer = (Uuid::new_v4(), object.to_path_buf());
        let other = (Uuid::new_v4(), sibling.to_path_buf());
        let record = |key: &TxKey| {
            Record::Intent(OwnedIntent {
                transaction: key.0,
                bucket_dir: PathBuf::from("bucket"),
                object_dir: key.1.clone(),
                data_dir: None,
                prepared: b"prepared".to_vec(),
                original: b"original".to_vec(),
                target: None,
            })
        };

        // A COMMIT can remain after its INTENT segment was retired.
        index.apply(Record::Commit(older.clone())).expect("orphan marker");
        assert!(index.txs.is_empty());
        index.apply(record(&older)).expect("older intent");
        index.apply(record(&other)).expect("unrelated intent");
        index.apply(Record::Commit(other.clone())).expect("unrelated commit");
        index.apply(record(&newer)).expect("newer intent");
        assert!(matches!(index.txs.get(&older), Some(ReplayTx::Superseded)));
        assert_eq!(
            index.apply(record(&older)).expect_err("still live on disk").kind(),
            ErrorKind::InvalidData
        );

        index.apply(Record::Handover(newer.clone())).expect("handover newest intent");
        assert!(matches!(index.txs.get(&newer), Some(ReplayTx::HandedOver)));
        assert!(!index.latest.contains_key(object));
        assert!(matches!(index.txs.get(&older), Some(ReplayTx::Superseded)));
        index.apply(record(&newer)).expect("transaction reused after handover");
        assert_eq!(
            index
                .into_live()
                .map(|(intent, committed)| (intent.transaction, committed))
                .collect::<Vec<_>>(),
            vec![(other.0, true), (newer.0, false)]
        );
    }

    #[test]
    fn delete_log_intent_must_fit_an_empty_segment() {
        let temp = tempfile::tempdir().expect("root");
        let segment_len = HEADER_LEN + 512;
        let log = DeleteLog::open_with(temp.path(), true, segment_len, Duration::ZERO, None)
            .expect("open")
            .expect("enabled");
        let object = Path::new("bucket/a");
        let lock = os::lookup_metadata_mutation_lock(&temp.path().join(object));
        let transaction = Uuid::new_v4();

        // This fixture has 49 bytes of intent fields plus a 24-byte frame header.
        let reservation = 2 * encode_marker(KIND_COMMIT, transaction, object).0.len();
        let original_limit = 439 - reservation;
        let original = vec![7; original_limit + 1];
        let oversized = intent_for(transaction, object, b"p", &original);
        assert!(log.log_intent(&oversized, &lock).expect("legacy fallback").is_none());
        assert_eq!(log.state(transaction, object), None);
        assert_eq!(log.append.lock().active_end, HEADER_LEN);
        assert_eq!(log.syncs_for_test(), 0);

        let exact = intent_for(transaction, object, b"p", &original[..original_limit]);
        let lsn = log
            .log_intent(&exact, &lock)
            .expect("append")
            .expect("exact fit with reserved markers");
        assert_eq!(log.append.lock().active_end + reservation as u64, segment_len);
        log.wait(lsn).expect("the admitted record becomes durable");
    }

    #[test]
    fn delete_log_reserves_terminal_records_before_admitting_more_intents() {
        let temp = tempfile::tempdir().expect("root");
        let capacity = 4096;
        let log = DeleteLog::open_with(temp.path(), true, HEADER_LEN + capacity as u64, Duration::ZERO, None)
            .expect("open")
            .expect("enabled");
        let object = Path::new("bucket/a");
        let lock = os::lookup_metadata_mutation_lock(&temp.path().join(object));
        let first = Uuid::new_v4();
        let original = b"original";
        let empty = intent_for(first, object, b"", original);
        let intent_len = encode_intent(&empty, MAX_RECORD_PAYLOAD).expect("bounded intent").0.len();
        let marker_len = encode_marker(KIND_COMMIT, first, object).0.len();
        let prepared = vec![0; capacity - intent_len - 2 * marker_len];
        let lsn = log
            .log_intent(&intent_for(first, object, &prepared, original), &lock)
            .expect("append")
            .expect("admitted");
        log.wait(lsn).expect("durable intent");

        // The next INTENT fits in a fresh segment only if we disregard the
        // outstanding completion records of the first transaction.
        let next = intent_for(Uuid::new_v4(), object, &prepared, original);
        assert!(log.log_intent(&next, &lock).expect("admission").is_none());
        let (initial_segment, _spare) = {
            let mut append = log.append.lock();
            (append.active.seq, append.spare.take())
        };
        let commit = log.log_commit(first, object).expect("commit append").expect("commit");
        log.wait(commit).expect("commit durable");
        log.handover(first, object).expect("handover without a new segment");
        assert_eq!(log.state(first, object), None);
        assert_eq!(log.registry.lock().reserved_bytes, 0);
        let append = log.append.lock();
        assert_eq!(append.active.seq, initial_segment);
        assert_eq!(append.active_end, HEADER_LEN + capacity as u64);
    }

    #[test]
    fn delete_log_uses_admitted_path_bytes_for_batch_markers() {
        let temp = tempfile::tempdir().expect("root");
        let log = DeleteLog::open_with(temp.path(), true, HEADER_LEN + 4096, Duration::ZERO, None)
            .expect("open")
            .expect("enabled");
        let transaction = Uuid::new_v4();
        let first = Path::new("bucket/a");
        let second = Path::new("bucket/b");
        for object in [first, second] {
            let lock = os::lookup_metadata_mutation_lock(&temp.path().join(object));
            let lsn = log
                .log_intent(&intent_for(transaction, object, b"prepared", b"original"), &lock)
                .expect("append")
                .expect("admitted");
            log.wait(lsn).expect("durable intent");
        }

        let first_alias = Path::new("bucket//a");
        let second_alias = Path::new("bucket//b");
        assert_eq!(log.state(transaction, first_alias), Some(false));
        let lsn = log
            .log_commit(transaction, first_alias)
            .expect("commit")
            .expect("admitted first key");
        log.wait(lsn).expect("durable commit");
        log.cancel_unpublished(transaction, second_alias)
            .expect("hand over only the second key");
        assert_eq!(log.state(transaction, first), Some(true));
        assert_eq!(log.state(transaction, second), None);

        let seq = log.append.lock().active.seq;
        let bytes = std::fs::read(log.dir_path.join(segment_name(seq))).expect("read log");
        let segment = read_segment(&bytes, seq).expect("decode durable prefix");
        let [
            Record::Intent(_),
            Record::Intent(_),
            Record::Commit(committed),
            Record::Handover(handed_over),
        ] = segment.records.as_slice()
        else {
            panic!("expected two intents and their separate terminal records");
        };
        assert_eq!((committed.0, handed_over.0), (transaction, transaction));
        assert_eq!(committed.1.as_os_str(), first.as_os_str());
        assert_eq!(handed_over.1.as_os_str(), second.as_os_str());
    }

    #[test]
    fn delete_log_reuses_a_pending_handover_record() {
        let temp = tempfile::tempdir().expect("root");
        let log = DeleteLog::open_with(temp.path(), true, HEADER_LEN + 4096, Duration::ZERO, None)
            .expect("open")
            .expect("enabled");
        let object = Path::new("bucket/a");
        let lock = os::lookup_metadata_mutation_lock(&temp.path().join(object));
        let transaction = Uuid::new_v4();
        let lsn = log
            .log_intent(&intent_for(transaction, object, b"prepared", b"original"), &lock)
            .expect("append")
            .expect("admitted");
        log.wait(lsn).expect("durable intent");

        let key = LiveTxKey(transaction, object);
        {
            let mut registry = log.registry.lock();
            let mut append = log.append.lock();
            let first = log.append_handover(&mut registry, &mut append, &key).expect("first handover");
            let second = log
                .append_handover(&mut registry, &mut append, &key)
                .expect("second handover");
            assert_eq!(first, second);
            assert_eq!(append.pending_records, 1);
            assert_eq!(registry.reserved_bytes, 0);
        }
        assert!(log.log_commit(transaction, object).expect("commit").is_none());
        log.cancel_unpublished(transaction, object).expect("wait for cancellation");
        assert_eq!(log.state(transaction, object), None);
        assert!(log.registry.lock().txs.is_empty());
    }

    #[test]
    fn delete_log_replenishes_the_spare_without_waiting_for_checkpoint() {
        let temp = tempfile::tempdir().expect("root");
        let log = DeleteLog::open_with(temp.path(), true, HEADER_LEN + 4096, Duration::ZERO, Some(Duration::from_secs(60)))
            .expect("open")
            .expect("enabled");
        let object = Path::new("bucket/a");
        let lock = os::lookup_metadata_mutation_lock(&temp.path().join(object));
        let body = vec![7u8; 2200];
        let first = Uuid::new_v4();
        let lsn = log
            .log_intent(&intent_for(first, object, &body, b"original"), &lock)
            .expect("first append")
            .expect("first admitted");
        log.wait(lsn).expect("durable intent");
        let lsn = log.log_commit(first, object).expect("commit").expect("committed");
        log.wait(lsn).expect("durable commit");
        log.finish(first, object);

        let next = Uuid::new_v4();
        let lsn = log
            .log_intent(&intent_for(next, object, &body, b"original"), &lock)
            .expect("append after rotation")
            .expect("admitted");
        log.wait(lsn).expect("durable on successor");

        let mut append = log.append.lock();
        let deadline = Instant::now() + Duration::from_secs(5);
        while append.spare.is_none() {
            assert!(
                !log.spare_ready.wait_until(&mut append, deadline).timed_out() || append.spare.is_some(),
                "rotation must wake the worker before its periodic checkpoint"
            );
        }
        assert_eq!(append.active.seq, 2);
        assert_eq!(append.spare.as_ref().map(|spare| spare.seq), Some(3));
        drop(append);
        assert!(log.segments_for_test().contains(&1), "prefill must leave retirement to the checkpoint");
    }

    #[test]
    fn delete_log_backpressure_keeps_admitted_commit_possible() {
        let temp = tempfile::tempdir().expect("root");
        let log = DeleteLog::open_with(temp.path(), true, HEADER_LEN + 4096, Duration::ZERO, None)
            .expect("open")
            .expect("enabled");
        let object = Path::new("bucket/a");
        let lock = os::lookup_metadata_mutation_lock(&temp.path().join(object));
        let body = vec![7u8; 1500];
        let first = Uuid::new_v4();
        let lsn = log
            .log_intent(&intent_for(first, object, &body, b"original"), &lock)
            .expect("first append")
            .expect("first logged");
        log.wait(lsn).expect("first durable");
        let mut denied = false;
        for _ in 0..4 * MAX_RETAINED_SEALED_SEGMENTS {
            log.checkpoint_for_test();
            match log
                .log_intent(&intent_for(Uuid::new_v4(), object, &body, b"original"), &lock)
                .expect("append")
            {
                Some(lsn) => log.wait(lsn).expect("durable"),
                None => {
                    denied = true;
                    break;
                }
            }
        }
        assert!(denied, "a live transaction pins the retained segments");
        assert_eq!(log.append.lock().sealed.len(), MAX_RETAINED_SEALED_SEGMENTS);
        let commit = log.log_commit(first, object).expect("commit").expect("admitted commit");
        log.wait(commit).expect("durable commit");
        assert_eq!(log.state(first, object), Some(true));
    }

    #[test]
    fn delete_log_retries_the_same_spare_after_directory_sync_failure() {
        let temp = tempfile::tempdir().expect("root");
        let log = DeleteLog::open_with(temp.path(), true, HEADER_LEN + 4096, Duration::ZERO, None)
            .expect("open")
            .expect("enabled");
        let object = Path::new("bucket/a");
        let lock = os::lookup_metadata_mutation_lock(&temp.path().join(object));
        for _ in 0..2 {
            let transaction = Uuid::new_v4();
            let lsn = log
                .log_intent(&intent_for(transaction, object, &[7; 2200], b"original"), &lock)
                .expect("append")
                .expect("admitted");
            log.wait(lsn).expect("durable intent");
        }
        assert_eq!(log.append.lock().active.seq, 2);

        for _ in 0..3 {
            os::fail_next_dir_fsync_for_test(&log.dir_path, ErrorKind::Other);
            log.prepare_spare();
            assert!(log.append.lock().spare.is_none(), "rotation cannot see a spare before directory sync");
            assert_eq!(log.segments_for_test(), [1, 2, 3]);
        }
        log.prepare_spare();
        assert_eq!(log.append.lock().spare.as_ref().map(|spare| spare.seq), Some(3));
        assert_eq!(log.segments_for_test(), [1, 2, 3]);
    }

    #[test]
    fn delete_log_rotates_and_drops_only_segments_without_live_transactions() {
        let temp = tempfile::tempdir().expect("root");
        let segment_len = HEADER_LEN + 4096;
        let log = DeleteLog::open_with(temp.path(), true, segment_len, Duration::ZERO, None)
            .expect("open")
            .expect("enabled");
        let lock = os::lookup_metadata_mutation_lock(&temp.path().join("bucket/a"));
        let body = vec![7u8; 1500];
        let live = Uuid::new_v4();
        let lsn = log
            .log_intent(&intent_for(live, Path::new("bucket/a"), &body, b"o"), &lock)
            .expect("append")
            .expect("logged");
        log.wait(lsn).expect("durable");
        let first = log.segments_for_test()[0];
        for _ in 0..6 {
            log.checkpoint_for_test();
            let tx = Uuid::new_v4();
            let lsn = log
                .log_intent(&intent_for(tx, Path::new("bucket/a"), &body, b"o"), &lock)
                .expect("append")
                .expect("logged");
            log.wait(lsn).expect("durable");
            log.finish(tx, Path::new("bucket/a"));
        }
        log.checkpoint_for_test();
        assert!(log.segments_for_test().contains(&first), "a live INTENT keeps its segment");
        log.handover(live, Path::new("bucket/a")).expect("handover");
        log.checkpoint_for_test();
        let segments = log.segments_for_test();
        assert!(!segments.contains(&first), "segments: {segments:?}");
        assert!(log.state(live, Path::new("bucket/a")).is_none());
    }
}
