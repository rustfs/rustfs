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

//! Crash-safe Zonal Quorum Commit Log (WAL + CRC32C framing + fsync + parent-dir sync +
//! atomic snapshots + torn-tail recovery + linearizable read-index barrier).
//!
//! Enforces Invariant I-04:
//! - Every acknowledged mutation is durably appended to the WAL with `sync_data()` (and
//!   parent directory `sync_all()` on file creation/snapshot swap) BEFORE applying and returning.
//! - In `MultiNodeQuorum` mode, a majority of voting AZ peers must durably persist the
//!   `(term, index)` entry before commit succeeds; a partitioned minority MUST reject writes
//!   and linearizable reads (never silently commit locally).
//! - In `SingleNodeFunctional` mode (explicitly for `1x1` / `1x4` single-node clusters),
//!   single-replica durability is active and flagged `quorum_fault_tolerant = false`.

use crate::ExpressError;
use crc_fast::CrcAlgorithm;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tracing::{info, warn};

const WAL_MAGIC: &[u8; 4] = b"RXWL";
const WAL_HEADER_LEN: usize = 4 + 4 + 8 + 8 + 4; // magic(4) + len(4) + term(8) + index(8) + crc32c(4)
const SNAP_MAGIC: &[u8; 4] = b"RXSN";

/// Consensus durability & replication topology mode for a zonal group.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ZonalConsensusMode {
    /// Explicit single-node functional mode (`1x1`, `1x4`). Crash-safe locally; no node fault tolerance.
    SingleNodeFunctional,
    /// Multi-node zonal quorum consensus (`>= 3` voting nodes in the same AZ).
    MultiNodeQuorum {
        node_id: String,
        voting_peers: Vec<String>,
    },
}

impl ZonalConsensusMode {
    #[must_use]
    pub fn quorum_size(&self) -> usize {
        match self {
            Self::SingleNodeFunctional => 1,
            Self::MultiNodeQuorum { voting_peers, .. } => (voting_peers.len() / 2) + 1,
        }
    }

    #[must_use]
    pub fn is_fault_tolerant(&self) -> bool {
        match self {
            Self::SingleNodeFunctional => false,
            Self::MultiNodeQuorum { voting_peers, .. } => voting_peers.len() >= 3,
        }
    }
}

/// One replicated zonal commit log record.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogRecord {
    pub term: u64,
    pub index: u64,
    pub payload: Vec<u8>,
}

/// Snapshot metadata + serialized state machine bytes.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ZonalSnapshot {
    pub last_included_term: u64,
    pub last_included_index: u64,
    pub state_bytes: Vec<u8>,
}

/// Synchronous/async peer replication transport hook implemented by cluster RPC layer
/// (and mockable in unit/DST/fault tests).
pub trait PeerReplicator: Send + Sync {
    /// Replicate `record` to voting peers; return number of peers (excluding self) that durably persisted it.
    fn replicate_entry(&self, record: &LogRecord) -> Result<usize, ExpressError>;
    /// Confirm leader lease / read-index freshness with a quorum of peers before linearizable read.
    fn confirm_read_quorum(&self, term: u64, commit_index: u64) -> Result<usize, ExpressError>;
}

/// Local no-op replicator for single-node functional mode.
pub struct LocalOnlyReplicator;

impl PeerReplicator for LocalOnlyReplicator {
    fn replicate_entry(&self, _record: &LogRecord) -> Result<usize, ExpressError> {
        Ok(0)
    }

    fn confirm_read_quorum(&self, _term: u64, _commit_index: u64) -> Result<usize, ExpressError> {
        Ok(0)
    }
}

/// Recovery report returned when opening a zonal commit log from disk.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct RecoveryReport {
    pub snapshot_index: u64,
    pub replayed_records: u64,
    pub last_index: u64,
    pub last_term: u64,
    pub truncated_torn_tail_bytes: u64,
}

struct WalInner {
    dir: PathBuf,
    wal_path: PathBuf,
    snap_path: PathBuf,
    file: Option<File>,
    term: u64,
    last_index: u64,
    commit_index: u64,
    snapshot_index: u64,
    snapshot_term: u64,
    in_memory_log: Vec<LogRecord>,
}

/// Crash-safe Zonal Commit Log persisting WAL + snapshots with CRC32C verification.
pub struct ZonalCommitLog {
    mode: ZonalConsensusMode,
    replicator: Arc<dyn PeerReplicator>,
    inner: Mutex<WalInner>,
}

impl ZonalCommitLog {
    /// Open or initialize a persistent zonal commit log in `dir`.
    /// Automatically detects & truncates torn/corrupt tail records on crash recovery.
    pub fn open(
        dir: impl AsRef<Path>,
        mode: ZonalConsensusMode,
        replicator: Arc<dyn PeerReplicator>,
    ) -> Result<(Self, Option<ZonalSnapshot>, Vec<LogRecord>, RecoveryReport), ExpressError> {
        let dir = dir.as_ref().to_path_buf();
        fs::create_dir_all(&dir)
            .map_err(|e| ExpressError::InternalError(format!("Failed to create zonal WAL dir: {e}")))?;

        let wal_path = dir.join("zonal_commit.wal");
        let snap_path = dir.join("zonal_snapshot.bin");

        let mut report = RecoveryReport::default();
        let snapshot = if snap_path.exists() {
            let snap = read_verified_snapshot(&snap_path)?;
            report.snapshot_index = snap.last_included_index;
            report.last_index = snap.last_included_index;
            report.last_term = snap.last_included_term;
            Some(snap)
        } else {
            None
        };

        let mut replayed = Vec::new();
        let mut last_index = report.snapshot_index;
        let mut last_term = report.last_term.max(1);

        if wal_path.exists() {
            let (records, valid_len, total_len) = scan_wal_records(&wal_path)?;
            if valid_len < total_len {
                let torn = total_len - valid_len;
                warn!(
                    path = %wal_path.display(),
                    torn_bytes = torn,
                    "Truncating torn/corrupt zonal WAL tail during recovery"
                );
                let file = OpenOptions::new()
                    .write(true)
                    .open(&wal_path)
                    .map_err(|e| ExpressError::InternalError(format!("WAL truncate open failed: {e}")))?;
                file.set_len(valid_len)
                    .map_err(|e| ExpressError::InternalError(format!("WAL truncate failed: {e}")))?;
                file.sync_all()
                    .map_err(|e| ExpressError::InternalError(format!("WAL truncate fsync failed: {e}")))?;
                report.truncated_torn_tail_bytes = torn;
            }
            for rec in records {
                if rec.index > report.snapshot_index {
                    last_index = rec.index;
                    last_term = last_term.max(rec.term);
                    replayed.push(rec);
                }
            }
        }

        let created = !wal_path.exists();
        let mut file = OpenOptions::new()
            .create(true)
            .read(true)
            .append(true)
            .open(&wal_path)
            .map_err(|e| ExpressError::InternalError(format!("WAL open failed: {e}")))?;
        file.seek(SeekFrom::End(0))
            .map_err(|e| ExpressError::InternalError(format!("WAL seek failed: {e}")))?;
        if created {
            file.sync_all()
                .map_err(|e| ExpressError::InternalError(format!("WAL initial sync failed: {e}")))?;
            sync_parent_dir(&dir)?;
        }

        report.replayed_records = replayed.len() as u64;
        report.last_index = last_index;
        report.last_term = last_term;

        info!(
            dir = %dir.display(),
            snapshot_index = report.snapshot_index,
            replayed = report.replayed_records,
            last_index = report.last_index,
            truncated_torn_bytes = report.truncated_torn_tail_bytes,
            "Opened zonal commit log"
        );

        let log = Self {
            mode,
            replicator,
            inner: Mutex::new(WalInner {
                dir,
                wal_path,
                snap_path,
                file: Some(file),
                term: last_term,
                last_index,
                commit_index: last_index,
                snapshot_index: report.snapshot_index,
                snapshot_term: report.last_term,
                in_memory_log: Vec::new(),
            }),
        };
        Ok((log, snapshot, replayed, report))
    }

    /// Create an ephemeral in-memory commit log (used in pure unit tests).
    #[must_use]
    pub fn in_memory(mode: ZonalConsensusMode, replicator: Arc<dyn PeerReplicator>) -> Self {
        Self {
            mode,
            replicator,
            inner: Mutex::new(WalInner {
                dir: PathBuf::new(),
                wal_path: PathBuf::new(),
                snap_path: PathBuf::new(),
                file: None,
                term: 1,
                last_index: 0,
                commit_index: 0,
                snapshot_index: 0,
                snapshot_term: 0,
                in_memory_log: Vec::new(),
            }),
        }
    }

    /// Return current consensus mode.
    #[must_use]
    pub fn mode(&self) -> &ZonalConsensusMode {
        &self.mode
    }

    /// Return current durable commit index.
    #[must_use]
    pub fn commit_index(&self) -> u64 {
        self.inner.lock().commit_index
    }

    /// Advance local log watermarks to at least `target_index` after synchronizing state
    /// from an external cluster-authoritative store (e.g., ECStore quorum metadata),
    /// ensuring subsequent proposals always receive strictly monotonic cluster-wide indices.
    pub fn sync_index(&self, target_index: u64) {
        let mut inner = self.inner.lock();
        if target_index > inner.last_index {
            inner.last_index = target_index;
        }
        if target_index > inner.commit_index {
            inner.commit_index = target_index;
        }
    }

    /// Return current Raft term.
    #[must_use]
    pub fn current_term(&self) -> u64 {
        self.inner.lock().term
    }

    /// Advance term (e.g., on leader election / fencing stale leaders).
    pub fn advance_term(&self, new_term: u64) -> Result<u64, ExpressError> {
        let mut inner = self.inner.lock();
        if new_term < inner.term {
            return Err(ExpressError::ServiceUnavailable(format!(
                "Stale leader term {new_term} < current term {}",
                inner.term
            )));
        }
        inner.term = new_term;
        Ok(inner.term)
    }

    /// Linearizable read-index barrier: confirms quorum freshness in multi-node mode before
    /// allowing linearizable reads, returning the authoritative committed index.
    pub fn read_barrier(&self) -> Result<u64, ExpressError> {
        let (term, commit_idx) = {
            let inner = self.inner.lock();
            (inner.term, inner.commit_index)
        };
        let required_remote = self.mode.quorum_size().saturating_sub(1);
        if required_remote > 0 {
            let acked = self.replicator.confirm_read_quorum(term, commit_idx)?;
            if acked < required_remote {
                return Err(ExpressError::ServiceUnavailable(format!(
                    "Zonal consensus lost read quorum (acked {} + self < quorum {})",
                    acked,
                    self.mode.quorum_size()
                )));
            }
        }
        Ok(commit_idx)
    }

    /// Append a command to the zonal commit log, fsync locally, replicate to AZ quorum,
    /// and advance `commit_index` ONLY when quorum is achieved.
    pub fn propose(&self, payload: Vec<u8>) -> Result<LogRecord, ExpressError> {
        let required_remote = self.mode.quorum_size().saturating_sub(1);
        let mut inner = self.inner.lock();
        let next_index = inner.last_index.saturating_add(1);
        let record = LogRecord {
            term: inner.term,
            index: next_index,
            payload,
        };

        // Step 1: Replicate to voting peers BEFORE committing if multi-node quorum required.
        // We check quorum first so a partitioned minority does NOT advance local commit_index!
        if required_remote > 0 {
            let acked = self.replicator.replicate_entry(&record)?;
            if acked < required_remote {
                return Err(ExpressError::ServiceUnavailable(format!(
                    "Zonal consensus lost write quorum (acked {} + self < quorum {})",
                    acked,
                    self.mode.quorum_size()
                )));
            }
        }

        // Step 2: Durably persist record to local WAL with CRC32C + fsync.
        if let Some(ref mut file) = inner.file {
            let encoded = encode_wal_record(&record)?;
            file.write_all(&encoded)
                .map_err(|e| ExpressError::InternalError(format!("WAL write failed: {e}")))?;
            file.sync_data()
                .map_err(|e| ExpressError::InternalError(format!("WAL fsync failed: {e}")))?;
        } else {
            inner.in_memory_log.push(record.clone());
        }

        inner.last_index = next_index;
        inner.commit_index = next_index;
        Ok(record)
    }

    /// Accept a replicated entry from the zonal leader on a follower node.
    /// Enforces monotonic term and strict log continuity (`record.index == last_index + 1`),
    /// advancing `last_index` WITHOUT advancing `commit_index` until `advance_commit_index` is called.
    pub fn append_replicated_entry(&self, record: &LogRecord) -> Result<(), ExpressError> {
        let mut inner = self.inner.lock();
        if record.term < inner.term {
            return Err(ExpressError::ServiceUnavailable(format!(
                "Rejected stale leader append: term {} < {}",
                record.term, inner.term
            )));
        }
        if record.index <= inner.commit_index {
            return Ok(());
        }
        if record.index != inner.last_index.saturating_add(1) {
            return Err(ExpressError::ServiceUnavailable(format!(
                "Log gap rejected on follower: got index {}, expected {}",
                record.index,
                inner.last_index.saturating_add(1)
            )));
        }
        if let Some(ref mut file) = inner.file {
            let encoded = encode_wal_record(record)?;
            file.write_all(&encoded)
                .map_err(|e| ExpressError::InternalError(format!("Follower WAL write failed: {e}")))?;
            file.sync_data()
                .map_err(|e| ExpressError::InternalError(format!("Follower WAL fsync failed: {e}")))?;
        } else {
            inner.in_memory_log.push(record.clone());
        }
        inner.term = record.term;
        inner.last_index = record.index;
        Ok(())
    }

    /// Advance a follower's `commit_index` once the leader confirms quorum commitment.
    pub fn advance_commit_index(&self, leader_commit: u64) {
        let mut inner = self.inner.lock();
        let bounded = leader_commit.min(inner.last_index);
        if bounded > inner.commit_index {
            inner.commit_index = bounded;
        }
    }

    /// Write an atomic CRC32C-verified snapshot (write temp -> fsync -> atomic rename -> parent dir fsync)
    /// and compact the WAL safely.
    pub fn write_snapshot(&self, state_bytes: Vec<u8>) -> Result<u64, ExpressError> {
        let mut inner = self.inner.lock();
        let snap_index = inner.commit_index;
        let snap_term = inner.term;
        if inner.file.is_none() {
            inner.snapshot_index = snap_index;
            inner.snapshot_term = snap_term;
            inner.in_memory_log.clear();
            return Ok(snap_index);
        }

        let tmp_path = inner.dir.join(format!("zonal_snapshot.bin.tmp.{snap_index}"));
        let encoded = encode_snapshot(&ZonalSnapshot {
            last_included_term: snap_term,
            last_included_index: snap_index,
            state_bytes,
        })?;
        {
            let mut tmp = OpenOptions::new()
                .create(true)
                .truncate(true)
                .write(true)
                .open(&tmp_path)
                .map_err(|e| ExpressError::InternalError(format!("Snapshot temp create failed: {e}")))?;
            tmp.write_all(&encoded)
                .map_err(|e| ExpressError::InternalError(format!("Snapshot write failed: {e}")))?;
            tmp.sync_all()
                .map_err(|e| ExpressError::InternalError(format!("Snapshot fsync failed: {e}")))?;
        }
        fs::rename(&tmp_path, &inner.snap_path)
            .map_err(|e| ExpressError::InternalError(format!("Snapshot atomic rename failed: {e}")))?;
        sync_parent_dir(&inner.dir)?;

        // Rotate WAL atomically after snapshot is durably visible
        inner.file = None;
        let wal_tmp = inner.dir.join(format!("zonal_commit.wal.tmp.{snap_index}"));
        {
            let f = OpenOptions::new()
                .create(true)
                .truncate(true)
                .write(true)
                .open(&wal_tmp)
                .map_err(|e| ExpressError::InternalError(format!("WAL rotate create failed: {e}")))?;
            f.sync_all()
                .map_err(|e| ExpressError::InternalError(format!("WAL rotate fsync failed: {e}")))?;
        }
        fs::rename(&wal_tmp, &inner.wal_path)
            .map_err(|e| ExpressError::InternalError(format!("WAL rotate rename failed: {e}")))?;
        sync_parent_dir(&inner.dir)?;

        let new_file = OpenOptions::new()
            .create(true)
            .read(true)
            .append(true)
            .open(&inner.wal_path)
            .map_err(|e| ExpressError::InternalError(format!("WAL reopen failed: {e}")))?;
        inner.file = Some(new_file);
        inner.snapshot_index = snap_index;
        inner.snapshot_term = snap_term;
        Ok(snap_index)
    }
}

fn encode_wal_record(rec: &LogRecord) -> Result<Vec<u8>, ExpressError> {
    let payload_len = u32::try_from(rec.payload.len())
        .map_err(|_| ExpressError::InternalError("WAL record payload exceeds u32".into()))?;
    let mut header = Vec::with_capacity(WAL_HEADER_LEN + rec.payload.len());
    header.extend_from_slice(WAL_MAGIC);
    header.extend_from_slice(&payload_len.to_be_bytes());
    header.extend_from_slice(&rec.term.to_be_bytes());
    header.extend_from_slice(&rec.index.to_be_bytes());

    let mut crc_input = Vec::with_capacity(20 + rec.payload.len());
    crc_input.extend_from_slice(&payload_len.to_be_bytes());
    crc_input.extend_from_slice(&rec.term.to_be_bytes());
    crc_input.extend_from_slice(&rec.index.to_be_bytes());
    crc_input.extend_from_slice(&rec.payload);
    let crc = crc_fast::checksum(CrcAlgorithm::Crc32Iscsi, &crc_input) as u32;

    header.extend_from_slice(&crc.to_be_bytes());
    header.extend_from_slice(&rec.payload);
    Ok(header)
}

fn scan_wal_records(path: &Path) -> Result<(Vec<LogRecord>, u64, u64), ExpressError> {
    let mut data = Vec::new();
    let mut f = File::open(path)
        .map_err(|e| ExpressError::InternalError(format!("Failed to open WAL for scan: {e}")))?;
    f.read_to_end(&mut data)
        .map_err(|e| ExpressError::InternalError(format!("Failed to read WAL: {e}")))?;

    let total_len = data.len() as u64;
    let mut offset = 0usize;
    let mut records = Vec::new();
    while offset + WAL_HEADER_LEN <= data.len() {
        if &data[offset..offset + 4] != WAL_MAGIC {
            break;
        }
        let payload_len = u32::from_be_bytes([
            data[offset + 4],
            data[offset + 5],
            data[offset + 6],
            data[offset + 7],
        ]) as usize;
        let term = u64::from_be_bytes(data[offset + 8..offset + 16].try_into().unwrap_or([0; 8]));
        let index = u64::from_be_bytes(data[offset + 16..offset + 24].try_into().unwrap_or([0; 8]));
        let stored_crc = u32::from_be_bytes([
            data[offset + 24],
            data[offset + 25],
            data[offset + 26],
            data[offset + 27],
        ]);
        let end = match offset.checked_add(WAL_HEADER_LEN).and_then(|v| v.checked_add(payload_len)) {
            Some(e) if e <= data.len() => e,
            _ => break, // Torn payload tail
        };
        let payload = &data[offset + WAL_HEADER_LEN..end];
        let mut crc_input = Vec::with_capacity(20 + payload.len());
        crc_input.extend_from_slice(&(payload_len as u32).to_be_bytes());
        crc_input.extend_from_slice(&term.to_be_bytes());
        crc_input.extend_from_slice(&index.to_be_bytes());
        crc_input.extend_from_slice(payload);
        let actual_crc = crc_fast::checksum(CrcAlgorithm::Crc32Iscsi, &crc_input) as u32;
        if actual_crc != stored_crc {
            break; // Corrupt/torn tail record
        }
        records.push(LogRecord {
            term,
            index,
            payload: payload.to_vec(),
        });
        offset = end;
    }
    Ok((records, offset as u64, total_len))
}

fn encode_snapshot(snap: &ZonalSnapshot) -> Result<Vec<u8>, ExpressError> {
    let body = serde_json::to_vec(snap)
        .map_err(|e| ExpressError::InternalError(format!("Snapshot serialize failed: {e}")))?;
    let crc = crc_fast::checksum(CrcAlgorithm::Crc32Iscsi, &body) as u32;
    let mut out = Vec::with_capacity(4 + 4 + body.len());
    out.extend_from_slice(SNAP_MAGIC);
    out.extend_from_slice(&crc.to_be_bytes());
    out.extend_from_slice(&body);
    Ok(out)
}

fn read_verified_snapshot(path: &Path) -> Result<ZonalSnapshot, ExpressError> {
    let data = fs::read(path)
        .map_err(|e| ExpressError::InternalError(format!("Snapshot read failed: {e}")))?;
    if data.len() < 8 || &data[0..4] != SNAP_MAGIC {
        return Err(ExpressError::InternalError("Corrupt zonal snapshot magic".into()));
    }
    let stored_crc = u32::from_be_bytes([data[4], data[5], data[6], data[7]]);
    let body = &data[8..];
    let actual_crc = crc_fast::checksum(CrcAlgorithm::Crc32Iscsi, body) as u32;
    if actual_crc != stored_crc {
        return Err(ExpressError::InternalError("Corrupt zonal snapshot CRC32C mismatch".into()));
    }
    serde_json::from_slice(body)
        .map_err(|e| ExpressError::InternalError(format!("Snapshot deserialize failed: {e}")))
}

fn sync_parent_dir(dir: &Path) -> Result<(), ExpressError> {
    #[cfg(unix)]
    {
        let f = File::open(dir)
            .map_err(|e| ExpressError::InternalError(format!("Open parent dir for fsync failed: {e}")))?;
        f.sync_all()
            .map_err(|e| ExpressError::InternalError(format!("Parent dir fsync failed: {e}")))?;
    }
    let _ = dir;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct MockQuorumReplicator {
        acks: AtomicUsize,
    }
    impl PeerReplicator for MockQuorumReplicator {
        fn replicate_entry(&self, _record: &LogRecord) -> Result<usize, ExpressError> {
            Ok(self.acks.load(Ordering::SeqCst))
        }
        fn confirm_read_quorum(&self, _term: u64, _commit_index: u64) -> Result<usize, ExpressError> {
            Ok(self.acks.load(Ordering::SeqCst))
        }
    }

    #[test]
    fn wal_recovers_committed_records_and_truncates_torn_tail() {
        let dir = tempfile::tempdir().unwrap();
        {
            let (log, snap, replayed, _) =
                ZonalCommitLog::open(dir.path(), ZonalConsensusMode::SingleNodeFunctional, Arc::new(LocalOnlyReplicator))
                    .unwrap();
            assert!(snap.is_none());
            assert!(replayed.is_empty());
            log.propose(b"cmd-1".to_vec()).unwrap();
            log.propose(b"cmd-2".to_vec()).unwrap();
        }
        // Inject torn tail bytes at the end of WAL
        let wal_file = dir.path().join("zonal_commit.wal");
        let mut f = OpenOptions::new().append(true).open(&wal_file).unwrap();
        f.write_all(b"RXWL\x00\x00\x00\x99corrupt-tail").unwrap();
        f.sync_all().unwrap();

        let (log2, _, replayed, report) =
            ZonalCommitLog::open(dir.path(), ZonalConsensusMode::SingleNodeFunctional, Arc::new(LocalOnlyReplicator))
                .unwrap();
        assert_eq!(replayed.len(), 2);
        assert_eq!(replayed[0].payload, b"cmd-1");
        assert_eq!(replayed[1].payload, b"cmd-2");
        assert!(report.truncated_torn_tail_bytes > 0);
        assert_eq!(log2.commit_index(), 2);

        // Snapshot + WAL compaction + reload
        log2.write_snapshot(b"state-at-2".to_vec()).unwrap();
        log2.propose(b"cmd-3".to_vec()).unwrap();
        drop(log2);

        let (_log3, snap3, replayed3, _) =
            ZonalCommitLog::open(dir.path(), ZonalConsensusMode::SingleNodeFunctional, Arc::new(LocalOnlyReplicator))
                .unwrap();
        assert_eq!(snap3.unwrap().last_included_index, 2);
        assert_eq!(replayed3.len(), 1);
        assert_eq!(replayed3[0].payload, b"cmd-3");
    }

    #[test]
    fn minority_partition_cannot_commit_or_serve_linearizable_read() {
        let repl = Arc::new(MockQuorumReplicator {
            acks: AtomicUsize::new(0),
        });
        let mode = ZonalConsensusMode::MultiNodeQuorum {
            node_id: "n1".into(),
            voting_peers: vec!["n1".into(), "n2".into(), "n3".into()],
        };
        let log = ZonalCommitLog::in_memory(mode, repl.clone());
        assert_eq!(log.mode().quorum_size(), 2);
        // 0 remote acks -> minority -> MUST fail!
        assert!(log.propose(b"split-write".to_vec()).is_err());
        assert_eq!(log.commit_index(), 0);
        assert!(log.read_barrier().is_err());

        // 1 remote ack (+ self = 2 >= 2) -> majority -> succeeds!
        repl.acks.store(1, Ordering::SeqCst);
        let rec = log.propose(b"quorum-write".to_vec()).unwrap();
        assert_eq!(rec.index, 1);
        assert_eq!(log.read_barrier().unwrap(), 1);
    }
}
