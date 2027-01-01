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

//! Reader-first support for owner-local MRF checkpoints.
//!
//! Each of two slots has a payload and a commit manifest. The manifest binds
//! the writer identity, persistent sequence, length and whole-payload digest.
//! Replacing the inactive slot must leave the previous committed slot intact.
//! Production publication is deliberately reader-first; reclamation only
//! removes manifest entries after the owning replay path has discharged every
//! responsibility through a newer durable snapshot or a verified repair proof.
//! An unreadable commit path cannot prove that only legacy data exists. This
//! explicit inspection API fails closed and never mutates recovery anchors.
//! The live consumer writes committed checkpoints alongside the scoped and
//! legacy journal mirrors; cleanup remains gated by replay ownership and exact
//! verified repair proof handoff.
//! One surviving committed replica supports process restart recovery only;
//! this reader does not establish a replication quorum or a power-loss policy.

#[cfg(test)]
use super::decode_journal;
use super::{
    MRF_JOURNAL_PATH, MRF_JOURNAL_RECOVERY_DISK_TIMEOUT, MRF_SCOPED_JOURNAL_PATH, distinct_journal_disks,
    journal_disk_io_all_bounded, journal_disk_io_bounded, journal_is_complete,
};
use crate::heal::RUSTFS_META_BUCKET;
use crate::heal::storage_api::owner::{
    EcstoreConditionalFileUpdate, EcstoreDiskAPI, EcstoreDiskBytes, EcstoreDiskError, EcstoreDiskStore,
};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::io::AsyncReadExt;
use uuid::Uuid;

/// Explicit pending migration; never activates the production writer or GC.
pub mod migration;

// Root-level control files avoid requiring a new directory before the first
// atomic commit. They remain inside the storage owner's metadata volume.
const PAYLOAD_PATHS: [&str; 2] = [".heal-mrf-snapshot.0.bin", ".heal-mrf-snapshot.1.bin"];
const MANIFEST_PATHS: [&str; 2] = [".heal-mrf-commit.0.bin", ".heal-mrf-commit.1.bin"];
const MAGIC: &[u8; 8] = b"RFMRFC01";
const MANIFEST_LEN: usize = 8 + 1 + 16 + 8 + 8 + 32 + 32;
const VERSION: u8 = 1;

#[derive(Debug, thiserror::Error)]
pub enum SnapshotError {
    #[error("MRF checkpoint has an invalid or incomplete commit record")]
    Corrupt,
    #[error("MRF checkpoint format is unsupported")]
    Unsupported,
    #[error("MRF checkpoint exceeds the configured byte limit")]
    TooLarge,
    #[error("MRF checkpoint replicas disagree at the same sequence")]
    Conflict,
    #[error("MRF checkpoint has no writable replica")]
    NoWritableReplica,
    #[error("MRF checkpoint staging CAS outcome is unknown")]
    StagingOutcomeUnknown,
    #[error("MRF checkpoint manifest CAS outcome is unknown")]
    ManifestOutcomeUnknown,
    #[error("MRF lifecycle writer capability is unavailable")]
    WriterCapabilityUnavailable,
    #[error("MRF checkpoint storage is unavailable")]
    Disk(#[source] EcstoreDiskError),
    #[error("MRF checkpoint body could not be read")]
    Read(#[source] std::io::Error),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Manifest {
    owner: Uuid,
    sequence: u64,
    payload_len: usize,
    payload_digest: [u8; 32],
}

impl Manifest {
    fn encode(owner: Uuid, sequence: u64, payload: &[u8]) -> Result<Vec<u8>, SnapshotError> {
        let mut bytes = Vec::with_capacity(MANIFEST_LEN);
        bytes.extend_from_slice(MAGIC);
        bytes.push(VERSION);
        bytes.extend_from_slice(owner.as_bytes());
        bytes.extend_from_slice(&sequence.to_le_bytes());
        bytes.extend_from_slice(
            &u64::try_from(payload.len())
                .map_err(|_| SnapshotError::TooLarge)?
                .to_le_bytes(),
        );
        bytes.extend_from_slice(&Sha256::digest(payload));
        bytes.extend_from_slice(&Sha256::digest(&bytes));
        Self::decode(&bytes, payload.len())?;
        Ok(bytes)
    }

    fn decode(bytes: &[u8], limit: usize) -> Result<Self, SnapshotError> {
        if bytes.len() != MANIFEST_LEN || &bytes[..8] != MAGIC {
            return Err(SnapshotError::Corrupt);
        }
        if bytes[8] != VERSION {
            return Err(SnapshotError::Unsupported);
        }
        let signed = MANIFEST_LEN - 32;
        let checksum: [u8; 32] = Sha256::digest(&bytes[..signed]).into();
        if checksum != bytes[signed..] {
            return Err(SnapshotError::Corrupt);
        }
        let owner = Uuid::from_slice(&bytes[9..25]).map_err(|_| SnapshotError::Corrupt)?;
        let sequence = u64::from_le_bytes(bytes[25..33].try_into().map_err(|_| SnapshotError::Corrupt)?);
        let payload_len = u64::from_le_bytes(bytes[33..41].try_into().map_err(|_| SnapshotError::Corrupt)?);
        let payload_len = usize::try_from(payload_len).map_err(|_| SnapshotError::TooLarge)?;
        if owner.is_nil() || sequence == 0 || sequence == u64::MAX {
            return Err(SnapshotError::Corrupt);
        }
        if payload_len > limit {
            return Err(SnapshotError::TooLarge);
        }
        Ok(Self {
            owner,
            sequence,
            payload_len,
            payload_digest: bytes[41..73].try_into().map_err(|_| SnapshotError::Corrupt)?,
        })
    }

    fn validate_payload(&self, payload: &[u8]) -> Result<(), SnapshotError> {
        if payload.len() != self.payload_len || <[u8; 32]>::from(Sha256::digest(payload)) != self.payload_digest {
            return Err(SnapshotError::Corrupt);
        }
        if !journal_is_complete(payload) {
            return Err(SnapshotError::Corrupt);
        }
        Ok(())
    }
}

#[derive(Debug)]
pub struct CommittedSnapshot {
    manifest: Manifest,
    payload: Vec<u8>,
    slot: usize,
}

#[derive(Default)]
struct SnapshotReadStats {
    file_reads: usize,
    bytes_read: usize,
    peak_file_bytes: usize,
}

impl SnapshotReadStats {
    fn record_file(&mut self, len: usize) -> Result<(), SnapshotError> {
        self.file_reads += 1;
        self.bytes_read = self.bytes_read.checked_add(len).ok_or(SnapshotError::TooLarge)?;
        self.peak_file_bytes = self.peak_file_bytes.max(len);
        Ok(())
    }
}

impl CommittedSnapshot {
    /// Persistent single-writer sequence, not a process UUID ordering.
    pub fn sequence(&self) -> u64 {
        self.manifest.sequence
    }

    /// Identity recorded by the committed checkpoint's writer.
    pub fn owner(&self) -> Uuid {
        self.manifest.owner
    }

    /// Slot that supplied this committed checkpoint.
    pub fn slot(&self) -> usize {
        self.slot
    }

    /// Complete, checksum-validated record bytes. Inspection does not consume
    /// these records or acknowledge completion to any producer.
    pub fn payload(&self) -> &[u8] {
        &self.payload
    }

    #[cfg(test)]
    fn decode(slot: usize, manifest: &[u8], payload: Vec<u8>, limit: usize) -> Result<Self, SnapshotError> {
        Self::from_manifest(slot, Manifest::decode(manifest, limit)?, payload)
    }

    fn from_manifest(slot: usize, manifest: Manifest, payload: Vec<u8>) -> Result<Self, SnapshotError> {
        manifest.validate_payload(&payload)?;
        Ok(Self { manifest, payload, slot })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotPublication {
    pub owner: Uuid,
    pub sequence: u64,
    pub slot: usize,
    pub payload_len: usize,
    pub payload_replicas: usize,
    pub manifest_replicas: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotReclamation {
    pub owner: Uuid,
    pub sequence: u64,
    pub reclaimed_slot: usize,
    pub manifest_replicas: usize,
    pub payload_replicas: usize,
}

#[derive(Debug)]
pub enum RecoverySnapshot {
    /// An intact legacy snapshot, without a comparable commit sequence.
    Legacy(Vec<u8>),
    /// A committed checkpoint requiring ownership-aware replay before use.
    Committed(CommittedSnapshot),
}

async fn read_bounded(disk: &EcstoreDiskStore, path: &str, limit: usize) -> Result<Option<Vec<u8>>, SnapshotError> {
    read_bounded_with_stats(disk, path, limit, None).await
}

async fn read_bounded_with_stats(
    disk: &EcstoreDiskStore,
    path: &str,
    limit: usize,
    mut stats: Option<&mut SnapshotReadStats>,
) -> Result<Option<Vec<u8>>, SnapshotError> {
    let reader = match EcstoreDiskAPI::read_file(disk.as_ref(), RUSTFS_META_BUCKET, path).await {
        Ok(reader) => reader,
        Err(EcstoreDiskError::FileNotFound | EcstoreDiskError::VolumeNotFound) => return Ok(None),
        Err(error) => return Err(SnapshotError::Disk(error)),
    };
    let maximum = limit.checked_add(1).ok_or(SnapshotError::TooLarge)?;
    // Fit a manifest in one read and avoid starting large reads a few bytes at a time.
    // The limit can be much larger than the file, so cap the initial allocation.
    let mut bytes = Vec::with_capacity(maximum.min(4096).next_power_of_two());
    let maximum = u64::try_from(maximum).map_err(|_| SnapshotError::TooLarge)?;
    reader
        .take(maximum)
        .read_to_end(&mut bytes)
        .await
        .map_err(SnapshotError::Read)?;
    if bytes.len() > limit {
        return Err(SnapshotError::TooLarge);
    }
    if let Some(stats) = stats.as_mut() {
        stats.record_file(bytes.len())?;
    }
    Ok(Some(bytes))
}

fn select_snapshot(selected: &mut Option<CommittedSnapshot>, candidate: CommittedSnapshot) -> Result<(), SnapshotError> {
    if let Some(current) = selected {
        if current.manifest.sequence == candidate.manifest.sequence
            && (current.manifest != candidate.manifest || current.payload != candidate.payload)
        {
            return Err(SnapshotError::Conflict);
        }
        if current.manifest.sequence >= candidate.manifest.sequence {
            return Ok(());
        }
    }
    *selected = Some(candidate);
    Ok(())
}

// Scope faults to the publishing test task, at the actual disk CAS boundary.
#[cfg(test)]
#[derive(Clone)]
pub(super) enum PublicationFault {
    #[cfg(unix)]
    LockContention,
    Defer(tokio::sync::mpsc::UnboundedSender<DeferredCas>),
    DeferWhen(
        std::sync::Arc<std::sync::atomic::AtomicBool>,
        tokio::sync::mpsc::UnboundedSender<DeferredCas>,
    ),
    DeferHistory(tokio::sync::mpsc::UnboundedSender<DeferredCas>),
    LoseAck,
}

#[cfg(test)]
pub(super) struct DeferredCas {
    disk: EcstoreDiskStore,
    path: String,
    expected: Option<EcstoreDiskBytes>,
    replacement: EcstoreDiskBytes,
}

#[cfg(test)]
impl DeferredCas {
    pub(super) async fn complete(self) -> EcstoreConditionalFileUpdate {
        cas_replace_expected(&self.disk, &self.path, self.expected, self.replacement)
            .await
            .expect("complete deferred CAS")
    }

    pub(super) async fn commit(self) {
        assert!(matches!(self.complete().await, EcstoreConditionalFileUpdate::Updated));
    }
}

#[cfg(test)]
tokio::task_local! {
    pub(super) static TEST_PUBLICATION_FAULT: PublicationFault;
    static TEST_RECOVERY_DISK_DELAY: (std::path::PathBuf, std::time::Duration);
    static TEST_RECOVERY_PAYLOAD_DELAY: (std::path::PathBuf, std::time::Duration);
}

#[cfg(test)]
async fn maybe_delay_recovery_disk_for_test(disk: &EcstoreDiskStore) {
    if let Ok(Some(delay)) =
        TEST_RECOVERY_DISK_DELAY.try_with(|(path, delay)| (EcstoreDiskAPI::path(disk.as_ref()) == *path).then_some(*delay))
    {
        tokio::time::sleep(delay).await;
    }
}

#[cfg(test)]
async fn maybe_delay_recovery_payload_for_test(disk: &EcstoreDiskStore) {
    if let Ok(Some(delay)) =
        TEST_RECOVERY_PAYLOAD_DELAY.try_with(|(path, delay)| (EcstoreDiskAPI::path(disk.as_ref()) == *path).then_some(*delay))
    {
        tokio::time::sleep(delay).await;
    }
}

fn recovery_read_timed_out(message: &'static str) -> SnapshotError {
    SnapshotError::Read(std::io::Error::new(std::io::ErrorKind::TimedOut, message))
}

pub(super) fn is_incomplete_scan_error(error: &SnapshotError) -> bool {
    match error {
        SnapshotError::Read(err) => err.kind() == std::io::ErrorKind::TimedOut,
        SnapshotError::Disk(EcstoreDiskError::Timeout | EcstoreDiskError::DiskOngoingReq | EcstoreDiskError::SourceStalled) => {
            true
        }
        SnapshotError::Disk(EcstoreDiskError::Io(err)) => err.kind() == std::io::ErrorKind::TimedOut,
        _ => false,
    }
}

fn is_verified_disk_corruption(error: &EcstoreDiskError) -> bool {
    matches!(
        error,
        EcstoreDiskError::FileCorrupt
            | EcstoreDiskError::CorruptedFormat
            | EcstoreDiskError::CorruptedBackend
            | EcstoreDiskError::BitrotHashAlgoInvalid
            | EcstoreDiskError::LessData
            | EcstoreDiskError::MoreData
            | EcstoreDiskError::PartMissingOrCorrupt
    )
}

async fn read_committed(disks: &[EcstoreDiskStore], limit: usize) -> Result<Option<CommittedSnapshot>, SnapshotError> {
    read_committed_with_stats(disks, limit, None).await
}

async fn read_committed_with_stats(
    disks: &[EcstoreDiskStore],
    limit: usize,
    mut stats: Option<&mut SnapshotReadStats>,
) -> Result<Option<CommittedSnapshot>, SnapshotError> {
    let disks = distinct_journal_disks(disks.iter());
    let mut selected = None;
    let mut damaged = None;
    let mut incomplete = None;
    let mut unresolved_payloads: Vec<(Manifest, SnapshotError)> = Vec::new();
    let mut identities = HashMap::new();
    // Single-replica checkpoints (both newly published and legacy) can live on
    // any individual disk. Overlap the small manifest reads across every disk
    // without post-quorum straggler early-drop or cooldown skipping so faster
    // stale peers can never hide a slower disk's sole newer checkpoint or
    // unsupported future manifest, while still bounding truly hung disks via
    // the per-disk recovery timeout. Distinguish an unobserved/timed-out scan
    // (or an unverified decoded manifest whose payload could not be read) from
    // verified corruption so an incomplete scan never returns an older
    // generation as authoritative or lets publication choose a slot from stale
    // state. A payload is loaded only when its manifest has no already verified
    // identical replica.
    let manifests = journal_disk_io_all_bounded(&disks, |disk| async move {
        #[cfg(test)]
        maybe_delay_recovery_disk_for_test(&disk).await;
        let [first, second] = MANIFEST_PATHS;
        [
            read_bounded(&disk, first, MANIFEST_LEN).await,
            read_bounded(&disk, second, MANIFEST_LEN).await,
        ]
    })
    .await;
    for (disk, outcome) in manifests {
        let manifests = match outcome {
            Ok(manifests) => manifests,
            Err(_) => {
                incomplete.get_or_insert_with(|| recovery_read_timed_out("MRF checkpoint manifest read timed out"));
                continue;
            }
        };
        for (slot, manifest) in manifests.into_iter().enumerate() {
            let manifest = match manifest {
                Ok(Some(manifest)) => manifest,
                Ok(None) => continue,
                Err(SnapshotError::Unsupported) => return Err(SnapshotError::Unsupported),
                Err(error) => {
                    if is_incomplete_scan_error(&error) {
                        incomplete.get_or_insert(error);
                    } else {
                        damaged = Some(error);
                    }
                    continue;
                }
            };
            if let Some(stats) = stats.as_deref_mut()
                && let Err(error) = stats.record_file(manifest.len())
            {
                damaged = Some(error);
                continue;
            }
            let header = match Manifest::decode(&manifest, limit) {
                Ok(header) => header,
                // A future committed format may supersede all readable slots.
                Err(SnapshotError::Unsupported) => return Err(SnapshotError::Unsupported),
                Err(error) => {
                    damaged = Some(error);
                    continue;
                }
            };
            // A verified replica already supplies the exact payload named by
            // this manifest. Still inspect every manifest for newer commits,
            // conflicting histories and unsupported formats.
            if identities.get(&header.sequence) == Some(&header) {
                continue;
            }
            let payload_stats = stats.as_deref_mut();
            let payload_result = tokio::time::timeout(MRF_JOURNAL_RECOVERY_DISK_TIMEOUT, async {
                #[cfg(test)]
                maybe_delay_recovery_payload_for_test(&disk).await;
                read_bounded_with_stats(&disk, PAYLOAD_PATHS[slot], header.payload_len, payload_stats).await
            })
            .await;
            let payload = match payload_result {
                Ok(Ok(Some(payload))) => payload,
                Ok(Ok(None)) => {
                    damaged = Some(SnapshotError::Corrupt);
                    continue;
                }
                Ok(Err(SnapshotError::Disk(error))) if is_verified_disk_corruption(&error) => {
                    damaged = Some(SnapshotError::Disk(error));
                    continue;
                }
                Ok(Err(error @ (SnapshotError::Disk(_) | SnapshotError::Read(_)))) => {
                    unresolved_payloads.push((header, error));
                    continue;
                }
                Ok(Err(error)) => {
                    damaged = Some(error);
                    continue;
                }
                Err(_) => {
                    unresolved_payloads.push((header, recovery_read_timed_out("MRF checkpoint payload read timed out")));
                    continue;
                }
            };
            let candidate = match CommittedSnapshot::from_manifest(slot, header, payload) {
                Ok(candidate) => candidate,
                Err(error) => {
                    damaged = Some(error);
                    continue;
                }
            };
            if identities
                .insert(candidate.manifest.sequence, candidate.manifest)
                .is_some_and(|previous| previous != candidate.manifest)
            {
                return Err(SnapshotError::Conflict);
            }
            select_snapshot(&mut selected, candidate)?;
        }
    }
    if let Some(error) = incomplete {
        return Err(error);
    }
    if let Some((_, error)) = unresolved_payloads
        .into_iter()
        .find(|(header, _)| identities.get(&header.sequence) != Some(header))
    {
        return Err(error);
    }
    match (selected, damaged) {
        (Some(snapshot), _) => Ok(Some(snapshot)),
        (None, Some(error)) => Err(error),
        (None, None) => Ok(None),
    }
}

async fn cas_replace(
    disk: &EcstoreDiskStore,
    path: &str,
    replacement: EcstoreDiskBytes,
    limit: usize,
    unresolved: &AtomicUsize,
) -> Result<EcstoreConditionalFileUpdate, SnapshotError> {
    let expected = read_bounded(disk, path, limit).await?.map(EcstoreDiskBytes::from);
    tracked_cas(disk, path, expected, replacement, unresolved).await
}

// A timed-out or cancelled future can leave a native worker running. Count
// only submitted writes, so a failed read or a definitive rejection is safe
// to retry without treating the generation as uncertain.
async fn tracked_cas(
    disk: &EcstoreDiskStore,
    path: &str,
    expected: Option<EcstoreDiskBytes>,
    replacement: EcstoreDiskBytes,
    unresolved: &AtomicUsize,
) -> Result<EcstoreConditionalFileUpdate, SnapshotError> {
    unresolved.fetch_add(1, Ordering::Relaxed);
    let result = cas_replace_expected(disk, path, expected, replacement).await;
    if result.is_ok() || matches!(&result, Err(SnapshotError::Disk(error)) if error.is_conditional_file_not_committed()) {
        unresolved.fetch_sub(1, Ordering::Relaxed);
    }
    result
}

async fn cas_replace_expected(
    disk: &EcstoreDiskStore,
    path: &str,
    expected: Option<EcstoreDiskBytes>,
    replacement: EcstoreDiskBytes,
) -> Result<EcstoreConditionalFileUpdate, SnapshotError> {
    #[cfg(test)]
    let fault = TEST_PUBLICATION_FAULT
        .try_with(Clone::clone)
        .ok()
        .filter(|fault| match fault {
            PublicationFault::DeferHistory(_) => super::HISTORY_PATHS.contains(&path),
            _ => MANIFEST_PATHS.contains(&path),
        });
    #[cfg(all(test, unix))]
    let _lock = matches!(fault, Some(PublicationFault::LockContention)).then(|| {
        let file = std::fs::File::open(
            EcstoreDiskAPI::path(disk.as_ref())
                .join(RUSTFS_META_BUCKET)
                .join(".rustfs-cas.lock"),
        )
        .expect("open CAS lock");
        file.try_lock().expect("hold CAS lock after staging");
        file
    });
    #[cfg(test)]
    if let Some(PublicationFault::DeferWhen(armed, sender)) = &fault
        && armed.load(Ordering::Acquire)
    {
        assert!(
            sender
                .send(DeferredCas {
                    disk: disk.clone(),
                    path: path.to_owned(),
                    expected,
                    replacement,
                })
                .is_ok()
        );
        return Err(SnapshotError::Disk(EcstoreDiskError::Timeout));
    }
    #[cfg(test)]
    if let Some(PublicationFault::Defer(sender) | PublicationFault::DeferHistory(sender)) = &fault {
        assert!(
            sender
                .send(DeferredCas {
                    disk: disk.clone(),
                    path: path.to_owned(),
                    expected,
                    replacement,
                })
                .is_ok()
        );
        return Err(SnapshotError::Disk(EcstoreDiskError::Timeout));
    }
    let result = disk
        .compare_and_update_local_file_while_waiting(RUSTFS_META_BUCKET, path, expected, Some(replacement))
        .await
        .map_err(SnapshotError::Disk);
    #[cfg(test)]
    if matches!(fault, Some(PublicationFault::LoseAck)) && matches!(result, Ok(EcstoreConditionalFileUpdate::Updated)) {
        return Err(SnapshotError::Disk(EcstoreDiskError::Timeout));
    }
    result
}

async fn cas_delete_expected(
    disk: &EcstoreDiskStore,
    path: &str,
    expected: EcstoreDiskBytes,
) -> Result<EcstoreConditionalFileUpdate, SnapshotError> {
    disk.compare_and_update_local_file_while_waiting(RUSTFS_META_BUCKET, path, Some(expected), None)
        .await
        .map_err(SnapshotError::Disk)
}

fn validate_reusable_manifest_slot(existing: Option<&[u8]>, sequence: u64, payload_limit: usize) -> Result<(), SnapshotError> {
    let Some(existing) = existing else {
        return Ok(());
    };
    let manifest = Manifest::decode(existing, payload_limit)?;
    if manifest.sequence >= sequence {
        return Err(SnapshotError::Conflict);
    }
    Ok(())
}

/// Publish a committed checkpoint into the inactive slot.
///
/// The writer is a narrow production primitive for the ownership-aware MRF
/// handoff: it validates the whole journal payload, preserves the previous
/// committed slot, and publishes the manifest only after the successor payload
/// reaches the same disk. It does not delete legacy journals or tombstone older
/// anchors by itself; the consumer decides cleanup after replay handoff.
pub async fn publish_committed_snapshot(
    disks: &[EcstoreDiskStore],
    owner: Uuid,
    sequence: u64,
    payload: &[u8],
    limit: usize,
) -> Result<SnapshotPublication, SnapshotError> {
    publish_committed_snapshot_with_companion(disks, owner, sequence, payload, limit, None).await
}

/// Publish a companion lifecycle record on the same disk before the commit
/// manifest. A replica is committed only after both payloads have been stored.
pub async fn publish_committed_snapshot_with_companion(
    disks: &[EcstoreDiskStore],
    owner: Uuid,
    sequence: u64,
    payload: &[u8],
    limit: usize,
    companion: Option<(&[&str; 2], &[u8], usize)>,
) -> Result<SnapshotPublication, SnapshotError> {
    publish_committed_snapshot_with_companion_guarded(
        disks,
        owner,
        sequence,
        SnapshotPayload::Borrowed(payload),
        limit,
        companion.map(|(paths, bytes, limit)| (paths, SnapshotPayload::Borrowed(bytes), limit)),
        |_| std::future::ready(true),
    )
    .await
}

pub(super) enum SnapshotPayload<'a> {
    Borrowed(&'a [u8]),
    Shared(&'a EcstoreDiskBytes),
}

impl AsRef<[u8]> for SnapshotPayload<'_> {
    fn as_ref(&self) -> &[u8] {
        match self {
            Self::Borrowed(bytes) => bytes,
            Self::Shared(bytes) => bytes.as_ref(),
        }
    }
}

impl SnapshotPayload<'_> {
    fn into_shared(self) -> EcstoreDiskBytes {
        match self {
            Self::Borrowed(bytes) => EcstoreDiskBytes::copy_from_slice(bytes),
            Self::Shared(bytes) => bytes.clone(),
        }
    }
}

#[derive(Clone, Copy)]
pub(super) enum SnapshotPublicationStage {
    Staging,
    Manifest,
}

/// Revalidate format authority before staging and before each manifest CAS.
/// The caller must retain that authority until all admitted disk I/O finishes,
/// including when its own waiter is cancelled.
pub(super) async fn publish_committed_snapshot_with_companion_guarded<'a, G, F>(
    disks: &[EcstoreDiskStore],
    owner: Uuid,
    sequence: u64,
    payload: SnapshotPayload<'_>,
    limit: usize,
    companions: impl IntoIterator<Item = (&'a [&'a str; 2], SnapshotPayload<'a>, usize)>,
    commit_allowed: G,
) -> Result<SnapshotPublication, SnapshotError>
where
    G: Fn(SnapshotPublicationStage) -> F + Sync,
    F: std::future::Future<Output = bool>,
{
    if !commit_allowed(SnapshotPublicationStage::Staging).await {
        return Err(SnapshotError::WriterCapabilityUnavailable);
    }
    if disks.is_empty() {
        return Err(SnapshotError::NoWritableReplica);
    }
    if owner.is_nil() || sequence == 0 || sequence == u64::MAX {
        return Err(SnapshotError::Corrupt);
    }
    if payload.as_ref().len() > limit {
        return Err(SnapshotError::TooLarge);
    }
    if !journal_is_complete(payload.as_ref()) {
        return Err(SnapshotError::Corrupt);
    }
    // Endpoint aliases can share the same canonical local root and CAS lock.
    let disks = distinct_journal_disks(disks.iter());
    let current = read_committed(&disks, limit).await?;
    if current.as_ref().is_some_and(|snapshot| snapshot.sequence() >= sequence) {
        return Err(SnapshotError::Conflict);
    }
    let slot = current.as_ref().map_or(0, |snapshot| 1usize.saturating_sub(snapshot.slot()));
    let manifest = EcstoreDiskBytes::from(Manifest::encode(owner, sequence, payload.as_ref())?);
    let payload = payload.into_shared();
    let companions: Vec<_> = companions
        .into_iter()
        .map(|(paths, bytes, limit)| (paths, bytes.into_shared(), limit))
        .collect();
    // Share encoded bodies across replicas; parallel fsync must not multiply
    // the large payload/lifecycle allocations. CAS steps stay ordered per disk.
    let manifest = &manifest;
    let payload = &payload;
    let companions = &companions;
    let commit_allowed = &commit_allowed;
    let staging = &AtomicUsize::new(0);
    let manifests = &AtomicUsize::new(0);
    let results = journal_disk_io_bounded(
        &disks,
        |disk| async move {
            let mut payload_written = false;
            let manifest_written: Result<bool, SnapshotError> = async {
                let expected_manifest = read_bounded(&disk, MANIFEST_PATHS[slot], MANIFEST_LEN).await?;
                validate_reusable_manifest_slot(expected_manifest.as_deref(), sequence, limit)?;
                match cas_replace(&disk, PAYLOAD_PATHS[slot], payload.clone(), limit, staging).await? {
                    EcstoreConditionalFileUpdate::Updated => payload_written = true,
                    EcstoreConditionalFileUpdate::Missing | EcstoreConditionalFileUpdate::Mismatch => return Ok(false),
                }
                for (companion_paths, companion_bytes, companion_limit) in companions {
                    match cas_replace(&disk, companion_paths[slot], companion_bytes.clone(), *companion_limit, staging).await? {
                        EcstoreConditionalFileUpdate::Updated => {}
                        EcstoreConditionalFileUpdate::Missing | EcstoreConditionalFileUpdate::Mismatch => return Ok(false),
                    }
                }
                if !commit_allowed(SnapshotPublicationStage::Manifest).await {
                    return Err(SnapshotError::WriterCapabilityUnavailable);
                }
                let result = tracked_cas(
                    &disk,
                    MANIFEST_PATHS[slot],
                    expected_manifest.map(EcstoreDiskBytes::from),
                    manifest.clone(),
                    manifests,
                )
                .await;
                Ok(matches!(result?, EcstoreConditionalFileUpdate::Updated))
            }
            .await;
            (payload_written, manifest_written)
        },
        |(_, manifest_written)| matches!(manifest_written, Ok(true)),
    )
    .await;
    let mut payload_replicas = 0usize;
    let mut manifest_replicas = 0usize;
    let mut first_error = None;
    for (payload_written, result) in results {
        payload_replicas += usize::from(payload_written);
        match result {
            Ok(written) => manifest_replicas += usize::from(written),
            Err(error) => {
                if first_error.is_none() {
                    first_error = Some(error);
                }
            }
        }
    }
    if manifest_replicas == 0 {
        if manifests.load(Ordering::Relaxed) != 0 {
            return Err(SnapshotError::ManifestOutcomeUnknown);
        }
        if staging.load(Ordering::Relaxed) != 0 {
            return Err(SnapshotError::StagingOutcomeUnknown);
        }
        return Err(first_error.unwrap_or(SnapshotError::NoWritableReplica));
    }
    Ok(SnapshotPublication {
        owner,
        sequence,
        slot,
        payload_len: payload.len(),
        payload_replicas,
        manifest_replicas,
    })
}

/// Read a companion only from replicas that also contain its matching
/// committed checkpoint. Differing companions for the same checkpoint fail
/// closed rather than selecting one replica arbitrarily, and an incomplete
/// (timed-out) scan defers rather than ignoring an unobserved replica.
pub async fn read_committed_companion(
    disks: &[EcstoreDiskStore],
    owner: Uuid,
    sequence: u64,
    companion_paths: &[&str; 2],
    checkpoint_limit: usize,
    companion_limit: usize,
) -> Result<Option<Vec<u8>>, SnapshotError> {
    read_matching_companion(disks, owner, sequence, companion_paths, checkpoint_limit, companion_limit, |_| Ok(true)).await
}

pub(super) async fn read_matching_companion(
    disks: &[EcstoreDiskStore],
    owner: Uuid,
    sequence: u64,
    companion_paths: &[&str; 2],
    checkpoint_limit: usize,
    companion_limit: usize,
    matches_checkpoint: impl Fn(&[u8]) -> Result<bool, SnapshotError> + Sync,
) -> Result<Option<Vec<u8>>, SnapshotError> {
    let matches_checkpoint = &matches_checkpoint;
    let disks = distinct_journal_disks(disks.iter());
    let per_disk = journal_disk_io_all_bounded(&disks, |disk| async move {
        #[cfg(test)]
        maybe_delay_recovery_disk_for_test(&disk).await;
        let mut disk_error = None;
        let mut incomplete_error = None;
        let mut checkpoint_slot = None;
        for (slot, (manifest_path, payload_path)) in MANIFEST_PATHS.into_iter().zip(PAYLOAD_PATHS).enumerate() {
            let manifest_bytes = match read_bounded(&disk, manifest_path, MANIFEST_LEN).await {
                Ok(Some(bytes)) => bytes,
                Ok(None) => continue,
                Err(error @ SnapshotError::Unsupported) => return Err(error),
                Err(error) => {
                    if is_incomplete_scan_error(&error) {
                        incomplete_error.get_or_insert(error);
                    } else {
                        disk_error.get_or_insert(error);
                    }
                    continue;
                }
            };
            let manifest = match Manifest::decode(&manifest_bytes, checkpoint_limit) {
                Ok(manifest) if manifest.owner == owner && manifest.sequence == sequence => manifest,
                Ok(_) | Err(SnapshotError::Corrupt) | Err(SnapshotError::TooLarge) => continue,
                Err(error) => return Err(error),
            };
            #[cfg(test)]
            maybe_delay_recovery_payload_for_test(&disk).await;
            let payload = match read_bounded(&disk, payload_path, manifest.payload_len).await {
                Ok(Some(payload)) => payload,
                Ok(None) => continue,
                Err(error) => {
                    if is_incomplete_scan_error(&error) {
                        incomplete_error.get_or_insert(error);
                    } else {
                        disk_error.get_or_insert(error);
                    }
                    continue;
                }
            };
            if manifest.validate_payload(&payload).is_ok() {
                checkpoint_slot = Some(slot);
                break;
            }
        }
        if let Some(error) = incomplete_error {
            return Err(error);
        }
        let Some(checkpoint_slot) = checkpoint_slot else {
            return match disk_error {
                Some(error) => Err(error),
                None => Ok(None),
            };
        };
        match read_bounded(&disk, companion_paths[checkpoint_slot], companion_limit).await {
            Ok(Some(companion)) => {
                if matches_checkpoint(&companion)? {
                    Ok(Some(companion))
                } else {
                    Ok(None)
                }
            }
            Ok(None) => match disk_error {
                Some(error) => Err(error),
                None => Ok(None),
            },
            Err(error) if is_incomplete_scan_error(&error) => Err(error),
            Err(error) => Err(disk_error.unwrap_or(error)),
        }
    })
    .await;

    let mut selected: Option<Vec<u8>> = None;
    let mut first_error = None;
    let mut incomplete = None;
    for (_, outcome) in per_disk {
        let outcome = match outcome {
            Ok(outcome) => outcome,
            Err(_) => {
                incomplete.get_or_insert_with(|| recovery_read_timed_out("MRF checkpoint companion read timed out"));
                continue;
            }
        };
        match outcome {
            Ok(Some(companion)) => {
                if selected.as_ref().is_some_and(|existing| existing != &companion) {
                    return Err(SnapshotError::Conflict);
                }
                selected = Some(companion);
            }
            Ok(None) => {}
            Err(error @ SnapshotError::Unsupported) => return Err(error),
            Err(error) => {
                if is_incomplete_scan_error(&error) {
                    incomplete.get_or_insert(error);
                } else {
                    first_error.get_or_insert(error);
                }
            }
        }
    }
    if let Some(error) = incomplete {
        Err(error)
    } else if selected.is_some() {
        Ok(selected)
    } else if let Some(error) = first_error {
        Err(error)
    } else {
        Ok(None)
    }
}

/// Reclaim the slot superseded by an already committed checkpoint.
///
/// This is a narrow cleanup primitive: it first reads back the current
/// committed checkpoint and only removes the opposite slot when that slot is a
/// complete, older checkpoint for the same owner. Incomplete, damaged, equal or
/// newer evidence is retained.
pub async fn reclaim_committed_snapshot_predecessor(
    disks: &[EcstoreDiskStore],
    owner: Uuid,
    sequence: u64,
    limit: usize,
) -> Result<SnapshotReclamation, SnapshotError> {
    let current = read_committed(disks, limit).await?.ok_or(SnapshotError::Conflict)?;
    if current.owner() != owner || current.sequence() != sequence {
        return Err(SnapshotError::Conflict);
    }
    let reclaimed_slot = 1usize.saturating_sub(current.slot());
    let mut manifest_replicas = 0usize;
    let mut payload_replicas = 0usize;
    for disk in disks {
        let Some(manifest_bytes) = read_bounded(disk, MANIFEST_PATHS[reclaimed_slot], MANIFEST_LEN).await? else {
            continue;
        };
        let manifest = match Manifest::decode(&manifest_bytes, limit) {
            Ok(manifest) if manifest.owner == owner && manifest.sequence < sequence => manifest,
            Ok(_) | Err(SnapshotError::Corrupt) | Err(SnapshotError::TooLarge) => continue,
            Err(SnapshotError::Unsupported) => return Err(SnapshotError::Unsupported),
            Err(error) => return Err(error),
        };
        let Some(payload_bytes) = read_bounded(disk, PAYLOAD_PATHS[reclaimed_slot], manifest.payload_len).await? else {
            continue;
        };
        if manifest.validate_payload(&payload_bytes).is_err() {
            continue;
        }
        match cas_delete_expected(disk, MANIFEST_PATHS[reclaimed_slot], EcstoreDiskBytes::from(manifest_bytes)).await {
            Ok(EcstoreConditionalFileUpdate::Updated) => manifest_replicas += 1,
            Ok(EcstoreConditionalFileUpdate::Missing | EcstoreConditionalFileUpdate::Mismatch) => continue,
            Err(error) => return Err(error),
        }
        match EcstoreDiskAPI::compare_and_update_file(
            disk.as_ref(),
            RUSTFS_META_BUCKET,
            PAYLOAD_PATHS[reclaimed_slot],
            Some(EcstoreDiskBytes::from(payload_bytes)),
            None,
        )
        .await
        .map_err(SnapshotError::Disk)?
        {
            EcstoreConditionalFileUpdate::Updated => payload_replicas += 1,
            EcstoreConditionalFileUpdate::Missing | EcstoreConditionalFileUpdate::Mismatch => {}
        }
    }
    Ok(SnapshotReclamation {
        owner,
        sequence,
        reclaimed_slot,
        manifest_replicas,
        payload_replicas,
    })
}

async fn read_legacy(disks: &[EcstoreDiskStore], path: &str, limit: usize) -> Result<Option<Vec<u8>>, SnapshotError> {
    let mut selected = None;
    let mut incomplete: Option<Vec<u8>> = None;
    for disk in disks {
        match read_bounded(disk, path, limit).await {
            Ok(Some(payload)) if journal_is_complete(&payload) => {
                if selected.as_ref().is_some_and(|current| *current != payload) {
                    // Legacy snapshots have no sequence. There is no evidence
                    // that the first, longest or nonempty replica is newest.
                    return Err(SnapshotError::Conflict);
                }
                selected = Some(payload);
            }
            Ok(Some(payload)) => {
                if let Some(previous) = &incomplete {
                    if previous.starts_with(&payload) {
                        continue;
                    }
                    if !payload.starts_with(previous) {
                        return Err(SnapshotError::Corrupt);
                    }
                }
                incomplete = Some(payload);
            }
            Ok(None) => {}
            Err(error) => return Err(error),
        }
    }
    if let Some(prefix) = incomplete
        && !selected.as_ref().is_some_and(|payload| payload.starts_with(&prefix))
    {
        // In particular, an empty O_TRUNC replica cannot supersede another
        // replica containing intact records followed by a torn tail.
        return Err(SnapshotError::Corrupt);
    }
    Ok(selected)
}

/// Inspect local MRF checkpoints without replaying, acknowledging or deleting.
///
/// `max_bytes` bounds each payload read. Every local replica is examined and
/// ambiguous identities, unavailable proof or unsupported formats return a
/// typed error. This API must not authorize a writer without the separate
/// ownership and mixed-version activation checks.
pub async fn inspect_local_recovery_snapshot(max_bytes: usize) -> Result<Option<RecoverySnapshot>, SnapshotError> {
    read_recovery_snapshot(&super::journal_disks().await, max_bytes).await
}

/// Inspect only committed MRF checkpoints.
///
/// The legacy replay path keeps its historical torn-tail behavior, so startup
/// replay uses this narrower API to avoid turning a legacy torn tail into a
/// committed-format failure. A corrupt or conflicting committed checkpoint is
/// still authoritative: callers must fail closed instead of falling back to a
/// stale legacy mirror.
pub async fn inspect_local_committed_snapshot(max_bytes: usize) -> Result<Option<CommittedSnapshot>, SnapshotError> {
    read_committed(&super::journal_disks().await, max_bytes).await
}

/// Remove committed checkpoints from `owner` whose sequence is no newer than
/// `committed_through`.
///
/// Cleanup is manifest-first so readers cannot rediscover an older payload
/// after the newest replay has been fully discharged. The payload is removed
/// only after the manifest and body were revalidated as one complete committed
/// checkpoint; damaged, future, mismatched, or foreign-owner slots are retained.
pub async fn delete_committed_snapshots_through(
    owner: Uuid,
    committed_through: u64,
    max_bytes: usize,
) -> Result<bool, SnapshotError> {
    let disks = super::journal_disks().await;
    delete_committed_snapshots_through_on(&disks, owner, committed_through, max_bytes).await
}

async fn delete_committed_snapshots_through_on(
    disks: &[EcstoreDiskStore],
    owner: Uuid,
    committed_through: u64,
    max_bytes: usize,
) -> Result<bool, SnapshotError> {
    if disks.is_empty() {
        return Err(SnapshotError::NoWritableReplica);
    }
    let disks = distinct_journal_disks(disks.iter());
    let per_disk = journal_disk_io_bounded(
        &disks,
        |disk| async move {
            let mut disk_error = None;
            for (manifest_path, payload_path) in MANIFEST_PATHS.into_iter().zip(PAYLOAD_PATHS) {
                let manifest_bytes = match read_bounded(&disk, manifest_path, MANIFEST_LEN).await {
                    Ok(Some(existing)) => existing,
                    Ok(None) => continue,
                    Err(error) => {
                        if disk_error.is_none() {
                            disk_error = Some(error);
                        }
                        continue;
                    }
                };
                let manifest = match Manifest::decode(&manifest_bytes, max_bytes) {
                    Ok(manifest) => manifest,
                    Err(error) => {
                        if disk_error.is_none() {
                            disk_error = Some(error);
                        }
                        continue;
                    }
                };
                if manifest.owner != owner || manifest.sequence > committed_through {
                    continue;
                }
                let payload_bytes = match read_bounded(&disk, payload_path, manifest.payload_len).await {
                    Ok(Some(payload)) => payload,
                    Ok(None) => {
                        if disk_error.is_none() {
                            disk_error = Some(SnapshotError::Corrupt);
                        }
                        continue;
                    }
                    Err(error) => {
                        if disk_error.is_none() {
                            disk_error = Some(error);
                        }
                        continue;
                    }
                };
                if let Err(error) = manifest.validate_payload(&payload_bytes) {
                    if disk_error.is_none() {
                        disk_error = Some(error);
                    }
                    continue;
                }
                match EcstoreDiskAPI::compare_and_update_file(
                    disk.as_ref(),
                    RUSTFS_META_BUCKET,
                    manifest_path,
                    Some(EcstoreDiskBytes::from(manifest_bytes)),
                    None,
                )
                .await
                {
                    Ok(EcstoreConditionalFileUpdate::Updated) => {
                        match EcstoreDiskAPI::compare_and_update_file(
                            disk.as_ref(),
                            RUSTFS_META_BUCKET,
                            payload_path,
                            Some(EcstoreDiskBytes::from(payload_bytes)),
                            None,
                        )
                        .await
                        {
                            Ok(
                                EcstoreConditionalFileUpdate::Updated
                                | EcstoreConditionalFileUpdate::Missing
                                | EcstoreConditionalFileUpdate::Mismatch,
                            ) => {}
                            Err(error) => {
                                if disk_error.is_none() {
                                    disk_error = Some(SnapshotError::Disk(error));
                                }
                            }
                        }
                    }
                    Ok(EcstoreConditionalFileUpdate::Missing | EcstoreConditionalFileUpdate::Mismatch) => {}
                    Err(error) => {
                        if disk_error.is_none() {
                            disk_error = Some(SnapshotError::Disk(error));
                        }
                    }
                }
            }
            disk_error
        },
        Option::is_none,
    )
    .await;
    let all_disks_visited = per_disk.len() == disks.len();
    if let Some(error) = per_disk.into_iter().flatten().next() {
        Err(error)
    } else {
        Ok(all_disks_visited)
    }
}

async fn read_recovery_snapshot(disks: &[EcstoreDiskStore], limit: usize) -> Result<Option<RecoverySnapshot>, SnapshotError> {
    if let Some(snapshot) = read_committed(disks, limit).await? {
        return Ok(Some(RecoverySnapshot::Committed(snapshot)));
    }
    // RUSTFS_COMPAT_TODO(backlog-2263): inspect retained legacy MRF journals. Remove after all supported upgrade and rollback readers understand committed snapshots and retained journals have migrated.
    if let Some(payload) = read_legacy(disks, MRF_SCOPED_JOURNAL_PATH, limit).await? {
        return Ok(Some(RecoverySnapshot::Legacy(payload)));
    }
    Ok(read_legacy(disks, MRF_JOURNAL_PATH, limit)
        .await?
        .map(RecoverySnapshot::Legacy))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::heal::mrf_queue::encode_intent;
    use crate::heal::{DiskOption, Endpoint, new_disk};
    use rustfs_common::mrf_channel::{MrfIntent, MrfKind, MrfScope};
    use std::sync::Arc;
    use tempfile::TempDir;

    fn payload(object: &str) -> Vec<u8> {
        let intent = MrfIntent {
            bucket: Arc::from("bucket"),
            object: Arc::from(object),
            version_id: None,
            kind: MrfKind::PartialWrite,
            delete_marker_purge: None,
            scope: None,
            lease: None,
            enqueued_at_ms: 1234,
            attempts: 0,
        };
        let mut bytes = Vec::new();
        assert!(encode_intent(&intent, &mut bytes), "fixture must encode a full record");
        bytes
    }

    fn many_record_payload(records: usize) -> Vec<u8> {
        let mut bytes = Vec::new();
        for index in 0..records {
            let intent = MrfIntent {
                bucket: Arc::from("b"),
                object: Arc::from(format!("o-{index:06}")),
                version_id: None,
                kind: MrfKind::PartialWrite,
                delete_marker_purge: None,
                scope: None,
                lease: None,
                enqueued_at_ms: 1234,
                attempts: 0,
            };
            assert!(encode_intent(&intent, &mut bytes), "large fixture record must encode");
        }
        bytes
    }

    fn manifest(owner: Uuid, sequence: u64, payload: &[u8]) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(MANIFEST_LEN);
        bytes.extend_from_slice(MAGIC);
        bytes.push(VERSION);
        bytes.extend_from_slice(owner.as_bytes());
        bytes.extend_from_slice(&sequence.to_le_bytes());
        bytes.extend_from_slice(&u64::try_from(payload.len()).expect("fixture length fits").to_le_bytes());
        bytes.extend_from_slice(&Sha256::digest(payload));
        bytes.extend_from_slice(&Sha256::digest(&bytes));
        bytes
    }

    async fn disk(root: &TempDir, name: &str) -> EcstoreDiskStore {
        let path = root.path().join(name);
        std::fs::create_dir_all(&path).expect("create disk directory");
        let endpoint = Endpoint::try_from(path.to_string_lossy().as_ref()).expect("valid disk endpoint");
        let disk = new_disk(
            &endpoint,
            &DiskOption {
                cleanup: false,
                health_check: false,
            },
        )
        .await
        .expect("open disk");
        let result = EcstoreDiskAPI::make_volume(disk.as_ref(), RUSTFS_META_BUCKET).await;
        assert!(
            matches!(result, Ok(()) | Err(EcstoreDiskError::VolumeExists)),
            "metadata volume: {result:?}"
        );
        disk
    }

    // Exercise the existing storage owner's atomic CAS primitive. No production
    // caller publishes this format until ownership-aware replay is available.
    async fn install(disk: &EcstoreDiskStore, path: &str, bytes: &[u8]) {
        let expected = EcstoreDiskAPI::read_all(disk.as_ref(), RUSTFS_META_BUCKET, path).await.ok();
        let result = EcstoreDiskAPI::compare_and_update_file(
            disk.as_ref(),
            RUSTFS_META_BUCKET,
            path,
            expected,
            Some(EcstoreDiskBytes::copy_from_slice(bytes)),
        )
        .await
        .expect("atomic snapshot slot write");
        assert_eq!(result, EcstoreConditionalFileUpdate::Updated);
    }

    async fn commit(disk: &EcstoreDiskStore, slot: usize, owner: Uuid, sequence: u64, bytes: &[u8]) {
        install(disk, PAYLOAD_PATHS[slot], bytes).await;
        install(disk, MANIFEST_PATHS[slot], &manifest(owner, sequence, bytes)).await;
    }

    #[test]
    fn manifest_validates_identity_sequence_length_and_digest() {
        let bytes = payload("object");
        let owner = Uuid::new_v4();
        assert!(CommittedSnapshot::decode(0, &manifest(owner, 1, &bytes), bytes.clone(), bytes.len()).is_ok());
        for (owner, sequence) in [(Uuid::nil(), 1), (owner, 0), (owner, u64::MAX)] {
            assert!(matches!(
                Manifest::decode(&manifest(owner, sequence, &bytes), bytes.len()),
                Err(SnapshotError::Corrupt)
            ));
        }
        assert!(matches!(
            Manifest::decode(&manifest(owner, 1, &bytes), bytes.len() - 1),
            Err(SnapshotError::TooLarge)
        ));
        let mut corrupt = manifest(owner, 1, &bytes);
        corrupt[25] ^= 1;
        assert!(matches!(Manifest::decode(&corrupt, bytes.len()), Err(SnapshotError::Corrupt)));
        let mut unsupported = manifest(owner, 1, &bytes);
        unsupported[8] = 2;
        assert!(matches!(Manifest::decode(&unsupported, bytes.len()), Err(SnapshotError::Unsupported)));
    }

    #[test]
    fn whole_payload_integrity_is_required_even_with_a_valid_manifest() {
        let bytes = payload("object");
        let owner = Uuid::new_v4();
        let header = manifest(owner, 1, &bytes);
        assert!(matches!(
            CommittedSnapshot::decode(0, &header, bytes[..bytes.len() - 1].to_vec(), bytes.len()),
            Err(SnapshotError::Corrupt)
        ));
        let invalid = b"not an MRF record".to_vec();
        assert!(matches!(
            CommittedSnapshot::decode(0, &manifest(owner, 2, &invalid), invalid, bytes.len()),
            Err(SnapshotError::Corrupt)
        ));
    }

    #[tokio::test]
    async fn newest_complete_replica_wins_in_both_disk_orders() {
        let root = TempDir::new().expect("test directory");
        let owner = Uuid::new_v4();
        let old = payload("old");
        let new = payload("new");
        let mut disks = Vec::new();
        for index in 0..super::super::MRF_JOURNAL_DISK_CONCURRENCY {
            let replica = disk(&root, &format!("older-{index}")).await;
            commit(&replica, 0, owner, 1, &old).await;
            disks.push(replica);
        }
        // The first read must find the only newer commit beyond the initial fan-out.
        let newest = disk(&root, "newest").await;
        commit(&newest, 1, owner, 2, &new).await;
        disks.push(newest);
        for _ in 0..2 {
            let recovered = read_committed(&disks, 4096)
                .await
                .expect("read replicas")
                .expect("committed snapshot");
            assert_eq!(recovered.manifest.sequence, 2);
            assert_eq!(recovered.payload, new);
            disks.reverse();
        }
    }

    #[tokio::test]
    async fn lifecycle_companion_is_read_only_with_its_matching_checkpoint_replica() {
        let root = TempDir::new().expect("test directory");
        let checkpoint_disk = disk(&root, "checkpoint").await;
        let sidecar_disk = disk(&root, "sidecar").await;
        let owner = Uuid::new_v4();
        let checkpoint_payload = payload("responsibility");
        let sidecar = b"lifecycle state";
        commit(&checkpoint_disk, 0, owner, 7, &checkpoint_payload).await;
        install(&sidecar_disk, ".heal-mrf-lifecycle.0.bin", sidecar).await;

        let absent = read_committed_companion(
            &[checkpoint_disk.clone(), sidecar_disk.clone()],
            owner,
            7,
            &[".heal-mrf-lifecycle.0.bin", ".heal-mrf-lifecycle.1.bin"],
            4096,
            4096,
        )
        .await
        .expect("unpaired lifecycle sidecar is ignored");
        assert!(absent.is_none());

        publish_committed_snapshot_with_companion(
            &[checkpoint_disk.clone(), sidecar_disk.clone()],
            owner,
            8,
            &checkpoint_payload,
            4096,
            Some((&[".heal-mrf-lifecycle.0.bin", ".heal-mrf-lifecycle.1.bin"], sidecar, 4096)),
        )
        .await
        .expect("paired checkpoint and lifecycle state publish");
        let paired = read_committed_companion(
            &[checkpoint_disk, sidecar_disk],
            owner,
            8,
            &[".heal-mrf-lifecycle.0.bin", ".heal-mrf-lifecycle.1.bin"],
            4096,
            4096,
        )
        .await
        .expect("read paired lifecycle sidecar")
        .expect("paired sidecar exists");
        assert_eq!(paired, sidecar);
    }

    #[tokio::test]
    async fn lifecycle_companion_recovers_from_a_healthy_replica_after_peer_read_error() {
        let root = TempDir::new().expect("test directory");
        let failing_disk = disk(&root, "failing").await;
        let healthy_disk = disk(&root, "healthy").await;
        let owner = Uuid::new_v4();
        let checkpoint_payload = payload("responsibility");
        let sidecar = b"operator audit and source incarnation";
        commit(&healthy_disk, 0, owner, 9, &checkpoint_payload).await;
        install(&healthy_disk, ".heal-mrf-lifecycle.0.bin", sidecar).await;
        std::fs::create_dir(root.path().join("failing").join(RUSTFS_META_BUCKET).join(MANIFEST_PATHS[0]))
            .expect("simulate one replica read error");

        let recovered = read_committed_companion(
            &[failing_disk, healthy_disk],
            owner,
            9,
            &[".heal-mrf-lifecycle.0.bin", ".heal-mrf-lifecycle.1.bin"],
            4096,
            4096,
        )
        .await
        .expect("one unreadable replica must not hide a healthy paired sidecar")
        .expect("healthy paired sidecar must be recovered");

        assert_eq!(recovered, sidecar);
    }

    #[tokio::test]
    async fn divergent_commits_at_same_sequence_fail_closed() {
        let root = TempDir::new().expect("test directory");
        let first = disk(&root, "first").await;
        let second = disk(&root, "second").await;
        let owner = Uuid::new_v4();
        commit(&first, 0, owner, 7, &payload("a")).await;
        commit(&second, 1, owner, 7, &payload("b")).await;
        assert!(matches!(read_committed(&[first, second], 4096).await, Err(SnapshotError::Conflict)));
    }

    #[tokio::test]
    async fn duplicate_manifest_requires_a_verified_payload_and_cannot_hide_future_format() {
        let root = TempDir::new().expect("test directory");
        let first = disk(&root, "first").await;
        let second = disk(&root, "second").await;
        let owner = Uuid::new_v4();
        let bytes = payload("object");
        let mut corrupt = bytes.clone();
        corrupt[0] ^= 1;
        install(&first, PAYLOAD_PATHS[0], &corrupt).await;
        install(&first, MANIFEST_PATHS[0], &manifest(owner, 2, &bytes)).await;
        commit(&second, 1, owner, 2, &bytes).await;

        let recovered = read_committed(&[first.clone(), second.clone()], 4096)
            .await
            .expect("one failed payload must leave the other replica eligible")
            .expect("healthy replica supplies the commit");
        assert_eq!(recovered.slot(), 1);
        assert_eq!(recovered.payload(), bytes);

        let mut future = manifest(owner, 3, &bytes);
        future[8] = VERSION + 1;
        install(&first, MANIFEST_PATHS[1], &future).await;
        assert!(matches!(read_committed(&[second, first], 4096).await, Err(SnapshotError::Unsupported)));
    }

    #[tokio::test]
    async fn newer_slot_does_not_hide_a_conflicting_commit_history() {
        let root = TempDir::new().expect("test directory");
        let first = disk(&root, "first").await;
        let second = disk(&root, "second").await;
        let owner = Uuid::new_v4();
        commit(&first, 0, owner, 8, &payload("newest")).await;
        commit(&first, 1, owner, 7, &payload("a")).await;
        commit(&second, 1, owner, 7, &payload("b")).await;
        assert!(matches!(read_committed(&[first, second], 4096).await, Err(SnapshotError::Conflict)));
    }

    #[tokio::test]
    async fn uncommitted_or_torn_successor_preserves_previous_slot() {
        let root = TempDir::new().expect("test directory");
        let disk = disk(&root, "disk").await;
        let owner = Uuid::new_v4();
        let old = payload("old");
        let next = payload("next");
        commit(&disk, 0, owner, 1, &old).await;
        install(&disk, PAYLOAD_PATHS[1], &next).await;
        let recovered = read_committed(std::slice::from_ref(&disk), 4096)
            .await
            .expect("staged payload is not a commit")
            .expect("old snapshot");
        assert_eq!(recovered.payload, old);
        install(&disk, MANIFEST_PATHS[1], &manifest(owner, 2, &next)[..20]).await;
        let recovered = read_committed(std::slice::from_ref(&disk), 4096)
            .await
            .expect("torn manifest preserves old slot")
            .expect("old snapshot");
        assert_eq!(recovered.manifest.sequence, 1);
        install(&disk, MANIFEST_PATHS[1], &manifest(owner, 2, &next)).await;
        install(&disk, PAYLOAD_PATHS[1], b"torn").await;
        let recovered = read_committed(&[disk], 4096)
            .await
            .expect("torn payload preserves old slot")
            .expect("old snapshot");
        assert_eq!(recovered.manifest.sequence, 1);
    }

    #[tokio::test]
    async fn committed_reader_reopens_previous_anchor_across_publication_boundaries() {
        let owner = Uuid::new_v4();
        let old = payload("old");
        let next = payload("next");
        let boundaries = [
            ("payload-only", next.clone(), None),
            ("torn-manifest", next.clone(), Some(manifest(owner, 2, &next)[..20].to_vec())),
            ("stale-payload", old.clone(), Some(manifest(owner, 2, &next))),
        ];
        for (case, successor_payload, successor_manifest) in boundaries {
            let root = TempDir::new().expect("test directory");
            let store = disk(&root, "disk").await;
            commit(&store, 0, owner, 1, &old).await;
            install(&store, PAYLOAD_PATHS[1], &successor_payload).await;
            if let Some(manifest) = &successor_manifest {
                install(&store, MANIFEST_PATHS[1], manifest).await;
            }

            let reopened = disk(&root, "disk").await;
            let recovered = read_committed(std::slice::from_ref(&reopened), 4096)
                .await
                .unwrap_or_else(|error| panic!("{case}: old anchor must remain readable after reopen: {error:?}"))
                .unwrap_or_else(|| panic!("{case}: previous committed anchor missing after reopen"));
            assert_eq!(recovered.manifest.sequence, 1, "{case}: successor must not become authoritative");
            assert_eq!(recovered.payload, old, "{case}: previous payload must survive");
            assert_eq!(
                EcstoreDiskAPI::read_all(reopened.as_ref(), RUSTFS_META_BUCKET, PAYLOAD_PATHS[0])
                    .await
                    .expect("old payload retained")
                    .as_ref(),
                old.as_slice(),
                "{case}: previous payload bytes changed"
            );
            assert_eq!(
                EcstoreDiskAPI::read_all(reopened.as_ref(), RUSTFS_META_BUCKET, MANIFEST_PATHS[0])
                    .await
                    .expect("old manifest retained")
                    .as_ref(),
                manifest(owner, 1, &old).as_slice(),
                "{case}: previous manifest bytes changed"
            );
            assert_eq!(
                EcstoreDiskAPI::read_all(reopened.as_ref(), RUSTFS_META_BUCKET, PAYLOAD_PATHS[1])
                    .await
                    .expect("successor payload retained")
                    .as_ref(),
                successor_payload.as_slice(),
                "{case}: successor evidence changed"
            );
            if let Some(manifest) = &successor_manifest {
                assert_eq!(
                    EcstoreDiskAPI::read_all(reopened.as_ref(), RUSTFS_META_BUCKET, MANIFEST_PATHS[1])
                        .await
                        .expect("successor manifest retained")
                        .as_ref(),
                    manifest.as_slice(),
                    "{case}: successor manifest evidence changed"
                );
            }
        }
    }

    #[tokio::test]
    async fn committed_snapshot_writer_uses_inactive_slot_and_reports_replicas() {
        let root = TempDir::new().expect("test directory");
        let first = disk(&root, "first").await;
        let second = disk(&root, "second").await;
        let owner = Uuid::new_v4();
        let old = payload("old");
        let next = payload("next");
        commit(&first, 0, owner, 1, &old).await;
        commit(&second, 0, owner, 1, &old).await;

        let publication = publish_committed_snapshot(&[first.clone(), second.clone()], owner, 2, &next, 4096)
            .await
            .expect("publish successor");

        assert_eq!(publication.slot, 1);
        assert_eq!(publication.payload_len, next.len());
        assert_eq!(publication.payload_replicas, 2);
        assert_eq!(publication.manifest_replicas, 2);
        let recovered = read_committed(&[first.clone(), second.clone()], 4096)
            .await
            .expect("read committed")
            .expect("successor committed");
        assert_eq!(recovered.sequence(), 2);
        assert_eq!(recovered.slot(), 1);
        assert_eq!(recovered.payload(), next.as_slice());
        for disk in [&first, &second] {
            assert_eq!(
                EcstoreDiskAPI::read_all(disk.as_ref(), RUSTFS_META_BUCKET, PAYLOAD_PATHS[0])
                    .await
                    .expect("old payload retained")
                    .as_ref(),
                old.as_slice()
            );
            assert_eq!(
                EcstoreDiskAPI::read_all(disk.as_ref(), RUSTFS_META_BUCKET, MANIFEST_PATHS[0])
                    .await
                    .expect("old manifest retained")
                    .as_ref(),
                manifest(owner, 1, &old).as_slice()
            );
        }
    }

    #[tokio::test]
    async fn committed_snapshot_reclaim_deletes_only_the_superseded_slot_after_successor_readback() {
        let root = TempDir::new().expect("test directory");
        let first = disk(&root, "first").await;
        let second = disk(&root, "second").await;
        let owner = Uuid::new_v4();
        let old = payload("old");
        let next = payload("next");
        commit(&first, 0, owner, 1, &old).await;
        commit(&second, 0, owner, 1, &old).await;
        publish_committed_snapshot(&[first.clone(), second.clone()], owner, 2, &next, 4096)
            .await
            .expect("publish successor");

        let reclaimed = reclaim_committed_snapshot_predecessor(&[first.clone(), second.clone()], owner, 2, 4096)
            .await
            .expect("reclaim predecessor");

        assert_eq!(reclaimed.reclaimed_slot, 0);
        assert_eq!(reclaimed.manifest_replicas, 2);
        assert_eq!(reclaimed.payload_replicas, 2);
        let recovered = read_committed(&[first.clone(), second.clone()], 4096)
            .await
            .expect("read current successor")
            .expect("successor remains committed");
        assert_eq!(recovered.sequence(), 2);
        assert_eq!(recovered.payload(), next.as_slice());
        for disk in [&first, &second] {
            assert!(
                matches!(
                    EcstoreDiskAPI::read_all(disk.as_ref(), RUSTFS_META_BUCKET, MANIFEST_PATHS[0]).await,
                    Err(EcstoreDiskError::FileNotFound | EcstoreDiskError::VolumeNotFound)
                ),
                "old manifest should be reclaimed"
            );
            assert!(
                matches!(
                    EcstoreDiskAPI::read_all(disk.as_ref(), RUSTFS_META_BUCKET, PAYLOAD_PATHS[0]).await,
                    Err(EcstoreDiskError::FileNotFound | EcstoreDiskError::VolumeNotFound)
                ),
                "old payload should be reclaimed"
            );
            assert_eq!(
                EcstoreDiskAPI::read_all(disk.as_ref(), RUSTFS_META_BUCKET, MANIFEST_PATHS[1])
                    .await
                    .expect("successor manifest retained")
                    .as_ref(),
                manifest(owner, 2, &next)
            );
            assert_eq!(
                EcstoreDiskAPI::read_all(disk.as_ref(), RUSTFS_META_BUCKET, PAYLOAD_PATHS[1])
                    .await
                    .expect("successor payload retained")
                    .as_ref(),
                next
            );
        }
    }

    #[tokio::test]
    async fn committed_snapshot_reclaim_requires_the_successor_to_be_committed() {
        let root = TempDir::new().expect("test directory");
        let store = disk(&root, "disk").await;
        let owner = Uuid::new_v4();
        let old = payload("old");
        let next = payload("next");
        commit(&store, 0, owner, 1, &old).await;
        install(&store, PAYLOAD_PATHS[1], &next).await;

        assert!(matches!(
            reclaim_committed_snapshot_predecessor(std::slice::from_ref(&store), owner, 2, 4096).await,
            Err(SnapshotError::Conflict)
        ));

        let reopened = disk(&root, "disk").await;
        let recovered = read_committed(std::slice::from_ref(&reopened), 4096)
            .await
            .expect("read old committed snapshot")
            .expect("old anchor remains committed");
        assert_eq!(recovered.sequence(), 1);
        assert_eq!(recovered.payload(), old.as_slice());
        assert_eq!(
            EcstoreDiskAPI::read_all(reopened.as_ref(), RUSTFS_META_BUCKET, MANIFEST_PATHS[0])
                .await
                .expect("old manifest retained")
                .as_ref(),
            manifest(owner, 1, &old)
        );
        assert_eq!(
            EcstoreDiskAPI::read_all(reopened.as_ref(), RUSTFS_META_BUCKET, PAYLOAD_PATHS[0])
                .await
                .expect("old payload retained")
                .as_ref(),
            old
        );
    }

    #[tokio::test]
    async fn committed_snapshot_writer_manifest_failure_preserves_previous_anchor() {
        let root = TempDir::new().expect("test directory");
        let store = disk(&root, "disk").await;
        let owner = Uuid::new_v4();
        let old = payload("old");
        let next = payload("next");
        commit(&store, 0, owner, 1, &old).await;
        std::fs::create_dir(root.path().join("disk").join(RUSTFS_META_BUCKET).join(MANIFEST_PATHS[1]))
            .expect("manifest path blocks successor commit");

        let result = publish_committed_snapshot(std::slice::from_ref(&store), owner, 2, &next, 4096).await;

        assert!(
            matches!(
                result,
                Err(SnapshotError::Disk(_) | SnapshotError::Read(_) | SnapshotError::NoWritableReplica)
            ),
            "manifest failure must be visible: {result:?}"
        );
        let reopened = disk(&root, "disk").await;
        let recovered = read_committed(std::slice::from_ref(&reopened), 4096)
            .await
            .expect("read previous committed snapshot")
            .expect("old anchor remains committed");
        assert_eq!(recovered.sequence(), 1);
        assert_eq!(recovered.slot(), 0);
        assert_eq!(recovered.payload(), old.as_slice());
        assert_eq!(
            EcstoreDiskAPI::read_all(reopened.as_ref(), RUSTFS_META_BUCKET, PAYLOAD_PATHS[0])
                .await
                .expect("old payload retained")
                .as_ref(),
            old.as_slice()
        );
        assert_eq!(
            EcstoreDiskAPI::read_all(reopened.as_ref(), RUSTFS_META_BUCKET, MANIFEST_PATHS[0])
                .await
                .expect("old manifest retained")
                .as_ref(),
            manifest(owner, 1, &old).as_slice()
        );
    }

    #[tokio::test]
    async fn committed_snapshot_writer_payload_failure_does_not_publish_manifest() {
        let root = TempDir::new().expect("test directory");
        let store = disk(&root, "disk").await;
        let owner = Uuid::new_v4();
        let old = payload("old");
        let next = payload("next");
        commit(&store, 0, owner, 1, &old).await;
        std::fs::create_dir(root.path().join("disk").join(RUSTFS_META_BUCKET).join(PAYLOAD_PATHS[1]))
            .expect("payload path blocks successor staging");

        let result = publish_committed_snapshot(std::slice::from_ref(&store), owner, 2, &next, 4096).await;

        assert!(
            matches!(result, Err(SnapshotError::Disk(_) | SnapshotError::Read(_))),
            "payload failure must be visible before manifest publication: {result:?}"
        );
        let reopened = disk(&root, "disk").await;
        let recovered = read_committed(std::slice::from_ref(&reopened), 4096)
            .await
            .expect("read previous committed snapshot")
            .expect("old anchor remains committed");
        assert_eq!(recovered.sequence(), 1);
        assert_eq!(recovered.slot(), 0);
        assert_eq!(recovered.payload(), old.as_slice());
        assert_eq!(
            EcstoreDiskAPI::read_all(reopened.as_ref(), RUSTFS_META_BUCKET, PAYLOAD_PATHS[0])
                .await
                .expect("old payload retained")
                .as_ref(),
            old.as_slice()
        );
        assert_eq!(
            EcstoreDiskAPI::read_all(reopened.as_ref(), RUSTFS_META_BUCKET, MANIFEST_PATHS[0])
                .await
                .expect("old manifest retained")
                .as_ref(),
            manifest(owner, 1, &old).as_slice()
        );
        assert!(
            matches!(
                EcstoreDiskAPI::read_all(reopened.as_ref(), RUSTFS_META_BUCKET, MANIFEST_PATHS[1]).await,
                Err(EcstoreDiskError::FileNotFound | EcstoreDiskError::VolumeNotFound)
            ),
            "successor manifest must not be published when payload staging fails"
        );
    }

    #[tokio::test]
    async fn committed_snapshot_writer_capacity_failure_preserves_previous_anchor() {
        let root = TempDir::new().expect("test directory");
        let store = disk(&root, "disk").await;
        let owner = Uuid::new_v4();
        let old = payload("old");
        let next = payload("next");
        commit(&store, 0, owner, 1, &old).await;

        let result = publish_committed_snapshot(std::slice::from_ref(&store), owner, 2, &next, next.len() - 1).await;

        assert!(
            matches!(result, Err(SnapshotError::TooLarge)),
            "capacity failure must be reported separately from corruption: {result:?}"
        );
        let reopened = disk(&root, "disk").await;
        let recovered = read_committed(std::slice::from_ref(&reopened), 4096)
            .await
            .expect("read previous committed snapshot")
            .expect("old anchor remains committed");
        assert_eq!(recovered.sequence(), 1);
        assert_eq!(recovered.slot(), 0);
        assert_eq!(recovered.payload(), old.as_slice());
        assert_eq!(
            EcstoreDiskAPI::read_all(reopened.as_ref(), RUSTFS_META_BUCKET, MANIFEST_PATHS[0])
                .await
                .expect("old manifest retained")
                .as_ref(),
            manifest(owner, 1, &old).as_slice()
        );
        assert!(
            matches!(
                EcstoreDiskAPI::read_all(reopened.as_ref(), RUSTFS_META_BUCKET, PAYLOAD_PATHS[1]).await,
                Err(EcstoreDiskError::FileNotFound | EcstoreDiskError::VolumeNotFound)
            ),
            "oversized successor payload must not be staged"
        );
    }

    #[tokio::test]
    async fn committed_snapshot_writer_does_not_overwrite_damaged_inactive_manifest() {
        let root = TempDir::new().expect("test directory");
        let store = disk(&root, "disk").await;
        let owner = Uuid::new_v4();
        let old = payload("old");
        let next = payload("next");
        let damaged = b"damaged successor manifest".to_vec();
        commit(&store, 0, owner, 1, &old).await;
        EcstoreDiskAPI::write_all(
            store.as_ref(),
            RUSTFS_META_BUCKET,
            MANIFEST_PATHS[1],
            EcstoreDiskBytes::copy_from_slice(&damaged),
        )
        .await
        .expect("damaged inactive manifest fixture");

        let result = publish_committed_snapshot(std::slice::from_ref(&store), owner, 2, &next, 4096).await;

        assert!(
            matches!(result, Err(SnapshotError::Corrupt)),
            "damaged manifest must fail closed: {result:?}"
        );
        let reopened = disk(&root, "disk").await;
        let recovered = read_committed(std::slice::from_ref(&reopened), 4096)
            .await
            .expect("read previous committed snapshot")
            .expect("old anchor remains committed");
        assert_eq!(recovered.sequence(), 1);
        assert_eq!(recovered.payload(), old.as_slice());
        assert_eq!(
            EcstoreDiskAPI::read_all(reopened.as_ref(), RUSTFS_META_BUCKET, MANIFEST_PATHS[1])
                .await
                .expect("damaged manifest retained")
                .as_ref(),
            damaged.as_slice()
        );
        assert!(
            matches!(
                EcstoreDiskAPI::read_all(reopened.as_ref(), RUSTFS_META_BUCKET, PAYLOAD_PATHS[1]).await,
                Err(EcstoreDiskError::FileNotFound | EcstoreDiskError::VolumeNotFound)
            ),
            "successor payload must not be written before manifest slot is reusable"
        );
    }

    #[tokio::test]
    async fn committed_snapshot_writer_retains_payload_count_when_one_companion_fails() {
        let root = TempDir::new().expect("test directory");
        let first = disk(&root, "first").await;
        let second = disk(&root, "second").await;
        let paths = super::super::MRF_LIFECYCLE_PATHS;
        std::fs::create_dir(EcstoreDiskAPI::path(first.as_ref()).join(RUSTFS_META_BUCKET).join(paths[0]))
            .expect("block only the first replica's companion");
        let owner = Uuid::new_v4();
        let bytes = payload("healthy-companion-replica");
        let disks = [first.clone(), second];
        let publication =
            publish_committed_snapshot_with_companion(&disks, owner, 1, &bytes, 4096, Some((&paths, b"lifecycle", 4096)))
                .await
                .expect("a failed companion must not stop another replica's commit");
        assert_eq!(publication.payload_replicas, 2);
        assert_eq!(publication.manifest_replicas, 1);
        assert!(
            read_bounded(&first, MANIFEST_PATHS[0], MANIFEST_LEN)
                .await
                .expect("read the failed replica's manifest")
                .is_none(),
            "a failed companion must not publish its commit manifest"
        );
        assert_eq!(
            read_committed_companion(&disks, owner, 1, &paths, 4096, 4096)
                .await
                .expect("read the healthy committed companion")
                .as_deref(),
            Some(b"lifecycle".as_slice())
        );
    }

    #[tokio::test]
    async fn committed_snapshot_writer_deduplicates_disk_roots_before_parallel_cas() {
        let root = TempDir::new().expect("test directory");
        let first = disk(&root, "first").await;
        let alias = disk(&root, "first").await;
        let second = disk(&root, "second").await;
        let bytes = payload("distinct-replicas");
        let disks = [first.clone(), first, alias, second];
        let publication = publish_committed_snapshot(&disks, Uuid::new_v4(), 1, &bytes, 4096)
            .await
            .expect("duplicate handles must not contend with their own replica CAS");
        assert_eq!(publication.payload_replicas, 2, "count canonical disk roots, not handles");
        assert_eq!(publication.manifest_replicas, 2);
        assert_eq!(
            read_committed(&disks, 4096)
                .await
                .expect("read both independent replicas")
                .expect("committed snapshot")
                .payload(),
            bytes
        );
    }

    #[tokio::test]
    async fn committed_snapshot_writer_publishes_100k_records_with_bounded_readback() {
        let root = TempDir::new().expect("test directory");
        let first = disk(&root, "first").await;
        let second = disk(&root, "second").await;
        let owner = Uuid::new_v4();
        let records = 100_000usize;
        let bytes = many_record_payload(records);
        let limit = rustfs_config::DEFAULT_HEAL_MRF_JOURNAL_MAX_BYTES;
        assert!(bytes.len() < limit, "100k compact MRF records must fit the configured journal limit");

        let publication = publish_committed_snapshot(&[first.clone(), second.clone()], owner, 1, &bytes, limit)
            .await
            .expect("publish 100k-record successor");

        assert_eq!(publication.payload_replicas, 2);
        assert_eq!(publication.manifest_replicas, 2);
        assert_eq!(publication.payload_len, bytes.len());
        let mut stats = SnapshotReadStats::default();
        let recovered = read_committed_with_stats(&[first, second], limit, Some(&mut stats))
            .await
            .expect("read committed large snapshot")
            .expect("large snapshot committed");
        assert_eq!(recovered.sequence(), 1);
        assert_eq!(recovered.payload().len(), bytes.len());
        let (decoded, truncated) = decode_journal(recovered.payload());
        assert_eq!(truncated, 0);
        assert_eq!(decoded.len(), records);
        assert_eq!(stats.file_reads, 3, "read both manifests and verify the shared payload once");
        assert_eq!(stats.bytes_read, (MANIFEST_LEN * 2) + bytes.len());
        assert_eq!(stats.peak_file_bytes, bytes.len().max(MANIFEST_LEN));
    }

    #[tokio::test]
    async fn stale_manifest_cas_cannot_replace_committed_anchor() {
        let root = TempDir::new().expect("test directory");
        let disk = disk(&root, "disk").await;
        let owner = Uuid::new_v4();
        let bytes = payload("object");
        commit(&disk, 0, owner, 1, &bytes).await;
        let result = EcstoreDiskAPI::compare_and_update_file(
            disk.as_ref(),
            RUSTFS_META_BUCKET,
            MANIFEST_PATHS[0],
            None,
            Some(manifest(owner, 2, &bytes).into()),
        )
        .await
        .expect("CAS call");
        assert_eq!(result, EcstoreConditionalFileUpdate::Mismatch);
        let recovered = read_committed(&[disk], 4096)
            .await
            .expect("read old anchor")
            .expect("snapshot");
        assert_eq!(recovered.manifest.sequence, 1);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn manifest_lock_contention_is_a_definite_failure_and_allows_retry() {
        let root = TempDir::new().expect("test directory");
        let store = disk(&root, "disk").await;
        let disks = std::slice::from_ref(&store);
        let owner = Uuid::new_v4();
        commit(&store, 0, owner, 1, &payload("old")).await;
        let next = payload("next");
        let lock = std::fs::File::create(root.path().join("disk").join(RUSTFS_META_BUCKET).join(".rustfs-cas.lock"))
            .expect("open CAS lock");
        let result = publish_committed_snapshot_with_companion_guarded(
            disks,
            owner,
            2,
            SnapshotPayload::Borrowed(&next),
            4096,
            None,
            |stage| {
                if matches!(stage, SnapshotPublicationStage::Manifest) {
                    lock.try_lock().expect("hold lock after staging");
                }
                std::future::ready(true)
            },
        )
        .await;
        assert!(matches!(result, Err(SnapshotError::Disk(error)) if error.is_conditional_file_not_committed()));
        drop(lock);
        assert_eq!(
            read_committed(disks, 4096)
                .await
                .expect("read")
                .expect("old anchor")
                .sequence(),
            1
        );
        let published = publish_committed_snapshot(disks, owner, 2, &next, 4096)
            .await
            .expect("retry same sequence");
        assert_eq!(published.sequence, 2);
    }

    #[tokio::test]
    async fn lifecycle_writer_revocation_before_staging_or_manifest_retains_the_old_commit() {
        const COMPANIONS: [&str; 2] = ["writer-lifecycle.0", "writer-lifecycle.1"];
        for allowed_checks in [0, 1] {
            let root = TempDir::new().expect("test directory");
            let store = disk(&root, "disk").await;
            let owner = Uuid::new_v4();
            let old = payload("old");
            let next = payload("next");
            publish_committed_snapshot_with_companion(
                std::slice::from_ref(&store),
                owner,
                1,
                &old,
                4096,
                Some((&COMPANIONS, b"old-state", 4096)),
            )
            .await
            .expect("old complete checkpoint");
            let calls = std::sync::atomic::AtomicUsize::new(0);
            let result = publish_committed_snapshot_with_companion_guarded(
                std::slice::from_ref(&store),
                owner,
                2,
                SnapshotPayload::Borrowed(&next),
                4096,
                Some((&COMPANIONS, SnapshotPayload::Borrowed(b"new-state"), 4096)),
                |_| std::future::ready(calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) < allowed_checks),
            )
            .await;
            assert!(matches!(result, Err(SnapshotError::WriterCapabilityUnavailable)));
            let reopened = disk(&root, "disk").await;
            let recovered = read_committed(std::slice::from_ref(&reopened), 4096)
                .await
                .expect("read after interruption")
                .expect("old commit survives");
            assert_eq!(recovered.sequence(), 1);
            assert_eq!(recovered.payload(), old.as_slice());
            assert_eq!(
                read_committed_companion(std::slice::from_ref(&reopened), owner, 1, &COMPANIONS, 4096, 4096,)
                    .await
                    .expect("old matching companion"),
                Some(b"old-state".to_vec())
            );
            assert!(
                EcstoreDiskAPI::read_all(reopened.as_ref(), RUSTFS_META_BUCKET, MANIFEST_PATHS[1])
                    .await
                    .is_err()
            );
            if allowed_checks == 1 {
                assert_eq!(
                    EcstoreDiskAPI::read_all(reopened.as_ref(), RUSTFS_META_BUCKET, COMPANIONS[1])
                        .await
                        .expect("staged companion remains evidence")
                        .as_ref(),
                    b"new-state"
                );
            }
        }
    }

    #[tokio::test]
    async fn lifecycle_writer_partial_manifest_success_reports_only_committed_replicas() {
        const COMPANIONS: [&str; 2] = ["writer-lifecycle.0", "writer-lifecycle.1"];
        let root = TempDir::new().expect("test directory");
        let disks = [disk(&root, "first").await, disk(&root, "second").await];
        let owner = Uuid::new_v4();
        let old = payload("old");
        let next = payload("next");
        publish_committed_snapshot_with_companion(&disks, owner, 1, &old, 4096, Some((&COMPANIONS, b"old-state", 4096)))
            .await
            .expect("old replicated checkpoint");
        let calls = std::sync::atomic::AtomicUsize::new(0);
        let published = publish_committed_snapshot_with_companion_guarded(
            &disks,
            owner,
            2,
            SnapshotPayload::Borrowed(&next),
            4096,
            Some((&COMPANIONS, SnapshotPayload::Borrowed(b"new-state"), 4096)),
            |_| std::future::ready(calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) < 2),
        )
        .await
        .expect("one complete replica preserves the owner's established contract");
        assert_eq!(published.payload_replicas, 2);
        assert_eq!(published.manifest_replicas, 1);
        let mut actual_manifests = 0;
        for store in &disks {
            actual_manifests += usize::from(
                EcstoreDiskAPI::read_all(store.as_ref(), RUSTFS_META_BUCKET, MANIFEST_PATHS[1])
                    .await
                    .is_ok(),
            );
            assert_eq!(
                EcstoreDiskAPI::read_all(store.as_ref(), RUSTFS_META_BUCKET, MANIFEST_PATHS[0])
                    .await
                    .expect("predecessor retained")
                    .as_ref(),
                manifest(owner, 1, &old)
            );
        }
        assert_eq!(actual_manifests, 1);
        let recovered = read_committed(&disks, 4096)
            .await
            .expect("recover partial publication")
            .expect("complete successor");
        assert_eq!(recovered.sequence(), 2);
        assert_eq!(recovered.payload(), next.as_slice());
        assert_eq!(
            read_committed_companion(&disks, owner, 2, &COMPANIONS, 4096, 4096)
                .await
                .expect("companion from the committed replica"),
            Some(b"new-state".to_vec())
        );
    }

    #[tokio::test]
    async fn manifest_cas_failure_after_payload_write_keeps_previous_anchor() {
        let root = TempDir::new().expect("test directory");
        let store = disk(&root, "disk").await;
        let owner = Uuid::new_v4();
        let old = payload("old");
        let next = payload("next");
        let damaged_manifest = b"damaged successor manifest".to_vec();
        commit(&store, 0, owner, 1, &old).await;

        let expected_manifest = EcstoreDiskAPI::read_all(store.as_ref(), RUSTFS_META_BUCKET, MANIFEST_PATHS[1])
            .await
            .ok();
        assert_eq!(
            cas_replace(
                &store,
                PAYLOAD_PATHS[1],
                EcstoreDiskBytes::copy_from_slice(&next),
                4096,
                &AtomicUsize::new(0)
            )
            .await
            .expect("successor payload CAS"),
            EcstoreConditionalFileUpdate::Updated
        );
        install(&store, MANIFEST_PATHS[1], &damaged_manifest).await;

        let manifest_update =
            cas_replace_expected(&store, MANIFEST_PATHS[1], expected_manifest, manifest(owner, 2, &next).into())
                .await
                .expect("successor manifest CAS");
        assert_eq!(manifest_update, EcstoreConditionalFileUpdate::Mismatch);

        let reopened = disk(&root, "disk").await;
        let recovered = read_committed(std::slice::from_ref(&reopened), 4096)
            .await
            .expect("read committed snapshot after failed successor CAS")
            .expect("previous committed anchor");
        assert_eq!(recovered.sequence(), 1);
        assert_eq!(recovered.slot(), 0);
        assert_eq!(recovered.payload(), old.as_slice());
        assert_eq!(
            EcstoreDiskAPI::read_all(reopened.as_ref(), RUSTFS_META_BUCKET, PAYLOAD_PATHS[1])
                .await
                .expect("successor payload remains non-authoritative")
                .as_ref(),
            next.as_slice()
        );
        assert_eq!(
            EcstoreDiskAPI::read_all(reopened.as_ref(), RUSTFS_META_BUCKET, MANIFEST_PATHS[1])
                .await
                .expect("failed successor manifest retained")
                .as_ref(),
            damaged_manifest.as_slice()
        );
    }

    #[tokio::test]
    async fn torn_successor_on_one_replica_does_not_hide_previous_anchor_on_peer() {
        let root = TempDir::new().expect("test directory");
        let first = disk(&root, "first").await;
        let second = disk(&root, "second").await;
        let owner = Uuid::new_v4();
        let old = payload("old");
        let next = payload("next");
        let damaged_manifest = b"damaged successor manifest".to_vec();
        commit(&first, 0, owner, 1, &old).await;
        commit(&second, 0, owner, 1, &old).await;
        install(&first, PAYLOAD_PATHS[1], &next).await;
        install(&first, MANIFEST_PATHS[1], &damaged_manifest).await;

        let mut stats = SnapshotReadStats::default();
        let recovered = read_committed_with_stats(&[first, second], 4096, Some(&mut stats))
            .await
            .expect("read committed snapshot across torn successor")
            .expect("previous committed anchor");

        assert_eq!(recovered.sequence(), 1);
        assert_eq!(recovered.payload(), old.as_slice());
        assert_eq!(stats.file_reads, 4);
        assert_eq!(stats.bytes_read, (MANIFEST_LEN * 2) + old.len() + damaged_manifest.len());
        assert_eq!(stats.peak_file_bytes, old.len().max(next.len()).max(MANIFEST_LEN));
    }

    #[tokio::test]
    async fn manifest_cas_publication_transitions_from_legacy_without_losing_anchor() {
        let root = TempDir::new().expect("test directory");
        let store = disk(&root, "disk").await;
        let owner = Uuid::new_v4();
        let legacy = payload("legacy");
        let committed = payload("committed");
        let successor = payload("successor");

        EcstoreDiskAPI::write_all(store.as_ref(), RUSTFS_META_BUCKET, MRF_SCOPED_JOURNAL_PATH, legacy.clone().into())
            .await
            .expect("legacy fixture");
        assert!(
            matches!(read_recovery_snapshot(std::slice::from_ref(&store), 4096).await.expect("legacy read"), Some(RecoverySnapshot::Legacy(data)) if data == legacy),
            "complete legacy journal remains the fallback before committed publication"
        );

        install(&store, PAYLOAD_PATHS[0], &committed).await;
        assert!(
            matches!(read_recovery_snapshot(std::slice::from_ref(&store), 4096).await.expect("payload-only read"), Some(RecoverySnapshot::Legacy(data)) if data == legacy),
            "payload-only successor is not a committed snapshot"
        );

        install(&store, MANIFEST_PATHS[0], &manifest(owner, 1, &committed)).await;
        let recovered = read_recovery_snapshot(std::slice::from_ref(&store), 4096)
            .await
            .expect("committed read")
            .expect("committed snapshot");
        assert!(
            matches!(recovered, RecoverySnapshot::Committed(snapshot) if snapshot.sequence() == 1 && snapshot.payload() == committed),
            "manifest CAS completion promotes the committed snapshot above legacy"
        );

        let stale_manifest = manifest(owner, 2, &successor);
        let result = EcstoreDiskAPI::compare_and_update_file(
            store.as_ref(),
            RUSTFS_META_BUCKET,
            MANIFEST_PATHS[0],
            None,
            Some(EcstoreDiskBytes::copy_from_slice(&stale_manifest)),
        )
        .await
        .expect("stale CAS call");
        assert_eq!(result, EcstoreConditionalFileUpdate::Mismatch);
        install(&store, PAYLOAD_PATHS[1], &successor).await;
        install(&store, MANIFEST_PATHS[1], &stale_manifest[..20]).await;

        let reopened = disk(&root, "disk").await;
        let recovered = read_recovery_snapshot(std::slice::from_ref(&reopened), 4096)
            .await
            .expect("committed anchor after stale successor")
            .expect("committed snapshot");
        assert!(
            matches!(recovered, RecoverySnapshot::Committed(snapshot) if snapshot.sequence() == 1 && snapshot.payload() == committed),
            "failed or torn successor publication must not fall back to legacy"
        );
        assert_eq!(
            EcstoreDiskAPI::read_all(reopened.as_ref(), RUSTFS_META_BUCKET, MANIFEST_PATHS[0])
                .await
                .expect("old manifest retained")
                .as_ref(),
            manifest(owner, 1, &committed)
        );
        assert_eq!(
            EcstoreDiskAPI::read_all(reopened.as_ref(), RUSTFS_META_BUCKET, MRF_SCOPED_JOURNAL_PATH)
                .await
                .expect("legacy bytes retained")
                .as_ref(),
            legacy
        );
    }

    #[tokio::test]
    async fn committed_cleanup_removes_complete_checkpoint_at_or_below_sequence() {
        let root = TempDir::new().expect("test directory");
        let disk = disk(&root, "disk").await;
        let owner = Uuid::new_v4();
        let older = payload("older");
        let newer = payload("newer");
        commit(&disk, 0, owner, 3, &older).await;
        commit(&disk, 1, owner, 4, &newer).await;

        assert!(
            delete_committed_snapshots_through_on(std::slice::from_ref(&disk), owner, 3, 4096)
                .await
                .expect("delete old manifest"),
            "old committed manifest should be removed"
        );
        assert!(
            matches!(
                EcstoreDiskAPI::read_all(disk.as_ref(), RUSTFS_META_BUCKET, MANIFEST_PATHS[0]).await,
                Err(EcstoreDiskError::FileNotFound | EcstoreDiskError::VolumeNotFound)
            ),
            "old manifest is gone, so the old payload cannot become visible again"
        );
        assert!(
            matches!(
                EcstoreDiskAPI::read_all(disk.as_ref(), RUSTFS_META_BUCKET, PAYLOAD_PATHS[0]).await,
                Err(EcstoreDiskError::FileNotFound | EcstoreDiskError::VolumeNotFound)
            ),
            "old payload should be reclaimed after its manifest is removed"
        );
        assert_eq!(
            EcstoreDiskAPI::read_all(disk.as_ref(), RUSTFS_META_BUCKET, PAYLOAD_PATHS[1])
                .await
                .expect("newer payload retained")
                .as_ref(),
            newer
        );
        let recovered = read_committed(std::slice::from_ref(&disk), 4096)
            .await
            .expect("read newer commit")
            .expect("newer commit remains visible");
        assert_eq!(recovered.sequence(), 4);
        assert_eq!(recovered.payload(), newer);
    }

    #[tokio::test]
    async fn committed_cleanup_retains_manifest_when_payload_identity_mismatches() {
        let root = TempDir::new().expect("test directory");
        let disk = disk(&root, "disk").await;
        let owner = Uuid::new_v4();
        let declared = payload("declared");
        let actual = payload("actual");
        install(&disk, MANIFEST_PATHS[0], &manifest(owner, 3, &declared)).await;
        install(&disk, PAYLOAD_PATHS[0], &actual).await;

        assert!(
            matches!(
                delete_committed_snapshots_through_on(std::slice::from_ref(&disk), owner, 3, 4096).await,
                Err(SnapshotError::Corrupt)
            ),
            "cleanup must fail closed when the committed body no longer matches its manifest"
        );

        assert_eq!(
            EcstoreDiskAPI::read_all(disk.as_ref(), RUSTFS_META_BUCKET, MANIFEST_PATHS[0])
                .await
                .expect("mismatched manifest retained")
                .as_ref(),
            manifest(owner, 3, &declared)
        );
        assert_eq!(
            EcstoreDiskAPI::read_all(disk.as_ref(), RUSTFS_META_BUCKET, PAYLOAD_PATHS[0])
                .await
                .expect("mismatched payload retained")
                .as_ref(),
            actual
        );
    }

    #[tokio::test]
    async fn committed_cleanup_preserves_other_owner_manifests_within_sequence_window() {
        let root = TempDir::new().expect("test directory");
        let disk = disk(&root, "disk").await;
        let replay_owner = Uuid::new_v4();
        let other_owner = Uuid::new_v4();
        let replay_payload = payload("replay-owner");
        let other_payload = payload("other-owner");
        commit(&disk, 0, replay_owner, 9, &replay_payload).await;
        commit(&disk, 1, other_owner, 4, &other_payload).await;

        assert!(
            delete_committed_snapshots_through_on(std::slice::from_ref(&disk), replay_owner, 9, 4096)
                .await
                .expect("delete replay-owner manifest"),
            "the matched owner manifest should be removed"
        );

        assert!(
            matches!(
                EcstoreDiskAPI::read_all(disk.as_ref(), RUSTFS_META_BUCKET, MANIFEST_PATHS[0]).await,
                Err(EcstoreDiskError::FileNotFound | EcstoreDiskError::VolumeNotFound)
            ),
            "the replay owner's manifest is reclaimed"
        );
        assert!(
            matches!(
                EcstoreDiskAPI::read_all(disk.as_ref(), RUSTFS_META_BUCKET, PAYLOAD_PATHS[0]).await,
                Err(EcstoreDiskError::FileNotFound | EcstoreDiskError::VolumeNotFound)
            ),
            "the replay owner's payload is reclaimed"
        );
        assert_eq!(
            EcstoreDiskAPI::read_all(disk.as_ref(), RUSTFS_META_BUCKET, MANIFEST_PATHS[1])
                .await
                .expect("other owner manifest retained")
                .as_ref(),
            manifest(other_owner, 4, &other_payload)
        );
        assert_eq!(
            EcstoreDiskAPI::read_all(disk.as_ref(), RUSTFS_META_BUCKET, PAYLOAD_PATHS[1])
                .await
                .expect("other owner payload retained")
                .as_ref(),
            other_payload
        );
    }

    #[tokio::test]
    async fn legacy_import_requires_complete_consistent_replicas() {
        let root = TempDir::new().expect("test directory");
        let first = disk(&root, "first").await;
        let second = disk(&root, "second").await;
        let bytes = payload("object");
        for (disk, data) in [(&first, &bytes[..bytes.len() - 1]), (&second, bytes.as_slice())] {
            EcstoreDiskAPI::write_all(
                disk.as_ref(),
                RUSTFS_META_BUCKET,
                MRF_SCOPED_JOURNAL_PATH,
                EcstoreDiskBytes::copy_from_slice(data),
            )
            .await
            .expect("legacy fixture");
        }
        let disks = [first.clone(), second];
        assert!(
            matches!(read_recovery_snapshot(&disks, 4096).await.expect("intact legacy replica"), Some(RecoverySnapshot::Legacy(data)) if data == bytes)
        );
        EcstoreDiskAPI::write_all(first.as_ref(), RUSTFS_META_BUCKET, MRF_SCOPED_JOURNAL_PATH, payload("different").into())
            .await
            .expect("divergent fixture");
        assert!(matches!(read_recovery_snapshot(&disks, 4096).await, Err(SnapshotError::Conflict)));
    }

    #[tokio::test]
    async fn committed_inspection_leaves_payload_and_manifest_unchanged() {
        let root = TempDir::new().expect("test directory");
        let disk = disk(&root, "disk").await;
        let owner = Uuid::new_v4();
        let bytes = payload("object");
        commit(&disk, 0, owner, 3, &bytes).await;
        assert!(matches!(
            read_recovery_snapshot(std::slice::from_ref(&disk), 4096)
                .await
                .expect("new snapshot"),
            Some(RecoverySnapshot::Committed(_))
        ));
        assert_eq!(
            EcstoreDiskAPI::read_all(disk.as_ref(), RUSTFS_META_BUCKET, MANIFEST_PATHS[0])
                .await
                .expect("manifest retained")
                .as_ref(),
            manifest(owner, 3, &bytes)
        );
        assert_eq!(
            EcstoreDiskAPI::read_all(disk.as_ref(), RUSTFS_META_BUCKET, PAYLOAD_PATHS[0])
                .await
                .expect("payload retained")
                .as_ref(),
            bytes
        );
    }

    #[tokio::test]
    async fn committed_reader_resource_bounds_are_measured() {
        let root = TempDir::new().expect("test directory");
        let first = disk(&root, "first").await;
        let second = disk(&root, "second").await;
        let owner = Uuid::new_v4();
        let old = [payload("old-0"), payload("old-1")].concat();
        let new = [payload("new-0"), payload("new-1"), payload("new-2")].concat();
        commit(&first, 0, owner, 1, &old).await;
        commit(&second, 1, owner, 2, &new).await;

        let mut stats = SnapshotReadStats::default();
        let recovered = read_committed_with_stats(&[first, second], 4096, Some(&mut stats))
            .await
            .expect("read committed replicas")
            .expect("committed snapshot");

        assert_eq!(recovered.sequence(), 2);
        assert_eq!(recovered.payload(), new.as_slice());
        assert_eq!(recovered.manifest.payload_len, new.len());
        assert_eq!(stats.file_reads, 4, "only committed manifests and their payloads are materialized");
        assert_eq!(stats.bytes_read, (MANIFEST_LEN * 2) + old.len() + new.len());
        assert_eq!(
            stats.peak_file_bytes,
            new.len().max(MANIFEST_LEN),
            "reader peak allocation remains bounded by one manifest or payload file"
        );
    }

    #[tokio::test]
    async fn legacy_inspection_rejects_complete_subsets_and_scope_ambiguity() {
        let scoped = |set_index| {
            let intent = MrfIntent {
                bucket: Arc::from("bucket"),
                object: Arc::from("a"),
                version_id: None,
                kind: MrfKind::PartialWrite,
                delete_marker_purge: None,
                scope: Some(MrfScope {
                    pool_index: 0,
                    set_index,
                }),
                lease: None,
                enqueued_at_ms: 1234,
                attempts: 0,
            };
            let mut bytes = Vec::new();
            assert!(encode_intent(&intent, &mut bytes), "scoped fixture must encode");
            bytes
        };
        let mut superset = payload("a");
        superset.extend_from_slice(&payload("b"));
        for (case, first_bytes, second_bytes) in [
            ("complete-subset", payload("a"), superset),
            ("different-set", scoped(1), scoped(2)),
            ("unknown-scope", payload("a"), scoped(1)),
        ] {
            let root = TempDir::new().expect("test directory");
            let first = disk(&root, "first").await;
            let second = disk(&root, "second").await;
            for (disk, bytes) in [(&first, &first_bytes), (&second, &second_bytes)] {
                assert_eq!(decode_journal(bytes).1, 0, "{case}: complete fixture");
                EcstoreDiskAPI::write_all(
                    disk.as_ref(),
                    RUSTFS_META_BUCKET,
                    MRF_SCOPED_JOURNAL_PATH,
                    EcstoreDiskBytes::copy_from_slice(bytes),
                )
                .await
                .expect("write legacy replica");
            }
            for disks in [vec![first.clone(), second.clone()], vec![second.clone(), first.clone()]] {
                assert!(
                    matches!(read_recovery_snapshot(&disks, 4096).await, Err(SnapshotError::Conflict)),
                    "{case}: neither replica order proves a latest snapshot"
                );
            }
            for (disk, bytes) in [(&first, &first_bytes), (&second, &second_bytes)] {
                assert_eq!(
                    EcstoreDiskAPI::read_all(disk.as_ref(), RUSTFS_META_BUCKET, MRF_SCOPED_JOURNAL_PATH)
                        .await
                        .expect("legacy evidence retained")
                        .as_ref(),
                    bytes.as_slice(),
                    "{case}: inspection must preserve both source replicas"
                );
            }
        }
    }

    #[tokio::test]
    async fn oversized_or_corrupt_scoped_snapshot_never_falls_back_to_legacy() {
        let root = TempDir::new().expect("test directory");
        let disk = disk(&root, "disk").await;
        EcstoreDiskAPI::write_all(disk.as_ref(), RUSTFS_META_BUCKET, MRF_SCOPED_JOURNAL_PATH, vec![0; 1025].into())
            .await
            .expect("oversized fixture");
        EcstoreDiskAPI::write_all(disk.as_ref(), RUSTFS_META_BUCKET, MRF_JOURNAL_PATH, payload("old").into())
            .await
            .expect("legacy fixture");
        assert!(matches!(
            read_recovery_snapshot(std::slice::from_ref(&disk), 1024).await,
            Err(SnapshotError::TooLarge)
        ));
        assert!(matches!(read_recovery_snapshot(&[disk], 2048).await, Err(SnapshotError::Corrupt)));
    }

    #[tokio::test]
    async fn empty_legacy_replica_cannot_erase_records_in_a_torn_replica() {
        let root = TempDir::new().expect("test directory");
        let first = disk(&root, "first").await;
        let second = disk(&root, "second").await;
        let mut incomplete = payload("durable-object");
        incomplete.extend_from_slice(b"torn");
        EcstoreDiskAPI::write_all(first.as_ref(), RUSTFS_META_BUCKET, MRF_SCOPED_JOURNAL_PATH, Vec::new().into())
            .await
            .expect("empty truncated replica");
        EcstoreDiskAPI::write_all(second.as_ref(), RUSTFS_META_BUCKET, MRF_SCOPED_JOURNAL_PATH, incomplete.clone().into())
            .await
            .expect("records and torn tail");
        for disks in [vec![first.clone(), second.clone()], vec![second.clone(), first.clone()]] {
            assert!(matches!(read_recovery_snapshot(&disks, 4096).await, Err(SnapshotError::Corrupt)));
        }
        assert_eq!(
            EcstoreDiskAPI::read_all(second.as_ref(), RUSTFS_META_BUCKET, MRF_SCOPED_JOURNAL_PATH)
                .await
                .expect("recovery anchor preserved")
                .as_ref(),
            incomplete
        );
    }

    #[tokio::test]
    async fn unreadable_commit_record_never_implies_legacy_only() {
        let root = TempDir::new().expect("test directory");
        let disk = disk(&root, "disk").await;
        let legacy = payload("old");
        EcstoreDiskAPI::write_all(disk.as_ref(), RUSTFS_META_BUCKET, MRF_JOURNAL_PATH, legacy.clone().into())
            .await
            .expect("legacy fixture");
        // Opening a directory as a record either fails at open or at read,
        // depending on the platform. Neither outcome proves absence.
        std::fs::create_dir(root.path().join("disk").join(RUSTFS_META_BUCKET).join(MANIFEST_PATHS[0]))
            .expect("unreadable manifest fixture");
        let recovered = read_recovery_snapshot(std::slice::from_ref(&disk), 4096).await;
        assert!(
            matches!(recovered, Err(SnapshotError::Disk(_) | SnapshotError::Read(_))),
            "must preserve unavailable proof: {recovered:?}"
        );
        assert_eq!(
            EcstoreDiskAPI::read_all(disk.as_ref(), RUSTFS_META_BUCKET, MRF_JOURNAL_PATH)
                .await
                .expect("legacy remains")
                .as_ref(),
            legacy
        );
    }

    #[tokio::test]
    async fn slow_fourth_disk_sole_newer_checkpoint_and_future_manifest_are_preserved_across_recovery() {
        const COMPANIONS: [&str; 2] = [".heal-mrf-lifecycle.0.bin", ".heal-mrf-lifecycle.1.bin"];

        let root = TempDir::new().expect("test directory");
        let fast_0 = disk(&root, "fast-0").await;
        let fast_1 = disk(&root, "fast-1").await;
        let fast_2 = disk(&root, "fast-2").await;
        let slow_3 = disk(&root, "slow-3").await;
        let slow_path = EcstoreDiskAPI::path(slow_3.as_ref());

        let owner = Uuid::new_v4();
        let gen_n_payload = payload("gen-n-old-responsibility");
        let gen_next_payload = [payload("gen-next-repair-a"), payload("gen-next-repair-b")].concat();
        let gen_next_companion = b"gen-next-lifecycle-state";

        // 3 fast disks hold generation N; only the 4th slow disk holds generation N+1
        // and its paired companion as the sole surviving committed replica.
        for fast in [&fast_0, &fast_1, &fast_2] {
            commit(fast, 0, owner, 10, &gen_n_payload).await;
        }
        commit(&slow_3, 1, owner, 11, &gen_next_payload).await;
        install(&slow_3, COMPANIONS[1], gen_next_companion).await;

        let disks = [fast_0, fast_1, fast_2, slow_3.clone()];

        // Even if the 4th disk was previously cooled down on the write path,
        // recovery must still inspect it and wait past the old 250ms post-quorum grace.
        let cooled = journal_disk_io_bounded(
            &disks,
            |disk| {
                let slow_path = slow_path.clone();
                async move {
                    if EcstoreDiskAPI::path(disk.as_ref()) == slow_path {
                        tokio::time::sleep(std::time::Duration::from_secs(10)).await;
                    }
                    Ok::<(), ()>(())
                }
            },
            Result::is_ok,
        )
        .await;
        assert_eq!(cooled.len(), 3, "write-path bounded IO should cool down stalled 4th disk");

        // Delay the 4th disk by 300ms (beyond the old 250ms MRF_JOURNAL_POST_QUORUM_GRACE).
        let delay = std::time::Duration::from_millis(300);
        let recovered = TEST_RECOVERY_DISK_DELAY
            .scope((slow_path.clone(), delay), async {
                let mut stats = SnapshotReadStats::default();
                read_committed_with_stats(&disks, 4096, Some(&mut stats)).await
            })
            .await
            .expect("recovery read must wait for slow 4th disk")
            .expect("newer committed snapshot on slow 4th disk must be selected");

        assert_eq!(recovered.owner(), owner);
        assert_eq!(recovered.sequence(), 11);
        assert_eq!(recovered.slot(), 1);
        assert_eq!(recovered.payload(), gen_next_payload.as_slice());
        let (intents, truncated) = decode_journal(recovered.payload());
        assert_eq!(truncated, 0);
        assert_eq!(intents.len(), 2, "all repair responsibilities from generation N+1 must be preserved");
        assert_eq!(intents[0].object.as_ref(), "gen-next-repair-a");
        assert_eq!(intents[1].object.as_ref(), "gen-next-repair-b");

        let companion = TEST_RECOVERY_DISK_DELAY
            .scope((slow_path.clone(), delay), async {
                read_committed_companion(&disks, owner, 11, &COMPANIONS, 4096, 4096).await
            })
            .await
            .expect("companion recovery must wait for slow 4th disk")
            .expect("sole companion replica on slow 4th disk must be preserved");
        assert_eq!(companion.as_slice(), gen_next_companion);

        // An unsupported future manifest residing only on the slow 4th disk must
        // also surface as SnapshotError::Unsupported instead of being hidden by
        // the 3 fast stale replicas.
        let mut future = manifest(owner, 12, &gen_next_payload);
        future[8] = VERSION + 1;
        install(&slow_3, MANIFEST_PATHS[0], &future).await;
        let unsupported = TEST_RECOVERY_DISK_DELAY
            .scope((slow_path, delay), async { read_committed_with_stats(&disks, 4096, None).await })
            .await;
        assert!(
            matches!(unsupported, Err(SnapshotError::Unsupported)),
            "slow 4th disk's unsupported future manifest must not be hidden: {unsupported:?}"
        );
    }

    #[tokio::test]
    async fn manifest_timeout_past_recovery_window_defers_replay_and_publication() {
        const COMPANIONS: [&str; 2] = [".heal-mrf-lifecycle.0.bin", ".heal-mrf-lifecycle.1.bin"];

        let root = TempDir::new().expect("test directory");
        let fast_0 = disk(&root, "fast-0").await;
        let fast_1 = disk(&root, "fast-1").await;
        let fast_2 = disk(&root, "fast-2").await;
        let slow_3 = disk(&root, "slow-3").await;
        let slow_path = EcstoreDiskAPI::path(slow_3.as_ref());

        let owner = Uuid::new_v4();
        let gen_1 = payload("gen-1-older");
        let gen_2 = payload("gen-2-newer");
        let gen_3 = payload("gen-3-attempted-publish");

        for fast in [&fast_0, &fast_1, &fast_2] {
            commit(fast, 0, owner, 1, &gen_1).await;
        }
        install(&fast_0, COMPANIONS[0], b"gen-1-companion").await;
        commit(&slow_3, 1, owner, 2, &gen_2).await;
        install(&slow_3, COMPANIONS[1], b"gen-2-companion").await;

        let disks = [fast_0.clone(), fast_1.clone(), fast_2.clone(), slow_3.clone()];
        let timeout_delay = MRF_JOURNAL_RECOVERY_DISK_TIMEOUT + std::time::Duration::from_secs(1);

        // Cross the actual MRF_JOURNAL_RECOVERY_DISK_TIMEOUT on the slow 4th disk's
        // manifest read. Even though 3 fast disks hold valid generation 1, neither
        // committed replay nor recovery/companion inspection may accept it.
        let started = std::time::Instant::now();
        let mut stats = SnapshotReadStats::default();
        let (committed, recovery, companion) = TEST_RECOVERY_DISK_DELAY
            .scope((slow_path.clone(), timeout_delay), async {
                tokio::join!(
                    read_committed_with_stats(&disks, 4096, Some(&mut stats)),
                    read_recovery_snapshot(&disks, 4096),
                    read_committed_companion(&disks, owner, 1, &COMPANIONS, 4096, 4096),
                )
            })
            .await;
        assert!(
            started.elapsed() >= MRF_JOURNAL_RECOVERY_DISK_TIMEOUT,
            "manifest timeout test must cross MRF_JOURNAL_RECOVERY_DISK_TIMEOUT (elapsed {:?})",
            started.elapsed()
        );
        assert_eq!(
            stats.file_reads, 4,
            "3 fast disks must have loaded their seq=1 manifests and shared payload before slow_3 timed out"
        );
        assert!(
            matches!(committed, Err(SnapshotError::Read(ref err)) if err.kind() == std::io::ErrorKind::TimedOut),
            "timed-out manifest scan must fail closed instead of accepting seq=1: {committed:?}"
        );
        assert!(
            matches!(recovery, Err(SnapshotError::Read(ref err)) if err.kind() == std::io::ErrorKind::TimedOut),
            "recovery inspection must defer on timed-out manifest scan: {recovery:?}"
        );
        assert!(
            matches!(companion, Err(SnapshotError::Read(ref err)) if err.kind() == std::io::ErrorKind::TimedOut),
            "companion scan must defer when a replica times out: {companion:?}"
        );

        // Publication must also defer instead of picking a slot from the stale scan.
        let published = TEST_RECOVERY_DISK_DELAY
            .scope((slow_path, timeout_delay), async {
                publish_committed_snapshot(&disks, owner, 3, &gen_3, 4096).await
            })
            .await;
        assert!(
            matches!(published, Err(SnapshotError::Read(ref err)) if err.kind() == std::io::ErrorKind::TimedOut),
            "publication must fail closed when manifest scan times out: {published:?}"
        );
        for fast in [&fast_0, &fast_1, &fast_2] {
            assert!(
                matches!(
                    EcstoreDiskAPI::read_all(fast.as_ref(), RUSTFS_META_BUCKET, MANIFEST_PATHS[1]).await,
                    Err(EcstoreDiskError::FileNotFound | EcstoreDiskError::VolumeNotFound)
                ),
                "deferred publication must not write slot 1 manifest on fast peers"
            );
            assert!(
                matches!(
                    EcstoreDiskAPI::read_all(fast.as_ref(), RUSTFS_META_BUCKET, PAYLOAD_PATHS[1]).await,
                    Err(EcstoreDiskError::FileNotFound | EcstoreDiskError::VolumeNotFound)
                ),
                "deferred publication must not stage slot 1 payload on fast peers"
            );
        }
        assert_eq!(
            EcstoreDiskAPI::read_all(slow_3.as_ref(), RUSTFS_META_BUCKET, PAYLOAD_PATHS[1])
                .await
                .expect("slow disk seq=2 payload must remain intact")
                .as_ref(),
            gen_2.as_slice()
        );

        // Once the slow disk responds normally, generation 2 is recovered intact.
        let recovered = read_committed(&disks, 4096)
            .await
            .expect("scan succeeds once slow disk recovers")
            .expect("generation 2 must be recovered");
        assert_eq!(recovered.sequence(), 2);
        assert_eq!(recovered.payload(), gen_2.as_slice());
    }

    #[tokio::test]
    async fn newer_manifest_with_payload_timeout_never_accepts_older_generation() {
        let root = TempDir::new().expect("test directory");
        let fast_0 = disk(&root, "fast-0").await;
        let fast_1 = disk(&root, "fast-1").await;
        let fast_2 = disk(&root, "fast-2").await;
        let slow_3 = disk(&root, "slow-3").await;
        let slow_path = EcstoreDiskAPI::path(slow_3.as_ref());

        let owner = Uuid::new_v4();
        let gen_1 = payload("gen-1-older");
        let gen_2 = payload("gen-2-newer");
        let gen_3 = payload("gen-3-attempted-publish");

        for fast in [&fast_0, &fast_1, &fast_2] {
            commit(fast, 0, owner, 1, &gen_1).await;
        }
        commit(&slow_3, 1, owner, 2, &gen_2).await;

        let disks = [fast_0.clone(), fast_1.clone(), fast_2.clone(), slow_3.clone()];
        let reversed = [slow_3.clone(), fast_0.clone(), fast_1.clone(), fast_2.clone()];
        let timeout_delay = MRF_JOURNAL_RECOVERY_DISK_TIMEOUT + std::time::Duration::from_secs(1);

        // Disk 3 serves its seq=2 manifest promptly, then stalls ONLY on its
        // payload read past MRF_JOURNAL_RECOVERY_DISK_TIMEOUT. Neither disk order
        // may accept the older seq=1 snapshot from fast_0..2 as authoritative.
        let started = std::time::Instant::now();
        let mut stats_fwd = SnapshotReadStats::default();
        let mut stats_rev = SnapshotReadStats::default();
        let (fwd, rev, recovery) = TEST_RECOVERY_PAYLOAD_DELAY
            .scope((slow_path.clone(), timeout_delay), async {
                tokio::join!(
                    read_committed_with_stats(&disks, 4096, Some(&mut stats_fwd)),
                    read_committed_with_stats(&reversed, 4096, Some(&mut stats_rev)),
                    read_recovery_snapshot(&disks, 4096),
                )
            })
            .await;
        assert!(
            started.elapsed() >= MRF_JOURNAL_RECOVERY_DISK_TIMEOUT,
            "payload timeout test must cross MRF_JOURNAL_RECOVERY_DISK_TIMEOUT (elapsed {:?})",
            started.elapsed()
        );
        assert_eq!(
            stats_fwd.file_reads, 5,
            "forward scan must decode slow_3's seq=2 manifest after loading seq=1 from fast peers"
        );
        assert_eq!(
            stats_rev.file_reads, 5,
            "reverse scan must decode slow_3's seq=2 manifest and load seq=1 from fast peers"
        );
        assert!(
            matches!(fwd, Err(SnapshotError::Read(ref err)) if err.kind() == std::io::ErrorKind::TimedOut),
            "forward scan with timed-out newer payload must never accept seq=1: {fwd:?}"
        );
        assert!(
            matches!(rev, Err(SnapshotError::Read(ref err)) if err.kind() == std::io::ErrorKind::TimedOut),
            "reverse scan with timed-out newer payload must never accept seq=1: {rev:?}"
        );
        assert!(
            matches!(recovery, Err(SnapshotError::Read(ref err)) if err.kind() == std::io::ErrorKind::TimedOut),
            "recovery scan with timed-out newer payload must fail closed: {recovery:?}"
        );

        // Publication must also defer when a known newer manifest's payload times out.
        let published = TEST_RECOVERY_PAYLOAD_DELAY
            .scope((slow_path, timeout_delay), async {
                publish_committed_snapshot(&disks, owner, 3, &gen_3, 4096).await
            })
            .await;
        assert!(
            matches!(published, Err(SnapshotError::Read(ref err)) if err.kind() == std::io::ErrorKind::TimedOut),
            "publication must fail closed when newer manifest payload times out: {published:?}"
        );
        for fast in [&fast_0, &fast_1, &fast_2] {
            assert!(
                matches!(
                    EcstoreDiskAPI::read_all(fast.as_ref(), RUSTFS_META_BUCKET, MANIFEST_PATHS[1]).await,
                    Err(EcstoreDiskError::FileNotFound | EcstoreDiskError::VolumeNotFound)
                ),
                "deferred publication must not write slot 1 manifest on fast peers"
            );
            assert!(
                matches!(
                    EcstoreDiskAPI::read_all(fast.as_ref(), RUSTFS_META_BUCKET, PAYLOAD_PATHS[1]).await,
                    Err(EcstoreDiskError::FileNotFound | EcstoreDiskError::VolumeNotFound)
                ),
                "deferred publication must not stage slot 1 payload on fast peers"
            );
        }
        assert_eq!(
            EcstoreDiskAPI::read_all(slow_3.as_ref(), RUSTFS_META_BUCKET, PAYLOAD_PATHS[1])
                .await
                .expect("slow disk seq=2 payload must remain intact")
                .as_ref(),
            gen_2.as_slice()
        );
    }

    #[tokio::test]
    async fn verified_corrupt_newer_payload_still_falls_back_to_valid_committed_snapshot() {
        let root = TempDir::new().expect("test directory");
        let fast_0 = disk(&root, "fast-0").await;
        let fast_1 = disk(&root, "fast-1").await;
        let fast_2 = disk(&root, "fast-2").await;
        let corrupt_3 = disk(&root, "corrupt-3").await;

        let owner = Uuid::new_v4();
        let gen_1 = payload("gen-1-valid");
        let gen_2 = payload("gen-2-corrupt-payload");
        let gen_3 = payload("gen-3-successor");

        for fast in [&fast_0, &fast_1, &fast_2] {
            commit(fast, 0, owner, 1, &gen_1).await;
        }
        let mut corrupt_bytes = gen_2.clone();
        corrupt_bytes[0] ^= 0xff;
        install(&corrupt_3, PAYLOAD_PATHS[1], &corrupt_bytes).await;
        install(&corrupt_3, MANIFEST_PATHS[1], &manifest(owner, 2, &gen_2)).await;

        let mut disks = [fast_0, fast_1, fast_2, corrupt_3];
        for _ in 0..2 {
            let recovered = read_committed(&disks, 4096)
                .await
                .expect("verified corrupt payload on one disk must fall back to valid committed snapshot")
                .expect("valid seq=1 snapshot must be selected");
            assert_eq!(recovered.sequence(), 1);
            assert_eq!(recovered.slot(), 0);
            assert_eq!(recovered.payload(), gen_1.as_slice());
            disks.reverse();
        }

        let publication = publish_committed_snapshot(&disks, owner, 3, &gen_3, 4096)
            .await
            .expect("verified corrupt payload must not block successor publication");
        assert_eq!(publication.sequence, 3);
        assert_eq!(publication.slot, 1);
        assert!(
            publication.manifest_replicas >= 1,
            "healthy replicas should commit successor: {publication:?}"
        );
        let recovered = read_committed(&disks, 4096)
            .await
            .expect("read successor after publication")
            .expect("successor committed");
        assert_eq!(recovered.sequence(), 3);
        assert_eq!(recovered.payload(), gen_3.as_slice());
    }
}
