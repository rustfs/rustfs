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

//! Append-only admission segments for durable MRF partial-write admissions.
//!
//! Each segment is a durable append-only file bound to one committed checkpoint
//! generation `(owner, base_sequence)` and a contiguous segment sequence. A
//! segment stores CRC-framed input batches plus the freshly admitted Active
//! responsibility records. An acknowledged batch is replicated to every active
//! local journal disk before the caller is acknowledged. Replay validates every
//! complete batch, discards only an incomplete trailing batch on a torn tail, and
//! fails closed on a missing middle segment, invalid complete data, or conflicting
//! replica contents.

use super::*;
use crate::heal::RUSTFS_META_BUCKET;
use crate::heal::storage_api::owner::EcstoreDiskAPI;
use std::collections::{BTreeMap, BTreeSet};

pub(super) const ADMISSION_LOG_DIR: &str = "buckets/.heal/mrf/admissions";
const ADMISSION_LOG_PREFIX: &str = "admission-";
const ADMISSION_LOG_MAGIC: &[u8; 8] = b"RFMRAL02";
const ADMISSION_LOG_VERSION: u8 = 2;
const ADMISSION_LOG_HEADER_PREFIX_LEN: usize = 8 + 1 + 16 + 8 + 8;
const ADMISSION_LOG_HEADER_LEN: usize = ADMISSION_LOG_HEADER_PREFIX_LEN + 4;
const ADMISSION_LOG_BATCH_MAGIC: &[u8; 8] = b"RFMRAB02";
const ADMISSION_LOG_BATCH_HEADER_LEN: usize = 8 + 4 + 4;
const ADMISSION_LOG_BATCH_CRC_LEN: usize = 4;
const ADMISSION_LOG_MAX_INTENT_BYTES: usize = 16 * 1024 * 1024;
const ADMISSION_LOG_MAX_BATCH_BYTES: usize = 64 * 1024 * 1024;

#[derive(Debug, Clone)]
pub(super) struct AdmissionRecord {
    pub intent: MrfIntent,
    pub responsibility_id: Uuid,
    pub source_bucket_incarnation_id: Option<Uuid>,
}

#[derive(Debug)]
struct CurrentAdmissionSegment {
    path: String,
    bytes: usize,
}

#[derive(Default)]
pub(super) struct AdmissionLogState {
    current_segment: Option<CurrentAdmissionSegment>,
    next_segment_sequence: u64,
    bytes_since_checkpoint: usize,
    poisoned: bool,
    last_append_ms: Option<u64>,
    pub(super) has_segments: bool,
    pub(super) gc_pending: bool,
}

impl AdmissionLogState {
    pub(super) fn reset_for_new_baseline(&mut self) {
        if self.has_segments {
            self.gc_pending = true;
        }
        self.current_segment = None;
        self.next_segment_sequence = 1;
        self.bytes_since_checkpoint = 0;
        self.poisoned = false;
        self.last_append_ms = None;
        self.has_segments = false;
    }

    pub(super) fn recently_appended(&self, now_ms: u64, quiet_ms: u64) -> bool {
        self.last_append_ms.is_some_and(|last| now_ms.saturating_sub(last) < quiet_ms)
    }

    pub(super) fn covered_segments_deleted(&mut self) {
        self.gc_pending = false;
        self.has_segments = self.current_segment.is_some();
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum AdmissionLogError {
    Invalid,
    Conflict,
    NewerCheckpoint,
}

impl std::fmt::Display for AdmissionLogError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Invalid => formatter.write_str("invalid record or checksum"),
            Self::Conflict => formatter.write_str("conflicting replica segments"),
            Self::NewerCheckpoint => formatter.write_str("segment belongs to a newer checkpoint"),
        }
    }
}

impl std::error::Error for AdmissionLogError {}

#[derive(Default)]
pub(super) struct ReplayedSegments {
    pub records: Vec<AdmissionRecord>,
    pub present: bool,
}

struct SegmentCandidate {
    records: Vec<AdmissionRecord>,
    fingerprints: Vec<[u8; 32]>,
    encoded_len: usize,
    truncated: usize,
}

fn segment_file_name(owner: Uuid, base_sequence: u64, segment_sequence: u64) -> String {
    format!("{ADMISSION_LOG_PREFIX}{owner}-{base_sequence}-{segment_sequence}.bin")
}

fn segment_path(owner: Uuid, base_sequence: u64, segment_sequence: u64) -> String {
    format!("{ADMISSION_LOG_DIR}/{}", segment_file_name(owner, base_sequence, segment_sequence))
}

fn parse_segment_name(name: &str) -> Option<(Uuid, u64, u64)> {
    let body = name.strip_prefix(ADMISSION_LOG_PREFIX)?.strip_suffix(".bin")?;
    let mut parts = body.rsplitn(3, '-');
    let segment_sequence = parts.next()?.parse::<u64>().ok()?;
    let base_sequence = parts.next()?.parse::<u64>().ok()?;
    let owner = Uuid::parse_str(parts.next()?).ok()?;
    if owner.is_nil() || base_sequence == 0 || segment_sequence == 0 {
        return None;
    }
    Some((owner, base_sequence, segment_sequence))
}

fn encode_header(owner: Uuid, base_sequence: u64, segment_sequence: u64) -> Option<Vec<u8>> {
    if owner.is_nil() || base_sequence == 0 || segment_sequence == 0 {
        return None;
    }
    let mut header = Vec::with_capacity(ADMISSION_LOG_HEADER_LEN);
    header.extend_from_slice(ADMISSION_LOG_MAGIC);
    header.push(ADMISSION_LOG_VERSION);
    header.extend_from_slice(owner.as_bytes());
    header.extend_from_slice(&base_sequence.to_le_bytes());
    header.extend_from_slice(&segment_sequence.to_le_bytes());
    let crc = super::record_crc(&header)?;
    header.extend_from_slice(&crc.to_le_bytes());
    Some(header)
}

fn encode_record(record: &AdmissionRecord, out: &mut Vec<u8>) -> bool {
    let start = out.len();
    if record.responsibility_id.is_nil() || record.source_bucket_incarnation_id.is_some_and(|source| source.is_nil()) {
        return false;
    }
    let mut intent_bytes = Vec::new();
    if !super::encode_intent(&record.intent, &mut intent_bytes) {
        return false;
    }
    let Ok(intent_len) = u32::try_from(intent_bytes.len()) else {
        return false;
    };
    if intent_bytes.len() > ADMISSION_LOG_MAX_INTENT_BYTES {
        return false;
    }
    out.extend_from_slice(record.responsibility_id.as_bytes());
    match record.source_bucket_incarnation_id {
        Some(source) => {
            out.push(1);
            out.extend_from_slice(source.as_bytes());
        }
        None => out.push(0),
    }
    out.extend_from_slice(&intent_len.to_le_bytes());
    out.extend_from_slice(&intent_bytes);
    let Some(crc) = super::record_crc(&out[start..]) else {
        out.truncate(start);
        return false;
    };
    out.extend_from_slice(&crc.to_le_bytes());
    true
}

fn encode_record_frames(records: &[AdmissionRecord]) -> Option<Vec<u8>> {
    let mut frames = Vec::new();
    for record in records {
        if !encode_record(record, &mut frames) {
            return None;
        }
    }
    Some(frames)
}

fn encode_batch(frames: &[u8]) -> Option<Vec<u8>> {
    if frames.is_empty() || frames.len() > ADMISSION_LOG_MAX_BATCH_BYTES {
        return None;
    }
    let Ok(frames_len) = u32::try_from(frames.len()) else {
        return None;
    };
    let mut header = Vec::with_capacity(ADMISSION_LOG_BATCH_HEADER_LEN);
    header.extend_from_slice(ADMISSION_LOG_BATCH_MAGIC);
    header.extend_from_slice(&frames_len.to_le_bytes());
    let header_crc = super::record_crc(&header)?;
    header.extend_from_slice(&header_crc.to_le_bytes());
    let frames_crc = super::record_crc(frames)?;
    let mut batch = Vec::with_capacity(
        ADMISSION_LOG_BATCH_HEADER_LEN
            .saturating_add(frames.len())
            .saturating_add(ADMISSION_LOG_BATCH_CRC_LEN),
    );
    batch.extend_from_slice(&header);
    batch.extend_from_slice(frames);
    batch.extend_from_slice(&frames_crc.to_le_bytes());
    Some(batch)
}

fn decode_record_frame(
    frames: &[u8],
    cursor: &mut usize,
    records: &mut Vec<AdmissionRecord>,
    fingerprints: &mut Vec<[u8; 32]>,
) -> Result<(), AdmissionLogError> {
    let start = *cursor;
    if frames.len().saturating_sub(start) < 16 + 1 + 4 + 4 {
        return Err(AdmissionLogError::Invalid);
    }
    let responsibility_id = Uuid::from_slice(&frames[start..start + 16]).map_err(|_| AdmissionLogError::Invalid)?;
    if responsibility_id.is_nil() {
        return Err(AdmissionLogError::Invalid);
    }
    let mut position = start + 16;
    let source_bucket_incarnation_id = match frames[position] {
        0 => {
            position += 1;
            None
        }
        1 => {
            if frames.len().saturating_sub(position + 1) < 16 {
                return Err(AdmissionLogError::Invalid);
            }
            let source = Uuid::from_slice(&frames[position + 1..position + 17]).map_err(|_| AdmissionLogError::Invalid)?;
            if source.is_nil() {
                return Err(AdmissionLogError::Invalid);
            }
            position += 17;
            Some(source)
        }
        _ => return Err(AdmissionLogError::Invalid),
    };
    if frames.len().saturating_sub(position) < 4 {
        return Err(AdmissionLogError::Invalid);
    }
    let intent_len = usize::try_from(u32::from_le_bytes(
        frames[position..position + 4]
            .try_into()
            .map_err(|_| AdmissionLogError::Invalid)?,
    ))
    .map_err(|_| AdmissionLogError::Invalid)?;
    position += 4;
    if intent_len == 0
        || intent_len > ADMISSION_LOG_MAX_INTENT_BYTES
        || frames.len().saturating_sub(position) < intent_len.saturating_add(4)
    {
        return Err(AdmissionLogError::Invalid);
    }
    let intent_end = position + intent_len;
    let frame_end = intent_end + 4;
    let stored_crc = u32::from_le_bytes(
        frames[intent_end..frame_end]
            .try_into()
            .map_err(|_| AdmissionLogError::Invalid)?,
    );
    if super::record_crc(&frames[start..intent_end]) != Some(stored_crc) {
        return Err(AdmissionLogError::Invalid);
    }
    let intent_bytes = &frames[position..intent_end];
    let Some((journal_record, consumed)) = super::decode_one(intent_bytes) else {
        return Err(AdmissionLogError::Invalid);
    };
    if consumed != intent_len {
        return Err(AdmissionLogError::Invalid);
    }
    let intent = MrfIntent::from(journal_record);
    if !intent.kind.is_durable() || intent.bucket.is_empty() || intent.object.is_empty() {
        return Err(AdmissionLogError::Invalid);
    }
    records.push(AdmissionRecord {
        intent,
        responsibility_id,
        source_bucket_incarnation_id,
    });
    fingerprints.push(sha2::Sha256::digest(&frames[start..frame_end]).into());
    *cursor = frame_end;
    Ok(())
}

fn decode_segment(
    bytes: &[u8],
    expected_owner: Uuid,
    expected_base_sequence: u64,
    expected_segment_sequence: u64,
) -> Result<SegmentCandidate, AdmissionLogError> {
    let expected_header =
        encode_header(expected_owner, expected_base_sequence, expected_segment_sequence).ok_or(AdmissionLogError::Invalid)?;
    if bytes.len() < ADMISSION_LOG_HEADER_LEN {
        if expected_header.starts_with(bytes) {
            return Ok(SegmentCandidate {
                records: Vec::new(),
                fingerprints: Vec::new(),
                encoded_len: bytes.len(),
                truncated: ADMISSION_LOG_HEADER_LEN.saturating_sub(bytes.len()),
            });
        }
        return Err(AdmissionLogError::Invalid);
    }
    if &bytes[..ADMISSION_LOG_HEADER_LEN] != expected_header.as_slice() {
        return Err(AdmissionLogError::Invalid);
    }

    let mut records = Vec::new();
    let mut fingerprints = Vec::new();
    let mut cursor = ADMISSION_LOG_HEADER_LEN;
    let mut encoded_len = ADMISSION_LOG_HEADER_LEN;
    let mut truncated = 0;
    while cursor < bytes.len() {
        let remaining = bytes.len().saturating_sub(cursor);
        if remaining < ADMISSION_LOG_BATCH_HEADER_LEN {
            truncated = remaining;
            break;
        }
        let batch_start = cursor;
        if &bytes[batch_start..batch_start + 8] != ADMISSION_LOG_BATCH_MAGIC {
            return Err(AdmissionLogError::Invalid);
        }
        let stored_header_crc = u32::from_le_bytes(
            bytes[batch_start + 12..batch_start + 16]
                .try_into()
                .map_err(|_| AdmissionLogError::Invalid)?,
        );
        if super::record_crc(&bytes[batch_start..batch_start + 12]) != Some(stored_header_crc) {
            return Err(AdmissionLogError::Invalid);
        }
        let frames_len = usize::try_from(u32::from_le_bytes(
            bytes[batch_start + 8..batch_start + 12]
                .try_into()
                .map_err(|_| AdmissionLogError::Invalid)?,
        ))
        .map_err(|_| AdmissionLogError::Invalid)?;
        if frames_len == 0 || frames_len > ADMISSION_LOG_MAX_BATCH_BYTES {
            return Err(AdmissionLogError::Invalid);
        }
        let frames_start = batch_start + ADMISSION_LOG_BATCH_HEADER_LEN;
        let batch_len = frames_len.saturating_add(ADMISSION_LOG_BATCH_CRC_LEN);
        if remaining.saturating_sub(ADMISSION_LOG_BATCH_HEADER_LEN) < batch_len {
            truncated = remaining;
            break;
        }
        let frames = &bytes[frames_start..frames_start + frames_len];
        let frames_crc_start = frames_start + frames_len;
        let stored_frames_crc = u32::from_le_bytes(
            bytes[frames_crc_start..frames_crc_start + ADMISSION_LOG_BATCH_CRC_LEN]
                .try_into()
                .map_err(|_| AdmissionLogError::Invalid)?,
        );
        if super::record_crc(frames) != Some(stored_frames_crc) {
            return Err(AdmissionLogError::Invalid);
        }
        let mut frame_cursor = 0;
        while frame_cursor < frames.len() {
            decode_record_frame(frames, &mut frame_cursor, &mut records, &mut fingerprints)?;
        }
        cursor = frames_crc_start + ADMISSION_LOG_BATCH_CRC_LEN;
        encoded_len = cursor;
        truncated = 0;
    }
    if truncated == 0 && records.is_empty() && cursor == ADMISSION_LOG_HEADER_LEN {
        // A segment is created with at least one batch; a header with no batch
        // can only be an interrupted creation.
        truncated = 1;
    }
    if truncated == 0 {
        truncated = bytes.len().saturating_sub(encoded_len);
    }
    Ok(SegmentCandidate {
        records,
        fingerprints,
        encoded_len,
        truncated,
    })
}

pub(super) async fn has_segments() -> Result<bool, AdmissionLogError> {
    Ok(!list_segment_names().await?.is_empty())
}

async fn list_segment_names() -> Result<BTreeSet<String>, AdmissionLogError> {
    let disks = super::journal_disks().await;
    let results = super::journal_disk_io_all_bounded(&disks, |disk| async move {
        EcstoreDiskAPI::list_dir(disk.as_ref(), "", RUSTFS_META_BUCKET, ADMISSION_LOG_DIR, -1).await
    })
    .await;
    merge_segment_names(results.into_iter().map(|(_, result)| match result {
        Ok(result) => result,
        Err(_) => Err(crate::heal::DiskError::Timeout),
    }))
}

fn is_unavailable_segment_replica_error(error: &crate::heal::DiskError) -> bool {
    matches!(
        error,
        crate::heal::DiskError::FileNotFound
            | crate::heal::DiskError::VolumeNotFound
            | crate::heal::DiskError::PathNotFound
            | crate::heal::DiskError::DiskNotFound
            | crate::heal::DiskError::FaultyDisk
            | crate::heal::DiskError::FaultyRemoteDisk
            | crate::heal::DiskError::Timeout
            | crate::heal::DiskError::DiskOngoingReq
            | crate::heal::DiskError::SourceStalled
            | crate::heal::DiskError::TooManyOpenFiles
            | crate::heal::DiskError::ErasureReadQuorum
            | crate::heal::DiskError::ErasureWriteQuorum
            | crate::heal::DiskError::RemoteClientUnavailable(_)
    )
}

fn merge_segment_names<I>(results: I) -> Result<BTreeSet<String>, AdmissionLogError>
where
    I: IntoIterator<Item = Result<Vec<String>, crate::heal::DiskError>>,
{
    let mut names = BTreeSet::new();
    let mut saw_listing = false;
    let mut unavailable = false;
    for result in results {
        match result {
            Ok(entries) => {
                saw_listing = true;
                for entry in entries {
                    if !entry.ends_with('/') && entry.starts_with(ADMISSION_LOG_PREFIX) {
                        names.insert(entry);
                    }
                }
            }
            Err(crate::heal::DiskError::FileNotFound | crate::heal::DiskError::VolumeNotFound) => {
                // Absence of the segment directory is a complete response: the
                // last cleanup removes the directory along with the last segment.
                saw_listing = true;
            }
            Err(error) if is_unavailable_segment_replica_error(&error) => unavailable = true,
            Err(_) => return Err(AdmissionLogError::Invalid),
        }
    }
    // An unavailable replica is tolerated only when another replica produced a
    // complete listing (including proof that the segment directory is absent);
    // with no complete response, absence is unproven and replay must fail closed.
    if unavailable && !saw_listing {
        return Err(AdmissionLogError::Invalid);
    }
    Ok(names)
}

fn append_targets_supported(local_flags: impl IntoIterator<Item = bool>) -> bool {
    let mut any = false;
    for local in local_flags {
        any = true;
        if !local {
            return false;
        }
    }
    any
}

fn journal_supports_append(disks: &[super::DiskStore]) -> bool {
    append_targets_supported(disks.iter().map(|disk| EcstoreDiskAPI::is_local(disk.as_ref())))
}

#[derive(Clone, Copy)]
struct SegmentBase {
    owner: Uuid,
    base_sequence: u64,
}

async fn append_segment(disks: &[super::DiskStore], path: &str, bytes: bytes::Bytes) -> (usize, bool, bool) {
    let expected = disks.len();
    // Every replica must finish before a failed append can delete the segment;
    // majority short-circuiting leaves a blocking append worker writing.
    let results = super::journal_disk_io_all(disks, |disk| {
        let bytes = bytes.clone();
        async move { EcstoreDiskAPI::append_file_synced(disk.as_ref(), RUSTFS_META_BUCKET, path, bytes).await }
    })
    .await;
    let mut persisted = 0usize;
    let mut all_clean = results.len() == expected;
    let mut uncertain_worker = false;
    for result in results {
        match result {
            Ok(()) => persisted += 1,
            Err(
                crate::heal::DiskError::Timeout | crate::heal::DiskError::DiskOngoingReq | crate::heal::DiskError::SourceStalled,
            ) => {
                all_clean = false;
                // A drive timeout can drop the waiter while its blocking append
                // worker is still running; do not delete the segment beneath it.
                uncertain_worker = true;
            }
            Err(_) => all_clean = false,
        }
    }
    (persisted, all_clean && persisted == expected, uncertain_worker)
}

pub(super) async fn append_batch(
    state: &mut AdmissionLogState,
    owner: Uuid,
    base_sequence: u64,
    segment_limit: usize,
    total_limit: usize,
    records: &[AdmissionRecord],
    now_ms: u64,
) -> bool {
    let disks = super::journal_disks().await;
    append_batch_for_disks(
        state,
        &disks,
        SegmentBase { owner, base_sequence },
        segment_limit,
        total_limit,
        records,
        now_ms,
    )
    .await
}

async fn append_batch_for_disks(
    state: &mut AdmissionLogState,
    disks: &[super::DiskStore],
    base: SegmentBase,
    segment_limit: usize,
    total_limit: usize,
    records: &[AdmissionRecord],
    now_ms: u64,
) -> bool {
    if records.is_empty() {
        return true;
    }
    if state.poisoned {
        return false;
    }
    let Some(frames) = encode_record_frames(records) else {
        return false;
    };
    let Some(batch) = encode_batch(&frames) else {
        return false;
    };
    if batch.len() > total_limit {
        return false;
    }
    if !journal_supports_append(disks) {
        return false;
    }
    let current_usable = state
        .current_segment
        .as_ref()
        .is_some_and(|segment| segment.bytes.saturating_add(batch.len()) <= segment_limit);
    if !current_usable {
        if state.bytes_since_checkpoint.saturating_add(batch.len()) > total_limit {
            return false;
        }
        let sequence = state.next_segment_sequence.max(1);
        let Some(header) = encode_header(base.owner, base.base_sequence, sequence) else {
            return false;
        };
        let path = segment_path(base.owner, base.base_sequence, sequence);
        let mut payload = Vec::with_capacity(header.len().saturating_add(batch.len()));
        payload.extend_from_slice(&header);
        payload.extend_from_slice(&batch);
        let payload_len = payload.len();
        let (persisted, all_clean, uncertain_worker) = append_segment(disks, &path, bytes::Bytes::from(payload)).await;
        if !all_clean {
            state.poisoned = true;
            state.current_segment = None;
            state.last_append_ms = None;
            counter!("rustfs_heal_mrf_admission_log_append_failures_total").increment(1);
            let _ = persisted;
            if !uncertain_worker {
                let _ = super::delete_journal(&path).await;
            }
            return false;
        }
        state.next_segment_sequence = sequence.saturating_add(1);
        state.bytes_since_checkpoint = state.bytes_since_checkpoint.saturating_add(payload_len);
        state.current_segment = Some(CurrentAdmissionSegment {
            path,
            bytes: payload_len,
        });
        state.has_segments = true;
        state.last_append_ms = Some(now_ms);
        counter!("rustfs_heal_mrf_admission_log_append_bytes_total").increment(u64::try_from(payload_len).unwrap_or(u64::MAX));
        counter!("rustfs_heal_mrf_admission_log_append_records_total")
            .increment(u64::try_from(records.len()).unwrap_or(u64::MAX));
        return true;
    }

    if state.bytes_since_checkpoint.saturating_add(batch.len()) > total_limit {
        return false;
    }
    let Some(segment) = state.current_segment.as_mut() else {
        return false;
    };
    let path = segment.path.clone();
    let batch_len = batch.len();
    let (_persisted, all_clean, _uncertain_worker) = append_segment(disks, &path, bytes::Bytes::from(batch)).await;
    if !all_clean {
        state.poisoned = true;
        state.current_segment = None;
        state.last_append_ms = None;
        counter!("rustfs_heal_mrf_admission_log_append_failures_total").increment(1);
        return false;
    }
    if let Some(segment) = state.current_segment.as_mut() {
        segment.bytes = segment.bytes.saturating_add(batch_len);
    }
    state.bytes_since_checkpoint = state.bytes_since_checkpoint.saturating_add(batch_len);
    state.has_segments = true;
    state.last_append_ms = Some(now_ms);
    counter!("rustfs_heal_mrf_admission_log_append_bytes_total").increment(u64::try_from(batch_len).unwrap_or(u64::MAX));
    counter!("rustfs_heal_mrf_admission_log_append_records_total").increment(u64::try_from(records.len()).unwrap_or(u64::MAX));
    true
}

fn choose_segment_candidate(
    sequence: u64,
    max_sequence: u64,
    candidates: Vec<SegmentCandidate>,
) -> Result<Option<SegmentCandidate>, AdmissionLogError> {
    if candidates.is_empty() {
        return Err(AdmissionLogError::Invalid);
    }
    let max_records = candidates
        .iter()
        .map(|candidate| candidate.records.len())
        .max()
        .unwrap_or_default();
    if max_records == 0 {
        if sequence == max_sequence && candidates.iter().all(|candidate| candidate.truncated > 0) {
            return Ok(None);
        }
        return Err(AdmissionLogError::Invalid);
    }
    let chosen_index = candidates
        .iter()
        .position(|candidate| candidate.records.len() == max_records)
        .ok_or(AdmissionLogError::Invalid)?;
    let chosen = &candidates[chosen_index];
    for candidate in &candidates {
        if candidate.records.len() > max_records || candidate.fingerprints != chosen.fingerprints[..candidate.fingerprints.len()]
        {
            return Err(AdmissionLogError::Conflict);
        }
    }
    if chosen.truncated > 0 && sequence != max_sequence {
        return Err(AdmissionLogError::Invalid);
    }
    Ok(Some(SegmentCandidate {
        records: chosen.records.clone(),
        fingerprints: chosen.fingerprints.clone(),
        encoded_len: chosen.encoded_len,
        truncated: chosen.truncated,
    }))
}

pub(super) async fn read_segments(
    owner: Uuid,
    base_sequence: u64,
    max_bytes: usize,
) -> Result<ReplayedSegments, AdmissionLogError> {
    let names = list_segment_names().await?;
    let present = !names.is_empty();
    let mut segments = BTreeMap::<u64, String>::new();
    for name in names {
        let Some((segment_owner, segment_base_sequence, segment_sequence)) = parse_segment_name(&name) else {
            return Err(AdmissionLogError::Invalid);
        };
        if segment_base_sequence > base_sequence {
            return Err(AdmissionLogError::NewerCheckpoint);
        }
        if segment_base_sequence < base_sequence {
            continue;
        }
        if segment_owner != owner {
            return Err(AdmissionLogError::Conflict);
        }
        if segments.insert(segment_sequence, name).is_some() {
            return Err(AdmissionLogError::Conflict);
        }
    }
    if segments.is_empty() {
        return Ok(ReplayedSegments {
            records: Vec::new(),
            present,
        });
    }
    let max_sequence = *segments.keys().next_back().ok_or(AdmissionLogError::Invalid)?;
    let disks = super::journal_disks().await;
    let mut records = Vec::new();
    let mut encoded_total = 0usize;
    for sequence in 1..=max_sequence {
        let Some(name) = segments.get(&sequence) else {
            return Err(AdmissionLogError::Conflict);
        };
        let path = format!("{ADMISSION_LOG_DIR}/{name}");
        let reads = super::journal_disk_io_all_bounded(&disks, |disk| {
            let path = path.clone();
            async move { EcstoreDiskAPI::read_all(disk.as_ref(), RUSTFS_META_BUCKET, &path).await }
        })
        .await;
        let mut candidates = Vec::new();
        for (_, outcome) in reads {
            let Ok(result) = outcome else {
                continue;
            };
            let bytes = match result {
                Ok(bytes) => bytes,
                Err(error) if is_unavailable_segment_replica_error(&error) => continue,
                Err(_) => return Err(AdmissionLogError::Invalid),
            };
            if bytes.len() > max_bytes.saturating_add(ADMISSION_LOG_HEADER_LEN) {
                return Err(AdmissionLogError::Invalid);
            }
            candidates.push(decode_segment(bytes.as_ref(), owner, base_sequence, sequence)?);
        }
        let Some(chosen) = choose_segment_candidate(sequence, max_sequence, candidates)? else {
            break;
        };
        encoded_total = encoded_total.saturating_add(chosen.encoded_len);
        if encoded_total > max_bytes.saturating_mul(2) {
            return Err(AdmissionLogError::Invalid);
        }
        records.extend(chosen.records);
    }
    if !records.is_empty() {
        counter!("rustfs_heal_mrf_admission_log_replayed_records_total")
            .increment(u64::try_from(records.len()).unwrap_or(u64::MAX));
    }
    Ok(ReplayedSegments { records, present })
}

fn obsolete_segment_names(names: BTreeSet<String>, committed_sequence: Option<u64>) -> (Vec<String>, bool) {
    let mut segments = Vec::new();
    let mut all_valid = true;
    for name in names {
        let Some((_, base_sequence, segment_sequence)) = parse_segment_name(&name) else {
            all_valid = false;
            continue;
        };
        if committed_sequence.is_some_and(|committed| base_sequence >= committed) {
            continue;
        }
        segments.push((base_sequence, segment_sequence, name));
    }
    // Delete each baseline from its highest segment sequence downward. A
    // partial failure then leaves a contiguous lower prefix, never a fabricated
    // middle gap that replay would reject as conflicting.
    segments.sort_by(|left, right| left.0.cmp(&right.0).then_with(|| right.1.cmp(&left.1)));
    (segments.into_iter().map(|(_, _, name)| name).collect(), all_valid)
}

async fn delete_segments_older_than(committed_sequence: Option<u64>) -> bool {
    let names = match list_segment_names().await {
        Ok(names) => names,
        Err(_) => {
            counter!("rustfs_heal_mrf_admission_log_gc_failures_total").increment(1);
            return false;
        }
    };
    let (segments, mut all_deleted) = obsolete_segment_names(names, committed_sequence);
    for name in segments {
        let path = format!("{ADMISSION_LOG_DIR}/{name}");
        if !super::delete_journal(&path).await {
            all_deleted = false;
            break;
        }
    }
    if !all_deleted {
        counter!("rustfs_heal_mrf_admission_log_gc_failures_total").increment(1);
    }
    all_deleted
}

pub(super) async fn delete_all_segments() -> bool {
    delete_segments_older_than(None).await
}

pub(super) async fn delete_covered_segments(committed_sequence: u64) -> bool {
    delete_segments_older_than(Some(committed_sequence)).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn test_record(object: &str, responsibility_id: Uuid, source: Option<Uuid>) -> AdmissionRecord {
        AdmissionRecord {
            intent: MrfIntent {
                bucket: std::sync::Arc::from("bucket"),
                object: std::sync::Arc::from(object),
                version_id: Some([7_u8; 16]),
                kind: MrfKind::PartialWrite,
                delete_marker_purge: None,
                scope: Some(rustfs_common::mrf_channel::MrfScope {
                    pool_index: 0,
                    set_index: 1,
                }),
                lease: None,
                enqueued_at_ms: 1_700_000_000_000,
                attempts: 0,
            },
            responsibility_id,
            source_bucket_incarnation_id: source,
        }
    }

    fn segment_bytes(owner: Uuid, base: u64, segment: u64, batches: &[Vec<AdmissionRecord>]) -> Vec<u8> {
        let mut bytes = encode_header(owner, base, segment).expect("header");
        for batch_records in batches {
            let frames = encode_record_frames(batch_records).expect("frames");
            bytes.extend_from_slice(&encode_batch(&frames).expect("batch"));
        }
        bytes
    }

    #[test]
    fn admission_segment_round_trips_batches_and_discards_only_a_torn_tail() {
        let owner = Uuid::new_v4();
        let source = Uuid::new_v4();
        let first = test_record("first", Uuid::new_v4(), Some(source));
        let second = test_record("second", Uuid::new_v4(), None);
        let third = test_record("third", Uuid::new_v4(), None);
        let bytes = segment_bytes(owner, 9, 3, &[vec![first.clone(), second], vec![third]]);

        let decoded = decode_segment(&bytes, owner, 9, 3).expect("decode segment");
        assert_eq!(decoded.records.len(), 3);
        assert_eq!(decoded.truncated, 0);
        assert_eq!(decoded.records[0].responsibility_id, first.responsibility_id);
        assert_eq!(decoded.records[0].source_bucket_incarnation_id, Some(source));
        assert_eq!(decoded.records[0].intent.object.as_ref(), "first");
        assert_eq!(decoded.records[2].intent.object.as_ref(), "third");

        let mut torn = bytes.clone();
        torn.truncate(torn.len() - 2);
        let decoded = decode_segment(&torn, owner, 9, 3).expect("decode torn segment");
        assert_eq!(decoded.records.len(), 2, "only the incomplete trailing batch is discarded");
        assert!(decoded.truncated > 0);

        let mut corrupt = bytes.clone();
        corrupt[ADMISSION_LOG_HEADER_LEN + ADMISSION_LOG_BATCH_HEADER_LEN + 20] ^= 1;
        assert!(matches!(decode_segment(&corrupt, owner, 9, 3), Err(AdmissionLogError::Invalid)));
        let frames_len_offset = ADMISSION_LOG_HEADER_LEN + 8;
        let frames_len = u32::from_le_bytes(
            corrupt[frames_len_offset..frames_len_offset + 4]
                .try_into()
                .expect("frame length"),
        )
        .saturating_add(100);
        let mut forged_length = bytes.clone();
        forged_length[frames_len_offset..frames_len_offset + 4].copy_from_slice(&frames_len.to_le_bytes());
        assert!(
            matches!(decode_segment(&forged_length, owner, 9, 3), Err(AdmissionLogError::Invalid)),
            "a corrupted batch length must not masquerade as a torn tail"
        );
        let mut wrong_owner = bytes;
        wrong_owner[9] ^= 1;
        let stored_crc = crate::heal::mrf_queue::record_crc(&wrong_owner[..ADMISSION_LOG_HEADER_PREFIX_LEN]).expect("header crc");
        wrong_owner[ADMISSION_LOG_HEADER_PREFIX_LEN..ADMISSION_LOG_HEADER_LEN].copy_from_slice(&stored_crc.to_le_bytes());
        assert!(matches!(decode_segment(&wrong_owner, owner, 9, 3), Err(AdmissionLogError::Invalid)));
    }

    #[test]
    fn admission_segment_treats_short_or_header_only_files_as_interrupted_creation() {
        let owner = Uuid::new_v4();
        let record = test_record("first", Uuid::new_v4(), None);
        let full = segment_bytes(owner, 1, 1, &[vec![record]]);
        let header = encode_header(owner, 1, 1).expect("segment header");
        for bytes in [Vec::new(), header[..9].to_vec(), header.clone()] {
            let truncated = decode_segment(&bytes, owner, 1, 1).expect("interrupted creation is a torn segment");
            assert!(truncated.records.is_empty());
            assert!(truncated.truncated > 0);
            let complete = decode_segment(&full, owner, 1, 1).expect("complete replica");
            let chosen = choose_segment_candidate(1, 1, vec![complete, truncated])
                .expect("complete replica wins over a torn header")
                .expect("complete segment selected");
            assert_eq!(chosen.records.len(), 1, "complete replica records survive a torn peer");
        }
        assert!(matches!(
            decode_segment(&header[..12], owner, 1, 2),
            Ok(candidate) if candidate.truncated > 0
        ));
        let torn_header = decode_segment(&header[..12], owner, 1, 1).expect("torn header candidate");
        assert!(
            choose_segment_candidate(2, 2, vec![torn_header])
                .expect("torn tail on the last segment is discarded")
                .is_none()
        );
    }

    #[test]
    fn admission_segment_listing_tolerates_unavailable_replicas_only_with_a_complete_listing() {
        let names = merge_segment_names([
            Ok(vec!["admission-a-1-1.bin".to_string(), "ignored".to_string()]),
            Err(crate::heal::DiskError::FileNotFound),
            Err(crate::heal::DiskError::DiskNotFound),
            Err(crate::heal::DiskError::FaultyDisk),
        ])
        .expect("complete replica listing with unavailable peers");
        assert_eq!(names.len(), 1);
        assert!(
            merge_segment_names([
                Ok(Vec::new()),
                Err(crate::heal::DiskError::DiskNotFound),
                Err(crate::heal::DiskError::Timeout),
            ])
            .expect("a complete empty listing proves the directory is absent")
            .is_empty()
        );
        assert!(
            merge_segment_names([
                Err(crate::heal::DiskError::FileNotFound),
                Err(crate::heal::DiskError::DiskNotFound),
            ])
            .expect("a healthy missing directory is a complete absent listing beside an offline disk")
            .is_empty()
        );
        assert!(matches!(
            merge_segment_names([Err(crate::heal::DiskError::Timeout)]),
            Err(AdmissionLogError::Invalid)
        ));
        assert!(matches!(
            merge_segment_names([Err(crate::heal::DiskError::DiskNotFound)]),
            Err(AdmissionLogError::Invalid)
        ));
        assert!(
            merge_segment_names([Err(crate::heal::DiskError::FileNotFound)])
                .expect("all replicas may prove the segment directory is absent")
                .is_empty()
        );
        assert!(matches!(
            merge_segment_names([Ok(Vec::new()), Err(crate::heal::DiskError::Unexpected)]),
            Err(AdmissionLogError::Invalid)
        ));
    }

    #[test]
    fn admission_segment_deletion_is_descending_per_baseline() {
        let owner = Uuid::from_u128(7);
        let names: BTreeSet<String> = [
            segment_file_name(owner, 1, 1),
            segment_file_name(owner, 1, 2),
            segment_file_name(owner, 1, 3),
            segment_file_name(owner, 2, 1),
            segment_file_name(owner, 2, 2),
            segment_file_name(owner, 3, 1),
            "admission-not-a-segment".to_string(),
        ]
        .into_iter()
        .collect();
        let (ordered, all_valid) = obsolete_segment_names(names, Some(3));
        assert!(!all_valid, "an unrecognized segment name must still be reported");
        assert_eq!(
            ordered,
            vec![
                segment_file_name(owner, 1, 3),
                segment_file_name(owner, 1, 2),
                segment_file_name(owner, 1, 1),
                segment_file_name(owner, 2, 2),
                segment_file_name(owner, 2, 1),
            ],
            "each covered baseline is removed from its highest segment downward"
        );
        let all: BTreeSet<String> = [
            segment_file_name(owner, 4, 1),
            segment_file_name(owner, 4, 2),
            segment_file_name(owner, 5, 1),
        ]
        .into_iter()
        .collect();
        let (ordered, all_valid) = obsolete_segment_names(all, None);
        assert!(all_valid);
        assert_eq!(
            ordered,
            vec![
                segment_file_name(owner, 4, 2),
                segment_file_name(owner, 4, 1),
                segment_file_name(owner, 5, 1),
            ]
        );
    }

    #[test]
    fn admission_append_requires_at_least_one_local_journal_disk() {
        assert!(!append_targets_supported([]));
        assert!(append_targets_supported([true, true]));
        assert!(!append_targets_supported([true, false]));
    }

    #[tokio::test]
    async fn admission_batch_rejects_oversized_or_poisoned_state_before_writing() {
        let record = test_record("oversized", Uuid::new_v4(), None);
        let mut state = AdmissionLogState::default();
        assert!(!append_batch(&mut state, Uuid::new_v4(), 1, 1024, 1, std::slice::from_ref(&record), 1).await);
        assert!(!state.poisoned, "a budget rejection must not poison the admission log");
        state.poisoned = true;
        assert!(!append_batch(&mut state, Uuid::new_v4(), 1, 1024, u32::MAX as usize, std::slice::from_ref(&record), 1).await);
    }

    #[tokio::test]
    async fn admission_batch_without_local_journal_disks_takes_fallback_without_poisoning() {
        let record = test_record("unsupported", Uuid::new_v4(), None);
        let mut state = AdmissionLogState::default();
        assert!(
            !append_batch_for_disks(
                &mut state,
                &[],
                SegmentBase {
                    owner: Uuid::new_v4(),
                    base_sequence: 1,
                },
                1024 * 1024,
                1024 * 1024,
                std::slice::from_ref(&record),
                1,
            )
            .await
        );
        assert!(!state.poisoned, "an unavailable append target must not poison the log");
        assert!(!state.has_segments);
        assert!(state.last_append_ms.is_none());
    }

    #[test]
    fn admission_segment_candidates_reject_conflicts_gaps_and_torn_non_tail() {
        let owner = Uuid::new_v4();
        let first = test_record("first", Uuid::new_v4(), None);
        let second = test_record("second", Uuid::new_v4(), None);
        let different = test_record("different", Uuid::new_v4(), None);
        let full =
            decode_segment(&segment_bytes(owner, 1, 1, &[vec![first.clone(), second]]), owner, 1, 1).expect("full segment");
        let prefix = decode_segment(&segment_bytes(owner, 1, 1, &[vec![first.clone()]]), owner, 1, 1).expect("prefix segment");
        let conflict = decode_segment(&segment_bytes(owner, 1, 1, &[vec![different]]), owner, 1, 1).expect("conflict segment");

        let chosen = choose_segment_candidate(1, 2, vec![full, prefix])
            .expect("matching replicas resolve")
            .expect("full replica selected");
        assert_eq!(chosen.records.len(), 2);
        assert!(matches!(
            choose_segment_candidate(1, 2, vec![chosen, conflict]),
            Err(AdmissionLogError::Conflict)
        ));
        assert!(matches!(choose_segment_candidate(1, 2, Vec::new()), Err(AdmissionLogError::Invalid)));
        let torn = decode_segment(
            &segment_bytes(owner, 1, 1, &[vec![first]])
                .into_iter()
                .take(ADMISSION_LOG_HEADER_LEN + 4)
                .collect::<Vec<_>>(),
            owner,
            1,
            1,
        )
        .expect("torn segment");
        assert!(
            choose_segment_candidate(2, 2, vec![torn])
                .expect("torn tail ignored")
                .is_none()
        );
    }

    #[test]
    fn admission_log_recent_activity_defers_checkpoint_until_quiet() {
        let mut state = AdmissionLogState::default();
        assert!(!state.recently_appended(1_000, 500));
        state.last_append_ms = Some(1_000);
        assert!(state.recently_appended(1_100, 500));
        assert!(!state.recently_appended(1_500, 500));
        state.has_segments = true;
        state.reset_for_new_baseline();
        assert!(!state.has_segments);
        assert!(state.gc_pending);
        assert!(!state.recently_appended(1_100, 500));
    }

    proptest! {
        #[test]
        fn admission_segment_decoder_does_not_panic_on_arbitrary_bytes(data in proptest::collection::vec(proptest::prelude::any::<u8>(), 0..2048)) {
            let owner = Uuid::from_u128(1);
            let _ = decode_segment(&data, owner, 1, 1);
            if data.len() > ADMISSION_LOG_HEADER_LEN {
                let _ = decode_segment(&data[..ADMISSION_LOG_HEADER_LEN], owner, 1, 1);
            }
        }
    }

    #[test]
    fn admission_segment_names_round_trip_and_match_exact_components() {
        let owner = Uuid::new_v4();
        let name = segment_file_name(owner, 12, 4);
        assert_eq!(parse_segment_name(&name), Some((owner, 12, 4)));
        assert!(parse_segment_name("admission-not-a-uuid-12-4.bin").is_none());
        assert!(parse_segment_name("admission-bad").is_none());
    }
}
