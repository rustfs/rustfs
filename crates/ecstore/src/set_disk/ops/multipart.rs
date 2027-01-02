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

//! `MultipartOperations` for `SetDisks` plus its multipart helpers.
//!
//! P2 of the SetDisks God-Object split (tracking backlog#815, issue #818).
//! The storage-api contract impl and the multipart list/quorum helpers are
//! relocated here from `set_disk/mod.rs` and `set_disk/multipart.rs`. The
//! contract stays implemented `for SetDisks`, so its associated-type bounds are
//! unchanged; method bodies are moved verbatim and runtime behavior is the same.

mod admin;
#[cfg(test)]
pub(crate) use admin::STOP_AFTER_PREPARE;

use crate::core::pools::DecommissionCapacityAdmission;
use crate::object_api::write_commit_context::WriteCommitContext;
use crate::set_disk::core::io_primitives::is_confirmed_missing_part_error;
use crate::storage_api_contracts::range::HTTPRangeSpec;

#[cfg(test)]
use super::super::GetObjectMetadataCacheKey;
#[cfg(test)]
use super::super::MetadataCacheInvalidationProbe;
#[cfg(test)]
use super::super::capacity_scope_from_disks;
use super::super::{
    Arc, Bytes, CompletePart, Cursor, DATA_MOVEMENT_MULTIPART_PREFIX, DiskError, DiskStore, EVENT_SET_DISK_MULTIPART, Error,
    FileInfo, FileMeta, GLOBAL_MIN_PART_SIZE, HashAlgorithm, HashMap, HashReader, HashSet, HealChannelPriority, Instant,
    LOG_COMPONENT_ECSTORE, LOG_SUBSYSTEM_SET_DISK, ListMultipartsInfo, ListPartsInfo, MAX_PARTS_COUNT,
    MULTIPART_GENERATED_VERSION_SUFFIX, MULTIPART_WRITE_QUORUM_RENAME_PART, MULTIPART_WRITE_QUORUM_UPLOAD_METADATA,
    MULTIPART_WRITE_QUORUM_WRITER_SETUP, MultipartInfo, MultipartUploadResult, MultipartWriteQuorumContext, NamespaceLockFence,
    OBJECT_OP_IGNORED_ERRS, ObjectInfo, ObjectLockDiagGuard, ObjectOptions, ObjectPartInfo, OffsetDateTime, PartInfo,
    PutObjReader, RUSTFS_META_BUCKET, RUSTFS_META_MULTIPART_BUCKET, RUSTFS_META_TMP_BUCKET, RUSTFS_MULTIPART_BUCKET_KEY,
    RUSTFS_MULTIPART_OBJECT_KEY, Result, SLASH_SEPARATOR, SUFFIX_ACTUAL_OBJECT_SIZE_CAP, SUFFIX_ACTUAL_SIZE,
    SUFFIX_BUCKET_INCARNATION_ID, SUFFIX_COMPRESSION_SIZE, SUFFIX_REPLICATION_SSEC_CRC, SUFFIX_RESTORE_COPYBACK,
    SUFFIX_RESTORE_OPERATION_ID, SUFFIX_RESTORE_WORKER_LOCK, SetDisks, SmallWritePath, StorageError, Uuid, WriteLayout,
    check_object_lock_for_deletion_with_state, classify_multipart_part_write_path, coding, complete_multipart_part_error,
    complete_multipart_part_error_result, complete_part_checksum, contains_key_str, create_bitrot_writer_with_orig_volume, debug,
    disk, error, file_info_is_valid_for_metadata, get_complete_multipart_md5, get_header_map, get_str, insert_str,
    is_err_object_not_found, is_err_version_not_found, is_min_allowed_part_size, log_multipart_write_quorum_failure,
    multipart_part_logical_size, parts_after_marker, path_join_buf, prepare_complete_multipart_parts,
    record_compression_total_memory, record_multipart_write_quorum_failure, reduce_read_quorum_errs, reduce_write_quorum_errs,
    remove_header_map, replication_write_may_pass_worm_gate_with_inbound_metadata, resolve_write_layout,
    restore_commit_operation_id_from_metadata, restore_operation_id_from_metadata, should_persist_encryption_original_size,
    strip_internal_multipart_metadata, to_object_err, warn,
};
use super::bitrot_self_verify::{
    BitrotSelfVerifyTarget, WrittenBitrotShards, drop_failed_writer_disks, verify_written_bitrot_shards,
};
#[cfg(test)]
use super::object::old_data_cleanup_receipt_path;
use super::object::{
    assign_object_transaction_epoch, object_transaction_fencing_fleet_proof, object_transaction_fencing_fleet_proof_matches,
    object_transaction_fencing_requested, read_object_transaction_epoch_fence, verify_object_transaction_epoch_fence,
};
use crate::api::config::storageclass;
use crate::bucket::metadata_sys::ObjectLockConfigState;
use crate::bucket::quota::reservation;
#[cfg(test)]
use crate::bucket::replication::ReplicationStatusType;
use crate::crash_inject::{self, CrashPoint};
#[cfg(test)]
use crate::disk::DiskOption;
use crate::disk::STORAGE_FORMAT_FILE;
use crate::disk::multipart_source::{
    PublicationIdentity, SourceGeometry, bind_multipart_proof_snapshot, capture_source_condition, copy_publication_controls,
    is_active_source, is_initial_native_source, mark_initial_native_source, multipart_metadata_discovery_quorum,
    multipart_metadata_read_quorum, native_source_protocol, publication_identity, recognized_native_source_controls,
    strip_native_controls,
};
#[cfg(test)]
use crate::disk::new_disk;
use crate::disk::{DiskAPI, MULTIPART_COMMIT_METADATA_FILE, MULTIPART_RECOVERY_DIR};
use crate::erasure::coding::BitrotWriterWrapper;
use crate::multipart_listing::paginate_multipart_listing;
#[cfg(test)]
use crate::object_api::ObjectLockConfigSnapshot;
use crate::set_disk::core::multipart_source::{
    DeleteMultipartSourceOutcome, MultipartListingCandidateDisposition, SourceCleanupAuthority, SourceRecovery,
    classify_multipart_listing_candidate, cleanup_source_metadata, confirm_target, delete_closed_source,
    is_bucket_absence_candidate_retired, is_offline_or_unreachable_disk_error, prepare_source_cleanup, recover_source,
    upgrade_legacy_source, verify_aborted_replay_sources,
};
use crate::set_disk::mem;
use crate::set_disk::metadata_sys;
use crate::set_disk::runtime_sources;
#[cfg(test)]
use crate::storage_api_contracts::multipart::MultipartOperations;
use crate::storage_api_contracts::multipart::{ListPartsOwner, MultipartOwner};
#[cfg(test)]
use crate::storage_api_contracts::object::HTTPPreconditions;
use crate::storage_api_contracts::object::ObjectOperations;

// Keep the large SetDisks multipart part-upload future off the trait wrapper's polling frame.
#[inline(never)]
fn box_set_disk_multipart_future<'a, F>(
    make_future: impl FnOnce() -> F,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = F::Output> + Send + 'a>>
where
    F: std::future::Future + Send + 'a,
{
    Box::pin(make_future())
}
use futures::{
    FutureExt as _, StreamExt,
    future::join_all,
    stream::{self, FuturesUnordered},
};
use http::HeaderMap;
use rustfs_filemeta::metadata_keys;
use rustfs_rio::EtagResolvable;
use rustfs_rio::TryGetIndex;
#[cfg(test)]
use rustfs_utils::http::SSEC_ALGORITHM_HEADER;
#[cfg(test)]
use rustfs_utils::http::SUFFIX_COMPRESSION;
use rustfs_utils::http::{SUFFIX_INLINE_DATA, SUFFIX_MAX_TOTAL_OBJECT_SIZE, get_consistent_str};
use rustfs_utils::path::{decode_dir_object, encode_dir_object, encode_dir_object_ref, is_dir_object};
use std::future::Future;
#[cfg(test)]
use std::sync::atomic::AtomicBool;
#[cfg(any(test, feature = "test-util"))]
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, OnceLock, Weak};
use std::time::Duration;
#[cfg(test)]
use tokio::io::AsyncReadExt;
use tokio::task::JoinSet;

#[cfg(test)]
#[path = "multipart_quorum_tests.rs"]
mod multipart_writer_test_hook;

// The erasure-set width bounds fan-out. Await every opener so errors retain
// their disk slots and every successful writer remains owned until quorum is checked.
async fn create_part_writers(
    disks: &[Option<DiskStore>],
    path: &str,
    length: i64,
    frame_size: usize,
) -> (Vec<Option<BitrotWriterWrapper>>, Vec<Option<DiskError>>) {
    join_all(disks.iter().map(|disk| async move {
        let Some(disk) = disk else {
            return (None, Some(DiskError::DiskNotFound));
        };
        #[cfg(test)]
        if let Some(result) = multipart_writer_test_hook::create_writer(disk, path, length, frame_size).await {
            return match result {
                Ok(writer) => (Some(writer), None),
                Err(error) => (None, Some(error)),
            };
        }
        match create_bitrot_writer_with_orig_volume(
            false,
            Some(disk),
            RUSTFS_META_MULTIPART_BUCKET,
            RUSTFS_META_TMP_BUCKET,
            path,
            length,
            frame_size,
            HashAlgorithm::HighwayHash256S,
        )
        .await
        {
            Ok(writer) => (Some(writer), None),
            Err(err) => {
                warn!(
                    event = EVENT_SET_DISK_MULTIPART,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_SET_DISK,
                    disk = ?disk,
                    state = "bitrot_writer_skipped",
                    error = ?err,
                    "Set disk multipart bitrot writer skipped"
                );
                (None, Some(err))
            }
        }
    }))
    .await
    .into_iter()
    .unzip()
}

const MULTIPART_LIST_IO_CONCURRENCY: usize = 16;
const STAGED_QUOTA_SCAN_PAGE_SIZE: usize = 1000;
const STAGED_QUOTA_RESCAN_COST_FACTOR: u32 = 10;
const STAGED_QUOTA_MAX_RESCAN_COOLDOWN: Duration = Duration::from_millis(250);
const MULTIPART_ABORTED_RECORD_PREFIX: &str = "multipart-aborted";
const MULTIPART_ABORTED_LEGACY_PAYLOAD: &[u8] = b"aborted";
const MULTIPART_ABORTED_STAGED_PREFIX: &str = "aborted-staged-v1:";
const MULTIPART_ABORTED_COMMITTED_PREFIX: &str = "aborted-committed-v1:";
const INTERNAL_ALLOW_QUORUM_ABORT_KEY: &str = "x-rustfs-internal-allow-quorum-abort";
const DEFAULT_MULTIPART_STAGING_IDLE_EVICT_SECS: u64 = 0;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum AbortedMarkerProbe {
    /// Confirmed no abort record exists on this disk (`FileNotFound` / `PathNotFound` / `VolumeNotFound`).
    Absent,
    /// Uncommitted Phase-1 staged marker; not terminal by itself and does not rule out
    /// a concurrent or crashed Phase-2 commit on another disk.
    Staged,
    /// Legacy single-phase `b"aborted"` payload without commit evidence; requires
    /// `write_quorum` copies across the set.
    Legacy,
    /// Verified Phase-2 committed abort record carrying write-quorum prepare evidence for
    /// this exact upload path; immediately terminal even after tolerated drive loss.
    Committed,
    /// Disk unavailable or returned a non-absence I/O or format error; cannot confirm absence.
    Unreadable,
}

fn multipart_aborted_record_path(upload_id_path: &str) -> String {
    format!("{MULTIPART_ABORTED_RECORD_PREFIX}/{upload_id_path}")
}

fn min_multipart_write_quorum(total_disks: usize) -> usize {
    if total_disks == 0 { 0 } else { (total_disks / 2) + 1 }
}

fn encode_staged_aborted_record(round: Uuid, write_quorum: usize, slot: usize, upload_id_path: &str) -> Bytes {
    Bytes::from(format!(
        "{MULTIPART_ABORTED_STAGED_PREFIX}round={round}:quorum={write_quorum}:slot={slot}:path={upload_id_path}"
    ))
}

fn encode_committed_aborted_record(round: Uuid, write_quorum: usize, prepared_slots: &[usize], upload_id_path: &str) -> Bytes {
    let slots = prepared_slots.iter().map(usize::to_string).collect::<Vec<_>>().join(",");
    Bytes::from(format!(
        "{MULTIPART_ABORTED_COMMITTED_PREFIX}round={round}:quorum={write_quorum}:slots={slots}:path={upload_id_path}"
    ))
}

fn parse_multipart_aborted_record(
    bytes: &[u8],
    expected_upload_id_path: &str,
    total_disks: usize,
    min_write_quorum: usize,
    required_slots: &[usize],
) -> AbortedMarkerProbe {
    if total_disks == 0 {
        return AbortedMarkerProbe::Unreadable;
    }
    if bytes == MULTIPART_ABORTED_LEGACY_PAYLOAD {
        return if required_slots.is_empty() {
            AbortedMarkerProbe::Legacy
        } else {
            AbortedMarkerProbe::Unreadable
        };
    }
    let Ok(text) = std::str::from_utf8(bytes) else {
        return AbortedMarkerProbe::Unreadable;
    };
    if let Some(rest) = text.strip_prefix(MULTIPART_ABORTED_STAGED_PREFIX) {
        let valid_staged = rest
            .strip_prefix("round=")
            .and_then(|s| s.split_once(":quorum="))
            .and_then(|(round_str, s)| {
                let _round = Uuid::parse_str(round_str).ok().filter(|id| !id.is_nil())?;
                let (quorum_str, s) = s.split_once(":slot=")?;
                let _quorum = quorum_str.parse::<usize>().ok().filter(|&q| q > 0 && q <= total_disks)?;
                let (slot_str, path) = s.split_once(":path=")?;
                let _slot = slot_str.parse::<usize>().ok().filter(|&idx| idx < total_disks)?;
                (path == expected_upload_id_path).then_some(())
            })
            .is_some();
        return if valid_staged {
            AbortedMarkerProbe::Staged
        } else {
            AbortedMarkerProbe::Unreadable
        };
    }
    let Some(rest) = text.strip_prefix(MULTIPART_ABORTED_COMMITTED_PREFIX) else {
        return AbortedMarkerProbe::Unreadable;
    };
    let Some(rest) = rest.strip_prefix("round=") else {
        return AbortedMarkerProbe::Unreadable;
    };
    let Some((round_str, rest)) = rest.split_once(":quorum=") else {
        return AbortedMarkerProbe::Unreadable;
    };
    if Uuid::parse_str(round_str).ok().is_none_or(|id| id.is_nil()) {
        return AbortedMarkerProbe::Unreadable;
    }
    let Some((quorum_str, rest)) = rest.split_once(":slots=") else {
        return AbortedMarkerProbe::Unreadable;
    };
    let Ok(record_quorum) = quorum_str.parse::<usize>() else {
        return AbortedMarkerProbe::Unreadable;
    };
    let required_quorum = min_write_quorum.min(min_multipart_write_quorum(total_disks)).max(1);
    if record_quorum < required_quorum || record_quorum > total_disks {
        return AbortedMarkerProbe::Unreadable;
    }
    let Some((slots_str, path)) = rest.split_once(":path=") else {
        return AbortedMarkerProbe::Unreadable;
    };
    if path != expected_upload_id_path || slots_str.is_empty() {
        return AbortedMarkerProbe::Unreadable;
    }
    let mut prev_slot: Option<usize> = None;
    let mut slot_count = 0usize;
    let mut covered_slots = 0;
    for token in slots_str.split(',') {
        let Ok(slot) = token.parse::<usize>() else {
            return AbortedMarkerProbe::Unreadable;
        };
        if slot >= total_disks || prev_slot.is_some_and(|prev| slot <= prev) {
            return AbortedMarkerProbe::Unreadable;
        }
        if required_slots.get(covered_slots) == Some(&slot) {
            covered_slots += 1;
        }
        prev_slot = Some(slot);
        slot_count += 1;
    }
    if slot_count < record_quorum || covered_slots != required_slots.len() {
        return AbortedMarkerProbe::Unreadable;
    }
    AbortedMarkerProbe::Committed
}

fn allow_quorum_abort(opts: &ObjectOptions) -> bool {
    opts.eval_metadata
        .as_ref()
        .and_then(|meta| meta.get(INTERNAL_ALLOW_QUORUM_ABORT_KEY))
        .is_some_and(|value| value == "1")
}

fn staged_part_budget_bytes(physical_size: usize, actual_size: i64) -> u64 {
    let physical = u64::try_from(physical_size).unwrap_or(u64::MAX);
    let logical = u64::try_from(actual_size).unwrap_or(0);
    physical.max(logical)
}

#[derive(Clone, Debug, Eq, PartialEq, Hash)]
struct BucketStagingBudgetKey {
    ctx_ptr: usize,
    bucket: String,
}

struct BucketStagingBudgetEntry {
    ctx: Weak<crate::runtime::instance::InstanceContext>,
    budget: Arc<BucketStagingBudget>,
}

static BUCKET_STAGING_BUDGETS: OnceLock<Mutex<HashMap<BucketStagingBudgetKey, BucketStagingBudgetEntry>>> = OnceLock::new();

#[derive(Debug)]
enum StagingScanEvent {
    Commit {
        upload_path: String,
        part_id: usize,
        bytes: u64,
    },
    RemoveUpload(String),
}

#[derive(Default)]
struct BucketStagingState {
    epoch: u64,
    incarnation: Option<Uuid>,
    initialized_from_disk: bool,
    truncated_above_limit: bool,
    last_reconciled: Option<(Instant, Duration)>,
    reconcile_seq: u64,
    rescan_hint: bool,
    uploads: HashMap<String, HashMap<usize, u64>>,
    upload_activity: HashMap<String, Instant>,
    scanned_activity: HashMap<String, Instant>,
    upload_in_flight: HashMap<String, usize>,
    staged_total: u64,
    in_flight: u64,
    scan_active: bool,
    scan_events: Vec<StagingScanEvent>,
}

impl BucketStagingState {
    fn sync_incarnation(&mut self, incarnation: Option<Uuid>) {
        if let Some(incarnation) = incarnation
            && self.incarnation.is_some_and(|existing| existing != incarnation)
        {
            self.epoch = self.epoch.wrapping_add(1);
            self.incarnation = Some(incarnation);
            self.initialized_from_disk = false;
            self.truncated_above_limit = false;
            self.last_reconciled = None;
            self.rescan_hint = false;
            self.uploads.clear();
            self.upload_activity.clear();
            self.scanned_activity.clear();
            self.upload_in_flight.clear();
            self.staged_total = 0;
            self.in_flight = 0;
            self.scan_active = false;
            self.scan_events.clear();
        } else if self.incarnation.is_none() {
            self.incarnation = incarnation;
        }
    }

    fn decrement_upload_in_flight(&mut self, upload_path: &str) {
        if let Some(count) = self.upload_in_flight.get_mut(upload_path) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                self.upload_in_flight.remove(upload_path);
            }
        }
    }

    fn replaced_bytes(&self, upload_path: &str, part_id: usize) -> u64 {
        self.uploads
            .get(upload_path)
            .and_then(|parts| parts.get(&part_id))
            .copied()
            .unwrap_or(0)
    }

    fn needs_scan(&self, limit: u64, upload_path: &str, part_id: usize, bytes: u64) -> bool {
        if !self.initialized_from_disk {
            return true;
        }
        let replaced = self.replaced_bytes(upload_path, part_id);
        let effective = self
            .staged_total
            .saturating_sub(replaced)
            .saturating_add(self.in_flight)
            .saturating_add(bytes);
        if effective <= limit {
            return false;
        }
        if self.staged_total == 0 {
            return false;
        }
        if self.rescan_hint {
            return true;
        }
        self.last_reconciled.is_none_or(|(finished, cost)| {
            let cooldown = cost
                .saturating_mul(STAGED_QUOTA_RESCAN_COST_FACTOR)
                .min(STAGED_QUOTA_MAX_RESCAN_COOLDOWN);
            finished.elapsed() >= cooldown
        })
    }

    fn record_committed_part(&mut self, upload_path: String, part_id: usize, bytes: u64) {
        let prev = self
            .uploads
            .entry(upload_path.clone())
            .or_default()
            .insert(part_id, bytes)
            .unwrap_or(0);
        self.upload_activity.insert(upload_path.clone(), Instant::now());
        self.staged_total = self.staged_total.saturating_sub(prev).saturating_add(bytes);
        if self.scan_active {
            self.scan_events.push(StagingScanEvent::Commit {
                upload_path,
                part_id,
                bytes,
            });
        }
    }

    fn remove_upload(&mut self, upload_path: &str) {
        self.upload_activity.remove(upload_path);
        self.scanned_activity.remove(upload_path);
        if let Some(parts) = self.uploads.remove(upload_path) {
            let upload_bytes = parts.values().copied().fold(0_u64, u64::saturating_add);
            self.staged_total = self.staged_total.saturating_sub(upload_bytes);
            if self.truncated_above_limit {
                self.rescan_hint = true;
            }
        } else if self.staged_total > 0 || self.truncated_above_limit {
            self.rescan_hint = true;
        }
        if self.scan_active {
            self.scan_events.push(StagingScanEvent::RemoveUpload(upload_path.to_owned()));
        }
    }
}

#[derive(Default)]
struct BucketStagingBudget {
    scan_gate: tokio::sync::Mutex<()>,
    state: Mutex<BucketStagingState>,
}

struct StagingScanActiveGuard<'a> {
    budget: &'a BucketStagingBudget,
    epoch: u64,
    finished: bool,
}

impl Drop for StagingScanActiveGuard<'_> {
    fn drop(&mut self) {
        if !self.finished {
            let mut state = self.budget.lock_state();
            if state.epoch == self.epoch {
                state.scan_active = false;
                state.scan_events.clear();
                state.scanned_activity.clear();
            }
        }
    }
}

impl BucketStagingBudget {
    fn lock_state(&self) -> std::sync::MutexGuard<'_, BucketStagingState> {
        self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn record_scanned_activity(&self, upload_path: &str, activity: Instant) {
        let mut state = self.lock_state();
        state
            .scanned_activity
            .entry(upload_path.to_owned())
            .and_modify(|existing| {
                if activity > *existing {
                    *existing = activity;
                }
            })
            .or_insert(activity);
    }

    fn record_upload_activity(&self, upload_path: &str, activity: Instant) {
        let mut state = self.lock_state();
        state
            .upload_activity
            .entry(upload_path.to_owned())
            .and_modify(|existing| {
                if activity > *existing {
                    *existing = activity;
                }
            })
            .or_insert(activity);
    }

    fn is_upload_idle_for_eviction(&self, upload_path: &str, idle_threshold: Duration) -> bool {
        if idle_threshold.is_zero() || upload_path.starts_with(DATA_MOVEMENT_MULTIPART_PREFIX) {
            return false;
        }
        let state = self.lock_state();
        if state.upload_in_flight.get(upload_path).copied().unwrap_or(0) > 0 {
            return false;
        }
        let Some(parts) = state.uploads.get(upload_path) else {
            return false;
        };
        if parts.values().copied().fold(0_u64, u64::saturating_add) == 0 {
            return false;
        }
        state
            .upload_activity
            .get(upload_path)
            .is_some_and(|activity| activity.elapsed() >= idle_threshold)
    }

    fn idle_reclaim_candidates(&self, current_upload_path: &str, idle_threshold: Duration) -> Vec<(String, u64)> {
        if idle_threshold.is_zero() {
            return Vec::new();
        }
        let state = self.lock_state();
        let mut candidates = Vec::new();
        for (upload_path, parts) in &state.uploads {
            if upload_path == current_upload_path || upload_path.starts_with(DATA_MOVEMENT_MULTIPART_PREFIX) {
                continue;
            }
            if state.upload_in_flight.get(upload_path).copied().unwrap_or(0) > 0 {
                continue;
            }
            let bytes = parts.values().copied().fold(0_u64, u64::saturating_add);
            if bytes == 0 {
                continue;
            }
            let idle = state
                .upload_activity
                .get(upload_path)
                .map_or(Duration::ZERO, Instant::elapsed);
            if idle >= idle_threshold {
                candidates.push((upload_path.clone(), bytes, idle));
            }
        }
        candidates.sort_unstable_by_key(|a| std::cmp::Reverse(a.2));
        candidates.into_iter().map(|(path, bytes, _)| (path, bytes)).collect()
    }

    #[cfg(test)]
    async fn refresh_for<F, Fut>(
        &self,
        incarnation: Option<Uuid>,
        limit: u64,
        upload_path: &str,
        part_id: usize,
        bytes: u64,
        scan: F,
    ) -> Result<()>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<(HashMap<String, HashMap<usize, u64>>, bool)>>,
    {
        self.refresh_for_with_force(incarnation, limit, upload_path, part_id, bytes, false, scan)
            .await
            .map(|_| ())
    }

    #[allow(clippy::too_many_arguments)]
    async fn refresh_for_with_force<F, Fut>(
        &self,
        incarnation: Option<Uuid>,
        limit: u64,
        upload_path: &str,
        part_id: usize,
        bytes: u64,
        force: bool,
        scan: F,
    ) -> Result<bool>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<(HashMap<String, HashMap<usize, u64>>, bool)>>,
    {
        let seq_before = {
            let mut state = self.lock_state();
            state.sync_incarnation(incarnation);
            if force {
                if state.initialized_from_disk && state.staged_total == 0 {
                    return Ok(false);
                }
            } else if !state.needs_scan(limit, upload_path, part_id, bytes) {
                return Ok(false);
            }
            state.reconcile_seq
        };

        let _scan_gate = self.scan_gate.lock().await;
        let scan_epoch = {
            let mut state = self.lock_state();
            state.sync_incarnation(incarnation);
            if force {
                if state.reconcile_seq != seq_before {
                    return Ok(true);
                }
                if state.initialized_from_disk && state.staged_total == 0 {
                    return Ok(false);
                }
            } else if !state.needs_scan(limit, upload_path, part_id, bytes) {
                return Ok(state.reconcile_seq != seq_before);
            }
            state.scan_active = true;
            state.scan_events.clear();
            state.scanned_activity.clear();
            state.rescan_hint = false;
            state.epoch
        };

        let mut active_guard = StagingScanActiveGuard {
            budget: self,
            epoch: scan_epoch,
            finished: false,
        };
        let started = Instant::now();
        let (mut scanned_uploads, truncated_above_limit) = scan().await?;

        let mut state = self.lock_state();
        active_guard.finished = true;
        if state.epoch != scan_epoch {
            return Ok(true);
        }
        state.scan_active = false;
        let mut scanned_activity = std::mem::take(&mut state.scanned_activity);
        let now = Instant::now();
        let events = std::mem::take(&mut state.scan_events);
        for event in events {
            match event {
                StagingScanEvent::Commit {
                    upload_path,
                    part_id,
                    bytes,
                } => {
                    scanned_uploads.entry(upload_path.clone()).or_default().insert(part_id, bytes);
                    state.upload_activity.insert(upload_path, now);
                }
                StagingScanEvent::RemoveUpload(upload_path) => {
                    scanned_uploads.remove(&upload_path);
                    scanned_activity.remove(&upload_path);
                    state.upload_activity.remove(&upload_path);
                }
            }
        }
        for upload_path in scanned_uploads.keys() {
            let activity = match (state.upload_activity.get(upload_path).copied(), scanned_activity.remove(upload_path)) {
                (Some(existing), Some(scanned)) => existing.max(scanned),
                (Some(existing), None) => existing,
                (None, Some(scanned)) => scanned,
                (None, None) => now,
            };
            state.upload_activity.insert(upload_path.clone(), activity);
        }
        let in_flight_snapshot = state.upload_in_flight.clone();
        state
            .upload_activity
            .retain(|path, _| scanned_uploads.contains_key(path) || in_flight_snapshot.contains_key(path));
        let staged_total = scanned_uploads
            .values()
            .flat_map(|parts| parts.values().copied())
            .fold(0_u64, u64::saturating_add);
        state.uploads = scanned_uploads;
        state.staged_total = staged_total;
        state.truncated_above_limit = truncated_above_limit;
        state.initialized_from_disk = true;
        state.reconcile_seq = state.reconcile_seq.wrapping_add(1);
        state.last_reconciled = Some((now, started.elapsed()));
        Ok(true)
    }

    fn try_admit(
        self: &Arc<Self>,
        incarnation: Option<Uuid>,
        limit: u64,
        upload_path: &str,
        part_id: usize,
        declared_bytes: u64,
    ) -> Result<StagedPartReservation> {
        let mut state = self.lock_state();
        state.sync_incarnation(incarnation);
        let current = state.staged_total.saturating_add(state.in_flight);
        if declared_bytes > limit {
            return Err(StorageError::QuotaExceeded { current, limit });
        }
        let replaced = state.replaced_bytes(upload_path, part_id);
        let effective = state
            .staged_total
            .saturating_sub(replaced)
            .saturating_add(state.in_flight)
            .saturating_add(declared_bytes);
        if effective > limit {
            return Err(StorageError::QuotaExceeded { current, limit });
        }
        state.in_flight = state.in_flight.saturating_add(declared_bytes);
        *state.upload_in_flight.entry(upload_path.to_owned()).or_insert(0) += 1;
        state.upload_activity.insert(upload_path.to_owned(), Instant::now());
        Ok(StagedPartReservation {
            budget: Arc::clone(self),
            epoch: state.epoch,
            upload_path: upload_path.to_owned(),
            part_id,
            reserved_bytes: declared_bytes,
            committed: false,
            in_flight_tracked: true,
        })
    }
}

/// In-flight multipart staging reservation owned by `put_object_part` and moved
/// into its detached commit task so a client disconnect after staging cannot
/// refund bytes that subsequently rename into `.rustfs.sys/multipart`.
struct StagedPartReservation {
    budget: Arc<BucketStagingBudget>,
    epoch: u64,
    upload_path: String,
    part_id: usize,
    reserved_bytes: u64,
    committed: bool,
    in_flight_tracked: bool,
}

impl StagedPartReservation {
    fn prepare_commit(&mut self, limit: u64, committed_bytes: u64) -> Result<()> {
        let mut state = self.budget.lock_state();
        if state.epoch != self.epoch {
            return Err(StorageError::QuotaExceeded {
                current: state.staged_total.saturating_add(state.in_flight),
                limit,
            });
        }
        let other_in_flight = state.in_flight.saturating_sub(self.reserved_bytes);
        let current = state.staged_total.saturating_add(other_in_flight);
        if committed_bytes > limit {
            return Err(StorageError::QuotaExceeded { current, limit });
        }
        let replaced = state.replaced_bytes(&self.upload_path, self.part_id);
        let effective = state
            .staged_total
            .saturating_sub(replaced)
            .saturating_add(other_in_flight)
            .saturating_add(committed_bytes);
        if effective > limit {
            return Err(StorageError::QuotaExceeded { current, limit });
        }
        if committed_bytes > self.reserved_bytes {
            let extra = committed_bytes.saturating_sub(self.reserved_bytes);
            state.in_flight = state.in_flight.saturating_add(extra);
            self.reserved_bytes = committed_bytes;
        }
        Ok(())
    }

    fn commit(mut self, committed_bytes: u64) {
        self.committed = true;
        let tracked = std::mem::take(&mut self.in_flight_tracked);
        let reserved = std::mem::take(&mut self.reserved_bytes);
        let upload_path = std::mem::take(&mut self.upload_path);
        let mut state = self.budget.lock_state();
        if state.epoch == self.epoch {
            state.in_flight = state.in_flight.saturating_sub(reserved);
            if tracked {
                state.decrement_upload_in_flight(&upload_path);
            }
            state.record_committed_part(upload_path, self.part_id, committed_bytes);
        }
    }
}

impl Drop for StagedPartReservation {
    fn drop(&mut self) {
        if !self.committed {
            let mut state = self.budget.lock_state();
            if state.epoch == self.epoch {
                if self.reserved_bytes > 0 {
                    state.in_flight = state.in_flight.saturating_sub(self.reserved_bytes);
                }
                if self.in_flight_tracked {
                    state.decrement_upload_in_flight(&self.upload_path);
                }
            }
        }
    }
}

fn bucket_staging_budget(ctx: &Arc<crate::runtime::instance::InstanceContext>, bucket: &str) -> Arc<BucketStagingBudget> {
    let key = BucketStagingBudgetKey {
        ctx_ptr: Arc::as_ptr(ctx) as usize,
        bucket: bucket.to_owned(),
    };
    let mut budgets = BUCKET_STAGING_BUDGETS
        .get_or_init(|| Mutex::new(HashMap::new()))
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if let Some(entry) = budgets.get(&key)
        && entry.ctx.upgrade().is_some_and(|existing| Arc::ptr_eq(&existing, ctx))
    {
        return Arc::clone(&entry.budget);
    }
    budgets.retain(|_, entry| entry.ctx.strong_count() > 0);
    let budget = Arc::new(BucketStagingBudget::default());
    budgets.insert(
        key,
        BucketStagingBudgetEntry {
            ctx: Arc::downgrade(ctx),
            budget: Arc::clone(&budget),
        },
    );
    budget
}

fn release_multipart_staging_upload(ctx: &Arc<crate::runtime::instance::InstanceContext>, bucket: &str, upload_path: &str) {
    let Some(map) = BUCKET_STAGING_BUDGETS.get() else {
        return;
    };
    let key = BucketStagingBudgetKey {
        ctx_ptr: Arc::as_ptr(ctx) as usize,
        bucket: bucket.to_owned(),
    };
    let budget = {
        let budgets = map.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        budgets
            .get(&key)
            .filter(|entry| entry.ctx.upgrade().is_some_and(|existing| Arc::ptr_eq(&existing, ctx)))
            .map(|entry| Arc::clone(&entry.budget))
    };
    if let Some(budget) = budget {
        budget.lock_state().remove_upload(upload_path);
    }
}

#[cfg(test)]
fn reset_bucket_staging_budget_for_test(ctx: &Arc<crate::runtime::instance::InstanceContext>, bucket: &str) {
    if let Some(map) = BUCKET_STAGING_BUDGETS.get() {
        let key = BucketStagingBudgetKey {
            ctx_ptr: Arc::as_ptr(ctx) as usize,
            bucket: bucket.to_owned(),
        };
        map.lock().unwrap_or_else(std::sync::PoisonError::into_inner).remove(&key);
    }
}

static CAPPED_MULTIPART_STAGING: OnceLock<Mutex<HashMap<String, Arc<tokio::sync::Semaphore>>>> = OnceLock::new();

struct CappedMultipartStagingGuard {
    upload_id_path: String,
    permit: Option<tokio::sync::OwnedSemaphorePermit>,
}

impl Drop for CappedMultipartStagingGuard {
    fn drop(&mut self) {
        // Release the permit before checking the Arc count so a concurrent
        // Abort/Complete cleanup can remove the now-unused map entry.
        self.permit.take();
        remove_capped_multipart_staging_semaphore(&self.upload_id_path);
    }
}

/// Interim local pre-commit RAII cleanup owner for staged multipart part
/// artifacts under `.rustfs.sys/tmp/<tmp_part>`.
///
/// Armed right before opening part writers and transferred/disarmed once commit
/// takes ownership. If a `put_object_part` future is dropped or cancelled
/// before commit handoff (for example on client disconnect), `Drop` runs after
/// the inner future's writers have already dropped (LIFO order) and schedules
/// prompt cleanup of `.rustfs.sys/tmp/<tmp_part>` instead of leaving orphans
/// until the 24h stale-tmp sweep.
struct PreCommitPartStagingCleanupGuard {
    state: Option<(SetDisks, String)>,
}

impl PreCommitPartStagingCleanupGuard {
    fn disarmed() -> Self {
        Self { state: None }
    }

    fn arm(&mut self, set: SetDisks, tmp_part: String) {
        self.state = Some((set, tmp_part));
    }

    fn disarm(&mut self) {
        self.state = None;
    }

    fn take_for_transfer(&mut self) -> Option<(SetDisks, String)> {
        self.state.take()
    }

    fn armed_target(&self) -> Option<(&SetDisks, &str)> {
        self.state.as_ref().map(|(set, tmp)| (set, tmp.as_str()))
    }
}

impl Drop for PreCommitPartStagingCleanupGuard {
    fn drop(&mut self) {
        let Some((set, tmp_part)) = self.state.take() else {
            return;
        };
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                // Yield once so any just-dropped local file writer handles finish
                // unwinding before recursive staging deletion runs.
                tokio::task::yield_now().await;
                if let Err(err) = set.delete_all(RUSTFS_META_TMP_BUCKET, &tmp_part).await {
                    warn!(
                        event = EVENT_SET_DISK_MULTIPART,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_SET_DISK,
                        result = "drop_cleanup_failed",
                        tmp_part = %tmp_part,
                        error = ?err,
                        "Set disk multipart staging drop cleanup failed"
                    );
                }
            });
        }
    }
}

fn capped_multipart_staging_semaphore(upload_id_path: &str) -> Arc<tokio::sync::Semaphore> {
    CAPPED_MULTIPART_STAGING
        .get_or_init(|| Mutex::new(HashMap::new()))
        .lock()
        .expect("capped multipart staging semaphore map should not be poisoned")
        .entry(upload_id_path.to_owned())
        .or_insert_with(|| Arc::new(tokio::sync::Semaphore::new(1)))
        .clone()
}

fn remove_capped_multipart_staging_semaphore(upload_id_path: &str) {
    if let Some(map) = CAPPED_MULTIPART_STAGING.get() {
        let mut map = map
            .lock()
            .expect("capped multipart staging semaphore map should not be poisoned");
        let removable = map
            .get(upload_id_path)
            .is_some_and(|semaphore| Arc::strong_count(semaphore) == 1);
        if removable {
            map.remove(upload_id_path);
        }
    }
}

fn multipart_size_limit_from_metadata(metadata: &HashMap<String, String>) -> Result<Option<u64>> {
    if !contains_key_str(metadata, SUFFIX_MAX_TOTAL_OBJECT_SIZE) {
        return Ok(None);
    }

    let Some(value) = get_consistent_str(metadata, SUFFIX_MAX_TOTAL_OBJECT_SIZE) else {
        return Err(Error::InvalidArgument(
            "multipart upload".to_string(),
            SUFFIX_MAX_TOTAL_OBJECT_SIZE.to_string(),
            "missing or conflicting internal size limit".to_string(),
        ));
    };

    let limit = value.parse::<u64>().map_err(|_| {
        Error::InvalidArgument(
            "multipart upload".to_string(),
            SUFFIX_MAX_TOTAL_OBJECT_SIZE.to_string(),
            "invalid internal size limit".to_string(),
        )
    })?;
    Ok(Some(limit))
}

fn admitted_multipart_size(current: u64, candidate: u64, limit: u64) -> Result<u64> {
    let total = current.checked_add(candidate).ok_or_else(|| {
        Error::InvalidArgument(
            "multipart upload".to_string(),
            SUFFIX_MAX_TOTAL_OBJECT_SIZE.to_string(),
            "logical size overflow".to_string(),
        )
    })?;
    if total > limit {
        return Err(Error::EntityTooLarge(total, limit));
    }
    Ok(total)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum MultipartMetadataQuorum {
    Read,
    BindingRead,
    Write,
    Cleanup,
}

impl From<bool> for MultipartMetadataQuorum {
    fn from(write: bool) -> Self {
        if write { Self::Write } else { Self::Read }
    }
}

pub(crate) struct StaleMultipartCleanupGuard {
    file_info: FileInfo,
    upload_path: String,
    write_quorum: usize,
    lock_guard: ObjectLockDiagGuard,
}

/// Exact-key recovery is admitted only after every disk proves that the upload
/// metadata is absent. Keep the checked disk generation and upload lock through
/// deletion; a quorum miss is not proof that an upload is an orphan.
/// Final object data, completion replay identity, and old-data cleanup receipts
/// live under the destination bucket/object, never this staging path. This also
/// permits removing an exact orphan from a previous bucket incarnation without
/// claiming that its UploadID belongs to the current incarnation.
pub(crate) struct OrphanMultipartCleanupGuard {
    set: Arc<SetDisks>,
    disks: Vec<Option<DiskStore>>,
    upload_path: String,
    lock_guard: Arc<ObjectLockDiagGuard>,
    exists: bool,
}

impl OrphanMultipartCleanupGuard {
    pub(crate) async fn delete(&self, bucket: &str, object: &str, opts: &ObjectOptions) -> Result<bool> {
        fence_commit_on_lock_loss(Some(&self.lock_guard), "orphan_multipart_cleanup", &self.upload_path)?;
        ensure_multipart_bucket_lifecycle_lock_held(bucket, object, opts)?;
        if !self.exists {
            return Ok(false);
        }

        let results = join_all(self.disks.iter().map(|disk| async {
            let Some(disk) = disk else {
                return Err(DiskError::DiskNotFound);
            };
            match disk
                .delete(
                    RUSTFS_META_MULTIPART_BUCKET,
                    &self.upload_path,
                    crate::disk::DeleteOptions {
                        recursive: true,
                        ..Default::default()
                    },
                )
                .await
            {
                Err(DiskError::FileNotFound | DiskError::PathNotFound | DiskError::VolumeNotFound) => Ok(()),
                result => result,
            }
        }))
        .await;
        self.set.record_capacity_scope_if_needed(None, &self.disks);
        let errors = results.into_iter().map(|result| result.err()).collect::<Vec<_>>();
        if let Some(err) = reduce_write_quorum_errs(&errors, OBJECT_OP_IGNORED_ERRS, self.disks.len()) {
            return Err(to_object_err(err.into(), vec![bucket, object]));
        }
        fence_commit_on_lock_loss(Some(&self.lock_guard), "orphan_multipart_cleanup", &self.upload_path)?;
        ensure_multipart_bucket_lifecycle_lock_held(bucket, object, opts)?;
        Ok(true)
    }
}

pub(crate) struct DataMovementMultipartAbortGuard {
    upload_path: String,
    file_info: Option<FileInfo>,
    write_quorum: Option<usize>,
    lock_guard: ObjectLockDiagGuard,
}

impl DataMovementMultipartAbortGuard {
    pub(crate) fn add_namespace_lock_fence(&self, opts: &mut ObjectOptions) {
        opts.add_namespace_lock_guard(&self.lock_guard.guard);
    }

    pub(crate) async fn delete(&self, set: &SetDisks, bucket: &str, object: &str, opts: &ObjectOptions) -> Result<()> {
        #[cfg(any(test, feature = "test-util"))]
        pause_multipart_commit(bucket, object, MultipartCommitPause::AbortBeforeDelete).await;
        fence_commit_on_lock_loss(Some(&self.lock_guard), "abort_multipart_upload_commit", &self.upload_path)?;
        if opts
            .namespace_lock_fence
            .as_ref()
            .is_some_and(NamespaceLockFence::is_lock_lost)
        {
            return Err(StorageError::namespace_lock_unavailable(
                "abort_multipart_upload_outer_lock",
                bucket,
                object,
            ));
        }
        ensure_multipart_bucket_lifecycle_lock_held(bucket, object, opts)?;
        if let Some(write_quorum) = self.write_quorum {
            let original = self.file_info.as_ref().ok_or(StorageError::FileCorrupt)?;
            let disks = set.get_disks_internal().await;
            let cleanup = prepare_source_cleanup(
                &disks,
                set.cohort_disk_ids()?,
                bucket,
                object,
                &self.upload_path,
                recognized_native_source_controls(original)?,
                &set.multipart_proof_verification_context(),
            )
            .await?;
            fence_commit_on_lock_loss(Some(&self.lock_guard), "abort_multipart_upload_commit", &self.upload_path)?;
            if opts
                .namespace_lock_fence
                .as_ref()
                .is_some_and(NamespaceLockFence::is_lock_lost)
            {
                return Err(StorageError::namespace_lock_unavailable(
                    "abort_multipart_upload_outer_lock",
                    bucket,
                    object,
                ));
            }
            ensure_data_movement_upload_access(original, bucket, object, "", opts)?;
            ensure_multipart_bucket_incarnation(&set.ctx, original, bucket, object, "", opts.expected_bucket_incarnation_id)
                .await?;
            ensure_multipart_bucket_lifecycle_lock_held(bucket, object, opts)?;
            let outcome = set
                .delete_multipart_source_with_authority(&disks, (bucket, object, &self.upload_path), cleanup, write_quorum)
                .await?;
            if !outcome.all_disks_clean {
                SetDisks::persist_committed_aborted_record(&disks, &self.upload_path, write_quorum).await?;
            }
            release_multipart_staging_upload(&set.ctx, bucket, &self.upload_path);
            #[cfg(any(test, feature = "test-util"))]
            pause_multipart_commit(bucket, object, MultipartCommitPause::AbortAfterDelete).await;
        }
        Ok(())
    }
}

impl StaleMultipartCleanupGuard {
    pub(crate) fn file_info(&self) -> &FileInfo {
        &self.file_info
    }

    pub(crate) fn is_lock_lost(&self) -> bool {
        self.lock_guard.is_lock_lost()
    }

    pub(crate) async fn delete(self, set: &SetDisks) -> Result<()> {
        fence_commit_on_lock_loss(Some(&self.lock_guard), "stale_multipart_cleanup", &self.upload_path)?;
        let bucket = self
            .file_info
            .metadata
            .get(RUSTFS_MULTIPART_BUCKET_KEY)
            .ok_or(StorageError::FileCorrupt)?;
        let object = self
            .file_info
            .metadata
            .get(RUSTFS_MULTIPART_OBJECT_KEY)
            .ok_or(StorageError::FileCorrupt)?;
        let disks = set.get_disks_internal().await;
        let cleanup = prepare_source_cleanup(
            &disks,
            set.cohort_disk_ids()?,
            bucket,
            object,
            &self.upload_path,
            recognized_native_source_controls(&self.file_info)?,
            &set.multipart_proof_verification_context(),
        )
        .await?;
        fence_commit_on_lock_loss(Some(&self.lock_guard), "stale_multipart_cleanup", &self.upload_path)?;
        ensure_multipart_bucket_incarnation(&set.ctx, &self.file_info, bucket, object, "", None).await?;
        let result = set
            .delete_multipart_source_with_authority(&disks, (bucket, object, &self.upload_path), cleanup, self.write_quorum)
            .await;
        if let Ok(outcome) = &result {
            if outcome.all_disks_clean && SetDisks::all_disks_missing_upload_path(&disks, &self.upload_path).await {
                SetDisks::delete_multipart_aborted_record(&disks, &self.upload_path).await;
            }
            remove_capped_multipart_staging_semaphore(&self.upload_path);
            release_multipart_staging_upload(&set.ctx, bucket, &self.upload_path);
        }
        result.map(|_| ())
    }
}

#[cfg(any(test, feature = "test-util"))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MultipartCommitPause {
    NewUploadBeforeLockLost,
    #[cfg(test)]
    ListPartsAfterMetadata,
    #[cfg(test)]
    PartBindingAfterMetadata,
    #[cfg(test)]
    DecommissionBeforeUploadLock,
    PutPartBeforeLockAcquire,
    PutPartBeforeLockLost,
    PutPartAfterCapacityAdmission,
    PutPartAfterRename,
    AbortBeforeDelete,
    AbortAfterDelete,
    #[cfg(test)]
    BeforeConditionalNamespace,
    BeforeLockLost,
    BeforeQuotaRename,
    BeforeTransactionEpochVerify,
    BeforeObjectPublication,
    AfterObjectPublication,
    AfterRename,
}

#[cfg(any(test, feature = "test-util"))]
struct MultipartCommitBarrierState {
    bucket: String,
    object: String,
    pause: MultipartCommitPause,
    expected_arrivals: usize,
    arrivals: AtomicUsize,
    #[cfg(test)]
    committed: AtomicBool,
    arrived: tokio::sync::Notify,
    release: tokio::sync::Semaphore,
}

#[cfg(any(test, feature = "test-util"))]
pub struct MultipartCommitBarrier {
    state: Arc<MultipartCommitBarrierState>,
}

#[cfg(any(test, feature = "test-util"))]
static MULTIPART_COMMIT_BARRIER: std::sync::OnceLock<std::sync::Mutex<Option<Arc<MultipartCommitBarrierState>>>> =
    std::sync::OnceLock::new();

#[cfg(any(test, feature = "test-util"))]
impl MultipartCommitBarrier {
    pub fn install(bucket: &str, object: &str, pause: MultipartCommitPause) -> Self {
        Self::install_for_arrivals(bucket, object, pause, 1)
    }

    pub fn install_for_arrivals(bucket: &str, object: &str, pause: MultipartCommitPause, expected_arrivals: usize) -> Self {
        assert!(expected_arrivals > 0, "multipart commit barrier must wait for at least one arrival");
        let state = Arc::new(MultipartCommitBarrierState {
            bucket: bucket.to_string(),
            object: object.to_string(),
            pause,
            expected_arrivals,
            arrivals: AtomicUsize::new(0),
            #[cfg(test)]
            committed: AtomicBool::new(false),
            arrived: tokio::sync::Notify::new(),
            release: tokio::sync::Semaphore::new(0),
        });
        let mut slot = MULTIPART_COMMIT_BARRIER
            .get_or_init(|| std::sync::Mutex::new(None))
            .lock()
            .expect("multipart commit barrier mutex should not poison");
        assert!(slot.is_none(), "multipart commit barrier must be installed by one test at a time");
        *slot = Some(Arc::clone(&state));
        drop(slot);
        Self { state }
    }

    pub async fn wait_until_paused(&self) {
        tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                let arrived = self.state.arrived.notified();
                if self.state.arrivals.load(Ordering::Acquire) >= self.state.expected_arrivals {
                    return;
                }
                arrived.await;
            }
        })
        .await
        .expect("multipart completion should reach the deterministic commit barrier");
    }

    pub fn release(&self) {
        self.state.release.add_permits(self.state.expected_arrivals);
    }

    #[cfg(test)]
    pub(crate) fn commit_observed(&self) -> bool {
        self.state.committed.load(Ordering::Acquire)
    }
}

#[cfg(any(test, feature = "test-util"))]
impl Drop for MultipartCommitBarrier {
    fn drop(&mut self) {
        self.release();
        let mut slot = MULTIPART_COMMIT_BARRIER
            .get_or_init(|| std::sync::Mutex::new(None))
            .lock()
            .expect("multipart commit barrier mutex should not poison");
        if slot.as_ref().is_some_and(|state| Arc::ptr_eq(state, &self.state)) {
            *slot = None;
        }
    }
}

#[cfg(test)]
struct NewMultipartUploadCommitObservationState {
    bucket: String,
    object: String,
    committed: AtomicBool,
}

#[cfg(test)]
pub(crate) struct NewMultipartUploadCommitObservation {
    state: Arc<NewMultipartUploadCommitObservationState>,
}

#[cfg(test)]
static NEW_MULTIPART_UPLOAD_COMMIT_OBSERVATION: std::sync::OnceLock<
    std::sync::Mutex<Option<Arc<NewMultipartUploadCommitObservationState>>>,
> = std::sync::OnceLock::new();

#[cfg(test)]
impl NewMultipartUploadCommitObservation {
    pub(crate) fn install(bucket: &str, object: &str) -> Self {
        let state = Arc::new(NewMultipartUploadCommitObservationState {
            bucket: bucket.to_string(),
            object: object.to_string(),
            committed: AtomicBool::new(false),
        });
        let mut slot = NEW_MULTIPART_UPLOAD_COMMIT_OBSERVATION
            .get_or_init(|| std::sync::Mutex::new(None))
            .lock()
            .expect("new multipart upload commit observation mutex should not poison");
        assert!(slot.is_none(), "new multipart upload commit observation must be unique");
        *slot = Some(Arc::clone(&state));
        Self { state }
    }

    pub(crate) fn committed(&self) -> bool {
        self.state.committed.load(Ordering::Acquire)
    }
}

#[cfg(test)]
impl Drop for NewMultipartUploadCommitObservation {
    fn drop(&mut self) {
        let mut slot = NEW_MULTIPART_UPLOAD_COMMIT_OBSERVATION
            .get_or_init(|| std::sync::Mutex::new(None))
            .lock()
            .expect("new multipart upload commit observation mutex should not poison");
        if slot.as_ref().is_some_and(|state| Arc::ptr_eq(state, &self.state)) {
            *slot = None;
        }
    }
}

#[cfg(feature = "dst")]
fn should_dst_crash_multipart(
    disks: &[Option<DiskStore>],
    point: rustfs_dst_faults::crash::CrashPoint,
    bucket: &str,
    object: &str,
) -> bool {
    let full_key = format!("{bucket}/{object}");
    disks.iter().flatten().any(|disk| match disk.as_ref() {
        crate::disk::Disk::Sim(sim) => {
            let registry = sim.crash_registry();
            registry.take_if_armed(point, object) || registry.take_if_armed(point, &full_key)
        }
        _ => false,
    })
}

#[cfg(test)]
fn observe_new_multipart_upload_commit(bucket: &str, object: &str) {
    let state = NEW_MULTIPART_UPLOAD_COMMIT_OBSERVATION
        .get_or_init(|| std::sync::Mutex::new(None))
        .lock()
        .expect("new multipart upload commit observation mutex should not poison")
        .as_ref()
        .filter(|state| state.bucket == bucket && state.object == object)
        .cloned();
    if let Some(state) = state {
        state.committed.store(true, Ordering::Release);
    }
}

#[cfg(any(test, feature = "test-util"))]
async fn pause_multipart_commit(bucket: &str, object: &str, pause: MultipartCommitPause) {
    let barrier = {
        let mut slot = MULTIPART_COMMIT_BARRIER
            .get_or_init(|| std::sync::Mutex::new(None))
            .lock()
            .expect("multipart commit barrier mutex should not poison");
        if slot
            .as_ref()
            .is_some_and(|barrier| barrier.bucket == bucket && barrier.object == object && barrier.pause == pause)
        {
            if pause == MultipartCommitPause::BeforeTransactionEpochVerify {
                slot.take()
            } else {
                slot.clone()
            }
        } else {
            None
        }
    };
    if let Some(barrier) = barrier
        && let Ok(previous) = barrier.arrivals.try_update(Ordering::AcqRel, Ordering::Acquire, |current| {
            (current < barrier.expected_arrivals).then_some(current + 1)
        })
    {
        let arrival = previous + 1;
        if arrival == barrier.expected_arrivals {
            barrier.arrived.notify_one();
        }
        barrier
            .release
            .acquire()
            .await
            .expect("multipart commit barrier should remain open")
            .forget();
    }
}

#[cfg(test)]
fn observe_multipart_commit(bucket: &str, object: &str, pause: MultipartCommitPause) {
    let slot = MULTIPART_COMMIT_BARRIER
        .get_or_init(|| std::sync::Mutex::new(None))
        .lock()
        .expect("multipart commit barrier mutex should not poison");
    if let Some(barrier) = slot
        .as_ref()
        .filter(|barrier| barrier.bucket == bucket && barrier.object == object && barrier.pause == pause)
    {
        barrier.committed.store(true, Ordering::Release);
    }
}

fn map_upload_id_metadata_error(bucket: &str, object: &str, upload_id: &str, err: DiskError) -> Error {
    if err == DiskError::FileNotFound {
        return StorageError::InvalidUploadID(bucket.to_owned(), object.to_owned(), upload_id.to_owned());
    }
    err.into()
}

/// Abort a multipart commit when the guard's refresh heartbeat has observed a
/// refresh-quorum loss (backlog#899 Phase 2): a stale holder must not race a
/// concurrent committer past its fenced commit point.
fn fence_commit_on_lock_loss(guard: Option<&ObjectLockDiagGuard>, mode: &'static str, lock_path: &str) -> Result<()> {
    if guard.is_some_and(|guard| guard.is_lock_lost()) {
        return Err(StorageError::namespace_lock_unavailable(mode, RUSTFS_META_MULTIPART_BUCKET, lock_path));
    }
    Ok(())
}

fn recorded_multipart_owner(
    metadata: &HashMap<String, String>,
    bucket: &str,
    encoded_object: &str,
) -> Option<crate::storage_api_contracts::multipart::MultipartOwner> {
    let recorded_bucket = get_consistent_str(metadata, "multipart-bucket")?;
    let recorded_object = get_consistent_str(metadata, "multipart-object")?;
    if recorded_bucket != bucket || recorded_object != encoded_object {
        return None;
    }
    Some(crate::storage_api_contracts::multipart::MultipartOwner {
        bucket: recorded_bucket.to_owned(),
        object: decode_dir_object(recorded_object),
    })
}

fn multipart_bucket_incarnation_id(metadata: &HashMap<String, String>) -> Result<Option<Uuid>> {
    let Some(value) = rustfs_utils::http::metadata_compat::get_consistent_str(metadata, SUFFIX_BUCKET_INCARNATION_ID) else {
        if rustfs_utils::http::metadata_compat::contains_key_str(metadata, SUFFIX_BUCKET_INCARNATION_ID) {
            return Err(Error::other("invalid multipart bucket incarnation metadata"));
        }
        return Ok(None);
    };
    let incarnation = Uuid::parse_str(value).map_err(|_| Error::other("invalid multipart bucket incarnation metadata"))?;
    if incarnation.is_nil() {
        return Err(Error::other("invalid multipart bucket incarnation metadata"));
    }
    Ok(Some(incarnation))
}

fn multipart_bucket_incarnation_matches(metadata: &HashMap<String, String>, expected: Uuid) -> bool {
    matches!(multipart_bucket_incarnation_id(metadata), Ok(Some(actual)) if actual == expected)
}

fn orphan_multipart_upload_id_is_canonical(upload_id: &str) -> bool {
    let Ok(decoded) = base64_simd::URL_SAFE_NO_PAD.decode_to_vec(upload_id.as_bytes()) else {
        return false;
    };
    let Ok(decoded) = std::str::from_utf8(&decoded) else {
        return false;
    };
    let Some((_, raw)) = decoded.split_once('.') else {
        return false;
    };
    let Some((uuid, timestamp)) = raw.split_once('x') else {
        return false;
    };
    let Ok(id) = Uuid::parse_str(uuid) else {
        return false;
    };
    if id.is_nil() || id.to_string() != uuid {
        return false;
    }
    let Ok(timestamp_ns) = timestamp.parse::<i128>() else {
        return false;
    };
    if timestamp_ns.to_string() != timestamp {
        return false;
    }
    OffsetDateTime::from_unix_timestamp_nanos(timestamp_ns).is_ok()
}

fn legacy_multipart_upload_is_current(upload_initiated: Option<OffsetDateTime>, bucket_created: Option<OffsetDateTime>) -> bool {
    matches!(
        (upload_initiated, bucket_created),
        (Some(upload_initiated), Some(bucket_created)) if upload_initiated >= bucket_created
    )
}

fn validate_multipart_bucket_incarnation(
    metadata: &HashMap<String, String>,
    bucket: &str,
    object: &str,
    upload_id: &str,
    expected: Option<Uuid>,
    upload_initiated: Option<OffsetDateTime>,
    bucket_created: Option<OffsetDateTime>,
) -> Result<()> {
    let Some(expected) = expected else {
        return Ok(());
    };
    match multipart_bucket_incarnation_id(metadata) {
        Ok(Some(actual)) if actual == expected => return Ok(()),
        Ok(None) if legacy_multipart_upload_is_current(upload_initiated, bucket_created) => return Ok(()),
        _ => {}
    }
    Err(StorageError::InvalidUploadID(bucket.to_owned(), object.to_owned(), upload_id.to_owned()))
}

fn ensure_data_movement_upload_access(
    fi: &FileInfo,
    bucket: &str,
    object: &str,
    upload_id: &str,
    opts: &ObjectOptions,
) -> Result<()> {
    if rustfs_utils::http::contains_key_str(&fi.metadata, rustfs_utils::http::SUFFIX_DATA_MOVEMENT_UPLOAD) && !opts.data_movement
    {
        return Err(StorageError::InvalidUploadID(bucket.to_owned(), object.to_owned(), upload_id.to_owned()));
    }
    Ok(())
}

async fn ensure_multipart_bucket_incarnation(
    ctx: &crate::runtime::instance::InstanceContext,
    fi: &FileInfo,
    bucket: &str,
    object: &str,
    upload_id: &str,
    expected: Option<Uuid>,
) -> Result<()> {
    let bucket_created = if expected.is_some() && matches!(multipart_bucket_incarnation_id(&fi.metadata), Ok(None)) {
        Some(metadata_sys::created_at_in(ctx, bucket).await?)
    } else {
        None
    };
    validate_multipart_bucket_incarnation(&fi.metadata, bucket, object, upload_id, expected, fi.mod_time, bucket_created)
}

fn ensure_multipart_bucket_lifecycle_lock_held(bucket: &str, object: &str, opts: &ObjectOptions) -> Result<()> {
    let Some(fence) = opts.bucket_lifecycle_lock_fence.as_ref() else {
        if opts.expected_bucket_incarnation_id.is_some() && !crate::bucket::utils::is_meta_bucketname(bucket) {
            return Err(Error::other("multipart bucket lifecycle lock fence is missing"));
        }
        return Ok(());
    };
    if fence.is_lock_lost() {
        return Err(StorageError::namespace_lock_unavailable("multipart_bucket_generation", bucket, object));
    }
    Ok(())
}

fn has_part_directory_artifact(entries: &[String]) -> bool {
    // `LocalDisk::list_dir` and `SimDisk::list_dir` append a trailing '/' to
    // directory names (e.g. `.part.1.rustfs-txn/`, `.part-txn-<uuid>/`).
    // Any non-empty entry inside `<upload_path>/<data_dir>/` indicates a
    // committed, torn, or prepared part artifact and must not be counted as
    // `confirmed_absent` while peer disks are unavailable.
    entries.iter().any(|entry| !entry.trim_end_matches('/').is_empty())
}

fn empty_upload_fallback_possible(
    total_slots: usize,
    pending: usize,
    confirmed_absent: usize,
    non_ignored_errors: usize,
    read_quorum: usize,
    policy: MissingPartDirectoryPolicy,
) -> bool {
    if total_slots == 0 || non_ignored_errors > 0 {
        return false;
    }
    let max_possible_absent = confirmed_absent + pending;
    if max_possible_absent < read_quorum {
        return false;
    }
    match policy {
        MissingPartDirectoryPolicy::RequireAllDisks => max_possible_absent == total_slots,
        MissingPartDirectoryPolicy::QuorumAbsence => total_slots.saturating_sub(max_possible_absent) < read_quorum,
    }
}

fn empty_part_listing_proven(
    errs: &[Option<DiskError>],
    object_parts: &[Vec<String>],
    read_quorum: usize,
    policy: MissingPartDirectoryPolicy,
    all_online_reduced: bool,
) -> bool {
    if errs.is_empty() || errs.len() != object_parts.len() {
        return false;
    }
    let mut confirmed_absent = 0usize;
    let mut unavailable = 0usize;
    for (err, entries) in errs.iter().zip(object_parts) {
        match err {
            Some(DiskError::FileNotFound) => confirmed_absent += 1,
            None if !has_part_directory_artifact(entries) => confirmed_absent += 1,
            None => {}
            Some(err) if OBJECT_OP_IGNORED_ERRS.contains(err) => unavailable += 1,
            Some(_) => return false,
        }
    }
    if all_online_reduced && unavailable == 0 {
        return match policy {
            MissingPartDirectoryPolicy::RequireAllDisks | MissingPartDirectoryPolicy::QuorumAbsence => true,
        };
    }
    if confirmed_absent < read_quorum {
        return false;
    }
    match policy {
        MissingPartDirectoryPolicy::RequireAllDisks => confirmed_absent == errs.len(),
        // Once at least `read_quorum` disks confirm zero part/txn artifacts and
        // strictly fewer than `read_quorum` slots remain unaccounted for (with no
        // non-ignored errors), neither a write-quorum committed part (`W >= D`) nor
        // a read-quorum readable part (`D`) can exist on the unavailable disks.
        MissingPartDirectoryPolicy::QuorumAbsence => errs.len().saturating_sub(confirmed_absent) < read_quorum,
    }
}

#[derive(Clone, Copy)]
enum MissingPartDirectoryPolicy {
    RequireAllDisks,
    QuorumAbsence,
}

async fn collect_list_parts_results<F>(
    tasks: Vec<F>,
    read_quorum: usize,
    missing_dir_policy: MissingPartDirectoryPolicy,
) -> disk::error::Result<(Vec<Option<DiskError>>, Vec<Vec<String>>)>
where
    F: Future<Output = disk::error::Result<Vec<String>>> + Send + 'static,
{
    let total_slots = tasks.len();
    let mut errs = vec![Some(DiskError::DiskNotFound); total_slots];
    let mut object_parts = vec![Vec::new(); total_slots];
    let mut successful_responses = 0usize;
    let mut confirmed_absent = 0usize;
    let mut non_ignored_errors = 0usize;
    let mut pending = total_slots;
    let mut join_set = JoinSet::new();

    for (index, task) in tasks.into_iter().enumerate() {
        join_set.spawn(async move { (index, task.await) });
    }

    while let Some(join_result) = join_set.join_next().await {
        pending = pending.saturating_sub(1);

        match join_result {
            Ok((index, Ok(parts))) => {
                errs[index] = None;
                if !has_part_directory_artifact(&parts) {
                    confirmed_absent += 1;
                }
                object_parts[index] = parts;
                successful_responses += 1;
            }
            Ok((index, Err(err))) => {
                if err == DiskError::FileNotFound {
                    confirmed_absent += 1;
                } else if !OBJECT_OP_IGNORED_ERRS.contains(&err) {
                    non_ignored_errors += 1;
                }
                errs[index] = Some(err);
            }
            Err(_) => {}
        }

        if successful_responses + pending < read_quorum
            && !empty_upload_fallback_possible(
                total_slots,
                pending,
                confirmed_absent,
                non_ignored_errors,
                read_quorum,
                missing_dir_policy,
            )
        {
            return Err(DiskError::ErasureReadQuorum);
        }
    }

    if successful_responses < read_quorum {
        if empty_part_listing_proven(&errs, &object_parts, read_quorum, missing_dir_policy, false) {
            return Err(DiskError::FileNotFound);
        }

        return Err(DiskError::ErasureReadQuorum);
    }

    Ok((errs, object_parts))
}

// Size-dependent decisions must not discard a part merely because only a
// minority of its files was observed. All participants must answer, and each
// observed part must have a complete file/metadata pair on a read quorum.
fn validate_part_size_observations(
    errs: &[Option<DiskError>],
    object_parts: &[Vec<String>],
    read_quorum: usize,
) -> disk::error::Result<Vec<usize>> {
    if errs.iter().any(Option::is_some) {
        return Err(DiskError::ErasureReadQuorum);
    }
    let mut counts: HashMap<usize, usize> = HashMap::new();
    for entries in object_parts {
        let mut observed: HashMap<usize, u8> = HashMap::new();
        for entry in entries {
            let Some(name) = entry.strip_prefix("part.") else {
                continue;
            };
            let (number, flag) = match name.strip_suffix(".meta") {
                Some(number) => (number, 2),
                None => (name, 1),
            };
            let parsed = number.parse::<usize>().map_err(|_| DiskError::FileCorrupt)?;
            if !(1..=MAX_PARTS_COUNT).contains(&parsed)
                || !number.as_bytes().first().is_some_and(|digit| (b'1'..=b'9').contains(digit))
            {
                return Err(DiskError::FileCorrupt);
            }
            *observed.entry(parsed).or_default() |= flag;
        }
        for (number, flags) in observed {
            if flags != 3 {
                return Err(DiskError::FileCorrupt);
            }
            *counts.entry(number).or_default() += 1;
        }
    }
    if counts.values().any(|&count| count < read_quorum) {
        return Err(DiskError::ErasureReadQuorum);
    }
    let mut part_numbers: Vec<_> = counts.into_keys().collect();
    part_numbers.sort_unstable();
    Ok(part_numbers)
}

fn reduce_quorum_part_numbers(object_parts: Vec<Vec<String>>, read_quorum: usize) -> Vec<usize> {
    let mut part_quorum_map: HashMap<usize, usize> = HashMap::new();

    for drive_parts in object_parts {
        let mut parts_with_meta_count: HashMap<usize, usize> = HashMap::new();

        // part files can be either part.N or part.N.meta
        for part_path in drive_parts {
            if let Some(num_str) = part_path.strip_prefix("part.") {
                if let Some(meta_idx) = num_str.find(".meta") {
                    if let Ok(part_num) = num_str[..meta_idx].parse::<usize>() {
                        *parts_with_meta_count.entry(part_num).or_insert(0) += 1;
                    }
                } else if let Ok(part_num) = num_str.parse::<usize>() {
                    *parts_with_meta_count.entry(part_num).or_insert(0) += 1;
                }
            }
        }

        // Include only part.N.meta files with corresponding part.N
        for (&part_num, &cnt) in &parts_with_meta_count {
            if cnt >= 2 {
                *part_quorum_map.entry(part_num).or_insert(0) += 1;
            }
        }
    }

    let mut part_numbers = Vec::with_capacity(part_quorum_map.len());
    for (part_num, count) in part_quorum_map {
        if count >= read_quorum {
            part_numbers.push(part_num);
        }
    }

    part_numbers.sort();
    part_numbers
}

/// Applies the `max_uploads` page cap to an already marker-offset, sorted slice
/// of multipart uploads.
///
/// At most `max_uploads` entries are returned. When more uploads remain beyond
/// the page, the first overflow element acts purely as a truncation probe: it is
/// never returned, but flips `is_truncated` to `true` and yields a
/// `next_upload_id_marker` pointing at the last returned upload so the caller can
/// resume paging.
#[allow(dead_code, reason = "asserted by this file's tests (backlog#1823)")]
fn paginate_upload_page(remaining: &[MultipartInfo], max_uploads: usize) -> (Vec<MultipartInfo>, bool, Option<String>) {
    let is_truncated = remaining.len() > max_uploads;
    let page: Vec<MultipartInfo> = remaining.iter().take(max_uploads).cloned().collect();
    let next_upload_id_marker = if is_truncated {
        page.last().map(|upload| upload.upload_id.clone())
    } else {
        None
    };
    (page, is_truncated, next_upload_id_marker)
}

/// Deterministic per-upload damage during a multipart listing: the metadata
/// exists but is torn, undecodable, or not identifiable as an upload. The same
/// corrupt family as `classify_metadata_response_error`'s corrupt group. This
/// deliberately excludes transient fault shapes (`DiskNotFound`, `Timeout`,
/// `Io`, `ErasureReadQuorum` from offline-disk quorum loss, ...): degrading on
/// those would silently drop healthy uploads from a 200 listing while disks
/// are merely unreachable (issue #5716 review).
fn is_corrupt_upload_metadata_error(err: &DiskError) -> bool {
    matches!(
        err,
        DiskError::FileCorrupt | DiskError::CorruptedFormat | DiskError::CorruptedBackend | DiskError::OutdatedXLMeta
    )
}

fn multipart_upload_leaf_is_safe(leaf: &str) -> bool {
    !leaf.is_empty() && leaf != "." && leaf != ".." && !leaf.contains(['/', '\\', '\0'])
}

#[cfg(test)]
static MULTIPART_DISCOVERY_DIRECTORIES: std::sync::LazyLock<std::sync::Mutex<HashMap<String, Vec<String>>>> =
    std::sync::LazyLock::new(|| std::sync::Mutex::new(HashMap::new()));

#[cfg(test)]
fn observe_multipart_discovery_directory(bucket: &str, directory: &str) {
    if let Some(directories) = MULTIPART_DISCOVERY_DIRECTORIES
        .lock()
        .expect("multipart discovery observer lock")
        .get_mut(bucket)
    {
        directories.push(directory.to_owned());
    }
}

async fn multipart_index_roots_on_disk(disk: DiskStore, bucket: &str) -> disk::error::Result<(Uuid, Vec<String>)> {
    if !disk.is_online().await {
        return Err(DiskError::DiskNotFound);
    }
    let identity = disk
        .get_disk_id()
        .await?
        .filter(|id| !id.is_nil())
        .ok_or(DiskError::DiskNotFound)?;
    let query_bucket = bucket.to_owned();
    let roots = crate::disk::multipart_index::collect_pages(bucket, identity, move |marker| {
        let disk = disk.clone();
        let bucket = query_bucket.clone();
        async move { disk.list_multipart_index_roots(&bucket, marker.as_deref()).await }
    })
    .await?;
    Ok((identity, roots))
}

async fn multipart_upload_paths_on_disk(disk: DiskStore, bucket: &str, root_prefix: &str) -> disk::error::Result<Vec<String>> {
    if !disk.is_online().await {
        return Err(DiskError::DiskNotFound);
    }

    if !root_prefix.is_empty() && root_prefix != DATA_MOVEMENT_MULTIPART_PREFIX {
        #[cfg(test)]
        observe_multipart_discovery_directory(bucket, root_prefix);
        let upload_dirs = match disk.list_dir(bucket, RUSTFS_META_MULTIPART_BUCKET, root_prefix, -1).await {
            Ok(entries) => entries,
            Err(DiskError::FileNotFound | DiskError::VolumeNotFound) => return Ok(Vec::new()),
            Err(err) => return Err(err),
        };
        return Ok(upload_dirs
            .into_iter()
            .filter_map(|upload_dir| {
                let upload_dir = upload_dir.strip_suffix('/')?;
                multipart_upload_leaf_is_safe(upload_dir).then(|| format!("{root_prefix}/{upload_dir}"))
            })
            .collect());
    }

    #[cfg(test)]
    observe_multipart_discovery_directory(bucket, root_prefix);
    let sha_dirs = match disk.list_dir(bucket, RUSTFS_META_MULTIPART_BUCKET, root_prefix, -1).await {
        Ok(entries) => entries,
        Err(DiskError::FileNotFound | DiskError::VolumeNotFound) => return Ok(Vec::new()),
        Err(err) => return Err(err),
    };

    let sha_dirs = sha_dirs
        .into_iter()
        .map(|sha_dir| sha_dir.trim_end_matches('/').to_owned())
        .filter(|sha_dir| sha_dir.len() == 64 && sha_dir.bytes().all(|byte| byte.is_ascii_hexdigit()))
        .map(|sha_dir| {
            if root_prefix.is_empty() {
                sha_dir
            } else {
                format!("{root_prefix}/{sha_dir}")
            }
        })
        .collect::<Vec<_>>();
    let listed_upload_dirs = stream::iter(sha_dirs)
        .map(|sha_dir| {
            let disk = disk.clone();
            async move {
                #[cfg(test)]
                observe_multipart_discovery_directory(bucket, &sha_dir);
                match disk.list_dir(bucket, RUSTFS_META_MULTIPART_BUCKET, &sha_dir, -1).await {
                    Ok(entries) => Ok((sha_dir, entries)),
                    Err(DiskError::FileNotFound) => Ok((sha_dir, Vec::new())),
                    Err(err) => Err(err),
                }
            }
        })
        .buffer_unordered(MULTIPART_LIST_IO_CONCURRENCY)
        .collect::<Vec<_>>()
        .await;

    let mut upload_paths = Vec::new();
    for listed_upload_dirs in listed_upload_dirs {
        let (sha_dir, upload_dirs) = listed_upload_dirs?;
        upload_paths.reserve(upload_dirs.len());
        upload_paths.extend(upload_dirs.into_iter().filter_map(|upload_dir| {
            let upload_dir = upload_dir.strip_suffix('/')?;
            multipart_upload_leaf_is_safe(upload_dir).then(|| format!("{sha_dir}/{upload_dir}"))
        }));
    }

    Ok(upload_paths)
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum MultipartDiscovery {
    Quorum,
    Decommission,
    AllDisks,
}

struct MultipartUploadPaths {
    disks: Vec<Option<DiskStore>>,
    candidates: Vec<String>,
    minorities: Vec<(String, usize)>,
    quorum: usize,
    unknown: usize,
}

struct MultipartUploadListScope<'a> {
    bucket: &'a str,
    prefix: &'a str,
    exact_key: bool,
}

fn decommission_upload_path_present(probes: &[disk::error::Result<Vec<String>>], discovery_quorum: usize) -> Result<bool> {
    let mut present = 0;
    let mut missing = 0;
    for probe in probes {
        match probe {
            // Even an empty staging directory is physical evidence of a residual.
            Ok(_) => present += 1,
            Err(DiskError::FileNotFound | DiskError::PathNotFound | DiskError::VolumeNotFound) => missing += 1,
            Err(_) => {}
        }
    }
    if present >= discovery_quorum {
        Ok(true)
    } else if probes.len() - missing < discovery_quorum {
        // Even if every unreachable disk had the path, it would be below the discovery threshold.
        Ok(false)
    } else {
        Err(Error::ErasureReadQuorum)
    }
}

#[test]
fn decommission_upload_recheck_distinguishes_minority_and_unknown_directories() {
    let mut probes = [
        Ok(Vec::new()),
        Err(DiskError::FileNotFound),
        Err(DiskError::PathNotFound),
        Err(DiskError::VolumeNotFound),
    ];
    assert!(matches!(decommission_upload_path_present(&probes, 2), Ok(false)));
    probes[3] = Err(DiskError::Timeout);
    assert!(matches!(decommission_upload_path_present(&probes, 2), Err(Error::ErasureReadQuorum)));
    probes[2] = Ok(Vec::new());
    assert!(matches!(decommission_upload_path_present(&probes, 2), Ok(true)));
}

async fn probe_multipart_aborted_marker_quorum<F, Fut>(
    total_disks: usize,
    online_count: usize,
    legacy_quorum: usize,
    minimum_quorum: usize,
    mut probe: F,
) -> Result<bool>
where
    F: FnMut(usize) -> Fut,
    Fut: Future<Output = AbortedMarkerProbe>,
{
    if minimum_quorum == 0 || minimum_quorum > legacy_quorum || legacy_quorum > total_disks {
        return Err(Error::ErasureReadQuorum);
    }
    let mut in_flight = FuturesUnordered::new();
    for idx in 0..online_count {
        in_flight.push(probe(idx));
    }
    let mut legacy_count = 0;
    let mut confirmed_absent = 0;
    let mut staged = 0;
    while let Some(outcome) = in_flight.next().await {
        match outcome {
            AbortedMarkerProbe::Committed => return Ok(true),
            AbortedMarkerProbe::Legacy => {
                legacy_count += 1;
                if legacy_count >= legacy_quorum {
                    return Ok(true);
                }
            }
            AbortedMarkerProbe::Absent => {
                confirmed_absent += 1;
                if confirmed_absent > total_disks - minimum_quorum {
                    return Ok(false);
                }
            }
            AbortedMarkerProbe::Staged => staged += 1,
            AbortedMarkerProbe::Unreadable => {}
        }
    }
    // With every slot readable we can rule out a surviving commit among
    // staged records. A missing layout can still leave legacy votes ambiguous.
    if confirmed_absent + legacy_count + staged == total_disks && legacy_count < minimum_quorum {
        Ok(false)
    } else {
        Err(Error::ErasureReadQuorum)
    }
}

impl SetDisks {
    async fn read_multipart_info<const INCLUDE_OWNER: bool>(
        &self,
        bucket: &str,
        object: &str,
        upload_id: &str,
        opts: &ObjectOptions,
    ) -> Result<(MultipartInfo, Option<MultipartOwner>)> {
        let _upload_guard = self
            .acquire_multipart_upload_read_lock("get_multipart_info", bucket, object, upload_id, opts)
            .await?;
        let (mut fi, _) = self
            .check_upload_id_exists_with_opts(bucket, object, upload_id, false, opts)
            .await
            .map_err(|e| to_object_err(e, vec![bucket, object, upload_id]))?;
        ensure_data_movement_upload_access(&fi, bucket, object, upload_id, opts)?;
        ensure_multipart_bucket_incarnation(&self.ctx, &fi, bucket, object, upload_id, opts.expected_bucket_incarnation_id)
            .await?;
        ensure_multipart_bucket_lifecycle_lock_held(bucket, object, opts)?;

        #[cfg(test)]
        if INCLUDE_OWNER {
            pause_multipart_commit(bucket, object, MultipartCommitPause::PartBindingAfterMetadata).await;
        }
        let owner = if INCLUDE_OWNER {
            recorded_multipart_owner(&fi.metadata, bucket, object)
        } else {
            None
        };
        let info = MultipartInfo {
            bucket: bucket.to_owned(),
            object: decode_dir_object(object),
            upload_id: upload_id.to_owned(),
            version_id: fi.version_id.map(|version_id| {
                if version_id.is_nil() {
                    "null".to_owned()
                } else {
                    version_id.to_string()
                }
            }),
            user_defined: {
                strip_internal_multipart_metadata(&mut fi.metadata);
                rustfs_utils::http::metadata_compat::remove_str(
                    &mut fi.metadata,
                    crate::object_api::EC_READ_QUANTUM_INFO_INTERNAL_SUFFIX,
                );
                fi.metadata.clone()
            },
            ..Default::default()
        };
        Ok((info, owner))
    }

    pub(crate) async fn lookup_multipart_part_binding(
        &self,
        bucket: &str,
        object: &str,
        upload_id: &str,
        opts: &ObjectOptions,
    ) -> Result<(MultipartInfo, Option<MultipartOwner>)> {
        self.read_multipart_info::<true>(bucket, object, upload_id, opts).await
    }

    /// Reads one uploaded part of an active multipart upload as a plaintext reader.
    ///
    /// Returns `Ok(None)` when the upload exists but the part was never committed.
    /// Missing, aborted, or completed uploads surface as `InvalidUploadID`, matching
    /// the other staging operations. The upload and part read locks stay attached to
    /// the returned reader until it reaches EOF.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn get_active_multipart_part(
        &self,
        bucket: &str,
        object: &str,
        upload_id: &str,
        part_number: usize,
        range: Option<HTTPRangeSpec>,
        headers: &HeaderMap,
        opts: &ObjectOptions,
    ) -> Result<Option<crate::store::ActiveMultipartPart>> {
        crate::hp_guard!("SetDisks::get_active_multipart_part");
        if part_number == 0 || part_number > MAX_PARTS_COUNT {
            return Err(Error::InvalidPartNumber(part_number));
        }
        let upload_id_path = Self::validated_multipart_upload_path(bucket, object, upload_id, opts.data_movement)?;
        // Lock order: upload read lock, then the per-part read lock, matching put_object_part.
        let upload_guard = self
            .acquire_multipart_upload_read_lock("get_part", bucket, object, upload_id, opts)
            .await?;
        let part_lock_path = format!("{upload_id_path}/part.{part_number}");
        let part_guard = if opts.no_lock {
            None
        } else {
            Some(
                self.acquire_read_lock_diag("get_part", RUSTFS_META_MULTIPART_BUCKET, &part_lock_path)
                    .await?,
            )
        };
        let disks = self.get_disks_internal().await;
        let (fi, files_metas) = self
            .check_multipart_upload_path_exists_with_disks(
                &disks,
                bucket,
                object,
                upload_id,
                &upload_id_path,
                MultipartMetadataQuorum::Read,
                false,
            )
            .await?;
        ensure_data_movement_upload_access(&fi, bucket, object, upload_id, opts)?;
        ensure_multipart_bucket_incarnation(&self.ctx, &fi, bucket, object, upload_id, opts.expected_bucket_incarnation_id)
            .await?;
        ensure_multipart_bucket_lifecycle_lock_held(bucket, object, opts)?;
        let data_dir = fi.data_dir.unwrap_or_default();
        let part_path = format!("{upload_id_path}/{data_dir}/");
        let read_quorum = fi.read_quorum(self.default_read_quorum());
        let mut parts = Self::read_parts(&disks, &part_path, &[part_number], read_quorum)
            .await
            .map_err(|err| to_object_err(err.into(), vec![bucket, object]))?;
        let part_meta = parts.pop().ok_or(Error::PartMissingOrCorrupt)?;
        if let Some(error) = part_meta.error.as_deref() {
            if is_confirmed_missing_part_error(Some(error)) {
                return Ok(None);
            }
            return Err(Error::PartMissingOrCorrupt);
        }
        if part_meta.number != part_number || part_meta.etag.is_empty() {
            return Err(Error::PartMissingOrCorrupt);
        }
        let transformed = fi.is_compressed() || should_persist_encryption_original_size(&fi.metadata);
        // Untransformed parts from older uploads may record no actual size; the
        // stored size is then the plaintext size. Transformed or conflicting
        // sizes must resolve through the recorded plaintext length.
        let logical_size = if transformed {
            multipart_part_logical_size(part_meta.size, part_meta.actual_size, true)
        } else if part_meta.actual_size == 0 || usize::try_from(part_meta.actual_size).ok() == Some(part_meta.size) {
            Some(part_meta.size)
        } else {
            None
        }
        .ok_or(Error::PartMissingOrCorrupt)?;
        let stored_size = i64::try_from(part_meta.size).map_err(|_| Error::PartMissingOrCorrupt)?;
        let logical_size_i64 = i64::try_from(logical_size).map_err(|_| Error::PartMissingOrCorrupt)?;
        let version_id = fi
            .version_id
            .map(|id| if id.is_nil() { "null".to_owned() } else { id.to_string() });
        let mut part_fi = fi.clone();
        let mut metadata = fi.metadata.clone();
        metadata.insert("etag".to_owned(), format!("{}-{part_number}", part_meta.etag.trim_matches('"')));
        rustfs_utils::http::metadata_compat::remove_str(&mut metadata, SUFFIX_ACTUAL_SIZE);
        metadata.remove("x-rustfs-encryption-original-size");
        if transformed {
            insert_str(&mut metadata, SUFFIX_ACTUAL_SIZE, logical_size_i64.to_string());
            metadata.insert("x-rustfs-encryption-original-size".to_owned(), logical_size_i64.to_string());
        }
        part_fi.metadata = metadata;
        part_fi.parts = vec![part_meta.clone()];
        part_fi.size = stored_size;
        part_fi.mod_time = part_meta.mod_time.or(fi.mod_time);
        part_fi.data = None;
        let part_files: Vec<FileInfo> = files_metas
            .into_iter()
            .map(|mut file| {
                file.parts = vec![part_meta.clone()];
                file.size = stored_size;
                file.mod_time = part_fi.mod_time;
                file.data = None;
                file
            })
            .collect();
        let mut object_info = ObjectInfo::from_file_info(&part_fi, bucket, object, false);
        object_info.actual_size = logical_size_i64;
        let snapshot = super::super::GetObjectFileInfo::owned(part_fi, part_files, disks);
        let prepared = super::super::PreparedGetObjectMetadata {
            snapshot,
            object_info: Some(object_info),
        };
        let mut read_opts = opts.clone();
        read_opts.no_lock = true;
        read_opts.version_id = None;
        read_opts.versioned = false;
        read_opts.version_suspended = false;
        read_opts.part_number = None;
        read_opts.get_object_sink = None;
        use crate::storage_api_contracts::object::ObjectIO as _;
        let mut reader = super::super::with_prepared_get_object_metadata(
            prepared,
            self.get_object_reader(RUSTFS_META_MULTIPART_BUCKET, &upload_id_path, range, headers.clone(), &read_opts),
        )
        .await?;
        if reader.buffered_body.is_none() {
            if let Some(guard) = part_guard {
                reader.stream = Box::new(super::super::SetDiskLockGuardedReader {
                    inner: reader.stream,
                    guard: Some(guard),
                });
            }
            if let Some(guard) = upload_guard {
                reader.stream = Box::new(super::super::SetDiskLockGuardedReader {
                    inner: reader.stream,
                    guard: Some(guard),
                });
            }
        }
        let mut user_defined = fi.metadata;
        strip_internal_multipart_metadata(&mut user_defined);
        rustfs_utils::http::metadata_compat::remove_str(
            &mut user_defined,
            crate::object_api::EC_READ_QUANTUM_INFO_INTERNAL_SUFFIX,
        );
        Ok(Some(crate::store::ActiveMultipartPart {
            reader,
            part: PartInfo {
                part_num: part_number,
                last_mod: part_meta.mod_time,
                size: part_meta.size,
                etag: Some(part_meta.etag),
                actual_size: logical_size_i64,
                checksums: part_meta.checksums,
            },
            version_id,
            user_defined,
        }))
    }

    fn validated_multipart_upload_path(bucket: &str, object: &str, upload_id: &str, data_movement: bool) -> Result<String> {
        let path = Self::get_upload_id_dir(bucket, object, upload_id);
        if !path
            .split_once('/')
            .is_some_and(|(_, leaf)| multipart_upload_leaf_is_safe(leaf))
        {
            return Err(Error::InvalidUploadID(bucket.to_owned(), object.to_owned(), upload_id.to_owned()));
        }
        Ok(if data_movement {
            format!("{DATA_MOVEMENT_MULTIPART_PREFIX}/{path}")
        } else {
            path
        })
    }

    async fn current_multipart_logical_size(
        &self,
        bucket: &str,
        object: &str,
        upload_id: &str,
        upload_id_path: &str,
        fi: &FileInfo,
        replacing_part: usize,
    ) -> Result<u64> {
        let online_disks = self.get_disks_internal().await;
        let read_quorum = fi.read_quorum(self.default_read_quorum());
        let part_path = format!(
            "{}{}",
            path_join_buf(&[
                upload_id_path,
                fi.data_dir.map(|v| v.to_string()).unwrap_or_default().as_str(),
            ]),
            SLASH_SEPARATOR
        );
        let part_numbers =
            match Self::list_parts(&online_disks, &part_path, read_quorum, true, MissingPartDirectoryPolicy::RequireAllDisks)
                .await
            {
                Ok(parts) => parts,
                Err(DiskError::FileNotFound) => return Ok(0),
                Err(err) => return Err(to_object_err(err.into(), vec![bucket, object, upload_id])),
            };
        if part_numbers.is_empty() {
            return Ok(0);
        }
        let existing_parts =
            Self::read_parts(&online_disks, &part_path, &part_numbers, fi.write_quorum(self.default_write_quorum()))
                .await
                .map_err(|err| to_object_err(err.into(), vec![bucket, object, upload_id]))?;

        if existing_parts.len() != part_numbers.len() {
            return Err(Error::PartMissingOrCorrupt);
        }
        let transformed = fi.is_compressed() || should_persist_encryption_original_size(&fi.metadata);
        existing_parts
            .into_iter()
            .zip(part_numbers)
            .try_fold(0_u64, |total, (part, number)| {
                if part.number != number {
                    return Err(Error::PartMissingOrCorrupt);
                }
                if part.error.is_some() || part.number == replacing_part {
                    return if part.error.is_some() {
                        Err(Error::PartMissingOrCorrupt)
                    } else {
                        Ok(total)
                    };
                }
                let part_size = multipart_part_logical_size(part.size, part.actual_size, transformed)
                    .and_then(|size| u64::try_from(size).ok())
                    .ok_or(Error::PartMissingOrCorrupt)?;
                total.checked_add(part_size).ok_or_else(|| {
                    Error::InvalidArgument(
                        "multipart upload".to_string(),
                        SUFFIX_MAX_TOTAL_OBJECT_SIZE.to_string(),
                        "logical size overflow".to_string(),
                    )
                })
            })
    }

    async fn discover_multipart_upload_paths(
        &self,
        orig_bucket: &str,
        error_path: &str,
        root_prefix: &str,
        mode: MultipartDiscovery,
    ) -> Result<MultipartUploadPaths> {
        let disks = self.disks.read().await.clone();
        self.discover_multipart_upload_paths_on_disks(disks, orig_bucket, error_path, root_prefix, mode)
            .await
    }

    async fn discover_multipart_upload_paths_on_disks(
        &self,
        disks: Vec<Option<DiskStore>>,
        orig_bucket: &str,
        error_path: &str,
        root_prefix: &str,
        mode: MultipartDiscovery,
    ) -> Result<MultipartUploadPaths> {
        if disks.len() != self.set_drive_count || self.set_drive_count == 0 {
            return Err(Error::ErasureReadQuorum);
        }
        let discovery_quorum = multipart_metadata_discovery_quorum(self.set_drive_count, self.default_parity_count);
        let mut discovery_errors = (0..disks.len()).map(|_| Some(DiskError::DiskNotFound)).collect::<Vec<_>>();
        let mut candidate_counts = HashMap::<String, usize>::new();
        let mut discovery_tasks = JoinSet::new();
        for (index, disk) in disks.iter().enumerate() {
            let disk = disk.clone();
            // The staging root spans all buckets. A missing user volume on this
            // disk says nothing about the contents of that shared namespace.
            let orig_bucket = if mode == MultipartDiscovery::Decommission {
                String::new()
            } else {
                orig_bucket.to_owned()
            };
            let root_prefix = root_prefix.to_string();
            discovery_tasks.spawn(async move {
                let result = match disk {
                    Some(disk) => multipart_upload_paths_on_disk(disk, &orig_bucket, &root_prefix).await,
                    None => Err(DiskError::DiskNotFound),
                };
                (index, result)
            });
        }

        while let Some(task_result) = discovery_tasks.join_next().await {
            let Ok((index, result)) = task_result else {
                continue;
            };
            match result {
                Ok(paths) => {
                    discovery_errors[index] = None;
                    for path in paths {
                        *candidate_counts.entry(path).or_insert(0) += 1;
                    }
                }
                Err(err) => discovery_errors[index] = Some(err),
            }
        }

        let unknown = discovery_errors.iter().flatten().count();
        if mode == MultipartDiscovery::Decommission && disks.len() - unknown < discovery_quorum {
            return Err(Error::ErasureReadQuorum);
        }
        let required_discoveries = if mode == MultipartDiscovery::AllDisks {
            disks.len()
        } else {
            discovery_quorum
        };
        if let Some(err) = reduce_read_quorum_errs(&discovery_errors, OBJECT_OP_IGNORED_ERRS, required_discoveries) {
            return Err(to_object_err(err.into(), vec![orig_bucket, error_path]));
        }

        let mut candidates = Vec::new();
        let mut minorities = Vec::new();
        for (path, count) in candidate_counts {
            if count >= discovery_quorum {
                candidates.push(path);
            } else {
                minorities.push((path, count));
            }
        }
        candidates.sort_unstable();
        minorities.sort_unstable();
        Ok(MultipartUploadPaths {
            disks,
            candidates,
            minorities,
            quorum: discovery_quorum,
            unknown,
        })
    }

    pub(crate) async fn first_multipart_upload_path_for_decommission(
        &self,
        bucket: &str,
    ) -> Result<Option<(String, Option<String>)>> {
        let MultipartUploadPaths {
            disks,
            candidates,
            minorities,
            quorum,
            unknown,
        } = self
            .discover_multipart_upload_paths(bucket, RUSTFS_META_MULTIPART_BUCKET, "", MultipartDiscovery::Decommission)
            .await?;

        // Unknown disks can hide an entire path. For observed minorities they
        // only justify a recheck: a committed abort may already cover the path.
        let mut inconclusive = unknown >= quorum;
        let ambiguous = minorities
            .into_iter()
            .filter_map(|(path, count)| (count + unknown >= quorum).then_some(path));
        for path in candidates.into_iter().chain(ambiguous) {
            // The staging root spans buckets. Follow the lifecycle -> upload lock order
            // and let a concurrent Complete/Abort in another bucket finish its cleanup.
            #[cfg(test)]
            pause_multipart_commit(bucket, &path, MultipartCommitPause::DecommissionBeforeUploadLock).await;
            let guard = self
                .acquire_read_lock_diag("decommission_multipart_drain", RUSTFS_META_MULTIPART_BUCKET, &path)
                .await?;
            fence_commit_on_lock_loss(Some(&guard), "decommission_multipart_drain", &path)?;
            let (owner, upload_quorum) = self.decommission_upload_identity(&disks, &path).await.unzip();
            let remaining = self.recheck_decommission_upload(&disks, &path, quorum, upload_quorum).await;
            fence_commit_on_lock_loss(Some(&guard), "decommission_multipart_drain", &path)?;
            match remaining {
                Ok(true) => return Ok(Some((path, owner))),
                Ok(false) => {}
                // Retry only if no other path proves that the operator must drain an upload.
                Err(Error::ErasureReadQuorum) => inconclusive = true,
                Err(err) => return Err(err),
            }
        }
        if inconclusive {
            return Err(Error::ErasureReadQuorum);
        }
        Ok(None)
    }

    async fn recheck_decommission_upload(
        &self,
        disks: &[Option<DiskStore>],
        path: &str,
        discovery_quorum: usize,
        upload_quorum: Option<usize>,
    ) -> Result<bool> {
        // Match S3 lookup: legacy markers can satisfy the default quorum or a
        // verified lower upload quorum. Without metadata, exclude every possible
        // higher-parity abort before declaring a residual.
        let default = self.default_write_quorum();
        let (legacy_quorum, minimum_quorum) = match upload_quorum {
            Some(quorum) => (default.min(quorum), default.min(quorum)),
            None => (default, default.min(min_multipart_write_quorum(disks.len()))),
        };
        if Self::read_multipart_aborted_marker(disks, path, legacy_quorum, minimum_quorum, &[]).await? {
            return Ok(false);
        }
        let probes = join_all(disks.iter().map(|disk| async move {
            let disk = disk.as_ref().ok_or(DiskError::DiskNotFound)?;
            disk.list_dir("", RUSTFS_META_MULTIPART_BUCKET, path, 1).await
        }))
        .await;
        decommission_upload_path_present(&probes, discovery_quorum)
    }

    // Use the upload's own write quorum for legacy abort markers only when quorum
    // metadata identifies this path. Unattributed orphans still require a physical recheck.
    async fn decommission_upload_identity(&self, disks: &[Option<DiskStore>], path: &str) -> Option<(String, usize)> {
        let (sha_dir, _) = path.rsplit_once('/')?;
        let (metadata, errors) = Self::read_all_fileinfo(disks, "", RUSTFS_META_MULTIPART_BUCKET, path, "", false, false, false)
            .await
            .ok()?;
        let quorum = multipart_metadata_read_quorum(disks.len(), self.default_parity_count);
        let (_, modified, etag) = Self::list_online_disks(disks, &metadata, &errors, quorum);
        let file = Self::pick_valid_fileinfo(&metadata, modified, etag, quorum).ok()?;
        let bucket = get_consistent_str(&file.metadata, "multipart-bucket")?;
        let object = get_consistent_str(&file.metadata, "multipart-object")?;
        crate::bucket::utils::check_valid_bucket_name(bucket).ok()?;
        if object.is_empty() || Self::get_multipart_sha_dir(bucket, object) != sha_dir {
            return None;
        }
        if !file.has_valid_erasure_geometry()
            || file.erasure.data_blocks.checked_add(file.erasure.parity_blocks) != Some(disks.len())
        {
            return None;
        }
        Some((bucket.to_owned(), file.write_quorum(self.default_write_quorum())))
    }

    /// Returns `true` when any reachable disk carries a verified Phase-2
    /// committed abort record for `upload_id_path` (which embeds write-quorum
    /// prepare evidence and remains terminal after tolerated drive loss), or
    /// when at least `write_quorum` disks carry a legacy `b"aborted"` marker.
    ///
    /// Uses early-return quorum termination over `total_disks`: on a healthy
    /// upload, returning `false` requires only `total_disks - write_quorum + 1`
    /// fast confirmed-absent replies (never waiting on up to `write_quorum - 1`
    /// slow disks), while never falsely returning `false` after a committed
    /// `write_quorum`-of-`total_disks` abort followed by tolerated drive loss.
    async fn has_multipart_aborted_marker(disks: &[Option<DiskStore>], upload_id_path: &str, write_quorum: usize) -> bool {
        Self::has_multipart_aborted_marker_covering(disks, upload_id_path, write_quorum, &[]).await
    }

    async fn has_multipart_aborted_marker_covering(
        disks: &[Option<DiskStore>],
        upload_id_path: &str,
        write_quorum: usize,
        required_slots: &[usize],
    ) -> bool {
        // Ordinary callers only ask whether a terminal abort was positively observed.
        matches!(
            Self::read_multipart_aborted_marker(disks, upload_id_path, write_quorum, write_quorum, required_slots).await,
            Ok(true)
        )
    }

    async fn read_multipart_aborted_marker(
        disks: &[Option<DiskStore>],
        upload_id_path: &str,
        write_quorum: usize,
        minimum_quorum: usize,
        required_slots: &[usize],
    ) -> Result<bool> {
        let total_disks = disks.len();
        let online: Vec<DiskStore> = disks.iter().flatten().cloned().collect();
        let record_path = multipart_aborted_record_path(upload_id_path);
        probe_multipart_aborted_marker_quorum(total_disks, online.len(), write_quorum, minimum_quorum, |idx| {
            let disk = Arc::clone(&online[idx]);
            let record_path = record_path.clone();
            let upload_id_path = upload_id_path.to_owned();
            async move {
                match disk.read_all_control_metadata(RUSTFS_META_BUCKET, &record_path).await {
                    Ok(bytes) => {
                        parse_multipart_aborted_record(bytes.as_ref(), &upload_id_path, total_disks, write_quorum, required_slots)
                    }
                    Err(DiskError::FileNotFound | DiskError::PathNotFound | DiskError::VolumeNotFound) => {
                        AbortedMarkerProbe::Absent
                    }
                    Err(_) => AbortedMarkerProbe::Unreadable,
                }
            }
        })
        .await
    }

    async fn all_disks_missing_upload_path(disks: &[Option<DiskStore>], upload_id_path: &str) -> bool {
        if disks.is_empty() || disks.iter().any(Option::is_none) {
            return false;
        }
        let results = join_all(disks.iter().map(|disk| {
            let upload_id_path = upload_id_path.to_owned();
            async move {
                let Some(disk) = disk else {
                    return false;
                };
                matches!(
                    disk.list_dir("", RUSTFS_META_MULTIPART_BUCKET, &upload_id_path, 1).await,
                    Err(DiskError::FileNotFound | DiskError::PathNotFound | DiskError::VolumeNotFound)
                )
            }
        }))
        .await;
        results.into_iter().all(std::convert::identity)
    }

    async fn delete_multipart_aborted_record(disks: &[Option<DiskStore>], upload_id_path: &str) {
        let record_path = multipart_aborted_record_path(upload_id_path);
        let _ = join_all(disks.iter().map(|disk| {
            let record_path = record_path.clone();
            async move {
                let Some(disk) = disk else {
                    return;
                };
                let _ = disk
                    .delete(RUSTFS_META_BUCKET, &record_path, crate::disk::DeleteOptions::default())
                    .await;
            }
        }))
        .await;
    }

    async fn retire_aborted_upload_path_on_disk(disk: &DiskStore, upload_id_path: &str) -> bool {
        match disk
            .delete(
                RUSTFS_META_MULTIPART_BUCKET,
                upload_id_path,
                crate::disk::DeleteOptions {
                    recursive: true,
                    ..Default::default()
                },
            )
            .await
        {
            Ok(()) | Err(DiskError::FileNotFound | DiskError::PathNotFound | DiskError::VolumeNotFound) => return true,
            Err(_) => {}
        }

        // Fallback when recursive root deletion is rejected (for example, non-canonical
        // upload IDs or roots with `.mpu-*` native control entries): delete `xl.meta` and
        // staging entries individually so upload-metadata quorum is also broken for any
        // previous binary that does not read `multipart-aborted/` records.
        let xl_meta_path = format!("{upload_id_path}/{STORAGE_FORMAT_FILE}");
        let _ = disk
            .delete(RUSTFS_META_MULTIPART_BUCKET, &xl_meta_path, crate::disk::DeleteOptions::default())
            .await;
        let commit_meta_path = format!("{upload_id_path}/{MULTIPART_COMMIT_METADATA_FILE}");
        let _ = disk
            .delete(RUSTFS_META_MULTIPART_BUCKET, &commit_meta_path, crate::disk::DeleteOptions::default())
            .await;
        if let Ok(entries) = disk.list_dir("", RUSTFS_META_MULTIPART_BUCKET, upload_id_path, -1).await {
            for raw_entry in entries {
                let entry = raw_entry.trim_end_matches('/');
                if entry.is_empty() {
                    continue;
                }
                if entry.starts_with("part.") || entry == MULTIPART_RECOVERY_DIR || Uuid::parse_str(entry).is_ok() {
                    let target = format!("{upload_id_path}/{entry}");
                    let _ = disk
                        .delete(
                            RUSTFS_META_MULTIPART_BUCKET,
                            &target,
                            crate::disk::DeleteOptions {
                                recursive: true,
                                ..Default::default()
                            },
                        )
                        .await;
                }
            }
        }
        let _ = disk
            .delete(RUSTFS_META_MULTIPART_BUCKET, upload_id_path, crate::disk::DeleteOptions::default())
            .await;

        matches!(
            disk.read_all(RUSTFS_META_MULTIPART_BUCKET, &xl_meta_path).await,
            Err(DiskError::FileNotFound | DiskError::PathNotFound | DiskError::VolumeNotFound)
        )
    }

    async fn persist_committed_aborted_record(
        disks: &[Option<DiskStore>],
        upload_id_path: &str,
        write_quorum: usize,
    ) -> Result<()> {
        let total_disks = disks.len();
        let online_count = disks.iter().filter(|d| d.is_some()).count();
        if total_disks == 0 || write_quorum == 0 || write_quorum > total_disks || online_count < write_quorum {
            return Err(Error::ErasureWriteQuorum);
        }
        let record_path = multipart_aborted_record_path(upload_id_path);
        let round_id = Uuid::new_v4();

        // Phase 1: Stage uncommitted abort markers across reachable disks without
        // downgrading any existing committed abort record.
        let stage_results = join_all(disks.iter().enumerate().map(|(slot, disk)| {
            let record_path = record_path.clone();
            let upload_id_path = upload_id_path.to_owned();
            async move {
                let Some(disk) = disk else {
                    return None;
                };
                if let Ok(existing) = disk.read_all(RUSTFS_META_BUCKET, &record_path).await
                    && parse_multipart_aborted_record(existing.as_ref(), &upload_id_path, total_disks, write_quorum, &[])
                        == AbortedMarkerProbe::Committed
                {
                    return Some((slot, Arc::clone(disk), true));
                }
                let staged = encode_staged_aborted_record(round_id, write_quorum, slot, &upload_id_path);
                disk.write_all(RUSTFS_META_BUCKET, &record_path, staged)
                    .await
                    .is_ok()
                    .then(|| (slot, Arc::clone(disk), false))
            }
        }))
        .await;

        let prepared: Vec<(usize, DiskStore, bool)> = stage_results.into_iter().flatten().collect();
        if prepared.len() < write_quorum {
            // Roll back any newly staged minority markers so a failed below-quorum
            // abort does not leave stray tombstones behind or touch upload metadata.
            let _ = join_all(
                prepared
                    .into_iter()
                    .filter_map(|(_, disk, already_committed)| (!already_committed).then_some(disk))
                    .map(|disk| {
                        let record_path = record_path.clone();
                        async move {
                            let _ = disk
                                .delete(RUSTFS_META_BUCKET, &record_path, crate::disk::DeleteOptions::default())
                                .await;
                        }
                    }),
            )
            .await;
            return Err(Error::ErasureWriteQuorum);
        }

        // Phase 2: Persist committed abort evidence recording the write-quorum
        // prepare cohort. Any surviving committed copy remains recognizable as
        // terminal after subsequent tolerated drive losses.
        let prepared_slots: Vec<usize> = prepared.iter().map(|(slot, _, _)| *slot).collect();
        let committed_payload = encode_committed_aborted_record(round_id, write_quorum, &prepared_slots, upload_id_path);
        let already_committed_slots: HashSet<usize> = prepared
            .iter()
            .filter_map(|(slot, _, already_committed)| (*already_committed).then_some(*slot))
            .collect();
        let commit_results = join_all(disks.iter().enumerate().map(|(slot, disk)| {
            let record_path = record_path.clone();
            let payload = committed_payload.clone();
            let already_committed = already_committed_slots.contains(&slot);
            async move {
                let Some(disk) = disk else {
                    return false;
                };
                disk.write_all(RUSTFS_META_BUCKET, &record_path, payload).await.is_ok() || already_committed
            }
        }))
        .await;
        let committed_count = commit_results.into_iter().filter(|&ok| ok).count();
        if committed_count == 0 {
            let _ = join_all(
                prepared
                    .into_iter()
                    .filter_map(|(_, disk, already_committed)| (!already_committed).then_some(disk))
                    .map(|disk| {
                        let record_path = record_path.clone();
                        async move {
                            let _ = disk
                                .delete(RUSTFS_META_BUCKET, &record_path, crate::disk::DeleteOptions::default())
                                .await;
                        }
                    }),
            )
            .await;
            return Err(Error::ErasureWriteQuorum);
        }
        if committed_count < write_quorum {
            return Err(Error::ErasureWriteQuorum);
        }

        Ok(())
    }

    async fn write_aborted_marker_and_sweep_parts(
        disks: &[Option<DiskStore>],
        upload_id_path: &str,
        write_quorum: usize,
    ) -> Result<()> {
        Self::persist_committed_aborted_record(disks, upload_id_path, write_quorum).await?;
        // Phase 3: Remove upload metadata (`xl.meta`) and staging entries on at
        // least `write_quorum` disks so a previous binary that ignores
        // `multipart-aborted/` records also sees below-quorum upload metadata
        // even after a marker-bearing disk fails and the fourth disk returns.
        let retire_results = join_all(disks.iter().map(|disk| {
            let upload_id_path = upload_id_path.to_owned();
            async move {
                let Some(disk) = disk else {
                    return false;
                };
                Self::retire_aborted_upload_path_on_disk(disk, &upload_id_path).await
            }
        }))
        .await;
        let retired_count = retire_results.into_iter().filter(|&ok| ok).count();
        if retired_count < write_quorum {
            return Err(Error::ErasureWriteQuorum);
        }
        Ok(())
    }

    async fn read_quorum_abort_fallback_fileinfo(
        &self,
        bucket: &str,
        object: &str,
        upload_id: &str,
        upload_id_path: &str,
    ) -> Result<FileInfo> {
        let disks = self.get_disks_internal().await;
        if Self::has_multipart_aborted_marker(&disks, upload_id_path, self.default_write_quorum()).await {
            return Err(StorageError::InvalidUploadID(bucket.to_owned(), object.to_owned(), upload_id.to_owned()));
        }
        let (mut parts_metadata, mut errs) =
            Self::read_all_fileinfo(&disks, bucket, RUSTFS_META_MULTIPART_BUCKET, upload_id_path, "", false, false, false)
                .await?;
        match cleanup_source_metadata(
            &disks,
            (bucket, object, upload_id_path),
            parts_metadata.clone(),
            errs.clone(),
            &self.multipart_proof_verification_context(),
        )
        .await
        {
            Ok(observed) => {
                if let Some(original) = observed.certified_original {
                    return Ok(original);
                }
                parts_metadata = observed.metadata;
                errs = observed.errors;
            }
            Err(DiskError::ErasureWriteQuorum | DiskError::ErasureReadQuorum) => {
                for (slot, disk) in disks.iter().enumerate() {
                    if errs[slot].is_none() {
                        continue;
                    }
                    let Some(disk) = disk else {
                        continue;
                    };
                    if let Ok(crate::disk::multipart_source::MultipartSourceResponse::Inspected(inspection)) = disk
                        .recover_multipart_source(crate::disk::multipart_source::MultipartSourceRequest {
                            protocol_version: crate::disk::multipart_source::MULTIPART_SOURCE_PROTOCOL_VERSION,
                            path: upload_id_path.to_owned(),
                            operation: crate::disk::multipart_source::MultipartSourceOperation::Inspect { lineage: None },
                        })
                        .await
                        && let Some(raw) = inspection.original
                        && let Ok(original) = rustfs_filemeta::get_file_info(
                            &raw,
                            RUSTFS_META_MULTIPART_BUCKET,
                            upload_id_path,
                            "",
                            rustfs_filemeta::FileInfoOpts {
                                data: false,
                                include_free_versions: false,
                                include_part_checksums: true,
                            },
                        )
                    {
                        parts_metadata[slot] = original;
                        errs[slot] = None;
                    }
                }
            }
            Err(err) => return Err(err.into()),
        }
        let mut reachable = 0_usize;
        let mut candidate: Option<FileInfo> = None;
        for (info, err) in parts_metadata.into_iter().zip(&errs) {
            match err {
                None => {
                    reachable += 1;
                    if candidate.is_none() && file_info_is_valid_for_metadata(&info) {
                        candidate = Some(info);
                    }
                }
                Some(
                    DiskError::FileNotFound
                    | DiskError::FileVersionNotFound
                    | DiskError::VolumeNotFound
                    | DiskError::ErasureWriteQuorum,
                ) => {
                    reachable += 1;
                }
                Some(_) => {}
            }
        }
        if let Some(fi) = candidate {
            let write_quorum = fi.write_quorum(self.default_write_quorum());
            if reachable < write_quorum {
                return Err(Error::ErasureWriteQuorum);
            }
            return Ok(fi);
        }
        if reachable >= self.default_read_quorum() {
            return Err(StorageError::InvalidUploadID(bucket.to_owned(), object.to_owned(), upload_id.to_owned()));
        }
        Err(Error::ErasureWriteQuorum)
    }

    async fn try_evict_idle_staged_upload_on_set(&self, bucket: &str, candidate_path: &str, idle_threshold: Duration) -> bool {
        if idle_threshold.is_zero() || candidate_path.starts_with(DATA_MOVEMENT_MULTIPART_PREFIX) {
            return false;
        }
        let has_capped_in_flight = || {
            CAPPED_MULTIPART_STAGING.get().is_some_and(|map| {
                map.lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .get(candidate_path)
                    .is_some_and(|sem| sem.available_permits() == 0)
            })
        };
        if has_capped_in_flight() {
            return false;
        }
        let budget = bucket_staging_budget(&self.ctx, bucket);
        if !budget.is_upload_idle_for_eviction(candidate_path, idle_threshold) {
            return false;
        }
        let default_write_quorum = self.default_write_quorum();
        let disks = self.get_disks_internal().await;
        if Self::has_multipart_aborted_marker(&disks, candidate_path, default_write_quorum).await {
            remove_capped_multipart_staging_semaphore(candidate_path);
            release_multipart_staging_upload(&self.ctx, bucket, candidate_path);
            return true;
        }
        let Ok(ns_lock) = <Self as crate::storage_api_contracts::namespace::NamespaceLocking>::new_ns_lock(
            self,
            RUSTFS_META_MULTIPART_BUCKET,
            candidate_path,
        )
        .await
        else {
            return false;
        };
        let Ok(lock_guard) = ns_lock.get_write_lock(Duration::from_millis(150)).await else {
            return false;
        };
        // Revalidate authoritative activity after acquiring the upload write lock so
        // an upload that started or committed a part while we waited is never evicted.
        if has_capped_in_flight() || !budget.is_upload_idle_for_eviction(candidate_path, idle_threshold) {
            return false;
        }
        let disks = self.get_disks_internal().await;
        if Self::has_multipart_aborted_marker(&disks, candidate_path, default_write_quorum).await {
            remove_capped_multipart_staging_semaphore(candidate_path);
            release_multipart_staging_upload(&self.ctx, bucket, candidate_path);
            return true;
        }
        let Ok((parts_metadata, errs)) =
            Self::read_all_fileinfo(&disks, bucket, RUSTFS_META_MULTIPART_BUCKET, candidate_path, "", false, false, false).await
        else {
            return false;
        };
        let mut valid_info: Option<&FileInfo> = None;
        let mut latest_mod_time: Option<OffsetDateTime> = None;
        for (info, err) in parts_metadata.iter().zip(&errs) {
            if err.is_none() && file_info_is_valid_for_metadata(info) {
                if rustfs_utils::http::contains_key_str(&info.metadata, rustfs_utils::http::SUFFIX_DATA_MOVEMENT_UPLOAD) {
                    return false;
                }
                if info
                    .metadata
                    .get(RUSTFS_MULTIPART_BUCKET_KEY)
                    .is_some_and(|owner_bucket| owner_bucket != bucket)
                {
                    return false;
                }
                if let Some(mod_time) = info.mod_time
                    && latest_mod_time.is_none_or(|prev| mod_time > prev)
                {
                    latest_mod_time = Some(mod_time);
                }
                if valid_info.is_none() {
                    valid_info = Some(info);
                }
            }
        }
        let Some(fi) = valid_info else {
            return false;
        };
        let write_quorum = fi.write_quorum(default_write_quorum);
        let read_quorum = fi.read_quorum(self.default_read_quorum());
        if write_quorum < default_write_quorum && Self::has_multipart_aborted_marker(&disks, candidate_path, write_quorum).await {
            remove_capped_multipart_staging_semaphore(candidate_path);
            release_multipart_staging_upload(&self.ctx, bucket, candidate_path);
            return true;
        }
        let part_path = format!(
            "{}{}",
            path_join_buf(&[
                candidate_path,
                fi.data_dir.map(|v| v.to_string()).unwrap_or_default().as_str(),
            ]),
            SLASH_SEPARATOR
        );
        match Self::list_parts(&disks, &part_path, read_quorum, false, MissingPartDirectoryPolicy::QuorumAbsence).await {
            Ok(part_numbers) if !part_numbers.is_empty() => {
                let Ok(object_parts) = Self::read_parts(&disks, &part_path, &part_numbers, read_quorum).await else {
                    return false;
                };
                for part in object_parts {
                    if let Some(mod_time) = part.mod_time
                        && latest_mod_time.is_none_or(|prev| mod_time > prev)
                    {
                        latest_mod_time = Some(mod_time);
                    }
                }
            }
            Ok(_) | Err(DiskError::FileNotFound) => {}
            Err(_) => return false,
        }
        if let Some(latest_mod) = latest_mod_time {
            let age_nanos = (OffsetDateTime::now_utc() - latest_mod).whole_nanoseconds();
            if age_nanos < 0 || (age_nanos as u128) < idle_threshold.as_nanos() {
                let refreshed = u64::try_from(age_nanos.max(0))
                    .ok()
                    .and_then(|ns| Instant::now().checked_sub(Duration::from_nanos(ns)))
                    .unwrap_or_else(Instant::now);
                budget.record_upload_activity(candidate_path, refreshed);
                return false;
            }
        }
        if lock_guard.is_lock_lost()
            || has_capped_in_flight()
            || !budget.is_upload_idle_for_eviction(candidate_path, idle_threshold)
        {
            return false;
        }
        if Self::write_aborted_marker_and_sweep_parts(&disks, candidate_path, write_quorum)
            .await
            .is_ok()
        {
            remove_capped_multipart_staging_semaphore(candidate_path);
            release_multipart_staging_upload(&self.ctx, bucket, candidate_path);
            return true;
        }
        false
    }

    async fn try_evict_idle_staged_upload(&self, bucket: &str, candidate_path: &str, idle_threshold: Duration) -> bool {
        if idle_threshold.is_zero() {
            return false;
        }
        if let Some(store) = metadata_sys::object_store_if_initialized_in(&self.ctx).await {
            for pool in &store.pools {
                for set in &pool.disk_set {
                    if set
                        .try_evict_idle_staged_upload_on_set(bucket, candidate_path, idle_threshold)
                        .await
                    {
                        return true;
                    }
                }
            }
            false
        } else {
            self.try_evict_idle_staged_upload_on_set(bucket, candidate_path, idle_threshold)
                .await
        }
    }

    pub(crate) async fn data_movement_multipart_upload_ids(
        &self,
        bucket: &str,
        object: &str,
        expected_incarnation_id: Option<Uuid>,
        upload_identity: &str,
    ) -> Result<Vec<String>> {
        let expected_parent = format!("{DATA_MOVEMENT_MULTIPART_PREFIX}/{}", Self::get_multipart_sha_dir(bucket, object));
        let MultipartUploadPaths {
            candidates: candidate_paths,
            minorities,
            ..
        } = self
            .discover_multipart_upload_paths(bucket, object, &expected_parent, MultipartDiscovery::Quorum)
            .await?;
        if !minorities.is_empty() {
            return Err(Error::DecommissionCapacityBlocked {
                message: "data movement multipart cleanup found an upload path on fewer than the discovery quorum of disks"
                    .to_string(),
            });
        }
        let mut upload_ids = Vec::new();
        for upload_path in candidate_paths {
            let Some((parent, raw_upload_id)) = upload_path.rsplit_once('/') else {
                continue;
            };
            if parent != expected_parent || raw_upload_id.is_empty() {
                continue;
            }
            let upload_id = runtime_sources::deployment_upload_id(raw_upload_id);
            let file_info = match self
                .check_multipart_upload_path_exists(bucket, object, &upload_id, &upload_path, MultipartMetadataQuorum::Read, true)
                .await
            {
                Ok((file_info, _)) => file_info,
                Err(err) if crate::error::is_err_invalid_upload_id(&err) || crate::error::is_err_object_not_found(&err) => {
                    return Err(Error::DecommissionCapacityBlocked {
                        message: format!(
                            "data movement multipart cleanup found quorum-visible upload path {upload_path} without verifiable metadata: {err}"
                        ),
                    });
                }
                Err(err) => return Err(err),
            };
            if file_info.metadata.get(RUSTFS_MULTIPART_BUCKET_KEY).map(String::as_str) != Some(bucket)
                || file_info.metadata.get(RUSTFS_MULTIPART_OBJECT_KEY).map(String::as_str) != Some(object)
            {
                return Err(Error::other("data movement multipart upload target metadata is inconsistent"));
            }
            if expected_incarnation_id
                .is_some_and(|expected| !multipart_bucket_incarnation_matches(&file_info.metadata, expected))
            {
                return Err(Error::other("data movement multipart upload bucket incarnation is inconsistent"));
            }
            let Some(actual_upload_identity) =
                rustfs_utils::http::get_consistent_str(&file_info.metadata, rustfs_utils::http::SUFFIX_DATA_MOVEMENT_UPLOAD)
            else {
                return Err(Error::other("data movement multipart upload identity is inconsistent"));
            };
            if actual_upload_identity != upload_identity {
                continue;
            }
            upload_ids.push(upload_id);
        }
        upload_ids.sort_unstable();
        upload_ids.dedup();
        Ok(upload_ids)
    }

    async fn acquire_multipart_upload_read_lock(
        &self,
        op: &'static str,
        bucket: &str,
        object: &str,
        upload_id: &str,
        opts: &ObjectOptions,
    ) -> Result<Option<ObjectLockDiagGuard>> {
        if opts.no_lock {
            return Ok(None);
        }

        let upload_id_path = Self::validated_multipart_upload_path(bucket, object, upload_id, opts.data_movement)?;
        self.acquire_read_lock_diag(op, RUSTFS_META_MULTIPART_BUCKET, &upload_id_path)
            .await
            .map(Some)
    }

    async fn acquire_multipart_upload_write_lock(
        &self,
        op: &'static str,
        bucket: &str,
        object: &str,
        upload_id: &str,
        opts: &ObjectOptions,
    ) -> Result<Option<ObjectLockDiagGuard>> {
        if opts.no_lock {
            return Ok(None);
        }

        let upload_id_path = Self::validated_multipart_upload_path(bucket, object, upload_id, opts.data_movement)?;
        self.acquire_write_lock_diag(op, RUSTFS_META_MULTIPART_BUCKET, &upload_id_path)
            .await
            .map(Some)
    }

    pub(crate) async fn lock_data_movement_multipart_abort(
        &self,
        bucket: &str,
        object: &str,
        upload_id: &str,
        expected_upload_identity: Option<&str>,
        opts: &ObjectOptions,
    ) -> Result<Option<DataMovementMultipartAbortGuard>> {
        let upload_path = Self::validated_multipart_upload_path(bucket, object, upload_id, true)?;
        let lock_guard = self
            .acquire_write_lock_diag("abort_data_movement_multipart", RUSTFS_META_MULTIPART_BUCKET, &upload_path)
            .await?;
        let file_info = match self
            .check_multipart_upload_path_exists(bucket, object, upload_id, &upload_path, MultipartMetadataQuorum::Write, true)
            .await
        {
            Ok((file_info, _)) => file_info,
            Err(err) if crate::error::is_err_invalid_upload_id(&err) || crate::error::is_err_object_not_found(&err) => {
                return Ok(Some(DataMovementMultipartAbortGuard {
                    upload_path,
                    file_info: None,
                    write_quorum: None,
                    lock_guard,
                }));
            }
            Err(err) => return Err(err),
        };
        ensure_data_movement_upload_access(&file_info, bucket, object, upload_id, opts)?;
        let upload_identity =
            rustfs_utils::http::get_consistent_str(&file_info.metadata, rustfs_utils::http::SUFFIX_DATA_MOVEMENT_UPLOAD);
        if upload_identity.is_none() || expected_upload_identity.is_some_and(|expected| upload_identity != Some(expected)) {
            return Err(StorageError::InvalidUploadID(bucket.to_owned(), object.to_owned(), upload_id.to_owned()));
        }
        ensure_multipart_bucket_incarnation(
            &self.ctx,
            &file_info,
            bucket,
            object,
            upload_id,
            opts.expected_bucket_incarnation_id,
        )
        .await?;
        ensure_multipart_bucket_lifecycle_lock_held(bucket, object, opts)?;
        let write_quorum = file_info.write_quorum(self.default_write_quorum());
        Ok(Some(DataMovementMultipartAbortGuard {
            upload_path,
            file_info: Some(file_info),
            write_quorum: Some(write_quorum),
            lock_guard,
        }))
    }

    async fn list_parts(
        disks: &[Option<DiskStore>],
        part_path: &str,
        read_quorum: usize,
        strict_size: bool,
        missing_dir_policy: MissingPartDirectoryPolicy,
    ) -> disk::error::Result<Vec<usize>> {
        let mut futures = Vec::with_capacity(disks.len());
        let part_path = part_path.to_string();
        for disk in disks.iter() {
            let disk = disk.clone();
            let part_path = part_path.clone();
            futures.push(async move {
                if let Some(disk) = disk {
                    match disk
                        .list_dir(RUSTFS_META_MULTIPART_BUCKET, RUSTFS_META_MULTIPART_BUCKET, part_path.as_str(), -1)
                        .await
                    {
                        Err(DiskError::FileNotFound) if strict_size => Ok(Vec::new()),
                        result => result,
                    }
                } else {
                    Err(DiskError::DiskNotFound)
                }
            });
        }

        let (errs, object_parts) = collect_list_parts_results(futures, read_quorum, missing_dir_policy).await?;

        if strict_size {
            return validate_part_size_observations(&errs, &object_parts, read_quorum);
        }
        if let Some(err) = reduce_read_quorum_errs(&errs, OBJECT_OP_IGNORED_ERRS, read_quorum) {
            return Err(err);
        }

        let confirmed_empty = empty_part_listing_proven(&errs, &object_parts, read_quorum, missing_dir_policy, true);
        let parts = reduce_quorum_part_numbers(object_parts, read_quorum);
        if parts.is_empty() && !confirmed_empty {
            return Err(DiskError::ErasureReadQuorum);
        }
        Ok(parts)
    }

    async fn list_object_parts_with_policy(
        &self,
        bucket: &str,
        object: &str,
        upload_id: &str,
        page: (Option<usize>, usize),
        opts: &ObjectOptions,
        missing_dir_policy: MissingPartDirectoryPolicy,
    ) -> Result<ListPartsInfo> {
        let (part_number_marker, mut max_parts) = page;
        let _upload_guard = self
            .acquire_multipart_upload_read_lock("list_object_parts", bucket, object, upload_id, opts)
            .await?;
        let (fi, _) = self
            .check_upload_id_exists_with_opts(bucket, object, upload_id, false, opts)
            .await?;
        ensure_data_movement_upload_access(&fi, bucket, object, upload_id, opts)?;
        ensure_multipart_bucket_incarnation(&self.ctx, &fi, bucket, object, upload_id, opts.expected_bucket_incarnation_id)
            .await?;
        #[cfg(test)]
        pause_multipart_commit(bucket, object, MultipartCommitPause::ListPartsAfterMetadata).await;

        let upload_id_path = Self::validated_multipart_upload_path(bucket, object, upload_id, opts.data_movement)?;

        if max_parts > MAX_PARTS_COUNT {
            max_parts = MAX_PARTS_COUNT;
        }

        let part_number_marker = part_number_marker.unwrap_or_default();

        // Extract storage class from metadata, default to STANDARD if not found
        let storage_class = fi
            .metadata
            .get(metadata_keys::STORAGE_CLASS)
            .cloned()
            .unwrap_or_else(|| storageclass::STANDARD.to_string());

        // Use the same metadata snapshot that produced the page.
        let recorded_owner = recorded_multipart_owner(&fi.metadata, bucket, object).map(|owner| ListPartsOwner {
            bucket: owner.bucket,
            object: owner.object,
        });
        // The upload records its checksum algorithm and type at CreateMultipartUpload.
        // ListParts echoes them like CreateMultipartUpload and CompleteMultipartUpload do,
        // so a client that resumes an upload can state the same checksum contract.
        let checksum_algorithm = fi
            .metadata
            .get(rustfs_rio::RUSTFS_MULTIPART_CHECKSUM)
            .cloned()
            .unwrap_or_default();
        let checksum_type = fi
            .metadata
            .get(rustfs_rio::RUSTFS_MULTIPART_CHECKSUM_TYPE)
            .cloned()
            .unwrap_or_default();
        let mut ret = ListPartsInfo {
            recorded_owner,
            bucket: bucket.to_owned(),
            object: decode_dir_object(object),
            upload_id: upload_id.to_owned(),
            storage_class,
            max_parts,
            part_number_marker,
            // S3 always returns NextPartNumberMarker: 0 for an empty page, otherwise the last
            // returned part number.
            next_part_number_marker: Some(0),
            checksum_algorithm,
            checksum_type,
            user_defined: {
                let mut metadata = fi.metadata.clone();
                strip_internal_multipart_metadata(&mut metadata);
                rustfs_utils::http::metadata_compat::remove_str(
                    &mut metadata,
                    crate::object_api::EC_READ_QUANTUM_INFO_INTERNAL_SUFFIX,
                );
                metadata
            },
            ..Default::default()
        };

        if max_parts == 0 {
            return Ok(ret);
        }

        let online_disks = self.get_disks_internal().await;

        let read_quorum = fi.read_quorum(self.default_read_quorum());

        let part_path = format!(
            "{}{}",
            path_join_buf(&[
                &upload_id_path,
                fi.data_dir.map(|v| v.to_string()).unwrap_or_default().as_str(),
            ]),
            SLASH_SEPARATOR
        );

        let part_numbers = match Self::list_parts(
            &online_disks,
            &part_path,
            read_quorum,
            opts.strict_multipart_part_sizes,
            missing_dir_policy,
        )
        .await
        {
            Ok(parts) => parts,
            Err(err) => {
                if err == DiskError::FileNotFound {
                    return Ok(ret);
                }

                return Err(to_object_err(err.into(), vec![bucket, object]));
            }
        };

        if part_numbers.is_empty() {
            return Ok(ret);
        }
        let Some(part_numbers) = parts_after_marker(&part_numbers, part_number_marker) else {
            return Ok(ret);
        };

        let mut object_parts = Self::read_parts(
            &online_disks,
            &part_path,
            part_numbers,
            if opts.strict_multipart_part_sizes {
                fi.write_quorum(self.default_write_quorum())
            } else {
                read_quorum
            },
        )
        .await
        .map_err(|e| to_object_err(e.into(), vec![bucket, object, upload_id]))?;

        if opts.strict_multipart_part_sizes
            && (object_parts.len() != part_numbers.len()
                || object_parts
                    .iter()
                    .zip(part_numbers)
                    .any(|(part, number)| part.number != *number || part.error.is_some() || part.etag.is_empty()))
        {
            return Err(Error::PartMissingOrCorrupt);
        }
        let listed = object_parts.len();
        object_parts.retain(|part| part.error.is_none() && !part.etag.is_empty());
        if object_parts.len() < listed {
            warn!(
                event = EVENT_SET_DISK_MULTIPART,
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_SET_DISK,
                state = "unavailable_parts_skipped",
                skipped = listed - object_parts.len(),
                "ListParts skipped unavailable parts"
            );
        }

        ret.is_truncated = object_parts.len() > max_parts;
        ret.parts = Vec::with_capacity(object_parts.len().min(max_parts));
        for part in object_parts.into_iter().take(max_parts) {
            ret.parts.push(PartInfo {
                etag: Some(part.etag),
                part_num: part.number,
                last_mod: part.mod_time,
                size: part.size,
                actual_size: part.actual_size,
                checksums: part.checksums,
            });
        }

        ret.next_part_number_marker = Some(ret.parts.last().map_or(0, |v| v.part_num));

        ensure_multipart_bucket_lifecycle_lock_held(bucket, object, opts)?;
        Ok(ret)
    }

    #[tracing::instrument(level = "debug", skip(self))]
    #[allow(dead_code, reason = "asserted by this file's tests (backlog#1823)")]
    pub(super) async fn check_upload_id_exists(
        &self,
        bucket: &str,
        object: &str,
        upload_id: &str,
        write: bool,
    ) -> Result<(FileInfo, Vec<FileInfo>)> {
        self.check_upload_id_exists_for_data_movement(bucket, object, upload_id, write, false)
            .await
    }

    async fn check_upload_id_exists_with_opts(
        &self,
        bucket: &str,
        object: &str,
        upload_id: &str,
        write: bool,
        opts: &ObjectOptions,
    ) -> Result<(FileInfo, Vec<FileInfo>)> {
        self.check_upload_id_exists_for_data_movement(bucket, object, upload_id, write, opts.data_movement)
            .await
    }

    async fn check_upload_id_exists_for_data_movement(
        &self,
        bucket: &str,
        object: &str,
        upload_id: &str,
        write: bool,
        data_movement: bool,
    ) -> Result<(FileInfo, Vec<FileInfo>)> {
        let upload_id_path = Self::validated_multipart_upload_path(bucket, object, upload_id, data_movement)?;
        self.check_multipart_upload_path_exists(bucket, object, upload_id, &upload_id_path, write.into(), false)
            .await
    }

    async fn delete_multipart_source_with_authority(
        &self,
        disks: &[Option<DiskStore>],
        scope: (&str, &str, &str),
        authority: SourceCleanupAuthority,
        write_quorum: usize,
    ) -> Result<DeleteMultipartSourceOutcome> {
        let (bucket, object, path) = scope;
        match authority {
            SourceCleanupAuthority::Legacy => {
                let all_disks_clean = self
                    .delete_all_with_quorum_on_disks(disks, RUSTFS_META_MULTIPART_BUCKET, path, write_quorum)
                    .await?;
                Ok(DeleteMultipartSourceOutcome { all_disks_clean })
            }
            SourceCleanupAuthority::Native {
                certificate,
                snapshots,
                confirmed_missing_slots,
            } => {
                let result = delete_closed_source(
                    disks,
                    path,
                    &certificate,
                    snapshots,
                    &confirmed_missing_slots,
                    &self.multipart_proof_verification_context(),
                    write_quorum,
                )
                .await
                .map_err(|error| to_object_err(error.into(), vec![bucket, object]));
                self.record_capacity_scope_if_needed(None, disks);
                result
            }
        }
    }

    async fn check_multipart_upload_path_exists(
        &self,
        bucket: &str,
        object: &str,
        upload_id: &str,
        upload_id_path: &str,
        quorum_mode: MultipartMetadataQuorum,
        include_recovery: bool,
    ) -> Result<(FileInfo, Vec<FileInfo>)> {
        // Slow metadata I/O must not hold the topology registry's read lock.
        let disks = self.get_disks_internal().await;
        self.check_multipart_upload_path_exists_with_disks(
            &disks,
            bucket,
            object,
            upload_id,
            upload_id_path,
            quorum_mode,
            include_recovery,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn check_multipart_upload_path_exists_with_disks(
        &self,
        disks: &[Option<DiskStore>],
        bucket: &str,
        object: &str,
        upload_id: &str,
        upload_id_path: &str,
        quorum_mode: MultipartMetadataQuorum,
        include_recovery: bool,
    ) -> Result<(FileInfo, Vec<FileInfo>)> {
        let disks = disks.to_vec();
        let default_write_quorum = self.default_write_quorum();
        if quorum_mode != MultipartMetadataQuorum::Cleanup
            && Self::has_multipart_aborted_marker(&disks, upload_id_path, default_write_quorum).await
        {
            return Err(StorageError::InvalidUploadID(bucket.to_owned(), object.to_owned(), upload_id.to_owned()));
        }

        let (mut parts_metadata, mut errs) =
            Self::read_all_fileinfo(&disks, bucket, RUSTFS_META_MULTIPART_BUCKET, upload_id_path, "", false, false, false)
                .await?;
        for (info, error) in parts_metadata.iter().zip(&mut errs) {
            if error.is_none() {
                match is_active_source(info) {
                    Ok(true) => {}
                    Ok(false) => *error = Some(DiskError::ErasureWriteQuorum),
                    Err(err) => *error = Some(err),
                }
            }
        }
        let mut inspection_error = None;
        let mut quorum_retired = false;
        if include_recovery {
            let observed = cleanup_source_metadata(
                &disks,
                (bucket, object, upload_id_path),
                parts_metadata,
                errs,
                &self.multipart_proof_verification_context(),
            )
            .await?;
            parts_metadata = observed.metadata;
            errs = observed.errors;
            inspection_error = observed.inspection_error;
            if let Some(original) = observed.certified_original {
                return Ok((original, parts_metadata));
            }
            if let Some(original) = observed.quorum_retired_original {
                if quorum_mode == MultipartMetadataQuorum::Cleanup {
                    return Ok((original, parts_metadata));
                }
                quorum_retired = true;
            }
        }
        let mut recovery_seen = false;
        if include_recovery
            && errs.iter().any(|error| {
                matches!(
                    error,
                    Some(DiskError::FileNotFound | DiskError::FileVersionNotFound | DiskError::VolumeNotFound)
                )
            })
        {
            let recovery_disks = disks
                .iter()
                .zip(&errs)
                .map(|(disk, error)| {
                    if matches!(
                        error,
                        Some(DiskError::FileNotFound | DiskError::FileVersionNotFound | DiskError::VolumeNotFound)
                    ) {
                        disk.clone()
                    } else {
                        None
                    }
                })
                .collect::<Vec<_>>();
            let recovery_path = format!("{upload_id_path}/{MULTIPART_RECOVERY_DIR}");
            let (mut recovered, recovery_errors) = Self::read_all_fileinfo(
                &recovery_disks,
                bucket,
                RUSTFS_META_MULTIPART_BUCKET,
                &recovery_path,
                "",
                false,
                false,
                false,
            )
            .await?;
            for (index, error) in recovery_errors.into_iter().enumerate() {
                if recovery_disks[index].is_none() {
                    continue;
                }
                if error.is_none() {
                    recovery_seen = true;
                    if recognized_native_source_controls(&recovered[index])? {
                        errs[index] = Some(DiskError::ErasureWriteQuorum);
                        continue;
                    }
                    recovered[index].name = upload_id_path.to_owned();
                    parts_metadata[index] = std::mem::take(&mut recovered[index]);
                    errs[index] = None;
                } else if !matches!(
                    error,
                    Some(DiskError::FileNotFound | DiskError::FileVersionNotFound | DiskError::VolumeNotFound)
                ) {
                    recovery_seen |= error.as_ref().is_some_and(is_corrupt_upload_metadata_error);
                    errs[index] = error;
                }
            }
        }
        // A partial Abort can leave only primary metadata below identity
        // quorum. Recovery callers must preserve that uncertainty just as
        // they do for retained publication authority, without authorizing GC,
        // except when write_quorum verified missing roots prove retirement.
        let authority_seen = !quorum_retired && (recovery_seen || (include_recovery && errs.iter().any(Option::is_none)));
        let map_error = |error| {
            let error = map_upload_id_metadata_error(bucket, object, upload_id, error);
            if quorum_mode == MultipartMetadataQuorum::BindingRead
                && crate::error::is_err_invalid_upload_id(&error)
                && let Some(inspection_error) = &inspection_error
            {
                return inspection_error.clone().into();
            }
            if authority_seen && crate::error::is_err_invalid_upload_id(&error) {
                Error::ErasureWriteQuorum
            } else {
                error
            }
        };

        let metadata_quorum = Self::evaluate_object_quorum(&parts_metadata, &errs, self.default_parity_count)
            .map_err(|failure| map_error(failure.into_logged_error(&parts_metadata, &errs)))?;

        if metadata_quorum.read_quorum < 0 {
            error!("check_upload_id_exists: read_quorum < 0, errs={:?}", errs);
            return Err(Error::ErasureReadQuorum);
        }

        if metadata_quorum.write_quorum < 0 {
            return Err(Error::ErasureWriteQuorum);
        }

        let meta_write_quorum = metadata_quorum.write_quorum as usize;
        let read_mode = matches!(quorum_mode, MultipartMetadataQuorum::Read | MultipartMetadataQuorum::BindingRead);
        let (quorum, quorum_error) = if read_mode {
            (metadata_quorum.read_quorum as usize, DiskError::ErasureReadQuorum)
        } else {
            (meta_write_quorum, DiskError::ErasureWriteQuorum)
        };

        if let Err(err) = metadata_quorum.require_quorum(quorum, quorum_error) {
            if quorum_mode != MultipartMetadataQuorum::Cleanup
                && meta_write_quorum < default_write_quorum
                && Self::has_multipart_aborted_marker(&disks, upload_id_path, meta_write_quorum).await
            {
                return Err(StorageError::InvalidUploadID(bucket.to_owned(), object.to_owned(), upload_id.to_owned()));
            }
            if quorum_mode == MultipartMetadataQuorum::Write {
                log_multipart_write_quorum_failure(
                    MultipartWriteQuorumContext {
                        stage: MULTIPART_WRITE_QUORUM_UPLOAD_METADATA,
                        bucket,
                        object,
                        upload_id,
                        part_number: None,
                    },
                    &errs,
                    quorum,
                    &err,
                );
            } else if !read_mode {
                record_multipart_write_quorum_failure(MULTIPART_WRITE_QUORUM_UPLOAD_METADATA, &errs, quorum);
            }
            return Err(map_error(err));
        }

        let (_, mod_time, etag) = Self::list_online_disks(&disks, &parts_metadata, &errs, quorum);

        let fi = Self::pick_valid_fileinfo(&parts_metadata, mod_time, etag, quorum)?;
        let fi_write_quorum = fi.write_quorum(default_write_quorum);
        if quorum_mode != MultipartMetadataQuorum::Cleanup
            && fi_write_quorum < default_write_quorum
            && Self::has_multipart_aborted_marker(&disks, upload_id_path, fi_write_quorum).await
        {
            return Err(StorageError::InvalidUploadID(bucket.to_owned(), object.to_owned(), upload_id.to_owned()));
        }

        Ok((fi, parts_metadata))
    }

    pub(crate) async fn lock_stale_multipart_cleanup(&self, upload_path: &str) -> Result<StaleMultipartCleanupGuard> {
        let lock_guard = self
            .acquire_write_lock_diag("stale_multipart_cleanup", RUSTFS_META_MULTIPART_BUCKET, upload_path)
            .await?;
        let (file_info, _) = self
            .check_multipart_upload_path_exists("", "", "", upload_path, MultipartMetadataQuorum::Cleanup, true)
            .await?;
        let write_quorum = file_info.write_quorum(self.default_write_quorum());
        Ok(StaleMultipartCleanupGuard {
            file_info,
            upload_path: upload_path.to_string(),
            write_quorum,
            lock_guard,
        })
    }

    pub(crate) async fn lock_orphan_multipart_cleanup(
        self: &Arc<Self>,
        bucket: &str,
        object: &str,
        upload_id: &str,
        opts: &ObjectOptions,
        held_guards: &[OrphanMultipartCleanupGuard],
    ) -> Result<OrphanMultipartCleanupGuard> {
        let invalid_upload = || StorageError::InvalidUploadID(bucket.to_owned(), object.to_owned(), upload_id.to_owned());
        if opts.data_movement
            || opts.no_lock
            || self.local_lock_manager.is_disabled()
            || !orphan_multipart_upload_id_is_canonical(upload_id)
        {
            return Err(invalid_upload());
        }
        // This path is derived from the caller's exact bucket/key and a canonical
        // UUID/timestamp upload identity, never from the shared MPU directory list.
        let upload_path = Self::get_upload_id_dir(bucket, object, upload_id);
        // Pool labels do not partition the raw ObjectKey sent to lock clients.
        // Reuse the actual owner only for this exact path and proven backend;
        // independent distributed domains still need their own guards.
        let distributed = self.ctx.is_dist_erasure().await;
        let mut lock_guard = None;
        for held in held_guards {
            if held.upload_path != upload_path {
                continue;
            }
            let shared_domain = match (distributed, held.set.ctx.is_dist_erasure().await) {
                (false, false) => self.shares_namespace_lock_domain(&held.set).await,
                (true, true) => {
                    let same = super::super::same_distributed_lock_domain(&self.lockers, &held.set.lockers);
                    if !same
                        && self
                            .lockers
                            .iter()
                            .any(|client| held.set.lockers.iter().any(|held_client| Arc::ptr_eq(client, held_client)))
                    {
                        // A guard for only part of another quorum is not proof
                        // of ownership there, and acquiring it again may wait
                        // on ourselves. Preserve all staging in this topology.
                        return Err(Error::other("orphan multipart cleanup cannot cover partially overlapping lock domains"));
                    }
                    same
                }
                _ => false,
            };
            if shared_domain {
                lock_guard = Some(Arc::clone(&held.lock_guard));
                break;
            }
        }
        let lock_guard = match lock_guard {
            Some(guard) => guard,
            None => Arc::new(
                self.acquire_write_lock_diag("orphan_multipart_cleanup", RUSTFS_META_MULTIPART_BUCKET, &upload_path)
                    .await?,
            ),
        };
        fence_commit_on_lock_loss(Some(&lock_guard), "orphan_multipart_cleanup", &upload_path)?;
        ensure_multipart_bucket_lifecycle_lock_held(bucket, object, opts)?;
        let disks = self.disks.read().await.clone();
        if disks.len() != self.set_drive_count || disks.is_empty() {
            return Err(Error::ErasureReadQuorum);
        }
        // Raw full fan-out cannot quorum-short-circuit or interpret an empty
        // version list as absence of the physical metadata file.
        let (_, errors) = Self::read_all_raw_file_info(&disks, RUSTFS_META_MULTIPART_BUCKET, &upload_path, false).await;
        if errors.len() != disks.len() {
            return Err(Error::ErasureReadQuorum);
        }
        for error in errors {
            match error {
                Some(DiskError::FileNotFound | DiskError::VolumeNotFound) => {}
                // Even one valid metadata copy may still be recoverable. Never
                // convert a partial, corrupt, or unreachable upload into debris.
                None => return Err(invalid_upload()),
                Some(error) => {
                    return Err(to_object_err(error.into(), vec![bucket, object, upload_id]));
                }
            }
        }
        let recovery_path = format!("{upload_path}/{MULTIPART_RECOVERY_DIR}");
        let (_, recovery_errors) =
            Self::read_all_raw_file_info(&disks, RUSTFS_META_MULTIPART_BUCKET, &recovery_path, false).await;
        if recovery_errors.len() != disks.len() {
            return Err(Error::ErasureReadQuorum);
        }
        for error in recovery_errors {
            match error {
                Some(DiskError::FileNotFound | DiskError::VolumeNotFound) => {}
                None => return Err(invalid_upload()),
                Some(error) => return Err(to_object_err(error.into(), vec![bucket, object, upload_id])),
            }
        }
        let mut exists = false;
        for disk in &disks {
            let Some(disk) = disk else {
                return Err(Error::ErasureReadQuorum);
            };
            match disk.list_dir(bucket, RUSTFS_META_MULTIPART_BUCKET, &upload_path, -1).await {
                Ok(entries) => {
                    // Raw metadata reads report a directory named xl.meta as
                    // FileNotFound. Its physical presence is unknown/corrupt
                    // metadata, not proof that this staging can be deleted.
                    if entries.iter().any(|entry| {
                        let entry = entry.trim_end_matches('/');
                        entry.starts_with(".mpu-")
                            || matches!(entry, STORAGE_FORMAT_FILE | MULTIPART_RECOVERY_DIR | MULTIPART_COMMIT_METADATA_FILE)
                    }) {
                        return Err(to_object_err(DiskError::FileCorrupt.into(), vec![bucket, object, upload_id]));
                    }
                    exists = true;
                }
                Err(DiskError::FileNotFound | DiskError::VolumeNotFound) => {}
                Err(error) => {
                    return Err(to_object_err(error.into(), vec![bucket, object, upload_id]));
                }
            }
        }
        Ok(OrphanMultipartCleanupGuard {
            set: self.clone(),
            disks,
            upload_path,
            lock_guard,
            exists,
        })
    }

    pub(crate) async fn ensure_no_multipart_uploads(&self, bucket: &str) -> Result<()> {
        // Every disk must confirm absence in both namespaces before cleanup can
        // remove catalog protection from the bucket.
        let authority = self.multipart_proof_verification_context();
        for root_prefix in ["", DATA_MOVEMENT_MULTIPART_PREFIX] {
            let MultipartUploadPaths {
                disks,
                candidates: paths,
                minorities,
                ..
            } = self
                .discover_multipart_upload_paths(bucket, "", root_prefix, MultipartDiscovery::AllDisks)
                .await?;
            for (upload_path, _) in minorities {
                let (sha_dir, _) = upload_path
                    .rsplit_once('/')
                    .filter(|(directory, upload_id)| !directory.is_empty() && !upload_id.is_empty())
                    .ok_or(DiskError::CorruptedFormat)?;
                let expected_sha_dir = sha_dir
                    .strip_prefix(DATA_MOVEMENT_MULTIPART_PREFIX)
                    .and_then(|suffix| suffix.strip_prefix('/'))
                    .unwrap_or(sha_dir);
                let (metadata, errors) =
                    Self::read_all_fileinfo(&disks, bucket, RUSTFS_META_MULTIPART_BUCKET, &upload_path, "", false, false, false)
                        .await?;
                let retired = is_bucket_absence_candidate_retired(
                    &disks,
                    bucket,
                    expected_sha_dir,
                    &upload_path,
                    metadata,
                    errors,
                    &authority,
                )
                .await
                .map_err(|err| to_object_err(err.into(), vec![bucket, &upload_path]))?;
                if !retired {
                    return Err(Error::ErasureReadQuorum);
                }
            }
            let write_quorum = self.default_write_quorum();
            let metadata_read_quorum = multipart_metadata_read_quorum(disks.len(), self.default_parity_count);
            for upload_path in paths {
                if Self::has_multipart_aborted_marker(&disks, &upload_path, write_quorum).await {
                    continue;
                }
                let (sha_dir, _) = upload_path
                    .rsplit_once('/')
                    .filter(|(directory, upload_id)| !directory.is_empty() && !upload_id.is_empty())
                    .ok_or(DiskError::CorruptedFormat)?;
                let expected_sha_dir = sha_dir
                    .strip_prefix(DATA_MOVEMENT_MULTIPART_PREFIX)
                    .and_then(|suffix| suffix.strip_prefix('/'))
                    .unwrap_or(sha_dir);
                let (metadata, errors) =
                    Self::read_all_fileinfo(&disks, bucket, RUSTFS_META_MULTIPART_BUCKET, &upload_path, "", false, false, false)
                        .await?;
                if errors.iter().filter(|err| err.is_none()).count() < metadata_read_quorum {
                    let retired = is_bucket_absence_candidate_retired(
                        &disks,
                        bucket,
                        expected_sha_dir,
                        &upload_path,
                        metadata.clone(),
                        errors.clone(),
                        &authority,
                    )
                    .await
                    .map_err(|err| to_object_err(err.into(), vec![bucket, &upload_path]))?;
                    if retired {
                        continue;
                    }
                }
                let quorum = Self::evaluate_object_quorum(&metadata, &errors, self.default_parity_count)
                    .map_err(|failure| failure.into_logged_error(&metadata, &errors))?;
                let read_quorum = usize::try_from(quorum.read_quorum).map_err(|_| DiskError::ErasureReadQuorum)?;
                quorum
                    .require_quorum(read_quorum, DiskError::ErasureReadQuorum)
                    .map_err(|error| to_object_err(error.into(), vec![bucket, &upload_path]))?;
                let (_, modified, etag) = Self::list_online_disks(&disks, &metadata, &errors, read_quorum);
                let file = Self::pick_valid_fileinfo(&metadata, modified, etag, read_quorum)?;
                let (Some(owner_bucket), Some(owner_object)) = (
                    file.metadata.get(RUSTFS_MULTIPART_BUCKET_KEY),
                    file.metadata.get(RUSTFS_MULTIPART_OBJECT_KEY),
                ) else {
                    return Err(to_object_err(DiskError::CorruptedFormat.into(), vec![bucket, &upload_path]));
                };
                if owner_bucket.is_empty()
                    || owner_object.is_empty()
                    || Self::get_multipart_sha_dir(owner_bucket, owner_object) != expected_sha_dir
                {
                    return Err(to_object_err(DiskError::CorruptedFormat.into(), vec![bucket, &upload_path]));
                }
                if owner_bucket == bucket {
                    return Err(Error::BucketNotEmpty(bucket.to_string()));
                }
            }
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn list_multipart_uploads_for_incarnation(
        &self,
        bucket: &str,
        prefix: &str,
        key_marker: Option<String>,
        upload_id_marker: Option<String>,
        delimiter: Option<String>,
        max_uploads: usize,
        expected_incarnation_id: Option<Uuid>,
    ) -> Result<ListMultipartsInfo> {
        self.list_multipart_uploads_in_scope(
            MultipartUploadListScope {
                bucket,
                prefix,
                exact_key: false,
            },
            key_marker,
            upload_id_marker,
            delimiter,
            max_uploads,
            expected_incarnation_id,
        )
        .await
    }

    /// Probe only the legacy staging directory belonging to this encoded key.
    pub(crate) async fn has_multipart_upload_for_key(
        &self,
        bucket: &str,
        object: &str,
        expected_incarnation_id: Option<Uuid>,
    ) -> Result<bool> {
        let key = decode_dir_object(object);
        let result = self
            .list_multipart_uploads_in_scope(
                MultipartUploadListScope {
                    bucket,
                    prefix: &key,
                    exact_key: true,
                },
                None,
                None,
                None,
                1,
                expected_incarnation_id,
            )
            .await?;
        Ok(!result.uploads.is_empty())
    }

    /// Scan staged multipart part sizes belonging to `bucket` in this set without
    /// acquiring upload or object locks, stopping early once `total` exceeds `limit`.
    pub(crate) async fn scan_set_staged_multipart_parts(
        &self,
        bucket: &str,
        expected_incarnation_id: Option<Uuid>,
        bucket_lifecycle_lock_fence: Option<&NamespaceLockFence>,
        limit: u64,
        uploads: &mut HashMap<String, HashMap<usize, u64>>,
        total: &mut u64,
    ) -> Result<bool> {
        let no_lock_opts = ObjectOptions {
            no_lock: true,
            expected_bucket_incarnation_id: bucket_lifecycle_lock_fence.and(expected_incarnation_id),
            bucket_lifecycle_lock_fence: bucket_lifecycle_lock_fence.cloned(),
            ..Default::default()
        };
        let mut key_marker = None;
        let mut upload_id_marker = None;
        loop {
            let page = self
                .list_multipart_uploads_for_incarnation(
                    bucket,
                    "",
                    key_marker,
                    upload_id_marker,
                    None,
                    STAGED_QUOTA_SCAN_PAGE_SIZE,
                    expected_incarnation_id,
                )
                .await?;
            for upload in &page.uploads {
                let encoded_object = encode_dir_object_ref(&upload.object);
                let upload_path =
                    Self::validated_multipart_upload_path(bucket, encoded_object.as_ref(), &upload.upload_id, false)?;
                let mut part_marker = None;
                loop {
                    let parts = match self
                        .list_object_parts_with_policy(
                            bucket,
                            encoded_object.as_ref(),
                            &upload.upload_id,
                            (part_marker, STAGED_QUOTA_SCAN_PAGE_SIZE),
                            &no_lock_opts,
                            MissingPartDirectoryPolicy::QuorumAbsence,
                        )
                        .await
                    {
                        Ok(parts) => parts,
                        Err(err) if crate::error::is_err_invalid_upload_id(&err) => break,
                        Err(err) => return Err(err),
                    };
                    let upload_parts = uploads.entry(upload_path.clone()).or_default();
                    let mut latest_mod = upload.initiated;
                    for part in &parts.parts {
                        if let Some(last_mod) = part.last_mod
                            && latest_mod.is_none_or(|prev| last_mod > prev)
                        {
                            latest_mod = Some(last_mod);
                        }
                        let bytes = staged_part_budget_bytes(part.size, part.actual_size);
                        let prev = upload_parts.insert(part.part_num, bytes).unwrap_or(0);
                        *total = total.saturating_sub(prev).saturating_add(bytes);
                        if *total > limit {
                            if let Some(ts) = latest_mod {
                                let age_ms = (OffsetDateTime::now_utc() - ts).whole_milliseconds().max(0);
                                let age = Duration::from_millis(u64::try_from(age_ms).unwrap_or(u64::MAX));
                                let activity = Instant::now().checked_sub(age).unwrap_or_else(Instant::now);
                                bucket_staging_budget(&self.ctx, bucket).record_scanned_activity(&upload_path, activity);
                            }
                            return Ok(true);
                        }
                    }
                    if let Some(ts) = latest_mod {
                        let age_ms = (OffsetDateTime::now_utc() - ts).whole_milliseconds().max(0);
                        let age = Duration::from_millis(u64::try_from(age_ms).unwrap_or(u64::MAX));
                        let activity = Instant::now().checked_sub(age).unwrap_or_else(Instant::now);
                        bucket_staging_budget(&self.ctx, bucket).record_scanned_activity(&upload_path, activity);
                    }
                    if !parts.is_truncated || parts.next_part_number_marker.is_none() {
                        break;
                    }
                    part_marker = parts.next_part_number_marker;
                }
            }
            if !page.is_truncated || page.next_key_marker.is_none() {
                return Ok(false);
            }
            key_marker = page.next_key_marker;
            upload_id_marker = page.next_upload_id_marker;
        }
    }

    async fn admit_bucket_staging_part(
        &self,
        bucket: &str,
        incarnation: Option<Uuid>,
        opts: &ObjectOptions,
        part: (&str, usize, u64, u64),
    ) -> Result<StagedPartReservation> {
        let idle_secs =
            rustfs_utils::get_env_u64("RUSTFS_MULTIPART_STAGING_IDLE_EVICT_SECS", DEFAULT_MULTIPART_STAGING_IDLE_EVICT_SECS);
        self.admit_bucket_staging_part_with_idle_evict(bucket, incarnation, opts, part, Duration::from_secs(idle_secs))
            .await
    }

    async fn admit_bucket_staging_part_with_idle_evict(
        &self,
        bucket: &str,
        incarnation: Option<Uuid>,
        opts: &ObjectOptions,
        part: (&str, usize, u64, u64),
        idle_evict_threshold: Duration,
    ) -> Result<StagedPartReservation> {
        let (upload_path, part_id, declared_bytes, limit) = part;
        let bucket_lifecycle_lock_fence = opts.bucket_lifecycle_lock_fence.as_ref();
        let budget = bucket_staging_budget(&self.ctx, bucket);
        if declared_bytes > limit {
            let current = {
                let mut state = budget.lock_state();
                state.sync_incarnation(incarnation);
                state.staged_total.saturating_add(state.in_flight)
            };
            return Err(StorageError::QuotaExceeded { current, limit });
        }
        let scan_disk_staging = || async {
            if let Some(store) = metadata_sys::object_store_if_initialized_in(&self.ctx).await {
                store
                    .scan_bucket_staged_multipart_parts(bucket, incarnation, bucket_lifecycle_lock_fence, limit)
                    .await
            } else {
                let mut uploads = HashMap::new();
                let mut total = 0_u64;
                let truncated = self
                    .scan_set_staged_multipart_parts(
                        bucket,
                        incarnation,
                        bucket_lifecycle_lock_fence,
                        limit,
                        &mut uploads,
                        &mut total,
                    )
                    .await?;
                Ok((uploads, truncated))
            }
        };
        let scanned = budget
            .refresh_for_with_force(incarnation, limit, upload_path, part_id, declared_bytes, false, &scan_disk_staging)
            .await?;
        let admit_result = match budget.try_admit(incarnation, limit, upload_path, part_id, declared_bytes) {
            Ok(reservation) => Ok(reservation),
            Err(StorageError::QuotaExceeded { .. }) if !scanned && budget.lock_state().staged_total > 0 => {
                // Force one unthrottled disk rescan before rejecting or evicting so
                // cross-node completions/aborts are observed immediately.
                let _ = budget
                    .refresh_for_with_force(incarnation, limit, upload_path, part_id, declared_bytes, true, &scan_disk_staging)
                    .await?;
                budget.try_admit(incarnation, limit, upload_path, part_id, declared_bytes)
            }
            Err(err) => Err(err),
        };
        match admit_result {
            Ok(reservation) => Ok(reservation),
            Err(StorageError::QuotaExceeded { current, limit }) => {
                if !idle_evict_threshold.is_zero() {
                    let candidates = budget.idle_reclaim_candidates(upload_path, idle_evict_threshold);
                    if !candidates.is_empty() {
                        let replaced = budget.lock_state().replaced_bytes(upload_path, part_id);
                        let needed_to_free = current
                            .saturating_sub(replaced)
                            .saturating_add(declared_bytes)
                            .saturating_sub(limit);
                        let mut freed = 0_u64;
                        for (candidate_path, candidate_bytes) in candidates {
                            if freed >= needed_to_free && needed_to_free > 0 {
                                break;
                            }
                            if self
                                .try_evict_idle_staged_upload(bucket, &candidate_path, idle_evict_threshold)
                                .await
                            {
                                freed = freed.saturating_add(candidate_bytes);
                            }
                        }
                        if freed > 0 {
                            return budget.try_admit(incarnation, limit, upload_path, part_id, declared_bytes);
                        }
                    }
                }
                Err(StorageError::QuotaExceeded { current, limit })
            }
            Err(err) => Err(err),
        }
    }

    /// Index coverage only locates candidates. Every candidate still traverses
    /// the original directory and metadata quorum checks on this disk snapshot.
    async fn multipart_index_roots(
        &self,
        bucket: &str,
    ) -> Option<(Vec<Option<DiskStore>>, std::collections::BTreeSet<String>, usize)> {
        let disks = self.disks.read().await.clone();
        // Coverage describes configured physical slots, not the size of a
        // transient inventory. Missing slots must remain explicit None entries.
        if disks.len() != self.set_drive_count || self.set_drive_count == 0 {
            return None;
        }
        let quorum = multipart_metadata_discovery_quorum(self.set_drive_count, self.default_parity_count);
        let required = self.set_drive_count.checked_sub(quorum)?.checked_add(1)?.max(quorum);
        let mut tasks = JoinSet::new();
        for disk in disks.iter().flatten().cloned() {
            let bucket = bucket.to_owned();
            tasks.spawn(async move { multipart_index_roots_on_disk(disk, &bucket).await });
        }
        let mut covered_ids = HashSet::new();
        let mut roots = std::collections::BTreeSet::new();
        while let Some(result) = tasks.join_next().await {
            if let Ok(Ok((disk_id, candidates))) = result {
                // Duplicate physical identities cannot count as independent slots.
                if !covered_ids.insert(disk_id) {
                    return None;
                }
                roots.extend(candidates);
            }
        }
        // Every returnable metadata read quorum has at least `quorum` slots.
        // N-D+1 independently indexed slots intersect every such quorum, even
        // when an old coordinator wrote the upload without knowing this index.
        (covered_ids.len() >= required).then_some((disks, roots, quorum))
    }

    async fn list_multipart_uploads_in_scope(
        &self,
        scope: MultipartUploadListScope<'_>,
        key_marker: Option<String>,
        upload_id_marker: Option<String>,
        delimiter: Option<String>,
        max_uploads: usize,
        expected_incarnation_id: Option<Uuid>,
    ) -> Result<ListMultipartsInfo> {
        let MultipartUploadListScope {
            bucket,
            prefix,
            exact_key,
        } = scope;
        let root = if exact_key {
            Self::get_multipart_sha_dir(bucket, &encode_dir_object(prefix))
        } else {
            String::new()
        };
        let covered = if exact_key {
            None
        } else {
            self.multipart_index_roots(bucket).await
        };
        let (disks, candidate_paths) = if let Some((disks, mut roots, _)) = covered {
            // Legacy no-incarnation callers can list an exact-prefix orphan after
            // completion moved xl.meta. Its SHA is known without foreign scanning.
            if expected_incarnation_id.is_none() && !prefix.is_empty() {
                roots.insert(Self::get_multipart_sha_dir(bucket, &encode_dir_object(prefix)));
            }
            let mut candidates = Vec::new();
            let mut discoveries = futures::stream::iter(roots.into_iter().map(|root| {
                let disks = disks.clone();
                async move {
                    self.discover_multipart_upload_paths_on_disks(disks, bucket, prefix, &root, MultipartDiscovery::Quorum)
                        .await
                }
            }))
            .buffer_unordered(MULTIPART_LIST_IO_CONCURRENCY);
            while let Some(discovered) = discoveries.next().await {
                candidates.extend(discovered?.candidates);
            }
            drop(discoveries);
            (disks, candidates)
        } else {
            let paths = self
                .discover_multipart_upload_paths(bucket, prefix, &root, MultipartDiscovery::Quorum)
                .await?;
            (paths.disks, paths.candidates)
        };
        let default_write_quorum = self.default_write_quorum();
        let bucket_created = tokio::sync::OnceCell::new();
        let listed_uploads = stream::iter(candidate_paths)
            .map(|upload_path| {
                let disks = &disks;
                let bucket_created = &bucket_created;
                async move {
                    let (sha_dir, raw_upload_id) = upload_path
                        .rsplit_once('/')
                        .filter(|(sha_dir, upload_id)| !sha_dir.is_empty() && !upload_id.is_empty())
                        .ok_or(DiskError::CorruptedFormat)?;
                    if Self::has_multipart_aborted_marker(disks, &upload_path, default_write_quorum).await {
                        return Ok(None);
                    }
                    let (parts_metadata, errs) = Self::read_all_fileinfo(
                        disks,
                        bucket,
                        RUSTFS_META_MULTIPART_BUCKET,
                        &upload_path,
                        "",
                        false,
                        false,
                        false,
                    )
                    .await?;
                    let metadata_read_quorum = multipart_metadata_read_quorum(disks.len(), self.default_parity_count);
                    match classify_multipart_listing_candidate(
                        disks.len(),
                        self.default_parity_count,
                        &parts_metadata,
                        &errs,
                        is_corrupt_upload_metadata_error,
                    ) {
                        MultipartListingCandidateDisposition::QuorumRetiredNative => return Ok(None),
                        MultipartListingCandidateDisposition::AbsentOrPostCompletion => {
                            if expected_incarnation_id.is_some() {
                                return Ok(None);
                            }
                            // Completion moves the authoritative upload metadata into the
                            // committed object before it removes the staging directory. A
                            // crash in that window intentionally leaves a reclaimable
                            // upload directory whose object name can still be proven for
                            // an exact-key listing by matching the namespace hash.
                            if !prefix.is_empty() && sha_dir == Self::get_multipart_sha_dir(bucket, &encode_dir_object(prefix)) {
                                let initiated = raw_upload_id
                                    .rsplit_once('x')
                                    .and_then(|(_, timestamp)| timestamp.parse::<i128>().ok())
                                    .and_then(|timestamp| OffsetDateTime::from_unix_timestamp_nanos(timestamp).ok());
                                return Ok(Some(MultipartInfo {
                                    bucket: bucket.to_owned(),
                                    object: prefix.to_owned(),
                                    upload_id: runtime_sources::deployment_upload_id(raw_upload_id),
                                    initiated,
                                    ..Default::default()
                                }));
                            }
                            return Ok(None);
                        }
                        MultipartListingCandidateDisposition::CorruptBelowQuorum => {
                            debug!(
                                bucket,
                                upload_path = %upload_path,
                                "skipping multipart upload directory with corrupt metadata during listing"
                            );
                            return Ok(None);
                        }
                        MultipartListingCandidateDisposition::InsufficientReadQuorum => {
                            return Err(Error::ErasureReadQuorum);
                        }
                        MultipartListingCandidateDisposition::ReadQuorumCandidate => {}
                    }
                    let decoded: disk::error::Result<Option<(FileInfo, String)>> = (|| {
                        // Upload `xl.meta` is replicated zero-size metadata whose listing
                        // read quorum is `multipart_metadata_read_quorum` (`ceil(N / 2)`
                        // when parity > 0). The layout check can return read-quorum
                        // failure for a candidate that still meets the listing threshold
                        // (e.g. `8..=14` heads on a 16-drive `EC:1` set).
                        let read_quorum = metadata_read_quorum;
                        match Self::evaluate_object_quorum(&parts_metadata, &errs, self.default_parity_count) {
                            Ok(quorum) => quorum.require_quorum(read_quorum, DiskError::ErasureReadQuorum)?,
                            Err(failure) => {
                                let err = failure.into_logged_error(&parts_metadata, &errs);
                                if !matches!(err, DiskError::ErasureReadQuorum) {
                                    return Err(err);
                                }
                                if let Some(err) = reduce_read_quorum_errs(&errs, OBJECT_OP_IGNORED_ERRS, read_quorum) {
                                    return Err(err);
                                }
                            }
                        }
                        let (_, mod_time, etag) = Self::list_online_disks(disks, &parts_metadata, &errs, read_quorum);
                        let file_info = Self::pick_valid_fileinfo(&parts_metadata, mod_time, etag, read_quorum)?;
                        if rustfs_utils::http::contains_key_str(
                            &file_info.metadata,
                            rustfs_utils::http::SUFFIX_DATA_MOVEMENT_UPLOAD,
                        ) {
                            return Ok(None);
                        }

                        let object = match (
                            file_info.metadata.get(RUSTFS_MULTIPART_BUCKET_KEY),
                            file_info.metadata.get(RUSTFS_MULTIPART_OBJECT_KEY),
                        ) {
                            (Some(stored_bucket), Some(object)) if stored_bucket == bucket && !object.is_empty() => {
                                decode_dir_object(object)
                            }
                            // A healthy upload that belongs to another bucket:
                            // not ours to list, and not corruption.
                            (Some(stored_bucket), Some(_)) if stored_bucket != bucket => return Ok(None),
                            _ => return Err(DiskError::CorruptedFormat),
                        };
                        Ok(Some((file_info, object)))
                    })();
                    let (mut file_info, object) = match decoded {
                        Ok(Some(decoded)) => decoded,
                        Ok(None) => return Ok(None),
                        // Deterministic damage (undecodable metadata that still
                        // reached quorum, or metadata without its owner keys):
                        // skip this upload only.
                        Err(err) if is_corrupt_upload_metadata_error(&err) => {
                            debug!(
                                bucket,
                                upload_path = %upload_path,
                                error = %err,
                                "skipping multipart upload directory with unidentifiable metadata during listing"
                            );
                            return Ok(None);
                        }
                        // Everything else — quorum loss from offline disks,
                        // timeouts, transport errors — can hide uploads that are
                        // actually fine; keep failing the listing so clients
                        // retry instead of silently losing entries.
                        Err(err) => return Err(err.into()),
                    };
                    if (exact_key && object != prefix) || !object.starts_with(prefix) {
                        return Ok(None);
                    }
                    if let Some(expected) = expected_incarnation_id {
                        let current = match multipart_bucket_incarnation_id(&file_info.metadata) {
                            Ok(Some(stored)) => stored == expected,
                            Ok(None) if file_info.mod_time.is_some() => {
                                // Use the same bucket-lifetime proof as an exact UploadID lookup.
                                let created = bucket_created
                                    .get_or_try_init(|| metadata_sys::created_at_in(&self.ctx, bucket))
                                    .await?;
                                legacy_multipart_upload_is_current(file_info.mod_time, Some(*created))
                            }
                            _ => false,
                        };
                        if !current {
                            return Ok(None);
                        }
                    }
                    let fi_write_quorum = file_info.write_quorum(default_write_quorum);
                    if fi_write_quorum < default_write_quorum
                        && Self::has_multipart_aborted_marker(disks, &upload_path, fi_write_quorum).await
                    {
                        return Ok(None);
                    }

                    let initiated = raw_upload_id
                        .rsplit_once('x')
                        .and_then(|(_, timestamp)| timestamp.parse::<i128>().ok())
                        .and_then(|timestamp| OffsetDateTime::from_unix_timestamp_nanos(timestamp).ok())
                        .or(file_info.mod_time);

                    Ok(Some(MultipartInfo {
                        bucket: bucket.to_owned(),
                        object,
                        upload_id: runtime_sources::deployment_upload_id(raw_upload_id),
                        initiated,
                        version_id: file_info.version_id.map(|version_id| {
                            if version_id.is_nil() {
                                "null".to_owned()
                            } else {
                                version_id.to_string()
                            }
                        }),
                        user_defined: [
                            metadata_keys::STORAGE_CLASS,
                            rustfs_rio::RUSTFS_MULTIPART_CHECKSUM,
                            rustfs_rio::RUSTFS_MULTIPART_CHECKSUM_TYPE,
                        ]
                        .into_iter()
                        .filter_map(|key| file_info.metadata.remove_entry(key))
                        .collect(),
                    }))
                }
            })
            .buffer_unordered(MULTIPART_LIST_IO_CONCURRENCY);

        let mut common_prefixes = HashSet::new();
        let mut unfolded_uploads = Vec::new();
        let delimiter_value = delimiter.as_deref().filter(|delimiter| !delimiter.is_empty());
        {
            tokio::pin!(listed_uploads);
            while let Some(result) = listed_uploads.next().await {
                let Some(upload) = result? else {
                    continue;
                };
                let Some(delimiter) = delimiter_value else {
                    unfolded_uploads.push(upload);
                    continue;
                };
                let suffix = upload.object.strip_prefix(prefix).ok_or(DiskError::CorruptedFormat)?;
                if let Some((common_prefix, _)) = suffix.split_once(delimiter) {
                    common_prefixes.insert(format!("{prefix}{common_prefix}{delimiter}"));
                } else {
                    unfolded_uploads.push(upload);
                }
            }
        }

        let page = paginate_multipart_listing(
            unfolded_uploads,
            common_prefixes.into_iter().collect(),
            key_marker.as_deref(),
            key_marker.as_ref().and(upload_id_marker.as_deref()),
            max_uploads,
            false,
        );

        Ok(ListMultipartsInfo {
            key_marker: key_marker.to_owned(),
            upload_id_marker: upload_id_marker.to_owned(),
            next_key_marker: page.next_key_marker,
            next_upload_id_marker: page.next_upload_id_marker,
            max_uploads,
            is_truncated: page.is_truncated,
            uploads: page.uploads,
            common_prefixes: page.common_prefixes,
            prefix: prefix.to_owned(),
            delimiter: delimiter.to_owned(),
        })
    }

    pub(crate) async fn lookup_recorded_multipart_completion(
        &self,
        bucket: &str,
        object: &str,
        upload_id: &str,
        opts: &ObjectOptions,
    ) -> Result<Option<crate::object_api::MultipartCompletionBinding>> {
        let path = Self::validated_multipart_upload_path(bucket, object, upload_id, opts.data_movement)?;
        // Match completion's lock order: namespace, then upload, inside the
        // caller's bucket lifecycle fence. Neither guard escapes this observation.
        let _namespace = if opts.no_lock {
            None
        } else {
            Some(
                self.acquire_read_lock_diag("multipart_completion_binding", bucket, object)
                    .await?,
            )
        };
        let _upload = self
            .acquire_multipart_upload_read_lock("multipart_completion_binding", bucket, object, upload_id, opts)
            .await?;
        ensure_multipart_bucket_lifecycle_lock_held(bucket, object, opts)?;
        let completed = self
            .discover_completed_multipart_binding(bucket, object, upload_id, opts)
            .await;
        if matches!(completed, Ok(true)) {
            ensure_multipart_bucket_lifecycle_lock_held(bucket, object, opts)?;
            return Ok(Some(crate::object_api::MultipartCompletionBinding::recorded(bucket, object)));
        }
        let retained = self
            .check_multipart_upload_path_exists(bucket, object, upload_id, &path, MultipartMetadataQuorum::BindingRead, true)
            .await;
        // A target minority does not negate a quorum-validated original, and
        // absent staging does not negate a completed target. Preserve uncertainty
        // when neither independent observation supplies a validated record.
        let retained_error = match retained {
            Ok((fi, _)) => {
                ensure_data_movement_upload_access(&fi, bucket, object, upload_id, opts)?;
                ensure_multipart_bucket_incarnation(
                    &self.ctx,
                    &fi,
                    bucket,
                    object,
                    upload_id,
                    opts.expected_bucket_incarnation_id,
                )
                .await?;
                for (suffix, expected) in [("multipart-bucket", bucket), ("multipart-object", object)] {
                    if rustfs_utils::http::contains_key_str(&fi.metadata, suffix)
                        && rustfs_utils::http::get_consistent_str(&fi.metadata, suffix) != Some(expected)
                    {
                        return Err(DiskError::FileCorrupt.into());
                    }
                }
                ensure_multipart_bucket_lifecycle_lock_held(bucket, object, opts)?;
                return Ok(Some(crate::object_api::MultipartCompletionBinding::recorded(bucket, object)));
            }
            Err(error) => error,
        };
        completed?;
        if crate::error::is_err_invalid_upload_id(&retained_error) {
            Ok(None)
        } else {
            Err(retained_error)
        }
    }

    async fn discover_completed_multipart_binding(
        &self,
        bucket: &str,
        object: &str,
        upload_id: &str,
        opts: &ObjectOptions,
    ) -> Result<bool> {
        Ok(self
            .find_completed_multipart_fileinfo(bucket, object, upload_id, opts, true)
            .await?
            .is_some())
    }

    /// Locates the completed object version published by `upload_id`.
    ///
    /// `require_write_quorum` keeps completion replay evidence strict; GetPart
    /// reads accept the normal read quorum used by object metadata reads.
    pub(crate) async fn find_completed_multipart_fileinfo(
        &self,
        bucket: &str,
        object: &str,
        upload_id: &str,
        opts: &ObjectOptions,
        require_write_quorum: bool,
    ) -> Result<Option<FileInfo>> {
        if opts.data_movement || upload_id.is_empty() {
            return Ok(None);
        }
        let disks = self.get_disks_internal().await;
        let mut uncertain = false;
        for version in [Some(""), None] {
            if version.is_none() && !(opts.versioned || opts.version_suspended) {
                break;
            }
            let (candidates, unreadable) = self
                .read_completed_multipart_candidates(&disks, bucket, object, upload_id, version)
                .await?;
            let matching_target = candidates.iter().flatten().any(|fi| {
                rustfs_utils::http::get_consistent_str(&fi.metadata, rustfs_utils::http::SUFFIX_MULTIPART_UPLOAD_ID)
                    == Some(upload_id)
            });
            if matching_target {
                uncertain = true;
            } else if unreadable.0 > 0 && !uncertain {
                // The S3 binding lookup runs before completion. Use the same abort
                // evidence here so a covered offline slot does not stop a terminal retry.
                uncertain = !box_set_disk_multipart_future(|| {
                    self.has_terminal_multipart_abort(&disks, (bucket, object, upload_id), &unreadable, false)
                })
                .await
                .unwrap_or(false);
            }
            for (fi, count) in self.completed_multipart_physical_groups(candidates, None, opts) {
                if rustfs_utils::http::get_consistent_str(&fi.metadata, rustfs_utils::http::SUFFIX_MULTIPART_UPLOAD_ID)
                    != Some(upload_id)
                {
                    continue;
                }
                let required = if require_write_quorum {
                    fi.write_quorum(self.default_write_quorum())
                } else {
                    fi.read_quorum(self.default_read_quorum())
                };
                if count < required {
                    uncertain = true;
                    continue;
                }
                Self::validate_completed_multipart_publication(bucket, object, upload_id, &fi)?;
                ensure_data_movement_upload_access(&fi, bucket, object, upload_id, opts)?;
                return Ok(Some(fi));
            }
        }
        if uncertain {
            let error: Error = if require_write_quorum {
                DiskError::ErasureWriteQuorum.into()
            } else {
                DiskError::ErasureReadQuorum.into()
            };
            return Err(error);
        }
        Ok(None)
    }

    async fn read_completed_multipart_candidates(
        &self,
        disks: &[Option<DiskStore>],
        bucket: &str,
        object: &str,
        upload_id: &str,
        version: Option<&str>,
    ) -> Result<(Vec<Option<FileInfo>>, (usize, Vec<usize>))> {
        fn unreadable_counts(disks: &[Option<DiskStore>], errors: &[Option<DiskError>]) -> (usize, Vec<usize>) {
            let mut total = 0;
            let mut offline_or_unreachable_slots = Vec::new();
            for (slot, (disk, error)) in disks.iter().zip(errors).enumerate() {
                let Some(error) = error else {
                    continue;
                };
                if matches!(
                    error,
                    DiskError::FileNotFound | DiskError::FileVersionNotFound | DiskError::VolumeNotFound
                ) {
                    continue;
                }
                total += 1;
                if disk.is_none() || is_offline_or_unreachable_disk_error(error) {
                    offline_or_unreachable_slots.push(slot);
                }
            }
            (total, offline_or_unreachable_slots)
        }
        if let Some(version) = version {
            let (metadata, errors) = Self::read_all_fileinfo(disks, bucket, bucket, object, version, false, false, false).await?;
            let unreadable_copies = unreadable_counts(disks, &errors);
            let candidates = metadata
                .into_iter()
                .zip(errors)
                .map(|(fi, error)| error.is_none().then_some(fi))
                .collect();
            return Ok((candidates, unreadable_copies));
        }
        let object_path = rustfs_utils::path::encode_dir_object(object);
        let (raw, errors) = Self::read_all_raw_file_info(disks, bucket, &object_path, false).await;
        let mut unreadable_copies = unreadable_counts(disks, &errors);
        let mut candidates = Vec::with_capacity(disks.len());
        for raw in raw {
            let Some(raw) = raw else {
                candidates.push(None);
                continue;
            };
            let versions = match FileMeta::load(&raw.buf).and_then(|meta| meta.get_all_file_info_versions(bucket, object, true)) {
                Ok(versions) => versions,
                Err(_) => {
                    unreadable_copies.0 += 1;
                    candidates.push(None);
                    continue;
                }
            };
            let mut matched = versions.versions.into_iter().filter(|fi| {
                !fi.deleted
                    && !fi.tier_free_version()
                    && rustfs_utils::http::get_consistent_str(&fi.metadata, rustfs_utils::http::SUFFIX_MULTIPART_UPLOAD_ID)
                        == Some(upload_id)
            });
            let candidate = matched.next();
            if matched.next().is_some() {
                // Multiple matching versions on one disk are ambiguous,
                // never extra votes or evidence of definite absence.
                unreadable_copies.0 += 1;
                candidates.push(None);
                continue;
            }
            candidates.push(candidate);
        }
        Ok((candidates, unreadable_copies))
    }

    async fn has_terminal_multipart_abort(
        &self,
        disks: &[Option<DiskStore>],
        upload: (&str, &str, &str),
        unreadable: &(usize, Vec<usize>),
        matching_minority: bool,
    ) -> Result<bool> {
        let (bucket, object, upload_id) = upload;
        let (unreadable_total, offline_slots) = unreadable;
        let quorum = min_multipart_write_quorum(disks.len());
        // An unreachable disk that acknowledged the abort is covered by the surviving
        // marker. A corrupt or unaccounted-for target still needs a retry.
        if *unreadable_total > 0 && (*unreadable_total != offline_slots.len() || *unreadable_total >= quorum || matching_minority)
        {
            return Ok(false);
        }
        let path = Self::validated_multipart_upload_path(bucket, object, upload_id, false)?;
        if !Self::has_multipart_aborted_marker_covering(disks, &path, quorum, offline_slots).await {
            return Ok(false);
        }
        let authority = self.multipart_proof_verification_context();
        verify_aborted_replay_sources(disks, (bucket, object, &path), &authority, *unreadable_total == 0).await?;
        Ok(true)
    }

    /// Prove an earlier completion before acknowledging or reclaiming an
    /// upload. Retained or absent staging never turns a read-quorum minority
    /// into proof that the completion reached its required write quorum.
    async fn replay_completed_multipart_upload(
        &self,
        bucket: &str,
        object: &str,
        upload_id: &str,
        uploaded_parts: &[CompletePart],
        source: Option<&FileInfo>,
        opts: &ObjectOptions,
    ) -> Result<Option<ObjectInfo>> {
        if opts.data_movement || upload_id.is_empty() {
            return Ok(None);
        }
        let disks = self.get_disks_internal().await;
        let stable_version = source
            .filter(|_| opts.versioned)
            .and_then(|source| source.version_id.filter(|version| !version.is_nil()));
        // A normal versioned Create already assigned the completion UUID.
        // Otherwise try latest first, keeping the usual lost-response retry
        // on a single metadata fanout rather than decoding all versions.
        let version = stable_version.map(|version| version.to_string()).unwrap_or_default();
        let (candidates, mut unreadable_copies) = self
            .read_completed_multipart_candidates(&disks, bucket, object, upload_id, Some(&version))
            .await?;
        let (completed, mut matching_minority) = self
            .completed_multipart_write_quorum_candidate((bucket, object), upload_id, uploaded_parts, source, candidates, opts)
            .await?;
        if let Some(completed) = completed {
            return self
                .acknowledge_completed_multipart(&disks, (bucket, object), upload_id, completed, uploaded_parts, opts)
                .await
                .map(Some);
        }
        if (opts.versioned || opts.version_suspended) && stable_version.is_none() {
            // A missing source or legacy nil-version upload cannot name the
            // historical completed version. Do not merge these fresh physical
            // votes with the preceding latest-version observation.
            let (candidates, historical_unreadable) = self
                .read_completed_multipart_candidates(&disks, bucket, object, upload_id, None)
                .await?;
            unreadable_copies = historical_unreadable;
            let (completed, historical_minority) = self
                .completed_multipart_write_quorum_candidate((bucket, object), upload_id, uploaded_parts, source, candidates, opts)
                .await?;
            matching_minority |= historical_minority;
            if let Some(completed) = completed {
                return self
                    .acknowledge_completed_multipart(&disks, (bucket, object), upload_id, completed, uploaded_parts, opts)
                    .await
                    .map(Some);
            }
        }
        if source.is_none()
            && box_set_disk_multipart_future(|| {
                self.has_terminal_multipart_abort(&disks, (bucket, object, upload_id), &unreadable_copies, matching_minority)
            })
            .await?
        {
            return Err(StorageError::InvalidUploadID(bucket.to_owned(), object.to_owned(), upload_id.to_owned()));
        }
        if source.is_none() && unreadable_copies.0 > 0 {
            return Err(DiskError::ErasureWriteQuorum.into());
        }
        if source.is_none() && matching_minority {
            return Err(to_object_err(DiskError::ErasureWriteQuorum.into(), vec![bucket, object]));
        }
        Ok(None)
    }

    pub(super) fn validate_completed_multipart_publication(
        bucket: &str,
        object: &str,
        upload_id: &str,
        completed: &FileInfo,
    ) -> Result<Option<PublicationIdentity>> {
        let identity = publication_identity(completed)?;
        if let Some(publication) = &identity
            && (publication.lineage.bucket != bucket
                || publication.lineage.object != object
                || publication.lineage.path != Self::get_upload_id_dir(bucket, object, upload_id)
                || completed.data_dir != Some(publication.final_data_dir)
                || completed.version_id.filter(|version| !version.is_nil())
                    != publication.version_id.filter(|version| !version.is_nil()))
        {
            return Err(DiskError::FileCorrupt.into());
        }
        Ok(identity)
    }

    async fn acknowledge_completed_multipart(
        &self,
        disks: &[Option<DiskStore>],
        (bucket, object): (&str, &str),
        upload_id: &str,
        completed: FileInfo,
        uploaded_parts: &[CompletePart],
        opts: &ObjectOptions,
    ) -> Result<ObjectInfo> {
        let publication = Self::validate_completed_multipart_publication(bucket, object, upload_id, &completed)?;
        if opts.restore_copyback {
            require_multipart_restore_target(opts, completed.version_id)?;
        }
        let info = ObjectInfo::from_owned_file_info(completed, bucket, object, opts.versioned || opts.version_suspended);
        if let Some(expected) = opts.expected_multipart_object_size
            && info.get_actual_size()? != expected
        {
            return Err(Error::MultipartCompletionMismatch("x-amz-mp-object-size"));
        }
        check_replayed_checksums(&info, uploaded_parts, opts)?;
        // Legacy objects predate native source capabilities. They still need
        // the same physical write-quorum proof, but have no rights to revoke.
        if let Some(publication) = publication {
            confirm_target(disks, &publication, &self.multipart_proof_verification_context()).await?;
        }
        Ok(mark_multipart_completion_replayed(info))
    }

    pub(super) fn completed_multipart_physical_groups(
        &self,
        candidates: Vec<Option<FileInfo>>,
        source: Option<&FileInfo>,
        opts: &ObjectOptions,
    ) -> Vec<(FileInfo, usize)> {
        let disk_count = candidates.len();
        let stable_version = source
            .filter(|_| opts.versioned)
            .and_then(|source| source.version_id.filter(|version| !version.is_nil()));
        let mut groups: HashMap<[u8; 32], (FileInfo, usize)> = HashMap::new();
        for (physical_index, candidate) in candidates.into_iter().enumerate() {
            let Some(fi) = candidate else { continue };
            if !file_info_is_valid_for_metadata(&fi)
                || fi.deleted
                || fi.tier_free_version()
                || fi.data_dir.is_none_or(|directory| directory.is_nil())
                || !fi.has_valid_erasure_geometry()
                || source.is_some_and(|source| fi.erasure.algorithm != source.erasure.algorithm
                    || fi.erasure.block_size != source.erasure.block_size
                    || fi.erasure.data_blocks != source.erasure.data_blocks
                    || fi.erasure.parity_blocks != source.erasure.parity_blocks
                    || fi.erasure.distribution != source.erasure.distribution)
                || fi.erasure.distribution.len() != disk_count
                // The content hash deliberately excludes per-shard index.
                // Only the shard assigned to this physical slot can vote.
                || fi.erasure.distribution.get(physical_index) != Some(&fi.erasure.index)
                || (opts.versioned && stable_version.is_some() && fi.version_id != stable_version)
            {
                continue;
            }
            let hash = Self::file_info_quorum_hash(&fi);
            let group = groups.entry(hash).or_insert((fi, 0));
            group.1 += 1;
        }
        groups.into_values().collect()
    }

    /// Count exact completion identities once per physical slot. Each call
    /// evaluates one complete fanout; observations from different reads never
    /// combine to manufacture a write quorum.
    async fn completed_multipart_write_quorum_candidate(
        &self,
        target: (&str, &str),
        upload_id: &str,
        uploaded_parts: &[CompletePart],
        source: Option<&FileInfo>,
        candidates: Vec<Option<FileInfo>>,
        opts: &ObjectOptions,
    ) -> Result<(Option<FileInfo>, bool)> {
        let (bucket, object) = target;
        let groups = self.completed_multipart_physical_groups(candidates, source, opts);
        let mut matching_minority = false;
        for (fi, count) in groups {
            let required = fi.write_quorum(self.default_write_quorum());
            matching_minority |= count < required
                && rustfs_utils::http::get_consistent_str(&fi.metadata, rustfs_utils::http::SUFFIX_MULTIPART_UPLOAD_ID)
                    == Some(upload_id);
            // Select a write-quorum candidate belonging to this upload before
            // authorizing it; never compare requested parts or confirm/reclaim a
            // completed object using a different upload's authorization evidence.
            if count >= required
                && rustfs_utils::http::get_consistent_str(&fi.metadata, rustfs_utils::http::SUFFIX_MULTIPART_UPLOAD_ID)
                    == Some(upload_id)
                && let Some(authorization) = &opts.multipart_completion_authorization
            {
                authorization.authorize(&fi.metadata).await?;
            }
            if count >= required
                && completed_multipart_upload_matches(
                    &fi.metadata,
                    &fi.parts,
                    fi.deleted,
                    upload_id,
                    uploaded_parts,
                    bucket,
                    object,
                )?
            {
                return Ok((Some(fi), false));
            }
        }
        Ok((None, matching_minority))
    }

    /// Best-effort removal of staging left behind when commit succeeded and the
    /// process stopped before `delete_all`. A cleanup miss must not turn the
    /// idempotent 200 into an error; the object is already durable.
    async fn reclaim_replayed_multipart_staging(&self, bucket: &str, object: &str, upload_id: &str, upload_id_path: &str) {
        if let Err(err) = self
            .delete_all_with_quorum(RUSTFS_META_MULTIPART_BUCKET, upload_id_path, self.default_write_quorum())
            .await
        {
            warn!(
                target: "rustfs_ecstore::set_disk",
                event = EVENT_SET_DISK_MULTIPART,
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_SET_DISK,
                op = "complete_multipart_upload",
                result = "cleanup_quorum_missed",
                bucket = %bucket,
                object = %object,
                upload_id = %upload_id,
                error = %err,
                "replayed multipart completion left staging behind"
            );
        }
    }
}

#[async_trait::async_trait]
impl crate::storage_api_contracts::multipart::MultipartOperations for SetDisks {
    type Error = Error;
    type ObjectInfo = ObjectInfo;
    type ObjectOptions = ObjectOptions;
    type PutObjectReader = PutObjReader;
    type CompletePart = CompletePart;
    type ListMultipartsInfo = ListMultipartsInfo;
    type MultipartUploadResult = MultipartUploadResult;
    type PartInfo = PartInfo;
    type MultipartInfo = MultipartInfo;
    type ListPartsInfo = ListPartsInfo;

    #[tracing::instrument(level = "trace", skip(self))]
    async fn copy_object_part(
        &self,
        _src_bucket: &str,
        _src_object: &str,
        _dst_bucket: &str,
        _dst_object: &str,
        _upload_id: &str,
        _part_id: usize,
        _start_offset: i64,
        _length: i64,
        _src_info: &ObjectInfo,
        _src_opts: &ObjectOptions,
        _dst_opts: &ObjectOptions,
    ) -> Result<()> {
        Err(StorageError::NotImplemented)
    }

    #[tracing::instrument(level = "debug", skip(self, data, opts))]
    async fn put_object_part(
        &self,
        bucket: &str,
        object: &str,
        upload_id: &str,
        part_id: usize,
        data: &mut PutObjReader,
        opts: &ObjectOptions,
    ) -> Result<PartInfo> {
        box_set_disk_multipart_future(move || async move {
        crate::hp_guard!("SetDisks::put_object_part");
        let upload_id_path = Self::validated_multipart_upload_path(bucket, object, upload_id, opts.data_movement)?;

        let upload_check_started = rustfs_io_metrics::put_stage_timer();
        let upload_check = self
            .check_upload_id_exists_with_opts(bucket, object, upload_id, true, opts)
            .await;
        rustfs_io_metrics::record_put_object_stage_duration_from("multipart_set_disk_upload_check", upload_check_started);
        let (fi, _) = match upload_check {
            Ok(value) => value,
            Err(err @ Error::InvalidUploadID(..)) => {
                remove_capped_multipart_staging_semaphore(&upload_id_path);
                release_multipart_staging_upload(&self.ctx, bucket, &upload_id_path);
                return Err(err);
            }
            Err(err) => return Err(err),
        };
        let multipart_size_limit = multipart_size_limit_from_metadata(&fi.metadata)?;
        ensure_data_movement_upload_access(&fi, bucket, object, upload_id, opts)?;
        ensure_multipart_bucket_incarnation(&self.ctx, &fi, bucket, object, upload_id, opts.expected_bucket_incarnation_id)
            .await?;

        if let Some(checksum) = fi
            .metadata
            .get(rustfs_rio::RUSTFS_MULTIPART_CHECKSUM)
            .filter(|value| !value.is_empty())
        {
            let required = rustfs_rio::ChecksumType::from_string(checksum);
            let header = required
                .key()
                .ok_or_else(|| Error::other("Invalid stored multipart checksum algorithm"))?;
            if data.as_hash_reader().content_crc_type().map(rustfs_rio::ChecksumType::base) != Some(required) {
                return Err(Error::other(crate::error::MultipartPartChecksumRequired { header }));
            }
        }

        // Enforce bucket hard quota against staged multipart bytes before writing
        // temp shards. The reservation guard moves into the detached commit task
        // below so a client disconnect after staging cannot drop it uncounted.
        let mut staged_quota_reservation = if !opts.data_movement && !crate::bucket::utils::is_meta_bucketname(bucket) {
            if let Some((quota_limit, bucket_incarnation)) =
                metadata_sys::get_bucket_quota_limit_and_incarnation_in(&self.ctx, bucket).await?
            {
                let incarnation = opts.expected_bucket_incarnation_id.or(bucket_incarnation);
                let declared_bytes = u64::try_from(data.size())
                    .unwrap_or(0)
                    .max(u64::try_from(data.actual_size()).unwrap_or(0));
                Some(
                    self.admit_bucket_staging_part(
                        bucket,
                        incarnation,
                        opts,
                        (&upload_id_path, part_id, declared_bytes, quota_limit),
                    )
                    .await?,
                )
            } else {
                None
            }
        } else {
            None
        };

        let write_quorum = fi.write_quorum(self.default_write_quorum());

        let disks = self.get_disks_internal().await;
        // let (disks, filtered_online) = self.filter_online_disks(disks_snapshot).await;

        // if filtered_online < write_quorum {
        //     warn!(
        //         "online disk snapshot {} below write quorum {} for multipart {}/{}; returning erasure write quorum error",
        //         filtered_online, write_quorum, bucket, object
        //     );
        //     return Err(to_object_err(Error::ErasureWriteQuorum, vec![bucket, object]));
        // }

        let mut shuffle_disks = Self::shuffle_disks(&disks, &fi.erasure.distribution);

        let part_suffix = format!("part.{part_id}");
        let tmp_part = format!("{}x{}", Uuid::new_v4(), OffsetDateTime::now_utc().unix_timestamp());
        let tmp_part_path = Arc::new(format!("{tmp_part}/{part_suffix}"));
        let part_path = format!("{}/{}/{}", upload_id_path, fi.data_dir.unwrap_or_default(), part_suffix);
        let part_lock_path = format!("{upload_id_path}/{part_suffix}");

        // Keep at most one capped part staging locally per upload. The
        // distributed lock below is held only for the durable admission check;
        // it is reacquired for the short final rename, so Complete/Abort are
        // not blocked behind a slow body upload.
        let _capped_staging_guard = if multipart_size_limit.is_some() {
            let semaphore = capped_multipart_staging_semaphore(&upload_id_path);
            let permit = if opts.multipart_copy_source_locked {
                semaphore.try_acquire_owned().map_err(|_| Error::SlowDown)?
            } else {
                semaphore
                    .acquire_owned()
                    .await
                    .map_err(|_| Error::other("capped multipart staging semaphore closed"))?
            };
            Some(CappedMultipartStagingGuard {
                upload_id_path: upload_id_path.clone(),
                permit: Some(permit),
            })
        } else {
            None
        };

        if let Some(limit) = multipart_size_limit {
            let admission_guard = self
                .acquire_write_lock_diag("put_object_part_admission", RUSTFS_META_MULTIPART_BUCKET, &upload_id_path)
                .await?;
            let declared_size = if data.size() >= 0 {
                u64::try_from(data.size()).map_err(|_| Error::PartMissingOrCorrupt)?
            } else if data.actual_size() >= 0 {
                u64::try_from(data.actual_size()).map_err(|_| Error::PartMissingOrCorrupt)?
            } else {
                return Err(Error::PartMissingOrCorrupt);
            };
            let current_size = self
                .current_multipart_logical_size(bucket, object, upload_id, &upload_id_path, &fi, part_id)
                .await?;
            admitted_multipart_size(current_size, declared_size, limit)?;
            drop(admission_guard);
        }

        let mut commit_owns_cleanup = false;
        // Declared before the inner async block so LIFO drop order closes all
        // opened part writers first before `Drop` schedules tmp reclamation.
        let mut staging_cleanup = PreCommitPartStagingCleanupGuard::disarmed();
        let result: Result<PartInfo> = async {
            let erasure =
                Arc::new(coding::Erasure::try_new(fi.erasure.data_blocks, fi.erasure.parity_blocks, fi.erasure.block_size)
                    .map_err(Error::from)?);
            let frame_size = crate::object_api::persisted_ec_read_quantum(
                &fi.metadata,
                erasure.block_size,
                erasure.data_shards,
                erasure.shard_size(),
            )
            .map_err(|error| Error::other(error.to_string()))?
            .unwrap_or_else(|| erasure.shard_size());
            let writer_setup_stage_start = rustfs_io_metrics::put_stage_metrics_enabled().then(Instant::now);

            staging_cleanup.arm(self.clone(), tmp_part.clone());
            let (mut writers, errors) = create_part_writers(
                &shuffle_disks,
                &tmp_part_path,
                erasure.shard_file_size(data.size()),
                frame_size,
            )
            .await;

            if let Some(stage_start) = writer_setup_stage_start {
                rustfs_io_metrics::record_put_object_stage_duration(
                    "multipart_set_disk_writer_setup",
                    stage_start.elapsed().as_secs_f64() * 1000.0,
                );
            }

            let nil_count = errors.iter().filter(|&e| e.is_none()).count();
            if nil_count < write_quorum {
                if let Some(write_err) = reduce_write_quorum_errs(&errors, OBJECT_OP_IGNORED_ERRS, write_quorum) {
                    log_multipart_write_quorum_failure(
                        MultipartWriteQuorumContext {
                            stage: MULTIPART_WRITE_QUORUM_WRITER_SETUP,
                            bucket,
                            object,
                            upload_id,
                            part_number: Some(part_id),
                        },
                        &errors,
                        write_quorum,
                        &write_err,
                    );
                    Err(to_object_err(write_err.into(), vec![bucket, object]))?;
                }

                Err(Error::other(format!("not enough disks to write: {errors:?}")))?;
            }

            // Capture the original part size before swapping the stream out for encoding.
            let multipart_part_size = data.size();
            let stream = mem::replace(
                &mut data.stream,
                HashReader::from_stream(Cursor::new(Vec::new()), 0, 0, None, None, true)?,
            );

            let write_path = classify_multipart_part_write_path(multipart_part_size, fi.erasure.block_size);
            rustfs_io_metrics::record_put_object_path(write_path.multipart_metric_label());
            let small_size_hint = if matches!(write_path, SmallWritePath::SingleBlockNonInline) {
                usize::try_from(multipart_part_size).map_err(Error::other)?
            } else {
                0
            };
            let encode_stage_start = rustfs_io_metrics::put_stage_metrics_enabled().then(Instant::now);

            let upload_suffix = rustfs_filemeta::shard_integrity::SUFFIX_UPLOAD_INTEGRITY;
            let protected_upload = rustfs_utils::http::get_consistent_str(&fi.metadata, upload_suffix) == Some("1");
            if rustfs_utils::http::contains_key_str(&fi.metadata, upload_suffix) && !protected_upload {
                return Err(DiskError::FileCorrupt.into());
            }
            use crate::erasure::coding::encode::IntegrityEncodeMode;
            let mode = match write_path {
                SmallWritePath::SingleBlockNonInline => IntegrityEncodeMode::SingleBlock(small_size_hint),
                SmallWritePath::PipelineBatchedLarge => IntegrityEncodeMode::Batched,
                SmallWritePath::Inline | SmallWritePath::Pipeline => IntegrityEncodeMode::Streaming,
            };
            let shard_write_policy = crate::erasure::coding::encode::ShardWritePolicy::multipart(write_quorum);
            #[cfg(test)]
            let shard_write_policy = multipart_writer_test_hook::write_policy(&shuffle_disks, write_quorum)
                .unwrap_or(shard_write_policy);
            let (reader, w_size, _, integrity) = Arc::clone(&erasure)
                .encode_with_shard_integrity(
                    stream,
                    &mut writers,
                    shard_write_policy,
                    part_id,
                    mode,
                    protected_upload,
                )
                .await?;

            if let Some(stage_start) = encode_stage_start {
                rustfs_io_metrics::record_put_object_stage_duration(
                    "multipart_set_disk_encode",
                    stage_start.elapsed().as_secs_f64() * 1000.0,
                );
            }

            let _ = mem::replace(&mut data.stream, reader);

            if (w_size as i64) < data.size() {
                warn!(
                    event = EVENT_SET_DISK_MULTIPART,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_SET_DISK,
                    bucket,
                    object,
                    part_number = part_id,
                    written_size = w_size,
                    expected_size = data.size(),
                    state = "short_write",
                    "Set disk multipart write produced fewer bytes than expected"
                );
                Err(Error::other(format!(
                    "put_object_part write size < data.size(), w_size={}, data.size={}",
                    w_size,
                    data.size()
                )))?;
            }

            let committed_shards = drop_failed_writer_disks(&mut shuffle_disks, &writers);
            if committed_shards < write_quorum {
                Err(Error::other(format!(
                    "put_object_part write quorum unavailable after encode: {committed_shards} shard(s) committed, need {write_quorum}"
                )))?;
            }

            let integrity_started = rustfs_io_metrics::put_stage_timer();
            let part_integrity = if let Some(integrity) = integrity {
                Some(
                    integrity
                        .write(
                            &mut shuffle_disks,
                            RUSTFS_META_MULTIPART_BUCKET,
                            RUSTFS_META_TMP_BUCKET,
                            &tmp_part,
                        )
                        .await?,
                )
            } else { None };
            rustfs_io_metrics::record_put_object_stage_duration_from("multipart_set_disk_integrity_write", integrity_started);
            if shuffle_disks.iter().filter(|disk| disk.is_some()).count() < write_quorum {
                return Err(Error::ErasureWriteQuorum);
            }

            let index_op = data
                .stream
                .try_get_index()
                .map(crate::io_support::rio::compression_index_storage_bytes);

            let computed_etag = data.stream.try_resolve_etag().unwrap_or_default();
            let encrypted_etag = data.stream.encrypted_etag
                && !computed_etag.is_empty()
                && opts.preserve_etag.as_ref().is_none_or(|preserved| preserved == &computed_etag);

            let mut etag = computed_etag.clone();
            if let Some(ref tag) = opts.preserve_etag {
                etag = tag.clone();
            }
            // The client-visible part ETag (validated by
            // CompleteMultipartUpload) may be a preserved opaque token. Keep
            // the locally computed content digest in a separate field so
            // exact-quorum reads and heal still verify the part bytes. An
            // empty marker records a preserved token whose local digest could
            // not be resolved. Encrypted streams and compressed objects are
            // not part-digest checkable, so they carry no sidecar.
            let has_encryption_marker = fi
                .metadata
                .keys()
                .any(|key| rustfs_utils::http::is_object_encryption_marker(key));
            let content_digest = opts
                .preserve_etag
                .as_ref()
                // Data movement copies the source metadata verbatim (including
                // its part-content-digest descriptor), so it must not compute
                // or rewrite a fresh sidecar here.
                .filter(|_| {
                    !opts.data_movement
                        && !data.stream.encrypted_etag
                        && !has_encryption_marker
                        && !fi.is_compressed()
                })
                .map(|_| {
                    // Persist the resolved local digest even when it equals
                    // the preserved public ETag. New REPLICA/restored/ODM
                    // writes must not be mistaken for pre-upgrade markers.
                    if computed_etag.is_empty() {
                        String::new()
                    } else {
                        computed_etag.clone()
                    }
                });
            if opts.data_movement && etag.is_empty() {
                return Err(Error::PartMissingOrCorrupt);
            }

            let mut actual_size = data.actual_size();
            if actual_size < 0 {
                let is_compressed = fi.is_compressed();
                if !is_compressed {
                    actual_size = w_size as i64;
                }
            }

            if fi.is_compressed() {
                record_compression_total_memory(actual_size as u64, w_size as u64).await;
            }
            let checksums = data.as_hash_reader().content_crc();

            let mod_time = OffsetDateTime::now_utc();
            // The Windows parity fixture replays each reference part's clock
            // independently, before the normal metadata encoder runs.
            #[cfg(all(windows, feature = "e2e-test-hooks"))]
            let mod_time = std::env::var(format!("RUSTFS_E2E_PART_{part_id}_MOD_TIME"))
                .ok()
                .and_then(|value| OffsetDateTime::parse(&value, &time::format_description::well_known::Rfc3339).ok())
                .unwrap_or(mod_time);
            let part_info = ObjectPartInfo {
                etag: etag.clone(),
                encrypted_etag,
                number: part_id,
                size: w_size,
                mod_time: Some(mod_time),
                actual_size,
                index: index_op,
                checksums: if checksums.is_empty() { None } else { Some(checksums) },
                integrity: part_integrity,
                content_digest,
                ..Default::default()
            };

            let part_info_buff = part_info.marshal_msg()?;

            drop(writers); // drop writers to close all files

            if fi.erasure.parity_blocks == 0 {
                let written_size = i64::try_from(w_size).map_err(|_| Error::other("put_object_part written size overflows i64"))?;
                let logical_shard_size = usize::try_from(erasure.shard_file_size(written_size))
                    .map_err(|_| Error::other("put_object_part shard size overflows usize"))?;
                verify_written_bitrot_shards(
                    &shuffle_disks,
                    WrittenBitrotShards::Staged { directory: &tmp_part, layout: &fi.erasure, part_size: w_size },
                    BitrotSelfVerifyTarget {
                        operation: "put_object_part",
                        bucket,
                        object,
                        part_number: Some(part_id),
                        logical_shard_size,
                        shard_size: frame_size,
                        write_quorum,
                    },
                )
                .await?;
            }

            #[cfg(test)]
            pause_multipart_commit(bucket, object, MultipartCommitPause::PutPartBeforeLockAcquire).await;
            let commit_lock_started = rustfs_io_metrics::put_stage_timer();
            // Capped uploads reacquire the upload-wide write lock for the
            // final durable check and rename. Uncapped uploads retain the
            // concurrent encode path and only serialize the final same-part
            // rename; completion/abort use the upload-wide write lock.
            let (_upload_commit_guard, _part_commit_guard) = if multipart_size_limit.is_some() {
                let upload_guard = self
                    .acquire_write_lock_diag("put_object_part_commit", RUSTFS_META_MULTIPART_BUCKET, &upload_id_path)
                    .await?;
                let part_guard = self
                    .acquire_write_lock_diag("put_object_part_commit", RUSTFS_META_MULTIPART_BUCKET, &part_lock_path)
                    .await?;
                (Some(upload_guard), Some(part_guard))
            } else if opts.no_lock {
                (None, None)
            } else {
                let upload_guard = self
                    .acquire_read_lock_diag("put_object_part_commit", RUSTFS_META_MULTIPART_BUCKET, &upload_id_path)
                    .await?;
                let part_guard = self
                    .acquire_write_lock_diag("put_object_part_commit", RUSTFS_META_MULTIPART_BUCKET, &part_lock_path)
                    .await?;
                (Some(upload_guard), Some(part_guard))
            };
            // Only guards owned by this operation may outlive its caller. Internal
            // data-movement and borrowed-lock callers retain their synchronous
            // lifetime; a fence by itself cannot transfer the outer lock lease.
            rustfs_io_metrics::record_put_object_stage_duration_from("multipart_set_disk_commit_lock", commit_lock_started);
            let detach_commit_owner = _upload_commit_guard.is_some()
                && opts.namespace_lock_fence.is_none()
                && (opts.bucket_lifecycle_lock_fence.is_none() || opts.bucket_lifecycle_lock_owner.is_some());
            let commit_set = self.clone();
            let commit_bucket = bucket.to_owned();
            let commit_object = object.to_owned();
            let commit_upload_id = upload_id.to_owned();
            let commit_upload_id_path = upload_id_path.clone();
            let commit_tmp_part = tmp_part.clone();
            let commit_opts = opts.clone();
            let commit_staged_quota_reservation = staged_quota_reservation.take();
            commit_owns_cleanup = true;
            // Transfer pre-commit cleanup ownership exactly once at commit handoff:
            // - Detached commit runs to completion and owns tmp cleanup exclusively.
            // - Inline commit (`!detach_commit_owner`) retains the guard only until
            //   `rename_part` begins so pre-rename cancellation still cleans tmp
            //   while post-rename/committed artifacts can never be touched.
            let mut commit_staging_cleanup = if detach_commit_owner {
                staging_cleanup.disarm();
                PreCommitPartStagingCleanupGuard::disarmed()
            } else {
                let mut transferred = PreCommitPartStagingCleanupGuard::disarmed();
                if let Some((set, tmp)) = staging_cleanup.take_for_transfer() {
                    transferred.arm(set, tmp);
                }
                transferred
            };
            // The body is already staged. Keep every commit guard through the
            // prepare, publish, settlement/rollback and temporary cleanup I/O,
            // even when the HTTP request stops awaiting this task.
            let commit = async move {
                let _upload_commit_guard = _upload_commit_guard;
                let _part_commit_guard = _part_commit_guard;
                let _capped_staging_guard = _capped_staging_guard;
                let mut staged_quota_reservation = commit_staged_quota_reservation;
                let bucket = commit_bucket.as_str();
                let object = commit_object.as_str();
                let upload_id = commit_upload_id.as_str();
                let upload_id_path = commit_upload_id_path;
                let opts = &commit_opts;
                let result: Result<PartInfo> = async {
                    let commit_check_started = rustfs_io_metrics::put_stage_timer();
                    let (fast_commit_head_verified, fast_part_clean_verified) =
                        if _upload_commit_guard.is_some() && multipart_size_limit.is_none() {
                            let commit_disks = commit_set.get_disks_internal().await;
                            if commit_disks.len() == commit_set.set_drive_count {
                                let mut all_head_matched = true;
                                let mut all_part_clean = true;
                                for disk in &commit_disks {
                                    let Some(disk) = disk.as_ref() else {
                                        all_head_matched = false;
                                        all_part_clean = false;
                                        break;
                                    };
                                    let (head_matched, part_clean) = disk
                                        .check_active_multipart_source_matching_and_clean_part(
                                            &upload_id_path,
                                            fi.data_dir,
                                            fi.mod_time,
                                            part_id,
                                        );
                                    if !head_matched {
                                        all_head_matched = false;
                                        all_part_clean = false;
                                        break;
                                    }
                                    all_part_clean &= part_clean;
                                }
                                (all_head_matched, all_part_clean)
                            } else {
                                (false, false)
                            }
                        } else {
                            (false, false)
                        };
                    let commit_fi = if fast_commit_head_verified {
                        fi.clone()
                    } else {
                        let (commit_fi, _) = commit_set
                            .check_upload_id_exists_with_opts(bucket, object, upload_id, multipart_size_limit.is_some(), opts)
                            .await?;
                        commit_fi
                    };
                    rustfs_io_metrics::record_put_object_stage_duration_from(
                        "multipart_set_disk_commit_upload_check",
                        commit_check_started,
                    );
                    let commit_size_limit = multipart_size_limit_from_metadata(&commit_fi.metadata)?;
                    if commit_size_limit != multipart_size_limit {
                        return Err(Error::InvalidArgument(
                            "multipart upload".to_string(),
                            SUFFIX_MAX_TOTAL_OBJECT_SIZE.to_string(),
                            "size limit metadata changed or is missing".to_string(),
                        ));
                    }
                    ensure_data_movement_upload_access(&commit_fi, bucket, object, upload_id, opts)?;
                    ensure_multipart_bucket_incarnation(
                        &commit_set.ctx,
                        &commit_fi,
                        bucket,
                        object,
                        upload_id,
                        opts.expected_bucket_incarnation_id,
                    )
                    .await?;
                    #[cfg(test)]
                    pause_multipart_commit(bucket, object, MultipartCommitPause::PutPartBeforeLockLost).await;
                    fence_commit_on_lock_loss(_upload_commit_guard.as_ref(), "put_object_part_commit", &upload_id_path)?;
                    fence_commit_on_lock_loss(_part_commit_guard.as_ref(), "put_object_part_commit", &part_lock_path)?;
                    if opts
                        .namespace_lock_fence
                        .as_ref()
                        .is_some_and(NamespaceLockFence::is_lock_lost)
                    {
                        return Err(StorageError::namespace_lock_unavailable("put_object_part_outer_lock", bucket, object));
                    }
                    ensure_multipart_bucket_lifecycle_lock_held(bucket, object, opts)?;

                    if let Some(limit) = commit_size_limit {
                        let current_size = commit_set
                            .current_multipart_logical_size(bucket, object, upload_id, &upload_id_path, &commit_fi, part_id)
                            .await?;
                        let candidate_size = u64::try_from(actual_size).map_err(|_| Error::PartMissingOrCorrupt)?;
                        admitted_multipart_size(current_size, candidate_size, limit)?;
                    }

                    let committed_staged_bytes = staged_part_budget_bytes(w_size, actual_size);
                    if !opts.data_movement
                        && !crate::bucket::utils::is_meta_bucketname(bucket)
                        && let Some((quota_limit, bucket_incarnation)) =
                            metadata_sys::get_bucket_quota_limit_and_incarnation_in(&commit_set.ctx, bucket).await?
                    {
                        let incarnation = opts.expected_bucket_incarnation_id.or(bucket_incarnation);
                        if let Some(reservation) = staged_quota_reservation.as_mut() {
                            reservation.prepare_commit(quota_limit, committed_staged_bytes)?;
                        } else {
                            let budget = bucket_staging_budget(&commit_set.ctx, bucket);
                            staged_quota_reservation = Some(budget.try_admit(
                                incarnation,
                                quota_limit,
                                &upload_id_path,
                                part_id,
                                committed_staged_bytes,
                            )?);
                        }
                    }

                    let decommission_capacity_guard = if let Some(store) = opts.decommission_capacity_admission.as_ref() {
                        Some(
                            store
                                .acquire_external_decommission_capacity_fence(
                                    &[commit_set.pool_index],
                                    DecommissionCapacityAdmission::ExistingMultipart,
                                )
                                .await?,
                        )
                    } else {
                        None
                    };
                    #[cfg(test)]
                    pause_multipart_commit(bucket, object, MultipartCommitPause::PutPartAfterCapacityAdmission).await;
                    if decommission_capacity_guard.as_ref().is_some_and(|guard| guard.is_lock_lost()) {
                        return Err(StorageError::namespace_lock_unavailable("put_object_part_decommission_capacity", bucket, object));
                    }
                    if let Some(store) = opts.decommission_capacity_admission.as_ref()
                        && store.is_pool_rebalancing(commit_set.pool_index).await
                    {
                        return Err(Error::SlowDown);
                    }
                    if contains_key_str(&commit_fi.metadata, crate::disk::local::admin_installation::LAYOUT) {
                        if _upload_commit_guard.is_none() || _part_commit_guard.is_none() {
                            return Err(Error::ErasureWriteQuorum);
                        }
                        commit_set.claim_admin_part(&upload_id_path, &commit_fi, &part_info).await?;
                        fence_commit_on_lock_loss(_part_commit_guard.as_ref(), "admin_part_commit", &part_lock_path)?;
                        fence_commit_on_lock_loss(_upload_commit_guard.as_ref(), "admin_part_commit", &upload_id_path)?;
                        ensure_multipart_bucket_lifecycle_lock_held(bucket, object, opts)?;
                    }
                    // Disarm before rename_part so a Drop guard can never race
                    // with rename or touch committed multipart staging.
                    commit_staging_cleanup.disarm();
                    let rename_started = rustfs_io_metrics::put_stage_timer();
                    let rename_result = commit_set
                        .rename_part_with_clean_hint(
                            &shuffle_disks,
                            RUSTFS_META_TMP_BUCKET,
                            &tmp_part_path,
                            RUSTFS_META_MULTIPART_BUCKET,
                            &part_path,
                            part_info_buff.into(),
                            write_quorum,
                            Some(MultipartWriteQuorumContext {
                                stage: MULTIPART_WRITE_QUORUM_RENAME_PART,
                                bucket,
                                object,
                                upload_id,
                                part_number: Some(part_id),
                            }),
                            fast_part_clean_verified,
                        )
                        .await;
                    rustfs_io_metrics::record_put_object_stage_duration_from("multipart_set_disk_rename_part", rename_started);
                    drop(decommission_capacity_guard);
                    let _ = rename_result?;
                    if let Some(reservation) = staged_quota_reservation.take() {
                        reservation.commit(committed_staged_bytes);
                    }
                    #[cfg(test)]
                    observe_multipart_commit(bucket, object, MultipartCommitPause::PutPartBeforeLockLost);

                    #[cfg(test)]
                    pause_multipart_commit(bucket, object, MultipartCommitPause::PutPartAfterRename).await;

                    let ret: PartInfo = PartInfo {
                        etag: Some(etag.clone()),
                        part_num: part_id,
                        last_mod: Some(OffsetDateTime::now_utc()),
                        size: w_size,
                        actual_size,
                        checksums: part_info.checksums,
                    };

                    // error!("put_object_part ret {:?}", &ret);

                    Ok(ret)
                }
                .await;
                if result.is_err()
                    && let Err(err) = commit_set.delete_all(RUSTFS_META_TMP_BUCKET, &commit_tmp_part).await
                {
                    warn!(
                        event = EVENT_SET_DISK_MULTIPART,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_SET_DISK,
                        result = "cleanup_failed",
                        bucket,
                        object,
                        error = ?err,
                        "failed to clean multipart commit staging"
                    );
                }
                // Disarm only after inline error cleanup completes so dropping
                // mid-cleanup still triggers Drop-backed reclamation.
                commit_staging_cleanup.disarm();
                result
            };
            if detach_commit_owner {
                tokio::spawn(commit)
                    .await
                .map_err(|err| Error::other_with_context("put_object_part commit task failed", err))?
            } else {
                commit.await
            }
        }
        .await;

        if !commit_owns_cleanup && result.is_err() {
            if let Some((set, tmp)) = staging_cleanup.armed_target()
                && let Err(err) = set.delete_all(RUSTFS_META_TMP_BUCKET, tmp).await
            {
                warn!(
                    event = EVENT_SET_DISK_MULTIPART,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_SET_DISK,
                    result = "cleanup_failed",
                    tmp_part = %tmp,
                    error = ?err,
                    "failed to cleanup multipart temporary data"
                );
            }
            staging_cleanup.disarm();
        }

        result
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip(self))]
    async fn list_object_parts(
        &self,
        bucket: &str,
        object: &str,
        upload_id: &str,
        part_number_marker: Option<usize>,
        max_parts: usize,
        opts: &ObjectOptions,
    ) -> Result<ListPartsInfo> {
        let missing_dir_policy = if opts.strict_multipart_part_sizes {
            MissingPartDirectoryPolicy::RequireAllDisks
        } else {
            MissingPartDirectoryPolicy::QuorumAbsence
        };
        self.list_object_parts_with_policy(bucket, object, upload_id, (part_number_marker, max_parts), opts, missing_dir_policy)
            .await
    }

    #[tracing::instrument(level = "trace", skip(self))]
    async fn list_multipart_uploads(
        &self,
        bucket: &str,
        prefix: &str,
        key_marker: Option<String>,
        upload_id_marker: Option<String>,
        delimiter: Option<String>,
        max_uploads: usize,
    ) -> Result<ListMultipartsInfo> {
        let bucket_lifecycle_guard = if crate::bucket::utils::is_meta_bucketname(bucket) {
            None
        } else {
            Some(
                metadata_sys::object_store_in(&self.ctx)
                    .await?
                    .acquire_bucket_lifecycle_read_lock(bucket)
                    .await?,
            )
        };
        let expected_incarnation_id = if bucket_lifecycle_guard.is_some() {
            Some(metadata_sys::get_bucket_incarnation_id_in(&self.ctx, bucket).await?)
        } else {
            None
        };
        let result = self
            .list_multipart_uploads_for_incarnation(
                bucket,
                prefix,
                key_marker,
                upload_id_marker,
                delimiter,
                max_uploads,
                expected_incarnation_id,
            )
            .await;

        if bucket_lifecycle_guard.as_ref().is_some_and(|guard| guard.is_lock_lost()) {
            return Err(StorageError::namespace_lock_unavailable("multipart_bucket_generation", bucket, prefix));
        }

        result
    }

    #[tracing::instrument(level = "trace", skip(self))]
    async fn new_multipart_upload(&self, bucket: &str, object: &str, opts: &ObjectOptions) -> Result<MultipartUploadResult> {
        crate::hp_guard!("SetDisks::new_multipart_upload");
        let protect_upload = opts.shard_integrity_write_enabled();
        let storage_class_config = self.storage_class_config_snapshot();
        let mut _object_lock_guard = None;

        if opts.http_preconditions.is_some() {
            if !opts.no_lock {
                _object_lock_guard = Some(
                    self.acquire_write_lock_diag("new_multipart_upload_precondition", bucket, object)
                        .await?,
                );
            }

            if let Some(err) = self.check_write_precondition(bucket, object, opts).await {
                return Err(err);
            }
        }

        let mut disks = self.get_disks_internal().await;

        let mut user_defined = opts.user_defined.clone();
        let requested_ec_block_size = crate::object_api::take_ec_block_size_hint(&mut user_defined);
        strip_native_controls(&mut user_defined);
        rustfs_utils::http::remove_str(&mut user_defined, crate::disk::local::admin_installation::LAYOUT);
        rustfs_utils::http::remove_str(&mut user_defined, crate::disk::local::admin_installation::EPOCH);
        rustfs_utils::http::remove_str(&mut user_defined, SUFFIX_INLINE_DATA);
        rustfs_utils::http::metadata_compat::remove_str(&mut user_defined, crate::object_api::EC_BLOCK_SIZE_INFO_INTERNAL_SUFFIX);
        rustfs_filemeta::shard_integrity::clear_integrity_metadata(&mut user_defined);
        if protect_upload {
            rustfs_utils::http::insert_str(
                &mut user_defined,
                rustfs_filemeta::shard_integrity::SUFFIX_UPLOAD_INTEGRITY,
                "1".to_owned(),
            );
        }
        rustfs_utils::http::remove_str(&mut user_defined, rustfs_utils::http::SUFFIX_PART_CHECKSUMS);
        if !opts.data_movement {
            rustfs_utils::http::remove_str(&mut user_defined, rustfs_utils::http::SUFFIX_DATA_MOVEMENT_UPLOAD);
            rustfs_utils::http::metadata_compat::remove_str(&mut user_defined, crate::object_api::LOGICAL_BODY_REVISION_SUFFIX);
        }
        rustfs_utils::http::metadata_compat::remove_str(
            &mut user_defined,
            crate::object_api::ENCRYPTED_PART_LAYOUT_QUORUM_SUFFIX,
        );
        rustfs_utils::http::metadata_compat::remove_str(
            &mut user_defined,
            crate::object_api::ENCRYPTED_PART_LAYOUT_CANDIDATE_SUFFIX,
        );

        if let Some(ref etag) = opts.preserve_etag {
            user_defined.insert("etag".to_owned(), etag.clone());
        }

        if let Some(sc) = user_defined.get(metadata_keys::STORAGE_CLASS)
            && sc == storageclass::STANDARD
        {
            let _ = user_defined.remove(metadata_keys::STORAGE_CLASS);
        }

        let WriteLayout {
            data_drives,
            parity_drives,
            write_quorum,
        } = resolve_write_layout(
            &storage_class_config,
            self.pool_index,
            disks.len(),
            self.default_parity_count,
            user_defined.get(metadata_keys::STORAGE_CLASS).map(String::as_str),
            opts.max_parity,
        )?;

        let mut fi = FileInfo::new([bucket, object].join("/").as_str(), data_drives, parity_drives);
        if let Some(block_size) = requested_ec_block_size {
            fi.erasure.block_size = block_size;
        }

        if !protect_upload && crate::object_api::ec_read_quantum_write_enabled() {
            let erasure = coding::Erasure::try_new(fi.erasure.data_blocks, fi.erasure.parity_blocks, fi.erasure.block_size)
                .map_err(Error::from)?;
            if let Some(frame_size) =
                crate::object_api::select_ec_read_quantum(fi.erasure.block_size, erasure.data_shards, erasure.shard_size())
                && frame_size != erasure.shard_size()
            {
                crate::object_api::insert_ec_read_quantum(&mut user_defined, frame_size);
            }
        }

        let data_dir = Uuid::new_v4();
        fi.data_dir = Some(data_dir);
        rustfs_utils::http::metadata_compat::remove_str(&mut user_defined, MULTIPART_GENERATED_VERSION_SUFFIX);
        fi.version_id = match &opts.version_id {
            Some(id) => Some(Uuid::parse_str(id)?),
            None if opts.versioned => {
                let id = Uuid::new_v4();
                insert_str(&mut user_defined, MULTIPART_GENERATED_VERSION_SUFFIX, format!("{data_dir}/{id}"));
                Some(id)
            }
            None => None,
        };

        if crate::object_api::legacy_encrypted_range_seek_enabled()
            && !opts.no_lock
            && should_persist_encryption_original_size(&user_defined)
        {
            insert_str(
                &mut user_defined,
                crate::object_api::ENCRYPTED_PART_LAYOUT_CANDIDATE_SUFFIX,
                data_dir.to_string(),
            );
        }

        if (opts.replication_request || opts.data_movement)
            && let Some(cssum) = get_header_map(&user_defined, SUFFIX_REPLICATION_SSEC_CRC)
            && !cssum.is_empty()
        {
            fi.checksum = base64_simd::STANDARD.decode_to_vec(&cssum).ok().map(Bytes::from);
            remove_header_map(&mut user_defined, SUFFIX_REPLICATION_SSEC_CRC);
        }

        if !user_defined.contains_key("content-type") {
            // TODO(backlog): detect content-type from part data when header is missing
        }

        if let Some(sc) = user_defined.get(metadata_keys::STORAGE_CLASS)
            && sc == storageclass::STANDARD
        {
            let _ = user_defined.remove(metadata_keys::STORAGE_CLASS);
        }

        if let Some(checksum) = &opts.want_checksum {
            user_defined.insert(rustfs_rio::RUSTFS_MULTIPART_CHECKSUM.to_string(), checksum.checksum_type.to_string());
            user_defined.insert(
                rustfs_rio::RUSTFS_MULTIPART_CHECKSUM_TYPE.to_string(),
                checksum.checksum_type.obj_type().to_string(),
            );
        }

        user_defined.insert(RUSTFS_MULTIPART_BUCKET_KEY.to_string(), bucket.to_string());
        user_defined.insert(RUSTFS_MULTIPART_OBJECT_KEY.to_string(), object.to_string());
        if let Some(incarnation_id) = opts.expected_bucket_incarnation_id {
            insert_str(&mut user_defined, SUFFIX_BUCKET_INCARNATION_ID, incarnation_id.to_string());
        }

        let mod_time = opts.mod_time.unwrap_or_else(OffsetDateTime::now_utc);
        let allocation = opts.admin_multipart_allocation.unwrap_or_else(Uuid::new_v4);
        let upload_id = runtime_sources::deployment_upload_id(&format!("{}x{}", allocation, mod_time.unix_timestamp_nanos()));
        let upload_path = Self::get_multipart_upload_dir(bucket, object, &upload_id, opts.data_movement);
        let installation = if opts.admin_multipart_allocation.is_some() {
            // Lock order: bucket lifecycle, optional object precondition, then
            // the exact upload lock shared with part writes and cleanup.
            let guard = self
                .admit_admin_installation(bucket, object, &upload_id, opts, &mut disks, &mut user_defined)
                .await?;
            if disks.iter().flatten().count() < write_quorum {
                return Err(Error::ErasureWriteQuorum);
            }
            Some(guard)
        } else {
            None
        };
        let initialize = |initial: &mut FileInfo| {
            initial.metadata = user_defined.clone();
            mark_initial_native_source(initial);
            initial.mod_time = Some(mod_time);
            initial.fresh = true;
        };

        #[cfg(any(test, feature = "test-util"))]
        pause_multipart_commit(bucket, object, MultipartCommitPause::NewUploadBeforeLockLost).await;
        if _object_lock_guard.as_ref().is_some_and(|guard| guard.is_lock_lost()) {
            return Err(StorageError::namespace_lock_unavailable("new_multipart_upload_commit", bucket, object));
        }
        if opts
            .namespace_lock_fence
            .as_ref()
            .is_some_and(NamespaceLockFence::is_lock_lost)
        {
            return Err(StorageError::namespace_lock_unavailable(
                "new_multipart_upload_outer_lock",
                bucket,
                object,
            ));
        }
        ensure_multipart_bucket_lifecycle_lock_held(bucket, object, opts)?;
        fence_commit_on_lock_loss(installation.as_ref(), "admin_multipart_write", &upload_path)?;
        if let Some(guard) = &installation {
            initialize(&mut fi);
            if let Some(preparation) = &opts.admin_multipart_preparation {
                // No installation or slot admission precedes the durable
                // session's adoption of this complete native descriptor.
                let initial = serde_json::to_string(&fi).map_err(Error::other)?;
                preparation.set(initial).map_err(|_| Error::CorruptedBackend)?;
            } else {
                self.prepare_admin_installation(bucket, &upload_path, &disks, &fi, guard)
                    .await?;
            }
        } else {
            let parts_metadata = vec![fi.clone(); disks.len()];
            let (shuffle_disks, mut parts_metadatas) = Self::shuffle_disks_and_parts_metadata(&disks, &parts_metadata, &fi);
            parts_metadatas.iter_mut().for_each(initialize);
            Self::write_unique_file_info(
                &shuffle_disks,
                bucket,
                RUSTFS_META_MULTIPART_BUCKET,
                upload_path.as_str(),
                &parts_metadatas,
                write_quorum,
            )
            .await
            .map_err(|e| to_object_err(e.into(), vec![bucket, object]))?;
        }
        fence_commit_on_lock_loss(installation.as_ref(), "admin_multipart_written", &upload_path)?;
        #[cfg(test)]
        {
            observe_multipart_commit(bucket, object, MultipartCommitPause::NewUploadBeforeLockLost);
            observe_new_multipart_upload_commit(bucket, object);
        }

        // evalDisks

        let version_id = opts.versioned.then(|| {
            fi.version_id.map(|version_id| {
                if version_id.is_nil() {
                    "null".to_owned()
                } else {
                    version_id.to_string()
                }
            })
        });
        Ok(MultipartUploadResult {
            upload_id,
            version_id: version_id.flatten(),
            checksum_algo: user_defined.get(rustfs_rio::RUSTFS_MULTIPART_CHECKSUM).cloned(),
            checksum_type: user_defined.get(rustfs_rio::RUSTFS_MULTIPART_CHECKSUM_TYPE).cloned(),
            effective_ec_block_size: Some(
                u64::try_from(fi.erasure.block_size).map_err(|_| Error::other("invalid EC block size"))?,
            ),
        })
    }

    #[tracing::instrument(level = "trace", skip(self))]
    async fn get_multipart_info(
        &self,
        bucket: &str,
        object: &str,
        upload_id: &str,
        opts: &ObjectOptions,
    ) -> Result<MultipartInfo> {
        self.read_multipart_info::<false>(bucket, object, upload_id, opts)
            .await
            .map(|(info, _)| info)
    }

    #[tracing::instrument(level = "trace", skip(self))]
    async fn abort_multipart_upload(&self, bucket: &str, object: &str, upload_id: &str, opts: &ObjectOptions) -> Result<()> {
        self.abort_multipart_upload_with_store(bucket, object, upload_id, opts, None)
            .await
    }

    #[tracing::instrument(level = "trace", skip(self))]
    async fn complete_multipart_upload(
        self: Arc<Self>,
        bucket: &str,
        object: &str,
        upload_id: &str,
        uploaded_parts: Vec<CompletePart>,
        opts: &ObjectOptions,
    ) -> Result<ObjectInfo> {
        self.complete_multipart_upload_with_store(bucket, object, upload_id, uploaded_parts, opts, None)
            .await
    }
}

impl SetDisks {
    pub(crate) async fn abort_multipart_upload_with_store(
        &self,
        bucket: &str,
        object: &str,
        upload_id: &str,
        opts: &ObjectOptions,
        routing_store: Option<&crate::store::ECStore>,
    ) -> Result<()> {
        let _upload_guard = self
            .acquire_multipart_upload_write_lock("abort_multipart_upload", bucket, object, upload_id, opts)
            .await?;
        // A failed completion can consume staging metadata on some disks.
        // Identify the upload with read quorum; deletion below still requires
        // its full write quorum and the upload's incarnation/lifecycle fences.
        let upload_id_path = Self::validated_multipart_upload_path(bucket, object, upload_id, opts.data_movement)?;
        let quorum_abort = allow_quorum_abort(opts);
        let fi = match self
            .check_multipart_upload_path_exists(bucket, object, upload_id, &upload_id_path, MultipartMetadataQuorum::Read, true)
            .await
        {
            Ok((fi, _)) => fi,
            Err(err)
                if quorum_abort
                    && matches!(
                        err,
                        Error::ErasureWriteQuorum
                            | Error::ErasureReadQuorum
                            | Error::InsufficientWriteQuorum(..)
                            | Error::InsufficientReadQuorum(..)
                    ) =>
            {
                self.read_quorum_abort_fallback_fileinfo(bucket, object, upload_id, &upload_id_path)
                    .await?
            }
            Err(err) => return Err(err),
        };
        ensure_data_movement_upload_access(&fi, bucket, object, upload_id, opts)?;
        ensure_multipart_bucket_incarnation(&self.ctx, &fi, bucket, object, upload_id, opts.expected_bucket_incarnation_id)
            .await?;
        ensure_multipart_bucket_lifecycle_lock_held(bucket, object, opts)?;
        if let Some(authorization) = &opts.multipart_abort_authorization {
            let owner = recorded_multipart_owner(&fi.metadata, bucket, object);
            authorization.authorize(owner.as_ref())?;
        }
        if let Some(store) = routing_store
            && store.is_pool_rebalancing(self.pool_index).await
        {
            return Err(Error::SlowDown);
        }
        let disks = self.get_disks_internal().await;
        let write_quorum = fi.write_quorum(self.default_write_quorum());
        let cleanup = match prepare_source_cleanup(
            &disks,
            self.cohort_disk_ids()?,
            bucket,
            object,
            &upload_id_path,
            recognized_native_source_controls(&fi)?,
            &self.multipart_proof_verification_context(),
        )
        .await
        {
            Ok(cleanup) => Some(cleanup),
            Err(DiskError::ErasureWriteQuorum) if quorum_abort => None,
            Err(err) => return Err(err.into()),
        };
        fence_commit_on_lock_loss(_upload_guard.as_ref(), "abort_multipart_upload_commit", &upload_id_path)?;
        ensure_data_movement_upload_access(&fi, bucket, object, upload_id, opts)?;
        ensure_multipart_bucket_incarnation(&self.ctx, &fi, bucket, object, upload_id, opts.expected_bucket_incarnation_id)
            .await?;
        ensure_multipart_bucket_lifecycle_lock_held(bucket, object, opts)?;
        // Keep the native committed certificate outside the upload directory.
        // Admin retries must still recognize this abort if the process exits
        // between removal of the last authoritative root and its HTTP reply.
        if contains_key_str(&fi.metadata, crate::disk::local::admin_installation::LAYOUT) {
            Self::persist_committed_aborted_record(&disks, &upload_id_path, write_quorum).await?;
            fence_commit_on_lock_loss(_upload_guard.as_ref(), "admin_multipart_abort_commit", &upload_id_path)?;
            ensure_multipart_bucket_lifecycle_lock_held(bucket, object, opts)?;
        }
        let result = match cleanup {
            Some(cleanup) => {
                match self
                    .delete_multipart_source_with_authority(&disks, (bucket, object, &upload_id_path), cleanup, write_quorum)
                    .await
                {
                    Ok(outcome) => {
                        if !outcome.all_disks_clean {
                            // Persist committed abort evidence across the surviving write-quorum
                            // disks so the abort remains recognizable as terminal if one of the
                            // aborted disks later fails while the offline/unreachable disk rejoins.
                            Self::persist_committed_aborted_record(&disks, &upload_id_path, write_quorum).await
                        } else {
                            Ok(())
                        }
                    }
                    Err(err) if quorum_abort && matches!(err, Error::ErasureWriteQuorum | Error::InsufficientWriteQuorum(..)) => {
                        Self::write_aborted_marker_and_sweep_parts(&disks, &upload_id_path, write_quorum).await
                    }
                    Err(err) => Err(err),
                }
            }
            None => Self::write_aborted_marker_and_sweep_parts(&disks, &upload_id_path, write_quorum).await,
        };
        if result.is_ok() {
            remove_capped_multipart_staging_semaphore(&upload_id_path);
            release_multipart_staging_upload(&self.ctx, bucket, &upload_id_path);
            #[cfg(any(test, feature = "test-util"))]
            pause_multipart_commit(bucket, object, MultipartCommitPause::AbortAfterDelete).await;
        }
        result
    }

    pub(crate) async fn complete_multipart_upload_with_store(
        self: Arc<Self>,
        bucket: &str,
        object: &str,
        upload_id: &str,
        uploaded_parts: Vec<CompletePart>,
        opts: &ObjectOptions,
        routing: Option<(&crate::store::ECStore, bool)>,
    ) -> Result<ObjectInfo> {
        crate::hp_guard!("SetDisks::complete_multipart_upload");
        let multipool_store = routing.and_then(|(store, uses_multipool_commit)| uses_multipool_commit.then_some(store));
        let write_context = WriteCommitContext::from_options(opts, bucket, object, false)?;
        self.invalidate_get_object_metadata_cache(bucket, object).await;

        let upload_id_path = Self::validated_multipart_upload_path(bucket, object, upload_id, opts.data_movement)?;
        let range_seek_rollout_enabled =
            crate::object_api::legacy_encrypted_range_seek_enabled() && write_context.acquires_namespace();
        let mut object_lock_guard = None;
        let mut store_object_guards: Option<Arc<[crate::store::ObjectLockDiagGuard]>> = None;
        let has_lost_store_lock =
            |guards: &[crate::store::ObjectLockDiagGuard]| guards.iter().any(crate::store::ObjectLockDiagGuard::is_lock_lost);
        let mut decommission_capacity_guard = None;

        // Lock order: lifecycle -> metadata transaction -> object namespace -> upload.
        // Capture the metadata-transaction snapshot before taking any object write
        // lock so reservation::begin reuses it without acquiring new_ns_lock(bucket, bucket).
        let commit_snapshot_opts;
        let opts = if write_context.acquires_namespace() && metadata_sys::needs_commit_metadata_snapshot(&self.ctx, bucket, opts)
        {
            commit_snapshot_opts = metadata_sys::capture_commit_metadata_snapshot_for_options_in(
                &self.ctx,
                bucket,
                opts.expected_bucket_incarnation_id,
                opts.clone(),
            )
            .await?;
            &commit_snapshot_opts
        } else {
            opts
        };

        // Conditional publication requires namespace locking. Ordinary writes retain
        // the selected set's namespace when deployment-wide locking is disabled.
        let multipool_locks =
            multipool_store.filter(|_| opts.http_preconditions.is_some() || !self.ctx.lock_manager().is_disabled());
        let target_covered = if let Some(store) = multipool_locks.or(opts.decommission_capacity_admission.as_deref()) {
            #[cfg(test)]
            {
                crate::core::pools::notify_decommission_external_object_commit_phase_started(store.id);
                crate::core::pools::wait_for_decommission_external_object_commit_phase_release(store.id).await;
            }
            if multipool_locks.is_some() {
                #[cfg(test)]
                if opts.http_preconditions.is_some() {
                    pause_multipart_commit(bucket, object, MultipartCommitPause::BeforeConditionalNamespace).await;
                }
                store_object_guards = Some(
                    store
                        .acquire_physical_object_write_locks(
                            "complete_multipart_upload_commit",
                            bucket,
                            object,
                            write_context.borrowed_write_guards(bucket, object),
                        )
                        .boxed()
                        .await?
                        .into(),
                );
                true
            } else if write_context.acquires_namespace() {
                let guard = store.acquire_external_commit_namespace(bucket, object, &self).await?;
                store_object_guards = Some(Arc::new([guard]));
                true
            } else {
                false
            }
        } else {
            false
        };
        if write_context.acquires_namespace() && !target_covered {
            object_lock_guard = Some(
                self.acquire_write_lock_diag("complete_multipart_upload_commit", bucket, object)
                    .await?,
            );
        }
        let order_single_pool = routing.is_none()
            && Self::orders_single_pool_versions(bucket, opts, &write_context)
            && !opts.is_inbound_multipart_replica();
        let mut conditional_local_head = None;
        let conditional_current = match multipool_store {
            Some(store) if opts.http_preconditions.is_some() => store.read_current_for_put(bucket, object, opts).boxed().await?,
            Some(_) => None,
            None if order_single_pool && opts.http_preconditions.is_some() => {
                conditional_local_head = Some(self.single_pool_put_predecessor(bucket, object, opts, None).boxed().await?);
                None
            }
            None => {
                if opts.http_preconditions.is_some()
                    && let Some(err) = self.check_write_precondition(bucket, object, opts).await
                {
                    return Err(err);
                }
                None
            }
        };
        let mut upload_guard = self
            .acquire_multipart_upload_write_lock("complete_multipart_upload_commit", bucket, object, upload_id, opts)
            .await?;

        let expected_restore_operation_id = restore_commit_operation_id_from_metadata(&opts.user_defined)?;
        if opts.restore_copyback
            && !crate::bucket::utils::is_meta_bucketname(bucket)
            && opts
                .object_lock_config_snapshot
                .as_deref()
                .is_none_or(|snapshot| matches!(snapshot.state(), ObjectLockConfigState::Fabricated))
        {
            return Err(Error::other("multipart restore requires an authoritative Object Lock snapshot"));
        }
        let rebalancing = match routing {
            Some((store, _)) => store.is_pool_rebalancing(self.pool_index).await,
            None => false,
        };
        // A guarded source can establish ownership or an already-published replay,
        // but must not recover staging or publish a new object.
        let source = if rebalancing {
            self.check_multipart_upload_path_exists(
                bucket,
                object,
                upload_id,
                &upload_id_path,
                MultipartMetadataQuorum::BindingRead,
                true,
            )
            .await
        } else {
            self.check_upload_id_exists_with_opts(bucket, object, upload_id, true, opts)
                .await
        };
        let (mut fi, mut files_metas) = match source {
            Ok(found) => found,
            Err(err)
                if crate::error::is_err_invalid_upload_id(&err)
                    || matches!(err, Error::ErasureReadQuorum | Error::ErasureWriteQuorum) =>
            {
                match box_set_disk_multipart_future(|| {
                    self.replay_completed_multipart_upload(bucket, object, upload_id, &uploaded_parts, None, opts)
                })
                .await
                {
                    Ok(Some(existing)) => {
                        if !rebalancing {
                            self.reclaim_replayed_multipart_staging(bucket, object, upload_id, &upload_id_path)
                                .await;
                        }
                        return Ok(existing);
                    }
                    Ok(None) | Err(StorageError::InsufficientWriteQuorum(..)) => {}
                    Err(replay_error) => return Err(replay_error),
                }
                if rebalancing || !orphan_multipart_upload_id_is_canonical(upload_id) {
                    return Err(err);
                }
                let disks = self.get_disks_internal().await;
                if opts.data_movement
                    && Self::has_multipart_aborted_marker(&disks, &upload_id_path, min_multipart_write_quorum(disks.len())).await
                {
                    return Err(StorageError::InvalidUploadID(bucket.to_owned(), object.to_owned(), upload_id.to_owned()));
                }
                // An interrupted legacy marker upgrade can split the normal
                // source quorum before it selects a FileInfo. Resume its exact
                // source CAS here; native recovery states are not upgraded.
                let recovery = match upgrade_legacy_source(
                    &disks,
                    bucket,
                    object,
                    &upload_id_path,
                    &self.multipart_proof_verification_context(),
                )
                .await
                {
                    Ok(()) => SourceRecovery::Active,
                    Err(DiskError::FileCorrupt) => return Err(StorageError::FileCorrupt),
                    Err(_) => {
                        let storage_class_config = self.storage_class_config_snapshot();
                        let WriteLayout {
                            data_drives,
                            parity_drives,
                            ..
                        } = resolve_write_layout(
                            &storage_class_config,
                            self.pool_index,
                            disks.len(),
                            self.default_parity_count,
                            opts.user_defined
                                .get(metadata_keys::STORAGE_CLASS)
                                .filter(|sc| sc.as_str() != storageclass::STANDARD)
                                .map(String::as_str),
                            opts.max_parity,
                        )?;
                        let template = FileInfo::new([bucket, object].join("/").as_str(), data_drives, parity_drives);
                        let fallback_geometry = SourceGeometry {
                            data_blocks: template.erasure.data_blocks,
                            parity_blocks: template.erasure.parity_blocks,
                            block_size: template.erasure.block_size,
                            distribution: template.erasure.distribution,
                        };
                        let authority = self.multipart_proof_verification_context();
                        box_set_disk_multipart_future(|| {
                            recover_source(&disks, &fallback_geometry, (bucket, object, &upload_id_path), None, &authority, None)
                        })
                        .await?
                    }
                };
                match recovery {
                    SourceRecovery::Terminal => {
                        self.reclaim_replayed_multipart_staging(bucket, object, upload_id, &upload_id_path)
                            .await;
                        return Err(StorageError::InvalidUploadID(bucket.to_owned(), object.to_owned(), upload_id.to_owned()));
                    }
                    SourceRecovery::Missing => {
                        return match self
                            .check_multipart_upload_path_exists(
                                bucket,
                                object,
                                upload_id,
                                &upload_id_path,
                                MultipartMetadataQuorum::Read,
                                true,
                            )
                            .await
                        {
                            Ok(_) => Err(Error::ErasureWriteQuorum),
                            Err(recovery_error) if !crate::error::is_err_invalid_upload_id(&recovery_error) => {
                                Err(recovery_error)
                            }
                            Err(_) => {
                                Err(StorageError::InvalidUploadID(bucket.to_owned(), object.to_owned(), upload_id.to_owned()))
                            }
                        };
                    }
                    SourceRecovery::Active | SourceRecovery::Activated => {
                        // Recovery does not authorize publication. Repeat the
                        // ordinary source quorum, access, incarnation and part
                        // validation under the original object/upload guards.
                        self.check_upload_id_exists_with_opts(bucket, object, upload_id, true, opts)
                            .await?
                    }
                }
            }
            Err(err) => return Err(err),
        };
        ensure_data_movement_upload_access(&fi, bucket, object, upload_id, opts)?;
        ensure_multipart_bucket_incarnation(&self.ctx, &fi, bucket, object, upload_id, opts.expected_bucket_incarnation_id)
            .await?;
        ensure_multipart_bucket_lifecycle_lock_held(bucket, object, opts)?;
        // Recovery can restore a source after the request's metadata preflight
        // missed it. Reauthorize that exact source before checksum comparison or
        // publication while retaining the original object/upload locks.
        if let Some(authorization) = &opts.multipart_completion_authorization {
            authorization.authorize(&fi.metadata).await?;
        }
        if !initial_multipart_source_observations(&fi, &files_metas)
            && let Some(completed) = box_set_disk_multipart_future(|| {
                self.replay_completed_multipart_upload(bucket, object, upload_id, &uploaded_parts, Some(&fi), opts)
            })
            .await?
        {
            if !rebalancing {
                self.reclaim_replayed_multipart_staging(bucket, object, upload_id, &upload_id_path)
                    .await;
            }
            return Ok(completed);
        }
        if rebalancing {
            return Err(Error::SlowDown);
        }
        let mut needs_upgrade = !native_source_protocol(&fi)?;
        for source in &files_metas {
            if file_info_is_valid_for_metadata(source) && !native_source_protocol(source)? {
                needs_upgrade = true;
            }
        }
        if needs_upgrade {
            let disks = self.get_disks_internal().await;
            upgrade_legacy_source(&disks, bucket, object, &upload_id_path, &self.multipart_proof_verification_context()).await?;
            (fi, files_metas) = self
                .check_upload_id_exists_with_opts(bucket, object, upload_id, true, opts)
                .await?;
            ensure_data_movement_upload_access(&fi, bucket, object, upload_id, opts)?;
            ensure_multipart_bucket_incarnation(&self.ctx, &fi, bucket, object, upload_id, opts.expected_bucket_incarnation_id)
                .await?;
            ensure_multipart_bucket_lifecycle_lock_held(bucket, object, opts)?;
        }
        let source_attempt = opts.admin_publication_id.unwrap_or_else(Uuid::new_v4);
        let mut source_condition = capture_source_condition(bucket, object, &upload_id_path, &fi, source_attempt)?;
        // A marker copied from a prior object cannot establish how this upload's version was assigned.
        let generated_version = get_consistent_str(&fi.metadata, MULTIPART_GENERATED_VERSION_SUFFIX).and_then(|marker| {
            source_condition
                .lineage
                .original_version_id
                .filter(|id| marker == format!("{}/{id}", source_condition.lineage.original_data_dir))
        });
        let preserved_encrypted_etag = preserves_staged_encrypted_etag_proof(&fi, opts, expected_restore_operation_id);
        let upload_data_dir = source_condition.lineage.original_data_dir.to_string();
        // The source generation remains in the captured precondition. Its
        // ACTIVE/recovery controls are not final user-object metadata.
        strip_native_controls(&mut fi.metadata);
        // The request layer computes replication admission immediately before
        // completion. Apply that metadata only after the staged upload and its
        // bucket incarnation are validated, while the object/upload commit
        // locks are still held, so generation, PENDING targets, and the final
        // object become visible as one commit.
        if let Some(eval_metadata) = &opts.eval_metadata {
            for suffix in [
                rustfs_utils::http::SUFFIX_REPLICATION_GENERATION,
                rustfs_utils::http::SUFFIX_REPLICATION_TIMESTAMP,
                rustfs_utils::http::SUFFIX_REPLICATION_STATUS,
            ] {
                rustfs_utils::http::remove_str(&mut fi.metadata, suffix);
            }
            // A source-side completion creates a new local object identity;
            // replica bookkeeping carried by an internal/legacy staged upload
            // belongs to the source object and must not survive. Authorized
            // inbound replication owns these fields and remains exempt. Older
            // and heterogeneous replication clients can send an authorized
            // REPLICA status on Complete without repeating the source-request
            // marker, so either authenticated parser result is sufficient.
            if !opts.is_inbound_multipart_replica() {
                fi.metadata
                    .retain(|key, _| !key.eq_ignore_ascii_case(metadata_keys::REPLICATION_STATUS));
                for suffix in [
                    rustfs_utils::http::SUFFIX_REPLICA_STATUS,
                    rustfs_utils::http::SUFFIX_REPLICA_TIMESTAMP,
                ] {
                    rustfs_utils::http::remove_str(&mut fi.metadata, suffix);
                }
            }
            for (key, value) in eval_metadata {
                fi.metadata.insert(key.clone(), value.clone());
            }
            fi.replication_state_internal = rustfs_filemeta::get_internal_replication_state(&fi.metadata);
        }
        let has_layout_candidate = range_seek_rollout_enabled
            && fi
                .data_dir
                .filter(|data_dir| !data_dir.is_nil())
                .map(|data_dir| data_dir.to_string())
                .is_some_and(|token| {
                    crate::object_api::has_encrypted_part_layout_marker(
                        &fi.metadata,
                        crate::object_api::ENCRYPTED_PART_LAYOUT_CANDIDATE_SUFFIX,
                        &token,
                    )
                });
        let quorum_validated_layout_token = if has_layout_candidate {
            fi.data_dir
                .filter(|data_dir| !data_dir.is_nil())
                .map(|data_dir| data_dir.to_string())
                .filter(|token| {
                    crate::object_api::has_encrypted_part_layout_marker(
                        &fi.metadata,
                        crate::object_api::ENCRYPTED_PART_LAYOUT_CANDIDATE_SUFFIX,
                        token,
                    )
                })
        } else {
            None
        };
        rustfs_utils::http::metadata_compat::remove_str(
            &mut fi.metadata,
            crate::object_api::ENCRYPTED_PART_LAYOUT_CANDIDATE_SUFFIX,
        );
        rustfs_utils::http::metadata_compat::remove_str(&mut fi.metadata, crate::object_api::ENCRYPTED_PART_LAYOUT_QUORUM_SUFFIX);
        // Pending copy-back keeps its recovery identity until finalization.
        if expected_restore_operation_id.is_some()
            && !fi
                .metadata
                .get(metadata_keys::RESTORE)
                .and_then(|value| rustfs_filemeta::parse_restore_obj_status(value).ok())
                .is_some_and(|status| status.is_restore_in_progress == Some(true))
        {
            rustfs_utils::http::metadata_compat::remove_str(&mut fi.metadata, SUFFIX_RESTORE_OPERATION_ID);
            rustfs_utils::http::metadata_compat::remove_str(&mut fi.metadata, SUFFIX_RESTORE_WORKER_LOCK);
        }
        // A versioned create stages a concrete version unless the request
        // named the null version (`versionId=null`), whose nil id reads back
        // as absent. Authorized inbound replication uses that to land the
        // source's null version, so its completion keeps the null version,
        // exactly like the single-PUT path (rustfs/rustfs#8747). Any other
        // completion in a versioned bucket gets a concrete version.
        let replicated_null_version =
            fi.version_id.is_none_or(|version_id| version_id.is_nil()) && opts.is_inbound_multipart_replica();
        if opts.restore_copyback {
            require_multipart_restore_target(opts, fi.version_id)?;
        } else if opts.versioned && replicated_null_version {
            fi.version_id = Some(Uuid::nil());
        } else if opts.versioned {
            fi.version_id = Some(match fi.version_id.filter(|version_id| !version_id.is_nil()) {
                Some(version) => version,
                None if opts.data_movement => Uuid::new_v4(),
                // Legacy uploads did not always stage a concrete version UUID.
                // Their random source directory is stable across retries, so a
                // minority publication cannot strand a different ghost version.
                None => fi
                    .data_dir
                    .filter(|directory| !directory.is_nil())
                    .ok_or(DiskError::FileCorrupt)?,
            });
        } else {
            fi.version_id = None;
        }
        let predecessors = match multipool_store {
            Some(store) => {
                let current = if opts.http_preconditions.is_some() {
                    conditional_current
                } else {
                    // An unconditional replay returns before it needs the current head.
                    store.read_current_for_put(bucket, object, opts).boxed().await?
                };
                // A version already visible under this UUID is an overwrite, even
                // if Create generated it. Legacy uploads can also name a historical version.
                let target = fi.version_id.unwrap_or_default();
                let matches_head = current.as_ref().is_some_and(|info| info.version_id == Some(target));
                let replaced = (matches_head || Some(target) != generated_version).then_some(target);
                Some(
                    store
                        .resolve_put_predecessors(bucket, object, opts, current, replaced)
                        .boxed()
                        .await?,
                )
            }
            None => None,
        };
        let write_quorum = fi.write_quorum(self.default_write_quorum());
        let read_quorum = fi.read_quorum(self.default_read_quorum());

        // Release the registry guard before recovery and cleanup read it again:
        // a queued topology writer would otherwise deadlock those nested reads.
        let disks = self.get_disks_internal().await;
        bind_multipart_proof_snapshot(&disks, &self.multipart_proof_verification_context())?;

        let part_path = format!("{}/{}/", upload_id_path, fi.data_dir.unwrap_or(Uuid::nil()));
        let part_numbers = uploaded_parts.iter().map(|v| v.part_num).collect::<Vec<usize>>();

        self.recover_part_transactions(&part_path, read_quorum, write_quorum)
            .await
            .map_err(|err| to_object_err(err.into(), vec![bucket, object]))?;

        let object_parts = Self::read_parts(&disks, &part_path, &part_numbers, read_quorum)
            .await
            .map_err(|err| to_object_err(err.into(), vec![bucket, object]))?;

        if object_parts.len() != uploaded_parts.len() {
            return Err(Error::other("part result number err"));
        }

        if let Some(limit) = multipart_size_limit_from_metadata(&fi.metadata)? {
            let mut total = 0_u64;
            for part in &object_parts {
                if part.error.is_some() {
                    return Err(Error::PartMissingOrCorrupt);
                }
                let part_size = u64::try_from(part.actual_size).map_err(|_| Error::PartMissingOrCorrupt)?;
                total = total.checked_add(part_size).ok_or_else(|| {
                    Error::InvalidArgument(
                        "multipart upload".to_string(),
                        SUFFIX_MAX_TOTAL_OBJECT_SIZE.to_string(),
                        "logical size overflow".to_string(),
                    )
                })?;
            }
            if total > limit {
                return Err(Error::EntityTooLarge(total, limit));
            }
            rustfs_utils::http::metadata_compat::remove_str(&mut fi.metadata, SUFFIX_MAX_TOTAL_OBJECT_SIZE);
        }
        // The upload's pinned ETag algorithm is upload state, not object metadata.
        rustfs_utils::http::metadata_compat::remove_str(&mut fi.metadata, rustfs_utils::http::SUFFIX_ETAG_ALGORITHM);

        let mut checksum_type = rustfs_rio::ChecksumType::NONE;

        if let Some(cs) = fi.metadata.get(rustfs_rio::RUSTFS_MULTIPART_CHECKSUM) {
            let Some(ct) = fi.metadata.get(rustfs_rio::RUSTFS_MULTIPART_CHECKSUM_TYPE) else {
                return Err(Error::other("checksum type not found"));
            };

            checksum_type = rustfs_rio::ChecksumType::from_string_with_obj_type(cs, ct);
            if let Some(want) = opts.want_checksum.as_ref()
                && (want.checksum_type.base() != checksum_type.base()
                    || (want.checksum_type.is(rustfs_rio::ChecksumType::FULL_OBJECT) && !checksum_type.full_object_requested()))
            {
                debug!(
                    target: "rustfs_ecstore::set_disk",
                    event = EVENT_SET_DISK_MULTIPART,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_SET_DISK,
                    result = "checksum_type_mismatch",
                    op = "complete_multipart_upload",
                    bucket = %bucket,
                    object = %object,
                    upload_id = %upload_id,
                    want = %want.checksum_type,
                    got = %checksum_type,
                    "Set disk multipart completion checksum algorithm mismatch"
                );
                return Err(Error::other(rustfs_rio::ChecksumMismatch {
                    want: want.checksum_type.to_string(),
                    got: checksum_type.to_string(),
                }));
            }
        }
        require_composite_part_checksums(checksum_type, &uploaded_parts)?;

        for (i, part) in object_parts.iter().enumerate() {
            if let Some(err) = &part.error {
                let mapped_err = complete_multipart_part_error(uploaded_parts[i].part_num, err, bucket, object);
                let result = complete_multipart_part_error_result(&mapped_err);
                if matches!(mapped_err, Error::InvalidPart(_, _, _)) {
                    debug!(
                        target: "rustfs_ecstore::set_disk",
                        event = EVENT_SET_DISK_MULTIPART,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_SET_DISK,
                        op = "complete_multipart_upload",
                        result = result,
                        bucket = %bucket,
                        object = %object,
                        upload_id = %upload_id,
                        uploaded_part_num = uploaded_parts[i].part_num,
                        observed_part_num = part.number,
                        read_quorum = read_quorum,
                        write_quorum = write_quorum,
                        error = %err,
                        "Set disk multipart part missing"
                    );
                } else {
                    warn!(
                        target: "rustfs_ecstore::set_disk",
                        event = EVENT_SET_DISK_MULTIPART,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_SET_DISK,
                        op = "complete_multipart_upload",
                        result = result,
                        bucket = %bucket,
                        object = %object,
                        upload_id = %upload_id,
                        uploaded_part_num = uploaded_parts[i].part_num,
                        observed_part_num = part.number,
                        read_quorum = read_quorum,
                        write_quorum = write_quorum,
                        error = %err,
                        "Set disk multipart part resolution failed"
                    );
                }
                return Err(mapped_err);
            }

            if uploaded_parts[i].part_num != part.number {
                error!(
                    "complete_multipart_upload part_id err part_id != part_num {} != {}",
                    uploaded_parts[i].part_num, part.number
                );
                return Err(Error::InvalidPart(uploaded_parts[i].part_num, bucket.to_owned(), object.to_owned()));
            }
        }

        let (shuffle_disks, mut parts_metadatas) = Self::shuffle_disks_and_parts_metadata_by_index(&disks, &files_metas, &fi);

        let staged_part_numbers = prepare_complete_multipart_parts(&mut fi, object_parts);

        let quota_context = reservation::begin(&self.ctx, bucket, object, opts, self.pool_index, self.set_index).await?;
        let quota_mutation_fence = quota_context.is_enforced() || opts.quota_admission.is_some();
        let preserve_replication_ciphertext = opts.replication_request
            && contains_key_str(&fi.metadata, rustfs_utils::http::SUFFIX_REPLICATION_PRESERVE_CIPHERTEXT);
        if quota_context.is_enforced() && preserve_replication_ciphertext {
            return Err(Error::PartMissingOrCorrupt);
        }
        let transformed_object = fi.is_compressed() || should_persist_encryption_original_size(&fi.metadata);
        let data_movement_actual_size = if opts.data_movement {
            rustfs_utils::http::get_consistent_str(&opts.user_defined, SUFFIX_ACTUAL_SIZE)
                .map(|value| {
                    value
                        .parse::<i64>()
                        .ok()
                        .filter(|value| *value >= 0)
                        .ok_or(Error::PartMissingOrCorrupt)
                })
                .transpose()?
        } else {
            None
        };
        let data_movement_actual_size_u64 = data_movement_actual_size
            .map(u64::try_from)
            .transpose()
            .map_err(|_| Error::PartMissingOrCorrupt)?;

        let mut object_size: usize = 0;
        let mut object_actual_size: i64 = 0;

        let mut checksum_combined = bytes::BytesMut::new();
        let mut checksum = rustfs_rio::Checksum {
            checksum_type,
            ..Default::default()
        };

        for (i, (p, ext_part)) in uploaded_parts.iter().zip(fi.parts.iter_mut()).enumerate() {
            debug!(
                target:"rustfs_ecstore::set_disk",
                event = EVENT_SET_DISK_MULTIPART,
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_SET_DISK,
                part_number = p.part_num,
                part_size = ext_part.size,
                part_actual_size = ext_part.actual_size,
                state = "part_validated",
                "Set disk multipart part validated"
            );

            let client_etag = p.etag.as_deref().map(|etag| etag.trim_matches('"'));
            let stored_etag = Some(ext_part.etag.trim_matches('"'));
            if client_etag != stored_etag {
                error!(
                    "complete_multipart_upload etag err client={:?}, stored={:?}, part_id={}, bucket={}, object={}",
                    p.etag, ext_part.etag, p.part_num, bucket, object
                );
                return Err(Error::InvalidPart(p.part_num, ext_part.etag.clone(), p.etag.clone().unwrap_or_default()));
            }

            // TODO(backlog): integrate encryption verification during complete multipart

            if (i < uploaded_parts.len() - 1)
                && !(opts.data_movement && ext_part.actual_size < 0)
                && !is_min_allowed_part_size(ext_part.actual_size)
            {
                error!(
                    "complete_multipart_upload part size too small: part {} size {} is less than minimum {}",
                    p.part_num,
                    ext_part.actual_size,
                    GLOBAL_MIN_PART_SIZE.as_u64()
                );
                return Err(Error::EntityTooSmall(
                    p.part_num,
                    ext_part.actual_size,
                    GLOBAL_MIN_PART_SIZE.as_u64() as i64,
                ));
            }

            if checksum_type.is_set() {
                let Some(crc) = ext_part
                    .checksums
                    .as_ref()
                    .and_then(|f| f.get(checksum_type.to_string().as_str()))
                    .cloned()
                else {
                    error!(
                        "complete_multipart_upload fi.checksum not found type={checksum_type}, part_id={}, bucket={}, object={}",
                        p.part_num, bucket, object
                    );
                    return Err(Error::InvalidPart(p.part_num, ext_part.etag.clone(), p.etag.clone().unwrap_or_default()));
                };

                let Some(part_crc) = complete_part_checksum(p, checksum_type) else {
                    error!(
                        "complete_multipart_upload checksum type={checksum_type}, part_id={}, bucket={}, object={}",
                        p.part_num, bucket, object
                    );
                    return Err(Error::InvalidPart(p.part_num, ext_part.etag.clone(), p.etag.clone().unwrap_or_default()));
                };

                if let Some(part_crc) = part_crc
                    && part_crc != crc
                {
                    error!("complete_multipart_upload checksum_type={checksum_type:?}, part_crc={part_crc:?}, crc={crc:?}");
                    error!(
                        "complete_multipart_upload checksum mismatch part_id={}, bucket={}, object={}",
                        p.part_num, bucket, object
                    );
                    return Err(Error::InvalidPart(p.part_num, ext_part.etag.clone(), p.etag.clone().unwrap_or_default()));
                }

                let Some(cs) = rustfs_rio::Checksum::new_with_type(checksum_type, &crc) else {
                    error!(
                        "complete_multipart_upload checksum new_with_type failed part_id={}, bucket={}, object={}",
                        p.part_num, bucket, object
                    );
                    return Err(Error::InvalidPart(p.part_num, ext_part.etag.clone(), p.etag.clone().unwrap_or_default()));
                };

                if !cs.valid() {
                    error!(
                        "complete_multipart_upload checksum valid failed part_id={}, bucket={}, object={}",
                        p.part_num, bucket, object
                    );
                    return Err(Error::InvalidPart(p.part_num, ext_part.etag.clone(), p.etag.clone().unwrap_or_default()));
                }

                if checksum_type.full_object_requested()
                    && let Err(err) = checksum.add_part(&cs, ext_part.actual_size)
                {
                    error!(
                        "complete_multipart_upload checksum add_part failed part_id={}, bucket={}, object={}, err={}",
                        p.part_num, bucket, object, err
                    );
                    return Err(Error::InvalidPart(p.part_num, ext_part.etag.clone(), p.etag.clone().unwrap_or_default()));
                }

                checksum_combined.extend_from_slice(cs.raw.as_slice());
            }

            object_size = object_size.checked_add(ext_part.size).ok_or(Error::PartMissingOrCorrupt)?;
            let unknown_actual_size_allowed = opts.data_movement && transformed_object && data_movement_actual_size.is_some()
                || opts.replication_request && !quota_context.is_enforced();
            if ext_part.actual_size < 0 && !unknown_actual_size_allowed {
                return Err(Error::PartMissingOrCorrupt);
            }
            let normalized_actual_size = if ext_part.actual_size >= 0 && !transformed_object {
                ext_part
                    .actual_size
                    .max(i64::try_from(ext_part.size).map_err(|_| Error::PartMissingOrCorrupt)?)
            } else {
                ext_part.actual_size
            };
            object_actual_size = object_actual_size
                .checked_add(normalized_actual_size)
                .ok_or(Error::PartMissingOrCorrupt)?;
            ext_part.actual_size = normalized_actual_size;
        }
        if !transformed_object && data_movement_actual_size.is_some_and(|actual_size| actual_size < object_actual_size) {
            return Err(Error::PartMissingOrCorrupt);
        }
        // Check the locked manifest, before quota accounting or publication. Unselected parts do not count.
        if opts
            .expected_multipart_object_size
            .is_some_and(|expected| expected != object_actual_size)
        {
            return Err(Error::MultipartCompletionMismatch("x-amz-mp-object-size"));
        }
        // Zero-length parts leave the CRC accumulator uninitialized. Materialize
        // the empty digest before checking a client value or writing the record.
        if checksum_type.full_object_requested() && checksum.raw.is_empty() && !checksum_combined.is_empty() {
            if object_actual_size != 0 {
                return Err(Error::PartMissingOrCorrupt);
            }
            checksum = rustfs_rio::Checksum::new_from_data(checksum_type, b"").ok_or(Error::PartMissingOrCorrupt)?;
        }
        if let Some(wtcs) = opts.want_checksum.as_ref() {
            if checksum_type.full_object_requested() {
                // A wire `-N` suffix (including `-0`) sets MULTIPART without INCLUDES_MULTIPART;
                // stored multipart records carry both flags and are not suffixed claims.
                let has_part_suffix = wtcs.want_parts != 0
                    || (wtcs.checksum_type.is(rustfs_rio::ChecksumType::MULTIPART)
                        && !wtcs.checksum_type.is(rustfs_rio::ChecksumType::INCLUDES_MULTIPART));
                if (!wtcs.encoded.is_empty() && wtcs.encoded != checksum.encoded) || has_part_suffix {
                    let want = if has_part_suffix {
                        format!("{}-{}", wtcs.encoded, wtcs.want_parts)
                    } else {
                        wtcs.encoded.clone()
                    };
                    debug!(
                        target: "rustfs_ecstore::set_disk",
                        event = EVENT_SET_DISK_MULTIPART,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_SET_DISK,
                        result = "checksum_mismatch",
                        op = "complete_multipart_upload",
                        bucket = %bucket,
                        object = %object,
                        upload_id = %upload_id,
                        want = %want,
                        got = %checksum.encoded,
                        "Set disk multipart full-object checksum mismatch"
                    );
                    return Err(Error::other(rustfs_rio::ChecksumMismatch {
                        want,
                        got: checksum.encoded,
                    }));
                }
            } else if let Err(err) = wtcs.matches(&checksum_combined, uploaded_parts.len() as i32) {
                debug!(
                    target: "rustfs_ecstore::set_disk",
                    event = EVENT_SET_DISK_MULTIPART,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_SET_DISK,
                    result = "checksum_mismatch",
                    op = "complete_multipart_upload",
                    bucket = %bucket,
                    object = %object,
                    upload_id = %upload_id,
                    want = %err.want,
                    got = %err.got,
                    "Set disk multipart composite checksum mismatch"
                );
                return Err(Error::other(err));
            }
        }

        // Validate caller-declared replication actual size unconditionally as a
        // non-negative i64 before persisting it to object metadata, since readers
        // and the usage scanner require a valid non-negative i64 regardless of
        // whether a bucket quota is enforced.
        let declared_replication_actual_size = opts
            .replication_request
            .then(|| get_str(&opts.user_defined, SUFFIX_ACTUAL_OBJECT_SIZE_CAP))
            .flatten()
            .map(|value| {
                value
                    .parse::<i64>()
                    .ok()
                    .and_then(|value| u64::try_from(value).ok())
                    .ok_or(Error::PartMissingOrCorrupt)
            })
            .transpose()?;
        let replication_actual_size = if opts.replication_request && quota_context.is_enforced() {
            let observed_size = u64::try_from(object_actual_size).map_err(|_| Error::PartMissingOrCorrupt)?;
            let declared_cap = declared_replication_actual_size.unwrap_or(0);
            let declared_encryption_size = rustfs_utils::http::get_object_encryption_original_size(&fi.metadata)
                .map_err(Error::other)?
                .map(u64::try_from)
                .transpose()
                .map_err(|_| Error::PartMissingOrCorrupt)?
                .unwrap_or(0);
            Some(observed_size.max(declared_cap).max(declared_encryption_size))
        } else {
            declared_replication_actual_size
        };
        let data_movement_quota_size = data_movement_actual_size_u64.filter(|_| quota_context.is_enforced());
        let quota_new_size = if quota_context.is_enforced() {
            match data_movement_quota_size.or(replication_actual_size) {
                Some(size) => size.max(u64::try_from(object_size).map_err(|_| Error::PartMissingOrCorrupt)?),
                None => u64::try_from(object_actual_size)
                    .map_err(|_| Error::PartMissingOrCorrupt)?
                    .max(u64::try_from(object_size).map_err(|_| Error::PartMissingOrCorrupt)?),
            }
        } else {
            0
        };
        if (opts.replication_request || opts.data_movement)
            && let Some(rc_crc) = get_header_map(&opts.user_defined, SUFFIX_REPLICATION_SSEC_CRC)
        {
            if let Ok(rc_crc_bytes) = base64_simd::STANDARD.decode_to_vec(&rc_crc) {
                fi.checksum = Some(Bytes::from(rc_crc_bytes));
            } else {
                error!("complete_multipart_upload decode rc_crc failed rc_crc={}", rc_crc);
            }
        }

        // The SSE-C passthrough session marker is upload-scoped; drop it from
        // the completed object's metadata.
        rustfs_utils::http::metadata_compat::remove_str(
            &mut fi.metadata,
            rustfs_utils::http::SUFFIX_REPLICATION_PRESERVE_CIPHERTEXT,
        );

        if checksum_type.is_set() {
            fi.checksum = Some(multipart_object_checksum_record(checksum, checksum_type, &checksum_combined)?);
        }

        fi.metadata.remove(rustfs_rio::RUSTFS_MULTIPART_CHECKSUM);
        fi.metadata.remove(rustfs_rio::RUSTFS_MULTIPART_CHECKSUM_TYPE);
        strip_internal_multipart_metadata(&mut fi.metadata);
        if !opts.data_movement {
            rustfs_utils::http::metadata_compat::remove_str(&mut fi.metadata, crate::object_api::LOGICAL_BODY_REVISION_SUFFIX);
        }
        if opts.restore_copyback {
            insert_str(
                &mut fi.metadata,
                SUFFIX_RESTORE_COPYBACK,
                rustfs_utils::http::metadata_compat::RESTORE_COPYBACK_PROTOCOL_V1.to_string(),
            );
        }

        // A previous coordinator can stop after a minority publication without
        // undo. A fresh final directory keeps this attempt separate from old
        // targets; only the certified source generation can publish it.
        let final_data_dir = Uuid::new_v4();
        fi.data_dir = Some(final_data_dir);
        fi.size = object_size as i64;
        fi.mod_time = opts.mod_time;
        if fi.mod_time.is_none() {
            fi.mod_time = Some(match &predecessors {
                Some(predecessors) => predecessors.commit_time(OffsetDateTime::now_utc())?,
                None if order_single_pool => {
                    // Replay returns above without assigning a new time. The namespace
                    // lock still protects any head read for a conditional completion.
                    let (head, recovered_empty_index) = match conditional_local_head {
                        Some(head) => (head, false),
                        None => {
                            let predecessor = self.single_pool_put_predecessor(bucket, object, opts, None).boxed().await;
                            self.recover_empty_single_drive_put_head(bucket, object, opts, predecessor, &disks)
                                .await?
                        }
                    };
                    // Only Create may have named a historical UUID. A legacy upload
                    // can also lack the generation marker, so check that exact slot.
                    // A suspended completion always publishes the current null slot.
                    // A recovered empty index has no historical records to read.
                    let historical = if opts.versioned
                        && !recovered_empty_index
                        && generated_version.is_none()
                        && let Some(id) = source_condition.lineage.original_version_id.filter(|id| !id.is_nil())
                        && head.version_id != Some(id)
                    {
                        let target = ObjectOptions {
                            version_id: Some(id.to_string()),
                            versioned: true,
                            no_lock: true,
                            metadata_cache_safe: false,
                            suppress_read_repair: true,
                            ..Default::default()
                        };
                        match self.get_object_info(bucket, object, &target).boxed().await {
                            Ok(_) | Err(StorageError::MethodNotAllowed) => true,
                            Err(err) if is_err_object_not_found(&err) || is_err_version_not_found(&err) => false,
                            Err(err) => return Err(err),
                        }
                    } else {
                        false
                    };
                    if historical {
                        OffsetDateTime::now_utc()
                    } else {
                        head.commit_time()?
                    }
                }
                None => OffsetDateTime::now_utc(),
            });
        }

        // etag
        // A foreign multipart manifest can also omit its object ETag. In that
        // case deriving one from the transfer would change the version identity.
        let (etag, encrypted_etag) =
            if opts.data_movement_part_etags.is_some() && opts.preserve_etag.as_ref().is_none_or(String::is_empty) {
                (opts.preserve_etag.clone(), false)
            } else {
                let (etag, encrypted_etag) = resolve_complete_etag(opts, &uploaded_parts, &fi.parts);
                (Some(etag), encrypted_etag)
            };
        let encrypted_etag = encrypted_etag
            || preserved_encrypted_etag
                && fi.version_id.filter(|version| !version.is_nil()) == source_condition.lineage.original_version_id;

        // New writes attest their selected parts. Same-version internal moves
        // and restores can retain the proof from quorum-validated source metadata.
        rustfs_utils::http::metadata_compat::remove_str(&mut fi.metadata, rustfs_utils::http::SUFFIX_OPAQUE_ENCRYPTED_ETAG);
        if encrypted_etag {
            insert_str(&mut fi.metadata, rustfs_utils::http::SUFFIX_OPAQUE_ENCRYPTED_ETAG, "v1".to_owned());
        }

        if let Some(etag) = etag {
            fi.metadata.insert("etag".to_owned(), etag);
        } else {
            fi.metadata.remove("etag");
        }

        // Only the final manifest inherits missing ETags. Quorum, part checks
        // and object ETag resolution above all use the verified transfer parts.
        if let Some(source) = &opts.data_movement_part_etags {
            if !opts.data_movement {
                return Err(Error::PartMissingOrCorrupt);
            }
            source_condition.movement_part_etags_sha256 = source.restore_missing(&mut fi.parts)?;
        }

        let persist_encryption_original_size = should_persist_encryption_original_size(&fi.metadata);
        if persist_encryption_original_size && quorum_validated_layout_token.is_some() {
            insert_str(
                &mut fi.metadata,
                crate::object_api::ENCRYPTED_PART_LAYOUT_QUORUM_SUFFIX,
                final_data_dir.to_string(),
            );
        } else {
            rustfs_utils::http::metadata_compat::remove_str(
                &mut fi.metadata,
                crate::object_api::ENCRYPTED_PART_LAYOUT_QUORUM_SUFFIX,
            );
        }

        if let Some(actual_size) = data_movement_actual_size {
            insert_str(&mut fi.metadata, SUFFIX_ACTUAL_SIZE, actual_size.to_string());
            if persist_encryption_original_size {
                fi.metadata
                    .insert("x-rustfs-encryption-original-size".to_string(), actual_size.to_string());
            }
        } else if opts.replication_request {
            if let Some(actual_size) = replication_actual_size {
                insert_str(&mut fi.metadata, SUFFIX_ACTUAL_SIZE, actual_size.to_string());
                if persist_encryption_original_size {
                    fi.metadata
                        .insert("x-rustfs-encryption-original-size".to_string(), actual_size.to_string());
                }
            }
        } else {
            insert_str(&mut fi.metadata, SUFFIX_ACTUAL_SIZE, object_actual_size.to_string());
            if persist_encryption_original_size {
                fi.metadata
                    .insert("x-rustfs-encryption-original-size".to_string(), object_actual_size.to_string());
            }
        }

        if fi.is_compressed() {
            insert_str(&mut fi.metadata, SUFFIX_COMPRESSION_SIZE, object_size.to_string());
        }

        rustfs_utils::http::remove_str(&mut fi.metadata, rustfs_utils::http::SUFFIX_PART_CHECKSUMS);
        if let Some(part_checksums) =
            rustfs_utils::http::get_consistent_str(&opts.user_defined, rustfs_utils::http::SUFFIX_PART_CHECKSUMS)
        {
            insert_str(&mut fi.metadata, rustfs_utils::http::SUFFIX_PART_CHECKSUMS, part_checksums.to_string());
        }

        if opts.data_movement {
            rustfs_utils::http::remove_str(&mut fi.metadata, rustfs_utils::http::SUFFIX_DATA_MOVEMENT_UPLOAD);
            fi.set_data_moved();
        }

        // Receiver-side LWW (rustfs/backlog#1953): the multipart replication
        // transport carries the category values at CreateMultipartUpload (in
        // the staged upload metadata) and the source category timestamps on
        // the complete request. Read the destination version under the held
        // object write lock and keep any category this site modified more
        // recently. Only an absent version has no local state to compare;
        // other read failures must leave the upload retryable rather than
        // committing inbound metadata without the LWW check.
        //
        // Create can name the version to replace without repeating it at Complete.
        // Reuse the locked cross-pool predecessor when available. Replication
        // judges the destination set's version and metadata together.
        let snapshot_state = opts.object_lock_config_snapshot.as_deref().map(|snapshot| snapshot.state());
        let need_worm_lookup = !opts.data_movement
            && !opts.restore_copyback
            && !crate::bucket::utils::is_meta_bucketname(bucket)
            && snapshot_state.is_some_and(|state| !matches!(state, ObjectLockConfigState::ConfirmedAbsent));
        let replicates_folder = opts.replication_request && is_dir_object(object);
        let target_version_id = fi
            .version_id
            .or_else(|| (need_worm_lookup || replicates_folder).then(Uuid::nil));
        if (need_worm_lookup || opts.replication_request)
            && let Some(version_id) = target_version_id
        {
            let local;
            let existing = match &predecessors {
                Some(predecessors) => Ok(predecessors
                    .replaced()
                    .filter(|info| !info.delete_marker || info.version_purge_status.is_pending())),
                None => {
                    local = self
                        .get_object_info(
                            bucket,
                            object,
                            &ObjectOptions {
                                version_id: Some(version_id.to_string()),
                                no_lock: true,
                                metadata_cache_safe: false,
                                versioned: opts.versioned,
                                version_suspended: opts.version_suspended,
                                ..Default::default()
                            },
                        )
                        .await;
                    local.as_ref().map(Some).map_err(Clone::clone)
                }
            };
            if let Some(purged) = crate::set_disk::ops::object::replica_of_purged_version(object, opts, &existing) {
                return Err(purged);
            }
            match existing {
                Ok(Some(existing)) if !existing.delete_marker => {
                    if !opts.data_movement && !opts.restore_copyback && !crate::bucket::utils::is_meta_bucketname(bucket) {
                        let effective_state = snapshot_state.unwrap_or(&ObjectLockConfigState::ConfirmedAbsent);
                        let is_locked = check_object_lock_for_deletion_with_state(effective_state, existing, false)?.is_some();
                        let is_older = crate::set_disk::ops::object::replica_of_replaced_folder(object, opts, existing);
                        if is_locked || is_older {
                            if !is_older
                                && !replication_write_may_pass_worm_gate_with_inbound_metadata(
                                    effective_state,
                                    existing,
                                    opts,
                                    &fi.metadata,
                                )?
                            {
                                return Err(StorageError::PrefixAccessDenied(bucket.to_string(), object.to_string()));
                            }

                            // A WORM-locked existing version's payload, `data_dir`,
                            // ETag, and `mod_time` are immutable, and an older folder
                            // changes nothing. Commit only the
                            // LWW-judged metadata categories via
                            // `update_object_meta_with_opts` instead of `rename_data`.
                            let metadata_lookup_opts = ObjectOptions {
                                version_id: Some(version_id.to_string()),
                                no_lock: true,
                                metadata_cache_safe: false,
                                versioned: opts.versioned,
                                version_suspended: opts.version_suspended,
                                include_part_checksums: true,
                                ..Default::default()
                            };
                            let (mut existing_fi, _, existing_disks) = self
                                .get_object_fileinfo_for_metadata_update(bucket, object, &metadata_lookup_opts)
                                .await?
                                .into_owned();
                            let metadata_changed = !is_older
                                && crate::set_disk::ops::object::apply_replication_lww_categories_to_locked_metadata(
                                    &mut existing_fi.metadata,
                                    &fi.metadata,
                                    opts,
                                );

                            #[cfg(test)]
                            pause_multipart_commit(bucket, object, MultipartCommitPause::BeforeLockLost).await;
                            if object_lock_guard.as_ref().is_some_and(|guard| guard.is_lock_lost())
                                || store_object_guards.as_deref().is_some_and(has_lost_store_lock)
                            {
                                return Err(StorageError::namespace_lock_unavailable(
                                    "complete_multipart_upload_commit",
                                    bucket,
                                    object,
                                ));
                            }
                            if opts
                                .namespace_lock_fence
                                .as_ref()
                                .is_some_and(NamespaceLockFence::is_lock_lost)
                            {
                                return Err(StorageError::namespace_lock_unavailable(
                                    "complete_multipart_upload_outer_lock",
                                    bucket,
                                    object,
                                ));
                            }
                            if upload_guard.as_ref().is_some_and(|guard| guard.is_lock_lost()) {
                                return Err(StorageError::namespace_lock_unavailable(
                                    "complete_multipart_upload_commit",
                                    RUSTFS_META_MULTIPART_BUCKET,
                                    &upload_id_path,
                                ));
                            }
                            ensure_multipart_bucket_lifecycle_lock_held(bucket, object, opts)?;
                            self.require_current_restore_operation_id(
                                bucket,
                                object,
                                opts,
                                expected_restore_operation_id,
                                "complete_multipart_upload_commit",
                            )
                            .await?;

                            if metadata_changed {
                                self.update_object_meta_with_opts(
                                    bucket,
                                    object,
                                    &existing_fi,
                                    &existing_disks,
                                    &crate::disk::UpdateMetadataOpts {
                                        replace_user_metadata: true,
                                        ..Default::default()
                                    },
                                )
                                .await
                                .map_err(|e| to_object_err(e.into(), vec![bucket, object]))?;
                                self.invalidate_get_object_metadata_cache(bucket, object).await;
                            }

                            drop(object_lock_guard.take());
                            drop(store_object_guards.take());
                            drop(decommission_capacity_guard.take());
                            if let Err(err) = self
                                .delete_all_with_quorum(RUSTFS_META_MULTIPART_BUCKET, &upload_id_path, write_quorum)
                                .await
                            {
                                warn!(
                                    bucket = %bucket,
                                    object = %object,
                                    upload_id = %upload_id,
                                    error = ?err,
                                    "completed multipart upload staging cleanup did not reach write quorum"
                                );
                            }
                            drop(upload_guard.take());
                            remove_capped_multipart_staging_semaphore(&upload_id_path);

                            let mut committed_info = ObjectInfo::from_owned_file_info(
                                existing_fi,
                                bucket,
                                object,
                                opts.versioned || opts.version_suspended,
                            );
                            if is_older {
                                // The sender compares it with what it sent.
                                committed_info.etag = fi.metadata.get("etag").cloned();
                            }
                            return Ok(committed_info);
                        }
                    }
                    if opts.replication_request {
                        crate::set_disk::ops::object::merge_replication_metadata_lww(&mut fi.metadata, Some(existing), opts);
                    }
                }
                Ok(_) => {}
                // A null delete marker has no protected payload to replace.
                Err(StorageError::MethodNotAllowed) if version_id.is_nil() => {}
                // Version absent: a fresh version id or the first replication
                // of this version, nothing local to judge or compare — the
                // normal path, not a degraded one.
                Err(err) if is_err_object_not_found(&err) || is_err_version_not_found(&err) => {}
                Err(err) => return Err(err),
            }
        }

        if rustfs_utils::http::contains_key_str(&fi.metadata, rustfs_filemeta::shard_integrity::SUFFIX_UPLOAD_INTEGRITY)
            && (rustfs_utils::http::get_consistent_str(&fi.metadata, rustfs_filemeta::shard_integrity::SUFFIX_UPLOAD_INTEGRITY)
                != Some("1")
                || fi.parts.iter().any(|part| part.integrity.is_none()))
        {
            return Err(Error::PartMissingOrCorrupt);
        }
        rustfs_utils::http::remove_str(&mut fi.metadata, rustfs_filemeta::shard_integrity::SUFFIX_UPLOAD_INTEGRITY);
        fi.persist_shard_integrity()?;
        if opts.data_movement {
            // Keep the source descriptor verbatim and hydrate it onto the
            // restored part records instead of regenerating it.
            fi.hydrate_part_content_digest()?;
        } else {
            fi.persist_part_content_digest()?;
        }

        // The staging directory is removed after commit. Recording the upload id
        // on the object is what lets a retried CompleteMultipartUpload return this
        // version instead of NoSuchUpload. insert_str writes both internal prefixes;
        // a later conflicting pair fails closed in the replay matcher.
        // Internal migration must preserve the source completion identity rather
        // than replace it (or invent one) with the temporary transfer upload id.
        if !opts.data_movement && !upload_id.is_empty() {
            insert_str(&mut fi.metadata, rustfs_utils::http::SUFFIX_MULTIPART_UPLOAD_ID, upload_id.to_owned());
        }

        // Multipart parts are physical files even when a legacy migration
        // inherited an inline marker. Normalize after all metadata merges,
        // preserving the captured original FI/backup identity unchanged.
        rustfs_utils::http::remove_str(&mut fi.metadata, SUFFIX_INLINE_DATA);
        for meta in parts_metadatas.iter_mut() {
            if meta.has_valid_erasure_geometry() {
                meta.size = fi.size;
                meta.mod_time = fi.mod_time;
                meta.parts.clone_from(&fi.parts);
                meta.metadata = fi.metadata.clone();
                meta.replication_state_internal = fi.replication_state_internal.clone();
                meta.versioned = opts.versioned || opts.version_suspended;
                meta.version_id = fi.version_id;
                meta.data_dir = fi.data_dir;
                meta.checksum = fi.checksum.clone();
            }
        }

        // Phase 2 (backlog#899): fence the commit on lock loss before any destructive
        // step. If the refresh heartbeat has observed a refresh-quorum loss, another
        // writer may have re-acquired this object's lock; proceeding would race a
        // double-write. Abort with a retryable error *before* cleanup_multipart_path
        // (which removes the source parts) and rename_data (which commits the object),
        // so a lost lock leaves the upload intact and retryable.
        #[cfg(test)]
        pause_multipart_commit(bucket, object, MultipartCommitPause::BeforeLockLost).await;
        if object_lock_guard.as_ref().is_some_and(|guard| guard.is_lock_lost())
            || store_object_guards.as_deref().is_some_and(has_lost_store_lock)
        {
            return Err(StorageError::namespace_lock_unavailable(
                "complete_multipart_upload_commit",
                bucket,
                object,
            ));
        }
        if opts
            .namespace_lock_fence
            .as_ref()
            .is_some_and(NamespaceLockFence::is_lock_lost)
        {
            return Err(StorageError::namespace_lock_unavailable(
                "complete_multipart_upload_outer_lock",
                bucket,
                object,
            ));
        }
        if upload_guard.as_ref().is_some_and(|guard| guard.is_lock_lost()) {
            return Err(StorageError::namespace_lock_unavailable(
                "complete_multipart_upload_commit",
                RUSTFS_META_MULTIPART_BUCKET,
                &upload_id_path,
            ));
        }
        ensure_multipart_bucket_lifecycle_lock_held(bucket, object, opts)?;

        self.require_current_restore_operation_id(
            bucket,
            object,
            opts,
            expected_restore_operation_id,
            "complete_multipart_upload_commit",
        )
        .await?;

        if (opts.restore_copyback || !opts.versioned)
            && !crate::bucket::utils::is_meta_bucketname(bucket)
            && let Some(snapshot) = opts.object_lock_config_snapshot.as_deref()
            && !matches!(snapshot.state(), ObjectLockConfigState::ConfirmedAbsent)
        {
            // Check the physical replacement, not necessarily the latest version.
            let current = self
                .get_object_info(
                    bucket,
                    object,
                    &ObjectOptions {
                        version_id: Some(fi.version_id.unwrap_or_default().to_string()),
                        no_lock: true,
                        metadata_cache_safe: false,
                        versioned: opts.versioned,
                        version_suspended: opts.version_suspended,
                        ..Default::default()
                    },
                )
                .await;
            match current {
                Ok(existing) => {
                    if check_object_lock_for_deletion_with_state(snapshot.state(), &existing, false)?.is_some() {
                        return Err(StorageError::PrefixAccessDenied(bucket.to_string(), object.to_string()));
                    }
                }
                // A null delete marker has no protected payload to replace.
                Err(StorageError::MethodNotAllowed) if !opts.restore_copyback => {}
                Err(err) if !opts.restore_copyback && (is_err_object_not_found(&err) || is_err_version_not_found(&err)) => {}
                Err(err) => return Err(err),
            }
        }

        if opts.data_movement
            && opts.http_preconditions.is_some()
            && let Some(err) = self.check_write_precondition(bucket, object, opts).await
        {
            return Err(err);
        }
        if opts.data_movement && opts.http_preconditions.is_some() && !crate::bucket::utils::is_meta_bucketname(bucket) {
            let current = self
                .get_object_info(
                    bucket,
                    object,
                    &ObjectOptions {
                        version_id: opts.version_id.clone(),
                        no_lock: true,
                        metadata_cache_safe: false,
                        versioned: opts.versioned,
                        version_suspended: opts.version_suspended,
                        ..Default::default()
                    },
                )
                .await;
            match current {
                Ok(existing) if crate::data_movement::can_replace_stale_data_movement_target(&existing, opts) => {
                    let object_lock_config = opts.object_lock_config_snapshot.as_deref().ok_or_else(|| {
                        Error::other("data movement completion is missing its Object Lock configuration snapshot")
                    })?;
                    if check_object_lock_for_deletion_with_state(object_lock_config.state(), &existing, false)?.is_some() {
                        return Err(StorageError::PrefixAccessDenied(bucket.to_string(), object.to_string()));
                    }
                }
                Ok(_) => return Err(StorageError::PreconditionFailed),
                Err(err) if is_err_object_not_found(&err) || is_err_version_not_found(&err) => {}
                Err(err) => return Err(err),
            }
        }
        if object_lock_guard.as_ref().is_some_and(|guard| guard.is_lock_lost())
            || store_object_guards.as_deref().is_some_and(has_lost_store_lock)
        {
            return Err(StorageError::namespace_lock_unavailable(
                "complete_multipart_upload_commit",
                bucket,
                object,
            ));
        }
        if opts
            .namespace_lock_fence
            .as_ref()
            .is_some_and(NamespaceLockFence::is_lock_lost)
        {
            return Err(StorageError::namespace_lock_unavailable(
                "complete_multipart_upload_outer_lock",
                bucket,
                object,
            ));
        }
        if upload_guard.as_ref().is_some_and(|guard| guard.is_lock_lost()) {
            return Err(StorageError::namespace_lock_unavailable(
                "complete_multipart_upload_commit",
                RUSTFS_META_MULTIPART_BUCKET,
                &upload_id_path,
            ));
        }
        ensure_multipart_bucket_lifecycle_lock_held(bucket, object, opts)?;

        // Complete has already acquired the object and upload-id namespaces.
        // Recheck decommission capacity only after those locks, and retain the
        // pool metadata guard through the Rebalance check and durable rename.
        if decommission_capacity_guard.is_none()
            && let Some(store) = multipool_store.or(opts.decommission_capacity_admission.as_deref())
        {
            decommission_capacity_guard = Some(
                store
                    .acquire_external_decommission_capacity_fence(
                        &[self.pool_index],
                        DecommissionCapacityAdmission::ExistingMultipart,
                    )
                    .await?,
            );
        }
        if let Some((store, _)) = routing
            && store.is_pool_rebalancing(self.pool_index).await
        {
            return Err(Error::SlowDown);
        }

        let transaction_fencing_proof = object_transaction_fencing_fleet_proof();
        if object_transaction_fencing_requested() && transaction_fencing_proof.is_none() {
            return Err(Error::other("object transaction fencing requires a live fleet capability proof"));
        }
        let transaction_epoch_fence = if transaction_fencing_proof.is_some() {
            Some(read_object_transaction_epoch_fence(self.as_ref(), bucket, object).await?)
        } else {
            None
        };

        let transaction_epoch =
            transaction_epoch_fence.map(|_| assign_object_transaction_epoch(&shuffle_disks, &mut parts_metadatas));
        if let Some(epoch) = transaction_epoch {
            fi.set_object_transaction_epoch(epoch);
        }
        // Hash the final common metadata after every publication field is set;
        // quota tokens are per disk and excluded by the native normalizer.
        source_condition.attach(&mut fi)?;
        for metadata in parts_metadatas
            .iter_mut()
            .filter(|metadata| metadata.has_valid_erasure_geometry())
        {
            copy_publication_controls(&fi.metadata, &mut metadata.metadata)?;
        }

        let put_usage = predecessors.as_deref().map(|previous| previous.usage_receipt()).transpose()?;
        let quota_old_size = if quota_context.is_enforced() {
            if opts.data_movement {
                quota_new_size
            } else if let Some(usage) = &put_usage {
                usage.replaced_size()
            } else {
                reservation::replaced_logical_size(&self, bucket, object, opts).await?
            }
        } else {
            0
        };
        // A version recorded at initiation survives retries independently of
        // the options supplied to Complete. Bind the final UUID before rename.
        if !opts.data_movement
            && !opts.restore_copyback
            && let (Some((store, _)), Some(version)) = (routing, fi.version_id)
        {
            crate::disk::version_placement::reserve(store, &self, bucket, object, version, &mut parts_metadatas)
                .boxed()
                .await?;
        }
        let quota_reservation = quota_context.reserve(quota_old_size, quota_new_size).await?;
        let (commit_disks, quota_fence_tokens) = if quota_mutation_fence {
            match Self::prepare_quota_mutation_fences(&shuffle_disks, bucket, object, write_quorum).await {
                Ok((disks, tokens)) => {
                    for (metadata, token) in parts_metadatas.iter_mut().zip(tokens.iter().copied()) {
                        if let Some(token) = token {
                            insert_str(
                                &mut metadata.metadata,
                                crate::disk::QUOTA_MUTATION_FENCE_METADATA_SUFFIX,
                                token.as_uuid().to_string(),
                            );
                        }
                    }
                    (disks, tokens)
                }
                Err(err) => {
                    quota_reservation.abort().await;
                    return Err(err);
                }
            }
        } else {
            (shuffle_disks, Vec::new())
        };
        let can_skip_part_cleanup = !needs_upgrade
            && commit_disks
                .iter()
                .all(|disk| disk.as_ref().is_some_and(|disk| disk.is_local()));
        let parts = if can_skip_part_cleanup {
            Vec::new()
        } else {
            let completed_part_numbers = fi.parts.iter().map(|part| part.number).collect::<HashSet<_>>();
            let mut parts = Vec::with_capacity(staged_part_numbers.len());
            for part_number in staged_part_numbers {
                parts.push(path_join_buf(&[
                    &upload_id_path,
                    upload_data_dir.as_str(),
                    format!("part.{part_number}.meta").as_str(),
                ]));
                if !completed_part_numbers.contains(&part_number) {
                    parts.push(path_join_buf(&[
                        &upload_id_path,
                        upload_data_dir.as_str(),
                        format!("part.{part_number}").as_str(),
                    ]));
                }
            }
            parts
        };
        let commit_set = self.clone();
        let commit_bucket = bucket.to_owned();
        let commit_object = object.to_owned();
        let commit_upload_id = upload_id.to_owned();
        let commit_upload_id_path = upload_id_path.clone();
        let commit_version_suspended = opts.version_suspended;
        let commit_versioned = opts.versioned;
        let commit_version_id = opts.version_id.clone();
        let commit_namespace_lock_fence = opts.namespace_lock_fence.clone();
        let commit_bucket_lifecycle_lock_fence = opts.bucket_lifecycle_lock_fence.clone();
        // A detached metadata move must keep its prefix reader until the
        // last physical rename, even if the caller stops waiting.
        let commit_lent_fence = opts.bucket_lifecycle_lock_owner.clone();
        let commit_is_versioned = opts.versioned || opts.version_suspended;
        let admin_publication = opts.admin_publication_id.zip(opts.expected_bucket_incarnation_id);
        let commit_capacity_scope_token = opts.capacity_scope_token;
        let commit_object_lock_guard = object_lock_guard.take().map(Arc::new);
        let commit_object_lock_config_snapshot = opts.object_lock_config_snapshot.clone();
        let commit_store_object_guards = store_object_guards;
        let multipool_publication = multipool_locks.is_some();
        let commit_decommission_capacity_guard = decommission_capacity_guard.take().map(Arc::new);
        // CompleteMultipartUpload is an S3 publication boundary: after a
        // successful response, the object must be immediately readable and
        // usable as a CopyObject source. Do not return on rename quorum while
        // a tail owner may still hold the object guard and finish shard moves.
        let commit_allows_early_ack = false;
        let detach_commit_owner =
            write_context.has_borrowed_owner() || commit_allows_early_ack || upload_guard.is_some() || quota_mutation_fence;
        let commit = async move {
            let write_context = Arc::new(write_context);
            let mut _object_lock_guard = commit_object_lock_guard;
            let _object_lock_config_snapshot = commit_object_lock_config_snapshot;
            let mut _store_object_guards = commit_store_object_guards;
            let mut _upload_guard = upload_guard.map(Arc::new);
            let mut _decommission_capacity_guard = commit_decommission_capacity_guard;
            let mut quota_reservation = quota_reservation;
            let complete_tail_stage_start = rustfs_io_metrics::put_stage_metrics_enabled().then(Instant::now);

            let pre_rename_result: Result<()> = async {
                // Crash-consistency injection: hard power loss after the upload is fully
                // staged and locked but before the authoritative rename_data commit. No
                // disk has moved the staged data, so a crash here must leave any prior
                // committed version byte-for-byte intact (rustfs/backlog#864) and the
                // upload fully retryable. Compiles to a no-op outside `#[cfg(test)]`.
                if crash_inject::should_crash_at(CrashPoint::MultipartBeforeCommitRename, &commit_object) {
                    return Err(StorageError::Unexpected);
                }
                #[cfg(feature = "dst")]
                if should_dst_crash_multipart(
                    &commit_disks,
                    rustfs_dst_faults::crash::CrashPoint::MultipartBeforeCommitRename,
                    &commit_bucket,
                    &commit_object,
                ) {
                    return Err(StorageError::Unexpected);
                }
                quota_reservation.mark_commit_started().await?;
                #[cfg(any(test, feature = "test-util"))]
                pause_multipart_commit(&commit_bucket, &commit_object, MultipartCommitPause::BeforeQuotaRename).await;
                if quota_reservation.is_lock_lost()
                    || write_context.is_lock_lost()
                    || _object_lock_guard.as_ref().is_some_and(|guard| guard.is_lock_lost())
                    || _store_object_guards.as_deref().is_some_and(has_lost_store_lock)
                    || _upload_guard.as_ref().is_some_and(|guard| guard.is_lock_lost())
                    || commit_namespace_lock_fence
                        .as_ref()
                        .is_some_and(NamespaceLockFence::is_lock_lost)
                    || commit_bucket_lifecycle_lock_fence
                        .as_ref()
                        .is_some_and(NamespaceLockFence::is_lock_lost)
                    || _decommission_capacity_guard
                        .as_ref()
                        .is_some_and(|guard| guard.is_lock_lost())
                {
                    return Err(StorageError::namespace_lock_unavailable(
                        "quota_reservation",
                        &commit_bucket,
                        &commit_object,
                    ));
                }
                let restore_opts = ObjectOptions {
                    version_id: commit_version_id.clone(),
                    versioned: commit_versioned,
                    version_suspended: commit_version_suspended,
                    no_lock: true,
                    ..Default::default()
                };
                commit_set
                    .require_current_restore_operation_id(
                        &commit_bucket,
                        &commit_object,
                        &restore_opts,
                        expected_restore_operation_id,
                        "complete_multipart_upload_quota_reservation",
                    )
                    .await?;
                if let Some(proof) = transaction_fencing_proof.as_ref()
                    && !object_transaction_fencing_fleet_proof_matches(proof)
                {
                    return Err(Error::other(
                        "object transaction fencing fleet capability changed during complete_multipart_upload",
                    ));
                }
                if let Some(expected) = transaction_epoch_fence {
                    #[cfg(test)]
                    pause_multipart_commit(&commit_bucket, &commit_object, MultipartCommitPause::BeforeTransactionEpochVerify)
                        .await;
                    verify_object_transaction_epoch_fence(&commit_set, &commit_bucket, &commit_object, expected).await?;
                }
                if quota_reservation.is_lock_lost()
                    || write_context.is_lock_lost()
                    || _object_lock_guard.as_ref().is_some_and(|guard| guard.is_lock_lost())
                    || _store_object_guards.as_deref().is_some_and(has_lost_store_lock)
                    || _upload_guard.as_ref().is_some_and(|guard| guard.is_lock_lost())
                    || commit_namespace_lock_fence
                        .as_ref()
                        .is_some_and(NamespaceLockFence::is_lock_lost)
                    || commit_bucket_lifecycle_lock_fence
                        .as_ref()
                        .is_some_and(NamespaceLockFence::is_lock_lost)
                    || _decommission_capacity_guard
                        .as_ref()
                        .is_some_and(|guard| guard.is_lock_lost())
                {
                    return Err(StorageError::namespace_lock_unavailable(
                        "quota_reservation",
                        &commit_bucket,
                        &commit_object,
                    ));
                }
                Ok(())
            }
            .await;
            if let Err(err) = pre_rename_result {
                SetDisks::abort_quota_reservation_after_fence(
                    quota_reservation,
                    &commit_disks,
                    &quota_fence_tokens,
                    &commit_bucket,
                    &commit_object,
                    write_quorum,
                    quota_mutation_fence,
                )
                .await;
                return Err(err);
            }

            // The trailing `_` drops the rename_data old-size backfill
            // (rustfs/backlog#1009): CompleteMultipartUpload keeps its pre-commit
            // `get_object_info` lookup, so the backfill has no consumer here yet.
            Self::assign_rename_data_indexes(&mut parts_metadatas);
            // Per-disk deadlines can expire before publication or Undo drains.
            // Share the real namespace leases with those physical owners, not
            // only the pending-commit counter. The local copies retain the
            // existing successful release points before/after source cleanup.
            let multipart_commit_owner = crate::set_disk::core::io_primitives::MultipartLogicalGuards::new((
                write_context.clone(),
                _object_lock_guard.clone(),
                _store_object_guards.clone(),
                _upload_guard.clone(),
                _decommission_capacity_guard.clone(),
                commit_namespace_lock_fence.clone(),
                commit_bucket_lifecycle_lock_fence.clone(),
            ));
            let commit_rename_started = Instant::now();
            let mut rename_result = SetDisks::rename_data_owned_with_fence(
                &commit_disks,
                (RUSTFS_META_MULTIPART_BUCKET, &commit_upload_id_path),
                parts_metadatas,
                (&commit_bucket, &commit_object),
                commit_allows_early_ack,
                crate::set_disk::core::io_primitives::RenameDataFenceOptions::new(write_quorum, None)
                    .with_multipart_proof_authority(commit_set.multipart_proof_verification_context())
                    .with_multipart_commit_owner(multipart_commit_owner)
                    .with_lent_fence(commit_lent_fence)
                    .with_namespace_commit_guard(
                        (!crate::bucket::utils::is_meta_bucketname(&commit_bucket))
                            .then(|| commit_set.ctx.begin_namespace_commit_for_bucket(&commit_bucket)),
                    ),
            )
            .await;
            let commit_rename_elapsed = commit_rename_started.elapsed();
            if let Ok(rename_commit) = rename_result.as_mut() {
                if let Some(guard) = _object_lock_guard.as_deref() {
                    let contended = guard.contended();
                    rustfs_io_metrics::record_commit_lock_held_rename(contended, commit_rename_elapsed);
                    rustfs_io_metrics::record_commit_vote_rpcs(
                        "complete_multipart_upload_commit",
                        contended,
                        u64::from(guard.vote_rpcs_dispatched()),
                    );
                }
                commit_set.record_capacity_scope_if_needed(commit_capacity_scope_token, rename_commit.capacity_disks());
                debug_assert!(
                    rename_commit.tail_drain.is_none(),
                    "multipart completion disables early ACK and must not detach a rename tail"
                );
            }
            drop(_decommission_capacity_guard.take());
            if quota_mutation_fence {
                let _ = SetDisks::release_quota_mutation_fences(
                    &commit_disks,
                    &quota_fence_tokens,
                    &commit_bucket,
                    &commit_object,
                    write_quorum,
                )
                .await;
            }
            if rename_result.is_ok() {
                quota_reservation.commit().await;
            }
            let rename_commit = match rename_result {
                Ok(result) => result,
                Err(err) => return Err(err.into()),
            };
            let needs_immediate_heal = rename_commit.needs_immediate_heal();
            let op_old_dir = rename_commit.data_dir;
            let cleanup_disks = rename_commit.cleanup_disks;
            let old_current_size = rename_commit.old_current_size;
            let committed_file_info = rename_commit.committed_file_info;
            if let Some((attempt, incarnation)) = admin_publication {
                commit_set
                    .record_admin_publication(
                        &commit_bucket,
                        &commit_object,
                        &committed_file_info,
                        commit_is_versioned,
                        attempt,
                        incarnation,
                    )
                    .await;
            }

            if needs_immediate_heal {
                let mut request = rustfs_heal_contracts::heal_channel::create_heal_request_with_options(
                    commit_bucket.clone(),
                    Some(commit_object.clone()),
                    false,
                    Some(HealChannelPriority::Normal),
                    Some(commit_set.pool_index),
                    Some(commit_set.set_index),
                );
                request.object_version_id = fi
                    .version_id
                    .or_else(|| commit_version_suspended.then(Uuid::nil))
                    .map(|version_id| version_id.to_string());
                tokio::spawn(async move {
                    let _ = rustfs_heal_contracts::heal_channel::send_heal_request(request).await;
                });
            }

            if let Some(old_dir) = op_old_dir {
                commit_set
                    .persist_old_data_cleanup_receipts(
                        &cleanup_disks,
                        &commit_bucket,
                        &commit_object,
                        old_dir,
                        fi.data_dir,
                        transaction_epoch,
                    )
                    .await;
            }

            // Crash-consistency injection: hard power loss after the authoritative
            // rename_data commit succeeded but before the stale part.N.meta cleanup.
            // The new version is durably committed and visible, so a crash here must
            // leave the object readable as the new version; the un-reclaimed staging
            // parts are swept by a retried completion or upload GC (rustfs/backlog#946).
            // Compiles to a no-op outside `#[cfg(test)]`.
            if crash_inject::should_crash_at(CrashPoint::MultipartAfterCommitBeforePartsCleanup, &commit_object) {
                return Err(StorageError::Unexpected);
            }
            #[cfg(feature = "dst")]
            if should_dst_crash_multipart(
                &commit_disks,
                rustfs_dst_faults::crash::CrashPoint::MultipartAfterCommitBeforeCleanup,
                &commit_bucket,
                &commit_object,
            ) {
                return Err(StorageError::Unexpected);
            }

            fi = committed_file_info;
            rustfs_utils::http::remove_str(&mut fi.metadata, crate::disk::version_placement::CLAIM);
            let committed_dir = fi.data_dir.unwrap_or_default().to_string();

            fi.is_latest = true;

            #[cfg(test)]
            pause_multipart_commit(&commit_bucket, &commit_object, MultipartCommitPause::BeforeObjectPublication).await;

            commit_set
                .invalidate_get_object_metadata_cache(&commit_bucket, &commit_object)
                .await;

            drop(_object_lock_guard.take()); // release the object lock before multipart cleanup IO.
            if multipool_publication {
                drop(_store_object_guards.take());
            }

            #[cfg(any(test, feature = "test-util"))]
            pause_multipart_commit(&commit_bucket, &commit_object, MultipartCommitPause::AfterObjectPublication).await;

            // backlog#946: reclaim the stale per-part metadata (and any superfluous
            // part.N data files no longer in the completed set) only *after* the
            // authoritative rename_data commit above has succeeded. If rename_data
            // fails write quorum and returns via `?`, the upload directory must keep
            // its part.N.meta so a retried CompleteMultipartUpload can still read the
            // parts; deleting them before the commit would strand the upload
            // permanently. This mirrors the "clean up only after commit" pattern
            // already used for the old data-dir GC and the upload-dir delete_all below.
            if !can_skip_part_cleanup {
                commit_set.cleanup_multipart_path(&parts).await;
            }

            if let Some(old_dir) = op_old_dir {
                // backlog#898: best-effort reclaim of the dereferenced old data dir.
                // Returns a receipt (never `Err`); a failed GC must not turn an
                // already-committed multipart completion into a 503.
                let cleanup = commit_set
                    .commit_rename_data_dir_and_mark_capacity(
                        &cleanup_disks,
                        &commit_bucket,
                        &commit_object,
                        &old_dir.to_string(),
                        &committed_dir,
                        write_quorum,
                    )
                    .await;
                commit_set.report_old_data_dir_cleanup(&commit_bucket, &commit_object, &old_dir.to_string(), &cleanup);
            }

            if let Some(stage_start) = complete_tail_stage_start {
                rustfs_io_metrics::record_put_object_stage_duration(
                    "multipart_complete_tail",
                    stage_start.elapsed().as_secs_f64() * 1000.0,
                );
            }

            #[cfg(test)]
            pause_multipart_commit(&commit_bucket, &commit_object, MultipartCommitPause::AfterRename).await;

            if let Err(err) = commit_set
                .delete_all_with_quorum(RUSTFS_META_MULTIPART_BUCKET, &commit_upload_id_path, write_quorum)
                .await
            {
                warn!(
                    bucket = %commit_bucket,
                    object = %commit_object,
                    upload_id = %commit_upload_id,
                    error = ?err,
                    "completed multipart upload staging cleanup did not reach write quorum"
                );
            }
            release_multipart_staging_upload(&commit_set.ctx, &commit_bucket, &commit_upload_id_path);

            drop(_upload_guard.take());

            let mut obj_info = ObjectInfo::from_owned_file_info(fi, &commit_bucket, &commit_object, commit_is_versioned);
            obj_info.backfilled_old_current_size = old_current_size;
            obj_info.put_usage = put_usage;
            Ok(obj_info)
        };

        let result = if detach_commit_owner {
            tokio::spawn(crate::disk::with_optional_resource_unit(crate::disk::current_resource_unit(), commit))
                .await
                .map_err(|err| Error::other(format!("complete_multipart_upload commit task failed: {err}")))?
        } else {
            commit.await
        };
        if result.is_ok() {
            remove_capped_multipart_staging_semaphore(&upload_id_path);
        }
        result
    }
}

/// All current initial heads precede native publication, which consumes a
/// canonical head atomically. Restores persist status in the same head write;
/// old or upgraded native-v1 heads deliberately remain ambiguous. Unknown or
/// partial observations take the existing strict destination replay path.
fn initial_multipart_source_observations(selected: &FileInfo, observations: &[FileInfo]) -> bool {
    let geometry = &selected.erasure;
    if observations.is_empty()
        || observations.len() != geometry.distribution.len()
        || geometry.data_blocks.checked_add(geometry.parity_blocks) != Some(observations.len())
        || selected.size != 0
        || !selected.parts.is_empty()
        || selected.data_dir.is_none_or(|directory| directory.is_nil())
        || !is_initial_native_source(selected).is_ok_and(|initial| initial)
    {
        return false;
    }
    observations
        .iter()
        .enumerate()
        .all(|(slot, source)| initial_source_slot_matches(selected, slot, source))
}

fn initial_source_slot_matches(selected: &FileInfo, slot: usize, source: &FileInfo) -> bool {
    let geometry = &selected.erasure;
    file_info_is_valid_for_metadata(source)
        && is_initial_native_source(source).is_ok_and(|initial| initial)
        && source.size == 0
        && source.parts.is_empty()
        && source.data_dir == selected.data_dir
        && source.mod_time == selected.mod_time
        && source.version_id.filter(|version| !version.is_nil()) == selected.version_id.filter(|version| !version.is_nil())
        && source.metadata == selected.metadata
        && source.checksum == selected.checksum
        && source.mode == selected.mode
        && source.written_by_version == selected.written_by_version
        && source.mark_deleted == selected.mark_deleted
        && source.replication_state_internal == selected.replication_state_internal
        && source.transition_status == selected.transition_status
        && source.transition_tier == selected.transition_tier
        && source.transitioned_objname == selected.transitioned_objname
        && source.transition_version_id == selected.transition_version_id
        && source.transition_version == selected.transition_version
        && source.transition_version_state == selected.transition_version_state
        && source.expire_restored == selected.expire_restored
        && source.erasure.algorithm == geometry.algorithm
        && source.erasure.checksums == geometry.checksums
        && source.erasure.data_blocks == geometry.data_blocks
        && source.erasure.parity_blocks == geometry.parity_blocks
        && source.erasure.block_size == geometry.block_size
        && source.erasure.distribution == geometry.distribution
        && geometry.distribution.get(slot) == Some(&source.erasure.index)
}

/// Check the selected publication, never the current head or a minority replica.
/// Part digests are packed by manifest position, not by the original part number.
fn require_composite_part_checksums(checksum_type: rustfs_rio::ChecksumType, parts: &[CompletePart]) -> Result<()> {
    let base = checksum_type.base();
    if !matches!(
        base,
        rustfs_rio::ChecksumType::CRC32
            | rustfs_rio::ChecksumType::CRC32C
            | rustfs_rio::ChecksumType::SHA1
            | rustfs_rio::ChecksumType::SHA256
    ) || checksum_type.full_object_requested()
    {
        return Ok(());
    }
    let missing = parts.iter().find(|part| match complete_part_checksum(part, checksum_type) {
        Some(Some(value)) => value.trim().is_empty(),
        Some(None) => true,
        None => false,
    });
    if let Some(part) = missing {
        return Err(Error::other(crate::error::MultipartCompletionPartChecksumMissing {
            algorithm: base.to_string().to_ascii_lowercase(),
            part: part.part_num,
        }));
    }
    Ok(())
}

fn check_replayed_checksums(info: &ObjectInfo, parts: &[CompletePart], opts: &ObjectOptions) -> Result<()> {
    let Some(record) = info.checksum.as_deref() else {
        return Ok(());
    };
    let (mut sums, multipart) = info.decrypt_checksums(0, &http::HeaderMap::new())?;
    if !multipart {
        return Ok(());
    }
    let kind = sums.remove(rustfs_utils::http::AMZ_CHECKSUM_TYPE);
    let kind = kind.as_deref().unwrap_or("COMPOSITE");
    if opts
        .expected_multipart_checksum_type
        .as_deref()
        .is_some_and(|requested| requested != kind)
    {
        return Err(Error::MultipartCompletionMismatch("x-amz-checksum-type"));
    }
    if kind == "COMPOSITE" {
        for algorithm in sums.keys() {
            let checksum_type = rustfs_rio::ChecksumType::from_string_with_obj_type(algorithm, kind);
            require_composite_part_checksums(checksum_type, parts)?;
        }
    }
    if let Some(want) = opts.want_checksum.as_ref().filter(|sum| !sum.encoded.is_empty()) {
        let algorithm = want.checksum_type.to_string();
        let stored = sums
            .get(&algorithm)
            .and_then(|value| rustfs_rio::Checksum::new_with_type(want.checksum_type.base(), value));
        let suffixed = want.checksum_type.is(rustfs_rio::ChecksumType::MULTIPART)
            && !want.checksum_type.is(rustfs_rio::ChecksumType::INCLUDES_MULTIPART);
        if !stored.is_some_and(|actual| {
            actual.raw == want.raw
                && !(suffixed && kind == "FULL_OBJECT")
                && (want.want_parts == 0 || want.want_parts == actual.want_parts)
        }) {
            return Err(Error::other(rustfs_rio::ChecksumMismatch {
                want: want.encoded.clone(),
                got: sums.get(&algorithm).cloned().unwrap_or_default(),
            }));
        }
    }
    let mut decoded = None;
    for algorithm in sums.keys() {
        let checksum_type = rustfs_rio::ChecksumType::from_string(algorithm);
        for (index, part) in parts.iter().enumerate() {
            let Some(Some(claim)) = complete_part_checksum(part, checksum_type) else {
                continue;
            };
            let stored = decoded.get_or_insert_with(|| rustfs_rio::read_part_checksums(record));
            if stored.get(index).and_then(|values| values.get(algorithm)) != Some(&claim) {
                return Err(Error::InvalidPart(
                    part.part_num,
                    "stored part checksum".to_owned(),
                    "different checksum".to_owned(),
                ));
            }
        }
    }
    Ok(())
}

fn mark_multipart_completion_replayed(mut info: ObjectInfo) -> ObjectInfo {
    info.multipart_completion_replayed = true;
    info
}

/// `Ok(true)` when `upload_id` is the completion that published this version and
/// the requested parts are that version's part list. `Ok(false)` means this
/// version is not that completion. `Err` is a definite part-list or metadata
/// failure and must not be reported as `NoSuchUpload`.
fn completed_multipart_upload_matches(
    metadata: &HashMap<String, String>,
    parts: &[ObjectPartInfo],
    delete_marker: bool,
    upload_id: &str,
    uploaded_parts: &[CompletePart],
    bucket: &str,
    object: &str,
) -> Result<bool> {
    if delete_marker || upload_id.is_empty() {
        return Ok(false);
    }
    let Some(stored_upload_id) = rustfs_utils::http::get_consistent_str(metadata, rustfs_utils::http::SUFFIX_MULTIPART_UPLOAD_ID)
    else {
        if rustfs_utils::http::contains_key_str(metadata, rustfs_utils::http::SUFFIX_MULTIPART_UPLOAD_ID) {
            return Err(Error::FileCorrupt);
        }
        return Ok(false);
    };
    if stored_upload_id.is_empty() || stored_upload_id != upload_id {
        return Ok(false);
    }
    if parts.len() != uploaded_parts.len() {
        let part_num = uploaded_parts.first().map(|part| part.part_num).unwrap_or(0);
        return Err(Error::InvalidPart(part_num, bucket.to_owned(), object.to_owned()));
    }
    for (stored, requested) in parts.iter().zip(uploaded_parts) {
        if stored.number != requested.part_num {
            return Err(Error::InvalidPart(requested.part_num, bucket.to_owned(), object.to_owned()));
        }
        let stored_etag = rustfs_utils::path::trim_etag(&stored.etag);
        let client_etag = requested.etag.as_deref().map(rustfs_utils::path::trim_etag);
        if client_etag.as_deref() != Some(stored_etag.as_str()) {
            return Err(Error::InvalidPart(
                requested.part_num,
                stored.etag.clone(),
                requested.etag.clone().unwrap_or_default(),
            ));
        }
    }
    Ok(true)
}

// Capture only the original staged proof, before completion applies metadata
// updates. Publication must also retain the source lineage's version.
fn preserves_staged_encrypted_etag_proof(fi: &FileInfo, opts: &ObjectOptions, restore_operation_id: Option<Uuid>) -> bool {
    if opts.replication_request {
        return false;
    }
    let movement = opts.data_movement
        && opts.version_id.is_some()
        && get_consistent_str(&fi.metadata, rustfs_utils::http::SUFFIX_DATA_MOVEMENT_UPLOAD)
            .is_some_and(|identity| !identity.is_empty());
    // Commit rechecks this operation against the live object under its lock.
    let restore = restore_operation_id
        .is_some_and(|expected| restore_operation_id_from_metadata(&fi.metadata).is_ok_and(|id| id == Some(expected)));
    if !movement && !restore {
        return false;
    }
    let Ok(version) = opts.version_id.as_deref().map(Uuid::parse_str).transpose() else {
        return false;
    };
    let Some(etag) = opts.preserve_etag.as_deref().filter(|etag| !etag.is_empty()) else {
        return false;
    };
    version.filter(|version| !version.is_nil()) == fi.version_id.filter(|version| !version.is_nil())
        && fi.metadata.get("etag").map(String::as_str) == Some(etag)
        && get_consistent_str(&fi.metadata, rustfs_utils::http::SUFFIX_OPAQUE_ENCRYPTED_ETAG) == Some("v1")
}

// A missing ID on disk denotes the null version, but a missing request ID
// means "latest" and cannot authorize publication to a particular version.
fn require_multipart_restore_target(opts: &ObjectOptions, physical: Option<Uuid>) -> Result<()> {
    let selected = opts.version_id.as_deref().ok_or(StorageError::PreconditionFailed)?;
    if Uuid::parse_str(selected)? != physical.unwrap_or_default() {
        return Err(StorageError::PreconditionFailed);
    }
    Ok(())
}

/// Final ETag for a completed multipart object. An authorized replication
/// request preserves the source ETag so the replication HEAD comparison
/// converges even when the source ETag is not derivable from the uploaded
/// parts (foreign-origin objects, ciphertext-derived ETags); the internal
/// metadata override comes next; otherwise the ETag is computed from parts.
fn resolve_complete_etag(
    opts: &ObjectOptions,
    uploaded_parts: &[CompletePart],
    stored_parts: &[ObjectPartInfo],
) -> (String, bool) {
    let preserved = opts
        .preserve_etag
        .as_ref()
        .filter(|etag| !etag.is_empty())
        .or_else(|| opts.user_defined.get("etag"));
    let protected_parts = !stored_parts.is_empty() && stored_parts.iter().all(|part| part.encrypted_etag);
    if let Some(etag) = preserved
        && !protected_parts
    {
        return (etag.clone(), false);
    }
    let computed = get_complete_multipart_md5(uploaded_parts);
    let encrypted_etag = protected_parts && preserved.is_none_or(|etag| etag == &computed);
    (preserved.cloned().unwrap_or(computed), encrypted_etag)
}

/// Serialize the object-level checksum record that `complete_multipart_upload`
/// persists into `FileInfo::checksum`.
///
/// `full_object` is the running checksum accumulated with
/// [`rustfs_rio::Checksum::add_part`] over the parts (only meaningful when
/// `checksum_type` asks for a full-object checksum); `combined` is the
/// concatenation of the raw per-part digests.
///
/// Both shapes must be written with MULTIPART | INCLUDES_MULTIPART set. Those
/// flags are what make [`rustfs_rio::read_checksums`] treat the object as
/// multipart and — for the full-object shape — emit
/// `x-amz-checksum-type: FULL_OBJECT`, which GET/HEAD echo back. `merge` takes
/// `&mut self`, so the caller's `ChecksumType` and the copy already inside
/// `full_object` drift apart at the merge; the full-object branch therefore has
/// to be handed the merged type explicitly. It must *not* be rebuilt from
/// `combined`: hashing the concatenated part digests yields the COMPOSITE value,
/// a different number than the merged full-object one the client sent.
///
/// # Errors
///
/// Returns an error if the composite checksum cannot be computed for the supplied type.
pub fn multipart_object_checksum_record(
    mut full_object: rustfs_rio::Checksum,
    mut checksum_type: rustfs_rio::ChecksumType,
    combined: &[u8],
) -> Result<Bytes> {
    checksum_type
        .merge(rustfs_rio::ChecksumType::MULTIPART)
        .merge(rustfs_rio::ChecksumType::INCLUDES_MULTIPART);

    let checksum = if checksum_type.full_object_requested() {
        full_object.checksum_type = checksum_type;
        full_object
    } else {
        rustfs_rio::Checksum::new_from_data(checksum_type, combined)
            .ok_or_else(|| Error::other("checksum new_from_data failed"))?
    };

    Ok(checksum.to_bytes(combined))
}

#[cfg(feature = "fuzzing")]
pub async fn fuzz_evaluate_list_parts_quorum(
    outcomes: Vec<disk::error::Result<Vec<String>>>,
    read_quorum: usize,
    strict_size: bool,
) -> disk::error::Result<Vec<usize>> {
    let policy = if strict_size {
        MissingPartDirectoryPolicy::RequireAllDisks
    } else {
        MissingPartDirectoryPolicy::QuorumAbsence
    };
    let tasks = outcomes
        .into_iter()
        .map(|outcome| async move {
            match outcome {
                Err(DiskError::FileNotFound) if strict_size => Ok(Vec::new()),
                result => result,
            }
        })
        .collect();
    let (errs, object_parts) = match collect_list_parts_results(tasks, read_quorum, policy).await {
        Ok(collected) => collected,
        Err(DiskError::FileNotFound) => return Ok(Vec::new()),
        Err(err) => return Err(err),
    };
    if strict_size {
        return validate_part_size_observations(&errs, &object_parts, read_quorum);
    }
    if let Some(err) = reduce_read_quorum_errs(&errs, OBJECT_OP_IGNORED_ERRS, read_quorum) {
        return Err(err);
    }
    let confirmed_empty = empty_part_listing_proven(&errs, &object_parts, read_quorum, policy, true);
    let parts = reduce_quorum_part_numbers(object_parts, read_quorum);
    if parts.is_empty() && !confirmed_empty {
        return Err(DiskError::ErasureReadQuorum);
    }
    Ok(parts)
}

#[cfg(test)]
#[path = "multipart_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "multipart_staging_quota_tests.rs"]
mod multipart_staging_quota_tests;

#[cfg(test)]
#[path = "same_name_object_namespace_lock_tests.rs"]
mod same_name_object_namespace_lock_tests;

#[cfg(test)]
mod ghost_part_filter_tests {
    use super::*;
    use crate::set_disk::ops::object::hermetic_set_disks_support::hermetic_set_disks_isolated;

    #[tokio::test]
    async fn list_object_parts_excludes_confirmed_missing_ghost_parts_from_page_and_pagination() {
        let (temp_dirs, disks, set_disks) = hermetic_set_disks_isolated(4).await;
        let bucket = "multipart-ghost-part-filter";
        let object = "object";
        for disk in &disks {
            disk.make_volume(bucket).await.expect("create bucket volume");
        }
        let opts = ObjectOptions::default();
        let upload = set_disks
            .new_multipart_upload(bucket, object, &opts)
            .await
            .expect("create multipart upload");

        let mut p1 = PutObjReader::from_vec(b"part-1".to_vec());
        set_disks
            .put_object_part(bucket, object, &upload.upload_id, 1, &mut p1, &opts)
            .await
            .expect("upload part 1");
        let mut p3 = PutObjReader::from_vec(b"part-3".to_vec());
        set_disks
            .put_object_part(bucket, object, &upload.upload_id, 3, &mut p3, &opts)
            .await
            .expect("upload part 3");

        // Plant a stale temp-meta pair (`part.2` + `part.2.meta.tmp`) on every disk so
        // `list_parts` includes part 2 while `read_parts` confirms `part.2.meta` missing.
        let (fi, _) = set_disks
            .check_upload_id_exists(bucket, object, &upload.upload_id, false)
            .await
            .expect("upload metadata should exist");
        let upload_id_path = SetDisks::validated_multipart_upload_path(bucket, object, &upload.upload_id, false)
            .expect("upload path should validate");
        let part_dir_rel = path_join_buf(&[
            &upload_id_path,
            fi.data_dir.map(|v| v.to_string()).unwrap_or_default().as_str(),
        ]);
        for dir in &temp_dirs {
            let part_dir = dir.path().join(RUSTFS_META_MULTIPART_BUCKET).join(&part_dir_rel);
            tokio::fs::write(part_dir.join("part.2"), b"ghost")
                .await
                .expect("write ghost part.2");
            tokio::fs::write(part_dir.join("part.2.meta.tmp"), b"ghost")
                .await
                .expect("write ghost part.2.meta.tmp");
        }

        let page = set_disks
            .list_object_parts(bucket, object, &upload.upload_id, None, 2, &opts)
            .await
            .expect("list_object_parts should succeed while filtering ghost parts");
        assert_eq!(
            page.parts.iter().map(|p| p.part_num).collect::<Vec<_>>(),
            vec![1, 3],
            "confirmed-missing ghost part 2 must be excluded from listed parts"
        );
        assert!(
            page.parts.iter().all(|p| p.etag.as_deref().is_some_and(|e| !e.is_empty())),
            "listed parts must all have non-empty etags"
        );
        assert!(!page.is_truncated, "ghost part must not trigger false truncation");
        assert_eq!(page.next_part_number_marker, Some(3));

        let first = set_disks
            .list_object_parts(bucket, object, &upload.upload_id, None, 1, &opts)
            .await
            .expect("first page");
        assert_eq!(first.parts.iter().map(|p| p.part_num).collect::<Vec<_>>(), vec![1]);
        assert!(first.is_truncated);
        assert_eq!(first.next_part_number_marker, Some(1));

        let second = set_disks
            .list_object_parts(bucket, object, &upload.upload_id, first.next_part_number_marker, 1, &opts)
            .await
            .expect("second page");
        assert_eq!(second.parts.iter().map(|p| p.part_num).collect::<Vec<_>>(), vec![3]);
        assert!(!second.is_truncated);
        assert_eq!(second.next_part_number_marker, Some(3));
    }
}
