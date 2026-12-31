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

//! `SetDisks` — one erasure set's worth of disks and the object storage logic
//! over them. Historically a single ~19.7k-line God-Object; split into a Core
//! plus borrow-based operation families during backlog#815 (Epic #728).
//!
//! Module layout after the split:
//!
//! - `mod.rs` — the `SetDisks` core struct, its construction, and the shared
//!   inherent state/helpers the operation families borrow.
//! - `ctx` — `SetDisksCtx`, the borrow context that hands operation units
//!   access to the core without cloning `Arc`s (P0, backlog#816).
//! - `core::io_primitives` — the shared low-level read/write/erasure IO
//!   primitives (metadata-fanout quorum, bitrot readers, rename/delete, quorum
//!   helpers) that the operation families call through the core (P5,
//!   backlog#820).
//! - `ops/` — one module per storage-api contract family, each
//!   `impl <Contract> for SetDisks`: `ops::object` (`ObjectIO` +
//!   `ObjectOperations`, the object read/write hot path, P6/backlog#821),
//!   `ops::heal` (`HealOperations`, P1/backlog#817), `ops::multipart`
//!   (`MultipartOperations`, P2/backlog#818), `ops::list` (`ListOperations`)
//!   and `ops::bucket` (`BucketOperations`, P3+P4/backlog#819), `ops::locking`
//!   (`NamespaceLocking` + lock helpers, P7/backlog#822).
//! - `read.rs` — the object-read operation pipeline (`get_object_*`,
//!   `read_version_optimized`) and its metadata cache, kept separate from the
//!   read primitives it drives.
//! - `metadata.rs`, `replication.rs`, `shard_source.rs` — supporting helpers.

use crate::bucket::lifecycle::lifecycle::TRANSITION_COMPLETE;
use crate::bucket::metadata_sys;
use crate::bucket::metadata_sys::ObjectLockConfigState;
use crate::bucket::object_lock::objectlock_sys::{
    check_object_lock_for_deletion_with_state, check_retention_for_modification,
    replication_write_may_pass_worm_gate_with_inbound_metadata,
};
#[cfg(test)]
use crate::bucket::replication::ReplicationState;
use crate::bucket::replication::{ReplicateDecision, ReplicationObjectBridge, ReplicationStatusType, VersionPurgeStatusType};
use crate::cluster::rpc::heal_bucket_local_on_disks;
use crate::data_usage::record_compression_total_memory;
use crate::diagnostics::get::{
    GET_CODEC_STREAMING_OBJECT_CLASS_PLAIN_SINGLE_PART, GET_METADATA_EARLY_STOP_REASON_DATA_READ_INLINE_BODY_VERIFY,
    GET_METADATA_EARLY_STOP_REASON_DATA_READ_INLINE_GEOMETRY, GET_METADATA_EARLY_STOP_REASON_DATA_READ_INLINE_IDENTITY_MISMATCH,
    GET_METADATA_EARLY_STOP_REASON_DATA_READ_INLINE_MISSING_PAYLOAD,
    GET_METADATA_EARLY_STOP_REASON_DATA_READ_INLINE_MISSING_SHARD, GET_METADATA_EARLY_STOP_REASON_DATA_READ_INLINE_SIZE,
    GET_OBJECT_PATH_BODY_CACHE, GET_OBJECT_PATH_CODEC_STREAMING, GET_OBJECT_PATH_CODEC_STREAMING_LEGACY_ENGINE,
    GET_OBJECT_PATH_CODEC_STREAMING_RUSTFS_ENGINE, GET_OBJECT_PATH_DIRECT_MEMORY, GET_OBJECT_PATH_EMPTY,
    GET_OBJECT_PATH_INLINE_DIRECT, GET_OBJECT_PATH_INTERNAL_META, GET_OBJECT_PATH_LEGACY_DUPLEX,
    GET_OBJECT_PATH_REMOTE_TRANSITION, GET_OBJECT_PATH_SET_DISK, GET_STAGE_DECODE, GET_STAGE_EMIT, GET_STAGE_INLINE_PREPARE,
    GET_STAGE_LOCK_ACQUIRE, GET_STAGE_METADATA, GET_STAGE_OBJECT_INFO, GET_STAGE_PATH_DECISION, GET_STAGE_READER_SETUP,
    classify_storage_error, get_stage_timer_if_enabled, record_get_object_pipeline_failure,
    record_get_object_pipeline_failure_for_path, record_get_stage_duration_if_enabled,
};
use crate::diagnostics::object_lock::{ObjectLockAttempt, record_lock_acquire_failure};
use crate::disk::error_reduce::{
    BUCKET_OP_IGNORED_ERRS, OBJECT_OP_IGNORED_ERRS, build_write_quorum_failure_summary, count_errs, reduce_read_quorum_errs,
    reduce_write_quorum_errs,
};
#[cfg(test)]
use crate::disk::has_part_err;
use crate::disk::{
    self, CHECK_PART_DISK_NOT_FOUND, CHECK_PART_FILE_CORRUPT, CHECK_PART_FILE_NOT_FOUND, CHECK_PART_SUCCESS, CHECK_PART_UNKNOWN,
    conv_part_err_to_int,
};
use crate::disk::{STORAGE_FORMAT_FILE, count_part_not_success};
use crate::erasure::codec::bridge::{
    CodecStreamingDecodeEngine, GET_CODEC_STREAMING_ENGINE_LEGACY, GET_CODEC_STREAMING_ENGINE_RUSTFS,
};
use crate::erasure::coding;
use crate::error::{Error, Result, is_err_version_not_found};
use crate::error::{GenericError, ObjectApiError, is_err_object_not_found};
use crate::io_support::bitrot::{create_bitrot_writer, create_bitrot_writer_with_orig_volume};
use crate::object_api::ObjectOptions;
use crate::object_api::get_object_body_cache_hook;
use crate::object_api::object_api_utils::get_raw_etag;
use crate::runtime::instance::{InstanceContext, bootstrap_ctx};
use crate::runtime::sources as runtime_sources;
#[cfg(test)]
use crate::storage_api_contracts::multipart::MultipartOperations;
use crate::storage_api_contracts::{
    bucket::{BucketInfo, BucketOperations, BucketOptions, DeleteBucketOptions, MakeBucketOptions},
    list::{StorageObjectInfoOrErr, StorageWalkOptions},
    multipart::{CompletePart, ListMultipartsInfo, ListPartsInfo, MultipartInfo, MultipartUploadResult, PartInfo},
    namespace::NamespaceLocking as _,
    object::{DeleteAccounting, DeletedObject, HTTPPreconditions, ObjectIO as _, ObjectToDelete},
    range::HTTPRangeSpec,
};
use crate::store::utils::is_reserved_or_invalid_bucket;
use crate::{
    bucket::lifecycle::bucket_lifecycle_ops::{LifecycleOps, get_transitioned_object_reader_with_tier_manager, put_restore_opts},
    cache_value::metacache_set::{ListPathRawOptions, list_path_raw},
    config::storageclass,
    disk::{
        CheckPartsResp, DeleteOptions, DiskAPI, DiskInfo, DiskInfoOptions, DiskOption, DiskStore, FileInfoVersions,
        RUSTFS_META_BUCKET, RUSTFS_META_MULTIPART_BUCKET, RUSTFS_META_TMP_BUCKET, ReadMultipleReq, ReadMultipleResp, ReadOptions,
        SnapshotLeaseToken, UpdateMetadataOpts, endpoint::Endpoint, error::DiskError, format::FormatV3,
    },
    error::{StorageError, to_object_err},
    object_api::{GetObjectReader, NamespaceLockFence, ObjectInfo, ObjectLockConfigSnapshot, PutObjReader},
    // event::name::EventName,
    services::event_notification::{EventArgs, send_event},
    store::init_format::{
        formats_match_reference_slots, get_format_erasure_in_quorum, load_format_erasure, load_format_erasure_all,
        save_format_file,
    },
};
use bytes::Bytes;
use bytesize::ByteSize;
use futures::future::join_all;
use http::HeaderMap;
use md5::{Digest as Md5Digest, Md5};
use rustfs_common::mrf_channel::{
    MrfDurableAdmissionError, MrfDurableAdmissionReceipt, MrfScope, enqueue_partial_write_intent_with_incarnation,
    mrf_delivery_enabled,
};
use rustfs_config::MI_B;
use rustfs_filemeta::metadata_keys;
use rustfs_filemeta::{
    FileInfo, FileMeta, FileMetaShallowVersion, MetaCacheEntries, MetaCacheEntry, ObjectPartInfo, RawFileInfo,
    merge_file_meta_versions,
};
use rustfs_heal_contracts::heal_channel::{
    DriveState, HealAdmissionResult, HealChannelPriority, HealItemType, HealOpts, HealRequestSource, HealScanMode,
    send_heal_request_with_admission,
};
use rustfs_io_metrics::{
    record_commit_lock_hold, record_commit_lock_local_queue_canceled, record_commit_lock_local_queue_rejected,
    record_commit_lock_wait, record_object_lock_diag_acquire_duration, record_object_lock_diag_enabled,
    record_object_lock_diag_hold_duration, record_object_lock_diag_slow_acquire, record_object_lock_diag_slow_hold,
};
use rustfs_lock::LockClient;
#[cfg(test)]
use rustfs_lock::LockManager;
use rustfs_lock::distributed_lock::same_write_voters;
use rustfs_lock::fast_lock::types::LockResult;
use rustfs_lock::{FastLockGuard, NamespaceLock, NamespaceLockGuard, NamespaceLockWrapper, ObjectKey};
use rustfs_madmin::heal_commands::{HealDriveInfo, HealResultItem, Infos};
use rustfs_object_capacity::capacity_scope::{
    CapacityScope, CapacityScopeDisk, current_dirty_generation, record_capacity_scope, record_global_dirty_scope,
};
use rustfs_s3_client::transition_api::{ObjectReader, ReaderImpl};
use rustfs_s3_types::EventName;
#[cfg(test)]
use rustfs_utils::http::SSEC_ALGORITHM_HEADER;
use rustfs_utils::http::headers::AMZ_OBJECT_TAGGING;
use rustfs_utils::http::headers::{
    CACHE_CONTROL, CONTENT_DISPOSITION, CONTENT_ENCODING, CONTENT_LANGUAGE, CONTENT_TYPE, EXPIRES,
};
use rustfs_utils::http::{
    SUFFIX_ACTUAL_OBJECT_SIZE_CAP, SUFFIX_ACTUAL_SIZE, SUFFIX_BUCKET_INCARNATION_ID, SUFFIX_COMPRESSION, SUFFIX_COMPRESSION_SIZE,
    SUFFIX_REPLICATION_SSEC_CRC, SUFFIX_RESTORE_COPYBACK, SUFFIX_RESTORE_OPERATION_ID, SUFFIX_RESTORE_WORKER_LOCK,
    contains_key_str, get_header_map, get_str, insert_str, is_object_encryption_marker, remove_header_map,
};
use rustfs_utils::{
    HashAlgorithm,
    crypto::hex,
    path::{SLASH_SEPARATOR, encode_dir_object, has_suffix, object_name_disk_identity, path_join_buf},
};
use sha2::Sha256;
use std::borrow::Cow;
use std::hash::{BuildHasher, Hash, Hasher};
use std::mem::{self};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll};
use std::time::{Instant, SystemTime, UNIX_EPOCH};
use std::{
    collections::{HashMap, HashSet},
    io::Cursor,
    path::Path,
    time::Duration,
};
use time::OffsetDateTime;
#[cfg(test)]
use tokio::sync::mpsc;
use tokio::sync::mpsc::Sender;
#[cfg(test)]
use tokio::time::timeout;
use tokio::{
    io::{AsyncRead, AsyncWrite, BufReader, ReadBuf},
    sync::RwLock,
};
use tokio_util::sync::CancellationToken;
use tracing::error;
use tracing::{Instrument, debug, info, warn};
use uuid::Uuid;

pub(super) fn restore_operation_id_from_metadata(metadata: &HashMap<String, String>) -> Result<Option<Uuid>> {
    let Some(value) = rustfs_utils::http::metadata_compat::get_consistent_str(metadata, SUFFIX_RESTORE_OPERATION_ID) else {
        if rustfs_utils::http::metadata_compat::contains_key_str(metadata, SUFFIX_RESTORE_OPERATION_ID) {
            return Err(Error::other("invalid restore operation id metadata".to_string()));
        }
        return Ok(None);
    };
    let id = Uuid::parse_str(value).map_err(|_| Error::other("invalid restore operation id metadata".to_string()))?;
    if id.is_nil() {
        return Err(Error::other("invalid restore operation id metadata".to_string()));
    }
    Ok(Some(id))
}

pub(super) fn require_restore_operation_id(metadata: &HashMap<String, String>, expected: Uuid) -> Result<()> {
    match restore_operation_id_from_metadata(metadata)? {
        Some(actual) if actual == expected => Ok(()),
        _ => Err(Error::other("restore operation id changed before copy-back".to_string())),
    }
}

pub(super) fn restore_commit_operation_id_from_metadata(metadata: &HashMap<String, String>) -> Result<Option<Uuid>> {
    if !metadata.contains_key(metadata_keys::RESTORE) {
        return Ok(None);
    }
    restore_operation_id_from_metadata(metadata)
}

async fn inspect_decommission_tier_free_version_target(
    disk: &DiskStore,
    bucket: &str,
    object: &str,
    source: &FileInfo,
) -> Result<bool> {
    let raw = match disk.read_xl(bucket, object, false).await {
        Ok(raw) => raw,
        Err(DiskError::FileNotFound | DiskError::FileVersionNotFound | DiskError::VolumeNotFound) => return Ok(false),
        Err(err) => return Err(err.into()),
    };
    let meta = FileMeta::load(&raw.buf)?;
    let source_version_id = source.version_id.filter(|version_id| !version_id.is_nil());
    let mut matching_count = 0;
    let mut all_matching_versions_equivalent = true;
    for existing in meta
        .versions
        .iter()
        .filter(|version| version.header.version_id.filter(|version_id| !version_id.is_nil()) == source_version_id)
    {
        matching_count += 1;
        let existing = existing.into_fileinfo(bucket, object, true)?;
        existing.validate_for_metadata_read()?;
        if !existing.tier_free_version() || !crate::store::tiered_data_movement_source_matches(source, &existing)? {
            all_matching_versions_equivalent = false;
        }
    }
    if matching_count == 0 {
        return Ok(false);
    }
    if matching_count == 1 && all_matching_versions_equivalent {
        return Ok(true);
    }

    Err(StorageError::DataMovementOverwriteErr(
        bucket.to_owned(),
        object.to_owned(),
        source_version_id.map(|version_id| version_id.to_string()).unwrap_or_default(),
    ))
}

fn ensure_decommission_tier_free_version_commit_fence(bucket: &str, object: &str, opts: &ObjectOptions) -> Result<()> {
    if opts
        .namespace_lock_fence
        .as_ref()
        .is_some_and(NamespaceLockFence::is_lock_lost)
        || opts
            .bucket_lifecycle_lock_fence
            .as_ref()
            .is_some_and(NamespaceLockFence::is_lock_lost)
    {
        return Err(StorageError::NamespaceLockQuorumUnavailable {
            mode: "decommission_tier_free_version_commit",
            bucket: bucket.to_string(),
            object: object.to_string(),
            required: 1,
            achieved: 0,
        });
    }

    Ok(())
}

/// Names a `bucket/object` key prefix whose best-effort rename-tail repairs
/// are not submitted. A root-heal fixture arms it so the explicit admin heal
/// remains the only owner of objects written while their target was offline.
#[cfg(feature = "e2e-test-hooks")]
const RENAME_TAIL_HEAL_SUPPRESS_PREFIX_ENV: &str = "RUSTFS_E2E_SUPPRESS_RENAME_TAIL_HEAL_PREFIX";

#[cfg(feature = "e2e-test-hooks")]
fn rename_tail_heal_suppressed_for_e2e(bucket: &str, object: Option<&str>) -> bool {
    let Some(prefix) = std::env::var(RENAME_TAIL_HEAL_SUPPRESS_PREFIX_ENV)
        .ok()
        .filter(|prefix| !prefix.is_empty())
    else {
        return false;
    };
    object.is_some_and(|object| format!("{bucket}/{object}").starts_with(&prefix))
}

impl SetDisks {
    #[cfg(feature = "dst")]
    pub fn invalidate_metadata_cache_for_dst(&self) {
        self.get_object_metadata_cache.invalidate_all();
        for g in self.get_object_metadata_cache_generations.iter() {
            g.fetch_add(1, Ordering::AcqRel);
        }
        if let Ok(mut hc) = self.disk_health_cache.try_write() {
            hc.clear();
        }
    }

    pub(super) async fn require_current_restore_operation_id(
        &self,
        bucket: &str,
        object: &str,
        opts: &ObjectOptions,
        expected: Option<Uuid>,
        mode: &str,
    ) -> Result<()> {
        let Some(expected) = expected else {
            return Ok(());
        };
        let read_opts = ObjectOptions {
            version_id: opts.version_id.clone(),
            versioned: opts.versioned,
            version_suspended: opts.version_suspended,
            no_lock: true,
            ..Default::default()
        };
        let current = self.get_object_fileinfo(bucket, object, &read_opts, true, false).await?;
        restore_operation_id_from_metadata(&current.fi().metadata)?
            .filter(|actual| *actual == expected)
            .ok_or_else(|| Error::other(format!("restore operation id changed before {mode}: expected {expected}")))?;
        Ok(())
    }
}

type ObjectInfoOrErr = StorageObjectInfoOrErr<ObjectInfo, Error>;
type WalkOptions = StorageWalkOptions<fn(&FileInfo) -> bool>;
type InlineBitrotReader = coding::BitrotReader<crate::io_support::bitrot::ShardReader>;

const LOG_COMPONENT_ECSTORE: &str = "ecstore";
const LOG_SUBSYSTEM_SET_DISK: &str = "set_disk";
const EVENT_SET_DISK_MULTIPART: &str = "set_disk_multipart";
const COMPLETE_MULTIPART_PART_MISSING: &str = "part_missing";
const COMPLETE_MULTIPART_PART_READ_QUORUM_UNAVAILABLE: &str = "read_quorum_unavailable";
const COMPLETE_MULTIPART_PART_ERROR: &str = "part_error";
const MULTIPART_WRITE_QUORUM_UPLOAD_METADATA: &str = "upload_metadata";
const MULTIPART_WRITE_QUORUM_WRITER_SETUP: &str = "writer_setup";
const MULTIPART_WRITE_QUORUM_RENAME_PART: &str = "rename_part";
const EVENT_SET_DISK_WRITE: &str = "set_disk_write";
const EVENT_SET_DISK_HEAL: &str = "set_disk_heal";
const EVENT_SET_DISK_COMMIT_TAIL_SLOW: &str = "set_disk_commit_tail_slow";
const EVENT_SET_DISK_RENAME_TAIL_DRAIN_FAILED: &str = "set_disk_rename_tail_drain_failed";
const EVENT_SET_DISK_PUT_OBJECT_STAGE_SUMMARY: &str = "set_disk_put_object_stage_summary";
const EVENT_SET_DISK_ORPHAN_PURGE_SKIPPED: &str = "set_disk_orphan_purge_skipped";
const SET_DISK_COMMIT_TAIL_WARN_THRESHOLD_MS: u128 = 5_000;
const ENV_RUSTFS_PUT_LARGE_BATCH_MIN_SIZE_BYTES: &str = "RUSTFS_PUT_LARGE_BATCH_MIN_SIZE_BYTES";
const DEFAULT_RUSTFS_PUT_LARGE_BATCH_MIN_SIZE_BYTES: usize = 64 * 1024 * 1024;
static CACHED_PUT_LARGE_BATCH_MIN_SIZE_BYTES: OnceLock<usize> = OnceLock::new();
const ENV_RUSTFS_MULTIPART_PUT_LARGE_BATCH_MIN_SIZE_BYTES: &str = "RUSTFS_MULTIPART_PUT_LARGE_BATCH_MIN_SIZE_BYTES";
const DEFAULT_RUSTFS_MULTIPART_PUT_LARGE_BATCH_MIN_SIZE_BYTES: usize = 128 * 1024 * 1024;
static CACHED_MULTIPART_PUT_LARGE_BATCH_MIN_SIZE_BYTES: OnceLock<usize> = OnceLock::new();

use crate::io_support::rio::HashReader;

pub const DEFAULT_READ_BUFFER_SIZE: usize = MI_B; // 1 MiB = 1024 * 1024;
pub const MAX_PARTS_COUNT: usize = 10000;
pub(crate) use crate::disk::multipart_index::{RUSTFS_MULTIPART_BUCKET_KEY, RUSTFS_MULTIPART_OBJECT_KEY};
pub(crate) const DATA_MOVEMENT_MULTIPART_PREFIX: &str = "data-movement";
const ENV_ISSUE3031_DIAG_ENABLE: &str = "RUSTFS_ISSUE3031_DIAG_ENABLE";

/// Validate disk metadata at a boundary that may legitimately return a delete
/// marker. Disk/RPC decode boundaries perform the full collection validation
/// once; repeated quorum passes use the cheap erasure-geometry predicate for
/// payload entries and the canonical marker predicate for pure delete markers.
pub(in crate::set_disk) fn file_info_is_valid_for_metadata(file_info: &FileInfo) -> bool {
    file_info.has_valid_metadata_shape()
}

#[inline(always)]
pub(in crate::set_disk) fn is_commit_lock_metric_op(op: &'static str) -> bool {
    matches!(op, "put_object_commit" | "delete_object" | "complete_multipart_upload_commit")
}

/// Environment variable controlling whether `SetDisks` serializes concurrent
/// same-node exclusive object write-lock attempts through a bounded, cancellable
/// per-object wait queue before fanning out distributed quorum votes.
pub const ENV_COMMIT_LOCK_LOCAL_QUEUE_ENABLE: &str = "RUSTFS_COMMIT_LOCK_LOCAL_QUEUE_ENABLE";
pub const DEFAULT_COMMIT_LOCK_LOCAL_QUEUE_ENABLE: bool = true;

/// Maximum pending local waiters allowed per normalized object key (excluding
/// the 1 active local holder) before new arrivals fail cleanly with timeout.
pub const ENV_COMMIT_LOCK_LOCAL_QUEUE_MAX_WAITERS: &str = "RUSTFS_COMMIT_LOCK_LOCAL_QUEUE_MAX_WAITERS";
pub const DEFAULT_COMMIT_LOCK_LOCAL_QUEUE_MAX_WAITERS: usize = 512;

const COMMIT_LOCK_WAIT_QUEUE_SHARDS: usize = 64;

fn is_commit_lock_local_queue_enabled() -> bool {
    #[cfg(test)]
    {
        rustfs_utils::get_env_bool(ENV_COMMIT_LOCK_LOCAL_QUEUE_ENABLE, DEFAULT_COMMIT_LOCK_LOCAL_QUEUE_ENABLE)
    }
    #[cfg(not(test))]
    {
        static CACHED: OnceLock<bool> = OnceLock::new();
        *CACHED.get_or_init(|| {
            rustfs_utils::get_env_bool(ENV_COMMIT_LOCK_LOCAL_QUEUE_ENABLE, DEFAULT_COMMIT_LOCK_LOCAL_QUEUE_ENABLE)
        })
    }
}

fn get_commit_lock_local_queue_max_waiters() -> usize {
    #[cfg(test)]
    {
        rustfs_utils::get_env_usize(ENV_COMMIT_LOCK_LOCAL_QUEUE_MAX_WAITERS, DEFAULT_COMMIT_LOCK_LOCAL_QUEUE_MAX_WAITERS)
    }
    #[cfg(not(test))]
    {
        static CACHED: OnceLock<usize> = OnceLock::new();
        *CACHED.get_or_init(|| {
            rustfs_utils::get_env_usize(ENV_COMMIT_LOCK_LOCAL_QUEUE_MAX_WAITERS, DEFAULT_COMMIT_LOCK_LOCAL_QUEUE_MAX_WAITERS)
        })
    }
}

#[derive(Debug)]
struct CommitWaitEntry {
    semaphore: Arc<tokio::sync::Semaphore>,
    /// Mutated exclusively while holding the owning shard's `parking_lot::Mutex`.
    in_flight: std::sync::atomic::AtomicUsize,
}

type CommitWaitShard = parking_lot::Mutex<HashMap<ObjectKey, Arc<CommitWaitEntry>>>;

#[derive(Debug)]
pub(crate) struct CommitLockWaitQueue {
    shards: Box<[CommitWaitShard]>,
    hash_builder: std::collections::hash_map::RandomState,
}

impl Default for CommitLockWaitQueue {
    fn default() -> Self {
        Self::new()
    }
}

impl CommitLockWaitQueue {
    pub(crate) fn new() -> Self {
        let shards = (0..COMMIT_LOCK_WAIT_QUEUE_SHARDS)
            .map(|_| parking_lot::Mutex::new(HashMap::new()))
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Self {
            shards,
            hash_builder: std::collections::hash_map::RandomState::new(),
        }
    }

    #[inline]
    fn shard_index(&self, key: &ObjectKey) -> usize {
        (self.hash_builder.hash_one(key) as usize) & (COMMIT_LOCK_WAIT_QUEUE_SHARDS - 1)
    }

    fn release_in_flight(&self, shard_idx: usize, key: &ObjectKey, entry: &Arc<CommitWaitEntry>) {
        let mut shard = self.shards[shard_idx].lock();
        let prev = entry.in_flight.fetch_sub(1, Ordering::AcqRel);
        debug_assert!(prev >= 1, "CommitWaitEntry in_flight underflow");
        if prev == 1 && shard.get(key).is_some_and(|current| Arc::ptr_eq(current, entry)) {
            shard.remove(key);
        }
    }

    async fn acquire(
        self: &Arc<Self>,
        key: ObjectKey,
        op: &'static str,
        acquire_timeout: Duration,
        deadline: tokio::time::Instant,
    ) -> std::result::Result<(LocalCommitQueueGuard, bool, Duration), rustfs_lock::error::LockError> {
        let max_in_flight = get_commit_lock_local_queue_max_waiters().saturating_add(1);
        let shard_idx = self.shard_index(&key);
        let (entry, local_contended) = {
            let mut shard = self.shards[shard_idx].lock();
            if let Some(existing) = shard.get(&key) {
                let current = existing.in_flight.load(Ordering::Acquire);
                if current >= max_in_flight {
                    record_commit_lock_local_queue_rejected(op);
                    return Err(rustfs_lock::error::LockError::timeout(key.to_string(), acquire_timeout));
                }
                existing.in_flight.store(current + 1, Ordering::Release);
                (Arc::clone(existing), current > 0)
            } else {
                let entry = Arc::new(CommitWaitEntry {
                    semaphore: Arc::new(tokio::sync::Semaphore::new(1)),
                    in_flight: std::sync::atomic::AtomicUsize::new(1),
                });
                shard.insert(key.clone(), Arc::clone(&entry));
                (entry, false)
            }
        };

        let wait_start = Instant::now();
        let mut slot_guard = CommitWaitSlotGuard {
            queue: Arc::clone(self),
            shard_idx,
            key: key.clone(),
            entry: Arc::clone(&entry),
            op,
            armed: true,
            timed_out: false,
        };

        let semaphore = Arc::clone(&entry.semaphore);
        match tokio::time::timeout_at(deadline, semaphore.acquire_owned()).await {
            Ok(Ok(permit)) => {
                slot_guard.armed = false;
                drop(slot_guard);
                let local_wait = wait_start.elapsed();
                Ok((
                    LocalCommitQueueGuard {
                        queue: Arc::clone(self),
                        shard_idx,
                        key,
                        entry,
                        permit: Some(permit),
                    },
                    local_contended,
                    local_wait,
                ))
            }
            Ok(Err(_closed)) => {
                slot_guard.timed_out = true;
                drop(slot_guard);
                Err(rustfs_lock::error::LockError::internal(
                    "local commit wait queue semaphore closed unexpectedly",
                ))
            }
            Err(_elapsed) => {
                slot_guard.timed_out = true;
                drop(slot_guard);
                Err(rustfs_lock::error::LockError::timeout(key.to_string(), acquire_timeout))
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn active_key_count(&self) -> usize {
        self.shards.iter().map(|shard| shard.lock().len()).sum()
    }
}

struct CommitWaitSlotGuard {
    queue: Arc<CommitLockWaitQueue>,
    shard_idx: usize,
    key: ObjectKey,
    entry: Arc<CommitWaitEntry>,
    op: &'static str,
    armed: bool,
    timed_out: bool,
}

impl Drop for CommitWaitSlotGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        if !self.timed_out {
            record_commit_lock_local_queue_canceled(self.op);
        }
        self.queue.release_in_flight(self.shard_idx, &self.key, &self.entry);
    }
}

pub(crate) struct LocalCommitQueueGuard {
    queue: Arc<CommitLockWaitQueue>,
    shard_idx: usize,
    key: ObjectKey,
    entry: Arc<CommitWaitEntry>,
    permit: Option<tokio::sync::OwnedSemaphorePermit>,
}

impl Drop for LocalCommitQueueGuard {
    fn drop(&mut self) {
        self.queue.release_in_flight(self.shard_idx, &self.key, &self.entry);
        drop(self.permit.take());
    }
}

struct ObjectLockDiagGuard {
    /// Declared before `local_queue_guard` so Rust's field-drop order initiates
    /// distributed lock release (`DistributedLockGuard::drop`) before waking the
    /// next local queued writer on the same key.
    guard: NamespaceLockGuard,
    local_queue_guard: Option<LocalCommitQueueGuard>,
    enabled: bool,
    commit_metrics_tracked: bool,
    contended: bool,
    vote_rpcs_dispatched: u32,
    op: &'static str,
    bucket: Option<String>,
    object: Option<String>,
    owner: Option<String>,
    mode: &'static str,
    acquired_at: Instant,
    _attempt: ObjectLockAttempt,
    _local_writer_gate: Option<tokio::sync::OwnedMutexGuard<()>>,
}

type PutCommitKeyGateKey = (String, String, String);
type PutCommitKeyGateMap = HashMap<PutCommitKeyGateKey, std::sync::Weak<tokio::sync::Mutex<()>>>;

static LOCAL_PUT_COMMIT_KEY_GATES: std::sync::LazyLock<std::sync::Mutex<PutCommitKeyGateMap>> =
    std::sync::LazyLock::new(|| std::sync::Mutex::new(HashMap::new()));

fn local_put_commit_key_gate(namespace: &str, bucket: &str, object: &str) -> Arc<tokio::sync::Mutex<()>> {
    let key = (
        namespace.to_string(),
        bucket.to_string(),
        rustfs_utils::path::object_name_disk_identity(object).into_owned(),
    );
    let mut gates = LOCAL_PUT_COMMIT_KEY_GATES
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if let Some(existing) = gates.get(&key).and_then(std::sync::Weak::upgrade) {
        return existing;
    }
    if gates.len() > 4096 {
        gates.retain(|_, weak| weak.strong_count() > 0);
    }
    let created = Arc::new(tokio::sync::Mutex::new(()));
    gates.insert(key, Arc::downgrade(&created));
    created
}

impl ObjectLockDiagGuard {
    fn new(
        guard: NamespaceLockGuard,
        enabled: bool,
        op: &'static str,
        bucket: Option<String>,
        object: Option<String>,
        owner: Option<String>,
        mode: &'static str,
    ) -> Self {
        let stats = guard.acquire_stats();
        Self {
            guard,
            local_queue_guard: None,
            enabled,
            commit_metrics_tracked: mode == "write" && is_commit_lock_metric_op(op),
            contended: stats.contended,
            vote_rpcs_dispatched: stats.vote_rpcs_dispatched,
            op,
            bucket,
            object,
            owner,
            mode,
            acquired_at: Instant::now(),
            _attempt: ObjectLockAttempt::default(),
            _local_writer_gate: None,
        }
    }

    fn with_local_queue_guard(mut self, local_queue_guard: Option<LocalCommitQueueGuard>) -> Self {
        self.local_queue_guard = local_queue_guard;
        self
    }

    fn with_local_contention(mut self, local_contended: bool) -> Self {
        self.contended |= local_contended;
        self
    }

    fn with_attempt(mut self, attempt: ObjectLockAttempt) -> Self {
        self._attempt = attempt;
        self
    }

    pub(in crate::set_disk) fn contended(&self) -> bool {
        self.contended
    }

    pub(in crate::set_disk) fn vote_rpcs_dispatched(&self) -> u32 {
        self.vote_rpcs_dispatched
    }

    fn with_local_writer_gate(mut self, gate: Option<tokio::sync::OwnedMutexGuard<()>>) -> Self {
        self._local_writer_gate = gate;
        self
    }

    /// Whether the underlying namespace lock's heartbeat has observed a
    /// refresh-quorum loss (backlog#899 Phase 2). Callers fence their commit
    /// point on this so a stale lock holder does not race a double-write.
    fn is_lock_lost(&self) -> bool {
        self.guard.is_lock_lost()
    }
}

impl Drop for ObjectLockDiagGuard {
    fn drop(&mut self) {
        if self.guard.is_released() {
            return;
        }

        let hold = self.acquired_at.elapsed();
        if self.commit_metrics_tracked {
            record_commit_lock_hold(self.op, self.contended, hold);
        }
        if !self.enabled {
            return;
        }

        if self.op == "put_object_commit" && self.mode == "write" && rustfs_io_metrics::put_stage_metrics_enabled() {
            rustfs_io_metrics::record_put_object_stage_duration(
                rustfs_io_metrics::PUT_STAGE_PUT_OBJECT_COMMIT_NAMESPACE_LOCK_HELD,
                hold.as_secs_f64() * 1000.0,
            );
        }
        record_object_lock_diag_hold_duration(self.op, self.mode, hold);
        let threshold = get_object_lock_diag_slow_hold_threshold();
        if hold >= threshold {
            record_object_lock_diag_slow_hold(self.op, self.mode);
            warn!(
                target: "rustfs_ecstore::object_lock_diag",
                op = self.op,
                bucket = %self.bucket.as_deref().unwrap_or_default(),
                object = %self.object.as_deref().unwrap_or_default(),
                mode = self.mode,
                owner = %self.owner.as_deref().unwrap_or_default(),
                hold_ms = hold.as_millis(),
                threshold_ms = threshold.as_millis(),
                "object namespace lock held longer than threshold"
            );
        }
    }
}

struct SetDiskLockGuardedReader {
    inner: Box<dyn AsyncRead + Unpin + Send + Sync>,
    guard: Option<ObjectLockDiagGuard>,
}

impl AsyncRead for SetDiskLockGuardedReader {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
        let had_capacity = buf.remaining() > 0;
        let filled_before = buf.filled().len();
        let poll = Pin::new(&mut self.inner).poll_read(cx, buf);
        if had_capacity && matches!(poll, Poll::Ready(Ok(()))) && buf.filled().len() == filled_before {
            self.guard.take();
        }
        poll
    }
}

fn finish_set_disk_read_lock(
    mut reader: GetObjectReader,
    read_lock_guard: Option<ObjectLockDiagGuard>,
    bucket: &str,
    object: &str,
) -> GetObjectReader {
    if reader.buffered_body.is_some() {
        release_materialized_read_lock(bucket, object, read_lock_guard);
        return reader;
    }

    if let Some(guard) = read_lock_guard {
        reader.stream = Box::new(SetDiskLockGuardedReader {
            inner: reader.stream,
            guard: Some(guard),
        });
    }
    reader
}

fn release_materialized_read_lock(bucket: &str, object: &str, read_lock_guard: Option<ObjectLockDiagGuard>) {
    if read_lock_guard.is_some() {
        let lock_id = format!("{}:{}", bucket, object);
        record_lock_release(bucket, object, &lock_id, "read");
        metrics::counter!("rustfs.lock.release.early.total", "type" => "read").increment(1);
    }
    drop(read_lock_guard);
}

const MULTIPART_GENERATED_VERSION_SUFFIX: &str = "multipart-generated-version-id";

pub(crate) fn strip_internal_multipart_metadata(metadata: &mut HashMap<String, String>) {
    metadata.remove(RUSTFS_MULTIPART_BUCKET_KEY);
    metadata.remove(RUSTFS_MULTIPART_OBJECT_KEY);
    rustfs_utils::http::metadata_compat::remove_str(metadata, MULTIPART_GENERATED_VERSION_SUFFIX);
    rustfs_utils::http::metadata_compat::remove_str(metadata, SUFFIX_BUCKET_INCARNATION_ID);
}

pub(crate) fn should_persist_encryption_original_size(metadata: &HashMap<String, String>) -> bool {
    metadata.keys().any(|key| is_object_encryption_marker(key))
}

/// Reject ambiguous part sizes unless the upload records a transformation.
pub(crate) fn multipart_part_logical_size(stored_size: usize, actual_size: i64, transformed: bool) -> Option<usize> {
    let actual_size = usize::try_from(actual_size).ok()?;
    (transformed || actual_size == stored_size).then_some(actual_size)
}

/// Per-set memoized capacity dirty scope.
///
/// The disk endpoint/path identity of each slot in a set is immutable for the
/// set's lifetime (heal replaces the [`DiskStore`] instance but keeps the same
/// endpoint and root), so the dirty scope only needs to be built once instead
/// of allocating a `String` per online disk on every successful write
/// (backlog#1315). Slots are filled lazily as disks are observed online; once
/// every slot has contributed, `complete` latches and the hot path returns the
/// shared `Arc` without any scan.
#[derive(Default, Debug)]
struct CapacityScopeCache {
    /// Per-slot resolved disk identity; `None` slots have not been seen online.
    slots: Vec<Option<CapacityScopeDisk>>,
    /// Deduplicated scope covering every slot resolved so far.
    scope: Option<Arc<CapacityScope>>,
    /// Latches once every slot is resolved; the scope is then stable.
    complete: bool,
}

impl CapacityScopeCache {
    /// Whether `disks` contains an online disk whose slot has not been recorded
    /// yet. Read-only, allocation-free (used under the read lock).
    fn has_unresolved_slot(&self, disks: &[Option<DiskStore>]) -> bool {
        disks
            .iter()
            .enumerate()
            .any(|(idx, disk)| disk.is_some() && self.slots.get(idx).is_none_or(|slot| slot.is_none()))
    }
}

impl SetDisks {
    /// Return the memoized dirty scope for this set, resolving any newly-online
    /// slots first. Steady-state writes hit the fast path (a read lock and an
    /// `Arc` clone) with no per-disk `String` allocation.
    fn capacity_scope(&self, disks: &[Option<DiskStore>]) -> Arc<CapacityScope> {
        {
            let cache = self.capacity_scope_cache.read().unwrap_or_else(|p| p.into_inner());
            if let Some(scope) = cache.scope.as_ref()
                && (cache.complete || !cache.has_unresolved_slot(disks))
            {
                return scope.clone();
            }
        }
        self.resolve_capacity_scope(disks)
    }

    /// Slow path: fill newly-observed slots and rebuild the deduplicated scope.
    fn resolve_capacity_scope(&self, disks: &[Option<DiskStore>]) -> Arc<CapacityScope> {
        let mut cache = self.capacity_scope_cache.write().unwrap_or_else(|p| p.into_inner());
        if cache.slots.len() < self.set_drive_count {
            cache.slots.resize(self.set_drive_count, None);
        }

        let mut changed = false;
        for (idx, disk) in disks.iter().enumerate() {
            let Some(slot) = cache.slots.get_mut(idx) else {
                break;
            };
            if slot.is_some() {
                continue;
            }
            if let Some(disk) = disk {
                *slot = Some(CapacityScopeDisk {
                    endpoint: disk.endpoint().to_string(),
                    drive_path: disk.to_string(),
                });
                changed = true;
            }
        }

        if changed || cache.scope.is_none() {
            let mut unique = HashSet::with_capacity(cache.slots.len());
            let mut scoped_disks = Vec::with_capacity(cache.slots.len());
            for slot in cache.slots.iter().flatten() {
                if unique.insert(slot.clone()) {
                    scoped_disks.push(slot.clone());
                }
            }
            cache.complete = !cache.slots.is_empty() && cache.slots.iter().all(|slot| slot.is_some());
            cache.scope = Some(Arc::new(CapacityScope { disks: scoped_disks }));
        }

        cache.scope.clone().unwrap_or_else(|| Arc::new(CapacityScope::default()))
    }

    /// Record the set's dirty scope after a successful write.
    ///
    /// The global dirty registry is only upgraded on the first write of each
    /// registry generation: once this set has marked its disks, subsequent
    /// writes skip the global mutex until a refresh drain advances the
    /// generation, forcing a re-mark (backlog#1315). The scope-token registry
    /// (multipart completion) still records per token so the app-side write
    /// settle can consume it.
    fn record_capacity_scope_if_needed(&self, scope_token: Option<Uuid>, disks: &[Option<DiskStore>]) {
        let scope = self.capacity_scope(disks);
        if scope.disks.is_empty() {
            return;
        }

        let generation = current_dirty_generation();
        if self.capacity_dirty_generation.load(Ordering::Acquire) != generation {
            // First write of this generation (or after a drain): upgrade the
            // global registry and cache the generation observed under its lock.
            let observed = record_global_dirty_scope((*scope).clone());
            self.capacity_dirty_generation.store(observed, Ordering::Release);
        }

        if let Some(token) = scope_token {
            record_capacity_scope(token, (*scope).clone());
        }
    }

    /// Mark healed disks dirty from the (infrequent) heal path.
    ///
    /// Heal passes disks in erasure-distribution order (`shuffle_disks`), not
    /// physical-slot order, so they must not seed the slot-indexed memo — doing
    /// so could record a disk under the wrong slot and drop another from the
    /// steady-state scope. Heal therefore builds an ad-hoc scope from the disks
    /// it actually rewrote and marks the global registry directly. This runs at
    /// heal frequency, so it does not use the per-generation skip fast-path
    /// (backlog#1315).
    fn record_healed_capacity_scope(&self, disks: &[Option<DiskStore>]) {
        let scope = capacity_scope_from_disks(disks);
        if scope.disks.is_empty() {
            return;
        }
        // Do not advance the set's generation marker here: this ad-hoc scope is
        // only the subset of disks heal rewrote, whereas the marker asserts the
        // full set was marked. Leaving the marker untouched keeps the next write
        // free to upgrade the full-set scope if it has not been marked yet.
        let _ = record_global_dirty_scope(scope);
    }
}

/// Build an ad-hoc, deduplicated dirty scope from `disks`. Used where the
/// per-set generation fast path is intentionally bypassed: heal rewrites and
/// an early-ACK tail whose first mark was drained before it completed.
fn capacity_scope_from_disks(disks: &[Option<DiskStore>]) -> CapacityScope {
    let mut unique = HashSet::with_capacity(disks.len());
    let mut scoped_disks = Vec::with_capacity(disks.len());
    for disk in disks.iter().flatten() {
        let scope_disk = CapacityScopeDisk {
            endpoint: disk.endpoint().to_string(),
            drive_path: disk.to_string(),
        };
        if unique.insert(scope_disk.clone()) {
            scoped_disks.push(scope_disk);
        }
    }
    CapacityScope { disks: scoped_disks }
}

/// Get the duplex buffer size from environment variable or use default.
///
/// This function reads `RUSTFS_DUPLEX_BUFFER_SIZE` environment variable
/// to allow runtime configuration of the duplex pipe buffer size.
/// A larger buffer (e.g., 4MB) helps prevent backpressure-related hangs
/// when reading large objects (20-26MB) under high concurrency.
///
/// Default: 4MB (4 * 1024 * 1024 bytes)
/// Get duplex buffer size from environment variable.
///
/// **Deprecated**: Use `adaptive_duplex_buffer_size()` for object-size-aware sizing.
pub fn get_duplex_buffer_size() -> usize {
    static CACHED: OnceLock<usize> = OnceLock::new();
    *CACHED.get_or_init(|| {
        rustfs_utils::get_env_usize(
            rustfs_config::ENV_OBJECT_DUPLEX_BUFFER_SIZE,
            rustfs_config::DEFAULT_OBJECT_DUPLEX_BUFFER_SIZE,
        )
        .max(1)
    })
}

/// Get adaptive duplex buffer size based on object size.
///
/// Smaller objects get smaller buffers to reduce memory waste.
/// Larger objects get larger buffers to prevent backpressure.
fn adaptive_duplex_buffer_size(object_size: i64) -> usize {
    const KB: usize = 1024;
    const MB: usize = 1024 * 1024;
    let target = match object_size {
        0..=131_072 => 64 * KB,             // <= 128KB: 64KB
        131_073..=1_048_576 => 512 * KB,    // <= 1MB: reduce duplex backpressure without a 1MB pipe per request
        1_048_577..=16_777_216 => MB,       // <= 16MB: 1MB
        16_777_217..=268_435_456 => 4 * MB, // <= 256MB: 4MB
        _ => 8 * MB,                        // > 256MB: 8MB
    };
    let object_cap = usize::try_from(object_size).ok().filter(|size| *size > 0).unwrap_or(target);
    let configured = get_duplex_buffer_size();
    // An explicit `RUSTFS_OBJECT_DUPLEX_BUFFER_SIZE` above the default raises the
    // pipe for large objects (so the decoder can run a whole erasure block ahead
    // of a slow consumer); the default or a smaller value only caps it.
    let target = if configured > rustfs_config::DEFAULT_OBJECT_DUPLEX_BUFFER_SIZE && object_size > 268_435_456 {
        configured
    } else {
        target
    };
    target.min(object_cap.max(64 * KB)).min(configured)
}

fn adaptive_get_duplex_capacity(
    object_size: i64,
    class: GetCodecStreamingObjectClass,
    opts: &ObjectOptions,
    disks: &[Option<DiskStore>],
    budget: &read_budget::InFlightReadBudget,
) -> usize {
    let capacity = adaptive_duplex_buffer_size(object_size);
    // The producer has not started yet. Reservations here belong to other
    // reads. Keep the larger read-ahead window for an isolated request.
    if (2_097_153..=8_388_608).contains(&object_size)
        && class == GetCodecStreamingObjectClass::PlainSinglePart
        && opts.part_number.is_none()
        && opts.get_object_sink.is_none()
        && disks.len() >= 4
        && budget.in_flight_bytes() >= 2 * 1024 * 1024
        && disks.iter().all(|disk| disk.as_ref().is_some_and(|disk| disk.is_local()))
    {
        capacity.min(256 * 1024)
    } else {
        capacity
    }
}

// ============================================================================
// GET Optimization Configuration
//
// All GET performance optimization flags are consolidated here.
// Each flag uses `OnceLock` for caching — env var changes require process restart.
// Each flag has a corresponding `*_ROLLOUT_PCT` for percentage-based gradual rollout.
// ============================================================================

#[allow(dead_code, reason = "asserted by this file's tests (backlog#1823)")]
const DISK_ONLINE_TIMEOUT: Duration = Duration::from_secs(1);
#[allow(dead_code, reason = "asserted by this file's tests (backlog#1823)")]
const DISK_HEALTH_CACHE_TTL: Duration = Duration::from_millis(750);
const GET_OBJECT_METADATA_CACHE_TTL: Duration = Duration::from_secs(2); // Increased from 250ms to 2s
const DEFAULT_GET_OBJECT_METADATA_CACHE_MAX_ENTRIES: usize = 32768; // Increased from 4096 to 32768
const ENV_RUSTFS_GET_OBJECT_METADATA_CACHE_MAX_ENTRIES: &str = "RUSTFS_GET_OBJECT_METADATA_CACHE_MAX_ENTRIES";
#[cfg(any(test, feature = "e2e-test-hooks"))]
const ENV_RUSTFS_EXPERIMENTAL_GET_OBJECT_METADATA_CACHE_DISTRIBUTED_PROOF_ENABLE: &str =
    "RUSTFS_EXPERIMENTAL_GET_OBJECT_METADATA_CACHE_DISTRIBUTED_PROOF_ENABLE";
#[cfg(any(test, feature = "e2e-test-hooks"))]
const DEFAULT_RUSTFS_EXPERIMENTAL_GET_OBJECT_METADATA_CACHE_DISTRIBUTED_PROOF_ENABLE: bool = false;
const GET_OBJECT_METADATA_CACHE_FENCE_SHARDS: u16 = 16384;

// --- Codec Streaming Configuration ---

const ENV_RUSTFS_GET_CODEC_STREAMING_ENABLE: &str = "RUSTFS_GET_CODEC_STREAMING_ENABLE";
// Emergency kill-switch, not the primary enablement knob. The single switch that
// turns codec streaming on/off is `RUSTFS_GET_CODEC_STREAMING_ROLLOUT` (default
// `auto`). This flag defaults to `true` and only exists to force-disable the fast
// path regardless of rollout (set to `false`). Body/header compatibility is
// confirmed by the GET codec-streaming parity e2e net + bench A/B (backlog#1183),
// so it no longer gates enablement. See `get_codec_streaming_reader_gate`.
const DEFAULT_RUSTFS_GET_CODEC_STREAMING_ENABLE: bool = true;

const ENV_RUSTFS_GET_CODEC_STREAMING_MIN_SIZE: &str = "RUSTFS_GET_CODEC_STREAMING_MIN_SIZE";
// Meet the direct-memory path at its default ceiling. Codec streaming remains
// rollout-gated and starts where the eager small-object path ends.
const DEFAULT_RUSTFS_GET_CODEC_STREAMING_MIN_SIZE: usize = DEFAULT_RUSTFS_GET_SMALL_OBJECT_DIRECT_MEMORY_THRESHOLD;
const ENV_RUSTFS_GET_CODEC_STREAMING_RUSTFS_MIN_SIZE: &str = "RUSTFS_GET_CODEC_STREAMING_RUSTFS_MIN_SIZE";
const DEFAULT_RUSTFS_GET_CODEC_STREAMING_RUSTFS_MIN_SIZE: usize = DEFAULT_RUSTFS_GET_CODEC_STREAMING_MIN_SIZE;

const ENV_RUSTFS_GET_CODEC_STREAMING_ENGINE: &str = "RUSTFS_GET_CODEC_STREAMING_ENGINE";
const DEFAULT_RUSTFS_GET_CODEC_STREAMING_ENGINE: &str = GET_CODEC_STREAMING_ENGINE_LEGACY;

// Primary single switch for the codec-streaming GET fast path. `auto` (default)
// selects codec streaming only on the small-parity erasure layouts and large
// objects where the legacy duplex reader is slower (see
// `codec_streaming_auto_preferred`); `off` keeps GET on the legacy duplex path;
// `on` (aliases `full`/`production`, plus the legacy `internal`/`benchmark`)
// opts it in for every eligible object. Combine with `..._ROLLOUT_PCT` for a
// partial (percentage-based) rollout.
const ENV_RUSTFS_GET_CODEC_STREAMING_ROLLOUT: &str = "RUSTFS_GET_CODEC_STREAMING_ROLLOUT";
const DEFAULT_RUSTFS_GET_CODEC_STREAMING_ROLLOUT: &str = "auto";

// Auto-rollout selection bounds. The codec reader's bounded verification path
// targets large-object reads on small-parity layouts (1+1, 2+1 and 2+2): healthy
// surplus stripes perform no speculative hashing or replay copies when the
// prefix verifier is installed. Sets with three or more data shards and
// parity-free EC:0 keep the legacy duplex reader.
const CODEC_STREAMING_AUTO_MAX_DATA_SHARDS: usize = 2;
const CODEC_STREAMING_AUTO_MIN_OBJECT_BYTES: i64 = 64 * 1024 * 1024;

const ENV_RUSTFS_GET_CODEC_STREAMING_BODY_COMPAT_CONFIRMED: &str = "RUSTFS_GET_CODEC_STREAMING_BODY_COMPAT_CONFIRMED";
const ENV_RUSTFS_GET_CODEC_STREAMING_HEADER_COMPAT_CONFIRMED: &str = "RUSTFS_GET_CODEC_STREAMING_HEADER_COMPAT_CONFIRMED";

const ENV_RUSTFS_GET_CODEC_STREAMING_ROLLOUT_PCT: &str = "RUSTFS_GET_CODEC_STREAMING_ROLLOUT_PCT";
const DEFAULT_RUSTFS_GET_CODEC_STREAMING_ROLLOUT_PCT: u32 = 100;

const ENV_RUSTFS_GET_CODEC_STREAMING_MULTIPART_ENABLE: &str = "RUSTFS_GET_CODEC_STREAMING_MULTIPART_ENABLE";
const DEFAULT_RUSTFS_GET_CODEC_STREAMING_MULTIPART_ENABLE: bool = false;

const ENV_RUSTFS_GET_CODEC_STREAMING_MULTIPART_MAX_PARTS: &str = "RUSTFS_GET_CODEC_STREAMING_MULTIPART_MAX_PARTS";
const DEFAULT_RUSTFS_GET_CODEC_STREAMING_MULTIPART_MAX_PARTS: usize = 256;

const ENV_RUSTFS_GET_CODEC_STREAMING_DATA_BLOCKS_FIRST_ENABLE: &str = "RUSTFS_GET_CODEC_STREAMING_DATA_BLOCKS_FIRST_ENABLE";
const DEFAULT_RUSTFS_GET_CODEC_STREAMING_DATA_BLOCKS_FIRST_ENABLE: bool = false;
const ENV_RUSTFS_GET_CODEC_STREAMING_DATA_BLOCKS_FIRST_MAX_SIZE: &str = "RUSTFS_GET_CODEC_STREAMING_DATA_BLOCKS_FIRST_MAX_SIZE";
const DEFAULT_RUSTFS_GET_CODEC_STREAMING_DATA_BLOCKS_FIRST_MAX_SIZE: usize = 512 * 1024;

const ENV_RUSTFS_GET_SMALL_OBJECT_DIRECT_MEMORY: &str = "RUSTFS_GET_SMALL_OBJECT_DIRECT_MEMORY";
// On by default (rustfs/backlog#1802): a small object whose data shards are
// inlined in xl.meta is reassembled straight from the already-resolved
// metadata, skipping the Erasure reconstruct pipeline. The path has a complete
// fallback — if the inline reassembly returns None, the GET proceeds through
// the normal shard-read pipeline, so a miss is correctness-neutral. Set to
// `false` to force the legacy path (kill switch).
const DEFAULT_RUSTFS_GET_SMALL_OBJECT_DIRECT_MEMORY: bool = true;
const ENV_RUSTFS_GET_SMALL_OBJECT_DIRECT_MEMORY_THRESHOLD: &str = "RUSTFS_GET_SMALL_OBJECT_DIRECT_MEMORY_THRESHOLD";
const DEFAULT_RUSTFS_GET_SMALL_OBJECT_DIRECT_MEMORY_THRESHOLD: usize = 128 * 1024;
// Bound the in-memory inline decoder independently from the configurable
// storage-class admission policy. This protects its Vec allocation while
// allowing explicitly configured EC layouts to inline objects above 128 KiB.
const INLINE_FAST_PATH_MAX_OBJECT_SIZE: usize = 2 * 1024 * 1024;
const INLINE_FAST_PATH_MAX_BLOCKS: usize = 32;

// --- Metadata Early-Stop Configuration ---

const ENV_RUSTFS_GET_METADATA_EARLY_STOP_ENABLE: &str = "RUSTFS_GET_METADATA_EARLY_STOP_ENABLE";
// Enabled by default (backlog#872): the early-stop path only engages for
// requests `should_allow_metadata_early_stop` classifies as safe (latest-version
// reads by default, without version_id / healing / free-version needs) and still
// requires a full read-quorum agreement before stopping. Data-read requests add
// a separate inline-shard verifier before cancelling the remaining fanout. Set
// the env var to `false` to fall back to full-wait metadata fanout.
const DEFAULT_RUSTFS_GET_METADATA_EARLY_STOP_ENABLE: bool = true;

#[allow(
    dead_code,
    reason = "percentage-rollout facet of the metadata early-stop switch; its predicate has no caller while the sibling enable flag is live (backlog#1823)"
)]
const ENV_RUSTFS_GET_METADATA_EARLY_STOP_ROLLOUT_PCT: &str = "RUSTFS_GET_METADATA_EARLY_STOP_ROLLOUT_PCT";
#[allow(
    dead_code,
    reason = "percentage-rollout facet of the metadata early-stop switch; its predicate has no caller while the sibling enable flag is live (backlog#1823)"
)]
const DEFAULT_RUSTFS_GET_METADATA_EARLY_STOP_ROLLOUT_PCT: u32 = 100;

const ENV_RUSTFS_GET_METADATA_VERSION_EARLY_STOP_ENABLE: &str = "RUSTFS_GET_METADATA_VERSION_EARLY_STOP_ENABLE";
const DEFAULT_RUSTFS_GET_METADATA_VERSION_EARLY_STOP_ENABLE: bool = false;

const ENV_RUSTFS_GET_METADATA_DATA_READ_EARLY_STOP_ENABLE: &str = "RUSTFS_GET_METADATA_DATA_READ_EARLY_STOP_ENABLE";
const DEFAULT_RUSTFS_GET_METADATA_DATA_READ_EARLY_STOP_ENABLE: bool = true;

// Opt-in non-inline data-read quorum early-stop rollout (backlog#1309). The
// existing metadata fanout still reads data-bearing metadata; this gate only
// permits a safe plain single-part candidate to stop before the full fanout.
// Keep it opt-in until the Linux multi-node slow-tail and small-inline cost
// gates are complete. The environment name is retained for compatibility.
const ENV_RUSTFS_GET_METADATA_TWO_PHASE_READ_PLAN_ENABLE: &str = "RUSTFS_GET_METADATA_TWO_PHASE_READ_PLAN_ENABLE";
const DEFAULT_RUSTFS_GET_METADATA_TWO_PHASE_READ_PLAN_ENABLE: bool = false;

const ENV_RUSTFS_GET_METADATA_EARLY_STOP_BOUNDED_FANOUT: &str = "RUSTFS_GET_METADATA_EARLY_STOP_BOUNDED_FANOUT";
const DEFAULT_RUSTFS_GET_METADATA_EARLY_STOP_BOUNDED_FANOUT: bool = true;

#[cfg(feature = "test-util")]
mod conditional_read_bench;
#[cfg(feature = "test-util")]
pub use conditional_read_bench::ConditionalReadBenchmarkMetadataGuard;

const ENV_RUSTFS_GET_METADATA_SLOWTAIL_FAULT_DELAY_MS: &str = "RUSTFS_GET_METADATA_SLOWTAIL_FAULT_DELAY_MS";
const ENV_RUSTFS_GET_METADATA_SLOWTAIL_FAULT_DISKS: &str = "RUSTFS_GET_METADATA_SLOWTAIL_FAULT_DISKS";
const ENV_RUSTFS_GET_METADATA_SLOWTAIL_FAULT_BUCKET: &str = "RUSTFS_GET_METADATA_SLOWTAIL_FAULT_BUCKET";
const ENV_RUSTFS_GET_METADATA_SLOWTAIL_FAULT_OBJECT_PREFIX: &str = "RUSTFS_GET_METADATA_SLOWTAIL_FAULT_OBJECT_PREFIX";

// --- Multipart Reader-Setup Prefetch Configuration (backlog#870) ---

const ENV_RUSTFS_GET_MULTIPART_READER_SETUP_PREFETCH: &str = "RUSTFS_GET_MULTIPART_READER_SETUP_PREFETCH";
const DEFAULT_RUSTFS_GET_MULTIPART_READER_SETUP_PREFETCH: bool = true;

/// Identifies the caller's read contract for policies that are deliberately
/// narrower than the storage API's ordinary GET contract.
///
/// Server-side copy consumes a source reader while a destination writer is
/// applying backpressure.  Its source read must not speculatively open the
/// next multipart part: those extra shard streams can share an internode H2
/// connection with the current part and starve the lockstep decoder.  Keep
/// this context internal so the public `ObjectOptions` and storage traits do
/// not acquire a copy-only field.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) enum GetObjectReadPolicy {
    #[default]
    Default,
    CopySource,
}

impl GetObjectReadPolicy {
    pub(crate) const fn allows_multipart_setup_prefetch(self) -> bool {
        matches!(self, Self::Default)
    }
}

tokio::task_local! {
    static GET_OBJECT_READ_POLICY: GetObjectReadPolicy;
    pub(crate) static DELETE_INFO_LOOKUP: ();
    static GET_OBJECT_READ_CANCELLATION: tokio_util::sync::CancellationToken;
}

pub(crate) fn get_object_read_policy() -> GetObjectReadPolicy {
    GET_OBJECT_READ_POLICY.try_with(|policy| *policy).unwrap_or_default()
}

pub(crate) fn with_get_object_read_policy<F>(
    policy: GetObjectReadPolicy,
    future: F,
) -> impl std::future::Future<Output = F::Output>
where
    F: std::future::Future,
{
    let decode_policy = match policy {
        GetObjectReadPolicy::Default => crate::erasure::coding::decode::DecodeReadPolicy::Default,
        GetObjectReadPolicy::CopySource => crate::erasure::coding::decode::DecodeReadPolicy::DemandBound,
    };
    crate::erasure::coding::decode::with_decode_read_policy(decode_policy, GET_OBJECT_READ_POLICY.scope(policy, future))
}

/// Return the request-owned cancellation token for a copy source, when one is
/// installed. The token is read before the detached legacy producer is spawned;
/// Tokio task-local values do not cross that spawn boundary on their own.
pub(crate) fn get_object_read_cancellation() -> Option<tokio_util::sync::CancellationToken> {
    GET_OBJECT_READ_CANCELLATION.try_with(|token| token.clone()).ok()
}

pub(crate) fn with_get_object_read_cancellation<F>(
    cancellation: tokio_util::sync::CancellationToken,
    future: F,
) -> impl std::future::Future<Output = F::Output>
where
    F: std::future::Future,
{
    GET_OBJECT_READ_CANCELLATION.scope(cancellation, future)
}

#[cfg(not(test))]
static OBJECT_LOCK_DIAG_ENABLED: OnceLock<bool> = OnceLock::new();

mod core;
#[cfg(test)]
pub(crate) use core::io_primitives::disk_call_counters;
#[cfg(test)]
pub(crate) use core::io_primitives::rename_fault_injection;
#[cfg(test)]
pub(crate) use core::io_primitives::{ENV_RUSTFS_PUT_RENAME_EARLY_ACK_ENABLE, rename_fanout_barrier};
pub(crate) use core::read_budget;
mod ctx;
mod express;
mod metadata;
pub(crate) use metadata::KeyAbsence;
mod ops;
pub(crate) use ops::bucket::BucketInfoQuorum;
pub use ops::delete_recovery::scoped::{
    HistoricalMarkerHealReport, HistoricalMarkerHealRequest, HistoricalMarkerHealTransaction,
};
pub(crate) use ops::delete_recovery::{DeleteRecoveryContext, DeleteRecoverySummary};
pub(crate) use ops::heal::AbsenceProofRequest;
#[cfg(test)]
pub(crate) use ops::heal::DanglingDeleteFailure;
pub(crate) use ops::heal::HealedObjectAbsence;
#[cfg(test)]
pub(crate) use ops::heal::ReadRepairPauseScope;

#[cfg(test)]
pub(crate) use ops::hermetic_set_disks_isolated;
#[cfg(test)]
pub(crate) use ops::multipart::NewMultipartUploadCommitObservation;
#[cfg(feature = "fuzzing")]
pub use ops::multipart::fuzz_evaluate_list_parts_quorum;
#[cfg(feature = "fuzzing")]
pub use ops::multipart::multipart_object_checksum_record;
#[cfg(test)]
pub(crate) use ops::object::replication_writeback_metadata;

/// Exercise the production historical-delete decoder on a single backup.
#[cfg(feature = "fuzzing")]
pub fn fuzz_historical_delete_backup(raw: &[u8]) -> bool {
    ops::delete_recovery::historical_null_version(raw, "bucket", "key", Uuid::nil())
        .is_some_and(|info| !info.deleted && info.inline_data())
}

/// Resolve a synthetic metadata fanout with the production set quorum reducer.
///
/// The caller supplies one error slot per metadata record.
#[cfg(feature = "fuzzing")]
pub fn fuzz_object_quorum_from_meta(
    metadata: &[FileInfo],
    errors: &[Option<DiskError>],
    default_parity: usize,
) -> disk::error::Result<(i32, i32)> {
    SetDisks::object_quorum_from_meta(metadata, errors, default_parity)
}
#[cfg(any(test, feature = "test-util"))]
pub use ops::multipart::{MultipartCommitBarrier, MultipartCommitPause};
#[cfg(feature = "test-util")]
pub(crate) use ops::object::TransitionCleanupStoreBarrier as SetDiskTransitionCleanupStoreBarrier;
#[cfg(all(test, feature = "test-util"))]
pub(crate) use ops::object::TransitionUploadedCommitBarrier as SetDiskTransitionUploadedCommitBarrier;
pub(crate) use ops::object::body_cache_plaintext_len;
#[cfg(all(test, feature = "test-util"))]
pub(crate) use ops::object::cleanup_rejected_transition_upload_durably;
#[cfg(test)]
pub(crate) use ops::object::{DeleteCleanupBarrier, DeleteObjectCommitBarrier};
#[cfg(any(test, feature = "test-util"))]
pub use ops::object::{PutObjectCommitBarrier, PutObjectCommitPause};
#[cfg(all(test, feature = "test-util"))]
pub(crate) use ops::object::{
    TransitionTransactionKillPoint as SetDiskTransitionTransactionKillPoint,
    TransitionTransactionKillPointBarrier as SetDiskTransitionTransactionKillPointBarrier,
};
#[cfg(all(test, feature = "test-util"))]
pub(crate) use ops::object::{
    TransitionTransactionMutationKind as SetDiskTransitionTransactionMutationKind,
    TransitionTransactionMutationObservation as SetDiskTransitionTransactionMutationObservation,
    TransitionTransactionMutationProbe as SetDiskTransitionTransactionMutationProbe,
};
mod read;
mod replication;
pub(crate) mod shard_source;
#[cfg(all(test, feature = "test-util"))]
mod transition_matrix_tests;

pub use ops::heal_walk::HealWalkVersion;

pub(in crate::set_disk) struct GetObjectFileInfo {
    owned: Option<OwnedGetObjectFileInfo>,
    shared: Option<Arc<GetObjectMetadataCacheEntry>>,
    condition_stopped: bool,
    late_metadata_fanout: Option<LateMetadataFanout>,
}

struct OwnedGetObjectFileInfo {
    payload: OwnedGetObjectFileInfoPayload,
    verified_inline_body: Option<Bytes>,
}

#[allow(clippy::large_enum_variant)]
enum OwnedGetObjectFileInfoPayload {
    Direct {
        fi: FileInfo,
        parts_metadata: Vec<FileInfo>,
        online_disks: Vec<Option<DiskStore>>,
    },
    Published(Arc<GetObjectMetadataCacheEntry>),
}

enum LateMetadataFanout {
    CapturedDisks(Vec<Option<DiskStore>>),
    RefreshCurrentSet,
}

type OwnedGetObjectFileInfoParts = (FileInfo, Vec<FileInfo>, Vec<Option<DiskStore>>, Option<LateMetadataFanout>);

pub(in crate::set_disk) enum ReadFileInfoOwner {
    Direct(Box<FileInfo>),
    Published(Arc<GetObjectMetadataCacheEntry>),
}

impl std::ops::Deref for ReadFileInfoOwner {
    type Target = FileInfo;

    fn deref(&self) -> &Self::Target {
        match self {
            Self::Direct(fi) => fi,
            Self::Published(entry) => &entry.fi,
        }
    }
}

type ShuffledGetObjectFileInfoParts = (
    ReadFileInfoOwner,
    Arc<Vec<FileInfo>>,
    Arc<Vec<Option<DiskStore>>>,
    Option<LateMetadataFanout>,
);

impl GetObjectFileInfo {
    fn owned(fi: FileInfo, parts_metadata: Vec<FileInfo>, online_disks: Vec<Option<DiskStore>>) -> Self {
        Self {
            owned: Some(OwnedGetObjectFileInfo {
                payload: OwnedGetObjectFileInfoPayload::Direct {
                    fi,
                    parts_metadata,
                    online_disks,
                },
                verified_inline_body: None,
            }),
            shared: None,
            condition_stopped: false,
            late_metadata_fanout: None,
        }
    }

    fn owned_published(entry: Arc<GetObjectMetadataCacheEntry>) -> Self {
        let condition_stopped = entry.capability == GetObjectMetadataCacheCapability::ConditionOnly;
        Self {
            owned: Some(OwnedGetObjectFileInfo {
                payload: OwnedGetObjectFileInfoPayload::Published(entry),
                verified_inline_body: None,
            }),
            shared: None,
            condition_stopped,
            late_metadata_fanout: None,
        }
    }

    fn set_late_metadata_fanout_disks(&mut self, late_metadata_fanout_disks: Vec<Option<DiskStore>>) {
        self.late_metadata_fanout = Some(LateMetadataFanout::CapturedDisks(late_metadata_fanout_disks));
    }

    fn shared(entry: Arc<GetObjectMetadataCacheEntry>) -> Self {
        let condition_stopped = entry.capability == GetObjectMetadataCacheCapability::ConditionOnly;
        Self {
            owned: None,
            shared: Some(entry),
            condition_stopped,
            late_metadata_fanout: None,
        }
    }

    fn shared_with_late_metadata_refresh(entry: Arc<GetObjectMetadataCacheEntry>) -> Self {
        let mut snapshot = Self::shared(entry);
        snapshot.late_metadata_fanout = Some(LateMetadataFanout::RefreshCurrentSet);
        snapshot
    }

    fn as_parts(&self) -> (&FileInfo, &[FileInfo], &[Option<DiskStore>]) {
        match (&self.owned, &self.shared) {
            (Some(snapshot), None) => match &snapshot.payload {
                OwnedGetObjectFileInfoPayload::Direct {
                    fi,
                    parts_metadata,
                    online_disks,
                } => (fi, parts_metadata, online_disks),
                OwnedGetObjectFileInfoPayload::Published(entry) => (&entry.fi, &entry.parts_metadata, &entry.online_disks),
            },
            (None, Some(entry)) => (&entry.fi, &entry.parts_metadata, &entry.online_disks),
            _ => unreachable!("GET metadata snapshot representation must be exclusive"),
        }
    }

    fn fi(&self) -> &FileInfo {
        self.as_parts().0
    }

    /// Marks an exact-version selection as the object's latest version after
    /// the versions above it were skipped as dangling.
    fn mark_selected_as_latest(&mut self) {
        if let Some(OwnedGetObjectFileInfo {
            payload: OwnedGetObjectFileInfoPayload::Direct { fi, .. },
            ..
        }) = self.owned.as_mut()
        {
            fi.is_latest = true;
            fi.successor_mod_time = None;
        }
    }

    fn parts_metadata(&self) -> &[FileInfo] {
        self.as_parts().1
    }

    fn online_disks(&self) -> &[Option<DiskStore>] {
        self.as_parts().2
    }

    fn shuffled_non_inline(&self) -> Option<&ShuffledNonInlineMetadata> {
        let entry = match (&self.owned, &self.shared) {
            (
                Some(OwnedGetObjectFileInfo {
                    payload: OwnedGetObjectFileInfoPayload::Published(entry),
                    ..
                }),
                None,
            ) => Some(entry),
            (None, Some(entry)) => Some(entry),
            _ => None,
        }?;
        entry.shuffled_non_inline.as_ref()
    }

    fn has_late_metadata_fanout(&self) -> bool {
        self.late_metadata_fanout.is_some()
    }

    fn set_verified_inline_body(&mut self, body: Option<Bytes>) {
        if let Some(owned) = self.owned.as_mut() {
            owned.verified_inline_body = body;
        }
    }

    fn take_verified_inline_body(&mut self) -> Option<Bytes> {
        match (&mut self.owned, &self.shared) {
            (Some(owned), None) => owned.verified_inline_body.take().or_else(|| match &owned.payload {
                OwnedGetObjectFileInfoPayload::Direct { .. } => None,
                OwnedGetObjectFileInfoPayload::Published(entry) => entry.verified_inline_body.clone(),
            }),
            (None, Some(entry)) => entry.verified_inline_body.clone(),
            _ => unreachable!("GET metadata snapshot representation must be exclusive"),
        }
    }

    fn into_payload(self) -> (OwnedGetObjectFileInfoPayload, Option<LateMetadataFanout>) {
        match (self.owned, self.shared) {
            (Some(snapshot), None) => (snapshot.payload, self.late_metadata_fanout),
            (None, Some(entry)) => (OwnedGetObjectFileInfoPayload::Published(entry), self.late_metadata_fanout),
            _ => unreachable!("GET metadata snapshot representation must be exclusive"),
        }
    }

    fn cached_object_info(&self, bucket: &str, object: &str, versioned: bool) -> Option<ObjectInfo> {
        if versioned {
            return None;
        }
        let entry = match (&self.owned, &self.shared) {
            (
                Some(OwnedGetObjectFileInfo {
                    payload: OwnedGetObjectFileInfoPayload::Published(entry),
                    ..
                }),
                None,
            ) => entry,
            (None, Some(entry)) => entry,
            _ => return None,
        };
        let (cached_object, cached_info) = entry.cached_object_info.as_deref()?;
        (cached_info.bucket == bucket && cached_object == object).then(|| cached_info.clone())
    }

    fn into_object_info(self, bucket: &str, object: &str, versioned: bool) -> ObjectInfo {
        match self.into_payload().0 {
            OwnedGetObjectFileInfoPayload::Direct { fi, .. } => ObjectInfo::from_owned_file_info(fi, bucket, object, versioned),
            OwnedGetObjectFileInfoPayload::Published(entry) => {
                if !versioned
                    && let Some((cached_object, cached_info)) = entry.cached_object_info.as_deref()
                    && cached_info.bucket == bucket
                    && cached_object == object
                {
                    return cached_info.clone();
                }
                ObjectInfo::from_file_info(&entry.fi, bucket, object, versioned)
            }
        }
    }

    fn into_owned(self) -> (FileInfo, Vec<FileInfo>, Vec<Option<DiskStore>>) {
        let (fi, parts_metadata, online_disks, _) = self.into_owned_with_late_metadata_fanout();
        (fi, parts_metadata, online_disks)
    }

    fn into_owned_with_late_metadata_fanout(self) -> OwnedGetObjectFileInfoParts {
        let (payload, late_metadata_fanout) = self.into_payload();
        match payload {
            OwnedGetObjectFileInfoPayload::Direct {
                fi,
                parts_metadata,
                online_disks,
            } => (fi, parts_metadata, online_disks, late_metadata_fanout),
            OwnedGetObjectFileInfoPayload::Published(entry) => {
                let entry = Arc::unwrap_or_clone(entry);
                (entry.fi, entry.parts_metadata, entry.online_disks, late_metadata_fanout)
            }
        }
    }

    fn into_shuffled_read_parts(self) -> ShuffledGetObjectFileInfoParts {
        let (payload, late_metadata_fanout) = self.into_payload();
        match payload {
            OwnedGetObjectFileInfoPayload::Direct {
                fi,
                parts_metadata,
                online_disks,
            } => {
                let (disks, files) = SetDisks::shuffle_disks_and_parts_metadata_by_index_owned(online_disks, parts_metadata, &fi);
                (
                    ReadFileInfoOwner::Direct(Box::new(fi)),
                    Arc::new(files),
                    Arc::new(disks),
                    late_metadata_fanout,
                )
            }
            OwnedGetObjectFileInfoPayload::Published(entry) => {
                if let Some((ref files, ref disks)) = entry.shuffled_non_inline {
                    let files = Arc::clone(files);
                    let disks = Arc::clone(disks);
                    return (ReadFileInfoOwner::Published(entry), files, disks, late_metadata_fanout);
                }
                let entry = Arc::unwrap_or_clone(entry);
                let (disks, files) = SetDisks::shuffle_disks_and_parts_metadata_by_index_owned(
                    entry.online_disks,
                    entry.parts_metadata,
                    &entry.fi,
                );
                (
                    ReadFileInfoOwner::Direct(Box::new(entry.fi)),
                    Arc::new(files),
                    Arc::new(disks),
                    late_metadata_fanout,
                )
            }
        }
    }

    #[cfg(test)]
    fn has_valid_representation(&self) -> bool {
        self.owned.is_some() ^ self.shared.is_some()
    }

    #[cfg(test)]
    fn shared_entry(&self) -> Option<&Arc<GetObjectMetadataCacheEntry>> {
        self.shared.as_ref()
    }
}

pub(crate) struct PreparedGetObjectMetadata {
    snapshot: GetObjectFileInfo,
    object_info: Option<ObjectInfo>,
}

impl PreparedGetObjectMetadata {
    pub(crate) fn object_info(&self) -> &ObjectInfo {
        self.object_info
            .as_ref()
            .expect("prepared GET metadata must retain its ObjectInfo until consumed")
    }

    pub(crate) fn take_object_info(&mut self) -> ObjectInfo {
        self.object_info
            .take()
            .expect("prepared GET metadata ObjectInfo must be consumed exactly once")
    }

    pub(crate) fn read_semantics_identity(&self) -> [u8; 32] {
        SetDisks::file_info_quorum_hash(self.snapshot.fi())
    }
}

tokio::task_local! {
    static PREPARED_GET_OBJECT_METADATA: std::cell::RefCell<Option<PreparedGetObjectMetadata>>;
}

#[cfg(test)]
tokio::task_local! {
    static GET_OBJECT_INFO_CONVERSIONS: Arc<AtomicU64>;
}

fn build_get_object_info(fi: &FileInfo, bucket: &str, object: &str, versioned: bool) -> ObjectInfo {
    #[cfg(test)]
    let _ = GET_OBJECT_INFO_CONVERSIONS.try_with(|conversions| {
        conversions.fetch_add(1, Ordering::Relaxed);
    });
    ObjectInfo::from_file_info(fi, bucket, object, versioned)
}

fn build_get_object_info_from_snapshot(snapshot: &GetObjectFileInfo, bucket: &str, object: &str, versioned: bool) -> ObjectInfo {
    if let Some(cached) = snapshot.cached_object_info(bucket, object, versioned) {
        #[cfg(test)]
        let _ = GET_OBJECT_INFO_CONVERSIONS.try_with(|conversions| {
            conversions.fetch_add(1, Ordering::Relaxed);
        });
        return cached;
    }
    build_get_object_info(snapshot.fi(), bucket, object, versioned)
}

fn take_prepared_get_object_metadata() -> Option<PreparedGetObjectMetadata> {
    PREPARED_GET_OBJECT_METADATA
        .try_with(|prepared| prepared.borrow_mut().take())
        .ok()
        .flatten()
}

async fn with_prepared_get_object_metadata<F>(metadata: PreparedGetObjectMetadata, future: F) -> F::Output
where
    F: std::future::Future,
{
    PREPARED_GET_OBJECT_METADATA
        .scope(std::cell::RefCell::new(Some(metadata)), future)
        .await
}

#[cfg(test)]
mod prepared_get_object_metadata_tests {
    use super::*;
    use crate::ecstore_validation_blackbox::make_local_set_disks;
    use crate::object_api::{BLOCK_SIZE_V2, PutObjReader};
    use crate::set_disk::core::io_primitives::{bounded_metadata_fanout_order, disk_call_counters, rename_fanout_barrier};
    use crate::storage_api_contracts::bucket::MakeBucketOptions;
    use crate::test_metrics::CapturingRecorder;
    use http::HeaderMap;
    use tokio::io::AsyncReadExt;

    const READ_VERSION_BARRIER_GUARD: std::time::Duration = std::time::Duration::from_secs(10);

    fn object_with_initial_data_shards(bucket: &str, prefix: &str) -> String {
        object_with_initial_data_shards_for_geometry(bucket, prefix, 4, 2)
    }

    fn object_with_initial_data_shards_for_geometry(bucket: &str, prefix: &str, total_disks: usize, parity: usize) -> String {
        (0..1000)
            .map(|index| format!("{prefix}-{index}.bin"))
            .find(|name| {
                let order = bounded_metadata_fanout_order(bucket, name, total_disks, parity);
                let data = total_disks.saturating_sub(parity);
                let distribution = FileInfo::new(&[bucket, name].join("/"), data, parity).erasure.distribution;
                let mut seen = vec![false; data];
                for disk_index in order.into_iter().take(total_disks.saturating_sub(parity).saturating_add(1)) {
                    if let Some(block_index) = distribution.get(disk_index).copied().filter(|index| *index <= data) {
                        seen[block_index - 1] = true;
                    }
                }
                seen.into_iter().all(|seen| seen)
            })
            .expect("test should find an object whose initial fanout covers both data shards")
    }

    fn bounded_initial_parity_disk_index(bucket: &str, object: &str) -> usize {
        *bounded_metadata_fanout_order(bucket, object, 4, 2)
            .get(2)
            .expect("4-disk test geometry should schedule one parity disk initially")
    }

    #[tokio::test]
    async fn prepared_metadata_is_consumed_exactly_once() {
        let snapshot = GetObjectFileInfo::owned(FileInfo::default(), Vec::new(), Vec::new());
        assert!(snapshot.has_valid_representation());
        assert!(snapshot.shared_entry().is_none());
        let metadata = PreparedGetObjectMetadata {
            snapshot,
            object_info: None,
        };

        with_prepared_get_object_metadata(metadata, async {
            assert!(take_prepared_get_object_metadata().is_some());
            assert!(take_prepared_get_object_metadata().is_none());
        })
        .await;
        assert!(take_prepared_get_object_metadata().is_none());
    }

    struct StopReadForEtag(String);
    impl crate::object_api::GetObjectReadCondition for StopReadForEtag {
        fn is_terminal(&self, metadata: crate::object_api::GetObjectReadMetadata<'_>) -> bool {
            !metadata.delete_marker && metadata.etag == Some(self.0.as_str())
        }
    }

    #[tokio::test]
    #[serial_test::serial(body_cache_hook)]
    async fn read_condition_stops_on_quorum_before_slow_disk_and_body_verification() {
        use crate::object_api::with_get_object_read_condition;
        for size in [4096, 1_300_000] {
            let (dirs, set) = make_local_set_disks(4, 2).await;
            let bucket = "read-condition-quorum";
            let object = object_with_initial_data_shards(bucket, &format!("read-condition-{size}"));
            let opts = ObjectOptions {
                no_lock: true,
                ..Default::default()
            };
            set.make_bucket(bucket, &MakeBucketOptions::default())
                .await
                .expect("create bucket");
            let mut put = PutObjReader::from_vec(vec![b'v'; size]);
            let info = set.put_object(bucket, &object, &mut put, &opts).await.expect("write object");
            for dir in &dirs {
                let object_path = dir.path().join(bucket).join(&object);
                if size == 4096 {
                    let path = object_path.join("xl.meta");
                    let mut bytes = tokio::fs::read(&path).await.expect("read inline metadata");
                    *bytes.last_mut().expect("inline payload") ^= 1;
                    tokio::fs::write(path, bytes).await.expect("damage inline data");
                } else {
                    tokio::fs::remove_dir_all(object_path.join(info.data_dir.expect("data directory").to_string()))
                        .await
                        .expect("remove shards");
                }
            }
            let slow = bounded_initial_parity_disk_index(bucket, &object);
            let barrier = rename_fanout_barrier::arm(&object, slow, rename_fanout_barrier::PHASE_READ_VERSION);
            let calls = disk_call_counters::observe(&object);
            let read_opts = ObjectOptions {
                metadata_cache_safe: true,
                ..opts
            };
            let followup_opts = read_opts.clone();
            let condition = Arc::new(StopReadForEtag(info.etag.clone().expect("committed ETag")));
            let set_for_read = Arc::clone(&set);
            let object_for_read = object.clone();
            let mut read = tokio::spawn(async move {
                with_get_object_read_condition(
                    condition,
                    set_for_read.get_object_reader(bucket, &object_for_read, None, HeaderMap::new(), &read_opts),
                )
                .await
            });
            tokio::time::timeout(READ_VERSION_BARRIER_GUARD, barrier.wait_until_paused())
                .await
                .expect("slow metadata read is pending");
            let mut reader = tokio::time::timeout(READ_VERSION_BARRIER_GUARD, &mut read)
                .await
                .expect("condition must not wait for the slow disk or decode damaged data")
                .expect("reader task")
                .expect("metadata-only result");
            assert_eq!(reader.object_info.etag, info.etag);
            assert_eq!(
                calls.total(disk_call_counters::KIND_INLINE_SHARD_OPEN),
                0,
                "damaged inline data was never opened"
            );
            assert_eq!(
                calls.total(disk_call_counters::KIND_DISK_SHARD_OPEN),
                0,
                "missing shards were never opened"
            );
            assert_eq!(
                calls.total(disk_call_counters::KIND_BODY_DECODE),
                0,
                "the body verifier and decoder were never entered"
            );
            let mut body = Vec::new();
            assert!(
                reader.stream.read_to_end(&mut body).await.is_err(),
                "terminal metadata cannot be served as a successful body"
            );
            assert!(body.is_empty());
            let first_calls = calls.total(disk_call_counters::KIND_READ_VERSION);
            drop(reader);
            barrier.release();
            let snapshot = set
                .get_object_fileinfo_for_get_object_reader(bucket, &object, &followup_opts, true, true)
                .await
                .expect("fresh metadata after terminal scope");
            assert!(!snapshot.condition_stopped);
            assert!(
                calls.total(disk_call_counters::KIND_READ_VERSION) > first_calls,
                "an incomplete terminal snapshot must not satisfy the next metadata read from cache"
            );
        }
    }

    #[tokio::test]
    #[serial_test::serial(body_cache_hook)]
    async fn read_condition_skips_shard_open_and_decode_with_live_positive_controls() {
        for size in [4096, 1_300_000] {
            let (_dirs, set) = make_local_set_disks(4, 2).await;
            let bucket = "read-condition-body-counters";
            let object = object_with_initial_data_shards(bucket, &format!("body-counters-{size}"));
            let opts = ObjectOptions {
                no_lock: true,
                ..Default::default()
            };
            let payload: Vec<_> = (0..size)
                .map(|index| u8::try_from(index % 251).expect("pattern byte"))
                .collect();
            set.make_bucket(bucket, &MakeBucketOptions::default())
                .await
                .expect("create bucket");
            let mut put = PutObjReader::from_vec(payload.clone());
            let info = set.put_object(bucket, &object, &mut put, &opts).await.expect("write object");
            let calls = disk_call_counters::observe(&object);
            let reader = crate::object_api::with_get_object_read_condition(
                Arc::new(StopReadForEtag(info.etag.expect("committed ETag"))),
                set.get_object_reader(bucket, &object, None, HeaderMap::new(), &opts),
            )
            .await
            .expect("terminal metadata reader");
            drop(reader);
            assert!(calls.total(disk_call_counters::KIND_READ_VERSION) > 0, "metadata really was read");
            assert_eq!(
                calls.total(disk_call_counters::KIND_INLINE_SHARD_OPEN),
                0,
                "no inline shard source opened"
            );
            assert_eq!(calls.total(disk_call_counters::KIND_DISK_SHARD_OPEN), 0, "no disk shard source opened");
            assert_eq!(
                calls.total(disk_call_counters::KIND_BODY_DECODE),
                0,
                "no body verifier or decoder entered"
            );

            let mut reader = crate::object_api::with_get_object_read_condition(
                Arc::new(StopReadForEtag("different-etag".to_owned())),
                set.get_object_reader(bucket, &object, None, HeaderMap::new(), &opts),
            )
            .await
            .expect("unmatched condition opens the intact object");
            let mut body = Vec::new();
            reader.stream.read_to_end(&mut body).await.expect("positive-control body");
            assert_eq!(body, payload);
            let source_kind = if size == 4096 {
                disk_call_counters::KIND_INLINE_SHARD_OPEN
            } else {
                disk_call_counters::KIND_DISK_SHARD_OPEN
            };
            assert!(
                calls.total(source_kind) > 0,
                "the same source counter observes the positive control: size={size}, inline={}, disk={}, decode={}",
                calls.total(disk_call_counters::KIND_INLINE_SHARD_OPEN),
                calls.total(disk_call_counters::KIND_DISK_SHARD_OPEN),
                calls.total(disk_call_counters::KIND_BODY_DECODE),
            );
            assert!(
                calls.total(disk_call_counters::KIND_BODY_DECODE) > 0,
                "the same decode counter observes the positive control"
            );
        }
    }

    #[tokio::test]
    #[serial_test::serial(body_cache_hook)]
    async fn read_condition_rechecks_selected_metadata_before_body_access() {
        struct Changing(std::sync::atomic::AtomicUsize);
        impl crate::object_api::GetObjectReadCondition for Changing {
            fn is_terminal(&self, _: crate::object_api::GetObjectReadMetadata<'_>) -> bool {
                self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed) == 0
            }
        }
        let (_dirs, set) = make_local_set_disks(4, 2).await;
        let bucket = "read-condition-consistency";
        let object = object_with_initial_data_shards(bucket, "read-condition-consistency");
        let opts = ObjectOptions {
            no_lock: true,
            ..Default::default()
        };
        set.make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("create bucket");
        let mut put = PutObjReader::from_vec(vec![b'x'; 4096]);
        set.put_object(bucket, &object, &mut put, &opts).await.expect("write object");
        let result = crate::object_api::with_get_object_read_condition(
            Arc::new(Changing(std::sync::atomic::AtomicUsize::new(0))),
            set.get_object_reader(bucket, &object, None, HeaderMap::new(), &opts),
        )
        .await;
        assert!(result.is_err(), "an unverified terminal snapshot must never become a 200 reader");
    }

    #[tokio::test]
    #[serial_test::serial(body_cache_hook)]
    async fn read_condition_miss_preserves_inline_early_stop_and_exact_body() {
        let (_dirs, set) = make_local_set_disks(4, 2).await;
        let bucket = "read-condition-miss";
        let object = object_with_initial_data_shards(bucket, "read-condition-miss");
        let opts = ObjectOptions {
            no_lock: true,
            ..Default::default()
        };
        let payload: Vec<u8> = (0..8192)
            .map(|index| u8::try_from(index % 251).expect("pattern byte"))
            .collect();
        set.make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("create bucket");
        let mut put = PutObjReader::from_vec(payload.clone());
        set.put_object(bucket, &object, &mut put, &opts)
            .await
            .expect("write inline object");
        let slow = bounded_initial_parity_disk_index(bucket, &object);
        let barrier = rename_fanout_barrier::arm(&object, slow, rename_fanout_barrier::PHASE_READ_VERSION);
        let set_for_read = Arc::clone(&set);
        let object_for_read = object.clone();
        let mut read = tokio::spawn(async move {
            crate::object_api::with_get_object_read_condition(
                Arc::new(StopReadForEtag("other".to_owned())),
                set_for_read.get_object_reader(bucket, &object_for_read, None, HeaderMap::new(), &opts),
            )
            .await
        });
        tokio::time::timeout(READ_VERSION_BARRIER_GUARD, barrier.wait_until_paused())
            .await
            .expect("slow metadata read is pending");
        let mut reader = tokio::time::timeout(READ_VERSION_BARRIER_GUARD, &mut read)
            .await
            .expect("condition miss preserves the normal early stop")
            .expect("reader task")
            .expect("reader");
        let mut bytes = Vec::new();
        reader.stream.read_to_end(&mut bytes).await.expect("normal body");
        assert_eq!(bytes, payload);
        barrier.release();
    }

    #[test]
    fn cache_hit_consumers_release_snapshot_at_legacy_ownership() {
        let fi = FileInfo {
            name: "object".to_owned(),
            ..Default::default()
        };
        let cached = Arc::new(GetObjectMetadataCacheEntry {
            created_at: Instant::now(),
            capability: GetObjectMetadataCacheCapability::Full,
            parts_metadata: vec![fi.clone()],
            fi,
            online_disks: vec![None],
            shuffled_non_inline: None,
            cached_object_info: None,
            read_quorum: 0,
            verified_inline_body: None,
            distributed_fence_proof: None,
        });
        let snapshot = GetObjectFileInfo::shared(Arc::clone(&cached));

        assert!(snapshot.has_valid_representation());
        // Keep the original payload budget after moving the captured disks out
        // of OwnedGetObjectFileInfo.
        let owned_payload_size = std::mem::size_of::<(OwnedGetObjectFileInfo, Option<Vec<Option<DiskStore>>>)>();
        assert!(std::mem::size_of::<GetObjectFileInfo>() >= owned_payload_size);
        assert!(std::mem::size_of::<GetObjectFileInfo>() <= owned_payload_size + 2 * std::mem::size_of::<usize>());
        assert_eq!(Arc::strong_count(&cached), 2, "a cache hit must add one snapshot reference");
        assert_eq!(snapshot.fi().name, "object");
        assert_eq!(snapshot.parts_metadata().len(), 1);
        assert_eq!(snapshot.online_disks().len(), 1);
        assert_eq!(Arc::strong_count(&cached), 2, "borrowing consumers must not clone the snapshot");

        let (owned_fi, owned_parts, disks) = snapshot.into_owned();
        assert_eq!(owned_fi.name, "object");
        assert_eq!(owned_parts.len(), 1);
        assert_eq!(disks.len(), 1);
        assert_eq!(
            Arc::strong_count(&cached),
            1,
            "legacy ownership must release the cache snapshot after cloning its owned inputs"
        );
    }

    #[tokio::test]
    #[serial_test::serial(body_cache_hook)]
    async fn prepared_reader_reuses_metadata_fanout_exactly_once() {
        let (_dirs, set_disks) = make_local_set_disks(4, 2).await;
        let bucket = "prepared-metadata-fanout";
        let object = "prepared-metadata-fanout-object.bin";
        let payload = b"prepared-metadata-fanout-payload-".repeat(40_000);
        let opts = ObjectOptions {
            no_lock: true,
            ..Default::default()
        };

        set_disks
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("bucket should be created");
        let mut put_reader = PutObjReader::from_vec(payload.clone());
        set_disks
            .put_object(bucket, object, &mut put_reader, &opts)
            .await
            .expect("object should be written");

        let calls = disk_call_counters::observe(object);
        let conversions = Arc::new(AtomicU64::new(0));
        let restored = GET_OBJECT_INFO_CONVERSIONS
            .scope(Arc::clone(&conversions), async {
                let metadata = set_disks
                    .prepare_get_object_metadata(bucket, object, &opts)
                    .await
                    .expect("prepared metadata should resolve");
                let prepared_calls = calls.total(disk_call_counters::KIND_READ_VERSION);
                assert_eq!(prepared_calls, 4, "default prepared GET metadata should keep full data-read fanout");

                let mut reader = set_disks
                    .get_object_reader_with_prepared_metadata(bucket, object, None, HeaderMap::new(), &opts, metadata)
                    .await
                    .expect("prepared body reader should open");
                let mut restored = Vec::new();
                reader
                    .stream
                    .read_to_end(&mut restored)
                    .await
                    .expect("prepared body should stream");
                restored
            })
            .await;

        assert_eq!(restored, payload);
        assert_eq!(
            conversions.load(Ordering::Relaxed),
            1,
            "prepared reader must consume the ObjectInfo built during metadata preparation"
        );
        assert_eq!(
            calls.total(disk_call_counters::KIND_READ_VERSION),
            4,
            "reader construction must consume prepared metadata instead of repeating the fanout"
        );
    }

    #[tokio::test]
    #[serial_test::serial(body_cache_hook)]
    async fn non_inline_data_read_early_stop_uses_quorum_plan() {
        let (_dirs, set_disks) = make_local_set_disks(4, 2).await;
        let bucket = "non-inline-read-plan";
        let object = object_with_initial_data_shards(bucket, "non-inline-object");
        let payload = vec![0x5a; 2 * 1024 * 1024];
        let opts = ObjectOptions {
            no_lock: true,
            ..Default::default()
        };

        set_disks
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("bucket should be created");
        let mut put_reader = PutObjReader::from_vec(payload.clone());
        set_disks
            .put_object(bucket, &object, &mut put_reader, &opts)
            .await
            .expect("object should be written");

        temp_env::async_with_vars(
            [
                ("RUSTFS_GET_METADATA_TWO_PHASE_READ_PLAN_ENABLE", Some("true")),
                ("RUSTFS_GET_METADATA_EARLY_STOP_ENABLE", Some("true")),
                ("RUSTFS_GET_METADATA_EARLY_STOP_BOUNDED_FANOUT", Some("true")),
            ],
            async {
                let calls = disk_call_counters::observe(&object);
                reset_test_get_object_reader_path();
                let mut reader = set_disks
                    .get_object_reader(bucket, &object, None, HeaderMap::new(), &opts)
                    .await
                    .expect("quorum GET reader should open");
                let mut restored = Vec::new();
                reader
                    .stream
                    .read_to_end(&mut restored)
                    .await
                    .expect("quorum GET body should stream");
                assert_eq!(restored, payload);
                assert!(
                    calls.total(disk_call_counters::KIND_READ_VERSION) < 4,
                    "non-inline quorum GET should retain a reconstruction reserve"
                );
            },
        )
        .await;
    }

    #[tokio::test]
    #[serial_test::serial(body_cache_hook)]
    async fn codec_streaming_auto_preserves_quorum_plan_for_excluded_requests() {
        let (_dirs, set) = make_local_set_disks(4, 2).await;
        let bucket = "codec-quorum-plan";
        let object = object_with_initial_data_shards(bucket, "large");
        let opts = ObjectOptions {
            no_lock: true,
            ..Default::default()
        };
        set.make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("create bucket");
        let mut upload = PutObjReader::from_vec(vec![0x5a; 64 * 1024 * 1024]);
        set.put_object(bucket, &object, &mut upload, &opts)
            .await
            .expect("write large object");

        for (pct, min_size, lock_optimization, with_sink, policy, expected_reads) in [
            ("0", "1", "true", false, GetObjectReadPolicy::Default, 3),
            ("100", "134217728", "true", false, GetObjectReadPolicy::Default, 3),
            ("100", "1", "false", false, GetObjectReadPolicy::Default, 3),
            ("100", "1", "true", true, GetObjectReadPolicy::Default, 3),
            ("100", "1", "true", false, GetObjectReadPolicy::CopySource, 3),
            ("100", "1", "true", false, GetObjectReadPolicy::Default, 4),
        ] {
            temp_env::async_with_vars(
                [
                    (ENV_RUSTFS_GET_METADATA_TWO_PHASE_READ_PLAN_ENABLE, Some("true")),
                    (ENV_RUSTFS_GET_CODEC_STREAMING_ROLLOUT, None),
                    (ENV_RUSTFS_GET_CODEC_STREAMING_ROLLOUT_PCT, Some(pct)),
                    (ENV_RUSTFS_GET_CODEC_STREAMING_MIN_SIZE, Some(min_size)),
                    (rustfs_config::ENV_OBJECT_LOCK_OPTIMIZATION_ENABLE, Some(lock_optimization)),
                ],
                async {
                    let reader_opts = ObjectOptions {
                        get_object_sink: with_sink.then(|| {
                            crate::object_api::GetObjectSink::new(crate::object_api::GetObjectSinkWriter::new(Box::new(
                                tokio::io::sink(),
                            )))
                        }),
                        ..opts.clone()
                    };
                    let _hedge = rename_fanout_barrier::arm(&object, 0, rename_fanout_barrier::PHASE_NON_INLINE_HEDGE_TIMER);
                    let calls = disk_call_counters::observe(&object);
                    let mut reader = with_get_object_read_policy(
                        policy,
                        set.get_object_reader(bucket, &object, None, HeaderMap::new(), &reader_opts),
                    )
                        .await
                        .expect("open GET reader");
                    let read_version_calls = calls.total(disk_call_counters::KIND_READ_VERSION);
                    if with_sink {
                        let mut completion = Vec::new();
                        reader
                            .stream
                            .read_to_end(&mut completion)
                            .await
                            .expect("sink request should drain the legacy producer");
                        assert!(completion.is_empty(), "sink pipe carries only completion");
                    }
                    assert_eq!(
                        read_version_calls, expected_reads,
                        "pct={pct}, min={min_size}, lock_optimization={lock_optimization}, with_sink={with_sink}, policy={policy:?}"
                    );
                },
            )
            .await;
        }
    }

    #[tokio::test]
    #[serial_test::serial(body_cache_hook)]
    async fn full_get_does_not_split_away_legacy_part_verification() {
        use crate::disk::DiskAPI;
        use crate::object_api::{GetObjectSink, GetObjectSinkSegments, GetObjectSinkWriter, ShardIntegrityWriteMode};

        let (dirs, set) = make_local_set_disks(4, 2).await;
        let bucket = "full-part-verification";
        set.make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("create bucket");
        let mut payload = vec![0x5a; 4 * 1024 * 1024];
        payload[1024 * 1024..].fill(0x6b);
        let disks = set.get_disks_internal().await;
        let local_md5 = rustfs_utils::hash::FastMd5::digest(&payload);
        for object in ["quantum", "segments", "preserved", "xxh3"] {
            let mut opts = ObjectOptions {
                no_lock: true,
                suppress_read_repair: true,
                shard_integrity_write_mode: Some(ShardIntegrityWriteMode::Legacy),
                ..Default::default()
            };
            if object == "quantum" {
                opts.user_defined
                    .insert(crate::object_api::EC_BLOCK_SIZE_HINT_INTERNAL_KEY.to_owned(), payload.len().to_string());
            }
            let opaque = "0123456789abcdef0123456789abcdef";
            if object == "preserved" {
                opts.preserve_etag = Some(opaque.to_owned());
                rustfs_utils::http::metadata_compat::insert_str(
                    &mut opts.user_defined,
                    rustfs_utils::http::SUFFIX_ODM_SOURCE_ETAG,
                    opaque.to_owned(),
                );
            }
            temp_env::async_with_vars(
                [
                    (rustfs_config::ENV_EC_READ_QUANTUM_ENABLE, Some("true")),
                    (rustfs_config::ENV_EC_READ_QUANTUM_FLEET_CONFIRMED, Some("true")),
                ],
                async {
                    let mut upload = if object == "xxh3" {
                        let size = i64::try_from(payload.len()).expect("payload length");
                        PutObjReader::new(
                            crate::io_support::rio::HashReader::from_stream_with_etag(
                                std::io::Cursor::new(payload.clone()),
                                size,
                                size,
                                None,
                                None,
                                false,
                                rustfs_rio::EtagAlgorithm::Xxh3,
                            )
                            .expect("XXH3 reader"),
                        )
                    } else {
                        PutObjReader::from_vec(payload.clone())
                    };
                    set.put_object(bucket, object, &mut upload, &opts)
                        .await
                        .expect("write fixture");
                },
            )
            .await;
            for (dir, disk) in dirs.iter().zip(&disks) {
                let fi = disk
                    .as_ref()
                    .expect("fixture disk")
                    .read_version("", bucket, object, "", &ReadOptions::default())
                    .await
                    .expect("read metadata");
                let path = dir
                    .path()
                    .join(bucket)
                    .join(object)
                    .join(fi.data_dir.expect("data directory").to_string())
                    .join("part.1");
                if fi.erasure.index > 2 {
                    std::fs::remove_file(path).expect("remove parity");
                } else if fi.erasure.index == 1 && object == "preserved" {
                    // The public ETag stays the opaque preserved token; the
                    // locally computed content digest lives in its own field.
                    assert_eq!(fi.parts[0].etag, opaque);
                    assert_eq!(
                        parse_plain_part_digest(fi.parts[0].content_digest.as_deref().unwrap_or_default()),
                        Some(local_md5)
                    );
                } else if fi.erasure.index == 1 && object == "xxh3" {
                    let expected = xxhash_rust::xxh3::xxh3_128(&payload).to_be_bytes();
                    assert_eq!(parse_plain_part_digest(&fi.parts[0].etag), Some(expected));
                } else if fi.erasure.index == 1 {
                    if object == "quantum" {
                        assert_eq!(
                            read::read_frame_size_for_file_info(&fi, &set.erasure_cache.get_for_file_info(&fi).expect("layout"))
                                .expect("quantum"),
                            1024 * 1024
                        );
                    }
                    let mut shard = std::fs::read(&path).expect("read frames");
                    let half = shard.len() / 2;
                    shard.copy_within(..half, half);
                    std::fs::write(path, shard).expect("install stale frames");
                }
            }
            if object == "segments" {
                opts.get_object_sink = Some(GetObjectSink::with_segments(
                    GetObjectSinkWriter::new(Box::new(tokio::io::sink())),
                    GetObjectSinkSegments {
                        factory: Arc::new(|_, _| GetObjectSinkWriter::new(Box::new(tokio::io::sink()))),
                        max_segments: 2,
                        min_segment_bytes: 0,
                    },
                ));
            }
            let mut reader = set
                .get_object_reader(bucket, object, None, HeaderMap::new(), &opts)
                .await
                .expect("open GET");
            let mut body = Vec::new();
            let result = reader.stream.read_to_end(&mut body).await;
            if matches!(object, "preserved" | "xxh3") {
                result.expect("valid content must survive non-MD5 object ETags");
                if object == "preserved" {
                    assert_eq!(reader.object_info.etag.as_deref(), Some(opaque));
                }
                assert!(body == payload);
                let (healed, err) = set
                    .heal_object(
                        bucket,
                        object,
                        "",
                        &HealOpts {
                            no_lock: true,
                            scan_mode: HealScanMode::Normal,
                            ..Default::default()
                        },
                    )
                    .await
                    .expect("repair legitimate content at exact quorum");
                assert!(err.is_none(), "{err:?}");
                assert_eq!(healed.drives_healed(), Some(2));
            } else {
                let err = result.expect_err("a full part must be verified before success");
                assert!(err.to_string().contains("inconsistent read source shards"), "{object}: {err}");
            }
        }
    }

    #[tokio::test]
    #[serial_test::serial(body_cache_hook)]
    async fn codec_streaming_lockstep_requires_surplus_or_proof_before_emitting_reconstructed_data() {
        use crate::disk::DiskAPI;
        use crate::object_api::ShardIntegrityWriteMode;
        for mode in [ShardIntegrityWriteMode::Legacy, ShardIntegrityWriteMode::Protected] {
            let (dirs, set) = make_local_set_disks(4, 2).await;
            let bucket = "codec-lockstep";
            let object = "first-stripe";
            let opts = ObjectOptions {
                no_lock: true,
                suppress_read_repair: true,
                shard_integrity_write_mode: Some(mode),
                write_completion: crate::object_api::WriteCompletion::TailDrained,
                ..Default::default()
            };
            set.make_bucket(bucket, &MakeBucketOptions::default())
                .await
                .expect("create bucket");
            let payload = vec![0x5a; 64 * 1024 * 1024];
            set.put_object(bucket, object, &mut PutObjReader::from_vec(payload.clone()), &opts)
                .await
                .expect("write lockstep fixture");
            let disks = set.get_disks_internal().await;
            let mut shards = Vec::new();
            for (dir, disk) in dirs.iter().zip(&disks) {
                let fi = disk
                    .as_ref()
                    .expect("fixture disk")
                    .read_version("", bucket, object, "", &ReadOptions::default())
                    .await
                    .expect("read committed shard metadata");
                assert_eq!(fi.parts[0].integrity.is_some(), mode == ShardIntegrityWriteMode::Protected);
                let path = dir
                    .path()
                    .join(bucket)
                    .join(object)
                    .join(fi.data_dir.expect("data directory").to_string())
                    .join("part.1");
                shards.push((fi.erasure.index, path));
            }
            temp_env::async_with_vars(
                [
                    (ENV_RUSTFS_GET_CODEC_STREAMING_ROLLOUT, None::<&str>),
                    ("RUSTFS_GET_LOCKSTEP_DATA_SHARDS_ONLY_ENABLE", Some("true")),
                ],
                async {
                    // Keep setup healthy. Lose a data frame, then its first parity reserve.
                    for index in [1, 3] {
                        let (_, path) = shards.iter().find(|(slot, _)| *slot == index).expect("shard index");
                        let mut shard = std::fs::read(path).expect("read shard");
                        shard[0] ^= 1;
                        std::fs::write(path, shard).expect("damage first frame");
                        let mut reader = set
                            .get_object_reader(bucket, object, None, HeaderMap::new(), &opts)
                            .await
                            .expect("open reader before first stripe");
                        assert_eq!(test_get_object_reader_path_id(), 5, "must exercise codec streaming");
                        let mut body = Vec::new();
                        let result = reader.stream.read_to_end(&mut body).await;
                        if index == 1 || mode == ShardIntegrityWriteMode::Protected {
                            result.expect("surplus parity or independent proof should verify reconstruction");
                            assert!(body == payload);
                        } else {
                            let error = result.expect_err("exact quorum cannot verify reconstruction");
                            assert!(error.to_string().contains("insufficient source shards"), "{error}");
                            assert!(body.is_empty(), "unverified first stripe reached the caller");
                        }
                    }
                },
            )
            .await;
        }
    }

    #[tokio::test]
    #[serial_test::serial(body_cache_hook)]
    async fn codec_streaming_auto_rejects_stale_frames_at_late_exact_quorum() {
        let (dirs, set) = make_local_set_disks(4, 2).await;
        let bucket = "codec-late-quorum";
        let object = "two-halves";
        let mut payload = vec![0x5a; 64 * 1024 * 1024];
        payload[32 * 1024 * 1024..].fill(0x6b);
        let opts = ObjectOptions {
            no_lock: true,
            suppress_read_repair: true,
            shard_integrity_write_mode: Some(crate::object_api::ShardIntegrityWriteMode::Legacy),
            write_completion: crate::object_api::WriteCompletion::TailDrained,
            ..Default::default()
        };
        set.make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("create bucket");
        set.put_object(bucket, object, &mut PutObjReader::from_vec(payload.clone()), &opts)
            .await
            .expect("write large object");
        let disks = set.get_disks_internal().await;
        let metadata = SetDisks::read_metadata_observed(&disks, "", bucket, object, "", true, false, false, false, 2)
            .await
            .expect("read committed metadata");
        let (files, errors, _) = metadata.into_legacy();
        assert!(errors.iter().all(Option::is_none));
        assert!(files[0].parts[0].integrity.is_none());
        assert_eq!(
            parse_plain_part_digest(&files[0].parts[0].etag),
            Some(rustfs_utils::hash::FastMd5::digest(&payload))
        );
        let read = async || {
            let mut reader = set
                .get_object_reader(bucket, object, None, HeaderMap::new(), &opts)
                .await
                .expect("open reader");
            assert_eq!(test_get_object_reader_path_id(), 5, "GET should use codec streaming");
            let mut body = Vec::new();
            reader.stream.read_to_end(&mut body).await.map(|_| body)
        };
        temp_env::async_with_vars(
            [
                (ENV_RUSTFS_GET_CODEC_STREAMING_ROLLOUT, None::<&str>),
                ("RUSTFS_GET_LOCKSTEP_DATA_SHARDS_ONLY_ENABLE", None),
            ],
            async {
                assert!(read().await.expect("healthy GET") == payload);
                for (dir, fi) in dirs.iter().zip(&files) {
                    if fi.erasure.index == 2 {
                        continue;
                    }
                    let path = dir
                        .path()
                        .join(bucket)
                        .join(object)
                        .join(fi.data_dir.expect("non-inline data directory").to_string())
                        .join("part.1");
                    let mut shard = std::fs::read(&path).expect("read shard");
                    let half = shard.len() / 2;
                    if fi.erasure.index == 1 {
                        // Keep the stale data frames internally consistent, including their bitrot checksums.
                        shard.copy_within(..half, half);
                    } else {
                        // Both parity readers open successfully and fail only halfway through the part.
                        shard[half] ^= 1;
                    }
                    std::fs::write(path, shard).expect("install degraded shard");
                }
                let Err(error) = read().await else {
                    panic!("a mismatched full part must not reach successful EOF");
                };
                assert!(error.to_string().contains("inconsistent read source shards"), "{error}");
            },
        )
        .await;

        // A client may stop at Content-Length without polling for EOF again.
        temp_env::async_with_vars([(ENV_RUSTFS_GET_CODEC_STREAMING_ROLLOUT, Some("off"))], async {
            let reader = set
                .get_object_reader(bucket, object, None, HeaderMap::new(), &opts)
                .await
                .expect("legacy reader");
            let mut body = Vec::new();
            let error = reader
                .stream
                .take(payload.len() as u64)
                .read_to_end(&mut body)
                .await
                .expect_err("legacy GET must fail before satisfying Content-Length");
            assert!(error.to_string().contains("inconsistent read source shards"), "{error}");
            assert!(body.len() < payload.len());
        })
        .await;
    }

    #[cfg(unix)]
    #[tokio::test]
    #[serial_test::serial(body_cache_hook)]
    async fn codec_streaming_prefix_replay_uses_retained_fds_after_concurrent_overwrite() {
        let (dirs, set) = make_local_set_disks(4, 2).await;
        let bucket = "codec-prefix-retained-fd";
        let object = "retained-fd-object";
        let opts = ObjectOptions {
            no_lock: true,
            suppress_read_repair: true,
            shard_integrity_write_mode: Some(crate::object_api::ShardIntegrityWriteMode::Legacy),
            write_completion: crate::object_api::WriteCompletion::TailDrained,
            ..Default::default()
        };
        set.make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("create bucket");
        let old_payload = vec![0x5a; 64 * 1024 * 1024];
        set.put_object(bucket, object, &mut PutObjReader::from_vec(old_payload.clone()), &opts)
            .await
            .expect("write old object");
        let split = 32 * 1024 * 1024;
        temp_env::async_with_vars(
            [
                (ENV_RUSTFS_GET_CODEC_STREAMING_ROLLOUT, None::<&str>),
                ("RUSTFS_GET_LOCKSTEP_DATA_SHARDS_ONLY_ENABLE", None),
            ],
            async {
                let replay_calls_before = crate::set_disk::read::test_prefix_replay_count(object);
                let mut reader = set
                    .get_object_reader(bucket, object, None, HeaderMap::new(), &opts)
                    .await
                    .expect("open codec reader before overwrite");
                assert_eq!(test_get_object_reader_path_id(), 5, "GET should use codec streaming");
                let mut first = vec![0u8; split];
                reader.stream.read_exact(&mut first).await.expect("read healthy prefix");
                assert_eq!(first, old_payload[..split]);

                let disks = set.get_disks_internal().await;
                let mut old_data_dirs = Vec::new();
                let mut parity_paths = Vec::new();
                for (dir, disk) in dirs.iter().zip(&disks) {
                    let fi = disk
                        .as_ref()
                        .expect("local fixture disk")
                        .read_version("", bucket, object, "", &ReadOptions::default())
                        .await
                        .expect("read old shard metadata");
                    let data_path = dir
                        .path()
                        .join(bucket)
                        .join(object)
                        .join(fi.data_dir.expect("old data directory").to_string());
                    if fi.erasure.index > fi.erasure.data_blocks {
                        parity_paths.push(data_path.join("part.1"));
                    }
                    old_data_dirs.push(data_path);
                }
                assert!(!parity_paths.is_empty(), "fixture must have parity shards");
                for path in &parity_paths {
                    let mut shard = std::fs::read(path).expect("read old parity shard");
                    let last = shard.len() - 1;
                    shard[last] ^= 1;
                    std::fs::write(path, shard).expect("damage old parity tail in place");
                }

                // Replace the object while the old codec reader is open. The
                // active streams must keep reading the old inodes, and the
                // replay verifier must do the same instead of reopening paths.
                let new_payload = vec![0x77; old_payload.len()];
                set.put_object(bucket, object, &mut PutObjReader::from_vec(new_payload), &opts)
                    .await
                    .expect("overwrite object while old reader is open");
                for old_dir in &old_data_dirs {
                    if old_dir.exists() {
                        std::fs::remove_dir_all(old_dir).expect("unlink old data directory");
                    }
                    assert!(!old_dir.exists(), "old shard paths must no longer exist");
                }

                let mut rest = Vec::new();
                reader
                    .stream
                    .read_to_end(&mut rest)
                    .await
                    .expect("old open reader must finish from retained descriptors");
                assert_eq!(rest.len(), old_payload.len() - split);
                assert!(first.iter().chain(rest.iter()).copied().eq(old_payload.iter().copied()));
                assert!(
                    crate::set_disk::read::test_prefix_replay_count(object) > replay_calls_before,
                    "late exact quorum must invoke the retained-descriptor prefix replay"
                );
            },
        )
        .await;
    }

    #[cfg(not(windows))]
    #[tokio::test]
    #[serial_test::serial(body_cache_hook)]
    async fn codec_streaming_slow_snapshot_capture_falls_back_and_recovers() {
        use crate::disk::os::prepared_publication_test_hooks::{Stage, install_at};
        use std::sync::mpsc;
        use std::time::{Duration, Instant};
        use tokio::sync::oneshot;

        let (_dirs, set) = make_local_set_disks(4, 2).await;
        let bucket = "codec-snapshot-timeout";
        let object = "snapshot-timeout-object";
        let opts = ObjectOptions {
            no_lock: true,
            suppress_read_repair: true,
            shard_integrity_write_mode: Some(crate::object_api::ShardIntegrityWriteMode::Legacy),
            write_completion: crate::object_api::WriteCompletion::TailDrained,
            ..Default::default()
        };
        set.make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("create bucket");
        let payload = vec![0x5a; 64 * 1024 * 1024];
        set.put_object(bucket, object, &mut PutObjReader::from_vec(payload.clone()), &opts)
            .await
            .expect("write object");

        let disks = set.get_disks_internal().await;
        let fi = disks[0]
            .as_ref()
            .expect("fixture disk")
            .read_version("", bucket, object, "", &ReadOptions::default())
            .await
            .expect("read object metadata");
        let shard_key = format!("{object}/{}/part.1", fi.data_dir.expect("data directory"));
        let shard_path = disks[0]
            .as_ref()
            .expect("fixture disk")
            .local_snapshot_path_for_tests(bucket, &shard_key)
            .expect("local disk")
            .expect("snapshot path");
        let (entered_tx, entered_rx) = oneshot::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let _hook = install_at(Stage::SnapshotReadOpen, &shard_path, move || {
            let _ = entered_tx.send(());
            let _ = release_rx.recv_timeout(Duration::from_secs(20));
        });

        let captures_before = crate::set_disk::read::test_snapshot_replay_file_count();
        temp_env::async_with_vars(
            [
                (ENV_RUSTFS_GET_CODEC_STREAMING_ROLLOUT, None::<&str>),
                (rustfs_config::ENV_OBJECT_MMAP_READ_ENABLE, Some("false")),
                ("RUSTFS_GET_LOCKSTEP_DATA_SHARDS_ONLY_ENABLE", None::<&str>),
            ],
            async {
                assert!(
                    !crate::io_support::bitrot::object_mmap_read_enabled(),
                    "mmap read env override must disable mmap reads"
                );
                let setup_started = Instant::now();
                let mut reader = tokio::time::timeout(
                    Duration::from_secs(5),
                    set.get_object_reader(bucket, object, None, HeaderMap::new(), &opts),
                )
                .await
                .expect("snapshot capture budget must return before the outer GET deadline")
                .expect("slow snapshot capture must fall back to bounded owned replay");
                let setup_elapsed = setup_started.elapsed();
                let path_id = test_get_object_reader_path_id();
                let captures_after = crate::set_disk::read::test_snapshot_replay_file_count();
                assert!(
                    setup_elapsed >= Duration::from_millis(400),
                    "the blocked snapshot open should hit the 500ms capture budget, got {setup_elapsed:?} path_id={path_id} captures_before={captures_before} captures_after={captures_after}"
                );
                assert_eq!(path_id, 5, "GET should use codec streaming");
                tokio::time::timeout(Duration::from_secs(1), entered_rx)
                    .await
                    .expect("snapshot hook entry")
                    .expect("snapshot hook signal");
                release_tx.send(()).expect("release blocked snapshot open");

                let mut body = Vec::new();
                reader
                    .stream
                    .read_to_end(&mut body)
                    .await
                    .expect("fallback GET must complete");
                assert_eq!(body, payload);
                drop(reader);

                let deadline = Instant::now() + Duration::from_secs(5);
                loop {
                    let idle = disks.iter().all(|disk| {
                        disk.as_ref().is_none_or(|disk| {
                            disk.local_io_state_for_tests()
                                .is_none_or(|(foreground, in_flight)| foreground == 0 && in_flight == 0)
                        })
                    });
                    if idle {
                        break;
                    }
                    assert!(
                        Instant::now() < deadline,
                        "timed-out snapshot capture leaked disk admission or in-flight slots: {:?}",
                        disks
                            .iter()
                            .map(|disk| disk.as_ref().and_then(|disk| disk.local_io_state_for_tests()))
                            .collect::<Vec<_>>()
                    );
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
            },
        )
        .await;
        assert_eq!(
            crate::set_disk::read::test_snapshot_replay_file_count(),
            captures_before,
            "timed-out capture must not install file replay snapshots"
        );

        temp_env::async_with_vars(
            [
                (ENV_RUSTFS_GET_CODEC_STREAMING_ROLLOUT, None::<&str>),
                (rustfs_config::ENV_OBJECT_MMAP_READ_ENABLE, Some("false")),
                ("RUSTFS_GET_LOCKSTEP_DATA_SHARDS_ONLY_ENABLE", None::<&str>),
            ],
            async {
                let mut reader = set
                    .get_object_reader(bucket, object, None, HeaderMap::new(), &opts)
                    .await
                    .expect("subsequent normal GET after capture timeout");
                assert!(
                    crate::set_disk::read::test_snapshot_replay_file_count() >= captures_before + 4,
                    "subsequent normal GET must capture replay descriptors again"
                );
                let mut body = Vec::new();
                reader
                    .stream
                    .read_to_end(&mut body)
                    .await
                    .expect("subsequent normal GET must finish");
                assert_eq!(body, payload);
            },
        )
        .await;
    }

    #[tokio::test]
    #[serial_test::serial(body_cache_hook)]
    async fn non_inline_two_phase_read_fetches_late_parity_after_two_selected_shards_fail() {
        let (dirs, set_disks) = make_local_set_disks(4, 2).await;
        let bucket = "non-inline-read-late-parity";
        let object = object_with_initial_data_shards(bucket, "late-parity-object");
        let payload = vec![0x5a; 1024 * 1024];
        let opts = ObjectOptions {
            no_lock: true,
            ..Default::default()
        };

        set_disks
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("bucket should be created");
        let mut put_reader = PutObjReader::from_vec(payload.clone());
        set_disks
            .put_object(bucket, &object, &mut put_reader, &opts)
            .await
            .expect("object should be written");

        let order = bounded_metadata_fanout_order(bucket, &object, 4, 2);
        let distribution = FileInfo::new(&[bucket, object.as_str()].join("/"), 2, 2).erasure.distribution;
        assert!(
            order.iter().take(2).all(|disk_index| distribution[*disk_index] <= 2),
            "the two failed selected shards must be data shards"
        );
        assert!(
            distribution[order[3]] > 2,
            "the metadata shard omitted by the plan must be healthy parity"
        );
        for disk_index in order.iter().take(2) {
            let object_dir = dirs[*disk_index].path().join(bucket).join(&object);
            let data_dir = std::fs::read_dir(&object_dir)
                .expect("object directory should be readable")
                .find_map(|entry| {
                    let entry = entry.expect("object directory entry should be readable");
                    entry
                        .file_type()
                        .expect("object directory entry type should be readable")
                        .is_dir()
                        .then(|| entry.path())
                })
                .expect("object data directory should exist");
            let part_path = data_dir.join("part.1");
            let mut shard = std::fs::read(&part_path).expect("selected data shard should be readable before corruption");
            shard[0] ^= 0xff;
            std::fs::write(part_path, shard).expect("selected data shard should be corrupted after metadata was written");
        }

        temp_env::async_with_vars(
            [
                ("RUSTFS_GET_METADATA_TWO_PHASE_READ_PLAN_ENABLE", Some("true")),
                ("RUSTFS_GET_METADATA_EARLY_STOP_ENABLE", Some("true")),
                ("RUSTFS_GET_METADATA_EARLY_STOP_BOUNDED_FANOUT", Some("true")),
            ],
            async {
                // Isolate late body recovery from the independent metadata slow-tail hedge.
                let _hedge_timer = rename_fanout_barrier::arm(&object, 0, rename_fanout_barrier::PHASE_NON_INLINE_HEDGE_TIMER);
                let calls = disk_call_counters::observe(&object);
                let mut reader = set_disks
                    .get_object_reader(bucket, &object, None, HeaderMap::new(), &opts)
                    .await
                    .expect("two-phase GET should recover using late parity");
                let mut restored = Vec::new();
                reader
                    .stream
                    .read_to_end(&mut restored)
                    .await
                    .expect("late parity should restore the exact GET body");
                assert_eq!(restored, payload);
                assert_eq!(calls.total(disk_call_counters::KIND_READ_VERSION), 7);
            },
        )
        .await;
    }

    #[tokio::test]
    #[serial_test::serial(body_cache_hook)]
    async fn non_inline_two_phase_read_fetches_late_parity_when_selected_parts_are_missing() {
        let (dirs, set_disks) = make_local_set_disks(4, 2).await;
        let bucket = "non-inline-read-late-parity-missing";
        let object = object_with_initial_data_shards(bucket, "late-parity-missing-object");
        let payload = vec![0x3c; 1024 * 1024];
        let opts = ObjectOptions {
            no_lock: true,
            ..Default::default()
        };

        set_disks
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("bucket should be created");
        let mut put_reader = PutObjReader::from_vec(payload.clone());
        set_disks
            .put_object(bucket, &object, &mut put_reader, &opts)
            .await
            .expect("object should be written");

        let order = bounded_metadata_fanout_order(bucket, &object, 4, 2);
        for disk_index in order.iter().take(2) {
            let object_dir = dirs[*disk_index].path().join(bucket).join(&object);
            let data_dir = std::fs::read_dir(&object_dir)
                .expect("object directory should be readable")
                .find_map(|entry| {
                    let entry = entry.expect("object directory entry should be readable");
                    entry
                        .file_type()
                        .expect("entry type should be readable")
                        .is_dir()
                        .then(|| entry.path())
                })
                .expect("object data directory should exist");
            std::fs::remove_file(data_dir.join("part.1")).expect("selected data shard should be removed");
        }

        temp_env::async_with_vars(
            [
                ("RUSTFS_GET_METADATA_TWO_PHASE_READ_PLAN_ENABLE", Some("true")),
                ("RUSTFS_GET_METADATA_EARLY_STOP_ENABLE", Some("true")),
                ("RUSTFS_GET_METADATA_EARLY_STOP_BOUNDED_FANOUT", Some("true")),
            ],
            async {
                // Isolate late body recovery from the independent metadata slow-tail hedge.
                let _hedge_timer = rename_fanout_barrier::arm(&object, 0, rename_fanout_barrier::PHASE_NON_INLINE_HEDGE_TIMER);
                let calls = disk_call_counters::observe(&object);
                let mut reader = set_disks
                    .get_object_reader(bucket, &object, None, HeaderMap::new(), &opts)
                    .await
                    .expect("two-phase GET should recover using late parity");
                let mut restored = Vec::new();
                reader
                    .stream
                    .read_to_end(&mut restored)
                    .await
                    .expect("late parity should restore the exact GET body");
                assert_eq!(restored, payload);
                assert_eq!(calls.total(disk_call_counters::KIND_READ_VERSION), 7);
                assert_eq!(
                    calls.for_disk(disk_call_counters::KIND_READ_VERSION, order[3]),
                    1,
                    "the omitted parity disk must only be read by the late metadata refresh"
                );
            },
        )
        .await;
    }

    #[tokio::test]
    #[serial_test::serial(body_cache_hook)]
    async fn non_inline_two_phase_get_rejects_generation_change_before_late_refresh() {
        use crate::object_api::WriteCompletion;

        let ctx = Arc::new(crate::runtime::instance::InstanceContext::new());
        let (dirs, set_disks) = crate::ecstore_validation_blackbox::make_local_set_disks_with_ctx(4, 2, ctx).await;
        let bucket = "non-inline-late-generation";
        let object = object_with_initial_data_shards(bucket, "late-generation-object");
        let generation_a_body = vec![0x5a; 1024 * 1024];
        let generation_b_body = vec![0xa5; generation_a_body.len()];
        // This unlocked, real-disk fixture exercises the internal generation
        // boundary, not concurrent HTTP writes through a namespace read lock.
        let opts = ObjectOptions {
            no_lock: true,
            suppress_read_repair: true,
            write_completion: WriteCompletion::TailDrained,
            ..Default::default()
        };
        set_disks
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("create late generation bucket");
        set_disks
            .put_object(bucket, &object, &mut PutObjReader::from_vec(generation_a_body), &opts)
            .await
            .expect("commit every generation A shard before GET");
        let disks = set_disks.get_disks_internal().await;
        let original = SetDisks::read_metadata_observed(&disks, "", bucket, &object, "", true, false, false, false, 2)
            .await
            .expect("read every generation A disk slot");
        assert!(original.is_complete());
        let (original_metadata, original_errors, _) = original.into_legacy();
        assert!(original_errors.iter().all(Option::is_none));
        let (_, generation_a) = SetDisks::select_valid_fileinfo(&disks, &original_metadata, &original_errors, 2)
            .expect("generation A must have real metadata quorum");
        assert!(!generation_a.inline_data(), "fixture must use non-inline shard files");
        let order = bounded_metadata_fanout_order(bucket, &object, 4, 2);
        for disk_index in order.iter().take(2) {
            let data_dir = original_metadata[*disk_index]
                .data_dir
                .expect("generation A metadata must name its real shard directory");
            let part_path = dirs[*disk_index]
                .path()
                .join(bucket)
                .join(&object)
                .join(data_dir.to_string())
                .join("part.1");
            let mut shard = std::fs::read(&part_path).expect("selected generation A shard must exist");
            *shard.first_mut().expect("real shard must contain a checksum frame") ^= 0xff;
            std::fs::write(part_path, shard).expect("corrupt selected shard without changing generation A metadata");
        }

        temp_env::async_with_vars(
            [
                ("RUSTFS_GET_METADATA_TWO_PHASE_READ_PLAN_ENABLE", Some("true")),
                ("RUSTFS_GET_METADATA_EARLY_STOP_ENABLE", Some("true")),
                ("RUSTFS_GET_METADATA_EARLY_STOP_BOUNDED_FANOUT", Some("true")),
            ],
            async {
                let _hedge_timer = rename_fanout_barrier::arm(&object, 0, rename_fanout_barrier::PHASE_NON_INLINE_HEDGE_TIMER);
                let refresh = rename_fanout_barrier::arm(&object, 0, rename_fanout_barrier::PHASE_LATE_METADATA_REFRESH);
                let calls = disk_call_counters::observe(&object);
                let get = set_disks.get_object_reader(bucket, &object, None, HeaderMap::new(), &opts);
                tokio::pin!(get);
                tokio::time::timeout(READ_VERSION_BARRIER_GUARD, async {
                    tokio::select! {
                        result = &mut get => panic!("GET returned before the late refresh boundary: {:?}", result.err()),
                        () = refresh.wait_until_paused() => {}
                    }
                })
                .await
                .expect("failed generation A decode must reach the real late refresh boundary");
                assert!(refresh.is_paused());
                assert_eq!(
                    calls.total(disk_call_counters::KIND_READ_VERSION),
                    3,
                    "A must be an early metadata candidate"
                );
                assert_eq!(
                    calls.for_disk(disk_call_counters::KIND_READ_VERSION, order[3]),
                    0,
                    "late refresh must not have read the omitted disk before replacement"
                );

                set_disks
                    .put_object(bucket, &object, &mut PutObjReader::from_vec(generation_b_body.clone()), &opts)
                    .await
                    .expect("commit every healthy generation B shard while the late GET is paused");
                let replacement = SetDisks::read_metadata_observed(&disks, "", bucket, &object, "", true, false, false, false, 2)
                    .await
                    .expect("read every committed generation B disk slot");
                assert!(replacement.is_complete());
                let (replacement_metadata, replacement_errors, _) = replacement.into_legacy();
                assert!(replacement_errors.iter().all(Option::is_none));
                let (online, generation_b) =
                    SetDisks::select_valid_fileinfo(&disks, &replacement_metadata, &replacement_errors, 2)
                        .expect("replacement must have healthy real metadata quorum");
                assert_eq!(online.iter().flatten().count(), 4);
                assert_ne!(generation_a.data_dir, generation_b.data_dir);
                assert_ne!(
                    SetDisks::file_info_quorum_hash(&generation_a),
                    SetDisks::file_info_quorum_hash(&generation_b)
                );
                assert_eq!(generation_a.size, generation_b.size);
                assert_eq!(generation_a.erasure.distribution, generation_b.erasure.distribution);
                let before_late = (0..4)
                    .map(|index| calls.for_disk(disk_call_counters::KIND_READ_VERSION, index))
                    .collect::<Vec<_>>();
                refresh.release();
                let result = tokio::time::timeout(READ_VERSION_BARRIER_GUARD, &mut get)
                    .await
                    .expect("late GET must finish after its refresh boundary is released");
                for (index, before) in before_late.into_iter().enumerate() {
                    assert_eq!(
                        calls.for_disk(disk_call_counters::KIND_READ_VERSION, index) - before,
                        1,
                        "late refresh must read each real disk exactly once"
                    );
                }
                match result {
                    Err(Error::InsufficientReadQuorum(failed_bucket, failed_object)) => {
                        assert_eq!(failed_bucket, bucket);
                        assert_eq!(failed_object, object);
                    }
                    Err(error) => panic!("changed late generation must return InsufficientReadQuorum, got {error:?}"),
                    Ok(mut reader) => {
                        assert_eq!(reader.object_info.size, i64::try_from(generation_b_body.len()).expect("fixture size"));
                        let mut body = Vec::new();
                        reader
                            .stream
                            .read_to_end(&mut body)
                            .await
                            .expect("unexpected replacement body must be readable");
                        assert_eq!(body.len(), generation_b_body.len());
                        assert_eq!(body, generation_b_body);
                        println!(
                            "late generation oracle exposed complete B: initial_reads=3, late_reads=4, bytes={}",
                            body.len()
                        );
                        panic!("late GET must reject a changed object generation before exposing a body");
                    }
                }
                drop(refresh);
                let mut reader = set_disks
                    .get_object_reader(bucket, &object, None, HeaderMap::new(), &opts)
                    .await
                    .expect("fresh GET must open the healthy replacement generation");
                assert_eq!(reader.object_info.size, i64::try_from(generation_b_body.len()).expect("fixture size"));
                let mut body = Vec::new();
                reader
                    .stream
                    .read_to_end(&mut body)
                    .await
                    .expect("fresh generation B must stream completely");
                assert_eq!(body.len(), generation_b_body.len());
                assert_eq!(body, generation_b_body);
                println!(
                    "late generation oracle rejected crossing: initial_reads=3, late_per_disk=[1,1,1,1], fresh_bytes={}",
                    body.len()
                );
            },
        )
        .await;
    }

    #[tokio::test]
    #[serial_test::serial(body_cache_hook)]
    async fn four_data_two_parity_two_phase_read_recovers_one_failed_data_shard() {
        let (dirs, set_disks) = make_local_set_disks(6, 2).await;
        let bucket = "four-data-two-parity-late-read";
        let object = object_with_initial_data_shards_for_geometry(bucket, "one-failed-data", 4, 2);
        let payload = vec![0x7a; 1024 * 1024];
        let opts = ObjectOptions {
            no_lock: true,
            ..Default::default()
        };

        set_disks
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("bucket should be created");
        let mut put_reader = PutObjReader::from_vec(payload.clone());
        set_disks
            .put_object(bucket, &object, &mut put_reader, &opts)
            .await
            .expect("object should be written");

        let order = bounded_metadata_fanout_order(bucket, &object, 6, 2);
        let distribution = FileInfo::new(&[bucket, object.as_str()].join("/"), 4, 2).erasure.distribution;
        let failed_disk = *order
            .iter()
            .take(4)
            .find(|disk_index| distribution[**disk_index] <= 4)
            .expect("initial fanout should include a data shard");
        assert!(
            order.iter().take(4).all(|disk_index| distribution[*disk_index] <= 4),
            "initial fanout should cover all four data shards"
        );
        assert!(distribution[order[5]] > 4, "the final deferred metadata shard should be parity");

        let object_dir = dirs[failed_disk].path().join(bucket).join(&object);
        let data_dir = std::fs::read_dir(&object_dir)
            .expect("object directory should be readable")
            .find_map(|entry| {
                let entry = entry.expect("object directory entry should be readable");
                entry
                    .file_type()
                    .expect("object directory entry type should be readable")
                    .is_dir()
                    .then(|| entry.path())
            })
            .expect("object data directory should exist");
        let part_path = data_dir.join("part.1");
        let mut shard = std::fs::read(&part_path).expect("selected data shard should be readable before corruption");
        shard[0] ^= 0xff;
        std::fs::write(part_path, shard).expect("selected data shard should be corrupted after metadata was written");

        temp_env::async_with_vars(
            [
                ("RUSTFS_GET_METADATA_TWO_PHASE_READ_PLAN_ENABLE", Some("true")),
                ("RUSTFS_GET_METADATA_EARLY_STOP_ENABLE", Some("true")),
                ("RUSTFS_GET_METADATA_EARLY_STOP_BOUNDED_FANOUT", Some("true")),
            ],
            async {
                // Isolate late body recovery from the independent metadata slow-tail hedge.
                let _hedge_timer = rename_fanout_barrier::arm(&object, 0, rename_fanout_barrier::PHASE_NON_INLINE_HEDGE_TIMER);
                let calls = disk_call_counters::observe(&object);
                let mut reader = set_disks
                    .get_object_reader(bucket, &object, None, HeaderMap::new(), &opts)
                    .await
                    .expect("two-phase GET should recover with one failed data shard");
                let mut restored = Vec::new();
                reader
                    .stream
                    .read_to_end(&mut restored)
                    .await
                    .expect("late parity should restore the exact GET body");
                assert_eq!(restored, payload);
                assert_eq!(calls.total(disk_call_counters::KIND_READ_VERSION), 11);
            },
        )
        .await;
    }

    #[tokio::test]
    #[serial_test::serial(body_cache_hook)]
    async fn four_data_two_parity_two_phase_read_rejects_below_read_quorum() {
        let (dirs, set_disks) = make_local_set_disks(6, 2).await;
        let bucket = "four-data-two-parity-quorum-minus-one";
        let object = object_with_initial_data_shards_for_geometry(bucket, "quorum-minus-one", 4, 2);
        let payload = vec![0x4b; 1024 * 1024];
        let opts = ObjectOptions {
            no_lock: true,
            ..Default::default()
        };

        set_disks
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("bucket should be created");
        let mut put_reader = PutObjReader::from_vec(payload);
        set_disks
            .put_object(bucket, &object, &mut put_reader, &opts)
            .await
            .expect("object should be written");

        let order = bounded_metadata_fanout_order(bucket, &object, 6, 2);
        for disk_index in order.iter().take(3) {
            let object_dir = dirs[*disk_index].path().join(bucket).join(&object);
            let data_dir = std::fs::read_dir(&object_dir)
                .expect("object directory should be readable")
                .find_map(|entry| {
                    let entry = entry.expect("object directory entry should be readable");
                    entry
                        .file_type()
                        .expect("entry type should be readable")
                        .is_dir()
                        .then(|| entry.path())
                })
                .expect("object data directory should exist");
            std::fs::remove_file(data_dir.join("part.1")).expect("selected shard should be removed");
        }

        temp_env::async_with_vars(
            [
                ("RUSTFS_GET_METADATA_TWO_PHASE_READ_PLAN_ENABLE", Some("true")),
                ("RUSTFS_GET_METADATA_EARLY_STOP_ENABLE", Some("true")),
                ("RUSTFS_GET_METADATA_EARLY_STOP_BOUNDED_FANOUT", Some("true")),
            ],
            async {
                let result = set_disks
                    .get_object_reader(bucket, &object, None, HeaderMap::new(), &opts)
                    .await;
                assert!(result.is_err(), "quorum-minus-one read must fail closed without exposing a body");
            },
        )
        .await;
    }

    #[tokio::test]
    #[serial_test::serial(body_cache_hook)]
    async fn non_inline_data_read_early_stop_keeps_reserve_on_unequal_layout() {
        let (_dirs, set_disks) = make_local_set_disks(6, 2).await;
        let bucket = "non-inline-read-reserve";
        let object = object_with_initial_data_shards_for_geometry(bucket, "reserve-object", 6, 2);
        let payload = vec![0x5a; 2 * 1024 * 1024];
        let opts = ObjectOptions {
            no_lock: true,
            ..Default::default()
        };

        set_disks
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("bucket should be created");
        let mut put_reader = PutObjReader::from_vec(payload.clone());
        set_disks
            .put_object(bucket, &object, &mut put_reader, &opts)
            .await
            .expect("object should be written");

        temp_env::async_with_vars(
            [
                ("RUSTFS_GET_METADATA_TWO_PHASE_READ_PLAN_ENABLE", Some("true")),
                ("RUSTFS_GET_METADATA_EARLY_STOP_ENABLE", Some("true")),
                ("RUSTFS_GET_METADATA_EARLY_STOP_BOUNDED_FANOUT", Some("true")),
            ],
            async {
                // Hold this object's hedge timer so real-disk latency cannot add speculative fanout.
                let _hedge_timer = rename_fanout_barrier::arm(&object, 0, rename_fanout_barrier::PHASE_NON_INLINE_HEDGE_TIMER);
                let calls = disk_call_counters::observe(&object);
                let mut reader = set_disks
                    .get_object_reader(bucket, &object, None, HeaderMap::new(), &opts)
                    .await
                    .expect("quorum GET reader should open");
                let mut restored = Vec::new();
                reader
                    .stream
                    .read_to_end(&mut restored)
                    .await
                    .expect("quorum GET body should stream");
                assert_eq!(restored, payload);
                assert_eq!(
                    calls.total(disk_call_counters::KIND_READ_VERSION),
                    5,
                    "the unequal layout should schedule exactly one reserve beyond its data quorum"
                );
            },
        )
        .await;
    }

    #[tokio::test]
    #[serial_test::serial(body_cache_hook)]
    async fn non_inline_data_read_early_stop_preserves_inline_path() {
        let (_dirs, set_disks) = make_local_set_disks(4, 2).await;
        let bucket = "non-inline-read-plan-inline";
        let object = object_with_initial_data_shards(bucket, "inline-object");
        let payload = b"quorum inline payload".repeat(256);
        let opts = ObjectOptions {
            no_lock: true,
            ..Default::default()
        };

        set_disks
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("bucket should be created");
        let mut put_reader = PutObjReader::from_vec(payload.clone());
        set_disks
            .put_object(bucket, &object, &mut put_reader, &opts)
            .await
            .expect("inline object should be written");

        temp_env::async_with_vars(
            [
                ("RUSTFS_GET_METADATA_TWO_PHASE_READ_PLAN_ENABLE", Some("true")),
                ("RUSTFS_GET_METADATA_EARLY_STOP_ENABLE", Some("true")),
                ("RUSTFS_GET_METADATA_EARLY_STOP_BOUNDED_FANOUT", Some("true")),
            ],
            async {
                let calls = disk_call_counters::observe(&object);
                let mut reader = set_disks
                    .get_object_reader(bucket, &object, None, HeaderMap::new(), &opts)
                    .await
                    .expect("inline GET reader should open");
                let mut restored = Vec::new();
                reader
                    .stream
                    .read_to_end(&mut restored)
                    .await
                    .expect("inline GET body should stream");
                assert_eq!(restored, payload);
                assert_eq!(
                    test_get_object_reader_path_id(),
                    3,
                    "inline GET should retain the direct inline reader path"
                );
                assert!(calls.total(disk_call_counters::KIND_READ_VERSION) <= 4);
            },
        )
        .await;
    }

    #[test]
    #[serial_test::serial(body_cache_hook)]
    fn non_inline_data_read_early_stop_does_not_add_inline_fanout_on_unequal_layout() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("current-thread runtime should build");
        let bucket = "inline-read-plan-unequal";
        let object = object_with_initial_data_shards_for_geometry(bucket, "inline-object", 6, 2);
        let payload = b"inline quorum payload".repeat(256);
        let opts = ObjectOptions {
            no_lock: true,
            ..Default::default()
        };

        let (_dirs, set_disks) = runtime.block_on(async {
            let (dirs, set_disks) = make_local_set_disks(6, 2).await;
            set_disks
                .make_bucket(bucket, &MakeBucketOptions::default())
                .await
                .expect("bucket should be created");
            let mut put_reader = PutObjReader::from_vec(payload.clone());
            set_disks
                .put_object(bucket, &object, &mut put_reader, &opts)
                .await
                .expect("inline object should be written");
            (dirs, set_disks)
        });

        // disk_call_counters counts tasks that started running, so an
        // early-stop abort races the single-pending inline hedge into a ±1
        // count per read. The fanout lifecycle histogram records the
        // scheduling decision itself and stays deterministic under load.
        let recorder = CapturingRecorder::default();
        let previous_gate = rustfs_io_metrics::get_stage_metrics_enabled();
        rustfs_io_metrics::set_get_stage_metrics_enabled(true);
        metrics::with_local_recorder(&recorder, || {
            runtime.block_on(async {
                for enabled in [false, true] {
                    temp_env::async_with_vars(
                        [
                            (
                                "RUSTFS_GET_METADATA_TWO_PHASE_READ_PLAN_ENABLE",
                                Some(if enabled { "true" } else { "false" }),
                            ),
                            ("RUSTFS_GET_METADATA_EARLY_STOP_ENABLE", Some("true")),
                            ("RUSTFS_GET_METADATA_EARLY_STOP_BOUNDED_FANOUT", Some("true")),
                        ],
                        async {
                            let mut reader = set_disks
                                .get_object_reader(bucket, &object, None, HeaderMap::new(), &opts)
                                .await
                                .expect("inline GET reader should open");
                            let mut restored = Vec::new();
                            reader
                                .stream
                                .read_to_end(&mut restored)
                                .await
                                .expect("inline GET body should stream");
                            assert_eq!(restored, payload);
                        },
                    )
                    .await;
                }
            })
        });
        rustfs_io_metrics::set_get_stage_metrics_enabled(previous_gate);

        let scheduled = recorder.histogram_values(
            "rustfs_io_get_object_metadata_fanout_scheduled",
            &[("path", GET_OBJECT_PATH_LEGACY_DUPLEX)],
        );
        assert_eq!(scheduled.len(), 2, "each GET should run exactly one metadata fanout");
        assert_eq!(scheduled[1], scheduled[0], "inline gate must not add reserve fanout");
    }

    #[test]
    #[serial_test::serial(body_cache_hook)]
    fn inline_data_read_early_stop_defaults_return_exact_body() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("current-thread runtime should build");
        let bucket = "inline-data-read-early-stop-reader";
        let object = object_with_initial_data_shards(bucket, "inline-data-read-early-stop-reader-object");
        let payload = b"inline early-stop reader payload".repeat(256);
        let recorder = CapturingRecorder::default();
        let previous_gate = rustfs_io_metrics::get_stage_metrics_enabled();
        rustfs_io_metrics::set_get_stage_metrics_enabled(true);

        let (restored, object_size, calls_total, body_decodes) = metrics::with_local_recorder(&recorder, || {
            runtime.block_on(async {
                let (_dirs, set_disks) = make_local_set_disks(4, 2).await;
                let opts = ObjectOptions {
                    no_lock: true,
                    ..Default::default()
                };

                set_disks
                    .make_bucket(bucket, &MakeBucketOptions::default())
                    .await
                    .expect("bucket should be created");
                let mut put_reader = PutObjReader::from_vec(payload.clone());
                set_disks
                    .put_object(bucket, &object, &mut put_reader, &opts)
                    .await
                    .expect("inline object should be written");

                temp_env::async_with_vars(
                    [
                        ("RUSTFS_GET_METADATA_EARLY_STOP_ENABLE", None::<&str>),
                        ("RUSTFS_GET_METADATA_DATA_READ_EARLY_STOP_ENABLE", None::<&str>),
                        ("RUSTFS_GET_METADATA_EARLY_STOP_BOUNDED_FANOUT", None::<&str>),
                    ],
                    async {
                        let slow_parity_disk = bounded_initial_parity_disk_index(bucket, &object);
                        let barrier =
                            rename_fanout_barrier::arm(&object, slow_parity_disk, rename_fanout_barrier::PHASE_READ_VERSION);
                        let calls = disk_call_counters::observe(&object);
                        let set_disks_for_read = Arc::clone(&set_disks);
                        let opts_for_read = opts.clone();
                        let object_for_read = object.clone();
                        let mut open_reader = tokio::spawn(async move {
                            set_disks_for_read
                                .get_object_reader(bucket, &object_for_read, None, HeaderMap::new(), &opts_for_read)
                                .await
                        });

                        tokio::time::timeout(READ_VERSION_BARRIER_GUARD, barrier.wait_until_paused())
                            .await
                            .expect("default inline GET should pause a slow parity metadata read");
                        let mut reader = tokio::time::timeout(READ_VERSION_BARRIER_GUARD, &mut open_reader)
                            .await
                            .expect("default production inline GET should return before the paused parity metadata response")
                            .expect("inline GET reader task should not panic")
                            .expect("inline GET reader should open");
                        let object_size = reader.object_info.size;
                        let mut restored = Vec::new();
                        reader
                            .stream
                            .read_to_end(&mut restored)
                            .await
                            .expect("inline GET body should stream");

                        (
                            restored,
                            object_size,
                            calls.total(disk_call_counters::KIND_READ_VERSION),
                            calls.total(disk_call_counters::KIND_BODY_DECODE),
                        )
                    },
                )
                .await
            })
        });
        rustfs_io_metrics::set_get_stage_metrics_enabled(previous_gate);

        assert_eq!(object_size, payload.len() as i64);
        assert_eq!(restored, payload);
        assert_eq!(
            calls_total, 4,
            "default production inline GET should schedule the initial bounded quorum plus one hedge"
        );
        assert_eq!(
            body_decodes, 1,
            "cold inline early-stop GET must reuse the quorum-verified inline body instead of decoding shards twice"
        );
        assert_eq!(
            recorder.histogram_values(
                "rustfs_io_get_object_metadata_fanout_scheduled",
                &[("path", GET_OBJECT_PATH_LEGACY_DUPLEX)]
            ),
            vec![4.0],
            "default production GET should record all scheduled metadata tasks"
        );
        assert_eq!(
            recorder.histogram_values(
                "rustfs_io_get_object_metadata_fanout_completed",
                &[("path", GET_OBJECT_PATH_LEGACY_DUPLEX)]
            ),
            vec![3.0],
            "default production GET should record only observed metadata responses as completed"
        );
        assert_eq!(
            recorder.histogram_values(
                "rustfs_io_get_object_metadata_fanout_cancelled",
                &[("path", GET_OBJECT_PATH_LEGACY_DUPLEX)]
            ),
            vec![1.0],
            "default production GET should record the aborted slow parity metadata task"
        );
    }

    #[test]
    #[serial_test::serial(body_cache_hook)]
    fn get_object_info_uses_early_stop_for_locked_or_cache_safe_reads_and_full_wait_for_unlocked() {
        use crate::storage_api_contracts::object::ObjectOperations;

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("current-thread runtime should build");
        let bucket = "get-object-info-early-stop-bucket";
        let object = object_with_initial_data_shards(bucket, "get-object-info-early-stop-object");
        let payload = b"head object early-stop payload".repeat(128);

        runtime.block_on(async {
            let (_dirs, set_disks) = make_local_set_disks(4, 2).await;
            let write_opts = ObjectOptions {
                no_lock: true,
                ..Default::default()
            };

            set_disks
                .make_bucket(bucket, &MakeBucketOptions::default())
                .await
                .expect("bucket should be created");
            let mut put_reader = PutObjReader::from_vec(payload.clone());
            set_disks
                .put_object(bucket, &object, &mut put_reader, &write_opts)
                .await
                .expect("inline object should be written");

            temp_env::async_with_vars(
                [
                    ("RUSTFS_GET_METADATA_EARLY_STOP_ENABLE", None::<&str>),
                    ("RUSTFS_GET_METADATA_DATA_READ_EARLY_STOP_ENABLE", None::<&str>),
                    ("RUSTFS_GET_METADATA_EARLY_STOP_BOUNDED_FANOUT", None::<&str>),
                ],
                async {
                    let slow_parity_disk = bounded_initial_parity_disk_index(bucket, &object);
                    let barrier =
                        rename_fanout_barrier::arm(&object, slow_parity_disk, rename_fanout_barrier::PHASE_READ_VERSION);
                    let calls = disk_call_counters::observe(&object);
                    let set_disks_for_head = Arc::clone(&set_disks);
                    let object_for_head = object.clone();
                    let head_opts = ObjectOptions {
                        no_lock: true,
                        metadata_cache_safe: true,
                        ..Default::default()
                    };
                    let mut head_task =
                        tokio::spawn(
                            async move { set_disks_for_head.get_object_info(bucket, &object_for_head, &head_opts).await },
                        );

                    tokio::time::timeout(READ_VERSION_BARRIER_GUARD, barrier.wait_until_paused())
                        .await
                        .expect("cache-safe HEAD should pause a slow parity metadata read");
                    let info = tokio::time::timeout(READ_VERSION_BARRIER_GUARD, &mut head_task)
                        .await
                        .expect("cache-safe HEAD should return before the paused parity metadata response")
                        .expect("HEAD task should not panic")
                        .expect("HEAD should succeed");
                    assert_eq!(info.size, payload.len() as i64);
                    assert_eq!(
                        calls.total(disk_call_counters::KIND_READ_VERSION),
                        4,
                        "cache-safe HEAD should schedule bounded quorum plus one hedge"
                    );
                    assert_eq!(
                        calls.total(disk_call_counters::KIND_BODY_DECODE),
                        1,
                        "early-stop HEAD verifies inline quorum once"
                    );

                    // Second cache-safe HEAD should hit the QuorumSelected metadata cache entry (0 new disk reads).
                    let cached_info = set_disks
                        .get_object_info(bucket, &object, &ObjectOptions::default())
                        .await
                        .expect("cached HEAD with default locked options should succeed");
                    assert_eq!(cached_info.size, payload.len() as i64);
                    assert_eq!(
                        calls.total(disk_call_counters::KIND_READ_VERSION),
                        4,
                        "repeat locked HEAD must hit the QuorumSelected metadata cache entry"
                    );

                    // Release the slow parity barrier so full-wait can complete all 4 disks.
                    barrier.release();

                    // Unlocked internal preflight (no_lock=true, metadata_cache_safe=false) must bypass cache and full-wait.
                    let unlocked_info = set_disks
                        .get_object_info(
                            bucket,
                            &object,
                            &ObjectOptions {
                                no_lock: true,
                                metadata_cache_safe: false,
                                ..Default::default()
                            },
                        )
                        .await
                        .expect("unlocked preflight get_object_info should succeed");
                    assert_eq!(unlocked_info.size, payload.len() as i64);
                    assert_eq!(
                        calls.total(disk_call_counters::KIND_READ_VERSION),
                        8,
                        "unlocked preflight get_object_info must query all 4 disks"
                    );
                    assert_eq!(
                        calls.total(disk_call_counters::KIND_BODY_DECODE),
                        1,
                        "unlocked preflight full-wait must not run early-stop inline body decode"
                    );
                },
            )
            .await;
        });
    }

    #[test]
    #[serial_test::serial(body_cache_hook)]
    fn prepared_metadata_uses_full_fanout_even_when_data_read_early_stop_is_enabled() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("current-thread runtime should build");
        let bucket = "prepared-metadata-early-stop-enabled";
        let object = object_with_initial_data_shards(bucket, "prepared-metadata-early-stop-enabled-object");
        let payload = b"prepared metadata early-stop enabled payload".repeat(16);
        let recorder = CapturingRecorder::default();
        let previous_gate = rustfs_io_metrics::get_stage_metrics_enabled();
        rustfs_io_metrics::set_get_stage_metrics_enabled(true);

        let (restored, calls_total) = metrics::with_local_recorder(&recorder, || {
            runtime.block_on(async {
                let (_dirs, set_disks) = make_local_set_disks(4, 2).await;
                let opts = ObjectOptions {
                    no_lock: true,
                    ..Default::default()
                };

                set_disks
                    .make_bucket(bucket, &MakeBucketOptions::default())
                    .await
                    .expect("bucket should be created");
                let mut put_reader = PutObjReader::from_vec(payload.clone());
                set_disks
                    .put_object(bucket, &object, &mut put_reader, &opts)
                    .await
                    .expect("object should be written");

                temp_env::async_with_vars(
                    [
                        ("RUSTFS_GET_METADATA_EARLY_STOP_ENABLE", Some("true")),
                        ("RUSTFS_GET_METADATA_DATA_READ_EARLY_STOP_ENABLE", Some("true")),
                        ("RUSTFS_GET_METADATA_EARLY_STOP_BOUNDED_FANOUT", Some("true")),
                    ],
                    async {
                        let calls = disk_call_counters::observe(&object);
                        let metadata = set_disks
                            .prepare_get_object_metadata(bucket, &object, &opts)
                            .await
                            .expect("prepared metadata should resolve");
                        let calls_total = calls.total(disk_call_counters::KIND_READ_VERSION);

                        let mut reader = set_disks
                            .get_object_reader_with_prepared_metadata(bucket, &object, None, HeaderMap::new(), &opts, metadata)
                            .await
                            .expect("prepared body reader should open");
                        let mut restored = Vec::new();
                        reader
                            .stream
                            .read_to_end(&mut restored)
                            .await
                            .expect("prepared body should stream");
                        (restored, calls_total)
                    },
                )
                .await
            })
        });
        rustfs_io_metrics::set_get_stage_metrics_enabled(previous_gate);

        assert_eq!(restored, payload);
        assert_eq!(
            calls_total, 4,
            "prepared metadata must opt out of data-read early-stop until the read shape is known"
        );
        assert_eq!(
            recorder.histogram_values(
                "rustfs_io_get_object_metadata_fanout_scheduled",
                &[("path", GET_OBJECT_PATH_LEGACY_DUPLEX)]
            ),
            vec![4.0],
            "prepared metadata should schedule the full metadata fanout"
        );
        assert_eq!(
            recorder.histogram_values(
                "rustfs_io_get_object_metadata_fanout_completed",
                &[("path", GET_OBJECT_PATH_LEGACY_DUPLEX)]
            ),
            vec![4.0],
            "prepared metadata must wait for every scheduled metadata response"
        );
        assert_eq!(
            recorder.histogram_values(
                "rustfs_io_get_object_metadata_fanout_cancelled",
                &[("path", GET_OBJECT_PATH_LEGACY_DUPLEX)]
            ),
            vec![0.0],
            "prepared metadata must not cancel metadata responses"
        );
    }

    #[test]
    #[serial_test::serial(body_cache_hook)]
    fn data_read_early_stop_request_shapes_full_wait_in_production_reader() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("current-thread runtime should build");
        let bucket = "data-read-early-stop-shape-reader";
        let payload = b"shape-gated inline reader payload".repeat(256);

        for (object_prefix, range, configure_opts, expected_body) in [
            (
                "data-read-early-stop-range-reader-object",
                Some(HTTPRangeSpec {
                    start: 0,
                    end: 3,
                    is_suffix_length: false,
                }),
                None,
                payload[..4].to_vec(),
            ),
            ("data-read-early-stop-part-reader-object", None, Some(1), payload.clone()),
        ] {
            let recorder = CapturingRecorder::default();
            let previous_gate = rustfs_io_metrics::get_stage_metrics_enabled();
            rustfs_io_metrics::set_get_stage_metrics_enabled(true);
            let (restored, calls_total) = metrics::with_local_recorder(&recorder, || {
                runtime.block_on(async {
                    let (_dirs, set_disks) = make_local_set_disks(4, 2).await;
                    let object = object_with_initial_data_shards(bucket, object_prefix);
                    let mut opts = ObjectOptions {
                        no_lock: true,
                        ..Default::default()
                    };
                    opts.part_number = configure_opts;

                    set_disks
                        .make_bucket(bucket, &MakeBucketOptions::default())
                        .await
                        .expect("bucket should be created");
                    let mut put_reader = PutObjReader::from_vec(payload.clone());
                    set_disks
                        .put_object(bucket, &object, &mut put_reader, &opts)
                        .await
                        .expect("inline object should be written");

                    temp_env::async_with_vars(
                        [
                            ("RUSTFS_GET_METADATA_EARLY_STOP_ENABLE", None::<&str>),
                            ("RUSTFS_GET_METADATA_DATA_READ_EARLY_STOP_ENABLE", None::<&str>),
                            ("RUSTFS_GET_METADATA_EARLY_STOP_BOUNDED_FANOUT", None::<&str>),
                        ],
                        async {
                            let calls = disk_call_counters::observe(&object);
                            let mut reader = set_disks
                                .get_object_reader(bucket, &object, range, HeaderMap::new(), &opts)
                                .await
                                .expect("shape-gated GET reader should open");
                            let mut restored = Vec::new();
                            reader
                                .stream
                                .read_to_end(&mut restored)
                                .await
                                .expect("shape-gated GET body should stream");
                            (restored, calls.total(disk_call_counters::KIND_READ_VERSION))
                        },
                    )
                    .await
                })
            });
            rustfs_io_metrics::set_get_stage_metrics_enabled(previous_gate);

            assert_eq!(restored, expected_body);
            assert_eq!(calls_total, 4, "shape-gated production GET should keep full metadata fanout");
            assert_eq!(
                recorder.histogram_values(
                    "rustfs_io_get_object_metadata_fanout_scheduled",
                    &[("path", GET_OBJECT_PATH_LEGACY_DUPLEX)]
                ),
                vec![4.0],
                "shape-gated production GET should schedule the full metadata fanout"
            );
            assert_eq!(
                recorder.histogram_values(
                    "rustfs_io_get_object_metadata_fanout_completed",
                    &[("path", GET_OBJECT_PATH_LEGACY_DUPLEX)]
                ),
                vec![4.0],
                "shape-gated production GET must wait for every scheduled metadata response"
            );
            assert_eq!(
                recorder.histogram_values(
                    "rustfs_io_get_object_metadata_fanout_cancelled",
                    &[("path", GET_OBJECT_PATH_LEGACY_DUPLEX)]
                ),
                vec![0.0],
                "shape-gated production GET must not cancel metadata responses"
            );
        }
    }

    #[tokio::test]
    #[serial_test::serial(body_cache_hook)]
    async fn prepared_reader_rebuilds_object_info_when_precomputed_value_is_absent() {
        let (_dirs, set_disks) = make_local_set_disks(4, 2).await;
        let bucket = "prepared-object-info-fallback";
        let object = "prepared-object-info-fallback.bin";
        let payload = b"prepared-object-info-fallback-payload".repeat(4_000);
        let opts = ObjectOptions {
            no_lock: true,
            ..Default::default()
        };

        set_disks
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("bucket should be created");
        let mut put_reader = PutObjReader::from_vec(payload.clone());
        set_disks
            .put_object(bucket, object, &mut put_reader, &opts)
            .await
            .expect("object should be written");

        let conversions = Arc::new(AtomicU64::new(0));
        let restored = GET_OBJECT_INFO_CONVERSIONS
            .scope(Arc::clone(&conversions), async {
                let mut metadata = set_disks
                    .prepare_get_object_metadata(bucket, object, &opts)
                    .await
                    .expect("prepared metadata should resolve");
                metadata.object_info = None;
                let mut reader = set_disks
                    .get_object_reader_with_prepared_metadata(bucket, object, None, HeaderMap::new(), &opts, metadata)
                    .await
                    .expect("reader should rebuild missing prepared ObjectInfo");
                let mut restored = Vec::new();
                reader
                    .stream
                    .read_to_end(&mut restored)
                    .await
                    .expect("fallback reader should stream");
                restored
            })
            .await;

        assert_eq!(restored, payload);
        assert_eq!(
            conversions.load(Ordering::Relaxed),
            2,
            "missing precomputed ObjectInfo must trigger exactly one structural fallback rebuild"
        );
    }

    #[tokio::test]
    #[serial_test::serial(body_cache_hook)]
    async fn prepared_reader_restores_full_body_with_one_offline_shard() {
        let (_dirs, set_disks) = make_local_set_disks(4, 2).await;
        let bucket = "prepared-reader-offline-shard";
        let object = "prepared-reader-offline-shard-object.bin";
        let payload = (0..(BLOCK_SIZE_V2 + 321))
            .map(|idx| ((idx * 19) % 251) as u8)
            .collect::<Vec<_>>();
        let opts = ObjectOptions {
            no_lock: true,
            ..Default::default()
        };

        set_disks
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("bucket should be created");
        let mut put_reader = PutObjReader::from_vec(payload.clone());
        set_disks
            .put_object(bucket, object, &mut put_reader, &opts)
            .await
            .expect("object should be written");
        set_disks.disks.write().await[0] = None;

        let metadata = set_disks
            .prepare_get_object_metadata(bucket, object, &opts)
            .await
            .expect("prepared metadata should tolerate one offline shard");
        let mut reader = set_disks
            .get_object_reader_with_prepared_metadata(bucket, object, None, HeaderMap::new(), &opts, metadata)
            .await
            .expect("prepared body reader should open with one offline shard");
        let mut restored = Vec::new();
        reader
            .stream
            .read_to_end(&mut restored)
            .await
            .expect("degraded prepared body should stream");

        assert_eq!(restored, payload);
    }

    #[tokio::test]
    #[serial_test::serial(body_cache_hook)]
    async fn prepared_get_object_reader_metadata_reuses_quorum_selected_cache_and_verified_inline_body() {
        use crate::storage_api_contracts::object::ObjectOperations;
        let (_dirs, set_disks) = make_local_set_disks(4, 2).await;
        let bucket = "prepared-reader-quorum-cache-inline";
        let object = "inline-4k.bin";
        let payload = vec![b'k'; 4096];
        let write_opts = ObjectOptions {
            no_lock: true,
            ..Default::default()
        };

        set_disks
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("bucket should be created");
        let mut put_reader = PutObjReader::from_vec(payload.clone());
        set_disks
            .put_object(bucket, object, &mut put_reader, &write_opts)
            .await
            .expect("inline object should be written");

        let read_opts = ObjectOptions {
            no_lock: true,
            metadata_cache_safe: true,
            ..Default::default()
        };
        // Prime GET_OBJECT_METADATA_CACHE via HEAD (`get_object_info`), which publishes a
        // QuorumSelected entry with `verified_inline_body`.
        let head_info = set_disks
            .get_object_info(bucket, object, &read_opts)
            .await
            .expect("HEAD should succeed and populate QuorumSelected cache entry");
        assert_eq!(head_info.size, payload.len() as i64);

        let calls = disk_call_counters::observe(object);
        let metadata = set_disks
            .prepare_get_object_reader_metadata(bucket, object, &None, &read_opts)
            .await
            .expect("prepared reader metadata should hit QuorumSelected cache");
        assert_eq!(
            calls.total(disk_call_counters::KIND_READ_VERSION),
            0,
            "prepared GET reader metadata must reuse QuorumSelected cache entry from HEAD without re-reading xl.meta"
        );

        let mut reader = set_disks
            .get_object_reader_with_prepared_metadata(bucket, object, None, HeaderMap::new(), &read_opts, metadata)
            .await
            .expect("prepared inline reader should open");
        assert_eq!(
            calls.total(disk_call_counters::KIND_BODY_DECODE),
            0,
            "prepared inline reader must reuse verified_inline_body without re-running erasure decode"
        );
        let mut restored = Vec::new();
        reader
            .stream
            .read_to_end(&mut restored)
            .await
            .expect("prepared inline body should stream");
        assert_eq!(restored, payload);
    }
}

impl SetDisks {
    #[cfg(test)]
    async fn pause_tiered_metadata_commit(bucket: &str, object: &str) {
        let barrier = TIERED_METADATA_COMMIT_BARRIER
            .get_or_init(|| std::sync::Mutex::new(None))
            .lock()
            .expect("tiered metadata commit barrier should not be poisoned")
            .as_ref()
            .filter(|barrier| barrier.bucket == bucket && barrier.object == object)
            .cloned();
        if let Some(barrier) = barrier {
            barrier.arrived.notify_one();
            barrier.release.notified().await;
        }
    }

    pub(crate) async fn prepare_get_object_metadata(
        &self,
        bucket: &str,
        object: &str,
        opts: &ObjectOptions,
    ) -> Result<PreparedGetObjectMetadata> {
        let snapshot = self
            .get_object_fileinfo_for_object_read(bucket, object, opts, true, false)
            .await?;
        let object_info =
            build_get_object_info_from_snapshot(&snapshot, bucket, object, opts.versioned || opts.version_suspended);
        Ok(PreparedGetObjectMetadata {
            snapshot,
            object_info: Some(object_info),
        })
    }

    pub(crate) async fn prepare_get_object_reader_metadata(
        &self,
        bucket: &str,
        object: &str,
        range: &Option<HTTPRangeSpec>,
        opts: &ObjectOptions,
    ) -> Result<PreparedGetObjectMetadata> {
        let allow_early_stop = (!opts.no_lock || opts.metadata_cache_safe)
            && ops::object::data_read_metadata_early_stop_request_shape_allowed(range, opts);
        let snapshot = self
            .get_object_fileinfo_for_get_object_reader(bucket, object, opts, true, allow_early_stop)
            .await?;
        let object_info =
            build_get_object_info_from_snapshot(&snapshot, bucket, object, opts.versioned || opts.version_suspended);
        Ok(PreparedGetObjectMetadata {
            snapshot,
            object_info: Some(object_info),
        })
    }

    pub(crate) async fn get_object_reader_with_prepared_metadata(
        &self,
        bucket: &str,
        object: &str,
        range: Option<HTTPRangeSpec>,
        headers: HeaderMap,
        opts: &ObjectOptions,
        metadata: PreparedGetObjectMetadata,
    ) -> Result<GetObjectReader> {
        with_prepared_get_object_metadata(metadata, self.get_object_reader(bucket, object, range, headers, opts)).await
    }
}

/// Get the namespace lock acquisition budget from
/// `RUSTFS_OBJECT_LOCK_ACQUIRE_TIMEOUT` (seconds, default 5).
/// Lock acquisition timeout. Cached: this is consulted on every object
/// lock acquisition and `std::env::var` takes a process-global lock. In test
/// builds the env var is read directly so `temp_env` overrides take effect.
pub fn get_lock_acquire_timeout() -> Duration {
    #[cfg(test)]
    {
        Duration::from_secs(rustfs_utils::get_env_u64(
            rustfs_config::ENV_OBJECT_LOCK_ACQUIRE_TIMEOUT,
            rustfs_config::DEFAULT_OBJECT_LOCK_ACQUIRE_TIMEOUT,
        ))
    }
    #[cfg(not(test))]
    {
        static CACHED: OnceLock<Duration> = OnceLock::new();
        *CACHED.get_or_init(|| {
            Duration::from_secs(rustfs_utils::get_env_u64(
                rustfs_config::ENV_OBJECT_LOCK_ACQUIRE_TIMEOUT,
                rustfs_config::DEFAULT_OBJECT_LOCK_ACQUIRE_TIMEOUT,
            ))
        })
    }
}

fn get_put_object_commit_lock_acquire_timeout_override_ms() -> u64 {
    #[cfg(test)]
    {
        rustfs_utils::get_env_u64(
            rustfs_config::ENV_PUT_COMMIT_NAMESPACE_LOCK_ACQUIRE_TIMEOUT_MS,
            rustfs_config::DEFAULT_PUT_COMMIT_NAMESPACE_LOCK_ACQUIRE_TIMEOUT_MS,
        )
    }
    #[cfg(not(test))]
    {
        static CACHED: OnceLock<u64> = OnceLock::new();
        *CACHED.get_or_init(|| {
            rustfs_utils::get_env_u64(
                rustfs_config::ENV_PUT_COMMIT_NAMESPACE_LOCK_ACQUIRE_TIMEOUT_MS,
                rustfs_config::DEFAULT_PUT_COMMIT_NAMESPACE_LOCK_ACQUIRE_TIMEOUT_MS,
            )
        })
    }
}

fn get_put_object_commit_lock_acquire_timeout(op: &'static str) -> Duration {
    let default_timeout = get_lock_acquire_timeout();
    if op != "put_object_commit" {
        return default_timeout;
    }

    let timeout_ms = get_put_object_commit_lock_acquire_timeout_override_ms();
    if timeout_ms == 0 {
        default_timeout
    } else {
        Duration::from_millis(timeout_ms)
    }
}

fn put_object_commit_lock_timeout_override_enabled(op: &'static str) -> bool {
    op == "put_object_commit" && get_put_object_commit_lock_acquire_timeout_override_ms() != 0
}

fn put_object_commit_lock_admission_budget_label() -> &'static str {
    match get_put_object_commit_lock_acquire_timeout_override_ms() {
        0 => rustfs_io_metrics::PUT_COMMIT_LOCK_ADMISSION_BUDGET_DISABLED,
        1..=250 => rustfs_io_metrics::PUT_COMMIT_LOCK_ADMISSION_BUDGET_LE_250MS,
        251..=500 => rustfs_io_metrics::PUT_COMMIT_LOCK_ADMISSION_BUDGET_LE_500MS,
        501..=1000 => rustfs_io_metrics::PUT_COMMIT_LOCK_ADMISSION_BUDGET_LE_1000MS,
        _ => rustfs_io_metrics::PUT_COMMIT_LOCK_ADMISSION_BUDGET_GT_1000MS,
    }
}

fn record_put_object_commit_lock_admission(op: &'static str, outcome: &'static str) {
    if op != "put_object_commit" || !rustfs_io_metrics::put_stage_metrics_enabled() {
        return;
    }
    rustfs_io_metrics::record_put_object_commit_lock_admission(put_object_commit_lock_admission_budget_label(), outcome);
}

fn put_object_commit_lock_acquire_error_outcome(op: &'static str, err: &rustfs_lock::error::LockError) -> &'static str {
    if put_object_commit_lock_timeout_override_enabled(op) && matches!(err, rustfs_lock::error::LockError::Timeout { .. }) {
        rustfs_io_metrics::PUT_COMMIT_LOCK_ADMISSION_OUTCOME_TIMEOUT_SLOWDOWN
    } else {
        rustfs_io_metrics::PUT_COMMIT_LOCK_ADMISSION_OUTCOME_LOCK_ERROR
    }
}

fn resolve_put_object_commit_lock_acquire_result(
    set: &SetDisks,
    op: &'static str,
    bucket: &str,
    object: &str,
    result: std::result::Result<rustfs_lock::namespace::NamespaceLockGuard, rustfs_lock::error::LockError>,
) -> Result<rustfs_lock::namespace::NamespaceLockGuard> {
    match result {
        Ok(guard) => {
            record_put_object_commit_lock_admission(op, rustfs_io_metrics::PUT_COMMIT_LOCK_ADMISSION_OUTCOME_ACQUIRED);
            Ok(guard)
        }
        Err(err) => {
            record_put_object_commit_lock_admission(op, put_object_commit_lock_acquire_error_outcome(op, &err));
            Err(map_put_object_commit_lock_acquire_error(set, op, bucket, object, err))
        }
    }
}

fn map_put_object_commit_lock_acquire_error(
    set: &SetDisks,
    op: &'static str,
    bucket: &str,
    object: &str,
    err: rustfs_lock::error::LockError,
) -> StorageError {
    if put_object_commit_lock_timeout_override_enabled(op) && matches!(err, rustfs_lock::error::LockError::Timeout { .. }) {
        StorageError::SlowDown
    } else {
        set.map_namespace_lock_error(bucket, object, "write", err)
    }
}

pub fn is_object_lock_diag_enabled() -> bool {
    let read_enabled = || {
        let enabled = rustfs_utils::get_env_bool(
            rustfs_config::ENV_OBJECT_LOCK_DIAG_ENABLE,
            rustfs_config::DEFAULT_OBJECT_LOCK_DIAG_ENABLE,
        );
        record_object_lock_diag_enabled(enabled);
        enabled
    };
    #[cfg(test)]
    {
        read_enabled()
    }
    #[cfg(not(test))]
    {
        *OBJECT_LOCK_DIAG_ENABLED.get_or_init(read_enabled)
    }
}

pub fn get_object_lock_diag_slow_acquire_threshold() -> Duration {
    Duration::from_millis(rustfs_utils::get_env_u64(
        rustfs_config::ENV_OBJECT_LOCK_DIAG_SLOW_ACQUIRE_MS,
        rustfs_config::DEFAULT_OBJECT_LOCK_DIAG_SLOW_ACQUIRE_MS,
    ))
}

pub fn get_object_lock_diag_slow_hold_threshold() -> Duration {
    Duration::from_millis(rustfs_utils::get_env_u64(
        rustfs_config::ENV_OBJECT_LOCK_DIAG_SLOW_HOLD_MS,
        rustfs_config::DEFAULT_OBJECT_LOCK_DIAG_SLOW_HOLD_MS,
    ))
}

/// Check if lock optimization is enabled.
/// Fully materialized reads release the read lock before returning. Streaming
/// reads retain it until the response body completes or is dropped.
///
/// **Note**: Cached via `OnceLock` in production — env var changes require
/// process restart. In test builds the env var is read directly so that
/// `temp_env` overrides take effect.
pub fn is_lock_optimization_enabled() -> bool {
    #[cfg(test)]
    {
        rustfs_utils::get_env_bool(
            rustfs_config::ENV_OBJECT_LOCK_OPTIMIZATION_ENABLE,
            rustfs_config::DEFAULT_OBJECT_LOCK_OPTIMIZATION_ENABLE,
        )
    }
    #[cfg(not(test))]
    {
        static CACHED: OnceLock<bool> = OnceLock::new();
        *CACHED.get_or_init(|| {
            rustfs_utils::get_env_bool(
                rustfs_config::ENV_OBJECT_LOCK_OPTIMIZATION_ENABLE,
                rustfs_config::DEFAULT_OBJECT_LOCK_OPTIMIZATION_ENABLE,
            )
        })
    }
}

/// Check if deadlock detection is enabled.
/// When enabled, lock operations are recorded for deadlock analysis.
///
/// **Note**: Cached via `OnceLock` — env var changes require process restart.
pub fn is_deadlock_detection_enabled() -> bool {
    static CACHED: OnceLock<bool> = OnceLock::new();
    *CACHED.get_or_init(|| {
        rustfs_utils::get_env_bool(
            rustfs_config::ENV_OBJECT_DEADLOCK_DETECTION_ENABLE,
            rustfs_config::DEFAULT_OBJECT_DEADLOCK_DETECTION_ENABLE,
        )
    })
}

// ============================================================================
// GET Optimization Flag Functions
//
// All functions use `OnceLock` for caching. Environment variable changes
// require process restart to take effect.
// ============================================================================

/// Check if multipart codec streaming is enabled.
///
/// When enabled, multipart objects use per-part codec streaming
/// instead of falling back to the legacy duplex path.
fn is_codec_streaming_multipart_enabled() -> bool {
    #[cfg(test)]
    {
        rustfs_utils::get_env_bool(
            ENV_RUSTFS_GET_CODEC_STREAMING_MULTIPART_ENABLE,
            DEFAULT_RUSTFS_GET_CODEC_STREAMING_MULTIPART_ENABLE,
        )
    }
    #[cfg(not(test))]
    {
        static CACHED: OnceLock<bool> = OnceLock::new();
        *CACHED.get_or_init(|| {
            rustfs_utils::get_env_bool(
                ENV_RUSTFS_GET_CODEC_STREAMING_MULTIPART_ENABLE,
                DEFAULT_RUSTFS_GET_CODEC_STREAMING_MULTIPART_ENABLE,
            )
        })
    }
}

fn get_codec_streaming_multipart_max_parts() -> usize {
    #[cfg(test)]
    {
        rustfs_utils::get_env_usize(
            ENV_RUSTFS_GET_CODEC_STREAMING_MULTIPART_MAX_PARTS,
            DEFAULT_RUSTFS_GET_CODEC_STREAMING_MULTIPART_MAX_PARTS,
        )
    }
    #[cfg(not(test))]
    {
        static CACHED: OnceLock<usize> = OnceLock::new();
        *CACHED.get_or_init(|| {
            rustfs_utils::get_env_usize(
                ENV_RUSTFS_GET_CODEC_STREAMING_MULTIPART_MAX_PARTS,
                DEFAULT_RUSTFS_GET_CODEC_STREAMING_MULTIPART_MAX_PARTS,
            )
        })
    }
}

/// Check if metadata early-stop is enabled (base flag).
///
/// **Note**: Cached via `OnceLock` in production. In test builds the env var
/// is read directly so that `temp_env` overrides take effect.
fn is_get_metadata_early_stop_enabled() -> bool {
    #[cfg(test)]
    {
        rustfs_utils::get_env_bool(ENV_RUSTFS_GET_METADATA_EARLY_STOP_ENABLE, DEFAULT_RUSTFS_GET_METADATA_EARLY_STOP_ENABLE)
    }
    #[cfg(not(test))]
    {
        static CACHED: OnceLock<bool> = OnceLock::new();
        *CACHED.get_or_init(|| {
            rustfs_utils::get_env_bool(ENV_RUSTFS_GET_METADATA_EARLY_STOP_ENABLE, DEFAULT_RUSTFS_GET_METADATA_EARLY_STOP_ENABLE)
        })
    }
}

/// Check if version-aware early-stop is enabled.
///
/// When enabled, versioned requests can early-stop when the requested
/// version_id reaches quorum across disks.
///
/// **Note**: Cached via `OnceLock` in production. In test builds the env var
/// is read directly so that `temp_env` overrides take effect.
fn is_version_early_stop_enabled() -> bool {
    #[cfg(test)]
    {
        rustfs_utils::get_env_bool(
            ENV_RUSTFS_GET_METADATA_VERSION_EARLY_STOP_ENABLE,
            DEFAULT_RUSTFS_GET_METADATA_VERSION_EARLY_STOP_ENABLE,
        )
    }
    #[cfg(not(test))]
    {
        static CACHED: OnceLock<bool> = OnceLock::new();
        *CACHED.get_or_init(|| {
            rustfs_utils::get_env_bool(
                ENV_RUSTFS_GET_METADATA_VERSION_EARLY_STOP_ENABLE,
                DEFAULT_RUSTFS_GET_METADATA_VERSION_EARLY_STOP_ENABLE,
            )
        })
    }
}

fn is_get_metadata_data_read_early_stop_enabled() -> bool {
    #[cfg(test)]
    {
        rustfs_utils::get_env_bool(
            ENV_RUSTFS_GET_METADATA_DATA_READ_EARLY_STOP_ENABLE,
            DEFAULT_RUSTFS_GET_METADATA_DATA_READ_EARLY_STOP_ENABLE,
        )
    }
    #[cfg(not(test))]
    {
        static CACHED: OnceLock<bool> = OnceLock::new();
        *CACHED.get_or_init(|| {
            rustfs_utils::get_env_bool(
                ENV_RUSTFS_GET_METADATA_DATA_READ_EARLY_STOP_ENABLE,
                DEFAULT_RUSTFS_GET_METADATA_DATA_READ_EARLY_STOP_ENABLE,
            )
        })
    }
}

fn is_get_metadata_non_inline_data_read_early_stop_enabled() -> bool {
    #[cfg(test)]
    {
        rustfs_utils::get_env_bool(
            ENV_RUSTFS_GET_METADATA_TWO_PHASE_READ_PLAN_ENABLE,
            DEFAULT_RUSTFS_GET_METADATA_TWO_PHASE_READ_PLAN_ENABLE,
        )
    }
    #[cfg(not(test))]
    {
        static CACHED: OnceLock<bool> = OnceLock::new();
        *CACHED.get_or_init(|| {
            rustfs_utils::get_env_bool(
                ENV_RUSTFS_GET_METADATA_TWO_PHASE_READ_PLAN_ENABLE,
                DEFAULT_RUSTFS_GET_METADATA_TWO_PHASE_READ_PLAN_ENABLE,
            )
        })
    }
}

fn is_get_metadata_early_stop_bounded_fanout_enabled() -> bool {
    #[cfg(test)]
    {
        rustfs_utils::get_env_bool(
            ENV_RUSTFS_GET_METADATA_EARLY_STOP_BOUNDED_FANOUT,
            DEFAULT_RUSTFS_GET_METADATA_EARLY_STOP_BOUNDED_FANOUT,
        )
    }
    #[cfg(not(test))]
    {
        static CACHED: OnceLock<bool> = OnceLock::new();
        *CACHED.get_or_init(|| {
            rustfs_utils::get_env_bool(
                ENV_RUSTFS_GET_METADATA_EARLY_STOP_BOUNDED_FANOUT,
                DEFAULT_RUSTFS_GET_METADATA_EARLY_STOP_BOUNDED_FANOUT,
            )
        })
    }
}

#[derive(Debug)]
struct GetMetadataSlowtailFaultConfig {
    delay: Duration,
    disks: Arc<[usize]>,
    bucket: Option<String>,
    object_prefix: Option<String>,
}

#[derive(Clone, Debug)]
struct GetMetadataSlowtailFaultRequest {
    delay: Duration,
    disks: Arc<[usize]>,
}

impl GetMetadataSlowtailFaultRequest {
    fn delay_for_disk(&self, disk_index: usize) -> Option<Duration> {
        self.disks.contains(&disk_index).then_some(self.delay)
    }
}

fn parse_get_metadata_slowtail_fault_disks(raw: &str) -> Option<Vec<usize>> {
    let mut disks = Vec::new();
    for item in raw.split(',').map(str::trim).filter(|item| !item.is_empty()) {
        let Ok(index) = item.parse::<usize>() else {
            return None;
        };
        if !disks.contains(&index) {
            disks.push(index);
        }
    }
    (!disks.is_empty()).then_some(disks)
}

fn load_get_metadata_slowtail_fault_config() -> Option<GetMetadataSlowtailFaultConfig> {
    let delay_ms = rustfs_utils::get_env_u64(ENV_RUSTFS_GET_METADATA_SLOWTAIL_FAULT_DELAY_MS, 0);
    if delay_ms == 0 {
        return None;
    }
    let disks = parse_get_metadata_slowtail_fault_disks(&std::env::var(ENV_RUSTFS_GET_METADATA_SLOWTAIL_FAULT_DISKS).ok()?)?;
    let bucket = std::env::var(ENV_RUSTFS_GET_METADATA_SLOWTAIL_FAULT_BUCKET)
        .ok()
        .filter(|value| !value.is_empty());
    let object_prefix = std::env::var(ENV_RUSTFS_GET_METADATA_SLOWTAIL_FAULT_OBJECT_PREFIX)
        .ok()
        .filter(|value| !value.is_empty());
    Some(GetMetadataSlowtailFaultConfig {
        delay: Duration::from_millis(delay_ms),
        disks: Arc::from(disks.into_boxed_slice()),
        bucket,
        object_prefix,
    })
}

fn get_metadata_slowtail_fault_request(bucket: &str, object: &str, read_data: bool) -> Option<GetMetadataSlowtailFaultRequest> {
    if !read_data {
        return None;
    }

    #[cfg(test)]
    let config = load_get_metadata_slowtail_fault_config();
    #[cfg(test)]
    let config = config.as_ref()?;
    #[cfg(not(test))]
    let config = ({
        static CACHED: OnceLock<Option<GetMetadataSlowtailFaultConfig>> = OnceLock::new();
        CACHED.get_or_init(load_get_metadata_slowtail_fault_config).as_ref()
    })?;

    if let Some(expected_bucket) = &config.bucket
        && expected_bucket != bucket
    {
        return None;
    }
    if let Some(expected_prefix) = &config.object_prefix
        && !object.starts_with(expected_prefix)
    {
        return None;
    }
    Some(GetMetadataSlowtailFaultRequest {
        delay: config.delay,
        disks: config.disks.clone(),
    })
}

#[cfg(test)]
fn get_metadata_slowtail_fault_delay(bucket: &str, object: &str, disk_index: usize, read_data: bool) -> Option<Duration> {
    get_metadata_slowtail_fault_request(bucket, object, read_data)?.delay_for_disk(disk_index)
}

/// Check if multipart reads prefetch the next part's bitrot reader setup
/// while the current part decodes (backlog#870).
///
/// **Note**: Cached via `OnceLock` in production. In test builds the env var
/// is read directly so that `temp_env` overrides take effect.
fn is_multipart_reader_setup_prefetch_enabled() -> bool {
    #[cfg(test)]
    {
        rustfs_utils::get_env_bool(
            ENV_RUSTFS_GET_MULTIPART_READER_SETUP_PREFETCH,
            DEFAULT_RUSTFS_GET_MULTIPART_READER_SETUP_PREFETCH,
        )
    }
    #[cfg(not(test))]
    {
        static CACHED: OnceLock<bool> = OnceLock::new();
        *CACHED.get_or_init(|| {
            rustfs_utils::get_env_bool(
                ENV_RUSTFS_GET_MULTIPART_READER_SETUP_PREFETCH,
                DEFAULT_RUSTFS_GET_MULTIPART_READER_SETUP_PREFETCH,
            )
        })
    }
}

#[allow(
    dead_code,
    reason = "percentage-rollout facet of the metadata early-stop switch; its predicate has no caller while the sibling enable flag is live (backlog#1823)"
)]
fn get_metadata_early_stop_rollout_pct() -> u32 {
    static CACHED: OnceLock<u32> = OnceLock::new();
    *CACHED.get_or_init(|| {
        rustfs_utils::get_env_u32(
            ENV_RUSTFS_GET_METADATA_EARLY_STOP_ROLLOUT_PCT,
            DEFAULT_RUSTFS_GET_METADATA_EARLY_STOP_ROLLOUT_PCT,
        )
    })
}

// --- Request-Level Decision Functions ---

/// Determine if an optimization should be enabled for a specific request.
///
/// Uses a stable hash of `(bucket, object)` to ensure the same object
/// always gets consistent behavior. This enables percentage-based gradual rollout.
fn is_optimization_enabled_for_request(base_enabled: bool, rollout_pct: u32, bucket: &str, object: &str) -> bool {
    if !base_enabled || rollout_pct == 0 {
        return false;
    }
    if rollout_pct >= 100 {
        return true;
    }

    // Stable hash: same (bucket, object) always produces the same result
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    bucket.hash(&mut hasher);
    object.hash(&mut hasher);
    let hash = hasher.finish() % 100;

    (hash as u32) < rollout_pct
}
/// Should this specific request use codec streaming?
fn should_use_codec_streaming(config: GetCodecStreamingConfig, bucket: &str, object: &str) -> bool {
    is_optimization_enabled_for_request(config.enabled, config.rollout_pct, bucket, object)
}

pub(in crate::set_disk) fn codec_streaming_rollout_applies(bucket: &str, object: &str, has_object_sink: bool) -> bool {
    if has_object_sink {
        // A caller-provided sink keeps the request on the legacy producer, so
        // metadata planning must not treat it as codec streaming either.
        return false;
    }
    let config = get_codec_streaming_config();
    config.enabled
        && config.body_compat_confirmed
        && config.header_compat_confirmed
        && config.rollout.is_opted_in()
        && should_use_codec_streaming(config, bucket, object)
}

/// Whether the default `auto` rollout prefers codec streaming for this erasure
/// layout and object size.
///
/// Auto targets erasure sets with at most two data shards and at least one
/// parity shard (1+1, 2+1 and 2+2 layouts) serving objects of at least 64 MiB,
/// where the codec streaming pipeline has been benchmarked faster than the
/// legacy duplex reader. Sets with three or more data shards and parity-free
/// EC:0 keep the legacy reader.
fn codec_streaming_auto_preferred(fi: &FileInfo, object_size: i64) -> bool {
    fi.erasure.data_blocks > 0
        && fi.erasure.data_blocks <= CODEC_STREAMING_AUTO_MAX_DATA_SHARDS
        && fi.erasure.parity_blocks > 0
        && object_size >= CODEC_STREAMING_AUTO_MIN_OBJECT_BYTES
}

/// Whether the default `auto` rollout selects codec streaming for a metadata
/// candidate.
///
/// Data-read metadata early-stop must not short-circuit a GET that will be
/// served by the codec streaming reader, so metadata read callers treat a true
/// result like an explicit rollout opt-in. A request carrying a caller sink is
/// served by the legacy producer (see `GetCodecStreamingFallbackReason::ObjectSink`)
/// and therefore never counts as an auto candidate.
pub(in crate::set_disk) fn codec_streaming_auto_candidate(
    bucket: &str,
    object: &str,
    candidate: &FileInfo,
    has_object_sink: bool,
) -> bool {
    let config = get_codec_streaming_config();
    !has_object_sink
        && matches!(config.rollout, GetCodecStreamingRollout::Auto)
        && config.body_compat_confirmed
        && config.header_compat_confirmed
        && codec_streaming_auto_preferred(candidate, candidate.size)
        && is_lock_optimization_enabled()
        && get_object_read_policy() != GetObjectReadPolicy::CopySource
        && should_use_codec_streaming(config, bucket, object)
        && codec_streaming_size_fallback(config, candidate.size).is_none()
}

fn codec_streaming_size_fallback(config: GetCodecStreamingConfig, size: i64) -> Option<GetCodecStreamingFallbackReason> {
    match i64::try_from(config.min_size) {
        Err(_) => Some(GetCodecStreamingFallbackReason::InvalidMinSize),
        Ok(min_size) if size < min_size => Some(GetCodecStreamingFallbackReason::BelowMinSize),
        Ok(_) => None,
    }
}

/// Should this specific request use metadata early-stop?
#[allow(
    dead_code,
    reason = "percentage-rollout facet of the metadata early-stop switch; its predicate has no caller while the sibling enable flag is live (backlog#1823)"
)]
pub fn should_use_metadata_early_stop(bucket: &str, object: &str) -> bool {
    let base = is_get_metadata_early_stop_enabled();
    let pct = get_metadata_early_stop_rollout_pct();
    is_optimization_enabled_for_request(base, pct, bucket, object)
}

fn is_get_codec_streaming_data_blocks_first_enabled() -> bool {
    #[cfg(test)]
    {
        rustfs_utils::get_env_bool(
            ENV_RUSTFS_GET_CODEC_STREAMING_DATA_BLOCKS_FIRST_ENABLE,
            DEFAULT_RUSTFS_GET_CODEC_STREAMING_DATA_BLOCKS_FIRST_ENABLE,
        )
    }
    #[cfg(not(test))]
    {
        static CACHED: OnceLock<bool> = OnceLock::new();
        *CACHED.get_or_init(|| {
            rustfs_utils::get_env_bool(
                ENV_RUSTFS_GET_CODEC_STREAMING_DATA_BLOCKS_FIRST_ENABLE,
                DEFAULT_RUSTFS_GET_CODEC_STREAMING_DATA_BLOCKS_FIRST_ENABLE,
            )
        })
    }
}

fn get_codec_streaming_data_blocks_first_max_size() -> usize {
    #[cfg(test)]
    {
        rustfs_utils::get_env_usize(
            ENV_RUSTFS_GET_CODEC_STREAMING_DATA_BLOCKS_FIRST_MAX_SIZE,
            DEFAULT_RUSTFS_GET_CODEC_STREAMING_DATA_BLOCKS_FIRST_MAX_SIZE,
        )
    }
    #[cfg(not(test))]
    {
        static CACHED: OnceLock<usize> = OnceLock::new();
        *CACHED.get_or_init(|| {
            rustfs_utils::get_env_usize(
                ENV_RUSTFS_GET_CODEC_STREAMING_DATA_BLOCKS_FIRST_MAX_SIZE,
                DEFAULT_RUSTFS_GET_CODEC_STREAMING_DATA_BLOCKS_FIRST_MAX_SIZE,
            )
        })
    }
}

fn get_object_metadata_cache_max_entries() -> usize {
    #[cfg(test)]
    {
        rustfs_utils::get_env_usize(
            ENV_RUSTFS_GET_OBJECT_METADATA_CACHE_MAX_ENTRIES,
            DEFAULT_GET_OBJECT_METADATA_CACHE_MAX_ENTRIES,
        )
        .max(1)
    }
    #[cfg(not(test))]
    {
        static CACHED: OnceLock<usize> = OnceLock::new();
        *CACHED.get_or_init(|| {
            rustfs_utils::get_env_usize(
                ENV_RUSTFS_GET_OBJECT_METADATA_CACHE_MAX_ENTRIES,
                DEFAULT_GET_OBJECT_METADATA_CACHE_MAX_ENTRIES,
            )
            .max(1)
        })
    }
}

pub(crate) fn is_get_object_metadata_cache_distributed_proof_enabled() -> bool {
    #[cfg(any(test, feature = "e2e-test-hooks"))]
    {
        rustfs_utils::get_env_bool(
            ENV_RUSTFS_EXPERIMENTAL_GET_OBJECT_METADATA_CACHE_DISTRIBUTED_PROOF_ENABLE,
            DEFAULT_RUSTFS_EXPERIMENTAL_GET_OBJECT_METADATA_CACHE_DISTRIBUTED_PROOF_ENABLE,
        )
    }
    #[cfg(not(any(test, feature = "e2e-test-hooks")))]
    {
        false
    }
}

fn is_get_small_object_direct_memory_enabled() -> bool {
    #[cfg(test)]
    {
        rustfs_utils::get_env_bool(ENV_RUSTFS_GET_SMALL_OBJECT_DIRECT_MEMORY, DEFAULT_RUSTFS_GET_SMALL_OBJECT_DIRECT_MEMORY)
    }
    #[cfg(not(test))]
    {
        static CACHED: OnceLock<bool> = OnceLock::new();
        *CACHED.get_or_init(|| {
            rustfs_utils::get_env_bool(ENV_RUSTFS_GET_SMALL_OBJECT_DIRECT_MEMORY, DEFAULT_RUSTFS_GET_SMALL_OBJECT_DIRECT_MEMORY)
        })
    }
}

fn get_small_object_direct_memory_threshold() -> usize {
    #[cfg(test)]
    {
        rustfs_utils::get_env_usize(
            ENV_RUSTFS_GET_SMALL_OBJECT_DIRECT_MEMORY_THRESHOLD,
            DEFAULT_RUSTFS_GET_SMALL_OBJECT_DIRECT_MEMORY_THRESHOLD,
        )
    }
    #[cfg(not(test))]
    {
        static CACHED: OnceLock<usize> = OnceLock::new();
        *CACHED.get_or_init(|| {
            rustfs_utils::get_env_usize(
                ENV_RUSTFS_GET_SMALL_OBJECT_DIRECT_MEMORY_THRESHOLD,
                DEFAULT_RUSTFS_GET_SMALL_OBJECT_DIRECT_MEMORY_THRESHOLD,
            )
        })
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum GetCodecStreamingEngine {
    Legacy,
    Rustfs,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct GetCodecStreamingConfig {
    enabled: bool,
    rollout: GetCodecStreamingRollout,
    rollout_pct: u32,
    body_compat_confirmed: bool,
    header_compat_confirmed: bool,
    engine: GetCodecStreamingEngine,
    min_size: usize,
}

fn parse_get_codec_streaming_engine(engine: &str) -> GetCodecStreamingEngine {
    match engine.trim() {
        value if value.eq_ignore_ascii_case(GET_CODEC_STREAMING_ENGINE_RUSTFS) => GetCodecStreamingEngine::Rustfs,
        value if value.eq_ignore_ascii_case(GET_CODEC_STREAMING_ENGINE_LEGACY) => GetCodecStreamingEngine::Legacy,
        _ => GetCodecStreamingEngine::Legacy,
    }
}

fn parse_get_codec_streaming_rollout(rollout: &str) -> GetCodecStreamingRollout {
    match rollout.trim() {
        // `auto` is the default and only selects the layouts and sizes where the
        // legacy duplex reader is slower. `on`/`full`/`production` opt every
        // eligible object in; `internal`/`benchmark` remain accepted aliases for
        // backward compatibility. Anything else stays on the legacy reader.
        value if value.eq_ignore_ascii_case("auto") => GetCodecStreamingRollout::Auto,
        value
            if value.eq_ignore_ascii_case("on")
                || value.eq_ignore_ascii_case("full")
                || value.eq_ignore_ascii_case("production") =>
        {
            GetCodecStreamingRollout::On
        }
        value if value.eq_ignore_ascii_case("internal") => GetCodecStreamingRollout::Internal,
        value if value.eq_ignore_ascii_case("benchmark") => GetCodecStreamingRollout::Benchmark,
        _ => GetCodecStreamingRollout::Off,
    }
}

fn load_get_codec_streaming_config() -> GetCodecStreamingConfig {
    let engine = parse_get_codec_streaming_engine(&rustfs_utils::get_env_str(
        ENV_RUSTFS_GET_CODEC_STREAMING_ENGINE,
        DEFAULT_RUSTFS_GET_CODEC_STREAMING_ENGINE,
    ));
    let min_size = if std::env::var_os(ENV_RUSTFS_GET_CODEC_STREAMING_MIN_SIZE).is_some() {
        rustfs_utils::get_env_usize(ENV_RUSTFS_GET_CODEC_STREAMING_MIN_SIZE, DEFAULT_RUSTFS_GET_CODEC_STREAMING_MIN_SIZE)
    } else {
        match engine {
            GetCodecStreamingEngine::Rustfs => rustfs_utils::get_env_usize(
                ENV_RUSTFS_GET_CODEC_STREAMING_RUSTFS_MIN_SIZE,
                DEFAULT_RUSTFS_GET_CODEC_STREAMING_RUSTFS_MIN_SIZE,
            ),
            GetCodecStreamingEngine::Legacy => DEFAULT_RUSTFS_GET_CODEC_STREAMING_MIN_SIZE,
        }
    };

    GetCodecStreamingConfig {
        enabled: rustfs_utils::get_env_bool(ENV_RUSTFS_GET_CODEC_STREAMING_ENABLE, DEFAULT_RUSTFS_GET_CODEC_STREAMING_ENABLE),
        rollout: parse_get_codec_streaming_rollout(&rustfs_utils::get_env_str(
            ENV_RUSTFS_GET_CODEC_STREAMING_ROLLOUT,
            DEFAULT_RUSTFS_GET_CODEC_STREAMING_ROLLOUT,
        )),
        rollout_pct: rustfs_utils::get_env_u32(
            ENV_RUSTFS_GET_CODEC_STREAMING_ROLLOUT_PCT,
            DEFAULT_RUSTFS_GET_CODEC_STREAMING_ROLLOUT_PCT,
        ),
        body_compat_confirmed: rustfs_utils::get_env_bool(ENV_RUSTFS_GET_CODEC_STREAMING_BODY_COMPAT_CONFIRMED, true),
        header_compat_confirmed: rustfs_utils::get_env_bool(ENV_RUSTFS_GET_CODEC_STREAMING_HEADER_COMPAT_CONFIRMED, true),
        engine,
        min_size,
    }
}

fn get_codec_streaming_config_cached_core(load: impl FnOnce() -> GetCodecStreamingConfig) -> GetCodecStreamingConfig {
    static CACHED: OnceLock<GetCodecStreamingConfig> = OnceLock::new();
    *CACHED.get_or_init(load)
}

fn get_codec_streaming_config() -> GetCodecStreamingConfig {
    #[cfg(test)]
    {
        load_get_codec_streaming_config()
    }
    #[cfg(not(test))]
    {
        get_codec_streaming_config_cached_core(load_get_codec_streaming_config)
    }
}

/// Shared kill-switch and compatibility guard for all non-duplex GET readers.
/// Size-specific readers may have independent rollout gates, but they must not
/// bypass these emergency controls.
pub(super) fn is_get_codec_streaming_base_enabled() -> bool {
    let config = get_codec_streaming_config();
    config.enabled && config.body_compat_confirmed && config.header_compat_confirmed
}

fn get_codec_streaming_engine() -> GetCodecStreamingEngine {
    get_codec_streaming_config().engine
}

fn build_get_codec_streaming_decode_engine(erasure: coding::Erasure) -> std::io::Result<CodecStreamingDecodeEngine> {
    match get_codec_streaming_engine() {
        GetCodecStreamingEngine::Legacy => Ok(CodecStreamingDecodeEngine::legacy(erasure)),
        GetCodecStreamingEngine::Rustfs => CodecStreamingDecodeEngine::rustfs(&erasure),
    }
}

fn get_codec_streaming_metrics_path() -> &'static str {
    match get_codec_streaming_engine() {
        GetCodecStreamingEngine::Legacy => GET_OBJECT_PATH_CODEC_STREAMING_LEGACY_ENGINE,
        GetCodecStreamingEngine::Rustfs => GET_OBJECT_PATH_CODEC_STREAMING_RUSTFS_ENGINE,
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum GetCodecStreamingDecision {
    Use,
    Fallback(GetCodecStreamingFallbackReason),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum GetCodecStreamingRollout {
    /// Default. Codec streaming is used only where the legacy duplex reader is
    /// slower: small-parity erasure layouts serving large objects.
    Auto,
    /// Explicit opt-out. GET uses the legacy duplex path.
    Off,
    /// Production enablement token (`on`/`full`/`production`).
    On,
    /// Backward-compatible aliases that also opt the fast path in.
    Internal,
    Benchmark,
}

impl GetCodecStreamingRollout {
    const fn is_opted_in(self) -> bool {
        matches!(self, Self::On | Self::Internal | Self::Benchmark)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum GetCodecStreamingFallbackReason {
    Disabled,
    RolloutNotOptedIn,
    RolloutPctNotSelected,
    BodyCompatibilityUnconfirmed,
    HeaderCompatibilityUnconfirmed,
    LockOptimizationDisabled,
    Range,
    PartNumber,
    BelowMinSize,
    Encrypted,
    Compressed,
    Remote,
    Multipart,
    InvalidMinSize,
    ReadQuorumNotSafe,
    MultipartPartLimit,
    CopySourceDemandBound,
    InvalidMetadataShape,
    ObjectSink,
}

impl GetCodecStreamingFallbackReason {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Disabled => "disabled",
            Self::RolloutNotOptedIn => "rollout_not_opted_in",
            Self::RolloutPctNotSelected => "rollout_pct_not_selected",
            Self::BodyCompatibilityUnconfirmed => "body_compatibility_unconfirmed",
            Self::HeaderCompatibilityUnconfirmed => "header_compatibility_unconfirmed",
            Self::LockOptimizationDisabled => "lock_optimization_disabled",
            Self::Range => "range",
            Self::PartNumber => "part_number",
            Self::BelowMinSize => "below_min_size",
            Self::Encrypted => "encrypted",
            Self::Compressed => "compressed",
            Self::Remote => "remote",
            Self::Multipart => "multipart",
            Self::InvalidMinSize => "invalid_min_size",
            Self::ReadQuorumNotSafe => "read_quorum_not_safe",
            Self::MultipartPartLimit => "multipart_part_limit",
            Self::CopySourceDemandBound => "copy_source_demand_bound",
            Self::InvalidMetadataShape => "invalid_metadata_shape",
            Self::ObjectSink => "object_sink",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum GetCodecStreamingObjectClass {
    PlainSinglePart,
    Range,
    Encrypted,
    Compressed,
    Remote,
    Multipart,
}

impl GetCodecStreamingObjectClass {
    const fn as_str(self) -> &'static str {
        match self {
            Self::PlainSinglePart => crate::diagnostics::get::GET_CODEC_STREAMING_OBJECT_CLASS_PLAIN_SINGLE_PART,
            Self::Range => crate::diagnostics::get::GET_CODEC_STREAMING_OBJECT_CLASS_RANGE,
            Self::Encrypted => crate::diagnostics::get::GET_CODEC_STREAMING_OBJECT_CLASS_ENCRYPTED,
            Self::Compressed => crate::diagnostics::get::GET_CODEC_STREAMING_OBJECT_CLASS_COMPRESSED,
            Self::Remote => crate::diagnostics::get::GET_CODEC_STREAMING_OBJECT_CLASS_REMOTE,
            Self::Multipart => crate::diagnostics::get::GET_CODEC_STREAMING_OBJECT_CLASS_MULTIPART,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct GetCodecStreamingGate {
    object_class: GetCodecStreamingObjectClass,
    decision: GetCodecStreamingDecision,
    prefer_data_blocks_first_reader_setup: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum GetDirectMemoryDecision {
    Use { object_size: usize },
    Fallback(GetDirectMemoryFallbackReason),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum GetDirectMemoryFallbackReason {
    Disabled,
    ThresholdZero,
    Range,
    PartNumber,
    VersionId,
    InclFreeVersions,
    SkipFreeVersion,
    DataMovement,
    RawDataMovementRead,
    DeleteMarker,
    MetadataOnly,
    VersionOnly,
    Encrypted,
    Compressed,
    Remote,
    ObjectInfoMultipart,
    FileInfoMultipart,
    MetadataShape,
    InvalidSize,
    SizeMismatch,
    AboveThreshold,
}

impl GetDirectMemoryFallbackReason {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Disabled => "disabled",
            Self::ThresholdZero => "threshold_zero",
            Self::Range => "range",
            Self::PartNumber => "part_number",
            Self::VersionId => "version_id",
            Self::InclFreeVersions => "incl_free_versions",
            Self::SkipFreeVersion => "skip_free_version",
            Self::DataMovement => "data_movement",
            Self::RawDataMovementRead => "raw_data_movement_read",
            Self::DeleteMarker => "delete_marker",
            Self::MetadataOnly => "metadata_only",
            Self::VersionOnly => "version_only",
            Self::Encrypted => "encrypted",
            Self::Compressed => "compressed",
            Self::Remote => "remote",
            Self::ObjectInfoMultipart => "object_info_multipart",
            Self::FileInfoMultipart => "file_info_multipart",
            Self::MetadataShape => "metadata_shape",
            Self::InvalidSize => "invalid_size",
            Self::SizeMismatch => "size_mismatch",
            Self::AboveThreshold => "above_threshold",
        }
    }
}

fn record_get_codec_streaming_gate_decision(
    object_class: GetCodecStreamingObjectClass,
    decision: GetCodecStreamingDecision,
    size_bucket: &'static str,
) {
    let (outcome, reason) = match decision {
        GetCodecStreamingDecision::Use => (
            crate::diagnostics::get::GET_CODEC_STREAMING_DECISION_USE,
            crate::diagnostics::get::GET_CODEC_STREAMING_REASON_NONE,
        ),
        GetCodecStreamingDecision::Fallback(reason) => {
            (crate::diagnostics::get::GET_CODEC_STREAMING_DECISION_FALLBACK, reason.as_str())
        }
    };
    let object_class = object_class.as_str();
    rustfs_io_metrics::record_get_object_codec_streaming_decision(outcome, object_class, reason);
    rustfs_io_metrics::record_get_object_codec_streaming_decision_by_size(outcome, object_class, reason, size_bucket);
}

fn record_get_direct_memory_decision(
    object_class: GetCodecStreamingObjectClass,
    decision: GetDirectMemoryDecision,
    size_bucket: &'static str,
) {
    let (outcome, reason) = match decision {
        GetDirectMemoryDecision::Use { .. } => (
            crate::diagnostics::get::GET_DIRECT_MEMORY_DECISION_USE,
            crate::diagnostics::get::GET_DIRECT_MEMORY_REASON_NONE,
        ),
        GetDirectMemoryDecision::Fallback(reason) => {
            (crate::diagnostics::get::GET_DIRECT_MEMORY_DECISION_FALLBACK, reason.as_str())
        }
    };
    rustfs_io_metrics::record_get_object_direct_memory_decision(outcome, object_class.as_str(), reason, size_bucket);
}

fn record_get_object_reader_path_observation(
    path: &'static str,
    object_class: GetCodecStreamingObjectClass,
    size_bucket: &'static str,
) {
    #[cfg(test)]
    LAST_GET_OBJECT_READER_PATH.store(
        match path {
            crate::set_disk::read::GET_OBJECT_PATH_MID_SIZE_STREAMING => 1,
            GET_OBJECT_PATH_DIRECT_MEMORY => 2,
            GET_OBJECT_PATH_INLINE_DIRECT => 3,
            GET_OBJECT_PATH_BODY_CACHE => 4,
            GET_OBJECT_PATH_CODEC_STREAMING => 5,
            GET_OBJECT_PATH_REMOTE_TRANSITION => 6,
            GET_OBJECT_PATH_EMPTY => 7,
            GET_OBJECT_PATH_LEGACY_DUPLEX => 8,
            _ => 255,
        },
        Ordering::Relaxed,
    );
    rustfs_io_metrics::record_get_object_reader_path(path);
    rustfs_io_metrics::record_get_object_reader_path_by_size(path, object_class.as_str(), size_bucket);
}

#[cfg(test)]
static LAST_GET_OBJECT_READER_PATH: AtomicU64 = AtomicU64::new(0);

#[cfg(test)]
pub(crate) fn reset_test_get_object_reader_path() {
    LAST_GET_OBJECT_READER_PATH.store(0, Ordering::Relaxed);
}

#[cfg(test)]
pub(crate) fn test_get_object_reader_selected_mid_size() -> bool {
    LAST_GET_OBJECT_READER_PATH.load(Ordering::Relaxed) == 1
}

#[cfg(test)]
pub(crate) fn test_get_object_reader_path_id() -> u64 {
    LAST_GET_OBJECT_READER_PATH.load(Ordering::Relaxed)
}

fn classify_get_codec_streaming_object_class(
    range: &Option<HTTPRangeSpec>,
    object_info: &ObjectInfo,
    fi: &FileInfo,
) -> GetCodecStreamingObjectClass {
    if range.is_some() {
        return GetCodecStreamingObjectClass::Range;
    }
    if object_info.is_encrypted() {
        return GetCodecStreamingObjectClass::Encrypted;
    }
    if object_info.is_compressed() || fi.is_compressed() {
        return GetCodecStreamingObjectClass::Compressed;
    }
    if object_info.is_remote() {
        return GetCodecStreamingObjectClass::Remote;
    }
    if fi.parts.len() != 1 {
        return GetCodecStreamingObjectClass::Multipart;
    }
    GetCodecStreamingObjectClass::PlainSinglePart
}

#[allow(dead_code, reason = "asserted by this file's tests (backlog#1823)")]
fn is_get_small_object_direct_memory_eligible_with_threshold(
    range: &Option<HTTPRangeSpec>,
    object_info: &ObjectInfo,
    fi: &FileInfo,
    opts: &ObjectOptions,
    threshold: usize,
) -> bool {
    matches!(
        get_small_object_direct_memory_decision_with_threshold(range, object_info, fi, opts, true, threshold),
        GetDirectMemoryDecision::Use { .. }
    )
}

fn get_small_object_direct_memory_decision_with_threshold(
    range: &Option<HTTPRangeSpec>,
    object_info: &ObjectInfo,
    fi: &FileInfo,
    opts: &ObjectOptions,
    enabled: bool,
    threshold: usize,
) -> GetDirectMemoryDecision {
    get_small_object_direct_memory_decision_with_threshold_and_plan(
        range,
        object_info,
        fi,
        opts,
        enabled,
        threshold,
        ReadPathPlan::new(object_info, fi),
    )
}

fn get_small_object_direct_memory_decision_with_threshold_and_plan(
    range: &Option<HTTPRangeSpec>,
    object_info: &ObjectInfo,
    fi: &FileInfo,
    opts: &ObjectOptions,
    enabled: bool,
    threshold: usize,
    plan: ReadPathPlan,
) -> GetDirectMemoryDecision {
    if !enabled {
        return GetDirectMemoryDecision::Fallback(GetDirectMemoryFallbackReason::Disabled);
    }
    if threshold == 0 {
        return GetDirectMemoryDecision::Fallback(GetDirectMemoryFallbackReason::ThresholdZero);
    }
    if range.is_some() {
        return GetDirectMemoryDecision::Fallback(GetDirectMemoryFallbackReason::Range);
    }
    if opts.part_number.is_some() {
        return GetDirectMemoryDecision::Fallback(GetDirectMemoryFallbackReason::PartNumber);
    }
    if opts.version_id.is_some() {
        return GetDirectMemoryDecision::Fallback(GetDirectMemoryFallbackReason::VersionId);
    }
    // Bucket-level versioning no longer blocks the inline path (rustfs/backlog#1802):
    // `fi` here is the already-resolved target version, so reassembling its inlined
    // data shards is correct whether the bucket is versioned or not. This direct-memory
    // decision still falls back for an explicit versionId (the `version_id` check above);
    // a delete-marker latest is rejected below.
    if opts.incl_free_versions {
        return GetDirectMemoryDecision::Fallback(GetDirectMemoryFallbackReason::InclFreeVersions);
    }
    if opts.skip_free_version {
        return GetDirectMemoryDecision::Fallback(GetDirectMemoryFallbackReason::SkipFreeVersion);
    }
    if opts.data_movement {
        return GetDirectMemoryDecision::Fallback(GetDirectMemoryFallbackReason::DataMovement);
    }
    if opts.raw_data_movement_read {
        return GetDirectMemoryDecision::Fallback(GetDirectMemoryFallbackReason::RawDataMovementRead);
    }
    if object_info.delete_marker {
        return GetDirectMemoryDecision::Fallback(GetDirectMemoryFallbackReason::DeleteMarker);
    }
    if object_info.metadata_only {
        return GetDirectMemoryDecision::Fallback(GetDirectMemoryFallbackReason::MetadataOnly);
    }
    if object_info.version_only {
        return GetDirectMemoryDecision::Fallback(GetDirectMemoryFallbackReason::VersionOnly);
    }
    if object_info.is_encrypted() {
        return GetDirectMemoryDecision::Fallback(GetDirectMemoryFallbackReason::Encrypted);
    }
    if object_info.is_compressed() {
        return GetDirectMemoryDecision::Fallback(GetDirectMemoryFallbackReason::Compressed);
    }
    if object_info.is_remote() {
        return GetDirectMemoryDecision::Fallback(GetDirectMemoryFallbackReason::Remote);
    }
    if object_info.parts.len() != 1 {
        return GetDirectMemoryDecision::Fallback(GetDirectMemoryFallbackReason::ObjectInfoMultipart);
    }
    if fi.parts.len() != 1 {
        return GetDirectMemoryDecision::Fallback(GetDirectMemoryFallbackReason::FileInfoMultipart);
    }

    if object_info.size != fi.size {
        return GetDirectMemoryDecision::Fallback(GetDirectMemoryFallbackReason::SizeMismatch);
    }
    let Some(shape) = plan.shape() else {
        return GetDirectMemoryDecision::Fallback(GetDirectMemoryFallbackReason::MetadataShape);
    };
    let object_size = shape.object_size;
    if object_size == 0 {
        return GetDirectMemoryDecision::Fallback(GetDirectMemoryFallbackReason::InvalidSize);
    }
    if !plan.is_plain() {
        if object_info.is_encrypted() || fi.metadata.keys().any(|key| is_object_encryption_marker(key)) {
            return GetDirectMemoryDecision::Fallback(GetDirectMemoryFallbackReason::Encrypted);
        }
        if object_info.is_compressed() || fi.is_compressed() {
            return GetDirectMemoryDecision::Fallback(GetDirectMemoryFallbackReason::Compressed);
        }
        return GetDirectMemoryDecision::Fallback(GetDirectMemoryFallbackReason::Remote);
    }
    if object_size > threshold {
        return GetDirectMemoryDecision::Fallback(GetDirectMemoryFallbackReason::AboveThreshold);
    }

    GetDirectMemoryDecision::Use { object_size }
}

#[allow(dead_code, reason = "asserted by this file's gate tests")]
fn get_small_object_direct_memory_decision(
    range: &Option<HTTPRangeSpec>,
    object_info: &ObjectInfo,
    fi: &FileInfo,
    opts: &ObjectOptions,
) -> GetDirectMemoryDecision {
    get_small_object_direct_memory_decision_with_threshold(
        range,
        object_info,
        fi,
        opts,
        is_get_small_object_direct_memory_enabled(),
        get_small_object_direct_memory_threshold(),
    )
}

fn should_prefer_codec_streaming_data_blocks_first_reader_setup(
    object_class: GetCodecStreamingObjectClass,
    object_size: i64,
) -> bool {
    if !is_get_codec_streaming_data_blocks_first_enabled()
        || object_class != GetCodecStreamingObjectClass::PlainSinglePart
        || object_size <= 0
    {
        return false;
    }

    let Ok(object_size) = usize::try_from(object_size) else {
        return false;
    };
    let max_size = get_codec_streaming_data_blocks_first_max_size();
    max_size > 0 && object_size <= max_size
}

#[allow(
    dead_code,
    clippy::too_many_arguments,
    reason = "asserted by this file's gate tests; keeps the hot-path gate inputs explicit"
)]
fn get_codec_streaming_reader_gate(
    bucket: &str,
    object: &str,
    part_number: Option<usize>,
    object_class: GetCodecStreamingObjectClass,
    object_info: &ObjectInfo,
    fi: &FileInfo,
    lock_optimization_enabled: bool,
    has_object_sink: bool,
) -> GetCodecStreamingGate {
    get_codec_streaming_reader_gate_with_plan(
        bucket,
        object,
        part_number,
        object_class,
        object_info,
        fi,
        lock_optimization_enabled,
        has_object_sink,
        ReadPathPlan::new(object_info, fi),
    )
}

#[allow(clippy::too_many_arguments, reason = "keeps the hot-path gate inputs explicit")]
fn get_codec_streaming_reader_gate_with_plan(
    bucket: &str,
    object: &str,
    part_number: Option<usize>,
    object_class: GetCodecStreamingObjectClass,
    object_info: &ObjectInfo,
    fi: &FileInfo,
    lock_optimization_enabled: bool,
    has_object_sink: bool,
    plan: ReadPathPlan,
) -> GetCodecStreamingGate {
    let config = get_codec_streaming_config();

    if !config.enabled {
        return GetCodecStreamingGate {
            object_class,
            decision: GetCodecStreamingDecision::Fallback(GetCodecStreamingFallbackReason::Disabled),
            prefer_data_blocks_first_reader_setup: false,
        };
    }
    if has_object_sink {
        // A caller-provided GetObjectSink (for example the S3-over-RDMA
        // staging sink) owns the destination bytes and its max_bytes limit is
        // enforced by the legacy producer before any byte is written. The
        // codec streaming reader has no sink wiring and would silently discard
        // the caller's sink, so keep the legacy duplex reader for it.
        return GetCodecStreamingGate {
            object_class,
            decision: GetCodecStreamingDecision::Fallback(GetCodecStreamingFallbackReason::ObjectSink),
            prefer_data_blocks_first_reader_setup: false,
        };
    }
    if matches!(get_object_read_policy(), GetObjectReadPolicy::CopySource) {
        // The codec reader has its own bounded fill worker.  It may still
        // request an additional stripe for a plain single-part object even
        // when multipart setup prefetch is disabled, so copy sources use the
        // legacy demand-bound reader for every object class.
        return GetCodecStreamingGate {
            object_class,
            decision: GetCodecStreamingDecision::Fallback(GetCodecStreamingFallbackReason::CopySourceDemandBound),
            prefer_data_blocks_first_reader_setup: false,
        };
    }
    let auto_selected =
        matches!(config.rollout, GetCodecStreamingRollout::Auto) && codec_streaming_auto_preferred(fi, object_info.size);
    if !config.rollout.is_opted_in() && !auto_selected {
        return GetCodecStreamingGate {
            object_class,
            decision: GetCodecStreamingDecision::Fallback(GetCodecStreamingFallbackReason::RolloutNotOptedIn),
            prefer_data_blocks_first_reader_setup: false,
        };
    }
    if !should_use_codec_streaming(config, bucket, object) {
        return GetCodecStreamingGate {
            object_class,
            decision: GetCodecStreamingDecision::Fallback(GetCodecStreamingFallbackReason::RolloutPctNotSelected),
            prefer_data_blocks_first_reader_setup: false,
        };
    }
    if !config.body_compat_confirmed {
        return GetCodecStreamingGate {
            object_class,
            decision: GetCodecStreamingDecision::Fallback(GetCodecStreamingFallbackReason::BodyCompatibilityUnconfirmed),
            prefer_data_blocks_first_reader_setup: false,
        };
    }
    if !config.header_compat_confirmed {
        return GetCodecStreamingGate {
            object_class,
            decision: GetCodecStreamingDecision::Fallback(GetCodecStreamingFallbackReason::HeaderCompatibilityUnconfirmed),
            prefer_data_blocks_first_reader_setup: false,
        };
    }
    if object_class == GetCodecStreamingObjectClass::Range {
        return GetCodecStreamingGate {
            object_class,
            decision: GetCodecStreamingDecision::Fallback(GetCodecStreamingFallbackReason::Range),
            prefer_data_blocks_first_reader_setup: false,
        };
    }
    // A partNumber GET arrives with `range == None`, so it is not caught by the
    // Range class above, yet it still requires a non-zero storage offset/length
    // (synthesized from the part size). The codec-streaming path builds a
    // full-object reader and drops the offset/length returned by
    // `GetObjectReader::new`, so partNumber >= 2 would stream the whole object.
    // Mirror the direct-memory part_number fallback and route these requests back
    // to the legacy duplex path, which applies the offset/length correctly.
    if part_number.is_some() {
        return GetCodecStreamingGate {
            object_class,
            decision: GetCodecStreamingDecision::Fallback(GetCodecStreamingFallbackReason::PartNumber),
            prefer_data_blocks_first_reader_setup: false,
        };
    }
    if !lock_optimization_enabled {
        return GetCodecStreamingGate {
            object_class,
            decision: GetCodecStreamingDecision::Fallback(GetCodecStreamingFallbackReason::LockOptimizationDisabled),
            prefer_data_blocks_first_reader_setup: false,
        };
    }

    if object_class == GetCodecStreamingObjectClass::Encrypted {
        return GetCodecStreamingGate {
            object_class,
            decision: GetCodecStreamingDecision::Fallback(GetCodecStreamingFallbackReason::Encrypted),
            prefer_data_blocks_first_reader_setup: false,
        };
    }
    if object_class == GetCodecStreamingObjectClass::Compressed {
        return GetCodecStreamingGate {
            object_class,
            decision: GetCodecStreamingDecision::Fallback(GetCodecStreamingFallbackReason::Compressed),
            prefer_data_blocks_first_reader_setup: false,
        };
    }
    if object_class == GetCodecStreamingObjectClass::Remote {
        return GetCodecStreamingGate {
            object_class,
            decision: GetCodecStreamingDecision::Fallback(GetCodecStreamingFallbackReason::Remote),
            prefer_data_blocks_first_reader_setup: false,
        };
    }
    if object_class == GetCodecStreamingObjectClass::Multipart {
        if !is_codec_streaming_multipart_enabled() {
            return GetCodecStreamingGate {
                object_class,
                decision: GetCodecStreamingDecision::Fallback(GetCodecStreamingFallbackReason::Multipart),
                prefer_data_blocks_first_reader_setup: false,
            };
        }
        if fi.parts.len() > get_codec_streaming_multipart_max_parts() {
            return GetCodecStreamingGate {
                object_class,
                decision: GetCodecStreamingDecision::Fallback(GetCodecStreamingFallbackReason::MultipartPartLimit),
                prefer_data_blocks_first_reader_setup: false,
            };
        }
    }
    if object_class == GetCodecStreamingObjectClass::PlainSinglePart {
        let Some(_shape) = plan.shape() else {
            return GetCodecStreamingGate {
                object_class,
                decision: GetCodecStreamingDecision::Fallback(GetCodecStreamingFallbackReason::InvalidMetadataShape),
                prefer_data_blocks_first_reader_setup: false,
            };
        };
        if !plan.is_plain() {
            return GetCodecStreamingGate {
                object_class,
                decision: GetCodecStreamingDecision::Fallback(GetCodecStreamingFallbackReason::InvalidMetadataShape),
                prefer_data_blocks_first_reader_setup: false,
            };
        }
    }
    if let Some(reason) = codec_streaming_size_fallback(config, object_info.size) {
        return GetCodecStreamingGate {
            object_class,
            decision: GetCodecStreamingDecision::Fallback(reason),
            prefer_data_blocks_first_reader_setup: false,
        };
    }

    GetCodecStreamingGate {
        object_class,
        decision: GetCodecStreamingDecision::Use,
        prefer_data_blocks_first_reader_setup: should_prefer_codec_streaming_data_blocks_first_reader_setup(
            object_class,
            object_info.size,
        ),
    }
}

fn is_confirmed_complete_part_missing(err: &str) -> bool {
    err.contains("file not found")
        || err.contains("Specified part could not be found")
        || (err.starts_with("part.") && err.ends_with(" not found"))
}

fn complete_multipart_part_error(part_number: usize, err: &str, bucket: &str, object: &str) -> Error {
    if is_confirmed_complete_part_missing(err) {
        return Error::InvalidPart(part_number, bucket.to_owned(), object.to_owned());
    }

    to_object_err(Error::ErasureReadQuorum, vec![bucket, object])
}

fn complete_multipart_part_error_result(err: &Error) -> &'static str {
    match err {
        Error::InvalidPart(_, _, _) => COMPLETE_MULTIPART_PART_MISSING,
        Error::ErasureReadQuorum | Error::InsufficientReadQuorum(_, _) => COMPLETE_MULTIPART_PART_READ_QUORUM_UNAVAILABLE,
        _ => COMPLETE_MULTIPART_PART_ERROR,
    }
}

/// Record a lock acquisition for deadlock detection.
/// This records detailed lock information for deadlock analysis.
/// Returns the lock_id for later release tracking.
#[inline]
fn record_lock_acquire(bucket: &str, object: &str, lock_type: &str) -> String {
    let lock_id = format!("{}:{}", bucket, object);

    if !is_deadlock_detection_enabled() {
        return lock_id;
    }

    let request_id =
        crate::cluster::rpc::context_propagation::current_request_id_or_fallback(|| format!("get-{}-{}", bucket, object));
    let resource = format!("{}/{}", bucket, object);

    // Log with structured fields for analysis
    debug!(
        request_id = %request_id,
        lock_id = %lock_id,
        lock_type = %lock_type,
        resource = %resource,
        "Lock acquired for deadlock tracking"
    );

    lock_id
}

/// Record a lock release for deadlock detection.
#[inline]
fn record_lock_release(bucket: &str, object: &str, lock_id: &str, lock_type: &str) {
    if !is_deadlock_detection_enabled() {
        return;
    }

    let request_id =
        crate::cluster::rpc::context_propagation::current_request_id_or_fallback(|| format!("get-{}-{}", bucket, object));

    debug!(
        request_id = %request_id,
        lock_id = %lock_id,
        lock_type = %lock_type,
        "Lock released for deadlock tracking"
    );
}

#[derive(Clone, Copy, Debug)]
pub(super) struct MultipartWriteQuorumContext<'a> {
    stage: &'static str,
    bucket: &'a str,
    object: &'a str,
    upload_id: &'a str,
    part_number: Option<usize>,
}

fn record_multipart_write_quorum_failure(
    stage: &'static str,
    errs: &[Option<DiskError>],
    write_quorum: usize,
) -> crate::disk::error_reduce::WriteQuorumFailureSummary {
    let summary = build_write_quorum_failure_summary(errs, OBJECT_OP_IGNORED_ERRS, write_quorum);
    runtime_sources::record_erasure_write_quorum_failure(stage, summary.dominant_error_label);
    summary
}

fn log_multipart_write_quorum_failure(
    context: MultipartWriteQuorumContext<'_>,
    errs: &[Option<DiskError>],
    write_quorum: usize,
    returned_error: &DiskError,
) {
    let summary = record_multipart_write_quorum_failure(context.stage, errs, write_quorum);
    warn!(
        target: "rustfs_ecstore::set_disk",
        event = EVENT_SET_DISK_MULTIPART,
        component = LOG_COMPONENT_ECSTORE,
        subsystem = LOG_SUBSYSTEM_SET_DISK,
        op = "upload_part",
        state = "write_quorum_unavailable",
        stage = context.stage,
        bucket = %context.bucket,
        object = %context.object,
        upload_id = %context.upload_id,
        part_number = context.part_number,
        required = summary.required,
        achieved = summary.achieved,
        failed = summary.failed,
        total = summary.total,
        offline_disks = summary.offline_disks,
        retryable_failures = summary.retryable_failures,
        dominant_error = summary.dominant_error_label,
        returned_error = %returned_error,
        "Set disk multipart write quorum unavailable"
    );
}

fn issue3031_diag_enabled() -> bool {
    rustfs_utils::get_env_bool(ENV_ISSUE3031_DIAG_ENABLE, false)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct WriteLayout {
    data_drives: usize,
    parity_drives: usize,
    write_quorum: usize,
}

impl WriteLayout {
    fn with_degraded_put_parity(self, disks: &[Option<DiskStore>]) -> Self {
        let drive_count = self.data_drives + self.parity_drives;
        debug_assert_eq!(disks.len(), drive_count);
        let parity_budget = drive_count / 2 - self.parity_drives;
        if self.parity_drives == 0 || parity_budget == 0 {
            return self;
        }

        let extra_parity = disks
            .iter()
            .filter(|slot| slot.as_ref().is_none_or(|disk| disk.is_faulty()))
            .take(parity_budget)
            .count();
        // More parity never increases the layout quorum, including the tie
        // at an even split. Keep the baseline PUT commit floor.
        Self {
            data_drives: self.data_drives - extra_parity,
            parity_drives: self.parity_drives + extra_parity,
            ..self
        }
    }

    fn from_parity(drive_count: usize, parity_drives: usize) -> Result<Self> {
        let max_parity = drive_count / 2;
        if parity_drives > max_parity {
            return Err(Error::other(format!(
                "write parity {parity_drives} exceeds the maximum {max_parity} for {drive_count} drives"
            )));
        }

        if drive_count == 0 {
            return Err(Error::other("invalid write layout with 0 drives and parity 0"));
        }

        let data_drives = drive_count - parity_drives;
        Ok(Self {
            data_drives,
            parity_drives,
            write_quorum: data_drives + usize::from(data_drives == parity_drives),
        })
    }
}

pub(super) fn resolve_write_layout(
    config: &storageclass::Config,
    pool_index: usize,
    drive_count: usize,
    fallback_parity: usize,
    storage_class: Option<&str>,
    max_parity: bool,
) -> Result<WriteLayout> {
    let configured_parity = if config.is_initialized() {
        config
            .parity_for_pool(storage_class.unwrap_or_default(), pool_index, drive_count)
            .ok_or_else(|| {
                Error::other(format!("storage class layout does not match pool {pool_index} with {drive_count} drives"))
            })?
    } else {
        fallback_parity
    };
    let parity_drives = if max_parity { drive_count / 2 } else { configured_parity };

    WriteLayout::from_parity(drive_count, parity_drives)
}

#[cfg(test)]
mod write_layout_tests {
    use super::{WriteLayout, resolve_write_layout};
    use crate::config::storageclass::{
        CLASS_RRS, CLASS_STANDARD, INLINE_BLOCK_ENV, OPTIMIZE_ENV, RRS, RRS_ENV, STANDARD_ENV, lookup_config_for_pools,
        lookup_config_for_pools_without_env,
    };
    use arc_swap::ArcSwap;
    use rustfs_config::server_config::KVS;
    use std::sync::Arc;

    #[test]
    fn degraded_put_parity_caps_odd_and_even_sets_at_the_baseline_commit_floor() {
        for (drive_count, baseline, data, parity, quorum) in
            [(11, 4, 6, 5, 7), (12, 4, 6, 6, 8), (12, 6, 6, 6, 7), (12, 0, 12, 0, 12)]
        {
            let layout = WriteLayout::from_parity(drive_count, baseline).expect("baseline layout should resolve");
            assert_eq!(
                layout.with_degraded_put_parity(&vec![None; drive_count]),
                WriteLayout {
                    data_drives: data,
                    parity_drives: parity,
                    write_quorum: quorum,
                }
            );
        }
    }

    #[test]
    fn automatic_standard_layout_is_resolved_per_pool() {
        let config = lookup_config_for_pools_without_env(&KVS::new(), &[4, 2])
            .expect("automatic storage class should resolve for both pools");

        assert_eq!(
            resolve_write_layout(&config, 0, 4, 2, None, false).expect("first pool should resolve"),
            WriteLayout {
                data_drives: 2,
                parity_drives: 2,
                write_quorum: 3,
            }
        );
        assert_eq!(
            resolve_write_layout(&config, 1, 2, 1, None, false).expect("second pool should resolve"),
            WriteLayout {
                data_drives: 1,
                parity_drives: 1,
                write_quorum: 2,
            }
        );
    }

    #[test]
    fn reduced_redundancy_layout_allows_single_disk_zero_parity() {
        let config =
            lookup_config_for_pools_without_env(&KVS::new(), &[4, 1]).expect("reduced redundancy should resolve for both pools");

        assert_eq!(
            resolve_write_layout(&config, 0, 4, 2, Some(RRS), false).expect("four-drive RRS pool should resolve"),
            WriteLayout {
                data_drives: 3,
                parity_drives: 1,
                write_quorum: 3,
            }
        );
        assert_eq!(
            resolve_write_layout(&config, 1, 1, 0, Some(RRS), false).expect("single-drive RRS pool should resolve"),
            WriteLayout {
                data_drives: 1,
                parity_drives: 0,
                write_quorum: 1,
            }
        );
    }

    #[test]
    fn write_layout_rejects_unknown_topology_and_invalid_parity() {
        let config = lookup_config_for_pools_without_env(&KVS::new(), &[4, 2]).expect("test storage class should resolve");

        assert!(resolve_write_layout(&config, 2, 2, 1, None, false).is_err());
        assert!(resolve_write_layout(&config, 1, 4, 2, None, false).is_err());
        assert!(WriteLayout::from_parity(4, 3).is_err());
        assert!(WriteLayout::from_parity(0, 0).is_err());

        let mut zero_parity_kvs = KVS::new();
        zero_parity_kvs.insert(CLASS_STANDARD.to_string(), "EC:0".to_string());
        zero_parity_kvs.insert(CLASS_RRS.to_string(), "EC:0".to_string());
        let zero_parity = lookup_config_for_pools_without_env(&zero_parity_kvs, &[4]).expect("zero-parity config should resolve");
        assert_eq!(
            resolve_write_layout(&zero_parity, 0, 4, 2, None, true).expect("max parity should override configured parity"),
            WriteLayout {
                data_drives: 2,
                parity_drives: 2,
                write_quorum: 3,
            }
        );
    }

    #[test]
    fn only_uninitialized_config_falls_back_to_pool_startup_parity() {
        let uninitialized = crate::config::storageclass::Config::default();
        assert_eq!(
            resolve_write_layout(&uninitialized, 99, 2, 0, None, false)
                .expect("uninitialized config should preserve the pool's startup fallback"),
            WriteLayout {
                data_drives: 2,
                parity_drives: 0,
                write_quorum: 2,
            }
        );

        let initialized = lookup_config_for_pools_without_env(&KVS::new(), &[4, 2]).expect("initialized config should resolve");
        assert!(resolve_write_layout(&initialized, 99, 2, 1, None, false).is_err());
        assert!(resolve_write_layout(&initialized, 1, 4, 2, None, false).is_err());
    }

    #[test]
    #[serial_test::serial(storage_class_env)]
    fn held_snapshot_keeps_parity_and_inline_policy_consistent_across_reload() {
        let old = temp_env::with_vars(
            [
                (STANDARD_ENV, Some("")),
                (RRS_ENV, Some("")),
                (OPTIMIZE_ENV, None),
                (INLINE_BLOCK_ENV, Some("1KiB")),
            ],
            || lookup_config_for_pools(&KVS::new(), &[4, 2]),
        )
        .expect("old config should resolve");
        let new = temp_env::with_vars(
            [
                (STANDARD_ENV, Some("EC:1")),
                (RRS_ENV, Some("EC:1")),
                (OPTIMIZE_ENV, None),
                (INLINE_BLOCK_ENV, Some("0B")),
            ],
            || lookup_config_for_pools(&KVS::new(), &[4, 2]),
        )
        .expect("new config should resolve");

        let published = ArcSwap::from_pointee(old);
        let held = published.load_full();
        published.store(Arc::new(new));

        let held_layout = resolve_write_layout(&held, 0, 4, 2, None, false).expect("held snapshot should remain valid");
        assert_eq!(held_layout.parity_drives, 2);
        assert!(held.should_inline(512, held_layout.data_drives, false));

        let current = published.load_full();
        let current_layout = resolve_write_layout(&current, 0, 4, 2, None, false).expect("new snapshot should resolve");
        assert_eq!(current_layout.parity_drives, 1);
        assert!(!current.should_inline(512, current_layout.data_drives, false));
    }
}

fn build_tiered_decommission_file_info(bucket: &str, object: &str, fi: &FileInfo, layout: WriteLayout) -> FileInfo {
    let WriteLayout {
        data_drives,
        parity_drives,
        ..
    } = layout;

    let mut updated = fi.clone();
    updated.erasure = FileInfo::new([bucket, object].join("/").as_str(), data_drives, parity_drives).erasure;

    updated
}

fn resolve_tiered_decommission_write_quorum_result(
    errs: &[Option<DiskError>],
    write_quorum: usize,
    bucket: &str,
    object: &str,
) -> Result<()> {
    if let Some(err) = reduce_write_quorum_errs(errs, OBJECT_OP_IGNORED_ERRS, write_quorum) {
        return Err(to_object_err(err.into(), vec![bucket, object]));
    }

    Ok(())
}

#[derive(Clone, Debug)]
pub struct SetDisks {
    pub locker_owner: String,
    pub disks: Arc<RwLock<Vec<Option<DiskStore>>>>,
    pub(crate) physical_heal_admission: Arc<crate::disk::PhysicalHealBinding>,
    pub set_endpoints: Vec<Endpoint>,
    pub set_drive_count: usize,
    pub default_parity_count: usize,
    pub set_index: usize,
    pub pool_index: usize,
    /// Stable namespace shared by every object lock created for this pool.
    set_lock_namespace: Arc<str>,
    pub format: FormatV3,
    #[allow(dead_code, reason = "asserted by this file's tests (backlog#1823)")]
    disk_health_cache: Arc<RwLock<Vec<Option<DiskHealthEntry>>>>,
    /// Coalesce bounded GET probes of missing remote slots. Shared by set clones;
    /// the timestamp also limits repeated probes while a peer remains absent.
    read_reconnect: Arc<tokio::sync::Mutex<Option<tokio::time::Instant>>>,
    get_object_metadata_cache: moka::future::Cache<GetObjectMetadataCacheKey, Arc<GetObjectMetadataCacheEntry>>,
    get_object_metadata_cache_hash_builder: std::collections::hash_map::RandomState,
    get_object_metadata_cache_generations: Arc<[AtomicU64]>,
    /// Advisory only. A cold, stale or colliding hint can change where the
    /// next shard is placed, never the version selected or committed.
    versioned_put_history: moka::sync::Cache<u64, usize>,
    /// GET codecs keyed by every persisted layout dimension that affects
    /// decoding. Clones of a set share the memoized shells.
    erasure_cache: Arc<ErasureCache>,
    pub lockers: Vec<Arc<dyn LockClient>>,
    shared_lockers: Arc<[Arc<dyn LockClient>]>,
    local_lock_manager: Arc<rustfs_lock::GlobalLockManager>,
    /// Per-object bounded, cancellable local commit wait queue preventing
    /// first-round multi-voter distributed lock stampedes from same-node writers.
    commit_lock_wait_queue: Arc<CommitLockWaitQueue>,
    /// Per-instance runtime context (Phase 5, backlog#939).
    ///
    /// The leaf of the object-graph ctx plumbing (ECStore → Sets → SetDisks).
    /// Slice 3 sources `local_lock_manager` from this context to give each
    /// instance its own lock namespace.
    ctx: Arc<InstanceContext>,
    /// Memoized capacity dirty scope so successful writes reuse a prebuilt
    /// `Arc` instead of allocating a `String` per online disk (backlog#1315).
    /// `Arc` so clones of a set share one memo.
    capacity_scope_cache: Arc<std::sync::RwLock<CapacityScopeCache>>,
    /// Last global dirty-registry generation this set marked. `u64::MAX` until
    /// the first write; equality with the current generation lets steady-state
    /// writes skip the global registry mutex (backlog#1315). `Arc` so clones of
    /// a set share one generation marker.
    capacity_dirty_generation: Arc<AtomicU64>,
    /// Per-set proof that successful rename_data peers return the old-current
    /// source capability needed before PUT may skip its pre-rename lookup.
    tier_free_version_rename_data_source_capable: Arc<AtomicBool>,
    /// Orphan prefixes whose last purge scan met data that can never be
    /// purged by listing (residue without a committed marker, an in-flight
    /// write), keyed by `bucket/prefix` with the time of that scan. Empty
    /// listings of such a prefix are frequent and the scan reads the whole
    /// subtree, so it is not repeated within `ORPHAN_PURGE_BACKOFF` (#6898).
    orphan_purge_backoff: Arc<std::sync::Mutex<HashMap<String, std::time::Instant>>>,
    /// Hermetic sets may retain shared services while owning isolated proof scopes.
    #[cfg(test)]
    multipart_proof_authority_override: Arc<std::sync::RwLock<Option<crate::disk::multipart_source::ProofVerificationContext>>>,
    /// Optional per-set storage class override used during live topology
    /// hot-reload staging (so the candidate generation validates/writes metadata
    /// against its own pool layout while the previous generation serves traffic)
    /// and in hermetic unit tests.
    storage_class_config_override: Arc<std::sync::RwLock<Option<Arc<storageclass::Config>>>>,
    #[cfg(test)]
    rename_tail_heal_capture: Arc<
        std::sync::Mutex<Option<tokio::sync::mpsc::UnboundedSender<rustfs_heal_contracts::heal_channel::HealChannelRequest>>>,
    >,
}

fn marker_purge_receipt_path(
    bucket: &str,
    object: &str,
    version: Uuid,
    purge: &rustfs_common::mrf_channel::MrfDeleteMarkerPurge,
) -> String {
    let object_hash = rustfs_utils::crypto::hex(Sha256::digest(object.as_bytes()));
    let marker_hash = rustfs_utils::crypto::hex(purge.marker_identity);
    format!(
        "marker-purge-receipts/{}/{}/{}-{}-{}.json",
        bucket, purge.bucket_incarnation_id, version, object_hash, marker_hash
    )
}

impl SetDisks {
    /// The first disk slot UUID is assigned when this erasure set is formatted.
    /// It survives pool reordering and replacement of a disk in that slot.
    pub fn persistent_set_id(&self) -> Result<Uuid> {
        self.format
            .erasure
            .sets
            .get(self.set_index)
            .and_then(|disks| disks.first())
            .copied()
            .filter(|id| !id.is_nil())
            .ok_or_else(|| Error::other("erasure set has no persistent format identity"))
    }

    /// Persist a quorum DELETE receipt outside the object marker itself. The
    /// receipt is written to the metadata bucket so it survives a node restart
    /// while an inaccessible member still holds the stale marker.
    pub(crate) async fn persist_marker_purge_receipt(
        &self,
        bucket: &str,
        object: &str,
        version: Uuid,
        purge: &rustfs_common::mrf_channel::MrfDeleteMarkerPurge,
    ) -> bool {
        let path = marker_purge_receipt_path(bucket, object, version, purge);
        let api = Arc::new(self.clone());
        crate::config::com::save_config_with_opts(
            api,
            &path,
            b"rustfs-marker-purge-receipt-v1".to_vec(),
            &ObjectOptions {
                max_parity: true,
                ..Default::default()
            },
        )
        .await
        .is_ok()
    }

    pub(crate) async fn has_marker_purge_receipt(
        &self,
        bucket: &str,
        object: &str,
        version: Uuid,
        purge: &rustfs_common::mrf_channel::MrfDeleteMarkerPurge,
    ) -> bool {
        let path = marker_purge_receipt_path(bucket, object, version, purge);
        crate::config::com::read_config_limited_preserve_empty(Arc::new(self.clone()), &path, 128)
            .await
            .is_ok()
    }

    pub(crate) async fn consume_marker_purge_receipt(
        &self,
        bucket: &str,
        object: &str,
        version: Uuid,
        purge: &rustfs_common::mrf_channel::MrfDeleteMarkerPurge,
    ) {
        let path = marker_purge_receipt_path(bucket, object, version, purge);
        let _ = crate::config::com::delete_config_no_lock(Arc::new(self.clone()), &path).await;
    }
}

/// Read every physical copy before selecting a version quorum. A minority
/// legacy record is still evidence and must not disappear behind a majority
/// not-found result. Only an explicit file/volume absence produces `None`;
/// an unreadable disk cannot prove that no conflicting copy exists.
pub(crate) async fn read_legacy_transition_state_metadata_copies(
    set: &SetDisks,
    bucket: &str,
    object: &str,
) -> std::result::Result<Vec<Option<Vec<u8>>>, DiskError> {
    let disk_object = rustfs_utils::path::encode_dir_object(object);
    let disks = set.get_disks_internal().await;
    if disks.is_empty() {
        return Err(DiskError::DiskNotFound);
    }

    // Include inline bytes in the generation: a conditional repair preserves
    // the entire xl.meta, including payloads belonging to other versions.
    let (copies, errs) = SetDisks::read_all_raw_file_info(&disks, bucket, disk_object.as_str(), true).await;
    for err in errs.into_iter().flatten() {
        if !matches!(err, DiskError::FileNotFound | DiskError::FileVersionNotFound | DiskError::VolumeNotFound) {
            return Err(err);
        }
    }

    Ok(copies.into_iter().map(|copy| copy.map(|copy| copy.buf)).collect())
}

// DistributedLock sends the raw ObjectKey to its clients; LockRegistry clones
// each endpoint's canonical Arc, so an exact Arc set identifies the lock domain.
pub(crate) fn same_distributed_lock_domain(left: &[Arc<dyn LockClient>], right: &[Arc<dyn LockClient>]) -> bool {
    left.iter()
        .all(|left_client| right.iter().any(|right_client| Arc::ptr_eq(left_client, right_client)))
        && right
            .iter()
            .all(|right_client| left.iter().any(|left_client| Arc::ptr_eq(left_client, right_client)))
}

const ERASURE_CACHE_MAX_ENTRIES: usize = 32;

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
struct ErasureCacheKey {
    data_shards: usize,
    parity_shards: usize,
    block_size: usize,
    uses_legacy: bool,
}

struct ErasureCache {
    entries: parking_lot::RwLock<HashMap<ErasureCacheKey, Arc<coding::Erasure>>>,
}

impl std::fmt::Debug for ErasureCache {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ErasureCache")
            .field("entries", &self.entries.read().len())
            .finish()
    }
}

impl ErasureCache {
    fn new() -> Self {
        Self {
            entries: parking_lot::RwLock::new(HashMap::new()),
        }
    }

    fn get_or_try_insert(
        &self,
        key: ErasureCacheKey,
    ) -> std::result::Result<Arc<coding::Erasure>, coding::ErasureConstructionError> {
        if let Some(erasure) = self.entries.read().get(&key) {
            return Ok(Arc::clone(erasure));
        }

        // Serialize first construction for a key so concurrent cold GETs still
        // create exactly one shell. Codec construction never awaits.
        let mut entries = self.entries.write();
        if let Some(erasure) = entries.get(&key) {
            return Ok(Arc::clone(erasure));
        }
        let erasure = Arc::new(coding::Erasure::try_new_with_options(
            key.data_shards,
            key.parity_shards,
            key.block_size,
            key.uses_legacy,
        )?);
        if entries.len() < ERASURE_CACHE_MAX_ENTRIES {
            entries.insert(key, Arc::clone(&erasure));
        }
        Ok(erasure)
    }

    fn get_for_file_info(&self, fi: &FileInfo) -> Result<Arc<coding::Erasure>> {
        self.get_for_file_info_with_codec(fi, fi.uses_legacy_checksum)
    }

    fn get_for_file_info_with_codec(&self, fi: &FileInfo, uses_legacy: bool) -> Result<Arc<coding::Erasure>> {
        self.get_or_try_insert(ErasureCacheKey {
            data_shards: fi.erasure.data_blocks,
            parity_shards: fi.erasure.parity_blocks,
            block_size: fi.erasure.block_size,
            uses_legacy,
        })
        .map_err(Error::from)
    }
}

#[cfg(test)]
mod erasure_cache_tests {
    use super::*;

    #[test]
    fn reuses_shells_and_keeps_every_layout_dimension_in_the_key() {
        let cache = ErasureCache::new();
        let base = ErasureCacheKey {
            data_shards: 4,
            parity_shards: 2,
            block_size: 1_048_576,
            uses_legacy: false,
        };
        let first = cache.get_or_try_insert(base).expect("modern shell should construct");
        let reused = cache.get_or_try_insert(base).expect("same modern shell should be cached");
        assert!(Arc::ptr_eq(&first, &reused));

        for distinct in [
            ErasureCacheKey { data_shards: 3, ..base },
            ErasureCacheKey {
                parity_shards: 1,
                ..base
            },
            ErasureCacheKey {
                block_size: 524_288,
                ..base
            },
            ErasureCacheKey {
                uses_legacy: true,
                ..base
            },
        ] {
            let shell = cache.get_or_try_insert(distinct).expect("distinct shell should construct");
            assert!(!Arc::ptr_eq(&first, &shell));
        }
        assert_eq!(cache.entries.read().len(), 5);
    }

    #[test]
    fn explicit_modern_codec_does_not_reuse_a_legacy_shell() {
        let cache = ErasureCache::new();
        let mut fi = FileInfo::new("object", 4, 2);
        fi.uses_legacy_checksum = true;
        let legacy = cache.get_for_file_info(&fi).expect("legacy read shell");
        let modern = cache.get_for_file_info_with_codec(&fi, false).expect("modern write shell");

        assert!(legacy.uses_legacy_codec());
        assert!(!modern.uses_legacy_codec());
        assert!(Arc::ptr_eq(&modern, &cache.get_for_file_info_with_codec(&fi, false).unwrap()));
        assert_eq!(cache.entries.read().len(), 2);
    }

    #[test]
    fn does_not_cache_invalid_layouts_or_grow_past_the_bound() {
        let cache = ErasureCache::new();
        let invalid = ErasureCacheKey {
            data_shards: 4,
            parity_shards: 2,
            block_size: 0,
            uses_legacy: false,
        };
        assert!(cache.get_or_try_insert(invalid).is_err());
        assert!(cache.entries.read().is_empty());

        for block_size in 1..=(ERASURE_CACHE_MAX_ENTRIES + 1) {
            cache
                .get_or_try_insert(ErasureCacheKey {
                    data_shards: 4,
                    parity_shards: 2,
                    block_size,
                    uses_legacy: false,
                })
                .expect("bounded cache fixture should construct");
        }
        assert_eq!(cache.entries.read().len(), ERASURE_CACHE_MAX_ENTRIES);
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct GetObjectMetadataCacheKey {
    bucket: Arc<str>,
    object: Arc<str>,
    generation: u64,
    hash: u64,
}

#[derive(Clone, Debug)]
struct GetObjectMetadataCacheLookupKey<'a> {
    bucket: &'a str,
    object: Cow<'a, str>,
    generation: u64,
    hash: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct GetObjectMetadataCacheGeneration {
    index: usize,
    value: u64,
    hash: u64,
}

#[cfg(test)]
struct MetadataCacheInvalidationProbeState {
    bucket: String,
    object: String,
    count: AtomicU64,
}

#[cfg(test)]
struct MetadataCacheInvalidationProbe {
    state: Arc<MetadataCacheInvalidationProbeState>,
}

#[cfg(test)]
static METADATA_CACHE_INVALIDATION_PROBE: std::sync::OnceLock<
    std::sync::Mutex<Option<Arc<MetadataCacheInvalidationProbeState>>>,
> = std::sync::OnceLock::new();

#[cfg(test)]
impl MetadataCacheInvalidationProbe {
    fn install(bucket: &str, object: &str) -> Self {
        let state = Arc::new(MetadataCacheInvalidationProbeState {
            bucket: bucket.to_string(),
            object: object.to_string(),
            count: AtomicU64::new(0),
        });
        let mut slot = METADATA_CACHE_INVALIDATION_PROBE
            .get_or_init(|| std::sync::Mutex::new(None))
            .lock()
            .expect("metadata cache invalidation probe mutex should not poison");
        assert!(
            slot.is_none(),
            "metadata cache invalidation probe must be installed by one test at a time"
        );
        *slot = Some(Arc::clone(&state));
        drop(slot);
        Self { state }
    }

    fn count(&self) -> u64 {
        self.state.count.load(Ordering::Acquire)
    }
}

#[cfg(test)]
impl Drop for MetadataCacheInvalidationProbe {
    fn drop(&mut self) {
        let mut slot = METADATA_CACHE_INVALIDATION_PROBE
            .get_or_init(|| std::sync::Mutex::new(None))
            .lock()
            .expect("metadata cache invalidation probe mutex should not poison");
        if slot.as_ref().is_some_and(|state| Arc::ptr_eq(state, &self.state)) {
            *slot = None;
        }
    }
}

#[cfg(test)]
fn record_metadata_cache_invalidation(bucket: &str, object: &str) {
    let probe = METADATA_CACHE_INVALIDATION_PROBE
        .get_or_init(|| std::sync::Mutex::new(None))
        .lock()
        .expect("metadata cache invalidation probe mutex should not poison")
        .as_ref()
        .filter(|probe| probe.bucket == bucket && probe.object == object)
        .cloned();
    if let Some(probe) = probe {
        probe.count.fetch_add(1, Ordering::AcqRel);
    }
}

impl GetObjectMetadataCacheKey {
    fn new(bucket: &str, object: &str, generation: GetObjectMetadataCacheGeneration) -> Self {
        Self {
            bucket: Arc::from(bucket),
            object: Arc::from(object_name_disk_identity(object).as_ref()),
            generation: generation.value,
            hash: generation.hash,
        }
    }
}

impl<'a> GetObjectMetadataCacheLookupKey<'a> {
    fn new(bucket: &'a str, object: &'a str, generation: GetObjectMetadataCacheGeneration) -> Self {
        Self {
            bucket,
            object: object_name_disk_identity(object),
            generation: generation.value,
            hash: generation.hash,
        }
    }
}

impl Hash for GetObjectMetadataCacheLookupKey<'_> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.hash.hash(state);
        self.generation.hash(state);
    }
}

impl moka::Equivalent<GetObjectMetadataCacheKey> for GetObjectMetadataCacheLookupKey<'_> {
    fn equivalent(&self, key: &GetObjectMetadataCacheKey) -> bool {
        self.bucket == key.bucket.as_ref()
            && self.object.as_ref() == key.object.as_ref()
            && self.generation == key.generation
            && self.hash == key.hash
    }
}

impl Hash for GetObjectMetadataCacheKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.hash.hash(state);
        self.generation.hash(state);
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum GetObjectMetadataCacheCapability {
    Full,
    // A quorum-selected layout can serve body reads, but is not a mutation layout.
    QuorumSelected,
    // Quorum-validated metadata used only to evaluate a terminal read condition.
    ConditionOnly,
}

type ShuffledNonInlineMetadata = (Arc<Vec<FileInfo>>, Arc<Vec<Option<DiskStore>>>);

#[derive(Clone, Debug)]
struct GetObjectMetadataCacheEntry {
    #[allow(dead_code)] // Kept for debugging; moka handles TTL internally
    created_at: Instant,
    fi: FileInfo,
    parts_metadata: Vec<FileInfo>,
    online_disks: Vec<Option<DiskStore>>,
    shuffled_non_inline: Option<ShuffledNonInlineMetadata>,
    // Precomputed for `versioned = false` under the exact `(bucket, object)` key published.
    cached_object_info: Option<Arc<(String, ObjectInfo)>>,
    read_quorum: usize,
    capability: GetObjectMetadataCacheCapability,
    verified_inline_body: Option<Bytes>,
    distributed_fence_proof: Option<Arc<rustfs_lock::CacheFenceProof>>,
}

#[derive(Clone, Debug)]
struct DiskHealthEntry {
    #[allow(dead_code, reason = "asserted by this file's tests (backlog#1823)")]
    last_check: Instant,
    online: bool,
}

impl DiskHealthEntry {
    #[allow(dead_code, reason = "asserted by this file's tests (backlog#1823)")]
    fn cached_value(&self) -> Option<bool> {
        if self.last_check.elapsed() <= DISK_HEALTH_CACHE_TTL {
            Some(self.online)
        } else {
            None
        }
    }
}

#[derive(Debug, thiserror::Error)]
#[error("committed system metadata write requires repair by its owning writer")]
pub(crate) struct SystemMetadataRepairRequired;

/// An inline metadata write was rejected before staging or commit began.
#[derive(Debug, thiserror::Error)]
#[error("system metadata write rejected before staging: {0}")]
pub(crate) struct SystemMetadataWriteNotStarted(#[source] pub(crate) Error);

impl SetDisks {
    pub(in crate::set_disk) async fn persist_delete_marker_purge(
        &self,
        bucket: &str,
        object: &str,
        version: Uuid,
        purge: rustfs_common::mrf_channel::MrfDeleteMarkerPurge,
    ) -> bool {
        use rustfs_common::mrf_channel::{MrfDurableAdmissionError, MrfScope, persist_delete_marker_purge_intent};
        let scope = (|| {
            Ok::<_, MrfDurableAdmissionError>(MrfScope {
                pool_index: u32::try_from(self.pool_index).map_err(|_| MrfDurableAdmissionError::InvalidIdentity)?,
                set_index: u32::try_from(self.set_index).map_err(|_| MrfDurableAdmissionError::InvalidIdentity)?,
            })
        })();
        let result = match scope {
            Ok(scope) => persist_delete_marker_purge_intent(bucket, object, version, scope, purge).await,
            Err(error) => Err(error),
        };
        match result {
            Ok(()) => {
                tracing::trace!(
                    event = EVENT_SET_DISK_HEAL,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_SET_DISK,
                    state = "delete_marker_purge_durably_admitted",
                    bucket,
                    object,
                    version_id = %version,
                    pool_index = self.pool_index,
                    set_index = self.set_index,
                    "Delete-marker purge responsibility persisted"
                );
                true
            }
            Err(error) => {
                warn!(
                    event = EVENT_SET_DISK_HEAL,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_SET_DISK,
                    state = "delete_marker_purge_admission_failed",
                    bucket,
                    object,
                    version_id = %version,
                    pool_index = self.pool_index,
                    set_index = self.set_index,
                    error = %error,
                    "Delete-marker purge responsibility could not be persisted"
                );
                false
            }
        }
    }

    fn enqueue_partial_write(
        &self,
        bucket: &str,
        object: &str,
        version_id: Option<&str>,
        source_bucket_incarnation_id: Option<Uuid>,
    ) -> std::result::Result<MrfDurableAdmissionReceipt, MrfDurableAdmissionError> {
        if crate::bucket::utils::is_meta_bucketname(bucket) || !mrf_delivery_enabled() {
            return Err(MrfDurableAdmissionError::Disabled);
        }
        let version = version_id
            .filter(|value| !value.is_empty())
            .map(Uuid::parse_str)
            .transpose()
            .map_err(|_| MrfDurableAdmissionError::InvalidIdentity)?;
        let scope = MrfScope {
            pool_index: u32::try_from(self.pool_index).map_err(|_| MrfDurableAdmissionError::InvalidIdentity)?,
            set_index: u32::try_from(self.set_index).map_err(|_| MrfDurableAdmissionError::InvalidIdentity)?,
        };
        enqueue_partial_write_intent_with_incarnation(bucket, object, version, scope, source_bucket_incarnation_id)
    }

    async fn await_partial_write_admission(
        admission: std::result::Result<MrfDurableAdmissionReceipt, MrfDurableAdmissionError>,
        bucket: &str,
        object: &str,
        version_id: Option<&str>,
        (pool_index, set_index): (usize, usize),
        tmp_dir: Option<Uuid>,
    ) -> bool {
        let result = match admission {
            Ok(receipt) => receipt.wait().await,
            Err(MrfDurableAdmissionError::Disabled) => return false,
            Err(error) => Err(error),
        };
        match result {
            Ok(()) => {
                tracing::trace!(
                    event = EVENT_SET_DISK_HEAL,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_SET_DISK,
                    state = "mrf_durably_admitted",
                    bucket,
                    object,
                    version_id,
                    pool_index,
                    set_index,
                    tmp_dir = tmp_dir.map(tracing::field::display),
                    "Partial write repair responsibility persisted"
                );
                true
            }
            Err(error) => {
                warn!(
                    event = EVENT_SET_DISK_HEAL,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_SET_DISK,
                    state = "mrf_durable_admission_failed",
                    bucket, object, version_id, pool_index, set_index, tmp_dir = tmp_dir.map(tracing::field::display),
                    error = %error,
                    "Partial write repair responsibility could not be persisted"
                );
                false
            }
        }
    }

    pub(in crate::set_disk) async fn persist_partial_write(
        &self,
        bucket: &str,
        object: &str,
        version_id: Option<&str>,
        source_bucket_incarnation_id: Option<Uuid>,
    ) -> bool {
        if crate::bucket::utils::is_meta_bucketname(bucket) {
            return false;
        }
        Self::await_partial_write_admission(
            self.enqueue_partial_write(bucket, object, version_id, source_bucket_incarnation_id),
            bucket,
            object,
            version_id,
            (self.pool_index, self.set_index),
            None,
        )
        .await
    }

    // Enqueue under the write fence. The caller can then release its guards
    // and await the receipt without allowing a later overwrite to enqueue first.
    pub(in crate::set_disk) fn enqueue_rename_tail_repair(
        &self,
        mut request: rustfs_heal_contracts::heal_channel::HealChannelRequest,
        completion: crate::object_api::WriteCompletion,
        tmp_dir: Uuid,
    ) -> impl std::future::Future<Output = Result<()>> + use<> {
        let system_metadata = crate::bucket::utils::is_meta_bucketname(&request.bucket);
        let scope = (self.pool_index, self.set_index);
        let admission = request.object_prefix.as_deref().filter(|_| !system_metadata).map(|object| {
            self.enqueue_partial_write(
                &request.bucket,
                object,
                request.object_version_id.as_deref(),
                request.expected_bucket_incarnation_id,
            )
        });
        #[cfg(test)]
        let capture = self
            .rename_tail_heal_capture
            .lock()
            .expect("rename tail heal capture mutex should not poison")
            .clone();

        async move {
            // System metadata repair remains with the writer's deployment and
            // transaction fence; a user-bucket MRF authority cannot authorize it.
            if system_metadata {
                return if completion == crate::object_api::WriteCompletion::TailDrainedWithOwnerRepair {
                    Err(Error::other(SystemMetadataRepairRequired))
                } else {
                    Ok(())
                };
            }

            let object = request.object_prefix.as_deref();
            if let (Some(object), Some(admission)) = (object, admission)
                && Self::await_partial_write_admission(
                    admission,
                    &request.bucket,
                    object,
                    request.object_version_id.as_deref(),
                    scope,
                    Some(tmp_dir),
                )
                .await
            {
                return Ok(());
            }
            if request.expected_bucket_incarnation_id.is_none() {
                return Ok(());
            }
            #[cfg(feature = "e2e-test-hooks")]
            if let Some(object) = object
                && skip_e2e_mrf_fallback(&request.bucket, object).await
            {
                return Ok(());
            }
            request.source = rustfs_heal_contracts::heal_channel::HealRequestSource::Mrf;
            #[cfg(test)]
            if let Some(capture) = capture {
                let _ = capture.send(request);
                return Ok(());
            }
            #[cfg(feature = "e2e-test-hooks")]
            if rename_tail_heal_suppressed_for_e2e(&request.bucket, object) {
                return Ok(());
            }

            let bucket = request.bucket.clone();
            let object = object.map(str::to_owned);
            let admission = rustfs_heal_contracts::heal_channel::send_best_effort_heal_request(request).await;
            let error = match admission {
                Ok(admission) if admission.is_admitted() => return Ok(()),
                Ok(admission) => format!("{} ({})", admission.result_label(), admission.reason_label()),
                Err(error) => error.to_string(),
            };
            warn!(
                event = EVENT_SET_DISK_HEAL,
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_SET_DISK,
                state = "mrf_fallback_admission_failed",
                bucket,
                object,
                pool_index = scope.0,
                set_index = scope.1,
                tmp_dir = %tmp_dir,
                error = %error,
                "Best-effort partial-write repair admission did not complete"
            );
            Ok(())
        }
    }

    #[cfg(test)]
    pub(in crate::set_disk) fn capture_test_rename_tail_heals(
        &self,
    ) -> tokio::sync::mpsc::UnboundedReceiver<rustfs_heal_contracts::heal_channel::HealChannelRequest> {
        let (capture, requests) = tokio::sync::mpsc::unbounded_channel();
        let mut slot = self
            .rename_tail_heal_capture
            .lock()
            .expect("rename tail heal capture mutex should not poison");
        assert!(slot.is_none(), "only one rename tail heal capture may be installed per set");
        *slot = Some(capture);
        requests
    }

    fn storage_class_config_snapshot(&self) -> Arc<storageclass::Config> {
        if let Some(config) = self
            .storage_class_config_override
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .as_ref()
        {
            return config.clone();
        }

        runtime_sources::storage_class_config_snapshot()
    }

    /// Pin or clear an explicit storage class snapshot on this erasure set.
    /// Used during zero-downtime topology hot-reload so candidate sets write
    /// pool metadata against the target pool layout and retiring sets keep
    /// serving in-flight requests against the previous layout.
    pub(crate) fn set_storage_class_config_override(&self, config: Option<Arc<storageclass::Config>>) {
        *self
            .storage_class_config_override
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = config;
    }

    #[cfg(test)]
    pub(crate) fn set_test_storage_class_config(&self, config: storageclass::Config) {
        self.set_storage_class_config_override(Some(Arc::new(config)));
    }

    fn get_object_metadata_cache_hash(&self, bucket: &str, object: &str) -> u64 {
        let mut hasher = self.get_object_metadata_cache_hash_builder.build_hasher();
        bucket.hash(&mut hasher);
        // Every spelling of one xl.meta (Windows `a\b` vs `a/b`) shares one
        // cache identity, so a mutation through any of them retires the rest.
        object_name_disk_identity(object).hash(&mut hasher);
        hasher.finish()
    }

    #[cfg(test)]
    fn get_object_metadata_cache_generation(&self, bucket: &str, object: &str) -> Option<GetObjectMetadataCacheGeneration> {
        self.get_object_metadata_cache_generation_for_hash(self.get_object_metadata_cache_hash(bucket, object))
    }

    fn get_object_metadata_cache_generation_for_hash(&self, hash: u64) -> Option<GetObjectMetadataCacheGeneration> {
        let hash_bytes = hash.to_le_bytes();
        let index = usize::from(u16::from_le_bytes([hash_bytes[0], hash_bytes[1]]) % GET_OBJECT_METADATA_CACHE_FENCE_SHARDS);
        let value = self.get_object_metadata_cache_generations[index].load(Ordering::Acquire);
        (value != u64::MAX).then_some(GetObjectMetadataCacheGeneration { index, value, hash })
    }

    fn is_get_object_metadata_cache_generation_current(&self, generation: GetObjectMetadataCacheGeneration) -> bool {
        self.get_object_metadata_cache_generations[generation.index].load(Ordering::Acquire) == generation.value
    }

    pub(crate) async fn invalidate_get_object_metadata_cache(&self, bucket: &str, object: &str) {
        let hash = self.get_object_metadata_cache_hash(bucket, object);
        let hash_bytes = hash.to_le_bytes();
        let index = usize::from(u16::from_le_bytes([hash_bytes[0], hash_bytes[1]]) % GET_OBJECT_METADATA_CACHE_FENCE_SHARDS);
        let generation = &self.get_object_metadata_cache_generations[index];
        let previous = match generation.try_update(Ordering::AcqRel, Ordering::Acquire, |current| current.checked_add(1)) {
            Ok(previous) | Err(previous) => previous,
        };
        let previous = GetObjectMetadataCacheGeneration {
            index,
            value: previous,
            hash,
        };
        self.get_object_metadata_cache
            .invalidate(&GetObjectMetadataCacheLookupKey::new(bucket, object, previous))
            .await;
        #[cfg(test)]
        record_metadata_cache_invalidation(bucket, object);
    }

    fn invalidate_all_get_object_metadata_cache(&self) {
        for generation in self.get_object_metadata_cache_generations.iter() {
            let _ = generation.try_update(Ordering::AcqRel, Ordering::Acquire, |current| current.checked_add(1));
        }
        self.get_object_metadata_cache.invalidate_all();
    }

    #[inline(always)]
    fn record_put_object_commit_namespace_lock_wait(op: &'static str, acquire_start: Instant) {
        if op != "put_object_commit" || !rustfs_io_metrics::put_stage_metrics_enabled() {
            return;
        }
        rustfs_io_metrics::record_put_object_stage_duration_from(
            rustfs_io_metrics::PUT_STAGE_PUT_OBJECT_COMMIT_NAMESPACE_LOCK_WAIT,
            Some(acquire_start),
        );
    }

    async fn acquire_read_lock_diag(&self, op: &'static str, bucket: &str, object: &str) -> Result<ObjectLockDiagGuard> {
        crate::hp_guard!("SetDisks::acquire_read_lock");
        let diag_enabled = is_object_lock_diag_enabled();
        let ns_lock = self.new_ns_lock(bucket, object).await?;
        let acquire_start = Instant::now();
        let mut timeout = get_lock_acquire_timeout();
        if op == "get_object_info"
            && self.ctx.is_dist_erasure().await
            && rustfs_utils::get_env_opt_str(rustfs_config::ENV_OBJECT_LOCK_ACQUIRE_TIMEOUT).is_none()
        {
            timeout = timeout.max(Duration::from_secs(8));
        }
        let mut attempt = ObjectLockAttempt::start(op, bucket, object, None, &ns_lock, "read", timeout);
        let result = ns_lock.get_read_lock(timeout).await;
        if let Err(error) = &result {
            record_lock_acquire_failure(op, bucket, object, "read", error);
        }
        attempt.observe(&result);
        let guard = result.map_err(|e| self.map_namespace_lock_error(bucket, object, "read", e))?;
        let owner = diag_enabled.then(|| ns_lock.owner().to_string());
        self.log_object_lock_acquire_if_slow(op, bucket, object, "read", owner.as_deref(), acquire_start.elapsed(), diag_enabled);
        Ok(ObjectLockDiagGuard::new(
            guard,
            diag_enabled,
            op,
            diag_enabled.then(|| bucket.to_string()),
            diag_enabled.then(|| object.to_string()),
            owner,
            "read",
        )
        .with_attempt(attempt))
    }

    pub(crate) async fn acquire_write_lock_with_local_queue(
        &self,
        op: &'static str,
        ns_lock: &NamespaceLockWrapper,
        acquire_timeout: Duration,
    ) -> std::result::Result<(NamespaceLockGuard, Option<LocalCommitQueueGuard>, bool, Duration), rustfs_lock::error::LockError>
    {
        if !is_commit_lock_local_queue_enabled() || !ns_lock.is_multi_voter_distributed() {
            let guard = ns_lock.get_write_lock(acquire_timeout).await?;
            return Ok((guard, None, false, Duration::ZERO));
        }

        // Preserve the caller's original request deadline across both the local
        // per-object initiator wait queue and the subsequent distributed quorum attempt.
        let deadline = tokio::time::Instant::now() + acquire_timeout;
        let (local_guard, local_contended, local_wait) = self
            .commit_lock_wait_queue
            .acquire(ns_lock.resource().clone(), op, acquire_timeout, deadline)
            .await?;

        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            drop(local_guard);
            return Err(rustfs_lock::error::LockError::timeout(ns_lock.resource().to_string(), acquire_timeout));
        }

        match ns_lock.get_write_lock_with_contended_hint(remaining, local_contended).await {
            Ok(guard) => Ok((guard, Some(local_guard), local_contended, local_wait)),
            Err(err) => {
                drop(local_guard);
                Err(err)
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn finish_write_lock_diag(
        &self,
        op: &'static str,
        bucket: &str,
        object: &str,
        ns_lock: &NamespaceLockWrapper,
        diag_enabled: bool,
        acquire_start: Instant,
        mut attempt: ObjectLockAttempt,
        result: std::result::Result<
            (NamespaceLockGuard, Option<LocalCommitQueueGuard>, bool, Duration),
            rustfs_lock::error::LockError,
        >,
    ) -> Result<ObjectLockDiagGuard> {
        let (guard_result, local_guard, local_contended, local_wait) = match result {
            Ok((guard, local_guard, local_contended, local_wait)) => (Ok(guard), local_guard, local_contended, local_wait),
            Err(error) => (Err(error), None, false, Duration::ZERO),
        };
        if let Err(error) = &guard_result {
            record_lock_acquire_failure(op, bucket, object, "write", error);
        }
        attempt.observe(&guard_result);
        let guard = resolve_put_object_commit_lock_acquire_result(self, op, bucket, object, guard_result)?;
        let acquire_elapsed = acquire_start.elapsed();
        let contended = guard.acquire_stats().contended || local_contended;
        if is_commit_lock_metric_op(op) {
            record_commit_lock_wait(op, contended, acquire_elapsed, local_wait);
        }
        Self::record_put_object_commit_namespace_lock_wait(op, acquire_start);
        let owner = diag_enabled.then(|| ns_lock.owner().to_string());
        self.log_object_lock_acquire_if_slow(op, bucket, object, "write", owner.as_deref(), acquire_elapsed, diag_enabled);
        Ok(ObjectLockDiagGuard::new(
            guard,
            diag_enabled,
            op,
            diag_enabled.then(|| bucket.to_string()),
            diag_enabled.then(|| object.to_string()),
            owner,
            "write",
        )
        .with_local_queue_guard(local_guard)
        .with_local_contention(local_contended)
        .with_attempt(attempt))
    }

    async fn acquire_dist_put_commit_write_lock(
        &self,
        ns_lock: &NamespaceLockWrapper,
        bucket: &str,
        object: &str,
        acquire_start: Instant,
        acquire_timeout: Duration,
    ) -> std::result::Result<NamespaceLockGuard, rustfs_lock::error::LockError> {
        use std::hash::{Hash, Hasher};

        const SPLIT_VOTE_BUDGETS_MS: [u64; 3] = [120, 240, 480];
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        ns_lock.owner().hash(&mut hasher);
        let owner_jitter_ms = (hasher.finish() % 4).saturating_mul(8);

        let mut round = 0usize;
        loop {
            let remaining = acquire_timeout.saturating_sub(acquire_start.elapsed());
            if remaining.is_zero() {
                return Err(rustfs_lock::LockError::timeout(format!("{bucket}/{object}"), acquire_timeout));
            }
            let round_budget = SPLIT_VOTE_BUDGETS_MS
                .get(round)
                .map(|&ms| Duration::from_millis(ms).min(remaining))
                .unwrap_or(remaining);

            match ns_lock.get_write_lock(round_budget).await {
                Ok(guard) => return Ok(guard),
                Err(err @ (rustfs_lock::LockError::Timeout { .. } | rustfs_lock::LockError::AlreadyLocked { .. })) => {
                    let after_elapsed = acquire_start.elapsed();
                    if after_elapsed >= acquire_timeout {
                        return Err(err);
                    }
                    let left = acquire_timeout.saturating_sub(after_elapsed);
                    let rand_jitter_ms = (u64::from(rand::random::<u8>()) % 13).saturating_add(4);
                    let backoff = Duration::from_millis(owner_jitter_ms.saturating_add(rand_jitter_ms)).min(left / 4);
                    if !backoff.is_zero() {
                        tokio::time::sleep(backoff).await;
                    }
                    round = round.saturating_add(1);
                }
                Err(err) => return Err(err),
            }
        }
    }

    async fn object_write_namespace_lock(&self, op: &str, bucket: &str, object: &str) -> Result<NamespaceLockWrapper> {
        let mut lock = self.new_ns_lock(bucket, object).await?;
        if op == "put_object_commit" {
            lock.order_object_writes();
        }
        Ok(lock)
    }

    async fn acquire_write_lock_diag(&self, op: &'static str, bucket: &str, object: &str) -> Result<ObjectLockDiagGuard> {
        crate::hp_guard!("SetDisks::acquire_write_lock");
        let diag_enabled = is_object_lock_diag_enabled();
        let ns_lock = self.object_write_namespace_lock(op, bucket, object).await?;
        let acquire_start = Instant::now();
        let mut acquire_timeout = get_put_object_commit_lock_acquire_timeout(op);
        let dist_erasure = self.ctx.is_dist_erasure().await;
        if op == "put_object_commit"
            && dist_erasure
            && !put_object_commit_lock_timeout_override_enabled(op)
            && rustfs_utils::get_env_opt_str(rustfs_config::ENV_OBJECT_LOCK_ACQUIRE_TIMEOUT).is_none()
        {
            acquire_timeout = acquire_timeout.max(Duration::from_secs(8));
        }
        let use_bounded_queue = is_commit_lock_local_queue_enabled() && ns_lock.is_multi_voter_distributed();
        let local_writer_gate = if op == "put_object_commit" && dist_erasure && !use_bounded_queue {
            let gate = local_put_commit_key_gate(&self.set_lock_namespace, bucket, object);
            match tokio::time::timeout(acquire_timeout, gate.lock_owned()).await {
                Ok(guard) => Some(guard),
                Err(_) => {
                    let err = rustfs_lock::LockError::timeout(format!("{bucket}/{object}"), acquire_timeout);
                    record_lock_acquire_failure(op, bucket, object, "write", &err);
                    record_put_object_commit_lock_admission(op, put_object_commit_lock_acquire_error_outcome(op, &err));
                    return Err(map_put_object_commit_lock_acquire_error(self, op, bucket, object, err));
                }
            }
        } else {
            None
        };
        let remaining_timeout = acquire_timeout.saturating_sub(acquire_start.elapsed());
        let attempt = ObjectLockAttempt::start(op, bucket, object, None, &ns_lock, "write", remaining_timeout);
        let result = if use_bounded_queue {
            self.acquire_write_lock_with_local_queue(op, &ns_lock, remaining_timeout)
                .await
        } else {
            let result = if op == "put_object_commit" && dist_erasure && !put_object_commit_lock_timeout_override_enabled(op) {
                self.acquire_dist_put_commit_write_lock(&ns_lock, bucket, object, acquire_start, acquire_timeout)
                    .await
            } else {
                ns_lock.get_write_lock(remaining_timeout).await
            };
            result.map(|guard| (guard, None, false, Duration::ZERO))
        };
        self.finish_write_lock_diag(op, bucket, object, &ns_lock, diag_enabled, acquire_start, attempt, result)
            .map(|guard| guard.with_local_writer_gate(local_writer_gate))
    }

    #[cfg(any(test, feature = "test-util"))]
    async fn acquire_write_lock_diag_with_pending_hook(
        &self,
        op: &'static str,
        bucket: &str,
        object: &str,
        on_pending: impl FnOnce(),
    ) -> Result<ObjectLockDiagGuard> {
        crate::hp_guard!("SetDisks::acquire_write_lock");
        let diag_enabled = is_object_lock_diag_enabled();
        let ns_lock = self.object_write_namespace_lock(op, bucket, object).await?;
        let acquire_start = Instant::now();
        let acquire_timeout = get_put_object_commit_lock_acquire_timeout(op);
        let attempt = ObjectLockAttempt::start(op, bucket, object, None, &ns_lock, "write", acquire_timeout);
        let acquire = self.acquire_write_lock_with_local_queue(op, &ns_lock, acquire_timeout);
        tokio::pin!(acquire);
        let mut on_pending = Some(on_pending);
        let result = futures::future::poll_fn(|cx| match std::future::Future::poll(acquire.as_mut(), cx) {
            std::task::Poll::Pending => {
                if let Some(on_pending) = on_pending.take() {
                    on_pending();
                }
                std::task::Poll::Pending
            }
            std::task::Poll::Ready(result) => std::task::Poll::Ready(result),
        })
        .await;
        self.finish_write_lock_diag(op, bucket, object, &ns_lock, diag_enabled, acquire_start, attempt, result)
    }

    #[allow(clippy::too_many_arguments)]
    fn log_object_lock_acquire_if_slow(
        &self,
        op: &'static str,
        bucket: &str,
        object: &str,
        mode: &'static str,
        owner: Option<&str>,
        elapsed: Duration,
        diag_enabled: bool,
    ) {
        if !diag_enabled {
            return;
        }

        let threshold = get_object_lock_diag_slow_acquire_threshold();
        record_object_lock_diag_acquire_duration(op, mode, elapsed);
        if elapsed >= threshold {
            record_object_lock_diag_slow_acquire(op, mode);
            warn!(
                target: "rustfs_ecstore::object_lock_diag",
                op,
                bucket,
                object,
                mode,
                owner = owner.unwrap_or_default(),
                acquire_ms = elapsed.as_millis(),
                threshold_ms = threshold.as_millis(),
                "object namespace lock acquisition exceeded threshold"
            );
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn new(
        locker_owner: String,
        disks: Arc<RwLock<Vec<Option<DiskStore>>>>,
        set_drive_count: usize,
        default_parity_count: usize,
        set_index: usize,
        pool_index: usize,
        set_endpoints: Vec<Endpoint>,
        format: FormatV3,
        lockers: Vec<Arc<dyn LockClient>>,
    ) -> Arc<Self> {
        Self::new_with_instance_ctx(
            locker_owner,
            disks,
            set_drive_count,
            default_parity_count,
            set_index,
            pool_index,
            set_endpoints,
            format,
            lockers,
            bootstrap_ctx(),
        )
        .await
    }

    /// Build a set bound to an explicit instance context (Phase 5 follow-up,
    /// backlog#1052). The legacy [`SetDisks::new`] entry adopts the process
    /// bootstrap context; a store constructed around its own context threads it
    /// down here so the whole object graph shares one cell.
    #[allow(clippy::too_many_arguments)]
    pub async fn new_with_instance_ctx(
        locker_owner: String,
        disks: Arc<RwLock<Vec<Option<DiskStore>>>>,
        set_drive_count: usize,
        default_parity_count: usize,
        set_index: usize,
        pool_index: usize,
        set_endpoints: Vec<Endpoint>,
        format: FormatV3,
        lockers: Vec<Arc<dyn LockClient>>,
        instance_ctx: Arc<InstanceContext>,
    ) -> Arc<Self> {
        let ctx = instance_ctx;
        let set_lock_namespace: Arc<str> = format!("pool-{pool_index}").into();
        let shared_lockers = Arc::from(lockers.to_vec());
        Arc::new(SetDisks {
            locker_owner,
            disks,
            physical_heal_admission: Arc::default(),
            set_drive_count,
            default_parity_count,
            set_index,
            pool_index,
            set_lock_namespace,
            format,
            set_endpoints,
            disk_health_cache: Arc::new(RwLock::new(Vec::new())),
            read_reconnect: Arc::new(tokio::sync::Mutex::new(None)),
            get_object_metadata_cache: moka::future::Cache::builder()
                .max_capacity(get_object_metadata_cache_max_entries() as u64)
                .time_to_live(GET_OBJECT_METADATA_CACHE_TTL)
                .build(),
            get_object_metadata_cache_hash_builder: std::collections::hash_map::RandomState::new(),
            versioned_put_history: moka::sync::Cache::builder()
                .max_capacity(4096)
                .time_to_idle(Duration::from_secs(300))
                .build(),
            get_object_metadata_cache_generations: Arc::from(
                (0..usize::from(GET_OBJECT_METADATA_CACHE_FENCE_SHARDS))
                    .map(|_| AtomicU64::new(0))
                    .collect::<Vec<_>>(),
            ),
            erasure_cache: Arc::new(ErasureCache::new()),
            lockers,
            shared_lockers,
            // Sourced from the instance context so each instance owns its lock
            // namespace (Phase 5 Slice 3). Single-instance: ctx aliases the
            // process lock-manager singleton, so this is unchanged.
            local_lock_manager: ctx.lock_manager(),
            commit_lock_wait_queue: Arc::new(CommitLockWaitQueue::new()),
            ctx,
            capacity_scope_cache: Arc::new(std::sync::RwLock::new(CapacityScopeCache::default())),
            capacity_dirty_generation: Arc::new(AtomicU64::new(u64::MAX)),
            tier_free_version_rename_data_source_capable: Arc::new(AtomicBool::new(false)),
            orphan_purge_backoff: Arc::new(std::sync::Mutex::new(HashMap::new())),
            #[cfg(test)]
            multipart_proof_authority_override: Arc::new(std::sync::RwLock::new(None)),
            storage_class_config_override: Arc::new(std::sync::RwLock::new(None)),
            #[cfg(test)]
            rename_tail_heal_capture: Arc::new(std::sync::Mutex::new(None)),
        })
    }

    /// This set's per-instance runtime context (Phase 5, backlog#939).
    #[allow(dead_code)] // Read by tests; consumed by later slices.
    pub(crate) fn instance_ctx(&self) -> &Arc<InstanceContext> {
        &self.ctx
    }

    pub(crate) fn set_shared_commit_lock_wait_queue(&mut self, queue: Arc<CommitLockWaitQueue>) {
        self.commit_lock_wait_queue = queue;
    }

    pub(crate) fn cohort_disk_ids(&self) -> crate::error::Result<&[Uuid]> {
        self.format
            .erasure
            .sets
            .get(self.set_index)
            .map(Vec::as_slice)
            .ok_or(crate::error::Error::CorruptedBackend)
    }

    pub(crate) fn multipart_proof_verification_context(&self) -> crate::disk::multipart_source::ProofVerificationContext {
        #[cfg(test)]
        if let Some(authority) = self
            .multipart_proof_authority_override
            .read()
            .expect("hermetic multipart authority lock should not be poisoned")
            .clone()
        {
            return authority;
        }
        self.ctx.multipart_proof_verification_context()
    }

    #[cfg(test)]
    pub(crate) fn set_multipart_proof_authority_for_test(
        &self,
        authority: crate::disk::multipart_source::ProofVerificationContext,
    ) {
        *self
            .multipart_proof_authority_override
            .write()
            .expect("hermetic multipart authority lock should not be poisoned") = Some(authority);
    }

    pub(in crate::set_disk) fn tier_free_version_rename_data_source_capable(&self) -> bool {
        self.tier_free_version_rename_data_source_capable.load(Ordering::Acquire)
    }

    pub(in crate::set_disk) fn observe_tier_free_version_rename_data_source_capability(&self, capable: bool) {
        self.tier_free_version_rename_data_source_capable
            .store(capable, Ordering::Release);
    }

    #[cfg(test)]
    pub(crate) fn set_instance_ctx_for_test(&mut self, ctx: Arc<InstanceContext>) {
        self.local_lock_manager = ctx.lock_manager();
        self.ctx = ctx;
    }

    /// Read the persisted bucket identity through this set's metadata owner.
    /// Missing or non-authoritative legacy identities remain errors.
    pub async fn bucket_incarnation_id_from_disk(&self, bucket: &str) -> Result<Uuid> {
        if crate::bucket::utils::is_meta_bucketname(bucket) {
            // Metadata writes can already hold the pool metadata write lock.
            return Err(Error::other("system metadata bucket has no bucket incarnation"));
        }
        metadata_sys::get_bucket_incarnation_id_in(&self.ctx, bucket).await
    }

    /// Read a persisted identity without treating lookup failures as legacy absence.
    pub async fn find_bucket_incarnation_id_from_disk(&self, bucket: &str) -> Result<Option<Uuid>> {
        if crate::bucket::utils::is_meta_bucketname(bucket) {
            return Err(Error::other("system metadata bucket has no bucket incarnation"));
        }
        metadata_sys::find_bucket_incarnation_id_in(&self.ctx, bucket).await
    }

    /// Confirm deletion of this exact generation using immutable retirement evidence.
    /// Missing directories or unavailable bucket metadata do not prove retirement.
    ///
    /// # Errors
    /// Returns an error when the instance owner or retirement record is unavailable,
    /// malformed, or bound to a different deployment or generation.
    pub async fn is_bucket_generation_retired(&self, bucket: &str, incarnation: Uuid) -> Result<bool> {
        let store = metadata_sys::object_store_in(&self.ctx).await?;
        if !Arc::ptr_eq(&store.ctx, &self.ctx) {
            return Err(Error::other("bucket retirement metadata belongs to another instance"));
        }
        crate::bucket::retirement::is_retired(store, bucket, incarnation).await
    }

    /// Exclude deletion of `bucket` while this set writes below its metadata
    /// prefix; see [`ECStore::acquire_bucket_metadata_write_fence`].
    ///
    /// # Errors
    /// Returns an error when the instance owner is unavailable, and
    /// `BucketNotFound` once the expected generation is gone.
    pub async fn acquire_bucket_metadata_write_fence(
        &self,
        bucket: &str,
        expected: Option<Uuid>,
    ) -> Result<crate::store::BucketIncarnationFenceGuard> {
        let store = metadata_sys::object_store_in(&self.ctx).await?;
        if !Arc::ptr_eq(&store.ctx, &self.ctx) {
            return Err(Error::other("bucket metadata fence belongs to another instance"));
        }
        store.acquire_bucket_metadata_write_fence(bucket, expected).await
    }

    /// Shared durable movement generation used for display-only scan samples.
    pub async fn scanner_durable_data_movement_generation(&self) -> Option<u64> {
        let owner = runtime_sources::object_store_handle().filter(|owner| Arc::ptr_eq(&owner.ctx, &self.ctx))?;
        owner.scanner_durable_data_movement_generation().await
    }

    /// Admit one short scanner cache publication under this set's instance
    /// movement fence. The caller must hold the returned guard through its
    /// final conditional cache write; no scan-round work belongs under it.
    pub async fn scanner_data_usage_publication_admission_guard(&self) -> Option<(tokio::sync::OwnedRwLockReadGuard<()>, u64)> {
        let operation_gate = self.ctx.data_movement_operation_gate();
        let operation_guard = operation_gate.read_owned().await;
        if self.ctx.scanner_publication_state_allowed() {
            let epoch = self.ctx.data_movement_operation_epoch();
            return Some((operation_guard, epoch));
        }

        // The owner deliberately marks the cached state UNKNOWN after every
        // movement epoch advance. Do not strand remote scanner writers in that
        // state: release this guard before asking the storage owner to refresh
        // its durable movement snapshot, since the owner uses the same gate.
        drop(operation_guard);
        let owner = runtime_sources::object_store_handle().filter(|owner| Arc::ptr_eq(&owner.ctx, &self.ctx))?;
        owner.scanner_data_usage_publication_admission_guard().await
    }

    pub async fn scanner_data_usage_publication_commit_scope(
        &self,
        expected_movement_epoch: u64,
        safe_deadline: tokio::time::Instant,
        remote_lease_tokens: Vec<Uuid>,
    ) -> Option<crate::object_api::ScannerPublicationCommitScope> {
        let (movement_permit, epoch) = self.scanner_data_usage_publication_admission_guard().await?;
        if epoch != expected_movement_epoch {
            return None;
        }
        Some(crate::object_api::ScannerPublicationCommitScope::new_storage_owned(
            epoch,
            safe_deadline,
            remote_lease_tokens,
            movement_permit,
        ))
    }

    pub async fn scanner_data_usage_publication_commit_scope_with_release_flag(
        &self,
        expected_movement_epoch: u64,
        safe_deadline: tokio::time::Instant,
        remote_lease_tokens: Vec<Uuid>,
        lease_release_safe: Arc<std::sync::atomic::AtomicBool>,
    ) -> Option<crate::object_api::ScannerPublicationCommitScope> {
        let (movement_permit, epoch) = self.scanner_data_usage_publication_admission_guard().await?;
        if epoch != expected_movement_epoch {
            return None;
        }
        Some(crate::object_api::ScannerPublicationCommitScope::new_storage_owned_with_release_flag(
            epoch,
            safe_deadline,
            remote_lease_tokens,
            movement_permit,
            lease_release_safe,
        ))
    }

    /// Whether both sets' namespace-lock implementations cover the same object key.
    pub(crate) async fn shares_namespace_lock_domain(&self, other: &Self) -> bool {
        match (self.ctx.is_dist_erasure().await, other.ctx.is_dist_erasure().await) {
            (false, false) => Arc::ptr_eq(&self.local_lock_manager, &other.local_lock_manager),
            // Distributed lock clients receive the raw ObjectKey; the pool
            // namespace is not part of the key stored by their backends.
            (true, true) => same_write_voters(&self.lockers, &other.lockers),
            _ => false,
        }
    }

    /// The lock manager this set actually uses (test-only; Phase 5 Slice 3).
    #[cfg(test)]
    pub(crate) fn local_lock_manager_for_test(&self) -> &Arc<rustfs_lock::GlobalLockManager> {
        &self.local_lock_manager
    }

    // async fn cached_disk_health(&self, index: usize) -> Option<bool> {
    //     let cache = self.disk_health_cache.read().await;
    //     cache
    //         .get(index)
    //         .and_then(|entry| entry.as_ref().and_then(|state| state.cached_value()))
    // }

    // async fn update_disk_health(&self, index: usize, online: bool) {
    //     let mut cache = self.disk_health_cache.write().await;
    //     if cache.len() <= index {
    //         cache.resize(index + 1, None);
    //     }
    //     cache[index] = Some(DiskHealthEntry {
    //         last_check: Instant::now(),
    //         online,
    //     });
    // }

    // async fn is_disk_online_cached(&self, index: usize, disk: &DiskStore) -> bool {
    //     if let Some(online) = self.cached_disk_health(index).await {
    //         return online;
    //     }

    //     let disk_clone = disk.clone();
    //     let online = timeout(DISK_ONLINE_TIMEOUT, async move { disk_clone.is_online().await })
    //         .await
    //         .unwrap_or(false);
    //     self.update_disk_health(index, online).await;
    //     online
    // }

    // async fn filter_online_disks(&self, disks: Vec<Option<DiskStore>>) -> (Vec<Option<DiskStore>>, usize) {
    //     let mut filtered = Vec::with_capacity(disks.len());
    //     let mut online_count = 0;

    //     for (idx, disk) in disks.into_iter().enumerate() {
    //         if let Some(disk_store) = disk {
    //             if self.is_disk_online_cached(idx, &disk_store).await {
    //                 filtered.push(Some(disk_store));
    //                 online_count += 1;
    //             } else {
    //                 filtered.push(None);
    //             }
    //         } else {
    //             filtered.push(None);
    //         }
    //     }

    //     (filtered, online_count)
    // }

    // async fn write_all(disks: &[Option<DiskStore>], bucket: &str, object: &str, buff: Vec<u8>) -> Vec<Option<Error>> {
    //     let mut futures = Vec::with_capacity(disks.len());

    //     let mut errors = Vec::with_capacity(disks.len());

    //     for disk in disks.iter() {
    //         if disk.is_none() {
    //             errors.push(Some(Error::new(DiskError::DiskNotFound)));
    //             continue;
    //         }
    //         let disk = disk.as_ref().unwrap();
    //         futures.push(disk.write_all(bucket, object, buff.clone()));
    //     }

    //     let results = join_all(futures).await;
    //     for result in results {
    //         match result {
    //             Ok(_) => {
    //                 errors.push(None);
    //             }
    //             Err(e) => {
    //                 errors.push(Some(e));
    //             }
    //         }
    //     }
    //     errors
    // }

    // Returns per object readQuorum and writeQuorum
    // readQuorum is the min required disks to read data.
    // writeQuorum is the min required disks to write data.

    // Optimized version using batch processor with quorum support

    // pub async fn walk_dir(&self, opts: &WalkDirOptions) -> (Vec<Option<Vec<MetaCacheEntry>>>, Vec<Option<Error>>) {
    //     let disks = self.disks.read().await;

    //     let disks = disks.clone();
    //     let mut futures = Vec::new();
    //     let mut errs = Vec::new();
    //     let mut ress = Vec::new();

    //     for disk in disks.iter() {
    //         let opts = opts.clone();
    //         futures.push(async move {
    //             if let Some(disk) = disk {
    //                 disk.walk_dir(opts, &mut Writer::NotUse).await
    //             } else {
    //                 Err(DiskError::DiskNotFound)
    //             }
    //         });
    //     }

    //     let results = join_all(futures).await;

    //     for res in results {
    //         match res {
    //             Ok(entries) => {
    //                 ress.push(Some(entries));
    //                 errs.push(None);
    //             }
    //             Err(e) => {
    //                 ress.push(None);
    //                 errs.push(Some(e));
    //             }
    //         }
    //     }

    //     (ress, errs)
    // }

    // async fn remove_object_part(
    //     &self,
    //     bucket: &str,
    //     object: &str,
    //     upload_id: &str,
    //     data_dir: &str,
    //     part_num: usize,
    // ) -> Result<()> {
    //     let upload_id_path = Self::get_upload_id_dir(bucket, object, upload_id);
    //     let disks = self.disks.read().await;

    //     let disks = disks.clone();

    //     let file_path = format!("{}/{}/part.{}", upload_id_path, data_dir, part_num);

    //     let mut futures = Vec::with_capacity(disks.len());
    //     let mut errors = Vec::with_capacity(disks.len());

    //     for disk in disks.iter() {
    //         let file_path = file_path.clone();
    //         let meta_file_path = format!("{}.meta", file_path);

    //         futures.push(async move {
    //             if let Some(disk) = disk {
    //                 disk.delete(RUSTFS_META_MULTIPART_BUCKET, &file_path, DeleteOptions::default())
    //                     .await?;
    //                 disk.delete(RUSTFS_META_MULTIPART_BUCKET, &meta_file_path, DeleteOptions::default())
    //                     .await
    //             } else {
    //                 Err(DiskError::DiskNotFound)
    //             }
    //         });
    //     }

    //     let results = join_all(futures).await;
    //     for result in results {
    //         match result {
    //             Ok(_) => {
    //                 errors.push(None);
    //             }
    //             Err(e) => {
    //                 errors.push(Some(e));
    //             }
    //         }
    //     }

    //     Ok(())
    // }
    // async fn remove_part_meta(&self, bucket: &str, object: &str, upload_id: &str, data_dir: &str, part_num: usize) -> Result<()> {
    //     let upload_id_path = Self::get_upload_id_dir(bucket, object, upload_id);
    //     let disks = self.disks.read().await;

    //     let disks = disks.clone();
    //     // let disks = Self::shuffle_disks(&disks, &fi.erasure.distribution);

    //     let file_path = format!("{}/{}/part.{}.meta", upload_id_path, data_dir, part_num);

    //     let mut futures = Vec::with_capacity(disks.len());
    //     let mut errors = Vec::with_capacity(disks.len());

    //     for disk in disks.iter() {
    //         let file_path = file_path.clone();
    //         futures.push(async move {
    //             if let Some(disk) = disk {
    //                 disk.delete(RUSTFS_META_MULTIPART_BUCKET, &file_path, DeleteOptions::default())
    //                     .await
    //             } else {
    //                 Err(DiskError::DiskNotFound)
    //             }
    //         });
    //     }

    //     let results = join_all(futures).await;
    //     for result in results {
    //         match result {
    //             Ok(_) => {
    //                 errors.push(None);
    //             }
    //             Err(e) => {
    //                 errors.push(Some(e));
    //             }
    //         }
    //     }

    //     Ok(())
    // }
}

// The isolated root-heal test suppresses only the direct best-effort fallback.
// Persisted MRF responsibilities and their replay keep their normal behavior.
#[cfg(feature = "e2e-test-hooks")]
pub(in crate::set_disk) async fn skip_e2e_mrf_fallback(bucket: &str, object: &str) -> bool {
    let Some(path) = std::env::var_os("RUSTFS_E2E_SKIP_MRF_FALLBACK_PATH") else {
        return false;
    };
    let path = std::path::PathBuf::from(path);
    let Ok(prefix) = tokio::fs::read_to_string(&path).await else {
        return false;
    };
    let key = format!("{bucket}/{object}");
    if prefix.is_empty() || !key.starts_with(&prefix) {
        return false;
    }
    let _ = tokio::fs::write(path.with_extension("observed"), key).await;
    true
}

fn is_explicit_null_version(version_id: Option<Uuid>) -> bool {
    version_id == Some(Uuid::nil())
}

fn delete_file_info_version_id(version_id: Option<Uuid>) -> Option<Uuid> {
    if is_explicit_null_version(version_id) {
        None
    } else {
        version_id
    }
}

fn object_fits_single_block(object_size: i64, block_size: usize) -> bool {
    match usize::try_from(object_size) {
        Ok(size) => size > 0 && size <= block_size,
        Err(_) => false,
    }
}

/// The common metadata contract consumed by all bounded GET fast paths.
///
/// `ObjectInfo` is assembled from `FileInfo`, but callers may also provide a
/// prepared snapshot or metadata from an older peer.  Never let either copy
/// independently decide that a request is safe: a disagreement must fall
/// back to the regular reader.  The returned size is the only size used for
/// fast-path allocation and reader setup.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct ReadPathShape {
    pub(super) object_size: usize,
}

impl ReadPathShape {
    pub(super) fn is_plain(self, object_info: &ObjectInfo, fi: &FileInfo) -> bool {
        !object_info.is_encrypted()
            && !fi.metadata.keys().any(|key| is_object_encryption_marker(key))
            && !object_info.is_compressed()
            && !fi.is_compressed()
            && !object_info.is_remote()
            && !fi.is_remote()
    }
}

/// Request-local metadata decision reused by all small-object GET gates.
///
/// The metadata pair is immutable for the lifetime of `get_object_reader`, so
/// validating it once avoids repeating part-array and transform scans on every
/// fast-path predicate while keeping the trust boundary fail-closed.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct ReadPathPlan {
    shape: Option<ReadPathShape>,
    plain: bool,
}

impl ReadPathPlan {
    fn new(object_info: &ObjectInfo, fi: &FileInfo) -> Self {
        let shape = read_path_shape(object_info, fi);
        let plain = shape.is_some_and(|shape| shape.is_plain(object_info, fi));
        Self { shape, plain }
    }

    fn from_classification(object_info: &ObjectInfo, fi: &FileInfo, class: GetCodecStreamingObjectClass) -> Self {
        if class == GetCodecStreamingObjectClass::Range {
            return Self::new(object_info, fi);
        }
        let shape = read_path_shape(object_info, fi);
        // The plain class covers ObjectInfo and the FileInfo compression marker.
        // FileInfo encryption and transition state still require their own checks.
        let plain = shape.is_some()
            && class == GetCodecStreamingObjectClass::PlainSinglePart
            && !fi.metadata.keys().any(|key| is_object_encryption_marker(key))
            && !fi.is_remote();
        Self { shape, plain }
    }

    const fn shape(self) -> Option<ReadPathShape> {
        self.shape
    }

    const fn is_plain(self) -> bool {
        self.plain
    }
}

/// Validate the single-part geometry shared by inline, direct-memory, and
/// bounded mid-size readers.  This is deliberately fail-closed: a stale or
/// mixed-version `ObjectInfo`/`FileInfo` pair must use the legacy path rather
/// than risk allocating or decoding with a mismatched size.
pub(super) fn read_path_shape(object_info: &ObjectInfo, fi: &FileInfo) -> Option<ReadPathShape> {
    if object_info.parts.len() != 1 || fi.parts.len() != 1 || object_info.size < 0 || fi.size < 0 || object_info.size != fi.size {
        return None;
    }

    let object_part = object_info.parts.first()?;
    let file_part = fi.parts.first()?;
    let object_size = usize::try_from(fi.size).ok()?;
    if object_part.number != file_part.number
        || object_part.size != file_part.size
        || object_part.actual_size != file_part.actual_size
        || file_part.size != object_size
        || file_part.actual_size != fi.size
    {
        return None;
    }

    Some(ReadPathShape { object_size })
}

fn should_use_inline_small_fast_path(is_inline_buffer: bool, object_size: i64, block_size: usize) -> bool {
    is_inline_buffer && object_fits_single_block(object_size, block_size)
}

fn should_use_single_block_non_inline_fast_path(is_inline_buffer: bool, object_size: i64, block_size: usize) -> bool {
    !is_inline_buffer && object_fits_single_block(object_size, block_size)
}

#[allow(dead_code, reason = "asserted by this file's gate tests")]
fn should_use_inline_fast_path(
    range: &Option<HTTPRangeSpec>,
    object_info: &ObjectInfo,
    fi: &FileInfo,
    opts: &ObjectOptions,
) -> bool {
    should_use_inline_fast_path_with_plan(range, object_info, fi, opts, ReadPathPlan::new(object_info, fi))
}

fn inline_body_fits_buffer(size: usize, block_size: usize) -> bool {
    size > 0
        && size <= INLINE_FAST_PATH_MAX_OBJECT_SIZE
        && block_size != 0
        && size.div_ceil(block_size) <= INLINE_FAST_PATH_MAX_BLOCKS
}

fn should_inline_put(
    storage_class: &crate::config::storageclass::Config,
    erasure: &coding::Erasure,
    stored_size: i64,
    actual_size: i64,
    versioned: bool,
    protected: bool,
) -> bool {
    let admission_size = if stored_size >= 0 {
        stored_size
    } else if !protected && actual_size > 0 {
        actual_size
    } else {
        return false;
    };
    let Ok(size) = usize::try_from(admission_size) else {
        return false;
    };
    if size > erasure.block_size && (stored_size < 0 || protected || !inline_body_fits_buffer(size, erasure.block_size)) {
        return false;
    }
    storage_class.should_inline(erasure.shard_file_size(admission_size), erasure.data_shards, versioned)
}

fn inline_body_buffering_miss_reason(fi: &FileInfo) -> Option<&'static str> {
    let Ok(size) = usize::try_from(fi.size) else {
        return Some(GET_METADATA_EARLY_STOP_REASON_DATA_READ_INLINE_SIZE);
    };
    if !inline_body_fits_buffer(size, fi.erasure.block_size) {
        return Some(GET_METADATA_EARLY_STOP_REASON_DATA_READ_INLINE_SIZE);
    }
    // Proof-protected parts use the readers that bind their PartProofReader.
    if fi.parts.iter().any(|part| part.integrity.is_some()) {
        return Some(GET_METADATA_EARLY_STOP_REASON_DATA_READ_INLINE_BODY_VERIFY);
    }
    None
}

fn should_use_inline_fast_path_with_plan(
    range: &Option<HTTPRangeSpec>,
    object_info: &ObjectInfo,
    fi: &FileInfo,
    opts: &ObjectOptions,
    plan: ReadPathPlan,
) -> bool {
    // The plan already verifies the single-part shape and transform metadata.
    object_info.inlined
        && object_info.transitioned_object.tier.is_empty()
        && fi.data.is_some()
        && range.is_none()
        && opts.part_number.is_none()
        && plan.is_plain()
        && inline_body_buffering_miss_reason(fi).is_none()
        && fi.erasure.data_blocks != 0
}

enum SmallWritePath {
    Inline,
    SingleBlockNonInline,
    Pipeline,
    PipelineBatchedLarge,
}

impl SmallWritePath {
    fn metric_label(&self) -> &'static str {
        match self {
            SmallWritePath::Inline => "write_inline",
            SmallWritePath::SingleBlockNonInline => "write_single_block_non_inline",
            SmallWritePath::Pipeline => "write_pipeline",
            SmallWritePath::PipelineBatchedLarge => "write_pipeline_batched_large",
        }
    }

    fn multipart_metric_label(&self) -> &'static str {
        match self {
            SmallWritePath::Inline => "multipart_write_inline",
            SmallWritePath::SingleBlockNonInline => "multipart_write_single_block_non_inline",
            SmallWritePath::Pipeline => "multipart_write_pipeline",
            SmallWritePath::PipelineBatchedLarge => "multipart_write_pipeline_batched_large",
        }
    }
}

fn put_large_batch_min_size_bytes() -> usize {
    *CACHED_PUT_LARGE_BATCH_MIN_SIZE_BYTES.get_or_init(|| {
        rustfs_utils::get_env_usize(ENV_RUSTFS_PUT_LARGE_BATCH_MIN_SIZE_BYTES, DEFAULT_RUSTFS_PUT_LARGE_BATCH_MIN_SIZE_BYTES)
    })
}

fn multipart_put_large_batch_min_size_bytes() -> usize {
    *CACHED_MULTIPART_PUT_LARGE_BATCH_MIN_SIZE_BYTES.get_or_init(|| {
        rustfs_utils::get_env_usize(
            ENV_RUSTFS_MULTIPART_PUT_LARGE_BATCH_MIN_SIZE_BYTES,
            DEFAULT_RUSTFS_MULTIPART_PUT_LARGE_BATCH_MIN_SIZE_BYTES,
        )
    })
}

#[allow(dead_code, reason = "asserted by this file's tests (backlog#1823)")]
fn classify_small_write_path(is_inline_buffer: bool, object_size: i64, block_size: usize) -> SmallWritePath {
    if should_use_inline_small_fast_path(is_inline_buffer, object_size, block_size) {
        SmallWritePath::Inline
    } else if should_use_single_block_non_inline_fast_path(is_inline_buffer, object_size, block_size) {
        SmallWritePath::SingleBlockNonInline
    } else {
        SmallWritePath::Pipeline
    }
}

fn classify_put_write_path(is_inline_buffer: bool, object_size: i64, block_size: usize) -> SmallWritePath {
    if should_use_inline_small_fast_path(is_inline_buffer, object_size, block_size) {
        return SmallWritePath::Inline;
    }
    if should_use_single_block_non_inline_fast_path(is_inline_buffer, object_size, block_size) {
        return SmallWritePath::SingleBlockNonInline;
    }

    match usize::try_from(object_size) {
        Ok(size) if !is_inline_buffer && size >= put_large_batch_min_size_bytes() => SmallWritePath::PipelineBatchedLarge,
        _ => SmallWritePath::Pipeline,
    }
}

fn classify_multipart_part_write_path(object_size: i64, block_size: usize) -> SmallWritePath {
    if should_use_single_block_non_inline_fast_path(false, object_size, block_size) {
        return SmallWritePath::SingleBlockNonInline;
    }

    match usize::try_from(object_size) {
        Ok(size) if size >= multipart_put_large_batch_min_size_bytes() => SmallWritePath::PipelineBatchedLarge,
        _ => SmallWritePath::Pipeline,
    }
}

fn known_put_object_storage_size(data_size: i64) -> i64 {
    if data_size >= 0 {
        data_size
    } else {
        HashReader::SIZE_PRESERVE_LAYER
    }
}

#[cfg(test)]
#[allow(clippy::too_many_arguments)]
async fn build_inline_bitrot_readers<'a>(
    files: impl Iterator<Item = &'a FileInfo> + Send,
    total_shards: usize,
    bucket: &str,
    object: &str,
    read_length: usize,
    shard_size: usize,
    checksum_algo: &HashAlgorithm,
    skip_verify_bitrot: bool,
) -> disk::error::Result<Vec<Option<InlineBitrotReader>>> {
    build_inline_bitrot_readers_with_frame_size(
        files,
        total_shards,
        bucket,
        object,
        read_length,
        shard_size,
        shard_size,
        checksum_algo,
        skip_verify_bitrot,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn build_inline_bitrot_readers_with_frame_size<'a>(
    files: impl Iterator<Item = &'a FileInfo> + Send,
    total_shards: usize,
    bucket: &str,
    object: &str,
    read_length: usize,
    shard_size: usize,
    frame_size: usize,
    checksum_algo: &HashAlgorithm,
    skip_verify_bitrot: bool,
) -> disk::error::Result<Vec<Option<InlineBitrotReader>>> {
    let mut readers = Vec::with_capacity(total_shards);
    for file in files.take(total_shards) {
        let reader = if let Some(data) = &file.data {
            crate::io_support::bitrot::create_bitrot_reader_from_bytes_with_frame_size_and_stage_metrics(
                Some(data.clone()),
                None,
                bucket,
                object,
                0,
                read_length,
                shard_size,
                frame_size,
                checksum_algo.clone(),
                skip_verify_bitrot,
                false,
                None,
            )
            .await?
        } else {
            None
        };
        readers.push(reader);
    }
    Ok(readers)
}

#[allow(dead_code, reason = "compatibility wrapper for the legacy shard geometry")]
#[allow(clippy::too_many_arguments)]
async fn build_inline_bitrot_readers_from_refs(
    files: &[&FileInfo],
    bucket: &str,
    object: &str,
    read_length: usize,
    shard_size: usize,
    checksum_algo: &HashAlgorithm,
    skip_verify_bitrot: bool,
) -> disk::error::Result<Vec<Option<InlineBitrotReader>>> {
    build_inline_bitrot_readers_from_refs_with_frame_size(
        files,
        bucket,
        object,
        read_length,
        shard_size,
        shard_size,
        checksum_algo,
        skip_verify_bitrot,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn build_inline_bitrot_readers_from_refs_with_frame_size(
    files: &[&FileInfo],
    bucket: &str,
    object: &str,
    read_length: usize,
    shard_size: usize,
    frame_size: usize,
    checksum_algo: &HashAlgorithm,
    skip_verify_bitrot: bool,
) -> disk::error::Result<Vec<Option<InlineBitrotReader>>> {
    let mut readers = Vec::with_capacity(files.len());
    for file in files {
        let reader = if let Some(data) = &file.data {
            crate::io_support::bitrot::create_bitrot_reader_from_bytes_with_frame_size_and_stage_metrics(
                Some(data.clone()),
                None,
                bucket,
                object,
                0,
                read_length,
                shard_size,
                frame_size,
                checksum_algo.clone(),
                skip_verify_bitrot,
                false,
                None,
            )
            .await?
        } else {
            None
        };
        readers.push(reader);
    }
    Ok(readers)
}

/// Resolve the bitrot checksum algorithm for one part, honoring the legacy
/// HighwayHash flag.
fn part_checksum_algorithm(fi: &FileInfo, part_number: usize) -> HashAlgorithm {
    let algorithm = fi.erasure.get_checksum_algorithm(part_number);
    if fi.uses_legacy_checksum && algorithm == HashAlgorithm::HighwayHash256S {
        HashAlgorithm::HighwayHash256SLegacy
    } else {
        algorithm
    }
}

/// Decode already identity-checked data shards without reader wrappers or RS.
/// A failed frame leaves recovery to the caller's ordinary erasure reader.
fn try_decode_inline_data_shards(
    _object: &str,
    fi: &FileInfo,
    data_files: &[&FileInfo],
    skip_verify_bitrot: bool,
) -> Option<Bytes> {
    if inline_body_buffering_miss_reason(fi).is_some() {
        return None;
    }
    let object_size = usize::try_from(fi.size).ok()?;
    let part = fi.parts.first()?;
    let data_shards = fi.erasure.data_blocks;
    if fi.parts.len() != 1 || part.size != object_size || data_files.len() < data_shards {
        return None;
    }
    let shard_size = inline_erasure_shard_size(fi.erasure.block_size, data_shards, fi.uses_legacy_checksum);
    if shard_size == 0 {
        return None;
    }
    let frame_size = crate::object_api::persisted_ec_read_quantum(&fi.metadata, fi.erasure.block_size, data_shards, shard_size)
        .ok()?
        .unwrap_or(shard_size);
    if frame_size == 0 {
        return None;
    }
    let checksum_algo = part_checksum_algorithm(fi, part.number);
    let hash_size = checksum_algo.size();
    let block_size = fi.erasure.block_size;
    let tail_shard_size = inline_erasure_shard_size(object_size % block_size, data_shards, fi.uses_legacy_checksum);
    let part_size = object_size / block_size * shard_size + tail_shard_size;
    let encoded_size = part_size
        .div_ceil(frame_size)
        .checked_mul(hash_size)?
        .checked_add(part_size)?;
    let stride = frame_size.checked_add(hash_size)?;
    // Metadata early-stop can cache this body, so require exact framing even
    // when the caller explicitly skips bitrot digest verification.
    for file in data_files.iter().take(data_shards) {
        if file.data.as_ref()?.len() != encoded_size {
            return None;
        }
    }
    #[cfg(test)]
    {
        for _ in data_files.iter().take(data_shards) {
            disk_call_counters::record_shard_open(_object, true);
        }
        disk_call_counters::record(_object, disk_call_counters::KIND_BODY_DECODE, 0);
    }
    // A complete object in the first frame can share its verified payload.
    if object_size <= block_size && object_size <= part_size && part_size <= frame_size {
        let raw = data_files.first()?.data.as_ref()?;
        let verified = coding::verified_bitrot_frame(&checksum_algo, skip_verify_bitrot, raw).ok()?;
        return Some(raw.slice_ref(verified.get(..object_size)?));
    }

    let mut body = Vec::with_capacity(object_size);
    if frame_size == shard_size {
        for (frame, offset) in (0..object_size).step_by(block_size).enumerate() {
            let block_length = block_size.min(object_size - offset);
            let read_length = if block_length == block_size {
                shard_size
            } else {
                tail_shard_size
            };
            if read_length == 0 || read_length > shard_size {
                return None;
            }
            let start = frame.checked_mul(stride)?;
            let end = start.checked_add(hash_size)?.checked_add(read_length)?;
            let mut remaining = block_length;
            for file in data_files.iter().take(block_length.div_ceil(read_length)) {
                let block = file.data.as_deref()?.get(start..end)?;
                let data = coding::verified_bitrot_frame(&checksum_algo, skip_verify_bitrot, block).ok()?;
                let take = remaining.min(data.len());
                body.extend_from_slice(&data[..take]);
                remaining -= take;
            }
            if remaining != 0 {
                return None;
            }
        }
    } else {
        let read_length = part_size;
        let shards_needed = object_size.div_ceil(read_length.max(1)).max(1);
        if shards_needed > data_shards {
            return None;
        }
        for file in data_files.iter().take(shards_needed) {
            let raw = file.data.as_deref()?;
            let mut remaining = read_length;
            let mut cursor = 0usize;
            while remaining > 0 {
                let payload_len = remaining.min(frame_size);
                let frame_need = hash_size.checked_add(payload_len)?;
                let end = cursor.checked_add(frame_need)?;
                let block = raw.get(cursor..end)?;
                let data = coding::verified_bitrot_frame(&checksum_algo, skip_verify_bitrot, block).ok()?;
                let payload = data.len().min(object_size - body.len());
                body.extend_from_slice(&data[..payload]);
                cursor = end;
                remaining -= payload_len;
            }
            if body.len() == object_size {
                return Some(Bytes::from(body));
            }
        }
        return None;
    }
    Some(Bytes::from(body))
}

async fn try_read_inline_data_shards_direct(
    readers: &mut [Option<InlineBitrotReader>],
    data_shards: usize,
    read_length: usize,
    object_size: usize,
) -> Option<Bytes> {
    if object_size == 0 || read_length == 0 || readers.len() < data_shards {
        return None;
    }

    let shards_needed = object_size.div_ceil(read_length);
    if shards_needed > data_shards {
        return None;
    }
    if shards_needed == 1 {
        let body = readers.first_mut()?.as_mut()?.read_verified_shard(read_length).await.ok()?;
        return Some(if object_size == body.len() {
            body
        } else {
            body.slice(..object_size)
        });
    }
    let encoded_capacity = read_length.checked_mul(shards_needed)?;
    let mut body = Vec::with_capacity(encoded_capacity);
    for reader in readers.iter_mut().take(shards_needed) {
        let reader = reader.as_mut()?;
        let Ok(read) = reader.read_appending(&mut body, read_length).await else {
            return None;
        };
        if read != read_length {
            return None;
        }

        if body.len() >= object_size {
            let body = Bytes::from(body);
            return Some(if body.len() == object_size {
                body
            } else {
                body.slice(..object_size)
            });
        }
    }

    None
}

fn inline_erasure_shard_size(block_size: usize, data_shards: usize, uses_legacy: bool) -> usize {
    if block_size == 0 || data_shards == 0 {
        return 0;
    }
    if uses_legacy {
        coding::calc_shard_size_legacy(block_size, data_shards)
    } else {
        coding::calc_shard_size(block_size, data_shards)
    }
}

fn inline_erasure_shard_file_size(total_length: usize, block_size: usize, data_shards: usize, uses_legacy: bool) -> usize {
    if total_length == 0 || block_size == 0 || data_shards == 0 {
        return 0;
    }

    let shard_size = inline_erasure_shard_size(block_size, data_shards, uses_legacy);
    let shard_size_fn = if uses_legacy {
        coding::calc_shard_size_legacy
    } else {
        coding::calc_shard_size
    };
    let num_shards = total_length / block_size;
    let last_block_size = total_length % block_size;
    let last_shard_size = shard_size_fn(last_block_size, data_shards);
    num_shards * shard_size + last_shard_size
}

type InlineDataShardFiles<'a> = smallvec::SmallVec<&'a FileInfo, { shard_source::INLINE_SHARD_SLOTS }>;

fn collect_inline_data_shard_fileinfos_by_index<'a>(
    parts_metadata: &'a [FileInfo],
    fi: &FileInfo,
    data_shards: usize,
    disk_is_online: impl FnMut(usize) -> bool,
) -> Option<InlineDataShardFiles<'a>> {
    collect_inline_data_shard_fileinfos_by_index_or_reason(parts_metadata, fi, data_shards, disk_is_online).ok()
}

fn collect_inline_data_shard_fileinfos_by_index_or_reason<'a>(
    parts_metadata: &'a [FileInfo],
    fi: &FileInfo,
    data_shards: usize,
    disk_is_online: impl FnMut(usize) -> bool,
) -> std::result::Result<InlineDataShardFiles<'a>, &'static str> {
    collect_inline_data_shard_fileinfos_from_observations(
        parts_metadata
            .iter()
            .enumerate()
            .map(|(index, metadata)| (index, Some(metadata))),
        fi,
        data_shards,
        disk_is_online,
    )
}

fn collect_inline_data_shard_fileinfos_from_observations<'a>(
    observations: impl IntoIterator<Item = (usize, Option<&'a FileInfo>)>,
    fi: &FileInfo,
    data_shards: usize,
    mut disk_is_online: impl FnMut(usize) -> bool,
) -> std::result::Result<InlineDataShardFiles<'a>, &'static str> {
    let distribution = &fi.erasure.distribution;
    if data_shards == 0 || data_shards != fi.erasure.data_blocks || data_shards > distribution.len() {
        return Err(GET_METADATA_EARLY_STOP_REASON_DATA_READ_INLINE_GEOMETRY);
    }
    let mut data_files: smallvec::SmallVec<Option<&FileInfo>, { shard_source::INLINE_SHARD_SLOTS }> =
        std::iter::repeat_n(None, data_shards).collect();
    let mut geometry_validated = false;

    for (disk_index, file_info) in observations {
        if !disk_is_online(disk_index) {
            continue;
        }
        let Some(&block_index) = distribution.get(disk_index) else {
            return Err(GET_METADATA_EARLY_STOP_REASON_DATA_READ_INLINE_GEOMETRY);
        };
        if block_index == 0 || block_index > data_shards {
            continue;
        }
        let Some(file_info) = file_info.filter(|metadata| !metadata.name.is_empty()) else {
            return Err(GET_METADATA_EARLY_STOP_REASON_DATA_READ_INLINE_MISSING_SHARD);
        };
        if file_info.erasure.index != block_index {
            return Err(GET_METADATA_EARLY_STOP_REASON_DATA_READ_INLINE_IDENTITY_MISMATCH);
        }
        if !core::io_primitives::metadata_early_stop_candidate_matches(file_info, fi) {
            return Err(if file_info.has_valid_erasure_geometry() {
                GET_METADATA_EARLY_STOP_REASON_DATA_READ_INLINE_IDENTITY_MISMATCH
            } else {
                GET_METADATA_EARLY_STOP_REASON_DATA_READ_INLINE_GEOMETRY
            });
        }
        // Identity matches all geometry fields other than the checked shard index.
        if !geometry_validated {
            if !file_info.has_valid_erasure_geometry() {
                return Err(GET_METADATA_EARLY_STOP_REASON_DATA_READ_INLINE_GEOMETRY);
            }
            geometry_validated = true;
        }
        if file_info.data.as_ref().is_none_or(|data| data.is_empty()) {
            return Err(GET_METADATA_EARLY_STOP_REASON_DATA_READ_INLINE_MISSING_PAYLOAD);
        }

        data_files[block_index - 1] = Some(file_info);
    }

    data_files
        .into_iter()
        .collect::<Option<InlineDataShardFiles<'_>>>()
        .ok_or(GET_METADATA_EARLY_STOP_REASON_DATA_READ_INLINE_MISSING_SHARD)
}

type DeleteLockFailures = HashMap<Arc<str>, HashMap<Arc<str>, String>>;

impl SetDisks {
    async fn acquire_dist_delete_object_locks_batch(
        &self,
        batch: &rustfs_lock::BatchLockRequest,
    ) -> (DeleteLockFailures, HashSet<Arc<str>>, Vec<Vec<rustfs_lock::LockId>>) {
        let requests: Vec<rustfs_lock::LockRequest> = batch
            .requests
            .iter()
            .map(|req| {
                rustfs_lock::LockRequest::new(req.key.clone(), rustfs_lock::LockType::Exclusive, self.locker_owner.clone())
                    .with_acquire_timeout(get_lock_acquire_timeout())
                    .with_ttl(rustfs_lock::fast_lock::DEFAULT_LOCK_TIMEOUT)
            })
            .collect();
        let requests = Arc::new(requests);

        let write_quorum = if self.lockers.len() > 1 {
            (self.lockers.len() / 2) + 1
        } else {
            1
        };

        let mut lock_ids_by_object: Vec<Vec<(usize, rustfs_lock::LockId)>> = vec![Vec::new(); requests.len()];
        let mut errors_by_object: Vec<Option<String>> = vec![None; requests.len()];
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        enum ObjectLockResolution {
            Pending,
            Succeeded,
            Failed,
        }

        let mut resolution_by_object = vec![ObjectLockResolution::Pending; requests.len()];
        let mut pending_clients = self.lockers.len();
        let mut unresolved_objects = requests.len();
        let mut cleanup_lock_ids_by_client = vec![Vec::new(); self.lockers.len()];

        let mut pending = tokio::task::JoinSet::new();
        for (client_idx, client) in self.lockers.iter().cloned().enumerate() {
            let requests = Arc::clone(&requests);
            pending.spawn(async move { (client_idx, client.acquire_locks_batch(&requests).await) });
        }

        while unresolved_objects > 0 {
            let Some(join_result) = pending.join_next().await else {
                break;
            };
            pending_clients = pending_clients.saturating_sub(1);

            match join_result {
                Ok((client_idx, Ok(responses))) => {
                    let mut responses = responses.into_iter();
                    for (req_idx, request) in requests.iter().enumerate() {
                        let response = responses.next();
                        match resolution_by_object[req_idx] {
                            ObjectLockResolution::Pending => match response {
                                Some(response) if response.success => {
                                    let lock_id = response
                                        .lock_info
                                        .map(|lock_info| lock_info.id)
                                        .unwrap_or_else(|| request.lock_id.clone());
                                    lock_ids_by_object[req_idx].push((client_idx, lock_id));
                                }
                                Some(response) => {
                                    if errors_by_object[req_idx].is_none() {
                                        errors_by_object[req_idx] = Some(
                                            response
                                                .error
                                                .unwrap_or_else(|| "distributed lock acquisition failed".to_string()),
                                        );
                                    }
                                }
                                None => {
                                    if errors_by_object[req_idx].is_none() {
                                        errors_by_object[req_idx] =
                                            Some(format!("client {client_idx} returned incomplete batch lock response"));
                                    }
                                }
                            },
                            ObjectLockResolution::Succeeded | ObjectLockResolution::Failed => {
                                if let Some(response) = response
                                    && response.success
                                {
                                    let lock_id = response
                                        .lock_info
                                        .map(|lock_info| lock_info.id)
                                        .unwrap_or_else(|| request.lock_id.clone());
                                    cleanup_lock_ids_by_client[client_idx].push(lock_id);
                                }
                            }
                        }
                    }
                }
                Ok((client_idx, Err(err))) => {
                    for (req_idx, error) in errors_by_object.iter_mut().enumerate().take(requests.len()) {
                        if resolution_by_object[req_idx] == ObjectLockResolution::Pending && error.is_none() {
                            *error = Some(format!("client {client_idx} batch lock request failed: {err}"));
                        }
                    }
                }
                Err(err) => {
                    for (req_idx, error) in errors_by_object.iter_mut().enumerate().take(requests.len()) {
                        if resolution_by_object[req_idx] == ObjectLockResolution::Pending && error.is_none() {
                            *error = Some(format!("batch lock task join failed: {err}"));
                        }
                    }
                }
            }

            for req_idx in 0..requests.len() {
                if resolution_by_object[req_idx] != ObjectLockResolution::Pending {
                    continue;
                }

                let success_count = lock_ids_by_object[req_idx].len();
                if success_count >= write_quorum {
                    resolution_by_object[req_idx] = ObjectLockResolution::Succeeded;
                    unresolved_objects -= 1;
                } else if success_count + pending_clients < write_quorum {
                    resolution_by_object[req_idx] = ObjectLockResolution::Failed;
                    unresolved_objects -= 1;
                }
            }
        }

        if issue3031_diag_enabled() {
            let succeeded_count = resolution_by_object
                .iter()
                .filter(|resolution| matches!(resolution, ObjectLockResolution::Succeeded))
                .count();
            let failed_count = resolution_by_object
                .iter()
                .filter(|resolution| matches!(resolution, ObjectLockResolution::Failed))
                .count();
            let pending_count = resolution_by_object
                .iter()
                .filter(|resolution| matches!(resolution, ObjectLockResolution::Pending))
                .count();
            warn!(
                target: "rustfs_ecstore::set_disk",
                request_count = requests.len(),
                locker_count = self.lockers.len(),
                write_quorum,
                succeeded_count,
                failed_count,
                pending_count,
                pending_clients,
                errors_by_object = ?errors_by_object,
                "issue3031_delete_objects_dist_batch_lock_summary"
            );
        }

        if !pending.is_empty() {
            let cleanup_requests = Arc::clone(&requests);
            let lockers = self.lockers.clone();
            let handle = tokio::spawn(
                async move {
                    let mut late_lock_ids_by_client = vec![Vec::new(); lockers.len()];
                    let mut pending = pending;
                    while let Some(join_result) = pending.join_next().await {
                        match join_result {
                            Ok((client_idx, Ok(responses))) => {
                                for (request, response) in cleanup_requests.iter().zip(responses) {
                                    if response.success {
                                        let lock_id = response
                                            .lock_info
                                            .map(|lock_info| lock_info.id)
                                            .unwrap_or_else(|| request.lock_id.clone());
                                        if let Some(client_locks) = late_lock_ids_by_client.get_mut(client_idx) {
                                            client_locks.push(lock_id);
                                        }
                                    }
                                }
                            }
                            Ok((_client_idx, Err(err))) => {
                                warn!("late distributed delete lock batch request failed: {}", err);
                            }
                            Err(err) => {
                                warn!("late distributed delete lock batch task join failed: {}", err);
                            }
                        }
                    }

                    join_all(lockers.into_iter().zip(late_lock_ids_by_client).enumerate().filter_map(
                        |(client_idx, (client, lock_ids))| {
                            if lock_ids.is_empty() {
                                None
                            } else {
                                Some(async move {
                                    if let Err(err) = client.release_locks_batch(&lock_ids).await {
                                        warn!(
                                            client_idx,
                                            lock_count = lock_ids.len(),
                                            "failed to cleanup late distributed delete locks in batch: {}",
                                            err
                                        );
                                    }
                                })
                            }
                        },
                    ))
                    .await;
                }
                .instrument(tracing::Span::current()),
            );
            drop(handle);
        }

        let mut failed_map = DeleteLockFailures::new();
        let mut locked_objects = HashSet::new();
        let mut held_lock_ids_by_client = vec![Vec::new(); self.lockers.len()];
        let mut rollback_lock_ids_by_client = vec![Vec::new(); self.lockers.len()];

        for (req_idx, req) in batch.requests.iter().enumerate() {
            let success_count = lock_ids_by_object[req_idx].len();
            match resolution_by_object[req_idx] {
                ObjectLockResolution::Succeeded => {
                    for (client_idx, lock_id) in lock_ids_by_object[req_idx].drain(..) {
                        held_lock_ids_by_client[client_idx].push(lock_id);
                    }
                    locked_objects.insert(Arc::clone(&req.key.object));
                }
                ObjectLockResolution::Pending | ObjectLockResolution::Failed => {
                    for (client_idx, lock_id) in lock_ids_by_object[req_idx].drain(..) {
                        rollback_lock_ids_by_client[client_idx].push(lock_id);
                    }
                    failed_map.entry(Arc::clone(&req.key.bucket)).or_default().insert(
                        Arc::clone(&req.key.object),
                        errors_by_object[req_idx].take().unwrap_or_else(|| {
                            format!("failed to acquire distributed delete lock quorum: {success_count}/{write_quorum}")
                        }),
                    );
                }
            }
        }

        for (client_idx, cleanup_ids) in cleanup_lock_ids_by_client.into_iter().enumerate() {
            rollback_lock_ids_by_client[client_idx].extend(cleanup_ids);
        }

        self.release_dist_delete_object_locks_batch(rollback_lock_ids_by_client).await;

        (failed_map, locked_objects, held_lock_ids_by_client)
    }

    async fn release_dist_delete_object_locks_batch(&self, lock_ids_by_client: Vec<Vec<rustfs_lock::LockId>>) {
        join_all(self.lockers.iter().cloned().zip(lock_ids_by_client).enumerate().filter_map(
            |(client_idx, (client, lock_ids))| {
                if lock_ids.is_empty() {
                    None
                } else {
                    Some(async move {
                        if let Err(err) = client.release_locks_batch(&lock_ids).await {
                            warn!(
                                client_idx,
                                lock_count = lock_ids.len(),
                                "failed to release distributed delete locks in batch: {}",
                                err
                            );
                        }
                    })
                }
            },
        ))
        .await;
    }
}

impl SetDisks {
    pub(crate) async fn storage_info_snapshot(&self) -> rustfs_madmin::StorageInfo {
        let disks = self.get_disks_internal().await;

        get_storage_info(&disks, &self.set_endpoints, true).await
    }

    pub(crate) async fn local_storage_info_snapshot(&self, include_metrics: bool) -> rustfs_madmin::StorageInfo {
        let disks = self.get_disks_internal().await;

        let mut local_disks: Vec<Option<DiskStore>> = Vec::new();
        let mut local_endpoints = Vec::new();

        for (i, ep) in self.set_endpoints.iter().enumerate() {
            if ep.is_local {
                local_disks.push(disks[i].clone());
                local_endpoints.push(ep.clone());
            }
        }

        get_storage_info(&local_disks, &local_endpoints, include_metrics).await
    }

    pub(crate) async fn disk_inventory(&self) -> Vec<Option<DiskStore>> {
        self.get_disks_internal().await
    }
}

async fn check_object_lock_retention_update(
    ctx: &InstanceContext,
    bucket: &str,
    object: &str,
    obj_info: &ObjectInfo,
    opts: &ObjectOptions,
) -> Result<()> {
    let Some(retention) = &opts.object_lock_retention else {
        return Ok(());
    };

    let new_mode = retention
        .mode
        .as_deref()
        .and_then(crate::bucket::object_lock::types::RetentionMode::parse_exact);
    let blocked = match opts.object_lock_config_snapshot.as_deref() {
        Some(snapshot) => check_retention_for_modification(
            snapshot.state(),
            obj_info,
            new_mode,
            retention.retain_until,
            retention.bypass_governance,
        )?
        .is_some(),
        None => {
            let state = metadata_sys::get_object_lock_config_state_in(ctx, bucket).await?;
            check_retention_for_modification(&state, obj_info, new_mode, retention.retain_until, retention.bypass_governance)?
                .is_some()
        }
    };
    if blocked {
        return Err(StorageError::PrefixAccessDenied(bucket.to_string(), object.to_string()));
    }

    Ok(())
}

/// Whether the batch-delete path must stat each object under the held lock to
/// run [`check_object_lock_delete`] (the #4297 protection).
///
/// Under S3 semantics retention/legal-hold metadata can only be written to
/// buckets created with Object Lock enabled (`validate_bucket_object_lock_enabled`
/// guards every write surface), and default retention only exists with a bucket
/// lock configuration, so for buckets without Object Lock the per-object stat in
/// `delete_objects` has no consumer and can be skipped (backlog#929 / HP-8).
///
/// Fail closed: when bucket metadata cannot be resolved the check stays on, so
/// object-lock protection is never skipped because of a metadata lookup miss.
#[allow(dead_code, reason = "asserted by this file's tests (backlog#1823)")]
pub(crate) fn object_lock_delete_check_required(bucket_meta: Option<&crate::bucket::metadata::BucketMetadata>) -> bool {
    bucket_meta.is_none_or(|meta| meta.object_lock_checks_required())
}

fn restore_expiry_snapshot_matches(obj_info: &ObjectInfo, opts: &ObjectOptions) -> bool {
    let expected = &opts.transition;
    expected.expire_restored
        && expected.status == TRANSITION_COMPLETE
        && obj_info.transitioned_object.status == TRANSITION_COMPLETE
        && !obj_info.transitioned_object.name.is_empty()
        && !obj_info.transitioned_object.tier.is_empty()
        && expected.tier == obj_info.transitioned_object.tier
        && expected.expected_remote_name == obj_info.transitioned_object.name
        && expected.expected_remote_version_id == obj_info.transitioned_object.version_id
        && !expected.etag.is_empty()
        && obj_info.etag.as_deref() == Some(expected.etag.as_str())
        && expected.expected_data_dir.is_some()
        && expected.expected_data_dir == obj_info.data_dir
        && obj_info.restore_expires == Some(expected.restore_expiry)
        && !obj_info.restore_ongoing
        // Deliberately no `restore_expiry <= now` clause. Whether the restored
        // copy is due to expire is the ILM evaluator's decision, already made
        // when it emitted DeleteRestoredAction; re-deriving it here only adds a
        // way for a legitimate action to be rejected. The stale-event risk it
        // looks like it covers is already covered above: a re-restore rewrites
        // `restore_expires`, so a replayed event fails the equality check.
        && match obj_info.version_id {
            Some(version_id) => opts.version_id.as_deref().and_then(|value| Uuid::parse_str(value).ok()) == Some(version_id),
            None => opts.version_id.is_none(),
        }
}

async fn check_object_lock_delete(
    ctx: &InstanceContext,
    bucket: &str,
    object: &str,
    obj_info: &ObjectInfo,
    opts: &ObjectOptions,
) -> Result<()> {
    if crate::bucket::utils::is_meta_bucketname(bucket) {
        return Ok(());
    }
    if opts.transition.expire_restored {
        return restore_expiry_snapshot_matches(obj_info, opts)
            .then_some(())
            .ok_or(StorageError::PreconditionFailed);
    }
    if set_disk_delete_creates_delete_marker(opts) {
        return Ok(());
    }

    // The serving layer decides GOVERNANCE bypass for both explicit bypass
    // headers and replicated version purges (#6850) after authorizing the
    // caller for `s3:BypassGovernanceRetention`. `replication_request` alone
    // does not confer bypass; COMPLIANCE and legal hold always block below.
    let bypass_governance = opts
        .object_lock_delete
        .as_ref()
        .is_some_and(|delete_opts| delete_opts.bypass_governance);
    let blocked = match opts.object_lock_config_snapshot.as_deref() {
        Some(snapshot) => check_object_lock_for_deletion_with_state(snapshot.state(), obj_info, bypass_governance)?.is_some(),
        None => {
            let state = metadata_sys::get_object_lock_config_state_in(ctx, bucket).await?;
            check_object_lock_for_deletion_with_state(&state, obj_info, bypass_governance)?.is_some()
        }
    };
    if blocked {
        return Err(StorageError::PrefixAccessDenied(bucket.to_string(), object.to_string()));
    }

    Ok(())
}

fn ensure_delete_commit_locks_held(
    lock_guard: Option<&ObjectLockDiagGuard>,
    bucket: &str,
    object: &str,
    opts: &ObjectOptions,
) -> Result<()> {
    if lock_guard.is_some_and(ObjectLockDiagGuard::is_lock_lost)
        || opts
            .namespace_lock_fence
            .as_ref()
            .is_some_and(NamespaceLockFence::is_lock_lost)
        || opts
            .bucket_lifecycle_lock_fence
            .as_ref()
            .is_some_and(NamespaceLockFence::is_lock_lost)
    {
        return Err(StorageError::NamespaceLockQuorumUnavailable {
            mode: "delete_object_commit",
            bucket: bucket.to_string(),
            object: object.to_string(),
            required: 1,
            achieved: 0,
        });
    }

    Ok(())
}

fn set_disk_delete_creates_delete_marker(opts: &ObjectOptions) -> bool {
    opts.version_id.is_none() && opts.versioned && !opts.version_suspended
}

fn should_preserve_delete_replication_state(opts: &ObjectOptions) -> bool {
    opts.delete_replication.as_ref().is_some_and(|state| {
        state.replica_status == ReplicationStatusType::Replica
            || (!state.replicate_decision_str.is_empty()
                && (!state.composite_replication_status().is_empty() || !state.composite_version_purge_status().is_empty()))
    }) || opts.version_purge_status() == VersionPurgeStatusType::Complete
}

fn should_force_delete_marker_for_missing_version(opts: &ObjectOptions) -> bool {
    opts.delete_marker || ((opts.versioned || opts.version_suspended) && opts.version_id.is_none() && !opts.data_movement)
}

fn republishes_data_movement_delete_marker(opts: &ObjectOptions, goi: &ObjectInfo, version_found: bool) -> bool {
    opts.data_movement
        && opts.delete_marker
        && version_found
        && goi.delete_marker
        && opts.version_purge_status().is_empty()
        && goi.version_purge_status.is_empty()
        && opts.version_id.as_deref().and_then(|id| Uuid::parse_str(id).ok()) == Some(goi.version_id.unwrap_or_else(Uuid::nil))
}

/// Whether an authorized replication DELETE re-delivers the creation of a
/// delete marker this set already holds.
///
/// The source's S3 client re-sends a marker-creation DELETE when its response
/// is lost after the target committed it. Resolved like a replica marker
/// purge, the retry removes the marker it just created: the same request
/// alternately creates and removes it, and the key stays readable here after
/// it was deleted on the source.
///
/// Limited to `replica_delete_marker_create`, the one request shape that is
/// only ever a creation. A null marker and a marker that is being purged
/// locally keep their existing handling.
fn redelivers_replica_delete_marker_create(opts: &ObjectOptions, goi: &ObjectInfo, version_found: bool) -> bool {
    opts.replica_delete_marker_create
        && opts.delete_marker
        && !opts.data_movement
        && version_found
        && goi.delete_marker
        && opts.delete_marker_replication_status() == ReplicationStatusType::Replica
        && opts.version_purge_status().is_empty()
        && goi.version_purge_status.is_empty()
        && opts
            .version_id
            .as_deref()
            .and_then(|id| Uuid::parse_str(id).ok())
            .is_some_and(|id| !id.is_nil() && goi.version_id == Some(id))
}

/// Whether a plain client delete addressed to an explicit version removed an
/// existing delete marker, so the response must carry delete-marker semantics
/// (`x-amz-delete-marker: true` / `DeleteMarker` in `DeleteObjects` entries).
///
/// This is a response-side classification only. It must never feed the
/// storage write shape: a delete request marked `deleted` with the null
/// identity makes `FileMeta::delete_version` re-create the marker it just
/// removed (that is the suspended-bucket "delete mints a marker" write
/// path), which is why `resolve_delete_version_state` cannot simply report
/// `delete_marker` for suspended buckets (issue #6745).
///
/// Purge/replica replication shapes are excluded, mirroring the clauses in
/// `resolve_delete_version_state` that clear `delete_marker` for them.
fn explicit_delete_removed_marker(opts: &ObjectOptions, goi: &ObjectInfo, version_found: bool) -> bool {
    opts.version_id.is_some()
        && !republishes_data_movement_delete_marker(opts, goi, version_found)
        && version_found
        && goi.delete_marker
        && goi.version_purge_status.is_empty()
        && opts.version_purge_status().is_empty()
        && opts.delete_marker_replication_status().is_empty()
}

fn resolve_delete_version_state(opts: &ObjectOptions, goi: &ObjectInfo, version_found: bool) -> (bool, bool) {
    if republishes_data_movement_delete_marker(opts, goi, version_found) {
        return (true, true);
    }
    // Republish in place: the marker and its other replication metadata stay,
    // and a drive that missed a first delivery that reached quorum receives
    // the marker.
    if redelivers_replica_delete_marker_create(opts, goi, version_found) {
        return (true, true);
    }
    let mut mark_delete = goi.version_id.is_some() || ((opts.versioned || opts.version_suspended) && opts.version_id.is_none());
    let mut delete_marker = opts.versioned;

    if opts.version_id.is_some() {
        // Decommission/rebalance may recreate a delete marker on a new pool before that
        // exact version exists there, so we must still treat it as a mark-delete write.
        let data_movement_missing_delete_marker = opts.data_movement && opts.delete_marker && !version_found;
        if data_movement_missing_delete_marker {
            mark_delete = true;
            delete_marker = true;
        }

        let delete_marker_version_purge = version_found && goi.delete_marker && !opts.version_purge_status().is_empty();

        if version_found && opts.delete_marker_replication_status() == ReplicationStatusType::Replica {
            mark_delete = false;
        }

        if !data_movement_missing_delete_marker
            && opts.version_purge_status().is_empty()
            && opts.delete_marker_replication_status().is_empty()
        {
            mark_delete = false;
        }

        if opts.version_purge_status() == VersionPurgeStatusType::Complete {
            mark_delete = false;
        }

        let replica_delete_marker_version_purge =
            version_found && goi.delete_marker && opts.delete_marker_replication_status() == ReplicationStatusType::Replica;

        if delete_marker_version_purge {
            mark_delete = false;
        }

        if !version_found && !opts.delete_marker && opts.delete_marker_replication_status() == ReplicationStatusType::Replica {
            delete_marker = false;
        }

        if version_found
            && (!goi.version_purge_status.is_empty()
                || !goi.delete_marker
                || replica_delete_marker_version_purge
                || delete_marker_version_purge)
        {
            delete_marker = false;
        }
    }

    (mark_delete, delete_marker)
}

impl SetDisks {
    pub(crate) async fn verify_data_movement_delete_marker_write_quorum(
        &self,
        bucket: &str,
        object: &str,
        version_id: &str,
    ) -> Result<()> {
        let requested_version = Uuid::parse_str(version_id)?;
        let disks = self.disk_inventory().await;
        let (metadata, errors) = Self::read_all_fileinfo(&disks, "", bucket, object, version_id, false, false, false).await?;
        // Match delete_object_version_with_purge, independently of data parity or online inventory size.
        let quorum = self.set_drive_count / 2 + 1;
        let (_, marker) = Self::select_valid_fileinfo(&disks, &metadata, &errors, quorum)
            .map_err(|error| to_object_err(error.into(), vec![bucket, object, version_id]))?;
        if !marker.deleted || marker.tier_free_version() || marker.version_id.unwrap_or_else(Uuid::nil) != requested_version {
            return Err(Error::DataMovementOverwriteErr(
                bucket.to_owned(),
                object.to_owned(),
                version_id.to_owned(),
            ));
        }
        Ok(())
    }

    /// Whether any drive holds `version_id` of the key, including a copy on
    /// fewer drives than read quorum that object reads report as absent.
    pub(crate) async fn holds_version_on_any_drive(&self, bucket: &str, object: &str, version_id: Uuid) -> bool {
        let disks = self.disk_inventory().await;
        let (copies, _) = Self::read_all_raw_file_info(&disks, bucket, object, false).await;
        copies
            .iter()
            .flatten()
            .any(|copy| FileMeta::load(&copy.buf).is_ok_and(|meta| meta.find_version(Some(version_id)).is_ok()))
    }

    /// Whether a write quorum of this set's drives hold `version_id` of the
    /// key as the committed copy in `data_dir`. An object read answers from
    /// read quorum, which on a data = parity set is one drive loss away from
    /// unreadable; a data-movement caller that removes the source on this
    /// answer needs the drives a new copy would have been written to. Every
    /// drive is asked in one fanout, and a drive counts only for the shard
    /// its own slot is assigned.
    pub(crate) async fn holds_version_on_write_quorum(
        &self,
        bucket: &str,
        object: &str,
        version_id: Uuid,
        data_dir: Option<Uuid>,
    ) -> Result<bool> {
        let disks = self.disk_inventory().await;
        let (copies, _) =
            Self::read_all_fileinfo(&disks, "", bucket, object, &version_id.to_string(), false, false, false).await?;
        let mut holders: HashMap<[u8; 32], (usize, usize)> = HashMap::new();
        for (slot, copy) in copies.iter().enumerate() {
            if !file_info_is_valid_for_metadata(copy)
                || copy.deleted
                || copy.version_id.unwrap_or_else(Uuid::nil) != version_id
                || copy.data_dir != data_dir
                || !copy.has_valid_erasure_geometry()
                || copy.erasure.distribution.len() != copies.len()
                || copy.erasure.distribution.get(slot) != Some(&copy.erasure.index)
            {
                continue;
            }
            let required = copy.write_quorum(self.default_write_quorum());
            holders.entry(Self::file_info_quorum_hash(copy)).or_insert((0, required)).0 += 1;
        }
        Ok(holders.into_values().any(|(drives, required)| drives >= required))
    }

    /// Publish an internal tier free-version record without changing its
    /// delete-marker shape or remote-tier identity. The caller holds the
    /// source and target object locks; a write quorum is required before the
    /// source cleanup may remove the original record.
    #[tracing::instrument(level = "trace", skip(self, fi, opts))]
    pub(crate) async fn decommission_tier_free_version(
        &self,
        bucket: &str,
        object: &str,
        fi: &FileInfo,
        opts: &ObjectOptions,
    ) -> Result<()> {
        if !fi.deleted || !fi.tier_free_version() {
            return Err(Error::other("decommission tier free-version write requires a free version record"));
        }
        ensure_decommission_tier_free_version_commit_fence(bucket, object, opts)?;

        let write_quorum = self.default_write_quorum();
        if self
            .count_decommission_tier_free_version_equivalents(bucket, object, fi)
            .await?
            >= write_quorum
        {
            ensure_decommission_tier_free_version_commit_fence(bucket, object, opts)?;
            return Ok(());
        }
        ensure_decommission_tier_free_version_commit_fence(bucket, object, opts)?;

        let disks = self.disks.read().await.clone();
        let futures = disks.into_iter().map(|disk| {
            let file_info = fi.clone();
            async move {
                if let Some(disk) = disk {
                    disk.write_metadata("", bucket, object, file_info).await
                } else {
                    Err(DiskError::DiskNotFound)
                }
            }
        });

        let mut errs = Vec::new();
        for result in join_all(futures).await {
            match result {
                Ok(_) => errs.push(None),
                Err(err) => errs.push(Some(err)),
            }
        }

        ensure_decommission_tier_free_version_commit_fence(bucket, object, opts)?;

        resolve_tiered_decommission_write_quorum_result(&errs, write_quorum, bucket, object)
    }

    async fn count_decommission_tier_free_version_equivalents(&self, bucket: &str, object: &str, fi: &FileInfo) -> Result<usize> {
        // The caller holds the source and target object locks. Inspect every
        // target disk before an idempotent return or metadata fan-out so a
        // sub-quorum conflict cannot be hidden by a successful quorum.
        let disks = self.disks.read().await.clone();
        let preflight = disks.iter().map(|disk| async {
            match disk {
                Some(disk) => inspect_decommission_tier_free_version_target(disk, bucket, object, fi).await,
                None => Ok(false),
            }
        });
        let mut equivalent = 0;
        for result in join_all(preflight).await {
            if result? {
                equivalent += 1;
            }
        }
        Ok(equivalent)
    }

    pub(crate) async fn has_decommission_tier_free_version_write_quorum(
        &self,
        bucket: &str,
        object: &str,
        fi: &FileInfo,
        opts: &ObjectOptions,
    ) -> Result<bool> {
        ensure_decommission_tier_free_version_commit_fence(bucket, object, opts)?;
        let equivalent = self
            .count_decommission_tier_free_version_equivalents(bucket, object, fi)
            .await?;
        ensure_decommission_tier_free_version_commit_fence(bucket, object, opts)?;
        Ok(equivalent >= self.default_write_quorum())
    }

    #[tracing::instrument(level = "trace", skip(self, fi, opts))]
    pub(crate) async fn decommission_tiered_object(
        &self,
        bucket: &str,
        object: &str,
        fi: &FileInfo,
        opts: &ObjectOptions,
    ) -> Result<()> {
        let storage_class_config = self.storage_class_config_snapshot();
        let bucket_lifecycle_guard = if let Some(expected_incarnation_id) = opts.expected_bucket_incarnation_id
            && opts.bucket_lifecycle_lock_fence.is_none()
            && !crate::bucket::utils::is_meta_bucketname(bucket)
        {
            Some(
                metadata_sys::object_store_in(&self.ctx)
                    .await?
                    .acquire_bucket_incarnation_fence(bucket, expected_incarnation_id)
                    .await?,
            )
        } else {
            None
        };
        let _lock_guard = if !opts.no_lock {
            Some(
                self.new_ns_lock(bucket, object)
                    .await?
                    .get_write_lock(get_lock_acquire_timeout())
                    .await
                    .map_err(|e| self.map_namespace_lock_error(bucket, object, "write", e))?,
            )
        } else {
            None
        };

        if opts.http_preconditions.is_some()
            && let Some(err) = self.check_write_precondition(bucket, object, opts).await
        {
            return Err(err);
        }

        let disks = self.disks.read().await.clone();
        let storage_class = opts.user_defined.get(metadata_keys::STORAGE_CLASS).map(String::as_str);
        let layout = resolve_write_layout(
            &storage_class_config,
            self.pool_index,
            disks.len(),
            self.default_parity_count,
            storage_class,
            opts.max_parity,
        )?;
        let fi = build_tiered_decommission_file_info(bucket, object, fi, layout);
        let write_quorum = layout.write_quorum;
        #[cfg(test)]
        Self::pause_tiered_metadata_commit(bucket, object).await;
        if _lock_guard.as_ref().is_some_and(|guard| guard.is_lock_lost())
            || opts
                .namespace_lock_fence
                .as_ref()
                .is_some_and(NamespaceLockFence::is_lock_lost)
            || opts
                .bucket_lifecycle_lock_fence
                .as_ref()
                .is_some_and(NamespaceLockFence::is_lock_lost)
            || bucket_lifecycle_guard.as_ref().is_some_and(|guard| guard.is_lock_lost())
        {
            return Err(StorageError::NamespaceLockQuorumUnavailable {
                mode: "decommission_tiered_object_commit",
                bucket: bucket.to_string(),
                object: object.to_string(),
                required: 1,
                achieved: 0,
            });
        }
        // Rebuilt tiered metadata starts with index zero, but shuffling validates
        // each source slot before assigning the shuffled index below.
        let parts_metadata: Vec<FileInfo> = (0..disks.len())
            .map(|disk_index| {
                let mut part = fi.clone();
                part.erasure.index = fi.erasure.distribution[disk_index];
                part
            })
            .collect();
        let (shuffle_disks, parts_metadata) = Self::shuffle_disks_and_parts_metadata(&disks, &parts_metadata, &fi);

        let mut errs = Vec::with_capacity(shuffle_disks.len());
        let mut futures = Vec::with_capacity(shuffle_disks.len());
        for (index, disk) in shuffle_disks.iter().enumerate() {
            let mut file_info = parts_metadata[index].clone();
            file_info.erasure.index = index + 1;
            futures.push(async move {
                if let Some(disk) = disk {
                    disk.write_metadata("", bucket, object, file_info).await
                } else {
                    Err(DiskError::DiskNotFound)
                }
            });
        }

        for result in join_all(futures).await {
            match result {
                Ok(_) => errs.push(None),
                Err(err) => errs.push(Some(err)),
            }
        }

        resolve_tiered_decommission_write_quorum_result(&errs, write_quorum, bucket, object)
    }
}

#[cfg(test)]
struct TieredMetadataCommitBarrierState {
    bucket: String,
    object: String,
    arrived: tokio::sync::Notify,
    release: tokio::sync::Notify,
}

#[cfg(test)]
pub(crate) struct TieredMetadataCommitBarrier {
    state: Arc<TieredMetadataCommitBarrierState>,
}

#[cfg(test)]
static TIERED_METADATA_COMMIT_BARRIER: std::sync::OnceLock<std::sync::Mutex<Option<Arc<TieredMetadataCommitBarrierState>>>> =
    std::sync::OnceLock::new();

#[cfg(test)]
impl TieredMetadataCommitBarrier {
    pub(crate) fn install(bucket: &str, object: &str) -> Self {
        let state = Arc::new(TieredMetadataCommitBarrierState {
            bucket: bucket.to_string(),
            object: object.to_string(),
            arrived: tokio::sync::Notify::new(),
            release: tokio::sync::Notify::new(),
        });
        let mut slot = TIERED_METADATA_COMMIT_BARRIER
            .get_or_init(|| std::sync::Mutex::new(None))
            .lock()
            .expect("tiered metadata commit barrier should not be poisoned");
        assert!(slot.is_none(), "tiered metadata commit barrier must be unique");
        *slot = Some(Arc::clone(&state));
        Self { state }
    }

    pub(crate) async fn wait_until_paused(&self) {
        tokio::time::timeout(Duration::from_secs(30), self.state.arrived.notified())
            .await
            .expect("tiered metadata write should reach its deterministic commit barrier");
    }

    pub(crate) fn release(&self) {
        self.state.release.notify_one();
    }
}

#[cfg(test)]
impl Drop for TieredMetadataCommitBarrier {
    fn drop(&mut self) {
        self.state.release.notify_one();
        let mut slot = TIERED_METADATA_COMMIT_BARRIER
            .get_or_init(|| std::sync::Mutex::new(None))
            .lock()
            .expect("tiered metadata commit barrier should not be poisoned");
        if slot.as_ref().is_some_and(|state| Arc::ptr_eq(state, &self.state)) {
            *slot = None;
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
struct ObjProps {
    successor_mod_time: Option<OffsetDateTime>,
    num_versions: usize,
}

impl Hash for ObjProps {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.successor_mod_time.hash(state);
        self.num_versions.hash(state);
    }
}

fn is_object_dangling(
    meta_arr: &[FileInfo],
    errs: &[Option<DiskError>],
    data_errs_by_part: &HashMap<usize, Vec<usize>>,
) -> (FileInfo, bool) {
    let (not_found_meta_errs, non_actionable_meta_errs) = dangling_meta_errs_count(errs);

    let (mut not_found_parts_errs, mut non_actionable_parts_errs) = (0, 0);

    data_errs_by_part.iter().for_each(|(_, v)| {
        let (nf, na) = dangling_part_errs_count(v);
        if nf > not_found_parts_errs {
            (not_found_parts_errs, non_actionable_parts_errs) = (nf, na);
        }
    });

    let mut valid_meta = FileInfo::default();

    for fi in meta_arr.iter() {
        if file_info_is_valid_for_metadata(fi) {
            valid_meta = fi.clone();
            break;
        }
    }

    if !file_info_is_valid_for_metadata(&valid_meta) {
        let data_blocks = meta_arr.len().div_ceil(2);
        if not_found_parts_errs > data_blocks {
            return (valid_meta, true);
        }

        return (valid_meta, false);
    }

    if non_actionable_meta_errs > 0 || non_actionable_parts_errs > 0 {
        return (valid_meta, false);
    }

    if valid_meta.is_canonical_delete_marker() {
        let data_blocks = errs.len().div_ceil(2);
        return (valid_meta, not_found_meta_errs > data_blocks);
    }

    if not_found_meta_errs > 0 && not_found_meta_errs > valid_meta.erasure.parity_blocks {
        return (valid_meta, true);
    }

    if !valid_meta.is_remote() && not_found_parts_errs > 0 && not_found_parts_errs > valid_meta.erasure.parity_blocks {
        return (valid_meta, true);
    }

    (valid_meta, false)
}

fn dangling_meta_errs_count(cerrs: &[Option<DiskError>]) -> (usize, usize) {
    let (mut not_found_count, mut non_actionable_count) = (0, 0);
    cerrs.iter().for_each(|err| {
        if let Some(err) = err {
            if err == &DiskError::FileNotFound || err == &DiskError::FileVersionNotFound {
                not_found_count += 1;
            } else {
                non_actionable_count += 1;
            }
        }
    });

    (not_found_count, non_actionable_count)
}

fn dangling_part_errs_count(results: &[usize]) -> (usize, usize) {
    let (mut not_found_count, mut non_actionable_count) = (0, 0);
    results.iter().for_each(|result| {
        if *result == CHECK_PART_SUCCESS {
            // skip
        } else if *result == CHECK_PART_FILE_NOT_FOUND {
            not_found_count += 1;
        } else {
            non_actionable_count += 1;
        }
    });

    (not_found_count, non_actionable_count)
}

fn is_object_dir_dangling(errs: &[Option<DiskError>]) -> bool {
    let mut found = 0;
    let mut not_found = 0;
    let mut found_not_empty = 0;
    let mut other_found = 0;
    errs.iter().for_each(|err| {
        if err.is_none() {
            found += 1;
        } else if let Some(err) = err {
            if err == &DiskError::FileNotFound || err == &DiskError::VolumeNotFound {
                not_found += 1;
            } else if err == &DiskError::VolumeNotEmpty {
                found_not_empty += 1;
            } else {
                other_found += 1;
            }
        }
    });

    found = found + found_not_empty + other_found;
    found < not_found && found > 0
}

fn join_errs(errs: &[Option<DiskError>]) -> String {
    let errs = errs
        .iter()
        .map(|err| {
            if let Some(err) = err {
                return err.to_string();
            }
            "<nil>".to_string()
        })
        .collect::<Vec<_>>();

    errs.join(", ")
}

fn verify_inline_part_bitrot(meta: &FileInfo) -> disk::error::Result<()> {
    meta.validate_for_metadata_read()?;
    let [part] = meta.parts.as_slice() else {
        return Err(DiskError::FileCorrupt);
    };
    let data = meta.data.as_deref().ok_or(DiskError::FileCorrupt)?;
    let algo = part_checksum_algorithm(meta, part.number);
    if !matches!(algo, HashAlgorithm::HighwayHash256S | HashAlgorithm::HighwayHash256SLegacy) {
        return Err(DiskError::BitrotHashAlgoInvalid);
    }
    let shard_size = inline_erasure_shard_size(meta.erasure.block_size, meta.erasure.data_blocks, meta.uses_legacy_checksum);
    let part_size =
        inline_erasure_shard_file_size(part.size, meta.erasure.block_size, meta.erasure.data_blocks, meta.uses_legacy_checksum);
    // Validate the complete framing before visiting borrowed payloads.
    let encoded_size = part_size
        .div_ceil(shard_size)
        .checked_mul(algo.size())
        .and_then(|hash_size| part_size.checked_add(hash_size))
        .ok_or(DiskError::FileCorrupt)?;
    if encoded_size != data.len() {
        return Err(DiskError::FileCorrupt);
    }
    let stride = shard_size.checked_add(algo.size()).ok_or(DiskError::FileCorrupt)?;
    for frame in data.chunks(stride) {
        coding::verified_bitrot_frame(&algo, false, frame).map_err(|_| DiskError::FileCorrupt)?;
    }
    Ok(())
}

fn validate_deep_scan_results(results: &[usize], expected_parts: usize) -> disk::error::Result<()> {
    if results.len() != expected_parts {
        return Err(DiskError::other(format!(
            "incomplete deep scan result: expected {expected_parts} parts, received {}",
            results.len()
        )));
    }
    for (part, status) in results.iter().enumerate() {
        match *status {
            CHECK_PART_SUCCESS | CHECK_PART_FILE_NOT_FOUND | CHECK_PART_FILE_CORRUPT => {}
            CHECK_PART_DISK_NOT_FOUND => return Err(DiskError::DiskNotFound),
            crate::disk::CHECK_PART_VOLUME_NOT_FOUND => return Err(DiskError::VolumeNotFound),
            _ => {
                return Err(DiskError::other(format!(
                    "incomplete deep scan result: part {part} has unverified status {status}"
                )));
            }
        }
    }
    Ok(())
}

/// disks_with_all_partsv2 is a corrected version based on Go implementation.
/// It sets partsMetadata and onlineDisks when xl.meta is inexistant/corrupted or outdated.
/// It also checks if the status of each part (corrupted, missing, ok) in each drive.
/// Returns (availableDisks, dataErrsByDisk, dataErrsByPart).
#[allow(clippy::too_many_arguments)]
async fn disks_with_all_parts(
    online_disks: &mut [Option<DiskStore>],
    parts_metadata: &mut [FileInfo],
    errs: &[Option<DiskError>],
    latest_meta: &FileInfo,
    filter_by_etag: bool,
    bucket: &str,
    object: &str,
    scan_mode: HealScanMode,
) -> disk::error::Result<(HashMap<usize, Vec<usize>>, HashMap<usize, Vec<usize>>)> {
    let object_name = latest_meta.name.clone();

    // Initialize dataErrsByDisk and dataErrsByPart with 0 (CHECK_PART_UNKNOWN) to match Go
    let mut data_errs_by_disk: HashMap<usize, Vec<usize>> = HashMap::new();
    for i in 0..online_disks.len() {
        data_errs_by_disk.insert(i, vec![CHECK_PART_UNKNOWN; latest_meta.parts.len()]);
    }
    let mut data_errs_by_part: HashMap<usize, Vec<usize>> = HashMap::new();
    for i in 0..latest_meta.parts.len() {
        data_errs_by_part.insert(i, vec![CHECK_PART_UNKNOWN; online_disks.len()]);
    }

    // Check for inconsistent erasure distribution
    let mut inconsistent = 0;
    for (index, meta) in parts_metadata.iter().enumerate() {
        if !file_info_is_valid_for_metadata(meta) {
            // Since for majority of the cases erasure.Index matches with erasure.Distribution we can
            // consider the offline disks as consistent.
            continue;
        }
        if !meta.is_canonical_delete_marker() {
            if meta.erasure.distribution.len() != online_disks.len() {
                // Erasure distribution seems to have lesser
                // number of items than number of online disks.
                inconsistent += 1;
                continue;
            }
            if !meta.erasure.distribution.is_empty()
                && index < meta.erasure.distribution.len()
                && meta.erasure.distribution[index] != meta.erasure.index
            {
                // Mismatch indexes with distribution order
                inconsistent += 1;
            }
        }
    }

    let erasure_distribution_reliable = inconsistent <= parts_metadata.len() / 2;

    // Initialize metaErrs
    let mut meta_errs = Vec::with_capacity(errs.len());
    for _ in 0..errs.len() {
        meta_errs.push(None);
    }

    let online_disks_len = online_disks.len();

    // Process meta errors
    for (index, disk_op) in online_disks.iter_mut().enumerate() {
        if let Some(err) = &errs[index] {
            meta_errs[index] = Some(err.clone());
            continue;
        }

        if disk_op.is_none() {
            meta_errs[index] = Some(DiskError::DiskNotFound);
            continue;
        }

        let meta = &parts_metadata[index];

        let corrupted = if filter_by_etag {
            latest_meta.get_etag() != meta.get_etag()
        } else {
            !meta.mod_time.eq(&latest_meta.mod_time) || !meta.data_dir.eq(&latest_meta.data_dir)
        };

        if corrupted {
            debug!(
                event = EVENT_SET_DISK_HEAL,
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_SET_DISK,
                bucket,
                object = %object_name,
                disk_index = index,
                state = "metadata_corrupt",
                "Set disk object metadata is corrupt"
            );
            meta_errs[index] = Some(DiskError::FileCorrupt);
            parts_metadata[index] = FileInfo::default();
            *disk_op = None;

            continue;
        }

        if erasure_distribution_reliable {
            if !file_info_is_valid_for_metadata(meta) {
                debug!(
                    event = EVENT_SET_DISK_HEAL,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_SET_DISK,
                    bucket,
                    object = %object_name,
                    disk_index = index,
                    state = "metadata_invalid",
                    "Set disk object metadata is invalid"
                );
                parts_metadata[index] = FileInfo::default();
                meta_errs[index] = Some(DiskError::FileCorrupt);
                *disk_op = None;
                continue;
            }

            if !meta.is_canonical_delete_marker() && meta.erasure.distribution.len() != online_disks_len {
                // Erasure distribution is not the same as onlineDisks
                // attempt a fix if possible, assuming other entries
                // might have the right erasure distribution.
                debug!(
                    event = EVENT_SET_DISK_HEAL,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_SET_DISK,
                    bucket,
                    object = %object_name,
                    disk_index = index,
                    state = "erasure_distribution_mismatch",
                    "Set disk erasure distribution mismatched online disks"
                );
                parts_metadata[index] = FileInfo::default();
                meta_errs[index] = Some(DiskError::FileCorrupt);
                *disk_op = None;
                continue;
            }
        }
    }

    // Copy meta errors to part errors
    for (index, err) in meta_errs.iter().enumerate() {
        if err.is_some() {
            let part_err = conv_part_err_to_int(err);
            for p in 0..latest_meta.parts.len() {
                if let Some(vec) = data_errs_by_part.get_mut(&p)
                    && index < vec.len()
                {
                    vec[index] = part_err;
                }
            }
        }
    }

    if scan_mode == HealScanMode::Deep
        && !latest_meta.deleted
        && !latest_meta.is_remote()
        && latest_meta.parts.iter().any(|part| part.integrity.is_some())
    {
        crate::io_support::shard_integrity::verify_deep_parts(
            parts_metadata,
            online_disks,
            latest_meta,
            bucket,
            object,
            &mut data_errs_by_part,
        )
        .await?;
        populate_data_errs_by_disk(&mut data_errs_by_disk, &data_errs_by_part);
        return Ok((data_errs_by_disk, data_errs_by_part));
    }

    // Check data for each disk
    for (index, disk) in online_disks.iter().enumerate() {
        if meta_errs[index].is_some() {
            continue;
        }

        let disk = if let Some(disk) = disk {
            disk
        } else {
            continue;
        };

        let meta = &mut parts_metadata[index];
        if meta.is_canonical_delete_marker() || meta.is_remote() {
            continue;
        }

        // Normal scans only check presence. Deep scans must verify inline bytes
        // before deciding whether reconstruction (and its bitrot readers) is needed.
        if (meta.data.is_some() || meta.size == 0) && !meta.parts.is_empty() {
            let part_status = if scan_mode == HealScanMode::Deep && meta.data.is_some() {
                match verify_inline_part_bitrot(meta) {
                    Ok(()) => CHECK_PART_SUCCESS,
                    Err(DiskError::FileCorrupt) => CHECK_PART_FILE_CORRUPT,
                    Err(err) => return Err(err),
                }
            } else {
                CHECK_PART_SUCCESS
            };
            if let Some(vec) = data_errs_by_part.get_mut(&0)
                && index < vec.len()
            {
                vec[index] = part_status;
            }
            continue;
        }

        // Verify file or check parts
        let mut verify_resp = CheckPartsResp::default();
        let mut verify_err = None;
        meta.data_dir = latest_meta.data_dir;

        if scan_mode == HealScanMode::Deep {
            // disk has a valid xl.meta but may not have all the
            // parts. This is considered an outdated disk, since
            // it needs healing too.
            match disk.verify_file(bucket, object, meta).await {
                Ok(v) => {
                    validate_deep_scan_results(&v.results, latest_meta.parts.len())?;
                    verify_resp = v;
                }
                Err(err) => {
                    if !matches!(err, DiskError::FileNotFound | DiskError::FileVersionNotFound | DiskError::FileCorrupt) {
                        return Err(err);
                    }
                    debug!(
                        event = EVENT_SET_DISK_HEAL,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_SET_DISK,
                        bucket,
                        object = %object_name,
                        disk_index = index,
                        state = "verify_failed",
                        error = ?err,
                        "Set disk verify_file failed"
                    );
                    verify_err = Some(err);
                }
            }
        } else {
            match disk.check_parts(bucket, object, meta).await {
                Ok(v) => {
                    verify_resp = v;
                }
                Err(err) => {
                    debug!(
                        event = EVENT_SET_DISK_HEAL,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_SET_DISK,
                        bucket,
                        object = %object_name,
                        disk_index = index,
                        state = "check_parts_failed",
                        error = ?err,
                        "Set disk check_parts failed"
                    );
                    verify_err = Some(err);
                }
            }
        }

        // Update dataErrsByPart for all parts
        for p in 0..latest_meta.parts.len() {
            if let Some(vec) = data_errs_by_part.get_mut(&p)
                && index < vec.len()
            {
                if verify_err.is_some() {
                    vec[index] = conv_part_err_to_int(&verify_err.clone());
                } else {
                    // Fix: verify_resp.results length is based on meta.parts, not latest_meta.parts
                    // We need to check bounds to avoid panic
                    if p < verify_resp.results.len() {
                        vec[index] = verify_resp.results[p];
                    } else {
                        vec[index] = CHECK_PART_SUCCESS;
                    }
                }
            }
        }
    }

    if scan_mode == HealScanMode::Deep
        && !latest_meta.deleted
        && !latest_meta.is_remote()
        && latest_meta.data.is_none()
        && latest_meta.size > 0
        && latest_meta.erasure.parity_blocks > 0
        && latest_meta.parts.iter().any(|part| part.integrity.is_none())
    {
        verify_deep_unsealed_erasure_parts(parts_metadata, online_disks, latest_meta, bucket, object, &mut data_errs_by_part)
            .await?;
    }

    populate_data_errs_by_disk(&mut data_errs_by_disk, &data_errs_by_part);

    Ok((data_errs_by_disk, data_errs_by_part))
}

fn parse_plain_part_digest(etag: &str) -> Option<[u8; 16]> {
    let trimmed = etag.trim().trim_matches('"');
    if trimmed.len() != 32 || trimmed.contains('-') {
        return None;
    }
    let mut digest = [0; 16];
    hex_simd::decode(trimmed.as_bytes(), hex_simd::Out::from_slice(&mut digest)).ok()?;
    Some(digest)
}

async fn verify_deep_unsealed_erasure_parts(
    parts_metadata: &[FileInfo],
    online_disks: &[Option<DiskStore>],
    latest_meta: &FileInfo,
    bucket: &str,
    object: &str,
    data_errs_by_part: &mut HashMap<usize, Vec<usize>>,
) -> std::result::Result<(), DiskError> {
    let erasure = coding::Erasure::try_new_with_options(
        latest_meta.erasure.data_blocks,
        latest_meta.erasure.parity_blocks,
        latest_meta.erasure.block_size,
        latest_meta.uses_legacy_checksum,
    )
    .map_err(DiskError::from)?;
    let total_shards = erasure.total_shard_count();
    if latest_meta.erasure.distribution.len() != online_disks.len() || total_shards != online_disks.len() {
        return Ok(());
    }

    let frame_size = crate::object_api::persisted_ec_read_quantum(
        &latest_meta.metadata,
        erasure.block_size,
        erasure.data_shards,
        erasure.shard_size(),
    )
    .map_err(|_| DiskError::FileCorrupt)?
    .unwrap_or_else(|| erasure.shard_size());
    let read_timeout = crate::disk::disk_store::get_object_disk_read_timeout();
    let plain_untransformed =
        !latest_meta.is_compressed() && !latest_meta.metadata.keys().any(|key| is_object_encryption_marker(key));

    for (part_index, part) in latest_meta.parts.iter().enumerate() {
        if part.integrity.is_some() || part.size == 0 {
            continue;
        }
        let Some(part_status) = data_errs_by_part.get_mut(&part_index) else {
            continue;
        };
        if part_status.len() < total_shards {
            continue;
        }

        let shard_file_len = usize::try_from(erasure.shard_file_size(part.size as i64)).map_err(|_| DiskError::FileCorrupt)?;
        if shard_file_len == 0 {
            continue;
        }

        let mut coding_to_disk: Vec<Option<usize>> = vec![None; total_shards];
        for (disk_idx, &dist_entry) in latest_meta.erasure.distribution.iter().enumerate() {
            if let Some(coding_idx) = dist_entry.checked_sub(1)
                && coding_idx < total_shards
            {
                coding_to_disk[coding_idx] = Some(disk_idx);
            }
        }

        let healthy_initial = coding_to_disk
            .iter()
            .filter(|slot| {
                slot.is_some_and(|disk_idx| part_status[disk_idx] == CHECK_PART_SUCCESS && online_disks[disk_idx].is_some())
            })
            .count();
        if healthy_initial < erasure.data_shards {
            continue;
        }

        let mut readers: Vec<Option<InlineBitrotReader>> = (0..total_shards).map(|_| None).collect();
        for (coding_idx, disk_idx_opt) in coding_to_disk.iter().copied().enumerate() {
            let Some(disk_idx) = disk_idx_opt else {
                continue;
            };
            if part_status[disk_idx] != CHECK_PART_SUCCESS || online_disks[disk_idx].is_none() {
                continue;
            }
            let file = &parts_metadata[disk_idx];
            let checksum_algo = part_checksum_algorithm(file, part.number);
            let data_dir = file.data_dir.or(latest_meta.data_dir).unwrap_or_default();
            let path = format!("{object}/{data_dir}/part.{}", part.number);
            let open_res = crate::io_support::bitrot::create_bitrot_reader_from_bytes_with_frame_size_and_stage_metrics(
                file.data.clone(),
                online_disks[disk_idx].as_ref(),
                bucket,
                &path,
                0,
                shard_file_len,
                erasure.shard_size(),
                frame_size,
                checksum_algo,
                false,
                false,
                None,
            )
            .await;
            match open_res {
                Ok(Some(reader)) => {
                    readers[coding_idx] = Some(reader);
                }
                Ok(None) => {
                    part_status[disk_idx] = CHECK_PART_FILE_CORRUPT;
                }
                Err(err) => {
                    if !matches!(err, DiskError::FileNotFound | DiskError::FileVersionNotFound | DiskError::FileCorrupt) {
                        return Err(err);
                    }
                    part_status[disk_idx] = conv_part_err_to_int(&Some(err));
                }
            }
        }

        let expected_digest = plain_untransformed
            .then(|| match part.content_digest.as_deref() {
                Some(local_digest) => parse_plain_part_digest(local_digest),
                None if read::has_legacy_preserved_etag_marker(latest_meta) => None,
                None => parse_plain_part_digest(&part.etag),
            })
            .flatten();
        let mut part_hasher = expected_digest.map(|_| coding::erasure::LegacyPartDigest::default());
        let mut saw_exact_quorum = false;
        let mut remaining_shard = shard_file_len;
        let mut remaining_logical = part.size;
        let mut unrecoverable_corruption = false;

        while remaining_shard > 0 {
            let want = remaining_shard.min(erasure.shard_size());
            let read_results = futures::future::join_all(readers.iter_mut().map(|reader_opt| async move {
                let Some(reader) = reader_opt.as_mut() else {
                    return Ok(None);
                };
                let mut buf = vec![0u8; want];
                let read_res = if read_timeout.is_zero() {
                    reader.read(&mut buf).await
                } else {
                    match tokio::time::timeout(read_timeout, reader.read(&mut buf)).await {
                        Ok(res) => res,
                        Err(_) => Err(std::io::Error::new(std::io::ErrorKind::TimedOut, "deep heal shard read timed out")),
                    }
                };
                match read_res {
                    Ok(n) if n == want => Ok(Some(buf)),
                    Ok(_) => Err(std::io::Error::new(std::io::ErrorKind::UnexpectedEof, "short shard in deep heal")),
                    Err(err) => Err(err),
                }
            }))
            .await;

            let mut stripe_shards: Vec<Option<Vec<u8>>> = vec![None; total_shards];
            for (coding_idx, res) in read_results.into_iter().enumerate() {
                match res {
                    Ok(Some(buf)) => {
                        stripe_shards[coding_idx] = Some(buf);
                    }
                    Ok(None) => {}
                    Err(_) => {
                        readers[coding_idx] = None;
                        if let Some(disk_idx) = coding_to_disk[coding_idx] {
                            part_status[disk_idx] = CHECK_PART_FILE_CORRUPT;
                        }
                    }
                }
            }

            let present_count = stripe_shards.iter().filter(|slot| slot.is_some()).count();
            if present_count < erasure.data_shards {
                break;
            }

            if present_count > erasure.data_shards {
                match erasure.verify_and_localize_corrupt_shard_buffers(&mut stripe_shards, want) {
                    Ok(bad_coding_indices) => {
                        for bad_coding_idx in bad_coding_indices {
                            readers[bad_coding_idx] = None;
                            if let Some(disk_idx) = coding_to_disk[bad_coding_idx] {
                                part_status[disk_idx] = CHECK_PART_FILE_CORRUPT;
                            }
                        }
                    }
                    Err(_) => {
                        // Single-stripe s = k + 1 ETag tie-breaker when m - 1 drives are offline and 1 shard is swapped.
                        let mut resolved_via_digest = None;
                        if present_count == erasure.data_shards + 1
                            && shard_file_len == want
                            && let Some(expected_digest) = expected_digest
                        {
                            let present_indices: Vec<usize> = stripe_shards
                                .iter()
                                .enumerate()
                                .filter_map(|(idx, slot)| slot.is_some().then_some(idx))
                                .collect();
                            for &drop_idx in &present_indices {
                                let mut candidate = stripe_shards.clone();
                                candidate[drop_idx] = None;
                                if erasure.decode_data(&mut candidate).is_ok() {
                                    let mut hasher = coding::erasure::LegacyPartDigest::default();
                                    let mut left = part.size;
                                    for shard in candidate.iter().take(erasure.data_shards).flatten() {
                                        let take = shard.len().min(left);
                                        hasher.update(&shard[..take]);
                                        left -= take;
                                        if left == 0 {
                                            break;
                                        }
                                    }
                                    if hasher.matches(expected_digest) {
                                        if resolved_via_digest.is_some() {
                                            resolved_via_digest = None;
                                            break;
                                        }
                                        resolved_via_digest = Some(drop_idx);
                                    }
                                }
                            }
                        }
                        if let Some(bad_coding_idx) = resolved_via_digest {
                            readers[bad_coding_idx] = None;
                            stripe_shards[bad_coding_idx] = None;
                            if let Some(disk_idx) = coding_to_disk[bad_coding_idx] {
                                part_status[disk_idx] = CHECK_PART_FILE_CORRUPT;
                            }
                        } else {
                            unrecoverable_corruption = true;
                            break;
                        }
                    }
                }
            } else {
                saw_exact_quorum = true;
            }

            if let Some(hasher) = part_hasher.as_mut() {
                if stripe_shards.iter().take(erasure.data_shards).any(Option::is_none)
                    && erasure.decode_data(&mut stripe_shards).is_err()
                {
                    unrecoverable_corruption = true;
                    break;
                }
                let stripe_logical = erasure.block_size.min(remaining_logical);
                let mut left = stripe_logical;
                for shard in stripe_shards.iter().take(erasure.data_shards) {
                    if left == 0 {
                        break;
                    }
                    let Some(shard) = shard.as_ref() else {
                        unrecoverable_corruption = true;
                        break;
                    };
                    let take = shard.len().min(left);
                    hasher.update(&shard[..take]);
                    left -= take;
                }
                if unrecoverable_corruption {
                    break;
                }
            }

            remaining_shard -= want;
            remaining_logical = remaining_logical.saturating_sub(erasure.block_size);
        }

        if !unrecoverable_corruption
            && remaining_shard == 0
            && saw_exact_quorum
            && let (Some(hasher), Some(expected_digest)) = (part_hasher, expected_digest)
        {
            unrecoverable_corruption = !hasher.matches(expected_digest);
        }

        if unrecoverable_corruption {
            for disk_idx in coding_to_disk.into_iter().flatten() {
                if part_status[disk_idx] == CHECK_PART_SUCCESS {
                    part_status[disk_idx] = CHECK_PART_FILE_CORRUPT;
                }
            }
        }
    }

    Ok(())
}

fn populate_data_errs_by_disk(
    data_errs_by_disk: &mut HashMap<usize, Vec<usize>>,
    data_errs_by_part: &HashMap<usize, Vec<usize>>,
) {
    for (part_index, part_errs) in data_errs_by_part {
        for (disk_index, part_err) in part_errs.iter().enumerate() {
            if let Some(disk_errs) = data_errs_by_disk.get_mut(&disk_index)
                && *part_index < disk_errs.len()
            {
                disk_errs[*part_index] = *part_err;
            }
        }
    }
}

pub fn should_heal_object_on_disk(
    err: &Option<DiskError>,
    parts_errs: &[usize],
    meta: &FileInfo,
    latest_meta: &FileInfo,
) -> (bool, bool, Option<DiskError>) {
    if let Some(err) = err
        && (err == &DiskError::FileNotFound
            || err == &DiskError::FileVersionNotFound
            || err == &DiskError::FileCorrupt
            || err == &DiskError::VolumeNotFound)
    {
        return (true, true, Some(err.clone()));
    }

    if err.is_some() {
        return (false, false, err.clone());
    }

    // `FileInfo::equals` intentionally compares the erasure payload shape and
    // modification time, but it does not compare the selected version or the
    // delete-marker bit. Heal uses this decision for versioned metadata, so a
    // stale historical version that is still marked latest must be treated as
    // outdated even when those storage-level fields happen to match.
    if !meta.equals(latest_meta) || !heal_metadata_identity_matches(meta, latest_meta) {
        debug!(
            event = EVENT_SET_DISK_HEAL,
            component = LOG_COMPONENT_ECSTORE,
            subsystem = LOG_SUBSYSTEM_SET_DISK,
            object = %meta.name,
            state = "metadata_outdated",
            "Set disk object metadata is outdated"
        );
        return (true, true, Some(DiskError::OutdatedXLMeta));
    }

    if !meta.is_canonical_delete_marker() && !meta.is_remote() {
        if parts_errs.contains(&CHECK_PART_FILE_CORRUPT) {
            return (true, false, Some(DiskError::FileCorrupt));
        }
        if parts_errs.contains(&CHECK_PART_FILE_NOT_FOUND) {
            return (true, false, Some(DiskError::PartMissingOrCorrupt));
        }
    }
    (false, false, None)
}

fn heal_metadata_identity_matches(meta: &FileInfo, latest_meta: &FileInfo) -> bool {
    meta.deleted == latest_meta.deleted
        && meta.version_id.filter(|version| !version.is_nil()) == latest_meta.version_id.filter(|version| !version.is_nil())
}

/// Probe every drive of the set at once. Each live probe is bounded by the
/// drive `disk_info` timeout, and the admin peer probe budget only covers one
/// such timeout; a sequential walk over several stalled drives after a power
/// cut would exceed it and make healthy peers render as unknown (#6488).
async fn get_disks_info(disks: &[Option<DiskStore>], eps: &[Endpoint], include_metrics: bool) -> Vec<rustfs_madmin::Disk> {
    join_all(
        disks
            .iter()
            .zip(eps)
            .map(|(disk, ep)| disk_admin_info(disk.as_ref(), ep, include_metrics)),
    )
    .await
}

async fn disk_admin_info(disk: Option<&DiskStore>, ep: &Endpoint, include_metrics: bool) -> rustfs_madmin::Disk {
    let Some(disk) = disk else {
        return rustfs_madmin::Disk {
            endpoint: ep.to_string(),
            drive_path: ep.get_file_path(),
            local: ep.is_local,
            pool_index: ep.pool_idx,
            set_index: ep.set_idx,
            disk_index: ep.disk_idx,
            runtime_state: None,
            offline_duration_seconds: None,
            state: DiskError::DiskNotFound.to_string(),
            capacity_observation_source: Some("missing".to_owned()),
            capacity_observation_age_seconds: Some(0),
            ..Default::default()
        };
    };

    let runtime_state = disk.runtime_state();
    let offline_duration_seconds = disk.offline_duration_secs();
    let capacity_snapshot = disk.last_capacity_snapshot();
    let cached_disk_id = disk.cached_disk_id().await;
    if !(runtime_state.should_probe_for_admin() || runtime_state == disk::health_state::RuntimeDriveHealthState::Suspect) {
        let mut disk_info = build_runtime_snapshot_disk(ep, runtime_state, offline_duration_seconds, capacity_snapshot);
        disk_info.metrics = include_metrics.then(|| disk.metrics_snapshot()).flatten();
        disk_info.uuid = cached_disk_id.map_or_else(String::new, |id| id.to_string());
        return disk_info;
    }

    match disk
        .disk_info(&DiskInfoOptions {
            metrics: include_metrics,
            ..Default::default()
        })
        .await
    {
        Ok(res) => {
            disk.record_capacity_probe(res.total, res.used, res.free);
            rustfs_madmin::Disk {
                endpoint: ep.to_string(),
                local: ep.is_local,
                pool_index: ep.pool_idx,
                set_index: ep.set_idx,
                disk_index: ep.disk_idx,
                state: "ok".to_owned(),

                root_disk: res.root_disk,
                drive_path: res.mount_path.clone(),
                healing: res.healing,
                scanning: res.scanning,
                runtime_state: Some(runtime_state.as_str().to_string()),
                offline_duration_seconds,
                capacity_observation_source: Some("live_probe".to_owned()),
                capacity_observation_age_seconds: Some(0),

                uuid: res.id.map_or_else(|| "".to_string(), |id| id.to_string()),
                major: res.major as u32,
                minor: res.minor as u32,
                model: None,
                total_space: res.total,
                used_space: res.used,
                available_space: res.free,
                physical_device_ids: (!res.physical_device_ids.is_empty()).then_some(res.physical_device_ids.clone()),
                utilization: utilization_percent(res.total, res.used),
                used_inodes: res.used_inodes,
                free_inodes: res.free_inodes,
                metrics: include_metrics.then_some(res.metrics),
                ..Default::default()
            }
        }
        Err(err) => {
            let mut disk_info = rustfs_madmin::Disk {
                state: err.to_string(),
                endpoint: ep.to_string(),
                drive_path: ep.get_file_path(),
                local: ep.is_local,
                pool_index: ep.pool_idx,
                set_index: ep.set_idx,
                disk_index: ep.disk_idx,
                runtime_state: Some(runtime_state.as_str().to_string()),
                offline_duration_seconds,
                metrics: include_metrics.then(|| disk.metrics_snapshot()).flatten(),
                uuid: cached_disk_id.map_or_else(String::new, |id| id.to_string()),
                ..Default::default()
            };
            if let Some((total, used, free, _)) = capacity_snapshot {
                disk_info.total_space = total;
                disk_info.used_space = used;
                disk_info.available_space = free;
                disk_info.utilization = utilization_percent(total, used);
                disk_info.capacity_observation_source = Some("snapshot".to_owned());
                disk_info.capacity_observation_age_seconds =
                    capacity_snapshot.map(|(_, _, _, probe_unix_secs)| capacity_snapshot_age_seconds(probe_unix_secs));
            } else {
                disk_info.capacity_observation_source = Some("missing".to_owned());
                disk_info.capacity_observation_age_seconds = Some(0);
            }
            disk_info
        }
    }
}

fn build_runtime_snapshot_disk(
    endpoint: &Endpoint,
    runtime_state: disk::health_state::RuntimeDriveHealthState,
    offline_duration_seconds: Option<u64>,
    capacity_snapshot: Option<(u64, u64, u64, u64)>,
) -> rustfs_madmin::Disk {
    let mut disk = rustfs_madmin::Disk {
        endpoint: endpoint.to_string(),
        drive_path: endpoint.get_file_path(),
        local: endpoint.is_local,
        pool_index: endpoint.pool_idx,
        set_index: endpoint.set_idx,
        disk_index: endpoint.disk_idx,
        state: runtime_state.as_str().to_string(),
        runtime_state: Some(runtime_state.as_str().to_string()),
        offline_duration_seconds,
        ..Default::default()
    };

    if let Some((total, used, free, _)) = capacity_snapshot {
        disk.total_space = total;
        disk.used_space = used;
        disk.available_space = free;
        disk.utilization = utilization_percent(total, used);
        disk.capacity_observation_source = Some("snapshot".to_owned());
        disk.capacity_observation_age_seconds =
            capacity_snapshot.map(|(_, _, _, probe_unix_secs)| capacity_snapshot_age_seconds(probe_unix_secs));
    } else {
        disk.capacity_observation_source = Some("missing".to_owned());
        disk.capacity_observation_age_seconds = Some(0);
    }

    disk
}

fn utilization_percent(total: u64, used: u64) -> f64 {
    if total > 0 {
        used as f64 / total as f64 * 100_f64
    } else {
        0_f64
    }
}

fn capacity_snapshot_age_seconds(probe_unix_secs: u64) -> u64 {
    let now_unix_secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|dur| dur.as_secs())
        .unwrap_or(probe_unix_secs);
    now_unix_secs.saturating_sub(probe_unix_secs)
}
async fn get_storage_info(disks: &[Option<DiskStore>], eps: &[Endpoint], include_metrics: bool) -> rustfs_madmin::StorageInfo {
    // let mut disks = get_disks_info(disks, eps).await;
    // disks.sort_by(|a, b| a.total_space.cmp(&b.total_space));
    //
    // rustfs_madmin::StorageInfo {
    //     disks,
    //     backend: rustfs_madmin::BackendInfo {
    //         backend_type: rustfs_madmin::BackendByte::Erasure,
    //         ..Default::default()
    //     },
    // }
    let mut disks = get_disks_info(disks, eps, include_metrics).await;
    disks.sort_by_key(|a| a.total_space);

    // Provide minimal backend shape for callers. Do NOT guess parity here since it belongs to higher-level config.
    // Missing/empty standard_sc_data will be handled by capacity fallback logic.
    let drives_per_set = vec![eps.len()];
    let total_sets = vec![1];

    rustfs_madmin::StorageInfo {
        disks,
        backend: rustfs_madmin::BackendInfo {
            backend_type: rustfs_madmin::BackendByte::Erasure,
            drives_per_set,
            total_sets,
            ..Default::default()
        },
        ..Default::default()
    }
}
pub async fn stat_all_dirs(disks: &[Option<DiskStore>], bucket: &str, prefix: &str) -> Vec<Option<DiskError>> {
    let mut futures = Vec::with_capacity(disks.len());
    // Spawn one future per disk slot so the returned vector stays index-aligned with `disks`
    // (and therefore with `set_endpoints`). Offline/None disks must yield DiskNotFound in-place
    // rather than being skipped, otherwise callers that zip `errs` against the full disks array
    // (heal_object_dir) would pair every error with the wrong disk/endpoint whenever any disk is
    // offline — and could `make_volume` on the wrong disk.
    for disk in disks.iter() {
        let disk = disk.clone();
        let bucket = bucket.to_string();
        let prefix = prefix.to_string();
        futures.push(tokio::spawn(async move {
            let Some(disk) = disk else {
                return Some(DiskError::DiskNotFound);
            };
            match disk.list_dir("", &bucket, &prefix, 1).await {
                Ok(entries) => {
                    if !entries.is_empty() {
                        return Some(DiskError::VolumeNotEmpty);
                    }
                    None
                }
                Err(err) => Some(err),
            }
        }));
    }

    let results = join_all(futures).await;

    // Preserve length/index alignment: a panicked probe becomes a corrupt-state error instead of
    // a silently-dropped slot that would re-shift every subsequent index.
    let mut errs = Vec::with_capacity(disks.len());
    for res in results.into_iter() {
        match res {
            Ok(err) => errs.push(err),
            Err(join_err) => errs.push(Some(DiskError::other(join_err.to_string()))),
        }
    }
    errs
}

/// Live S3 accepts non-final parts of 64 KiB and above; the published 5 MiB minimum is stale.
const GLOBAL_MIN_PART_SIZE: ByteSize = ByteSize::kib(64);
fn is_min_allowed_part_size(size: i64) -> bool {
    size >= GLOBAL_MIN_PART_SIZE.as_u64() as i64
}

fn get_complete_multipart_md5(parts: &[CompletePart]) -> String {
    let mut hasher = Md5::new();
    for etag in parts.iter().filter_map(|part| part.etag.as_deref()) {
        // Native part ETags decode to one fixed-size digest. Preserve the
        // historical hex-or-raw interpretation for imported part ETags.
        let mut digest = [0u8; 16];
        if etag.len() == digest.len() * 2 {
            match hex_simd::decode(etag.as_bytes(), hex_simd::Out::from_slice(&mut digest)) {
                Ok(decoded) => hasher.update(decoded),
                Err(_) => hasher.update(etag.as_bytes()),
            }
        } else if let Ok(decoded) = hex_simd::decode_to_vec(etag.as_bytes()) {
            hasher.update(decoded);
        } else {
            hasher.update(etag.as_bytes());
        }
    }

    let digest = hasher.finalize();
    let etag_hex = faster_hex::hex_string(digest.as_slice());
    format!("{}-{}", etag_hex, parts.len())
}

fn prepare_complete_multipart_parts(fi: &mut FileInfo, parts: Vec<ObjectPartInfo>) -> Vec<usize> {
    // Preserve legacy cleanup ordering, including replacement-only manifests.
    let capacity = fi.parts.len() + parts.len();
    let mut staged_part_numbers = Vec::with_capacity(capacity);
    staged_part_numbers.extend(fi.parts.iter().map(|part| part.number));
    let mut seen = HashSet::with_capacity(capacity);
    seen.extend(staged_part_numbers.iter().copied());
    let mut inserted = false;
    for part in &parts {
        if seen.insert(part.number) {
            staged_part_numbers.push(part.number);
            inserted = true;
        }
    }
    if inserted {
        staged_part_numbers.sort_unstable();
    }
    fi.parts = parts;
    staged_part_numbers
}

fn complete_part_checksum(part: &CompletePart, checksum_type: rustfs_rio::ChecksumType) -> Option<Option<String>> {
    match checksum_type.base() {
        rustfs_rio::ChecksumType::SHA256 => Some(part.checksum_sha256.clone()),
        rustfs_rio::ChecksumType::SHA1 => Some(part.checksum_sha1.clone()),
        rustfs_rio::ChecksumType::CRC32 => Some(part.checksum_crc32.clone()),
        rustfs_rio::ChecksumType::CRC32C => Some(part.checksum_crc32c.clone()),
        rustfs_rio::ChecksumType::CRC64_NVME => Some(part.checksum_crc64nvme.clone()),
        // XXHash3/64/128 and SHA-512 (AWS 2026-04): s3s CompletePart has no typed
        // field to carry a client-supplied per-part value in the
        // CompleteMultipartUpload request, so accept the type with no double-check
        // value (the part was already verified server-side at UploadPart). This
        // mirrors the missing-value path of the five typed algorithms. Reject only
        // genuinely unset/invalid types.
        base if base.is_set() => Some(None),
        _ => None,
    }
}

fn parts_after_marker(part_numbers: &[usize], part_number_marker: usize) -> Option<&[usize]> {
    if part_number_marker == 0 {
        return Some(part_numbers);
    }

    // reduce_quorum_part_numbers returns sorted numbers; the marker need not exist.
    part_numbers.last().filter(|&&last| part_number_marker <= last)?;
    let index = part_numbers.partition_point(|&part_number| part_number <= part_number_marker);
    Some(&part_numbers[index..])
}

fn canonicalized_etag(etag: &str) -> Cow<'_, str> {
    // Preserve the legacy suffix-matching behavior for embedded quotes.
    let trimmed = etag.trim_end_matches('"');
    let Some(last_quote) = trimmed.rfind('"') else {
        return Cow::Borrowed(trimmed);
    };
    let prefix = trimmed[..last_quote].trim_end_matches('"');
    let suffix = &trimmed[last_quote + 1..];
    if prefix.is_empty() {
        Cow::Borrowed(suffix)
    } else {
        let mut result = String::with_capacity(prefix.len() + suffix.len());
        result.push_str(prefix);
        result.push_str(suffix);
        Cow::Owned(result)
    }
}

pub fn e_tag_matches(etag: &str, condition: &str) -> bool {
    if condition.trim() == "*" {
        return true;
    }
    canonicalized_etag(etag) == canonicalized_etag(condition)
}

fn weak_etag_matches(etag: &str, condition: &str) -> bool {
    let condition = condition.trim();
    if condition == "*" {
        return true;
    }
    fn strip_weak(value: &str) -> &str {
        let trimmed = value.trim();
        trimmed
            .strip_prefix("W/")
            .or_else(|| trimmed.strip_prefix("w/"))
            .unwrap_or(trimmed)
    }
    canonicalized_etag(strip_weak(etag)) == canonicalized_etag(strip_weak(condition))
}

pub fn should_prevent_write(oi: &ObjectInfo, if_none_match: Option<&str>, if_match: Option<&str>) -> bool {
    let if_none_match = if_none_match.map(str::trim).filter(|condition| !condition.is_empty());
    let if_match = if_match.map(str::trim).filter(|condition| !condition.is_empty());

    match &oi.etag {
        Some(etag) => {
            if let Some(if_none_match) = if_none_match
                && weak_etag_matches(etag, if_none_match)
            {
                return true;
            }
            if let Some(if_match) = if_match
                && !e_tag_matches(etag, if_match)
            {
                return true;
            }
            false
        }
        // If we can't obtain the etag of the object, perevent the write only when we have at least one condition
        None => if_none_match.is_some() || if_match.is_some(),
    }
}

/// Validates if the given storage class is supported
pub fn is_valid_storage_class(storage_class: &str) -> bool {
    storageclass::is_supported_write_class(storage_class)
}

/// Returns true if the storage class is a cold storage tier that requires special handling
#[allow(dead_code, reason = "asserted by this file's tests (backlog#1823)")]
pub fn is_cold_storage_class(storage_class: &str) -> bool {
    matches!(
        storage_class,
        storageclass::DEEP_ARCHIVE | storageclass::GLACIER | storageclass::GLACIER_IR
    )
}

/// Returns true if the storage class is an infrequent access tier
#[allow(dead_code, reason = "asserted by this file's tests (backlog#1823)")]
pub fn is_infrequent_access_class(storage_class: &str) -> bool {
    matches!(
        storage_class,
        storageclass::ONEZONE_IA | storageclass::STANDARD_IA | storageclass::INTELLIGENT_TIERING
    )
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod hot_key_commit_tests;
