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

//! Low-level read/erasure IO primitives shared across the `SetDisks`
//! operation families (P5 of the God-Object split, tracking backlog#815,
//! issue backlog#820).
//!
//! Bitrot reader setup, shard-cost classification, read repair and object
//! mutation primitives. Metadata scheduling and decisions have separate owners
//! in `metadata_read` and `metadata_quorum`; legacy callers retain adapters here.

#[cfg(test)]
use super::super::ENV_RUSTFS_GET_METADATA_DATA_READ_EARLY_STOP_ENABLE;
#[cfg(test)]
use super::super::ENV_RUSTFS_GET_METADATA_EARLY_STOP_BOUNDED_FANOUT;
#[cfg(test)]
use super::super::ENV_RUSTFS_GET_METADATA_EARLY_STOP_ENABLE;
#[cfg(test)]
use super::super::ENV_RUSTFS_GET_METADATA_SLOWTAIL_FAULT_BUCKET;
#[cfg(test)]
use super::super::ENV_RUSTFS_GET_METADATA_SLOWTAIL_FAULT_DELAY_MS;
#[cfg(test)]
use super::super::ENV_RUSTFS_GET_METADATA_SLOWTAIL_FAULT_DISKS;
#[cfg(test)]
use super::super::ENV_RUSTFS_GET_METADATA_SLOWTAIL_FAULT_OBJECT_PREFIX;
#[cfg(test)]
use super::super::ENV_RUSTFS_GET_METADATA_TWO_PHASE_READ_PLAN_ENABLE;
#[cfg(test)]
use super::super::get_metadata_slowtail_fault_delay;
use super::super::{
    Bytes, CHECK_PART_DISK_NOT_FOUND, DeleteOptions, DiskError, DiskStore, EVENT_SET_DISK_ORPHAN_PURGE_SKIPPED,
    EVENT_SET_DISK_RENAME_TAIL_DRAIN_FAILED, EVENT_SET_DISK_WRITE, Error, FileInfo, FileMeta, FileMetaShallowVersion,
    GetCodecStreamingFallbackReason, GetObjectMetadataCacheEntry, HTTPPreconditions, HashAlgorithm, HealAdmissionResult,
    HealChannelPriority, HealRequestSource, LOG_COMPONENT_ECSTORE, LOG_SUBSYSTEM_SET_DISK, MultipartWriteQuorumContext,
    OBJECT_OP_IGNORED_ERRS, ObjectInfo, ObjectOptions, ObjectPartInfo, OffsetDateTime, RUSTFS_META_BUCKET,
    RUSTFS_META_MULTIPART_BUCKET, RawFileInfo, ReadMultipleReq, ReadMultipleResp, Result, SLASH_SEPARATOR, STORAGE_FORMAT_FILE,
    SetDisks, SnapshotLeaseToken, StorageError, UpdateMetadataOpts, Uuid, capacity_scope_from_disks, current_dirty_generation,
    debug, disk, file_info_is_valid_for_metadata, info, is_object_dangling, issue3031_diag_enabled, join_all, join_errs,
    log_multipart_write_quorum_failure, merge_file_meta_versions, path_join_buf, record_global_dirty_scope,
    reduce_read_quorum_errs, reduce_write_quorum_errs, send_heal_request_with_admission, should_prevent_write, to_object_err,
    warn,
};
#[cfg(test)]
use super::super::{ReadOptions, coding};
#[cfg(test)]
pub(in crate::set_disk) use super::metadata_quorum::MetadataEarlyStopDecision;
#[cfg(test)]
use super::metadata_quorum::MetadataQuorumAccumulator;
pub(in crate::set_disk) use super::metadata_quorum::metadata_early_stop_candidate_matches;
#[cfg(test)]
use super::metadata_read::MetadataReadResult;
use super::metadata_read::{AbsencePolicy, MetadataBatching};
#[cfg(test)]
use super::metadata_read::{
    ENV_RUSTFS_GET_METADATA_READ_VERSION_COALESCE, ENV_RUSTFS_GET_METADATA_READ_VERSION_COALESCE_DELAY_MICROS,
    ExpectedBatchReadVersionItem, data_read_early_stop_inline_body_miss_reason, map_batch_read_version_responses,
    metadata_distribution_key,
};
#[cfg(test)]
pub(in crate::set_disk) use super::metadata_read::{
    MetadataFanoutDiagnostics, MetadataFanoutObservation, bounded_metadata_fanout_order, non_inline_data_read_early_stop_allowed,
};
#[cfg(test)]
use crate::bucket::lifecycle::lifecycle::TRANSITION_COMPLETE;
use crate::cluster::rpc::remote_disk::{RenameBatchClientItem, RenameBatchStartError};
#[cfg(test)]
use crate::diagnostics::get::GET_METADATA_EARLY_STOP_REASON_DATA_READ_INLINE_MISSING_PAYLOAD;
#[cfg(test)]
use crate::diagnostics::get::{
    GET_METADATA_EARLY_STOP_REASON_DATA_READ_INLINE_BODY_VERIFY, GET_METADATA_EARLY_STOP_REASON_DATA_READ_INLINE_DELETED,
    GET_METADATA_EARLY_STOP_REASON_DATA_READ_INLINE_GEOMETRY, GET_METADATA_EARLY_STOP_REASON_DATA_READ_INLINE_MISSING_SHARD,
    GET_METADATA_EARLY_STOP_REASON_DATA_READ_INLINE_NOT_INLINE, GET_METADATA_EARLY_STOP_REASON_DATA_READ_INLINE_PART_SHAPE,
    GET_METADATA_EARLY_STOP_REASON_DATA_READ_INLINE_REMOTE, GET_METADATA_EARLY_STOP_REASON_DATA_READ_INLINE_SIZE,
    GET_METADATA_EARLY_STOP_REASON_DATA_READ_INLINE_TRANSFORMED, GET_METADATA_RESPONSE_CORRUPT,
    GET_METADATA_RESPONSE_DISK_NOT_FOUND, GET_METADATA_RESPONSE_ERROR, GET_METADATA_RESPONSE_IGNORED,
    GET_METADATA_RESPONSE_VALID,
};
#[cfg(test)]
use crate::diagnostics::get::{
    GET_METADATA_EARLY_STOP_REASON_DATA_READ_INLINE_IDENTITY_MISMATCH, GET_OBJECT_PATH_INTERNAL_META,
    GET_OBJECT_PATH_LEGACY_DUPLEX,
};
#[cfg(test)]
use crate::diagnostics::get::{
    GET_METADATA_EARLY_STOP_REASON_DELETE_MARKER, GET_METADATA_EARLY_STOP_REASON_ERROR,
    GET_METADATA_EARLY_STOP_REASON_VALID_QUORUM,
};
use crate::diagnostics::get::{
    GET_OBJECT_PATH_DIRECT_MEMORY, GET_STAGE_READER_SETUP_DROP_PENDING, GET_STAGE_READER_SETUP_SCHEDULE,
    GET_STAGE_READER_SETUP_WAIT_QUORUM, GET_STAGE_READER_TASK_BITROT_READER_INIT, GET_STAGE_READER_TASK_FILE_OPEN,
    GET_STAGE_READER_TASK_READER_CONSTRUCTION, get_stage_timer_if_enabled, record_get_stage_duration_if_enabled,
};
#[cfg(test)]
use crate::disk::CHECK_PART_FILE_NOT_FOUND;
use crate::disk::Disk;
use crate::disk::DiskAPI;
#[cfg(test)]
use crate::disk::DiskOption;
#[cfg(test)]
use crate::disk::RUSTFS_META_TMP_BUCKET;
#[cfg(test)]
use crate::disk::endpoint::Endpoint;
#[cfg(test)]
use crate::disk::format::FormatV3;
use crate::disk::local::DELETE_DATA_DIR_MARKER_PREFIX;
#[cfg(test)]
use crate::disk::new_disk;
#[cfg(test)]
use crate::disk::{BatchReadVersionItem, BatchReadVersionResp};
use crate::disk::{
    DataDirDeleteStatus, OldCurrentSize, PART_TRANSACTION_NEW_META, PART_TRANSACTION_OLD_META, PART_TRANSACTION_ROLLBACK,
    PartTransactionAction, STORAGE_FORMAT_FILE_BACKUP, part_transaction_path,
};
use crate::erasure::coding::BitrotReader;
use crate::io_support::bitrot::ShardReader;
#[cfg(test)]
use crate::io_support::bitrot::create_deferred_bitrot_reader_with_stripe_handle;
use crate::io_support::bitrot::{
    BitrotReaderStageMetrics, DeferredReaderStripeHandle, create_bitrot_reader_from_bytes_with_frame_size_and_stage_metrics,
    create_deferred_bitrot_reader_with_stripe_handle_and_frame_size,
};
#[cfg(unix)]
use crate::io_support::bitrot::{bitrot_encoded_range_with_frame_size, object_mmap_read_max_length};
use crate::layout::disks_layout::MAX_ERASURE_SET_DRIVE_COUNT;
use crate::set_disk::runtime_sources;
use crate::set_disk::shard_source::ShardReadCost;
use crate::storage_api_contracts::object::ObjectOperations;
use futures::FutureExt as _;
use futures::stream::{FuturesUnordered, StreamExt};
use metrics::counter;
use std::{
    collections::{HashMap, HashSet, VecDeque},
    future::Future,
    pin::Pin,
    sync::{
        Arc, OnceLock,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Poll},
    time::{Duration, Instant},
};
use tokio::io::{AsyncRead, ReadBuf};
use tokio::sync::{RwLock, mpsc, oneshot, watch};
use tokio::task::JoinSet;

pub(in crate::set_disk) const EVENT_SET_DISK_READ: &str = "set_disk_read";
pub(in crate::set_disk) const ENV_RUSTFS_GET_DATA_BLOCKS_FIRST_READER_SETUP: &str = "RUSTFS_GET_DATA_BLOCKS_FIRST_READER_SETUP";
pub(crate) const ENV_RUSTFS_PUT_RENAME_EARLY_ACK_ENABLE: &str = "RUSTFS_PUT_RENAME_EARLY_ACK_ENABLE";
/// Default reader-setup strategy for the GET read path (rustfs/backlog#1215,
/// #1159, #923).
///
/// `true` means "data-blocks-first" is the default for every full-object GET:
/// the bitrot reader setup schedules only the `data_shards` data blocks up
/// front and *defers* the parity shards (see [`BitrotReaderSetupStrategy`] and
/// `DeferredReaderStripeHandle`). Parity reads are engaged lazily, only when a
/// data shard turns out to be missing/corrupt and reconstruction needs them.
///
/// Why this is the default (do NOT flip it back to `false` here):
/// - It is the deliberate, already-rolled-out direction from backlog#1159/#923.
///   deferred-parity is now the full-object GET default path, not an
///   experiment; changing this constant to `false` would silently revert that
///   rollout for every deployment that has not set the env var.
///
/// Known trade-off (the reason this constant carries a hazard note at all):
/// - Deferring parity means the parity disks are engaged *late*. A data disk
///   that is slow-but-not-dead (high tail latency, not an outright failure)
///   therefore holds up the read longer than the all-shards strategy would,
///   because the faster parity shards are not raced against it until a data
///   shard is declared missing. This can raise GET p99 on clusters with a
///   chronically slow data drive. `MetadataFanoutObservation` / the deferred
///   stripe handles are where a "slow data disk engaged deferred parity" signal
///   would be recorded.
///
/// Rollback switch: set `RUSTFS_GET_DATA_BLOCKS_FIRST_READER_SETUP=false` (see
/// [`ENV_RUSTFS_GET_DATA_BLOCKS_FIRST_READER_SETUP`]) to restore the
/// all-shards-up-front behaviour for a deployment without changing this
/// default. This is an operational escape hatch for the tail-latency case
/// above; it is intentionally an env override, not a code change.
const DEFAULT_RUSTFS_GET_DATA_BLOCKS_FIRST_READER_SETUP: bool = true;
pub(in crate::set_disk) const ENV_RUSTFS_GET_CODEC_STREAMING_DATA_BLOCKS_FIRST_READER_SETUP: &str =
    "RUSTFS_GET_CODEC_STREAMING_DATA_BLOCKS_FIRST_READER_SETUP";
pub(in crate::set_disk) const SLOW_OBJECT_READ_LOG_THRESHOLD: Duration = Duration::from_secs(5);
pub(in crate::set_disk) const READ_REPAIR_HEAL_DEDUP_TTL: Duration = Duration::from_secs(60);
pub(in crate::set_disk) const READ_REPAIR_HEAL_DEDUP_MAX_ENTRIES: usize = 4096;

pub(in crate::set_disk) static READ_REPAIR_HEAL_CACHE: OnceLock<RwLock<HashMap<ReadRepairHealCacheKey, Instant>>> =
    OnceLock::new();

pub(in crate::set_disk) enum GetCodecStreamingReaderBuildOutcome {
    Reader(Box<dyn AsyncRead + Unpin + Send + Sync>),
    Fallback(GetCodecStreamingFallbackReason),
}

#[allow(dead_code, reason = "asserted by this file's tests (backlog#1823)")]
pub(in crate::set_disk) struct MultipartCodecStreamingReader {
    pub(in crate::set_disk) readers: VecDeque<Box<dyn AsyncRead + Unpin + Send + Sync>>,
}

impl MultipartCodecStreamingReader {
    #[allow(dead_code, reason = "asserted by this file's tests (backlog#1823)")]
    pub(in crate::set_disk) fn new(readers: Vec<Box<dyn AsyncRead + Unpin + Send + Sync>>) -> Self {
        Self {
            readers: VecDeque::from(readers),
        }
    }
}

impl AsyncRead for MultipartCodecStreamingReader {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }

        loop {
            let Some(reader) = self.readers.front_mut() else {
                return Poll::Ready(Ok(()));
            };
            let filled_before = buf.filled().len();
            match Pin::new(reader).poll_read(cx, buf) {
                Poll::Ready(Ok(())) if buf.filled().len() == filled_before => {
                    self.readers.pop_front();
                }
                result => return result,
            }
        }
    }
}

pub(in crate::set_disk) fn codec_streaming_reader_setup_fallback_reason(
    missing_shards: usize,
) -> Option<GetCodecStreamingFallbackReason> {
    (missing_shards > 0).then_some(GetCodecStreamingFallbackReason::ReadQuorumNotSafe)
}

#[derive(Clone, Debug)]
pub(in crate::set_disk) enum MetadataCacheLookup {
    Hit(Arc<GetObjectMetadataCacheEntry>),
    Miss,
    RejectedInsufficientQuorum,
    RejectedFenceProof,
}

pub(in crate::set_disk) fn is_confirmed_missing_part_error(err: Option<&str>) -> bool {
    let Some(err) = err else {
        return false;
    };

    err.contains("file not found")
        || err.contains("No such file or directory")
        || err.contains("Specified part could not be found")
        || (err.starts_with("part.") && err.ends_with(" not found"))
}

/// Aggregates the optional local content digest across peers that agree on the
/// base part identity. Older peers omit the extension (`None`); an empty
/// string is an explicit marker that the public ETag is opaque and has no
/// resolvable local digest.
///
/// The winner must carry at least `read_quorum` votes and a strict majority
/// of the peers that reported a digest, so one stale peer cannot veto
/// `N - 1` agreeing peers and a single peer cannot disable verification on
/// its own. Disagreement without a strict-majority quorum fails closed; a
/// single unreplicated value below quorum is dropped so the reader keeps the
/// legacy ETag-based verification.
#[derive(Clone, Default)]
struct PartContentDigestVote {
    votes: HashMap<String, usize>,
    voters: usize,
}

impl PartContentDigestVote {
    fn observe(&mut self, digest: Option<&str>) {
        let Some(digest) = digest else {
            return;
        };
        self.voters += 1;
        *self.votes.entry(digest.to_owned()).or_default() += 1;
    }

    fn resolve(&self, read_quorum: usize) -> disk::error::Result<Option<String>> {
        let mut winner: Option<(&str, usize)> = None;
        let mut tied = false;
        for (digest, &votes) in &self.votes {
            match winner {
                Some((_, best)) if votes > best => {
                    winner = Some((digest.as_str(), votes));
                    tied = false;
                }
                Some((_, best)) if votes == best => tied = true,
                None => winner = Some((digest.as_str(), votes)),
                _ => {}
            }
        }
        let Some((digest, votes)) = winner else {
            return Ok(None);
        };
        if !tied && votes >= read_quorum && votes > self.voters - votes {
            return Ok(Some(digest.to_owned()));
        }
        if self.votes.len() == 1 {
            // A lone value below quorum (for example one upgraded peer
            // returning an explicit empty marker next to pre-upgrade peers)
            // must neither disable verification nor fail an otherwise
            // readable part.
            return Ok(None);
        }
        Err(DiskError::ErasureReadQuorum)
    }
}

struct PartQuorumCandidate {
    count: usize,
    protected_count: usize,
    disk_idx: usize,
    content_digest: PartContentDigestVote,
}

/// Consumes the winning slot on success. The caller resolves each part index once.
pub(in crate::set_disk) fn resolve_read_part_from_responses(
    bucket: &str,
    part_meta_path: &str,
    part_number: usize,
    part_idx: usize,
    expected_part_count: usize,
    responses: &mut [Option<Vec<ObjectPartInfo>>],
    read_quorum: usize,
) -> disk::error::Result<ObjectPartInfo> {
    if read_quorum > 0 {
        let mut first: Option<&mut ObjectPartInfo> = None;
        let mut present = 0usize;
        let mut same = 0usize;
        let mut protected = 0usize;
        let mut missing = 0usize;
        let mut content_digest = PartContentDigestVote::default();
        for parts in responses.iter_mut().flatten() {
            if parts.len() != expected_part_count {
                continue;
            }
            let part = &mut parts[part_idx];
            if !part.etag.is_empty() && part.error.is_none() {
                present += 1;
                if first.as_ref().is_none_or(|first| {
                    part.number == first.number
                        && part.size == first.size
                        && part.actual_size == first.actual_size
                        && part.etag == first.etag
                        && part.integrity == first.integrity
                }) {
                    same += 1;
                    protected += usize::from(part.encrypted_etag);
                    content_digest.observe(part.content_digest.as_deref());
                    first.get_or_insert(part);
                }
            } else if is_confirmed_missing_part_error(part.error.as_deref()) {
                missing += 1;
            }
        }
        if same >= read_quorum
            && same > (present - same).max(missing)
            && let Some(first) = first
        {
            let content_digest = content_digest.resolve(read_quorum)?;
            let mut part = std::mem::take(first);
            part.encrypted_etag = protected >= read_quorum;
            part.content_digest = content_digest;
            return Ok(part);
        }
    }

    let mut part_quorum = HashMap::new();
    let mut present_count = 0usize;
    let mut missing_count = 0usize;
    let mut transient_error_count = 0usize;
    let mut mismatched_response_count = 0usize;
    for (disk_idx, response) in responses.iter().enumerate() {
        let Some(parts) = response else {
            transient_error_count += 1;
            continue;
        };

        if parts.len() != expected_part_count {
            mismatched_response_count += 1;
            continue;
        }

        if !parts[part_idx].etag.is_empty() && parts[part_idx].error.is_none() {
            present_count += 1;
            let part = &parts[part_idx];
            let key = (part.etag.as_str(), part.number, part.size, part.actual_size, part.integrity.as_ref());
            let candidate = part_quorum.entry(key).or_insert_with(|| PartQuorumCandidate {
                count: 0,
                protected_count: 0,
                disk_idx,
                content_digest: PartContentDigestVote::default(),
            });
            candidate.count += 1;
            candidate.protected_count += usize::from(part.encrypted_etag);
            candidate.content_digest.observe(part.content_digest.as_deref());
            continue;
        }

        if is_confirmed_missing_part_error(parts[part_idx].error.as_deref()) {
            missing_count += 1;
        } else {
            transient_error_count += 1;
        }
    }

    let mut best_part: Option<(usize, usize, usize)> = None;
    let mut best_content_digest = PartContentDigestVote::default();
    let mut best_part_ties = false;
    for candidate in part_quorum.values() {
        match best_part {
            Some((best_count, _, _)) if candidate.count > best_count => {
                best_part = Some((candidate.count, candidate.protected_count, candidate.disk_idx));
                best_content_digest = candidate.content_digest.clone();
                best_part_ties = false;
            }
            Some((best_count, _, _)) if candidate.count == best_count => {
                best_part_ties = true;
            }
            None => {
                best_part = Some((candidate.count, candidate.protected_count, candidate.disk_idx));
                best_content_digest = candidate.content_digest.clone();
                best_part_ties = false;
            }
            _ => {}
        }
    }
    let max_present = best_part.map_or(0, |(count, _, _)| count);
    let max_quorum = max_present.max(missing_count);
    if !best_part_ties
        && let Some((count, protected_count, disk_idx)) = best_part
        && count >= read_quorum
        && count > (present_count - count).max(missing_count)
        && let Some(parts) = &mut responses[disk_idx]
    {
        let content_digest = best_content_digest.resolve(read_quorum)?;
        let mut part = std::mem::take(&mut parts[part_idx]);
        // Older peers may omit the extension while agreeing on the part itself.
        // Require independent proof quorum without reducing part availability.
        part.encrypted_etag = protected_count >= read_quorum;
        part.content_digest = content_digest;
        return Ok(part);
    }

    if missing_count >= read_quorum && missing_count > present_count && max_present < read_quorum {
        return Ok(ObjectPartInfo {
            number: part_number,
            error: Some(format!("part.{part_number} not found")),
            ..Default::default()
        });
    }

    if issue3031_diag_enabled() {
        warn!(
            target: "rustfs_ecstore::set_disk",
            bucket = %bucket,
            part_meta_path = %part_meta_path,
            part_id = part_number,
            read_quorum = read_quorum,
            max_quorum = max_quorum,
            disk_response_count = responses.len(),
            present_count = present_count,
            missing_count = missing_count,
            transient_error_count = transient_error_count,
            mismatched_response_count = mismatched_response_count,
            "issue3031_read_parts_part_quorum"
        );
    }

    Err(DiskError::ErasureReadQuorum)
}

pub(in crate::set_disk) fn shard_read_costs_for_disks(disks: &[Option<DiskStore>]) -> Vec<ShardReadCost> {
    if disks.is_empty() {
        return Vec::new();
    }

    let local_endpoint_hosts = local_endpoint_hosts_for_shard_costs();
    disks
        .iter()
        .map(|disk| shard_read_cost_for_disk(disk.as_ref(), local_endpoint_hosts))
        .collect()
}

/// Cheap local-vs-remote classification with zero string allocations, used to
/// select a local verification parity shard when deferred parity is enabled.
pub(in crate::set_disk) fn shard_read_costs_for_local_parity(disks: &[Option<DiskStore>]) -> Vec<ShardReadCost> {
    disks
        .iter()
        .map(|disk| match disk {
            Some(disk) if disk.is_local() => ShardReadCost::Local,
            Some(_) => ShardReadCost::Remote,
            None => ShardReadCost::Unknown,
        })
        .collect()
}

pub(in crate::set_disk) fn shard_read_cost_for_disk(disk: Option<&DiskStore>, local_endpoint_hosts: &[String]) -> ShardReadCost {
    match disk.map(Arc::as_ref) {
        Some(Disk::Remote(remote)) => shard_read_cost_for_endpoint(false, remote.host_port_ref(), local_endpoint_hosts),
        Some(disk) if disk.is_local() => ShardReadCost::Local,
        Some(disk) => shard_read_cost_for_endpoint(false, &disk.host_name(), local_endpoint_hosts),
        None => ShardReadCost::Unknown,
    }
}

pub(in crate::set_disk) fn shard_read_cost_for_endpoint(
    is_local: bool,
    host_name: &str,
    local_endpoint_hosts: &[String],
) -> ShardReadCost {
    if is_local {
        return ShardReadCost::Local;
    }

    if !host_name.is_empty() && local_endpoint_hosts.iter().any(|host| host == host_name) {
        return ShardReadCost::SameNode;
    }

    ShardReadCost::Remote
}

pub(in crate::set_disk) fn local_endpoint_hosts_for_shard_costs() -> &'static [String] {
    // Endpoint pools are immutable after startup, so build the host list once
    // instead of walking every pool on each read. Do not cache the empty
    // pre-startup answer: only memoize once the pools are published.
    static LOCAL_ENDPOINT_HOSTS: std::sync::OnceLock<Vec<String>> = std::sync::OnceLock::new();

    if let Some(hosts) = LOCAL_ENDPOINT_HOSTS.get() {
        return hosts;
    }

    let Some(endpoint_pools) = runtime_sources::endpoint_pools() else {
        return &[];
    };

    let mut hosts = Vec::new();
    for pool in endpoint_pools.as_ref() {
        for endpoint in pool.endpoints.as_ref() {
            if !endpoint.is_local {
                continue;
            }

            let host = endpoint.host_port();
            if !host.is_empty() && !hosts.contains(&host) {
                hosts.push(host);
            }
        }
    }
    LOCAL_ENDPOINT_HOSTS.get_or_init(|| hosts)
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub(in crate::set_disk) struct ReadRepairHealCacheKey {
    pub(in crate::set_disk) bucket: String,
    pub(in crate::set_disk) object: String,
    pub(in crate::set_disk) version_id: Option<String>,
    pub(in crate::set_disk) pool_index: usize,
    pub(in crate::set_disk) set_index: usize,
}

impl ReadRepairHealCacheKey {
    pub(in crate::set_disk) fn new(
        bucket: &str,
        object: &str,
        version_id: Option<&str>,
        pool_index: usize,
        set_index: usize,
    ) -> Self {
        Self {
            bucket: bucket.to_string(),
            object: object.to_string(),
            version_id: version_id.filter(|value| !value.is_empty()).map(str::to_string),
            pool_index,
            set_index,
        }
    }
}

pub(in crate::set_disk) fn resolved_read_repair_version_id(fi: &FileInfo, requested_version_id: Option<&str>) -> Option<String> {
    fi.version_id
        .as_ref()
        .map(ToString::to_string)
        .or_else(|| requested_version_id.filter(|value| !value.is_empty()).map(str::to_string))
}

pub(in crate::set_disk) async fn reserve_read_repair_heal(
    bucket: &str,
    object: &str,
    version_id: Option<&str>,
    pool_index: usize,
    set_index: usize,
) -> Option<ReadRepairHealCacheKey> {
    let key = ReadRepairHealCacheKey::new(bucket, object, version_id, pool_index, set_index);
    let now = Instant::now();
    let cache = READ_REPAIR_HEAL_CACHE.get_or_init(|| RwLock::new(HashMap::new()));

    {
        let cache = cache.read().await;
        if cache
            .get(&key)
            .is_some_and(|seen_at| now.saturating_duration_since(*seen_at) <= READ_REPAIR_HEAL_DEDUP_TTL)
        {
            return None;
        }
    }

    let mut cache = cache.write().await;
    if cache
        .get(&key)
        .is_some_and(|seen_at| now.saturating_duration_since(*seen_at) <= READ_REPAIR_HEAL_DEDUP_TTL)
    {
        return None;
    }

    if cache.len() >= READ_REPAIR_HEAL_DEDUP_MAX_ENTRIES {
        cache.retain(|_, seen_at| now.saturating_duration_since(*seen_at) <= READ_REPAIR_HEAL_DEDUP_TTL);
    }
    if cache.len() >= READ_REPAIR_HEAL_DEDUP_MAX_ENTRIES
        && let Some(oldest_key) = cache.iter().min_by_key(|(_, seen_at)| **seen_at).map(|(key, _)| key.clone())
    {
        cache.remove(&oldest_key);
    }
    cache.insert(key.clone(), now);
    Some(key)
}

pub(in crate::set_disk) async fn release_read_repair_heal_reservation(key: &ReadRepairHealCacheKey) {
    if let Some(cache) = READ_REPAIR_HEAL_CACHE.get() {
        cache.write().await.remove(key);
    }
}

pub(in crate::set_disk) fn record_read_repair_dedup(reason: &'static str) {
    // `reason` is already `&'static str`; the macro takes it directly, so no
    // per-call `String` allocation.
    counter!("rustfs_heal_read_repair_dedup_total", "reason" => reason).increment(1);
}

#[derive(Debug)]
pub(in crate::set_disk) enum ReadRepairAdmissionOutcome {
    Response(HealAdmissionResult),
    Failed(String),
}

pub(in crate::set_disk) type ReadRepairAdmissionFuture = Pin<Box<dyn Future<Output = ReadRepairAdmissionOutcome> + Send>>;
pub(in crate::set_disk) type ReadRepairAdmissionSubmitter =
    fn(rustfs_heal_contracts::heal_channel::HealChannelRequest) -> ReadRepairAdmissionFuture;

pub(in crate::set_disk) struct ReadRepairHealSubmission<'a> {
    pub(in crate::set_disk) bucket: &'a str,
    pub(in crate::set_disk) object: &'a str,
    pub(in crate::set_disk) version_id: Option<&'a str>,
    pub(in crate::set_disk) pool_index: usize,
    pub(in crate::set_disk) set_index: usize,
    pub(in crate::set_disk) part_number: Option<usize>,
    pub(in crate::set_disk) reason: &'static str,
    /// Best-effort ingress for the durable MRF consumer. Its identity coalescer
    /// is independent of the heal reservation: an earlier metadata repair must
    /// not suppress newly observed payload damage, and rejected ingress must
    /// remain retryable. Channel admission does not prove checkpoint commit.
    pub(in crate::set_disk) mrf_intent: Option<(rustfs_common::mrf_channel::MrfKind, Option<uuid::Uuid>)>,
}

pub(in crate::set_disk) fn send_read_repair_heal_request(
    request: rustfs_heal_contracts::heal_channel::HealChannelRequest,
) -> ReadRepairAdmissionFuture {
    Box::pin(async {
        match send_heal_request_with_admission(request).await {
            Ok(result) => ReadRepairAdmissionOutcome::Response(result),
            Err(err) => ReadRepairAdmissionOutcome::Failed(err),
        }
    })
}

pub(in crate::set_disk) async fn submit_read_repair_heal(
    bucket: &str,
    object: &str,
    version_id: Option<&str>,
    pool_index: usize,
    set_index: usize,
    part_number: Option<usize>,
    reason: &'static str,
) {
    submit_read_repair_heal_with_submitter(
        ReadRepairHealSubmission {
            bucket,
            object,
            version_id,
            pool_index,
            set_index,
            part_number,
            reason,
            mrf_intent: None,
        },
        send_read_repair_heal_request,
    )
    .await;
}

pub(in crate::set_disk) async fn submit_read_repair_heal_with_submitter(
    submission: ReadRepairHealSubmission<'_>,
    submitter: ReadRepairAdmissionSubmitter,
) {
    let ReadRepairHealSubmission {
        bucket,
        object,
        version_id,
        pool_index,
        set_index,
        part_number,
        reason,
        mrf_intent,
    } = submission;

    if let Some((kind, version_uuid)) = mrf_intent
        && let (Ok(pool_index), Ok(set_index)) = (u32::try_from(pool_index), u32::try_from(set_index))
    {
        let scope = rustfs_common::mrf_channel::MrfScope { pool_index, set_index };
        let ingress = rustfs_common::mrf_channel::try_send_mrf_intent_typed(kind, bucket, object, version_uuid, Some(scope));
        debug!(
            event = EVENT_SET_DISK_READ,
            component = LOG_COMPONENT_ECSTORE,
            subsystem = LOG_SUBSYSTEM_SET_DISK,
            state = "mrf_ingress",
            mrf_kind = ?kind,
            bucket,
            object,
            version_id,
            pool_index,
            set_index,
            result = ?ingress,
            "Read-repair MRF ingress result"
        );
    }

    let Some(dedup_key) = reserve_read_repair_heal(bucket, object, version_id, pool_index, set_index).await else {
        record_read_repair_dedup("duplicate");
        debug!(
            bucket,
            object, part_number, pool_index, set_index, reason, "Skipped duplicate read-repair heal request"
        );
        return;
    };

    let mut request = rustfs_heal_contracts::heal_channel::create_heal_request_with_options(
        bucket.to_string(),
        Some(object.to_string()),
        false,
        Some(HealChannelPriority::Low),
        Some(pool_index),
        Some(set_index),
    );
    request.source = HealRequestSource::ReadRepair;
    request.object_version_id = version_id.filter(|value| !value.is_empty()).map(str::to_string);
    // A degraded read's surviving minority is not a recreate instruction; the
    // locked storage read decides whether the target is absent (backlog#2900).
    // Reader failures include checksum damage that metadata-only healing cannot detect.
    if matches!(reason, "missing_shards" | "decode_error") {
        request.scan_mode = Some(rustfs_heal_contracts::heal_channel::HealScanMode::Deep);
    }

    let request_id = request.id.clone();
    let bucket = bucket.to_string();
    let object = object.to_string();
    tokio::spawn(async move {
        match submitter(request).await {
            ReadRepairAdmissionOutcome::Response(result) if result.is_admitted() => {
                debug!(
                    bucket,
                    object,
                    part_number,
                    pool_index,
                    set_index,
                    request_id,
                    reason,
                    admission = result.result_label(),
                    "Read-repair heal request admitted"
                );
            }
            ReadRepairAdmissionOutcome::Response(result) => {
                release_read_repair_heal_reservation(&dedup_key).await;
                debug!(
                    bucket,
                    object,
                    part_number,
                    pool_index,
                    set_index,
                    request_id,
                    reason,
                    admission = result.result_label(),
                    drop_reason = result.reason_label(),
                    "Read-repair heal request not admitted"
                );
            }
            ReadRepairAdmissionOutcome::Failed(err) => {
                release_read_repair_heal_reservation(&dedup_key).await;
                debug!(
                    bucket,
                    object,
                    part_number,
                    pool_index,
                    set_index,
                    request_id,
                    reason,
                    error = %err,
                    "Read-repair heal request could not be submitted"
                );
            }
        }
    });
}

pub(in crate::set_disk) type ObjectBitrotReader = BitrotReader<ShardReader>;
pub(in crate::set_disk) type DeferredReaderReopener = crate::erasure::coding::decode::DeferredReaderReopener<ShardReader>;
pub(in crate::set_disk) type BitrotReaderTask<'a> =
    Pin<Box<dyn Future<Output = (usize, std::result::Result<Option<ObjectBitrotReader>, DiskError>)> + Send + 'a>>;

pub(in crate::set_disk) const DIRECT_MEMORY_BITROT_READER_STAGE_METRICS: BitrotReaderStageMetrics = BitrotReaderStageMetrics {
    path: GET_OBJECT_PATH_DIRECT_MEMORY,
    reader_construction_stage: GET_STAGE_READER_TASK_READER_CONSTRUCTION,
    file_open_stage: GET_STAGE_READER_TASK_FILE_OPEN,
    bitrot_reader_init_stage: GET_STAGE_READER_TASK_BITROT_READER_INIT,
};

pub(in crate::set_disk) struct BitrotReaderSetup {
    pub(in crate::set_disk) readers: Vec<Option<ObjectBitrotReader>>,
    /// Per-slot stripe handles for readers that are still unopened deferred
    /// readers. The lockstep GET decode uses them to open a parity shard
    /// aligned to the stripe where a data shard failed (backlog#923).
    pub(in crate::set_disk) deferred_stripe_handles: Vec<Option<DeferredReaderStripeHandle>>,
    /// Factories for fresh, stripe-aligned readers. CopySource uses disposable
    /// parity readers; multi-stripe GETs can recover a previously hedged slot
    /// when another disk subsequently fails.
    pub(in crate::set_disk) deferred_reopeners: Vec<Option<DeferredReaderReopener>>,
    pub(in crate::set_disk) errors: Vec<Option<DiskError>>,
    pub(in crate::set_disk) scheduled: smallvec::SmallVec<bool, MAX_ERASURE_SET_DRIVE_COUNT>,
    pub(in crate::set_disk) attempted: smallvec::SmallVec<bool, MAX_ERASURE_SET_DRIVE_COUNT>,
    pub(in crate::set_disk) ready: smallvec::SmallVec<bool, MAX_ERASURE_SET_DRIVE_COUNT>,
    pub(in crate::set_disk) scheduled_count: usize,
    pub(in crate::set_disk) attempted_count: usize,
    pub(in crate::set_disk) ready_count: usize,
    pub(in crate::set_disk) failed_count: usize,
    // Ok(None) has no source to open. Keep it in the quorum accounting,
    // without inferring shard damage from a missing reader.
    pub(in crate::set_disk) shard_open_failed: bool,
    pub(in crate::set_disk) deferred_count: usize,
    /// Every data reader holds its own batch pread permit in the Bytes owner.
    pub(in crate::set_disk) data_shards_budgeted: bool,
}

#[derive(Clone, Copy)]
pub(in crate::set_disk) struct BitrotReaderSetupAttribution {
    pub(in crate::set_disk) path: &'static str,
    pub(in crate::set_disk) object_class: &'static str,
    pub(in crate::set_disk) size_bucket: &'static str,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::set_disk) enum BitrotReaderSetupMode {
    ReadQuorum,
    VerifyReconstruction,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::set_disk) enum BitrotReaderSetupStrategy {
    AllShards,
    DataBlocksFirst,
    DataBlocksOnly,
}

impl BitrotReaderSetupMode {
    pub(in crate::set_disk) fn as_str(self) -> &'static str {
        match self {
            BitrotReaderSetupMode::ReadQuorum => "read_quorum",
            BitrotReaderSetupMode::VerifyReconstruction => "verify_reconstruction",
        }
    }
}

impl BitrotReaderSetupStrategy {
    pub(in crate::set_disk) fn as_str(self) -> &'static str {
        match self {
            BitrotReaderSetupStrategy::AllShards => "all_shards",
            BitrotReaderSetupStrategy::DataBlocksFirst => "data_blocks_first",
            BitrotReaderSetupStrategy::DataBlocksOnly => "data_blocks_only",
        }
    }
}

/// Resolve which bitrot reader-setup strategy a read uses.
///
/// For `ReadQuorum` (the full-object GET path) the default is data-blocks-first
/// / deferred-parity (see [`DEFAULT_RUSTFS_GET_DATA_BLOCKS_FIRST_READER_SETUP`]
/// for the rollout rationale and the tail-latency trade-off). Operators can
/// force the older all-shards-up-front behaviour per deployment by setting
/// `RUSTFS_GET_DATA_BLOCKS_FIRST_READER_SETUP=false`; the constant default must
/// stay `true` (rustfs/backlog#1215/#1159/#923).
pub(in crate::set_disk) fn get_bitrot_reader_setup_strategy(
    mode: BitrotReaderSetupMode,
    prefer_data_blocks_first: bool,
) -> BitrotReaderSetupStrategy {
    // CopyObject holds the source reader behind a backpressured destination.
    // Keep its setup demand-bound even when an operator has retained the
    // legacy all-shards environment setting for ordinary GETs.
    if matches!(
        crate::set_disk::get_object_read_policy(),
        crate::set_disk::GetObjectReadPolicy::CopySource
    ) {
        return BitrotReaderSetupStrategy::DataBlocksFirst;
    }

    match mode {
        BitrotReaderSetupMode::ReadQuorum if prefer_data_blocks_first || data_blocks_first_reader_setup_enabled() => {
            BitrotReaderSetupStrategy::DataBlocksFirst
        }
        BitrotReaderSetupMode::VerifyReconstruction
            if prefer_data_blocks_first || codec_streaming_data_blocks_first_reader_setup_enabled() =>
        {
            BitrotReaderSetupStrategy::DataBlocksFirst
        }
        _ => BitrotReaderSetupStrategy::AllShards,
    }
}

fn data_blocks_first_reader_setup_enabled() -> bool {
    fn read() -> bool {
        rustfs_utils::get_env_bool(
            ENV_RUSTFS_GET_DATA_BLOCKS_FIRST_READER_SETUP,
            DEFAULT_RUSTFS_GET_DATA_BLOCKS_FIRST_READER_SETUP,
        )
    }
    #[cfg(test)]
    {
        read()
    }
    #[cfg(not(test))]
    {
        static ENABLED: std::sync::LazyLock<bool> = std::sync::LazyLock::new(read);
        *ENABLED
    }
}

fn codec_streaming_data_blocks_first_reader_setup_enabled() -> bool {
    fn read() -> bool {
        rustfs_utils::get_env_bool(ENV_RUSTFS_GET_CODEC_STREAMING_DATA_BLOCKS_FIRST_READER_SETUP, false)
    }
    #[cfg(test)]
    {
        read()
    }
    #[cfg(not(test))]
    {
        static ENABLED: std::sync::LazyLock<bool> = std::sync::LazyLock::new(read);
        *ENABLED
    }
}

impl BitrotReaderSetup {
    pub(in crate::set_disk) fn bind_integrity(
        &mut self,
        expected: Option<&rustfs_filemeta::shard_integrity::PartIntegrity>,
        files: &[FileInfo],
        disks: &[Option<DiskStore>],
        bucket: &str,
        object: &str,
        stripes: std::ops::Range<usize>,
    ) -> std::io::Result<()> {
        use crate::io_support::shard_integrity::{PartProofReader, ShardVerifier};
        let Some(expected) = expected else { return Ok(()) };
        let first_stripe = stripes.start;
        let end_stripe = u32::try_from(stripes.end).map_err(std::io::Error::other)?;
        let proof = PartProofReader::new(expected.clone(), files, disks, bucket, object, Some(end_stripe))?;
        for (index, reader) in self.readers.iter_mut().enumerate() {
            if let Some(reader) = reader {
                let advanced = self.deferred_stripe_handles[index]
                    .as_ref()
                    .map(DeferredReaderStripeHandle::integrity_position);
                reader.set_integrity(ShardVerifier::new(Arc::clone(&proof), index, first_stripe, advanced)?)?;
            }
            if let Some(reopen) = self.deferred_reopeners[index].take() {
                let proof = Arc::clone(&proof);
                self.deferred_reopeners[index] = Some(Arc::new(move |stripe| {
                    let mut reader = reopen(stripe)?;
                    let first = first_stripe.checked_add(stripe)?;
                    reader
                        .set_integrity(ShardVerifier::new(Arc::clone(&proof), index, first, None).ok()?)
                        .ok()?;
                    Some(reader)
                }));
            }
        }
        Ok(())
    }

    pub(in crate::set_disk) fn new(shards: usize) -> Self {
        Self {
            readers: (0..shards).map(|_| None).collect(),
            deferred_stripe_handles: (0..shards).map(|_| None).collect(),
            deferred_reopeners: (0..shards).map(|_| None).collect(),
            errors: vec![Some(DiskError::DiskNotFound); shards],
            scheduled: std::iter::repeat_n(false, shards).collect(),
            attempted: std::iter::repeat_n(false, shards).collect(),
            ready: std::iter::repeat_n(false, shards).collect(),
            scheduled_count: 0,
            attempted_count: 0,
            ready_count: 0,
            failed_count: 0,
            shard_open_failed: false,
            deferred_count: 0,
            data_shards_budgeted: false,
        }
    }

    pub(in crate::set_disk) fn scheduled_shards(&self) -> usize {
        self.scheduled_count
    }

    pub(in crate::set_disk) fn attempted_shards(&self) -> usize {
        self.attempted_count
    }

    pub(in crate::set_disk) fn pending_scheduled_shards(&self) -> usize {
        self.scheduled_count.saturating_sub(self.attempted_count)
    }

    pub(in crate::set_disk) fn available_shards(&self) -> usize {
        self.ready_count
    }

    pub(in crate::set_disk) fn available_data_shards(&self, data_shards: usize) -> usize {
        self.ready.iter().take(data_shards).filter(|ready| **ready).count()
    }

    pub(in crate::set_disk) fn completed_failed_shards(&self) -> usize {
        self.failed_count
    }

    pub(in crate::set_disk) fn data_shards_attempted(&self, data_shards: usize) -> bool {
        self.attempted.iter().take(data_shards).all(|attempted| *attempted)
    }

    pub(in crate::set_disk) fn reconstruction_verification_target(&self, data_shards: usize, parity_shards: usize) -> usize {
        let missing_data_sources = data_shards.saturating_sub(self.available_data_shards(data_shards));
        if missing_data_sources > 0 && missing_data_sources < parity_shards {
            data_shards.saturating_add(1).min(data_shards.saturating_add(parity_shards))
        } else {
            data_shards
        }
    }

    pub(in crate::set_disk) fn has_setup_quorum(
        &self,
        data_shards: usize,
        parity_shards: usize,
        mode: BitrotReaderSetupMode,
    ) -> bool {
        self.available_shards() >= self.setup_target(data_shards, parity_shards, mode)
    }

    pub(in crate::set_disk) fn setup_target(
        &self,
        data_shards: usize,
        parity_shards: usize,
        mode: BitrotReaderSetupMode,
    ) -> usize {
        match mode {
            BitrotReaderSetupMode::ReadQuorum => data_shards,
            BitrotReaderSetupMode::VerifyReconstruction => self.reconstruction_verification_target(data_shards, parity_shards),
        }
    }

    pub(in crate::set_disk) fn scheduling_target(
        &self,
        data_shards: usize,
        parity_shards: usize,
        mode: BitrotReaderSetupMode,
    ) -> usize {
        match mode {
            BitrotReaderSetupMode::ReadQuorum => data_shards,
            BitrotReaderSetupMode::VerifyReconstruction if !self.data_shards_attempted(data_shards) => data_shards,
            BitrotReaderSetupMode::VerifyReconstruction => self.reconstruction_verification_target(data_shards, parity_shards),
        }
    }

    pub(in crate::set_disk) fn deferred_shards(&self) -> usize {
        self.deferred_count
    }

    pub(in crate::set_disk) fn mark_scheduled(&mut self, idx: usize) -> bool {
        if self.scheduled[idx] {
            return false;
        }
        self.scheduled[idx] = true;
        self.scheduled_count = self.scheduled_count.saturating_add(1);
        true
    }

    pub(in crate::set_disk) fn apply_reader_result(
        &mut self,
        idx: usize,
        result: std::result::Result<Option<ObjectBitrotReader>, DiskError>,
    ) {
        self.attempted[idx] = true;
        self.attempted_count = self.attempted_count.saturating_add(1);
        match result {
            Ok(Some(reader)) => {
                self.readers[idx] = Some(reader);
                self.errors[idx] = None;
                self.ready[idx] = true;
                self.ready_count = self.ready_count.saturating_add(1);
            }
            Ok(None) => {
                self.readers[idx] = None;
                self.errors[idx] = Some(DiskError::DiskNotFound);
                self.ready[idx] = false;
                self.failed_count = self.failed_count.saturating_add(1);
            }
            Err(e) => {
                self.readers[idx] = None;
                self.shard_open_failed |= !matches!(e, DiskError::DiskOngoingReq);
                self.errors[idx] = Some(e);
                self.ready[idx] = false;
                self.failed_count = self.failed_count.saturating_add(1);
            }
        }
    }

    pub(in crate::set_disk) fn retain_deferred_reader(
        &mut self,
        idx: usize,
        reader: ObjectBitrotReader,
        stripe_handle: DeferredReaderStripeHandle,
    ) {
        self.readers[idx] = Some(reader);
        self.deferred_stripe_handles[idx] = Some(stripe_handle);
        self.errors[idx] = None;
        self.deferred_count = self.deferred_count.saturating_add(1);
    }
}

pub(in crate::set_disk) fn disk_shard_path(object: &str, file: &FileInfo, part_number: usize) -> Option<String> {
    file.data.is_none().then(|| {
        let data_dir = file.data_dir.unwrap_or_default();
        format!("{object}/{data_dir}/part.{part_number}")
    })
}

#[allow(clippy::too_many_arguments)]
pub(in crate::set_disk) fn schedule_bitrot_reader_task_with_frame_size<'a>(
    reader_tasks: &mut FuturesUnordered<BitrotReaderTask<'a>>,
    setup: &mut BitrotReaderSetup,
    idx: usize,
    files: &'a [FileInfo],
    disks: &'a [Option<DiskStore>],
    bucket: &'a str,
    object: &'a str,
    part_number: usize,
    read_offset: usize,
    read_length: usize,
    shard_size: usize,
    frame_size: usize,
    checksum_algo: HashAlgorithm,
    skip_verify_bitrot: bool,
    use_mmap_read: bool,
    stage_metrics: Option<BitrotReaderStageMetrics>,
) {
    if idx >= disks.len() || !setup.mark_scheduled(idx) {
        return;
    }

    let inline_data = files[idx].data.clone();
    let disk = disks[idx].as_ref();
    let path = disk_shard_path(object, &files[idx], part_number);

    reader_tasks.push(Box::pin(async move {
        let result = create_bitrot_reader_from_bytes_with_frame_size_and_stage_metrics(
            inline_data,
            disk,
            bucket,
            path.as_deref().unwrap_or(object),
            read_offset,
            read_length,
            shard_size,
            frame_size,
            checksum_algo,
            skip_verify_bitrot,
            use_mmap_read,
            stage_metrics,
        )
        .await;
        (idx, result)
    }));
}

pub(in crate::set_disk) fn next_unscheduled_reader_index(
    setup: &BitrotReaderSetup,
    total_shards: usize,
    data_shards: usize,
) -> Option<usize> {
    (data_shards..total_shards)
        .chain(0..data_shards.min(total_shards))
        .find(|idx| !setup.scheduled[*idx])
}

fn disk_deprioritized_for_read_setup(disk: Option<&DiskStore>) -> bool {
    disk.is_some_and(|disk| {
        matches!(
            disk.as_ref(),
            crate::disk::Disk::Remote(remote) if remote.is_deprioritized_for_read_setup()
        )
    })
}

fn record_abandoned_read_setup_straggler(disk: Option<&DiskStore>) {
    if let Some(disk) = disk
        && let crate::disk::Disk::Remote(remote) = disk.as_ref()
    {
        remote.record_read_setup_straggler();
    }
}

fn next_unscheduled_reader_index_prioritized(
    setup: &BitrotReaderSetup,
    total_shards: usize,
    data_shards: usize,
    deprioritized: &[bool],
    allow_deprioritized: bool,
) -> Option<usize> {
    if !deprioritized.iter().any(|flag| *flag) {
        return next_unscheduled_reader_index(setup, total_shards, data_shards);
    }
    let data_end = data_shards.min(total_shards);
    (data_shards..total_shards)
        .chain(0..data_end)
        .find(|&idx| !setup.scheduled[idx] && !deprioritized.get(idx).copied().unwrap_or(false))
        .or_else(|| {
            allow_deprioritized
                .then(|| next_unscheduled_reader_index(setup, total_shards, data_shards))
                .flatten()
        })
}

/// Build a cloneable opener for an unopened deferred shard. The returned
/// reader is aligned to the requested stripe before its first poll, while the
/// source reader created during setup remains untouched as a reserve.
#[allow(dead_code, reason = "compatibility wrapper for the legacy shard geometry")]
#[allow(clippy::too_many_arguments)]
fn deferred_reader_reopener(
    inline_data: Option<Bytes>,
    disk: Option<DiskStore>,
    bucket: &str,
    path: &str,
    read_offset: usize,
    read_length: usize,
    shard_size: usize,
    checksum_algo: HashAlgorithm,
    skip_verify_bitrot: bool,
    use_mmap_read: bool,
) -> DeferredReaderReopener {
    deferred_reader_reopener_with_frame_size(
        inline_data,
        disk,
        bucket,
        path,
        read_offset,
        read_length,
        shard_size,
        shard_size,
        checksum_algo,
        skip_verify_bitrot,
        use_mmap_read,
    )
}

#[allow(clippy::too_many_arguments)]
fn deferred_reader_reopener_with_frame_size(
    inline_data: Option<Bytes>,
    disk: Option<DiskStore>,
    bucket: &str,
    path: &str,
    read_offset: usize,
    read_length: usize,
    shard_size: usize,
    frame_size: usize,
    checksum_algo: HashAlgorithm,
    skip_verify_bitrot: bool,
    use_mmap_read: bool,
) -> DeferredReaderReopener {
    let (bucket, path) = if inline_data.is_some() {
        (String::new(), String::new())
    } else {
        (bucket.to_owned(), path.to_owned())
    };
    Arc::new(move |stripe_index| {
        let (reader, handle) = create_deferred_bitrot_reader_with_stripe_handle_and_frame_size(
            inline_data.clone(),
            disk.clone(),
            &bucket,
            &path,
            read_offset,
            read_length,
            shard_size,
            frame_size,
            checksum_algo.clone(),
            skip_verify_bitrot,
            use_mmap_read,
        );
        handle.advance_stripes(stripe_index).then_some(reader)
    })
}

#[allow(dead_code, reason = "compatibility wrapper for the legacy shard geometry")]
#[allow(clippy::too_many_arguments)]
pub(in crate::set_disk) fn fill_deferred_bitrot_readers(
    setup: &mut BitrotReaderSetup,
    files: &[FileInfo],
    disks: &[Option<DiskStore>],
    bucket: &str,
    object: &str,
    part_number: usize,
    read_offset: usize,
    read_length: usize,
    shard_size: usize,
    checksum_algo: HashAlgorithm,
    skip_verify_bitrot: bool,
    use_mmap_read: bool,
    data_shards: usize,
    parity_shards: usize,
    mode: BitrotReaderSetupMode,
) {
    fill_deferred_bitrot_readers_with_frame_size(
        setup,
        files,
        disks,
        bucket,
        object,
        part_number,
        read_offset,
        read_length,
        shard_size,
        shard_size,
        checksum_algo,
        skip_verify_bitrot,
        use_mmap_read,
        data_shards,
        parity_shards,
        mode,
    );
}

#[allow(clippy::too_many_arguments)]
pub(in crate::set_disk) fn fill_deferred_bitrot_readers_with_frame_size(
    setup: &mut BitrotReaderSetup,
    files: &[FileInfo],
    disks: &[Option<DiskStore>],
    bucket: &str,
    object: &str,
    part_number: usize,
    read_offset: usize,
    read_length: usize,
    shard_size: usize,
    frame_size: usize,
    checksum_algo: HashAlgorithm,
    skip_verify_bitrot: bool,
    use_mmap_read: bool,
    data_shards: usize,
    parity_shards: usize,
    mode: BitrotReaderSetupMode,
) {
    fill_deferred_bitrot_readers_with_frame_size_and_skip(
        setup,
        files,
        disks,
        bucket,
        object,
        part_number,
        read_offset,
        read_length,
        shard_size,
        frame_size,
        checksum_algo,
        skip_verify_bitrot,
        use_mmap_read,
        data_shards,
        parity_shards,
        mode,
        &[],
    );
}

#[allow(clippy::too_many_arguments)]
fn fill_deferred_bitrot_readers_with_frame_size_and_skip(
    setup: &mut BitrotReaderSetup,
    files: &[FileInfo],
    disks: &[Option<DiskStore>],
    bucket: &str,
    object: &str,
    part_number: usize,
    read_offset: usize,
    read_length: usize,
    shard_size: usize,
    frame_size: usize,
    checksum_algo: HashAlgorithm,
    skip_verify_bitrot: bool,
    use_mmap_read: bool,
    data_shards: usize,
    parity_shards: usize,
    mode: BitrotReaderSetupMode,
    skip_eager_deferred: &[bool],
) {
    let has_quorum = if skip_eager_deferred.iter().any(|flag| *flag) {
        setup.available_shards() >= data_shards
    } else {
        setup.has_setup_quorum(data_shards, parity_shards, mode)
    };
    if !has_quorum {
        return;
    }

    // Every demand-bound lockstep reader needs a disposable, stripe-aligned
    // reopener. Otherwise a recovered slow data read can cancel and consume
    // the only parity reserve needed by a later degraded stripe.
    let demand_bound_lockstep = crate::erasure::coding::decode::get_lockstep_data_shards_only_enabled();
    let preserve_hedged_readers = !demand_bound_lockstep && read_length > shard_size;

    for idx in 0..disks.len() {
        if setup.attempted[idx] && (!preserve_hedged_readers || setup.readers[idx].is_none()) {
            continue;
        }

        if files[idx].data.is_none() && disks[idx].is_none() {
            continue;
        }

        let skip_eager = !setup.attempted[idx] && skip_eager_deferred.get(idx).copied().unwrap_or(false);
        let inline_data = files[idx].data.clone();
        let disk = disks[idx].clone();
        let disk_path = disk_shard_path(object, &files[idx], part_number);
        let path = disk_path.as_deref().unwrap_or(object);
        let reopener = (demand_bound_lockstep || preserve_hedged_readers || skip_eager).then(|| {
            deferred_reader_reopener_with_frame_size(
                inline_data.clone(),
                disk.clone(),
                bucket,
                path,
                read_offset,
                read_length,
                shard_size,
                frame_size,
                checksum_algo.clone(),
                skip_verify_bitrot,
                use_mmap_read,
            )
        });
        setup.deferred_reopeners[idx] = reopener;
        if setup.attempted[idx] {
            continue;
        }
        if skip_eager {
            // Keep deprioritized/hedged slow shards out of `setup.readers` so
            // `ParallelReader::read_lockstep` does not eagerly reopen them on
            // Stripe 0 while `data_shards` healthy readers are already ready.
            // `deferred_reopeners[idx]` remains available if a healthy shard
            // fails mid-stream and decode quorum drops below `data_shards`.
            setup.errors[idx] = None;
            continue;
        }
        let (reader, stripe_handle) = create_deferred_bitrot_reader_with_stripe_handle_and_frame_size(
            inline_data,
            disk,
            bucket,
            path,
            read_offset,
            read_length,
            shard_size,
            frame_size,
            checksum_algo.clone(),
            skip_verify_bitrot,
            use_mmap_read,
        );
        setup.retain_deferred_reader(idx, reader, stripe_handle);
    }

    // With the data-shards-only lockstep gate on (backlog#923), the GET decode
    // reads only the data shards while the object is healthy; a parity reader
    // is engaged on demand and must therefore stay unopened so its start
    // offset can be advanced to the failing stripe. A parity reader that was
    // opened eagerly during setup is pinned at the stripe-0 stream position
    // and could never be engaged mid-object, so swap it for an unopened
    // deferred reader carrying a stripe handle. The eager setup already proved
    // the shard is reachable; the ready/error bookkeeping that quorum decisions
    // rely on is left untouched.
    // Gate off (default): keep the eagerly opened parity readers exactly as
    // before — the lockstep path reads them on every stripe.
    if !demand_bound_lockstep {
        return;
    }
    for idx in data_shards..disks.len() {
        if setup.readers[idx].is_none() || setup.deferred_stripe_handles[idx].is_some() {
            continue;
        }

        let inline_data = files[idx].data.clone();
        let disk = disks[idx].clone();
        let disk_path = disk_shard_path(object, &files[idx], part_number);
        let path = disk_path.as_deref().unwrap_or(object);
        let reopener = demand_bound_lockstep.then(|| {
            deferred_reader_reopener_with_frame_size(
                inline_data.clone(),
                disk.clone(),
                bucket,
                path,
                read_offset,
                read_length,
                shard_size,
                frame_size,
                checksum_algo.clone(),
                skip_verify_bitrot,
                use_mmap_read,
            )
        });
        let (reader, stripe_handle) = create_deferred_bitrot_reader_with_stripe_handle_and_frame_size(
            inline_data,
            disk,
            bucket,
            path,
            read_offset,
            read_length,
            shard_size,
            frame_size,
            checksum_algo.clone(),
            skip_verify_bitrot,
            use_mmap_read,
        );
        setup.readers[idx] = Some(reader);
        setup.deferred_stripe_handles[idx] = Some(stripe_handle);
        setup.deferred_reopeners[idx] = reopener;
    }
}

pub(in crate::set_disk) fn record_bitrot_reader_setup_fanout(
    strategy: BitrotReaderSetupStrategy,
    mode: BitrotReaderSetupMode,
    setup: &BitrotReaderSetup,
    attribution: Option<BitrotReaderSetupAttribution>,
) {
    let strategy = strategy.as_str();
    let mode = mode.as_str();
    let scheduled = setup.scheduled_shards();
    let attempted = setup.attempted_shards();
    let ready = setup.available_shards();
    let failed = setup.completed_failed_shards();
    let deferred = setup.deferred_shards();
    rustfs_io_metrics::record_get_object_reader_setup_fanout(strategy, mode, scheduled, attempted, ready, failed, deferred);
    if let Some(attribution) = attribution {
        rustfs_io_metrics::record_get_object_reader_setup_fanout_by_size(
            attribution.path,
            strategy,
            mode,
            attribution.object_class,
            attribution.size_bucket,
            scheduled,
            attempted,
            ready,
            failed,
            deferred,
        );
    }
}

pub(in crate::set_disk) fn record_bitrot_reader_setup_strategy(
    strategy: BitrotReaderSetupStrategy,
    mode: BitrotReaderSetupMode,
    attribution: Option<BitrotReaderSetupAttribution>,
) {
    let strategy = strategy.as_str();
    let mode = mode.as_str();
    rustfs_io_metrics::record_get_object_reader_setup_strategy(strategy, mode);
    if let Some(attribution) = attribution {
        rustfs_io_metrics::record_get_object_reader_setup_strategy_by_size(
            attribution.path,
            strategy,
            mode,
            attribution.object_class,
            attribution.size_bucket,
        );
    }
}

#[cfg(unix)]
enum BatchPreadOutcome {
    Selected(Box<BitrotReaderSetup>),
    BudgetExhausted,
    NotEligible,
}

/// When all online shards are local and mmap-read is enabled, materialize
/// shard bytes through `batch_shard_pread_with_permits` instead of the
/// per-shard `open_disk_reader` path. Demand-bound reads add parity batches
/// only as needed, and every batch reserves its full in-flight byte budget
/// before allocating buffers.
#[cfg(unix)]
#[allow(clippy::too_many_arguments)]
async fn try_create_bitrot_readers_via_batch_pread_with_outcome(
    files: &[FileInfo],
    disks: &[Option<DiskStore>],
    bucket: &str,
    object: &str,
    part_number: usize,
    read_offset: usize,
    read_length: usize,
    shard_size: usize,
    frame_size: usize,
    checksum_algo: HashAlgorithm,
    skip_verify_bitrot: bool,
    data_shards: usize,
    parity_shards: usize,
    mode: BitrotReaderSetupMode,
    strategy: BitrotReaderSetupStrategy,
) -> BatchPreadOutcome {
    use crate::disk::local::batch_shard_pread_with_permits;
    use crate::set_disk::core::read_budget::global_in_flight_read_budget;
    use rustfs_io_metrics::{LocalBatchReadDecision, record_local_batch_read_decision};
    use std::io::Cursor;

    // Scoped q reads retain the normal source's disk admission and memory
    // receipts; the foreground batch worker does not carry resource units.
    if frame_size != shard_size && crate::disk::has_resource_io_scope() {
        return BatchPreadOutcome::NotEligible;
    }

    let prepare_started = rustfs_io_metrics::get_stage_metrics_enabled().then(std::time::Instant::now);
    let record_decision = |decision| {
        record_local_batch_read_decision(decision, prepare_started.map(|started| started.elapsed()));
    };
    let (adj_off, adj_len) =
        bitrot_encoded_range_with_frame_size(read_offset, read_length, shard_size, frame_size, checksum_algo.clone());
    if adj_len > object_mmap_read_max_length() {
        record_decision(LocalBatchReadDecision::ReadCapExceeded);
        return BatchPreadOutcome::NotEligible;
    }

    let mut batch_items = Vec::new();
    let mut shard_path = String::new();
    let mut previous_data_dir = None;
    for (idx, disk_op) in disks.iter().enumerate() {
        if files.get(idx).is_some_and(|fi| fi.data.is_some()) {
            record_decision(LocalBatchReadDecision::InlineData);
            return BatchPreadOutcome::NotEligible;
        }
        if let Some(disk) = disk_op.as_ref() {
            let data_dir = files[idx].data_dir.unwrap_or_default();
            if previous_data_dir != Some(data_dir) {
                shard_path = format!("{object}/{data_dir}/part.{part_number}");
                previous_data_dir = Some(data_dir);
            }
            match disk.get_object_path_for_io_if_local(bucket, &shard_path) {
                Some(Ok(p)) => batch_items.push((idx, p)),
                Some(Err(_)) => {
                    record_decision(LocalBatchReadDecision::InvalidPath);
                    return BatchPreadOutcome::NotEligible;
                }
                None => {
                    record_decision(LocalBatchReadDecision::NonLocalShard);
                    return BatchPreadOutcome::NotEligible;
                }
            }
        }
    }

    drop(shard_path);

    if batch_items.is_empty() {
        record_decision(LocalBatchReadDecision::NoLocalShards);
        return BatchPreadOutcome::NotEligible;
    }

    // Legacy lockstep consumes every shard, so retain its coalesced batch for
    // longer spans. A bounded q window always decodes on demand, independently
    // of the full-object policy, and must leave healthy parity unopened.
    let bounded_quantized_read = frame_size != shard_size && read_length <= shard_size;
    let data_first = strategy != BitrotReaderSetupStrategy::AllShards
        && (bounded_quantized_read
            || crate::erasure::coding::decode::get_lockstep_data_shards_only_with_deferred_parity_enabled());
    let mut setup = BitrotReaderSetup::new(disks.len());
    for (idx, disk) in disks.iter().enumerate() {
        if disk.is_none() {
            setup.mark_scheduled(idx);
            setup.apply_reader_result(idx, Ok(None));
        }
    }
    let mut batch_size = if data_first {
        batch_items.iter().take_while(|(idx, _)| *idx < data_shards).count()
    } else {
        batch_items.len()
    };
    let mut pending = batch_items.into_iter();
    let mut selected_recorded = false;
    loop {
        let count = batch_size.min(pending.len());
        if count != 0 {
            let Some(permits) = global_in_flight_read_budget().try_reserve_uniform_batch(adj_len, count) else {
                // Drop any shard readers materialized in earlier loop rounds so
                // their permits return to the global budget before falling back
                // to the streaming path.
                drop(setup);
                if !selected_recorded {
                    record_decision(LocalBatchReadDecision::ReadCapExceeded);
                }
                return BatchPreadOutcome::BudgetExhausted;
            };
            if !selected_recorded {
                record_decision(LocalBatchReadDecision::Selected);
                selected_recorded = true;
            }
            let mut indices = smallvec::SmallVec::<usize, MAX_ERASURE_SET_DRIVE_COUNT>::with_capacity(count);
            let mut requests = Vec::with_capacity(count);
            for ((idx, path), permit) in pending.by_ref().take(count).zip(permits) {
                setup.mark_scheduled(idx);
                indices.push(idx);
                #[cfg(test)]
                disk_call_counters::record(object, disk_call_counters::KIND_DISK_SHARD_OPEN, idx);
                requests.push((path, adj_off, adj_len, permit));
            }
            for (idx, result) in indices.into_iter().zip(batch_shard_pread_with_permits(requests).await) {
                let result = result.map(|bytes| {
                    Some(BitrotReader::new_with_frame_size(
                        ShardReader::InMemory(Cursor::new(bytes)),
                        shard_size,
                        frame_size,
                        checksum_algo.clone(),
                        skip_verify_bitrot,
                    ))
                });
                setup.apply_reader_result(idx, result);
            }
        }
        if !data_first || setup.has_setup_quorum(data_shards, parity_shards, mode) || pending.len() == 0 {
            break;
        }
        // A missing/corrupt data file needs replacement parity. Reuse the
        // canonical target, including the extra verification source required
        // for reconstruction, and retry only the outstanding deficit.
        batch_size = setup
            .scheduling_target(data_shards, parity_shards, mode)
            .saturating_sub(setup.available_shards());
    }

    if !selected_recorded {
        record_decision(LocalBatchReadDecision::Selected);
    }
    // Only charge the shared payload once. Missing or deferred data slots
    // do not carry a batch permit and must use the normal read budget.
    setup.data_shards_budgeted = setup
        .ready
        .get(..data_shards)
        .is_some_and(|slots| slots.iter().all(|ready| *ready));
    BatchPreadOutcome::Selected(Box::new(setup))
}

#[cfg(not(unix))]
#[allow(clippy::too_many_arguments)]
async fn try_create_bitrot_readers_via_batch_pread_unsupported() {
    rustfs_io_metrics::record_local_batch_read_decision(rustfs_io_metrics::LocalBatchReadDecision::UnsupportedPlatform, None);
}

#[cfg(all(test, not(unix)))]
#[allow(clippy::too_many_arguments)]
async fn try_create_bitrot_readers_via_batch_pread(
    _files: &[FileInfo],
    _disks: &[Option<DiskStore>],
    _bucket: &str,
    _object: &str,
    _part_number: usize,
    _read_offset: usize,
    _read_length: usize,
    _shard_size: usize,
    _frame_size: usize,
    _checksum_algo: HashAlgorithm,
    _skip_verify_bitrot: bool,
    _data_shards: usize,
    _parity_shards: usize,
    _mode: BitrotReaderSetupMode,
    _strategy: BitrotReaderSetupStrategy,
) -> Option<BitrotReaderSetup> {
    try_create_bitrot_readers_via_batch_pread_unsupported().await;
    None
}

#[cfg(all(test, unix))]
#[allow(clippy::too_many_arguments)]
async fn try_create_bitrot_readers_via_batch_pread(
    files: &[FileInfo],
    disks: &[Option<DiskStore>],
    bucket: &str,
    object: &str,
    part_number: usize,
    read_offset: usize,
    read_length: usize,
    shard_size: usize,
    frame_size: usize,
    checksum_algo: HashAlgorithm,
    skip_verify_bitrot: bool,
    data_shards: usize,
    parity_shards: usize,
    mode: BitrotReaderSetupMode,
    strategy: BitrotReaderSetupStrategy,
) -> Option<BitrotReaderSetup> {
    match try_create_bitrot_readers_via_batch_pread_with_outcome(
        files,
        disks,
        bucket,
        object,
        part_number,
        read_offset,
        read_length,
        shard_size,
        frame_size,
        checksum_algo,
        skip_verify_bitrot,
        data_shards,
        parity_shards,
        mode,
        strategy,
    )
    .await
    {
        BatchPreadOutcome::Selected(setup) => Some(*setup),
        BatchPreadOutcome::BudgetExhausted | BatchPreadOutcome::NotEligible => None,
    }
}

#[allow(dead_code, reason = "compatibility wrapper for the legacy shard geometry")]
#[allow(clippy::too_many_arguments)]
pub(in crate::set_disk) async fn create_bitrot_readers_until_quorum_all_shards(
    files: &[FileInfo],
    disks: &[Option<DiskStore>],
    bucket: &str,
    object: &str,
    part_number: usize,
    read_offset: usize,
    read_length: usize,
    shard_size: usize,
    checksum_algo: HashAlgorithm,
    skip_verify_bitrot: bool,
    use_mmap_read: bool,
    data_shards: usize,
    parity_shards: usize,
    mode: BitrotReaderSetupMode,
    stage_metrics: Option<BitrotReaderStageMetrics>,
    attribution: Option<BitrotReaderSetupAttribution>,
) -> BitrotReaderSetup {
    create_bitrot_readers_until_quorum_all_shards_with_frame_size(
        files,
        disks,
        bucket,
        object,
        part_number,
        read_offset,
        read_length,
        shard_size,
        shard_size,
        checksum_algo,
        skip_verify_bitrot,
        use_mmap_read,
        data_shards,
        parity_shards,
        mode,
        stage_metrics,
        attribution,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(in crate::set_disk) async fn create_bitrot_readers_until_quorum_all_shards_with_frame_size(
    files: &[FileInfo],
    disks: &[Option<DiskStore>],
    bucket: &str,
    object: &str,
    part_number: usize,
    read_offset: usize,
    read_length: usize,
    shard_size: usize,
    frame_size: usize,
    checksum_algo: HashAlgorithm,
    skip_verify_bitrot: bool,
    use_mmap_read: bool,
    data_shards: usize,
    parity_shards: usize,
    mode: BitrotReaderSetupMode,
    stage_metrics: Option<BitrotReaderStageMetrics>,
    attribution: Option<BitrotReaderSetupAttribution>,
) -> BitrotReaderSetup {
    let strategy = BitrotReaderSetupStrategy::AllShards;
    let mut setup = BitrotReaderSetup::new(disks.len());
    let mut reader_tasks: FuturesUnordered<BitrotReaderTask<'_>> = FuturesUnordered::new();
    let stage_metrics = stage_metrics.filter(|_| rustfs_io_metrics::get_stage_metrics_enabled());

    record_bitrot_reader_setup_strategy(strategy, mode, attribution);

    let deprioritized: smallvec::SmallVec<bool, MAX_ERASURE_SET_DRIVE_COUNT> = disks
        .iter()
        .enumerate()
        .map(|(idx, disk)| {
            files.get(idx).is_none_or(|file| file.data.is_none()) && disk_deprioritized_for_read_setup(disk.as_ref())
        })
        .collect();
    let non_deprioritized_candidates = disks
        .iter()
        .enumerate()
        .filter(|(idx, disk)| !deprioritized[*idx] && (files.get(*idx).is_some_and(|file| file.data.is_some()) || disk.is_some()))
        .count();
    let defer_deprioritized = non_deprioritized_candidates >= data_shards && deprioritized.iter().any(|flag| *flag);

    let schedule_stage_start = stage_metrics.map(|_| Instant::now());
    for (idx, &is_deprioritized) in deprioritized.iter().enumerate() {
        if defer_deprioritized && is_deprioritized {
            continue;
        }
        schedule_bitrot_reader_task_with_frame_size(
            &mut reader_tasks,
            &mut setup,
            idx,
            files,
            disks,
            bucket,
            object,
            part_number,
            read_offset,
            read_length,
            shard_size,
            frame_size,
            checksum_algo.clone(),
            skip_verify_bitrot,
            use_mmap_read,
            stage_metrics,
        );
    }
    if let Some(stage_metrics) = stage_metrics {
        record_get_stage_duration_if_enabled(stage_metrics.path, GET_STAGE_READER_SETUP_SCHEDULE, schedule_stage_start);
    }

    const VERIFY_RECONSTRUCTION_SETUP_GRACE: Duration = Duration::from_millis(350);
    let wait_quorum_stage_start = stage_metrics.map(|_| Instant::now());
    let mut verification_grace_deadline: Option<tokio::time::Instant> = None;
    let mut verification_grace_expired = false;
    loop {
        if reader_tasks.is_empty() {
            break;
        }
        let next = if let Some(deadline) = verification_grace_deadline {
            tokio::select! {
                biased;
                item = reader_tasks.next() => item,
                _ = tokio::time::sleep_until(deadline) => {
                    verification_grace_expired = true;
                    break;
                }
            }
        } else {
            reader_tasks.next().await
        };
        let Some((idx, result)) = next else {
            break;
        };
        setup.apply_reader_result(idx, result);

        if setup.has_setup_quorum(data_shards, parity_shards, mode) {
            break;
        }
        if defer_deprioritized && setup.available_shards().saturating_add(setup.pending_scheduled_shards()) < data_shards {
            for dep_idx in 0..disks.len() {
                if !setup.scheduled[dep_idx] {
                    schedule_bitrot_reader_task_with_frame_size(
                        &mut reader_tasks,
                        &mut setup,
                        dep_idx,
                        files,
                        disks,
                        bucket,
                        object,
                        part_number,
                        read_offset,
                        read_length,
                        shard_size,
                        frame_size,
                        checksum_algo.clone(),
                        skip_verify_bitrot,
                        use_mmap_read,
                        stage_metrics,
                    );
                }
            }
        }
        if verification_grace_deadline.is_none()
            && mode == BitrotReaderSetupMode::VerifyReconstruction
            && setup.available_shards() >= data_shards
            && !reader_tasks.is_empty()
        {
            verification_grace_deadline = Some(tokio::time::Instant::now() + VERIFY_RECONSTRUCTION_SETUP_GRACE);
        }
    }
    if let Some(stage_metrics) = stage_metrics {
        record_get_stage_duration_if_enabled(stage_metrics.path, GET_STAGE_READER_SETUP_WAIT_QUORUM, wait_quorum_stage_start);
    }

    let mut skip_eager_deferred = deprioritized;
    if verification_grace_expired {
        for (idx, disk) in disks.iter().enumerate() {
            if setup.scheduled[idx] && !setup.attempted[idx] {
                skip_eager_deferred[idx] = true;
                record_abandoned_read_setup_straggler(disk.as_ref());
            }
        }
    }
    fill_deferred_bitrot_readers_with_frame_size_and_skip(
        &mut setup,
        files,
        disks,
        bucket,
        object,
        part_number,
        read_offset,
        read_length,
        shard_size,
        frame_size,
        checksum_algo,
        skip_verify_bitrot,
        use_mmap_read,
        data_shards,
        parity_shards,
        mode,
        &skip_eager_deferred,
    );
    let drop_pending_stage_start = stage_metrics.map(|_| Instant::now());
    drop(reader_tasks);
    if let Some(stage_metrics) = stage_metrics {
        record_get_stage_duration_if_enabled(stage_metrics.path, GET_STAGE_READER_SETUP_DROP_PENDING, drop_pending_stage_start);
    }
    record_bitrot_reader_setup_fanout(strategy, mode, &setup, attribution);

    setup
}

#[allow(clippy::too_many_arguments)]
#[allow(dead_code, reason = "asserted by this file's tests (backlog#1823)")]
pub(in crate::set_disk) async fn create_bitrot_readers_until_quorum(
    files: &[FileInfo],
    disks: &[Option<DiskStore>],
    bucket: &str,
    object: &str,
    part_number: usize,
    read_offset: usize,
    read_length: usize,
    shard_size: usize,
    checksum_algo: HashAlgorithm,
    skip_verify_bitrot: bool,
    use_mmap_read: bool,
    data_shards: usize,
    parity_shards: usize,
    mode: BitrotReaderSetupMode,
    stage_metrics: Option<BitrotReaderStageMetrics>,
    attribution: Option<BitrotReaderSetupAttribution>,
) -> BitrotReaderSetup {
    create_bitrot_readers_until_quorum_with_preference_and_frame_size(
        files,
        disks,
        bucket,
        object,
        part_number,
        read_offset,
        read_length,
        shard_size,
        shard_size,
        checksum_algo,
        skip_verify_bitrot,
        use_mmap_read,
        data_shards,
        parity_shards,
        mode,
        false,
        stage_metrics,
        attribution,
    )
    .await
}

#[allow(dead_code, reason = "compatibility wrapper for the legacy shard geometry")]
#[allow(clippy::too_many_arguments)]
pub(in crate::set_disk) async fn create_bitrot_readers_until_quorum_with_preference(
    files: &[FileInfo],
    disks: &[Option<DiskStore>],
    bucket: &str,
    object: &str,
    part_number: usize,
    read_offset: usize,
    read_length: usize,
    shard_size: usize,
    checksum_algo: HashAlgorithm,
    skip_verify_bitrot: bool,
    use_mmap_read: bool,
    data_shards: usize,
    parity_shards: usize,
    mode: BitrotReaderSetupMode,
    prefer_data_blocks_first: bool,
    stage_metrics: Option<BitrotReaderStageMetrics>,
    attribution: Option<BitrotReaderSetupAttribution>,
) -> BitrotReaderSetup {
    create_bitrot_readers_until_quorum_with_preference_and_frame_size(
        files,
        disks,
        bucket,
        object,
        part_number,
        read_offset,
        read_length,
        shard_size,
        shard_size,
        checksum_algo,
        skip_verify_bitrot,
        use_mmap_read,
        data_shards,
        parity_shards,
        mode,
        prefer_data_blocks_first,
        stage_metrics,
        attribution,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(in crate::set_disk) async fn create_bitrot_readers_until_quorum_with_preference_and_frame_size(
    files: &[FileInfo],
    disks: &[Option<DiskStore>],
    bucket: &str,
    object: &str,
    part_number: usize,
    read_offset: usize,
    read_length: usize,
    shard_size: usize,
    frame_size: usize,
    checksum_algo: HashAlgorithm,
    skip_verify_bitrot: bool,
    use_mmap_read: bool,
    data_shards: usize,
    parity_shards: usize,
    mode: BitrotReaderSetupMode,
    prefer_data_blocks_first: bool,
    stage_metrics: Option<BitrotReaderStageMetrics>,
    attribution: Option<BitrotReaderSetupAttribution>,
) -> BitrotReaderSetup {
    let strategy = get_bitrot_reader_setup_strategy(mode, prefer_data_blocks_first);

    let batch_read_enabled = if !use_mmap_read {
        rustfs_io_metrics::record_local_batch_read_decision(rustfs_io_metrics::LocalBatchReadDecision::MmapDisabled, None);
        false
    } else if matches!(
        crate::set_disk::get_object_read_policy(),
        crate::set_disk::GetObjectReadPolicy::CopySource
    ) {
        rustfs_io_metrics::record_local_batch_read_decision(rustfs_io_metrics::LocalBatchReadDecision::CopySource, None);
        false
    } else {
        true
    };
    let use_mmap_read = if batch_read_enabled {
        #[cfg(unix)]
        {
            match try_create_bitrot_readers_via_batch_pread_with_outcome(
                files,
                disks,
                bucket,
                object,
                part_number,
                read_offset,
                read_length,
                shard_size,
                frame_size,
                checksum_algo.clone(),
                skip_verify_bitrot,
                data_shards,
                parity_shards,
                mode,
                strategy,
            )
            .await
            {
                BatchPreadOutcome::Selected(mut setup) => {
                    record_bitrot_reader_setup_strategy(strategy, mode, attribution);
                    fill_deferred_bitrot_readers_with_frame_size(
                        &mut setup,
                        files,
                        disks,
                        bucket,
                        object,
                        part_number,
                        read_offset,
                        read_length,
                        shard_size,
                        frame_size,
                        checksum_algo,
                        skip_verify_bitrot,
                        use_mmap_read,
                        data_shards,
                        parity_shards,
                        mode,
                    );
                    record_bitrot_reader_setup_fanout(strategy, mode, &setup, attribution);
                    return *setup;
                }
                BatchPreadOutcome::BudgetExhausted => {
                    // Fall straight through to the bounded streaming reader path
                    // instead of re-attempting per-shard in-memory mmap copies.
                    false
                }
                BatchPreadOutcome::NotEligible => use_mmap_read,
            }
        }
        #[cfg(not(unix))]
        {
            try_create_bitrot_readers_via_batch_pread_unsupported().await;
            use_mmap_read
        }
    } else {
        use_mmap_read
    };

    if strategy == BitrotReaderSetupStrategy::AllShards {
        return create_bitrot_readers_until_quorum_all_shards_with_frame_size(
            files,
            disks,
            bucket,
            object,
            part_number,
            read_offset,
            read_length,
            shard_size,
            frame_size,
            checksum_algo,
            skip_verify_bitrot,
            use_mmap_read,
            data_shards,
            parity_shards,
            mode,
            stage_metrics,
            attribution,
        )
        .await;
    }

    let mut setup = BitrotReaderSetup::new(disks.len());
    let mut reader_tasks: FuturesUnordered<BitrotReaderTask<'_>> = FuturesUnordered::new();
    let total_shards = disks.len();
    let stage_metrics = stage_metrics.filter(|_| rustfs_io_metrics::get_stage_metrics_enabled());

    record_bitrot_reader_setup_strategy(strategy, mode, attribution);

    let schedule_stage_start = stage_metrics.map(|_| Instant::now());
    let deprioritized: smallvec::SmallVec<bool, MAX_ERASURE_SET_DRIVE_COUNT> = disks
        .iter()
        .enumerate()
        .map(|(idx, disk)| {
            files.get(idx).is_none_or(|file| file.data.is_none()) && disk_deprioritized_for_read_setup(disk.as_ref())
        })
        .collect();
    let initial_target = setup.setup_target(data_shards, parity_shards, mode);
    let data_end = data_shards.min(total_shards);
    let initial_indices: smallvec::SmallVec<usize, MAX_ERASURE_SET_DRIVE_COUNT> = if deprioritized.iter().any(|flag| *flag) {
        (0..data_end)
            .filter(|&idx| !deprioritized[idx])
            .chain((data_shards..total_shards).filter(|&idx| !deprioritized[idx]))
            .chain((0..data_end).filter(|&idx| deprioritized[idx]))
            .chain((data_shards..total_shards).filter(|&idx| deprioritized[idx]))
            .take(initial_target.min(total_shards))
            .collect()
    } else {
        (0..initial_target.min(data_end)).collect()
    };
    for idx in initial_indices {
        schedule_bitrot_reader_task_with_frame_size(
            &mut reader_tasks,
            &mut setup,
            idx,
            files,
            disks,
            bucket,
            object,
            part_number,
            read_offset,
            read_length,
            shard_size,
            frame_size,
            checksum_algo.clone(),
            skip_verify_bitrot,
            use_mmap_read,
            stage_metrics,
        );
    }
    if let Some(stage_metrics) = stage_metrics {
        record_get_stage_duration_if_enabled(stage_metrics.path, GET_STAGE_READER_SETUP_SCHEDULE, schedule_stage_start);
    }

    let wait_quorum_stage_start = stage_metrics.map(|_| Instant::now());
    const READ_SETUP_HEDGE_DELAY: Duration = Duration::from_millis(200);
    const VERIFY_RECONSTRUCTION_SETUP_GRACE: Duration = Duration::from_millis(350);
    let mut hedged_parity = false;
    let hedge_deadline = tokio::time::Instant::now() + READ_SETUP_HEDGE_DELAY;
    let mut verification_grace_deadline: Option<tokio::time::Instant> = None;
    let mut verification_grace_expired = false;
    loop {
        if reader_tasks.is_empty() {
            break;
        }
        let allow_deprioritized_hedge = setup.available_shards() < data_shards;
        let next = if !hedged_parity
            && next_unscheduled_reader_index_prioritized(
                &setup,
                total_shards,
                data_shards,
                &deprioritized,
                allow_deprioritized_hedge,
            )
            .is_some()
        {
            tokio::select! {
                biased;
                item = reader_tasks.next() => item,
                _ = tokio::time::sleep_until(hedge_deadline) => {
                    hedged_parity = true;
                    // Speculatively open remaining shards when pending opens stall
                    // on a slow peer so quorum completes once `data_shards` healthy readers are ready.
                    while let Some(next_idx) = next_unscheduled_reader_index_prioritized(
                        &setup,
                        total_shards,
                        data_shards,
                        &deprioritized,
                        allow_deprioritized_hedge,
                    ) {
                        schedule_bitrot_reader_task_with_frame_size(
                            &mut reader_tasks,
                            &mut setup,
                            next_idx,
                            files,
                            disks,
                            bucket,
                            object,
                            part_number,
                            read_offset,
                            read_length,
                            shard_size,
                            frame_size,
                            checksum_algo.clone(),
                            skip_verify_bitrot,
                            use_mmap_read,
                            stage_metrics,
                        );
                    }
                    if verification_grace_deadline.is_none()
                        && mode == BitrotReaderSetupMode::VerifyReconstruction
                        && setup.available_shards() >= data_shards
                        && !reader_tasks.is_empty()
                    {
                        verification_grace_deadline = Some(tokio::time::Instant::now() + VERIFY_RECONSTRUCTION_SETUP_GRACE);
                    }
                    continue;
                }
            }
        } else if let Some(deadline) = verification_grace_deadline {
            tokio::select! {
                biased;
                item = reader_tasks.next() => item,
                _ = tokio::time::sleep_until(deadline) => {
                    verification_grace_expired = true;
                    break;
                }
            }
        } else {
            reader_tasks.next().await
        };
        let Some((idx, result)) = next else {
            break;
        };
        setup.apply_reader_result(idx, result);

        if setup.has_setup_quorum(data_shards, parity_shards, mode) {
            break;
        }
        if verification_grace_deadline.is_none()
            && mode == BitrotReaderSetupMode::VerifyReconstruction
            && setup.available_shards() >= data_shards
            && !reader_tasks.is_empty()
        {
            verification_grace_deadline = Some(tokio::time::Instant::now() + VERIFY_RECONSTRUCTION_SETUP_GRACE);
        }

        let target = setup.scheduling_target(data_shards, parity_shards, mode);
        let allow_deprioritized_refill = setup.available_shards() < data_shards;
        while setup.available_shards().saturating_add(setup.pending_scheduled_shards()) < target {
            let Some(next_idx) = next_unscheduled_reader_index_prioritized(
                &setup,
                total_shards,
                data_shards,
                &deprioritized,
                allow_deprioritized_refill,
            ) else {
                break;
            };
            schedule_bitrot_reader_task_with_frame_size(
                &mut reader_tasks,
                &mut setup,
                next_idx,
                files,
                disks,
                bucket,
                object,
                part_number,
                read_offset,
                read_length,
                shard_size,
                frame_size,
                checksum_algo.clone(),
                skip_verify_bitrot,
                use_mmap_read,
                stage_metrics,
            );
        }
    }
    if let Some(stage_metrics) = stage_metrics {
        record_get_stage_duration_if_enabled(stage_metrics.path, GET_STAGE_READER_SETUP_WAIT_QUORUM, wait_quorum_stage_start);
    }

    let mut skip_eager_deferred = deprioritized;
    if hedged_parity || verification_grace_expired {
        for (idx, disk) in disks.iter().enumerate() {
            if setup.scheduled[idx] && !setup.attempted[idx] {
                skip_eager_deferred[idx] = true;
                record_abandoned_read_setup_straggler(disk.as_ref());
            }
        }
    }
    fill_deferred_bitrot_readers_with_frame_size_and_skip(
        &mut setup,
        files,
        disks,
        bucket,
        object,
        part_number,
        read_offset,
        read_length,
        shard_size,
        frame_size,
        checksum_algo,
        skip_verify_bitrot,
        use_mmap_read,
        data_shards,
        parity_shards,
        mode,
        &skip_eager_deferred,
    );
    let drop_pending_stage_start = stage_metrics.map(|_| Instant::now());
    drop(reader_tasks);
    if let Some(stage_metrics) = stage_metrics {
        record_get_stage_duration_if_enabled(stage_metrics.path, GET_STAGE_READER_SETUP_DROP_PENDING, drop_pending_stage_start);
    }
    record_bitrot_reader_setup_fanout(strategy, mode, &setup, attribution);

    setup
}

#[allow(dead_code, reason = "compatibility wrapper for the legacy shard geometry")]
#[allow(clippy::too_many_arguments)]
pub(in crate::set_disk) async fn create_data_block_bitrot_readers(
    files: &[FileInfo],
    disks: &[Option<DiskStore>],
    bucket: &str,
    object: &str,
    part_number: usize,
    read_offset: usize,
    read_length: usize,
    shard_size: usize,
    checksum_algo: HashAlgorithm,
    skip_verify_bitrot: bool,
    use_mmap_read: bool,
    data_shards: usize,
) -> BitrotReaderSetup {
    create_data_block_bitrot_readers_with_frame_size(
        files,
        disks,
        bucket,
        object,
        part_number,
        read_offset,
        read_length,
        shard_size,
        shard_size,
        checksum_algo,
        skip_verify_bitrot,
        use_mmap_read,
        data_shards,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(in crate::set_disk) async fn create_data_block_bitrot_readers_with_frame_size(
    files: &[FileInfo],
    disks: &[Option<DiskStore>],
    bucket: &str,
    object: &str,
    part_number: usize,
    read_offset: usize,
    read_length: usize,
    shard_size: usize,
    frame_size: usize,
    checksum_algo: HashAlgorithm,
    skip_verify_bitrot: bool,
    use_mmap_read: bool,
    data_shards: usize,
) -> BitrotReaderSetup {
    let strategy = BitrotReaderSetupStrategy::DataBlocksOnly;
    let total_shards = disks.len().min(files.len());
    let mut setup = BitrotReaderSetup::new(total_shards);
    let data_end = data_shards.min(total_shards);
    if disks[..data_end]
        .iter()
        .enumerate()
        .any(|(idx, disk)| files[idx].data.is_none() && disk_deprioritized_for_read_setup(disk.as_ref()))
    {
        record_bitrot_reader_setup_fanout(strategy, BitrotReaderSetupMode::ReadQuorum, &setup, None);
        return setup;
    }

    let mut reader_tasks: FuturesUnordered<BitrotReaderTask<'_>> = FuturesUnordered::new();
    let stage_metrics_enabled = rustfs_io_metrics::get_stage_metrics_enabled();
    let reader_stage_metrics = stage_metrics_enabled.then_some(DIRECT_MEMORY_BITROT_READER_STAGE_METRICS);
    let has_remote_data_shard = disks[..data_end]
        .iter()
        .any(|disk| disk.as_ref().is_some_and(|disk| !disk.is_local()));

    rustfs_io_metrics::record_get_object_reader_setup_strategy(strategy.as_str(), BitrotReaderSetupMode::ReadQuorum.as_str());

    let schedule_stage_start = get_stage_timer_if_enabled(stage_metrics_enabled);
    for idx in 0..data_end {
        schedule_bitrot_reader_task_with_frame_size(
            &mut reader_tasks,
            &mut setup,
            idx,
            files,
            disks,
            bucket,
            object,
            part_number,
            read_offset,
            read_length,
            shard_size,
            frame_size,
            checksum_algo.clone(),
            skip_verify_bitrot,
            use_mmap_read,
            reader_stage_metrics,
        );
    }
    record_get_stage_duration_if_enabled(GET_OBJECT_PATH_DIRECT_MEMORY, GET_STAGE_READER_SETUP_SCHEDULE, schedule_stage_start);

    const DIRECT_DATA_BLOCKS_REMOTE_SETUP_TIMEOUT: Duration = Duration::from_millis(500);
    let wait_quorum_stage_start = get_stage_timer_if_enabled(stage_metrics_enabled);
    let remote_deadline = has_remote_data_shard.then(|| tokio::time::Instant::now() + DIRECT_DATA_BLOCKS_REMOTE_SETUP_TIMEOUT);
    let mut remote_timed_out = false;
    loop {
        let next = if let Some(deadline) = remote_deadline {
            tokio::select! {
                biased;
                item = reader_tasks.next() => item,
                _ = tokio::time::sleep_until(deadline) => {
                    remote_timed_out = true;
                    break;
                }
            }
        } else {
            reader_tasks.next().await
        };
        let Some((idx, result)) = next else {
            break;
        };
        setup.apply_reader_result(idx, result);
        if setup.available_data_shards(data_shards) >= data_shards {
            break;
        }
    }
    if remote_timed_out {
        for (idx, disk) in disks[..data_end].iter().enumerate() {
            if setup.scheduled[idx] && !setup.attempted[idx] {
                record_abandoned_read_setup_straggler(disk.as_ref());
            }
        }
    }
    record_get_stage_duration_if_enabled(
        GET_OBJECT_PATH_DIRECT_MEMORY,
        GET_STAGE_READER_SETUP_WAIT_QUORUM,
        wait_quorum_stage_start,
    );

    let drop_pending_stage_start = get_stage_timer_if_enabled(stage_metrics_enabled);
    drop(reader_tasks);
    record_get_stage_duration_if_enabled(
        GET_OBJECT_PATH_DIRECT_MEMORY,
        GET_STAGE_READER_SETUP_DROP_PENDING,
        drop_pending_stage_start,
    );

    // The direct-memory path only consumes the data shard readers. If one of
    // them is missing, the caller falls back to the regular GET path.
    record_bitrot_reader_setup_fanout(strategy, BitrotReaderSetupMode::ReadQuorum, &setup, None);

    setup
}

#[allow(dead_code, reason = "asserted by this file's tests (backlog#1823)")]
pub(in crate::set_disk) async fn collect_read_multiple_results<F>(
    tasks: Vec<F>,
    read_quorum: usize,
) -> std::result::Result<(Vec<Option<Vec<ReadMultipleResp>>>, Vec<Option<DiskError>>), ()>
where
    F: Future<Output = disk::error::Result<Vec<ReadMultipleResp>>> + Send + 'static,
{
    let mut responses = vec![None; tasks.len()];
    let mut errors = vec![Some(DiskError::DiskNotFound); tasks.len()];
    let mut successful_responses = 0usize;
    let mut pending = tasks.len();
    let mut join_set = JoinSet::new();

    for (index, task) in tasks.into_iter().enumerate() {
        join_set.spawn(async move { (index, task.await) });
    }

    while let Some(join_result) = join_set.join_next().await {
        pending = pending.saturating_sub(1);

        match join_result {
            Ok((index, Ok(resp))) => {
                responses[index] = Some(resp);
                errors[index] = None;
                successful_responses += 1;
            }
            Ok((index, Err(err))) => {
                errors[index] = Some(err);
            }
            Err(_) => {}
        }

        if successful_responses + pending < read_quorum {
            return Err(());
        }
    }

    Ok((responses, errors))
}

pub(in crate::set_disk) async fn collect_read_parts_results<F>(
    tasks: Vec<F>,
    read_quorum: usize,
) -> std::result::Result<(Vec<Option<Vec<ObjectPartInfo>>>, Vec<Option<DiskError>>), ()>
where
    F: Future<Output = disk::error::Result<Vec<ObjectPartInfo>>> + Send + 'static,
{
    let mut responses = vec![None; tasks.len()];
    let mut errors = vec![Some(DiskError::DiskNotFound); tasks.len()];
    let mut successful_responses = 0usize;
    let mut pending = tasks.len();
    let mut join_set = JoinSet::new();

    for (index, task) in tasks.into_iter().enumerate() {
        join_set.spawn(async move { (index, task.await) });
    }

    while let Some(join_result) = join_set.join_next().await {
        pending = pending.saturating_sub(1);

        match join_result {
            Ok((index, Ok(resp))) => {
                responses[index] = Some(resp);
                errors[index] = None;
                successful_responses += 1;
            }
            Ok((index, Err(err))) => {
                errors[index] = Some(err);
            }
            Err(_) => {}
        }

        if successful_responses + pending < read_quorum {
            return Err(());
        }
    }

    Ok((responses, errors))
}

// ===========================================================================
// Shared metadata/erasure read primitives (relocated verbatim from
// set_disk/read.rs, P5 step 3, tracking backlog#815, issue backlog#820).
// The object-read operation itself (get_object_*, read_version_optimized, the
// metadata cache) stays in read.rs and reaches these through the SetDisks core.
// ===========================================================================

impl SetDisks {
    pub(in crate::set_disk) async fn read_parts(
        disks: &[Option<DiskStore>],
        part_path: &str,
        part_numbers: &[usize],
        read_quorum: usize,
    ) -> disk::error::Result<Vec<ObjectPartInfo>> {
        use std::fmt::Write as _;

        let part_meta_paths: Arc<[String]> = part_numbers
            .iter()
            .map(|number| {
                let mut path = String::with_capacity(part_path.len() + "part.10000.meta".len());
                write!(path, "{part_path}part.{number}.meta").expect("writing to a String cannot fail");
                path
            })
            .collect();

        let tasks: Vec<_> = disks
            .iter()
            .map(|disk| {
                let disk = disk.clone();
                let part_meta_paths = Arc::clone(&part_meta_paths);

                async move {
                    if let Some(disk) = disk {
                        disk.read_parts(RUSTFS_META_MULTIPART_BUCKET, &part_meta_paths).await
                    } else {
                        Err(DiskError::DiskNotFound)
                    }
                }
            })
            .collect();

        let (mut responses, collected_errors) = match collect_read_parts_results(tasks, read_quorum).await {
            Ok(collected) => collected,
            Err(()) => return Err(DiskError::ErasureReadQuorum),
        };

        if let Some(err) = reduce_read_quorum_errs(&collected_errors, OBJECT_OP_IGNORED_ERRS, read_quorum) {
            return Err(err);
        }

        let mut ret = Vec::with_capacity(part_meta_paths.len());

        for (part_idx, part_info) in part_meta_paths.iter().enumerate() {
            ret.push(resolve_read_part_from_responses(
                RUSTFS_META_MULTIPART_BUCKET,
                part_info,
                part_numbers[part_idx],
                part_idx,
                part_meta_paths.len(),
                &mut responses,
                read_quorum,
            )?);
        }

        Ok(ret)
    }

    #[allow(clippy::too_many_arguments)]
    #[tracing::instrument(level = "debug", skip(disks))]
    pub(in crate::set_disk) async fn read_all_fileinfo(
        disks: &[Option<DiskStore>],
        org_bucket: &str,
        bucket: &str,
        object: &str,
        version_id: &str,
        read_data: bool,
        healing: bool,
        incl_free_versions: bool,
    ) -> disk::error::Result<(Vec<FileInfo>, Vec<Option<DiskError>>)> {
        let result = Self::read_metadata_inner(
            disks,
            org_bucket,
            bucket,
            object,
            version_id,
            read_data,
            healing,
            incl_free_versions,
            false,
            true,
            false,
            0,
            MetadataBatching::Disabled,
            AbsencePolicy::Wait,
        )
        .await?;
        let (metadata, errors, _) = result.into_legacy();
        Ok((metadata, errors))
    }

    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(in crate::set_disk) async fn read_all_fileinfo_observed(
        disks: &[Option<DiskStore>],
        org_bucket: &str,
        bucket: &str,
        object: &str,
        version_id: &str,
        read_data: bool,
        healing: bool,
        incl_free_versions: bool,
        caller_allows_early_stop: bool,
        default_parity_count: usize,
    ) -> disk::error::Result<(Vec<FileInfo>, Vec<Option<DiskError>>, MetadataFanoutDiagnostics)> {
        Self::read_metadata_inner(
            disks,
            org_bucket,
            bucket,
            object,
            version_id,
            read_data,
            healing,
            incl_free_versions,
            true,
            caller_allows_early_stop,
            false,
            default_parity_count,
            MetadataBatching::Disabled,
            AbsencePolicy::Wait,
        )
        .await
        .map(MetadataReadResult::into_legacy)
    }

    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(in crate::set_disk) async fn read_all_fileinfo_observed_for_get_object(
        disks: &[Option<DiskStore>],
        org_bucket: &str,
        bucket: &str,
        object: &str,
        version_id: &str,
        read_data: bool,
        incl_free_versions: bool,
        caller_allows_early_stop: bool,
        default_parity_count: usize,
    ) -> disk::error::Result<(Vec<FileInfo>, Vec<Option<DiskError>>, MetadataFanoutDiagnostics)> {
        Self::read_metadata_inner(
            disks,
            org_bucket,
            bucket,
            object,
            version_id,
            read_data,
            false,
            incl_free_versions,
            true,
            caller_allows_early_stop,
            false,
            default_parity_count,
            MetadataBatching::Get,
            AbsencePolicy::Wait,
        )
        .await
        .map(MetadataReadResult::into_legacy)
    }

    pub(in crate::set_disk) async fn read_all_xl(
        disks: &[Option<DiskStore>],
        bucket: &str,
        object: &str,
        read_data: bool,
        incl_free_vers: bool,
    ) -> (Vec<FileInfo>, Vec<Option<DiskError>>) {
        let (fileinfos, errs) = Self::read_all_raw_file_info(disks, bucket, object, read_data).await;

        Self::pick_latest_quorum_files_info(fileinfos, errs, bucket, object, read_data, incl_free_vers).await
    }

    pub(crate) async fn load_file_info_versions_exact(
        &self,
        bucket: &str,
        object: &str,
    ) -> Result<Option<rustfs_filemeta::FileInfoVersions>> {
        self.load_file_info_versions_for_cleanup(bucket, object, false).await
    }

    pub(crate) async fn load_file_info_versions_for_tier_cleanup(
        &self,
        bucket: &str,
        object: &str,
    ) -> Result<Option<rustfs_filemeta::FileInfoVersions>> {
        self.load_file_info_versions_for_cleanup(bucket, object, true).await
    }

    async fn load_file_info_versions_for_cleanup(
        &self,
        bucket: &str,
        object: &str,
        retain_unconfirmed_tier_references: bool,
    ) -> Result<Option<rustfs_filemeta::FileInfoVersions>> {
        let disk_object = rustfs_utils::path::encode_dir_object(object);
        let disks = self.get_disks_internal().await;
        if disks.is_empty() {
            return Err(to_object_err(StorageError::ErasureReadQuorum, vec![bucket, object]));
        }

        let read_quorum = disks.len().div_ceil(2).max(1);
        let (raw_fileinfos, errs) = Self::read_all_raw_file_info(&disks, bucket, disk_object.as_str(), false).await;

        if let Some(err) = errs
            .iter()
            .flatten()
            .find(|err| !matches!(err, DiskError::FileNotFound | DiskError::FileVersionNotFound | DiskError::VolumeNotFound))
        {
            return Err(to_object_err(err.clone().into(), vec![bucket, object]));
        }
        // A minority live owner must not disappear behind majority absence.
        // Only explicit absence on every readable disk proves no ownership.
        if raw_fileinfos.iter().all(Option::is_none) {
            return Ok(None);
        }

        let mut shallow_versions = Vec::with_capacity(raw_fileinfos.len());
        type TransitionCopy = (FileInfo, Option<crate::services::tier::tier::TierDestinationId>);
        let mut transition_copies: std::collections::HashMap<Option<Uuid>, Vec<TransitionCopy>> =
            std::collections::HashMap::new();
        let decode_error = |err| Error::other(format!("exact object versions decode failed for {bucket}/{object}: {err}"));
        for raw_fileinfo in raw_fileinfos.into_iter().flatten() {
            let meta = FileMeta::load(&raw_fileinfo.buf)
                .map_err(|err| Error::other(format!("exact object metadata decode failed for {bucket}/{object}: {err}")))?;
            let versions = meta.get_all_file_info_versions(bucket, object, true).map_err(decode_error)?;
            for version in versions.versions.into_iter().chain(versions.free_versions) {
                if version.transition_status != rustfs_filemeta::TRANSITION_COMPLETE {
                    continue;
                }
                let destination =
                    crate::services::tier::tier::tier_destination_id_from_metadata(&version.metadata).map_err(Error::other)?;
                transition_copies
                    .entry(version.version_id.filter(|id| !id.is_nil()))
                    .or_default()
                    .push((version, destination));
            }
            shallow_versions.push(meta.versions);
        }

        // Exact cleanup/recovery reads must not select a repaired majority
        // while another physical copy still carries legacy absence. Missing
        // copies permit deletion retries; an unreadable disk proves nothing.
        for copies in transition_copies
            .values()
            .filter(|copies| copies.iter().any(|(_, destination)| destination.is_some()))
        {
            let (first, destination) = &copies[0];
            if copies.iter().any(|(copy, identity)| {
                identity != destination
                    || copy.transition_version_state != first.transition_version_state
                    || copy.transition_version != first.transition_version
                    || copy.transition_tier != first.transition_tier
                    || copy.transitioned_objname != first.transitioned_objname
            }) {
                return Err(Error::other("exact transition metadata has not converged across physical copies"));
            }
        }

        if shallow_versions.len() < read_quorum {
            return Err(to_object_err(StorageError::ErasureReadQuorum, vec![bucket, object]));
        }

        let versions = merge_file_meta_versions(read_quorum, true, 0, &shallow_versions);
        if versions.is_empty() {
            return Err(Error::other(format!(
                "exact object metadata read returned no quorum versions for {bucket}/{object}"
            )));
        }

        let mut file_info_versions = FileMeta {
            versions,
            ..Default::default()
        }
        .get_all_file_info_versions(bucket, object, true)
        .map_err(decode_error)?;
        if retain_unconfirmed_tier_references {
            // A failed overwrite may leave its live source on a minority
            // of disks. Preserve that reference even if quorum merging
            // selects only the replacement and its cleanup owner.
            file_info_versions.versions.extend(
                transition_copies
                    .into_values()
                    .flatten()
                    .map(|(version, _)| version)
                    .filter(|version| !version.tier_free_version()),
            );
        }

        for file_info in file_info_versions
            .versions
            .iter()
            .chain(file_info_versions.free_versions.iter())
        {
            file_info
                .validate_for_metadata_read()
                .map_err(|err| Error::other(format!("exact object versions validation failed for {bucket}/{object}: {err}")))?;
        }

        Ok(Some(file_info_versions))
    }

    pub(in crate::set_disk) async fn read_all_raw_file_info(
        disks: &[Option<DiskStore>],
        bucket: &str,
        object: &str,
        read_data: bool,
    ) -> (Vec<Option<RawFileInfo>>, Vec<Option<DiskError>>) {
        const RAW_FILE_INFO_POST_QUORUM_GRACE: Duration = Duration::from_millis(500);

        let disk_count = disks.len();
        let mut ress: Vec<Option<RawFileInfo>> = (0..disk_count).map(|_| None).collect();
        let mut errors: Vec<Option<DiskError>> = vec![Some(DiskError::Timeout); disk_count];
        if disk_count == 0 {
            return (ress, errors);
        }

        let quorum = (disk_count / 2) + 1;
        let mut pending: FuturesUnordered<_> = disks
            .iter()
            .enumerate()
            .map(|(idx, disk)| async move {
                let outcome = if let Some(disk) = disk {
                    disk.read_xl(bucket, object, read_data).await
                } else {
                    Err(DiskError::DiskNotFound)
                };
                (idx, outcome)
            })
            .collect();

        let mut completed = 0usize;
        let mut grace_deadline: Option<tokio::time::Instant> = None;
        loop {
            let next = if let Some(deadline) = grace_deadline {
                tokio::select! {
                    biased;
                    item = pending.next() => item,
                    _ = tokio::time::sleep_until(deadline) => None,
                }
            } else {
                pending.next().await
            };
            let Some((idx, outcome)) = next else {
                break;
            };
            completed += 1;
            match outcome {
                Ok(res) => {
                    ress[idx] = Some(res);
                    errors[idx] = None;
                }
                Err(e) => {
                    ress[idx] = None;
                    errors[idx] = Some(e);
                }
            }
            if grace_deadline.is_none() && completed >= quorum && !pending.is_empty() {
                grace_deadline = Some(tokio::time::Instant::now() + RAW_FILE_INFO_POST_QUORUM_GRACE);
            }
        }
        drop(pending);

        (ress, errors)
    }

    pub(in crate::set_disk) async fn pick_latest_quorum_files_info(
        fileinfos: Vec<Option<RawFileInfo>>,
        errs: Vec<Option<DiskError>>,
        bucket: &str,
        object: &str,
        read_data: bool,
        incl_free_vers: bool,
    ) -> (Vec<FileInfo>, Vec<Option<DiskError>>) {
        let mut metadata_array = vec![None; fileinfos.len()];
        let mut meta_file_infos = vec![FileInfo::default(); fileinfos.len()];
        let mut metadata_shallow_versions = vec![None; fileinfos.len()];

        let mut v2_bufs = {
            if !read_data {
                vec![Vec::new(); fileinfos.len()]
            } else {
                Vec::new()
            }
        };

        let mut errs = errs;

        for (idx, info_op) in fileinfos.iter().enumerate() {
            if let Some(info) = info_op {
                if !read_data {
                    v2_bufs[idx] = info.buf.clone();
                }

                let xlmeta = match FileMeta::load(&info.buf) {
                    Ok(res) => res,
                    Err(err) => {
                        errs[idx] = Some(err.into());
                        continue;
                    }
                };

                metadata_array[idx] = Some(xlmeta);
                meta_file_infos[idx] = FileInfo::default();
            }
        }

        for (idx, info_op) in metadata_array.iter().enumerate() {
            if let Some(info) = info_op {
                metadata_shallow_versions[idx] = Some(info.versions.clone());
            }
        }

        let shallow_versions: Vec<Vec<FileMetaShallowVersion>> = metadata_shallow_versions.iter().flatten().cloned().collect();

        let read_quorum = fileinfos.len().div_ceil(2);
        let versions = merge_file_meta_versions(read_quorum, false, 1, &shallow_versions);
        let meta = FileMeta {
            versions,
            ..Default::default()
        };

        // Determine the winning version id. When the merged representative decodes to
        // a valid FileInfo, use its version id. When it is undecodable (Err from
        // corrupt part arrays) OR decodes but is not valid (e.g. a shallow merged
        // representative missing erasure detail), do NOT poison every disk: derive the
        // winning vid from the intact version header and fall into the per-disk loop
        // below, so healthy disks still populate `meta_file_infos` to satisfy
        // read_quorum while corrupt disks fail `into_fileinfo` and are flagged
        // `FileCorrupt` for heal. If every disk is corrupt, they all fail in the loop,
        // leaving no valid FileInfo so the caller's read_quorum fails cleanly instead
        // of panicking or returning half-corrupt data. Only when there is no non-free
        // version header at all is there genuinely nothing to read.
        //
        // `into_fileinfo` with an empty version_id selects the first non-free version
        // (see FileMeta::into_fileinfo); replicate that selection from the header here.
        let vid = match meta.into_fileinfo_without_part_checksums(bucket, object, "", true, incl_free_vers) {
            Ok(finfo) if file_info_is_valid_for_metadata(&finfo) => finfo.version_id.unwrap_or(Uuid::nil()),
            _ => match meta
                .versions
                .iter()
                .find(|v| !v.header.free_version())
                .and_then(|v| v.header.version_id)
            {
                Some(id) => id,
                None => {
                    for item in errs.iter_mut() {
                        if item.is_none() {
                            *item = Some(DiskError::FileCorrupt);
                        }
                    }

                    return (meta_file_infos, errs);
                }
            },
        };

        for (idx, meta_op) in metadata_array.iter().enumerate() {
            if let Some(meta) = meta_op {
                match meta.into_fileinfo_without_part_checksums(
                    bucket,
                    object,
                    vid.to_string().as_str(),
                    read_data,
                    incl_free_vers,
                ) {
                    Ok(res) => match res.validate_for_metadata_read() {
                        Ok(_) => meta_file_infos[idx] = res,
                        Err(err) => errs[idx] = Some(err.into()),
                    },
                    Err(err) => errs[idx] = Some(err.into()),
                }
            }
        }

        (meta_file_infos, errs)
    }

    #[allow(dead_code, reason = "asserted by this file's tests (backlog#1823)")]
    pub(in crate::set_disk) async fn read_multiple_files(
        disks: &[Option<DiskStore>],
        req: ReadMultipleReq,
        read_quorum: usize,
    ) -> Vec<ReadMultipleResp> {
        let mut futures = Vec::with_capacity(disks.len());
        let empty_quorum_result = || {
            req.files
                .iter()
                .map(|want| ReadMultipleResp {
                    bucket: req.bucket.clone(),
                    prefix: req.prefix.clone(),
                    file: want.clone(),
                    exists: false,
                    error: Error::ErasureReadQuorum.to_string(),
                    data: Vec::new(),
                    mod_time: None,
                })
                .collect::<Vec<_>>()
        };

        for disk in disks.iter() {
            let disk = disk.clone();
            let req = req.clone();
            futures.push(async move {
                if let Some(disk) = disk {
                    disk.read_multiple(req).await
                } else {
                    Err(DiskError::DiskNotFound)
                }
            });
        }

        let (ress, _errors) = match collect_read_multiple_results(futures, read_quorum).await {
            Ok(collected) => collected,
            Err(()) => return empty_quorum_result(),
        };

        let mut ret = Vec::with_capacity(req.files.len());

        for want in req.files.iter() {
            let mut quorum = 0;

            let mut get_res = ReadMultipleResp::default();

            for res in ress.iter() {
                if res.is_none() {
                    continue;
                }

                let disk_res = res.as_ref().unwrap();

                for resp in disk_res.iter() {
                    if !resp.error.is_empty() || !resp.exists {
                        continue;
                    }

                    if &resp.file != want || resp.bucket != req.bucket || resp.prefix != req.prefix {
                        continue;
                    }
                    quorum += 1;

                    if get_res.mod_time > resp.mod_time || get_res.data.len() > resp.data.len() {
                        continue;
                    }

                    get_res = resp.clone();
                }
            }

            if quorum < read_quorum {
                // debug!("quorum < read_quorum: {} < {}", quorum, read_quorum);
                get_res.exists = false;
                get_res.error = Error::ErasureReadQuorum.to_string();
                get_res.data = Vec::new();
            }

            ret.push(get_res);
        }

        // log err

        ret
    }
}

// ===========================================================================
// Write / rename / delete primitives (relocated verbatim from set_disk/write.rs,
// P5 step 2, tracking backlog#815, issue backlog#820).
// ===========================================================================

/// Grace window during which a recently modified object is never deleted as
/// dangling. 0 disables the grace window.
const ENV_HEAL_DANGLING_DELETE_GRACE_SECS: &str = "RUSTFS_HEAL_DANGLING_DELETE_GRACE_SECS";
const DEFAULT_HEAL_DANGLING_DELETE_GRACE_SECS: u64 = 3600;

fn dangling_delete_grace() -> time::Duration {
    let secs = rustfs_utils::get_env_u64(ENV_HEAL_DANGLING_DELETE_GRACE_SECS, DEFAULT_HEAL_DANGLING_DELETE_GRACE_SECS);
    time::Duration::seconds(i64::try_from(secs).unwrap_or(i64::MAX))
}

/// Result of scanning one disk's copy of a directory prefix while deciding
/// whether an orphan (metadata-less) directory tree can be safely purged.
enum OrphanDirScan {
    /// The prefix exists on this disk. `blocked` holds every directory that is
    /// itself, or an ancestor of, object metadata or uncommitted data (closed
    /// under taking parents, root included when anything under it is blocked);
    /// `dirs` is the pre-order list of every directory reached that is not
    /// blocked, and `committed_files` the erasure data and committed delete
    /// markers found in the unblocked UUID data dirs among them, plus the
    /// rollback backups those markers prove.
    Scanned {
        blocked: HashSet<String>,
        dirs: Vec<String>,
        committed_files: Vec<String>,
    },
    /// A directory read failed for a reason other than absence, so nothing
    /// under the prefix can be classified on this disk.
    Unreadable,
    /// The prefix does not exist on this disk.
    Missing,
}

/// How long an orphan prefix whose purge scan met unpurgeable data is left
/// alone before an empty listing scans it again.
const ORPHAN_PURGE_BACKOFF: Duration = Duration::from_secs(60);
/// Upper bound on remembered backoff entries; the oldest is dropped first.
const ORPHAN_PURGE_BACKOFF_MAX_ENTRIES: usize = 4096;

/// Mark `dir` and every ancestor up to and including `root` as blocked.
fn block_orphan_dir_chain(blocked: &mut HashSet<String>, root: &str, dir: &str) {
    let mut current = dir;
    loop {
        if !blocked.insert(current.to_owned()) || current == root {
            return;
        }
        let Some((parent, _)) = current.rsplit_once(SLASH_SEPARATOR) else {
            return;
        };
        current = parent;
    }
}

fn is_safe_orphan_dir_entry(entry: &str) -> bool {
    let component = entry.strip_suffix(SLASH_SEPARATOR).unwrap_or(entry);
    !component.is_empty()
        && component != "."
        && component != ".."
        && !component.contains(SLASH_SEPARATOR)
        && !component.contains('\\')
}

fn committed_delete_marker_transaction(entry: &str) -> Option<Uuid> {
    entry
        .strip_prefix(DELETE_DATA_DIR_MARKER_PREFIX)
        .and_then(|transaction| Uuid::parse_str(transaction).ok())
        .filter(|uuid| !uuid.is_nil())
}

fn is_committed_delete_marker(entry: &str) -> bool {
    committed_delete_marker_transaction(entry).is_some()
}

/// Outcome of a *post-quorum* `rename_data` commit, classifying whether the
/// committed replicas converged so the caller can decide heal admission
/// WITHOUT conflating "a version signature exists" with "this write needs
/// heal" (rustfs/backlog#1321).
///
/// `rename_data` reaches this classification only once write quorum is met — a
/// sub-quorum commit returns `Err` and never produces a convergence — so every
/// variant describes an already-durable, already-ACKable write.
///
/// # Extension point for #1312 (commit fencing)
///
/// #1312 layers a per-object fencing epoch onto the SAME `rename_data` path.
/// An epoch rejection is a *commit* failure surfaced through the existing
/// `Result::Err` channel (the write never lands), which is orthogonal to this
/// post-commit convergence signal (the write landed; do the replicas need
/// heal). The two therefore compose: fencing gates whether we reach a
/// convergence at all, and this enum classifies the convergence once reached.
/// A future fence-aware variant, if ever needed, is an additive change here.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::set_disk) enum RenameConvergence {
    /// Every attempted disk committed and reported an identical, known version
    /// signature. The committed replicas are already converged; no heal needed.
    AllSuccessIdentical,
    /// Write quorum was met but at least one attempted disk failed to commit
    /// (error or offline). The committed set may be short a replica; the
    /// laggard must be converged by heal.
    PartialCommit,
    /// Every attempted disk committed but their version signatures diverge (or
    /// mix signed <=10-version disks with unsigned >10-version disks, itself a
    /// version-count divergence). Heal must reconcile the committed replicas.
    SignatureDivergent,
    /// Every attempted disk committed but none produced a version signature
    /// (all observed >10 versions, where the signature is deliberately
    /// omitted). Divergence can neither be proven nor ruled out here, so any
    /// latent divergence is left to the scanner backstop rather than enqueued
    /// for heal.
    Unknown,
}

impl RenameConvergence {
    /// Whether this commit outcome must enqueue an object heal to converge the
    /// committed replicas.
    ///
    /// `Unknown` and `AllSuccessIdentical` return `false`: the former is
    /// scanner-backstopped (see the variant docs), the latter is already
    /// converged. This is the single decision point that replaced the old
    /// `Option<Vec<u8>>::is_some()` heuristic, under which a healthy MPU
    /// (identical signatures on every disk) always looked like it needed heal.
    pub(in crate::set_disk) fn needs_heal(&self) -> bool {
        matches!(self, Self::PartialCommit | Self::SignatureDivergent)
    }
}

/// Successful disks can report a bounded version signature or omit it. Retain
/// the first observation only while it can still describe every success.
#[derive(Default)]
enum RenameSignatureAgreement {
    #[default]
    Pending,
    Uniform(Option<Vec<u8>>),
    Divergent,
}

impl RenameSignatureAgreement {
    fn record(&mut self, signature: Option<Vec<u8>>) {
        match self {
            Self::Pending => *self = Self::Uniform(signature),
            Self::Uniform(first) if *first != signature => *self = Self::Divergent,
            Self::Uniform(_) | Self::Divergent => {}
        }
    }

    /// Failure or missing-slot evidence takes precedence over signature votes.
    fn convergence(&self, errs: &[Option<DiskError>]) -> RenameConvergence {
        if errs.iter().any(Option::is_some) {
            return RenameConvergence::PartialCommit;
        }
        match self {
            Self::Pending | Self::Uniform(None) => RenameConvergence::Unknown,
            Self::Uniform(Some(_)) => RenameConvergence::AllSuccessIdentical,
            Self::Divergent => RenameConvergence::SignatureDivergent,
        }
    }
}

struct RenameDataObservations<'a> {
    disks: &'a Arc<Vec<Option<DiskStore>>>,
    file_infos: &'a [FileInfo],
    signatures: &'a RenameSignatureAgreement,
    errs: &'a [Option<DiskError>],
    cleanup_data_dirs: &'a [Option<Uuid>],
    old_current_sizes: &'a [Option<OldCurrentSize>],
    old_current_source_checked_count: usize,
    old_current_source_all_successful_checked: bool,
    old_current_sources: &'a mut [Option<FileInfo>],
}

pub(in crate::set_disk) struct RenameDataCommit {
    pub(in crate::set_disk) online_disks: Vec<Option<DiskStore>>,
    /// An early ACK marks candidates that include the unresolved tail beyond
    /// the quorum snapshot. A fully joined fanout uses its online disks.
    early_ack_capacity_disks: Option<Arc<Vec<Option<DiskStore>>>>,
    pub(in crate::set_disk) convergence: RenameConvergence,
    pub(in crate::set_disk) data_dir: Option<Uuid>,
    /// Empty without an old-data directory quorum. Otherwise indexed by disk slot.
    pub(in crate::set_disk) cleanup_disks: Vec<Option<DiskStore>>,
    pub(in crate::set_disk) old_current_size: Option<OldCurrentSize>,
    pub(in crate::set_disk) old_current_source_checked: bool,
    pub(in crate::set_disk) old_current_source_all_successful_checked: bool,
    pub(in crate::set_disk) old_current_source: Option<FileInfo>,
    pub(in crate::set_disk) committed_file_info: FileInfo,
    pub(in crate::set_disk) tail_drain: Option<tokio::task::JoinHandle<Option<RenameTailOutcome>>>,
}

pub(in crate::set_disk) struct RenameTailCleanup {
    pub(in crate::set_disk) disk_index: usize,
    pub(in crate::set_disk) disk: DiskStore,
    pub(in crate::set_disk) old_data_dir: Uuid,
}

#[derive(Clone, Copy)]
pub(in crate::set_disk) struct RenameTailCleanupSummary {
    pub(in crate::set_disk) old_current_source_all_successful_checked: bool,
    pub(in crate::set_disk) all_online_local_succeeded: bool,
    pub(in crate::set_disk) all_slots_converged: bool,
}

pub(in crate::set_disk) struct RenameTailOutcome {
    pub(in crate::set_disk) convergence: RenameConvergence,
    pub(in crate::set_disk) cleanup: Vec<RenameTailCleanup>,
    pub(in crate::set_disk) old_current_source_all_successful_checked: bool,
    pub(in crate::set_disk) all_online_local_succeeded: bool,
}

const RENAME_TAIL_CLEANUP_COUNTERFACTUAL_SKIP_ENV: &str = "RUSTFS_PUT_RENAME_TAIL_CLEANUP_COUNTERFACTUAL_SKIP";
const RENAME_TAIL_CLEANUP_DEFER_ENV: &str = "RUSTFS_PUT_RENAME_TAIL_CLEANUP_DEFER_ENABLE";
const RENAME_TAIL_CLEANUP_DEFER_QUEUE_CAPACITY_ENV: &str = "RUSTFS_PUT_RENAME_TAIL_CLEANUP_DEFER_QUEUE_CAPACITY";
const RENAME_TAIL_CLEANUP_DEFER_WORKERS_ENV: &str = "RUSTFS_PUT_RENAME_TAIL_CLEANUP_DEFER_WORKERS";
const RENAME_TAIL_CLEANUP_DEFER_WORKER_DELAY_MS_ENV: &str = "RUSTFS_PUT_RENAME_TAIL_CLEANUP_DEFER_WORKER_DELAY_MS";
const RENAME_TAIL_CLEANUP_DEFER_BATCH_WINDOW_MS_ENV: &str = "RUSTFS_PUT_RENAME_TAIL_CLEANUP_DEFER_BATCH_WINDOW_MS";
const RENAME_TAIL_CLEANUP_DEFER_BATCH_MAX_ENV: &str = "RUSTFS_PUT_RENAME_TAIL_CLEANUP_DEFER_BATCH_MAX";
const RENAME_TAIL_CLEANUP_DEFER_ADAPTIVE_BATCH_ENABLE_ENV: &str = "RUSTFS_PUT_RENAME_TAIL_CLEANUP_DEFER_ADAPTIVE_BATCH_ENABLE";
const RENAME_TAIL_CLEANUP_DEFER_ADAPTIVE_BATCH_MIN_ENV: &str = "RUSTFS_PUT_RENAME_TAIL_CLEANUP_DEFER_ADAPTIVE_BATCH_MIN";
const RENAME_TAIL_CLEANUP_DEFER_ADAPTIVE_BATCH_LOW_ENV: &str = "RUSTFS_PUT_RENAME_TAIL_CLEANUP_DEFER_ADAPTIVE_BATCH_LOW";
const RENAME_TAIL_CLEANUP_DEFER_ADAPTIVE_BATCH_HIGH_ENV: &str = "RUSTFS_PUT_RENAME_TAIL_CLEANUP_DEFER_ADAPTIVE_BATCH_HIGH";
const RENAME_TAIL_CLEANUP_DEFER_ADAPTIVE_QUEUE_LOW_ENV: &str = "RUSTFS_PUT_RENAME_TAIL_CLEANUP_DEFER_ADAPTIVE_QUEUE_LOW";
const RENAME_TAIL_CLEANUP_DEFER_ADAPTIVE_QUEUE_HIGH_ENV: &str = "RUSTFS_PUT_RENAME_TAIL_CLEANUP_DEFER_ADAPTIVE_QUEUE_HIGH";
const RENAME_TAIL_CLEANUP_DEFER_ADAPTIVE_AGE_LOW_MS_ENV: &str = "RUSTFS_PUT_RENAME_TAIL_CLEANUP_DEFER_ADAPTIVE_AGE_LOW_MS";
const RENAME_TAIL_CLEANUP_DEFER_ADAPTIVE_AGE_HIGH_MS_ENV: &str = "RUSTFS_PUT_RENAME_TAIL_CLEANUP_DEFER_ADAPTIVE_AGE_HIGH_MS";
const RENAME_TAIL_CLEANUP_DEFER_HOLD_WORKER_ENV: &str = "RUSTFS_PUT_RENAME_TAIL_CLEANUP_DEFER_HOLD_WORKER";
const RENAME_FOREGROUND_ACTIVE_LANES_ENV: &str = "RUSTFS_PUT_RENAME_FOREGROUND_ACTIVE_LANES";
const DEFAULT_RENAME_TAIL_CLEANUP_DEFER_QUEUE_CAPACITY: usize = 1024;
const DEFAULT_RENAME_TAIL_CLEANUP_DEFER_WORKERS: usize = 2;
const DEFAULT_RENAME_TAIL_CLEANUP_DEFER_BATCH_MAX: usize = 1;
const DEFAULT_RENAME_TAIL_CLEANUP_DEFER_ADAPTIVE_QUEUE_LOW: usize = 128;
const DEFAULT_RENAME_TAIL_CLEANUP_DEFER_ADAPTIVE_QUEUE_HIGH: usize = 512;
const DEFAULT_RENAME_TAIL_CLEANUP_DEFER_ADAPTIVE_AGE_LOW_MS: u64 = 500;
const DEFAULT_RENAME_TAIL_CLEANUP_DEFER_ADAPTIVE_AGE_HIGH_MS: u64 = 2_000;
const DEFAULT_RENAME_FOREGROUND_ACTIVE_LANES: usize = 1024;

fn rename_tail_cleanup_counterfactual_skip_enabled() -> bool {
    static ENABLED: OnceLock<bool> = OnceLock::new();
    *ENABLED.get_or_init(|| {
        matches!(
            std::env::var(RENAME_TAIL_CLEANUP_COUNTERFACTUAL_SKIP_ENV).ok().as_deref(),
            Some("1" | "true" | "TRUE" | "yes" | "YES" | "on" | "ON")
        )
    })
}

fn rename_tail_cleanup_defer_enabled() -> bool {
    static ENABLED: OnceLock<bool> = OnceLock::new();
    *ENABLED.get_or_init(|| {
        matches!(
            std::env::var(RENAME_TAIL_CLEANUP_DEFER_ENV).ok().as_deref(),
            Some("1" | "true" | "TRUE" | "yes" | "YES" | "on" | "ON")
        )
    })
}

fn rename_tail_cleanup_defer_queue_capacity() -> usize {
    static CAPACITY: OnceLock<usize> = OnceLock::new();
    *CAPACITY.get_or_init(|| {
        rustfs_utils::get_env_usize(
            RENAME_TAIL_CLEANUP_DEFER_QUEUE_CAPACITY_ENV,
            DEFAULT_RENAME_TAIL_CLEANUP_DEFER_QUEUE_CAPACITY,
        )
        .max(1)
    })
}

fn rename_tail_cleanup_defer_workers() -> usize {
    static WORKERS: OnceLock<usize> = OnceLock::new();
    *WORKERS.get_or_init(|| {
        rustfs_utils::get_env_usize(RENAME_TAIL_CLEANUP_DEFER_WORKERS_ENV, DEFAULT_RENAME_TAIL_CLEANUP_DEFER_WORKERS).max(1)
    })
}

fn rename_tail_cleanup_defer_worker_delay() -> Duration {
    static DELAY: OnceLock<Duration> = OnceLock::new();
    *DELAY.get_or_init(|| Duration::from_millis(rustfs_utils::get_env_u64(RENAME_TAIL_CLEANUP_DEFER_WORKER_DELAY_MS_ENV, 0)))
}

fn rename_tail_cleanup_defer_batch_window() -> Duration {
    static WINDOW: OnceLock<Duration> = OnceLock::new();
    *WINDOW.get_or_init(|| Duration::from_millis(rustfs_utils::get_env_u64(RENAME_TAIL_CLEANUP_DEFER_BATCH_WINDOW_MS_ENV, 0)))
}

fn rename_tail_cleanup_defer_batch_max() -> usize {
    static BATCH_MAX: OnceLock<usize> = OnceLock::new();
    *BATCH_MAX.get_or_init(|| {
        rustfs_utils::get_env_usize(RENAME_TAIL_CLEANUP_DEFER_BATCH_MAX_ENV, DEFAULT_RENAME_TAIL_CLEANUP_DEFER_BATCH_MAX).max(1)
    })
}

fn rename_tail_cleanup_defer_adaptive_batch_enabled() -> bool {
    static ENABLED: OnceLock<bool> = OnceLock::new();
    *ENABLED.get_or_init(|| {
        matches!(
            std::env::var(RENAME_TAIL_CLEANUP_DEFER_ADAPTIVE_BATCH_ENABLE_ENV)
                .ok()
                .as_deref(),
            Some("1" | "true" | "TRUE" | "yes" | "YES" | "on" | "ON")
        )
    })
}

fn rename_tail_cleanup_defer_adaptive_batch_min() -> usize {
    static BATCH_MIN: OnceLock<usize> = OnceLock::new();
    *BATCH_MIN.get_or_init(|| rustfs_utils::get_env_usize(RENAME_TAIL_CLEANUP_DEFER_ADAPTIVE_BATCH_MIN_ENV, 1).max(1))
}

fn rename_tail_cleanup_defer_adaptive_batch_low() -> usize {
    static BATCH_LOW: OnceLock<usize> = OnceLock::new();
    *BATCH_LOW.get_or_init(|| {
        rustfs_utils::get_env_usize(RENAME_TAIL_CLEANUP_DEFER_ADAPTIVE_BATCH_LOW_ENV, rename_tail_cleanup_defer_batch_max())
            .max(1)
    })
}

fn rename_tail_cleanup_defer_adaptive_batch_high() -> usize {
    static BATCH_HIGH: OnceLock<usize> = OnceLock::new();
    *BATCH_HIGH.get_or_init(|| {
        rustfs_utils::get_env_usize(
            RENAME_TAIL_CLEANUP_DEFER_ADAPTIVE_BATCH_HIGH_ENV,
            rename_tail_cleanup_defer_adaptive_batch_low().max(rename_tail_cleanup_defer_batch_max()),
        )
        .max(1)
    })
}

fn rename_tail_cleanup_defer_adaptive_queue_low() -> usize {
    static QUEUE_LOW: OnceLock<usize> = OnceLock::new();
    *QUEUE_LOW.get_or_init(|| {
        rustfs_utils::get_env_usize(
            RENAME_TAIL_CLEANUP_DEFER_ADAPTIVE_QUEUE_LOW_ENV,
            DEFAULT_RENAME_TAIL_CLEANUP_DEFER_ADAPTIVE_QUEUE_LOW,
        )
    })
}

fn rename_tail_cleanup_defer_adaptive_queue_high() -> usize {
    static QUEUE_HIGH: OnceLock<usize> = OnceLock::new();
    *QUEUE_HIGH.get_or_init(|| {
        rustfs_utils::get_env_usize(
            RENAME_TAIL_CLEANUP_DEFER_ADAPTIVE_QUEUE_HIGH_ENV,
            DEFAULT_RENAME_TAIL_CLEANUP_DEFER_ADAPTIVE_QUEUE_HIGH,
        )
    })
}

fn rename_tail_cleanup_defer_adaptive_age_low() -> Duration {
    static AGE_LOW: OnceLock<Duration> = OnceLock::new();
    *AGE_LOW.get_or_init(|| {
        Duration::from_millis(rustfs_utils::get_env_u64(
            RENAME_TAIL_CLEANUP_DEFER_ADAPTIVE_AGE_LOW_MS_ENV,
            DEFAULT_RENAME_TAIL_CLEANUP_DEFER_ADAPTIVE_AGE_LOW_MS,
        ))
    })
}

fn rename_tail_cleanup_defer_adaptive_age_high() -> Duration {
    static AGE_HIGH: OnceLock<Duration> = OnceLock::new();
    *AGE_HIGH.get_or_init(|| {
        Duration::from_millis(rustfs_utils::get_env_u64(
            RENAME_TAIL_CLEANUP_DEFER_ADAPTIVE_AGE_HIGH_MS_ENV,
            DEFAULT_RENAME_TAIL_CLEANUP_DEFER_ADAPTIVE_AGE_HIGH_MS,
        ))
    })
}

fn rename_tail_cleanup_defer_batch_target(queued_depth: usize, oldest_age: Option<Duration>) -> usize {
    let fixed = rename_tail_cleanup_defer_batch_max();
    if !rename_tail_cleanup_defer_adaptive_batch_enabled() {
        return fixed;
    }

    let min = rename_tail_cleanup_defer_adaptive_batch_min();
    let low = rename_tail_cleanup_defer_adaptive_batch_low().max(min);
    let high = rename_tail_cleanup_defer_adaptive_batch_high().max(low);
    let queue_low = rename_tail_cleanup_defer_adaptive_queue_low();
    let queue_high = rename_tail_cleanup_defer_adaptive_queue_high().max(queue_low);
    let age_low = rename_tail_cleanup_defer_adaptive_age_low();
    let age_high = rename_tail_cleanup_defer_adaptive_age_high().max(age_low);

    let age = oldest_age.unwrap_or_default();
    if queued_depth >= queue_high || age >= age_high {
        high
    } else if queued_depth >= queue_low || age >= age_low {
        low
    } else {
        min
    }
}

fn rename_tail_cleanup_defer_hold_worker_enabled() -> bool {
    static ENABLED: OnceLock<bool> = OnceLock::new();
    *ENABLED.get_or_init(|| {
        matches!(
            std::env::var(RENAME_TAIL_CLEANUP_DEFER_HOLD_WORKER_ENV).ok().as_deref(),
            Some("1" | "true" | "TRUE" | "yes" | "YES" | "on" | "ON")
        )
    })
}

fn rename_foreground_active_lanes() -> &'static Vec<AtomicUsize> {
    static LANES: OnceLock<Vec<AtomicUsize>> = OnceLock::new();
    LANES.get_or_init(|| {
        let lanes =
            rustfs_utils::get_env_usize(RENAME_FOREGROUND_ACTIVE_LANES_ENV, DEFAULT_RENAME_FOREGROUND_ACTIVE_LANES).max(1);
        (0..lanes).map(|_| AtomicUsize::new(0)).collect()
    })
}

pub(in crate::set_disk) fn rename_foreground_active_count(disk_index: usize) -> usize {
    let lanes = rename_foreground_active_lanes();
    lanes[disk_index % lanes.len()].load(Ordering::Relaxed)
}

struct RenameForegroundActiveGuard {
    disk_index: usize,
}

impl Drop for RenameForegroundActiveGuard {
    fn drop(&mut self) {
        let lanes = rename_foreground_active_lanes();
        lanes[self.disk_index % lanes.len()].fetch_sub(1, Ordering::Relaxed);
    }
}

fn rename_foreground_active_guard(disk_index: usize) -> RenameForegroundActiveGuard {
    let lanes = rename_foreground_active_lanes();
    let active = lanes[disk_index % lanes.len()].fetch_add(1, Ordering::Relaxed) + 1;
    rustfs_io_metrics::record_put_object_stage_duration(
        rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_FOREGROUND_ACTIVE,
        active as f64,
    );
    RenameForegroundActiveGuard { disk_index }
}

type RenameTailCleanupFuture = Pin<Box<dyn Future<Output = ()> + Send + 'static>>;

struct RenameTailCleanupJob {
    enqueued_at: Instant,
    targets: usize,
    future: RenameTailCleanupFuture,
}

struct RenameTailCleanupQueue {
    sender: tokio::sync::mpsc::Sender<RenameTailCleanupJob>,
    queued: Arc<AtomicUsize>,
    oldest_enqueued_at: Arc<tokio::sync::Mutex<Option<Instant>>>,
}

async fn run_rename_tail_cleanup_job(job: RenameTailCleanupJob) {
    rustfs_io_metrics::record_put_object_stage_duration(
        rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFER_START_DELAY,
        job.enqueued_at.elapsed().as_secs_f64() * 1000.0,
    );
    rustfs_io_metrics::record_put_object_stage_duration(
        rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFER_TARGETS,
        job.targets as f64,
    );
    let worker_delay = rename_tail_cleanup_defer_worker_delay();
    if !worker_delay.is_zero() {
        let delay_started = rustfs_io_metrics::put_stage_timer();
        tokio::time::sleep(worker_delay).await;
        rustfs_io_metrics::record_put_object_stage_duration_from(
            rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFER_WORKER_DELAY,
            delay_started,
        );
    }
    let cleanup_started = rustfs_io_metrics::put_stage_timer();
    job.future.await;
    rustfs_io_metrics::record_put_object_stage_duration_from(
        rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFER_WORKER_DURATION,
        cleanup_started,
    );
    rustfs_io_metrics::record_put_object_stage_duration(
        rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFER_COMPLETED,
        1.0,
    );
    rustfs_io_metrics::record_put_object_stage_duration(
        rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFER_COMPLETED_LAG,
        job.enqueued_at.elapsed().as_secs_f64() * 1000.0,
    );
}

impl RenameTailCleanupQueue {
    fn new() -> Self {
        let (sender, receiver) = tokio::sync::mpsc::channel::<RenameTailCleanupJob>(rename_tail_cleanup_defer_queue_capacity());
        let queued = Arc::new(AtomicUsize::new(0));
        let active_workers = Arc::new(AtomicUsize::new(0));
        let oldest_enqueued_at = Arc::new(tokio::sync::Mutex::new(None::<Instant>));
        let receiver = Arc::new(tokio::sync::Mutex::new(receiver));
        if !rename_tail_cleanup_defer_hold_worker_enabled() {
            for _ in 0..rename_tail_cleanup_defer_workers() {
                let receiver = Arc::clone(&receiver);
                let queued = Arc::clone(&queued);
                let active_workers = Arc::clone(&active_workers);
                let oldest_enqueued_at = Arc::clone(&oldest_enqueued_at);
                tokio::spawn(async move {
                    loop {
                        let queued_before_poll = queued.load(Ordering::Relaxed);
                        let worker_poll_started = rustfs_io_metrics::put_stage_timer();
                        let Some(job) = receiver.lock().await.recv().await else {
                            return;
                        };
                        if queued_before_poll == 0 {
                            rustfs_io_metrics::record_put_object_stage_duration_from(
                                rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFER_WORKER_IDLE_WAIT,
                                worker_poll_started,
                            );
                        } else {
                            rustfs_io_metrics::record_put_object_stage_duration_from(
                                rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFER_WORKER_POLL_WAIT,
                                worker_poll_started,
                            );
                            rustfs_io_metrics::record_put_object_stage_duration_from(
                                rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFER_WORKER_JOB_WAIT,
                                worker_poll_started,
                            );
                        }
                        let mut batch = vec![job];
                        let batch_window = rename_tail_cleanup_defer_batch_window();
                        let queued_snapshot = queued.load(Ordering::Relaxed);
                        let oldest_snapshot = *oldest_enqueued_at.lock().await;
                        let batch_max = rename_tail_cleanup_defer_batch_target(
                            queued_snapshot,
                            oldest_snapshot.map(|oldest| oldest.elapsed()),
                        );
                        if batch_max > 1 && !batch_window.is_zero() {
                            let window_started = rustfs_io_metrics::put_stage_timer();
                            tokio::time::sleep(batch_window).await;
                            rustfs_io_metrics::record_put_object_stage_duration_from(
                                rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFER_BATCH_WINDOW,
                                window_started,
                            );
                        }
                        while batch.len() < batch_max {
                            let next = {
                                let mut locked = receiver.lock().await;
                                locked.try_recv().ok()
                            };
                            let Some(next) = next else {
                                break;
                            };
                            batch.push(next);
                        }
                        let queued_after_dequeue = queued.fetch_sub(batch.len(), Ordering::Relaxed).saturating_sub(batch.len());
                        if queued_after_dequeue == 0 {
                            *oldest_enqueued_at.lock().await = None;
                        }
                        rustfs_io_metrics::record_put_object_stage_duration(
                            rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFER_QUEUE_DEPTH,
                            queued_after_dequeue as f64,
                        );
                        rustfs_io_metrics::record_put_object_stage_duration(
                            rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFER_QUEUE_DEPTH_MAX_SAMPLE,
                            queued_after_dequeue as f64,
                        );
                        if let Some(oldest) = *oldest_enqueued_at.lock().await {
                            let oldest_age_ms = oldest.elapsed().as_secs_f64() * 1000.0;
                            rustfs_io_metrics::record_put_object_stage_duration(
                                rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFER_OLDEST_AGE,
                                oldest_age_ms,
                            );
                            rustfs_io_metrics::record_put_object_stage_duration(
                                rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFER_OLDEST_AGE_MAX_SAMPLE,
                                oldest_age_ms,
                            );
                        }
                        rustfs_io_metrics::record_put_object_stage_duration(
                            rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFER_BATCH_SIZE,
                            batch.len() as f64,
                        );
                        if batch.len() > 1 {
                            rustfs_io_metrics::record_put_object_stage_duration(
                                rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFER_BURST_BATCH_SIZE,
                                batch.len() as f64,
                            );
                        }
                        let active = active_workers.fetch_add(1, Ordering::Relaxed) + 1;
                        rustfs_io_metrics::record_put_object_stage_duration(
                            rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFER_WORKER_ACTIVE,
                            active as f64,
                        );
                        for job in batch {
                            run_rename_tail_cleanup_job(job).await;
                        }
                        active_workers.fetch_sub(1, Ordering::Relaxed);
                    }
                });
            }
        }
        Self {
            sender,
            queued,
            oldest_enqueued_at,
        }
    }

    async fn try_enqueue(&self, job: RenameTailCleanupJob) -> std::result::Result<(), RenameTailCleanupJob> {
        let queue_push_started = rustfs_io_metrics::put_stage_timer();
        {
            let mut oldest = self.oldest_enqueued_at.lock().await;
            if oldest.is_none() {
                *oldest = Some(job.enqueued_at);
            }
        }
        let queued_after_enqueue = self.queued.fetch_add(1, Ordering::Relaxed) + 1;
        if rename_tail_cleanup_defer_hold_worker_enabled() {
            rustfs_io_metrics::record_put_object_stage_duration(
                rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFER_ENQUEUED,
                1.0,
            );
            rustfs_io_metrics::record_put_object_stage_duration(
                rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFER_HOLD_WORKER,
                1.0,
            );
            rustfs_io_metrics::record_put_object_stage_duration(
                rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFER_QUEUE_DEPTH,
                queued_after_enqueue as f64,
            );
            rustfs_io_metrics::record_put_object_stage_duration(
                rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFER_QUEUE_DEPTH_MAX_SAMPLE,
                queued_after_enqueue as f64,
            );
            if let Some(oldest) = *self.oldest_enqueued_at.lock().await {
                let oldest_age_ms = oldest.elapsed().as_secs_f64() * 1000.0;
                rustfs_io_metrics::record_put_object_stage_duration(
                    rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFER_OLDEST_AGE,
                    oldest_age_ms,
                );
                rustfs_io_metrics::record_put_object_stage_duration(
                    rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFER_OLDEST_AGE_MAX_SAMPLE,
                    oldest_age_ms,
                );
            }
            rustfs_io_metrics::record_put_object_stage_duration_from(
                rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFER_QUEUE_PUSH,
                queue_push_started,
            );
            return Ok(());
        }
        match self.sender.try_send(job) {
            Ok(()) => {
                rustfs_io_metrics::record_put_object_stage_duration(
                    rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFER_ENQUEUED,
                    1.0,
                );
                rustfs_io_metrics::record_put_object_stage_duration(
                    rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFER_QUEUE_DEPTH,
                    queued_after_enqueue as f64,
                );
                rustfs_io_metrics::record_put_object_stage_duration(
                    rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFER_QUEUE_DEPTH_MAX_SAMPLE,
                    queued_after_enqueue as f64,
                );
                if let Some(oldest) = *self.oldest_enqueued_at.lock().await {
                    let oldest_age_ms = oldest.elapsed().as_secs_f64() * 1000.0;
                    rustfs_io_metrics::record_put_object_stage_duration(
                        rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFER_OLDEST_AGE,
                        oldest_age_ms,
                    );
                    rustfs_io_metrics::record_put_object_stage_duration(
                        rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFER_OLDEST_AGE_MAX_SAMPLE,
                        oldest_age_ms,
                    );
                }
                rustfs_io_metrics::record_put_object_stage_duration_from(
                    rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFER_QUEUE_PUSH,
                    queue_push_started,
                );
                Ok(())
            }
            Err(err) => {
                self.queued.fetch_sub(1, Ordering::Relaxed);
                if self.queued.load(Ordering::Relaxed) == 0 {
                    *self.oldest_enqueued_at.lock().await = None;
                }
                rustfs_io_metrics::record_put_object_stage_duration(
                    rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFER_FALLBACK_SYNC,
                    1.0,
                );
                rustfs_io_metrics::record_put_object_stage_duration(
                    rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFER_QUEUE_DEPTH,
                    self.queued.load(Ordering::Relaxed) as f64,
                );
                rustfs_io_metrics::record_put_object_stage_duration(
                    rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFER_QUEUE_DEPTH_MAX_SAMPLE,
                    self.queued.load(Ordering::Relaxed) as f64,
                );
                rustfs_io_metrics::record_put_object_stage_duration_from(
                    rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFER_QUEUE_PUSH,
                    queue_push_started,
                );
                Err(err.into_inner())
            }
        }
    }
}

fn rename_tail_cleanup_queue() -> &'static RenameTailCleanupQueue {
    static QUEUE: OnceLock<RenameTailCleanupQueue> = OnceLock::new();
    QUEUE.get_or_init(RenameTailCleanupQueue::new)
}

const EVENT_SET_DISK_RENAME_ROLLBACK: &str = "set_disk_rename_rollback";
const EVENT_SET_DISK_RENAME_SLOT_SLOW: &str = "set_disk_rename_slot_slow";
const RENAME_SLOT_DIAGNOSTIC_TARGET: &str = "rustfs_ecstore::rename_slot_diag";
const RENAME_SLOT_DIAGNOSTIC_THRESHOLD: Duration = Duration::from_millis(50);
const PUT_RENAME_POST_QUORUM_DISPATCH_GRACE: Duration = Duration::from_secs(1);

#[derive(Clone, Copy)]
enum RenameDispatchState {
    NotDispatched,
    RejectedBeforePublication,
    MayHavePublished,
}

struct SlotRenameOutcome {
    slot: usize,
    dispatch_state: RenameDispatchState,
    completion: std::thread::Result<disk::error::Result<disk::RenameDataResp>>,
}

impl SlotRenameOutcome {
    fn unavailable_disk(slot: usize) -> Self {
        Self {
            slot,
            dispatch_state: RenameDispatchState::NotDispatched,
            completion: Ok(Err(DiskError::DiskNotFound)),
        }
    }
}

#[derive(Default)]
struct RenameFanoutPlan {
    batch_slot_mask: u16,
    batch_groups: Vec<RenameBatchGroup>,
}

struct RenameBatchGroup {
    representative: DiskStore,
    slots: Vec<usize>,
}

struct RenameSlotPaths {
    src_bucket: String,
    src_object: String,
    dst_bucket: String,
    dst_object: String,
    slow_unary_trace: Option<Box<SlowUnaryRenameTrace>>,
}

impl RenameSlotPaths {
    fn new(src_bucket: &str, src_object: &str, dst_bucket: &str, dst_object: &str) -> Self {
        Self {
            src_bucket: src_bucket.to_owned(),
            src_object: src_object.to_owned(),
            dst_bucket: dst_bucket.to_owned(),
            dst_object: dst_object.to_owned(),
            slow_unary_trace: None,
        }
    }

    fn spawn_rollback_backup_reclaim(
        self: &Arc<Self>,
        disk: DiskStore,
        rollback_dir: Uuid,
        first_path: &mut Option<(Uuid, Arc<String>)>,
    ) -> tokio::task::JoinHandle<disk::error::Result<()>> {
        let (first_dir, first_path) = first_path.get_or_insert_with(|| {
            (
                rollback_dir,
                Arc::new(format!("{}/{rollback_dir}/{STORAGE_FORMAT_FILE_BACKUP}", self.dst_object)),
            )
        });
        let shared_path = (*first_dir == rollback_dir).then(|| Arc::clone(first_path));
        let paths = Arc::clone(self);
        tokio::spawn(async move {
            let distinct_path;
            let backup_path = match shared_path.as_deref() {
                Some(path) => path,
                None => {
                    distinct_path = format!("{}/{rollback_dir}/{STORAGE_FORMAT_FILE_BACKUP}", paths.dst_object);
                    &distinct_path
                }
            };
            disk.delete(&paths.dst_bucket, backup_path, DeleteOptions::default()).await
        })
    }
}

struct SlowUnaryRenameTrace {
    fanout_id: Uuid,
    started_at: Instant,
    trace_id: Option<String>,
}

fn slow_rename_slot_trace_enabled() -> bool {
    rustfs_io_metrics::put_stage_metrics_enabled()
        && tracing::event_enabled!(target: RENAME_SLOT_DIAGNOSTIC_TARGET, tracing::Level::TRACE)
}

pub(in crate::set_disk) fn capture_slow_rename_trace_id() -> Option<String> {
    if slow_rename_slot_trace_enabled() {
        crate::cluster::rpc::context_propagation::current_trace_id()
    } else {
        None
    }
}

impl SlowUnaryRenameTrace {
    fn start(trace_id: Option<String>) -> Option<Box<Self>> {
        slow_rename_slot_trace_enabled().then(|| {
            Box::new(Self {
                fanout_id: Uuid::new_v4(),
                started_at: Instant::now(),
                trace_id,
            })
        })
    }

    fn slow_durations(&self, disk_started_at: Instant, now: Instant) -> Option<(Duration, Duration)> {
        if now.duration_since(self.started_at) < RENAME_SLOT_DIAGNOSTIC_THRESHOLD {
            return None;
        }
        Some((disk_started_at.duration_since(self.started_at), now.duration_since(disk_started_at)))
    }

    fn record(&self, disk: &DiskStore, slot: usize, started_at: Instant, completed_at: Instant, success: bool) {
        let Some((before_disk_call, disk_call)) = self.slow_durations(started_at, completed_at) else {
            return;
        };
        // JSON formatters may still render the current span for a root event.
        // Keep that context free of request and endpoint data.
        let scope = tracing::trace_span!(target: RENAME_SLOT_DIAGNOSTIC_TARGET, parent: None, "rename_slot_diagnostic");
        if scope.is_disabled() && tracing::Span::current().id().is_some() {
            return;
        }
        let endpoint = disk.endpoint();
        scope.in_scope(|| {
            tracing::trace!(
                target: RENAME_SLOT_DIAGNOSTIC_TARGET,
                parent: None,
                event = EVENT_SET_DISK_RENAME_SLOT_SLOW,
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_SET_DISK,
                result = if success { "ok" } else { "error" },
                fanout_id = %self.fanout_id,
                trace_id = self.trace_id.as_deref(),
                fanout_slot = slot,
                pool_index = endpoint.pool_idx,
                set_index = endpoint.set_idx,
                disk_index = endpoint.disk_idx,
                location = if disk.is_local() { "local" } else { "remote" },
                before_disk_call_us = u64::try_from(before_disk_call.as_micros()).unwrap_or(u64::MAX),
                disk_call_us = u64::try_from(disk_call.as_micros()).unwrap_or(u64::MAX),
                "Slow unary rename slot"
            );
        });
    }
}

struct RenameSlotContext {
    slot: usize,
    disk: Option<DiskStore>,
    file_infos: Arc<Vec<FileInfo>>,
    scanner_token: Option<Uuid>,
    namespace_owner: Option<Arc<dyn Send + Sync>>,
    publication_scope: Option<crate::object_api::ScannerPublicationCommitScope>,
    paths: Arc<RenameSlotPaths>,
    successful_completion_rank: Option<Arc<AtomicUsize>>,
    write_quorum: usize,
    dispatch_deadline: Option<disk::RenameDispatchDeadline>,
}

struct RenameOutcomeProducerArgs {
    disks: Arc<Vec<Option<DiskStore>>>,
    file_infos: Arc<Vec<FileInfo>>,
    fence_tokens: Option<Arc<Vec<Option<Uuid>>>>,
    paths: Arc<RenameSlotPaths>,
    namespace_owner: Option<Arc<dyn Send + Sync>>,
    publication_scope: Option<crate::object_api::ScannerPublicationCommitScope>,
    write_quorum: usize,
    allow_batch: bool,
    dispatch_deadline: Option<disk::RenameDispatchDeadline>,
}

impl RenameOutcomeProducerArgs {
    fn plan(&self) -> RenameFanoutPlan {
        debug_assert!(!self.allow_batch || self.publication_scope.is_none());
        if self.allow_batch {
            SetDisks::plan_rename_fanout(
                &self.disks,
                &self.file_infos,
                self.fence_tokens.as_deref().map(Vec::as_slice),
                &self.paths.src_bucket,
                &self.paths.dst_bucket,
                &self.paths.dst_object,
            )
        } else {
            RenameFanoutPlan::default()
        }
    }

    fn unary_slots<'a>(
        &'a self,
        batch_slot_mask: u16,
        completion_rank: &'a Option<Arc<AtomicUsize>>,
    ) -> impl Iterator<Item = (usize, Option<RenameSlotContext>)> + 'a {
        self.disks.iter().enumerate().filter_map(move |(slot, disk)| {
            if batch_slot_mask != 0 && batch_slot_mask & (1_u16 << slot) != 0 {
                return None;
            }
            let Some(disk) = disk.as_ref() else {
                return Some((slot, None));
            };
            let dispatch_deadline = self.dispatch_deadline.as_ref().filter(|_| !disk.is_local()).cloned();
            let context = RenameSlotContext {
                slot,
                disk: Some(disk.clone()),
                file_infos: self.file_infos.clone(),
                scanner_token: self.fence_tokens.as_ref().and_then(|tokens| tokens[slot]),
                namespace_owner: self.namespace_owner.clone(),
                publication_scope: self.publication_scope.clone(),
                paths: self.paths.clone(),
                successful_completion_rank: completion_rank.clone(),
                write_quorum: self.write_quorum,
                dispatch_deadline,
            };
            Some((slot, Some(context)))
        })
    }
}

struct RenameOutcomeProducers {
    outcomes: mpsc::Receiver<SlotRenameOutcome>,
    tasks: JoinSet<()>,
}

struct PreparedRenameSlot {
    context: RenameSlotContext,
    indexed_file_info: Option<FileInfo>,
}

#[cfg(test)]
type RenameSlotTaskGuard = rename_fanout_barrier::TaskGuard;
#[cfg(not(test))]
type RenameSlotTaskGuard = ();

struct AdmittedRenameSlot {
    prepared: PreparedRenameSlot,
    _task_guard: RenameSlotTaskGuard,
}

struct RenameSlotObservation {
    started_at: Option<Instant>,
    _foreground_guard: RenameForegroundActiveGuard,
    disk_wait_stage: &'static str,
    successful_completion_rank: Option<Arc<AtomicUsize>>,
    write_quorum: usize,
}

impl PreparedRenameSlot {
    fn file_info(&self) -> &FileInfo {
        self.indexed_file_info
            .as_ref()
            .unwrap_or(&self.context.file_infos[self.context.slot])
    }
}

impl RenameSlotObservation {
    fn start(prepared: &PreparedRenameSlot) -> disk::error::Result<Self> {
        let disk = prepared.context.disk.as_ref().ok_or(DiskError::DiskNotFound)?;
        Ok(Self {
            started_at: rustfs_io_metrics::put_stage_timer(),
            _foreground_guard: rename_foreground_active_guard(prepared.context.slot),
            disk_wait_stage: if disk.is_local() {
                rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_DISK_WAIT_LOCAL
            } else {
                rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_DISK_WAIT_REMOTE
            },
            successful_completion_rank: prepared.context.successful_completion_rank.clone(),
            write_quorum: prepared.context.write_quorum,
        })
    }

    fn finish(self, result: &disk::error::Result<disk::RenameDataResp>) {
        if let Some(started_at) = self.started_at {
            let duration_ms = started_at.elapsed().as_secs_f64() * 1000.0;
            rustfs_io_metrics::record_put_object_stage_duration(
                rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_DISK_WAIT,
                duration_ms,
            );
            rustfs_io_metrics::record_put_object_stage_duration(self.disk_wait_stage, duration_ms);
            let position = if result.is_ok() {
                let rank = self
                    .successful_completion_rank
                    .as_ref()
                    .map(|rank| rank.fetch_add(1, Ordering::Relaxed) + 1)
                    .unwrap_or(1);
                if rank <= self.write_quorum {
                    rustfs_io_metrics::PUT_RENAME_DISK_WAIT_COMPLETION_POSITION_QUORUM_FIRST
                } else {
                    rustfs_io_metrics::PUT_RENAME_DISK_WAIT_COMPLETION_POSITION_QUORUM_TAIL
                }
            } else {
                rustfs_io_metrics::PUT_RENAME_DISK_WAIT_COMPLETION_POSITION_ERROR
            };
            rustfs_io_metrics::record_put_rename_disk_wait_completion(position, duration_ms);
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum RenameRollbackOutcome {
    NotAttempted(DiskError),
    RejectedBeforePublication(DiskError),
    Indeterminate(DiskError),
    Succeeded,
    Failed(DiskError),
    Panicked,
    Cancelled,
}

impl RenameRollbackOutcome {
    fn stage(&self) -> &'static str {
        match self {
            Self::NotAttempted(_) => "rename_not_dispatched",
            Self::RejectedBeforePublication(_) => "rename_rejected_before_publication",
            Self::Indeterminate(_) => "rename_indeterminate",
            Self::Succeeded => "undo_succeeded",
            Self::Failed(_) => "undo_failed",
            Self::Panicked => "undo_panicked",
            Self::Cancelled => "undo_cancelled",
        }
    }

    fn undo_attempted(&self) -> bool {
        matches!(self, Self::Succeeded | Self::Failed(_) | Self::Panicked | Self::Cancelled)
    }

    fn needs_recovery(&self) -> bool {
        matches!(self, Self::Indeterminate(_) | Self::Failed(_) | Self::Panicked | Self::Cancelled)
    }
}

#[derive(Debug, Clone)]
struct RenameRollbackDiskOutcome {
    disk_index: usize,
    rollback_dir: Option<Uuid>,
    outcome: RenameRollbackOutcome,
}

#[derive(Debug)]
struct RenameRollbackReport {
    disks: Vec<RenameRollbackDiskOutcome>,
}

/// Shares rollback completion with the staging owner without replacing the
/// original disk/quorum error returned by the rename operation.
#[derive(Clone, Default)]
pub(in crate::set_disk) struct RenameRollbackReceipt(Arc<OnceLock<RenameRollbackReport>>);

impl RenameRollbackReceipt {
    pub(in crate::set_disk) fn is_incomplete(&self) -> bool {
        self.0
            .get()
            .is_some_and(|report| report.disks.iter().any(|disk| disk.outcome.needs_recovery()))
    }
}

/// Physical callbacks retain this holder, never independent logical-guard
/// references. A verified quorum success can release those references without
/// revoking native mutation leases, accounting or resource ownership.
pub(in crate::set_disk) struct MultipartLogicalGuards {
    payload: parking_lot::Mutex<Option<Box<dyn Send + Sync>>>,
}

impl MultipartLogicalGuards {
    pub(in crate::set_disk) fn new(payload: impl Send + Sync + 'static) -> Arc<Self> {
        Arc::new(Self {
            payload: parking_lot::Mutex::new(Some(Box::new(payload))),
        })
    }

    fn release_after_native_quorum(&self) {
        let payload = self.payload.lock().take();
        drop(payload);
    }
}

struct PublishingMultipartRecoveryContext {
    disks: Vec<Option<DiskStore>>,
    fallback_geometry: Option<crate::disk::multipart_source::SourceGeometry>,
    source: String,
    target: (String, String),
    namespace_commit_guard: Option<Arc<crate::runtime::instance::NamespaceCommitGuard>>,
}

/// The only owner of the original native publication capabilities. The full
/// non-early-ACK fanout has no producer after `join_all`; consuming this owner
/// makes the success decision irreversible even if a later quota/tail step fails.
///
/// If dropped with unspent capabilities before either `succeeded()` or
/// `failed_owned()` consumes them, `Drop` dispatches detached `recover_source`
/// recovery on the current tokio runtime so cancelled/dropped requests never
/// silently leak live undo capabilities.
struct PublishingMultipartCapabilities {
    publications: Vec<Option<crate::disk::multipart_source::MultipartPublicationResult>>,
    authority: crate::disk::multipart_source::ProofVerificationContext,
    commit_owner: Option<Arc<dyn Send + Sync>>,
    logical_guards: Option<Arc<MultipartLogicalGuards>>,
    recovery_context: Option<PublishingMultipartRecoveryContext>,
}

impl PublishingMultipartCapabilities {
    #[allow(clippy::too_many_arguments)]
    fn new(
        disks: &[Option<DiskStore>],
        file_infos: &[FileInfo],
        source: &str,
        target: (&str, &str),
        authority: crate::disk::multipart_source::ProofVerificationContext,
        commit_owner: Option<Arc<dyn Send + Sync>>,
        logical_guards: Option<Arc<MultipartLogicalGuards>>,
        namespace_commit_guard: Option<Arc<crate::runtime::instance::NamespaceCommitGuard>>,
    ) -> Self {
        let fallback_geometry = disks.iter().zip(file_infos).find_map(|(disk, info)| {
            (disk.is_some() && info.has_valid_erasure_geometry() && info.erasure.distribution.len() == disks.len()).then(|| {
                crate::disk::multipart_source::SourceGeometry {
                    data_blocks: info.erasure.data_blocks,
                    parity_blocks: info.erasure.parity_blocks,
                    block_size: info.erasure.block_size,
                    distribution: info.erasure.distribution.clone(),
                }
            })
        });
        Self {
            publications: (0..disks.len()).map(|_| None).collect(),
            authority,
            commit_owner,
            logical_guards,
            recovery_context: Some(PublishingMultipartRecoveryContext {
                disks: disks.to_vec(),
                fallback_geometry,
                source: source.to_owned(),
                target: (target.0.to_owned(), target.1.to_owned()),
                namespace_commit_guard,
            }),
        }
    }

    fn succeeded(mut self) {
        // This consumes the only failed-owner capability collection before
        // logical locks can become available to a subsequent operation.
        self.publications.clear();
        self.recovery_context = None;
        self.commit_owner = None;
        if let Some(logical_guards) = self.logical_guards.take() {
            logical_guards.release_after_native_quorum();
        }
    }

    fn take_recovery_task(&mut self, require_capability: bool) -> Option<(bool, tokio::task::JoinHandle<()>)> {
        let has_capability = self.publications.iter().any(Option::is_some);
        if require_capability && !has_capability {
            return None;
        }
        let context = self.recovery_context.take()?;
        let fallback_geometry = context.fallback_geometry?;
        let mut capabilities = std::mem::take(&mut self.publications);
        if fallback_geometry.distribution.len() != context.disks.len() || capabilities.len() != context.disks.len() {
            return None;
        }
        let mut physical_disks = vec![None; context.disks.len()];
        let mut physical_capabilities = (0..context.disks.len()).map(|_| None).collect::<Vec<_>>();
        for (physical, logical) in fallback_geometry.distribution.iter().copied().enumerate() {
            let logical = logical.checked_sub(1).filter(|slot| *slot < context.disks.len())?;
            physical_disks[physical] = context.disks[logical].clone();
            physical_capabilities[physical] = capabilities[logical].take();
        }
        let handle = tokio::runtime::Handle::try_current().ok()?;
        let source = context.source;
        let target = context.target;
        let authority = self.authority.clone();
        let namespace_owner = self
            .commit_owner
            .take()
            .or_else(|| context.namespace_commit_guard.map(|owner| owner as Arc<dyn Send + Sync>));
        let recovery = handle.spawn(crate::disk::with_optional_resource_unit(
            crate::disk::current_resource_unit(),
            async move {
                // Own the capabilities, accounting and physical recovery tails
                // independently of both the request and its undo waiter.
                let _namespace_owner = namespace_owner.clone();
                let _ = super::multipart_source::recover_source(
                    &physical_disks,
                    &fallback_geometry,
                    (&target.0, &target.1, &source),
                    Some(physical_capabilities),
                    &authority,
                    namespace_owner,
                )
                .await;
            },
        ));
        Some((has_capability, recovery))
    }

    async fn failed_owned(mut self) {
        let Some((has_capability, recovery)) = self.take_recovery_task(false) else {
            return;
        };
        if has_capability {
            let timeout = crate::disk::disk_store::get_max_timeout_duration();
            if timeout.is_zero() {
                let _ = recovery.await;
            } else {
                let _ = tokio::time::timeout(timeout, recovery).await;
            }
        }
        // Zero acknowledged capabilities cannot authorize synchronous Undo.
        // Inspecting unknown outcomes must not add another full disk deadline
        // to the original publication timeout. Dropping the JoinHandle only
        // detaches its owner; a later retry can confirm a completed target.
        // The original write-quorum error remains the API result in every case.
    }
}

impl Drop for PublishingMultipartCapabilities {
    fn drop(&mut self) {
        if let Some((_, recovery)) = self.take_recovery_task(true) {
            drop(recovery);
        }
    }
}

struct RenameRollbackOwnership {
    write_quorum: usize,
    receipt: Option<RenameRollbackReceipt>,
    namespace_commit_guard: Option<Arc<crate::runtime::instance::NamespaceCommitGuard>>,
}

async fn inspect_incomplete_rename_rollback(
    disks: &[Option<DiskStore>],
    bucket: &str,
    object: &str,
    submitter: ReadRepairAdmissionSubmitter,
) -> ReadRepairAdmissionOutcome {
    let location = disks.iter().flatten().next().map(|disk| disk.get_disk_location());
    let mut request = rustfs_heal_contracts::heal_channel::create_heal_request_with_options(
        bucket.to_string(),
        Some(object.to_string()),
        false,
        Some(HealChannelPriority::High),
        location.as_ref().and_then(|location| location.pool_idx),
        location.as_ref().and_then(|location| location.set_idx),
    );
    // A failed write's surviving minority is not an authoritative heal source.
    // Request inspection only: MRF PartialWrite would schedule mutating repair.
    request.dry_run = Some(true);
    request.remove_corrupted = Some(false);
    request.recreate_missing = Some(false);
    request.update_parity = Some(false);
    request.recursive = Some(false);
    tokio::time::timeout(Duration::from_secs(1), submitter(request))
        .await
        .unwrap_or_else(|_| ReadRepairAdmissionOutcome::Failed("rollback inspection admission timed out".to_string()))
}

fn rename_rollback_task_outcome(
    result: std::result::Result<disk::error::Result<()>, tokio::task::JoinError>,
) -> RenameRollbackOutcome {
    match result {
        Ok(Ok(())) => RenameRollbackOutcome::Succeeded,
        Ok(Err(err)) => RenameRollbackOutcome::Failed(err),
        Err(err) if err.is_panic() => RenameRollbackOutcome::Panicked,
        Err(_) => RenameRollbackOutcome::Cancelled,
    }
}

fn rename_provably_below_quorum(
    slots: usize,
    errors: &[Option<DiskError>],
    dispatch: &[RenameDispatchState],
    write_quorum: usize,
) -> bool {
    // A timeout or an unobserved/aborted task can already have published.
    slots == errors.len()
        && slots == dispatch.len()
        && write_quorum <= slots
        && errors
            .iter()
            .zip(dispatch)
            .filter(|(err, state)| err.is_none() || matches!(state, RenameDispatchState::MayHavePublished))
            .count()
            < write_quorum
}

async fn rollback_failed_rename(
    disks: Arc<Vec<Option<DiskStore>>>,
    file_infos: Arc<Vec<FileInfo>>,
    errs: Vec<Option<DiskError>>,
    dispatch_states: smallvec::SmallVec<RenameDispatchState, MAX_ERASURE_SET_DRIVE_COUNT>,
    rollback_dirs: Vec<Option<Uuid>>,
    paths: Arc<RenameSlotPaths>,
    ownership: RenameRollbackOwnership,
) {
    let RenameRollbackOwnership {
        write_quorum,
        receipt,
        namespace_commit_guard,
    } = ownership;
    let definitively_failed = rename_provably_below_quorum(disks.len(), &errs, &dispatch_states, write_quorum);
    let rollback_disks = Arc::clone(&disks);
    let rollback_paths = Arc::clone(&paths);
    let coordinator_failure_receipt = receipt.clone();
    // Own both undo mutations and their accounting: a cancelled requester must
    // not leave detached disk tasks without the recovery evidence they produce.
    let rollback = tokio::spawn(async move {
        let disks = rollback_disks.as_slice();
        let dst = (rollback_paths.dst_bucket.as_str(), rollback_paths.dst_object.as_str());
        let mut file_infos = Arc::try_unwrap(file_infos);

        let mut outcomes = Vec::with_capacity(disks.len());
        let mut tasks: smallvec::SmallVec<_, MAX_ERASURE_SET_DRIVE_COUNT> = smallvec::SmallVec::with_capacity(disks.len());
        for (disk_index, disk) in disks.iter().enumerate() {
            let rollback_dir = rollback_dirs.get(disk_index).copied().flatten();
            let outcome = match &errs[disk_index] {
                Some(err) => match dispatch_states[disk_index] {
                    RenameDispatchState::NotDispatched => RenameRollbackOutcome::NotAttempted(err.clone()),
                    RenameDispatchState::RejectedBeforePublication => {
                        RenameRollbackOutcome::RejectedBeforePublication(err.clone())
                    }
                    RenameDispatchState::MayHavePublished => RenameRollbackOutcome::Indeterminate(err.clone()),
                },
                None => RenameRollbackOutcome::Failed(DiskError::DiskNotFound),
            };
            outcomes.push(RenameRollbackDiskOutcome {
                disk_index,
                rollback_dir,
                outcome,
            });
            if errs[disk_index].is_some() {
                continue;
            }
            let Some(disk) = disk.clone() else {
                continue;
            };
            let fi = match &mut file_infos {
                Ok(owned) => std::mem::take(&mut owned[disk_index]),
                Err(shared) => shared[disk_index].clone(),
            };
            let paths = Arc::clone(&rollback_paths);
            let disk_namespace_commit_guard = namespace_commit_guard.clone();
            let task = tokio::spawn(async move {
                let _namespace_commit_guard = disk_namespace_commit_guard.clone();
                let (bucket, object) = (paths.dst_bucket.as_str(), paths.dst_object.as_str());
                #[allow(clippy::let_unit_value)]
                let _task_guard = SetDisks::rename_fanout_task_guard(object);
                SetDisks::rename_fanout_barrier(object, disk_index, rename_fanout_barrier_phase::ROLLBACK).await;
                #[cfg(test)]
                rollback_fault_injection::before_undo(object, disk_index)?;
                // Require the guarded RPC even for a first publication.
                // An older peer rejects CheckGeneration without a backup.
                let original_overwrite = (!crate::bucket::utils::is_meta_bucketname(bucket)
                    && fi.version_id.is_none_or(|id| id.is_nil())
                    && !fi.deleted)
                    .then_some(if rollback_dir.is_some() && definitively_failed {
                        disk::OriginalOverwriteUndo::RecordAbort
                    } else {
                        disk::OriginalOverwriteUndo::CheckGeneration
                    });
                let mut fi = fi;
                if original_overwrite.is_some() && rollback_dir.is_none() && fi.erasure.index == 0 {
                    // Match prepare_rename_slot's per-drive projection.
                    fi.erasure.index = disk_index + 1;
                }
                disk.undo_write_with_namespace_owner(
                    bucket,
                    object,
                    fi,
                    DeleteOptions {
                        undo_write: true,
                        old_data_dir: rollback_dir,
                        original_overwrite,
                        ..Default::default()
                    },
                    disk_namespace_commit_guard.map(|owner| owner as Arc<dyn Send + Sync>),
                )
                .await
            });
            tasks.push(async move { (disk_index, task.await) });
        }
        #[cfg(test)]
        rollback_fault_injection::after_undo_dispatch(dst.1);
        let _namespace_commit_guard = namespace_commit_guard;
        for (disk_index, result) in join_all(tasks).await {
            outcomes[disk_index].outcome = rename_rollback_task_outcome(result);
        }

        record_rename_rollback_outcomes(disks, outcomes, dst, receipt).await;
    });
    if rollback.await.is_err() {
        record_indeterminate_rename(&disks, (&paths.dst_bucket, &paths.dst_object), coordinator_failure_receipt).await;
    }
}

async fn record_indeterminate_rename(disks: &[Option<DiskStore>], dst: (&str, &str), receipt: Option<RenameRollbackReceipt>) {
    let outcomes = disks
        .iter()
        .enumerate()
        .map(|(disk_index, disk)| RenameRollbackDiskOutcome {
            disk_index,
            rollback_dir: None,
            outcome: if disk.is_some() {
                RenameRollbackOutcome::Indeterminate(DiskError::Unexpected)
            } else {
                RenameRollbackOutcome::NotAttempted(DiskError::DiskNotFound)
            },
        })
        .collect();
    record_rename_rollback_outcomes(disks, outcomes, dst, receipt).await;
}

async fn record_rename_rollback_outcomes(
    disks: &[Option<DiskStore>],
    outcomes: Vec<RenameRollbackDiskOutcome>,
    dst: (&str, &str),
    receipt: Option<RenameRollbackReceipt>,
) {
    let (bucket, object) = dst;
    let attempted = outcomes.iter().filter(|disk| disk.outcome.undo_attempted()).count();
    let failed = outcomes
        .iter()
        .filter(|disk| disk.outcome.undo_attempted() && disk.outcome.needs_recovery())
        .count();
    let indeterminate = outcomes
        .iter()
        .filter(|disk| matches!(disk.outcome, RenameRollbackOutcome::Indeterminate(_)))
        .count();
    let succeeded = attempted - failed;
    for disk in &outcomes {
        counter!("rustfs_rename_rollback_disks_total", "stage" => disk.outcome.stage()).increment(1);
        if disk.outcome.needs_recovery() {
            let location = disks[disk.disk_index].as_ref().map(|disk| disk.get_disk_location());
            warn!(
                event = EVENT_SET_DISK_RENAME_ROLLBACK,
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_SET_DISK,
                state = "recovery_required",
                stage = disk.outcome.stage(),
                pool_index = ?location.as_ref().and_then(|location| location.pool_idx),
                set_index = ?location.as_ref().and_then(|location| location.set_idx),
                disk_index = disk.disk_index,
                bucket,
                object,
                rollback_dir = ?disk.rollback_dir,
                outcome = ?disk.outcome,
                attempted,
                succeeded,
                failed,
                indeterminate,
                "rename rollback incomplete; preserve recovery material"
            );
        }
    }
    if let Some(receipt) = receipt {
        let _ = receipt.0.set(RenameRollbackReport { disks: outcomes });
    }
    if failed > 0 || indeterminate > 0 {
        let result = inspect_incomplete_rename_rollback(disks, bucket, object, send_read_repair_heal_request).await;
        let admission = match &result {
            ReadRepairAdmissionOutcome::Response(response) => response.result_label(),
            ReadRepairAdmissionOutcome::Failed(_) => "failed",
        };
        counter!("rustfs_rename_rollback_inspection_total", "admission" => admission).increment(1);
        warn!(
            event = EVENT_SET_DISK_RENAME_ROLLBACK,
            component = LOG_COMPONENT_ECSTORE,
            subsystem = LOG_SUBSYSTEM_SET_DISK,
            state = "recovery_required",
            stage = "inspection_admission",
            bucket,
            object,
            attempted,
            succeeded,
            failed,
            indeterminate,
            admission,
            outcome = ?result,
            "rename rollback inspection requested; recovery remains incomplete"
        );
    }
}

/// Options shared by the normal and early-ack rename fanouts. Keeping the
/// quorum and optional scanner lease map together avoids widening either
/// fanout helper's argument list while preserving the fence semantics.
pub(in crate::set_disk) struct RenameDataFenceOptions<'a> {
    write_quorum: usize,
    scanner_publication_lease_tokens: Option<&'a HashMap<String, Uuid>>,
    scanner_publication_commit_scope: Option<crate::object_api::ScannerPublicationCommitScope>,
    namespace_commit_guard: Option<Arc<crate::runtime::instance::NamespaceCommitGuard>>,
    /// A fence the caller lends to every drive's rename. Each drive keeps it until
    /// its own rename ends, even if the coordinator stops waiting for that drive.
    lent_fence: Option<Arc<dyn Send + Sync>>,
    rollback_receipt: Option<RenameRollbackReceipt>,
    multipart_proof_authority: Option<crate::disk::multipart_source::ProofVerificationContext>,
    multipart_commit_owner: Option<Arc<MultipartLogicalGuards>>,
    bound_dispatch_after_quorum: bool,
    require_tail_drain: bool,
    slow_trace_id: Option<String>,
}

impl<'a> RenameDataFenceOptions<'a> {
    pub(in crate::set_disk) fn new(
        write_quorum: usize,
        scanner_publication_lease_tokens: Option<&'a HashMap<String, Uuid>>,
    ) -> Self {
        Self {
            write_quorum,
            scanner_publication_lease_tokens,
            scanner_publication_commit_scope: None,
            namespace_commit_guard: None,
            lent_fence: None,
            rollback_receipt: None,
            multipart_proof_authority: None,
            multipart_commit_owner: None,
            bound_dispatch_after_quorum: false,
            require_tail_drain: false,
            slow_trace_id: None,
        }
    }

    pub(in crate::set_disk) fn with_quorum_bounded_dispatch(mut self, enabled: bool) -> Self {
        self.bound_dispatch_after_quorum = enabled;
        self
    }

    pub(in crate::set_disk) fn with_required_tail_drain(mut self, required: bool) -> Self {
        self.require_tail_drain = required;
        self
    }

    pub(in crate::set_disk) fn with_slow_trace_id(mut self, trace_id: Option<String>) -> Self {
        self.slow_trace_id = trace_id;
        self
    }

    pub(in crate::set_disk) fn with_multipart_commit_owner(mut self, owner: Arc<MultipartLogicalGuards>) -> Self {
        self.multipart_commit_owner = Some(owner);
        self
    }

    pub(in crate::set_disk) fn with_multipart_proof_authority(
        mut self,
        authority: crate::disk::multipart_source::ProofVerificationContext,
    ) -> Self {
        self.multipart_proof_authority = Some(authority);
        self
    }

    pub(in crate::set_disk) fn with_rollback_receipt(mut self, receipt: RenameRollbackReceipt) -> Self {
        self.rollback_receipt = Some(receipt);
        self
    }

    pub(in crate::set_disk) fn with_publication_scope(
        mut self,
        scanner_publication_commit_scope: Option<crate::object_api::ScannerPublicationCommitScope>,
    ) -> Self {
        self.scanner_publication_commit_scope = scanner_publication_commit_scope;
        self
    }

    pub(in crate::set_disk) fn with_namespace_commit_guard(
        mut self,
        namespace_commit_guard: Option<Arc<crate::runtime::instance::NamespaceCommitGuard>>,
    ) -> Self {
        self.namespace_commit_guard = namespace_commit_guard;
        self
    }

    pub(in crate::set_disk) fn with_lent_fence(mut self, lent_fence: Option<Arc<dyn Send + Sync>>) -> Self {
        self.lent_fence = lent_fence;
        self
    }
}

/// Everything one drive's rename must keep alive until it has ended.
fn rename_slot_owner(
    owner: Option<Arc<dyn Send + Sync>>,
    lent_fence: Option<Arc<dyn Send + Sync>>,
) -> Option<Arc<dyn Send + Sync>> {
    match (owner, lent_fence) {
        (Some(owner), Some(lent_fence)) => Some(Arc::new((owner, lent_fence))),
        (owner, lent_fence) => owner.or(lent_fence),
    }
}

#[allow(dead_code, reason = "asserted by this file's tests (backlog#1823)")]
type RenameDataLegacyTuple = (
    Vec<Option<DiskStore>>,
    RenameConvergence,
    Option<Uuid>,
    Vec<Option<DiskStore>>,
    Option<OldCurrentSize>,
);

fn put_rename_early_ack_enabled() -> bool {
    fn read() -> bool {
        rustfs_utils::get_env_bool(ENV_RUSTFS_PUT_RENAME_EARLY_ACK_ENABLE, true)
    }
    #[cfg(test)]
    {
        read()
    }
    #[cfg(not(test))]
    {
        static ENABLED: std::sync::LazyLock<bool> = std::sync::LazyLock::new(read);
        *ENABLED
    }
}

impl RenameDataCommit {
    pub(in crate::set_disk) fn capacity_disks(&self) -> &[Option<DiskStore>] {
        self.early_ack_capacity_disks
            .as_deref()
            .map_or(self.online_disks.as_slice(), Vec::as_slice)
    }

    /// Whether the quorum snapshot is final enough to admit heal immediately.
    /// An early-ACK snapshot deliberately leaves the unresolved tail as
    /// `DiskNotFound`; only the tail's final observations may decide heal.
    pub(in crate::set_disk) fn needs_immediate_heal(&self) -> bool {
        self.tail_drain.is_none() && self.convergence.needs_heal()
    }

    #[allow(dead_code, reason = "asserted by this file's tests (backlog#1823)")]
    fn into_legacy_tuple(self) -> RenameDataLegacyTuple {
        (
            self.online_disks,
            self.convergence,
            self.data_dir,
            self.cleanup_disks,
            self.old_current_size,
        )
    }
}

pub(in crate::set_disk) async fn finish_rename_tail_heal<
    Guards,
    Finalize,
    FinalizeFuture,
    Cleanup,
    CleanupFuture,
    Submit,
    SubmitFuture,
>(
    tail_drain: tokio::task::JoinHandle<Option<RenameTailOutcome>>,
    guard_release: oneshot::Receiver<bool>,
    guards: Guards,
    location: (String, String),
    finalize: Finalize,
    cleanup: Cleanup,
    submit: Submit,
) where
    Guards: Send + 'static,
    Finalize: FnOnce() -> FinalizeFuture + Send,
    FinalizeFuture: Future<Output = ()> + Send,
    Cleanup: FnOnce(Guards, (String, String), Vec<RenameTailCleanup>, RenameTailCleanupSummary) -> CleanupFuture + Send,
    CleanupFuture: Future<Output = ()> + Send,
    Cleanup: 'static,
    CleanupFuture: 'static,
    Submit: FnOnce((String, String)) -> SubmitFuture + Send,
    SubmitFuture: Future<Output = ()> + Send,
{
    let tail_async_started = rustfs_io_metrics::put_stage_timer();
    let (needs_heal, tail_cleanup, tail_complete, old_current_source_all_successful_checked, all_online_local_succeeded) =
        match tail_drain.await {
            Ok(Some(outcome)) => (
                outcome.convergence.needs_heal(),
                outcome.cleanup,
                true,
                outcome.old_current_source_all_successful_checked,
                outcome.all_online_local_succeeded,
            ),
            Ok(None) => {
                warn!(
                    event = EVENT_SET_DISK_RENAME_TAIL_DRAIN_FAILED,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_SET_DISK,
                    state = "missing_convergence",
                    bucket = %location.0,
                    object = %location.1,
                    "committed rename tail drain completed without convergence"
                );
                (true, Vec::new(), false, false, false)
            }
            Err(err) => {
                warn!(
                    event = EVENT_SET_DISK_RENAME_TAIL_DRAIN_FAILED,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_SET_DISK,
                    state = "failed",
                    bucket = %location.0,
                    object = %location.1,
                    error = %err,
                    "rename tail drain failed"
                );
                (true, Vec::new(), false, false, false)
            }
        };
    rustfs_io_metrics::record_put_object_stage_duration_from(
        rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_TAIL_ASYNC_WAIT,
        tail_async_started,
    );
    // A dropped sender means the request continuation was cancelled. Cleanup
    // must still run; only the explicit `false` used by the hard-crash harness
    // suppresses all in-process continuation work.
    let guard_release_wait_started = rustfs_io_metrics::put_stage_timer();
    if matches!(guard_release.await, Ok(false)) {
        rustfs_io_metrics::record_put_object_stage_duration_from(
            rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_TAIL_GUARD_RELEASE_WAIT,
            guard_release_wait_started,
        );
        drop(guards);
        return;
    }
    rustfs_io_metrics::record_put_object_stage_duration_from(
        rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_TAIL_GUARD_RELEASE_WAIT,
        guard_release_wait_started,
    );
    let finalize_started = rustfs_io_metrics::put_stage_timer();
    finalize().await;
    rustfs_io_metrics::record_put_object_stage_duration_from(
        rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_TAIL_FINALIZE,
        finalize_started,
    );
    // Preserve commit order for an unversioned key. The finish step can
    // wait for admission after the tail releases the rename guards.
    let heal_receipt = needs_heal.then(|| submit(location.clone()));
    if tail_complete {
        let cleanup_submit_started = rustfs_io_metrics::put_stage_timer();
        if rename_tail_cleanup_counterfactual_skip_enabled() {
            rustfs_io_metrics::record_put_object_stage_duration(
                rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_COUNTERFACTUAL_SKIP,
                1.0,
            );
            rustfs_io_metrics::record_put_object_stage_duration_from(
                rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_SUBMIT,
                cleanup_submit_started,
            );
            drop(guards);
        } else if rename_tail_cleanup_defer_enabled() {
            let summary = RenameTailCleanupSummary {
                old_current_source_all_successful_checked,
                all_online_local_succeeded,
                all_slots_converged: !needs_heal,
            };
            let targets = tail_cleanup.len();
            let job = RenameTailCleanupJob {
                enqueued_at: Instant::now(),
                targets,
                future: Box::pin(cleanup(guards, location, tail_cleanup, summary)),
            };
            if let Err(job) = rename_tail_cleanup_queue().try_enqueue(job).await {
                rustfs_io_metrics::record_put_object_stage_duration_from(
                    rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_SUBMIT,
                    cleanup_submit_started,
                );
                let cleanup_started = rustfs_io_metrics::put_stage_timer();
                job.future.await;
                rustfs_io_metrics::record_put_object_stage_duration_from(
                    rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP,
                    cleanup_started,
                );
            } else {
                rustfs_io_metrics::record_put_object_stage_duration_from(
                    rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_SUBMIT,
                    cleanup_submit_started,
                );
            }
        } else {
            let summary = RenameTailCleanupSummary {
                old_current_source_all_successful_checked,
                all_online_local_succeeded,
                all_slots_converged: !needs_heal,
            };
            rustfs_io_metrics::record_put_object_stage_duration_from(
                rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_SUBMIT,
                cleanup_submit_started,
            );
            let cleanup_started = rustfs_io_metrics::put_stage_timer();
            cleanup(guards, location, tail_cleanup, summary).await;
            rustfs_io_metrics::record_put_object_stage_duration_from(
                rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP,
                cleanup_started,
            );
        }
    } else {
        // The outer coordinator may fail while a disk rename still owns the
        // staging source. Preserve it for later healing/GC instead of racing
        // that in-flight task with eager cleanup.
        drop(guards);
    }
    if let Some(receipt) = heal_receipt {
        let heal_submit_started = rustfs_io_metrics::put_stage_timer();
        receipt.await;
        rustfs_io_metrics::record_put_object_stage_duration_from(
            rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_TAIL_HEAL_SUBMIT,
            heal_submit_started,
        );
    }
}

async fn run_scanner_publication_delete_owner<F, Fut>(
    scope: Option<crate::object_api::ScannerPublicationCommitScope>,
    operation: F,
) -> disk::error::Result<()>
where
    F: FnOnce() -> Fut + Send + 'static,
    Fut: Future<Output = disk::error::Result<()>> + Send + 'static,
{
    if scope.is_none() {
        return operation().await;
    }
    if let Some(scope) = scope.as_ref() {
        scope.attach_mutation_owner();
    }
    tokio::spawn(async move {
        let result = operation().await;
        if let Some(scope) = scope.as_ref() {
            if result.is_ok() {
                let _ = scope.mark_committed();
            } else {
                // A failed quorum does not prove that no replica committed;
                // keep the permit indeterminate for supervisor reconciliation.
                let _ = scope.mark_indeterminate();
            }
        }
        result
    })
    .await
    .map_err(|_| DiskError::other("scanner publication delete owner failed"))?
}

impl SetDisks {
    pub(in crate::set_disk) fn default_read_quorum(&self) -> usize {
        self.set_drive_count - self.default_parity_count
    }

    pub(crate) fn default_write_quorum(&self) -> usize {
        let mut data_count = self.set_drive_count - self.default_parity_count;
        if data_count == self.default_parity_count {
            data_count += 1
        }

        data_count
    }

    pub(in crate::set_disk) async fn prepare_quota_mutation_fences(
        disks: &[Option<DiskStore>],
        bucket: &str,
        object: &str,
        write_quorum: usize,
    ) -> Result<(Vec<Option<DiskStore>>, Vec<Option<SnapshotLeaseToken>>)> {
        const QUOTA_FENCE_POST_QUORUM_GRACE: Duration = Duration::from_millis(300);
        let fence_path = Arc::new(disk::quota_mutation_fence_path(bucket, object));
        let mut fenced_disks = vec![None; disks.len()];
        let mut tokens = vec![None; disks.len()];
        let mut pending: futures::stream::FuturesUnordered<_> = disks
            .iter()
            .enumerate()
            .filter_map(|(idx, disk)| {
                let disk = disk.clone()?;
                let fence_path = Arc::clone(&fence_path);
                Some(async move {
                    let lease = disk
                        .acquire_snapshot_lease(RUSTFS_META_BUCKET, &fence_path)
                        .await
                        .ok()
                        .map(|token| (disk, token));
                    (idx, lease)
                })
            })
            .collect();
        let mut acquired = 0usize;
        let mut grace_deadline: Option<tokio::time::Instant> = None;
        loop {
            let next = if let Some(deadline) = grace_deadline {
                tokio::select! {
                    biased;
                    item = futures::StreamExt::next(&mut pending) => item,
                    _ = tokio::time::sleep_until(deadline) => None,
                }
            } else {
                futures::StreamExt::next(&mut pending).await
            };
            let Some((idx, lease)) = next else {
                break;
            };
            if let Some((disk, token)) = lease {
                acquired = acquired.saturating_add(1);
                fenced_disks[idx] = Some(disk);
                tokens[idx] = Some(token);
            }
            if grace_deadline.is_none() && acquired >= write_quorum && !pending.is_empty() {
                grace_deadline = Some(tokio::time::Instant::now() + QUOTA_FENCE_POST_QUORUM_GRACE);
            }
        }
        if !pending.is_empty() {
            let cleanup_fence_path = Arc::clone(&fence_path);
            tokio::spawn(async move {
                while let Some((_, lease)) = futures::StreamExt::next(&mut pending).await {
                    if let Some((disk, token)) = lease {
                        let _ = disk
                            .release_snapshot_lease(RUSTFS_META_BUCKET, &cleanup_fence_path, token)
                            .await;
                    }
                }
            });
        }
        if acquired < write_quorum {
            Self::release_quota_mutation_fences_at_path(&fenced_disks, &tokens, &fence_path).await;
            return Err(StorageError::ErasureWriteQuorum);
        }
        Ok((fenced_disks, tokens))
    }

    pub(in crate::set_disk) async fn release_quota_mutation_fences(
        disks: &[Option<DiskStore>],
        tokens: &[Option<SnapshotLeaseToken>],
        bucket: &str,
        object: &str,
        write_quorum: usize,
    ) -> Result<()> {
        let fence_path = disk::quota_mutation_fence_path(bucket, object);
        if Self::release_quota_mutation_fences_at_path(disks, tokens, &fence_path).await < write_quorum {
            return Err(StorageError::ErasureWriteQuorum);
        }
        Ok(())
    }

    async fn release_quota_mutation_fences_at_path(
        disks: &[Option<DiskStore>],
        tokens: &[Option<SnapshotLeaseToken>],
        fence_path: &str,
    ) -> usize {
        let results = join_all(disks.iter().zip(tokens).filter_map(|(disk, token)| {
            let disk = disk.as_ref()?;
            let token = (*token)?;
            Some(async move { disk.release_snapshot_lease(RUSTFS_META_BUCKET, fence_path, token).await })
        }))
        .await;
        results.into_iter().filter(|result| result.is_ok()).count()
    }

    pub(in crate::set_disk) fn assign_rename_data_indexes(file_infos: &mut [FileInfo]) {
        for (index, file_info) in file_infos.iter_mut().enumerate() {
            if file_info.erasure.index == 0 {
                file_info.erasure.index = index + 1;
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn rename_data_commit_from_observations(
        observations: RenameDataObservations<'_>,
        write_quorum: usize,
    ) -> disk::error::Result<RenameDataCommit> {
        let RenameDataObservations {
            disks,
            file_infos,
            signatures,
            errs,
            cleanup_data_dirs,
            old_current_sizes,
            old_current_source_checked_count,
            old_current_source_all_successful_checked,
            old_current_sources,
        } = observations;
        let data_dir = Self::reduce_common_data_dir(cleanup_data_dirs, write_quorum);
        let convergence = signatures.convergence(errs);
        let old_current_size = Self::reduce_common_old_current_size(old_current_sizes, write_quorum);
        let old_current_source_quorum_checked = old_current_source_checked_count >= write_quorum;
        let old_current_source = if old_current_source_quorum_checked {
            Self::common_old_current_source_index(old_current_sources, write_quorum)
                .and_then(|slot| old_current_sources[slot].take())
        } else {
            None
        };
        let online_disks = Self::eval_disks(disks, errs);
        let committed_slot = online_disks.iter().position(Option::is_some).ok_or(DiskError::Unexpected)?;
        let committed_file_info = file_infos.get(committed_slot).cloned().ok_or(DiskError::Unexpected)?;
        let cleanup_disks = if let Some(data_dir) = data_dir {
            disks
                .iter()
                .zip(errs.iter())
                .zip(cleanup_data_dirs.iter())
                .map(|((disk, err), old_data_dir)| {
                    if err.is_none() && *old_data_dir == Some(data_dir) {
                        disk.clone()
                    } else {
                        None
                    }
                })
                .collect()
        } else {
            Vec::new()
        };

        Ok(RenameDataCommit {
            early_ack_capacity_disks: Some(Arc::clone(disks)),
            online_disks,
            convergence,
            data_dir,
            cleanup_disks,
            old_current_size,
            old_current_source_checked: old_current_source_quorum_checked,
            old_current_source_all_successful_checked,
            old_current_source,
            committed_file_info,
            tail_drain: None,
        })
    }

    pub(in crate::set_disk) async fn abort_quota_reservation_after_fence(
        reservation: crate::bucket::quota::reservation::QuotaReservation,
        disks: &[Option<DiskStore>],
        tokens: &[Option<SnapshotLeaseToken>],
        bucket: &str,
        object: &str,
        write_quorum: usize,
        fenced: bool,
    ) {
        let safe_to_abort = !fenced
            || Self::release_quota_mutation_fences(disks, tokens, bucket, object, write_quorum)
                .await
                .is_ok();
        if safe_to_abort {
            reservation.abort().await;
        } else {
            reservation.defer_after_fence();
        }
    }

    #[tracing::instrument(level = "debug", skip(disks, file_infos))]
    #[allow(clippy::type_complexity)]
    #[allow(dead_code, reason = "asserted by this file's tests (backlog#1823)")]
    pub(in crate::set_disk) async fn rename_data(
        disks: &[Option<DiskStore>],
        src_bucket: &str,
        src_object: &str,
        file_infos: &[FileInfo],
        dst_bucket: &str,
        dst_object: &str,
        write_quorum: usize,
    ) -> disk::error::Result<RenameDataLegacyTuple> {
        Self::rename_data_owned(
            disks,
            (src_bucket, src_object),
            file_infos.to_vec(),
            (dst_bucket, dst_object),
            write_quorum,
            false,
        )
        .await
        .map(RenameDataCommit::into_legacy_tuple)
    }

    pub(in crate::set_disk) fn scanner_publication_lease_token_for_disk(
        disk: Option<&DiskStore>,
        scanner_publication_lease_tokens: Option<&HashMap<String, Uuid>>,
    ) -> disk::error::Result<Option<Uuid>> {
        let Some(disk) = disk else {
            return Ok(None);
        };
        if disk.is_local() {
            return Ok(None);
        }
        let Some(tokens) = scanner_publication_lease_tokens else {
            return Ok(None);
        };
        let host = disk.endpoint().grid_host();
        tokens
            .get(&host)
            .copied()
            .ok_or_else(|| DiskError::other(format!("scanner publication lease token missing for remote disk host {host}")))
            .map(Some)
    }

    pub(in crate::set_disk) fn scanner_publication_lease_tokens_for_disks(
        disks: &[Option<DiskStore>],
        scanner_publication_lease_tokens: Option<&HashMap<String, Uuid>>,
    ) -> disk::error::Result<Option<Vec<Option<Uuid>>>> {
        let Some(tokens) = scanner_publication_lease_tokens else {
            return Ok(None);
        };
        disks
            .iter()
            .map(|disk| Self::scanner_publication_lease_token_for_disk(disk.as_ref(), Some(tokens)))
            .collect::<disk::error::Result<_>>()
            .map(Some)
    }

    fn ordinary_rename_batch_eligible(
        file_info: &FileInfo,
        scanner_lease: Option<Uuid>,
        multipart: bool,
        incarnation_bound: bool,
    ) -> bool {
        !multipart
            && !incarnation_bound
            && !file_info.deleted
            && scanner_lease.is_none()
            && !rustfs_utils::http::metadata_compat::contains_key_str(
                &file_info.metadata,
                crate::disk::POOL_META_NATIVE_CAS_METADATA_SUFFIX,
            )
            && !rustfs_utils::http::metadata_compat::contains_key_str(
                &file_info.metadata,
                crate::disk::QUOTA_MUTATION_FENCE_METADATA_SUFFIX,
            )
    }

    fn prepare_rename_slot(context: RenameSlotContext) -> disk::error::Result<PreparedRenameSlot> {
        if context.disk.is_none() {
            return Err(DiskError::DiskNotFound);
        }
        let file_info = &context.file_infos[context.slot];
        let is_delete_marker = file_info.is_canonical_delete_marker();
        let indexed_file_info = if file_info.erasure.index == 0 {
            let mut indexed = file_info.clone();
            indexed.erasure.index = context.slot + 1;
            Some(indexed)
        } else {
            None
        };
        let prepared = PreparedRenameSlot {
            context,
            indexed_file_info,
        };
        let file_info = prepared.file_info();
        if file_info.erasure.index == 0 || (!is_delete_marker && !file_info.has_valid_erasure_geometry()) {
            return Err(DiskError::FileCorrupt);
        }
        Ok(prepared)
    }

    async fn admit_rename_slot(prepared: PreparedRenameSlot) -> disk::error::Result<PreparedRenameSlot> {
        let slot = prepared.context.slot;
        let dst_object = &prepared.context.paths.dst_object;
        Self::rename_fanout_barrier(dst_object, slot, rename_fanout_barrier_phase::RENAME).await;
        if let Some(error) = Self::rename_injected_error(dst_object, slot) {
            return Err(error);
        }
        Ok(prepared)
    }

    async fn prepare_and_admit_rename_slot(context: RenameSlotContext) -> disk::error::Result<AdmittedRenameSlot> {
        #[allow(clippy::let_unit_value)]
        let task_guard = Self::rename_fanout_task_guard(&context.paths.dst_object);
        let prepared = Self::prepare_rename_slot(context)?;
        let prepared = Self::admit_rename_slot(prepared).await?;
        Ok(AdmittedRenameSlot {
            prepared,
            _task_guard: task_guard,
        })
    }

    async fn execute_prepared_unary_slot(
        admitted: AdmittedRenameSlot,
        dispatch_state: &mut RenameDispatchState,
        observation: Option<RenameSlotObservation>,
    ) -> disk::error::Result<disk::RenameDataResp> {
        let prepared = &admitted.prepared;
        let context = &prepared.context;
        if let Some(scope) = context.publication_scope.as_ref()
            && !scope.can_commit()
        {
            let _ = scope.mark_indeterminate();
            return Err(DiskError::other("scanner publication commit scope deadline or cancellation reached"));
        }
        let disk = context.disk.as_ref().ok_or(DiskError::DiskNotFound)?;
        let direct_unary = observation.is_none();
        let observation = match observation {
            Some(observation) => observation,
            None => RenameSlotObservation::start(prepared)?,
        };
        *dispatch_state = RenameDispatchState::MayHavePublished;
        let observed = disk
            .rename_data_borrowed_with_fence_observed(
                &context.paths.src_bucket,
                &context.paths.src_object,
                prepared.file_info(),
                &context.paths.dst_bucket,
                &context.paths.dst_object,
                disk::RenameDataGuards {
                    scanner_publication_lease_token: context.scanner_token,
                    namespace_owner: context.namespace_owner.clone(),
                    dispatch_deadline: context.dispatch_deadline.clone(),
                    ..Default::default()
                },
            )
            .await;
        let rejected_before_publication = observed.rejected_before_publication();
        let result = observed.result;
        #[cfg(test)]
        if result.is_ok() {
            rollback_fault_injection::after_rename(&context.paths.dst_object, context.slot)?;
        }
        let trace_times = if direct_unary && context.paths.slow_unary_trace.is_some() {
            observation.started_at.map(|started_at| (started_at, Instant::now()))
        } else {
            None
        };
        observation.finish(&result);
        if let (Some(trace), Some((started_at, completed_at))) = (&context.paths.slow_unary_trace, trace_times) {
            trace.record(disk, context.slot, started_at, completed_at, result.is_ok());
        }
        if rejected_before_publication {
            *dispatch_state = RenameDispatchState::RejectedBeforePublication;
        }
        result
    }

    async fn run_unary_rename_slot(context: RenameSlotContext) -> SlotRenameOutcome {
        let slot = context.slot;
        let mut dispatch_state = RenameDispatchState::NotDispatched;
        let completion = std::panic::AssertUnwindSafe(async {
            let admitted = Self::prepare_and_admit_rename_slot(context).await?;
            Self::execute_prepared_unary_slot(admitted, &mut dispatch_state, None).await
        })
        .catch_unwind()
        .await;
        SlotRenameOutcome {
            slot,
            dispatch_state,
            completion,
        }
    }

    async fn run_admitted_unary_slot(admitted: AdmittedRenameSlot, observation: RenameSlotObservation) -> SlotRenameOutcome {
        let slot = admitted.prepared.context.slot;
        let mut dispatch_state = RenameDispatchState::NotDispatched;
        let completion =
            std::panic::AssertUnwindSafe(Self::execute_prepared_unary_slot(admitted, &mut dispatch_state, Some(observation)))
                .catch_unwind()
                .await;
        SlotRenameOutcome {
            slot,
            dispatch_state,
            completion,
        }
    }

    fn finish_batch_slot(
        admitted: AdmittedRenameSlot,
        observation: RenameSlotObservation,
        result: disk::error::Result<disk::RenameDataResp>,
    ) -> SlotRenameOutcome {
        let slot = admitted.prepared.context.slot;
        #[cfg(test)]
        if result.is_ok()
            && let Err(error) = rollback_fault_injection::after_rename(&admitted.prepared.context.paths.dst_object, slot)
        {
            return SlotRenameOutcome {
                slot,
                dispatch_state: RenameDispatchState::MayHavePublished,
                completion: Ok(Err(error)),
            };
        }
        if let Some(Disk::Remote(remote)) = admitted.prepared.context.disk.as_deref() {
            remote.record_operation_outcome_progress(&result);
        }
        observation.finish(&result);
        SlotRenameOutcome {
            slot,
            dispatch_state: RenameDispatchState::MayHavePublished,
            completion: Ok(result),
        }
    }

    fn plan_rename_fanout(
        disks: &[Option<DiskStore>],
        file_infos: &[FileInfo],
        scanner_publication_lease_tokens: Option<&[Option<Uuid>]>,
        src_bucket: &str,
        dst_bucket: &str,
        dst_object: &str,
    ) -> RenameFanoutPlan {
        let remote_slots = disks
            .iter()
            .zip(file_infos)
            .enumerate()
            .filter_map(|(slot, (disk, file_info))| {
                let disk = disk.as_ref()?;
                match disk.as_ref() {
                    Disk::Remote(remote) if remote.rename_stream_batch_enabled() => Some((slot, disk, remote, file_info)),
                    _ => None,
                }
            });
        let mut remote_slots = remote_slots.peekable();
        if remote_slots.peek().is_none() {
            return RenameFanoutPlan::default();
        }
        let multipart = src_bucket == crate::disk::RUSTFS_META_MULTIPART_BUCKET;
        let incarnation_bound = crate::store::bucket_heal_scope_for_object(dst_bucket, dst_object).is_some();
        struct BatchCandidate<'a> {
            addr: &'a str,
            representative: &'a DiskStore,
            slots: smallvec::SmallVec<usize, 4>,
        }
        let mut candidates = smallvec::SmallVec::<BatchCandidate<'_>, MAX_ERASURE_SET_DRIVE_COUNT>::new();
        for (slot, disk, remote, file_info) in remote_slots {
            let scanner_lease = scanner_publication_lease_tokens.and_then(|tokens| tokens[slot]);
            if !Self::ordinary_rename_batch_eligible(file_info, scanner_lease, multipart, incarnation_bound) {
                continue;
            }
            if let Some(candidate) = candidates.iter_mut().find(|candidate| candidate.addr == remote.addr) {
                candidate.slots.push(slot);
            } else {
                candidates.push(BatchCandidate {
                    addr: &remote.addr,
                    representative: disk,
                    slots: smallvec::SmallVec::from([slot]),
                });
            }
        }
        // Only multi-slot peers need an owned dispatch group.
        let groups: Vec<_> = candidates
            .into_iter()
            .filter(|candidate| candidate.slots.len() >= 2)
            .map(|candidate| RenameBatchGroup {
                representative: candidate.representative.clone(),
                slots: candidate.slots.into_vec(),
            })
            .collect();
        debug_assert!(groups.iter().all(|group| !group.representative.is_local()));
        let batch_slot_mask = groups
            .iter()
            .flat_map(|group| group.slots.iter())
            .fold(0_u16, |mask, slot| mask | (1_u16 << slot));
        RenameFanoutPlan {
            batch_slot_mask,
            batch_groups: groups,
        }
    }

    fn record_rename_batch_candidates(
        disks: &[Option<DiskStore>],
        file_infos: &[FileInfo],
        scanner_publication_lease_tokens: Option<&[Option<Uuid>]>,
        src_bucket: &str,
        dst_bucket: &str,
        dst_object: &str,
    ) {
        if !rustfs_io_metrics::put_stage_metrics_enabled() {
            return;
        }
        let multipart = src_bucket == crate::disk::RUSTFS_META_MULTIPART_BUCKET;
        let incarnation_bound = crate::store::bucket_heal_scope_for_object(dst_bucket, dst_object).is_some();
        let mut peers: Vec<(&str, usize, usize)> = Vec::new();
        for (slot, (disk, file_info)) in disks.iter().zip(file_infos.iter()).enumerate() {
            let Some(disk) = disk.as_deref() else {
                continue;
            };
            let Disk::Remote(remote) = disk else {
                continue;
            };
            let scanner_lease = scanner_publication_lease_tokens.and_then(|tokens| tokens[slot]);
            let batchable = Self::ordinary_rename_batch_eligible(file_info, scanner_lease, multipart, incarnation_bound);
            if let Some((_, remote_disks, batchable_disks)) = peers.iter_mut().find(|(addr, _, _)| *addr == remote.addr) {
                *remote_disks += 1;
                *batchable_disks += usize::from(batchable);
            } else {
                peers.push((&remote.addr, 1, usize::from(batchable)));
            }
        }
        for (_, remote_disks, batchable_disks) in peers {
            rustfs_io_metrics::record_ecstore_rename_batch_candidate_peer(remote_disks, batchable_disks);
        }
    }

    fn spawn_rename_outcome_producers(args: RenameOutcomeProducerArgs, fanout_plan: RenameFanoutPlan) -> RenameOutcomeProducers {
        let disk_count = args.disks.len();
        let successful_completion_rank = rustfs_io_metrics::put_stage_metrics_enabled().then(|| Arc::new(AtomicUsize::new(0)));
        let resource_unit = crate::disk::current_resource_unit();
        let mut tasks = JoinSet::new();
        let (outcome_tx, outcome_rx) = mpsc::channel(disk_count.max(1));
        for (slot, context) in args.unary_slots(fanout_plan.batch_slot_mask, &successful_completion_rank) {
            let Some(context) = context else {
                // The channel has room for one outcome per physical slot.
                assert!(outcome_tx.try_send(SlotRenameOutcome::unavailable_disk(slot)).is_ok());
                continue;
            };
            let outcome_tx = outcome_tx.clone();
            let producer = crate::disk::with_optional_resource_unit(resource_unit.clone(), async move {
                let outcome = Self::run_unary_rename_slot(context).await;
                let _ = outcome_tx.send(outcome).await;
            });
            tasks.spawn(crate::disk::with_detached_disk_io_context(producer));
        }
        let RenameOutcomeProducerArgs {
            disks,
            file_infos,
            fence_tokens,
            paths,
            namespace_owner,
            write_quorum,
            dispatch_deadline,
            ..
        } = args;
        for group in fanout_plan.batch_groups {
            let outcome_tx = outcome_tx.clone();
            let paths = paths.clone();
            let file_infos = file_infos.clone();
            let successful_completion_rank = successful_completion_rank.clone();
            let namespace_owner = namespace_owner.clone();
            let group_disks = disks.clone();
            let group_tokens = fence_tokens.clone();
            let resource_unit = resource_unit.clone();
            let dispatch_deadline = dispatch_deadline.clone();
            let producer = crate::disk::with_optional_resource_unit(resource_unit, async move {
                let prepared = join_all(group.slots.into_iter().map(|slot| {
                    let context = RenameSlotContext {
                        slot,
                        disk: group_disks[slot].clone(),
                        file_infos: file_infos.clone(),
                        scanner_token: group_tokens.as_ref().and_then(|tokens| tokens[slot]),
                        namespace_owner: namespace_owner.clone(),
                        publication_scope: None,
                        paths: paths.clone(),
                        successful_completion_rank: successful_completion_rank.clone(),
                        write_quorum,
                        dispatch_deadline: dispatch_deadline.clone(),
                    };
                    async move { (slot, Self::prepare_and_admit_rename_slot(context).await) }
                }))
                .await;
                let mut admitted = Vec::with_capacity(prepared.len());
                for (slot, result) in prepared {
                    match result {
                        Ok(slot) => admitted.push(slot),
                        Err(error) => {
                            let _ = outcome_tx
                                .send(SlotRenameOutcome {
                                    slot,
                                    dispatch_state: RenameDispatchState::NotDispatched,
                                    completion: Ok(Err(error)),
                                })
                                .await;
                        }
                    }
                }
                let mut entries = Vec::with_capacity(admitted.len());
                for slot in admitted {
                    match RenameSlotObservation::start(&slot.prepared) {
                        Ok(observation) => entries.push((slot, observation)),
                        Err(error) => {
                            let _ = outcome_tx
                                .send(SlotRenameOutcome {
                                    slot: slot.prepared.context.slot,
                                    dispatch_state: RenameDispatchState::NotDispatched,
                                    completion: Ok(Err(error)),
                                })
                                .await;
                        }
                    }
                }
                if entries.len() < 2 {
                    for outcome in join_all(
                        entries
                            .into_iter()
                            .map(|(slot, observation)| Self::run_admitted_unary_slot(slot, observation)),
                    )
                    .await
                    {
                        let _ = outcome_tx.send(outcome).await;
                    }
                    return;
                }
                rustfs_io_metrics::record_ecstore_rename_batch_planned(entries.len());
                let start = {
                    let items = entries
                        .iter()
                        .map(|(slot, _)| RenameBatchClientItem {
                            slot: slot.prepared.context.slot,
                            disk: slot
                                .prepared
                                .context
                                .disk
                                .as_ref()
                                .map(|disk| disk.endpoint().to_string())
                                .unwrap_or_default(),
                            file_info: slot.prepared.file_info(),
                        })
                        .collect();
                    match group.representative.as_ref() {
                        Disk::Remote(remote) => {
                            remote
                                .start_rename_data_batch(
                                    &paths.src_bucket,
                                    &paths.src_object,
                                    &paths.dst_bucket,
                                    &paths.dst_object,
                                    items,
                                    dispatch_deadline,
                                )
                                .await
                        }
                        Disk::Local(_) => Err(RenameBatchStartError::NotDispatched(DiskError::Unexpected)),
                        #[cfg(feature = "dst")]
                        Disk::Sim(_) => Err(RenameBatchStartError::NotDispatched(DiskError::Unexpected)),
                    }
                };
                match start {
                    Ok(mut stream) => {
                        rustfs_io_metrics::record_ecstore_rename_batch_stream_started(entries.len());
                        let mut remaining = entries.into_iter().map(Some).collect::<Vec<_>>();
                        loop {
                            match stream.next_outcome().await {
                                Ok(Some(batch_outcome)) => {
                                    if let Some(entry) = remaining.iter_mut().find(|entry| {
                                        entry
                                            .as_ref()
                                            .is_some_and(|(slot, _)| slot.prepared.context.slot == batch_outcome.slot)
                                    }) && let Some((slot, observation)) = entry.take()
                                    {
                                        let outcome = Self::finish_batch_slot(slot, observation, batch_outcome.result);
                                        let _ = outcome_tx.send(outcome).await;
                                    }
                                }
                                Ok(None) => break,
                                Err(_) => break,
                            }
                        }
                        let remaining_items = remaining.iter().flatten().count();
                        rustfs_io_metrics::record_ecstore_rename_batch_may_have_published(remaining_items);
                        for (slot, observation) in remaining.into_iter().flatten() {
                            let result = Err(DiskError::Unexpected);
                            observation.finish(&result);
                            let _ = outcome_tx
                                .send(SlotRenameOutcome {
                                    slot: slot.prepared.context.slot,
                                    dispatch_state: RenameDispatchState::MayHavePublished,
                                    completion: Ok(result),
                                })
                                .await;
                        }
                    }
                    Err(RenameBatchStartError::UnsupportedBeforeStream) => {
                        rustfs_io_metrics::record_ecstore_rename_batch_fallback(entries.len());
                        let mut fallbacks = FuturesUnordered::new();
                        for (slot, observation) in entries {
                            fallbacks.push(Self::run_admitted_unary_slot(slot, observation));
                        }
                        while let Some(outcome) = fallbacks.next().await {
                            let _ = outcome_tx.send(outcome).await;
                        }
                    }
                    Err(RenameBatchStartError::NotDispatched(error)) => {
                        rustfs_io_metrics::record_ecstore_rename_batch_not_dispatched(entries.len());
                        for (slot, observation) in entries {
                            let result = Err(error.clone());
                            observation.finish(&result);
                            let _ = outcome_tx
                                .send(SlotRenameOutcome {
                                    slot: slot.prepared.context.slot,
                                    dispatch_state: RenameDispatchState::NotDispatched,
                                    completion: Ok(result),
                                })
                                .await;
                        }
                    }
                    Err(RenameBatchStartError::MayHavePublished(error)) => {
                        rustfs_io_metrics::record_ecstore_rename_batch_may_have_published(entries.len());
                        for (slot, observation) in entries {
                            let result = Err(error.clone());
                            observation.finish(&result);
                            let _ = outcome_tx
                                .send(SlotRenameOutcome {
                                    slot: slot.prepared.context.slot,
                                    dispatch_state: RenameDispatchState::MayHavePublished,
                                    completion: Ok(result),
                                })
                                .await;
                        }
                    }
                }
            });
            tasks.spawn(crate::disk::with_detached_disk_io_context(producer));
        }
        drop(outcome_tx);
        RenameOutcomeProducers {
            outcomes: outcome_rx,
            tasks,
        }
    }

    #[tracing::instrument(level = "debug", skip(disks, file_infos, fence_options))]
    async fn rename_data_owned_early_ack_with_fence(
        disks: &[Option<DiskStore>],
        src_bucket: &str,
        src_object: &str,
        file_infos: Vec<FileInfo>,
        dst_bucket: &str,
        dst_object: &str,
        fence_options: RenameDataFenceOptions<'_>,
    ) -> disk::error::Result<RenameDataCommit> {
        let RenameDataFenceOptions {
            write_quorum,
            scanner_publication_lease_tokens,
            scanner_publication_commit_scope,
            namespace_commit_guard,
            lent_fence,
            rollback_receipt,
            multipart_proof_authority: _,
            multipart_commit_owner: _,
            bound_dispatch_after_quorum: _,
            require_tail_drain: _,
            slow_trace_id: _,
        } = fence_options;
        if let Some(file_info) = disks
            .iter()
            .zip(file_infos.iter())
            .find_map(|(disk, file_info)| disk.as_ref().map(|_| file_info))
        {
            if file_info.is_canonical_delete_marker() {
                file_info.validate_for_metadata_read()?;
            } else {
                file_info.validate_for_erasure_write()?;
            }
        }
        let file_infos = Arc::new(file_infos);

        let disk_count = disks.len();
        let fanout_disks = Arc::new(disks.to_vec());
        let fanout_fence_tokens =
            Self::scanner_publication_lease_tokens_for_disks(disks, scanner_publication_lease_tokens)?.map(Arc::new);
        Self::record_rename_batch_candidates(
            disks,
            &file_infos,
            fanout_fence_tokens.as_deref().map(Vec::as_slice),
            src_bucket,
            dst_bucket,
            dst_object,
        );
        let coordinator_disks = fanout_disks.clone();
        let paths = Arc::new(RenameSlotPaths::new(src_bucket, src_object, dst_bucket, dst_object));
        let (commit_tx, commit_rx) = oneshot::channel();

        let coordinator_failure_receipt = rollback_receipt.clone();
        let early_ack_spawn_to_quorum_wait_started = rustfs_io_metrics::put_stage_timer();
        let tail_drain = tokio::spawn(crate::disk::with_detached_disk_io_context({
            let paths = paths.clone();
            async move {
                let allow_batch = scanner_publication_commit_scope.is_none();
                let producers = RenameOutcomeProducerArgs {
                    disks: fanout_disks,
                    file_infos: file_infos.clone(),
                    fence_tokens: fanout_fence_tokens,
                    paths: paths.clone(),
                    namespace_owner: rename_slot_owner(
                        namespace_commit_guard.clone().map(|owner| owner as Arc<dyn Send + Sync>),
                        lent_fence,
                    ),
                    publication_scope: scanner_publication_commit_scope,
                    write_quorum,
                    allow_batch,
                    dispatch_deadline: None,
                };
                let plan = producers.plan();
                let RenameOutcomeProducers {
                    outcomes: mut outcome_rx,
                    mut tasks,
                } = Self::spawn_rename_outcome_producers(producers, plan);

                let mut commit_tx = Some(commit_tx);
                let mut sent_commit = false;
                let mut success_count = 0usize;
                let mut fanout_panic = 0usize;
                let mut results_seen = 0usize;
                let mut seen_slots: smallvec::SmallVec<bool, MAX_ERASURE_SET_DRIVE_COUNT> =
                    std::iter::repeat_n(false, disk_count).collect();
                let mut errs = vec![Some(DiskError::Unexpected); disk_count];
                // Missing task results cannot prove that a disk mutation never ran.
                let mut dispatch_states: smallvec::SmallVec<RenameDispatchState, MAX_ERASURE_SET_DRIVE_COUNT> =
                    std::iter::repeat_n(RenameDispatchState::MayHavePublished, disk_count).collect();
                let mut signatures = RenameSignatureAgreement::default();
                let mut data_dirs = Vec::new();
                let mut cleanup_data_dirs = Vec::new();
                let mut old_current_sizes: smallvec::SmallVec<Option<OldCurrentSize>, MAX_ERASURE_SET_DRIVE_COUNT> =
                    std::iter::repeat_n(None, disk_count).collect();
                let mut old_current_source_checked_count = 0usize;
                let mut old_current_sources = Vec::new();
                let mut capacity_scope_generation = None;
                let mut cleanup_at_snapshot: smallvec::SmallVec<bool, MAX_ERASURE_SET_DRIVE_COUNT> = smallvec::SmallVec::new();

                let mut tail_after_quorum_started = None;
                let mut post_quorum_tail_deadline: Option<tokio::time::Instant> = None;
                let mut post_quorum_detached = false;
                const PUT_RENAME_EARLY_ACK_POST_QUORUM_GRACE: Duration = Duration::from_millis(250);
                loop {
                    let next = if let Some(deadline) = post_quorum_tail_deadline {
                        let grace = tokio::time::sleep_until(deadline);
                        #[cfg(test)]
                        let grace = async {
                            rename_fanout_barrier::checkpoint(
                                &paths.dst_object,
                                0,
                                rename_fanout_barrier::PHASE_EARLY_ACK_TAIL_GRACE,
                            )
                            .await;
                            grace.await;
                        };
                        tokio::select! {
                            biased;
                            item = outcome_rx.recv() => item,
                            _ = grace => {
                                post_quorum_detached = true;
                                break;
                            }
                        }
                    } else {
                        outcome_rx.recv().await
                    };
                    let Some(outcome) = next else {
                        break;
                    };
                    match outcome {
                        outcome if outcome.slot < disk_count && !seen_slots[outcome.slot] => {
                            let idx = outcome.slot;
                            seen_slots[idx] = true;
                            results_seen += 1;
                            let dispatch_state = outcome.dispatch_state;
                            match outcome.completion {
                                Ok(Ok(res)) => {
                                    dispatch_states[idx] = dispatch_state;
                                    if let Some(rollback_dir) = res.rollback_data_dir.or(res.old_data_dir) {
                                        data_dirs.resize_with(disk_count, || None);
                                        data_dirs[idx] = Some(rollback_dir);
                                    }
                                    if let Some(cleanup_dir) = res.cleanup_data_dir {
                                        cleanup_data_dirs.resize_with(disk_count, || None);
                                        cleanup_data_dirs[idx] = Some(cleanup_dir);
                                    }
                                    signatures.record(res.sign);
                                    old_current_source_checked_count += usize::from(res.old_current_source_checked);
                                    if !sent_commit {
                                        old_current_sizes[idx] = res.old_current_size;
                                        if let Some(source) = res.old_current_source {
                                            old_current_sources.resize_with(disk_count, || None);
                                            old_current_sources[idx] = Some(source);
                                        }
                                    }
                                    errs[idx] = None;
                                    success_count += 1;
                                }
                                Ok(Err(err)) => {
                                    dispatch_states[idx] = dispatch_state;
                                    errs[idx] = Some(err);
                                }
                                Err(_) => {
                                    dispatch_states[idx] = dispatch_state;
                                    errs[idx] = Some(DiskError::Unexpected);
                                    fanout_panic += 1;
                                }
                            }
                        }
                        _ => fanout_panic += 1,
                    }

                    if sent_commit || success_count < write_quorum {
                        continue;
                    }

                    // Transport tasks may represent multiple disk slots once
                    // ordinary peer batches are enabled. Quorum stability is
                    // defined by unseen disk results, never scheduler tasks.
                    let pending_slots = disk_count.saturating_sub(results_seen);
                    if !Self::old_current_source_can_change(
                        old_current_source_checked_count,
                        &old_current_sources,
                        pending_slots,
                        write_quorum,
                    ) {
                        let snapshot_commit = Self::rename_data_commit_from_observations(
                            RenameDataObservations {
                                disks: &coordinator_disks,
                                file_infos: file_infos.as_slice(),
                                signatures: &signatures,
                                errs: &errs,
                                cleanup_data_dirs: &cleanup_data_dirs,
                                old_current_sizes: &old_current_sizes,
                                old_current_source_checked_count,
                                old_current_source_all_successful_checked: old_current_source_checked_count == success_count,
                                old_current_sources: &mut old_current_sources,
                            },
                            write_quorum,
                        );
                        if let Ok(commit) = snapshot_commit.as_ref() {
                            capacity_scope_generation = Some(current_dirty_generation());
                            cleanup_at_snapshot = commit.cleanup_disks.iter().map(Option::is_some).collect();
                        }
                        if let Some(commit_tx) = commit_tx.take() {
                            #[cfg(test)]
                            rename_fanout_barrier::wait_for_armed_rename_before_early_ack(&paths.dst_object).await;
                            let _ = commit_tx.send(snapshot_commit);
                        }
                        old_current_sources = Vec::new();
                        sent_commit = true;
                        tail_after_quorum_started = rustfs_io_metrics::put_stage_timer();
                        if results_seen < disk_count {
                            post_quorum_tail_deadline =
                                Some(tokio::time::Instant::now() + PUT_RENAME_EARLY_ACK_POST_QUORUM_GRACE);
                        }
                    }
                }
                if post_quorum_detached {
                    for (idx, seen) in seen_slots.iter().enumerate() {
                        if !*seen {
                            errs[idx] = Some(DiskError::Timeout);
                        }
                    }
                    let detached_namespace_guard = namespace_commit_guard.clone();
                    tokio::spawn(async move {
                        let _detached_namespace_guard = detached_namespace_guard;
                        while outcome_rx.recv().await.is_some() {}
                        while tasks.join_next().await.is_some() {}
                    });
                } else {
                    while let Some(joined) = tasks.join_next().await {
                        if joined.is_err() {
                            fanout_panic += 1;
                        }
                    }
                }
                rustfs_io_metrics::record_put_object_stage_duration_from(
                    rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_TAIL_AFTER_QUORUM_WAIT,
                    tail_after_quorum_started,
                );

                #[cfg(test)]
                rollback_fault_injection::after_fanout(&paths.dst_object);
                if rustfs_io_metrics::put_stage_metrics_enabled() {
                    let fanout_success = success_count;
                    let fanout_error = errs.len().saturating_sub(fanout_success + fanout_panic);
                    rustfs_io_metrics::record_put_rename_quorum_wait_fanout(
                        disk_count,
                        write_quorum,
                        fanout_success,
                        fanout_error,
                        fanout_panic,
                    );
                }

                if !sent_commit {
                    let ret_err =
                        reduce_write_quorum_errs(&errs, OBJECT_OP_IGNORED_ERRS, write_quorum).unwrap_or(DiskError::Unexpected);
                    rollback_failed_rename(
                        coordinator_disks,
                        file_infos,
                        errs,
                        dispatch_states,
                        data_dirs,
                        paths,
                        RenameRollbackOwnership {
                            write_quorum,
                            receipt: rollback_receipt,
                            namespace_commit_guard,
                        },
                    )
                    .await;
                    if let Some(commit_tx) = commit_tx.take() {
                        let _ = commit_tx.send(Err(ret_err));
                    }
                    return None;
                }

                let final_convergence = signatures.convergence(&errs);
                let final_data_dir = Self::reduce_common_data_dir(&cleanup_data_dirs, write_quorum);
                let cleanup_was_scheduled = |index| cleanup_at_snapshot.get(index).copied().unwrap_or(false);
                let tail_cleanup = final_data_dir.map_or_else(Vec::new, |old_data_dir| {
                    coordinator_disks
                        .iter()
                        .zip(errs.iter())
                        .zip(cleanup_data_dirs.iter())
                        .enumerate()
                        .filter_map(|(disk_index, ((disk, err), disk_old_dir))| {
                            if cleanup_was_scheduled(disk_index) || err.is_some() || *disk_old_dir != Some(old_data_dir) {
                                return None;
                            }
                            Some(RenameTailCleanup {
                                disk_index,
                                disk: disk.clone()?,
                                old_data_dir,
                            })
                        })
                        .collect()
                });

                let mut backup_reclaims: smallvec::SmallVec<_, MAX_ERASURE_SET_DRIVE_COUNT> = smallvec::SmallVec::new();
                let mut first_backup_path = None;
                for (idx, disk) in coordinator_disks.iter().enumerate() {
                    if errs[idx].is_some() {
                        continue;
                    }
                    let Some(rollback_dir) = data_dirs.get(idx).copied().flatten() else {
                        continue;
                    };
                    if cleanup_data_dirs.get(idx).copied().flatten() == Some(rollback_dir)
                        && (cleanup_was_scheduled(idx) || final_data_dir == Some(rollback_dir))
                    {
                        continue;
                    }
                    let Some(disk) = disk.clone() else {
                        continue;
                    };
                    backup_reclaims.push(paths.spawn_rollback_backup_reclaim(disk, rollback_dir, &mut first_backup_path));
                }
                for result in join_all(backup_reclaims).await {
                    match result {
                        Ok(Ok(())) => {}
                        Ok(Err(DiskError::FileNotFound | DiskError::VolumeNotFound)) => {}
                        Ok(Err(err)) => {
                            warn!(
                                dst_bucket = %paths.dst_bucket,
                                dst_object = %paths.dst_object,
                                error = %err,
                                "rollback backup reclamation failed after committed rename"
                            );
                        }
                        Err(join_err) => {
                            warn!(
                                dst_bucket = %paths.dst_bucket,
                                dst_object = %paths.dst_object,
                                error = %join_err,
                                "rollback backup reclamation task failed after committed rename"
                            );
                        }
                    }
                }

                // The caller marks every candidate disk before returning the
                // quorum ACK. If a refresh drains that mark while the tail is
                // still mutating disks, re-mark after the tail is complete so
                // the next refresh cannot miss those capacity changes.
                if capacity_scope_generation.is_some_and(|generation| current_dirty_generation() != generation) {
                    let scope = capacity_scope_from_disks(&coordinator_disks);
                    if !scope.disks.is_empty() {
                        let _ = record_global_dirty_scope(scope);
                    }
                }

                let old_current_source_all_successful_checked = old_current_source_checked_count == success_count;
                // A slot excluded after staging can still own a temporary shard.
                // Only successful local renames on every slot prove the workspace is gone.
                let all_online_local_succeeded = coordinator_disks
                    .iter()
                    .zip(errs.iter())
                    .all(|(disk, err)| disk.as_ref().is_some_and(|disk| disk.is_local()) && err.is_none());

                Some(RenameTailOutcome {
                    convergence: final_convergence,
                    cleanup: tail_cleanup,
                    old_current_source_all_successful_checked,
                    all_online_local_succeeded,
                })
            }
        }));

        rustfs_io_metrics::record_put_object_stage_duration_from(
            rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_EARLY_ACK_SPAWN_TO_QUORUM_WAIT,
            early_ack_spawn_to_quorum_wait_started,
        );
        let quorum_wait_started = rustfs_io_metrics::put_stage_timer();
        let commit = match commit_rx.await {
            Ok(commit) => commit,
            Err(_) => {
                record_indeterminate_rename(disks, (dst_bucket, dst_object), coordinator_failure_receipt).await;
                return Err(DiskError::Unexpected);
            }
        };
        rustfs_io_metrics::record_put_object_stage_duration_from(
            rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_QUORUM_WAIT,
            quorum_wait_started,
        );
        let attach_tail_owner_started = rustfs_io_metrics::put_stage_timer();
        commit.map(|mut commit| {
            commit.tail_drain = Some(tail_drain);
            rustfs_io_metrics::record_put_object_stage_duration_from(
                rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_EARLY_ACK_ATTACH_TAIL_OWNER,
                attach_tail_owner_started,
            );
            commit
        })
    }

    #[tracing::instrument(level = "debug", skip(disks, file_infos))]
    pub(in crate::set_disk) async fn rename_data_owned(
        disks: &[Option<DiskStore>],
        src: (&str, &str),
        file_infos: Vec<FileInfo>,
        dst: (&str, &str),
        write_quorum: usize,
        allow_early_ack: bool,
    ) -> disk::error::Result<RenameDataCommit> {
        Self::rename_data_owned_with_fence(
            disks,
            src,
            file_infos,
            dst,
            allow_early_ack,
            // The legacy caller has no tail owner. Disabling early ACK alone
            // still permits the coordinator to detach after the quorum grace.
            RenameDataFenceOptions::new(write_quorum, None).with_required_tail_drain(!allow_early_ack),
        )
        .await
    }

    fn is_periodic_usage_snapshot_rename_target(dst_object: &str) -> bool {
        dst_object.ends_with(".usage.v2.json") || dst_object.ends_with(".usage.observed.json")
    }

    fn allow_rename_post_quorum_completion_grace(
        is_meta_bucket: bool,
        is_periodic_usage_snapshot: bool,
        dispatch_deadline_active: bool,
        allow_batch: bool,
        protected_multipart: bool,
        has_straggler_margin: bool,
    ) -> bool {
        dispatch_deadline_active
            || (!is_meta_bucket && allow_batch && has_straggler_margin)
            || (is_periodic_usage_snapshot && !protected_multipart && has_straggler_margin)
    }

    #[tracing::instrument(level = "debug", skip(disks, file_infos, fence_options))]
    pub(in crate::set_disk) async fn rename_data_owned_with_fence(
        disks: &[Option<DiskStore>],
        src: (&str, &str),
        file_infos: Vec<FileInfo>,
        dst: (&str, &str),
        allow_early_ack: bool,
        fence_options: RenameDataFenceOptions<'_>,
    ) -> disk::error::Result<RenameDataCommit> {
        let (src_bucket, src_object) = src;
        let (dst_bucket, dst_object) = dst;
        let protected_multipart = src_bucket == RUSTFS_META_MULTIPART_BUCKET
            && file_infos.iter().any(|info| {
                rustfs_utils::http::contains_key_str(
                    &info.metadata,
                    crate::disk::multipart_source::MULTIPART_SOURCE_CONDITION_SUFFIX,
                )
            });
        if protected_multipart && allow_early_ack {
            return Err(DiskError::UnsupportedDisk);
        }
        if allow_early_ack && !fence_options.require_tail_drain && put_rename_early_ack_enabled() {
            return Self::rename_data_owned_early_ack_with_fence(
                disks,
                src_bucket,
                src_object,
                file_infos,
                dst_bucket,
                dst_object,
                fence_options,
            )
            .await;
        }
        let RenameDataFenceOptions {
            write_quorum,
            scanner_publication_lease_tokens,
            scanner_publication_commit_scope,
            namespace_commit_guard,
            lent_fence,
            rollback_receipt,
            multipart_proof_authority,
            multipart_commit_owner,
            bound_dispatch_after_quorum,
            require_tail_drain,
            slow_trace_id,
        } = fence_options;
        if let Some(file_info) = disks
            .iter()
            .zip(file_infos.iter())
            .find_map(|(disk, file_info)| disk.as_ref().map(|_| file_info))
        {
            // Newly encoded metadata does not acquire its per-disk shard index
            // until the fanout below. Validate the shared metadata shape once,
            // using an online slot because shuffled offline slots contain the
            // default placeholder, then validate each assigned geometry in its task.
            if file_info.is_canonical_delete_marker() {
                file_info.validate_for_metadata_read()?;
            } else {
                file_info.validate_for_erasure_write()?;
            }
        }
        let multipart_proof_authority = if protected_multipart {
            Some(multipart_proof_authority.ok_or(DiskError::UnsupportedDisk)?)
        } else {
            None
        };
        let mut errs = vec![Some(DiskError::Unexpected); disks.len()];

        let paths = Arc::new(RenameSlotPaths {
            slow_unary_trace: SlowUnaryRenameTrace::start(slow_trace_id),
            ..RenameSlotPaths::new(src_bucket, src_object, dst_bucket, dst_object)
        });

        let disk_count = disks.len();
        let fanout_disks = Arc::new(disks.to_vec());
        // Keep the reuse handle in the caller. A detached fanout does not
        // retain it if the caller is cancelled while waiting for the join.
        let disk_snapshot = Arc::clone(&fanout_disks);
        let fanout_file_infos = Arc::new(file_infos);
        let fanout_fence_tokens =
            Self::scanner_publication_lease_tokens_for_disks(disks, scanner_publication_lease_tokens)?.map(Arc::new);
        Self::record_rename_batch_candidates(
            disks,
            &fanout_file_infos,
            fanout_fence_tokens.as_deref().map(Vec::as_slice),
            src_bucket,
            dst_bucket,
            dst_object,
        );
        let fanout_paths = paths.clone();
        let fanout_publication_scope = scanner_publication_commit_scope.clone();
        let logical_guards = multipart_commit_owner;
        let multipart_commit_owner = logical_guards
            .as_ref()
            .map(|owner| Arc::new((namespace_commit_guard.clone(), owner.clone())) as Arc<dyn Send + Sync>);
        let fanout_namespace_owner = rename_slot_owner(
            multipart_commit_owner
                .clone()
                .or_else(|| namespace_commit_guard.clone().map(|owner| owner as Arc<dyn Send + Sync>)),
            lent_fence,
        );
        let fanout_namespace_commit_guard = namespace_commit_guard.clone();
        let is_meta_bucket = crate::bucket::utils::is_meta_bucketname(dst_bucket);
        let is_periodic_usage_snapshot = is_meta_bucket && Self::is_periodic_usage_snapshot_rename_target(dst_object);
        // Keep one coordinator task so a cancelled caller cannot drop partially
        // completed disk mutations. Producers may complete out of order, while
        // their stable slot indexes preserve quorum and convergence accounting.
        let fanout_future = async move {
            // Keep the storage-owned movement permit attached to the actual
            // fan-out owner, even if the caller future is cancelled.
            let _fanout_publication_scope = fanout_publication_scope;
            let _namespace_commit_guard = fanout_namespace_commit_guard.clone();
            let allow_batch = !protected_multipart && scanner_publication_commit_scope.is_none();
            let has_straggler_margin =
                (!require_tail_drain || bound_dispatch_after_quorum) && fanout_disks.iter().flatten().nth(write_quorum).is_some();
            let (dispatch_deadline_tx, dispatch_deadline) = if bound_dispatch_after_quorum && has_straggler_margin {
                let (tx, rx) = watch::channel(None);
                (Some(tx), Some(rx))
            } else {
                (None, None)
            };
            // A full-tail caller still owns staging cleanup. Keep dispatched work
            // joined while allowing cold peers to exhaust the separate dispatch deadline.
            let allow_post_quorum_completion_grace = !require_tail_drain
                && Self::allow_rename_post_quorum_completion_grace(
                    is_meta_bucket,
                    is_periodic_usage_snapshot,
                    dispatch_deadline_tx.is_some(),
                    allow_batch,
                    protected_multipart,
                    has_straggler_margin,
                );
            let producers = RenameOutcomeProducerArgs {
                disks: fanout_disks,
                file_infos: fanout_file_infos.clone(),
                fence_tokens: fanout_fence_tokens,
                paths: fanout_paths.clone(),
                namespace_owner: fanout_namespace_owner,
                publication_scope: scanner_publication_commit_scope,
                write_quorum,
                allow_batch,
                dispatch_deadline,
            };
            let plan = producers.plan();
            let mut results = Vec::with_capacity(disk_count);
            let mut successful = 0;
            let mut post_quorum_completion_deadline: Option<tokio::time::Instant> = None;
            let mut post_quorum_detached = false;
            const PUT_RENAME_POST_QUORUM_COMPLETION_GRACE: Duration = Duration::from_millis(250);
            let mut accept = |outcome: SlotRenameOutcome| -> Option<tokio::time::Instant> {
                let mut armed_deadline = None;
                if matches!(&outcome.completion, Ok(Ok(_))) {
                    successful += 1;
                    if successful == write_quorum {
                        if let Some(tx) = dispatch_deadline_tx.as_ref() {
                            tx.send_replace(Some(tokio::time::Instant::now() + PUT_RENAME_POST_QUORUM_DISPATCH_GRACE));
                        }
                        if allow_post_quorum_completion_grace {
                            armed_deadline = Some(tokio::time::Instant::now() + PUT_RENAME_POST_QUORUM_COMPLETION_GRACE);
                        }
                    }
                }
                results.push(outcome);
                armed_deadline
            };
            // Publication-scoped and protected multipart renames retain the
            // streamed path. A pure unary plan returns one outcome per task.
            if allow_batch && plan.batch_groups.is_empty() {
                let successful_completion_rank =
                    rustfs_io_metrics::put_stage_metrics_enabled().then(|| Arc::new(AtomicUsize::new(0)));
                let resource_unit = crate::disk::current_resource_unit();
                let mut tasks = JoinSet::new();
                for (slot, context) in producers.unary_slots(0, &successful_completion_rank) {
                    let Some(context) = context else {
                        accept(SlotRenameOutcome::unavailable_disk(slot));
                        continue;
                    };
                    #[cfg(test)]
                    let (paths, slot) = (context.paths.clone(), context.slot);
                    let producer = Self::run_unary_rename_slot(context);
                    #[cfg(test)]
                    let producer = async move {
                        let outcome = producer.await;
                        rollback_fault_injection::before_joined_slot_outcome(&paths.dst_object, slot);
                        outcome
                    };
                    let producer = crate::disk::with_optional_resource_unit(resource_unit.clone(), producer);
                    tasks.spawn(crate::disk::with_detached_disk_io_context(producer));
                }
                drop((producers, resource_unit, successful_completion_rank));
                loop {
                    let joined = if let Some(deadline) = post_quorum_completion_deadline {
                        tokio::select! {
                            biased;
                            item = tasks.join_next() => item,
                            _ = tokio::time::sleep_until(deadline) => {
                                if !tasks.is_empty() {
                                    post_quorum_detached = true;
                                }
                                break;
                            }
                        }
                    } else {
                        tasks.join_next().await
                    };
                    let Some(joined) = joined else { break };
                    // A missing outcome still has the original conservative rollback state.
                    if let Ok(outcome) = joined
                        && let Some(deadline) = accept(outcome)
                    {
                        post_quorum_completion_deadline = Some(deadline);
                    }
                }
                if post_quorum_detached {
                    let detached_scope = _fanout_publication_scope.clone();
                    let detached_guard = _namespace_commit_guard.clone();
                    tokio::spawn(async move {
                        let _scope = detached_scope;
                        let _guard = detached_guard;
                        while tasks.join_next().await.is_some() {}
                    });
                }
            } else {
                let RenameOutcomeProducers {
                    outcomes: mut outcome_rx,
                    mut tasks,
                } = Self::spawn_rename_outcome_producers(producers, plan);
                loop {
                    let received = if let Some(deadline) = post_quorum_completion_deadline {
                        tokio::select! {
                            biased;
                            item = outcome_rx.recv() => item,
                            _ = tokio::time::sleep_until(deadline) => {
                                post_quorum_detached = true;
                                break;
                            }
                        }
                    } else {
                        outcome_rx.recv().await
                    };
                    let Some(outcome) = received else { break };
                    if let Some(deadline) = accept(outcome) {
                        post_quorum_completion_deadline = Some(deadline);
                    }
                }
                if post_quorum_detached {
                    let detached_scope = _fanout_publication_scope.clone();
                    let detached_guard = _namespace_commit_guard.clone();
                    tokio::spawn(async move {
                        let _scope = detached_scope;
                        let _guard = detached_guard;
                        while outcome_rx.recv().await.is_some() {}
                        while tasks.join_next().await.is_some() {}
                    });
                } else {
                    while tasks.join_next().await.is_some() {}
                }
            }
            #[cfg(test)]
            rollback_fault_injection::after_fanout(&fanout_paths.dst_object);
            (results, fanout_file_infos, post_quorum_detached)
        };
        let fanout_future = crate::disk::with_detached_disk_io_context(fanout_future);
        let fanout = if protected_multipart {
            tokio::spawn(crate::disk::with_optional_resource_unit(
                crate::disk::current_resource_unit(),
                fanout_future,
            ))
        } else {
            tokio::spawn(fanout_future)
        };

        let mut signatures = RenameSignatureAgreement::default();
        let mut data_dirs = Vec::new();
        let mut cleanup_data_dirs = Vec::new();
        let mut old_current_sizes: smallvec::SmallVec<Option<OldCurrentSize>, MAX_ERASURE_SET_DRIVE_COUNT> =
            std::iter::repeat_n(None, disk_count).collect();
        let mut old_current_source_checked_count = 0usize;
        let mut old_current_source_all_successful_checked = true;
        let mut old_current_sources = Vec::new();

        let quorum_wait_started = rustfs_io_metrics::put_stage_timer();
        let sync_full_fanout_started = rustfs_io_metrics::put_stage_timer();
        let fanout_result = fanout.await;
        rustfs_io_metrics::record_put_object_stage_duration_from(
            rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_SYNC_FULL_FANOUT_WAIT,
            sync_full_fanout_started,
        );
        rustfs_io_metrics::record_put_object_stage_duration_from(
            rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_QUORUM_WAIT,
            quorum_wait_started,
        );
        let (results, file_infos, post_quorum_detached) = match fanout_result {
            Ok(result) => result,
            Err(_) => {
                drop(disk_snapshot);
                record_indeterminate_rename(disks, (dst_bucket, dst_object), rollback_receipt).await;
                return Err(DiskError::Unexpected);
            }
        };
        if rustfs_io_metrics::put_stage_metrics_enabled() {
            let mut fanout_success = 0;
            let mut fanout_error = 0;
            let mut fanout_panic = 0;
            for outcome in &results {
                match &outcome.completion {
                    Ok(Ok(_)) => fanout_success += 1,
                    Ok(Err(_)) => fanout_error += 1,
                    Err(_) => fanout_panic += 1,
                }
            }
            rustfs_io_metrics::record_put_rename_quorum_wait_fanout(
                disk_count,
                write_quorum,
                fanout_success,
                fanout_error,
                fanout_panic,
            );
        }

        let mut multipart_capabilities = multipart_proof_authority.map(|authority| {
            PublishingMultipartCapabilities::new(
                disks,
                &file_infos,
                src_object,
                (dst_bucket, dst_object),
                authority,
                multipart_commit_owner,
                logical_guards,
                namespace_commit_guard.clone(),
            )
        });
        let mut dispatch_states: smallvec::SmallVec<RenameDispatchState, MAX_ERASURE_SET_DRIVE_COUNT> =
            std::iter::repeat_n(RenameDispatchState::MayHavePublished, disk_count).collect();
        let mut seen_slots: smallvec::SmallVec<bool, MAX_ERASURE_SET_DRIVE_COUNT> =
            std::iter::repeat_n(false, disk_count).collect();
        let mut success_count = 0;
        for outcome in results {
            let idx = outcome.slot;
            if idx >= disk_count || seen_slots[idx] {
                continue;
            }
            seen_slots[idx] = true;
            dispatch_states[idx] = outcome.dispatch_state;
            match outcome.completion {
                Ok(Ok(mut res)) => {
                    if let Some(owner) = multipart_capabilities.as_mut() {
                        let publication = res.multipart_source.take().map(|result| *result);
                        let valid = publication.as_ref().is_some_and(|publication| {
                            publication.verify_with_authority(&owner.authority).is_ok()
                                && publication.proof.snapshot.lineage == publication.publication.lineage
                                && publication.proof.snapshot.generation == publication.publication.source_generation
                                && publication.proof.snapshot.phase
                                    == crate::disk::multipart_source::MultipartSourcePhase::ConsumedUnsealed
                                && !owner
                                    .publications
                                    .iter()
                                    .flatten()
                                    .any(|existing| existing.proof.snapshot.disk_id == publication.proof.snapshot.disk_id)
                                && crate::disk::multipart_source::publication_identity(&file_infos[idx])
                                    .ok()
                                    .flatten()
                                    .as_ref()
                                    == Some(&publication.publication)
                                && file_infos[idx]
                                    .erasure
                                    .distribution
                                    .get(publication.proof.snapshot.physical_slot)
                                    == Some(&(idx + 1))
                        });
                        if !valid {
                            errs[idx] = Some(DiskError::FileCorrupt);
                            continue;
                        }
                        owner.publications[idx] = publication;
                    }
                    if let Some(rollback_dir) = res.rollback_data_dir.or(res.old_data_dir) {
                        data_dirs.resize_with(disk_count, || None);
                        data_dirs[idx] = Some(rollback_dir);
                    }
                    if let Some(cleanup_dir) = res.cleanup_data_dir {
                        cleanup_data_dirs.resize_with(disk_count, || None);
                        cleanup_data_dirs[idx] = Some(cleanup_dir);
                    }
                    signatures.record(res.sign);
                    old_current_sizes[idx] = res.old_current_size;
                    old_current_source_checked_count += usize::from(res.old_current_source_checked);
                    old_current_source_all_successful_checked &= res.old_current_source_checked;
                    if let Some(source) = res.old_current_source {
                        old_current_sources.resize_with(disk_count, || None);
                        old_current_sources[idx] = Some(source);
                    }
                    errs[idx] = None;
                    success_count += 1;
                }
                Ok(Err(e)) => {
                    errs[idx] = Some(e);
                }
                Err(_) => {
                    errs[idx] = Some(DiskError::Unexpected);
                }
            }
        }
        if post_quorum_detached {
            for (idx, seen) in seen_slots.iter().enumerate() {
                if !*seen {
                    errs[idx] = Some(DiskError::Timeout);
                }
            }
        }

        if issue3031_diag_enabled() {
            let failure_count = errs.len().saturating_sub(success_count);
            let ignored_failure_count = errs
                .iter()
                .filter(|err| err.as_ref().is_some_and(|err| OBJECT_OP_IGNORED_ERRS.contains(err)))
                .count();
            let data_dir_vote_count = data_dirs.iter().filter(|data_dir| data_dir.is_some()).count();
            let reduced_data_dir = Self::reduce_common_data_dir(&data_dirs, write_quorum);
            warn!(
                target: "rustfs_ecstore::set_disk",
                src_bucket = %src_bucket,
                src_object = %src_object,
                dst_bucket = %dst_bucket,
                dst_object = %dst_object,
                write_quorum,
                disk_count = errs.len(),
                success_count,
                failure_count,
                ignored_failure_count,
                data_dir_vote_count,
                reduced_data_dir = ?reduced_data_dir,
                errs = ?errs,
                data_dirs = ?data_dirs,
                "issue3031_rename_data_quorum_context"
            );
        }

        // The reducer favors success on ties. Only count slots accepted above,
        // after any multipart publication proof check.
        let failures = disk_count - success_count;
        let quorum_error = if success_count >= write_quorum && success_count >= failures {
            None
        } else {
            reduce_write_quorum_errs(&errs, OBJECT_OP_IGNORED_ERRS, write_quorum)
        };
        if let Some(ret_err) = quorum_error {
            if issue3031_diag_enabled() {
                warn!(
                    target: "rustfs_ecstore::set_disk",
                    src_bucket = %src_bucket,
                    src_object = %src_object,
                    dst_bucket = %dst_bucket,
                    dst_object = %dst_object,
                    write_quorum,
                    ret_err = %ret_err,
                    errs = ?errs,
                    data_dirs = ?data_dirs,
                    "issue3031_rename_data_quorum_failed"
                );
            }

            if let Some(owner) = multipart_capabilities {
                drop(disk_snapshot);
                // Destination-only Undo cannot restore a consumed MPU head.
                // Only this failed owner can spend the original native caps.
                owner.failed_owned().await;
            } else {
                rollback_failed_rename(
                    disk_snapshot,
                    file_infos,
                    errs,
                    dispatch_states,
                    data_dirs,
                    paths,
                    RenameRollbackOwnership {
                        write_quorum,
                        receipt: rollback_receipt,
                        namespace_commit_guard,
                    },
                )
                .await;
            }
            return Err(ret_err);
        }
        if let Some(owner) = multipart_capabilities {
            owner.succeeded();
        }

        // The write is authoritatively committed, so the per-disk rollback
        // backup (`object/<rollback_dir>/xl.meta.bkp`) is dead weight now.
        // When the rollback dir doubles as the real dereferenced data dir
        // selected for wholesale reclamation by `commit_rename_data_dir`, it is
        // removed along with that directory; any rollback dir NOT covered by
        // that wholesale cleanup (an overwrite of an inline version, whose dir
        // is synthetic, or a disk with a divergent old data dir excluded from
        // `cleanup_disks`) must have its backup file reclaimed here instead —
        // otherwise every inline or divergent overwrite strands a backup file
        // that keeps the object dir non-empty and makes a later DeleteBucket
        // fail with BucketNotEmpty forever.
        // Delete exactly the backup file, never the directory tree: the
        // synthetic UUID is a fixed, publicly-known constant for unversioned
        // objects, so `object/<rollback_dir>` can simultaneously be a
        // legitimate child key's directory — recursively deleting it would
        // reopen the authorization bypass #5703 closed. The non-recursive
        // delete removes the directory only when the backup was its sole
        // content. Best-effort space reclamation — like
        // `commit_rename_data_dir`, this must never negate the already-durable
        // ACK.
        let data_dir = Self::reduce_common_data_dir(&cleanup_data_dirs, write_quorum);
        let mut backup_reclaims: smallvec::SmallVec<_, MAX_ERASURE_SET_DRIVE_COUNT> = smallvec::SmallVec::new();
        let mut first_backup_path = None;
        for (idx, disk) in disks.iter().enumerate() {
            if errs[idx].is_some() {
                continue;
            }
            let Some(rollback_dir) = data_dirs.get(idx).copied().flatten() else {
                continue;
            };
            if cleanup_data_dirs.get(idx).copied().flatten() == Some(rollback_dir) && data_dir == Some(rollback_dir) {
                continue;
            }
            let Some(disk) = disk.clone() else {
                continue;
            };
            backup_reclaims.push(paths.spawn_rollback_backup_reclaim(disk, rollback_dir, &mut first_backup_path));
        }
        for result in join_all(backup_reclaims).await {
            match result {
                Ok(Ok(())) => {}
                Ok(Err(DiskError::FileNotFound | DiskError::VolumeNotFound)) => {}
                Ok(Err(err)) => {
                    warn!(
                        dst_bucket = %dst_bucket,
                        dst_object = %dst_object,
                        error = %err,
                        "rollback backup reclamation failed after committed rename"
                    );
                }
                Err(join_err) => {
                    warn!(
                        dst_bucket = %dst_bucket,
                        dst_object = %dst_object,
                        error = %join_err,
                        "rollback backup reclamation task failed after committed rename"
                    );
                }
            }
        }

        let convergence = signatures.convergence(&errs);
        let old_current_size = Self::reduce_common_old_current_size(&old_current_sizes, write_quorum);
        let old_current_source_quorum_checked = old_current_source_checked_count >= write_quorum;
        let old_current_source = if old_current_source_quorum_checked {
            Self::common_old_current_source_index(&old_current_sources, write_quorum)
                .and_then(|slot| old_current_sources[slot].take())
        } else {
            None
        };
        #[cfg(test)]
        if !post_quorum_detached {
            assert_eq!(Arc::strong_count(&disk_snapshot), 1, "joined producers must release the reuse snapshot");
        }
        let online_disks = Self::reuse_completed_rename_disks(disk_snapshot, &errs);
        let committed_slot = online_disks.iter().position(Option::is_some).ok_or(DiskError::Unexpected)?;
        let mut committed_file_info = match Arc::try_unwrap(file_infos) {
            Ok(mut file_infos) => file_infos.get_mut(committed_slot).map(std::mem::take),
            // The detached tail can still hold the input snapshot.
            Err(file_infos) => file_infos.get(committed_slot).cloned(),
        }
        .ok_or(DiskError::Unexpected)?;
        if protected_multipart {
            crate::disk::multipart_source::strip_transport_condition(&mut committed_file_info.metadata);
        }
        let cleanup_disks = if let Some(data_dir) = data_dir {
            disks
                .iter()
                .zip(errs.iter())
                .zip(cleanup_data_dirs.iter())
                .map(|((disk, err), old_data_dir)| {
                    if err.is_none() && *old_data_dir == Some(data_dir) {
                        disk.clone()
                    } else {
                        None
                    }
                })
                .collect()
        } else {
            Vec::new()
        };

        Ok(RenameDataCommit {
            early_ack_capacity_disks: None,
            online_disks,
            convergence,
            data_dir,
            cleanup_disks,
            old_current_size,
            old_current_source_checked: old_current_source_quorum_checked,
            old_current_source_all_successful_checked,
            old_current_source,
            committed_file_info,
            tail_drain: None,
        })
    }

    fn old_current_source_can_change(
        checked_count: usize,
        old_current_sources: &[Option<FileInfo>],
        pending_slots: usize,
        write_quorum: usize,
    ) -> bool {
        if pending_slots == 0 {
            return false;
        }

        if checked_count < write_quorum && checked_count + pending_slots >= write_quorum {
            return true;
        }

        let source_count = old_current_sources.iter().flatten().count();
        if source_count + pending_slots < write_quorum {
            return false;
        }
        if source_count <= 1 {
            return source_count < write_quorum;
        }

        let mut hashes = old_current_sources.iter().flatten().map(Self::file_info_quorum_hash);
        let Some(first) = hashes.next() else {
            return false;
        };
        let mut first_votes = 1;
        let dissent = loop {
            if first_votes >= write_quorum {
                return false;
            }
            match hashes.next() {
                Some(hash) if hash == first => first_votes += 1,
                Some(hash) => break hash,
                None => return first_votes + pending_slots >= write_quorum,
            }
        };

        let mut counts = HashMap::from([(first, first_votes), (dissent, 1)]);
        let mut max_votes = first_votes;
        for hash in hashes {
            let votes = counts.entry(hash).or_insert(0);
            *votes += 1;
            if *votes >= write_quorum {
                return false;
            }
            max_votes = max_votes.max(*votes);
        }
        max_votes + pending_slots >= write_quorum
    }

    fn common_old_current_source_index(old_current_sources: &[Option<FileInfo>], write_quorum: usize) -> Option<usize> {
        let mut sources = old_current_sources
            .iter()
            .enumerate()
            .filter_map(|(slot, source)| Some((slot, source.as_ref()?)));
        let source_count = sources.clone().count();
        if source_count < write_quorum {
            return None;
        }

        let (first_slot, first_source) = sources.next()?;
        let decisive = write_quorum.max(source_count / 2 + 1);
        if decisive == 1 {
            return Some(first_slot);
        }
        let first_hash = Self::file_info_quorum_hash(first_source);
        let mut first_count = 1;
        let (dissent_slot, dissent_hash) = loop {
            let (slot, source) = sources.next()?;
            let hash = Self::file_info_quorum_hash(source);
            if hash != first_hash {
                break (slot, hash);
            }
            first_count += 1;
            // Even if every remaining source agrees on a different hash, it cannot tie this one.
            if first_count >= decisive {
                return Some(first_slot);
            }
        };

        let mut counts = HashMap::from([(first_hash, (first_count, first_slot)), (dissent_hash, (1, dissent_slot))]);
        for (slot, source) in sources {
            let entry = counts.entry(Self::file_info_quorum_hash(source)).or_insert((0, slot));
            entry.0 += 1;
        }

        counts
            .into_values()
            .filter(|(count, _)| *count >= write_quorum)
            .max_by_key(|(count, _)| *count)
            .map(|(_, slot)| slot)
    }

    /// rustfs/backlog#1009: reduce the per-disk observations of the
    /// destination's previous current version to one set-level value, mirroring
    /// `reduce_common_data_dir`: the observation reported by at least
    /// `write_quorum` disks wins; anything short of that (disk errors, unknown
    /// votes from pre-#1009 peers or unparsable metadata, genuine divergence)
    /// yields `None` (unknown). Unknown per-disk entries never vote.
    pub(in crate::set_disk) fn reduce_common_old_current_size(
        old_current_sizes: &[Option<OldCurrentSize>],
        write_quorum: usize,
    ) -> Option<OldCurrentSize> {
        let mut observations = old_current_sizes.iter().flatten().copied();
        let first = observations.next()?;
        // A strict majority of all slots cannot be tied by any remaining vote.
        let decisive = write_quorum.max(old_current_sizes.len() / 2 + 1);
        let mut first_count = 1;
        let dissent = loop {
            if first_count >= decisive {
                return Some(first);
            }
            match observations.next() {
                Some(observation) if observation == first => first_count += 1,
                Some(observation) => break observation,
                None => return (first_count >= write_quorum).then_some(first),
            }
        };

        Self::reduce_write_quorum_after_dissent(first, first_count, dissent, observations, write_quorum)
    }

    #[cfg(test)]
    pub(in crate::set_disk) fn classify_rename_convergence(
        disk_versions: &[Option<Vec<u8>>],
        errs: &[Option<DiskError>],
    ) -> RenameConvergence {
        let mut signatures = RenameSignatureAgreement::default();
        for signature in disk_versions {
            signatures.record(signature.clone());
        }
        signatures.convergence(errs)
    }

    /// Reclaim the old (now dereferenced) `object/<old_data_dir>` on the disks
    /// that just committed the new version.
    ///
    /// # Deliberate divergence from MinIO (backlog#898)
    ///
    /// This runs *after* the write is authoritatively committed (`rename_data`
    /// returned `Ok`, i.e. the new version is durable on >= write_quorum disks
    /// and immediately readable). The target `object/<old_data_dir>` has already
    /// been dereferenced from every committed replica's `xl.meta`, so removing
    /// it is pure space reclamation. MinIO couples a below-quorum failure here
    /// back into the client response (`erasure-object.go:1577`); RustFS
    /// historically mirrored that (`reduce_write_quorum_errs` -> `Err` ->
    /// 503/SlowDown), producing a **false-negative ACK** for an already-durable
    /// write. We deliberately break that coupling: this function **never returns
    /// `Err`**. It returns a structured [`OldDataDirCleanup`] receipt whose
    /// fields are signals only — none of them can negate an already-ACKed write.
    ///
    /// The disk-health signal that MinIO raises via 503 is not dropped; the
    /// caller re-surfaces it by enqueuing an object heal on residue (see
    /// `report_old_data_dir_cleanup`), and the leaked residue is made observable
    /// via `rustfs_old_data_dir_leaked_total`.
    #[tracing::instrument(level = "debug", skip(self, disks))]
    pub(in crate::set_disk) async fn commit_rename_data_dir(
        &self,
        disks: &[Option<DiskStore>],
        bucket: &str,
        object: &str,
        old_data_dir: &str,
        committed_data_dir: &str,
        write_quorum: usize,
    ) -> OldDataDirCleanup {
        crate::hp_guard!("SetDisks::commit_rename_data_dir");
        // Anti-misdelete guard (parity retained): MinIO sets `res.OldDataDir=""`
        // when old == new (`xl-storage.go:2796`) and `commitRenameDataDir` skips
        // the empty value (`:1837`). Rather miss a reclaim than delete the data
        // dir we just committed. `#864` isolation: never touch the commit point.
        if old_data_dir.is_empty() || old_data_dir == committed_data_dir {
            return OldDataDirCleanup::default();
        }

        let destination = Arc::new((bucket.to_owned(), format!("{object}/{old_data_dir}")));
        #[cfg(test)]
        let object_for_fault = Arc::new(object.to_string());

        let futures = disks.iter().enumerate().map(|(idx, disk)| {
            let task = disk.as_ref().map(|disk| {
                let destination = Arc::clone(&destination);
                let disk = disk.clone();
                #[cfg(test)]
                let object_for_fault = Arc::clone(&object_for_fault);
                #[cfg(not(test))]
                let _ = idx;
                tokio::spawn(async move {
                    #[cfg(test)]
                    let _fanout_task_guard = Self::rename_fanout_task_guard(&object_for_fault);
                    #[cfg(test)]
                    {
                        Self::rename_fanout_barrier(&object_for_fault, idx, rename_fanout_barrier_phase::CLEANUP).await;
                        if let Some(err) = Self::cleanup_injected_error(&object_for_fault, idx) {
                            return (false, Some(err));
                        }
                    }
                    match disk
                        .delete_data_dir(
                            &destination.0,
                            &destination.1,
                            DeleteOptions {
                                recursive: true,
                                ..Default::default()
                            },
                        )
                        .await
                    {
                        Ok(DataDirDeleteStatus::Deleted) => (false, None),
                        Ok(DataDirDeleteStatus::Deferred) => (true, None),
                        Err(err) => (false, Some(err)),
                    }
                })
            });
            async move {
                match task {
                    Some(task) => task.await,
                    // Preserve the missing slot in the quorum result without spawning a task.
                    None => Ok((false, Some(DiskError::DiskNotFound))),
                }
            }
        });
        let mut deferred = 0usize;
        let errs: Vec<Option<DiskError>> = join_all(futures)
            .await
            .into_iter()
            .map(|result| match result {
                Ok((was_deferred, err)) => {
                    deferred += usize::from(was_deferred);
                    err
                }
                Err(join_err) => Some(DiskError::other(format!("old data dir cleanup task failed: {join_err}"))),
            })
            .collect();

        let mut cleanup = classify_old_data_dir_cleanup(&errs, disks.iter().map(Option::is_some), write_quorum);
        cleanup.deferred = deferred;
        cleanup.reclaimed = cleanup.reclaimed.saturating_sub(deferred);
        cleanup
    }

    pub(in crate::set_disk) async fn commit_rename_data_dir_and_mark_capacity(
        &self,
        disks: &[Option<DiskStore>],
        bucket: &str,
        object: &str,
        old_data_dir: &str,
        committed_data_dir: &str,
        write_quorum: usize,
    ) -> OldDataDirCleanup {
        let cleanup = self
            .commit_rename_data_dir(disks, bucket, object, old_data_dir, committed_data_dir, write_quorum)
            .await;
        self.record_capacity_scope_if_needed(None, disks);
        cleanup
    }

    /// Fault-injection seam for old-data-dir cleanup (backlog#898 §5).
    #[cfg(test)]
    fn cleanup_injected_error(object: &str, disk_index: usize) -> Option<DiskError> {
        cleanup_fault_injection::injected_error(object, disk_index)
    }

    /// Test-only fault-injection seam for the rename-data fan-out. In production
    /// this is inlined to `None`; only the `#[cfg(test)]` variant consults the
    /// fault registry after the per-disk barrier and before mutating the disk.
    #[cfg(test)]
    fn rename_injected_error(object: &str, disk_index: usize) -> Option<DiskError> {
        rename_fault_injection::injected_error(object, disk_index)
    }

    #[cfg(not(test))]
    #[inline(always)]
    fn rename_injected_error(_object: &str, _disk_index: usize) -> Option<DiskError> {
        None
    }

    /// Test-only awaitable pause point for the rename/commit fan-out (backlog#1325,
    /// serving the barrier-style acceptances of #1312 / #1319 / #1313). `phase` is
    /// [`rename_fanout_barrier::PHASE_RENAME`] or `PHASE_CLEANUP`. When a test has
    /// armed a barrier for `object` at this `(disk_index, phase)`, the spawned
    /// fan-out task blocks here until the test releases it, so the test can await
    /// the pause point and then introspect in-flight background disk work. In
    /// production this awaits an immediately-ready no-op future — no yield, no
    /// registry access, no behavior change.
    #[cfg(test)]
    #[inline]
    async fn rename_fanout_barrier(object: &str, disk_index: usize, phase: &'static str) {
        rename_fanout_barrier::checkpoint(object, disk_index, phase).await;
    }

    #[cfg(not(test))]
    #[inline(always)]
    #[allow(clippy::unused_async)]
    async fn rename_fanout_barrier(_object: &str, _disk_index: usize, _phase: &'static str) {}

    /// Test-only RAII counter for one in-flight rename/commit fan-out task
    /// (backlog#1325). Held for the whole spawned task body so a test observing
    /// `object` can assert "background disk writes are still running" while the
    /// fan-out is paused and "no background disk writes remain" once it drains —
    /// the exact signal #1312 needs after a lock release. In production this
    /// returns `()` and touches no registry.
    #[cfg(test)]
    #[inline]
    fn rename_fanout_task_guard(object: &str) -> rename_fanout_barrier::TaskGuard {
        rename_fanout_barrier::task_guard(object)
    }

    #[cfg(not(test))]
    #[inline(always)]
    fn rename_fanout_task_guard(_object: &str) {}

    /// Report the cleanup receipt and enqueue a best-effort heal on residue.
    /// Below-quorum cleanup without residue only contributes to the metrics
    /// and warnings. Cleanup continues immediately after the bounded enqueue.
    pub(in crate::set_disk) fn report_old_data_dir_cleanup(
        &self,
        bucket: &str,
        object: &str,
        old_dir: &str,
        c: &OldDataDirCleanup,
    ) {
        let actions = old_data_dir_cleanup_actions(c);

        rustfs_io_metrics::record_old_data_dir_cleanup(c.attempted, c.reclaimed, c.unreclaimed_disks.len(), c.below_quorum);

        if c.deferred > 0 {
            debug!(
                event = EVENT_SET_DISK_WRITE,
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_SET_DISK,
                bucket = %bucket,
                object = %object,
                old_data_dir = %old_dir,
                deferred = c.deferred,
                state = "old_data_cleanup_deferred",
                "Old data directory cleanup deferred for active snapshot leases"
            );
        }

        if actions.warn {
            warn!(
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_SET_DISK,
                bucket = %bucket,
                object = %object,
                old_dir = %old_dir,
                attempted = c.attempted,
                reclaimed = c.reclaimed,
                unreclaimed = ?c.unreclaimed_disks,
                below_quorum = c.below_quorum,
                "old data dir cleanup left residue after committed write"
            );
        }

        if actions.enqueue_heal {
            // Heal can reclaim local residue through reclaim_orphan_data_dirs.
            // The cleanup receipt remains available if admission is unavailable.
            let _ = rustfs_heal_contracts::heal_channel::enqueue_best_effort_heal_request(
                rustfs_heal_contracts::heal_channel::create_heal_request_with_options(
                    bucket.to_string(),
                    Some(object.to_string()),
                    false,
                    Some(rustfs_heal_contracts::heal_channel::HealChannelPriority::Normal),
                    Some(self.pool_index),
                    Some(self.set_index),
                ),
            );
        }
    }

    #[tracing::instrument(level = "trace", skip(self))]
    pub(in crate::set_disk) async fn cleanup_multipart_path(&self, paths: &[String]) {
        if paths.is_empty() {
            return;
        }
        let disks = self.get_disks_internal().await;

        let mut errs = Vec::with_capacity(disks.len());

        // Use improved simple batch processor instead of join_all for better performance
        let processor = runtime_sources::batch_processors().write_processor();

        // Batch tasks require owned inputs; share the immutable paths across disks.
        let paths: Arc<[String]> = Arc::from(paths);
        let tasks: Vec<_> = disks
            .iter()
            .map(|disk| {
                let disk = disk.clone();
                let paths = Arc::clone(&paths);

                async move {
                    if let Some(disk) = disk {
                        disk.delete_paths(RUSTFS_META_MULTIPART_BUCKET, &paths).await
                    } else {
                        Err(DiskError::DiskNotFound)
                    }
                }
            })
            .collect();

        let results = processor.execute_batch(tasks).await;
        for result in results {
            match result {
                Ok(_) => {
                    errs.push(None);
                }
                Err(e) => {
                    errs.push(Some(e));
                }
            }
        }

        self.record_capacity_scope_if_needed(None, &disks);

        if errs.iter().any(|e| e.is_some()) {
            warn!("cleanup_multipart_path errs {:?}", &errs);
        }
    }

    async fn recover_part_transaction(&self, dst_object: &str, write_quorum: usize) -> disk::error::Result<bool> {
        struct PartTransactionObservation {
            transaction_meta: Option<Bytes>,
            current_meta: Option<Bytes>,
            rollback: bool,
            err: Option<DiskError>,
        }

        enum PartTransactionOutcome {
            Commit,
            Rollback,
        }

        let disks = self.get_disks_internal().await;
        if disks.len() == self.set_drive_count
            && disks.iter().all(|disk| {
                disk.as_ref()
                    .is_some_and(|disk| disk.has_clean_active_multipart_source(dst_object, true))
            })
        {
            return Ok(false);
        }
        let transaction_path = part_transaction_path(dst_object);
        let transaction_meta_path = format!("{transaction_path}/{PART_TRANSACTION_NEW_META}");

        let reads = disks.iter().map(|disk| {
            let disk = disk.clone();
            let transaction_meta_path = transaction_meta_path.clone();
            async move {
                let Some(disk) = disk else {
                    return PartTransactionObservation {
                        transaction_meta: None,
                        current_meta: None,
                        rollback: false,
                        err: Some(DiskError::DiskNotFound),
                    };
                };
                let (transaction_meta, err) = match disk
                    .read_all_control_metadata(RUSTFS_META_MULTIPART_BUCKET, &transaction_meta_path)
                    .await
                {
                    Ok(meta) => (Some(meta), None),
                    Err(DiskError::FileNotFound) => (None, None),
                    Err(err) => (None, Some(err)),
                };
                PartTransactionObservation {
                    transaction_meta,
                    current_meta: None,
                    rollback: false,
                    err,
                }
            }
        });
        let mut observations = join_all(reads).await;
        let read_errs = observations
            .iter()
            .map(|observation| observation.err.clone())
            .collect::<Vec<_>>();
        if let Some(err) = reduce_write_quorum_errs(&read_errs, OBJECT_OP_IGNORED_ERRS, write_quorum) {
            return Err(err);
        }

        if observations
            .iter()
            .filter(|observation| observation.err.is_none())
            .all(|observation| observation.transaction_meta.is_none())
        {
            return Ok(false);
        }

        let rollback_path = format!("{transaction_path}/{PART_TRANSACTION_ROLLBACK}");
        let current_meta_path = format!("{dst_object}.meta");
        let details = disks.iter().zip(observations.iter_mut()).map(|(disk, observation)| {
            let disk = disk.clone();
            let rollback_path = rollback_path.clone();
            let current_meta_path = current_meta_path.clone();
            async move {
                if observation.err.is_some() {
                    return;
                }
                let Some(disk) = disk else {
                    observation.err = Some(DiskError::DiskNotFound);
                    return;
                };
                match disk
                    .read_all_control_metadata(RUSTFS_META_MULTIPART_BUCKET, &rollback_path)
                    .await
                {
                    Ok(_) => observation.rollback = true,
                    Err(DiskError::FileNotFound) => {}
                    Err(err) => {
                        observation.err = Some(err);
                        return;
                    }
                }
                if let Ok(meta) = disk
                    .read_all_control_metadata(RUSTFS_META_MULTIPART_BUCKET, &current_meta_path)
                    .await
                {
                    observation.current_meta = Some(meta);
                }
            }
        });
        join_all(details).await;
        let read_errs = observations
            .iter()
            .map(|observation| observation.err.clone())
            .collect::<Vec<_>>();
        if let Some(err) = reduce_write_quorum_errs(&read_errs, OBJECT_OP_IGNORED_ERRS, write_quorum) {
            return Err(err);
        }

        let mut current_counts: HashMap<Bytes, usize> = HashMap::new();
        let mut transaction_meta_values = HashSet::new();
        for observation in observations.iter().filter(|observation| observation.err.is_none()) {
            if let Some(current) = &observation.current_meta {
                *current_counts.entry(current.clone()).or_default() += 1;
            }
            if let Some(transaction_meta) = &observation.transaction_meta {
                transaction_meta_values.insert(transaction_meta.clone());
            }
        }
        let current_quorum = current_counts
            .into_iter()
            .find_map(|(meta, count)| (count >= write_quorum).then_some(meta));

        let old_meta_path = format!("{transaction_path}/{PART_TRANSACTION_OLD_META}");
        let old_meta_absent_path = format!("{transaction_path}/old.meta.absent");
        let mut outcomes = Vec::with_capacity(observations.len());
        for observation in &observations {
            let outcome = if observation.err.is_none() && observation.transaction_meta.is_none() {
                match &observation.current_meta {
                    Some(current_meta) if transaction_meta_values.contains(current_meta) => Some(PartTransactionOutcome::Commit),
                    _ => Some(PartTransactionOutcome::Rollback),
                }
            } else {
                None
            };
            outcomes.push(outcome);
        }
        let decisions = observations
            .iter()
            .enumerate()
            .filter_map(|(index, observation)| {
                if observation.err.is_some() {
                    return None;
                }
                observation
                    .transaction_meta
                    .as_ref()
                    .map(|meta| (index, meta.clone(), observation.rollback))
            })
            .map(|(index, transaction_meta, rollback)| {
                let disk = disks[index].clone();
                let old_meta_path = old_meta_path.clone();
                let old_meta_absent_path = old_meta_absent_path.clone();
                let current_quorum = current_quorum.clone();
                async move {
                    let Some(disk) = disk else {
                        return (index, Err(DiskError::DiskNotFound));
                    };
                    let result = async {
                        let action = if rollback {
                            PartTransactionAction::Rollback
                        } else if current_quorum.as_ref() == Some(&transaction_meta) {
                            PartTransactionAction::Commit
                        } else if let Some(current_quorum) = current_quorum {
                            match disk
                                .read_all_control_metadata(RUSTFS_META_MULTIPART_BUCKET, &old_meta_path)
                                .await
                            {
                                Ok(old_meta) if old_meta == current_quorum => PartTransactionAction::Rollback,
                                Ok(_) => PartTransactionAction::Commit,
                                Err(DiskError::FileNotFound) => {
                                    match disk
                                        .read_all_control_metadata(RUSTFS_META_MULTIPART_BUCKET, &old_meta_absent_path)
                                        .await
                                    {
                                        Ok(_) => PartTransactionAction::Commit,
                                        Err(_) => return Err(DiskError::FileCorrupt),
                                    }
                                }
                                Err(err) => return Err(err),
                            }
                        } else {
                            PartTransactionAction::Rollback
                        };
                        disk.settle_part_transaction(RUSTFS_META_MULTIPART_BUCKET, dst_object, action)
                            .await?;
                        let outcome = match action {
                            PartTransactionAction::Commit => PartTransactionOutcome::Commit,
                            PartTransactionAction::Rollback => PartTransactionOutcome::Rollback,
                        };
                        Ok(outcome)
                    };
                    (index, result.await)
                }
            });

        let results = join_all(decisions).await;
        let mut settle_errs = read_errs;
        for result in results {
            match result {
                (index, Ok(outcome)) => outcomes[index] = Some(outcome),
                (index, Err(err)) => settle_errs[index] = Some(err),
            }
        }
        if let Some(err) = reduce_write_quorum_errs(&settle_errs, OBJECT_OP_IGNORED_ERRS, write_quorum) {
            return Err(err);
        }

        let commit_count = outcomes
            .iter()
            .filter(|outcome| matches!(outcome, Some(PartTransactionOutcome::Commit)))
            .count();
        if commit_count >= write_quorum {
            return Ok(true);
        }
        let rollback_count = outcomes
            .iter()
            .filter(|outcome| matches!(outcome, Some(PartTransactionOutcome::Rollback)))
            .count();
        if rollback_count >= write_quorum {
            return Ok(false);
        }

        Err(DiskError::ErasureWriteQuorum)
    }

    pub(in crate::set_disk) async fn recover_part_transactions(
        &self,
        part_path: &str,
        read_quorum: usize,
        write_quorum: usize,
    ) -> disk::error::Result<()> {
        let disks = self.get_disks_internal().await;
        if disks.len() == self.set_drive_count
            && disks.iter().all(|disk| {
                disk.as_ref()
                    .is_some_and(|disk| disk.has_clean_active_multipart_source(part_path, false))
            })
        {
            return Ok(());
        }
        let listings = join_all(disks.iter().map(|disk| {
            let disk = disk.clone();
            async move {
                let Some(disk) = disk else {
                    return Err(DiskError::DiskNotFound);
                };
                disk.list_dir(RUSTFS_META_MULTIPART_BUCKET, RUSTFS_META_MULTIPART_BUCKET, part_path, -1)
                    .await
            }
        }))
        .await;

        let mut transaction_parts = HashSet::new();
        let mut errs = Vec::with_capacity(listings.len());
        for listing in listings {
            match listing {
                Ok(entries) => {
                    errs.push(None);
                    for entry in entries {
                        let name = entry.trim_end_matches('/');
                        let Some(part_number) = name
                            .strip_prefix(".part.")
                            .and_then(|name| name.strip_suffix(".rustfs-txn"))
                            .and_then(|number| number.parse::<usize>().ok())
                        else {
                            continue;
                        };
                        transaction_parts.insert(part_number);
                    }
                }
                // UploadPart creates this directory; an empty upload has no transactions to recover.
                Err(DiskError::FileNotFound) => errs.push(None),
                Err(err) => errs.push(Some(err)),
            }
        }
        if let Some(err) = reduce_read_quorum_errs(&errs, OBJECT_OP_IGNORED_ERRS, read_quorum) {
            return Err(err);
        }

        for part_number in transaction_parts {
            self.recover_part_transaction(&format!("{part_path}part.{part_number}"), write_quorum)
                .await?;
        }
        Ok(())
    }

    #[cfg(test)]
    #[tracing::instrument(level = "trace", skip(self, disks, meta), fields(pool_index = self.pool_index, set_index = self.set_index))]
    #[allow(clippy::too_many_arguments)]
    pub(in crate::set_disk) async fn rename_part(
        &self,
        disks: &[Option<DiskStore>],
        src_bucket: &str,
        src_object: &str,
        dst_bucket: &str,
        dst_object: &str,
        meta: Bytes,
        write_quorum: usize,
        quorum_context: Option<MultipartWriteQuorumContext<'_>>,
    ) -> disk::error::Result<Vec<Option<DiskStore>>> {
        self.rename_part_with_clean_hint(
            disks,
            src_bucket,
            src_object,
            dst_bucket,
            dst_object,
            meta,
            write_quorum,
            quorum_context,
            false,
        )
        .await
    }

    #[tracing::instrument(level = "trace", skip(self, disks, meta), fields(pool_index = self.pool_index, set_index = self.set_index))]
    #[allow(clippy::too_many_arguments)]
    pub(in crate::set_disk) async fn rename_part_with_clean_hint(
        &self,
        disks: &[Option<DiskStore>],
        src_bucket: &str,
        src_object: &str,
        dst_bucket: &str,
        dst_object: &str,
        meta: Bytes,
        write_quorum: usize,
        quorum_context: Option<MultipartWriteQuorumContext<'_>>,
        skip_recover_before_rename: bool,
    ) -> disk::error::Result<Vec<Option<DiskStore>>> {
        let part = ObjectPartInfo::unmarshal(&meta)?;
        let integrity = part.integrity.map(Arc::new);

        if !skip_recover_before_rename {
            let recover_started = rustfs_io_metrics::put_stage_timer();
            self.recover_part_transaction(dst_object, write_quorum).await?;
            rustfs_io_metrics::record_put_object_stage_duration_from("rename_part_recover_before", recover_started);
        }

        let src_bucket: Arc<str> = Arc::from(src_bucket);
        let src_object: Arc<str> = Arc::from(src_object);
        let dst_bucket: Arc<str> = Arc::from(dst_bucket);
        let dst_object: Arc<str> = Arc::from(dst_object);

        let prepare_tasks = disks.iter().map(|disk| {
            let disk = disk.clone();
            let src_bucket = src_bucket.clone();
            let src_object = src_object.clone();
            let dst_bucket = dst_bucket.clone();
            let dst_object = dst_object.clone();
            let meta = meta.clone();
            let integrity = integrity.clone();
            async move {
                let disk = disk?;
                let prepared = disk
                    .prepare_part_transaction(&src_bucket, &src_object, &dst_bucket, &dst_object, meta)
                    .await;
                if let Err(error) = prepared {
                    return Some(Err(error));
                }
                if let Some(integrity) = integrity
                    && !disk.is_local()
                {
                    let Some((directory, _)) = dst_object.rsplit_once('/') else {
                        return Some(Err(DiskError::FileCorrupt));
                    };
                    let path = format!("{directory}/{}", integrity.file_name());
                    // Older peers may return Ok from PreparePart without moving
                    // the index. They must not enter the protected write quorum.
                    let result = match disk
                        .read_part_integrity_header(&dst_bucket, &path, rustfs_filemeta::shard_integrity::INDEX_HEADER_SIZE)
                        .await
                    {
                        Ok(header) if header.as_slice() == integrity.index_header().as_slice() => Ok(()),
                        Ok(_) => Err(DiskError::FileCorrupt),
                        Err(err) => Err(err),
                    };
                    return Some(result);
                }
                Some(Ok(()))
            }
        });
        let prepare_started = rustfs_io_metrics::put_stage_timer();
        let prepare_results = join_all(prepare_tasks).await;
        rustfs_io_metrics::record_put_object_stage_duration_from("rename_part_prepare", prepare_started);
        let prepare_errs = prepare_results
            .into_iter()
            .map(|result| match result {
                Some(Ok(())) => None,
                Some(Err(err)) => Some(err),
                None => Some(DiskError::DiskNotFound),
            })
            .collect::<Vec<_>>();
        let prepared_disks = Self::eval_disks(disks, &prepare_errs);
        if reduce_write_quorum_errs(&prepare_errs, OBJECT_OP_IGNORED_ERRS, write_quorum).is_some() {
            self.recover_part_transaction(&dst_object, write_quorum).await?;
            return Err(DiskError::ErasureWriteQuorum);
        }

        let mut errs = Vec::with_capacity(disks.len());

        let futures = prepared_disks.iter().map(|disk| {
            let disk = disk.clone();
            let meta = meta.clone();
            let src_bucket = src_bucket.clone();
            let src_object = src_object.clone();
            let dst_bucket = dst_bucket.clone();
            let dst_object = dst_object.clone();
            tokio::spawn(async move {
                if let Some(disk) = disk {
                    disk.rename_part(&src_bucket, &src_object, &dst_bucket, &dst_object, meta)
                        .await
                } else {
                    Err(DiskError::DiskNotFound)
                }
            })
        });

        let rename_started = rustfs_io_metrics::put_stage_timer();
        let results = join_all(futures).await;
        rustfs_io_metrics::record_put_object_stage_duration_from("rename_part_rename", rename_started);
        collect_rename_part_join_results(results, &mut errs);

        if issue3031_diag_enabled() {
            let success_count = errs.iter().filter(|err| err.is_none()).count();
            let error_count = errs.len().saturating_sub(success_count);
            let disk_not_found_count = errs.iter().filter(|err| matches!(err, Some(DiskError::DiskNotFound))).count();
            let file_not_found_count = errs.iter().filter(|err| matches!(err, Some(DiskError::FileNotFound))).count();
            warn!(
                target: "rustfs_ecstore::set_disk",
                src_bucket = %src_bucket,
                src_object = %src_object,
                dst_bucket = %dst_bucket,
                dst_object = %dst_object,
                write_quorum = write_quorum,
                disk_count = errs.len(),
                success_count = success_count,
                error_count = error_count,
                disk_not_found_count = disk_not_found_count,
                file_not_found_count = file_not_found_count,
                "issue3031_rename_part_context"
            );
        }

        let reduced_err = reduce_write_quorum_errs(&errs, OBJECT_OP_IGNORED_ERRS, write_quorum);
        if let Some(err) = reduced_err {
            let rollbacks = prepared_disks.iter().filter_map(|disk| {
                disk.clone().map(|disk| {
                    let dst_object = dst_object.clone();
                    async move {
                        disk.settle_part_transaction(RUSTFS_META_MULTIPART_BUCKET, &dst_object, PartTransactionAction::Rollback)
                            .await
                    }
                })
            });
            let rollback_results = join_all(rollbacks).await;
            self.recover_part_transaction(&dst_object, write_quorum).await?;
            if let Some(rollback_err) = rollback_results.iter().find_map(|result| result.as_ref().err()) {
                warn!(error = %rollback_err, "rename_part rollback did not settle on every prepared disk");
            }
            if let Some(context) = quorum_context {
                log_multipart_write_quorum_failure(context, &errs, write_quorum, &err);
            } else {
                warn!("rename_part errs {:?}", &errs);
            }
            return Err(err);
        }

        // When every disk in the set completed both prepare_part_transaction and
        // rename_part, no disk can hold an excluded/unsettled transaction, so
        // settle directly on all disks (falling back to recover_part_transaction
        // if any settlement fails).
        let all_prepared_succeeded = errs
            .iter()
            .zip(prepared_disks.iter())
            .all(|(err, disk)| err.is_none() && disk.is_some());
        let settle_started = rustfs_io_metrics::put_stage_timer();
        let committed = if all_prepared_succeeded {
            let settles = prepared_disks.iter().map(|disk| {
                let disk = disk.clone();
                let dst_object = dst_object.clone();
                async move {
                    let Some(disk) = disk else {
                        return Err(DiskError::DiskNotFound);
                    };
                    disk.settle_part_transaction(RUSTFS_META_MULTIPART_BUCKET, &dst_object, PartTransactionAction::Commit)
                        .await
                }
            });
            let settle_results = join_all(settles).await;
            resolve_direct_part_settle(
                &settle_results,
                &prepared_disks,
                write_quorum,
                || self.recover_part_transaction(&dst_object, write_quorum),
                || self.has_committed_part_meta_quorum(&dst_object, &meta, write_quorum),
            )
            .await?
        } else {
            self.recover_part_transaction(&dst_object, write_quorum).await?
        };
        rustfs_io_metrics::record_put_object_stage_duration_from(
            if all_prepared_succeeded {
                "rename_part_settle"
            } else {
                "rename_part_recover_after"
            },
            settle_started,
        );
        if !committed {
            let err = DiskError::ErasureWriteQuorum;
            if let Some(context) = quorum_context {
                log_multipart_write_quorum_failure(context, &errs, write_quorum, &err);
            } else {
                warn!("rename_part errs {:?}", &errs);
            }
            return Err(err);
        }

        if all_prepared_succeeded {
            Ok(prepared_disks)
        } else {
            Ok(Self::eval_disks(&prepared_disks, &errs))
        }
    }

    async fn has_committed_part_meta_quorum(
        &self,
        dst_object: &str,
        expected_meta: &Bytes,
        write_quorum: usize,
    ) -> disk::error::Result<bool> {
        let disks = self.get_disks_internal().await;
        let current_meta_path = format!("{dst_object}.meta");
        let reads = disks.iter().map(|disk| {
            let disk = disk.clone();
            let current_meta_path = current_meta_path.clone();
            async move {
                let Some(disk) = disk else {
                    return Err(DiskError::DiskNotFound);
                };
                disk.read_all_control_metadata(RUSTFS_META_MULTIPART_BUCKET, &current_meta_path)
                    .await
            }
        });
        let results = join_all(reads).await;
        let mut errs = Vec::with_capacity(results.len());
        let mut matching = 0usize;
        for result in results {
            match result {
                Ok(meta) => {
                    errs.push(None);
                    if meta == *expected_meta {
                        matching = matching.saturating_add(1);
                    }
                }
                Err(DiskError::FileNotFound) => errs.push(None),
                Err(err) => errs.push(Some(err)),
            }
        }
        if let Some(err) = reduce_write_quorum_errs(&errs, OBJECT_OP_IGNORED_ERRS, write_quorum) {
            return Err(err);
        }
        Ok(matching >= write_quorum)
    }

    pub(in crate::set_disk) fn eval_disks(disks: &[Option<DiskStore>], errs: &[Option<DiskError>]) -> Vec<Option<DiskStore>> {
        if disks.len() != errs.len() {
            return Vec::new();
        }

        let mut online_disks = vec![None; disks.len()];

        for (i, err_op) in errs.iter().enumerate() {
            if err_op.is_none() {
                online_disks[i].clone_from(&disks[i]);
            }
        }

        online_disks
    }

    fn reuse_completed_rename_disks(disks: Arc<Vec<Option<DiskStore>>>, errs: &[Option<DiskError>]) -> Vec<Option<DiskStore>> {
        let mut disks = match Arc::try_unwrap(disks) {
            Ok(disks) => disks,
            Err(shared) => return Self::eval_disks(&shared, errs),
        };
        if disks.len() != errs.len() {
            return Vec::new();
        }
        for (disk, err) in disks.iter_mut().zip(errs) {
            if err.is_some() {
                *disk = None;
            }
        }
        disks
    }

    #[tracing::instrument(level = "trace", skip(disks, files))]
    pub(in crate::set_disk) async fn write_unique_file_info(
        disks: &[Option<DiskStore>],
        org_bucket: &str,
        bucket: &str,
        prefix: &str,
        files: &[FileInfo],
        write_quorum: usize,
    ) -> disk::error::Result<()> {
        let mut futures = Vec::with_capacity(disks.len());
        let mut errs = Vec::with_capacity(disks.len());

        for (i, disk) in disks.iter().enumerate() {
            let mut file_info = files[i].clone();
            file_info.erasure.index = i + 1;
            futures.push(async move {
                if let Some(disk) = disk {
                    disk.write_metadata(org_bucket, bucket, prefix, file_info).await
                } else {
                    Err(DiskError::DiskNotFound)
                }
            });
        }

        let results = join_all(futures).await;
        for result in results {
            match result {
                Ok(_) => {
                    errs.push(None);
                }
                Err(e) => {
                    errs.push(Some(e));
                }
            }
        }

        if let Some(err) = reduce_write_quorum_errs(&errs, OBJECT_OP_IGNORED_ERRS, write_quorum) {
            let mut revert_futures = Vec::with_capacity(disks.len());
            for (i, err) in errs.iter().enumerate() {
                if err.is_some() {
                    continue;
                }

                if let Some(disk) = disks[i].as_ref() {
                    // A failed version-only copy owns only its new version.
                    // Removing the whole xl.meta would also erase existing
                    // versions and any concurrently reconciled tier binding.
                    let mut rollback = FileInfo {
                        version_id: files[i].version_id,
                        ..Default::default()
                    };
                    rollback.set_skip_tier_free_version();
                    revert_futures.push(async move {
                        if let Err(err) = disk
                            .delete_version(bucket, prefix, rollback, false, DeleteOptions::default())
                            .await
                        {
                            warn!("write meta revert err {:?}", err);
                        }
                    });
                }
            }

            join_all(revert_futures).await;
            return Err(err);
        }
        Ok(())
    }

    pub(in crate::set_disk) async fn update_object_meta(
        &self,
        bucket: &str,
        object: &str,
        fi: &FileInfo,
        disks: &[Option<DiskStore>],
    ) -> disk::error::Result<()> {
        self.update_object_meta_with_opts(bucket, object, fi, disks, &UpdateMetadataOpts::default())
            .await
    }

    pub(in crate::set_disk) async fn update_object_meta_with_opts(
        &self,
        bucket: &str,
        object: &str,
        fi: &FileInfo,
        disks: &[Option<DiskStore>],
        opts: &UpdateMetadataOpts,
    ) -> disk::error::Result<()> {
        if fi.metadata.is_empty() && !opts.replace_user_metadata && opts.audited_replica_patch.is_none() {
            return Ok(());
        }

        // A metadata update that misses write quorum is not rolled back, so
        // refuse it before writing when the target disks cannot reach quorum
        // even if every write succeeds; otherwise the change a caller reports
        // as failed would be served and spread by heal.
        let write_quorum = fi.write_quorum(self.default_write_quorum());
        let reachable = disks
            .iter()
            .map(|disk| disk.is_none().then_some(DiskError::DiskNotFound))
            .collect::<Vec<_>>();
        if let Some(err) = reduce_write_quorum_errs(&reachable, OBJECT_OP_IGNORED_ERRS, write_quorum) {
            return Err(err);
        }

        self.invalidate_get_object_metadata_cache(bucket, object).await;

        let mut futures = Vec::with_capacity(disks.len());

        let mut errs = Vec::with_capacity(disks.len());

        for disk in disks.iter() {
            futures.push(async move {
                if let Some(disk) = disk {
                    disk.update_metadata(bucket, object, fi.clone(), opts).await
                } else {
                    Err(DiskError::DiskNotFound)
                }
            })
        }

        let results = join_all(futures).await;
        for result in results {
            match result {
                Ok(_) => {
                    errs.push(None);
                }
                Err(e) => {
                    errs.push(Some(e));
                }
            }
        }

        if let Some(err) = reduce_write_quorum_errs(&errs, OBJECT_OP_IGNORED_ERRS, write_quorum) {
            return Err(err);
        }

        self.invalidate_get_object_metadata_cache(bucket, object).await;

        Ok(())
    }

    pub(in crate::set_disk) async fn delete_if_dangling(
        &self,
        bucket: &str,
        object: &str,
        meta_arr: &[FileInfo],
        errs: &[Option<DiskError>],
        data_errs_by_part: &HashMap<usize, Vec<usize>>,
        opts: ObjectOptions,
    ) -> disk::error::Result<FileInfo> {
        self.delete_if_dangling_with_proof(bucket, object, meta_arr, errs, data_errs_by_part, opts)
            .await
            .map(|(metadata, _)| metadata)
    }

    pub(in crate::set_disk) async fn delete_if_dangling_with_proof(
        &self,
        bucket: &str,
        object: &str,
        meta_arr: &[FileInfo],
        errs: &[Option<DiskError>],
        data_errs_by_part: &HashMap<usize, Vec<usize>>,
        opts: ObjectOptions,
    ) -> disk::error::Result<(FileInfo, bool)> {
        let (m, can_heal) = is_object_dangling(meta_arr, errs, data_errs_by_part);

        if !can_heal {
            return Err(DiskError::ErasureReadQuorum);
        }

        // Recently written objects get a grace window before dangling cleanup: after
        // an unclean shutdown some disks may still be catching up (or carry writes
        // that were never made durable), and deleting the surviving shards right away
        // turns a partial loss into a total one. Skip deletion and leave the object
        // for a later heal/scanner pass to re-evaluate.
        if file_info_is_valid_for_metadata(&m)
            && let Some(mod_time) = m.mod_time
        {
            let grace = dangling_delete_grace();
            if !grace.is_zero() && OffsetDateTime::now_utc() - mod_time < grace {
                let elapsed = OffsetDateTime::now_utc() - mod_time;
                let retry_after_secs = grace.saturating_sub(elapsed).whole_seconds().max(0);
                info!(
                    bucket = bucket,
                    object = object,
                    mod_time = %mod_time,
                    grace_secs = grace.whole_seconds(),
                    "skipping dangling-object deletion within grace window"
                );
                return Err(DiskError::dangling_delete_grace(retry_after_secs, grace.whole_seconds()));
            }
        }

        let mut tags: HashMap<String, String> = HashMap::new();
        tags.insert("set".to_string(), self.set_index.to_string());
        tags.insert("pool".to_string(), self.pool_index.to_string());
        tags.insert("merrs".to_string(), join_errs(errs));
        tags.insert("derrs".to_string(), format!("{data_errs_by_part:?}"));
        if file_info_is_valid_for_metadata(&m) {
            tags.insert("sz".to_string(), m.size.to_string());
            tags.insert(
                "mt".to_string(),
                m.mod_time
                    .as_ref()
                    .map_or(String::new(), |mod_time| mod_time.unix_timestamp().to_string()),
            );
            tags.insert("d:p".to_string(), format!("{}:{}", m.erasure.data_blocks, m.erasure.parity_blocks));
        } else {
            tags.insert("invalid".to_string(), "1".to_string());
            tags.insert(
                "d:p".to_string(),
                format!("{}:{}", self.set_drive_count - self.default_parity_count, self.default_parity_count),
            );
        }
        let mut offline = 0;
        for (i, err) in errs.iter().enumerate() {
            let mut found = false;
            if let Some(err) = err
                && err == &DiskError::DiskNotFound
            {
                found = true;
            }
            for p in data_errs_by_part {
                if let Some(v) = p.1.get(i)
                    && *v == CHECK_PART_DISK_NOT_FOUND
                {
                    found = true;
                    break;
                }
            }

            if found {
                offline += 1;
            }
        }

        if offline > 0 {
            tags.insert("offline".to_string(), offline.to_string());
        }

        let mut fi = FileInfo::default();
        if let Some(ref version_id) = opts.version_id {
            fi.version_id = Uuid::parse_str(version_id).ok();
        }

        fi.set_tier_free_version_id(&Uuid::new_v4().to_string());

        let disks = self.get_disks_internal().await;
        self.invalidate_get_object_metadata_cache(bucket, object).await;

        let mut futures = Vec::with_capacity(disks.len());
        for (disk_index, disk_op) in disks.iter().enumerate() {
            #[cfg(not(test))]
            let _ = disk_index;
            let bucket = bucket.to_string();
            let object = object.to_string();
            let fi = fi.clone();
            futures.push(async move {
                #[cfg(test)]
                if let Some(error) = crate::set_disk::ops::heal::injected_dangling_delete_error(&bucket, &object, disk_index) {
                    return Err(error);
                }
                if let Some(disk) = disk_op {
                    disk.delete_version(&bucket, &object, fi, false, DeleteOptions::default())
                        .await
                } else {
                    Err(DiskError::DiskNotFound)
                }
            });
        }

        let results = join_all(futures).await;
        let mut all_deleted = !results.is_empty();
        let mut delete_errs = Vec::with_capacity(results.len());
        for (index, result) in results.into_iter().enumerate() {
            let key = format!("ddisk-{index}");
            let already_absent = matches!(
                errs.get(index).and_then(Option::as_ref),
                Some(DiskError::FileNotFound | DiskError::FileVersionNotFound)
            );
            match result {
                Ok(_) => {
                    tags.insert(key, "<nil>".to_string());
                    delete_errs.push(None);
                }
                Err(e) => {
                    all_deleted &= matches!(&e, DiskError::FileNotFound | DiskError::FileVersionNotFound);
                    tags.insert(key, e.to_string());
                    if already_absent || matches!(&e, DiskError::FileNotFound | DiskError::FileVersionNotFound) {
                        delete_errs.push(None);
                    } else {
                        delete_errs.push(Some(e));
                    }
                }
            }
        }

        let write_quorum = if file_info_is_valid_for_metadata(&m) {
            m.write_quorum(self.default_write_quorum())
        } else {
            self.default_write_quorum()
        };
        if let Some(err) = reduce_write_quorum_errs(&delete_errs, OBJECT_OP_IGNORED_ERRS, write_quorum) {
            return Err(err);
        }

        // Quorum success alone may leave the only stale replica behind. The
        // proof uses the same disk snapshot as deletion and exact-version reads.
        let absent = if all_deleted {
            match Self::read_all_fileinfo(
                &disks,
                "",
                bucket,
                object,
                opts.version_id.as_deref().unwrap_or(""),
                false,
                false,
                false,
            )
            .await
            {
                Ok((_, after)) => after
                    .iter()
                    .all(|err| matches!(err, Some(DiskError::FileNotFound | DiskError::FileVersionNotFound))),
                Err(_) => false,
            }
        } else {
            false
        };
        if absent {
            self.invalidate_get_object_metadata_cache(bucket, object).await;
        }
        Ok((m, absent))
    }

    fn reduce_delete_prefix_results(results: Vec<disk::error::Result<()>>, write_quorum: usize) -> disk::error::Result<()> {
        let has_existing_volume = results
            .iter()
            .any(|result| matches!(result, Ok(()) | Err(DiskError::FileNotFound)));
        let volume_not_found_count = results
            .iter()
            .filter(|result| matches!(result, Err(DiskError::VolumeNotFound)))
            .count();
        let errs = results
            .into_iter()
            .map(|result| result.err().filter(|err| !DiskError::is_err_object_not_found(err)))
            .collect::<Vec<_>>();

        if let Some(err) = reduce_write_quorum_errs(&errs, OBJECT_OP_IGNORED_ERRS, write_quorum) {
            return Err(err);
        }
        if !has_existing_volume && volume_not_found_count >= write_quorum {
            return Err(DiskError::VolumeNotFound);
        }

        Ok(())
    }

    #[cfg(test)]
    pub(in crate::set_disk) async fn delete_prefix(&self, bucket: &str, prefix: &str) -> disk::error::Result<()> {
        Self::delete_prefix_with_scanner_publication_lease(&self.get_disks_internal().await, bucket, prefix, None, None, false)
            .await
    }

    /// Delete a prefix with an optional per-remote-disk scanner publication
    /// lease fence. The fence is transient and never reaches disk metadata;
    /// remote deletes without a matching token fail closed before the RPC.
    pub(in crate::set_disk) async fn delete_prefix_with_scanner_publication_lease(
        disks: &[Option<DiskStore>],
        bucket: &str,
        prefix: &str,
        scanner_publication_lease_tokens: Option<&HashMap<String, Uuid>>,
        scanner_publication_commit_scope: Option<crate::object_api::ScannerPublicationCommitScope>,
        require_all_disks: bool,
    ) -> disk::error::Result<()> {
        let write_quorum = if require_all_disks { disks.len() } else { disks.len() / 2 + 1 };
        let fanout_fence_tokens = Self::scanner_publication_lease_tokens_for_disks(disks, scanner_publication_lease_tokens)?;

        let mut futures = Vec::with_capacity(disks.len());

        for (slot, disk_op) in disks.iter().enumerate() {
            let disk_op = disk_op.clone();
            let scanner_publication_lease_token = fanout_fence_tokens.as_ref().and_then(|tokens| tokens[slot]);
            let bucket = bucket.to_string();
            let prefix = prefix.to_string();
            let scanner_publication_commit_scope = scanner_publication_commit_scope.clone();
            futures.push(async move {
                if let Some(disk) = disk_op {
                    if let Some(scope) = scanner_publication_commit_scope.as_ref()
                        && !scope.can_commit()
                    {
                        return Err(DiskError::other("scanner publication delete scope cannot commit"));
                    }
                    let external_guard = scanner_publication_commit_scope
                        .as_ref()
                        .map(|scope| Arc::new(scope.clone()) as Arc<dyn Send + Sync>);
                    disk.delete_with_scanner_publication_lease_and_guard(
                        &bucket,
                        &prefix,
                        DeleteOptions {
                            recursive: true,
                            immediate: true,
                            ..Default::default()
                        },
                        scanner_publication_lease_token,
                        external_guard,
                    )
                    .await
                } else {
                    Err(DiskError::DiskNotFound)
                }
            });
        }

        run_scanner_publication_delete_owner(scanner_publication_commit_scope, move || async move {
            Self::reduce_delete_prefix_results(join_all(futures).await, write_quorum)
        })
        .await
    }

    /// Scan a single disk's copy of `prefix` and classify every directory
    /// under it. Only empty directories, UUID data directories with valid
    /// committed delete markers, and the rollback backup of a delete whose
    /// marker sits beside it are purgeable; anything else blocks its whole
    /// ancestor chain while sibling subtrees stay purgeable, so committed
    /// residue is still reclaimed when it shares an ancestor with residue from
    /// an older build that never wrote markers (#6898).
    async fn scan_orphan_dir(disk: &DiskStore, bucket: &str, prefix: &str) -> OrphanDirScan {
        let root = prefix.trim_end_matches(SLASH_SEPARATOR).to_string();
        let mut stack = vec![root.clone()];
        // Pre-order list of directories (a parent always precedes its descendants),
        // so reversing it yields a safe children-first removal order.
        let mut dirs: Vec<String> = Vec::new();
        let mut committed_files: Vec<String> = Vec::new();
        let mut blocked: HashSet<String> = HashSet::new();
        let mut existed = false;
        // `<object>/<T>` directories holding only a delete's rollback backup,
        // and the `(object, T)` pairs a committed `delete-data.<T>` marker in a
        // purgeable data dir of that object proves. Both are resolved after the
        // walk because siblings are visited in no particular order.
        let mut rollback_backup_dirs: Vec<String> = Vec::new();
        let mut committed_transactions: HashSet<(String, Uuid)> = HashSet::new();

        while let Some(dir) = stack.pop() {
            let entries = match disk.list_dir("", bucket, &dir, 0).await {
                Ok(entries) => entries,
                Err(DiskError::FileNotFound | DiskError::VolumeNotFound) => {
                    if dir == root {
                        return OrphanDirScan::Missing;
                    }
                    // A nested directory vanishing mid-scan is a benign race.
                    continue;
                }
                // Classification must fail closed: committed residue is safe to
                // remove only after every reachable child was inspected.
                Err(_) => return OrphanDirScan::Unreadable,
            };

            existed = true;
            let mut child_dirs = Vec::new();
            let mut files = Vec::new();

            let mut has_data = false;
            for entry in entries {
                if !is_safe_orphan_dir_entry(&entry) {
                    has_data = true;
                    break;
                }
                match entry.strip_suffix(SLASH_SEPARATOR) {
                    Some(child) => child_dirs.push(format!("{dir}{SLASH_SEPARATOR}{child}")),
                    None => files.push(entry),
                }
            }

            if !has_data && !files.is_empty() {
                let (parent, data_dir_name) = dir.rsplit_once(SLASH_SEPARATOR).unwrap_or(("", dir.as_str()));
                let is_uuid_data_dir = Uuid::parse_str(data_dir_name).is_ok_and(|uuid| !uuid.is_nil());
                let committed = files
                    .iter()
                    .filter_map(|entry| committed_delete_marker_transaction(entry))
                    .collect::<Vec<_>>();
                if is_uuid_data_dir
                    && dir != root
                    && child_dirs.is_empty()
                    && matches!(files.as_slice(), [entry] if entry == STORAGE_FORMAT_FILE_BACKUP)
                {
                    rollback_backup_dirs.push(dir);
                    continue;
                }
                has_data = !is_uuid_data_dir || committed.is_empty() || files.iter().any(|entry| entry == STORAGE_FORMAT_FILE);
                if !has_data {
                    committed_transactions.extend(committed.into_iter().map(|transaction| (parent.to_string(), transaction)));
                }
            }

            if has_data {
                // Nothing below a blocked directory is ever removed, so its
                // children need no classification.
                block_orphan_dir_chain(&mut blocked, &root, &dir);
                continue;
            }

            committed_files.extend(files.into_iter().map(|entry| format!("{dir}{SLASH_SEPARATOR}{entry}")));
            dirs.push(dir);
            stack.extend(child_dirs);
        }

        // A rollback backup is purgeable only when a data dir of the same
        // object proves its transaction committed on this disk; otherwise it may
        // still be needed to roll the delete back, so it blocks as before.
        for dir in rollback_backup_dirs {
            let proven = dir.rsplit_once(SLASH_SEPARATOR).is_some_and(|(parent, transaction)| {
                Uuid::parse_str(transaction)
                    .is_ok_and(|transaction| committed_transactions.contains(&(parent.to_string(), transaction)))
            });
            if proven {
                committed_files.push(format!("{dir}{SLASH_SEPARATOR}{STORAGE_FORMAT_FILE_BACKUP}"));
                dirs.push(dir);
            } else {
                block_orphan_dir_chain(&mut blocked, &root, &dir);
            }
        }

        if existed {
            OrphanDirScan::Scanned {
                blocked,
                dirs,
                committed_files,
            }
        } else {
            OrphanDirScan::Missing
        }
    }

    async fn delete_purgeable_orphan_entries(
        disk: &DiskStore,
        bucket: &str,
        object: &str,
        mut empty_dirs: Vec<String>,
        committed_files: Vec<String>,
    ) {
        // Keep every committed marker until all ordinary residue files are gone.
        // If any delete fails, a later request can still recognize and retry the
        // committed cleanup instead of stranding an unmarked partial residue.
        for delete_markers in [false, true] {
            for file in &committed_files {
                let is_marker = file.rsplit(SLASH_SEPARATOR).next().is_some_and(is_committed_delete_marker);
                if is_marker != delete_markers {
                    continue;
                }
                if let Err(err) = disk
                    .delete(
                        bucket,
                        file,
                        DeleteOptions {
                            recursive: false,
                            immediate: true,
                            ..Default::default()
                        },
                    )
                    .await
                {
                    debug!(
                        event = EVENT_SET_DISK_ORPHAN_PURGE_SKIPPED,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_SET_DISK,
                        bucket,
                        object,
                        path = file,
                        error = ?err,
                        "Orphan prefix purge skipped"
                    );
                    return;
                }
            }
        }
        empty_dirs.reverse();
        for dir in empty_dirs {
            if let Err(err) = disk
                .delete(
                    bucket,
                    &dir,
                    DeleteOptions {
                        recursive: false,
                        immediate: true,
                        ..Default::default()
                    },
                )
                .await
            {
                // Best effort: a sibling removal may have already cleared a shared
                // parent, or a concurrent writer repopulated the directory. Neither
                // is fatal to purging the orphan tree.
                debug!(
                    event = EVENT_SET_DISK_ORPHAN_PURGE_SKIPPED,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_SET_DISK,
                    bucket,
                    object,
                    path = dir,
                    error = ?err,
                    "Orphan prefix purge skipped"
                );
            }
        }
    }

    /// Purge an orphan directory prefix — a trailing-slash key that exists on disk
    /// as empty directories or committed delete residue, with no object metadata
    /// or uncommitted data on any disk of this set.
    /// Such prefixes are listable (see `scan_dir`) yet are not real objects, so the
    /// normal delete path returns NotFound and leaves them stranded (issue #4189).
    ///
    /// Callers pass the *decoded* directory name (`prefix/`), not the `__XLDIR__`
    /// encoded object key — the orphan tree on disk uses the plain path.
    ///
    /// Returns `Ok(true)` when the prefix was an orphan tree on this set and was
    /// removed, `Ok(false)` when it holds real data or does not exist on any disk
    /// of this set (the caller should surface the original NotFound), and `Err` on
    /// a hard disk failure.
    pub(crate) async fn purge_orphan_dir_object(&self, bucket: &str, object: &str) -> disk::error::Result<bool> {
        let backoff_key = format!("{bucket}{SLASH_SEPARATOR}{object}");
        if self.orphan_purge_in_backoff(&backoff_key) {
            return Ok(false);
        }

        let disks = self.get_disks_internal().await;

        // An unresolved slot may hold the only copy of readable object
        // metadata or uncommitted data under this prefix. Do not classify or
        // remove orphan residue from the online subset while any drive is
        // unavailable.
        if disks.iter().any(Option::is_none) {
            return Ok(false);
        }

        // Phase 1: classify every disk. A directory that holds object
        // data or uncommitted residue on ANY disk blocks itself and its
        // ancestors on every disk, so a degraded/healable object is never
        // destroyed; purgeable subtrees beside it are still reclaimed.
        let mut per_disk: Vec<(usize, Vec<String>, Vec<String>)> = Vec::new();
        let mut blocked: HashSet<String> = HashSet::new();
        for (i, disk) in disks.iter().enumerate() {
            let Some(disk) = disk else { continue };
            match Self::scan_orphan_dir(disk, bucket, object).await {
                OrphanDirScan::Unreadable => return Ok(false),
                OrphanDirScan::Scanned {
                    blocked: disk_blocked,
                    dirs,
                    committed_files,
                } => {
                    blocked.extend(disk_blocked);
                    per_disk.push((i, dirs, committed_files));
                }
                OrphanDirScan::Missing => {}
            }
        }
        if !blocked.is_empty() {
            // Whatever is purgeable goes now; what blocks the rest will still
            // block it on the next empty listing, so do not rescan for a while.
            self.record_orphan_purge_backoff(backoff_key);
        }

        // Phase 2: remove only the files classified as committed residue in
        // unblocked data dirs, then remove unblocked directories
        // children-first. Every directory delete is non-recursive, so a
        // directory that concurrently gained an object fails with
        // DirectoryNotEmpty and is skipped — a racing PutObject is never
        // clobbered.
        let mut purged = false;
        for (i, dirs, committed_files) in per_disk {
            let Some(disk) = disks[i].as_ref() else { continue };
            let dirs = dirs.into_iter().filter(|dir| !blocked.contains(dir)).collect::<Vec<_>>();
            let committed_files = committed_files
                .into_iter()
                .filter(|file| {
                    file.rsplit_once(SLASH_SEPARATOR)
                        .is_some_and(|(data_dir, _)| !blocked.contains(data_dir))
                })
                .collect::<Vec<_>>();
            if dirs.is_empty() && committed_files.is_empty() {
                continue;
            }
            purged = true;
            Self::delete_purgeable_orphan_entries(disk, bucket, object, dirs, committed_files).await;
        }

        Ok(purged)
    }

    /// Orphan cleanup must not infer a complete scan from only the online
    /// subset of a set's disks.
    pub(crate) async fn orphan_purge_has_complete_disk_set(&self) -> bool {
        let disks = self.get_disks_internal().await;
        !disks.is_empty() && disks.iter().all(Option::is_some)
    }

    fn orphan_purge_in_backoff(&self, key: &str) -> bool {
        let backoff = self
            .orphan_purge_backoff
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        backoff
            .get(key)
            .is_some_and(|scanned_at| scanned_at.elapsed() < ORPHAN_PURGE_BACKOFF)
    }

    fn record_orphan_purge_backoff(&self, key: String) {
        let mut backoff = self
            .orphan_purge_backoff
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let now = Instant::now();
        backoff.retain(|_, scanned_at| now.duration_since(*scanned_at) < ORPHAN_PURGE_BACKOFF);
        if backoff.len() >= ORPHAN_PURGE_BACKOFF_MAX_ENTRIES
            && let Some(oldest) = backoff
                .iter()
                .min_by_key(|(_, scanned_at)| **scanned_at)
                .map(|(key, _)| key.clone())
        {
            backoff.remove(&oldest);
        }
        backoff.insert(key, now);
    }

    #[cfg(test)]
    pub(crate) fn clear_orphan_purge_backoff(&self) {
        self.orphan_purge_backoff
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clear();
    }

    /// Reclaim orphaned physical data directories under `bucket/object` that no
    /// live version in the object's `xl.meta` references any longer.
    ///
    /// Before #3510, an unversioned overwrite leaked one UUID-named data dir per
    /// PUT. The write path now cleans up going forward, but pre-existing strays
    /// stay on disk forever: `heal`'s dangling logic only removes *whole* objects
    /// whose data is missing, never surplus data dirs of an otherwise-healthy
    /// object. This closes that gap so the scanner/heal sweep can recover the
    /// leaked space automatically (issues #3231, #3191).
    ///
    /// Safety — fail closed:
    /// * The set of referenced data dirs is the UNION of `get_data_dirs()` across
    ///   every online disk's `xl.meta`, so a dir named by *any* replica is kept.
    /// * If a disk holds the object directory but its `xl.meta` is missing or
    ///   unparsable, leave its data to quorum-aware recovery and healing.
    /// * Any outstanding delete transaction defers all candidates to recovery.
    /// * UUID-shaped S3 prefixes are protected: only regular part files and native
    ///   sidecars qualify. The final mutation repeats this check and never recurses.
    ///
    /// Returns the number of stray data directories removed across the set. This
    /// is best-effort maintenance: individual delete failures are logged and
    /// skipped rather than propagated.
    pub(crate) async fn reclaim_orphan_data_dirs(&self, bucket: &str, object: &str) -> disk::error::Result<usize> {
        self.reclaim_orphan_data_dirs_inner(bucket, object, false).await
    }

    pub(crate) async fn dry_run_reclaim_orphan_data_dirs(&self, bucket: &str, object: &str) -> disk::error::Result<usize> {
        self.reclaim_orphan_data_dirs_inner(bucket, object, true).await
    }

    async fn reclaim_orphan_data_dirs_inner(&self, bucket: &str, object: &str, dry_run: bool) -> disk::error::Result<usize> {
        let disks = self.get_disks_internal().await;
        if disks.len() != self.set_drive_count || disks.iter().any(Option::is_none) {
            // An unavailable participant can still reference an apparent orphan.
            return Ok(0);
        }

        // Phase 1 (read-only): build the referenced-data-dir union and record the
        // physical UUID subdirectories present on each disk. Abort on any degraded
        // copy so a healable object is never stripped of a referenced data dir.
        let mut referenced: HashSet<Uuid> = HashSet::new();
        let mut per_disk_dirs: Vec<(usize, Vec<Uuid>)> = Vec::new();

        for (i, disk) in disks.iter().enumerate() {
            let Some(disk) = disk else { continue };

            let entries = match disk.list_dir("", bucket, object, 0).await {
                Ok(entries) => entries,
                // No object directory on this disk: nothing to reclaim here.
                Err(DiskError::FileNotFound | DiskError::VolumeNotFound) => continue,
                Err(err) => return Err(err),
            };

            // Collect the UUID-named subdirectories: these are the physical data
            // dirs. Non-directory entries (xl.meta) and non-UUID names are ignored.
            let mut physical = Vec::new();
            for entry in &entries {
                let Some(name) = entry.strip_suffix(SLASH_SEPARATOR) else { continue };
                if let Ok(uuid) = Uuid::parse_str(name)
                    && !uuid.is_nil()
                {
                    physical.push(uuid);
                }
            }

            // Read and parse this replica's metadata. A directory that carries data
            // dirs but no readable xl.meta is degraded — fail closed.
            let meta_path = path_join_buf(&[object, STORAGE_FORMAT_FILE]);
            let buf = match disk.read_metadata(bucket, &meta_path).await {
                Ok(buf) => buf,
                Err(DiskError::FileNotFound | DiskError::FileVersionNotFound) => {
                    if physical.is_empty() {
                        // Bare directory with no data dirs and no metadata: leave it
                        // to the orphan-dir / dangling-object heal paths.
                        continue;
                    }
                    warn!(
                        target: "rustfs_ecstore::set_disk",
                        bucket, object,
                        "reclaim_orphan_data_dirs: aborting, data dirs present without xl.meta on a disk"
                    );
                    return Ok(0);
                }
                Err(err) => return Err(err),
            };

            let meta = match FileMeta::load(&buf) {
                Ok(meta) => meta,
                Err(err) => {
                    warn!(
                        target: "rustfs_ecstore::set_disk",
                        bucket, object, error = %err,
                        "reclaim_orphan_data_dirs: aborting, unparsable xl.meta on a disk"
                    );
                    return Ok(0);
                }
            };

            match meta.get_data_dirs() {
                Ok(dirs) => referenced.extend(dirs.into_iter().flatten().filter(|d| !d.is_nil())),
                Err(err) => {
                    warn!(
                        target: "rustfs_ecstore::set_disk",
                        bucket, object, error = %err,
                        "reclaim_orphan_data_dirs: aborting, could not decode data dirs from xl.meta"
                    );
                    return Ok(0);
                }
            }

            if !physical.is_empty() {
                per_disk_dirs.push((i, physical));
            }
        }

        if !per_disk_dirs
            .iter()
            .any(|(_, dirs)| dirs.iter().any(|dir| !referenced.contains(dir)))
        {
            return Ok(0);
        }
        // A neighboring journal can still need an unreferenced payload for
        // rollback. Objects whose physical dirs are all referenced pay no
        // recovery-discovery overhead.
        for disk in disks.iter().flatten() {
            match disk.has_delete_transaction_evidence(bucket, object).await {
                Ok(false) => {}
                _ => return Ok(0),
            }
        }

        // Phase 2: classify candidates consistently for dry-run and reclamation.
        let mut removed = 0usize;
        for (i, physical) in per_disk_dirs {
            let Some(disk) = disks[i].as_ref() else { continue };
            for dir in physical {
                if referenced.contains(&dir) {
                    continue;
                }
                let stray = format!("{object}/{dir}");
                if !disk.is_plain_orphan_data_dir(bucket, &stray).await.unwrap_or(false) {
                    continue;
                }
                if dry_run {
                    removed += 1;
                    debug!(
                        target: "rustfs_ecstore::set_disk",
                        event = "heal_abandoned_parts",
                        component = "ecstore",
                        subsystem = "heal",
                        state = "dry_run_matched",
                        result = "matched",
                        bucket, object, data_dir = %dir,
                        "Heal abandoned parts dry-run matched orphaned data directory"
                    );
                    continue;
                }
                match disk
                    .delete_data_dir(
                        bucket,
                        &stray,
                        DeleteOptions {
                            orphan_data_dir: true,
                            immediate: true,
                            ..Default::default()
                        },
                    )
                    .await
                {
                    Ok(DataDirDeleteStatus::Deleted) => {
                        removed += 1;
                        info!(
                            target: "rustfs_ecstore::set_disk",
                            bucket, object, data_dir = %dir,
                            "reclaim_orphan_data_dirs: removed orphaned data directory"
                        );
                    }
                    Ok(DataDirDeleteStatus::Deferred)
                    | Err(DiskError::FileNotFound | DiskError::VolumeNotFound | DiskError::DiskOngoingReq) => {}
                    Err(err) => {
                        warn!(
                            target: "rustfs_ecstore::set_disk",
                            bucket, object, data_dir = %dir, error = %err,
                            "reclaim_orphan_data_dirs: failed to remove orphaned data directory"
                        );
                    }
                }
            }
        }

        Ok(removed)
    }

    fn write_precondition_lookup_error(
        error: StorageError,
        http_preconditions: &HTTPPreconditions,
        bucket: &str,
        object: &str,
    ) -> Option<StorageError> {
        match error {
            StorageError::VersionNotFound(_, _, _) | StorageError::ObjectNotFound(_, _) => {
                if http_preconditions.if_match_value().is_some() {
                    Some(StorageError::ObjectNotFound(bucket.to_string(), object.to_string()))
                } else {
                    None
                }
            }
            error => Some(error),
        }
    }

    pub(crate) fn evaluate_write_precondition(
        oi: Result<impl std::borrow::Borrow<ObjectInfo>>,
        http_preconditions: &HTTPPreconditions,
        bucket: &str,
        object: &str,
        opts: &ObjectOptions,
    ) -> Option<StorageError> {
        match oi {
            Ok(oi) => {
                let oi = oi.borrow();
                // Ordinary writes may proceed past a top-level delete marker;
                // data movement and guarded internal writes must preserve it.
                if oi.delete_marker {
                    if opts.data_movement || opts.preserve_delete_marker {
                        return Some(StorageError::PreconditionFailed);
                    }
                    return Self::write_precondition_lookup_error(
                        StorageError::ObjectNotFound(bucket.to_string(), object.to_string()),
                        http_preconditions,
                        bucket,
                        object,
                    );
                }
                if should_prevent_write(oi, http_preconditions.if_none_match_value(), http_preconditions.if_match_value())
                    && !crate::data_movement::can_replace_stale_data_movement_target(oi, opts)
                {
                    return Some(StorageError::PreconditionFailed);
                }
            }

            Err(error) => {
                return Self::write_precondition_lookup_error(error, http_preconditions, bucket, object);
            }
        }

        None
    }

    pub(in crate::set_disk) async fn check_write_precondition(
        &self,
        bucket: &str,
        object: &str,
        opts: &ObjectOptions,
    ) -> Option<StorageError> {
        let mut lookup_opts = opts.clone();

        let http_preconditions = lookup_opts.http_preconditions?;
        lookup_opts.http_preconditions = None;

        // Never claim a lock here, to avoid deadlock
        // - If no_lock is false, we must have obtained the lock out side of this function
        // - If no_lock is true, we should not obtain locks
        lookup_opts.no_lock = true;
        let oi = if let Some(store) = opts.decommission_capacity_admission.as_ref().filter(|store| {
            !store.single_pool()
                && !crate::bucket::utils::is_meta_bucketname(bucket)
                && !opts.data_movement
                && !opts.replication_request
                && !opts.no_lock
                && !opts.skip_decommissioned
                && !opts.skip_rebalancing
        }) {
            lookup_opts.metadata_cache_safe = false;
            lookup_opts.metadata_cache_fence_proof = None;
            lookup_opts.suppress_read_repair = true;
            let lookup = store.get_latest_object_info_for_conditional_write(bucket, object, &lookup_opts);
            #[cfg(feature = "diagnostic-read-version-caller")]
            let lookup = crate::cluster::rpc::runtime_sources::with_read_version_entry(
                rustfs_io_metrics::internode_metrics::ReadVersionEntrySource::WritePreconditionRead,
                async {
                    crate::cluster::rpc::runtime_sources::observe_read_version_context_boundary(
                        rustfs_io_metrics::internode_metrics::ReadVersionContextBoundary::WritePreconditionLookup,
                    );
                    lookup.await
                },
            );
            lookup.await.and_then(|(info, _)| {
                lookup_opts.precondition_check(&info)?;
                Ok(info)
            })
        } else {
            let lookup = if http_preconditions.if_none_match_value() == Some("*")
                && http_preconditions.if_match_value().is_none()
                && !opts.versioned
                && !opts.version_suspended
                && opts.version_id.is_none()
                && !opts.data_movement
                && !opts.replication_request
                && !opts.restore_copyback
                && !opts.skip_decommissioned
                && !opts.skip_rebalancing
                && !crate::bucket::utils::is_meta_bucketname(bucket)
                && opts
                    .decommission_capacity_admission
                    .as_ref()
                    .is_none_or(|store| store.single_pool())
            {
                // Use the same decision for advisory reads and the locked commit.
                // Never take a second lock or trust an earlier metadata snapshot.
                lookup_opts.metadata_cache_safe = false;
                lookup_opts.metadata_cache_fence_proof = None;
                self.get_object_info_for_create_only(bucket, object, &lookup_opts)
            } else {
                self.get_object_info(bucket, object, &lookup_opts)
            };
            #[cfg(feature = "diagnostic-read-version-caller")]
            let lookup = crate::cluster::rpc::runtime_sources::with_read_version_entry(
                rustfs_io_metrics::internode_metrics::ReadVersionEntrySource::WritePreconditionRead,
                async {
                    crate::cluster::rpc::runtime_sources::observe_read_version_context_boundary(
                        rustfs_io_metrics::internode_metrics::ReadVersionContextBoundary::WritePreconditionLookup,
                    );
                    lookup.await
                },
            );
            lookup.await
        };
        Self::evaluate_write_precondition(oi, &http_preconditions, bucket, object, opts)
    }
}

/// Structured receipt for post-commit old-data-dir reclamation (backlog#898).
///
/// Every field is a *signal*; none of them can negate an already-ACKed write.
/// `commit_rename_data_dir` returns this by value (never a `Result`), so the two
/// call sites cannot `?`-propagate a 503 out of a successful commit.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(in crate::set_disk) struct OldDataDirCleanup {
    /// Number of disks a delete was actually issued to (`disks[i].is_some()`).
    pub attempted: usize,
    /// Number of attempted disks that returned `Ok` or a not-found variant
    /// (a missing dir == already reclaimed).
    pub reclaimed: usize,
    /// Number of attempted disks that retained the directory for an active
    /// snapshot lease and registered it for deletion after the final release.
    pub deferred: usize,
    /// Indices of attempted disks that failed with a non-ignored, non-not-found
    /// error (including task panic/cancel). This is the residue that actually
    /// leaks and drives the leak metric + heal enqueue.
    pub unreclaimed_disks: Vec<usize>,
    /// Parity-lens signal only: `reduce_write_quorum_errs` over the raw per-disk
    /// errors. It can be `true` while `unreclaimed_disks` is empty (e.g. many
    /// offline/`None` slots, which are ignored). Used for logging/metrics only —
    /// it never participates in any return decision.
    pub below_quorum: bool,
}

impl OldDataDirCleanup {
    /// Whether any attempted disk left a real, leaked residue.
    pub fn has_residue(&self) -> bool {
        !self.unreclaimed_disks.is_empty()
    }
}

/// not-found normalized to success (parity with MinIO `commitRenameDataDir`).
fn is_cleanup_not_found(e: &DiskError) -> bool {
    matches!(e, DiskError::FileNotFound | DiskError::VolumeNotFound | DiskError::PathNotFound)
}

/// Map a tokio join result into a reducible per-disk error.
///
/// A task panic/cancel is mapped to a **non-ignored** `DiskError::other`, never
/// normalized to `DiskNotFound`: a panic is not a "disk absent" condition and
/// must not be silently swallowed as an ignorable error (fixes the historical
/// `Unexpected`/`DiskNotFound` misclassification).
#[allow(dead_code, reason = "asserted by this file's tests (backlog#1823)")]
fn map_cleanup_join_result(joined: std::result::Result<Option<DiskError>, tokio::task::JoinError>) -> Option<DiskError> {
    match joined {
        Ok(res) => res,
        Err(join_err) => Some(DiskError::other(format!("old data dir cleanup task failed: {join_err}"))),
    }
}

/// Pure classification: reduce per-disk cleanup results into a receipt.
///
/// `errs[i] == None` means success; `attempted[i]` marks that `disks[i]` was a
/// real target (`Some`). Untargeted `None` slots still contribute to the
/// `below_quorum` parity lens (via their ignored placeholder error) but are
/// excluded from attempted/reclaimed/residue.
fn classify_old_data_dir_cleanup(
    errs: &[Option<DiskError>],
    attempted: impl ExactSizeIterator<Item = bool>,
    write_quorum: usize,
) -> OldDataDirCleanup {
    debug_assert_eq!(errs.len(), attempted.len());
    let mut successes = 0usize;
    let mut reclaimed = 0usize;
    let mut attempted_count = 0usize;
    let mut unreclaimed_disks = Vec::new();
    for (i, (err, was_attempted)) in errs.iter().zip(attempted).enumerate() {
        successes += usize::from(err.is_none());
        if !was_attempted {
            continue;
        }
        attempted_count += 1;
        match err {
            None => reclaimed += 1,
            Some(e) if is_cleanup_not_found(e) => reclaimed += 1,
            Some(_) => unreclaimed_disks.push(i),
        }
    }
    // With too few successes the reducer always returns an error. With
    // enough and at least half the votes, success wins even on a tie.
    let below_quorum = successes < write_quorum
        || (successes < errs.len() - successes && reduce_write_quorum_errs(errs, OBJECT_OP_IGNORED_ERRS, write_quorum).is_some());
    OldDataDirCleanup {
        attempted: attempted_count,
        reclaimed,
        deferred: 0,
        unreclaimed_disks,
        below_quorum,
    }
}

/// Decision derived purely from a cleanup receipt, kept separate from `&self`
/// so the policy is unit-testable (backlog#898 §6).
#[derive(Debug, Default, PartialEq, Eq)]
pub(in crate::set_disk) struct CleanupActions {
    pub warn: bool,
    pub emit_leak_metric: bool,
    pub enqueue_heal: bool,
}

/// Decide what to do about a cleanup receipt. Residue is the only trigger for
/// the leak metric and the heal enqueue; `below_quorum` only widens the warn.
fn old_data_dir_cleanup_actions(c: &OldDataDirCleanup) -> CleanupActions {
    CleanupActions {
        warn: c.has_residue() || c.below_quorum,
        emit_leak_metric: c.has_residue(),
        enqueue_heal: c.has_residue(),
    }
}

/// Test-only delete fault-injection seam for the old-data-dir cleanup path
/// (backlog#898 §5).
///
/// This entire module is `#[cfg(test)]`, so it never compiles into production.
/// Because the cleanup deletes run in spawned tasks (potentially on different
/// worker threads), the registry is a process-global keyed by object name; a
/// test scopes its injection to a unique object name via [`fail_cleanup_on`],
/// and the returned guard clears the registry on drop.
#[cfg(test)]
pub(in crate::set_disk) mod cleanup_fault_injection {
    use super::DiskError;
    use std::sync::{Mutex, OnceLock};

    #[derive(Default)]
    struct FaultState {
        object: Option<String>,
        fail_indices: Vec<usize>,
    }

    fn state() -> &'static Mutex<FaultState> {
        static STATE: OnceLock<Mutex<FaultState>> = OnceLock::new();
        STATE.get_or_init(|| Mutex::new(FaultState::default()))
    }

    /// Guard that clears the fault registry on drop.
    pub struct FaultGuard;

    impl Drop for FaultGuard {
        fn drop(&mut self) {
            if let Ok(mut s) = state().lock() {
                *s = FaultState::default();
            }
        }
    }

    /// Force old-data-dir cleanup deletes for `object` on the given disk indices
    /// to fail with a transient error, until the returned guard is dropped.
    #[must_use]
    pub fn fail_cleanup_on(object: &str, indices: &[usize]) -> FaultGuard {
        let mut s = state().lock().expect("cleanup fault registry poisoned");
        s.object = Some(object.to_string());
        s.fail_indices = indices.to_vec();
        FaultGuard
    }

    pub(super) fn injected_error(object: &str, disk_index: usize) -> Option<DiskError> {
        let s = state().lock().expect("cleanup fault registry poisoned");
        match &s.object {
            Some(target) if target == object && s.fail_indices.contains(&disk_index) => {
                Some(DiskError::other("injected old-data-dir cleanup failure (test-only)"))
            }
            _ => None,
        }
    }
}

/// Test-only rename fault-injection seam for the set-disk rename fan-out.
///
/// This entire module is `#[cfg(test)]`, so it never compiles into production.
/// The registry is keyed by object name, not bucket, because the disk
/// mutations happen in spawned fan-out tasks. A guard removes only its own
/// registration, so tests running in parallel with different object names do
/// not disturb each other's faults. Tests that share an object name can.
#[cfg(test)]
pub(crate) mod rename_fault_injection {
    use super::DiskError;
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::{Mutex, OnceLock};

    /// Failing disk indices per object, with the id of the guard that set them.
    type Faults = HashMap<String, (u64, Vec<usize>)>;

    fn state() -> &'static Mutex<Faults> {
        static STATE: OnceLock<Mutex<Faults>> = OnceLock::new();
        STATE.get_or_init(Mutex::default)
    }

    /// Guard that removes its object's fault on drop, unless a later guard
    /// replaced it.
    pub struct FaultGuard {
        object: String,
        id: u64,
    }

    impl Drop for FaultGuard {
        fn drop(&mut self) {
            if let Ok(mut faults) = state().lock()
                && faults.get(&self.object).is_some_and(|(id, _)| *id == self.id)
            {
                faults.remove(&self.object);
            }
        }
    }

    /// Force rename-data mutations for `object` on the given disk indices to
    /// fail with a transient error, until the returned guard is dropped.
    #[must_use]
    pub fn fail_rename_on(object: &str, indices: &[usize]) -> FaultGuard {
        static NEXT_ID: AtomicU64 = AtomicU64::new(0);
        let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
        state()
            .lock()
            .expect("rename fault registry poisoned")
            .insert(object.to_string(), (id, indices.to_vec()));
        FaultGuard {
            object: object.to_string(),
            id,
        }
    }

    pub(super) fn injected_error(object: &str, disk_index: usize) -> Option<DiskError> {
        let faults = state().lock().expect("rename fault registry poisoned");
        faults
            .get(object)
            .is_some_and(|(_, indices)| indices.contains(&disk_index))
            .then(|| DiskError::other("injected rename failure (test-only)"))
    }
}

#[cfg(test)]
pub(in crate::set_disk) mod rollback_fault_injection {
    use super::DiskError;
    use std::{
        collections::HashMap,
        sync::{Mutex, OnceLock},
    };

    #[derive(Clone, Copy, Debug)]
    pub(in crate::set_disk) enum Fault {
        Io,
        Panic,
        IoAfterRename,
        VolumeNotFoundAfterRename,
        PanicAfterRename,
        SlotOutcomePanic,
        CoordinatorPanic,
        RollbackCoordinatorPanic,
    }

    fn registry() -> &'static Mutex<HashMap<String, (usize, Fault)>> {
        static REGISTRY: OnceLock<Mutex<HashMap<String, (usize, Fault)>>> = OnceLock::new();
        REGISTRY.get_or_init(Mutex::default)
    }

    pub(in crate::set_disk) struct Guard(String);

    impl Drop for Guard {
        fn drop(&mut self) {
            if let Ok(mut registry) = registry().lock() {
                registry.remove(&self.0);
            }
        }
    }

    pub(in crate::set_disk) fn arm(object: &str, disk_index: usize, fault: Fault) -> Guard {
        registry()
            .lock()
            .expect("rollback registry should not poison")
            .insert(object.to_string(), (disk_index, fault));
        Guard(object.to_string())
    }

    pub(super) fn before_undo(object: &str, disk_index: usize) -> Result<(), DiskError> {
        let fault = registry()
            .lock()
            .expect("rollback registry should not poison")
            .get(object)
            .copied();
        match fault {
            Some((target, Fault::Io)) if target == disk_index => Err(DiskError::FaultyDisk),
            Some((target, Fault::Panic)) if target == disk_index => panic!("injected rollback panic"),
            _ => Ok(()),
        }
    }

    pub(super) fn after_rename(object: &str, disk_index: usize) -> Result<(), DiskError> {
        let fault = registry()
            .lock()
            .expect("rollback registry should not poison")
            .get(object)
            .copied();
        match fault {
            Some((target, Fault::IoAfterRename)) if target == disk_index => Err(DiskError::FaultyDisk),
            Some((target, Fault::VolumeNotFoundAfterRename)) if target == disk_index => Err(DiskError::VolumeNotFound),
            Some((target, Fault::PanicAfterRename)) if target == disk_index => panic!("injected panic after rename mutation"),
            _ => Ok(()),
        }
    }

    pub(super) fn after_fanout(object: &str) {
        let fault = registry()
            .lock()
            .expect("rollback registry should not poison")
            .get(object)
            .copied();
        if matches!(fault, Some((_, Fault::CoordinatorPanic))) {
            panic!("injected rename coordinator panic");
        }
    }

    pub(super) fn before_joined_slot_outcome(object: &str, disk_index: usize) {
        let fault = registry()
            .lock()
            .expect("rollback registry should not poison")
            .get(object)
            .copied();
        if matches!(fault, Some((target, Fault::SlotOutcomePanic)) if target == disk_index) {
            panic!("injected panic before delivering the rename slot outcome");
        }
    }

    pub(super) fn after_undo_dispatch(object: &str) {
        let fault = registry()
            .lock()
            .expect("rollback registry should not poison")
            .get(object)
            .copied();
        if matches!(fault, Some((_, Fault::RollbackCoordinatorPanic))) {
            panic!("injected rollback coordinator panic");
        }
    }
}

/// Test-only per-disk call counters for the metadata fan-out (backlog#1325,
/// serving the RPC-count assertions of #1309 / #1314 / #1315).
///
/// The metadata fan-out issues each per-disk `read_version` inside a
/// `tokio::spawn` task, so the increments happen on arbitrary runtime worker
/// threads. A thread-local `metrics::Recorder` (see `test_metrics.rs`) cannot
/// observe those spawned increments; this registry is a process-global keyed by
/// object name, so counts recorded inside spawned tasks are visible from the
/// test thread that installed the observing scope.
///
/// The whole module is `#[cfg(test)]`, so it never compiles into production.
/// Parallel tests stay isolated by observing distinct object names — an
/// unobserved object records nothing, keeping the registry bounded, and each
/// [`CallCounterScope`] clears only its own object's counts on drop.
#[cfg(test)]
pub(crate) mod disk_call_counters {
    use std::collections::{HashMap, HashSet};
    use std::sync::{Mutex, OnceLock};

    /// Kind label for the per-disk `read_version` metadata RPC.
    pub const KIND_READ_VERSION: &str = "read_version";
    pub const KIND_BATCH_READ_VERSION: &str = "batch_read_version";
    pub const KIND_METADATA_SLOWTAIL_FAULT: &str = "metadata_slowtail_fault";
    pub const KIND_INLINE_SHARD_OPEN: &str = "inline_shard_open";
    pub const KIND_DISK_SHARD_OPEN: &str = "disk_shard_open";
    pub const KIND_PROOF_STREAM_OPEN: &str = "proof_stream_open";
    /// Body verification, direct shard assembly, and erasure decoder entry points.
    pub const KIND_BODY_DECODE: &str = "body_decode";

    /// Registry key: (object, kind, disk_index).
    type CountKey = (String, String, usize);

    #[cfg(feature = "diagnostic-read-version-caller")]
    type ReadVersionContext = (
        Option<&'static str>,
        Option<rustfs_io_metrics::internode_metrics::ReadVersionRequestCaller>,
    );

    #[derive(Default)]
    struct Registry {
        /// Object names with an active observing scope. Only these accumulate,
        /// so unrelated concurrent tests never inflate one another's counts.
        observed: HashSet<String>,
        /// (object, kind, disk_index) -> call count.
        counts: HashMap<CountKey, u64>,
        #[cfg(feature = "diagnostic-read-version-caller")]
        read_version_contexts: HashMap<(String, usize), Vec<ReadVersionContext>>,
    }

    fn registry() -> &'static Mutex<Registry> {
        static REG: OnceLock<Mutex<Registry>> = OnceLock::new();
        REG.get_or_init(|| Mutex::new(Registry::default()))
    }

    /// Record one call of `kind` against `object`'s `disk_index`. A no-op unless
    /// an observing scope for `object` is currently installed.
    pub(in crate::set_disk) fn record(object: &str, kind: &str, disk_index: usize) {
        let mut reg = registry().lock().expect("disk call-counter registry poisoned");
        if !reg.observed.contains(object) {
            return;
        }
        *reg.counts
            .entry((object.to_string(), kind.to_string(), disk_index))
            .or_insert(0) += 1;
        #[cfg(feature = "diagnostic-read-version-caller")]
        if kind == KIND_READ_VERSION {
            let context = (
                rustfs_io_metrics::s3_http_metrics::current_s3_http_operation_name(),
                crate::cluster::rpc::runtime_sources::current_read_version_request_caller(),
            );
            reg.read_version_contexts
                .entry((object.to_string(), disk_index))
                .or_default()
                .push(context);
        }
    }

    /// Matches shard paths to the observed object's namespace path. This also
    /// records deferred opens running in spawned decoder tasks.
    pub(crate) fn record_shard_open(path: &str, inline: bool) {
        let mut reg = registry().lock().expect("disk call-counter registry poisoned");
        let objects: Vec<_> = reg
            .observed
            .iter()
            .filter(|object| {
                path == object.as_str() || path.strip_prefix(object.as_str()).is_some_and(|rest| rest.starts_with('/'))
            })
            .cloned()
            .collect();
        let kind = if inline {
            KIND_INLINE_SHARD_OPEN
        } else {
            KIND_DISK_SHARD_OPEN
        };
        for object in objects {
            *reg.counts.entry((object, kind.to_owned(), 0)).or_insert(0) += 1;
        }
    }

    pub(crate) fn record_proof_stream_open(path: &str, replica: usize) {
        record(path, KIND_PROOF_STREAM_OPEN, replica);
    }

    /// RAII scope that observes call counts for a single `object`. Counts recorded
    /// while the scope is alive — including those recorded inside spawned tasks —
    /// are queryable; the scope clears its own counts on drop.
    #[must_use]
    pub struct CallCounterScope {
        object: String,
    }

    /// Begin observing per-disk call counts for `object`.
    pub fn observe(object: &str) -> CallCounterScope {
        let mut reg = registry().lock().expect("disk call-counter registry poisoned");
        reg.observed.insert(object.to_string());
        CallCounterScope {
            object: object.to_string(),
        }
    }

    impl CallCounterScope {
        #[cfg(feature = "diagnostic-read-version-caller")]
        pub fn read_version_contexts_for_disk(&self, disk_index: usize) -> Vec<ReadVersionContext> {
            let reg = registry().lock().expect("disk call-counter registry poisoned");
            reg.read_version_contexts
                .get(&(self.object.clone(), disk_index))
                .cloned()
                .unwrap_or_default()
        }

        /// Total number of `kind` calls across all disks for the observed object.
        pub fn total(&self, kind: &str) -> u64 {
            let reg = registry().lock().expect("disk call-counter registry poisoned");
            reg.counts
                .iter()
                .filter(|((obj, k, _), _)| obj == &self.object && k == kind)
                .map(|(_, count)| *count)
                .sum()
        }

        /// Number of `kind` calls recorded against a specific `disk_index`.
        pub fn for_disk(&self, kind: &str, disk_index: usize) -> u64 {
            let reg = registry().lock().expect("disk call-counter registry poisoned");
            reg.counts
                .get(&(self.object.clone(), kind.to_string(), disk_index))
                .copied()
                .unwrap_or(0)
        }
    }

    impl Drop for CallCounterScope {
        fn drop(&mut self) {
            let mut reg = registry().lock().expect("disk call-counter registry poisoned");
            reg.observed.remove(&self.object);
            reg.counts.retain(|(obj, _, _), _| obj != &self.object);
            #[cfg(feature = "diagnostic-read-version-caller")]
            reg.read_version_contexts.retain(|(obj, _), _| obj != &self.object);
        }
    }
}

/// Fan-out phase labels for the rename/commit barrier seam (backlog#1325).
///
/// These are referenced from the production fan-out call sites (as inert string
/// literals passed to a no-op seam), so — unlike the `#[cfg(test)]` barrier
/// registry itself — they are defined unconditionally. In production builds the
/// seam ignores them entirely.
pub(in crate::set_disk) mod rename_fanout_barrier_phase {
    /// The per-disk `rename_data` phase of the write-commit fan-out.
    pub const RENAME: &str = "rename";
    /// The per-disk old-data-dir cleanup phase of the commit fan-out.
    #[cfg(test)]
    pub const CLEANUP: &str = "cleanup";
    pub const ROLLBACK: &str = "rollback";
    /// The per-disk `read_version` phase of metadata read fan-out.
    #[allow(dead_code, reason = "asserted by this file's tests (backlog#1823)")]
    pub const READ_VERSION: &str = "read_version";
}

/// Test-only awaitable pause barrier + background-task introspection for the
/// rename/commit fan-out (backlog#1325, the second facility block after the
/// per-disk call counters). Serves the barrier-style white-box acceptances of
/// #1312 (commit fencing: "abort at the first-disk rename barrier, assert the
/// coordinator still holds the lock, assert no background disk write remains
/// after release"), #1319, and #1313.
///
/// Two independent, object-keyed mechanisms share one process-global registry:
///
/// 1. **Awaitable pause barrier.** A test [`arm`]s a barrier for `(object,
///    disk_index, phase)`. The matching spawned fan-out task blocks at its
///    [`checkpoint`] until the test releases it. The test awaits the pause via
///    [`BarrierHandle::wait_until_paused`] (a deterministic `Notify` handshake —
///    no sleeps) and resumes it via [`BarrierHandle::release`]. Different disks
///    and phases may be armed together for the same object.
///
/// 2. **Background-task introspection.** A test [`observe_tasks`] for `object`;
///    each instrumented fan-out task then holds a [`TaskGuard`] for its whole
///    body, so [`TaskTrackerScope::running`] reports how many rename/cleanup
///    background disk tasks are still in flight. This is the concrete "is there
///    still a background disk write?" signal #1312 asserts after a lock release.
///
/// Both are keyed by object and only accumulate for armed/observed objects, so
/// concurrent tests using distinct object names stay fully isolated. The whole
/// module is `#[cfg(test)]` and never compiles into production; the fan-out call
/// sites reach it only through the `#[cfg(not(test))]` no-op seams on `SetDisks`.
///
/// Scope of this block (white-box, in-process only): coordinator lock-holding is
/// asserted by the test at the store/coordinator layer via the guard it already
/// holds — `io_primitives` has no handle to that namespace lock, and fabricating
/// a lock-state registry here would be a look-alike rather than the real lock.
/// Cross-process/black-box fault injection (toxiproxy, blackhole peers, 2-pool)
/// is a later cluster-harness block, not this one.
#[cfg(test)]
pub(crate) mod rename_fanout_barrier {
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex, OnceLock};
    use tokio::sync::Notify;

    #[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
    pub enum Phase {
        Rename,
        Cleanup,
        Rollback,
        ReadVersion,
        MetadataSlowtailFault,
        NonInlineHedgeTimer,
        LateMetadataRefresh,
        EarlyAckTailGrace,
    }

    impl From<&'static str> for Phase {
        fn from(label: &'static str) -> Self {
            match label {
                super::rename_fanout_barrier_phase::RENAME => Self::Rename,
                super::rename_fanout_barrier_phase::CLEANUP => Self::Cleanup,
                super::rename_fanout_barrier_phase::ROLLBACK => Self::Rollback,
                super::rename_fanout_barrier_phase::READ_VERSION => Self::ReadVersion,
                "metadata_slowtail_fault" => Self::MetadataSlowtailFault,
                "non_inline_hedge_timer" => Self::NonInlineHedgeTimer,
                "late_metadata_refresh" => Self::LateMetadataRefresh,
                "early_ack_tail_grace" => Self::EarlyAckTailGrace,
                _ => panic!("unknown commit fault phase: {label}"),
            }
        }
    }

    pub const PHASE_RENAME: Phase = Phase::Rename;
    pub const PHASE_CLEANUP: Phase = Phase::Cleanup;
    pub const PHASE_ROLLBACK: Phase = Phase::Rollback;
    pub const PHASE_READ_VERSION: Phase = Phase::ReadVersion;
    pub const PHASE_METADATA_SLOWTAIL_FAULT: Phase = Phase::MetadataSlowtailFault;

    /// Object-scoped hedge timer checkpoint; slot zero identifies the timer, not a disk.
    pub const PHASE_NON_INLINE_HEDGE_TIMER: Phase = Phase::NonInlineHedgeTimer;

    /// Object-scoped retry boundary; slot zero identifies the refresh, not a disk.
    pub const PHASE_LATE_METADATA_REFRESH: Phase = Phase::LateMetadataRefresh;

    /// Slot zero identifies the object's early ACK grace timer.
    pub const PHASE_EARLY_ACK_TAIL_GRACE: Phase = Phase::EarlyAckTailGrace;

    /// One armed barrier: the fan-out task matching `(disk_index, phase)` pauses.
    struct Armed {
        /// Signalled (task -> test) when the target task reaches the checkpoint.
        arrived: Arc<Notify>,
        /// Signalled (test -> task) to release the paused task.
        release: Arc<Notify>,
        /// Set once the target task is parked at the checkpoint.
        paused: Arc<AtomicBool>,
    }

    #[derive(Default)]
    struct Registry {
        /// Independently armed checkpoints for an object's fault schedule.
        armed: HashMap<(String, usize, Phase), Armed>,
        /// object -> live in-flight fan-out task count, only for observed objects.
        observed: HashMap<String, Arc<AtomicUsize>>,
    }

    fn registry() -> &'static Mutex<Registry> {
        static REG: OnceLock<Mutex<Registry>> = OnceLock::new();
        REG.get_or_init(|| Mutex::new(Registry::default()))
    }

    fn lock() -> std::sync::MutexGuard<'static, Registry> {
        registry().lock().expect("rename fan-out barrier registry poisoned")
    }

    /// RAII handle for one armed barrier. Dropping it disarms the barrier and
    /// releases any still-parked task, so a panicking or forgetful test can never
    /// leave a spawned fan-out task wedged.
    #[must_use]
    pub struct BarrierHandle {
        key: (String, usize, Phase),
        arrived: Arc<Notify>,
        release: Arc<Notify>,
        paused: Arc<AtomicBool>,
    }

    /// Arm a barrier: the fan-out task for `object` at `(disk_index, phase)` will
    /// pause at its checkpoint until the returned handle is released or dropped.
    pub fn arm(object: &str, disk_index: usize, phase: Phase) -> BarrierHandle {
        let arrived = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let paused = Arc::new(AtomicBool::new(false));
        let key = (object.to_string(), disk_index, phase);
        let mut reg = lock();
        if reg.armed.contains_key(&key) {
            drop(reg);
            panic!("commit fault checkpoint already armed: {key:?}");
        }
        reg.armed.insert(
            key.clone(),
            Armed {
                arrived: arrived.clone(),
                release: release.clone(),
                paused: paused.clone(),
            },
        );
        BarrierHandle {
            key,
            arrived,
            release,
            paused,
        }
    }

    impl BarrierHandle {
        /// Await until the armed fan-out task has parked at the checkpoint. Uses a
        /// stored-permit `Notify`, so this is race-free regardless of whether the
        /// task reaches the checkpoint before or after this call — no sleeps.
        pub async fn wait_until_paused(&self) {
            if self.paused.load(Ordering::SeqCst) {
                return;
            }
            self.arrived.notified().await;
        }

        /// Bound a fixture handshake and identify the unreached checkpoint.
        pub async fn wait_until_paused_before(&self, deadline: tokio::time::Instant) {
            tokio::time::timeout_at(deadline, self.wait_until_paused())
                .await
                .unwrap_or_else(|_| panic!("commit fault checkpoint not reached before deadline: {:?}", self.key));
        }

        /// Whether the target task is currently parked at the checkpoint.
        pub fn is_paused(&self) -> bool {
            self.paused.load(Ordering::SeqCst)
        }

        /// Release the parked task so the fan-out can proceed.
        pub fn release(&self) {
            self.release.notify_one();
        }
    }

    impl Drop for BarrierHandle {
        fn drop(&mut self) {
            // Unblock any task still parked at the checkpoint before disarming, so
            // a dropped handle can never wedge a spawned fan-out task.
            self.release.notify_one();
            let mut reg = lock();
            if reg
                .armed
                .get(&self.key)
                .is_some_and(|armed| Arc::ptr_eq(&armed.release, &self.release))
            {
                reg.armed.remove(&self.key);
            }
        }
    }

    /// Seam entry point invoked from inside each spawned fan-out task. A no-op
    /// unless a barrier is armed for exactly this `(object, disk_index, phase)`.
    /// The registry mutex is released before awaiting, so it is never held across
    /// the pause.
    pub(in crate::set_disk) async fn checkpoint(object: &str, disk_index: usize, phase: impl Into<Phase>) {
        let key = (object.to_string(), disk_index, phase.into());
        let hooks = {
            let reg = lock();
            reg.armed
                .get(&key)
                .map(|a| (a.arrived.clone(), a.release.clone(), a.paused.clone()))
        };
        if let Some((arrived, release, paused)) = hooks {
            paused.store(true, Ordering::SeqCst);
            arrived.notify_one();
            release.notified().await;
        }
    }

    pub(in crate::set_disk) async fn wait_for_armed_rename_before_early_ack(object: &str) {
        loop {
            let (any_armed, any_unpaused) = {
                let reg = lock();
                let mut any_armed = false;
                let mut any_unpaused = false;
                for ((obj, _, phase), armed) in &reg.armed {
                    if obj == object && *phase == Phase::Rename {
                        any_armed = true;
                        if !armed.paused.load(Ordering::SeqCst) {
                            any_unpaused = true;
                            break;
                        }
                    }
                }
                (any_armed, any_unpaused)
            };
            if !any_armed {
                return;
            }
            if !any_unpaused {
                tokio::task::yield_now().await;
                return;
            }
            tokio::task::yield_now().await;
        }
    }

    /// RAII scope that observes in-flight fan-out task counts for a single
    /// `object`. Counts accrue only while the scope is alive; it clears its own
    /// entry on drop.
    #[must_use]
    pub struct TaskTrackerScope {
        object: String,
    }

    /// Begin observing in-flight rename/cleanup fan-out task counts for `object`.
    pub fn observe_tasks(object: &str) -> TaskTrackerScope {
        lock()
            .observed
            .entry(object.to_string())
            .or_insert_with(|| Arc::new(AtomicUsize::new(0)));
        TaskTrackerScope {
            object: object.to_string(),
        }
    }

    impl TaskTrackerScope {
        /// Number of instrumented fan-out tasks for the observed object that are
        /// currently in flight (task body entered, guard not yet dropped).
        pub fn running(&self) -> usize {
            lock()
                .observed
                .get(&self.object)
                .map(|c| c.load(Ordering::SeqCst))
                .unwrap_or(0)
        }
    }

    impl Drop for TaskTrackerScope {
        fn drop(&mut self) {
            lock().observed.remove(&self.object);
        }
    }

    /// RAII guard held for the lifetime of one spawned fan-out task. Increments
    /// the observed counter on creation (if the object is observed) and decrements
    /// it on drop. Holding the `Arc` keeps the decrement sound even if the scope
    /// is dropped while a task is still draining.
    #[must_use]
    pub struct TaskGuard {
        counter: Option<Arc<AtomicUsize>>,
    }

    /// Create a task guard for `object`. A no-op guard unless `object` is observed.
    pub(in crate::set_disk) fn task_guard(object: &str) -> TaskGuard {
        let counter = lock().observed.get(object).cloned();
        if let Some(c) = &counter {
            c.fetch_add(1, Ordering::SeqCst);
        }
        TaskGuard { counter }
    }

    impl Drop for TaskGuard {
        fn drop(&mut self) {
            if let Some(c) = &self.counter {
                c.fetch_sub(1, Ordering::SeqCst);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn failed_overwrite_receipts_exclude_indeterminate_quorum_and_incomplete_inventory() {
        use super::{
            DiskError,
            RenameDispatchState::{MayHavePublished, NotDispatched, RejectedBeforePublication},
            rename_provably_below_quorum,
        };
        let errors = [
            None,
            None,
            Some(DiskError::Timeout),
            Some(DiskError::Timeout),
            Some(DiskError::DiskNotFound),
            Some(DiskError::DiskNotFound),
        ];
        let mut dispatch = [
            MayHavePublished,
            MayHavePublished,
            MayHavePublished,
            MayHavePublished,
            NotDispatched,
            RejectedBeforePublication,
        ];
        assert!(!rename_provably_below_quorum(6, &errors, &dispatch, 4));
        dispatch[3] = RejectedBeforePublication;
        assert!(rename_provably_below_quorum(6, &errors, &dispatch, 4));
        assert!(!rename_provably_below_quorum(6, &errors[..5], &dispatch, 4));
        assert!(!rename_provably_below_quorum(6, &errors, &dispatch[..5], 4));
    }

    use crate::disk::error::HEAL_DANGLING_DELETE_GRACE_MESSAGE;
    use crate::disk::local::{DurabilityMode, durability_mode_override};

    use super::*;
    use std::io::Cursor;
    use tempfile::TempDir;
    use tokio::io::AsyncReadExt;

    #[test]
    fn slow_unary_rename_trace_measures_before_disk_and_disk_call() {
        let trace = SlowUnaryRenameTrace {
            fanout_id: Uuid::nil(),
            started_at: Instant::now(),
            trace_id: None,
        };
        let ms = Duration::from_millis;
        let start = trace.started_at;
        assert_eq!(trace.slow_durations(start + ms(30), start + ms(49)), None);
        assert_eq!(trace.slow_durations(start + ms(45), start + ms(50)), Some((ms(45), ms(5))));
        assert_eq!(trace.slow_durations(start + ms(5), start + ms(180)), Some((ms(5), ms(175))));
    }

    #[tokio::test]
    async fn slow_unary_rename_trace_emits_only_diagnostic_fields() {
        let (dir, disk) = read_multiple_test_disk("private-test-bucket", &[]).await;
        let output = tempfile::NamedTempFile::new().expect("trace output file");
        let subscriber = tracing_subscriber::fmt()
            .json()
            .with_max_level(tracing::Level::TRACE)
            .with_writer(output.reopen().expect("open trace writer"))
            .finish();
        let trace = SlowUnaryRenameTrace {
            fanout_id: Uuid::nil(),
            started_at: Instant::now(),
            trace_id: Some("01020304050607080910111213141516".to_owned()),
        };
        let start = trace.started_at;
        let ms = Duration::from_millis;
        tracing::subscriber::with_default(subscriber, || {
            tracing::info_span!("private_context", object = "private-test-object").in_scope(|| {
                trace.record(&disk, 3, start + ms(30), start + ms(49), true);
                trace.record(&disk, 3, start + ms(45), start + ms(50), false);
            });
        });
        let text = std::fs::read_to_string(output.path()).expect("UTF-8 trace");
        assert_eq!(text.lines().count(), 1);
        assert!(!text.contains(dir.path().to_str().expect("test disk path")));
        assert!(!text.contains("private-test"));
        let event: serde_json::Value = serde_json::from_str(&text).expect("JSON slow-slot event");
        assert_eq!(
            event["fields"],
            serde_json::json!({
                "event": EVENT_SET_DISK_RENAME_SLOT_SLOW,
                "component": LOG_COMPONENT_ECSTORE,
                "subsystem": LOG_SUBSYSTEM_SET_DISK,
                "result": "error",
                "fanout_id": Uuid::nil().to_string(),
                "trace_id": "01020304050607080910111213141516",
                "fanout_slot": 3,
                "pool_index": disk.endpoint().pool_idx,
                "set_index": disk.endpoint().set_idx,
                "disk_index": disk.endpoint().disk_idx,
                "location": "local",
                "before_disk_call_us": 45_000,
                "disk_call_us": 5_000,
                "message": "Slow unary rename slot",
            })
        );
    }

    #[tokio::test]
    async fn slow_unary_rename_trace_excludes_already_observed_batch_fallback() {
        let (_dir, disk) = read_multiple_test_disk("rename-trace-target", &[]).await;
        let started_at = Instant::now() - Duration::from_millis(75);
        let paths = Arc::new(RenameSlotPaths {
            slow_unary_trace: Some(Box::new(SlowUnaryRenameTrace {
                fanout_id: Uuid::nil(),
                started_at,
                trace_id: None,
            })),
            ..RenameSlotPaths::new(RUSTFS_META_TMP_BUCKET, "missing", "rename-trace-target", "fallback")
        });
        let admitted = SetDisks::prepare_and_admit_rename_slot(RenameSlotContext {
            slot: 0,
            disk: Some(disk),
            file_infos: Arc::new(vec![metadata_test_fileinfo("fallback")]),
            scanner_token: None,
            namespace_owner: None,
            publication_scope: None,
            paths,
            successful_completion_rank: None,
            write_quorum: 1,
            dispatch_deadline: None,
        })
        .await
        .expect("prepare a fallback slot");
        let mut observation = RenameSlotObservation::start(&admitted.prepared).expect("observe fallback");
        observation.started_at = Some(started_at);
        let output = tempfile::NamedTempFile::new().expect("trace output file");
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::TRACE)
            .with_writer(output.reopen().expect("open trace writer"))
            .finish();
        let subscriber = tracing::subscriber::set_default(subscriber);
        let mut dispatch_state = RenameDispatchState::NotDispatched;
        let _ = SetDisks::execute_prepared_unary_slot(admitted, &mut dispatch_state, Some(observation)).await;
        drop(subscriber);
        assert!(!matches!(dispatch_state, RenameDispatchState::NotDispatched));
        let output = std::fs::read_to_string(output.path()).expect("trace output");
        assert!(!output.contains(EVENT_SET_DISK_RENAME_SLOT_SLOW));
    }

    #[tokio::test]
    async fn completed_rename_disk_snapshot_reuses_unique_ownership_and_copies_shared_ownership() {
        let (_dir, disk) = read_multiple_test_disk("rename-disk-snapshot", &[]).await;
        let errs = [None, None, Some(DiskError::Unexpected)];
        let original = vec![Some(disk.clone()), None, Some(disk.clone())];
        let expected = SetDisks::eval_disks(&original, &errs);
        let unique = Arc::new(original.clone());
        let allocation = unique.as_ptr();
        let online = SetDisks::reuse_completed_rename_disks(unique, &errs);
        assert_eq!(online.as_ptr(), allocation, "the unique Vec allocation must survive");
        assert!(Arc::ptr_eq(
            online[0].as_ref().expect("original successful disk"),
            expected[0].as_ref().expect("expected successful disk"),
        ));
        assert!(online[1].is_none() && online[2].is_none(), "absent and failed slots stay in place");

        let shared = Arc::new(original);
        let online = SetDisks::reuse_completed_rename_disks(Arc::clone(&shared), &errs);
        assert_ne!(online.as_ptr(), shared.as_ptr());
        assert!(Arc::ptr_eq(online[0].as_ref().expect("copied successful disk"), &disk));
        assert!(online[1].is_none() && online[2].is_none());
        assert!(Arc::ptr_eq(shared[2].as_ref().expect("shared snapshot is intact"), &disk));
        assert!(SetDisks::reuse_completed_rename_disks(Arc::new(vec![Some(disk)]), &errs).is_empty());
    }

    #[tokio::test]
    async fn rename_fanout_reports_absent_slots_without_spawning_tasks() {
        let args = RenameOutcomeProducerArgs {
            disks: Arc::new(vec![None; 4]),
            file_infos: Arc::new(Vec::new()),
            fence_tokens: None,
            paths: Arc::new(RenameSlotPaths::new("src-bucket", "src", "dst-bucket", "dst")),
            namespace_owner: None,
            publication_scope: None,
            write_quorum: 3,
            allow_batch: true,
            dispatch_deadline: None,
        };
        let RenameOutcomeProducers { mut outcomes, tasks } =
            SetDisks::spawn_rename_outcome_producers(args, RenameFanoutPlan::default());
        assert!(tasks.is_empty());
        for slot in 0..4 {
            let outcome = outcomes.recv().await.expect("one outcome per slot");
            assert_eq!(outcome.slot, slot);
            assert!(matches!(outcome.dispatch_state, RenameDispatchState::NotDispatched));
            assert!(matches!(outcome.completion, Ok(Err(DiskError::DiskNotFound))));
        }
        assert!(outcomes.recv().await.is_none());
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn rename_fanout_falls_back_once_per_slot_when_old_peer_rejects_batch() {
        use crate::cluster::rpc::remote_disk::RenameBatchFallbackPeer;

        crate::runtime::sources::ensure_test_rpc_secret();
        let peer = RenameBatchFallbackPeer::spawn().await;

        temp_env::async_with_vars([("RUSTFS_EXPERIMENTAL_RENAME_STREAM_BATCH", Some("true"))], async {
            let mut disks = Vec::new();
            for slot in 0..4 {
                let mut endpoint =
                    Endpoint::try_from(format!("{}/data/rustfs{slot}", peer.addr()).as_str()).expect("rename fallback endpoint");
                endpoint.is_local = false;
                disks.push(Some(
                    new_disk(
                        &endpoint,
                        &DiskOption {
                            cleanup: false,
                            health_check: false,
                        },
                    )
                    .await
                    .expect("rename fallback remote disk"),
                ));
            }
            assert_eq!(peer.available_permits(), rustfs_protos::INTERNODE_CONTROL_RPC_CONCURRENCY_LIMIT);

            let expected_disks = disks
                .iter()
                .flatten()
                .map(|disk| disk.endpoint().to_string())
                .collect::<Vec<_>>();
            let mut expected_batches = Vec::new();
            let mut expected_unary = Vec::new();
            for (object, probe) in [("cold", true), ("warm", false), ("after-reconnect", true)] {
                if object == "after-reconnect" {
                    rustfs_protos::evict_failed_connection(peer.addr()).await;
                }
                let mut file_info = metadata_test_fileinfo(object);
                file_info.erasure.index = 0;
                let commit = SetDisks::rename_data_owned(
                    &disks,
                    (RUSTFS_META_TMP_BUCKET, "source"),
                    vec![file_info; disks.len()],
                    ("bucket", object),
                    disks.len(),
                    false,
                )
                .await
                .expect("unary fallback must satisfy every rename slot");

                if probe {
                    expected_batches.extend_from_slice(&expected_disks);
                }
                expected_unary.extend_from_slice(&expected_disks);
                let mut batch_disks = peer.batch_disks();
                let mut unary_disks = peer.unary_disks();
                batch_disks.sort();
                unary_disks.sort();
                expected_batches.sort();
                expected_unary.sort();
                assert_eq!(
                    usize::try_from(peer.batch_calls()).expect("batch call count") * disks.len(),
                    expected_batches.len(),
                    "{object}: batch probe count"
                );
                assert_eq!(batch_disks, expected_batches, "{object}: attempted batches must cover all planned slots");
                assert_eq!(unary_disks, expected_unary, "{object}: one authenticated unary call per slot");
                assert_eq!(commit.online_disks.iter().filter(|disk| disk.is_some()).count(), disks.len());
                assert_eq!(commit.convergence, RenameConvergence::AllSuccessIdentical);
                assert_eq!(peer.available_permits(), rustfs_protos::INTERNODE_CONTROL_RPC_CONCURRENCY_LIMIT);
            }
        })
        .await;

        rustfs_protos::evict_failed_connection(peer.addr()).await;
        peer.stop().await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn rename_fanout_plan_batches_only_multi_slot_ordinary_peers() {
        temp_env::async_with_vars([("RUSTFS_EXPERIMENTAL_RENAME_STREAM_BATCH", None::<&str>)], async {
            let mut disks = Vec::new();
            for endpoint in [
                "http://127.0.0.1:19000/disk1",
                "http://127.0.0.1:19000/disk2",
                "http://127.0.0.1:19000/disk3",
                "http://127.0.0.1:19001/disk4",
            ] {
                let mut endpoint = Endpoint::try_from(endpoint).expect("remote planner endpoint");
                endpoint.is_local = false;
                disks.push(Some(
                    new_disk(
                        &endpoint,
                        &DiskOption {
                            cleanup: false,
                            health_check: false,
                        },
                    )
                    .await
                    .expect("remote planner disk"),
                ));
            }
            let file_infos = vec![FileInfo::default(); disks.len()];
            let plan = SetDisks::plan_rename_fanout(&disks, &file_infos, None, "src", "dst", "object");
            assert_eq!(plan.batch_slot_mask, 0b0111);
            assert_eq!(plan.batch_groups.len(), 1);
            assert_eq!(plan.batch_groups[0].slots, vec![0, 1, 2]);

            let delete_markers = vec![
                FileInfo {
                    deleted: true,
                    ..FileInfo::default()
                };
                disks.len()
            ];
            let marker_plan = SetDisks::plan_rename_fanout(&disks, &delete_markers, None, "src", "dst", "object");
            assert_eq!(marker_plan.batch_slot_mask, 0);
            assert!(marker_plan.batch_groups.is_empty(), "delete markers must use unary rename");

            let singleton_peers = [disks[0].clone(), None, None, disks[3].clone()];
            let unary = SetDisks::plan_rename_fanout(&singleton_peers, &file_infos, None, "src", "dst", "object");
            assert_eq!(unary.batch_slot_mask, 0);
            assert!(unary.batch_groups.is_empty());

            let mut sparse_disks = disks.clone();
            sparse_disks[1] = None;
            let first_peer = disks[0].as_ref().expect("first peer").endpoint().grid_host();
            let second_peer = disks[3].as_ref().expect("second peer").endpoint().grid_host();
            let first_lease = Uuid::from_u128(1);
            let second_lease = Uuid::from_u128(2);
            assert!(
                SetDisks::scanner_publication_lease_tokens_for_disks(&sparse_disks, None)
                    .expect("ordinary writes have no token table")
                    .is_none()
            );
            let mut leases = HashMap::new();
            assert!(SetDisks::scanner_publication_lease_tokens_for_disks(&sparse_disks, Some(&leases)).is_err());
            leases.insert(first_peer, first_lease);
            assert!(SetDisks::scanner_publication_lease_tokens_for_disks(&sparse_disks, Some(&leases)).is_err());
            leases.insert(second_peer, second_lease);
            let tokens = SetDisks::scanner_publication_lease_tokens_for_disks(&sparse_disks, Some(&leases))
                .expect("all remote peers have leases")
                .expect("fenced writes retain a slot table");
            assert_eq!(tokens, vec![Some(first_lease), None, Some(first_lease), Some(second_lease)]);
            let fenced = SetDisks::plan_rename_fanout(&sparse_disks, &file_infos, Some(&tokens), "src", "dst", "object");
            assert!(fenced.batch_groups.is_empty(), "scanner-fenced peers use unary rename");

            let mut protected = file_infos;
            rustfs_utils::http::metadata_compat::insert_str(
                &mut protected[1].metadata,
                crate::disk::QUOTA_MUTATION_FENCE_METADATA_SUFFIX,
                Uuid::new_v4().to_string(),
            );
            let plan = SetDisks::plan_rename_fanout(&disks, &protected, None, "src", "dst", "object");
            assert_eq!(plan.batch_slot_mask, 0b0101);
            assert_eq!(plan.batch_groups[0].slots, vec![0, 2]);
        })
        .await;
    }

    #[tokio::test]
    async fn commit_fault_schedule_keeps_multiple_disk_phases_independent() {
        use rename_fanout_barrier::{PHASE_CLEANUP, PHASE_RENAME, arm, checkpoint};

        let object = "commit-fault-schedule-multiple-phases";
        let rename = arm(object, 0, PHASE_RENAME);
        let cleanup = arm(object, 1, PHASE_CLEANUP);
        let rename_task = tokio::spawn(checkpoint(object, 0, PHASE_RENAME));
        let cleanup_task = tokio::spawn(checkpoint(object, 1, PHASE_CLEANUP));
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(2);
        rename.wait_until_paused_before(deadline).await;
        cleanup.wait_until_paused_before(deadline).await;

        rename.release();
        tokio::time::timeout_at(deadline, rename_task)
            .await
            .expect("rename checkpoint should release independently")
            .expect("rename checkpoint task should finish");
        assert!(!cleanup_task.is_finished(), "releasing rename must not release cleanup");
        drop(rename);
        assert!(cleanup.is_paused(), "dropping a different handle must preserve cleanup");
        drop(cleanup);
        tokio::time::timeout_at(deadline, cleanup_task)
            .await
            .expect("dropping cleanup should release its task")
            .expect("cleanup checkpoint task should finish");
    }

    #[test]
    fn commit_fault_schedule_rejects_duplicate_checkpoint_without_disarming_owner() {
        let object = "commit-fault-schedule-duplicate-checkpoint";
        let owner = rename_fanout_barrier::arm(object, 0, rename_fanout_barrier::PHASE_RENAME);
        let duplicate = std::panic::catch_unwind(|| rename_fanout_barrier::arm(object, 0, rename_fanout_barrier::PHASE_RENAME));
        assert!(duplicate.is_err(), "a second handle cannot replace a live checkpoint");
        drop(owner);
        let next = rename_fanout_barrier::arm(object, 0, rename_fanout_barrier::PHASE_RENAME);
        drop(next);
    }

    #[test]
    fn orphan_dir_entries_must_be_single_relative_components() {
        for entry in ["part.1", "child/", "delete-data.00000000-0000-0000-0000-000000000001"] {
            assert!(is_safe_orphan_dir_entry(entry), "{entry:?} should be accepted");
        }
        for entry in ["", "/", ".", "..", "../", "child//", "a/b", r"a\b", "./"] {
            assert!(!is_safe_orphan_dir_entry(entry), "{entry:?} should be rejected");
        }
    }

    #[test]
    #[serial_test::serial(codec_streaming_env)]
    fn non_inline_early_stop_is_mutually_exclusive_with_codec_rollout() {
        temp_env::with_vars(
            [
                (ENV_RUSTFS_GET_METADATA_TWO_PHASE_READ_PLAN_ENABLE, Some("true")),
                ("RUSTFS_GET_CODEC_STREAMING_ROLLOUT", Some("on")),
                ("RUSTFS_GET_CODEC_STREAMING_BODY_COMPAT_CONFIRMED", Some("true")),
                ("RUSTFS_GET_CODEC_STREAMING_HEADER_COMPAT_CONFIRMED", Some("true")),
            ],
            || {
                assert!(!non_inline_data_read_early_stop_allowed(true, "bucket", "object", false));
                assert!(
                    non_inline_data_read_early_stop_allowed(true, "bucket", "object", true),
                    "a caller sink forces the legacy producer, so metadata early stop is allowed"
                );
            },
        );
        temp_env::with_vars(
            [
                (ENV_RUSTFS_GET_METADATA_TWO_PHASE_READ_PLAN_ENABLE, Some("true")),
                ("RUSTFS_GET_CODEC_STREAMING_ROLLOUT", Some("off")),
            ],
            || assert!(non_inline_data_read_early_stop_allowed(true, "bucket", "object", false)),
        );
    }

    #[tokio::test]
    async fn scanner_delete_owner_survives_waiter_cancellation() {
        let movement_gate = Arc::new(tokio::sync::RwLock::new(()));
        let movement_permit = movement_gate.clone().read_owned().await;
        let scope = crate::object_api::ScannerPublicationCommitScope::new_storage_owned(
            7,
            tokio::time::Instant::now() + std::time::Duration::from_secs(30),
            Vec::new(),
            movement_permit,
        );
        scope.try_begin().expect("delete scope should enter flight");
        let scope_guard = crate::object_api::ScannerPublicationCommitScopeGuard::new(scope.clone());
        let (started_tx, started_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        let (finished_tx, finished_rx) = oneshot::channel();

        let waiter = tokio::spawn(run_scanner_publication_delete_owner(Some(scope.clone()), move || async move {
            started_tx.send(()).expect("delete owner should start");
            release_rx.await.expect("delete owner should be released");
            finished_tx.send(()).expect("delete owner should finish");
            Ok(())
        }));
        started_rx.await.expect("delete owner should run");
        drop(scope_guard);
        waiter.abort();
        assert_eq!(
            scope.state(),
            crate::object_api::ScannerPublicationCommitState::InFlight,
            "caller cancellation must not classify an owned delete as indeterminate"
        );

        let mut movement_writer = Box::pin(movement_gate.write_owned());
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(20), &mut movement_writer)
                .await
                .is_err(),
            "movement transition must remain fenced while delete owner drains"
        );
        release_tx.send(()).expect("delete owner should remain alive");
        finished_rx.await.expect("delete owner should drain");
        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            loop {
                if scope.state() == crate::object_api::ScannerPublicationCommitState::Committed {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("delete owner should report a terminal result");
        assert!(
            scope.release_movement_permit().await,
            "terminal delete should release its movement permit"
        );
        movement_writer.await;
    }

    #[test]
    fn write_precondition_lookup_errors_fail_closed_unless_absence_is_known() {
        let create_only = HTTPPreconditions {
            if_none_match: Some("*".to_string()),
            ..Default::default()
        };
        let replace_only = HTTPPreconditions {
            if_match: Some("etag".to_string()),
            ..Default::default()
        };

        assert!(matches!(
            SetDisks::write_precondition_lookup_error(StorageError::ErasureReadQuorum, &create_only, "bucket", "object",),
            Some(StorageError::ErasureReadQuorum)
        ));
        assert!(
            SetDisks::write_precondition_lookup_error(
                StorageError::ObjectNotFound("bucket".to_string(), "object".to_string()),
                &create_only,
                "bucket",
                "object",
            )
            .is_none()
        );
        assert!(matches!(
            SetDisks::write_precondition_lookup_error(
                StorageError::ObjectNotFound("bucket".to_string(), "object".to_string()),
                &replace_only,
                "bucket",
                "object",
            ),
            Some(StorageError::ObjectNotFound(_, _))
        ));
    }

    fn metadata_test_fileinfo(object: &str) -> FileInfo {
        let mut fi = FileInfo::new(object, 2, 2);
        fi.volume = "bucket".to_string();
        fi.name = object.to_string();
        fi.size = 1;
        fi.erasure.index = 1;
        fi.metadata.insert("etag".to_string(), "etag-1".to_string());
        fi.add_object_part(1, "part-etag-1".to_string(), 1, None, 1, None, None);
        fi
    }

    fn metadata_test_delete_marker(object: &str, version_id: Uuid, mod_time: OffsetDateTime) -> FileInfo {
        FileInfo {
            volume: "bucket".to_string(),
            name: object.to_string(),
            version_id: Some(version_id),
            deleted: true,
            mod_time: Some(mod_time),
            ..Default::default()
        }
    }

    fn read_part_test_part(number: usize, etag: &str) -> ObjectPartInfo {
        ObjectPartInfo {
            number,
            etag: etag.to_string(),
            ..Default::default()
        }
    }

    fn read_part_test_error(number: usize, error: &str) -> ObjectPartInfo {
        ObjectPartInfo {
            number,
            error: Some(error.to_string()),
            ..Default::default()
        }
    }

    async fn read_multiple_test_disk(bucket: &str, objects: &[(&str, &[u8])]) -> (TempDir, DiskStore) {
        let dir = tempfile::tempdir().expect("tempdir should be created");
        let endpoint =
            Endpoint::try_from(dir.path().to_str().expect("tempdir path should be utf8")).expect("endpoint should parse");
        let disk = new_disk(
            &endpoint,
            &DiskOption {
                cleanup: false,
                health_check: false,
            },
        )
        .await
        .expect("disk should be created");

        match disk.make_volume(bucket).await {
            Ok(()) | Err(DiskError::VolumeExists) => {}
            Err(err) => panic!("bucket should be available: {err:?}"),
        }
        for (object, body) in objects {
            disk.write_all(bucket, object, Bytes::copy_from_slice(body))
                .await
                .expect("object should be written");
        }

        (dir, disk)
    }

    #[tokio::test]
    async fn orphan_cleanup_preserves_object_published_after_scan() {
        let (dir, disk) = read_multiple_test_disk("bucket", &[]).await;
        let transaction = Uuid::new_v4();
        let residue = dir
            .path()
            .join("bucket")
            .join("pfx")
            .join("object")
            .join(Uuid::new_v4().to_string());
        tokio::fs::create_dir_all(&residue)
            .await
            .expect("committed data directory should be created");
        tokio::fs::write(residue.join("part.1"), b"stale")
            .await
            .expect("stale part should be written");
        tokio::fs::write(residue.join(format!("{DELETE_DATA_DIR_MARKER_PREFIX}{transaction}")), [])
            .await
            .expect("committed delete marker should be written");

        let OrphanDirScan::Scanned {
            blocked,
            dirs: empty_dirs,
            committed_files,
        } = SetDisks::scan_orphan_dir(&disk, "bucket", "pfx/").await
        else {
            panic!("committed residue should be classified as purgeable");
        };
        assert!(blocked.is_empty(), "committed residue alone blocks nothing");

        let nested_object = residue.join("nested");
        tokio::fs::create_dir_all(&nested_object)
            .await
            .expect("concurrent object directory should be created");
        tokio::fs::write(nested_object.join(STORAGE_FORMAT_FILE), b"new metadata")
            .await
            .expect("concurrent object metadata should be written");

        SetDisks::delete_purgeable_orphan_entries(&disk, "bucket", "pfx/", empty_dirs, committed_files).await;

        assert!(
            nested_object.join(STORAGE_FORMAT_FILE).exists(),
            "an object published after classification must survive cleanup"
        );
        assert!(!residue.join("part.1").exists(), "classified stale data should be reclaimed");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn orphan_cleanup_keeps_commit_marker_when_residue_delete_fails() {
        use std::os::unix::fs::PermissionsExt;

        let (dir, disk) = read_multiple_test_disk("bucket", &[]).await;
        let marker_name = format!("{DELETE_DATA_DIR_MARKER_PREFIX}{}", Uuid::new_v4());
        let residue = dir
            .path()
            .join("bucket")
            .join("pfx")
            .join("object")
            .join(Uuid::new_v4().to_string());
        tokio::fs::create_dir_all(&residue)
            .await
            .expect("committed data directory should be created");
        tokio::fs::write(residue.join("part.1"), b"stale")
            .await
            .expect("stale part should be written");
        tokio::fs::write(residue.join(&marker_name), [])
            .await
            .expect("committed delete marker should be written");

        let OrphanDirScan::Scanned {
            blocked,
            dirs: empty_dirs,
            committed_files,
        } = SetDisks::scan_orphan_dir(&disk, "bucket", "pfx/").await
        else {
            panic!("committed residue should be classified as purgeable");
        };
        assert!(blocked.is_empty(), "committed residue alone blocks nothing");
        tokio::fs::set_permissions(&residue, std::fs::Permissions::from_mode(0o555))
            .await
            .expect("residue directory should become read-only");

        SetDisks::delete_purgeable_orphan_entries(&disk, "bucket", "pfx/", empty_dirs, committed_files).await;

        let part_remains = residue.join("part.1").exists();
        let marker_remains = residue.join(marker_name).exists();
        tokio::fs::set_permissions(&residue, std::fs::Permissions::from_mode(0o755))
            .await
            .expect("residue directory permissions should be restored");
        assert!(part_remains, "the injected residue delete failure should retain the part");
        assert!(marker_remains, "the commit marker must remain so a later cleanup can retry");
    }

    async fn io_primitives_test_set(disks: Vec<Option<DiskStore>>, default_parity_count: usize) -> Arc<SetDisks> {
        let set_drive_count = disks.len();
        SetDisks::new(
            "io-primitives-test".to_string(),
            Arc::new(RwLock::new(disks)),
            set_drive_count,
            default_parity_count,
            0,
            0,
            Vec::new(),
            FormatV3::new(1, 1),
            Vec::new(),
        )
        .await
    }

    async fn write_raw_file_meta_unchecked(disk: &DiskStore, bucket: &str, object: &str, metadata: FileMeta) {
        let encoded = metadata.marshal_msg().expect("raw regression metadata should serialize");
        disk.write_all(bucket, &format!("{object}/{STORAGE_FORMAT_FILE}"), Bytes::from(encoded))
            .await
            .expect("raw regression metadata should be installed");
    }

    async fn write_raw_file_info_unchecked(disk: &DiskStore, bucket: &str, object: &str, file_info: FileInfo) {
        let mut metadata = FileMeta::new();
        metadata
            .add_version(file_info)
            .expect("raw regression metadata should encode");
        write_raw_file_meta_unchecked(disk, bucket, object, metadata).await;
    }

    fn failed_read_repair_submitter(
        _request: rustfs_heal_contracts::heal_channel::HealChannelRequest,
    ) -> ReadRepairAdmissionFuture {
        Box::pin(async { ReadRepairAdmissionOutcome::Failed("injected submit failure".to_string()) })
    }

    fn accepted_read_repair_submitter(
        _request: rustfs_heal_contracts::heal_channel::HealChannelRequest,
    ) -> ReadRepairAdmissionFuture {
        Box::pin(async { ReadRepairAdmissionOutcome::Response(HealAdmissionResult::Accepted) })
    }

    fn dropped_read_repair_submitter(
        _request: rustfs_heal_contracts::heal_channel::HealChannelRequest,
    ) -> ReadRepairAdmissionFuture {
        Box::pin(async {
            ReadRepairAdmissionOutcome::Response(HealAdmissionResult::Dropped(
                rustfs_heal_contracts::heal_channel::HealAdmissionDropReason::PolicyDropped,
            ))
        })
    }

    fn test_object_bitrot_reader() -> ObjectBitrotReader {
        BitrotReader::new(
            ShardReader::Stream(Box::new(Cursor::new(vec![1u8, 2, 3, 4]))),
            4,
            HashAlgorithm::None,
            false,
        )
    }

    fn test_deferred_object_bitrot_reader() -> (ObjectBitrotReader, DeferredReaderStripeHandle) {
        create_deferred_bitrot_reader_with_stripe_handle(
            Some(Bytes::from_static(&[1, 2, 3, 4])),
            None,
            "bucket",
            "object/part.1",
            0,
            4,
            4,
            HashAlgorithm::None,
            false,
            false,
        )
    }

    #[test]
    fn dangling_delete_grace_defaults_to_one_hour() {
        temp_env::with_var(ENV_HEAL_DANGLING_DELETE_GRACE_SECS, None::<&str>, || {
            assert_eq!(dangling_delete_grace(), time::Duration::seconds(3600));
        });
    }

    #[test]
    fn dangling_delete_grace_env_override_and_disable() {
        temp_env::with_var(ENV_HEAL_DANGLING_DELETE_GRACE_SECS, Some("120"), || {
            assert_eq!(dangling_delete_grace(), time::Duration::seconds(120));
        });
        temp_env::with_var(ENV_HEAL_DANGLING_DELETE_GRACE_SECS, Some("0"), || {
            assert!(dangling_delete_grace().is_zero());
        });
    }

    /// Builds `count` empty local disks (each in its own tempdir) for the given
    /// bucket. Returns the tempdir guards (which must outlive the disks) and the
    /// disk slot vector expected by the metadata fan-out.
    async fn call_counter_local_disks(bucket: &str, count: usize) -> (Vec<TempDir>, Vec<Option<DiskStore>>) {
        let mut dirs = Vec::with_capacity(count);
        let mut disks = Vec::with_capacity(count);
        for _ in 0..count {
            let (dir, disk) = read_multiple_test_disk(bucket, &[]).await;
            dirs.push(dir);
            disks.push(Some(disk));
        }
        (dirs, disks)
    }

    #[cfg(unix)]
    mod local_q_batch_tests {
        use super::*;
        use crate::erasure::coding::BitrotWriter;
        use crate::io_support::bitrot::ShardReader;
        use crate::test_metrics::CapturingRecorder;

        const BLOCK: usize = 64 * 1024;
        const SHARD: usize = BLOCK / 2;
        const FRAME: usize = 16 * 1024;
        const HASH: usize = 32;
        const DECISIONS: &str = "rustfs_io_get_object_local_batch_decisions_total";

        struct Fixture {
            dirs: Vec<TempDir>,
            disks: Vec<Option<DiskStore>>,
            files: Vec<FileInfo>,
            bucket: String,
            object: String,
            payload: Vec<u8>,
            plain_shards: Vec<Vec<u8>>,
        }

        impl Fixture {
            async fn new(bucket: &str, object: &str) -> Self {
                let payload: Vec<u8> = (0..2 * BLOCK + 17_409)
                    .map(|index| u8::try_from(index % 251).expect("bounded fixture byte"))
                    .collect();
                let erasure = coding::Erasure::new_with_options(2, 2, BLOCK, false);
                let mut wire = vec![Vec::new(); 4];
                let mut plain_shards = vec![Vec::new(); 4];
                assert_eq!(HashAlgorithm::HighwayHash256S.size(), HASH);
                for block in payload.chunks(BLOCK) {
                    for (index, shard) in erasure.encode_data(block).expect("encode q fixture").into_iter().enumerate() {
                        plain_shards[index].extend_from_slice(&shard);
                        let mut writer = BitrotWriter::new(Vec::new(), FRAME, HashAlgorithm::HighwayHash256S);
                        for frame in shard.chunks(FRAME) {
                            writer.write(frame).await.expect("write authenticated fixture frame");
                        }
                        wire[index].extend(writer.into_inner());
                    }
                }
                let (dirs, disks) = call_counter_local_disks(bucket, 4).await;
                let data_dir = Uuid::new_v4();
                let mut fi = FileInfo::new(object, 2, 2);
                fi.volume = bucket.to_string();
                fi.size = i64::try_from(payload.len()).expect("fixture size fits i64");
                fi.data_dir = Some(data_dir);
                fi.erasure.block_size = BLOCK;
                fi.erasure.distribution = (1..=4).collect();
                crate::object_api::insert_ec_read_quantum(&mut fi.metadata, FRAME);
                assert_eq!(
                    crate::object_api::persisted_ec_read_quantum(&fi.metadata, BLOCK, 2, SHARD)
                        .expect("fixture marker matches supported EC geometry"),
                    Some(FRAME),
                    "the persisted quantum is the physical per-shard frame size"
                );
                fi.add_object_part(1, "fixture-etag".to_string(), payload.len(), None, fi.size, None, None);
                let mut files = vec![fi; 4];
                for (index, ((file, disk), bytes)) in files.iter_mut().zip(&disks).zip(wire).enumerate() {
                    file.erasure.index = index + 1;
                    disk.as_ref()
                        .expect("fixture disk")
                        .write_all(bucket, &format!("{object}/{data_dir}/part.1"), Bytes::from(bytes))
                        .await
                        .expect("persist external q shard");
                }
                Self {
                    dirs,
                    disks,
                    files,
                    bucket: bucket.to_string(),
                    object: object.to_string(),
                    payload,
                    plain_shards,
                }
            }

            fn path(&self, index: usize) -> std::path::PathBuf {
                self.dirs[index]
                    .path()
                    .join(&self.bucket)
                    .join(&self.object)
                    .join(self.files[index].data_dir.expect("fixture data directory").to_string())
                    .join("part.1")
            }

            async fn setup(&self, offset: usize, length: usize, mode: BitrotReaderSetupMode, mmap: bool) -> BitrotReaderSetup {
                create_bitrot_readers_until_quorum_with_preference_and_frame_size(
                    &self.files,
                    &self.disks,
                    &self.bucket,
                    &self.object,
                    1,
                    offset,
                    length,
                    SHARD,
                    FRAME,
                    HashAlgorithm::HighwayHash256S,
                    false,
                    mmap,
                    2,
                    2,
                    mode,
                    false,
                    None,
                    None,
                )
                .await
            }

            async fn batch(&self, offset: usize, length: usize) -> Option<BitrotReaderSetup> {
                try_create_bitrot_readers_via_batch_pread(
                    &self.files,
                    &self.disks,
                    &self.bucket,
                    &self.object,
                    1,
                    offset,
                    length,
                    SHARD,
                    FRAME,
                    HashAlgorithm::HighwayHash256S,
                    false,
                    2,
                    2,
                    BitrotReaderSetupMode::ReadQuorum,
                    BitrotReaderSetupStrategy::DataBlocksFirst,
                )
                .await
            }

            async fn normal_frame(&self) -> crate::disk::error::Result<Option<ObjectBitrotReader>> {
                let path = format!("{}/{}/part.1", self.object, self.files[0].data_dir.expect("fixture data directory"));
                create_bitrot_reader_from_bytes_with_frame_size_and_stage_metrics(
                    None,
                    self.disks[0].as_ref(),
                    &self.bucket,
                    &path,
                    0,
                    FRAME,
                    SHARD,
                    FRAME,
                    HashAlgorithm::HighwayHash256S,
                    false,
                    true,
                    None,
                )
                .await
            }

            async fn assert_decode(&self, setup: BitrotReaderSetup, offset: usize, length: usize) {
                let erasure = coding::Erasure::new_with_options(2, 2, BLOCK, false);
                let mut output = Vec::new();
                let (written, error) = erasure
                    .decode_with_stripe_handles_and_reopeners(
                        &mut output,
                        setup.readers,
                        offset,
                        length,
                        self.payload.len(),
                        None,
                        setup.deferred_stripe_handles,
                        setup.deferred_reopeners,
                    )
                    .await;
                assert!(error.is_none(), "q decode must succeed: {error:?}");
                assert_eq!(written, length);
                assert_eq!(output, self.payload[offset..offset + length]);
            }
        }

        fn run(future: impl std::future::Future<Output = ()>) -> CapturingRecorder {
            struct RestoreMetrics(bool);
            impl Drop for RestoreMetrics {
                fn drop(&mut self) {
                    rustfs_io_metrics::set_get_stage_metrics_enabled(self.0);
                }
            }
            let _restore = RestoreMetrics(rustfs_io_metrics::get_stage_metrics_enabled());
            rustfs_io_metrics::set_get_stage_metrics_enabled(true);
            let recorder = CapturingRecorder::default();
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("q test runtime");
            metrics::with_local_recorder(&recorder, || {
                runtime.block_on(temp_env::async_with_vars(
                    [
                        (ENV_RUSTFS_GET_DATA_BLOCKS_FIRST_READER_SETUP, Some("true")),
                        (ENV_RUSTFS_GET_CODEC_STREAMING_DATA_BLOCKS_FIRST_READER_SETUP, Some("true")),
                        ("RUSTFS_GET_LOCKSTEP_DATA_SHARDS_ONLY_ENABLE", Some("false")),
                        (rustfs_config::ENV_OBJECT_MMAP_READ_MAX_LENGTH, Some("1048576")),
                        (rustfs_config::ENV_INTERNODE_PREWARM, Some("false")),
                        ("RUSTFS_IO_URING_READ_ENABLE", Some("false")),
                        ("RUSTFS_OBJECT_DIRECT_IO_READ_ENABLE", Some("false")),
                    ],
                    crate::erasure::coding::decode::with_decode_read_policy(
                        crate::erasure::coding::decode::DecodeReadPolicy::DemandBound,
                        future,
                    ),
                ))
            });
            recorder
        }

        #[test]
        #[serial_test::serial]
        fn local_q_batch_selects_data_only_without_eager_parity() {
            let recorder = run(async {
                for (data_first, expected) in [("true", 2usize), ("false", 4)] {
                    temp_env::async_with_vars([(ENV_RUSTFS_GET_DATA_BLOCKS_FIRST_READER_SETUP, Some(data_first))], async {
                        let mut fixture = Fixture::new("q-batch-selection", &format!("data-first-{data_first}")).await;
                        let relocated = Uuid::new_v4();
                        let path = fixture.path(1);
                        let old_dir = path.parent().expect("fixture data directory");
                        tokio::fs::rename(old_dir, old_dir.with_file_name(relocated.to_string()))
                            .await
                            .expect("move one shard to a different data directory");
                        fixture.files[1].data_dir = Some(relocated);
                        let calls = disk_call_counters::observe(&fixture.object);
                        let setup = fixture
                            .setup(0, fixture.plain_shards[0].len(), BitrotReaderSetupMode::ReadQuorum, true)
                            .await;
                        assert_eq!(
                            calls.total(disk_call_counters::KIND_DISK_SHARD_OPEN),
                            u64::try_from(expected).expect("fixture open count fits u64")
                        );
                        assert_eq!(setup.available_shards(), expected);
                        if expected == 2 {
                            assert_eq!(setup.deferred_shards(), 2);
                            for (offset, &attempted) in setup.attempted[2..4].iter().enumerate() {
                                let index = 2 + offset;
                                assert!(!attempted);
                                assert_eq!(calls.for_disk(disk_call_counters::KIND_DISK_SHARD_OPEN, index), 0);
                            }
                        }
                        fixture.assert_decode(setup, 0, fixture.payload.len()).await;
                        assert_eq!(
                            calls.total(disk_call_counters::KIND_DISK_SHARD_OPEN),
                            u64::try_from(expected).expect("fixture open count fits u64")
                        );
                    })
                    .await;
                }
            });
            assert_eq!(
                recorder.counter_value(DECISIONS, &[("decision", "selected")]),
                2,
                "normal q fallback can decode correctly but must not satisfy batch selection"
            );
        }

        #[test]
        #[serial_test::serial]
        fn local_q_batch_default_policy_keeps_bounded_reads_demand_bound() {
            let recorder = run(crate::erasure::coding::decode::with_decode_read_policy(
                crate::erasure::coding::decode::DecodeReadPolicy::Default,
                async {
                    for bounded in [true, false] {
                        let fixture = Fixture::new("q-batch-default", if bounded { "bounded" } else { "long" }).await;
                        let calls = disk_call_counters::observe(&fixture.object);
                        let window = if bounded { FRAME } else { fixture.plain_shards[0].len() };
                        let setup = fixture.setup(0, window, BitrotReaderSetupMode::ReadQuorum, true).await;
                        let expected = if bounded { 2usize } else { 4 };
                        assert_eq!(setup.available_shards(), expected);
                        assert_eq!(
                            calls.total(disk_call_counters::KIND_DISK_SHARD_OPEN),
                            u64::try_from(expected).expect("fixture open count fits u64")
                        );
                        if bounded {
                            assert_eq!(setup.deferred_shards(), 2);
                            let erasure = coding::Erasure::new_with_options(2, 2, BLOCK, false);
                            let mut output = Vec::new();
                            let outcome = erasure
                                .decode_quantized_range_with_stripe_handles_and_reopeners(
                                    &mut output,
                                    setup.readers,
                                    0,
                                    4096,
                                    FRAME,
                                    None,
                                    setup.deferred_stripe_handles,
                                    setup.deferred_reopeners,
                                    true,
                                )
                                .await;
                            assert!(outcome.error.is_none(), "bounded default decode failed: {:?}", outcome.error);
                            assert_eq!(outcome.written, 4096);
                            assert_eq!(output, fixture.payload[..4096]);
                        } else {
                            fixture.assert_decode(setup, 0, fixture.payload.len()).await;
                        }
                        assert_eq!(
                            calls.total(disk_call_counters::KIND_DISK_SHARD_OPEN),
                            u64::try_from(expected).expect("healthy decode must not open more shards")
                        );
                    }
                },
            ));
            assert_eq!(recorder.counter_value(DECISIONS, &[("decision", "selected")]), 2);
        }

        #[test]
        #[serial_test::serial]
        fn local_q_batch_maps_second_block_second_frame_exactly() {
            run(async {
                let fixture = Fixture::new("q-batch-mapping", "second-block").await;
                for (offset, length, wire_offset, wire_length) in
                    [(SHARD, SHARD, 32832, 32832), (SHARD + FRAME, FRAME, 49248, 16416)]
                {
                    let mut setup = fixture
                        .batch(offset, length)
                        .await
                        .expect("frame-aware q batch must be selected");
                    assert_eq!(setup.available_shards(), 2);
                    assert!(!setup.attempted[2] && !setup.attempted[3]);
                    for index in 0..2 {
                        let reader = setup.readers[index].as_mut().expect("selected data reader");
                        let wire = tokio::fs::read(fixture.path(index))
                            .await
                            .expect("read persisted wire oracle");
                        match reader.inner_ref() {
                            ShardReader::InMemory(cursor) => {
                                assert_eq!(cursor.get_ref().as_ref(), &wire[wire_offset..wire_offset + wire_length])
                            }
                            _ => panic!("batch must retain its owned encoded bytes"),
                        }
                        let mut output = vec![0; length];
                        assert_eq!(reader.read(&mut output).await.expect("authenticate selected q frames"), length);
                        assert_eq!(output, fixture.plain_shards[index][offset..offset + length]);
                    }
                }
            });
        }

        #[test]
        #[serial_test::serial]
        fn local_q_batch_rejects_second_frame_corruption_and_short_wire() {
            run(async {
                for fault in ["hash", "payload", "truncated"] {
                    let mut fixture = Fixture::new("q-batch-wire-errors", fault).await;
                    let path = fixture.path(0);
                    let mut bytes = tokio::fs::read(&path).await.expect("read wire fault fixture");
                    if fault == "truncated" {
                        bytes.truncate(65663);
                        fixture.disks[2] = None;
                        fixture.disks[3] = None;
                    } else {
                        bytes[49248 + if fault == "payload" { HASH } else { 0 }] ^= 0x80;
                    }
                    tokio::fs::write(&path, bytes).await.expect("persist q wire fault");
                    let mut setup = fixture
                        .batch(SHARD, SHARD)
                        .await
                        .expect("q batch must classify real file outcomes");
                    if fault == "truncated" {
                        assert!(setup.readers[0].is_none());
                        assert!(matches!(setup.errors[0].as_ref(), Some(DiskError::FileCorrupt)));
                        assert!(!setup.has_setup_quorum(2, 2, BitrotReaderSetupMode::ReadQuorum));
                    } else {
                        assert_eq!(setup.available_shards(), 2, "bitrot is detected during consumption");
                        let mut output = b"pre".to_vec();
                        let error = setup.readers[0]
                            .as_mut()
                            .expect("corrupt but openable source")
                            .read_appending(&mut output, SHARD)
                            .await
                            .expect_err("the second q frame must fail authentication");
                        assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
                        assert_eq!(&output[..3], b"pre");
                        assert!(
                            output[3..].is_empty() || output[3..] == fixture.plain_shards[0][SHARD..SHARD + FRAME],
                            "only the previously verified first frame may be appended"
                        );
                    }
                }
            });
        }

        #[test]
        #[serial_test::serial]
        fn local_q_batch_recovers_missing_primary_and_late_bitrot() {
            run(async {
                for fault in ["missing", "truncated", "late-bitrot"] {
                    let fixture = Fixture::new("q-batch-recovery", fault).await;
                    let path = fixture.path(0);
                    if fault == "missing" {
                        tokio::fs::remove_file(&path).await.expect("remove primary shard");
                    } else {
                        let mut bytes = tokio::fs::read(&path).await.expect("read recovery wire fixture");
                        if fault == "truncated" {
                            bytes.truncate(bytes.len() - 1);
                        } else {
                            bytes[2 * (SHARD + 2 * HASH) + HASH] ^= 0x80;
                        }
                        tokio::fs::write(&path, bytes).await.expect("persist recovery fault");
                    }
                    let calls = disk_call_counters::observe(&fixture.object);
                    let logical_offset = if fault == "late-bitrot" { BLOCK } else { 0 };
                    let shard_offset = if fault == "late-bitrot" { SHARD } else { 0 };
                    let setup = fixture
                        .setup(
                            shard_offset,
                            fixture.plain_shards[0].len() - shard_offset,
                            BitrotReaderSetupMode::ReadQuorum,
                            true,
                        )
                        .await;
                    assert_eq!(setup.available_shards(), 2);
                    let attempts = if fault == "late-bitrot" { 2 } else { 3 };
                    assert_eq!(setup.attempted_shards(), attempts);
                    assert_eq!(
                        calls.total(disk_call_counters::KIND_DISK_SHARD_OPEN),
                        u64::try_from(attempts).expect("fixture attempts fit u64")
                    );
                    assert!(!setup.attempted[3], "the last parity source stays unopened at setup");
                    fixture
                        .assert_decode(setup, logical_offset, fixture.payload.len() - logical_offset)
                        .await;
                }
            });
        }

        #[test]
        #[serial_test::serial]
        fn local_q_batch_verify_reconstruction_keeps_surplus() {
            run(async {
                let mut fixture = Fixture::new("q-batch-verify", "missing-data").await;
                fixture.disks[0] = None;
                let calls = disk_call_counters::observe(&fixture.object);
                let setup = fixture
                    .setup(0, fixture.plain_shards[0].len(), BitrotReaderSetupMode::VerifyReconstruction, true)
                    .await;
                assert_eq!(setup.available_shards(), 3, "verification retains one source beyond read quorum");
                assert_eq!(calls.total(disk_call_counters::KIND_DISK_SHARD_OPEN), 3);
                assert!(setup.ready[2] && setup.ready[3]);
                fixture.assert_decode(setup, 0, fixture.payload.len()).await;
            });
        }

        #[test]
        #[serial_test::serial]
        fn local_q_batch_preserves_fallbacks_wire_cap_and_resource_receipts() {
            let recorder = run(async {
                let mut fixture = Fixture::new("q-batch-fallbacks", "external").await;
                let cap = FRAME.to_string();
                temp_env::async_with_vars([(rustfs_config::ENV_OBJECT_MMAP_READ_MAX_LENGTH, Some(cap.as_str()))], async {
                    assert!(fixture.batch(0, FRAME).await.is_none(), "the cap includes the frame hash");
                })
                .await;
                let cap = (FRAME + HASH).to_string();
                temp_env::async_with_vars([(rustfs_config::ENV_OBJECT_MMAP_READ_MAX_LENGTH, Some(cap.as_str()))], async {
                    let setup = fixture.batch(0, FRAME).await.expect("an exact encoded cap admits q batch");
                    assert_eq!(setup.available_shards(), 2);
                })
                .await;
                fixture.files[0].data = Some(Bytes::from(tokio::fs::read(fixture.path(0)).await.expect("inline wire fixture")));
                assert!(fixture.batch(0, FRAME).await.is_none(), "inline data keeps the normal reader path");
                fixture.files[0].data = None;
                let mut endpoint = Endpoint::try_from("http://127.0.0.1:1/disk").expect("remote placeholder endpoint");
                endpoint.is_local = false;
                let remote = new_disk(
                    &endpoint,
                    &DiskOption {
                        cleanup: false,
                        health_check: false,
                    },
                )
                .await
                .expect("construct remote placeholder without connecting");
                let local = fixture.disks[0].replace(remote);
                assert!(fixture.batch(0, FRAME).await.is_none(), "remote slots are ineligible for local batch");
                fixture.disks[0] = local;
                crate::set_disk::with_get_object_read_policy(crate::set_disk::GetObjectReadPolicy::CopySource, async {
                    let setup = fixture
                        .setup(0, fixture.plain_shards[0].len(), BitrotReaderSetupMode::ReadQuorum, true)
                        .await;
                    fixture.assert_decode(setup, 0, fixture.payload.len()).await;
                })
                .await;
                let setup = fixture
                    .setup(0, fixture.plain_shards[0].len(), BitrotReaderSetupMode::ReadQuorum, false)
                    .await;
                fixture.assert_decode(setup, 0, fixture.payload.len()).await;

                let memory = crate::disk::BackgroundMemoryBudget::new();
                memory.set_sampled_limit(0, std::time::Duration::from_secs(30));
                let (resources, _gates) = crate::disk::test_resource_units(1);
                crate::disk::with_optional_resource_unit(Some(resources.with_memory_budget(memory.clone())), async {
                    assert!(crate::disk::has_resource_io_scope());
                    assert!(fixture.batch(0, FRAME).await.is_none(), "q batch cannot bypass a resource scope");
                    match fixture.normal_frame().await {
                        Err(DiskError::Io(error)) => assert!(crate::disk::background_memory::is_memory_pressure(&error)),
                        Err(error) => panic!("unexpected normal-source failure: {error:?}"),
                        Ok(Some(mut reader)) => {
                            assert!(
                                !matches!(reader.inner_ref(), ShardReader::InMemory(_)),
                                "a denied allocation may fall back to a bounded resource reader"
                            );
                            let mut output = b"pre".to_vec();
                            let error = reader
                                .read_appending(&mut output, FRAME)
                                .await
                                .expect_err("the bounded q read must obey the closed scratch budget");
                            assert!(crate::disk::background_memory::is_memory_pressure(&error));
                            assert_eq!(output, b"pre");
                        }
                        Ok(None) => panic!("the real fixture source must remain present"),
                    }
                    assert_eq!(memory.snapshot().used, 0);
                    let encoded_window = u64::try_from(FRAME + HASH).expect("window fits u64");
                    memory.set_sampled_limit(encoded_window, std::time::Duration::from_secs(30));
                    let reader = fixture
                        .normal_frame()
                        .await
                        .expect("exact window budget admits the normal source")
                        .expect("external q source exists");
                    assert_eq!(memory.snapshot().used, encoded_window, "the source owns its memory receipt");
                    drop(reader);
                    assert_eq!(memory.snapshot().used, 0, "dropping the owned source releases its receipt");
                })
                .await;
            });
            for decision in [
                "read_cap_exceeded",
                "inline_data",
                "non_local_shard",
                "copy_source",
                "mmap_disabled",
            ] {
                assert_eq!(recorder.counter_value(DECISIONS, &[("decision", decision)]), 1, "{decision}");
            }
            assert_eq!(
                recorder.counter_value(DECISIONS, &[("decision", "selected")]),
                1,
                "only the exact-cap foreground probe may select the batch path"
            );
        }
    }

    #[cfg(unix)]
    async fn local_batch_quorum_fixture(
        bucket: &str,
        object: &str,
    ) -> (Vec<TempDir>, Vec<Option<DiskStore>>, Vec<FileInfo>, Vec<u8>) {
        let payload: Vec<_> = (0..1024 * 1024)
            .map(|index| u8::try_from(index % 251).expect("bounded byte"))
            .collect();
        let (dirs, disks) = call_counter_local_disks(bucket, 8).await;
        let mut files = inline_metadata_fanout_fileinfos_with_geometry(bucket, object, &payload, false, 4, 4).await;
        for (file, disk) in files.iter_mut().zip(&disks) {
            let path = format!("{object}/{}/part.1", file.data_dir.expect("fixture data directory"));
            disk.as_ref()
                .expect("fixture disk")
                .write_all(bucket, &path, file.data.take().expect("encoded fixture shard"))
                .await
                .expect("external shard fixture should write");
        }
        (dirs, disks, files, payload)
    }

    #[cfg(unix)]
    async fn local_batch_quorum_setup(
        files: &[FileInfo],
        disks: &[Option<DiskStore>],
        bucket: &str,
        object: &str,
        mode: BitrotReaderSetupMode,
    ) -> BitrotReaderSetup {
        let erasure = coding::Erasure::new_with_options(4, 4, files[0].erasure.block_size, false);
        create_bitrot_readers_until_quorum_with_preference(
            files,
            disks,
            bucket,
            object,
            1,
            0,
            erasure.shard_file_offset(0, 1024 * 1024, 1024 * 1024),
            erasure.shard_size(),
            HashAlgorithm::HighwayHash256S,
            false,
            true,
            4,
            4,
            mode,
            false,
            None,
            None,
        )
        .await
    }

    #[cfg(unix)]
    async fn local_batch_quorum_decode(setup: BitrotReaderSetup, block_size: usize) -> (Vec<u8>, Option<std::io::Error>) {
        let erasure = coding::Erasure::new_with_options(4, 4, block_size, false);
        let mut output = Vec::new();
        let (_, error) = erasure
            .decode_with_stripe_handles_and_reopeners(
                &mut output,
                setup.readers,
                0,
                1024 * 1024,
                1024 * 1024,
                None,
                setup.deferred_stripe_handles,
                setup.deferred_reopeners,
            )
            .await;
        (output, error)
    }

    #[cfg(unix)]
    #[tokio::test]
    #[serial_test::serial]
    async fn local_batch_quorum_healthy_reads_only_data_when_demand_bound() {
        temp_env::async_with_vars(
            [
                (ENV_RUSTFS_GET_DATA_BLOCKS_FIRST_READER_SETUP, Some("true")),
                ("RUSTFS_GET_LOCKSTEP_DATA_SHARDS_ONLY_ENABLE", Some("false")),
            ],
            crate::erasure::coding::decode::with_decode_read_policy(
                crate::erasure::coding::decode::DecodeReadPolicy::DemandBound,
                async {
                    let bucket = "batch-data-only";
                    let object = "healthy-one-mib";
                    let (_dirs, disks, files, payload) = local_batch_quorum_fixture(bucket, object).await;
                    let calls = disk_call_counters::observe(object);
                    let setup = local_batch_quorum_setup(&files, &disks, bucket, object, BitrotReaderSetupMode::ReadQuorum).await;
                    assert_eq!(calls.total(disk_call_counters::KIND_DISK_SHARD_OPEN), 4);
                    assert_eq!(setup.available_shards(), 4);
                    assert_eq!(setup.deferred_shards(), 4);
                    assert!(setup.attempted.len() >= 8);
                    for (index, attempted) in setup.attempted.iter().enumerate().take(8).skip(4) {
                        assert_eq!(calls.for_disk(disk_call_counters::KIND_DISK_SHARD_OPEN, index), 0);
                        assert!(!attempted, "parity must stay unopened until needed");
                    }
                    let (output, error) = local_batch_quorum_decode(setup, files[0].erasure.block_size).await;
                    assert!(error.is_none(), "healthy decode failed: {error:?}");
                    assert_eq!(output, payload);
                    assert_eq!(calls.total(disk_call_counters::KIND_DISK_SHARD_OPEN), 4);
                },
            ),
        )
        .await;
    }

    #[cfg(unix)]
    #[tokio::test]
    #[serial_test::serial]
    async fn local_batch_quorum_preserves_legacy_and_all_shards_override() {
        for (data_first, demand_bound) in [("true", "false"), ("false", "true")] {
            temp_env::async_with_vars(
                [
                    (ENV_RUSTFS_GET_DATA_BLOCKS_FIRST_READER_SETUP, Some(data_first)),
                    ("RUSTFS_GET_LOCKSTEP_DATA_SHARDS_ONLY_ENABLE", Some(demand_bound)),
                ],
                async {
                    let bucket = "batch-legacy";
                    let object = "all-shards";
                    let (_dirs, disks, files, payload) = local_batch_quorum_fixture(bucket, object).await;
                    let calls = disk_call_counters::observe(object);
                    let setup = local_batch_quorum_setup(&files, &disks, bucket, object, BitrotReaderSetupMode::ReadQuorum).await;
                    assert_eq!(calls.total(disk_call_counters::KIND_DISK_SHARD_OPEN), 8);
                    assert_eq!(setup.available_shards(), 8);
                    let (output, error) = local_batch_quorum_decode(setup, files[0].erasure.block_size).await;
                    assert!(error.is_none(), "legacy decode failed: {error:?}");
                    assert_eq!(output, payload);
                },
            )
            .await;
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    #[serial_test::serial]
    async fn local_batch_quorum_recovers_missing_truncated_and_bitrot_data() {
        temp_env::async_with_vars(
            [
                (ENV_RUSTFS_GET_DATA_BLOCKS_FIRST_READER_SETUP, Some("true")),
                ("RUSTFS_GET_LOCKSTEP_DATA_SHARDS_ONLY_ENABLE", Some("true")),
            ],
            async {
                for fault in ["missing", "truncated", "bitrot"] {
                    let bucket = "batch-degraded";
                    let object = format!("degraded-{fault}");
                    let (dirs, disks, files, payload) = local_batch_quorum_fixture(bucket, &object).await;
                    let path = dirs[0]
                        .path()
                        .join(bucket)
                        .join(&object)
                        .join(files[0].data_dir.expect("fixture directory").to_string())
                        .join("part.1");
                    match fault {
                        "missing" => tokio::fs::remove_file(&path).await.expect("remove data shard"),
                        "truncated" => tokio::fs::write(&path, b"short").await.expect("truncate data shard"),
                        _ => {
                            let mut bytes = tokio::fs::read(&path).await.expect("read bitrot fixture");
                            bytes[32] ^= 0xff;
                            tokio::fs::write(&path, bytes)
                                .await
                                .expect("corrupt data without changing length");
                        }
                    }
                    let setup =
                        local_batch_quorum_setup(&files, &disks, bucket, &object, BitrotReaderSetupMode::ReadQuorum).await;
                    assert_eq!(setup.available_shards(), 4);
                    if fault == "bitrot" {
                        assert_eq!(setup.attempted_shards(), 4, "bitrot is detected on decode, not pread");
                    } else {
                        assert_eq!(setup.attempted_shards(), 5, "setup reads only one replacement parity shard");
                    }
                    let (output, error) = local_batch_quorum_decode(setup, files[0].erasure.block_size).await;
                    assert!(error.is_none(), "{fault} should recover: {error:?}");
                    assert_eq!(output, payload, "{fault} must reconstruct the exact body");
                }
            },
        )
        .await;
    }

    #[cfg(unix)]
    #[tokio::test]
    #[serial_test::serial]
    async fn local_batch_quorum_keeps_extra_reconstruction_verification_source() {
        temp_env::async_with_vars(
            [
                (ENV_RUSTFS_GET_CODEC_STREAMING_DATA_BLOCKS_FIRST_READER_SETUP, Some("true")),
                ("RUSTFS_GET_LOCKSTEP_DATA_SHARDS_ONLY_ENABLE", Some("true")),
            ],
            async {
                let bucket = "batch-verification";
                let object = "missing-data";
                let (_dirs, mut disks, files, payload) = local_batch_quorum_fixture(bucket, object).await;
                disks[0] = None;
                let calls = disk_call_counters::observe(object);
                let setup =
                    local_batch_quorum_setup(&files, &disks, bucket, object, BitrotReaderSetupMode::VerifyReconstruction).await;
                assert_eq!(setup.available_shards(), 5, "degraded reconstruction needs quorum plus verification");
                assert_eq!(calls.total(disk_call_counters::KIND_DISK_SHARD_OPEN), 5);
                assert!(setup.ready[4] && setup.ready[5], "two parity sources must be available");
                assert!(!setup.attempted[6] && !setup.attempted[7], "unneeded parity stays deferred");
                let (output, error) = local_batch_quorum_decode(setup, files[0].erasure.block_size).await;
                assert!(error.is_none(), "verified reconstruction failed: {error:?}");
                assert_eq!(output, payload);
            },
        )
        .await;
    }

    #[cfg(unix)]
    #[tokio::test]
    #[serial_test::serial]
    async fn local_batch_quorum_fails_without_read_quorum() {
        temp_env::async_with_vars(
            [
                (ENV_RUSTFS_GET_DATA_BLOCKS_FIRST_READER_SETUP, Some("true")),
                ("RUSTFS_GET_LOCKSTEP_DATA_SHARDS_ONLY_ENABLE", Some("true")),
            ],
            async {
                let bucket = "batch-no-quorum";
                let object = "all-data-offline";
                let (_dirs, mut disks, files, _payload) = local_batch_quorum_fixture(bucket, object).await;
                disks[..5].fill(None);
                let setup = local_batch_quorum_setup(&files, &disks, bucket, object, BitrotReaderSetupMode::ReadQuorum).await;
                assert_eq!(setup.available_shards(), 3);
                assert!(!setup.has_setup_quorum(4, 4, BitrotReaderSetupMode::ReadQuorum));
                assert_eq!(setup.deferred_shards(), 0);
                let (output, error) = local_batch_quorum_decode(setup, files[0].erasure.block_size).await;
                assert!(error.is_some(), "insufficient shards must fail closed");
                assert!(output.is_empty(), "no unverified bytes may be emitted");
            },
        )
        .await;
    }

    #[cfg(unix)]
    #[tokio::test]
    #[serial_test::serial]
    async fn local_batch_quorum_recovers_late_bitrot_after_range_offset() {
        temp_env::async_with_vars(
            [
                (ENV_RUSTFS_GET_DATA_BLOCKS_FIRST_READER_SETUP, Some("true")),
                ("RUSTFS_GET_LOCKSTEP_DATA_SHARDS_ONLY_ENABLE", Some("true")),
            ],
            async {
                let bucket = "batch-ranged";
                let object = "late-bitrot";
                let (_dirs, disks) = call_counter_local_disks(bucket, 8).await;
                let erasure = coding::Erasure::new_with_options(4, 4, 64, false);
                let payload: Vec<u8> = (0..192).collect();
                let mut shards = vec![Vec::new(); 8];
                for block in payload.chunks(64) {
                    for (index, shard) in erasure
                        .encode_data(block)
                        .expect("encode range stripe")
                        .into_iter()
                        .enumerate()
                    {
                        let mut writer = coding::BitrotWriterWrapper::new(
                            coding::CustomWriter::new_inline_buffer(),
                            erasure.shard_size(),
                            HashAlgorithm::HighwayHash256S,
                        );
                        writer.write(&shard).await.expect("write range stripe");
                        writer.shutdown().await.expect("finish range stripe");
                        shards[index].extend(writer.into_inline_data().expect("range stripe bytes"));
                    }
                }
                // Corrupt the third stripe; the first requested stripe is healthy.
                shards[0][2 * (32 + erasure.shard_size()) + 32] ^= 0xff;
                let mut files = vec![FileInfo::new(object, 4, 4); 8];
                let data_dir = Uuid::new_v4();
                for ((file, disk), bytes) in files.iter_mut().zip(&disks).zip(shards) {
                    file.data_dir = Some(data_dir);
                    disk.as_ref()
                        .expect("fixture disk")
                        .write_all(bucket, &format!("{object}/{data_dir}/part.1"), Bytes::from(bytes))
                        .await
                        .expect("write multi-stripe shard");
                }
                let calls = disk_call_counters::observe(object);
                let setup = create_bitrot_readers_until_quorum_with_preference(
                    &files,
                    &disks,
                    bucket,
                    object,
                    1,
                    erasure.shard_size(),
                    2 * erasure.shard_size(),
                    erasure.shard_size(),
                    HashAlgorithm::HighwayHash256S,
                    false,
                    true,
                    4,
                    4,
                    BitrotReaderSetupMode::ReadQuorum,
                    false,
                    None,
                    None,
                )
                .await;
                assert_eq!(calls.total(disk_call_counters::KIND_DISK_SHARD_OPEN), 4);
                let mut output = Vec::new();
                let (written, error) = erasure
                    .decode_with_stripe_handles_and_reopeners(
                        &mut output,
                        setup.readers,
                        64,
                        128,
                        payload.len(),
                        None,
                        setup.deferred_stripe_handles,
                        setup.deferred_reopeners,
                    )
                    .await;
                assert!(error.is_none(), "late bitrot must recover from stripe-aligned parity: {error:?}");
                assert_eq!(written, 128);
                assert_eq!(output, payload[64..]);
            },
        )
        .await;
    }

    #[cfg(unix)]
    #[test]
    fn local_batch_read_decisions_follow_the_actual_reader_setup_entry() {
        use crate::test_metrics::CapturingRecorder;

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("reader setup validation runtime");
        let recorder = CapturingRecorder::default();
        let previous = rustfs_io_metrics::get_stage_metrics_enabled();
        rustfs_io_metrics::set_get_stage_metrics_enabled(true);
        metrics::with_local_recorder(&recorder, || {
            runtime.block_on(temp_env::async_with_vars(
                [
                    (rustfs_config::ENV_OBJECT_MMAP_READ_MAX_LENGTH, Some("4")),
                    (rustfs_config::ENV_INTERNODE_PREWARM, Some("false")),
                ],
                async {
                    let bucket = "batch-path-attribution";
                    let object = "object";
                    let (_dirs, disks) = call_counter_local_disks(bucket, 2).await;
                    let data_dir = Uuid::new_v4();
                    let mut files = vec![FileInfo::new(object, 1, 1); 2];
                    for (file, disk) in files.iter_mut().zip(&disks) {
                        file.data_dir = Some(data_dir);
                        disk.as_ref()
                            .expect("local disk")
                            .write_all(bucket, &format!("{object}/{data_dir}/part.1"), Bytes::from_static(b"data"))
                            .await
                            .expect("write batch fixture");
                    }
                    assert_eq!(object_mmap_read_max_length(), 4, "cap must be controlled by this test");
                    for length in [3, 4] {
                        let setup = create_bitrot_readers_until_quorum_with_preference(
                            &files,
                            &disks,
                            bucket,
                            object,
                            1,
                            0,
                            length,
                            4,
                            HashAlgorithm::None,
                            false,
                            true,
                            1,
                            1,
                            BitrotReaderSetupMode::ReadQuorum,
                            false,
                            None,
                            None,
                        )
                        .await;
                        assert_eq!(setup.readers.iter().flatten().count(), 2);
                    }
                    assert!(
                        try_create_bitrot_readers_via_batch_pread(
                            &files,
                            &disks,
                            bucket,
                            object,
                            1,
                            0,
                            5,
                            4,
                            4,
                            HashAlgorithm::None,
                            false,
                            1,
                            1,
                            BitrotReaderSetupMode::ReadQuorum,
                            BitrotReaderSetupStrategy::AllShards,
                        )
                        .await
                        .is_none(),
                        "a read above the adjusted-length cap must fall back"
                    );
                    assert!(
                        try_create_bitrot_readers_via_batch_pread(
                            &files,
                            &disks,
                            bucket,
                            object,
                            1,
                            0,
                            4,
                            4,
                            4,
                            HashAlgorithm::HighwayHash256S,
                            false,
                            1,
                            1,
                            BitrotReaderSetupMode::ReadQuorum,
                            BitrotReaderSetupStrategy::AllShards,
                        )
                        .await
                        .is_none(),
                        "checksum overhead must be included in the read cap"
                    );
                    let mut inline_files = files.clone();
                    inline_files[0].data = Some(Bytes::from_static(b"data"));
                    assert!(
                        try_create_bitrot_readers_via_batch_pread(
                            &inline_files,
                            &disks,
                            bucket,
                            object,
                            1,
                            0,
                            4,
                            4,
                            4,
                            HashAlgorithm::None,
                            false,
                            1,
                            1,
                            BitrotReaderSetupMode::ReadQuorum,
                            BitrotReaderSetupStrategy::AllShards,
                        )
                        .await
                        .is_none()
                    );
                    let mut endpoint = Endpoint::try_from("http://127.0.0.1:1/disk").expect("remote placeholder endpoint");
                    endpoint.is_local = false;
                    let remote = new_disk(
                        &endpoint,
                        &DiskOption {
                            cleanup: false,
                            health_check: false,
                        },
                    )
                    .await
                    .expect("remote placeholder must initialize without a connection");
                    assert!(
                        try_create_bitrot_readers_via_batch_pread(
                            &files,
                            &[Some(remote), None],
                            bucket,
                            object,
                            1,
                            0,
                            4,
                            4,
                            4,
                            HashAlgorithm::None,
                            false,
                            1,
                            1,
                            BitrotReaderSetupMode::ReadQuorum,
                            BitrotReaderSetupStrategy::AllShards,
                        )
                        .await
                        .is_none(),
                        "any remote shard must keep the setup out of the local batch path"
                    );
                    assert!(
                        try_create_bitrot_readers_via_batch_pread(
                            &files,
                            &disks,
                            bucket,
                            "../outside",
                            1,
                            0,
                            4,
                            4,
                            4,
                            HashAlgorithm::None,
                            false,
                            1,
                            1,
                            BitrotReaderSetupMode::ReadQuorum,
                            BitrotReaderSetupStrategy::AllShards,
                        )
                        .await
                        .is_none()
                    );
                    let missing = vec![None, None];
                    assert!(
                        try_create_bitrot_readers_via_batch_pread(
                            &files,
                            &missing,
                            bucket,
                            object,
                            1,
                            0,
                            4,
                            4,
                            4,
                            HashAlgorithm::None,
                            false,
                            1,
                            1,
                            BitrotReaderSetupMode::ReadQuorum,
                            BitrotReaderSetupStrategy::AllShards,
                        )
                        .await
                        .is_none()
                    );
                    for (use_mmap, policy) in [
                        (false, crate::set_disk::GetObjectReadPolicy::Default),
                        (true, crate::set_disk::GetObjectReadPolicy::CopySource),
                    ] {
                        crate::set_disk::with_get_object_read_policy(policy, async {
                            create_bitrot_readers_until_quorum_with_preference(
                                &files,
                                &missing,
                                bucket,
                                object,
                                1,
                                0,
                                4,
                                4,
                                HashAlgorithm::None,
                                false,
                                use_mmap,
                                1,
                                1,
                                BitrotReaderSetupMode::ReadQuorum,
                                false,
                                None,
                                None,
                            )
                            .await;
                        })
                        .await;
                    }
                },
            ));
        });
        rustfs_io_metrics::set_get_stage_metrics_enabled(previous);
        let metric = "rustfs_io_get_object_local_batch_decisions_total";
        for (decision, expected) in [
            ("selected", 2),
            ("read_cap_exceeded", 2),
            ("inline_data", 1),
            ("invalid_path", 1),
            ("non_local_shard", 1),
            ("no_local_shards", 1),
            ("mmap_disabled", 1),
            ("copy_source", 1),
        ] {
            assert_eq!(recorder.counter_value(metric, &[("decision", decision)]), expected, "{decision}");
        }
        assert_eq!(
            recorder.counter_value("rustfs_io_get_object_local_batch_shards_total", &[("outcome", "success")]),
            2
        );
        assert_eq!(recorder.counter_value("rustfs_io_get_object_local_batch_read_bytes_total", &[]), 7);
        assert_eq!(recorder.histogram_sample_count("rustfs_io_get_object_local_batch_prepare_seconds"), 8);
    }

    #[cfg(unix)]
    #[test]
    #[serial_test::serial]
    fn in_flight_read_budget_falls_back_to_streaming_and_reclaims_on_drop() {
        use crate::set_disk::core::read_budget::global_in_flight_read_budget;

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("in-flight read budget test runtime");

        runtime.block_on(temp_env::async_with_vars(
            [
                (rustfs_config::ENV_OBJECT_MMAP_READ_MAX_LENGTH, Some("65536")),
                (rustfs_config::ENV_OBJECT_MMAP_READ_MAX_INFLIGHT_BYTES, Some("4096")),
                (rustfs_config::ENV_INTERNODE_PREWARM, Some("false")),
            ],
            async {
                let budget = global_in_flight_read_budget();
                assert_eq!(budget.in_flight_bytes(), 0, "budget must start clean");

                let bucket = "in-flight-read-budget";
                let object = "object";
                let (_dirs, disks) = call_counter_local_disks(bucket, 2).await;
                let data_dir = Uuid::new_v4();
                let payload = vec![0x5a_u8; 4096];
                let mut files = vec![FileInfo::new(object, 1, 1); 2];
                for (file, disk) in files.iter_mut().zip(&disks) {
                    file.data_dir = Some(data_dir);
                    disk.as_ref()
                        .expect("local disk")
                        .write_all(bucket, &format!("{object}/{data_dir}/part.1"), Bytes::from(payload.clone()))
                        .await
                        .expect("write shard fixture");
                }

                // First read consumes the 4096-byte data shard via batch pread
                // (parity shard stays deferred), filling the exact 4096-byte budget.
                let first = create_bitrot_readers_until_quorum_with_preference(
                    &files,
                    &disks,
                    bucket,
                    object,
                    1,
                    0,
                    payload.len(),
                    payload.len(),
                    HashAlgorithm::None,
                    false,
                    true,
                    1,
                    1,
                    BitrotReaderSetupMode::ReadQuorum,
                    false,
                    None,
                    None,
                )
                .await;
                assert!(
                    matches!(
                        first.readers[0].as_ref().expect("data shard reader").inner_ref(),
                        ShardReader::InMemory(_)
                    ),
                    "first read under budget must keep the batch pread InMemory fast path"
                );
                assert_eq!(
                    budget.in_flight_bytes(),
                    4096,
                    "unread in-memory shard reader must charge the process-wide budget"
                );

                // Second concurrent unread read exceeds budget -> must fall back to streaming
                // without overshooting the budget and still return intact shard bytes.
                let mut second = create_bitrot_readers_until_quorum_with_preference(
                    &files,
                    &disks,
                    bucket,
                    object,
                    1,
                    0,
                    payload.len(),
                    payload.len(),
                    HashAlgorithm::None,
                    false,
                    true,
                    1,
                    1,
                    BitrotReaderSetupMode::ReadQuorum,
                    false,
                    None,
                    None,
                )
                .await;
                assert!(first.data_shards_budgeted);
                assert!(!second.data_shards_budgeted);
                assert_eq!(budget.in_flight_bytes(), 4096, "exhausted budget must never overshoot");
                assert!(
                    second
                        .readers
                        .iter()
                        .flatten()
                        .all(|reader| !matches!(reader.inner_ref(), ShardReader::InMemory(_))),
                    "concurrent read when budget is exhausted must fall back to streaming readers"
                );
                let mut streamed = vec![0u8; payload.len()];
                let read_n = second.readers[0]
                    .as_mut()
                    .expect("streaming reader must be present")
                    .read(&mut streamed)
                    .await
                    .expect("fallback streaming reader must serve exact bytes");
                assert_eq!(read_n, payload.len());
                assert_eq!(streamed, payload);
                drop(second);

                // Dropping/cancelling the unread first reader must immediately reclaim all bytes.
                drop(first);
                assert_eq!(
                    budget.in_flight_bytes(),
                    0,
                    "dropping unread readers must immediately release reserved budget"
                );

                // After reclamation, subsequent reads resume the InMemory batch fast path.
                let third = create_bitrot_readers_until_quorum_with_preference(
                    &files,
                    &disks,
                    bucket,
                    object,
                    1,
                    0,
                    payload.len(),
                    payload.len(),
                    HashAlgorithm::None,
                    false,
                    true,
                    1,
                    1,
                    BitrotReaderSetupMode::ReadQuorum,
                    false,
                    None,
                    None,
                )
                .await;
                assert!(
                    matches!(
                        third.readers[0].as_ref().expect("data shard reader").inner_ref(),
                        ShardReader::InMemory(_)
                    ),
                    "after drop reclamation, batch pread fast path must be re-admitted"
                );
                assert_eq!(budget.in_flight_bytes(), 4096);
                drop(third);
                assert_eq!(budget.in_flight_bytes(), 0);
            },
        ));
    }

    #[cfg(unix)]
    #[test]
    #[serial_test::serial]
    fn zero_in_flight_read_budget_forces_streaming_fallback() {
        use crate::set_disk::core::read_budget::global_in_flight_read_budget;

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("zero budget test runtime");

        runtime.block_on(temp_env::async_with_vars(
            [
                (rustfs_config::ENV_OBJECT_MMAP_READ_MAX_LENGTH, Some("65536")),
                (rustfs_config::ENV_OBJECT_MMAP_READ_MAX_INFLIGHT_BYTES, Some("0")),
                (rustfs_config::ENV_INTERNODE_PREWARM, Some("false")),
            ],
            async {
                let budget = global_in_flight_read_budget();
                let bucket = "zero-in-flight-budget";
                let object = "object";
                let (_dirs, disks) = call_counter_local_disks(bucket, 2).await;
                let data_dir = Uuid::new_v4();
                let mut files = vec![FileInfo::new(object, 1, 1); 2];
                for (file, disk) in files.iter_mut().zip(&disks) {
                    file.data_dir = Some(data_dir);
                    disk.as_ref()
                        .expect("local disk")
                        .write_all(bucket, &format!("{object}/{data_dir}/part.1"), Bytes::from_static(b"abcd"))
                        .await
                        .expect("write shard fixture");
                }

                let setup = create_bitrot_readers_until_quorum_with_preference(
                    &files,
                    &disks,
                    bucket,
                    object,
                    1,
                    0,
                    4,
                    4,
                    HashAlgorithm::None,
                    false,
                    true,
                    1,
                    1,
                    BitrotReaderSetupMode::ReadQuorum,
                    false,
                    None,
                    None,
                )
                .await;
                assert_eq!(budget.in_flight_bytes(), 0);
                assert!(
                    setup
                        .readers
                        .iter()
                        .flatten()
                        .all(|reader| !matches!(reader.inner_ref(), ShardReader::InMemory(_))),
                    "zero in-flight budget must force streaming readers"
                );
            },
        ));
    }

    async fn reopen_local_disk(dir: &TempDir) -> DiskStore {
        let endpoint =
            Endpoint::try_from(dir.path().to_str().expect("tempdir path should be utf8")).expect("endpoint should parse");
        new_disk(
            &endpoint,
            &DiskOption {
                cleanup: false,
                health_check: false,
            },
        )
        .await
        .expect("disk should reopen from the same tempdir")
    }

    async fn prepare_rename_source_dirs(dirs: &[TempDir], disks: &[Option<DiskStore>], source: &str) {
        for (dir, disk) in dirs.iter().zip(disks.iter()) {
            let Some(disk) = disk else {
                continue;
            };
            match disk.make_volume(RUSTFS_META_TMP_BUCKET).await {
                Ok(()) | Err(DiskError::VolumeExists) => {}
                Err(err) => panic!("temporary metadata volume should be available: {err:?}"),
            }
            std::fs::create_dir_all(dir.path().join(RUSTFS_META_TMP_BUCKET).join(source))
                .expect("rename staging source dir should be created");
        }
    }

    #[test]
    fn metadata_slowtail_fault_delay_parses_and_filters_request() {
        temp_env::with_vars(
            [
                (ENV_RUSTFS_GET_METADATA_SLOWTAIL_FAULT_DELAY_MS, Some("25")),
                (ENV_RUSTFS_GET_METADATA_SLOWTAIL_FAULT_DISKS, Some("1,3")),
                (ENV_RUSTFS_GET_METADATA_SLOWTAIL_FAULT_BUCKET, Some("bench-bucket")),
                (ENV_RUSTFS_GET_METADATA_SLOWTAIL_FAULT_OBJECT_PREFIX, Some("objects/")),
            ],
            || {
                assert_eq!(
                    get_metadata_slowtail_fault_delay("bench-bucket", "objects/000001", 3, true),
                    Some(Duration::from_millis(25))
                );
                assert!(get_metadata_slowtail_fault_delay("bench-bucket", "objects/000001", 2, true).is_none());
                assert!(get_metadata_slowtail_fault_delay("other-bucket", "objects/000001", 3, true).is_none());
                assert!(get_metadata_slowtail_fault_delay("bench-bucket", "other/000001", 3, true).is_none());
                assert!(get_metadata_slowtail_fault_delay("bench-bucket", "objects/000001", 3, false).is_none());
            },
        );
    }

    #[test]
    fn metadata_slowtail_fault_delay_disables_invalid_disk_list() {
        temp_env::with_vars(
            [
                (ENV_RUSTFS_GET_METADATA_SLOWTAIL_FAULT_DELAY_MS, Some("25")),
                (ENV_RUSTFS_GET_METADATA_SLOWTAIL_FAULT_DISKS, Some("1,nope")),
            ],
            || {
                assert!(get_metadata_slowtail_fault_delay("bucket", "object", 1, true).is_none());
            },
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn metadata_slowtail_fault_delays_only_data_read_metadata_task() {
        const DISKS: usize = 4;
        let bucket = "metadata-slowtail-fault-bucket";
        let object = "objects/metadata-slowtail-fault-object";
        let (dirs, disks) = call_counter_local_disks(bucket, DISKS).await;
        install_metadata_fanout_fileinfo(&disks, bucket, object, None).await;

        temp_env::async_with_vars(
            [
                (ENV_RUSTFS_GET_METADATA_EARLY_STOP_ENABLE, Some("false")),
                (ENV_RUSTFS_GET_METADATA_SLOWTAIL_FAULT_DELAY_MS, Some("150")),
                (ENV_RUSTFS_GET_METADATA_SLOWTAIL_FAULT_DISKS, Some("3")),
                (ENV_RUSTFS_GET_METADATA_SLOWTAIL_FAULT_BUCKET, Some(bucket)),
                (ENV_RUSTFS_GET_METADATA_SLOWTAIL_FAULT_OBJECT_PREFIX, Some("objects/")),
            ],
            async {
                let calls = disk_call_counters::observe(object);
                let read_without_data =
                    SetDisks::read_all_fileinfo_observed(&disks, bucket, bucket, object, "", false, false, false, true, 2);
                let (_, _, diagnostics) = tokio::time::timeout(Duration::from_secs(2), read_without_data)
                    .await
                    .expect("non-data metadata fanout should complete")
                    .expect("metadata fanout without read_data should resolve");
                assert_eq!(diagnostics.total_responses(), DISKS);
                assert_eq!(
                    calls.total(disk_call_counters::KIND_METADATA_SLOWTAIL_FAULT),
                    0,
                    "non-data metadata fanout must not apply the data-read slowtail hook"
                );

                let read_with_data =
                    SetDisks::read_all_fileinfo_observed(&disks, bucket, bucket, object, "", true, false, false, true, 2);
                let (parts_metadata, errs, diagnostics) = tokio::time::timeout(Duration::from_secs(2), read_with_data)
                    .await
                    .expect("injected slowtail should eventually complete")
                    .expect("data-read metadata fanout should resolve");
                assert_eq!(parts_metadata.iter().filter(|fi| fi.name == object).count(), DISKS);
                assert!(errs.iter().all(Option::is_none));
                assert_eq!(diagnostics.total_responses(), DISKS);
                assert_eq!(
                    calls.total(disk_call_counters::KIND_METADATA_SLOWTAIL_FAULT),
                    1,
                    "exactly one data-read metadata task should apply the slowtail hook"
                );
                assert_eq!(
                    calls.for_disk(disk_call_counters::KIND_METADATA_SLOWTAIL_FAULT, 3),
                    1,
                    "the configured slow disk should apply the slowtail hook exactly once"
                );
            },
        )
        .await;

        drop(dirs);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn metadata_slowtail_fault_delays_early_stop_metadata_task() {
        const DISKS: usize = 4;
        const SLOWTAIL_DELAY: Duration = Duration::from_millis(150);
        let bucket = "metadata-slowtail-early-stop-bucket";
        let (dirs, disks) = call_counter_local_disks(bucket, DISKS).await;
        let delay_ms = SLOWTAIL_DELAY.as_millis().to_string();

        temp_env::async_with_vars(
            [
                (ENV_RUSTFS_GET_METADATA_TWO_PHASE_READ_PLAN_ENABLE, Some("false")),
                (ENV_RUSTFS_GET_METADATA_EARLY_STOP_ENABLE, Some("true")),
                (ENV_RUSTFS_GET_METADATA_DATA_READ_EARLY_STOP_ENABLE, Some("true")),
                (ENV_RUSTFS_GET_METADATA_EARLY_STOP_BOUNDED_FANOUT, Some("false")),
                (ENV_RUSTFS_GET_METADATA_SLOWTAIL_FAULT_DELAY_MS, Some(delay_ms.as_str())),
                (ENV_RUSTFS_GET_METADATA_SLOWTAIL_FAULT_DISKS, Some("3")),
                (ENV_RUSTFS_GET_METADATA_SLOWTAIL_FAULT_BUCKET, Some(bucket)),
                (ENV_RUSTFS_GET_METADATA_SLOWTAIL_FAULT_OBJECT_PREFIX, Some("objects/")),
            ],
            async {
                // Both reads need the fourth reply. At EC2, no three drives agree on a generation.
                for (object, parity, drives_per_generation) in [
                    ("objects/metadata-slowtail-early-stop-object", 0, DISKS),
                    ("objects/metadata-slowtail-split-generations", 2, DISKS / 2),
                ] {
                    for generation in disks.chunks(drives_per_generation) {
                        install_metadata_fanout_fileinfo(generation, bucket, object, None).await;
                    }
                    let slow_fault = rename_fanout_barrier::arm(object, 3, rename_fanout_barrier::PHASE_METADATA_SLOWTAIL_FAULT);
                    let calls = disk_call_counters::observe(object);
                    let tracker = rename_fanout_barrier::observe_tasks(object);
                    let disks_for_read = disks.clone();
                    let mut read_with_data = tokio::spawn(async move {
                        SetDisks::read_all_fileinfo_observed(
                            &disks_for_read,
                            bucket,
                            bucket,
                            object,
                            "",
                            true,
                            false,
                            false,
                            true,
                            parity,
                        )
                        .await
                    });
                    tokio::time::timeout(BARRIER_PAUSE_GUARD, slow_fault.wait_until_paused())
                        .await
                        .expect("slow metadata task should reach the injected fault");
                    assert!(!read_with_data.is_finished(), "the required slow response must still be pending");
                    assert_eq!(calls.for_disk(disk_call_counters::KIND_METADATA_SLOWTAIL_FAULT, 3), 1);
                    let released_at = std::time::Instant::now();
                    slow_fault.release();
                    let (parts_metadata, errs, diagnostics) = tokio::time::timeout(Duration::from_secs(2), &mut read_with_data)
                        .await
                        .expect("injected early-stop slowtail should eventually complete")
                        .expect("early-stop metadata task should join")
                        .expect("early-stop metadata fanout should resolve");
                    assert!(released_at.elapsed() >= SLOWTAIL_DELAY, "the configured fault delay must be honored");
                    assert_eq!(parts_metadata.iter().filter(|fi| fi.name == object).count(), DISKS);
                    assert!(errs.iter().all(Option::is_none));
                    assert_eq!(diagnostics.total_responses(), DISKS);
                    assert_eq!(tracker.running(), 0, "all metadata tasks should be drained");
                }
            },
        )
        .await;

        drop(dirs);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn metadata_slowtail_fault_gate_stops_before_unneeded_tail() {
        const DISKS: usize = 4;
        let bucket = "metadata-slowtail-gated-bucket";
        let object = "objects/metadata-slowtail-gated-object";
        let (dirs, disks) = call_counter_local_disks(bucket, DISKS).await;
        install_mapped_metadata_fanout_fileinfo(&disks, bucket, object).await;
        let order = bounded_metadata_fanout_order(bucket, object, DISKS, 2);
        let slow_disk = *order.get(3).expect("four-disk fanout should have a deferred tail disk");
        let slow_disk_env = slow_disk.to_string();

        temp_env::async_with_vars(
            [
                (ENV_RUSTFS_GET_METADATA_TWO_PHASE_READ_PLAN_ENABLE, Some("true")),
                (ENV_RUSTFS_GET_METADATA_EARLY_STOP_ENABLE, Some("true")),
                (ENV_RUSTFS_GET_METADATA_DATA_READ_EARLY_STOP_ENABLE, Some("true")),
                (ENV_RUSTFS_GET_METADATA_EARLY_STOP_BOUNDED_FANOUT, Some("true")),
                (ENV_RUSTFS_GET_METADATA_SLOWTAIL_FAULT_DELAY_MS, Some("150")),
                (ENV_RUSTFS_GET_METADATA_SLOWTAIL_FAULT_DISKS, Some(slow_disk_env.as_str())),
                (ENV_RUSTFS_GET_METADATA_SLOWTAIL_FAULT_BUCKET, Some(bucket)),
                (ENV_RUSTFS_GET_METADATA_SLOWTAIL_FAULT_OBJECT_PREFIX, Some("objects/")),
            ],
            async {
                let calls = disk_call_counters::observe(object);
                let read_with_data =
                    SetDisks::read_all_fileinfo_observed(&disks, bucket, bucket, object, "", true, false, false, true, 2);
                let (parts_metadata, errs, diagnostics) = tokio::time::timeout(Duration::from_millis(500), read_with_data)
                    .await
                    .expect("gated metadata read should stop before the deferred slow tail")
                    .expect("gated metadata fanout should resolve");
                assert!(parts_metadata.iter().filter(|fi| fi.name == object).count() >= 3);
                assert!(errs.iter().all(Option::is_none));
                assert!(diagnostics.total_responses() < DISKS);
                assert_eq!(calls.total(disk_call_counters::KIND_METADATA_SLOWTAIL_FAULT), 0);
            },
        )
        .await;

        drop(dirs);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn metadata_slowtail_fault_gate_hedges_an_initial_slow_data_shard() {
        const DISKS: usize = 4;
        let bucket = "metadata-slowtail-gated-initial-bucket";
        let object = "objects/metadata-slowtail-gated-initial-object";
        let (dirs, disks) = call_counter_local_disks(bucket, DISKS).await;
        install_mapped_metadata_fanout_fileinfo(&disks, bucket, object).await;
        let order = bounded_metadata_fanout_order(bucket, object, DISKS, 2);
        let slow_disk = *order.get(1).expect("four-disk fanout should have an initial data disk");
        let spare_disk = *order.get(3).expect("four-disk fanout should have a spare disk");
        let slow_disk_env = slow_disk.to_string();

        temp_env::async_with_vars(
            [
                (ENV_RUSTFS_GET_METADATA_TWO_PHASE_READ_PLAN_ENABLE, Some("true")),
                (ENV_RUSTFS_GET_METADATA_EARLY_STOP_ENABLE, Some("true")),
                (ENV_RUSTFS_GET_METADATA_DATA_READ_EARLY_STOP_ENABLE, Some("true")),
                (ENV_RUSTFS_GET_METADATA_EARLY_STOP_BOUNDED_FANOUT, Some("true")),
                (ENV_RUSTFS_GET_METADATA_SLOWTAIL_FAULT_DELAY_MS, Some("500")),
                (ENV_RUSTFS_GET_METADATA_SLOWTAIL_FAULT_DISKS, Some(slow_disk_env.as_str())),
                (ENV_RUSTFS_GET_METADATA_SLOWTAIL_FAULT_BUCKET, Some(bucket)),
                (ENV_RUSTFS_GET_METADATA_SLOWTAIL_FAULT_OBJECT_PREFIX, Some("objects/")),
            ],
            async {
                let slow_fault =
                    rename_fanout_barrier::arm(object, slow_disk, rename_fanout_barrier::PHASE_METADATA_SLOWTAIL_FAULT);
                // Park the initial healthy reads until the slowtail hook is active,
                // so cancellation cannot race ahead of fault injection on a busy runner.
                let initial_reads = order
                    .iter()
                    .take(DISKS - 1)
                    .copied()
                    .filter(|&index| index != slow_disk)
                    .map(|index| rename_fanout_barrier::arm(object, index, rename_fanout_barrier::PHASE_READ_VERSION))
                    .collect::<Vec<_>>();
                let calls = disk_call_counters::observe(object);
                let tracker = rename_fanout_barrier::observe_tasks(object);
                let disks_for_read = disks.clone();
                let mut read = tokio::spawn(async move {
                    SetDisks::read_all_fileinfo_observed(&disks_for_read, bucket, bucket, object, "", true, false, false, true, 2)
                        .await
                });
                tokio::time::timeout(BARRIER_PAUSE_GUARD, slow_fault.wait_until_paused())
                    .await
                    .expect("initial slow shard should reach the slowtail fault hook");
                for initial_read in &initial_reads {
                    initial_read.release();
                }

                // Keep the slow shard parked: only a successful hedge can finish
                // this read. The timeout bounds a hang, not disk or scheduler latency.
                let (parts_metadata, errs, diagnostics) = tokio::time::timeout(BARRIER_PAUSE_GUARD, &mut read)
                    .await
                    .expect("gated metadata read should hedge the paused initial slow shard")
                    .expect("metadata read task should join")
                    .expect("gated metadata fanout should resolve");
                assert_eq!(parts_metadata.iter().filter(|fi| fi.name == object).count(), DISKS - 1);
                assert!(parts_metadata[slow_disk].name.is_empty(), "the slow shard must not supply a response");
                assert_eq!(parts_metadata[spare_disk].name, object);
                assert!(errs.iter().all(Option::is_none));
                assert_eq!(diagnostics.total_responses(), DISKS - 1);
                assert_eq!(calls.for_disk(disk_call_counters::KIND_METADATA_SLOWTAIL_FAULT, slow_disk), 1);
                assert_eq!(calls.for_disk(disk_call_counters::KIND_READ_VERSION, spare_disk), 1);
                assert_eq!(tracker.running(), 0, "early-stop must cancel and drain the paused slow shard");
            },
        )
        .await;

        drop(dirs);
    }

    /// A missing key stops waiting for a hung drive once a strict majority of
    /// the set reports it absent, on the early-stop fan-out (locked HEAD/GET)
    /// and the full-wait fan-out (unlocked pool lookups). The hung drive is
    /// left unanswered, legacy readers see it as unavailable, and the reducer
    /// answers FileNotFound.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn missing_key_lookup_stops_waiting_for_a_hung_drive_once_absence_is_decided() {
        use crate::set_disk::core::metadata_quorum::decided_absence_quorum;
        use crate::set_disk::metadata::MetadataQuorumFailure;
        const DISKS: usize = 12;
        const PARITY: usize = 2;
        let bucket = "absence-cutoff-bucket";
        let (dirs, disks) = call_counter_local_disks(bucket, DISKS).await;
        // Pin the early-stop flags so `allow_early_stop = true` really takes
        // the bounded early-stop fan-out.
        temp_env::async_with_vars(
            [
                (ENV_RUSTFS_GET_METADATA_EARLY_STOP_ENABLE, Some("true")),
                (ENV_RUSTFS_GET_METADATA_EARLY_STOP_BOUNDED_FANOUT, Some("true")),
            ],
            async {
                for allow_early_stop in [true, false] {
                    let object = format!("missing/absence-cutoff-{allow_early_stop}");
                    // The first drive the bounded fan-out dispatches hangs on every path.
                    let hung_disk = bounded_metadata_fanout_order(bucket, &object, DISKS, PARITY)[0];
                    let hung = rename_fanout_barrier::arm(&object, hung_disk, rename_fanout_barrier::PHASE_READ_VERSION);
                    let tracker = rename_fanout_barrier::observe_tasks(&object);
                    let calls = disk_call_counters::observe(&object);
                    let result = tokio::time::timeout(
                        BARRIER_PAUSE_GUARD,
                        SetDisks::read_metadata_for_object_lookup(
                            &disks,
                            bucket,
                            &object,
                            "",
                            true,
                            false,
                            allow_early_stop,
                            false,
                            PARITY,
                            MetadataBatching::Disabled,
                            AbsencePolicy::ReturnWhenDecided,
                        ),
                    )
                    .await
                    .expect("a decided absence must not wait for the hung drive")
                    .expect("metadata fan-out should resolve");
                    assert!(hung.is_paused(), "the hung drive must have been dispatched");
                    assert_eq!(calls.for_disk(disk_call_counters::KIND_READ_VERSION, hung_disk), 1);
                    assert!(
                        result.slots[hung_disk].result.is_none(),
                        "the hung drive is left pending, not timed out (early_stop={allow_early_stop})"
                    );
                    assert!(
                        result
                            .slots
                            .iter()
                            .all(|slot| matches!(slot.result, None | Some(Err(DiskError::FileNotFound)))),
                        "only absences and pending drives: {:?}",
                        result.slots
                    );
                    let absent = result
                        .slots
                        .iter()
                        .filter(|slot| matches!(slot.result, Some(Err(DiskError::FileNotFound))))
                        .count();
                    assert!(absent >= decided_absence_quorum(DISKS, PARITY));
                    if allow_early_stop {
                        assert_eq!(tracker.running(), 0, "the early-stop fan-out drains its cancelled reads");
                    }
                    let (parts, errs, _) = result.into_legacy();
                    assert_eq!(errs[hung_disk], Some(DiskError::Timeout), "an unanswered drive is unavailable");
                    assert!(matches!(
                        SetDisks::evaluate_object_quorum(&parts, &errs, PARITY),
                        Err(MetadataQuorumFailure::DiskReplies(DiskError::FileNotFound))
                    ));
                    drop(hung);
                }
            },
        )
        .await;
        drop(dirs);
    }

    /// Without the cutoff (for example, replication proxy lookups), the
    /// full-wait fan-out keeps waiting for a hung drive and records its answer,
    /// and the early-stop fan-out keeps its post-quorum straggler grace.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn missing_key_lookup_without_absence_cutoff_keeps_waiting_for_a_hung_drive() {
        const DISKS: usize = 12;
        const PARITY: usize = 2;
        let bucket = "absence-cutoff-off-bucket";
        let (dirs, disks) = call_counter_local_disks(bucket, DISKS).await;

        let object = "missing/absence-cutoff-off-full-wait".to_string();
        let hung = rename_fanout_barrier::arm(&object, 0, rename_fanout_barrier::PHASE_READ_VERSION);
        let disks_for_read = disks.clone();
        let object_for_read = object.clone();
        let mut read = tokio::spawn(async move {
            SetDisks::read_metadata_for_object_lookup(
                &disks_for_read,
                bucket,
                &object_for_read,
                "",
                true,
                false,
                false,
                false,
                PARITY,
                MetadataBatching::Disabled,
                AbsencePolicy::Wait,
            )
            .await
        });
        tokio::time::timeout(BARRIER_PAUSE_GUARD, hung.wait_until_paused())
            .await
            .expect("the hung drive should be dispatched");
        // Longer than both straggler graces; the absence cutoff would have
        // returned as soon as seven drives answered.
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(600), &mut read)
                .await
                .is_err(),
            "the full-wait fan-out must wait for the hung drive without the cutoff"
        );
        hung.release();
        let result = tokio::time::timeout(BARRIER_PAUSE_GUARD, read)
            .await
            .expect("released drive should let the read finish")
            .expect("metadata read task should join")
            .expect("metadata fan-out should resolve");
        assert!(result.is_complete());
        assert!(matches!(result.slots[0].result, Some(Err(DiskError::FileNotFound))));

        temp_env::async_with_vars(
            [
                (ENV_RUSTFS_GET_METADATA_EARLY_STOP_ENABLE, Some("true")),
                (ENV_RUSTFS_GET_METADATA_EARLY_STOP_BOUNDED_FANOUT, Some("true")),
            ],
            async {
                let object = "missing/absence-cutoff-off-early-stop".to_string();
                let hung_disk = bounded_metadata_fanout_order(bucket, &object, DISKS, PARITY)[0];
                let hung = rename_fanout_barrier::arm(&object, hung_disk, rename_fanout_barrier::PHASE_READ_VERSION);
                let started = std::time::Instant::now();
                let result = tokio::time::timeout(
                    BARRIER_PAUSE_GUARD,
                    SetDisks::read_metadata_for_object_lookup(
                        &disks,
                        bucket,
                        &object,
                        "",
                        true,
                        false,
                        true,
                        false,
                        PARITY,
                        MetadataBatching::Disabled,
                        AbsencePolicy::Wait,
                    ),
                )
                .await
                .expect("the straggler grace bounds the wait")
                .expect("metadata fan-out should resolve");
                // The absence cutoff would return without sleeping; only the
                // straggler grace can release this read.
                assert!(
                    started.elapsed() >= crate::set_disk::core::metadata_read::METADATA_POST_QUORUM_STRAGGLER_GRACE,
                    "without the cutoff the hung drive is cut off by the straggler grace, after {:?}",
                    started.elapsed()
                );
                assert!(result.slots[hung_disk].result.is_none());
                drop(hung);
            },
        )
        .await;
        drop(dirs);
    }

    /// The full-wait fan-out (unlocked pool lookups) counts an absence cutoff
    /// as a `not_found` early stop, with the drives it stopped waiting for as
    /// saved responses, like the early-stop fan-out.
    #[test]
    #[serial_test::serial]
    fn full_wait_absence_cutoff_records_a_not_found_early_stop() {
        use crate::test_metrics::CapturingRecorder;
        const DISKS: usize = 12;
        const PARITY: usize = 2;
        let bucket = "absence-cutoff-metrics-bucket";
        let object = "missing/absence-cutoff-metrics";
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("absence cutoff metrics runtime");
        let recorder = CapturingRecorder::default();
        let previous = rustfs_io_metrics::get_stage_metrics_enabled();
        rustfs_io_metrics::set_get_stage_metrics_enabled(true);
        let cancelled = metrics::with_local_recorder(&recorder, || {
            runtime.block_on(async {
                let (dirs, disks) = call_counter_local_disks(bucket, DISKS).await;
                let hung = rename_fanout_barrier::arm(object, 0, rename_fanout_barrier::PHASE_READ_VERSION);
                let result = tokio::time::timeout(
                    BARRIER_PAUSE_GUARD,
                    SetDisks::read_metadata_for_object_lookup(
                        &disks,
                        bucket,
                        object,
                        "",
                        true,
                        false,
                        false,
                        false,
                        PARITY,
                        MetadataBatching::Disabled,
                        AbsencePolicy::ReturnWhenDecided,
                    ),
                )
                .await
                .expect("a decided absence must not wait for the hung drive")
                .expect("metadata fan-out should resolve");
                drop(hung);
                drop(dirs);
                result.slots.iter().filter(|slot| slot.result.is_none()).count()
            })
        });
        rustfs_io_metrics::set_get_stage_metrics_enabled(previous);
        assert!(cancelled >= 1, "the hung drive is left unanswered");
        assert_eq!(
            recorder.counter_value(
                "rustfs_io_get_object_metadata_early_stop_total",
                &[
                    ("path", GET_OBJECT_PATH_LEGACY_DUPLEX),
                    ("decision", "hit"),
                    ("reason", crate::diagnostics::get::GET_METADATA_EARLY_STOP_REASON_NOT_FOUND),
                ],
            ),
            1
        );
        assert_eq!(
            recorder.histogram_values(
                "rustfs_io_get_object_metadata_early_stop_saved_responses",
                &[("path", GET_OBJECT_PATH_LEGACY_DUPLEX)],
            ),
            vec![cancelled as f64]
        );
        assert_eq!(
            recorder.histogram_values(
                "rustfs_io_get_object_metadata_fanout_cancelled",
                &[("path", GET_OBJECT_PATH_LEGACY_DUPLEX)],
            ),
            vec![cancelled as f64]
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn metadata_read_hedges_and_completes_sub_second_when_four_of_twelve_drives_hang() {
        const DISKS: usize = 12;
        const PARITY: usize = 4;
        let bucket = "metadata-sigstop-3x4-bucket";
        let object = "objects/sigstop-3x4-object";
        let (dirs, disks) = call_counter_local_disks(bucket, DISKS).await;

        // Install a 12-disk (8 data + 4 parity) non-inline object matching a 3x4 set.
        let version_id = Uuid::new_v4();
        let data_dir = Uuid::from_u128(0x3390_0000_0000_0001);
        let mod_time = OffsetDateTime::now_utc();
        let distribution = FileInfo::new(&metadata_distribution_key(bucket, object), 8, 4)
            .erasure
            .distribution;
        for (slot, disk) in disks.iter().enumerate() {
            let disk = disk.as_ref().expect("local disk");
            disk.write_all(bucket, &format!("{object}/{data_dir}/part.1"), Bytes::from_static(b"x"))
                .await
                .expect("seed 12-disk part.1");
            let mut fi = FileInfo::new(object, 8, 4);
            fi.volume = bucket.to_string();
            fi.name = object.to_string();
            fi.size = 256 * 1024;
            fi.version_id = Some(version_id);
            fi.is_latest = true;
            fi.mod_time = Some(mod_time);
            fi.erasure.index = distribution[slot];
            fi.erasure.distribution = distribution.clone();
            fi.erasure.block_size = 1024 * 1024;
            fi.data_dir = Some(data_dir);
            fi.metadata.insert("etag".to_string(), "deadbeef".to_string());
            fi.add_object_part(1, "deadbeef".to_string(), 256 * 1024, fi.mod_time, 256 * 1024, None, None);
            disk.write_metadata(bucket, bucket, object, fi)
                .await
                .expect("seed 12-disk metadata");
        }

        // Simulate 1 SIGSTOP'd node in 3x4 owning 4 drives (indices 0, 1, 2, 3) hanging for 5000ms.
        temp_env::async_with_vars(
            [
                (ENV_RUSTFS_GET_METADATA_TWO_PHASE_READ_PLAN_ENABLE, Some("true")),
                (ENV_RUSTFS_GET_METADATA_EARLY_STOP_ENABLE, Some("true")),
                (ENV_RUSTFS_GET_METADATA_DATA_READ_EARLY_STOP_ENABLE, Some("true")),
                (ENV_RUSTFS_GET_METADATA_EARLY_STOP_BOUNDED_FANOUT, Some("true")),
                (ENV_RUSTFS_GET_METADATA_SLOWTAIL_FAULT_DELAY_MS, Some("5000")),
                (ENV_RUSTFS_GET_METADATA_SLOWTAIL_FAULT_DISKS, Some("0,1,2,3")),
                (ENV_RUSTFS_GET_METADATA_SLOWTAIL_FAULT_BUCKET, Some(bucket)),
                (ENV_RUSTFS_GET_METADATA_SLOWTAIL_FAULT_OBJECT_PREFIX, Some("objects/")),
            ],
            async {
                for early_stop in [false, true] {
                    let started = Instant::now();
                    let (parts_metadata, errs, _diagnostics) = tokio::time::timeout(
                        Duration::from_millis(1200),
                        SetDisks::read_all_fileinfo_observed(
                            &disks, bucket, bucket, object, "", true, false, false, early_stop, PARITY,
                        ),
                    )
                    .await
                    .expect("3x4 metadata read with 4 hung drives must NOT stall for 5s")
                    .expect("metadata fanout should succeed on 8 surviving drives");
                    let elapsed = started.elapsed();
                    assert!(
                        elapsed < Duration::from_millis(1000),
                        "3x4 SIGSTOP metadata read must finish sub-second, took {elapsed:?}"
                    );
                    let ok_count = parts_metadata.iter().filter(|fi| fi.name == object).count();
                    assert_eq!(ok_count, 8, "all 8 surviving drives must be observed");
                    for (hung_slot, err) in errs.iter().enumerate().take(4) {
                        assert_eq!(*err, Some(DiskError::Timeout), "hung slot {hung_slot} should be reported as Timeout");
                    }
                }
            },
        )
        .await;

        drop(dirs);
    }

    /// Demo / regression guard for the backlog#1325 per-disk call counters.
    ///
    /// The metadata fan-out issues each `read_version` inside its own
    /// `tokio::spawn` task; on a multi-thread runtime those tasks land on
    /// arbitrary worker threads. This asserts the process-global registry still
    /// observes every per-disk increment — the exact gap that makes the
    /// thread-local `CapturingRecorder` unusable for #1309 / #1314 counting.
    ///
    /// Reverting `record_read_version_call` to a no-op drops both the total and
    /// the per-disk counts to zero and fails this test.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn read_version_call_counter_observes_spawned_fanout() {
        const DISKS: usize = 4;
        let bucket = "counter-bucket";
        let (dirs, disks) = call_counter_local_disks(bucket, DISKS).await;

        let object = "counter-object";
        let scope = disk_call_counters::observe(object);

        // read_data=false, observe=false -> deterministic full-wait fan-out.
        let _ = SetDisks::read_all_fileinfo(&disks, bucket, bucket, object, "", false, false, false).await;

        assert_eq!(
            scope.total(disk_call_counters::KIND_READ_VERSION),
            DISKS as u64,
            "every online disk must record exactly one read_version, even from a spawned task"
        );
        for idx in 0..DISKS {
            assert_eq!(
                scope.for_disk(disk_call_counters::KIND_READ_VERSION, idx),
                1,
                "disk {idx} should record exactly one read_version"
            );
        }

        // A second observed fan-out accumulates onto the same scope.
        let _ = SetDisks::read_all_fileinfo(&disks, bucket, bucket, object, "", false, false, false).await;
        assert_eq!(scope.total(disk_call_counters::KIND_READ_VERSION), (DISKS * 2) as u64);

        drop(dirs);
    }

    #[tokio::test]
    async fn bulk_delete_source_rereads_legacy_errors_instead_of_trusting_text() {
        use crate::set_disk::core::metadata_read::resolve_delete_sources;

        let bucket = "bulk-delete-legacy-source";
        let (_dirs, disks) = call_counter_local_disks(bucket, 4).await;
        install_metadata_fanout_fileinfo(&disks, bucket, "present", None).await;
        let disk = disks[0].as_ref().expect("first disk");
        let expected = ["present", "absent"].map(|path| ExpectedBatchReadVersionItem {
            path: path.into(),
            version_id: String::new(),
        });
        let mut rows = vec![
            BatchReadVersionResp {
                index: 1,
                path: "absent".into(),
                error: DiskError::DiskNotFound.to_string(),
                ..Default::default()
            },
            BatchReadVersionResp {
                path: "present".into(),
                error: DiskError::FileNotFound.to_string(),
                ..Default::default()
            },
        ];
        resolve_delete_sources(disk, bucket, &ReadOptions::default(), &expected, &mut rows)
            .await
            .expect("legacy responses should resolve from disk");
        let mut results = map_batch_read_version_responses(&expected, rows);
        let info = results.next().expect("present slot").expect("existing file");
        assert_eq!(info.volume, bucket);
        assert_eq!(info.name, "present");
        assert!(matches!(results.next(), Some(Err(DiskError::FileNotFound))));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn metadata_read_version_coalescer_bypasses_local_disks() {
        const DISKS: usize = 4;
        let bucket = "coalesced-read-version-local-bypass-bucket";
        let object_a = "coalesced-local-object-a";
        let object_b = "coalesced-local-object-b";
        let (dirs, disks) = call_counter_local_disks(bucket, DISKS).await;
        install_metadata_fanout_fileinfo(&disks, bucket, object_a, None).await;
        install_metadata_fanout_fileinfo(&disks, bucket, object_b, None).await;

        temp_env::async_with_vars(
            [
                (ENV_RUSTFS_GET_METADATA_READ_VERSION_COALESCE, Some("auto")),
                (ENV_RUSTFS_GET_METADATA_READ_VERSION_COALESCE_DELAY_MICROS, Some("5000")),
            ],
            async {
                let calls = disk_call_counters::observe(object_a);
                let disks_a = disks.clone();
                let disks_b = disks.clone();
                let read_a = tokio::spawn(async move {
                    SetDisks::read_all_fileinfo_observed_for_get_object(
                        &disks_a, "", bucket, object_a, "", false, false, false, 2,
                    )
                    .await
                    .map(|(file_infos, errors, _)| (file_infos, errors))
                });
                tokio::task::yield_now().await;
                let read_b = tokio::spawn(async move {
                    SetDisks::read_all_fileinfo_observed_for_get_object(
                        &disks_b, "", bucket, object_b, "", false, false, false, 2,
                    )
                    .await
                    .map(|(file_infos, errors, _)| (file_infos, errors))
                });

                let (metadata_a, errs_a) = read_a
                    .await
                    .expect("first read task should not panic")
                    .expect("first coalesced read should resolve");
                let (metadata_b, errs_b) = read_b
                    .await
                    .expect("second read task should not panic")
                    .expect("second coalesced read should resolve");

                assert_eq!(metadata_a.iter().filter(|fi| fi.name == object_a).count(), DISKS);
                assert_eq!(metadata_b.iter().filter(|fi| fi.name == object_b).count(), DISKS);
                assert!(errs_a.iter().all(Option::is_none));
                assert!(errs_b.iter().all(Option::is_none));
                assert_eq!(
                    calls.total(disk_call_counters::KIND_READ_VERSION),
                    DISKS as u64,
                    "local disks still execute the ordinary per-disk read_version path"
                );
                assert_eq!(
                    calls.total(disk_call_counters::KIND_BATCH_READ_VERSION),
                    0,
                    "GET coalescing targets internode RPC count only and must not batch local disk reads"
                );
            },
        )
        .await;

        drop(dirs);
    }

    #[tokio::test]
    async fn metadata_read_version_coalescer_requires_get_object_intent() {
        const DISKS: usize = 4;
        let bucket = "coalesced-read-version-default-bypass-bucket";
        let object = "default-bypass-object";
        let (dirs, disks) = call_counter_local_disks(bucket, DISKS).await;
        install_metadata_fanout_fileinfo(&disks, bucket, object, None).await;

        temp_env::async_with_vars([(ENV_RUSTFS_GET_METADATA_READ_VERSION_COALESCE, Some("auto"))], async {
            let calls = disk_call_counters::observe(object);
            let (metadata, errs) = SetDisks::read_all_fileinfo(&disks, "", bucket, object, "", false, false, false)
                .await
                .expect("default metadata read should resolve");

            assert_eq!(metadata.iter().filter(|fi| fi.name == object).count(), DISKS);
            assert!(errs.iter().all(Option::is_none));
            assert_eq!(calls.total(disk_call_counters::KIND_READ_VERSION), DISKS as u64);
            assert_eq!(
                calls.total(disk_call_counters::KIND_BATCH_READ_VERSION),
                0,
                "non-GET metadata paths must bypass coalescer even when the env gate is enabled"
            );
        })
        .await;

        drop(dirs);
    }

    #[cfg(feature = "diagnostic-read-version-caller")]
    #[test]
    fn diagnostic_coalescer_restores_each_item_after_delayed_and_threshold_flush() {
        use crate::cluster::rpc::runtime_sources::{
            ReadVersionDiagnosticContext, with_optional_read_version_request_caller, with_read_version_diagnostic_context,
            with_read_version_entry,
        };
        use crate::set_disk::core::metadata_read::enqueue_coalesced_read_version;
        use metrics_util::debugging::{DebugValue, DebuggingRecorder};
        use rustfs_io_metrics::internode_metrics::{
            ReadVersionContextBoundary, ReadVersionEntrySource, ReadVersionRequestCaller,
        };
        use rustfs_io_metrics::s3_http_metrics::{
            S3HttpRequestGuard, current_s3_http_operation_context, with_isolated_s3_http_operation_context,
        };
        let operation = |op| {
            let mut guard = S3HttpRequestGuard::new("GET");
            guard.in_scope(|| {
                rustfs_io_metrics::record_s3_op(op);
                current_s3_http_operation_context().expect("operation should be captured")
            })
        };
        let get = operation(rustfs_s3_ops::S3Operation::GetObject);
        let list = operation(rustfs_s3_ops::S3Operation::ListObjectsV2);
        let foreign = operation(rustfs_s3_ops::S3Operation::DeleteObject);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("test runtime");
        rustfs_io_metrics::set_get_stage_metrics_enabled(true);
        for (items, delay) in [(4, "2000"), (crate::disk::BATCH_READ_VERSION_MAX_ITEMS, "10000")] {
            let recorder = DebuggingRecorder::new();
            let snapshots = recorder.snapshotter();
            metrics::with_local_recorder(&recorder, || {
                runtime.block_on(async {
                    let bucket = "diagnostic-coalescer-context";
                    let (_dirs, disks) = call_counter_local_disks(bucket, 1).await;
                    let disk = disks[0].clone().expect("test disk should exist");
                    for case in 0..4 {
                        install_metadata_fanout_fileinfo(&disks, bucket, &format!("context-{case}"), None).await;
                    }
                    let mut contexts = Vec::new();
                    for (api, caller, source) in [
                        (Some(get), Some(ReadVersionRequestCaller::Object), ReadVersionEntrySource::ObjectRead),
                        (None, None, ReadVersionEntrySource::ConfigRead),
                        (
                            Some(list),
                            Some(ReadVersionRequestCaller::ListObjects),
                            ReadVersionEntrySource::ListObjects,
                        ),
                        (None, Some(ReadVersionRequestCaller::Heal), ReadVersionEntrySource::LifecycleRecovery),
                    ] {
                        contexts.push(
                            with_isolated_s3_http_operation_context(
                                api,
                                with_optional_read_version_request_caller(
                                    caller,
                                    with_read_version_entry(source, async { ReadVersionDiagnosticContext::capture() }),
                                ),
                            )
                            .await,
                        );
                    }
                    let opts = ReadOptions::default();
                    let foreign_context = with_isolated_s3_http_operation_context(
                        Some(foreign),
                        with_optional_read_version_request_caller(
                            Some(ReadVersionRequestCaller::Multipart),
                            with_read_version_entry(ReadVersionEntrySource::ObjectRead, async {
                                ReadVersionDiagnosticContext::capture()
                            }),
                        ),
                    )
                    .await;
                    temp_env::async_with_vars([("RUSTFS_GET_METADATA_READ_VERSION_COALESCE_DELAY_MICROS", Some(delay))], async {
                        with_read_version_diagnostic_context(foreign_context, ReadVersionContextBoundary::Entry, async {
                            let reads = (0..items).map(|index| {
                                let case = index % contexts.len();
                                let item = BatchReadVersionItem {
                                    org_volume: String::new(),
                                    volume: bucket.to_owned(),
                                    path: format!("context-{case}"),
                                    version_id: String::new(),
                                };
                                with_read_version_diagnostic_context(
                                    contexts[case],
                                    ReadVersionContextBoundary::EarlyStop,
                                    enqueue_coalesced_read_version(disk.clone(), item, &opts, MetadataBatching::Get),
                                )
                            });
                            let results = futures::future::join_all(reads).await;
                            for (index, result) in results.into_iter().enumerate() {
                                assert_eq!(result.expect("fallback read should succeed").name, format!("context-{}", index % 4));
                            }
                            assert_eq!(
                                current_s3_http_operation_context(),
                                Some(foreign),
                                "flush must restore its caller's ambient scope"
                            );
                        })
                        .await;
                    })
                    .await;
                    assert_eq!(current_s3_http_operation_context(), None);
                })
            });
            let rows = snapshots.snapshot().into_vec();
            let item_label = items.to_string();
            assert!(
                rows.iter().any(|(key, _, _, value)| {
                    let labels = key
                        .key()
                        .labels()
                        .map(|label| (label.key(), label.value()))
                        .collect::<std::collections::HashMap<_, _>>();
                    key.key().name() == "rustfs_get_metadata_read_version_coalescer_total"
                        && labels.get("event") == Some(&"attempted_batch")
                        && labels.get("item_count") == Some(&item_label.as_str())
                        && matches!(value, DebugValue::Counter(1))
                }),
                "all requests should flush in exactly one batch"
            );
            for (source, api, caller) in [
                ("object_read", "s3:GetObject", "object"),
                ("config_read", "unattributed", "unattributed"),
                ("list_objects", "s3:ListObjectsV2", "list_objects"),
                ("lifecycle_recovery", "unattributed", "heal"),
            ] {
                assert!(rows.iter().any(|(key, _, _, value)| {
                    let labels = key.key().labels().map(|label| (label.key(), label.value())).collect::<std::collections::HashMap<_, _>>();
                    key.key().name() == "rustfs_storage_diagnostic_context_transitions_total"
                        && labels.get("boundary") == Some(&"unary_fallback")
                        && labels.get("entry_source") == Some(&source)
                        && labels.get("parent_api_operation") == Some(&api)
                        && labels.get("child_api_operation") == Some(&api)
                        && labels.get("parent_caller") == Some(&caller)
                        && labels.get("child_caller") == Some(&caller)
                        && matches!(value, DebugValue::Counter(count) if *count == u64::try_from(items / 4).expect("small item count"))
                }), "each item must retain its own API, caller, and entry source");
            }
        }
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn metadata_full_wait_preserves_sparse_disk_slots() {
        let bucket = "full-wait-sparse-bucket";
        let object = "full-wait-sparse-object";
        let (_dirs, mut disks) = call_counter_local_disks(bucket, 4).await;
        install_metadata_fanout_fileinfo(&disks, bucket, object, None).await;
        disks[1] = None;
        let reads = disk_call_counters::observe(object);

        let previous_gate = rustfs_io_metrics::get_stage_metrics_enabled();
        for timing_enabled in [false, true] {
            rustfs_io_metrics::set_get_stage_metrics_enabled(timing_enabled);
            let full_wait =
                SetDisks::read_all_fileinfo_observed(&disks, bucket, bucket, object, "", false, false, false, false, 2).await;
            let late_refresh =
                SetDisks::read_metadata_for_late_refresh(&disks, bucket, bucket, object, "", false, false, false).await;
            rustfs_io_metrics::set_get_stage_metrics_enabled(previous_gate);

            let full_wait = full_wait.expect("full-wait metadata read");
            let late_refresh = late_refresh.expect("late refresh metadata read");
            assert!(late_refresh.is_complete());
            for (files, errs, diagnostics) in [full_wait, late_refresh.into_legacy()] {
                assert_eq!(errs, [None, Some(DiskError::DiskNotFound), None, None]);
                assert!(files[1].name.is_empty());
                assert!([0, 2, 3].into_iter().all(|index| files[index].name == object));
                let summary = diagnostics.summary();
                assert_eq!(diagnostics.total_responses(), 4);
                assert_eq!(summary.valid_responses, 3);
                assert_eq!(summary.ignored_responses, 1);
                assert_eq!(summary.first_response_latency, Some(Duration::ZERO));
                assert_eq!(!diagnostics.fanout_duration.is_zero(), timing_enabled);
                assert_eq!(summary.slowest_response_latency.is_some_and(|elapsed| !elapsed.is_zero()), timing_enabled);
            }
        }
        assert_eq!(reads.total(disk_call_counters::KIND_READ_VERSION), 12);
    }

    #[cfg(feature = "diagnostic-read-version-caller")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn metadata_full_wait_preserves_external_request_diagnostic_context() {
        use crate::cluster::rpc::runtime_sources::with_read_version_request_caller;
        use rustfs_io_metrics::internode_metrics::ReadVersionRequestCaller;
        use rustfs_io_metrics::s3_http_metrics::{
            S3HttpRequestGuard, current_s3_http_operation_context, with_s3_http_operation_context,
        };

        const DISKS: usize = 4;
        let bucket = "full-wait-external-context-bucket";
        let object = "full-wait-external-context-object";
        let (_dirs, disks) = call_counter_local_disks(bucket, DISKS).await;
        install_metadata_fanout_fileinfo(&disks, bucket, object, None).await;
        let calls = disk_call_counters::observe(object);
        let mut request = S3HttpRequestGuard::new("GET");
        let operation = request
            .in_scope(|| {
                rustfs_io_metrics::record_s3_op(rustfs_s3_ops::S3Operation::GetObject);
                current_s3_http_operation_context()
            })
            .expect("external request operation should be captured");
        let (metadata, errors, _) = with_s3_http_operation_context(
            Some(operation),
            with_read_version_request_caller(
                ReadVersionRequestCaller::Object,
                SetDisks::read_all_fileinfo_observed(&disks, "", bucket, object, "", false, false, false, false, 2),
            ),
        )
        .await
        .expect("full-wait metadata read should complete");

        assert_eq!(metadata.iter().filter(|info| info.name == object).count(), DISKS);
        assert!(errors.iter().all(Option::is_none));
        for disk_index in 0..DISKS {
            assert_eq!(
                calls.read_version_contexts_for_disk(disk_index),
                vec![(Some("s3:GetObject"), Some(ReadVersionRequestCaller::Object))],
                "every full-wait child must retain the external request context"
            );
        }
        assert_eq!(current_s3_http_operation_context(), None);
    }

    #[cfg(feature = "diagnostic-read-version-caller")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn metadata_full_wait_keeps_internal_reads_without_s3_context() {
        use crate::cluster::rpc::runtime_sources::with_optional_read_version_request_caller;
        use rustfs_io_metrics::internode_metrics::ReadVersionRequestCaller;

        const DISKS: usize = 4;
        let bucket = "full-wait-internal-context-bucket";
        let (_dirs, disks) = call_counter_local_disks(bucket, DISKS).await;
        for (case, caller) in [None, Some(ReadVersionRequestCaller::Heal)].into_iter().enumerate() {
            let object = format!("full-wait-internal-context-object-{case}");
            install_metadata_fanout_fileinfo(&disks, bucket, &object, None).await;
            let calls = disk_call_counters::observe(&object);
            let (metadata, errors, _) = with_optional_read_version_request_caller(
                caller,
                SetDisks::read_all_fileinfo_observed(&disks, "", bucket, &object, "", false, false, false, false, 2),
            )
            .await
            .expect("internal full-wait metadata read should complete");

            assert_eq!(metadata.iter().filter(|info| info.name == object).count(), DISKS);
            assert!(errors.iter().all(Option::is_none));
            for disk_index in 0..DISKS {
                assert_eq!(
                    calls.read_version_contexts_for_disk(disk_index),
                    vec![(None, caller)],
                    "internal reads must retain their caller without acquiring an external request context"
                );
            }
        }
    }

    #[cfg(feature = "diagnostic-read-version-caller")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn metadata_early_stop_preserves_external_and_internal_diagnostic_context() {
        use crate::cluster::rpc::runtime_sources::with_optional_read_version_request_caller;
        use rustfs_io_metrics::internode_metrics::ReadVersionRequestCaller;
        use rustfs_io_metrics::s3_http_metrics::{
            S3HttpRequestGuard, current_s3_http_operation_context, with_s3_http_operation_context,
        };

        const DISKS: usize = 4;
        let bucket = "early-stop-diagnostic-context-bucket";
        let (_dirs, disks) = call_counter_local_disks(bucket, DISKS).await;
        let mut request = S3HttpRequestGuard::new("GET");
        let operation = request
            .in_scope(|| {
                rustfs_io_metrics::record_s3_op(rustfs_s3_ops::S3Operation::GetObject);
                current_s3_http_operation_context()
            })
            .expect("external request operation should be captured");

        temp_env::async_with_vars(
            [
                ("RUSTFS_GET_METADATA_EARLY_STOP_ENABLE", Some("true")),
                ("RUSTFS_GET_METADATA_DATA_READ_EARLY_STOP_ENABLE", Some("true")),
                ("RUSTFS_GET_METADATA_EARLY_STOP_BOUNDED_FANOUT", Some("true")),
            ],
            async {
                for (case, api, caller) in [
                    (0, Some(operation), Some(ReadVersionRequestCaller::Object)),
                    (1, None, None),
                    (2, None, Some(ReadVersionRequestCaller::Heal)),
                ] {
                    let object = object_with_initial_data_shards(bucket, &format!("early-stop-context-object-{case}"), 2, 3);
                    install_inline_metadata_fanout_fileinfo(&disks, bucket, &object, b"context probe", |_| {}).await;
                    let calls = disk_call_counters::observe(&object);
                    let (metadata, errors, _) = with_s3_http_operation_context(
                        api,
                        with_optional_read_version_request_caller(
                            caller,
                            SetDisks::read_all_fileinfo_observed(&disks, "", bucket, &object, "", true, false, false, true, 2),
                        ),
                    )
                    .await
                    .expect("early-stop metadata read should complete");

                    assert!(metadata.iter().filter(|info| info.name == object).count() >= 2);
                    assert!(errors.iter().all(Option::is_none));
                    assert!(calls.total(disk_call_counters::KIND_READ_VERSION) >= 2);
                    let expected_api = api.map(|context| context.operation_name());
                    for disk_index in 0..DISKS {
                        for context in calls.read_version_contexts_for_disk(disk_index) {
                            assert_eq!(
                                context,
                                (expected_api, caller),
                                "every polled early-stop child must retain its parent's diagnostic context"
                            );
                        }
                    }
                }
            },
        )
        .await;
        assert_eq!(current_s3_http_operation_context(), None);
    }

    #[test]
    fn batch_read_version_response_mapping_preserves_index_and_errors() {
        let expected_items = vec![
            BatchReadVersionItem {
                org_volume: String::new(),
                volume: "bucket".to_string(),
                path: "object-a".to_string(),
                version_id: "v-a".to_string(),
            },
            BatchReadVersionItem {
                org_volume: String::new(),
                volume: "bucket".to_string(),
                path: "object-b".to_string(),
                version_id: "v-b".to_string(),
            },
            BatchReadVersionItem {
                org_volume: String::new(),
                volume: "bucket".to_string(),
                path: "object-c".to_string(),
                version_id: "v-c".to_string(),
            },
        ];
        let ok_file_info = FileInfo {
            name: "object-a".to_string(),
            ..Default::default()
        };
        let responses = vec![
            BatchReadVersionResp {
                index: 2,
                path: "object-c".to_string(),
                version_id: "v-c".to_string(),
                success: false,
                file_info: FileInfo::default(),
                error: "disk read failed".to_string(),
                error_code: 0,
            },
            BatchReadVersionResp {
                index: 0,
                path: "object-a".to_string(),
                version_id: "v-a".to_string(),
                success: true,
                file_info: ok_file_info,
                error: String::new(),
                error_code: 0,
            },
        ];

        let expected_items = expected_batch_read_version_items(&expected_items);
        let mut results = map_batch_read_version_responses(&expected_items, responses);
        let first = results
            .next()
            .expect("slot 0 should exist")
            .expect("slot 0 should map the success response by index");
        assert_eq!(first.name, "object-a");

        let missing = results
            .next()
            .expect("slot 1 should exist")
            .expect_err("slot 1 should stay missing");
        assert!(
            missing.to_string().contains("response missing"),
            "unexpected missing response error: {missing}"
        );

        let failed = results
            .next()
            .expect("slot 2 should exist")
            .expect_err("slot 2 should map the response error");
        assert!(failed.to_string().contains("disk read failed"), "unexpected per-item error: {failed}");
        assert!(results.next().is_none());
    }

    #[test]
    fn batch_read_version_response_mapping_preserves_typed_not_found_errors() {
        let expected_items = vec![
            BatchReadVersionItem {
                org_volume: String::new(),
                volume: "bucket".to_string(),
                path: "object-a".to_string(),
                version_id: "v-a".to_string(),
            },
            BatchReadVersionItem {
                org_volume: String::new(),
                volume: "bucket".to_string(),
                path: "object-b".to_string(),
                version_id: "v-b".to_string(),
            },
        ];
        let expected_items = expected_batch_read_version_items(&expected_items);
        let mut results = map_batch_read_version_responses(
            &expected_items,
            vec![
                BatchReadVersionResp {
                    index: 0,
                    path: "object-a".to_string(),
                    version_id: "v-a".to_string(),
                    success: false,
                    file_info: FileInfo::default(),
                    error: DiskError::FileNotFound.to_string(),
                    error_code: DiskError::FileNotFound.to_u32(),
                },
                BatchReadVersionResp {
                    index: 1,
                    path: "object-b".to_string(),
                    version_id: "v-b".to_string(),
                    success: false,
                    file_info: FileInfo::default(),
                    error: DiskError::FileVersionNotFound.to_string(),
                    error_code: DiskError::FileVersionNotFound.to_u32(),
                },
            ],
        );

        assert!(matches!(results.next().expect("slot 0 should exist"), Err(DiskError::FileNotFound)));
        assert!(matches!(
            results.next().expect("slot 1 should exist"),
            Err(DiskError::FileVersionNotFound)
        ));
    }

    #[test]
    fn batch_read_version_response_mapping_rejects_identity_mismatch_and_duplicate_index() {
        let expected_items = vec![BatchReadVersionItem {
            org_volume: String::new(),
            volume: "bucket".to_string(),
            path: "object-a".to_string(),
            version_id: "v-a".to_string(),
        }];
        let expected_items = expected_batch_read_version_items(&expected_items);
        let mismatched = map_batch_read_version_responses(
            &expected_items,
            vec![BatchReadVersionResp {
                index: 0,
                path: "object-b".to_string(),
                version_id: "v-a".to_string(),
                success: true,
                file_info: FileInfo {
                    name: "object-b".to_string(),
                    ..Default::default()
                },
                error: String::new(),
                error_code: 0,
            }],
        )
        .next()
        .expect("slot 0 should exist")
        .expect_err("identity mismatch should fail closed");
        assert!(
            mismatched.to_string().contains("identity mismatch"),
            "unexpected mismatch error: {mismatched}"
        );

        let duplicate = map_batch_read_version_responses(
            &expected_items,
            vec![
                BatchReadVersionResp {
                    index: 0,
                    path: "object-a".to_string(),
                    version_id: "v-a".to_string(),
                    success: true,
                    file_info: FileInfo {
                        name: "object-a".to_string(),
                        ..Default::default()
                    },
                    error: String::new(),
                    error_code: 0,
                },
                BatchReadVersionResp {
                    index: 0,
                    path: "object-a".to_string(),
                    version_id: "v-a".to_string(),
                    success: true,
                    file_info: FileInfo {
                        name: "object-a".to_string(),
                        ..Default::default()
                    },
                    error: String::new(),
                    error_code: 0,
                },
            ],
        )
        .next()
        .expect("slot 0 should exist")
        .expect_err("duplicate response index should fail closed");
        assert!(
            duplicate.to_string().contains("duplicate index"),
            "unexpected duplicate error: {duplicate}"
        );
    }

    fn expected_batch_read_version_items(items: &[BatchReadVersionItem]) -> Vec<ExpectedBatchReadVersionItem> {
        items.iter().map(ExpectedBatchReadVersionItem::from).collect()
    }

    /// Isolation guard: unobserved objects record nothing (so parallel tests do
    /// not inflate one another), and a scope clears its own counts on drop.
    #[tokio::test]
    async fn call_counter_isolates_unobserved_objects_and_clears_on_drop() {
        let bucket = "counter-bucket-iso";
        let (dirs, disks) = call_counter_local_disks(bucket, 1).await;
        let object = "iso-object";

        // No active scope: the fan-out records nothing.
        let _ = SetDisks::read_all_fileinfo(&disks, bucket, bucket, object, "", false, false, false).await;

        {
            let scope = disk_call_counters::observe(object);
            assert_eq!(
                scope.total(disk_call_counters::KIND_READ_VERSION),
                0,
                "reads before the scope existed must not be counted"
            );
            let _ = SetDisks::read_all_fileinfo(&disks, bucket, bucket, object, "", false, false, false).await;
            assert_eq!(scope.total(disk_call_counters::KIND_READ_VERSION), 1);
        }

        // Previous scope dropped -> counts cleared; a fresh scope starts at zero.
        let scope = disk_call_counters::observe(object);
        assert_eq!(
            scope.total(disk_call_counters::KIND_READ_VERSION),
            0,
            "dropping a scope must clear its counts"
        );

        drop(dirs);
    }

    fn valid_metadata_fanout_fileinfo(
        bucket: &str,
        object: &str,
        version_id: Uuid,
        data_dir: Uuid,
        mod_time: OffsetDateTime,
    ) -> FileInfo {
        let mut fi = FileInfo::new(object, 2, 2);
        fi.volume = bucket.to_string();
        fi.name = object.to_string();
        fi.size = 1;
        fi.erasure.index = 1;
        fi.version_id = Some(version_id);
        fi.is_latest = true;
        fi.data_dir = Some(data_dir);
        fi.mod_time = Some(mod_time);
        fi.metadata.insert("etag".to_string(), "etag-1".to_string());
        fi.add_object_part(1, "part-etag".to_string(), 1, fi.mod_time, 1, None, None);
        fi
    }

    async fn install_metadata_fanout_fileinfo(
        disks: &[Option<DiskStore>],
        bucket: &str,
        object: &str,
        missing_part_disk: Option<usize>,
    ) {
        let version_id = Uuid::new_v4();
        let data_dir = Uuid::new_v4();
        let mod_time = OffsetDateTime::now_utc();
        for (index, disk) in disks
            .iter()
            .enumerate()
            .filter_map(|(index, disk)| disk.as_ref().map(|disk| (index, disk)))
        {
            if missing_part_disk != Some(index) {
                disk.write_all(bucket, &format!("{object}/{data_dir}/part.1"), Bytes::from_static(b"x"))
                    .await
                    .expect("part data should be installed on every disk");
            }
            disk.write_metadata(
                bucket,
                bucket,
                object,
                valid_metadata_fanout_fileinfo(bucket, object, version_id, data_dir, mod_time),
            )
            .await
            .expect("metadata should be installed on every disk");
        }
    }

    async fn install_mapped_metadata_fanout_fileinfo(disks: &[Option<DiskStore>], bucket: &str, object: &str) {
        let version_id = Uuid::new_v4();
        let data_dir = Uuid::new_v4();
        let mod_time = OffsetDateTime::now_utc();
        let distribution = FileInfo::new(&metadata_distribution_key(bucket, object), 2, 2)
            .erasure
            .distribution;
        for (index, disk) in disks
            .iter()
            .enumerate()
            .filter_map(|(index, disk)| disk.as_ref().map(|disk| (index, disk)))
        {
            disk.write_all(bucket, &format!("{object}/{data_dir}/part.1"), Bytes::from_static(b"x"))
                .await
                .expect("part data should be installed on every disk");
            let mut file_info = valid_metadata_fanout_fileinfo(bucket, object, version_id, data_dir, mod_time);
            file_info.erasure.distribution = distribution.clone();
            file_info.erasure.index = *distribution
                .get(index)
                .expect("mapped metadata distribution should cover every disk");
            disk.write_metadata(bucket, bucket, object, file_info)
                .await
                .expect("mapped metadata should be installed on every disk");
        }
    }

    async fn inline_metadata_fanout_fileinfos_with_mode(
        bucket: &str,
        object: &str,
        payload: &[u8],
        uses_legacy_checksum: bool,
    ) -> Vec<FileInfo> {
        inline_metadata_fanout_fileinfos_with_geometry(bucket, object, payload, uses_legacy_checksum, 2, 2).await
    }

    async fn inline_metadata_fanout_fileinfos_with_geometry(
        bucket: &str,
        object: &str,
        payload: &[u8],
        uses_legacy_checksum: bool,
        data_shards: usize,
        parity_shards: usize,
    ) -> Vec<FileInfo> {
        let distribution_key = metadata_distribution_key(bucket, object);
        let mut base = FileInfo::new(&distribution_key, data_shards, parity_shards);
        base.volume = bucket.to_string();
        base.name = object.to_string();
        base.size = i64::try_from(payload.len()).expect("test payload should fit i64");
        base.is_latest = true;
        base.version_id = Some(Uuid::new_v4());
        base.data_dir = Some(Uuid::new_v4());
        base.mod_time = Some(OffsetDateTime::now_utc());
        base.metadata.insert("etag".to_string(), "etag-inline".to_string());
        base.add_object_part(1, "part-etag-inline".to_string(), payload.len(), base.mod_time, base.size, None, None);
        base.set_inline_data();
        base.uses_legacy_checksum = uses_legacy_checksum;

        let erasure = coding::Erasure::new_with_options(
            base.erasure.data_blocks,
            base.erasure.parity_blocks,
            base.erasure.block_size,
            base.uses_legacy_checksum,
        );
        let shards = erasure.encode_data(payload).expect("inline payload should encode");
        let checksum_algo = if base.uses_legacy_checksum {
            HashAlgorithm::HighwayHash256SLegacy
        } else {
            HashAlgorithm::HighwayHash256S
        };

        let mut files = Vec::with_capacity(shards.len());
        for (index, shard) in shards.into_iter().enumerate() {
            let mut writer = coding::BitrotWriterWrapper::new(
                coding::CustomWriter::new_inline_buffer(),
                erasure.shard_size(),
                checksum_algo.clone(),
            );
            writer.write(&shard).await.expect("inline shard should write");
            writer.shutdown().await.expect("inline writer should shutdown");
            let mut fi = base.clone();
            fi.erasure.index = index + 1;
            fi.data = Some(
                writer
                    .into_inline_data()
                    .expect("inline bitrot writer should retain encoded data"),
            );
            files.push(fi);
        }
        files
    }

    async fn inline_metadata_fanout_fileinfos(bucket: &str, object: &str, payload: &[u8]) -> Vec<FileInfo> {
        inline_metadata_fanout_fileinfos_with_mode(bucket, object, payload, false).await
    }

    async fn install_inline_metadata_fanout_fileinfo(
        disks: &[Option<DiskStore>],
        bucket: &str,
        object: &str,
        payload: &[u8],
        mutate: impl FnOnce(&mut [FileInfo]),
    ) {
        let mut files = inline_metadata_fanout_fileinfos(bucket, object, payload).await;
        mutate(&mut files);
        install_inline_metadata_fanout_files(disks, bucket, object, files).await;
    }

    async fn install_inline_metadata_fanout_fileinfo_with_geometry(
        disks: &[Option<DiskStore>],
        bucket: &str,
        object: &str,
        payload: &[u8],
        data_shards: usize,
        parity_shards: usize,
        mutate: impl FnOnce(&mut [FileInfo]),
    ) {
        let mut files =
            inline_metadata_fanout_fileinfos_with_geometry(bucket, object, payload, false, data_shards, parity_shards).await;
        mutate(&mut files);
        install_inline_metadata_fanout_files(disks, bucket, object, files).await;
    }

    async fn install_inline_metadata_fanout_files(disks: &[Option<DiskStore>], bucket: &str, object: &str, files: Vec<FileInfo>) {
        let distribution = files
            .first()
            .map(|file| file.erasure.distribution.clone())
            .expect("inline metadata fixture should include shards");
        for (disk_index, disk) in disks
            .iter()
            .enumerate()
            .filter_map(|(disk_index, disk)| disk.as_ref().map(|disk| (disk_index, disk)))
        {
            let block_index = distribution
                .get(disk_index)
                .copied()
                .expect("inline metadata fixture should cover every disk");
            let file_info = files
                .get(block_index.checked_sub(1).expect("erasure block indexes are one-based"))
                .expect("inline metadata fixture should include every distributed shard")
                .clone();
            disk.write_metadata(bucket, bucket, object, file_info)
                .await
                .expect("inline metadata should be installed on every disk");
        }
    }

    fn object_with_initial_data_shards(bucket: &str, prefix: &str, data_shards: usize, initial_fanout: usize) -> String {
        (0..1000)
            .map(|index| format!("{prefix}-{index}"))
            .find(|name| {
                let order = bounded_metadata_fanout_order(bucket, name, data_shards + 2, 2);
                let distribution_key = metadata_distribution_key(bucket, name);
                let distribution = FileInfo::new(&distribution_key, data_shards, 2).erasure.distribution;
                order
                    .iter()
                    .take(initial_fanout)
                    .filter_map(|disk_index| distribution.get(*disk_index).copied())
                    .filter(|block_index| (1..=data_shards).contains(block_index))
                    .collect::<HashSet<_>>()
                    .len()
                    == data_shards
            })
            .expect("test should find an object whose initial fanout covers every data shard")
    }

    fn initial_data_shard_indexes(bucket: &str, object: &str, data_shards: usize, initial_fanout: usize) -> Vec<usize> {
        let order = bounded_metadata_fanout_order(bucket, object, data_shards + 2, 2);
        let distribution_key = metadata_distribution_key(bucket, object);
        let distribution = FileInfo::new(&distribution_key, data_shards, 2).erasure.distribution;
        order
            .iter()
            .take(initial_fanout)
            .filter_map(|disk_index| distribution.get(*disk_index).copied())
            .filter(|block_index| (1..=data_shards).contains(block_index))
            .collect()
    }

    fn bounded_spare_disk_index(bucket: &str, object: &str, data_shards: usize, parity_shards: usize) -> usize {
        let total_disks = data_shards + parity_shards;
        let initial_fanout = if data_shards == parity_shards {
            data_shards + 1
        } else {
            data_shards
        };
        *bounded_metadata_fanout_order(bucket, object, total_disks, parity_shards)
            .get(initial_fanout)
            .expect("test geometry should leave one bounded spare disk")
    }

    #[test]
    fn bounded_metadata_fanout_order_keeps_physical_parity_order_across_wrap() {
        let bucket = "bounded-order-bucket";
        for total_disks in [0, 1, 4, 16, 18] {
            for parity in 0..=total_disks {
                for key in 0..64 {
                    let object = format!("object-{key}");
                    let expected: Vec<_> = if parity == 0 || parity >= total_disks {
                        (0..total_disks).collect()
                    } else {
                        let data_blocks = total_disks - parity;
                        let distribution = FileInfo::new(&format!("{bucket}/{object}"), data_blocks, parity)
                            .erasure
                            .distribution;
                        let data = (1..=data_blocks).map(|block| {
                            distribution
                                .iter()
                                .position(|&value| value == block)
                                .expect("data block has a disk")
                        });
                        let parity = distribution
                            .iter()
                            .enumerate()
                            .filter_map(|(disk, &block)| (block > data_blocks).then_some(disk));
                        data.chain(parity).collect()
                    };
                    let order = bounded_metadata_fanout_order(bucket, &object, total_disks, parity);
                    assert_eq!(
                        order.as_slice(),
                        expected.as_slice(),
                        "{total_disks} disks, parity {parity}, key {object}"
                    );
                }
            }
        }
    }

    #[test]
    fn bounded_metadata_fanout_order_prioritizes_default_data_shards() {
        let bucket = "bounded-order-bucket";
        let object = "bounded-order-data-shards-first";
        let order = bounded_metadata_fanout_order(bucket, object, 16, 4);
        let distribution_key = [bucket, object].join("/");
        let distribution = FileInfo::new(&distribution_key, 12, 4).erasure.distribution;
        let initial_blocks: HashSet<_> = order
            .iter()
            .take(12)
            .filter_map(|disk_index| distribution.get(*disk_index).copied())
            .collect();

        assert_eq!(order.len(), 16);
        assert_eq!(order.iter().copied().collect::<HashSet<_>>().len(), 16);
        assert_eq!(initial_blocks, (1..=12).collect());
    }

    #[test]
    fn bounded_metadata_fanout_order_uses_written_bucket_object_key() {
        let bucket = "bounded-order-rotation-bucket";
        let (object, bare_distribution, stored_distribution) = (0..1000)
            .map(|index| format!("bounded-order-rotation-object-{index}"))
            .find_map(|object| {
                let bare_distribution = FileInfo::new(&object, 12, 4).erasure.distribution;
                let stored_key = [bucket, object.as_str()].join("/");
                let stored_distribution = FileInfo::new(&stored_key, 12, 4).erasure.distribution;
                (bare_distribution != stored_distribution).then_some((object, bare_distribution, stored_distribution))
            })
            .expect("test should find a bucket/object pair with a different distribution rotation");

        let order = bounded_metadata_fanout_order(bucket, &object, 16, 4);
        let initial_stored_blocks: HashSet<_> = order
            .iter()
            .take(12)
            .filter_map(|disk_index| stored_distribution.get(*disk_index).copied())
            .collect();
        let initial_bare_blocks: HashSet<_> = order
            .iter()
            .take(12)
            .filter_map(|disk_index| bare_distribution.get(*disk_index).copied())
            .collect();

        assert_eq!(initial_stored_blocks, (1..=12).collect());
        assert_ne!(
            initial_bare_blocks,
            (1..=12).collect(),
            "test fixture must prove the bare object distribution would pick the wrong initial data-shard set"
        );
    }

    #[tokio::test]
    async fn bounded_metadata_early_stop_non_inline_fallback_schedules_beyond_initial_quorum() {
        const DISKS: usize = 6;
        let bucket = "bounded-data-get-six-disk-fanout-bucket";
        let object = "bounded-data-get-six-disk-object";
        let (dirs, disks) = call_counter_local_disks(bucket, DISKS).await;
        install_metadata_fanout_fileinfo(&disks, bucket, object, None).await;

        temp_env::async_with_vars(
            [
                ("RUSTFS_GET_METADATA_EARLY_STOP_ENABLE", Some("true")),
                ("RUSTFS_GET_METADATA_DATA_READ_EARLY_STOP_ENABLE", Some("true")),
                ("RUSTFS_GET_METADATA_EARLY_STOP_BOUNDED_FANOUT", Some("true")),
            ],
            async {
                let calls = disk_call_counters::observe(object);
                let (parts_metadata, errs, diagnostics) =
                    SetDisks::read_all_fileinfo_observed(&disks, bucket, bucket, object, "", true, false, false, true, 3)
                        .await
                        .expect("non-inline metadata should resolve after force-full-wait fallback");

                assert_eq!(
                    calls.total(disk_call_counters::KIND_READ_VERSION),
                    DISKS as u64,
                    "force-full-wait fallback must schedule disks beyond the initial write quorum"
                );
                assert_eq!(diagnostics.total_responses(), DISKS);
                assert_eq!(parts_metadata.iter().filter(|fi| fi.name == object).count(), DISKS);
                assert!(errs.iter().all(Option::is_none));
            },
        )
        .await;

        drop(dirs);
    }

    #[tokio::test]
    async fn bounded_metadata_early_stop_allows_verified_inline_data_get_quorum() {
        const DISKS: usize = 4;
        let bucket = "bounded-inline-data-get-fanout-bucket";
        let object = object_with_initial_data_shards(bucket, "bounded-inline-data-get-object", 2, 3);
        let (dirs, disks) = call_counter_local_disks(bucket, DISKS).await;
        install_inline_metadata_fanout_fileinfo(&disks, bucket, &object, b"verified inline payload", |_| {}).await;

        temp_env::async_with_vars(
            [
                ("RUSTFS_GET_METADATA_EARLY_STOP_ENABLE", Some("true")),
                ("RUSTFS_GET_METADATA_DATA_READ_EARLY_STOP_ENABLE", Some("true")),
                ("RUSTFS_GET_METADATA_EARLY_STOP_BOUNDED_FANOUT", Some("true")),
            ],
            async {
                let fanout_order = bounded_metadata_fanout_order(bucket, &object, DISKS, 2);
                let distribution = FileInfo::new(&metadata_distribution_key(bucket, &object), 2, 2)
                    .erasure
                    .distribution;
                let initial_parity_disk = *fanout_order
                    .iter()
                    .take(3)
                    .find(|disk_index| distribution[**disk_index] > 2)
                    .expect("initial fanout should include one parity shard");
                // Hold the initial parity response so the single-pending-read
                // hedge is exercised independently of task completion order.
                let initial_barrier =
                    rename_fanout_barrier::arm(&object, initial_parity_disk, rename_fanout_barrier::PHASE_READ_VERSION);
                let spare_disk = bounded_spare_disk_index(bucket, &object, 2, 2);
                let barrier = rename_fanout_barrier::arm(&object, spare_disk, rename_fanout_barrier::PHASE_READ_VERSION);
                let tracker = rename_fanout_barrier::observe_tasks(&object);
                let calls = disk_call_counters::observe(&object);
                let disks_for_read = disks.clone();
                let object_for_read = object.clone();
                let mut read = tokio::spawn(async move {
                    SetDisks::read_all_fileinfo_observed(
                        &disks_for_read,
                        bucket,
                        bucket,
                        &object_for_read,
                        "",
                        true,
                        false,
                        false,
                        true,
                        2,
                    )
                    .await
                });

                tokio::time::timeout(BARRIER_PAUSE_GUARD, initial_barrier.wait_until_paused())
                    .await
                    .expect("initial parity response should pause before quorum");
                tokio::time::timeout(BARRIER_PAUSE_GUARD, barrier.wait_until_paused())
                    .await
                    .expect("bounded fanout should hedge and pause the spare disk");
                initial_barrier.release();
                let (parts_metadata, errs, diagnostics) = tokio::time::timeout(BARRIER_PAUSE_GUARD, &mut read)
                    .await
                    .expect("verified inline quorum should return without the paused spare")
                    .expect("read task should join")
                    .expect("verified inline metadata should reach early-stop quorum");

                assert_eq!(
                    calls.total(disk_call_counters::KIND_READ_VERSION),
                    DISKS as u64,
                    "bounded fanout may schedule one spare before the verified inline quorum returns"
                );
                assert_eq!(
                    tracker.running(),
                    0,
                    "early-stop should drain spawned read_version tasks before returning"
                );
                assert_eq!(diagnostics.total_responses(), 3);
                assert_eq!(parts_metadata.iter().filter(|fi| fi.name == object).count(), 3);
                assert!(errs.iter().all(Option::is_none));
            },
        )
        .await;

        drop(dirs);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn bounded_metadata_early_stop_waits_for_pending_inline_data_shard() {
        const DISKS: usize = 6;
        const DATA_SHARDS: usize = 4;
        const PARITY_SHARDS: usize = 2;
        let bucket = "bounded-inline-data-get-pending-shard-bucket";
        let object =
            object_with_initial_data_shards(bucket, "bounded-inline-data-get-pending-shard-object", DATA_SHARDS, DATA_SHARDS);
        let (dirs, disks) = call_counter_local_disks(bucket, DISKS).await;
        install_inline_metadata_fanout_fileinfo_with_geometry(
            &disks,
            bucket,
            &object,
            b"verified inline payload",
            DATA_SHARDS,
            PARITY_SHARDS,
            |_| {},
        )
        .await;

        temp_env::async_with_vars(
            [
                ("RUSTFS_GET_METADATA_EARLY_STOP_ENABLE", Some("true")),
                ("RUSTFS_GET_METADATA_DATA_READ_EARLY_STOP_ENABLE", Some("true")),
                ("RUSTFS_GET_METADATA_EARLY_STOP_BOUNDED_FANOUT", Some("true")),
            ],
            async {
                let fanout_order = bounded_metadata_fanout_order(bucket, &object, DISKS, PARITY_SHARDS);
                let distribution_key = metadata_distribution_key(bucket, &object);
                let distribution = FileInfo::new(&distribution_key, DATA_SHARDS, PARITY_SHARDS)
                    .erasure
                    .distribution;
                let paused_data_disk = *fanout_order
                    .iter()
                    .take(DATA_SHARDS)
                    .find(|disk_index| {
                        distribution
                            .get(**disk_index)
                            .is_some_and(|block_index| (1..=DATA_SHARDS).contains(block_index))
                    })
                    .expect("initial fanout should include a data shard to pause");
                let hedged_parity_disk = fanout_order[DATA_SHARDS];
                let unscheduled_parity_disk = fanout_order[DATA_SHARDS + 1];

                let barrier = rename_fanout_barrier::arm(&object, paused_data_disk, rename_fanout_barrier::PHASE_READ_VERSION);
                let tracker = rename_fanout_barrier::observe_tasks(&object);
                let calls = disk_call_counters::observe(&object);
                let disks_for_read = disks.clone();
                let object_for_read = object.clone();
                let mut read = tokio::spawn(async move {
                    SetDisks::read_all_fileinfo_observed(
                        &disks_for_read,
                        bucket,
                        bucket,
                        &object_for_read,
                        "",
                        true,
                        false,
                        false,
                        true,
                        PARITY_SHARDS,
                    )
                    .await
                });

                tokio::time::timeout(BARRIER_PAUSE_GUARD, barrier.wait_until_paused())
                    .await
                    .expect("initial data shard should pause before returning");
                tokio::time::timeout(BARRIER_PAUSE_GUARD, async {
                    while calls.for_disk(disk_call_counters::KIND_READ_VERSION, hedged_parity_disk) == 0 {
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .expect("bounded fanout should hedge one parity disk while the data shard is pending");

                assert!(
                    tokio::time::timeout(BARRIER_PAUSE_GUARD, &mut read).await.is_err(),
                    "inline data-read early-stop must wait for a scheduled missing data shard instead of forcing full wait"
                );

                barrier.release();
                let (parts_metadata, errs, diagnostics) = read
                    .await
                    .expect("metadata read task should not panic")
                    .expect("pending data shard should let the inline verifier finish");

                assert_eq!(
                    calls.total(disk_call_counters::KIND_READ_VERSION),
                    5,
                    "pending data-shard defer should not schedule the final parity disk"
                );
                assert_eq!(
                    calls.for_disk(disk_call_counters::KIND_READ_VERSION, unscheduled_parity_disk),
                    0,
                    "the remaining parity disk must stay unissued when pending data verification succeeds"
                );
                assert_eq!(
                    tracker.running(),
                    0,
                    "early-stop should drain spawned read_version tasks before returning"
                );
                assert_eq!(diagnostics.total_responses(), 5);
                assert_eq!(parts_metadata.iter().filter(|fi| fi.name == object).count(), 5);
                assert!(errs.iter().all(Option::is_none));
            },
        )
        .await;

        drop(dirs);
    }

    #[tokio::test]
    async fn data_read_early_stop_verifies_legacy_inline_checksum_payload() {
        let bucket = "legacy-inline-data-get-fanout-bucket";
        let object = "legacy-inline-data-get-object";
        let payload = b"legacy inline payload whose size is not divisible by the data shard count";
        let (_dirs, disks) = call_counter_local_disks(bucket, 4).await;
        let files = inline_metadata_fanout_fileinfos_with_mode(bucket, object, payload, true).await;
        let distribution = files
            .first()
            .map(|file| file.erasure.distribution.clone())
            .expect("legacy fixture should include metadata");
        let order = bounded_metadata_fanout_order(bucket, object, 4, 2);
        let mut parts_metadata = vec![FileInfo::default(); 4];
        for disk_index in order.into_iter().take(3) {
            let block_index = distribution
                .get(disk_index)
                .copied()
                .expect("legacy fixture distribution should cover every disk");
            parts_metadata[disk_index] = files
                .get(block_index.checked_sub(1).expect("erasure block indexes are one-based"))
                .expect("legacy fixture should include every distributed shard")
                .clone();
        }
        let candidate = parts_metadata
            .iter()
            .find(|file| file.name == object)
            .expect("legacy fixture should include observed metadata")
            .clone();

        assert!(
            data_read_early_stop_inline_body_miss_reason(bucket, object, &candidate, &parts_metadata, &disks)
                .await
                .is_none(),
            "legacy inline metadata must use the legacy bitrot shard sizing and checksum algorithm"
        );
    }

    #[tokio::test]
    async fn data_read_early_stop_reports_inline_miss_reasons() {
        let bucket = "inline-data-get-miss-reason-bucket";
        let object = "inline-data-get-miss-reason-object";
        let payload = b"verified inline payload";
        let (_dirs, disks) = call_counter_local_disks(bucket, 4).await;
        let files = inline_metadata_fanout_fileinfos_with_mode(bucket, object, payload, false).await;
        let distribution = files
            .first()
            .map(|file| file.erasure.distribution.clone())
            .expect("fixture should include metadata");
        let order = bounded_metadata_fanout_order(bucket, object, 4, 2);
        let mut parts_metadata = vec![FileInfo::default(); 4];
        for disk_index in order.into_iter().take(3) {
            let block_index = distribution
                .get(disk_index)
                .copied()
                .expect("fixture distribution should cover every disk");
            parts_metadata[disk_index] = files
                .get(block_index.checked_sub(1).expect("erasure block indexes are one-based"))
                .expect("fixture should include every distributed shard")
                .clone();
        }
        let candidate = parts_metadata
            .iter()
            .find(|file| file.name == object)
            .expect("fixture should include observed metadata")
            .clone();
        let data_disk = distribution
            .iter()
            .position(|block_index| *block_index == 1)
            .expect("fixture distribution should include first data shard");

        assert_eq!(
            data_read_early_stop_inline_body_miss_reason(bucket, object, &candidate, &parts_metadata, &disks).await,
            None
        );

        let mut not_inline = candidate.clone();
        rustfs_utils::http::remove_str(&mut not_inline.metadata, rustfs_utils::http::SUFFIX_INLINE_DATA);
        assert_eq!(
            data_read_early_stop_inline_body_miss_reason(bucket, object, &not_inline, &parts_metadata, &disks).await,
            Some(GET_METADATA_EARLY_STOP_REASON_DATA_READ_INLINE_NOT_INLINE)
        );

        let mut remote = candidate.clone();
        remote.transition_status = TRANSITION_COMPLETE.to_string();
        assert_eq!(
            data_read_early_stop_inline_body_miss_reason(bucket, object, &remote, &parts_metadata, &disks).await,
            Some(GET_METADATA_EARLY_STOP_REASON_DATA_READ_INLINE_REMOTE)
        );

        let mut transformed = candidate.clone();
        rustfs_utils::http::insert_str(&mut transformed.metadata, rustfs_utils::http::SUFFIX_COMPRESSION, "zstd".to_string());
        assert_eq!(
            data_read_early_stop_inline_body_miss_reason(bucket, object, &transformed, &parts_metadata, &disks).await,
            Some(GET_METADATA_EARLY_STOP_REASON_DATA_READ_INLINE_TRANSFORMED)
        );

        let mut deleted = candidate.clone();
        deleted.deleted = true;
        assert_eq!(
            data_read_early_stop_inline_body_miss_reason(bucket, object, &deleted, &parts_metadata, &disks).await,
            Some(GET_METADATA_EARLY_STOP_REASON_DATA_READ_INLINE_DELETED)
        );

        let mut zero_size = candidate.clone();
        zero_size.size = 0;
        assert_eq!(
            data_read_early_stop_inline_body_miss_reason(bucket, object, &zero_size, &parts_metadata, &disks).await,
            Some(GET_METADATA_EARLY_STOP_REASON_DATA_READ_INLINE_SIZE)
        );

        let mut multipart = candidate.clone();
        multipart.parts.push(multipart.parts[0].clone());
        assert_eq!(
            data_read_early_stop_inline_body_miss_reason(bucket, object, &multipart, &parts_metadata, &disks).await,
            Some(GET_METADATA_EARLY_STOP_REASON_DATA_READ_INLINE_PART_SHAPE)
        );

        let mut invalid_geometry = candidate.clone();
        invalid_geometry.erasure.data_blocks = 0;
        assert_eq!(
            data_read_early_stop_inline_body_miss_reason(bucket, object, &invalid_geometry, &parts_metadata, &disks).await,
            Some(GET_METADATA_EARLY_STOP_REASON_DATA_READ_INLINE_GEOMETRY)
        );

        let mut missing_shard = parts_metadata.clone();
        missing_shard[data_disk] = FileInfo::default();
        assert_eq!(
            data_read_early_stop_inline_body_miss_reason(bucket, object, &candidate, &missing_shard, &disks).await,
            Some(GET_METADATA_EARLY_STOP_REASON_DATA_READ_INLINE_MISSING_SHARD)
        );

        let mut missing_payload = parts_metadata.clone();
        missing_payload[data_disk].data = None;
        assert_eq!(
            data_read_early_stop_inline_body_miss_reason(bucket, object, &candidate, &missing_payload, &disks).await,
            Some(GET_METADATA_EARLY_STOP_REASON_DATA_READ_INLINE_MISSING_PAYLOAD)
        );

        let mut identity_mismatch = parts_metadata.clone();
        identity_mismatch[data_disk].version_id = Some(Uuid::new_v4());
        assert_eq!(
            data_read_early_stop_inline_body_miss_reason(bucket, object, &candidate, &identity_mismatch, &disks).await,
            Some(GET_METADATA_EARLY_STOP_REASON_DATA_READ_INLINE_IDENTITY_MISMATCH)
        );

        let mut corrupt = parts_metadata.clone();
        if let Some(data) = corrupt[data_disk].data.as_mut() {
            let mut corrupt_data = data.to_vec();
            corrupt_data[0] ^= 0x01;
            *data = Bytes::from(corrupt_data);
        }
        assert_eq!(
            data_read_early_stop_inline_body_miss_reason(bucket, object, &candidate, &corrupt, &disks).await,
            Some(GET_METADATA_EARLY_STOP_REASON_DATA_READ_INLINE_BODY_VERIFY)
        );

        let mut trailing = parts_metadata.clone();
        let mut inline_data = trailing[data_disk].data.as_ref().expect("fixture inline bytes").to_vec();
        inline_data.push(0x7b);
        trailing[data_disk].data = Some(Bytes::from(inline_data));
        assert_eq!(
            data_read_early_stop_inline_body_miss_reason(bucket, object, &candidate, &trailing, &disks).await,
            Some(GET_METADATA_EARLY_STOP_REASON_DATA_READ_INLINE_BODY_VERIFY)
        );
    }

    #[test]
    #[serial_test::serial]
    fn metadata_fanout_lifecycle_records_real_early_stop_abort() {
        assert_metadata_fanout_lifecycle_records_real_early_stop_abort(
            "lifecycle-inline-data-get-fanout-bucket",
            "lifecycle-inline-data-get-object",
            GET_OBJECT_PATH_LEGACY_DUPLEX,
            false,
        );
    }

    #[test]
    #[serial_test::serial]
    fn metadata_fanout_lifecycle_records_bounded_early_stop_abort() {
        assert_metadata_fanout_lifecycle_records_real_early_stop_abort(
            "lifecycle-bounded-inline-data-get-fanout-bucket",
            "lifecycle-bounded-inline-data-get-object",
            GET_OBJECT_PATH_LEGACY_DUPLEX,
            true,
        );
    }

    #[test]
    #[serial_test::serial]
    fn metadata_fanout_lifecycle_records_internal_meta_early_stop_abort_path() {
        assert_metadata_fanout_lifecycle_records_real_early_stop_abort(
            RUSTFS_META_BUCKET,
            "buckets/.usage-cache/lifecycle-inline-data-get-object",
            GET_OBJECT_PATH_INTERNAL_META,
            false,
        );
    }

    #[test]
    #[serial_test::serial]
    fn metadata_fanout_records_internal_meta_final_miss_path() {
        const DISKS: usize = 4;
        let bucket = RUSTFS_META_BUCKET;
        let object = object_with_initial_data_shards(bucket, "buckets/.usage-cache/final-miss-inline-data-get-object", 2, 3);
        let corrupt_shard = initial_data_shard_indexes(bucket, &object, 2, 3)[0];
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("test runtime should build");
        let recorder = crate::test_metrics::CapturingRecorder::default();
        let previous_gate = rustfs_io_metrics::get_stage_metrics_enabled();
        rustfs_io_metrics::set_get_stage_metrics_enabled(true);

        metrics::with_local_recorder(&recorder, || {
            runtime.block_on(async {
                let (dirs, disks) = call_counter_local_disks(bucket, DISKS).await;
                install_inline_metadata_fanout_fileinfo(&disks, bucket, &object, b"verified inline payload", |files| {
                    if let Some(data) = files.get_mut(corrupt_shard - 1).and_then(|file| file.data.as_mut()) {
                        let mut corrupt = data.to_vec();
                        corrupt[0] ^= 0x01;
                        *data = Bytes::from(corrupt);
                    }
                })
                .await;
                temp_env::async_with_vars(
                    [
                        ("RUSTFS_GET_METADATA_EARLY_STOP_ENABLE", Some("true")),
                        ("RUSTFS_GET_METADATA_DATA_READ_EARLY_STOP_ENABLE", Some("true")),
                        ("RUSTFS_GET_METADATA_EARLY_STOP_BOUNDED_FANOUT", Some("true")),
                    ],
                    async {
                        let (parts_metadata, errs, diagnostics) = SetDisks::read_all_fileinfo_observed(
                            &disks, bucket, bucket, &object, "", true, false, false, true, 2,
                        )
                        .await
                        .expect("corrupt internal inline metadata should fall back to full fanout");

                        assert_eq!(diagnostics.total_responses(), DISKS);
                        assert_eq!(parts_metadata.iter().filter(|fi| fi.name == object).count(), DISKS);
                        assert!(errs.iter().all(Option::is_none));
                    },
                )
                .await;
                drop(dirs);
            });
        });
        rustfs_io_metrics::set_get_stage_metrics_enabled(previous_gate);

        assert_eq!(
            recorder.counter_value(
                "rustfs_io_get_object_metadata_early_stop_total",
                &[
                    ("path", GET_OBJECT_PATH_INTERNAL_META),
                    ("decision", "miss"),
                    ("reason", GET_METADATA_EARLY_STOP_REASON_DATA_READ_INLINE_BODY_VERIFY),
                ],
            ),
            1,
            "internal metadata final early-stop miss must retain its path label"
        );
        assert_eq!(
            recorder.counter_value(
                "rustfs_io_get_object_metadata_early_stop_total",
                &[
                    ("path", GET_OBJECT_PATH_LEGACY_DUPLEX),
                    ("decision", "miss"),
                    ("reason", GET_METADATA_EARLY_STOP_REASON_DATA_READ_INLINE_BODY_VERIFY),
                ],
            ),
            0,
            "internal metadata final early-stop miss must not leak into legacy_duplex"
        );
        assert_eq!(
            recorder.histogram_values(
                "rustfs_io_get_object_metadata_early_stop_saved_responses",
                &[("path", GET_OBJECT_PATH_INTERNAL_META)]
            ),
            vec![0.0],
            "internal metadata final miss must record zero saved responses on internal_meta"
        );
        assert!(
            recorder
                .histogram_values(
                    "rustfs_io_get_object_metadata_early_stop_saved_responses",
                    &[("path", GET_OBJECT_PATH_LEGACY_DUPLEX)]
                )
                .is_empty(),
            "internal metadata final miss saved responses must not leak into legacy_duplex"
        );
    }

    fn assert_metadata_fanout_lifecycle_records_real_early_stop_abort(
        bucket: &'static str,
        object_prefix: &str,
        expected_path: &'static str,
        bounded_fanout: bool,
    ) {
        const DISKS: usize = 4;
        let object = object_with_initial_data_shards(bucket, object_prefix, 2, 3);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("test runtime should build");
        let recorder = crate::test_metrics::CapturingRecorder::default();
        let previous_gate = rustfs_io_metrics::get_stage_metrics_enabled();
        rustfs_io_metrics::set_get_stage_metrics_enabled(true);

        metrics::with_local_recorder(&recorder, || {
            runtime.block_on(async {
                let (dirs, disks) = call_counter_local_disks(bucket, DISKS).await;
                install_inline_metadata_fanout_fileinfo(&disks, bucket, &object, b"verified inline payload", |_| {}).await;
                temp_env::async_with_vars(
                    [
                        ("RUSTFS_GET_METADATA_EARLY_STOP_ENABLE", Some("true")),
                        ("RUSTFS_GET_METADATA_DATA_READ_EARLY_STOP_ENABLE", Some("true")),
                        (
                            "RUSTFS_GET_METADATA_EARLY_STOP_BOUNDED_FANOUT",
                            Some(if bounded_fanout { "true" } else { "false" }),
                        ),
                    ],
                    async {
                        let barrier_disk = bounded_spare_disk_index(bucket, &object, 2, 2);
                        let barrier =
                            rename_fanout_barrier::arm(&object, barrier_disk, rename_fanout_barrier::PHASE_READ_VERSION);
                        // Keep one initial bounded read pending so its hedge is scheduled;
                        // eager fanout needs all quorum reads parked until the spare starts.
                        let quorum_disks = if bounded_fanout {
                            vec![bounded_metadata_fanout_order(bucket, &object, DISKS, 2)[0]]
                        } else {
                            (0..DISKS).filter(|&index| index != barrier_disk).collect()
                        };
                        let quorum_barriers = quorum_disks
                            .into_iter()
                            .map(|index| rename_fanout_barrier::arm(&object, index, rename_fanout_barrier::PHASE_READ_VERSION))
                            .collect::<Vec<_>>();
                        let disks_for_read = disks.clone();
                        let object_for_read = object.clone();
                        let mut read = tokio::spawn(async move {
                            SetDisks::read_all_fileinfo_observed(
                                &disks_for_read,
                                bucket,
                                bucket,
                                &object_for_read,
                                "",
                                true,
                                false,
                                false,
                                true,
                                2,
                            )
                            .await
                        });

                        tokio::time::timeout(BARRIER_PAUSE_GUARD, barrier.wait_until_paused())
                            .await
                            .expect("metadata fanout should pause the spare metadata task");
                        for quorum_barrier in &quorum_barriers {
                            quorum_barrier.release();
                        }
                        let (parts_metadata, errs, diagnostics) = tokio::time::timeout(BARRIER_PAUSE_GUARD, &mut read)
                            .await
                            .expect("verified inline quorum should abort the paused eager fanout")
                            .expect("read task should join")
                            .expect("verified inline metadata should reach early-stop quorum");

                        assert_eq!(diagnostics.total_responses(), 3);
                        assert_eq!(parts_metadata.iter().filter(|fi| fi.name == object).count(), 3);
                        assert!(errs.iter().all(Option::is_none));
                    },
                )
                .await;
                drop(dirs);
            });
        });
        rustfs_io_metrics::set_get_stage_metrics_enabled(previous_gate);

        assert_eq!(
            recorder.histogram_values("rustfs_io_get_object_metadata_fanout_scheduled", &[("path", expected_path)]),
            vec![4.0]
        );
        assert_eq!(
            recorder.histogram_values("rustfs_io_get_object_metadata_fanout_completed", &[("path", expected_path)]),
            vec![3.0]
        );
        assert_eq!(
            recorder.histogram_values("rustfs_io_get_object_metadata_fanout_cancelled", &[("path", expected_path)]),
            vec![1.0]
        );
        assert_eq!(
            recorder.counter_value(
                "rustfs_io_get_object_metadata_early_stop_total",
                &[
                    ("path", expected_path),
                    ("decision", "hit"),
                    ("reason", GET_METADATA_EARLY_STOP_REASON_VALID_QUORUM),
                ],
            ),
            1,
            "early-stop hit must retain its path label"
        );
        let unexpected_path = if expected_path == GET_OBJECT_PATH_INTERNAL_META {
            GET_OBJECT_PATH_LEGACY_DUPLEX
        } else {
            GET_OBJECT_PATH_INTERNAL_META
        };
        assert_eq!(
            recorder.counter_value(
                "rustfs_io_get_object_metadata_early_stop_total",
                &[
                    ("path", unexpected_path),
                    ("decision", "hit"),
                    ("reason", GET_METADATA_EARLY_STOP_REASON_VALID_QUORUM),
                ],
            ),
            0,
            "early-stop hit must not leak into the other metadata path"
        );
        assert_eq!(
            recorder.histogram_values("rustfs_io_get_object_metadata_early_stop_saved_responses", &[("path", expected_path)]),
            vec![1.0]
        );
        assert!(
            recorder
                .histogram_values("rustfs_io_get_object_metadata_early_stop_saved_responses", &[("path", unexpected_path)])
                .is_empty(),
            "early-stop saved responses must not leak into the other metadata path"
        );
    }

    #[tokio::test]
    async fn bounded_metadata_early_stop_full_waits_when_inline_data_is_corrupt() {
        const DISKS: usize = 4;
        let bucket = "bounded-inline-data-get-corrupt-bucket";
        let object = object_with_initial_data_shards(bucket, "bounded-inline-data-get-corrupt-object", 2, 3);
        let corrupt_shard = initial_data_shard_indexes(bucket, &object, 2, 3)[0];
        let (dirs, disks) = call_counter_local_disks(bucket, DISKS).await;
        install_inline_metadata_fanout_fileinfo(&disks, bucket, &object, b"verified inline payload", |files| {
            if let Some(data) = files.get_mut(corrupt_shard - 1).and_then(|file| file.data.as_mut()) {
                let mut corrupt = data.to_vec();
                corrupt[0] ^= 0x01;
                *data = Bytes::from(corrupt);
            }
        })
        .await;

        temp_env::async_with_vars(
            [
                ("RUSTFS_GET_METADATA_EARLY_STOP_ENABLE", Some("true")),
                ("RUSTFS_GET_METADATA_DATA_READ_EARLY_STOP_ENABLE", Some("true")),
                ("RUSTFS_GET_METADATA_EARLY_STOP_BOUNDED_FANOUT", Some("true")),
            ],
            async {
                let calls = disk_call_counters::observe(&object);
                let (parts_metadata, errs, diagnostics) =
                    SetDisks::read_all_fileinfo_observed(&disks, bucket, bucket, &object, "", true, false, false, true, 2)
                        .await
                        .expect("corrupt inline metadata should fall back to full fanout");

                assert_eq!(
                    calls.total(disk_call_counters::KIND_READ_VERSION),
                    DISKS as u64,
                    "inline bitrot failure must keep metadata fanout open instead of aborting spares"
                );
                assert_eq!(diagnostics.total_responses(), DISKS);
                assert_eq!(parts_metadata.iter().filter(|fi| fi.name == object).count(), DISKS);
                assert!(errs.iter().all(Option::is_none));
            },
        )
        .await;

        drop(dirs);
    }

    #[tokio::test]
    async fn bounded_metadata_early_stop_full_waits_when_inline_generation_differs() {
        const DISKS: usize = 4;
        let bucket = "bounded-inline-data-get-generation-bucket";
        let object = object_with_initial_data_shards(bucket, "bounded-inline-data-get-generation-object", 2, 3);
        let stale_shard = initial_data_shard_indexes(bucket, &object, 2, 3)[0];
        let (dirs, disks) = call_counter_local_disks(bucket, DISKS).await;
        install_inline_metadata_fanout_fileinfo(&disks, bucket, &object, b"verified inline payload", |files| {
            if let Some(file) = files.get_mut(stale_shard - 1) {
                file.version_id = Some(Uuid::new_v4());
            }
        })
        .await;

        temp_env::async_with_vars(
            [
                ("RUSTFS_GET_METADATA_EARLY_STOP_ENABLE", Some("true")),
                ("RUSTFS_GET_METADATA_DATA_READ_EARLY_STOP_ENABLE", Some("true")),
                ("RUSTFS_GET_METADATA_EARLY_STOP_BOUNDED_FANOUT", Some("true")),
            ],
            async {
                let calls = disk_call_counters::observe(&object);
                let (parts_metadata, errs, diagnostics) =
                    SetDisks::read_all_fileinfo_observed(&disks, bucket, bucket, &object, "", true, false, false, true, 2)
                        .await
                        .expect("mixed-generation inline metadata should fall back to full fanout");

                assert_eq!(
                    calls.total(disk_call_counters::KIND_READ_VERSION),
                    DISKS as u64,
                    "inline data from a different metadata generation must not satisfy the data-read gate"
                );
                assert_eq!(diagnostics.total_responses(), DISKS);
                assert_eq!(parts_metadata.iter().filter(|fi| fi.name == object).count(), DISKS);
                assert!(errs.iter().all(Option::is_none));
            },
        )
        .await;

        drop(dirs);
    }

    async fn assert_metadata_fanout_bounds_a_paused_disk(
        disks: &[Option<DiskStore>],
        bucket: &str,
        object: &str,
        paused_disk: usize,
    ) {
        let barrier = rename_fanout_barrier::arm(object, paused_disk, rename_fanout_barrier::PHASE_READ_VERSION);
        let calls = disk_call_counters::observe(object);
        let read = SetDisks::read_all_fileinfo_observed(disks, bucket, bucket, object, "", true, false, false, true, 2);

        // Hold the disk before its I/O begins. The quorum adapter must leave
        // its vote unavailable without counting a reply from that disk.
        let ((), result) = tokio::time::timeout(BARRIER_PAUSE_GUARD, async { tokio::join!(barrier.wait_until_paused(), read) })
            .await
            .expect("full fanout must dispatch the paused disk and finish within its grace");
        let (parts, errs, diagnostics) = result.expect("healthy metadata quorum should survive the straggler");

        for disk_index in 0..disks.len() {
            assert_eq!(
                calls.for_disk(disk_call_counters::KIND_READ_VERSION, disk_index),
                1,
                "full fanout must dispatch slot {disk_index} exactly once"
            );
        }
        assert_eq!(diagnostics.total_responses(), disks.len() - 1);
        assert!(matches!(errs[paused_disk], Some(DiskError::Timeout)));
        assert_eq!(errs.iter().filter(|error| error.is_some()).count(), 1);
        assert_eq!(parts.iter().filter(|part| part.name == object).count(), disks.len() - 1);
    }

    #[tokio::test]
    async fn cancelled_quorum_tails_on_two_peer_drives_do_not_trip_host_timeout() {
        let bucket = "peer-timeout-bucket";
        let object = "peer-timeout-object";
        let (_dirs, mut disks) = call_counter_local_disks(bucket, 4).await;
        install_metadata_fanout_fileinfo(&disks, bucket, object, None).await;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind test peer");
        let peer = format!("http://{}", listener.local_addr().expect("test peer address"));
        for (path, early_stop) in [("disk-a", "false"), ("disk-b", "true")] {
            let endpoint = Endpoint {
                url: url::Url::parse(&format!("{peer}/{path}")).expect("test disk URL"),
                is_local: false,
                pool_idx: 0,
                set_idx: 0,
                disk_idx: 3,
            };
            disks[3] = Some(
                new_disk(
                    &endpoint,
                    &DiskOption {
                        cleanup: false,
                        health_check: false,
                    },
                )
                .await
                .expect("test remote disk"),
            );
            temp_env::async_with_vars(
                [
                    ("RUSTFS_GET_METADATA_EARLY_STOP_ENABLE", Some(early_stop)),
                    ("RUSTFS_GET_METADATA_EARLY_STOP_BOUNDED_FANOUT", Some("false")),
                ],
                assert_metadata_fanout_bounds_a_paused_disk(&disks, bucket, object, 3),
            )
            .await;
        }
        assert!(!crate::cluster::rpc::remote_disk::peer_health_for_addr(&peer).is_degraded());
    }

    #[tokio::test]
    async fn bounded_metadata_early_stop_full_waits_when_inline_shard_identity_is_copied() {
        const DISKS: usize = 4;
        let bucket = "bounded-inline-data-get-copied-shard-bucket";
        let object = object_with_initial_data_shards(bucket, "bounded-inline-data-get-copied-shard-object", 2, 3);
        let data_shards = initial_data_shard_indexes(bucket, &object, 2, 3);
        let source_shard = data_shards[0];
        let target_shard = data_shards[1];
        let (dirs, disks) = call_counter_local_disks(bucket, DISKS).await;
        install_inline_metadata_fanout_fileinfo(&disks, bucket, &object, b"verified inline payload", |files| {
            let copied = files[source_shard - 1].clone();
            files[target_shard - 1].erasure.index = copied.erasure.index;
            files[target_shard - 1].data = copied.data;
        })
        .await;

        temp_env::async_with_vars(
            [
                ("RUSTFS_GET_METADATA_EARLY_STOP_ENABLE", Some("true")),
                ("RUSTFS_GET_METADATA_DATA_READ_EARLY_STOP_ENABLE", Some("true")),
                ("RUSTFS_GET_METADATA_EARLY_STOP_BOUNDED_FANOUT", Some("true")),
            ],
            assert_metadata_fanout_bounds_a_paused_disk(&disks, bucket, &object, bounded_spare_disk_index(bucket, &object, 2, 2)),
        )
        .await;

        drop(dirs);
    }

    #[tokio::test]
    async fn bounded_metadata_early_stop_full_waits_for_transformed_inline_metadata() {
        const DISKS: usize = 4;
        let bucket = "bounded-inline-data-get-transform-bucket";
        let (dirs, disks) = call_counter_local_disks(bucket, DISKS).await;

        async fn assert_full_wait(disks: &[Option<DiskStore>], bucket: &str, object: &str, mutate: impl FnOnce(&mut [FileInfo])) {
            const DISKS: usize = 4;
            install_inline_metadata_fanout_fileinfo(disks, bucket, object, b"verified inline payload", mutate).await;

            temp_env::async_with_vars(
                [
                    ("RUSTFS_GET_METADATA_EARLY_STOP_ENABLE", Some("true")),
                    ("RUSTFS_GET_METADATA_DATA_READ_EARLY_STOP_ENABLE", Some("true")),
                    ("RUSTFS_GET_METADATA_EARLY_STOP_BOUNDED_FANOUT", Some("true")),
                ],
                async {
                    let calls = disk_call_counters::observe(object);
                    let (parts_metadata, errs, diagnostics) =
                        SetDisks::read_all_fileinfo_observed(disks, bucket, bucket, object, "", true, false, false, true, 2)
                            .await
                            .expect("transformed inline metadata should fall back to full fanout");

                    assert_eq!(
                        calls.total(disk_call_counters::KIND_READ_VERSION),
                        DISKS as u64,
                        "transformed inline metadata must not pass the plaintext data-read gate"
                    );
                    assert_eq!(diagnostics.total_responses(), DISKS);
                    assert_eq!(parts_metadata.iter().filter(|fi| fi.name == object).count(), DISKS);
                    assert!(errs.iter().all(Option::is_none));
                },
            )
            .await;
        }

        assert_full_wait(&disks, bucket, "bounded-inline-data-get-compressed-object", |files| {
            for file in files {
                rustfs_utils::http::insert_str(&mut file.metadata, rustfs_utils::http::SUFFIX_COMPRESSION, "zstd".to_string());
            }
        })
        .await;

        assert_full_wait(&disks, bucket, "bounded-inline-data-get-encrypted-object", |files| {
            for file in files {
                file.metadata
                    .insert(rustfs_utils::http::headers::SSEC_ALGORITHM_HEADER.to_string(), "AES256".to_string());
            }
        })
        .await;

        drop(dirs);
    }

    #[tokio::test]
    async fn bounded_metadata_early_stop_full_waits_for_unsafe_inline_metadata_shapes() {
        const DISKS: usize = 4;
        let bucket = "bounded-inline-data-get-unsafe-shape-bucket";
        let (dirs, disks) = call_counter_local_disks(bucket, DISKS).await;

        async fn assert_full_wait(disks: &[Option<DiskStore>], bucket: &str, object: &str, mutate: impl FnOnce(&mut [FileInfo])) {
            const DISKS: usize = 4;
            install_inline_metadata_fanout_fileinfo(disks, bucket, object, b"verified inline payload", mutate).await;

            temp_env::async_with_vars(
                [
                    ("RUSTFS_GET_METADATA_EARLY_STOP_ENABLE", Some("true")),
                    ("RUSTFS_GET_METADATA_DATA_READ_EARLY_STOP_ENABLE", Some("true")),
                    ("RUSTFS_GET_METADATA_EARLY_STOP_BOUNDED_FANOUT", Some("true")),
                ],
                async {
                    let calls = disk_call_counters::observe(object);
                    let (parts_metadata, errs, diagnostics) =
                        SetDisks::read_all_fileinfo_observed(disks, bucket, bucket, object, "", true, false, false, true, 2)
                            .await
                            .expect("unsafe inline metadata shape should fall back to full fanout");

                    assert_eq!(
                        calls.total(disk_call_counters::KIND_READ_VERSION),
                        DISKS as u64,
                        "unsafe inline metadata shape {object} must not abort remaining metadata responses"
                    );
                    assert_eq!(diagnostics.total_responses(), DISKS);
                    assert_eq!(parts_metadata.iter().filter(|fi| fi.name == object).count(), DISKS);
                    assert!(errs.iter().all(Option::is_none));
                },
            )
            .await;
        }

        assert_full_wait(&disks, bucket, "bounded-inline-data-get-remote-object", |files| {
            for file in files {
                file.transition_status = TRANSITION_COMPLETE.to_string();
            }
        })
        .await;

        assert_full_wait(&disks, bucket, "bounded-inline-data-get-zero-size-object", |files| {
            for file in files {
                file.size = 0;
                if let Some(part) = file.parts.first_mut() {
                    part.size = 0;
                }
            }
        })
        .await;

        assert_full_wait(&disks, bucket, "bounded-inline-data-get-multipart-object", |files| {
            for file in files {
                let mut second_part = file.parts[0].clone();
                second_part.number = 2;
                file.parts.push(second_part);
            }
        })
        .await;

        assert_full_wait(&disks, bucket, "bounded-inline-data-get-part-size-mismatch-object", |files| {
            for file in files {
                if let Some(part) = file.parts.first_mut() {
                    part.size = part.size.saturating_add(1);
                }
            }
        })
        .await;

        assert_full_wait(&disks, bucket, "bounded-inline-data-get-oversize-object", |files| {
            for file in files {
                let oversize = file.erasure.block_size.saturating_add(1);
                file.size = i64::try_from(oversize).expect("test block size should fit i64");
                if let Some(part) = file.parts.first_mut() {
                    part.size = oversize;
                }
            }
        })
        .await;

        drop(dirs);
    }

    #[tokio::test]
    async fn bounded_metadata_early_stop_full_waits_for_purge_pending_inline_payload() {
        const DISKS: usize = 4;
        let bucket = "bounded-inline-data-get-purge-pending-bucket";
        let object = object_with_initial_data_shards(bucket, "bounded-inline-data-get-purge-pending-object", 2, 3);
        let (dirs, disks) = call_counter_local_disks(bucket, DISKS).await;
        install_inline_metadata_fanout_fileinfo(&disks, bucket, &object, b"verified inline payload", |files| {
            for file in files {
                rustfs_utils::http::insert_str(
                    &mut file.metadata,
                    rustfs_utils::http::SUFFIX_PURGESTATUS,
                    "target=PENDING;".to_string(),
                );
                let replication_state = crate::bucket::replication::ReplicationState {
                    version_purge_status_internal: Some("target=PENDING;".to_string()),
                    purge_targets: crate::bucket::replication::version_purge_statuses_map("target=PENDING;"),
                    ..Default::default()
                };
                file.replication_state_internal =
                    Some(crate::bucket::replication::replication_state_to_filemeta(&replication_state));
                file.deleted = true;
                assert!(
                    !file.is_canonical_delete_marker(),
                    "test fixture must remain an erasure-backed purge-pending payload"
                );
            }
        })
        .await;

        temp_env::async_with_vars(
            [
                ("RUSTFS_GET_METADATA_EARLY_STOP_ENABLE", Some("true")),
                ("RUSTFS_GET_METADATA_DATA_READ_EARLY_STOP_ENABLE", Some("true")),
                ("RUSTFS_GET_METADATA_EARLY_STOP_BOUNDED_FANOUT", Some("true")),
            ],
            assert_metadata_fanout_bounds_a_paused_disk(&disks, bucket, &object, bounded_spare_disk_index(bucket, &object, 2, 2)),
        )
        .await;

        drop(dirs);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn bounded_non_inline_data_get_immediately_forces_full_fanout() {
        const DISKS: usize = 4;
        let bucket = "bounded-data-get-hedge-bucket";
        let object = "bounded-data-get-hedge-object";
        let (dirs, disks) = call_counter_local_disks(bucket, DISKS).await;
        install_metadata_fanout_fileinfo(&disks, bucket, object, None).await;

        temp_env::async_with_vars(
            [
                ("RUSTFS_GET_METADATA_EARLY_STOP_ENABLE", Some("true")),
                ("RUSTFS_GET_METADATA_DATA_READ_EARLY_STOP_ENABLE", Some("true")),
                ("RUSTFS_GET_METADATA_EARLY_STOP_BOUNDED_FANOUT", Some("true")),
            ],
            assert_metadata_fanout_bounds_a_paused_disk(&disks, bucket, object, 2),
        )
        .await;

        drop(dirs);
    }

    #[tokio::test]
    async fn bounded_metadata_early_stop_defaults_keep_non_inline_data_get_full_fanout() {
        const DISKS: usize = 4;
        let bucket = "bounded-data-get-default-bucket";
        let object = "bounded-data-get-default-object";
        let (dirs, disks) = call_counter_local_disks(bucket, DISKS).await;
        install_metadata_fanout_fileinfo(&disks, bucket, object, None).await;

        temp_env::async_with_vars(
            [
                ("RUSTFS_GET_METADATA_EARLY_STOP_ENABLE", None::<&str>),
                ("RUSTFS_GET_METADATA_DATA_READ_EARLY_STOP_ENABLE", None::<&str>),
                ("RUSTFS_GET_METADATA_EARLY_STOP_BOUNDED_FANOUT", None::<&str>),
            ],
            assert_metadata_fanout_bounds_a_paused_disk(&disks, bucket, object, 2),
        )
        .await;

        drop(dirs);
    }

    #[tokio::test]
    async fn bounded_metadata_early_stop_falls_back_to_full_fanout_on_data_read_error() {
        const DISKS: usize = 4;
        let bucket = "bounded-data-get-error-bucket";
        let object = "bounded-data-get-error-object";
        let (dirs, disks) = call_counter_local_disks(bucket, DISKS).await;
        install_metadata_fanout_fileinfo(&disks, bucket, object, Some(0)).await;

        temp_env::async_with_vars(
            [
                ("RUSTFS_GET_METADATA_EARLY_STOP_ENABLE", Some("true")),
                ("RUSTFS_GET_METADATA_DATA_READ_EARLY_STOP_ENABLE", Some("true")),
                ("RUSTFS_GET_METADATA_EARLY_STOP_BOUNDED_FANOUT", Some("true")),
            ],
            async {
                let calls = disk_call_counters::observe(object);
                let (_, errs, diagnostics) =
                    SetDisks::read_all_fileinfo_observed(&disks, bucket, bucket, object, "", true, false, false, true, 2)
                        .await
                        .expect("metadata fanout should complete after falling back to all disks");

                assert_eq!(
                    calls.total(disk_call_counters::KIND_READ_VERSION),
                    DISKS as u64,
                    "a data-read error must force bounded fanout to schedule every disk before returning"
                );
                assert_eq!(diagnostics.total_responses(), DISKS);
                assert!(
                    errs.iter()
                        .any(|err| err.as_ref().is_some_and(|err| matches!(err, DiskError::FileNotFound)))
                );
            },
        )
        .await;

        drop(dirs);
    }

    /// Bound for the pause handshake. This is a hang-guard, not a timing
    /// dependency: under a working barrier `wait_until_paused` returns via the
    /// `Notify` handshake far below this bound regardless of IO pressure, so the
    /// assertions never depend on the value. It only turns a neutralized-barrier
    /// hang into a deterministic failure instead of an infinite wait.
    const BARRIER_PAUSE_GUARD: std::time::Duration = std::time::Duration::from_secs(10);

    #[tokio::test]
    async fn rename_tail_join_error_fails_safe_to_heal() {
        let submissions = Arc::new(std::sync::Mutex::new(Vec::new()));
        let captured = Arc::clone(&submissions);
        let cleanup_called = Arc::new(std::sync::Mutex::new(false));
        let cleanup_captured = Arc::clone(&cleanup_called);
        let finalize_called = Arc::new(std::sync::Mutex::new(false));
        let finalize_captured = Arc::clone(&finalize_called);
        let tail_drain = tokio::spawn(async {
            panic!("injected rename tail join failure");
            #[allow(unreachable_code)]
            None
        });
        let (release, released) = oneshot::channel::<bool>();
        drop(release);

        finish_rename_tail_heal(
            tail_drain,
            released,
            (),
            ("bucket".to_owned(), "object".to_owned()),
            move || async move {
                *finalize_captured.lock().expect("finalize recorder should not poison") = true;
            },
            move |(), _, _, _| async move {
                *cleanup_captured.lock().expect("cleanup recorder should not poison") = true;
            },
            |request| async move {
                captured.lock().expect("submission recorder should not poison").push(request);
            },
        )
        .await;

        assert_eq!(
            submissions.lock().expect("submission recorder should not poison").len(),
            1,
            "a tail JoinError must fail safe to heal"
        );
        assert!(
            !*cleanup_called.lock().expect("cleanup recorder should not poison"),
            "a tail JoinError must preserve staging that an in-flight disk task may still need"
        );
        assert!(
            *finalize_called.lock().expect("finalize recorder should not poison"),
            "a completed tail JoinError must release resources needed only by disk rename tasks"
        );
    }

    fn rename_barrier_fileinfos(object: &str, count: usize) -> Vec<FileInfo> {
        (0..count).map(|_| metadata_test_fileinfo(object)).collect()
    }

    fn rename_commit_fileinfos(object: &str, count: usize, etag: &str) -> Vec<FileInfo> {
        (0..count)
            .map(|idx| {
                let mut file_info = metadata_test_fileinfo(object);
                file_info.mod_time = Some(OffsetDateTime::now_utc());
                file_info.erasure.index = idx + 1;
                file_info.data = Some(Bytes::from_static(b"inline-body"));
                file_info.set_inline_data();
                file_info.metadata.insert("etag".to_string(), etag.to_string());
                file_info
            })
            .collect()
    }

    #[tokio::test]
    async fn rename_data_skips_offline_placeholder_when_validating_new_metadata() {
        let (_dirs, mut online_disks) = call_counter_local_disks("rename-validation-bucket", 1).await;
        let online_disk = online_disks.pop().expect("one test disk should be present");
        let mut file_info = metadata_test_fileinfo("rename-unassigned-index");
        file_info.erasure.index = 0;

        let err = SetDisks::rename_data(
            &[None, online_disk],
            RUSTFS_META_TMP_BUCKET,
            "source",
            &[FileInfo::default(), file_info],
            "bucket",
            "object",
            1,
        )
        .await
        .expect_err("the missing staged source must fail after metadata validation");

        assert_ne!(err, DiskError::FileCorrupt);
    }

    #[tokio::test]
    async fn rename_data_accepts_canonical_delete_marker() {
        let bucket = "rename-delete-marker-bucket";
        let object = "object";
        let (_dirs, mut online_disks) = call_counter_local_disks(bucket, 1).await;
        let online_disk = online_disks.pop().expect("one test disk slot should be present");
        let disk = online_disk.as_ref().expect("test disk should be online");
        match disk.make_volume(RUSTFS_META_TMP_BUCKET).await {
            Ok(()) | Err(DiskError::VolumeExists) => {}
            Err(err) => panic!("temporary metadata volume should be available: {err:?}"),
        }
        let version_id = Uuid::new_v4();
        let mut marker = metadata_test_delete_marker(object, version_id, OffsetDateTime::now_utc());
        marker
            .metadata
            .insert("x-rustfs-internal-purgestatus".to_string(), "pending".to_string());

        SetDisks::rename_data(
            &[None, online_disk.clone()],
            RUSTFS_META_TMP_BUCKET,
            "source",
            &[FileInfo::default(), marker],
            bucket,
            object,
            1,
        )
        .await
        .expect("canonical delete marker should commit without erasure payload");

        let stored = disk
            .read_version("", bucket, object, &version_id.to_string(), &ReadOptions::default())
            .await
            .expect("committed delete marker should be readable");

        assert!(stored.deleted);
        assert_eq!(stored.version_id, Some(version_id));
        assert_eq!(stored.erasure.index, 0);
        assert_eq!(stored.metadata.get("x-rustfs-internal-purgestatus").map(String::as_str), Some("pending"));
    }

    #[tokio::test]
    async fn rename_data_preserves_null_delete_marker_type() {
        let bucket = "rename-null-marker-bucket";
        let object = "object";
        let (_dirs, mut online_disks) = call_counter_local_disks(bucket, 1).await;
        let online_disk = online_disks.pop().expect("one test disk slot should be present");
        let disk = online_disk.as_ref().expect("test disk should be online");
        match disk.make_volume(RUSTFS_META_TMP_BUCKET).await {
            Ok(()) | Err(DiskError::VolumeExists) => {}
            Err(err) => panic!("temporary metadata volume should be available: {err:?}"),
        }
        let marker = metadata_test_delete_marker(object, Uuid::new_v4(), OffsetDateTime::now_utc());
        let marker = FileInfo {
            version_id: None,
            ..marker
        };

        SetDisks::rename_data(
            std::slice::from_ref(&online_disk),
            RUSTFS_META_TMP_BUCKET,
            "source",
            &[marker],
            bucket,
            object,
            1,
        )
        .await
        .expect("null delete marker should commit");

        let stored = disk
            .read_version("", bucket, object, "", &ReadOptions::default())
            .await
            .expect("null delete marker should remain readable");
        assert!(stored.deleted);
        assert_eq!(stored.version_id, None);
        assert!(stored.is_canonical_delete_marker());
    }

    /// Overwriting an inline version with a non-inline one stages the old
    /// xl.meta as `<object>/<synthetic-rollback-dir>/xl.meta.bkp` for the
    /// quorum-failure undo. After a successful quorum commit that dir must be
    /// reclaimed — leftover residue keeps DeleteBucket failing with
    /// BucketNotEmpty long after the object itself is deleted.
    #[tokio::test]
    #[serial_test::serial(capacity_dirty_scope)]
    async fn rename_data_reclaims_synthetic_inline_rollback_dir_after_commit() {
        let bucket = "rename-inline-rollback-bucket";
        let object = "object";
        let (dirs, mut online_disks) = call_counter_local_disks(bucket, 1).await;
        let online_disk = online_disks.pop().expect("one test disk slot should be present");
        let disk = online_disk.as_ref().expect("test disk should be online");
        match disk.make_volume(RUSTFS_META_TMP_BUCKET).await {
            Ok(()) | Err(DiskError::VolumeExists) => {}
            Err(err) => panic!("temporary metadata volume should be available: {err:?}"),
        }

        let disk_root = dirs[0].path();

        // Commit an inline version (data carried in xl.meta, no data dir).
        let mut inline_fi = metadata_test_fileinfo(object);
        inline_fi.data = Some(Bytes::from_static(b"inline-body"));
        inline_fi.mod_time = Some(OffsetDateTime::now_utc());
        std::fs::create_dir_all(disk_root.join(RUSTFS_META_TMP_BUCKET).join("tmp-inline"))
            .expect("inline staging dir should be created");
        // Use rename_data_owned so we can await the tail_drain for cleanup.
        let commit = SetDisks::rename_data_owned(
            std::slice::from_ref(&online_disk),
            (RUSTFS_META_TMP_BUCKET, "tmp-inline"),
            vec![inline_fi],
            (bucket, object),
            1,
            true,
        )
        .await
        .expect("inline version should commit");
        if let Some(td) = commit.tail_drain {
            td.await
                .expect("inline commit tail drain must succeed")
                .expect("committed inline tail must report convergence");
        }

        // Overwrite the same (nil) version with a non-inline one.
        let new_data_dir = Uuid::new_v4();
        let mut streaming_fi = metadata_test_fileinfo(object);
        streaming_fi.data_dir = Some(new_data_dir);
        streaming_fi.mod_time = Some(OffsetDateTime::now_utc());
        let staged_data_dir = disk_root
            .join(RUSTFS_META_TMP_BUCKET)
            .join("tmp-streaming")
            .join(new_data_dir.to_string());
        std::fs::create_dir_all(&staged_data_dir).expect("streaming staging dir should be created");
        std::fs::write(staged_data_dir.join("part.1"), b"streamed-body").expect("staged part should be written");
        let commit = SetDisks::rename_data_owned(
            std::slice::from_ref(&online_disk),
            (RUSTFS_META_TMP_BUCKET, "tmp-streaming"),
            vec![streaming_fi],
            (bucket, object),
            1,
            true,
        )
        .await
        .expect("non-inline overwrite should commit");
        if let Some(td) = commit.tail_drain {
            td.await
                .expect("non-inline overwrite tail drain must succeed")
                .expect("committed non-inline tail must report convergence");
        }

        let mut leftovers: Vec<String> = std::fs::read_dir(disk_root.join(bucket).join(object))
            .expect("committed object dir should be readable")
            .map(|entry| {
                entry
                    .expect("object dir entry should be readable")
                    .file_name()
                    .to_string_lossy()
                    .into_owned()
            })
            .collect();
        leftovers.sort();
        assert_eq!(
            leftovers,
            vec![new_data_dir.to_string(), STORAGE_FORMAT_FILE.to_string()],
            "only the committed data dir and xl.meta may remain — synthetic rollback residue breaks DeleteBucket"
        );
    }

    #[tokio::test]
    async fn rename_delete_marker_quorum_failure_restores_existing_metadata() {
        let bucket = "rename-marker-quorum-bucket";
        let object = "object";
        let (_dirs, mut online_disks) = call_counter_local_disks(bucket, 1).await;
        let online_disk = online_disks.pop().expect("one test disk slot should be present");
        let disk = online_disk.as_ref().expect("test disk should be online");
        match disk.make_volume(RUSTFS_META_TMP_BUCKET).await {
            Ok(()) | Err(DiskError::VolumeExists) => {}
            Err(err) => panic!("temporary metadata volume should be available: {err:?}"),
        }
        let old_version_id = Uuid::new_v4();
        let mut old = metadata_test_fileinfo(object);
        old.version_id = Some(old_version_id);
        old.mod_time = Some(OffsetDateTime::now_utc());
        disk.write_metadata(bucket, bucket, object, old)
            .await
            .expect("old metadata should be written");
        let marker_version_id = Uuid::new_v4();
        let marker = metadata_test_delete_marker(object, marker_version_id, OffsetDateTime::now_utc());

        let err = SetDisks::rename_data(
            &[online_disk.clone(), None],
            RUSTFS_META_TMP_BUCKET,
            "source",
            &[marker, FileInfo::default()],
            bucket,
            object,
            2,
        )
        .await
        .expect_err("quorum-minus-one marker commit should fail");

        assert_eq!(err, DiskError::ErasureWriteQuorum);
        let restored = disk
            .read_version("", bucket, object, &old_version_id.to_string(), &ReadOptions::default())
            .await
            .expect("old metadata should remain after rollback");
        assert!(!restored.deleted);
        assert_eq!(restored.version_id, Some(old_version_id));
        assert!(matches!(
            disk.read_version("", bucket, object, &marker_version_id.to_string(), &ReadOptions::default())
                .await,
            Err(DiskError::FileVersionNotFound)
        ));
    }

    /// Demo / regression guard for the backlog#1325 rename fan-out pause barrier
    /// and background-task introspection. Serves the barrier-style acceptance of
    /// #1312 ("assert no background disk write remains after release").
    ///
    /// It drives the real `SetDisks::rename_data` fan-out: a barrier is armed at
    /// the first disk's `rename` phase, and the test awaits that pause point,
    /// asserts a background disk task is still in flight, releases it, and then
    /// asserts the in-flight count drains to zero once the fan-out completes.
    ///
    /// Neutralizing the barrier seam (`rename_fanout_barrier` -> immediate no-op)
    /// makes `wait_until_paused` never wake, so the guarded await elapses and the
    /// test fails. Neutralizing the task guard (`rename_fanout_task_guard` ->
    /// `()`) pins `running()` at zero, so the "still in flight" assertion fails.
    #[tokio::test]
    async fn rename_fanout_barrier_pauses_and_reports_running_background_tasks() {
        const DISKS: usize = 4;
        let bucket = "rename-barrier-bucket";
        let object = "rename-barrier-object";
        let (dirs, disks) = call_counter_local_disks(bucket, DISKS).await;
        let file_infos = rename_barrier_fileinfos(object, DISKS);

        let tracker = rename_fanout_barrier::observe_tasks(object);
        assert_eq!(tracker.running(), 0, "no fan-out tasks before rename starts");

        let barrier = rename_fanout_barrier::arm(object, 0, rename_fanout_barrier::PHASE_RENAME);

        // Run the real rename fan-out concurrently with the control flow so we can
        // introspect while it is parked at the first disk's rename checkpoint.
        let rename_fut = SetDisks::rename_data(&disks, bucket, object, &file_infos, bucket, object, DISKS - 1);
        let control_fut = async {
            tokio::time::timeout(BARRIER_PAUSE_GUARD, barrier.wait_until_paused())
                .await
                .expect("fan-out must reach the armed rename barrier");
            assert!(barrier.is_paused(), "target task must be parked at the checkpoint");
            assert!(tracker.running() >= 1, "a background rename task must still be in flight while paused");
            barrier.release();
        };
        let (_rename_res, ()) = tokio::join!(rename_fut, control_fut);

        // The fan-out has fully joined -> every task guard has dropped.
        assert_eq!(tracker.running(), 0, "no background rename task may remain once the fan-out has drained");

        drop(dirs);
    }

    #[tokio::test]
    #[serial_test::serial(capacity_dirty_scope)]
    async fn rename_fanout_drains_after_caller_cancellation() {
        const DISKS: usize = 4;
        let bucket = "rename-cancel-bucket";
        let object = "rename-cancel-object";
        let (dirs, disks) = call_counter_local_disks(bucket, DISKS).await;
        let marker = metadata_test_delete_marker(object, Uuid::new_v4(), OffsetDateTime::now_utc());
        let file_infos = vec![marker; DISKS];
        let tracker = rename_fanout_barrier::observe_tasks(object);
        let barrier = rename_fanout_barrier::arm(object, 0, rename_fanout_barrier::PHASE_RENAME);

        let rename =
            tokio::spawn(
                async move { SetDisks::rename_data(&disks, bucket, object, &file_infos, bucket, object, DISKS - 1).await },
            );
        tokio::time::timeout(BARRIER_PAUSE_GUARD, barrier.wait_until_paused())
            .await
            .expect("rename fan-out must reach the armed barrier");
        rename.abort();
        assert!(
            rename
                .await
                .expect_err("aborted caller should report cancellation")
                .is_cancelled(),
            "caller task should be cancelled, not panic"
        );
        assert!(tracker.running() >= 1, "the coordinator must retain in-flight disk mutations");

        barrier.release();
        tokio::time::timeout(BARRIER_PAUSE_GUARD, async {
            while tracker.running() != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("cancelled caller's disk mutations must drain");

        for (idx, dir) in dirs.iter().enumerate() {
            assert!(
                dir.path().join(bucket).join(object).join(STORAGE_FORMAT_FILE).exists(),
                "disk {idx} must finish the rename after caller cancellation"
            );
        }
    }

    #[tokio::test]
    #[serial_test::serial(capacity_dirty_scope)]
    async fn rename_data_bounds_cold_connect_after_durable_quorum() {
        const DISKS: usize = 4;
        let bucket = "rename-connect-tail-bucket";
        let object = "rename-connect-tail-object";
        let (dirs, mut disks) = call_counter_local_disks(bucket, DISKS).await;
        prepare_rename_source_dirs(&dirs, &disks, "source").await;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind cold peer");
        // The TCP socket remains open, but there is no TLS server to finish the dial.
        let endpoint = crate::disk::endpoint::Endpoint {
            url: url::Url::parse(&format!("https://{}/data/rustfs0", listener.local_addr().expect("cold peer address")))
                .expect("cold peer URL"),
            is_local: false,
            pool_idx: 0,
            set_idx: 0,
            disk_idx: 3,
        };
        disks[DISKS - 1] = Some(
            crate::disk::new_disk(
                &endpoint,
                &crate::disk::DiskOption {
                    cleanup: false,
                    health_check: false,
                },
            )
            .await
            .expect("construct remote disk"),
        );
        let file_infos = rename_commit_fileinfos(object, DISKS, "bounded-connect-etag");
        let commit = temp_env::async_with_vars([(rustfs_config::ENV_INTERNODE_CONNECT_TIMEOUT_SECS, Some("15"))], async {
            tokio::time::timeout(
                Duration::from_secs(5),
                SetDisks::rename_data_owned_with_fence(
                    &disks,
                    (RUSTFS_META_TMP_BUCKET, "source"),
                    file_infos,
                    (bucket, object),
                    false,
                    RenameDataFenceOptions::new(3, None)
                        .with_quorum_bounded_dispatch(true)
                        .with_required_tail_drain(true),
                ),
            )
            .await
            .expect("durable quorum must finish before the silent peer's dial deadline")
            .expect("three durable renames must satisfy write quorum")
        })
        .await;
        assert_eq!(commit.convergence, RenameConvergence::PartialCommit);
        assert!(commit.needs_immediate_heal());
        assert!(commit.tail_drain.is_none());
        assert!(std::ptr::eq(commit.capacity_disks(), commit.online_disks.as_slice()));
        assert!(commit.capacity_disks()[3].is_none(), "failed disks are excluded after the full join");
        for dir in dirs.iter().take(3) {
            let reopened = reopen_local_disk(dir).await;
            let stored = reopened
                .read_version("", bucket, object, "", &ReadOptions::default())
                .await
                .expect("quorum metadata survives reopening");
            assert_eq!(stored.metadata.get("etag").map(String::as_str), Some("bounded-connect-etag"));
        }
    }

    #[tokio::test]
    #[serial_test::serial(capacity_dirty_scope)]
    async fn rename_data_detached_tail_returns_committed_slot_metadata() {
        const DISKS: usize = 4;
        let bucket = "rename-detached-metadata-bucket";
        let object = "rename-detached-metadata-object";
        let (dirs, disks) = call_counter_local_disks(bucket, DISKS).await;
        prepare_rename_source_dirs(&dirs, &disks, "source").await;
        let file_infos = rename_commit_fileinfos(object, DISKS, "detached-etag");
        let expected = file_infos[1].clone();
        let tracker = rename_fanout_barrier::observe_tasks(object);
        let tail = rename_fanout_barrier::arm(object, 0, rename_fanout_barrier::PHASE_RENAME);
        let rename = SetDisks::rename_data_owned_with_fence(
            &disks,
            (RUSTFS_META_TMP_BUCKET, "source"),
            file_infos,
            (bucket, object),
            false,
            RenameDataFenceOptions::new(3, None),
        );
        let (commit, ()) = tokio::time::timeout(BARRIER_PAUSE_GUARD, async { tokio::join!(rename, tail.wait_until_paused()) })
            .await
            .expect("the three committed disks must finish while the tail is parked");
        let commit = commit.expect("three durable renames reach write quorum");
        assert!(tail.is_paused());
        assert!(commit.online_disks[0].is_none());
        assert_eq!(commit.committed_file_info, expected);
        assert_eq!(commit.convergence, RenameConvergence::PartialCommit);

        tail.release();
        tokio::time::timeout(BARRIER_PAUSE_GUARD, async {
            while tracker.running() != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the detached tail must drain");
        let reopened = reopen_local_disk(&dirs[0]).await;
        let stored = reopened
            .read_version("", bucket, object, "", &ReadOptions::default())
            .await
            .expect("the detached tail retains the metadata it needs to publish");
        assert_eq!(stored.metadata.get("etag").map(String::as_str), Some("detached-etag"));
    }

    #[tokio::test]
    #[serial_test::serial(capacity_dirty_scope)]
    async fn rename_data_without_tail_handoff_waits_after_write_quorum() {
        // The environment enables early ACK, but this legacy/no-owner entry
        // point cannot transfer a namespace guard and must stay serial.
        temp_env::async_with_vars([(ENV_RUSTFS_PUT_RENAME_EARLY_ACK_ENABLE, Some("true"))], async {
            const DISKS: usize = 4;
            let bucket = "rename-tail-success-bucket";
            let object = "rename-tail-success-object";
            let (dirs, disks) = call_counter_local_disks(bucket, DISKS).await;
            prepare_rename_source_dirs(&dirs, &disks, "source").await;
            let file_infos = rename_commit_fileinfos(object, DISKS, "tail-success-etag");
            let tracker = rename_fanout_barrier::observe_tasks(object);
            let barriers = (0..DISKS)
                .map(|slot| rename_fanout_barrier::arm(object, slot, rename_fanout_barrier::PHASE_RENAME))
                .collect::<Vec<_>>();

            let rename = SetDisks::rename_data(&disks, RUSTFS_META_TMP_BUCKET, "source", &file_infos, bucket, object, 3);
            tokio::pin!(rename);
            tokio::time::timeout(BARRIER_PAUSE_GUARD, async {
                tokio::select! {
                    () = async {
                        for barrier in &barriers {
                            barrier.wait_until_paused().await;
                        }
                    } => {}
                    result = &mut rename => panic!("rename_data returned before the armed fan-out barrier: {result:?}"),
                }
            })
            .await
            .expect("every disk must reach its rename barrier");

            for barrier in &barriers[1..] {
                barrier.release();
            }
            tokio::time::timeout(BARRIER_PAUSE_GUARD, async {
                while tracker.running() > 1 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("the other three renames must finish");
            assert_eq!(tracker.running(), 1);
            // Advance beyond the quorum completion grace only after the real
            // disk work has finished. A joined rename cannot detach the tail.
            tokio::time::pause();
            let early = tokio::time::timeout(Duration::from_secs(1), &mut rename).await;
            tokio::time::resume();
            assert!(early.is_err(), "joined rename returned before the final disk was released");

            barriers[0].release();
            let (online, convergence, data_dir, cleanup_disks, _) = rename
                .await
                .expect("tail success must complete the rename after the barrier is released");
            assert_eq!(tracker.running(), 0);
            assert!(online.iter().all(Option::is_some));
            assert_eq!(convergence, RenameConvergence::AllSuccessIdentical);
            assert_eq!(data_dir, None);
            assert_eq!(cleanup_disks.capacity(), 0, "a fresh joined rename needs no cleanup table");

            for (idx, dir) in dirs.iter().enumerate() {
                let reopened = reopen_local_disk(dir).await;
                let stored = reopened
                    .read_version("", bucket, object, "", &ReadOptions::default())
                    .await
                    .unwrap_or_else(|err| panic!("disk {idx} must contain the tail-success commit after reopen: {err:?}"));
                assert_eq!(
                    stored.metadata.get("etag").map(String::as_str),
                    Some("tail-success-etag"),
                    "disk {idx} must expose the same committed metadata after tail success and reopen"
                );
            }

            drop(dirs);
        })
        .await;
    }

    #[tokio::test]
    #[serial_test::serial(capacity_dirty_scope)]
    async fn rename_data_preserves_transitioned_source_votes_in_both_commit_paths() {
        temp_env::async_with_vars([(ENV_RUSTFS_PUT_RENAME_EARLY_ACK_ENABLE, Some("true"))], async {
            const DISKS: usize = 4;
            let bucket = "rename-transitioned-source-bucket";
            let (dirs, disks) = call_counter_local_disks(bucket, DISKS).await;
            for (early_ack, object) in [(false, "full-transitioned-source"), (true, "early-transitioned-source")] {
                prepare_rename_source_dirs(&dirs, &disks, object).await;
                let mut old = metadata_test_fileinfo(object);
                old.volume = bucket.to_owned();
                old.mod_time = Some(OffsetDateTime::now_utc() - time::Duration::seconds(1));
                old.transition_status = rustfs_filemeta::TRANSITION_COMPLETE.to_owned();
                old.transition_tier = "WARM".to_owned();
                old.transitioned_objname = "remote/prior".to_owned();
                for (index, disk) in disks.iter().enumerate() {
                    old.erasure.index = index + 1;
                    disk.as_ref()
                        .expect("fixture disk")
                        .write_metadata(bucket, bucket, object, old.clone())
                        .await
                        .expect("persist the transitioned current version");
                }

                let file_infos = rename_commit_fileinfos(object, DISKS, "new-etag");
                let commit = SetDisks::rename_data_owned(
                    &disks,
                    (RUSTFS_META_TMP_BUCKET, object),
                    file_infos,
                    (bucket, object),
                    3,
                    early_ack,
                )
                .await
                .expect("overwrite must commit");
                assert!(commit.old_current_source_checked);
                assert!(commit.old_current_source_all_successful_checked);
                let prior = commit
                    .old_current_source
                    .expect("transitioned source must reach write quorum");
                assert_eq!(prior.transitioned_objname, "remote/prior");
                assert_eq!(prior.name, object);
                assert_eq!(commit.tail_drain.is_some(), early_ack);
                if let Some(tail) = commit.tail_drain {
                    tail.await
                        .expect("background tail joins")
                        .expect("committed tail reports convergence");
                }
            }
        })
        .await;
    }

    #[tokio::test]
    #[serial_test::serial(capacity_dirty_scope)]
    async fn rename_data_early_ack_returns_after_write_quorum_and_drains_tail_success() {
        temp_env::async_with_vars([(ENV_RUSTFS_PUT_RENAME_EARLY_ACK_ENABLE, Some("true"))], async {
            const DISKS: usize = 4;
            let bucket = "rename-early-ack-tail-success-bucket";
            let object = "rename-early-ack-tail-success-object";
            let (dirs, disks) = call_counter_local_disks(bucket, DISKS).await;
            prepare_rename_source_dirs(&dirs, &disks, "source").await;
            let file_infos = rename_commit_fileinfos(object, DISKS, "early-tail-success-etag");
            let tracker = rename_fanout_barrier::observe_tasks(object);
            let barrier = rename_fanout_barrier::arm(object, 0, rename_fanout_barrier::PHASE_RENAME);

            let mut rename = Box::pin(SetDisks::rename_data_owned(
                &disks,
                (RUSTFS_META_TMP_BUCKET, "source"),
                file_infos,
                (bucket, object),
                3,
                true,
            ));
            tokio::time::timeout(BARRIER_PAUSE_GUARD, async {
                tokio::select! {
                    () = barrier.wait_until_paused() => {}
                    _ = rename.as_mut() => panic!("rename_data returned before the armed fan-out barrier"),
                }
            })
            .await
            .expect("paused disk must reach the armed rename barrier");

            let commit = rename
                .await
                .expect("early ACK must return once the other three disks satisfy write quorum");
            assert_eq!(commit.data_dir, None);
            assert!(commit.old_current_source_checked);
            assert!(commit.old_current_source_all_successful_checked);
            assert!(commit.old_current_source.is_none(), "fresh writes confirm absence of an old source");
            assert_eq!(commit.cleanup_disks.capacity(), 0, "a fresh quorum snapshot needs no cleanup table");
            assert!(commit.online_disks[0].is_none(), "the paused slot has no observed success yet");
            assert!(commit.capacity_disks()[0].is_some(), "capacity scope retains the unresolved candidate");
            let snapshot = commit
                .early_ack_capacity_disks
                .as_ref()
                .expect("early ACK retains capacity candidates");
            assert!(
                Arc::strong_count(snapshot) >= 2,
                "the paused coordinator and receipt share the disk snapshot"
            );
            assert!(
                tracker.running() >= 1,
                "the paused tail disk must continue in the background after early ACK"
            );
            assert_eq!(
                commit.convergence,
                RenameConvergence::PartialCommit,
                "the quorum snapshot sees the unresolved tail as missing"
            );
            assert!(
                !commit.needs_immediate_heal(),
                "a pending tail must defer heal admission until its final observations"
            );
            let tail_drain = commit.tail_drain.expect("early ACK must return a tail drain");

            barrier.release();
            let tail_outcome = tokio::time::timeout(BARRIER_PAUSE_GUARD, tail_drain)
                .await
                .expect("background tail disk must drain after release")
                .expect("background tail task must join")
                .expect("a committed early-ACK tail must return final convergence");
            assert!(tail_outcome.cleanup.is_empty(), "a fresh tail has no old data directory to reclaim");
            assert!(tail_outcome.old_current_source_all_successful_checked);
            assert!(tail_outcome.all_online_local_succeeded, "all local slots finished their renames");
            let final_convergence = tail_outcome.convergence;
            assert_eq!(
                final_convergence,
                RenameConvergence::AllSuccessIdentical,
                "a successful tail must clear the quorum snapshot's false partial commit"
            );
            assert!(!final_convergence.needs_heal(), "a successful tail must not enqueue heal after release");

            for (idx, dir) in dirs.iter().enumerate() {
                let reopened = reopen_local_disk(dir).await;
                let stored = reopened
                    .read_version("", bucket, object, "", &ReadOptions::default())
                    .await
                    .unwrap_or_else(|err| panic!("disk {idx} must contain the early-ACK commit after reopen: {err:?}"));
                assert_eq!(
                    stored.metadata.get("etag").map(String::as_str),
                    Some("early-tail-success-etag"),
                    "disk {idx} must expose the same committed metadata after background tail success and reopen"
                );
            }
        })
        .await;
    }

    #[tokio::test]
    #[serial_test::serial(capacity_dirty_scope)]
    async fn versioned_put_early_ack_cleans_staged_shard_on_skipped_predecessor_disk() {
        use crate::object_api::PutObjReader;
        use crate::storage_api_contracts::{bucket::BUCKET_LIFECYCLE_LOCK_OBJECT, namespace::NamespaceLocking, object::ObjectIO};

        async fn staged_directory(parent: &std::path::Path) -> std::path::PathBuf {
            let mut entries = tokio::fs::read_dir(parent).await.expect("list staging directory");
            while let Some(entry) = entries.next_entry().await.expect("read staging entry") {
                if Uuid::parse_str(&entry.file_name().to_string_lossy()).is_ok() {
                    return entry.path();
                }
            }
            panic!("no staged directory under {parent:?}");
        }

        temp_env::async_with_vars([(ENV_RUSTFS_PUT_RENAME_EARLY_ACK_ENABLE, Some("true"))], async {
            let (dirs, disks, set) = crate::set_disk::hermetic_set_disks_isolated(4).await;
            let bucket = "versioned-put-tail-cleanup";
            let object = "skip-predecessor-disk";
            for disk in &disks {
                disk.make_volume(bucket).await.expect("create bucket volume");
            }
            let mut heals = set.capture_test_rename_tail_heals();
            let incarnation = Uuid::new_v4();
            // The isolated set has no ECStore to acquire a lifecycle fence for
            // our fixture's incarnation. Hold the bucket read lock as its caller.
            let lifecycle = set
                .new_ns_lock(bucket, BUCKET_LIFECYCLE_LOCK_OBJECT)
                .await
                .expect("create bucket lifecycle lock")
                .get_read_lock(BARRIER_PAUSE_GUARD)
                .await
                .expect("hold the bucket lifecycle lock through tail repair");
            let mut opts = ObjectOptions {
                versioned: true,
                expected_bucket_incarnation_id: Some(incarnation),
                ..Default::default()
            };
            opts.add_bucket_lifecycle_lock_guard(&lifecycle);
            let mut reader = PutObjReader::from_vec(vec![0x53; 1 << 20]);
            // Hold two reads so the three-disk write quorum cannot finish while
            // inspecting the staged part on the disk that will remain excluded.
            let skipped = rename_fanout_barrier::arm(object, 0, rename_fanout_barrier::PHASE_READ_VERSION);
            let late = rename_fanout_barrier::arm(object, 1, rename_fanout_barrier::PHASE_READ_VERSION);
            let mut put = Box::pin(set.put_object(bucket, object, &mut reader, &opts));
            let deadline = tokio::time::Instant::now() + BARRIER_PAUSE_GUARD;
            tokio::select! {
                () = async {
                    skipped.wait_until_paused_before(deadline).await;
                    late.wait_until_paused_before(deadline).await;
                } => {}
                result = put.as_mut() => panic!("PUT must check the predecessor after staging: {result:?}"),
            }
            let staging = staged_directory(&dirs[0].path().join(RUSTFS_META_TMP_BUCKET)).await;
            let part = staged_directory(&staging).await.join("part.1");
            assert!(tokio::fs::metadata(&part).await.expect("external shard must be staged").len() > 0);

            late.release();
            let created = tokio::time::timeout(BARRIER_PAUSE_GUARD, put)
                .await
                .expect("the fourth predecessor read must not block quorum")
                .expect("three healthy disks must commit");
            let version = created.version_id.expect("versioned PUT").to_string();
            let heal = tokio::time::timeout(BARRIER_PAUSE_GUARD, heals.recv())
                .await
                .expect("the missing replica needs repair")
                .expect("receive partial-write repair");
            assert_eq!(heal.object_version_id.as_deref(), Some(version.as_str()));
            assert_eq!(heal.expected_bucket_incarnation_id, Some(incarnation));
            assert!(!dirs[0].path().join(bucket).join(object).join(STORAGE_FORMAT_FILE).exists());
            tokio::time::timeout(BARRIER_PAUSE_GUARD, async {
                while tokio::fs::try_exists(&staging).await.expect("stat temporary workspace") {
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
            })
            .await
            .expect("the rename tail must reclaim the excluded disk's staging directory");
        })
        .await;
    }

    #[tokio::test]
    #[serial_test::serial(capacity_dirty_scope)]
    async fn rename_data_early_ack_tail_recovers_final_old_data_dir_quorum() {
        temp_env::async_with_vars([(ENV_RUSTFS_PUT_RENAME_EARLY_ACK_ENABLE, Some("true"))], async {
            const DISKS: usize = 4;
            let bucket = "rename-early-ack-old-dir-quorum-bucket";
            let object = "rename-early-ack-old-dir-quorum-object";
            let (dirs, disks) = call_counter_local_disks(bucket, DISKS).await;
            prepare_rename_source_dirs(&dirs, &disks, "source").await;
            let minority_old_dir = Uuid::new_v4();
            let majority_old_dir = Uuid::new_v4();
            let old_dirs = [minority_old_dir, majority_old_dir, majority_old_dir, majority_old_dir];
            let old_mod_time = OffsetDateTime::now_utc();
            for (idx, disk) in disks.iter().flatten().enumerate() {
                let mut old = metadata_test_fileinfo(object);
                old.data_dir = Some(old_dirs[idx]);
                old.mod_time = Some(old_mod_time);
                disk.write_all(bucket, &format!("{object}/{}/part.1", old_dirs[idx]), Bytes::from_static(b"old-body"))
                    .await
                    .expect("old data shard should be written");
                disk.write_metadata(bucket, bucket, object, old)
                    .await
                    .expect("old metadata should be written");
            }

            let file_infos = rename_commit_fileinfos(object, DISKS, "early-old-dir-quorum-etag");
            // Exercise a successful tail before timeout, even when the last disk is slow.
            let grace = rename_fanout_barrier::arm(object, 0, rename_fanout_barrier::PHASE_EARLY_ACK_TAIL_GRACE);
            let barrier = rename_fanout_barrier::arm(object, 3, rename_fanout_barrier::PHASE_RENAME);
            let mut rename = Box::pin(SetDisks::rename_data_owned(
                &disks,
                (RUSTFS_META_TMP_BUCKET, "source"),
                file_infos,
                (bucket, object),
                3,
                true,
            ));
            tokio::time::timeout(BARRIER_PAUSE_GUARD, async {
                tokio::select! {
                    () = barrier.wait_until_paused() => {}
                    _ = rename.as_mut() => panic!("rename_data returned before the armed fan-out barrier"),
                }
            })
            .await
            .expect("the final majority-vote disk must pause before rename");

            let commit = rename.await.expect("the first three disks must satisfy write quorum");
            assert_eq!(commit.data_dir, None, "two matching old dirs are not a write quorum");
            assert_eq!(
                commit.cleanup_disks.capacity(),
                0,
                "the quorum snapshot must not schedule cleanup without an old-dir quorum"
            );
            let tail_drain = commit.tail_drain.expect("early ACK must return a tail drain");

            grace
                .wait_until_paused_before(tokio::time::Instant::now() + BARRIER_PAUSE_GUARD)
                .await;
            barrier.release();
            let outcome = tokio::time::timeout(BARRIER_PAUSE_GUARD, tail_drain)
                .await
                .expect("the paused majority-vote disk must drain after release")
                .expect("background tail task must join")
                .expect("a committed early-ACK tail must return final observations");
            drop(grace);
            let cleanup_indexes: Vec<_> = outcome.cleanup.iter().map(|target| target.disk_index).collect();
            assert_eq!(
                cleanup_indexes,
                vec![1, 2, 3],
                "the final old-dir quorum must recover both snapshot and tail cleanup targets"
            );

            let set = io_primitives_test_set(disks, 2).await;
            set.cleanup_rename_tail(outcome.cleanup, bucket, object, None, None).await;
            assert!(
                dirs[0]
                    .path()
                    .join(bucket)
                    .join(object)
                    .join(minority_old_dir.to_string())
                    .exists(),
                "the minority old data dir must not be reclaimed"
            );
            for dir in &dirs[1..] {
                assert!(
                    !dir.path()
                        .join(bucket)
                        .join(object)
                        .join(majority_old_dir.to_string())
                        .exists(),
                    "every disk in the final old-dir quorum must be reclaimed"
                );
            }
        })
        .await;
    }

    #[tokio::test]
    #[serial_test::serial(capacity_dirty_scope)]
    async fn rename_data_early_ack_tail_failure_does_not_expose_partial_fresh_after_reopen() {
        temp_env::async_with_vars([(ENV_RUSTFS_PUT_RENAME_EARLY_ACK_ENABLE, Some("true"))], async {
            const DISKS: usize = 4;
            let bucket = "rename-early-ack-tail-failure-bucket";
            let object = "rename-early-ack-tail-failure-object";
            let (dirs, disks) = call_counter_local_disks(bucket, DISKS).await;
            prepare_rename_source_dirs(&dirs, &disks, "source").await;
            let file_infos = rename_commit_fileinfos(object, DISKS, "early-tail-failure-etag");
            let barrier = rename_fanout_barrier::arm(object, 0, rename_fanout_barrier::PHASE_RENAME);
            let _fault = rename_fault_injection::fail_rename_on(object, &[0]);

            let mut rename = Box::pin(SetDisks::rename_data_owned(
                &disks,
                (RUSTFS_META_TMP_BUCKET, "source"),
                file_infos,
                (bucket, object),
                3,
                true,
            ));
            tokio::time::timeout(BARRIER_PAUSE_GUARD, async {
                tokio::select! {
                    () = barrier.wait_until_paused() => {}
                    _ = rename.as_mut() => panic!("rename_data returned before the armed fan-out barrier"),
                }
            })
            .await
            .expect("paused disk must reach the armed rename barrier");

            let commit = rename
                .await
                .expect("early ACK must return after write quorum before the tail failure");
            assert!(
                !commit.needs_immediate_heal(),
                "a pending failed tail must still defer heal until the failure is observed"
            );
            let tail_drain = commit.tail_drain.expect("early ACK must return a tail drain");
            barrier.release();
            let tail_outcome = tokio::time::timeout(BARRIER_PAUSE_GUARD, tail_drain)
                .await
                .expect("background tail failure must drain after release")
                .expect("background tail task must join")
                .expect("a committed early-ACK tail must return final convergence");
            let final_convergence = tail_outcome.convergence;
            assert_eq!(
                final_convergence,
                RenameConvergence::PartialCommit,
                "the observed tail failure must require heal"
            );
            assert!(final_convergence.needs_heal(), "a real tail failure must enqueue heal after drain");

            for (idx, dir) in dirs.iter().enumerate() {
                let reopened = reopen_local_disk(dir).await;
                let read = reopened.read_version("", bucket, object, "", &ReadOptions::default()).await;
                if idx == 0 {
                    assert!(
                        matches!(read, Err(DiskError::FileNotFound | DiskError::FileVersionNotFound)),
                        "failed background tail disk must not expose a partial fresh commit after reopen: {read:?}"
                    );
                } else {
                    let stored = read.unwrap_or_else(|err| {
                        panic!("quorum disk {idx} must contain the early-ACK commit after reopen: {err:?}")
                    });
                    assert_eq!(
                        stored.metadata.get("etag").map(String::as_str),
                        Some("early-tail-failure-etag"),
                        "quorum disk {idx} must expose the committed metadata after reopen"
                    );
                }
            }
        })
        .await;
    }

    #[tokio::test]
    #[serial_test::serial(capacity_dirty_scope)]
    async fn rename_data_early_ack_tail_failure_preserves_overwrite_after_reopen() {
        temp_env::async_with_vars([(ENV_RUSTFS_PUT_RENAME_EARLY_ACK_ENABLE, Some("true"))], async {
            const DISKS: usize = 4;
            let bucket = "rename-early-ack-overwrite-tail-failure-bucket";
            let object = "rename-early-ack-overwrite-tail-failure-object";
            let (dirs, disks) = call_counter_local_disks(bucket, DISKS).await;
            prepare_rename_source_dirs(&dirs, &disks, "source").await;
            let mut old = metadata_test_fileinfo(object);
            old.mod_time = Some(OffsetDateTime::now_utc());
            old.data = Some(Bytes::from_static(b"old-inline-body"));
            old.metadata.insert("etag".to_string(), "early-old-etag".to_string());
            for disk in disks.iter().flatten() {
                disk.write_metadata(bucket, bucket, object, old.clone())
                    .await
                    .expect("old metadata should be written before early overwrite");
            }

            let file_infos = rename_commit_fileinfos(object, DISKS, "early-new-etag");
            let tracker = rename_fanout_barrier::observe_tasks(object);
            let barrier = rename_fanout_barrier::arm(object, 0, rename_fanout_barrier::PHASE_RENAME);
            let _fault = rename_fault_injection::fail_rename_on(object, &[0]);

            let mut rename = Box::pin(SetDisks::rename_data_owned(
                &disks,
                (RUSTFS_META_TMP_BUCKET, "source"),
                file_infos,
                (bucket, object),
                3,
                true,
            ));
            tokio::time::timeout(BARRIER_PAUSE_GUARD, async {
                tokio::select! {
                    () = barrier.wait_until_paused() => {}
                    _ = rename.as_mut() => panic!("rename_data returned before the armed fan-out barrier"),
                }
            })
            .await
            .expect("paused disk must reach the armed rename barrier");

            rename
                .await
                .expect("early ACK must return after write quorum before overwrite tail failure");
            barrier.release();
            tokio::time::timeout(BARRIER_PAUSE_GUARD, async {
                while tracker.running() != 0 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("background overwrite tail failure must drain after release");

            for (idx, dir) in dirs.iter().enumerate() {
                let reopened = reopen_local_disk(dir).await;
                let stored = reopened
                    .read_version("", bucket, object, "", &ReadOptions::default())
                    .await
                    .unwrap_or_else(|err| panic!("disk {idx} must have a readable version after early overwrite: {err:?}"));
                let expected_etag = if idx == 0 { "early-old-etag" } else { "early-new-etag" };
                assert_eq!(
                    stored.metadata.get("etag").map(String::as_str),
                    Some(expected_etag),
                    "disk {idx} must keep the correct early-ACK overwrite visibility after reopen"
                );
            }
        })
        .await;
    }

    #[tokio::test]
    #[serial_test::serial(capacity_dirty_scope)]
    async fn rename_data_early_ack_background_drains_after_caller_cancellation() {
        temp_env::async_with_vars([(ENV_RUSTFS_PUT_RENAME_EARLY_ACK_ENABLE, Some("true"))], async {
            const DISKS: usize = 4;
            let bucket = "rename-early-ack-cancel-bucket";
            let object = "rename-early-ack-cancel-object";
            let (dirs, disks) = call_counter_local_disks(bucket, DISKS).await;
            prepare_rename_source_dirs(&dirs, &disks, "source").await;
            let file_infos = rename_commit_fileinfos(object, DISKS, "early-cancel-etag");
            let tracker = rename_fanout_barrier::observe_tasks(object);
            let barrier = rename_fanout_barrier::arm(object, 0, rename_fanout_barrier::PHASE_RENAME);

            let mut rename = Box::pin(SetDisks::rename_data_owned(
                &disks,
                (RUSTFS_META_TMP_BUCKET, "source"),
                file_infos,
                (bucket, object),
                3,
                true,
            ));
            tokio::time::timeout(BARRIER_PAUSE_GUARD, async {
                tokio::select! {
                    () = barrier.wait_until_paused() => {}
                    _ = rename.as_mut() => panic!("rename_data returned before the armed fan-out barrier"),
                }
            })
            .await
            .expect("paused disk must reach the armed rename barrier");

            drop(rename);
            barrier.release();
            tokio::time::timeout(BARRIER_PAUSE_GUARD, async {
                while tracker.running() != 0 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("background rename fan-out must drain after caller cancellation");

            for (idx, dir) in dirs.iter().enumerate() {
                let reopened = reopen_local_disk(dir).await;
                let stored = reopened
                    .read_version("", bucket, object, "", &ReadOptions::default())
                    .await
                    .unwrap_or_else(|err| panic!("disk {idx} must contain the cancelled early-ACK commit after drain: {err:?}"));
                assert_eq!(
                    stored.metadata.get("etag").map(String::as_str),
                    Some("early-cancel-etag"),
                    "disk {idx} must expose the background-drained commit after caller cancellation"
                );
            }
        })
        .await;
    }

    #[tokio::test]
    async fn rename_rollback_incomplete_inspection_rejection_is_not_recovery() {
        fn reject_inspection(request: rustfs_heal_contracts::heal_channel::HealChannelRequest) -> ReadRepairAdmissionFuture {
            assert_eq!(request.bucket, "rollback-inspection");
            assert_eq!(request.object_prefix.as_deref(), Some("object"));
            assert_eq!(request.dry_run, Some(true), "failed minority must never become a mutating heal source");
            assert_eq!(request.remove_corrupted, Some(false));
            assert_eq!(request.recreate_missing, Some(false));
            assert_eq!(request.recursive, Some(false));
            Box::pin(async { ReadRepairAdmissionOutcome::Response(HealAdmissionResult::Full) })
        }
        let result = inspect_incomplete_rename_rollback(&[], "rollback-inspection", "object", reject_inspection).await;
        assert!(matches!(result, ReadRepairAdmissionOutcome::Response(HealAdmissionResult::Full)));
    }

    #[tokio::test]
    async fn rename_rollback_incomplete_cancelled_task_is_not_success() {
        let task = tokio::spawn(std::future::pending::<disk::error::Result<()>>());
        task.abort();
        assert_eq!(rename_rollback_task_outcome(task.await), RenameRollbackOutcome::Cancelled);
    }

    #[tokio::test]
    #[serial_test::serial(capacity_dirty_scope)]
    async fn rename_rollback_incomplete_matches_early_ack_and_full_wait_after_reopen() {
        temp_env::async_with_vars([(ENV_RUSTFS_PUT_RENAME_EARLY_ACK_ENABLE, Some("true"))], async {
            const DISKS: usize = 4;
            const WRITE_QUORUM: usize = 3;
            for overwrite in [false, true] {
                for success_count in [0, WRITE_QUORUM - 1, WRITE_QUORUM] {
                    for fault in [
                        None,
                        Some(rollback_fault_injection::Fault::Io),
                        Some(rollback_fault_injection::Fault::Panic),
                    ] {
                        let mut previous = None;
                        for early_ack in [false, true] {
                            let bucket = "rename-rollback-matrix";
                            let object = format!("object-{overwrite}-{success_count}-{fault:?}-{early_ack}");
                            let (dirs, disks) = call_counter_local_disks(bucket, DISKS).await;
                            prepare_rename_source_dirs(&dirs, &disks, "source").await;
                            if overwrite {
                                let mut old = metadata_test_fileinfo(&object);
                                old.mod_time = Some(OffsetDateTime::now_utc());
                                old.data = Some(Bytes::from_static(b"old-inline-body"));
                                old.set_inline_data();
                                old.metadata.insert("etag".to_string(), "old-etag".to_string());
                                for disk in disks.iter().flatten() {
                                    disk.write_metadata(bucket, bucket, &object, old.clone())
                                        .await
                                        .expect("old version must be staged");
                                }
                            }
                            let _rename_fault =
                                rename_fault_injection::fail_rename_on(&object, &(success_count..DISKS).collect::<Vec<_>>());
                            let _undo_fault = fault.map(|fault| rollback_fault_injection::arm(&object, 0, fault));
                            let receipt = RenameRollbackReceipt::default();
                            let result = SetDisks::rename_data_owned_with_fence(
                                &disks,
                                (RUSTFS_META_TMP_BUCKET, "source"),
                                rename_commit_fileinfos(&object, DISKS, "new-etag"),
                                (bucket, &object),
                                early_ack,
                                RenameDataFenceOptions::new(WRITE_QUORUM, None).with_rollback_receipt(receipt.clone()),
                            )
                            .await;
                            let actual_error = match result {
                                Ok(commit) => {
                                    assert_eq!(success_count, WRITE_QUORUM);
                                    if let Some(tail) = commit.tail_drain {
                                        tail.await
                                            .expect("committed tail should join")
                                            .expect("committed tail should converge");
                                    }
                                    assert!(
                                        receipt.0.get().is_none(),
                                        "a quorum commit must not enter rollback even when undo faults are armed"
                                    );
                                    None
                                }
                                Err(err) => {
                                    assert!(success_count < WRITE_QUORUM);
                                    let report = receipt
                                        .0
                                        .get()
                                        .expect("both failure paths must publish per-disk rollback evidence");
                                    assert_eq!(report.disks.len(), DISKS);
                                    for (idx, outcome) in report.disks.iter().enumerate() {
                                        assert_eq!(outcome.disk_index, idx);
                                        let expected = if idx >= success_count {
                                            RenameRollbackOutcome::NotAttempted(DiskError::other(
                                                "injected rename failure (test-only)",
                                            ))
                                        } else if idx == 0 {
                                            match fault {
                                                Some(rollback_fault_injection::Fault::Io) => {
                                                    RenameRollbackOutcome::Failed(DiskError::FaultyDisk)
                                                }
                                                Some(rollback_fault_injection::Fault::Panic) => RenameRollbackOutcome::Panicked,
                                                None => RenameRollbackOutcome::Succeeded,
                                                Some(_) => unreachable!("matrix only injects undo faults"),
                                            }
                                        } else {
                                            RenameRollbackOutcome::Succeeded
                                        };
                                        assert_eq!(outcome.outcome, expected);
                                        if overwrite && idx < success_count {
                                            let backup = dirs[idx]
                                                .path()
                                                .join(bucket)
                                                .join(&object)
                                                .join(outcome.rollback_dir.expect("overwrite needs rollback dir").to_string())
                                                .join(STORAGE_FORMAT_FILE_BACKUP);
                                            assert_eq!(
                                                backup.exists(),
                                                outcome.outcome.needs_recovery(),
                                                "failed undo must retain its only old-version backup"
                                            );
                                        }
                                    }
                                    assert_eq!(receipt.is_incomplete(), success_count > 0 && fault.is_some());
                                    Some(err)
                                }
                            };
                            if let Some(expected_error) = previous.as_ref() {
                                assert_eq!(
                                    &actual_error, expected_error,
                                    "early ACK must preserve the original full-wait quorum error"
                                );
                            }
                            previous = Some(actual_error);
                            for (idx, dir) in dirs.iter().enumerate() {
                                let reopened = reopen_local_disk(dir).await;
                                let read = reopened
                                    .read_version(
                                        "",
                                        bucket,
                                        &object,
                                        "",
                                        &ReadOptions {
                                            read_data: true,
                                            ..Default::default()
                                        },
                                    )
                                    .await;
                                let keeps_new =
                                    idx < success_count && (success_count == WRITE_QUORUM || (idx == 0 && fault.is_some()));
                                if keeps_new || overwrite {
                                    let stored = read.expect("old or committed version must survive reopen");
                                    assert_eq!(
                                        stored.metadata.get("etag").map(String::as_str),
                                        Some(if keeps_new { "new-etag" } else { "old-etag" })
                                    );
                                    assert_eq!(
                                        stored.data.as_deref(),
                                        Some(if keeps_new {
                                            b"inline-body".as_slice()
                                        } else {
                                            b"old-inline-body".as_slice()
                                        }),
                                        "object={object}, disk={idx}, keeps_new={keeps_new}"
                                    );
                                } else {
                                    assert!(
                                        matches!(read, Err(DiskError::FileNotFound | DiskError::FileVersionNotFound)),
                                        "fresh rollback must not expose data: {read:?}"
                                    );
                                }
                            }
                        }
                    }
                }
            }
        })
        .await;
    }

    #[tokio::test]
    #[serial_test::serial(capacity_dirty_scope)]
    async fn rename_data_early_ack_post_mutation_tail_error_never_rolls_back_commit() {
        temp_env::async_with_vars([(ENV_RUSTFS_PUT_RENAME_EARLY_ACK_ENABLE, Some("true"))], async {
            for fault in [
                rollback_fault_injection::Fault::IoAfterRename,
                rollback_fault_injection::Fault::VolumeNotFoundAfterRename,
                rollback_fault_injection::Fault::PanicAfterRename,
            ] {
                let bucket = "rename-tail-unknown";
                let object = format!("tail-{fault:?}");
                let (dirs, disks) = call_counter_local_disks(bucket, 4).await;
                prepare_rename_source_dirs(&dirs, &disks, "source").await;
                let receipt = RenameRollbackReceipt::default();
                let _fault = rollback_fault_injection::arm(&object, 0, fault);
                let barrier = rename_fanout_barrier::arm(&object, 0, rename_fanout_barrier::PHASE_RENAME);
                let mut rename = Box::pin(SetDisks::rename_data_owned_with_fence(
                    &disks,
                    (RUSTFS_META_TMP_BUCKET, "source"),
                    rename_commit_fileinfos(&object, 4, "new-etag"),
                    (bucket, &object),
                    true,
                    RenameDataFenceOptions::new(3, None).with_rollback_receipt(receipt.clone()),
                ));
                tokio::time::timeout(BARRIER_PAUSE_GUARD, async {
                    tokio::select! {
                        () = barrier.wait_until_paused() => {}
                        _ = rename.as_mut() => panic!("tail barrier must precede quorum ACK"),
                    }
                })
                .await
                .expect("tail reaches the barrier");
                let commit = tokio::time::timeout(BARRIER_PAUSE_GUARD, rename)
                    .await
                    .expect("quorum must ACK before tail release")
                    .expect("three disks commit");
                barrier.release();
                let tail = commit
                    .tail_drain
                    .expect("early ACK owns a tail")
                    .await
                    .expect("tail coordinator joins")
                    .expect("committed tail reports convergence");
                assert_eq!(tail.convergence, RenameConvergence::PartialCommit);
                assert!(receipt.0.get().is_none(), "post-ACK errors must never start rollback");
                for dir in &dirs {
                    let reopened = reopen_local_disk(dir).await;
                    let stored = reopened
                        .read_version(
                            "",
                            bucket,
                            &object,
                            "",
                            &ReadOptions {
                                read_data: true,
                                ..Default::default()
                            },
                        )
                        .await
                        .expect("all actual writes survive despite a lost tail acknowledgement");
                    assert_eq!(stored.data.as_deref(), Some(b"inline-body".as_slice()));
                }
            }
        })
        .await;
    }

    const CLOSED_HEAL_RECEIVER_CHILD: &str = "RUSTFS_TEST_ROLLBACK_CLOSED_HEAL_RECEIVER_CHILD";

    #[test]
    fn rename_rollback_closed_heal_receiver_preserves_recovery_material() {
        // The shared test binary has one heal receiver owner. Use a fresh process
        // to close the real receiver without replacing its process-wide sender.
        let output = std::process::Command::new(std::env::current_exe().expect("test executable"))
            .args([
                "--exact",
                "set_disk::core::io_primitives::tests::rename_rollback_incomplete_preserves_overwrite_data_dirs_and_staging",
                "--nocapture",
            ])
            .env(CLOSED_HEAL_RECEIVER_CHILD, "1")
            .output()
            .expect("isolated closed-receiver test should run");
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(output.status.success(), "closed-receiver child failed: {stdout} {stderr}");
        assert!(stdout.contains("1 passed"), "child must execute the selected regression: {stdout}");
        assert_eq!(
            stderr
                .lines()
                .filter(|line| {
                    line.contains(EVENT_SET_DISK_RENAME_ROLLBACK)
                        && line.contains("stage=\"inspection_admission\"")
                        && line.contains("outcome=Failed(\"Failed to send heal command:")
                })
                .count(),
            10,
            "every actual rollback inspection must encounter the closed-channel send error: {stderr}"
        );
        assert_eq!(
            stderr.matches("rollback inspection sender=closed,").count(),
            10,
            "all rollback fault and early-ACK combinations must run with the closed sender: {stderr}"
        );
        eprint!("{stderr}");
    }

    #[tokio::test(flavor = "current_thread")]
    #[serial_test::serial]
    #[serial_test::serial(capacity_dirty_scope)]
    async fn rename_rollback_incomplete_preserves_overwrite_data_dirs_and_staging() {
        let _closed_receiver_logs = if std::env::var_os(CLOSED_HEAL_RECEIVER_CHILD).is_some() {
            assert!(
                rustfs_heal_contracts::heal_channel::get_heal_channel_sender().is_none(),
                "the isolated child must own a fresh heal channel"
            );
            let receiver = rustfs_heal_contracts::heal_channel::init_heal_channel().expect("isolated heal receiver");
            drop(receiver);
            let sender = rustfs_heal_contracts::heal_channel::get_heal_channel_sender().expect("initialized heal sender");
            assert!(sender.is_closed(), "the initialized heal receiver must be closed");
            Some(tracing::subscriber::set_default(
                tracing_subscriber::fmt()
                    .with_ansi(false)
                    .with_max_level(tracing::Level::WARN)
                    .with_writer(std::io::stderr)
                    .finish(),
            ))
        } else {
            None
        };
        let heal_sender_state = match rustfs_heal_contracts::heal_channel::get_heal_channel_sender() {
            None => "not_initialized",
            Some(sender) => {
                assert!(sender.is_closed(), "the global heal receiver must not admit rollback inspection");
                "closed"
            }
        };
        // Spawned rollback coordinators share this current-thread recorder.
        let recorder = crate::test_metrics::CapturingRecorder::default();
        let _recorder_guard = metrics::set_default_local_recorder(&recorder);
        temp_env::async_with_vars([(ENV_RUSTFS_PUT_RENAME_EARLY_ACK_ENABLE, Some("true"))], async {
            for fault in [
                rollback_fault_injection::Fault::Io,
                rollback_fault_injection::Fault::IoAfterRename,
                rollback_fault_injection::Fault::VolumeNotFoundAfterRename,
                rollback_fault_injection::Fault::PanicAfterRename,
                rollback_fault_injection::Fault::CoordinatorPanic,
            ] {
                for early_ack in [false, true] {
                    let bucket = "rollback-data-dirs";
                    let object = format!("object-{early_ack}-{fault:?}");
                    let (dirs, disks) = call_counter_local_disks(bucket, 4).await;
                    prepare_rename_source_dirs(&dirs, &disks, "source").await;
                    let old_data_dir = Uuid::new_v4();
                    let new_data_dir = Uuid::new_v4();
                    let mut old = metadata_test_fileinfo(&object);
                    old.data_dir = Some(old_data_dir);
                    old.mod_time = Some(OffsetDateTime::now_utc());
                    let mut infos = Vec::new();
                    for (idx, disk) in disks.iter().enumerate() {
                        let disk = disk.as_ref().expect("fixture disk should be present");
                        disk.write_metadata(bucket, bucket, &object, old.clone())
                            .await
                            .expect("old metadata should be staged");
                        let old_dir = dirs[idx].path().join(bucket).join(&object).join(old_data_dir.to_string());
                        tokio::fs::create_dir_all(&old_dir)
                            .await
                            .expect("old data directory should exist");
                        tokio::fs::write(old_dir.join("part.1"), b"old-data")
                            .await
                            .expect("old shard should exist");
                        let source = dirs[idx]
                            .path()
                            .join(RUSTFS_META_TMP_BUCKET)
                            .join("source")
                            .join(new_data_dir.to_string());
                        tokio::fs::create_dir_all(&source)
                            .await
                            .expect("new data directory should be staged");
                        tokio::fs::write(source.join("part.1"), b"new-data")
                            .await
                            .expect("new shard should be staged");
                        let mut fi = metadata_test_fileinfo(&object);
                        fi.data_dir = Some(new_data_dir);
                        fi.erasure.index = idx + 1;
                        fi.mod_time = Some(OffsetDateTime::now_utc());
                        infos.push(fi);
                    }
                    let _rename_fault = rename_fault_injection::fail_rename_on(&object, &[2, 3]);
                    let _undo_fault = rollback_fault_injection::arm(&object, 0, fault);
                    let receipt = RenameRollbackReceipt::default();
                    let rejected_inspections_before =
                        recorder.counter_value("rustfs_rename_rollback_inspection_total", &[("admission", "failed")]);
                    assert!(
                        SetDisks::rename_data_owned_with_fence(
                            &disks,
                            (RUSTFS_META_TMP_BUCKET, "source"),
                            infos,
                            (bucket, &object),
                            early_ack,
                            RenameDataFenceOptions::new(3, None).with_rollback_receipt(receipt.clone()),
                        )
                        .await
                        .is_err()
                    );
                    assert!(receipt.is_incomplete());
                    let rejected_inspections =
                        recorder.counter_value("rustfs_rename_rollback_inspection_total", &[("admission", "failed")]);
                    assert_eq!(
                        rejected_inspections,
                        rejected_inspections_before + 1,
                        "the actual rollback inspection must retain its rejected admission evidence"
                    );
                    eprintln!(
                        "rollback inspection sender={heal_sender_state}, fault={fault:?}, early_ack={early_ack}, failed_admission_total={rejected_inspections}"
                    );
                    if !matches!(fault, rollback_fault_injection::Fault::Io) {
                        assert!(
                            matches!(
                                receipt.0.get().expect("indeterminate report").disks[0].outcome,
                                RenameRollbackOutcome::Indeterminate(_)
                            ),
                            "post-mutation failure must not be classified as unattempted"
                        );
                    }
                    let coordinator_failed = matches!(fault, rollback_fault_injection::Fault::CoordinatorPanic);
                    for (idx, dir) in dirs.iter().enumerate() {
                        let root = dir.path().join(bucket).join(&object);
                        assert_eq!(
                            tokio::fs::read(root.join(old_data_dir.to_string()).join("part.1"))
                                .await
                                .expect("old data must survive failed overwrite"),
                            b"old-data"
                        );
                        let backup = root.join(old_data_dir.to_string()).join(STORAGE_FORMAT_FILE_BACKUP);
                        assert_eq!(
                            backup.exists(),
                            idx == 0 || (coordinator_failed && idx == 1),
                            "unknown mutations must retain the old-version backup"
                        );
                        if idx >= 2 {
                            let staged = dir
                                .path()
                                .join(RUSTFS_META_TMP_BUCKET)
                                .join("source")
                                .join(new_data_dir.to_string())
                                .join("part.1");
                            assert_eq!(
                                tokio::fs::read(staged)
                                    .await
                                    .expect("failed-write staging must remain available"),
                                b"new-data"
                            );
                        }
                        let reopened = reopen_local_disk(dir).await;
                        let stored = reopened
                            .read_version("", bucket, &object, "", &ReadOptions::default())
                            .await
                            .expect("metadata should survive reopen");
                        assert_eq!(
                            stored.data_dir,
                            Some(if idx == 0 || (coordinator_failed && idx == 1) {
                                new_data_dir
                            } else {
                                old_data_dir
                            })
                        );
                    }
                }
            }
        })
        .await;
    }

    #[cfg(not(windows))]
    async fn assert_namespace_owner_survives_physical_publication_timeout(allow_early_ack: bool) {
        use crate::disk::os;
        use futures::FutureExt;

        temp_env::async_with_vars(
            [
                (rustfs_config::ENV_DRIVE_MAX_TIMEOUT_DURATION, Some("60")),
                (ENV_RUSTFS_PUT_RENAME_EARLY_ACK_ENABLE, Some("true")),
            ],
            async {
                const DISKS: usize = 4;
                let bucket = "namespace-physical-tail";
                let object = "inline-overwrite";
                let ctx = Arc::new(crate::runtime::instance::InstanceContext::new());
                let (dirs, disks) = call_counter_local_disks(bucket, DISKS).await;
                prepare_rename_source_dirs(&dirs, &disks, "source").await;
                let mut old = metadata_test_fileinfo(object);
                old.mod_time = Some(OffsetDateTime::now_utc());
                old.size = 15;
                old.parts.clear();
                old.add_object_part(1, "old-etag".to_string(), 15, None, 15, None, None);
                old.data = Some(Bytes::from_static(b"old-inline-body"));
                old.set_inline_data();
                old.metadata.insert("etag".to_string(), "old-etag".to_string());
                let mut infos = rename_commit_fileinfos(object, DISKS, "new-etag");
                let mut hooks = Vec::new();
                let mut entered = Vec::new();
                let mut releases = Vec::new();
                let mut mutation_keys = Vec::new();
                for (disk, info) in disks.iter().flatten().zip(&mut infos) {
                    disk.write_metadata(bucket, bucket, object, old.clone())
                        .await
                        .expect("the old inline version must be readable before overwrite");
                    info.size = 11;
                    info.parts.clear();
                    info.add_object_part(1, "new-etag".to_string(), 11, None, 11, None, None);
                    let disk::Disk::Local(local) = disk.as_ref() else {
                        panic!("physical publication fixture requires local disks");
                    };
                    // Hooks use pinned I/O paths; serialization uses the configured
                    // object key shared by independently reopened disk handles.
                    let destination = local
                        .get_disk()
                        .get_object_path_for_io(bucket, object)
                        .expect("the publication path must resolve through the disk's mount lease");
                    let mutation_key = local
                        .get_disk()
                        .get_object_path(bucket, object)
                        .expect("the configured publication mutation key must resolve");
                    let (entered_tx, entered_rx) = oneshot::channel();
                    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
                    hooks.push(os::prepared_publication_test_hooks::install(
                        &destination.join(STORAGE_FORMAT_FILE),
                        move || {
                            let _ = entered_tx.send(());
                            // Sender drop also releases the syscall when an earlier assertion fails.
                            let _ = release_rx.recv();
                        },
                    ));
                    entered.push(entered_rx);
                    releases.push(release_tx);
                    mutation_keys.push(mutation_key);
                }
                let namespace_owner = ctx.begin_namespace_commit();
                let namespace_probe = Arc::downgrade(&namespace_owner);
                let receipt = RenameRollbackReceipt::default();
                let mut rename = Box::pin(SetDisks::rename_data_owned_with_fence(
                    &disks,
                    (RUSTFS_META_TMP_BUCKET, "source"),
                    infos,
                    (bucket, object),
                    allow_early_ack,
                    RenameDataFenceOptions::new(3, None)
                        .with_rollback_receipt(receipt.clone())
                        .with_namespace_commit_guard(Some(namespace_owner)),
                ));
                tokio::time::timeout(Duration::from_secs(10), async {
                    tokio::select! {
                        signals = join_all(entered) => {
                            assert!(signals.into_iter().all(|signal| signal.is_ok()), "all physical publishers must enter");
                        }
                        _ = rename.as_mut() => panic!("rename must not finish before physical publication is paused"),
                    }
                })
                .await
                .expect("all four prepared metadata renames must reach their blocking syscall");
                assert!(ctx.namespace_commits_pending());
                assert_eq!(ctx.namespace_commit_generation(), 1);

                // Every wrapper timer exists before advancing; the physical closures stay blocked.
                tokio::time::pause();
                tokio::time::advance(Duration::from_secs(61)).await;
                tokio::time::resume();
                let result = tokio::time::timeout(Duration::from_secs(5), rename)
                    .await
                    .expect("ordinary disk timeout must not wait for the physical rename");
                assert!(result.is_err(), "four timed-out disks cannot satisfy write quorum");
                let report = receipt.0.get().expect("failed fanout must finish rollback accounting");
                assert_eq!(report.disks.len(), DISKS);
                assert!(
                    report
                        .disks
                        .iter()
                        .all(|disk| matches!(disk.outcome, RenameRollbackOutcome::Indeterminate(DiskError::Timeout)))
                );
                let pending_before_release = ctx.namespace_commits_pending();
                let owner_alive_before_release = namespace_probe.upgrade().is_some();
                let old_snapshot_generation = ctx.namespace_commit_generation();
                for (disk, mutation_key) in disks.iter().flatten().zip(&mutation_keys) {
                    let root = disk.path();
                    assert!(
                        os::acquire_rename_data_mutation_lease(&root, bucket, mutation_key)
                            .now_or_never()
                            .is_none(),
                        "the physical publication must still own object serialization after the async timeout"
                    );
                    assert!(
                        root.join(RUSTFS_META_TMP_BUCKET)
                            .join("source")
                            .join(STORAGE_FORMAT_FILE)
                            .exists()
                    );
                    let stored = disk
                        .read_version(
                            "",
                            bucket,
                            object,
                            "",
                            &ReadOptions {
                                read_data: true,
                                ..Default::default()
                            },
                        )
                        .await
                        .expect("a scanner can still read the complete old metadata while publication is paused");
                    assert_eq!(stored.size, 15);
                    assert_eq!(stored.data.as_deref(), Some(b"old-inline-body".as_slice()));
                }
                assert_eq!(ctx.namespace_commit_generation(), old_snapshot_generation);

                // Drain real syscalls before checking the regression, including on the RED run.
                drop(releases);
                for (disk, mutation_key) in disks.iter().flatten().zip(&mutation_keys) {
                    let root = disk.path();
                    let lease = tokio::time::timeout(
                        Duration::from_secs(5),
                        os::acquire_rename_data_mutation_lease(&root, bucket, mutation_key),
                    )
                    .await
                    .expect("released physical publishers must drain");
                    drop(lease);
                }
                for dir in &dirs {
                    let reopened = reopen_local_disk(dir).await;
                    let stored = reopened
                        .read_version(
                            "",
                            bucket,
                            object,
                            "",
                            &ReadOptions {
                                read_data: true,
                                ..Default::default()
                            },
                        )
                        .await
                        .expect("the detached prepared rename must actually publish after timeout");
                    assert_eq!(stored.size, 11);
                    assert_eq!(stored.data.as_deref(), Some(b"inline-body".as_slice()));
                }
                // The lease releases its locks before dropping the namespace owner, and the
                // owner's `Drop` runs after its `Weak` probe stops upgrading, so wait for the
                // pending counter itself instead of asserting it right after the drain.
                tokio::time::timeout(Duration::from_secs(5), async {
                    while ctx.namespace_commits_pending() || namespace_probe.upgrade().is_some() {
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .expect("released physical publishers must release namespace ownership");
                let generation_after_publication = ctx.namespace_commit_generation();
                assert!(!ctx.namespace_commits_pending());
                assert!(namespace_probe.upgrade().is_none());
                assert!(receipt.is_incomplete(), "late publication must not erase failed-write recovery evidence");
                assert!(
                    pending_before_release && owner_alive_before_release,
                    "physical publication outlived namespace accounting: early_ack={allow_early_ack}, \
                     pending={pending_before_release}, owner_alive={owner_alive_before_release}, \
                     old_snapshot_generation={old_snapshot_generation}, after_late_publication={generation_after_publication}"
                );
                assert!(
                    generation_after_publication > old_snapshot_generation,
                    "physical completion must invalidate the scanner's old metadata snapshot"
                );
            },
        )
        .await;
    }

    #[cfg(not(windows))]
    #[tokio::test]
    #[serial_test::serial(capacity_dirty_scope)]
    async fn rename_full_wait_timeout_keeps_namespace_owner_until_physical_publication() {
        assert_namespace_owner_survives_physical_publication_timeout(false).await;
    }

    #[cfg(not(windows))]
    #[tokio::test]
    #[serial_test::serial(capacity_dirty_scope)]
    async fn rename_early_ack_timeout_keeps_namespace_owner_until_physical_publication() {
        assert_namespace_owner_survives_physical_publication_timeout(true).await;
    }

    #[cfg(not(windows))]
    #[tokio::test]
    #[serial_test::serial(capacity_dirty_scope)]
    async fn successful_rename_ack_keeps_physical_tail_owner_after_caller_cancellation() {
        use crate::disk::os;
        temp_env::async_with_vars(
            [
                (rustfs_config::ENV_DRIVE_MAX_TIMEOUT_DURATION, Some("60")),
                (ENV_RUSTFS_PUT_RENAME_EARLY_ACK_ENABLE, Some("true")),
            ],
            async {
                let bucket = "physical-ack-tail";
                let object = "ack-object";
                let (dirs, disks) = call_counter_local_disks(bucket, 4).await;
                prepare_rename_source_dirs(&dirs, &disks, "source").await;
                let mut infos = rename_commit_fileinfos(object, 4, "new-etag");
                for info in &mut infos {
                    info.size = 11;
                    info.parts.clear();
                    info.add_object_part(1, "new-etag".to_string(), 11, None, 11, None, None);
                }
                let disk = disks[3].as_ref().expect("tail disk");
                let disk::Disk::Local(local) = disk.as_ref() else {
                    panic!("local fixture");
                };
                let destination = local.get_disk().get_object_path_for_io(bucket, object).expect("tail IO path");
                let (entered_tx, entered_rx) = oneshot::channel();
                let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
                let _hook = os::prepared_publication_test_hooks::install(&destination.join(STORAGE_FORMAT_FILE), move || {
                    let _ = entered_tx.send(());
                    let _ = release_rx.recv();
                });
                let ctx = Arc::new(crate::runtime::instance::InstanceContext::new());
                let owner = ctx.begin_namespace_commit();
                let owner_probe = Arc::downgrade(&owner);
                let receipt = RenameRollbackReceipt::default();
                let caller_receipt = receipt.clone();
                let caller_disks = disks.clone();
                let (ack_tx, ack_rx) = oneshot::channel();
                let caller = tokio::spawn(async move {
                    let commit = SetDisks::rename_data_owned_with_fence(
                        &caller_disks,
                        (RUSTFS_META_TMP_BUCKET, "source"),
                        infos,
                        (bucket, object),
                        true,
                        RenameDataFenceOptions::new(3, None)
                            .with_namespace_commit_guard(Some(owner))
                            .with_rollback_receipt(caller_receipt),
                    )
                    .await
                    .expect("three real disk publications must produce a successful ACK");
                    assert!(ack_tx.send(commit).is_ok(), "deliver successful ACK");
                    std::future::pending::<()>().await;
                });
                let mut commit = tokio::time::timeout(Duration::from_secs(10), async {
                    entered_rx.await.expect("physical tail entry");
                    ack_rx
                        .await
                        .expect("ACK must arrive while the fourth disk is physically paused")
                })
                .await
                .expect("successful quorum ACK must not wait for its physical tail");
                assert_eq!(commit.online_disks.iter().flatten().count(), 3);
                assert!(!destination.join(STORAGE_FORMAT_FILE).exists(), "tail has not published at ACK");
                let tail_drain = commit.tail_drain.take().expect("early ACK transfers a real tail handle");
                drop(commit);
                caller.abort();
                assert!(caller.await.expect_err("cancel caller after it delivered ACK").is_cancelled());
                tokio::time::pause();
                tokio::time::advance(Duration::from_secs(61)).await;
                tokio::time::resume();
                let tail = tokio::time::timeout(Duration::from_secs(5), tail_drain)
                    .await
                    .expect("ordinary tail timeout stays bounded after ACK")
                    .expect("tail owner must not panic")
                    .expect("successful ACK keeps its convergence result");
                assert_eq!(tail.convergence, RenameConvergence::PartialCommit);
                assert!(receipt.0.get().is_none(), "an acknowledged write must never enter rollback");
                let pending = ctx.namespace_commits_pending();
                let alive = owner_probe.upgrade().is_some();
                let generation = ctx.namespace_commit_generation();
                for disk in disks.iter().flatten().take(3) {
                    let stored = disk
                        .read_version(
                            "",
                            bucket,
                            object,
                            "",
                            &ReadOptions {
                                read_data: true,
                                ..Default::default()
                            },
                        )
                        .await
                        .expect("all ACK voters keep the new object after caller cancellation");
                    assert_eq!(stored.data.as_deref(), Some(b"inline-body".as_slice()));
                }
                drop(release_tx);
                let lease = tokio::time::timeout(
                    Duration::from_secs(5),
                    os::acquire_rename_data_mutation_lease(&disk.path(), bucket, &destination),
                )
                .await
                .expect("late physical tail drains");
                drop(lease);
                tokio::time::timeout(Duration::from_secs(5), async {
                    while ctx.namespace_commits_pending() || owner_probe.upgrade().is_some() {
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .expect("late physical tail must release namespace ownership");
                for dir in &dirs {
                    let stored = reopen_local_disk(dir)
                        .await
                        .read_version(
                            "",
                            bucket,
                            object,
                            "",
                            &ReadOptions {
                                read_data: true,
                                ..Default::default()
                            },
                        )
                        .await
                        .expect("successful ACK remains committed on every disk after late publication");
                    assert_eq!(stored.data.as_deref(), Some(b"inline-body".as_slice()));
                }
                assert!(
                    pending && alive,
                    "physical ACK tail must retain namespace ownership after the coordinator exits"
                );
                assert!(!ctx.namespace_commits_pending());
                assert!(owner_probe.upgrade().is_none());
                assert!(ctx.namespace_commit_generation() > generation);
                assert!(receipt.0.get().is_none(), "late publication cannot change success into rollback");
            },
        )
        .await;
    }

    #[tokio::test]
    #[serial_test::serial(capacity_dirty_scope)]
    async fn rename_rollback_incomplete_receipt_waits_for_undo_barrier() {
        temp_env::async_with_vars([(ENV_RUSTFS_PUT_RENAME_EARLY_ACK_ENABLE, Some("true"))], async {
            for (allow_early_ack, cancel_caller, object) in [
                (false, false, "rollback-barrier-object"),
                (false, true, "rollback-barrier-cancelled"),
                (true, false, "rollback-barrier-early-object"),
                (true, true, "rollback-barrier-early-cancelled"),
            ] {
                let ctx = Arc::new(crate::runtime::instance::InstanceContext::new());
                let bucket = "rename-rollback-barrier";
                let (dirs, disks) = call_counter_local_disks(bucket, 4).await;
                prepare_rename_source_dirs(&dirs, &disks, "source").await;
                let mut old = metadata_test_fileinfo(object);
                old.mod_time = Some(OffsetDateTime::now_utc());
                old.data = Some(Bytes::from_static(b"old-inline-body"));
                old.set_inline_data();
                old.metadata.insert("etag".to_string(), "old-etag".to_string());
                for disk in disks.iter().flatten() {
                    disk.write_metadata(bucket, bucket, object, old.clone())
                        .await
                        .expect("old metadata should be staged");
                }
                let _rename_fault = rename_fault_injection::fail_rename_on(object, &[2, 3]);
                let _undo_fault = rollback_fault_injection::arm(object, 0, rollback_fault_injection::Fault::Io);
                let barrier = rename_fanout_barrier::arm(object, 0, rename_fanout_barrier::PHASE_ROLLBACK);
                let receipt = RenameRollbackReceipt::default();
                let mut rename = Box::pin(SetDisks::rename_data_owned_with_fence(
                    &disks,
                    (RUSTFS_META_TMP_BUCKET, "source"),
                    rename_commit_fileinfos(object, 4, "new-etag"),
                    (bucket, object),
                    allow_early_ack,
                    RenameDataFenceOptions::new(3, None)
                        .with_rollback_receipt(receipt.clone())
                        .with_namespace_commit_guard(Some(ctx.begin_namespace_commit())),
                ));
                tokio::time::timeout(BARRIER_PAUSE_GUARD, async {
                    tokio::select! {
                        () = barrier.wait_until_paused() => {}
                        _ = rename.as_mut() => panic!("rename returned before the armed rollback barrier"),
                    }
                })
                .await
                .expect("undo must reach its disk barrier");
                assert!(receipt.0.get().is_none(), "pending undo must not be recorded as success");
                assert!(ctx.namespace_commits_pending());
                assert_eq!(ctx.namespace_commit_generation(), 1);
                if cancel_caller {
                    drop(rename);
                    assert!(ctx.namespace_commits_pending(), "caller cancellation must not retire pending undo work");
                    assert_eq!(ctx.namespace_commit_generation(), 1);
                    barrier.release();
                    tokio::time::timeout(BARRIER_PAUSE_GUARD, async {
                        while receipt.0.get().is_none() || ctx.namespace_commits_pending() {
                            tokio::task::yield_now().await;
                        }
                    })
                    .await
                    .expect("cancelled caller must not cancel rollback accounting");
                } else {
                    barrier.release();
                    assert!(rename.await.is_err());
                }
                assert!(
                    !ctx.namespace_commits_pending(),
                    "the completed rollback must release its namespace ownership"
                );
                assert_eq!(ctx.namespace_commit_generation(), 2);
                assert!(receipt.is_incomplete(), "drained undo failure must survive in the receipt");
                for dir in dirs.iter().skip(1) {
                    let reopened = reopen_local_disk(dir).await;
                    let restored = reopened
                        .read_version(
                            "",
                            bucket,
                            object,
                            "",
                            &ReadOptions {
                                read_data: true,
                                ..Default::default()
                            },
                        )
                        .await
                        .expect("old version must remain readable after caller cancellation");
                    assert_eq!(restored.data.as_deref(), Some(b"old-inline-body".as_slice()));
                }
            }
        })
        .await;
    }

    #[tokio::test]
    #[serial_test::serial(capacity_dirty_scope)]
    async fn rename_rollback_children_keep_namespace_ownership_after_coordinator_panic() {
        temp_env::async_with_vars([(ENV_RUSTFS_PUT_RENAME_EARLY_ACK_ENABLE, Some("true"))], async {
            for (allow_early_ack, object) in [
                (false, "rollback-coordinator-panic"),
                (true, "rollback-coordinator-panic-early"),
            ] {
                let ctx = Arc::new(crate::runtime::instance::InstanceContext::new());
                let bucket = "rename-rollback-coordinator-panic";
                let (dirs, disks) = call_counter_local_disks(bucket, 4).await;
                prepare_rename_source_dirs(&dirs, &disks, "source").await;
                let mut old = metadata_test_fileinfo(object);
                old.mod_time = Some(OffsetDateTime::now_utc());
                old.data = Some(Bytes::from_static(b"old-inline-body"));
                old.set_inline_data();
                old.metadata.insert("etag".to_string(), "old-etag".to_string());
                for disk in disks.iter().flatten() {
                    disk.write_metadata(bucket, bucket, object, old.clone())
                        .await
                        .expect("old metadata should be staged");
                }
                let _rename_fault = rename_fault_injection::fail_rename_on(object, &[2, 3]);
                let _rollback_fault =
                    rollback_fault_injection::arm(object, 0, rollback_fault_injection::Fault::RollbackCoordinatorPanic);
                let barrier = rename_fanout_barrier::arm(object, 0, rename_fanout_barrier::PHASE_ROLLBACK);
                let receipt = RenameRollbackReceipt::default();
                let result = tokio::time::timeout(
                    BARRIER_PAUSE_GUARD,
                    SetDisks::rename_data_owned_with_fence(
                        &disks,
                        (RUSTFS_META_TMP_BUCKET, "source"),
                        rename_commit_fileinfos(object, 4, "new-etag"),
                        (bucket, object),
                        allow_early_ack,
                        RenameDataFenceOptions::new(3, None)
                            .with_rollback_receipt(receipt.clone())
                            .with_namespace_commit_guard(Some(ctx.begin_namespace_commit())),
                    ),
                )
                .await
                .expect("coordinator failure must return without waiting for detached undo tasks");
                assert!(result.is_err());
                tokio::time::timeout(BARRIER_PAUSE_GUARD, barrier.wait_until_paused())
                    .await
                    .expect("detached undo must reach its disk barrier");
                assert!(
                    receipt.is_incomplete(),
                    "coordinator failure must preserve indeterminate recovery evidence"
                );
                assert!(ctx.namespace_commits_pending(), "the paused child must retain namespace ownership");
                assert_eq!(ctx.namespace_commit_generation(), 1);
                barrier.release();
                tokio::time::timeout(BARRIER_PAUSE_GUARD, async {
                    while ctx.namespace_commits_pending() {
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .expect("completed undo children must release their namespace ownership");
                assert_eq!(ctx.namespace_commit_generation(), 2);
                for dir in &dirs {
                    let reopened = reopen_local_disk(dir).await;
                    let restored = reopened
                        .read_version(
                            "",
                            bucket,
                            object,
                            "",
                            &ReadOptions {
                                read_data: true,
                                ..Default::default()
                            },
                        )
                        .await
                        .expect("old version must remain readable after rollback coordinator failure");
                    assert_eq!(restored.data.as_deref(), Some(b"old-inline-body".as_slice()));
                }
            }
        })
        .await;
    }

    #[tokio::test]
    #[serial_test::serial(capacity_dirty_scope)]
    async fn rename_data_early_ack_strict_quorum_failure_rolls_back_fresh_after_reopen() {
        temp_env::async_with_vars([(ENV_RUSTFS_PUT_RENAME_EARLY_ACK_ENABLE, Some("true"))], async {
            const DISKS: usize = 4;
            let bucket = "rename-early-ack-strict-rollback-bucket";
            let object = "rename-early-ack-strict-rollback-object";
            let (dirs, disks) = call_counter_local_disks(bucket, DISKS).await;
            prepare_rename_source_dirs(&dirs, &disks, "source").await;
            let file_infos = rename_commit_fileinfos(object, DISKS, "early-strict-rollback-etag");
            let _fault = rename_fault_injection::fail_rename_on(object, &[0]);

            assert!(
                SetDisks::rename_data_owned(&disks, (RUSTFS_META_TMP_BUCKET, "source"), file_infos, (bucket, object), 4, true,)
                    .await
                    .is_err(),
                "three successful disks must fail an early-ACK strict write quorum of four"
            );

            for (idx, dir) in dirs.iter().enumerate() {
                let reopened = reopen_local_disk(dir).await;
                let read = reopened.read_version("", bucket, object, "", &ReadOptions::default()).await;
                assert!(
                    matches!(read, Err(DiskError::FileNotFound | DiskError::FileVersionNotFound)),
                    "disk {idx} must not expose a fresh object after early-ACK strict rollback and reopen: {read:?}"
                );
            }
        })
        .await;
    }

    #[tokio::test]
    #[serial_test::serial(capacity_dirty_scope)]
    async fn rename_data_commits_fresh_object_when_tail_disk_fails_after_write_quorum() {
        const DISKS: usize = 4;
        let bucket = "rename-tail-failure-fresh-bucket";
        let object = "rename-tail-failure-fresh-object";
        let (dirs, disks) = call_counter_local_disks(bucket, DISKS).await;
        prepare_rename_source_dirs(&dirs, &disks, "source").await;
        let mut file_infos = rename_commit_fileinfos(object, DISKS, "fresh-etag");
        file_infos[3] = FileInfo::default();

        SetDisks::rename_data(&disks, RUSTFS_META_TMP_BUCKET, "source", &file_infos, bucket, object, 3)
            .await
            .expect("three successful disks must satisfy write quorum despite one tail failure");

        for (idx, dir) in dirs.iter().enumerate() {
            let reopened = reopen_local_disk(dir).await;
            let read = reopened.read_version("", bucket, object, "", &ReadOptions::default()).await;
            if idx < 3 {
                read.unwrap_or_else(|err| panic!("quorum disk {idx} must contain the fresh commit after reopen: {err:?}"));
            } else {
                assert!(
                    matches!(read, Err(DiskError::FileNotFound | DiskError::FileVersionNotFound)),
                    "failed tail disk must not expose a partial fresh commit after reopen: {read:?}"
                );
            }
        }
    }

    #[tokio::test]
    #[serial_test::serial(capacity_dirty_scope)]
    async fn rename_data_overwrite_tail_failure_preserves_old_tail_version_after_reopen() {
        const DISKS: usize = 4;
        let bucket = "rename-tail-failure-overwrite-bucket";
        let object = "rename-tail-failure-overwrite-object";
        let (dirs, disks) = call_counter_local_disks(bucket, DISKS).await;
        prepare_rename_source_dirs(&dirs, &disks, "source").await;
        let mut old = metadata_test_fileinfo(object);
        old.mod_time = Some(OffsetDateTime::now_utc());
        old.data = Some(Bytes::from_static(b"old-inline-body"));
        old.metadata.insert("etag".to_string(), "old-etag".to_string());
        for disk in disks.iter().flatten() {
            disk.write_metadata(bucket, bucket, object, old.clone())
                .await
                .expect("old metadata should be written before overwrite");
        }

        let mut file_infos = rename_commit_fileinfos(object, DISKS, "new-etag");
        file_infos[3] = FileInfo::default();

        SetDisks::rename_data(&disks, RUSTFS_META_TMP_BUCKET, "source", &file_infos, bucket, object, 3)
            .await
            .expect("three successful disks must satisfy overwrite quorum despite one tail failure");

        for (idx, dir) in dirs.iter().enumerate() {
            let reopened = reopen_local_disk(dir).await;
            let stored = reopened
                .read_version("", bucket, object, "", &ReadOptions::default())
                .await
                .unwrap_or_else(|err| panic!("disk {idx} must have a readable version after reopen: {err:?}"));
            let expected_etag = if idx < 3 { "new-etag" } else { "old-etag" };
            assert_eq!(
                stored.metadata.get("etag").map(String::as_str),
                Some(expected_etag),
                "disk {idx} must keep the correct overwrite visibility after reopen"
            );
        }
    }

    #[tokio::test]
    #[serial_test::serial(capacity_dirty_scope)]
    async fn rename_data_strict_quorum_failure_rolls_back_fresh_object_after_reopen() {
        let _mode = durability_mode_override::set(DurabilityMode::Strict);
        const DISKS: usize = 4;
        let bucket = "rename-strict-rollback-fresh-bucket";
        let object = "rename-strict-rollback-fresh-object";
        let (dirs, disks) = call_counter_local_disks(bucket, DISKS).await;
        prepare_rename_source_dirs(&dirs, &disks, "source").await;
        let mut file_infos = rename_commit_fileinfos(object, DISKS, "fresh-rollback-etag");
        file_infos[3] = FileInfo::default();

        let ctx = Arc::new(crate::runtime::instance::InstanceContext::new());
        ctx.set_scanner_publication_state(false);
        let barrier = rename_fanout_barrier::arm(object, 0, rename_fanout_barrier::PHASE_ROLLBACK);
        let rename = SetDisks::rename_data_owned_with_fence(
            &disks,
            (RUSTFS_META_TMP_BUCKET, "source"),
            file_infos,
            (bucket, object),
            false,
            RenameDataFenceOptions::new(4, None).with_namespace_commit_guard(Some(ctx.begin_namespace_commit())),
        );
        let control = async {
            barrier.wait_until_paused().await;
            assert!(ctx.namespace_commits_pending(), "rollback must retain namespace publication ownership");
            assert!(ctx.scanner_publication_state_allowed(), "rollback must not disable namespace walks");
            assert_eq!(ctx.namespace_commit_generation(), 1);
            barrier.release();
        };
        let (result, ()) = tokio::time::timeout(BARRIER_PAUSE_GUARD, async { tokio::join!(rename, control) })
            .await
            .expect("rename rollback must reach its barrier and finish after release");
        assert_eq!(
            result.err(),
            Some(DiskError::ErasureWriteQuorum),
            "three successful disks must fail a strict write quorum of four"
        );
        assert!(!ctx.namespace_commits_pending());
        assert!(ctx.scanner_publication_state_allowed());
        assert_eq!(ctx.namespace_commit_generation(), 2);

        for (idx, dir) in dirs.iter().enumerate() {
            let reopened = reopen_local_disk(dir).await;
            let read = reopened.read_version("", bucket, object, "", &ReadOptions::default()).await;
            assert!(
                matches!(read, Err(DiskError::FileNotFound | DiskError::FileVersionNotFound)),
                "disk {idx} must not expose a fresh object after strict quorum rollback and reopen: {read:?}"
            );
        }
    }

    #[tokio::test]
    #[serial_test::serial(capacity_dirty_scope)]
    async fn rename_data_missing_join_outcome_retains_indeterminate_slot() {
        let _mode = durability_mode_override::set(DurabilityMode::Strict);
        let bucket = "rename-missing-join-bucket";
        let object = "rename-missing-join-object";
        let disk_count = 4;
        let (dirs, disks) = call_counter_local_disks(bucket, disk_count).await;
        prepare_rename_source_dirs(&dirs, &disks, "source").await;
        let file_infos = rename_commit_fileinfos(object, disk_count, "missing-join-etag");
        let _fault = rollback_fault_injection::arm(object, 3, rollback_fault_injection::Fault::SlotOutcomePanic);
        let receipt = RenameRollbackReceipt::default();

        let result = tokio::time::timeout(
            BARRIER_PAUSE_GUARD,
            SetDisks::rename_data_owned_with_fence(
                &disks,
                (RUSTFS_META_TMP_BUCKET, "source"),
                file_infos,
                (bucket, object),
                false,
                RenameDataFenceOptions::new(disk_count, None).with_rollback_receipt(receipt.clone()),
            ),
        )
        .await
        .expect("the missing outcome must not prevent draining the fanout");
        assert_eq!(result.err(), Some(DiskError::ErasureWriteQuorum));
        let report = receipt.0.get().expect("rollback evidence must be recorded");
        assert!(
            report.disks[..3]
                .iter()
                .all(|disk| disk.outcome == RenameRollbackOutcome::Succeeded)
        );
        assert_eq!(report.disks[3].outcome, RenameRollbackOutcome::Indeterminate(DiskError::Unexpected));

        for dir in dirs.iter().take(3) {
            let reopened = reopen_local_disk(dir).await;
            let result = reopened.read_version("", bucket, object, "", &ReadOptions::default()).await;
            assert!(matches!(result, Err(DiskError::FileNotFound | DiskError::FileVersionNotFound)));
        }
        let unknown = reopen_local_disk(&dirs[3]).await;
        let retained = unknown
            .read_version("", bucket, object, "", &ReadOptions::default())
            .await
            .expect("an unobserved mutation retains its recovery material");
        assert_eq!(retained.metadata.get("etag").map(String::as_str), Some("missing-join-etag"));
    }

    #[tokio::test]
    #[serial_test::serial(capacity_dirty_scope)]
    async fn rename_data_strict_quorum_failure_restores_overwrite_after_reopen() {
        let _mode = durability_mode_override::set(DurabilityMode::Strict);
        const DISKS: usize = 4;
        let bucket = "rename-strict-rollback-overwrite-bucket";
        let object = "rename-strict-rollback-overwrite-object";
        let (dirs, disks) = call_counter_local_disks(bucket, DISKS).await;
        prepare_rename_source_dirs(&dirs, &disks, "source").await;
        let mut old = metadata_test_fileinfo(object);
        old.mod_time = Some(OffsetDateTime::now_utc());
        old.data = Some(Bytes::from_static(b"old-inline-body"));
        old.metadata.insert("etag".to_string(), "old-rollback-etag".to_string());
        for disk in disks.iter().flatten() {
            disk.write_metadata(bucket, bucket, object, old.clone())
                .await
                .expect("old metadata should be written before overwrite rollback test");
        }

        let mut file_infos = rename_commit_fileinfos(object, DISKS, "new-rollback-etag");
        file_infos[3] = FileInfo::default();

        SetDisks::rename_data(&disks, RUSTFS_META_TMP_BUCKET, "source", &file_infos, bucket, object, 4)
            .await
            .expect_err("three successful disks must fail a strict overwrite quorum of four");

        for (idx, dir) in dirs.iter().enumerate() {
            let reopened = reopen_local_disk(dir).await;
            let stored = reopened
                .read_version("", bucket, object, "", &ReadOptions::default())
                .await
                .unwrap_or_else(|err| panic!("disk {idx} must keep old metadata after strict rollback: {err:?}"));
            assert_eq!(
                stored.metadata.get("etag").map(String::as_str),
                Some("old-rollback-etag"),
                "disk {idx} must restore the old overwrite target after strict rollback and reopen"
            );
        }
    }

    /// Demo / regression guard for the barrier on the commit (old-data-dir)
    /// cleanup fan-out. Serves the same #1312/#1319 "no background disk write
    /// after release" shape, on the reclamation path that runs *after* a write is
    /// ACKed — the classic detached background delete #1312 fences against.
    ///
    /// It stages a real `object/<old_data_dir>` on two disks and drives the real
    /// `commit_rename_data_dir` fan-out, pausing the first disk's cleanup delete.
    #[tokio::test]
    async fn commit_cleanup_fanout_barrier_pauses_background_deletes() {
        let bucket = "cleanup-barrier-bucket";
        let object = "cleanup-barrier-object";
        let old_data_dir = "11111111-1111-1111-1111-111111111111";
        let committed_data_dir = "22222222-2222-2222-2222-222222222222";
        let path = format!("{object}/{old_data_dir}/part.1");
        let (_dir1, disk1) = read_multiple_test_disk(bucket, &[(&path, b"one".as_slice())]).await;
        let (_dir2, disk2) = read_multiple_test_disk(bucket, &[(&path, b"two".as_slice())]).await;
        let set = io_primitives_test_set(vec![Some(disk1.clone()), Some(disk2.clone())], 1).await;
        let disks = [Some(disk1.clone()), Some(disk2.clone())];

        let tracker = rename_fanout_barrier::observe_tasks(object);
        let barrier = rename_fanout_barrier::arm(object, 0, rename_fanout_barrier::PHASE_CLEANUP);

        let cleanup_fut = set.commit_rename_data_dir(&disks, bucket, object, old_data_dir, committed_data_dir, 2);
        let control_fut = async {
            tokio::time::timeout(BARRIER_PAUSE_GUARD, barrier.wait_until_paused())
                .await
                .expect("cleanup fan-out must reach the armed cleanup barrier");
            assert!(tracker.running() >= 1, "a background cleanup delete must still be in flight while paused");
            barrier.release();
        };
        let (cleanup, ()) = tokio::join!(cleanup_fut, control_fut);

        assert_eq!(tracker.running(), 0, "no background cleanup task may remain after drain");
        assert_eq!(cleanup.attempted, 2);
        assert_eq!(cleanup.reclaimed, 2, "the real old-data-dir must still be reclaimed after release");

        drop((disk1, disk2));
    }

    #[tokio::test]
    async fn commit_cleanup_reports_and_releases_deferred_snapshot_data_dirs() {
        let bucket = "cleanup-lease-bucket";
        let object = "cleanup-lease-object";
        let old_data_dir = "11111111-1111-1111-1111-111111111111";
        let committed_data_dir = "22222222-2222-2222-2222-222222222222";
        let data_dir_path = format!("{object}/{old_data_dir}");
        let shard_path = format!("{data_dir_path}/part.1");
        let (_dir1, disk1) = read_multiple_test_disk(bucket, &[(&shard_path, b"one".as_slice())]).await;
        let set = io_primitives_test_set(vec![Some(disk1.clone())], 0).await;
        let lease = disk1
            .acquire_snapshot_lease(bucket, &data_dir_path)
            .await
            .expect("snapshot lease should be acquired before cleanup");

        let cleanup = set
            .commit_rename_data_dir(&[Some(disk1.clone())], bucket, object, old_data_dir, committed_data_dir, 1)
            .await;
        assert_eq!(cleanup.attempted, 1);
        assert_eq!(cleanup.reclaimed, 0);
        assert_eq!(cleanup.deferred, 1);
        assert!(cleanup.unreclaimed_disks.is_empty());
        disk1
            .read_all(bucket, &shard_path)
            .await
            .expect("deferred cleanup must leave later shard opens available");

        disk1
            .release_snapshot_lease(bucket, &data_dir_path, lease)
            .await
            .expect("final lease release should reclaim the old data directory");
        assert!(matches!(disk1.read_all(bucket, &shard_path).await, Err(DiskError::FileNotFound)));
    }

    /// Isolation guard: an armed barrier / observed object only affects its own
    /// object. A fan-out for a different (unobserved, unarmed) object must not be
    /// paused and must not accrue any tracked task count — so concurrent tests
    /// using distinct object names never interfere.
    #[tokio::test]
    async fn barrier_and_task_tracker_isolate_by_object() {
        const DISKS: usize = 3;
        let bucket = "barrier-iso-bucket";
        let observed_object = "iso-observed-object";
        let other_object = "iso-other-object";
        let (dirs, disks) = call_counter_local_disks(bucket, DISKS).await;

        // Observe + arm one object, then run the fan-out for a *different* object.
        let tracker = rename_fanout_barrier::observe_tasks(observed_object);
        let _barrier = rename_fanout_barrier::arm(observed_object, 0, rename_fanout_barrier::PHASE_RENAME);

        let file_infos = rename_barrier_fileinfos(other_object, DISKS);
        // This must run to completion without ever pausing (no barrier for it) and
        // must not touch the observed object's counter. A hang here (e.g. if the
        // barrier ignored the object key) would surface as a timeout.
        let _ = tokio::time::timeout(
            BARRIER_PAUSE_GUARD,
            SetDisks::rename_data(&disks, bucket, other_object, &file_infos, bucket, other_object, DISKS - 1),
        )
        .await
        .expect("fan-out for an unarmed object must not pause");

        assert_eq!(
            tracker.running(),
            0,
            "another object's fan-out must not accrue tracked tasks for the observed object"
        );

        drop(dirs);
    }

    #[tokio::test]
    async fn multipart_codec_streaming_reader_zero_buffer_is_noop() {
        let reader = tokio::io::BufReader::new(Cursor::new(b"payload".to_vec()));
        let mut reader = MultipartCodecStreamingReader::new(vec![Box::new(reader)]);
        let mut out = [];

        let read = reader
            .read(&mut out)
            .await
            .expect("zero-length read should not poll inner readers");

        assert_eq!(read, 0);
        assert_eq!(reader.readers.len(), 1);
    }

    #[test]
    fn metadata_fanout_observation_classifies_invalid_and_ignored_results() {
        let invalid = MetadataFanoutObservation::from_file_info(&FileInfo::default(), Duration::from_millis(7));
        assert_eq!(invalid.outcome, GET_METADATA_RESPONSE_ERROR);
        assert!(!invalid.valid);
        assert!(!invalid.ignored);

        let ignored = MetadataFanoutObservation::from_error(&DiskError::DiskNotFound, Duration::from_millis(9));
        assert_eq!(ignored.outcome, GET_METADATA_RESPONSE_DISK_NOT_FOUND);
        assert!(!ignored.valid);
        assert!(ignored.ignored);

        let corrupt = MetadataFanoutObservation::from_error(&DiskError::FileCorrupt, Duration::from_millis(11));
        assert_eq!(corrupt.outcome, GET_METADATA_RESPONSE_CORRUPT);
        assert!(!corrupt.ignored);
    }

    #[test]
    fn metadata_fanout_diagnostics_reports_counts_and_latency_edges() {
        let diagnostics = MetadataFanoutDiagnostics::new(
            Duration::from_millis(40),
            vec![
                MetadataFanoutObservation {
                    outcome: GET_METADATA_RESPONSE_VALID,
                    elapsed: Duration::from_millis(30),
                    valid: true,
                    ignored: false,
                },
                MetadataFanoutObservation {
                    outcome: GET_METADATA_RESPONSE_IGNORED,
                    elapsed: Duration::from_millis(10),
                    valid: false,
                    ignored: true,
                },
                MetadataFanoutObservation {
                    outcome: GET_METADATA_RESPONSE_ERROR,
                    elapsed: Duration::from_millis(20),
                    valid: false,
                    ignored: false,
                },
            ],
        );

        let summary = diagnostics.summary();
        assert_eq!(diagnostics.total_responses(), 3);
        assert_eq!(summary.valid_responses, 1);
        assert_eq!(summary.ignored_responses, 1);
        assert_eq!(summary.non_valid_responses, 2);
        assert_eq!(summary.first_response_latency, Some(Duration::from_millis(10)));
        assert_eq!(summary.first_valid_response_latency, Some(Duration::from_millis(30)));
        assert_eq!(summary.slowest_response_latency, Some(Duration::from_millis(30)));
        assert_eq!(diagnostics.quorum_candidate_latency(0), Some(Duration::ZERO));
        assert_eq!(diagnostics.quorum_candidate_latency(1), Some(Duration::from_millis(30)));
        assert_eq!(diagnostics.quorum_candidate_latency(2), None);
    }

    #[test]
    fn metadata_quorum_accumulator_counts_invalid_metadata_and_ignored_errors() {
        let mut accumulator = MetadataQuorumAccumulator::new(4, 2, true);

        accumulator.observe_file_info(&FileInfo::default());
        accumulator.observe_error(&DiskError::DiskNotFound);

        assert_eq!(accumulator.hard_errors, 1);
        assert_eq!(accumulator.ignored_errors, 1);
        assert_eq!(accumulator.final_miss_reason(), GET_METADATA_EARLY_STOP_REASON_ERROR);
    }

    #[test]
    fn metadata_quorum_accumulator_early_stops_on_one_delete_marker_majority() {
        let marker = metadata_test_delete_marker("object", Uuid::new_v4(), OffsetDateTime::now_utc());
        let mut accumulator = MetadataQuorumAccumulator::new(6, 3, true);

        for _ in 0..4 {
            accumulator.observe_file_info(&marker);
        }

        assert_eq!(accumulator.default_write_quorum(), 4);
        assert_eq!(accumulator.delete_marker_votes, 4);
        assert_eq!(
            accumulator.early_stop_decision(),
            Some(MetadataEarlyStopDecision {
                reason: GET_METADATA_EARLY_STOP_REASON_DELETE_MARKER,
            })
        );
    }

    #[test]
    fn metadata_quorum_accumulator_does_not_combine_distinct_delete_markers() {
        let now = OffsetDateTime::now_utc();
        let first = metadata_test_delete_marker("object", Uuid::new_v4(), now);
        let second = metadata_test_delete_marker("object", Uuid::new_v4(), now + time::Duration::seconds(1));
        let third = metadata_test_delete_marker("object", Uuid::new_v4(), now + time::Duration::seconds(2));
        let mut accumulator = MetadataQuorumAccumulator::new(4, 2, true);

        accumulator.observe_file_info(&first);
        accumulator.observe_file_info(&second);
        accumulator.observe_file_info(&third);

        assert_eq!(accumulator.delete_marker_votes, 1);
        assert_eq!(accumulator.delete_marker_candidates.len(), 3);
        assert_eq!(accumulator.early_stop_decision(), None);

        accumulator.observe_file_info(&second);
        accumulator.observe_file_info(&second);
        assert_eq!(accumulator.delete_marker_votes, 3);
        assert!(accumulator.early_stop_decision().is_some());
    }

    #[test]
    fn metadata_quorum_accumulator_candidate_latest_quorum_handles_zero_parity_and_invalid_candidates() {
        let accumulator = MetadataQuorumAccumulator::new(4, 0, true);
        let candidate = metadata_test_fileinfo("object");
        assert_eq!(accumulator.candidate_latest_quorum(&candidate), Some(4));
        assert_eq!(accumulator.missing_response_quorum(), 4);

        let accumulator = MetadataQuorumAccumulator::new(4, 2, true);
        let mut deleted = candidate.clone();
        deleted.deleted = true;
        assert_eq!(accumulator.candidate_latest_quorum(&deleted), Some(3));

        let marker = metadata_test_delete_marker("object", Uuid::new_v4(), OffsetDateTime::now_utc());
        assert_eq!(accumulator.candidate_latest_quorum(&marker), None);

        let mut empty = candidate.clone();
        empty.size = 0;
        assert_eq!(accumulator.candidate_latest_quorum(&empty), None);

        let mut impossible_parity = candidate;
        impossible_parity.erasure.parity_blocks = 4;
        assert_eq!(accumulator.candidate_latest_quorum(&impossible_parity), None);
    }

    #[test]
    fn metadata_quorum_accumulator_tracks_mapped_shards_and_requires_a_reserve() {
        let version_id = Uuid::new_v4();
        let data_dir = Uuid::new_v4();
        let base = valid_metadata_fanout_fileinfo("bucket", "object", version_id, data_dir, OffsetDateTime::now_utc());
        let distribution = base.erasure.distribution.clone();
        let mut accumulator = MetadataQuorumAccumulator::new(4, 2, true);

        for (disk_index, &erasure_index) in distribution.iter().take(2).enumerate() {
            let mut file_info = base.clone();
            file_info.erasure.index = erasure_index;
            accumulator.observe_file_info_at(disk_index, &file_info);
        }
        assert!(
            !accumulator.candidate_has_read_reserve(),
            "data quorum without parity reserve must not early-stop"
        );

        let mut mismatched = base.clone();
        mismatched.erasure.index = distribution[3];
        accumulator.observe_file_info_at(2, &mismatched);
        assert!(
            !accumulator.candidate_has_read_reserve(),
            "mapped index mismatch must not count as a reserve"
        );

        let mut reserve = base;
        reserve.erasure.index = distribution[2];
        accumulator.observe_file_info_at(2, &reserve);
        assert!(
            accumulator.candidate_has_read_reserve(),
            "one matching reserve shard should complete the read reserve"
        );
    }

    #[test]
    fn metadata_quorum_accumulator_treats_invalid_default_parity_as_full_fanout() {
        let accumulator = MetadataQuorumAccumulator::new(2, 2, true);

        assert_eq!(accumulator.default_write_quorum(), 2);
        assert_eq!(accumulator.missing_response_quorum(), 2);
        assert!(accumulator.can_still_reach_early_stop_with_pending(2));
        assert!(!accumulator.can_still_reach_early_stop_with_pending(1));
    }

    #[test]
    fn confirmed_missing_part_error_recognizes_legacy_and_s3_markers() {
        assert!(!is_confirmed_missing_part_error(None));
        assert!(is_confirmed_missing_part_error(Some("file not found")));
        assert!(is_confirmed_missing_part_error(Some("No such file or directory")));
        assert!(is_confirmed_missing_part_error(Some("Specified part could not be found")));
        assert!(is_confirmed_missing_part_error(Some("part.7 not found")));
        assert!(!is_confirmed_missing_part_error(Some("part.7 missing")));
        assert!(!is_confirmed_missing_part_error(Some("permission denied")));
    }

    #[test]
    fn resolve_read_part_handles_mismatched_and_transient_responses_without_false_missing() {
        let mut responses = vec![
            Some(Vec::new()),
            Some(vec![read_part_test_error(1, "permission denied")]),
            None,
        ];

        let err = resolve_read_part_from_responses("bucket", "upload/part.1.meta", 1, 0, 1, &mut responses, 2)
            .expect_err("mismatched and transient responses must not be treated as confirmed missing");

        assert_eq!(err, DiskError::ErasureReadQuorum);
    }

    #[test]
    fn resolve_read_part_does_not_count_error_response_with_etag_as_a_vote() {
        let healthy = read_part_test_part(1, "same-etag");
        let mut failed = healthy.clone();
        failed.error = Some("metadata read failed".to_owned());
        let mut responses = vec![Some(vec![healthy.clone()]), Some(vec![healthy]), Some(vec![failed])];
        let err = resolve_read_part_from_responses("bucket", "upload/part.1.meta", 1, 0, 1, &mut responses, 3)
            .expect_err("an error-bearing response must not supply the third vote");
        assert_eq!(err, DiskError::ErasureReadQuorum);
        let part = resolve_read_part_from_responses("bucket", "upload/part.1.meta", 1, 0, 1, &mut responses, 2)
            .expect("the two healthy matching responses remain a valid quorum");
        assert!(part.error.is_none());
    }

    #[test]
    fn resolve_read_part_accepts_alternate_missing_error_markers() {
        let mut responses = vec![
            Some(vec![read_part_test_error(1, "Specified part could not be found")]),
            Some(vec![read_part_test_error(1, "part.1 not found")]),
            Some(vec![read_part_test_part(1, "stale-etag")]),
        ];

        let part = resolve_read_part_from_responses("bucket", "upload/part.1.meta", 1, 0, 1, &mut responses, 2)
            .expect("alternate missing markers should satisfy missing quorum");

        assert_eq!(part.number, 1);
        assert_eq!(part.error.as_deref(), Some("part.1 not found"));
        assert!(part.etag.is_empty());
    }

    #[test]
    fn resolve_read_part_requires_layout_fields_to_reach_quorum() {
        let mut valid = read_part_test_part(1, "winner");
        valid.size = 100;
        valid.actual_size = 90;
        let mut wrong_etag = valid.clone();
        wrong_etag.etag = "loser".to_string();
        let mut wrong_number = valid.clone();
        wrong_number.number = 2;
        let mut wrong_size = valid.clone();
        wrong_size.size = 50;
        let mut wrong_actual_size = valid.clone();
        wrong_actual_size.actual_size = 40;

        for (field, corrupted) in [
            ("etag", wrong_etag),
            ("number", wrong_number),
            ("size", wrong_size),
            ("actual_size", wrong_actual_size),
        ] {
            let mut responses = vec![Some(vec![corrupted]), Some(vec![valid.clone()]), Some(vec![valid.clone()])];
            let allocation = responses[1].as_ref().unwrap()[0].etag.as_ptr();
            let part = resolve_read_part_from_responses("bucket", "upload/part.1.meta", 1, 0, 1, &mut responses, 2)
                .unwrap_or_else(|err| panic!("{field} mismatch must not defeat layout quorum: {err}"));

            assert_eq!(part.etag, "winner", "{field}");
            assert_eq!(part.etag.as_ptr(), allocation, "{field}");
            assert_eq!(part.number, 1, "{field}");
            assert_eq!(part.size, 100, "{field}");
            assert_eq!(part.actual_size, 90, "{field}");
        }
    }

    #[test]
    fn resolve_read_part_requires_matching_quorum_for_encrypted_etag_proof() {
        let protected = ObjectPartInfo {
            encrypted_etag: true,
            ..read_part_test_part(1, "protected-etag")
        };
        let legacy = ObjectPartInfo {
            encrypted_etag: false,
            ..protected.clone()
        };
        for (parts, quorum, expected) in [
            (vec![protected.clone(), legacy.clone(), legacy.clone()], 2, false),
            (vec![legacy.clone(), protected.clone(), protected.clone()], 2, true),
            (vec![protected.clone(), protected.clone(), legacy.clone(), legacy.clone()], 3, false),
            (
                vec![
                    protected.clone(),
                    ObjectPartInfo {
                        etag: "other-generation".to_owned(),
                        ..protected.clone()
                    },
                    legacy.clone(),
                ],
                2,
                false,
            ),
            (
                vec![
                    protected.clone(),
                    ObjectPartInfo {
                        error: Some("read failed".to_owned()),
                        ..protected.clone()
                    },
                    legacy,
                ],
                2,
                false,
            ),
        ] {
            let mut responses = parts.into_iter().map(|part| Some(vec![part])).collect::<Vec<_>>();
            let part = resolve_read_part_from_responses("bucket", "upload/part.1.meta", 1, 0, 1, &mut responses, quorum)
                .expect("matching metadata remains readable across producer versions");
            assert_eq!(part.etag, protected.etag);
            assert_eq!(part.encrypted_etag, expected);
        }
    }

    #[test]
    fn resolve_read_part_propagates_content_digest_across_mixed_versions_and_rejects_conflicts() {
        let base = read_part_test_part(1, "etag");
        let digest_a = "a".repeat(32);
        let digest_b = "b".repeat(32);
        let updated = ObjectPartInfo {
            content_digest: Some(digest_a.clone()),
            ..base.clone()
        };
        let mut responses = vec![
            Some(vec![updated.clone()]),
            Some(vec![base.clone()]),
            Some(vec![base.clone()]),
            Some(vec![updated.clone()]),
        ];
        let part = resolve_read_part_from_responses("bucket", "upload/part.1.meta", 1, 0, 1, &mut responses, 2)
            .expect("2 upgraded + 2 pre-upgrade peers must remain readable");
        assert_eq!(part.content_digest.as_deref(), Some(digest_a.as_str()));

        // One stale conflicting digest must not veto the agreeing majority.
        let stale = ObjectPartInfo {
            content_digest: Some(digest_b.clone()),
            ..base.clone()
        };
        let mut responses = vec![
            Some(vec![updated.clone()]),
            Some(vec![base.clone()]),
            Some(vec![updated.clone()]),
            Some(vec![stale]),
        ];
        let part = resolve_read_part_from_responses("bucket", "upload/part.1.meta", 1, 0, 1, &mut responses, 2)
            .expect("a strict majority of reported digests must win over one stale peer");
        assert_eq!(part.content_digest.as_deref(), Some(digest_a.as_str()));

        // A single explicit empty marker below quorum must not disable
        // verification for every reader.
        let mut responses = vec![
            Some(vec![ObjectPartInfo {
                content_digest: Some(String::new()),
                ..base.clone()
            }]),
            Some(vec![base.clone()]),
            Some(vec![base.clone()]),
        ];
        let part = resolve_read_part_from_responses("bucket", "upload/part.1.meta", 1, 0, 1, &mut responses, 2)
            .expect("a lone empty marker must not make the part unreadable");
        assert_eq!(part.content_digest, None);

        // An empty marker reported by a quorum is an explicit agreement to
        // skip local digest verification.
        let mut responses = vec![
            Some(vec![ObjectPartInfo {
                content_digest: Some(String::new()),
                ..base.clone()
            }]),
            Some(vec![ObjectPartInfo {
                content_digest: Some(String::new()),
                ..base.clone()
            }]),
            Some(vec![base]),
        ];
        let part = resolve_read_part_from_responses("bucket", "upload/part.1.meta", 1, 0, 1, &mut responses, 2)
            .expect("a quorum-agreed empty marker stays readable");
        assert_eq!(part.content_digest.as_deref(), Some(""));

        // A 2 vs 2 digest split has no strict-majority quorum winner and must
        // fail closed.
        let conflicting = ObjectPartInfo {
            content_digest: Some(digest_b),
            ..updated.clone()
        };
        let mut responses = vec![
            Some(vec![updated.clone()]),
            Some(vec![conflicting.clone()]),
            Some(vec![updated]),
            Some(vec![conflicting]),
        ];
        let err = resolve_read_part_from_responses("bucket", "upload/part.1.meta", 1, 0, 1, &mut responses, 2)
            .expect_err("a 2 vs 2 digest split must fail closed");
        assert_eq!(err, DiskError::ErasureReadQuorum);
    }

    #[test]
    fn resolve_read_part_elects_strict_majority_content_digest_in_slow_path() {
        let digest_a = "a".repeat(32);
        let digest_b = "b".repeat(32);
        let majority = ObjectPartInfo {
            content_digest: Some(digest_a.clone()),
            ..read_part_test_part(1, "etag-a")
        };
        let stale = ObjectPartInfo {
            content_digest: Some(digest_b.clone()),
            ..read_part_test_part(1, "etag-a")
        };
        let outsider = ObjectPartInfo {
            content_digest: Some(digest_b),
            ..read_part_test_part(1, "etag-b")
        };
        // The first present response belongs to a minority base identity, so
        // the fast path declines and the slow path groups candidates before
        // electing the digest among the winning identity's voters.
        let mut responses = vec![
            Some(vec![outsider]),
            Some(vec![majority.clone()]),
            Some(vec![stale]),
            Some(vec![majority]),
        ];
        let part = resolve_read_part_from_responses("bucket", "upload/part.1.meta", 1, 0, 1, &mut responses, 2)
            .expect("the winning identity's strict digest majority must be elected");
        assert_eq!(part.etag, "etag-a");
        assert_eq!(part.content_digest.as_deref(), Some(digest_a.as_str()));
    }

    #[test]
    fn resolve_read_part_diagnostic_branch_keeps_read_quorum_error() {
        temp_env::with_var("RUSTFS_ISSUE3031_DIAG_ENABLE", Some("true"), || {
            let mut responses = vec![
                Some(Vec::new()),
                None,
                Some(vec![read_part_test_error(1, "permission denied")]),
            ];

            let err = resolve_read_part_from_responses("bucket", "upload/part.1.meta", 1, 0, 1, &mut responses, 2)
                .expect_err("diagnostic logging must not change the read-quorum result");

            assert_eq!(err, DiskError::ErasureReadQuorum);
        });
    }

    #[test]
    fn resolve_read_part_rejects_split_ties_and_missing_majority_in_slow_path() {
        let part_a = read_part_test_part(1, "etag-a");
        let part_b = read_part_test_part(1, "etag-b");
        let missing = read_part_test_error(1, "file not found");

        // 2 vs 2 split tie between two distinct part generations must fail closed.
        let mut present_tie = vec![
            Some(vec![part_a.clone()]),
            Some(vec![part_b.clone()]),
            Some(vec![part_a.clone()]),
            Some(vec![part_b]),
        ];
        let err = resolve_read_part_from_responses("bucket", "upload/part.1.meta", 1, 0, 1, &mut present_tie, 2)
            .expect_err("2 vs 2 present tie must fail closed with ErasureReadQuorum");
        assert_eq!(err, DiskError::ErasureReadQuorum);

        // 2 vs 2 split tie between present and confirmed missing must fail closed.
        let mut present_missing_tie = vec![
            Some(vec![part_a.clone()]),
            Some(vec![part_a.clone()]),
            Some(vec![missing.clone()]),
            Some(vec![missing.clone()]),
        ];
        let err = resolve_read_part_from_responses("bucket", "upload/part.1.meta", 1, 0, 1, &mut present_missing_tie, 2)
            .expect_err("2 vs 2 present/missing tie must fail closed with ErasureReadQuorum");
        assert_eq!(err, DiskError::ErasureReadQuorum);

        // When missing_count > max_present and both meet read_quorum, fail closed instead of returning present part.
        let mut missing_beats_present = vec![
            Some(vec![part_a.clone()]),
            Some(vec![part_a]),
            Some(vec![missing.clone()]),
            Some(vec![missing.clone()]),
            Some(vec![missing]),
        ];
        let err = resolve_read_part_from_responses("bucket", "upload/part.1.meta", 1, 0, 1, &mut missing_beats_present, 2)
            .expect_err("missing_count > max_present with competing present quorum must fail closed");
        assert_eq!(err, DiskError::ErasureReadQuorum);
    }

    // Runs under a Tokio runtime like the sibling reservation tests:
    // shard_read_costs_for_disks consults process-global topology state
    // (local_endpoint_hosts_for_shard_costs), whose fast-lock manager lazily
    // spawns a background cleanup task on first access. As a plain sync #[test]
    // this panicked with a TryCurrentError whenever it was the first test in a
    // process to touch that global (e.g. under nextest's per-test isolation),
    // making it order-dependent flaky in CI.
    #[tokio::test]
    async fn shard_read_costs_for_empty_disk_set_are_empty() {
        assert!(shard_read_costs_for_disks(&[]).is_empty());
    }

    #[test]
    fn shard_read_cost_for_endpoint_and_missing_disk_cover_all_cost_classes() {
        let same_node_hosts = vec!["node-a:9000".to_string()];

        assert_eq!(shard_read_cost_for_disk(None, &same_node_hosts), ShardReadCost::Unknown);
        assert_eq!(shard_read_cost_for_endpoint(true, "", &same_node_hosts), ShardReadCost::Local);
        assert_eq!(
            shard_read_cost_for_endpoint(false, "node-a:9000", &same_node_hosts),
            ShardReadCost::SameNode
        );
        assert_eq!(
            shard_read_cost_for_endpoint(false, "node-b:9000", &same_node_hosts),
            ShardReadCost::Remote
        );
        assert!(local_endpoint_hosts_for_shard_costs().is_empty());
    }

    #[test]
    fn bitrot_reader_setup_requires_an_open_error_for_repair() {
        let mut setup = BitrotReaderSetup::new(4);
        setup.apply_reader_result(0, Ok(None));
        setup.apply_reader_result(1, Err(DiskError::DiskOngoingReq));
        assert_eq!(setup.completed_failed_shards(), 2);
        assert_eq!(setup.available_shards(), 0);
        assert!(!setup.shard_open_failed);
        setup.apply_reader_result(2, Err(DiskError::FileNotFound));
        assert!(setup.shard_open_failed);
        setup.apply_reader_result(3, Ok(None));
        assert!(setup.shard_open_failed);
        assert_eq!(setup.completed_failed_shards(), 4);
    }

    #[test]
    #[serial_test::serial]
    fn bitrot_reader_setup_tracks_strategy_counters_and_deferred_readers() {
        temp_env::with_var(ENV_RUSTFS_GET_DATA_BLOCKS_FIRST_READER_SETUP, None::<&str>, || {
            assert!(matches!(
                get_bitrot_reader_setup_strategy(BitrotReaderSetupMode::ReadQuorum, false),
                BitrotReaderSetupStrategy::DataBlocksFirst
            ));
        });
        temp_env::with_var(ENV_RUSTFS_GET_DATA_BLOCKS_FIRST_READER_SETUP, Some("false"), || {
            assert!(matches!(
                get_bitrot_reader_setup_strategy(BitrotReaderSetupMode::ReadQuorum, false),
                BitrotReaderSetupStrategy::AllShards
            ));
        });
        temp_env::with_var(ENV_RUSTFS_GET_DATA_BLOCKS_FIRST_READER_SETUP, Some("true"), || {
            assert!(matches!(
                get_bitrot_reader_setup_strategy(BitrotReaderSetupMode::ReadQuorum, false),
                BitrotReaderSetupStrategy::DataBlocksFirst
            ));
        });
        temp_env::with_var(ENV_RUSTFS_GET_CODEC_STREAMING_DATA_BLOCKS_FIRST_READER_SETUP, Some("true"), || {
            assert!(matches!(
                get_bitrot_reader_setup_strategy(BitrotReaderSetupMode::VerifyReconstruction, false),
                BitrotReaderSetupStrategy::DataBlocksFirst
            ));
        });
        assert_eq!(BitrotReaderSetupMode::ReadQuorum.as_str(), "read_quorum");
        assert_eq!(BitrotReaderSetupMode::VerifyReconstruction.as_str(), "verify_reconstruction");
        assert_eq!(BitrotReaderSetupStrategy::AllShards.as_str(), "all_shards");
        assert_eq!(BitrotReaderSetupStrategy::DataBlocksFirst.as_str(), "data_blocks_first");
        assert_eq!(BitrotReaderSetupStrategy::DataBlocksOnly.as_str(), "data_blocks_only");

        let mut setup = BitrotReaderSetup::new(4);
        assert_eq!(setup.scheduled_shards(), 0);
        assert!(setup.mark_scheduled(0));
        assert!(!setup.mark_scheduled(0));
        assert_eq!(setup.scheduled_shards(), 1);
        assert_eq!(setup.pending_scheduled_shards(), 1);
        assert_eq!(setup.available_shards(), 0);
        assert_eq!(setup.completed_failed_shards(), 0);
        assert_eq!(setup.reconstruction_verification_target(3, 2), 3);
        assert!(!setup.has_setup_quorum(3, 2, BitrotReaderSetupMode::ReadQuorum));
        assert!(!setup.data_shards_attempted(3));
        assert_eq!(setup.scheduling_target(3, 2, BitrotReaderSetupMode::VerifyReconstruction), 3);

        setup.apply_reader_result(0, Ok(Some(test_object_bitrot_reader())));
        setup.apply_reader_result(1, Ok(None));
        setup.apply_reader_result(2, Err(DiskError::FileCorrupt));

        assert_eq!(setup.attempted_shards(), 3);
        assert_eq!(setup.pending_scheduled_shards(), 0);
        assert_eq!(setup.available_shards(), 1);
        assert_eq!(setup.available_data_shards(3), 1);
        assert_eq!(setup.completed_failed_shards(), 2);
        assert!(setup.data_shards_attempted(3));
        assert_eq!(setup.reconstruction_verification_target(3, 2), 3);
        assert_eq!(setup.setup_target(3, 2, BitrotReaderSetupMode::VerifyReconstruction), 3);
        assert_eq!(setup.scheduling_target(3, 2, BitrotReaderSetupMode::VerifyReconstruction), 3);

        let mut verification_setup = BitrotReaderSetup::new(4);
        verification_setup.apply_reader_result(0, Ok(Some(test_object_bitrot_reader())));
        verification_setup.apply_reader_result(1, Ok(Some(test_object_bitrot_reader())));
        verification_setup.apply_reader_result(2, Err(DiskError::FileCorrupt));
        verification_setup.apply_reader_result(3, Ok(Some(test_object_bitrot_reader())));
        assert_eq!(verification_setup.reconstruction_verification_target(3, 2), 4);
        assert_eq!(verification_setup.setup_target(3, 2, BitrotReaderSetupMode::VerifyReconstruction), 4);
        assert!(verification_setup.has_setup_quorum(3, 2, BitrotReaderSetupMode::ReadQuorum));

        let (deferred_reader, stripe_handle) = test_deferred_object_bitrot_reader();
        setup.retain_deferred_reader(3, deferred_reader, stripe_handle);
        assert_eq!(setup.deferred_shards(), 1);
        assert!(setup.readers[3].is_some());
        assert!(setup.errors[3].is_none());
    }

    #[tokio::test]
    async fn write_unique_file_info_reverts_metadata_when_write_quorum_fails() {
        let bucket = "write-unique-bucket";
        let object = "object";
        let (_dir, disk) = read_multiple_test_disk(bucket, &[]).await;
        let mut fi = metadata_test_fileinfo(object);
        fi.mod_time = Some(OffsetDateTime::now_utc());
        let files = vec![fi.clone(), fi];

        let result = SetDisks::write_unique_file_info(&[Some(disk.clone()), None], bucket, bucket, object, &files, 2).await;

        assert!(result.is_err(), "missing disk must prevent the requested write quorum");
        assert!(
            matches!(
                disk.read_all(bucket, &path_join_buf(&[object, STORAGE_FORMAT_FILE])).await,
                Err(DiskError::FileNotFound)
            ),
            "successful metadata write must be reverted when quorum is not reached"
        );
    }

    #[tokio::test]
    async fn write_unique_file_info_rollback_preserves_existing_reconciled_version() {
        let bucket = "write-unique-existing";
        let object = "object";
        let (_dir, disk) = read_multiple_test_disk(bucket, &[]).await;
        let mut original = metadata_test_fileinfo(object);
        original.version_id = Some(Uuid::from_u128(1));
        original.data_dir = Some(Uuid::from_u128(3));
        original.mod_time = Some(OffsetDateTime::now_utc());
        original.transition_status = rustfs_filemeta::TRANSITION_COMPLETE.to_string();
        original.transition_tier = "WARM".to_string();
        original.transitioned_objname = "remote-original".to_string();
        original.transition_version_state = rustfs_filemeta::TransitionVersionState::KnownDisabled;
        rustfs_utils::http::insert_str(
            &mut original.metadata,
            rustfs_utils::http::SUFFIX_TRANSITION_TIER_DESTINATION_ID,
            "ab".repeat(32),
        );
        disk.write_metadata(bucket, bucket, object, original.clone())
            .await
            .expect("existing reconciled source");
        let raw = disk
            .read_all(bucket, &format!("{object}/{STORAGE_FORMAT_FILE}"))
            .await
            .expect("original metadata");
        let before = FileMeta::load(&raw).unwrap().find_version(original.version_id).unwrap().1;
        let mut added = original.clone();
        added.version_id = Some(Uuid::from_u128(2));
        let result =
            SetDisks::write_unique_file_info(&[Some(disk.clone()), None], bucket, bucket, object, &[added.clone(), added], 2)
                .await;
        assert!(result.is_err());
        let raw = disk
            .read_all(bucket, &format!("{object}/{STORAGE_FORMAT_FILE}"))
            .await
            .expect("preserved xl.meta");
        let after = FileMeta::load(&raw).expect("preserved metadata");
        assert_eq!(
            after
                .find_version(original.version_id)
                .expect("original source survives rollback")
                .1,
            before
        );
        assert!(after.find_version(Some(Uuid::from_u128(2))).is_err());
    }

    #[tokio::test]
    async fn update_object_meta_handles_empty_metadata_and_missing_quorum() {
        let set = io_primitives_test_set(vec![None, None], 1).await;
        let mut empty = metadata_test_fileinfo("object");
        empty.metadata.clear();

        set.update_object_meta("bucket", "object", &empty, &[None, None])
            .await
            .expect("empty metadata update without replacement should be a no-op");

        let mut with_metadata = metadata_test_fileinfo("object");
        with_metadata
            .metadata
            .insert("x-amz-meta-test".to_string(), "value".to_string());
        let result = set
            .update_object_meta("bucket", "object", &with_metadata, &[None, None])
            .await;

        assert!(result.is_err(), "missing disks must prevent metadata write quorum");
    }

    #[tokio::test]
    async fn tier_overwrite_cleanup_rejects_unreadable_disk_despite_metadata_quorum() {
        let bucket = "tier-unreadable-disk";
        let object = "object";
        let mut dirs = Vec::new();
        let mut disks = Vec::new();
        let mut fi = metadata_test_fileinfo(object);
        fi.mod_time = Some(OffsetDateTime::now_utc());
        for index in 1..=3 {
            let (dir, disk) = read_multiple_test_disk(bucket, &[]).await;
            fi.erasure.index = index;
            disk.write_metadata(bucket, bucket, object, fi.clone())
                .await
                .expect("seed metadata quorum");
            dirs.push(dir);
            disks.push(Some(disk));
        }
        disks.push(None);
        let set = io_primitives_test_set(disks, 2).await;
        assert!(
            set.load_file_info_versions_exact(bucket, object).await.is_err(),
            "exact reads must preserve release's unreadable-replica fence"
        );
        assert!(
            set.load_file_info_versions_for_tier_cleanup(bucket, object).await.is_err(),
            "unreadable replica may still reference the old remote object"
        );
    }

    #[tokio::test]
    async fn tier_overwrite_cleanup_rejects_minority_metadata_in_an_absent_set() {
        let bucket = "tier-minority-metadata";
        let object = "object";
        let mut dirs = Vec::new();
        let mut disks = Vec::new();
        for index in 1..=4 {
            let (dir, disk) = read_multiple_test_disk(bucket, &[]).await;
            if index == 1 {
                let mut fi = metadata_test_fileinfo(object);
                fi.mod_time = Some(OffsetDateTime::now_utc());
                disk.write_metadata(bucket, bucket, object, fi)
                    .await
                    .expect("seed minority metadata");
            }
            dirs.push(dir);
            disks.push(Some(disk));
        }
        let set = io_primitives_test_set(disks, 2).await;
        assert!(
            set.load_file_info_versions_exact(bucket, object).await.is_err(),
            "exact reads must preserve release's minority-ownership fence"
        );
        assert!(
            set.load_file_info_versions_for_tier_cleanup(bucket, object).await.is_err(),
            "absence on a majority cannot prove this physical set has no remote reference"
        );
    }

    #[tokio::test]
    async fn load_file_info_versions_exact_returns_versions_from_read_quorum() {
        let bucket = "exact-versions-bucket";
        let object = "exact-object";
        let (_dir, disk) = read_multiple_test_disk(bucket, &[]).await;
        let mut fi = metadata_test_fileinfo(object);
        fi.version_id = Some(Uuid::new_v4());
        fi.mod_time = Some(OffsetDateTime::now_utc());
        disk.write_metadata(bucket, bucket, object, fi.clone())
            .await
            .expect("metadata should be written");
        let set = io_primitives_test_set(vec![Some(disk)], 0).await;

        let versions = set
            .load_file_info_versions_exact(bucket, object)
            .await
            .expect("exact version load should succeed")
            .expect("exact version load should find metadata");

        assert_eq!(versions.versions.len(), 1);
        assert_eq!(versions.versions[0].version_id, fi.version_id);
        assert_eq!(versions.versions[0].name, object);
    }

    #[tokio::test]
    async fn load_file_info_versions_exact_encodes_directory_key_but_returns_logical_name() {
        let bucket = "exact-directory-versions-bucket";
        let object = "prefix/directory/";
        let disk_object = rustfs_utils::path::encode_dir_object(object);
        let (_dir, disk) = read_multiple_test_disk(bucket, &[]).await;
        let mut fi = metadata_test_fileinfo(object);
        fi.version_id = Some(Uuid::new_v4());
        fi.mod_time = Some(OffsetDateTime::now_utc());
        disk.write_metadata(bucket, bucket, disk_object.as_str(), fi.clone())
            .await
            .expect("directory metadata should be written under the encoded key");
        let set = io_primitives_test_set(vec![Some(disk)], 0).await;

        let versions = set
            .load_file_info_versions_exact(bucket, object)
            .await
            .expect("exact directory version load should succeed")
            .expect("exact directory version load should find metadata");

        assert_eq!(versions.name, object);
        assert_eq!(versions.versions.len(), 1);
        assert_eq!(versions.versions[0].name, object);
        assert_eq!(versions.versions[0].version_id, fi.version_id);
    }

    #[tokio::test]
    async fn load_file_info_versions_exact_rejects_transitioned_duplicate_parts() {
        let bucket = "exact-versions-bucket";
        let object = "poisoned-transitioned-object";
        let (_dir, disk) = read_multiple_test_disk(bucket, &[]).await;
        let mut file_info = metadata_test_fileinfo(object);
        file_info.version_id = Some(Uuid::new_v4());
        file_info.mod_time = Some(OffsetDateTime::now_utc());
        file_info.transition_status = TRANSITION_COMPLETE.to_string();
        file_info.transitioned_objname = "remote/object".to_string();
        file_info.transition_tier = "WARM".to_string();
        file_info.parts.push(file_info.parts[0].clone());
        write_raw_file_info_unchecked(&disk, bucket, object, file_info).await;
        let set = io_primitives_test_set(vec![Some(disk)], 0).await;

        let err = set
            .load_file_info_versions_exact(bucket, object)
            .await
            .expect_err("exact loader must reject metadata that would poison decommission");

        assert!(err.to_string().contains("validation failed"), "unexpected error: {err}");
    }

    #[tokio::test]
    async fn load_file_info_versions_exact_rejects_default_like_delete_marker() {
        let bucket = "exact-versions-bucket";
        let object = "forged-delete-marker";
        let (_dir, disk) = read_multiple_test_disk(bucket, &[]).await;
        let forged_version = rustfs_filemeta::FileMetaVersion {
            version_type: rustfs_filemeta::VersionType::Delete,
            delete_marker: Some(rustfs_filemeta::MetaDeleteMarker {
                version_id: Some(Uuid::new_v4()),
                mod_time: None,
                ..Default::default()
            }),
            write_version: 1,
            ..Default::default()
        };
        let mut forged_meta = FileMeta::new();
        forged_meta
            .versions
            .push(FileMetaShallowVersion::try_from(forged_version).expect("forged marker body should encode"));
        write_raw_file_meta_unchecked(&disk, bucket, object, forged_meta).await;
        let set = io_primitives_test_set(vec![Some(disk)], 0).await;

        let err = set
            .load_file_info_versions_exact(bucket, object)
            .await
            .expect_err("default-like delete marker must be rejected at the exact loader boundary");

        assert!(err.to_string().contains("exact object versions decode failed"), "unexpected error: {err}");
    }

    #[tokio::test]
    #[serial_test::serial(capacity_dirty_scope)]
    async fn commit_rename_data_dir_reclaims_old_data_dir_and_reports_receipt() {
        use rustfs_object_capacity::capacity_scope::drain_global_dirty_scopes;

        let bucket = "commit-rename-bucket";
        let object = "commit-rename-sparse-object";
        let old_data_dir = "11111111-1111-1111-1111-111111111111";
        let committed_data_dir = "22222222-2222-2222-2222-222222222222";
        let path = format!("{object}/{old_data_dir}/part.1");
        let (_dir1, disk1) = read_multiple_test_disk(bucket, &[(&path, b"one".as_slice())]).await;
        let (_dir2, disk2) = read_multiple_test_disk(bucket, &[(&path, b"two".as_slice())]).await;
        let disks = [Some(disk1.clone()), None, Some(disk2.clone())];
        let set = io_primitives_test_set(disks.to_vec(), 1).await;
        let expected = capacity_scope_from_disks(&disks).disks.into_iter().collect::<HashSet<_>>();
        let _ = drain_global_dirty_scopes();

        let cleanup = set
            .commit_rename_data_dir_and_mark_capacity(&disks, bucket, object, old_data_dir, committed_data_dir, 2)
            .await;
        assert_eq!(cleanup.attempted, 2);
        assert_eq!(cleanup.reclaimed, 2);
        assert!(!cleanup.has_residue());

        assert!(matches!(disk1.read_all(bucket, &path).await, Err(DiskError::FileNotFound)));
        assert!(matches!(disk2.read_all(bucket, &path).await, Err(DiskError::FileNotFound)));
        let marked = drain_global_dirty_scopes().into_iter().collect::<HashSet<_>>();
        assert!(
            expected.is_subset(&marked),
            "old-data cleanup must mark capacity before callers can await residue reporting"
        );

        {
            let _fault = cleanup_fault_injection::fail_cleanup_on(object, &[2]);
            let residue = set
                .commit_rename_data_dir(&disks, bucket, object, old_data_dir, committed_data_dir, 2)
                .await;
            assert_eq!(residue.attempted, 2);
            assert_eq!(residue.reclaimed, 1);
            assert_eq!(residue.unreclaimed_disks, vec![2]);
            assert!(residue.below_quorum);
        }

        let missing = set
            .commit_rename_data_dir(&[None, None], bucket, object, old_data_dir, committed_data_dir, 1)
            .await;
        assert_eq!(missing.attempted, 0);
        assert_eq!(missing.reclaimed, 0);
        assert!(!missing.has_residue(), "missing disk slots must not be counted as cleanup residue");
        assert!(missing.below_quorum, "missing disk slots should remain visible in the quorum lens");
    }

    #[tokio::test]
    async fn delete_prefix_succeeds_when_present_disks_reach_quorum() {
        let bucket = "delete-prefix-bucket";
        let (_dir1, disk1) = read_multiple_test_disk(bucket, &[("prefix/object.txt", b"one".as_slice())]).await;
        let (_dir2, disk2) = read_multiple_test_disk(bucket, &[("prefix/object.txt", b"two".as_slice())]).await;
        let (_dir3, disk3) = read_multiple_test_disk(bucket, &[("prefix/object.txt", b"three".as_slice())]).await;
        let set = io_primitives_test_set(vec![Some(disk1.clone()), Some(disk2.clone()), Some(disk3.clone()), None], 2).await;

        set.delete_prefix(bucket, "prefix")
            .await
            .expect("three successful disks should meet a four-disk write quorum");

        for disk in [disk1, disk2, disk3] {
            assert!(matches!(disk.read_all(bucket, "prefix/object.txt").await, Err(DiskError::FileNotFound)));
        }
    }

    #[tokio::test]
    async fn delete_prefix_counts_confirmed_absence_toward_quorum() {
        let bucket = "delete-prefix-confirmed-absence";
        let (_dir1, disk1) = read_multiple_test_disk(bucket, &[("prefix/object.txt", b"one".as_slice())]).await;
        let (_dir2, disk2) = read_multiple_test_disk(bucket, &[("prefix/object.txt", b"two".as_slice())]).await;
        let (_dir3, disk3) = read_multiple_test_disk(bucket, &[]).await;
        let (_dir4, disk4) = read_multiple_test_disk(bucket, &[]).await;
        disk3
            .delete_volume(bucket, true)
            .await
            .expect("third disk bucket should be absent");
        disk4
            .delete_volume(bucket, true)
            .await
            .expect("fourth disk bucket should be absent");
        let set = io_primitives_test_set(vec![Some(disk1.clone()), Some(disk2.clone()), Some(disk3), Some(disk4)], 2).await;

        set.delete_prefix(bucket, "prefix")
            .await
            .expect("successful deletes and confirmed absence should jointly meet quorum");

        for disk in [disk1, disk2] {
            assert!(matches!(disk.read_all(bucket, "prefix/object.txt").await, Err(DiskError::FileNotFound)));
        }
    }

    #[test]
    fn delete_prefix_result_reduction_preserves_existing_volume_evidence() {
        assert_eq!(
            SetDisks::reduce_delete_prefix_results(
                vec![
                    Err(DiskError::FileNotFound),
                    Err(DiskError::FileNotFound),
                    Err(DiskError::FileNotFound),
                    Err(DiskError::DiskNotFound),
                ],
                3,
            ),
            Ok(())
        );
        assert_eq!(
            SetDisks::reduce_delete_prefix_results(
                vec![
                    Err(DiskError::FileNotFound),
                    Err(DiskError::VolumeNotFound),
                    Err(DiskError::VolumeNotFound),
                    Err(DiskError::VolumeNotFound),
                ],
                3,
            ),
            Ok(())
        );
        assert_eq!(
            SetDisks::reduce_delete_prefix_results(
                vec![
                    Ok(()),
                    Err(DiskError::VolumeNotFound),
                    Err(DiskError::VolumeNotFound),
                    Err(DiskError::VolumeNotFound),
                ],
                3,
            ),
            Ok(())
        );
        assert_eq!(
            SetDisks::reduce_delete_prefix_results(
                vec![
                    Err(DiskError::VolumeNotFound),
                    Err(DiskError::VolumeNotFound),
                    Err(DiskError::VolumeNotFound),
                    Err(DiskError::VolumeNotFound),
                ],
                3,
            ),
            Err(DiskError::VolumeNotFound)
        );
        assert_eq!(
            SetDisks::reduce_delete_prefix_results(
                vec![Ok(()), Ok(()), Err(DiskError::DiskNotFound), Err(DiskError::DiskNotFound)],
                3,
            ),
            Err(DiskError::ErasureWriteQuorum)
        );
        assert_eq!(
            SetDisks::reduce_delete_prefix_results(
                vec![
                    Ok(()),
                    Err(DiskError::FileAccessDenied),
                    Err(DiskError::FileAccessDenied),
                    Err(DiskError::FileAccessDenied),
                ],
                3,
            ),
            Err(DiskError::FileAccessDenied)
        );
    }

    #[tokio::test]
    async fn delete_prefix_fails_at_quorum_minus_one() {
        let bucket = "delete-prefix-quorum-minus-one";
        let (_dir1, disk1) = read_multiple_test_disk(bucket, &[("prefix/object.txt", b"one".as_slice())]).await;
        let (_dir2, disk2) = read_multiple_test_disk(bucket, &[("prefix/object.txt", b"two".as_slice())]).await;
        let set = io_primitives_test_set(vec![Some(disk1.clone()), Some(disk2.clone()), None, None], 2).await;

        let err = set
            .delete_prefix(bucket, "prefix")
            .await
            .expect_err("two successful disks must not meet a four-disk write quorum");

        assert_eq!(err, DiskError::ErasureWriteQuorum);
        for disk in [disk1, disk2] {
            assert!(matches!(disk.read_all(bucket, "prefix/object.txt").await, Err(DiskError::FileNotFound)));
        }
    }

    #[tokio::test]
    async fn delete_prefix_fails_when_all_disk_slots_are_missing() {
        let set = io_primitives_test_set(vec![None, None, None, None], 2).await;

        let err = set
            .delete_prefix("delete-prefix-offline", "prefix")
            .await
            .expect_err("an entirely offline set must not report a successful deletion");

        assert_eq!(err, DiskError::ErasureWriteQuorum);
    }

    #[tokio::test]
    async fn delete_if_dangling_respects_recent_write_grace_without_deleting_metadata() {
        let bucket = "dangling-grace-bucket";
        let object = "object";
        let (_dir, disk) = read_multiple_test_disk(bucket, &[]).await;
        let set = io_primitives_test_set(vec![Some(disk.clone()), None, None], 1).await;
        let mut fi = FileInfo::new(object, 2, 1);
        fi.volume = bucket.to_string();
        fi.name = object.to_string();
        fi.size = 1;
        fi.erasure.index = 1;
        fi.metadata.insert("etag".to_string(), "etag-1".to_string());
        fi.add_object_part(1, "part-etag-1".to_string(), 1, None, 1, None, None);
        fi.mod_time = Some(OffsetDateTime::now_utc());
        disk.write_metadata(bucket, bucket, object, fi.clone())
            .await
            .expect("metadata should be written before dangling check");

        let err = set
            .delete_if_dangling(
                bucket,
                object,
                &[fi, FileInfo::default(), FileInfo::default()],
                &[None, Some(DiskError::FileNotFound), Some(DiskError::FileNotFound)],
                &HashMap::new(),
                ObjectOptions::default(),
            )
            .await
            .expect_err("recent dangling metadata must stay protected by grace");

        let message = err.to_string();
        assert!(
            message.contains(HEAL_DANGLING_DELETE_GRACE_MESSAGE),
            "grace-protected dangling cleanup must explain the deferred delete: {message}"
        );
        assert!(
            message.contains("retry_after_secs="),
            "grace-protected dangling cleanup must include retry timing: {message}"
        );
        disk.read_all(bucket, &path_join_buf(&[object, STORAGE_FORMAT_FILE]))
            .await
            .expect("metadata should remain during dangling grace");
    }

    #[tokio::test]
    async fn delete_if_dangling_returns_stale_metadata_when_all_slots_are_already_absent() {
        let bucket = "dangling-delete-bucket";
        let object = "object";
        let set = io_primitives_test_set(vec![None, None, None], 1).await;
        let mut fi = metadata_test_fileinfo(object);
        fi.mod_time = Some(OffsetDateTime::now_utc() - time::Duration::hours(2));

        let deleted = set
            .delete_if_dangling(
                bucket,
                object,
                &[fi.clone(), FileInfo::default(), FileInfo::default()],
                &[
                    Some(DiskError::FileNotFound),
                    Some(DiskError::FileNotFound),
                    Some(DiskError::FileNotFound),
                ],
                &HashMap::new(),
                ObjectOptions::default(),
            )
            .await
            .expect("stale dangling metadata should pass when every delete target was already absent");

        assert_eq!(deleted.name, object);
        assert_eq!(deleted.mod_time, fi.mod_time);
    }

    #[tokio::test]
    async fn delete_if_dangling_cleans_when_only_part_results_prove_invalid_metadata_is_dangling() {
        let bucket = "dangling-invalid-meta-bucket";
        let object = "object";
        let set = io_primitives_test_set(vec![None, None, None, None], 1).await;
        let cached_generation = set
            .get_object_metadata_cache_generation(bucket, object)
            .expect("local cache generation should be enabled");
        let mut data_errs_by_part = HashMap::new();
        data_errs_by_part.insert(
            1,
            vec![
                CHECK_PART_FILE_NOT_FOUND,
                CHECK_PART_FILE_NOT_FOUND,
                CHECK_PART_FILE_NOT_FOUND,
                CHECK_PART_DISK_NOT_FOUND,
            ],
        );

        let deleted = set
            .delete_if_dangling(
                bucket,
                object,
                &[
                    FileInfo::default(),
                    FileInfo::default(),
                    FileInfo::default(),
                    FileInfo::default(),
                ],
                &[
                    Some(DiskError::FileNotFound),
                    Some(DiskError::FileNotFound),
                    Some(DiskError::FileNotFound),
                    Some(DiskError::DiskNotFound),
                ],
                &data_errs_by_part,
                ObjectOptions::default(),
            )
            .await
            .expect("invalid metadata should be cleanable when part results prove the object is dangling");

        assert!(!deleted.is_valid());
        assert!(
            !set.is_get_object_metadata_cache_generation_current(cached_generation),
            "dangling cleanup must retire locally cached metadata before deletion"
        );
    }

    #[tokio::test]
    async fn read_multiple_files_returns_quorum_data_and_fails_closed_for_partial_file() {
        let bucket = "read-multiple-bucket";
        let prefix = "prefix";
        let (_dir1, disk1) = read_multiple_test_disk(
            bucket,
            &[
                ("prefix/shared.txt", b"longer shared payload".as_slice()),
                ("prefix/partial.txt", b"only one disk".as_slice()),
            ],
        )
        .await;
        let (_dir2, disk2) = read_multiple_test_disk(bucket, &[("prefix/shared.txt", b"short".as_slice())]).await;
        let req = ReadMultipleReq {
            bucket: bucket.to_string(),
            prefix: prefix.to_string(),
            files: vec!["shared.txt".to_string(), "partial.txt".to_string()],
            max_size: 0,
            metadata_only: false,
            abort404: false,
            max_results: 0,
        };

        let responses = SetDisks::read_multiple_files(&[Some(disk1), Some(disk2)], req, 2).await;

        assert_eq!(responses.len(), 2);
        assert!(responses[0].exists);
        assert_eq!(responses[0].data, b"longer shared payload");
        assert!(!responses[1].exists);
        assert_eq!(responses[1].error, Error::ErasureReadQuorum.to_string());
    }

    #[tokio::test]
    async fn read_multiple_files_returns_read_quorum_error_when_no_disk_can_answer() {
        let req = ReadMultipleReq {
            bucket: "bucket".to_string(),
            prefix: "prefix".to_string(),
            files: vec!["missing.txt".to_string()],
            max_size: 0,
            metadata_only: false,
            abort404: false,
            max_results: 0,
        };

        let responses = SetDisks::read_multiple_files(&[None, None], req, 1).await;

        assert_eq!(responses.len(), 1);
        assert!(!responses[0].exists);
        assert_eq!(responses[0].error, Error::ErasureReadQuorum.to_string());
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn mrf_ingress_is_coalesced_independently_of_read_repair_reservations() {
        // Serial: owns the process-global MRF channel for this test binary
        // (same key as the other channel-owning tests above).
        let bucket = format!("mrf-intent-bucket-{}", Uuid::new_v4());
        let object = format!("object-{}", Uuid::new_v4());
        let mut receiver = rustfs_common::mrf_channel::init_mrf_channel().expect("first channel init in this binary");
        rustfs_common::mrf_channel::set_mrf_delivery_enabled(true);

        fn intent_submission<'a>(bucket: &'a str, object: &'a str) -> ReadRepairHealSubmission<'a> {
            ReadRepairHealSubmission {
                bucket,
                object,
                version_id: None,
                pool_index: 9,
                set_index: 9,
                part_number: Some(1),
                reason: "decode_error",
                mrf_intent: Some((rustfs_common::mrf_channel::MrfKind::DecodeFailure, None)),
            }
        }

        // An earlier metadata/missing-shard admission has no payload MRF intent.
        let mut metadata_submission = intent_submission(&bucket, &object);
        metadata_submission.mrf_intent = None;
        submit_read_repair_heal_with_submitter(metadata_submission, accepted_read_repair_submitter).await;
        assert!(receiver.try_recv().is_err());

        // Newly observed corruption must reach MRF despite that reservation.
        submit_read_repair_heal_with_submitter(intent_submission(&bucket, &object), accepted_read_repair_submitter).await;
        let first = receiver.try_recv().expect("first sighting must file exactly one MRF intent");
        assert_eq!(*first.bucket, bucket);
        assert_eq!(*first.object, object);

        // Second sighting within the dedup TTL is a duplicate: no request, no
        // second journal record.
        submit_read_repair_heal_with_submitter(intent_submission(&bucket, &object), accepted_read_repair_submitter).await;
        assert!(receiver.try_recv().is_err(), "duplicate sighting must not file another MRF intent");

        let retry_object = format!("retry-object-{}", Uuid::new_v4());
        rustfs_common::mrf_channel::set_mrf_delivery_enabled(false);
        submit_read_repair_heal_with_submitter(intent_submission(&bucket, &retry_object), accepted_read_repair_submitter).await;
        assert!(receiver.try_recv().is_err());
        rustfs_common::mrf_channel::set_mrf_delivery_enabled(true);
        submit_read_repair_heal_with_submitter(intent_submission(&bucket, &retry_object), accepted_read_repair_submitter).await;
        let retried = receiver
            .try_recv()
            .expect("a heal reservation cannot suppress a previously rejected MRF intent");
        assert_eq!(*retried.object, retry_object);
        rustfs_common::mrf_channel::release_mrf_intent(&first);
        rustfs_common::mrf_channel::release_mrf_intent(&retried);
        rustfs_common::mrf_channel::set_mrf_delivery_enabled(false);
    }

    #[tokio::test]
    async fn reserve_read_repair_heal_dedupes_by_object_version_and_set() {
        let object = format!("object-{}", Uuid::new_v4());
        let key = reserve_read_repair_heal("bucket", &object, Some("version-1"), 1, 2)
            .await
            .expect("first read-repair reservation should be accepted");

        assert_eq!(key.version_id.as_deref(), Some("version-1"));
        assert!(
            reserve_read_repair_heal("bucket", &object, Some("version-1"), 1, 2)
                .await
                .is_none()
        );

        release_read_repair_heal_reservation(&key).await;
        let retry_key = reserve_read_repair_heal("bucket", &object, Some("version-1"), 1, 2)
            .await
            .expect("released read-repair reservation should allow retry");
        release_read_repair_heal_reservation(&retry_key).await;
    }

    #[test]
    fn record_read_repair_dedup_counts_each_reason_separately() {
        let recorder = crate::test_metrics::CapturingRecorder::default();
        metrics::with_local_recorder(&recorder, || {
            record_read_repair_dedup("duplicate");
            record_read_repair_dedup("duplicate");
            record_read_repair_dedup("policy_drop");
        });

        assert_eq!(
            recorder.counter_value("rustfs_heal_read_repair_dedup_total", &[("reason", "duplicate")]),
            2
        );
        assert_eq!(
            recorder.counter_value("rustfs_heal_read_repair_dedup_total", &[("reason", "policy_drop")]),
            1
        );
    }

    #[tokio::test]
    async fn reserve_read_repair_heal_prunes_oldest_entry_at_capacity() {
        let bucket = format!("bucket-{}", Uuid::new_v4());
        let first_object = format!("object-{}", Uuid::new_v4());
        let first_key = reserve_read_repair_heal(&bucket, &first_object, None, 1, 1)
            .await
            .expect("first reservation should be accepted");

        let mut keys = vec![first_key.clone()];
        for index in 0..(READ_REPAIR_HEAL_DEDUP_MAX_ENTRIES + 8) {
            let object = format!("object-{index}-{}", Uuid::new_v4());
            if let Some(key) = reserve_read_repair_heal(&bucket, &object, None, 1, 1).await {
                keys.push(key);
            }
        }

        let replaced_first = reserve_read_repair_heal(&bucket, &first_object, None, 1, 1).await;
        for key in keys {
            release_read_repair_heal_reservation(&key).await;
        }
        if let Some(key) = replaced_first.as_ref() {
            release_read_repair_heal_reservation(key).await;
        }

        assert!(
            replaced_first.is_some(),
            "capacity pruning should evict the oldest read-repair reservation"
        );
    }

    #[tokio::test]
    // Serialized so this never overlaps the blackbox corrupt-shard test, which
    // owns the global heal channel receiver: without the serial key this test
    // could submit into a live-but-not-yet-drained channel and time out below.
    #[serial_test::serial]
    async fn submit_read_repair_heal_wrapper_releases_reservation_when_channel_unavailable() {
        // Serialized against the blackbox heal-channel owner, the channel is in
        // one of two deterministic states here: never initialized (the default
        // submitter fails with "Heal channel not initialized") or initialized
        // with its receiver already dropped (the send fails immediately). Either
        // way the wrapper must release the dedup reservation it recorded before
        // spawning — the fail-closed release path.
        let object = format!("object-{}", Uuid::new_v4());
        submit_read_repair_heal("bucket", &object, None, 4, 5, Some(7), "test").await;

        for _ in 0..20 {
            if let Some(key) = reserve_read_repair_heal("bucket", &object, None, 4, 5).await {
                release_read_repair_heal_reservation(&key).await;
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        panic!("unserviced heal channel must release the wrapper's read-repair dedup reservation");
    }

    #[tokio::test]
    async fn submit_read_repair_heal_releases_reservation_after_submitter_failure() {
        let object = format!("object-{}", Uuid::new_v4());
        submit_read_repair_heal_with_submitter(
            ReadRepairHealSubmission {
                bucket: "bucket",
                object: &object,
                version_id: None,
                pool_index: 1,
                set_index: 2,
                part_number: Some(1),
                reason: "test",
                mrf_intent: None,
            },
            failed_read_repair_submitter,
        )
        .await;

        for _ in 0..20 {
            if let Some(key) = reserve_read_repair_heal("bucket", &object, None, 1, 2).await {
                release_read_repair_heal_reservation(&key).await;
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        panic!("failed read-repair submission should release its dedup reservation");
    }

    #[tokio::test]
    async fn submit_read_repair_heal_releases_reservation_after_not_admitted_response() {
        let object = format!("object-{}", Uuid::new_v4());
        submit_read_repair_heal_with_submitter(
            ReadRepairHealSubmission {
                bucket: "bucket",
                object: &object,
                version_id: Some("version-1"),
                pool_index: 2,
                set_index: 3,
                part_number: Some(2),
                reason: "test",
                mrf_intent: None,
            },
            dropped_read_repair_submitter,
        )
        .await;

        for _ in 0..20 {
            if let Some(key) = reserve_read_repair_heal("bucket", &object, Some("version-1"), 2, 3).await {
                release_read_repair_heal_reservation(&key).await;
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        panic!("not-admitted read-repair submission should release its dedup reservation");
    }

    #[tokio::test]
    async fn submit_read_repair_heal_keeps_admitted_reservation_deduped() {
        let object = format!("object-{}", Uuid::new_v4());
        submit_read_repair_heal_with_submitter(
            ReadRepairHealSubmission {
                bucket: "bucket",
                object: &object,
                version_id: None,
                pool_index: 3,
                set_index: 4,
                part_number: None,
                reason: "test",
                mrf_intent: None,
            },
            accepted_read_repair_submitter,
        )
        .await;

        assert!(reserve_read_repair_heal("bucket", &object, None, 3, 4).await.is_none());
        let key = ReadRepairHealCacheKey::new("bucket", &object, None, 3, 4);
        release_read_repair_heal_reservation(&key).await;
    }

    #[tokio::test]
    async fn read_repair_reader_failure_requests_deep_scan_for_the_exact_version() {
        fn captured() -> &'static std::sync::Mutex<Option<rustfs_heal_contracts::heal_channel::HealChannelRequest>> {
            static REQUEST: OnceLock<std::sync::Mutex<Option<rustfs_heal_contracts::heal_channel::HealChannelRequest>>> =
                OnceLock::new();
            REQUEST.get_or_init(|| std::sync::Mutex::new(None))
        }
        fn capture(request: rustfs_heal_contracts::heal_channel::HealChannelRequest) -> ReadRepairAdmissionFuture {
            *captured().lock().expect("read-repair request capture must be available") = Some(request);
            Box::pin(async { ReadRepairAdmissionOutcome::Response(HealAdmissionResult::Accepted) })
        }

        for (reason, expected_scan) in [
            ("missing_shards", Some(rustfs_heal_contracts::heal_channel::HealScanMode::Deep)),
            ("decode_error", Some(rustfs_heal_contracts::heal_channel::HealScanMode::Deep)),
            ("metadata_read_error", None),
        ] {
            let object = format!("reader-failure-{}", Uuid::new_v4());
            let version = Uuid::new_v4().to_string();
            submit_read_repair_heal_with_submitter(
                ReadRepairHealSubmission {
                    bucket: "reader-failure",
                    object: &object,
                    version_id: Some(&version),
                    pool_index: 1,
                    set_index: 2,
                    part_number: Some(1),
                    reason,
                    mrf_intent: None,
                },
                capture,
            )
            .await;
            let request = tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    if let Some(request) = captured().lock().expect("captured request must be readable").take() {
                        break request;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("the actual asynchronous admission must be captured");
            assert_eq!(request.scan_mode, expected_scan, "reader damage needs payload verification");
            assert_eq!(request.source, HealRequestSource::ReadRepair);
            assert_eq!(request.bucket, "reader-failure");
            assert_eq!(request.object_prefix.as_deref(), Some(object.as_str()));
            assert_eq!(request.object_version_id.as_deref(), Some(version.as_str()));
            assert_eq!((request.pool_index, request.set_index), (Some(1), Some(2)));
            assert_eq!(request.recreate_missing, None, "storage evidence decides absence");
            let key = ReadRepairHealCacheKey::new("reader-failure", &object, Some(&version), 1, 2);
            release_read_repair_heal_reservation(&key).await;
        }
    }

    // ========================================================================
    // backlog#898 — groups A/C: pure old-data-dir cleanup classification.
    // ========================================================================
    use crate::disk::error_reduce::is_ignored_err;

    // A1: all deletes succeed => full reclaim, no residue, not below quorum.
    #[test]
    fn cleanup_receipt_all_deletes_succeed_marks_full_reclaim() {
        let errs = vec![None, None, None];
        let attempted = [true, true, true];
        let r = classify_old_data_dir_cleanup(&errs, attempted.into_iter(), 2);
        assert_eq!(r.attempted, 3);
        assert_eq!(r.reclaimed, 3);
        assert!(r.unreclaimed_disks.is_empty());
        assert!(!r.below_quorum);
        assert!(!r.has_residue());
    }

    // rustfs/backlog#1009: quorum reduction of the per-disk old-current-size
    // observations returned by rename_data.
    mod reduce_common_old_current_size {
        use super::*;

        #[test]
        fn uniform_zero_size_still_needs_definite_votes() {
            let empty_object = Some(OldCurrentSize::Present(0));
            let observations = [None, empty_object, None, empty_object];
            assert_eq!(SetDisks::reduce_common_old_current_size(&observations, 2), empty_object);
            assert_eq!(SetDisks::reduce_common_old_current_size(&observations, 3), None);
        }

        #[test]
        fn agreement_at_quorum_wins() {
            let observations = vec![
                Some(OldCurrentSize::Present(5)),
                Some(OldCurrentSize::Present(5)),
                Some(OldCurrentSize::Present(5)),
                Some(OldCurrentSize::Absent),
            ];
            assert_eq!(
                SetDisks::reduce_common_old_current_size(&observations, 3),
                Some(OldCurrentSize::Present(5))
            );
        }

        #[test]
        fn absent_is_a_definite_vote() {
            let observations = vec![
                Some(OldCurrentSize::Absent),
                Some(OldCurrentSize::Absent),
                Some(OldCurrentSize::Absent),
                None,
            ];
            assert_eq!(SetDisks::reduce_common_old_current_size(&observations, 3), Some(OldCurrentSize::Absent));
        }

        #[test]
        fn divergence_below_quorum_is_unknown() {
            let observations = vec![
                Some(OldCurrentSize::Present(5)),
                Some(OldCurrentSize::Present(7)),
                Some(OldCurrentSize::Absent),
                Some(OldCurrentSize::Absent),
            ];
            assert_eq!(SetDisks::reduce_common_old_current_size(&observations, 3), None);
        }

        #[test]
        fn unknown_disks_do_not_vote() {
            // Two agreeing disks plus two unknowns must not fabricate quorum.
            let observations = vec![Some(OldCurrentSize::Present(5)), Some(OldCurrentSize::Present(5)), None, None];
            assert_eq!(SetDisks::reduce_common_old_current_size(&observations, 3), None);
        }

        /// Kills the "unknown counts as an Absent vote" mutant: a full set of
        /// unknowns (rolling upgrade, every peer pre-#1009) must stay unknown —
        /// fabricating `Absent` would record "new object" on every overwrite
        /// and inflate objects_count.
        #[test]
        fn all_unknown_is_unknown() {
            let observations: Vec<Option<OldCurrentSize>> = vec![None; 4];
            assert_eq!(SetDisks::reduce_common_old_current_size(&observations, 3), None);
        }

        #[test]
        fn unknown_majority_does_not_become_absent_quorum() {
            let observations = vec![Some(OldCurrentSize::Present(5)), None, None, None];
            assert_eq!(SetDisks::reduce_common_old_current_size(&observations, 3), None);
        }

        #[test]
        fn empty_observations_are_unknown() {
            assert_eq!(SetDisks::reduce_common_old_current_size(&[], 2), None);
        }
    }

    #[test]
    fn rename_convergence_distinguishes_empty_and_missing_signatures() {
        assert_eq!(SetDisks::classify_rename_convergence(&[], &[None, None]), RenameConvergence::Unknown);
        assert_eq!(
            SetDisks::classify_rename_convergence(&[], &[Some(DiskError::DiskNotFound), None]),
            RenameConvergence::PartialCommit
        );
        let empty = Some(Vec::new());
        assert_eq!(
            SetDisks::classify_rename_convergence(&[None, empty.clone()], &[None, None]),
            RenameConvergence::SignatureDivergent
        );
        assert_eq!(
            SetDisks::classify_rename_convergence(&[empty.clone(), empty], &[None, None]),
            RenameConvergence::AllSuccessIdentical
        );
        assert_eq!(
            SetDisks::classify_rename_convergence(&[None, None], &[None, None]),
            RenameConvergence::Unknown
        );
    }

    #[test]
    fn old_current_source_votes_return_only_the_winning_metadata() {
        let mut winner = metadata_test_fileinfo("prior");
        winner.transitioned_objname = "previous/winner".to_owned();
        let mut minority = winner.clone();
        minority.transitioned_objname = "previous/minority".to_owned();
        let sources = [None, Some(winner.clone()), Some(minority), Some(winner)];
        let selected = SetDisks::common_old_current_source_index(&sources, 2).expect("winning source has quorum");
        assert_eq!(selected, 1);
        assert!(SetDisks::common_old_current_source_index(&sources, 3).is_none());
        assert!(SetDisks::common_old_current_source_index(&sources, 4).is_none());
    }

    #[test]
    fn old_current_source_votes_keep_the_first_slot_of_a_decisive_majority() {
        let source = metadata_test_fileinfo("prior");
        let mut dissent = source.clone();
        dissent.transitioned_objname = "a-different-remote-object".to_owned();

        let sources = [None, Some(source.clone()), Some(source.clone()), Some(dissent.clone())];
        assert_eq!(SetDisks::common_old_current_source_index(&sources, 2), Some(1));
        assert_eq!(SetDisks::common_old_current_source_index(&sources, 3), None);
        assert_eq!(SetDisks::common_old_current_source_index(&sources[..2], 1), Some(1));

        let dissent_first = [Some(dissent), None, Some(source.clone()), Some(source)];
        assert_eq!(SetDisks::common_old_current_source_index(&dissent_first, 2), Some(2));
    }

    #[test]
    fn early_rename_waits_only_for_possible_old_source_quorums() {
        let source = metadata_test_fileinfo("prior");
        let mut different = source.clone();
        different.transitioned_objname = "a-different-remote-object".to_owned();

        assert!(SetDisks::old_current_source_can_change(2, &[], 1, 3));
        assert!(!SetDisks::old_current_source_can_change(
            4,
            &[
                Some(source.clone()),
                Some(source.clone()),
                Some(source.clone()),
                Some(different.clone())
            ],
            1,
            3,
        ));
        assert!(!SetDisks::old_current_source_can_change(
            4,
            &[
                Some(different.clone()),
                Some(source.clone()),
                Some(source.clone()),
                Some(source.clone())
            ],
            1,
            3,
        ));
        assert!(SetDisks::old_current_source_can_change(3, &[Some(source.clone())], 2, 3));
        assert!(!SetDisks::old_current_source_can_change(
            4,
            &[Some(source.clone()), None, Some(different.clone())],
            1,
            4,
        ));
        assert!(SetDisks::old_current_source_can_change(
            3,
            &[Some(source.clone()), Some(source.clone()), None, None],
            1,
            3,
        ));
        assert!(!SetDisks::old_current_source_can_change(
            3,
            &[Some(source), Some(different), None, None],
            1,
            3,
        ));
        assert!(!SetDisks::old_current_source_can_change(2, &[], 0, 3));
    }

    // A2: not-found normalized to success (parity with MinIO commitRenameDataDir).
    #[test]
    fn cleanup_receipt_not_found_counts_as_reclaimed() {
        let errs = vec![None, Some(DiskError::FileNotFound), Some(DiskError::VolumeNotFound)];
        let attempted = [true, true, true];
        let r = classify_old_data_dir_cleanup(&errs, attempted.into_iter(), 1);
        assert_eq!(r.reclaimed, 3, "absent dir must count as already reclaimed");
        assert!(r.unreclaimed_disks.is_empty());
    }

    // A3: non-ignored transient failures below quorum => a receipt (not an Err),
    // below_quorum true, residue set listing exactly the failed disks.
    #[test]
    fn cleanup_receipt_transient_failures_are_residue_not_error() {
        let errs = vec![
            None,
            None,
            Some(DiskError::other("connection reset")),
            Some(DiskError::other("io timeout")),
        ];
        let attempted = [true, true, true, true];
        let r = classify_old_data_dir_cleanup(&errs, attempted.into_iter(), 3);
        assert_eq!(r.attempted, 4);
        assert_eq!(r.reclaimed, 2);
        assert_eq!(r.unreclaimed_disks, vec![2, 3], "residue set must be exact");
        assert!(r.below_quorum, "2 achieved < wq 3");
        assert!(r.has_residue());
    }

    // A4: a join error (panic/cancel) must not be masked as DiskNotFound; it must
    // land in the residue and never be treated as an ignored error. Directly
    // regresses the old `Unexpected`/`DiskNotFound` misclassification.
    #[tokio::test]
    async fn cleanup_join_error_maps_to_non_ignored_error_not_disk_not_found() {
        let handle: tokio::task::JoinHandle<Option<DiskError>> = tokio::spawn(async { panic!("boom") });
        let joined = handle.await;
        assert!(joined.is_err(), "task must have panicked");
        let mapped = map_cleanup_join_result(joined).expect("panic must surface as an error");
        assert_ne!(
            mapped,
            DiskError::DiskNotFound,
            "a task panic must never be masked as an ignorable DiskNotFound"
        );
        assert!(
            !is_ignored_err(OBJECT_OP_IGNORED_ERRS, &mapped),
            "a task panic must not be treated as an ignored error"
        );
        let r = classify_old_data_dir_cleanup(&[Some(mapped)], [true].into_iter(), 1);
        assert_eq!(r.unreclaimed_disks, vec![0]);
        assert!(r.has_residue());
    }

    // A6: all-None targeted slots => no attempt, no residue; below_quorum may be
    // true (parity lens) but nothing actually leaks. Pins the two as independent.
    #[test]
    fn cleanup_receipt_ignores_untargeted_none_slots() {
        let errs = vec![Some(DiskError::DiskNotFound), Some(DiskError::DiskNotFound)];
        let attempted = [false, false];
        let r = classify_old_data_dir_cleanup(&errs, attempted.into_iter(), 1);
        assert_eq!(r.attempted, 0);
        assert_eq!(r.reclaimed, 0);
        assert!(r.unreclaimed_disks.is_empty());
        assert!(!r.has_residue(), "None-only slots never leak anything");
        assert!(r.below_quorum, "parity lens still flags it, but nothing is actually leaked");
    }

    // divergence: residue and below_quorum are independent signals — quorum met
    // can still leak.
    #[test]
    fn cleanup_receipt_residue_and_below_quorum_are_independent_signals() {
        let errs = vec![None, None, None, Some(DiskError::other("io"))];
        let attempted = [true, true, true, true];
        let r = classify_old_data_dir_cleanup(&errs, attempted.into_iter(), 3);
        assert!(!r.below_quorum, "3 achieved >= wq 3");
        assert_eq!(r.unreclaimed_disks, vec![3]);
        assert!(r.has_residue(), "leak metric must fire even when write quorum was met");
    }

    #[test]
    fn cleanup_receipt_matches_write_quorum_reducer_for_partial_success() {
        let same = Some(DiskError::FileNotFound);
        let ignored = Some(DiskError::DiskNotFound);
        let cases = [
            [None, same.clone(), same.clone(), ignored.clone()],
            [None, None, same.clone(), same],
            [None, ignored.clone(), ignored.clone(), ignored],
        ];
        for errs in cases {
            for quorum in 0..=errs.len() + 1 {
                let expected = reduce_write_quorum_errs(&errs, OBJECT_OP_IGNORED_ERRS, quorum).is_some();
                let receipt = classify_old_data_dir_cleanup(&errs, [true; 4].into_iter(), quorum);
                assert_eq!(receipt.below_quorum, expected, "errors {errs:?}, quorum {quorum}");
            }
        }
    }

    // C: persistent failure => leak metric + heal enqueue decided, no Err/panic.
    #[test]
    fn persistent_cleanup_failure_triggers_leak_metric_and_heal_not_error() {
        let errs = vec![None, Some(DiskError::other("disk down")), Some(DiskError::other("disk down"))];
        let attempted = [true, true, true];
        let receipt = classify_old_data_dir_cleanup(&errs, attempted.into_iter(), 2);
        assert!(receipt.has_residue());
        let actions = old_data_dir_cleanup_actions(&receipt);
        assert!(actions.emit_leak_metric, "persistent residue must be recorded by an observable metric");
        assert!(actions.enqueue_heal, "persistent residue must enqueue a heal (disk-health signal)");
        assert!(actions.warn);
    }

    // A clean receipt takes no action.
    #[test]
    fn clean_cleanup_receipt_triggers_no_actions() {
        let receipt = classify_old_data_dir_cleanup(&[None, None], [true, true].into_iter(), 1);
        assert_eq!(old_data_dir_cleanup_actions(&receipt), CleanupActions::default());
    }

    // ------------------------------------------------------------------
    // backlog#900: pick_latest_quorum_files_info must survive a single
    // corrupt-part disk (even in the merged representative slot) by deriving
    // the vid from the header and falling into the per-disk loop, flagging the
    // corrupt disk for heal instead of poisoning the whole read.
    // ------------------------------------------------------------------

    use rustfs_filemeta::{ChecksumAlgo, ErasureAlgo, FileMeta, FileMetaVersion, MetaObject, RawFileInfo, VersionType};
    use time::OffsetDateTime;
    use uuid::Uuid;

    fn raw_object_version(vid: Uuid, part_sizes: Vec<usize>) -> RawFileInfo {
        let mut fm = FileMeta::new();
        fm.add_version_filemata(FileMetaVersion {
            version_type: VersionType::Object,
            object: Some(MetaObject {
                version_id: Some(vid),
                erasure_algorithm: ErasureAlgo::ReedSolomon,
                erasure_m: 2,
                erasure_n: 1,
                erasure_index: 1,
                erasure_dist: vec![1, 2, 3],
                erasure_block_size: 1 << 20,
                bitrot_checksum_algo: ChecksumAlgo::HighwayHash,
                part_numbers: vec![1, 2],
                part_sizes,
                part_actual_sizes: vec![10, 20],
                mod_time: Some(OffsetDateTime::from_unix_timestamp(1_700_000_000).unwrap()),
                ..Default::default()
            }),
            ..Default::default()
        })
        .unwrap();
        RawFileInfo {
            buf: fm.marshal_msg().unwrap(),
        }
    }

    #[tokio::test]
    async fn pick_latest_quorum_masks_single_corrupt_disk_in_representative_slot() {
        let vid = Uuid::new_v4();
        // Deterministic: the corrupt disk is fixed at index 0 (representative slot).
        let fileinfos = vec![
            Some(raw_object_version(vid, vec![10])),
            Some(raw_object_version(vid, vec![10, 20])),
            Some(raw_object_version(vid, vec![10, 20])),
        ];
        let errs = vec![None, None, None];

        let (infos, out_errs) = SetDisks::pick_latest_quorum_files_info(fileinfos, errs, "bucket", "obj", false, false).await;

        // The corrupt representative disk is flagged for heal.
        assert_eq!(out_errs[0], Some(DiskError::FileCorrupt), "corrupt representative disk must be flagged");
        // Good disks still produce valid FileInfo, satisfying read_quorum (3.div_ceil(2)=2).
        let good = infos.iter().filter(|fi| fi.is_valid()).count();
        assert!(good >= 2, "quorum of good disks must survive corrupt representative, got {good}");
    }

    #[tokio::test]
    async fn pick_latest_quorum_all_corrupt_fails_clean_without_panic() {
        let vid = Uuid::new_v4();
        let fileinfos = vec![
            Some(raw_object_version(vid, vec![10])),
            Some(raw_object_version(vid, vec![10])),
            Some(raw_object_version(vid, vec![10])),
        ];
        let errs = vec![None, None, None];

        let (infos, out_errs) = SetDisks::pick_latest_quorum_files_info(fileinfos, errs, "bucket", "obj", false, false).await;

        assert!(
            out_errs.iter().all(|e| e == &Some(DiskError::FileCorrupt)),
            "all disks must be flagged corrupt"
        );
        assert!(infos.iter().all(|fi| !fi.is_valid()), "no half-corrupt FileInfo may be returned");
    }

    #[tokio::test]
    async fn deprioritized_slow_remote_peer_is_skipped_by_reader_setup_and_direct_data_path() {
        let bucket = "slow-peer-reader-setup";
        let object = "object";
        let (_dirs, local_disks) = call_counter_local_disks(bucket, 2).await;
        let data_dir = Uuid::new_v4();
        let shard_bytes = Bytes::from_static(b"abcd");
        for disk in &local_disks {
            disk.as_ref()
                .expect("local disk")
                .write_all(bucket, &format!("{object}/{data_dir}/part.1"), shard_bytes.clone())
                .await
                .expect("write local shard fixture");
        }

        let make_slow_remote = |disk_idx: usize| async move {
            let endpoint_url = format!("http://slow-peer-reader-setup.invalid:9000/data{disk_idx}");
            let mut endpoint = Endpoint::try_from(endpoint_url.as_str()).expect("remote endpoint should parse");
            endpoint.set_pool_index(0);
            endpoint.set_set_index(0);
            endpoint.set_disk_index(disk_idx);
            let remote = crate::cluster::rpc::RemoteDisk::new(
                &endpoint,
                &DiskOption {
                    cleanup: false,
                    health_check: false,
                },
                Arc::new(crate::cluster::rpc::TcpHttpInternodeDataTransport),
            )
            .await
            .expect("remote disk should construct");
            remote.record_read_setup_straggler();
            assert!(remote.is_deprioritized_for_read_setup());
            Arc::new(crate::disk::Disk::Remote(Box::new(remote)))
        };

        // 2 data + 2 parity where 1 data shard (slot 0) and 1 parity shard (slot 3)
        // live on a known-slow peer; slots 1 and 2 are healthy local disks.
        let disks: Vec<Option<DiskStore>> = vec![
            Some(make_slow_remote(0).await),
            local_disks[0].clone(),
            local_disks[1].clone(),
            Some(make_slow_remote(3).await),
        ];
        let mut files = vec![FileInfo::new(object, 2, 2); 4];
        for file in &mut files {
            file.data_dir = Some(data_dir);
        }

        // Direct data-blocks fast path must bail immediately instead of stalling on slot 0.
        let direct = tokio::time::timeout(
            Duration::from_millis(250),
            create_data_block_bitrot_readers(
                &files,
                &disks,
                bucket,
                object,
                1,
                0,
                shard_bytes.len(),
                shard_bytes.len(),
                HashAlgorithm::None,
                false,
                false,
                2,
            ),
        )
        .await
        .expect("direct data-blocks setup must bail immediately when a data shard is deprioritized");
        assert_eq!(direct.available_data_shards(2), 0);

        // Both ReadQuorum and VerifyReconstruction (DataBlocksFirst and AllShards)
        // must satisfy decode quorum from the 2 healthy shards without opening
        // the deprioritized remote peer, keeping reopeners as emergency fallback.
        for mode in [BitrotReaderSetupMode::ReadQuorum, BitrotReaderSetupMode::VerifyReconstruction] {
            let setup = tokio::time::timeout(
                Duration::from_millis(500),
                create_bitrot_readers_until_quorum_with_preference(
                    &files,
                    &disks,
                    bucket,
                    object,
                    1,
                    0,
                    shard_bytes.len(),
                    shard_bytes.len(),
                    HashAlgorithm::None,
                    false,
                    false,
                    2,
                    2,
                    mode,
                    true,
                    None,
                    None,
                ),
            )
            .await
            .expect("DataBlocksFirst reader setup must skip deprioritized slow peer");
            assert_eq!(setup.available_shards(), 2);
            assert!(!setup.scheduled[0] && !setup.scheduled[3]);
            assert!(setup.readers[0].is_none() && setup.readers[3].is_none());
            assert!(setup.readers[1].is_some() && setup.readers[2].is_some());
            assert!(setup.errors[0].is_none() && setup.errors[3].is_none());
            assert!(setup.deferred_reopeners[0].is_some() && setup.deferred_reopeners[3].is_some());
        }

        let all_shards = tokio::time::timeout(
            Duration::from_millis(500),
            create_bitrot_readers_until_quorum_all_shards(
                &files,
                &disks,
                bucket,
                object,
                1,
                0,
                shard_bytes.len(),
                shard_bytes.len(),
                HashAlgorithm::None,
                false,
                false,
                2,
                2,
                BitrotReaderSetupMode::VerifyReconstruction,
                None,
                None,
            ),
        )
        .await
        .expect("AllShards reader setup must skip deprioritized slow peer when healthy quorum exists");
        assert_eq!(all_shards.available_shards(), 2);
        assert!(!all_shards.scheduled[0] && !all_shards.scheduled[3]);
        assert!(all_shards.readers[0].is_none() && all_shards.readers[3].is_none());
        assert!(all_shards.readers[1].is_some() && all_shards.readers[2].is_some());
        assert!(all_shards.deferred_reopeners[0].is_some() && all_shards.deferred_reopeners[3].is_some());
    }

    #[test]
    fn post_quorum_rename_completion_grace_allows_periodic_usage_snapshots_only_in_meta_bucket() {
        for usage_path in [
            "buckets/.usage.v2.json",
            "buckets/.usage.observed.json",
            "buckets/tenant-a/.usage.v2.json",
        ] {
            let is_usage = SetDisks::is_periodic_usage_snapshot_rename_target(usage_path);
            assert!(is_usage, "{usage_path} must match periodic usage snapshot");
            assert!(
                SetDisks::allow_rename_post_quorum_completion_grace(true, is_usage, false, false, false, true),
                "{usage_path} must allow post-quorum grace even when scanner publication scope disables batching"
            );
            assert!(
                !SetDisks::allow_rename_post_quorum_completion_grace(true, is_usage, false, false, false, false),
                "grace requires straggler margin above write quorum"
            );
        }

        for critical_meta_path in [
            "config/config.json",
            "config/iam/users/alice/identity.json",
            "format.json",
            "buckets/.usage-cache.bin",
            "buckets/.usage.v2.json.bkp",
            "scanner/lease.json",
        ] {
            let is_usage = SetDisks::is_periodic_usage_snapshot_rename_target(critical_meta_path);
            assert!(!is_usage, "{critical_meta_path} must retain full-wait semantics");
            assert!(
                !SetDisks::allow_rename_post_quorum_completion_grace(true, is_usage, false, true, false, true),
                "critical meta path {critical_meta_path} must not detach post-quorum"
            );
        }

        assert!(SetDisks::allow_rename_post_quorum_completion_grace(
            false, false, false, true, false, true
        ));
    }

    fn dir_contains_file_named(root: &std::path::Path, target_name: &str) -> bool {
        let Ok(entries) = std::fs::read_dir(root) else {
            return false;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if entry.file_name().to_str() == Some(target_name) {
                return true;
            }
            if path.is_dir() && dir_contains_file_named(&path, target_name) {
                return true;
            }
        }
        false
    }

    #[tokio::test]
    async fn publishing_multipart_capabilities_drop_dispatches_undo_recovery_for_unspent_capabilities() {
        use crate::{
            object_api::PutObjReader,
            storage_api_contracts::{multipart::MultipartOperations, object::ObjectIO},
        };

        let (dirs, disks, set) = crate::set_disk::hermetic_set_disks_isolated(4).await;
        let bucket = "mpu-capabilities-drop";
        let object = "mp-drop-object";
        for disk in &disks {
            disk.make_volume(bucket).await.expect("create bucket volume");
        }
        let opts = ObjectOptions {
            no_lock: true,
            ..Default::default()
        };

        // Commit a non-inline V1 object across all 4 drives (256 KiB/shard > 128 KiB inline threshold on 4-disk EC:2).
        let v1_body = vec![0x11u8; 512 * 1024];
        set.put_object(bucket, object, &mut PutObjReader::from_vec(v1_body), &opts)
            .await
            .expect("commit V1");
        let object_dir0 = dirs[0].path().join(bucket).join(object);
        let v1_xl_meta = std::fs::read(object_dir0.join(STORAGE_FORMAT_FILE)).expect("read V1 xl.meta");
        let v1_fi0 = disks[0]
            .read_version("", bucket, object, "", &ReadOptions::default())
            .await
            .expect("read V1 FileInfo on disk 0");
        assert!(!v1_fi0.inline_data(), "V1 must be stored non-inline on a 4-disk EC:2 set");
        let v1_data_dir = v1_fi0.data_dir.expect("V1 must be non-inline");
        assert!(
            object_dir0.join(v1_data_dir.to_string()).is_dir(),
            "V1 physical data_dir must exist on disk"
        );

        // Stage a real native multipart upload V2 and publish ONLY on disk 0.
        let upload = set
            .new_multipart_upload(bucket, object, &opts)
            .await
            .expect("initiate V2 multipart upload");
        let upload_path = SetDisks::get_upload_id_dir(bucket, object, &upload.upload_id);
        let v2_body = vec![0x22u8; 512 * 1024];
        set.put_object_part(bucket, object, &upload.upload_id, 1, &mut PutObjReader::from_vec(v2_body), &opts)
            .await
            .expect("upload V2 part 1");

        let source_fi = disks[0]
            .read_version("", RUSTFS_META_MULTIPART_BUCKET, &upload_path, "", &ReadOptions::default())
            .await
            .expect("read multipart source head on disk 0");
        let original_data_dir = source_fi.data_dir.expect("source data dir");
        let part_meta_raw = disks[0]
            .read_all(RUSTFS_META_MULTIPART_BUCKET, &format!("{upload_path}/{original_data_dir}/part.1.meta"))
            .await
            .expect("read part.1.meta on disk 0");
        let part_info = ObjectPartInfo::unmarshal(&part_meta_raw).expect("unmarshal part.1.meta");

        let v2_data_dir = Uuid::new_v4();
        let modified = OffsetDateTime::now_utc();
        let condition =
            crate::disk::multipart_source::capture_source_condition(bucket, object, &upload_path, &source_fi, v2_data_dir)
                .expect("capture native source condition");
        let mut completed = source_fi.clone();
        completed.volume = bucket.to_string();
        completed.name = object.to_string();
        completed.version_id = None;
        completed.data = None;
        completed.data_dir = Some(v2_data_dir);
        completed.size = part_info.actual_size;
        completed.mod_time = Some(modified);
        completed.parts = vec![part_info];
        crate::disk::multipart_source::strip_native_controls(&mut completed.metadata);
        completed.metadata.remove(crate::set_disk::RUSTFS_MULTIPART_BUCKET_KEY);
        completed.metadata.remove(crate::set_disk::RUSTFS_MULTIPART_OBJECT_KEY);
        condition.attach(&mut completed).expect("attach native publication");

        let resp = disks[0]
            .rename_data(RUSTFS_META_MULTIPART_BUCKET, &upload_path, completed.clone(), bucket, object)
            .await
            .expect("publish V2 on disk 0");
        assert_eq!(resp.rollback_data_dir, Some(v1_data_dir));
        let backup_path = object_dir0.join(v1_data_dir.to_string()).join(STORAGE_FORMAT_FILE_BACKUP);
        assert_eq!(
            std::fs::read(&backup_path).expect("disk 0 must hold V1 xl.meta.bkp after partial V2 publish"),
            v1_xl_meta
        );
        let pub_res = *resp.multipart_source.expect("live undo capability on disk 0");

        let distribution = completed.erasure.distribution.clone();
        let physical_disks = disks.iter().cloned().map(Some).collect::<Vec<_>>();
        let logical_disks = SetDisks::shuffle_disks(&physical_disks, &distribution);
        let logical_slot0 = distribution[0] - 1;
        let mut file_infos = vec![FileInfo::default(); 4];
        file_infos[logical_slot0] = completed;

        let mut owner = PublishingMultipartCapabilities::new(
            &logical_disks,
            &file_infos,
            &upload_path,
            (bucket, object),
            set.multipart_proof_verification_context(),
            None,
            None,
            None,
        );
        owner.publications[logical_slot0] = Some(pub_res);

        // Drop without calling succeeded() or failed_owned(): Drop must spawn detached recover_source.
        drop(owner);

        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let current = std::fs::read(object_dir0.join(STORAGE_FORMAT_FILE)).ok();
            let bkp_gone = !backup_path.exists();
            let v2_dir_gone = !object_dir0.join(v2_data_dir.to_string()).exists();
            if current.as_deref() == Some(v1_xl_meta.as_slice()) && bkp_gone && v2_dir_gone {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "Drop fallback must restore V1 metadata, clean xl.meta.bkp (gone={bkp_gone}), and reclaim V2 data dir (gone={v2_dir_gone})"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        // Dropping outside any tokio runtime must never panic even when unspent capabilities remain.
        let upload2 = set
            .new_multipart_upload(bucket, object, &opts)
            .await
            .expect("initiate second multipart upload");
        let upload2_path = SetDisks::get_upload_id_dir(bucket, object, &upload2.upload_id);
        set.put_object_part(
            bucket,
            object,
            &upload2.upload_id,
            1,
            &mut PutObjReader::from_vec(vec![0x33u8; 256 * 1024]),
            &opts,
        )
        .await
        .expect("upload second part 1");
        let source2_fi = disks[0]
            .read_version("", RUSTFS_META_MULTIPART_BUCKET, &upload2_path, "", &ReadOptions::default())
            .await
            .expect("read second source head");
        let orig2_dir = source2_fi.data_dir.expect("second source data dir");
        let part2_raw = disks[0]
            .read_all(RUSTFS_META_MULTIPART_BUCKET, &format!("{upload2_path}/{orig2_dir}/part.1.meta"))
            .await
            .expect("read second part.1.meta");
        let part2_info = ObjectPartInfo::unmarshal(&part2_raw).expect("unmarshal second part.1.meta");
        let v3_data_dir = Uuid::new_v4();
        let cond2 =
            crate::disk::multipart_source::capture_source_condition(bucket, object, &upload2_path, &source2_fi, v3_data_dir)
                .expect("capture second condition");
        let mut completed2 = source2_fi;
        completed2.volume = bucket.to_string();
        completed2.name = object.to_string();
        completed2.version_id = None;
        completed2.data = None;
        completed2.data_dir = Some(v3_data_dir);
        completed2.size = part2_info.actual_size;
        completed2.mod_time = Some(OffsetDateTime::now_utc());
        completed2.parts = vec![part2_info];
        crate::disk::multipart_source::strip_native_controls(&mut completed2.metadata);
        completed2.metadata.remove(crate::set_disk::RUSTFS_MULTIPART_BUCKET_KEY);
        completed2.metadata.remove(crate::set_disk::RUSTFS_MULTIPART_OBJECT_KEY);
        cond2.attach(&mut completed2).expect("attach second condition");
        let resp2 = disks[0]
            .rename_data(RUSTFS_META_MULTIPART_BUCKET, &upload2_path, completed2.clone(), bucket, object)
            .await
            .expect("publish second upload on disk 0");
        let pub_res2 = *resp2.multipart_source.expect("second undo capability");
        let dist2 = completed2.erasure.distribution.clone();
        let logical_disks2 = SetDisks::shuffle_disks(&physical_disks, &dist2);
        let logical_slot2 = dist2[0] - 1;
        let mut file_infos2 = vec![FileInfo::default(); 4];
        file_infos2[logical_slot2] = completed2;
        let mut outside_owner = PublishingMultipartCapabilities::new(
            &logical_disks2,
            &file_infos2,
            &upload2_path,
            (bucket, object),
            set.multipart_proof_verification_context(),
            None,
            None,
            None,
        );
        outside_owner.publications[logical_slot2] = Some(pub_res2);
        std::thread::spawn(move || drop(outside_owner))
            .join()
            .expect("dropping PublishingMultipartCapabilities outside a tokio runtime must not panic");
    }

    #[tokio::test]
    async fn native_multipart_overwrite_commit_leaves_zero_rollback_backup_residue() {
        use crate::{
            object_api::PutObjReader,
            storage_api_contracts::{
                multipart::{CompletePart, MultipartOperations},
                object::ObjectIO,
            },
        };

        let (dirs, disks, set) = crate::set_disk::hermetic_set_disks_isolated(4).await;
        let bucket = "mpu-overwrite-no-bkp-residue";
        for disk in &disks {
            disk.make_volume(bucket).await.expect("create bucket volume");
        }
        let opts = ObjectOptions {
            no_lock: true,
            ..Default::default()
        };

        // Both a non-inline V1 (256 KiB) and an inline V1 (64 B) overwritten by native multipart must leave zero xl.meta.bkp residue.
        for (object, v1_body) in [
            ("noninline-v1-overwritten", vec![0x11u8; 256 * 1024]),
            ("inline-v1-overwritten", vec![0x22u8; 64]),
        ] {
            set.put_object(bucket, object, &mut PutObjReader::from_vec(v1_body), &opts)
                .await
                .expect("commit V1");
            let v1_data_dir = disks[0]
                .read_version("", bucket, object, "", &ReadOptions::default())
                .await
                .expect("read V1 fi")
                .data_dir;

            let upload = set
                .new_multipart_upload(bucket, object, &opts)
                .await
                .expect("initiate V2 multipart");
            let part = set
                .put_object_part(
                    bucket,
                    object,
                    &upload.upload_id,
                    1,
                    &mut PutObjReader::from_vec(vec![0x44u8; 256 * 1024]),
                    &opts,
                )
                .await
                .expect("upload V2 part 1");
            Arc::clone(&set)
                .complete_multipart_upload(
                    bucket,
                    object,
                    &upload.upload_id,
                    vec![CompletePart {
                        part_num: 1,
                        etag: part.etag,
                        ..Default::default()
                    }],
                    &opts,
                )
                .await
                .expect("complete native multipart overwrite");

            for (slot, dir) in dirs.iter().enumerate() {
                let obj_dir = dir.path().join(bucket).join(object);
                assert!(
                    !dir_contains_file_named(&obj_dir, STORAGE_FORMAT_FILE_BACKUP),
                    "disk {slot} for {object} must leave zero xl.meta.bkp residue after successful native multipart overwrite"
                );
                if let Some(old_dir) = v1_data_dir {
                    assert!(
                        !obj_dir.join(old_dir.to_string()).exists(),
                        "disk {slot} for {object} must reclaim old non-inline data dir {old_dir}"
                    );
                }
            }
        }
    }

    #[tokio::test]
    async fn collect_rename_part_join_results_records_panic_without_bypassing_recovery() {
        let ok_handle = tokio::spawn(async { Ok(()) });
        let err_handle = tokio::spawn(async { Err(DiskError::Timeout) });
        let panic_handle = tokio::spawn(async {
            if true {
                panic!("injected rename_part task panic");
            }
            Ok(())
        });
        let results = join_all([ok_handle, err_handle, panic_handle]).await;
        let mut errs = Vec::with_capacity(results.len());
        collect_rename_part_join_results(results, &mut errs);
        assert_eq!(errs.len(), 3);
        assert!(errs[0].is_none());
        assert!(matches!(errs[1], Some(DiskError::Timeout)));
        assert!(
            errs[2].is_some(),
            "panicked rename_part task must become a slot error, not abort recovery"
        );
    }

    #[tokio::test]
    async fn disk_read_all_control_metadata_reads_file_and_propagates_not_found() {
        let (_dirs, disks, _set) = crate::set_disk::hermetic_set_disks_isolated(4).await;
        let disk = &disks[0];
        let volume = "txn-control-meta";
        disk.make_volume(volume).await.expect("create volume");
        let payload = Bytes::from_static(b"txn-meta-bytes");
        disk.write_all(volume, "txn/new.meta", payload.clone())
            .await
            .expect("write control metadata");
        let got = disk
            .read_all_control_metadata(volume, "txn/new.meta")
            .await
            .expect("read control metadata");
        assert_eq!(got, payload);
        assert!(matches!(
            disk.read_all_control_metadata(volume, "txn/missing.meta").await,
            Err(DiskError::FileNotFound)
        ));
    }
    #[tokio::test]
    async fn direct_part_settle_preserves_commit_when_straggler_fails_or_reply_drops() {
        let disks = vec![Some(()); 4];

        // Case 1: Quorum (3/4) already settled (deleting new.meta), 1 straggler timed out.
        // Best-effort recover returns Ok(false) because new.meta is gone on settled peers,
        // or Err(Timeout) if another peer briefly blips; the commit must stay `true`.
        let quorum_settled = vec![Ok(()), Ok(()), Ok(()), Err(DiskError::Timeout)];
        let recover_called = std::sync::atomic::AtomicBool::new(false);
        let committed = resolve_direct_part_settle(
            &quorum_settled,
            &disks,
            3,
            || {
                recover_called.store(true, std::sync::atomic::Ordering::Release);
                async { Ok(false) }
            },
            || async { unreachable!("quorum settle must not need fallback meta probe") },
        )
        .await
        .expect("quorum-settled commit must succeed");
        assert!(committed);
        assert!(recover_called.load(std::sync::atomic::Ordering::Acquire));

        let committed_on_recover_err = resolve_direct_part_settle(
            &quorum_settled,
            &disks,
            3,
            || async { Err(DiskError::ErasureWriteQuorum) },
            || async { unreachable!("quorum settle must not fail when best-effort recover errs") },
        )
        .await
        .expect("quorum-settled commit must ignore best-effort tidy error");
        assert!(committed_on_recover_err);

        // Case 2: Only 2/4 replies arrived, 2 replies dropped after peers already deleted new.meta,
        // so recover returns Ok(false) while current_meta == meta holds on write_quorum disks.
        let reply_dropped = vec![Ok(()), Ok(()), Err(DiskError::Timeout), Err(DiskError::Timeout)];
        let committed = resolve_direct_part_settle(&reply_dropped, &disks, 3, || async { Ok(false) }, || async { Ok(true) })
            .await
            .expect("reply-dropped commit verified by meta quorum must succeed");
        assert!(committed);

        // Case 3: Sub-quorum settle and meta quorum does NOT match -> not committed.
        let uncommitted = resolve_direct_part_settle(&reply_dropped, &disks, 3, || async { Ok(false) }, || async { Ok(false) })
            .await
            .expect("uncommitted check returns Ok(false)");
        assert!(!uncommitted);
    }
}

async fn resolve_direct_part_settle<T, RecoverF, RecoverFut, VerifyF, VerifyFut>(
    settle_results: &[disk::error::Result<()>],
    prepared_disks: &[Option<T>],
    write_quorum: usize,
    recover: RecoverF,
    verify_meta_quorum: VerifyF,
) -> disk::error::Result<bool>
where
    RecoverF: FnOnce() -> RecoverFut,
    RecoverFut: std::future::Future<Output = disk::error::Result<bool>>,
    VerifyF: FnOnce() -> VerifyFut,
    VerifyFut: std::future::Future<Output = disk::error::Result<bool>>,
{
    let settle_ok_count = settle_results.iter().filter(|res| res.is_ok()).count();
    let all_settled = settle_results
        .iter()
        .zip(prepared_disks.iter())
        .all(|(res, disk)| disk.is_none() || res.is_ok());
    if settle_ok_count >= write_quorum {
        if !all_settled {
            // A write quorum has already durably published and settled this part
            // (deleting `new.meta` on settled peers). Run recovery best-effort to
            // tidy any straggler still holding `new.meta`, without failing the
            // already-committed write if settled peers make Step 1A return Ok(false).
            let _ = recover().await;
        }
        return Ok(true);
    }
    if recover().await? {
        return Ok(true);
    }
    // Every disk already published `part.N.meta == meta` during `rename_part` and
    // rollback was never invoked. `recover()` returning `Ok(false)` can happen if
    // reply-dropped peers also deleted `new.meta`; verify committed meta quorum.
    verify_meta_quorum().await
}

fn collect_rename_part_join_results(
    results: Vec<std::result::Result<disk::error::Result<()>, tokio::task::JoinError>>,
    errs: &mut Vec<Option<DiskError>>,
) {
    for result in results {
        match result {
            Ok(Ok(())) => errs.push(None),
            Ok(Err(e)) => errs.push(Some(e)),
            Err(join_err) => errs.push(Some(DiskError::from(join_err))),
        }
    }
}
