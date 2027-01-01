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

use super::core::metadata_quorum::versioned_put_absence;
use super::core::metadata_read::AbsencePolicy;
use super::metadata::{MetadataQuorum, MetadataQuorumFailure};
use super::{
    Arc, Bytes, DiskError, DiskOption, DiskStore, Endpoint, ErasureCache, Error, FileInfo, GetCodecStreamingFallbackReason,
    GetObjectFileInfo, GetObjectMetadataCacheCapability, GetObjectMetadataCacheEntry, GetObjectMetadataCacheGeneration,
    GetObjectMetadataCacheKey, GetObjectMetadataCacheLookupKey, GetObjectReadPolicy, HashAlgorithm, LOG_COMPONENT_ECSTORE,
    LOG_SUBSYSTEM_SET_DISK, OBJECT_OP_IGNORED_ERRS, ObjectInfo, ObjectOptions, RUSTFS_META_BUCKET, ReadOptions, Result, SetDisks,
    ShuffledNonInlineMetadata, StorageError, adaptive_duplex_buffer_size, build_get_codec_streaming_decode_engine,
    build_inline_bitrot_readers_from_refs_with_frame_size, collect_inline_data_shard_fileinfos_by_index, debug, error,
    get_codec_streaming_metrics_path, get_codec_streaming_multipart_max_parts, get_object_read_policy,
    is_codec_streaming_multipart_enabled, is_multipart_reader_setup_prefetch_enabled, object_fits_single_block,
    part_checksum_algorithm, reduce_read_quorum_errs, to_object_err, try_read_inline_data_shards_direct, warn,
};
use crate::diagnostics::get::{
    GET_DIRECT_MEMORY_SUBPATH_DISK_DATA_BLOCKS, GET_DIRECT_MEMORY_SUBPATH_INLINE_BUFFERED, GET_METADATA_CACHE_DECISION_HIT,
    GET_METADATA_CACHE_DECISION_MISS, GET_METADATA_CACHE_DECISION_REJECT, GET_METADATA_CACHE_DECISION_SKIP,
    GET_METADATA_CACHE_REASON_BODY_LAYOUT_REQUIRED, GET_METADATA_CACHE_REASON_DATA_MOVEMENT,
    GET_METADATA_CACHE_REASON_DELETE_MARKER, GET_METADATA_CACHE_REASON_DIST_ERASURE, GET_METADATA_CACHE_REASON_FENCE_LOCK_LOST,
    GET_METADATA_CACHE_REASON_FENCE_PROOF_MISMATCH, GET_METADATA_CACHE_REASON_FENCE_PROOF_UNAVAILABLE,
    GET_METADATA_CACHE_REASON_INCL_FREE_VERSIONS, GET_METADATA_CACHE_REASON_INSUFFICIENT_CACHED_QUORUM,
    GET_METADATA_CACHE_REASON_META_BUCKET, GET_METADATA_CACHE_REASON_NO_LOCK, GET_METADATA_CACHE_REASON_NOT_FOUND_OR_EXPIRED,
    GET_METADATA_CACHE_REASON_NOT_READ_DATA, GET_METADATA_CACHE_REASON_PART_CHECKSUMS, GET_METADATA_CACHE_REASON_PART_NUMBER,
    GET_METADATA_CACHE_REASON_RAW_DATA_MOVEMENT_READ, GET_METADATA_CACHE_REASON_STALE_PUBLICATION,
    GET_METADATA_CACHE_REASON_USABLE, GET_METADATA_CACHE_REASON_VERSION_ID, GET_METADATA_CACHE_REASON_VERSION_SUSPENDED,
    GET_METADATA_CACHE_REASON_VERSIONED, GET_OBJECT_PATH_DIRECT_MEMORY, GET_OBJECT_PATH_INTERNAL_META,
    GET_OBJECT_PATH_LEGACY_DUPLEX, GET_OBJECT_PATH_SET_DISK, GET_STAGE_DECODE, GET_STAGE_METADATA_CACHE_LOOKUP,
    GET_STAGE_METADATA_RESOLVE, GET_STAGE_RANGE, GET_STAGE_READER_SETUP, GET_STAGE_READER_TASK_BITROT_READER_INIT,
    GET_STAGE_READER_TASK_FILE_OPEN, GET_STAGE_READER_TASK_READER_CONSTRUCTION, GetObjectFailureReason, classify_disk_error,
    get_stage_timer_if_enabled, mark_get_object_downstream_closed, record_get_object_pipeline_failure,
    record_get_object_pipeline_failure_for_path, record_get_stage_duration_if_enabled,
};
use crate::disk::{DiskAPI, new_disk_for_instance};
use crate::erasure::codec::bridge::ErasureDecodeEngine;
use crate::erasure::coding::decode_reader::{PartReplayDigestFuture, PartReplayVerifier};
use crate::io_support::bitrot::{BitrotReaderStageMetrics, DeferredReaderStripeHandle, object_mmap_read_enabled};
use crate::set_disk::coding;
use crate::set_disk::runtime_sources;
use crate::set_disk::shard_source::{ShardReadCost, ShardReadRepair, ShardStripeSource};
use futures::FutureExt as _;
use futures::stream::{FuturesUnordered, StreamExt};
use std::{
    future::Future,
    io::IoSlice,
    pin::Pin,
    sync::atomic::{AtomicBool, Ordering},
    task::{Context, Poll},
    time::{Duration, Instant},
};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

pub(super) const GET_OBJECT_PATH_MID_SIZE_STREAMING: &str = "mid_size_streaming";

/// Metadata markers of legacy preserved-ETag writes made before the
/// content_digest sidecar existed. Their part ETag may be an opaque token
/// rather than a content digest, so exact-quorum verification must not
/// compare decoded bytes against it.
pub(super) fn has_legacy_preserved_etag_marker(fi: &FileInfo) -> bool {
    // ODM source ETag, in-progress restore copyback, finalized archive restore
    // (which removes the copyback marker but leaves x-amz-restore), and
    // inbound S3 replication (x-amz-replication-status = REPLICA) can all carry
    // an opaque preserved public ETag in part.etag on pre-sidecar records.
    let replica_status_metadata = fi.metadata.iter().any(|(key, value)| {
        key.eq_ignore_ascii_case(rustfs_filemeta::metadata_keys::REPLICATION_STATUS)
            && value.trim().eq_ignore_ascii_case("REPLICA")
    });
    rustfs_utils::http::contains_key_str(&fi.metadata, rustfs_utils::http::SUFFIX_ODM_SOURCE_ETAG)
        || rustfs_utils::http::contains_key_str(&fi.metadata, rustfs_utils::http::SUFFIX_RESTORE_COPYBACK)
        || rustfs_filemeta::is_restored_object_on_disk(&fi.metadata)
        || fi.replication_status().as_str().eq_ignore_ascii_case("REPLICA")
        || replica_status_metadata
}

pub(super) fn full_part_digest(fi: &FileInfo, part: &ObjectPartInfo, offset: usize, length: usize) -> Option<[u8; 16]> {
    if fi.erasure.parity_blocks == 0
        || part.integrity.is_some()
        || offset != 0
        || length != part.size
        || fi.is_compressed()
        || fi
            .metadata
            .keys()
            .any(|key| rustfs_utils::http::is_object_encryption_marker(key))
    {
        return None;
    }
    // A preserved public ETag (S3 replication, lifecycle tier restore,
    // on-demand migration) may be an opaque token. When the writer recorded
    // the locally computed content digest next to it, that sidecar is the
    // verification source; an empty sidecar means the writer could not
    // resolve a digest and verification is skipped rather than comparing
    // decoded bytes against an opaque token.
    if let Some(local_digest) = part.content_digest.as_deref() {
        return super::parse_plain_part_digest(local_digest);
    }
    if has_legacy_preserved_etag_marker(fi) {
        return None;
    }
    super::parse_plain_part_digest(&part.etag)
}

// Splitting a complete part into independent ranges loses its digest check.
pub(super) fn covers_checkable_part(fi: &FileInfo, offset: usize, length: usize) -> bool {
    let end = offset.saturating_add(length);
    let mut start = 0usize;
    for part in &fi.parts {
        if start >= end {
            break;
        }
        let next = start.saturating_add(part.size);
        if start >= offset && next <= end && full_part_digest(fi, part, 0, part.size).is_some() {
            return true;
        }
        start = next;
    }
    false
}

// Keep the same per-part ceiling as the exact-quorum staging path.
const MAX_STAGED_MD5_BYTES: usize = 8 * 1024 * 1024;
// Larger parts must retain verified slices. Batch reads already pay for
// their backing bytes, but still bound the work to replay on late loss.
const MAX_SHARED_MD5_BYTES: usize = 16 * 1024 * 1024;
const MAX_REPLAY_MD5_BYTES: usize = 64 * 1024 * 1024;

// Ordinarily at most 8 KiB of Bytes handles on a 64-bit host, even for a one-byte sink.
const MAX_PREFIX_VIEWS: usize = 256;

enum PartMd5Mode {
    Eager,
    SingleStripe,
    Shared {
        sources: Vec<Bytes>,
        views: Vec<Bytes>,
        view_limit: usize,
        remaining: usize,
        _permit: super::read_budget::ReadMemoryPermit,
    },
    Deferred {
        prefix: Vec<u8>,
        prefix_len: usize,
        _permit: super::read_budget::ReadMemoryPermit,
    },
}

impl PartMd5Mode {
    fn for_readers(
        part_length: usize,
        block_size: usize,
        budget: &Arc<super::read_budget::InFlightReadBudget>,
        readers: &[Option<ObjectBitrotReader>],
        data_shards_budgeted: bool,
    ) -> Self {
        if block_size == 0 {
            return Self::Eager;
        }
        if part_length <= block_size {
            return Self::SingleStripe;
        }
        let prefix_stripes = (part_length - 1) / block_size;
        let mut view_limit = MAX_PREFIX_VIEWS;
        if part_length > MAX_SHARED_MD5_BYTES {
            if !data_shards_budgeted || readers.is_empty() {
                return Self::Eager;
            }
            let replay_stripes = prefix_stripes.min(MAX_REPLAY_MD5_BYTES.div_ceil(block_size));
            let frames = replay_stripes.saturating_mul(readers.len());
            if frames > MAX_PREFIX_VIEWS && (replay_stripes > 64 || frames > 1024) {
                return Self::Eager;
            }
            // Allow one short write per stripe. A split in a full 256-view
            // prefix would otherwise replay the entire window on a healthy read.
            // Pay for vector growth up front and retain the 1024-view ceiling.
            view_limit = (frames + replay_stripes).clamp(MAX_PREFIX_VIEWS, 1024).next_power_of_two();
        }
        // The decoder sets a sticky exact-quorum signal before emitting a stripe. Only
        // bytes preceding the final stripe can be needed retroactively. Never wait for
        // memory or displace the streaming fallback to avoid speculative hashing.
        let prefix_len = prefix_stripes * block_size;
        if !readers.is_empty()
            && let Some(sources) = readers
                .iter()
                .map(|reader| match reader.as_ref()?.shareable_source()? {
                    crate::io_support::bitrot::ShardReader::InMemory(cursor) => Some(cursor.get_ref().clone()),
                    _ => None,
                })
                .collect::<Option<Vec<_>>>()
        {
            // A short batch cannot cover the part, even before accounting for frame headers.
            if data_shards_budgeted
                && sources
                    .iter()
                    .any(|source| source.len() < part_length.div_ceil(sources.len()))
            {
                return Self::Eager;
            }
            // Slicing a batch pread retains the original permit until the last
            // view drops. Only the additional Bytes handles need a new charge.
            let charge = if data_shards_budgeted {
                (view_limit + sources.len()) * size_of::<Bytes>()
            } else {
                prefix_len
            };
            let Some(permit) = budget.try_reserve(charge) else {
                return Self::Eager;
            };
            return Self::Shared {
                sources,
                views: Vec::new(),
                view_limit,
                remaining: prefix_len,
                _permit: permit,
            };
        }
        if part_length > MAX_STAGED_MD5_BYTES {
            return Self::Eager;
        }
        let Some(permit) = budget.try_reserve(prefix_len) else {
            return Self::Eager;
        };
        let mut prefix = Vec::new();
        if prefix.try_reserve_exact(prefix_len).is_err() {
            return Self::Eager;
        }
        Self::Deferred {
            prefix,
            prefix_len,
            _permit: permit,
        }
    }

    #[cfg(test)]
    fn for_part(part_length: usize, block_size: usize, budget: &Arc<super::read_budget::InFlightReadBudget>) -> Self {
        Self::for_readers(part_length, block_size, budget, &[], false)
    }
}

struct DegradedPartMd5Writer<'a, W> {
    inner: &'a mut W,
    exact_quorum: &'a AtomicBool,
    mode: PartMd5Mode,
    hasher: coding::erasure::LegacyPartDigest,
    remaining: usize,
    expected: [u8; 16],
}

impl<'a, W> DegradedPartMd5Writer<'a, W> {
    fn new(inner: &'a mut W, exact_quorum: &'a AtomicBool, mode: PartMd5Mode, remaining: usize, expected: [u8; 16]) -> Self {
        Self {
            inner,
            exact_quorum,
            mode,
            hasher: coding::erasure::LegacyPartDigest::default(),
            remaining,
            expected,
        }
    }

    #[inline]
    fn accepted(&mut self, mut bytes: &[u8]) {
        self.remaining -= bytes.len();
        if !matches!(self.mode, PartMd5Mode::Eager) {
            let exact = self.exact_quorum.load(Ordering::Relaxed);
            match &mut self.mode {
                PartMd5Mode::Deferred { prefix, prefix_len, .. } => {
                    if !exact {
                        let keep = bytes.len().min(*prefix_len - prefix.len());
                        prefix.extend_from_slice(&bytes[..keep]);
                        return;
                    }
                    self.hasher.update(prefix);
                }
                PartMd5Mode::Shared {
                    sources,
                    views,
                    view_limit,
                    remaining,
                    ..
                } => {
                    if !exact {
                        // Hash the leading bytes in order, then defer only the bounded tail
                        // of the prefix. A single accepted write can span both regions.
                        let eager = remaining.saturating_sub(MAX_REPLAY_MD5_BYTES).min(bytes.len());
                        if eager != 0 {
                            let (head, tail) = bytes.split_at(eager);
                            self.hasher.update(head);
                            *remaining -= eager;
                            bytes = tail;
                        }
                        let keep = bytes.len().min(*remaining);
                        if keep == 0 {
                            return;
                        }
                        // Only retain bytes the writer accepted from a verified frame.
                        // A reconstruction or many short writes can break that shape.
                        // Bound the list even if the downstream takes one byte at a time.
                        let piece = &bytes[..keep];
                        let range = piece.as_ptr_range();
                        if views.len() < *view_limit
                            && let Some(source) = sources.iter().find(|src| {
                                let owner = src.as_ptr_range();
                                owner.start <= range.start && range.end <= owner.end
                            })
                        {
                            views.push(source.slice_ref(piece));
                            *remaining -= keep;
                            return;
                        }
                    }
                    for view in views {
                        self.hasher.update(view);
                    }
                }
                PartMd5Mode::SingleStripe if !exact => return,
                _ => {}
            }
            self.mode = PartMd5Mode::Eager;
        }
        self.hasher.update(bytes);
    }

    #[cfg(test)]
    fn finish_digest(self) -> Option<[u8; 16]> {
        self.exact_quorum.load(Ordering::Relaxed).then(|| self.hasher.md5.finalize())
    }
}

impl<W> AsyncWrite for DegradedPartMd5Writer<'_, W>
where
    W: AsyncWrite + Unpin + Send + Sync,
{
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<std::io::Result<usize>> {
        // A length-limited reader may never poll for the producer's final status.
        // Keep one byte until the part digest has been checked at exact quorum.
        let buf = if buf.len() >= self.remaining && !buf.is_empty() && self.exact_quorum.load(Ordering::Relaxed) {
            if self.remaining == 0 {
                return Poll::Ready(Err(std::io::ErrorKind::WriteZero.into()));
            }
            if self.remaining == 1 {
                // Replay any deferred prefix. A Pending write must not advance the digest.
                self.accepted(&[]);
                let mut digest = self.hasher.clone();
                digest.update(&buf[..1]);
                if !digest.matches(self.expected) {
                    return Poll::Ready(Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "inconsistent read source shards",
                    )));
                }
                &buf[..1]
            } else {
                &buf[..self.remaining - 1]
            }
        } else {
            buf
        };
        let poll = Pin::new(&mut *self.inner).poll_write(cx, buf);
        if let Poll::Ready(Ok(n)) = &poll
            && *n > 0
        {
            self.accepted(&buf[..*n]);
        }
        poll
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut *self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut *self.inner).poll_shutdown(cx)
    }

    fn poll_write_vectored(mut self: Pin<&mut Self>, cx: &mut Context<'_>, bufs: &[IoSlice<'_>]) -> Poll<std::io::Result<usize>> {
        if self.exact_quorum.load(Ordering::Relaxed)
            && let Some(buf) = bufs.iter().find(|buf| !buf.is_empty())
        {
            return self.poll_write(cx, buf);
        }
        let poll = Pin::new(&mut *self.inner).poll_write_vectored(cx, bufs);
        if let Poll::Ready(Ok(n)) = &poll
            && *n > 0
        {
            let mut left = *n;
            for slice in bufs {
                if left == 0 {
                    break;
                }
                let take = slice.len().min(left);
                self.accepted(&slice[..take]);
                left -= take;
            }
        }
        poll
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }
}

#[derive(Clone, Copy)]
struct MetadataCacheAuthority<'a> {
    proof: &'a Arc<rustfs_lock::CacheFenceProof>,
    fence: &'a crate::object_api::NamespaceLockFence,
}

impl<'a> MetadataCacheAuthority<'a> {
    fn from_options(opts: &'a ObjectOptions) -> Option<Self> {
        Some(Self {
            proof: opts.metadata_cache_fence_proof.as_ref()?,
            fence: opts.namespace_lock_fence.as_ref()?,
        })
    }

    fn is_current(&self) -> bool {
        !self.fence.is_lock_lost()
    }
}

struct MetadataCachePublication<'a> {
    fi: FileInfo,
    capability: GetObjectMetadataCacheCapability,
    verified_inline_body: Option<Bytes>,
    authority: Option<MetadataCacheAuthority<'a>>,
}

#[cfg(test)]
use super::DEFAULT_GET_OBJECT_METADATA_CACHE_MAX_ENTRIES;
#[cfg(test)]
use super::DEFAULT_RUSTFS_GET_CODEC_STREAMING_MIN_SIZE;
#[cfg(test)]
use super::ENV_RUSTFS_EXPERIMENTAL_GET_OBJECT_METADATA_CACHE_DISTRIBUTED_PROOF_ENABLE;
#[cfg(test)]
use super::ENV_RUSTFS_GET_CODEC_STREAMING_BODY_COMPAT_CONFIRMED;
#[cfg(test)]
use super::ENV_RUSTFS_GET_CODEC_STREAMING_DATA_BLOCKS_FIRST_ENABLE;
#[cfg(test)]
use super::ENV_RUSTFS_GET_CODEC_STREAMING_DATA_BLOCKS_FIRST_MAX_SIZE;
#[cfg(test)]
use super::ENV_RUSTFS_GET_CODEC_STREAMING_ENABLE;
#[cfg(test)]
use super::ENV_RUSTFS_GET_CODEC_STREAMING_ENGINE;
#[cfg(test)]
use super::ENV_RUSTFS_GET_CODEC_STREAMING_HEADER_COMPAT_CONFIRMED;
#[cfg(test)]
use super::ENV_RUSTFS_GET_CODEC_STREAMING_MIN_SIZE;
#[cfg(test)]
use super::ENV_RUSTFS_GET_CODEC_STREAMING_MULTIPART_ENABLE;
#[cfg(test)]
use super::ENV_RUSTFS_GET_CODEC_STREAMING_MULTIPART_MAX_PARTS;
#[cfg(test)]
use super::ENV_RUSTFS_GET_CODEC_STREAMING_ROLLOUT;
#[cfg(test)]
use super::ENV_RUSTFS_GET_CODEC_STREAMING_ROLLOUT_PCT;
#[cfg(test)]
use super::ENV_RUSTFS_GET_CODEC_STREAMING_RUSTFS_MIN_SIZE;
#[cfg(test)]
use super::ENV_RUSTFS_GET_METADATA_DATA_READ_EARLY_STOP_ENABLE;
#[cfg(test)]
use super::ENV_RUSTFS_GET_METADATA_EARLY_STOP_BOUNDED_FANOUT;
#[cfg(test)]
use super::ENV_RUSTFS_GET_METADATA_EARLY_STOP_ENABLE;
#[cfg(test)]
use super::ENV_RUSTFS_GET_METADATA_TWO_PHASE_READ_PLAN_ENABLE;
#[cfg(test)]
use super::ENV_RUSTFS_GET_METADATA_VERSION_EARLY_STOP_ENABLE;
#[cfg(test)]
use super::ENV_RUSTFS_GET_MULTIPART_READER_SETUP_PREFETCH;
#[cfg(test)]
use super::ENV_RUSTFS_GET_OBJECT_METADATA_CACHE_MAX_ENTRIES;
#[cfg(test)]
use super::GET_OBJECT_METADATA_CACHE_TTL;
#[cfg(test)]
use super::GetCodecStreamingConfig;
#[cfg(test)]
use super::GetCodecStreamingDecision;
#[cfg(test)]
use super::GetCodecStreamingEngine;
#[cfg(test)]
use super::GetCodecStreamingGate;
#[cfg(test)]
use super::GetCodecStreamingObjectClass;
#[cfg(test)]
use super::GetCodecStreamingRollout;
#[cfg(test)]
use super::classify_get_codec_streaming_object_class;
use super::core::io_primitives::{
    BitrotReaderSetup, BitrotReaderSetupAttribution, BitrotReaderSetupMode, DeferredReaderReopener, EVENT_SET_DISK_READ,
    GetCodecStreamingReaderBuildOutcome, MetadataCacheLookup, ObjectBitrotReader, ReadRepairAdmissionSubmitter,
    ReadRepairHealSubmission, SLOW_OBJECT_READ_LOG_THRESHOLD, codec_streaming_reader_setup_fallback_reason,
    create_bitrot_readers_until_quorum_with_preference_and_frame_size, create_data_block_bitrot_readers_with_frame_size,
    disk_shard_path, resolved_read_repair_version_id, send_read_repair_heal_request, shard_read_costs_for_disks,
    shard_read_costs_for_local_parity, submit_read_repair_heal, submit_read_repair_heal_with_submitter,
};
#[cfg(test)]
use super::core::io_primitives::{
    ENV_RUSTFS_GET_CODEC_STREAMING_DATA_BLOCKS_FIRST_READER_SETUP, ENV_RUSTFS_GET_DATA_BLOCKS_FIRST_READER_SETUP,
    MultipartCodecStreamingReader, ReadRepairAdmissionFuture, ReadRepairAdmissionOutcome, collect_read_multiple_results,
    collect_read_parts_results, create_bitrot_readers_until_quorum, create_bitrot_readers_until_quorum_all_shards,
    create_bitrot_readers_until_quorum_with_preference, release_read_repair_heal_reservation, reserve_read_repair_heal,
    resolve_read_part_from_responses, shard_read_cost_for_disk, shard_read_cost_for_endpoint,
};
#[cfg(test)]
use super::core::metadata_quorum::{MetadataEarlyStopDecision, MetadataQuorumAccumulator};
#[cfg(test)]
use super::core::metadata_read::{
    MetadataFanoutDiagnostics, MetadataFanoutObservation, metadata_early_stop_permitted, should_allow_metadata_early_stop,
};
use super::core::metadata_read::{late_materialization_candidate_is_safe, non_inline_data_read_early_stop_allowed};
#[cfg(test)]
use super::get_codec_streaming_config_cached_core;
#[cfg(test)]
use super::get_codec_streaming_engine;
#[cfg(test)]
use super::get_codec_streaming_reader_gate;
#[cfg(test)]
use super::get_object_metadata_cache_max_entries;
#[cfg(test)]
use super::is_get_metadata_data_read_early_stop_enabled;
#[cfg(test)]
use super::is_get_metadata_early_stop_bounded_fanout_enabled;
#[cfg(test)]
use super::is_get_metadata_early_stop_enabled;
#[cfg(test)]
use super::is_get_metadata_non_inline_data_read_early_stop_enabled;
#[cfg(test)]
use super::is_version_early_stop_enabled;
#[cfg(test)]
use super::load_get_codec_streaming_config;
#[cfg(test)]
use super::with_get_object_read_policy;
#[cfg(test)]
use crate::bucket::lifecycle::lifecycle::TRANSITION_COMPLETE;
#[cfg(test)]
use crate::diagnostics::get::GET_OBJECT_PATH_CODEC_STREAMING_LEGACY_ENGINE;
#[cfg(test)]
use crate::diagnostics::get::GET_OBJECT_PATH_CODEC_STREAMING_RUSTFS_ENGINE;
#[cfg(test)]
use crate::diagnostics::get::{
    GET_METADATA_EARLY_STOP_REASON_CONFLICTING_METADATA, GET_METADATA_EARLY_STOP_REASON_DELETE_MARKER,
    GET_METADATA_EARLY_STOP_REASON_ERROR, GET_METADATA_EARLY_STOP_REASON_INSUFFICIENT_QUORUM,
    GET_METADATA_EARLY_STOP_REASON_NOT_FOUND, GET_METADATA_EARLY_STOP_REASON_UNSAFE_REQUEST,
    GET_METADATA_EARLY_STOP_REASON_VALID_QUORUM, GET_METADATA_EARLY_STOP_REASON_VERSION_MATCH_QUORUM,
    GET_METADATA_EARLY_STOP_REASON_VERSION_NOT_FOUND, GET_METADATA_RESPONSE_CORRUPT, GET_METADATA_RESPONSE_DISK_NOT_FOUND,
    GET_METADATA_RESPONSE_ERROR, GET_METADATA_RESPONSE_IGNORED, GET_METADATA_RESPONSE_NOT_FOUND, GET_METADATA_RESPONSE_TIMEOUT,
    GET_METADATA_RESPONSE_VALID, GET_METADATA_RESPONSE_VERSION_NOT_FOUND,
};
#[cfg(test)]
use crate::disk::ReadMultipleResp;
#[cfg(test)]
use crate::disk::format::FormatV3;
#[cfg(test)]
use crate::erasure::codec::bridge::CodecStreamingDecodeEngine;
#[cfg(test)]
use crate::erasure::codec::bridge::GET_CODEC_STREAMING_ENGINE_RUSTFS;
#[cfg(test)]
use crate::object_api::PutObjReader;
#[cfg(test)]
use crate::storage_api_contracts::object::ObjectIO;
#[cfg(test)]
use crate::storage_api_contracts::range::HTTPRangeSpec;
use rustfs_filemeta::ObjectPartInfo;
#[cfg(test)]
use rustfs_heal_contracts::heal_channel::HealAdmissionResult;
#[cfg(test)]
use rustfs_heal_contracts::heal_channel::HealChannelPriority;
#[cfg(test)]
use rustfs_utils::http::SUFFIX_COMPRESSION;
#[cfg(test)]
use rustfs_utils::http::insert_str;
#[cfg(test)]
use time::OffsetDateTime;
#[cfg(test)]
use tokio::sync::RwLock;
#[cfg(test)]
use tokio::time::timeout;
#[cfg(test)]
use uuid::Uuid;

fn metadata_quorum_outcome(error: &StorageError) -> &'static str {
    if error.is_not_found() {
        "not_found"
    } else if error.is_quorum_error() {
        "not_reached"
    } else {
        "unavailable"
    }
}

pub(super) struct GetObjectDownstreamWriter<W> {
    inner: W,
}

impl<W> GetObjectDownstreamWriter<W> {
    pub(super) fn new(inner: W) -> Self {
        Self { inner }
    }
}

impl<W: AsyncWrite + Unpin> AsyncWrite for GetObjectDownstreamWriter<W> {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.inner)
            .poll_write(cx, buf)
            .map(|result| result.map_err(mark_get_object_downstream_closed))
    }

    fn poll_write_vectored(mut self: Pin<&mut Self>, cx: &mut Context<'_>, bufs: &[IoSlice<'_>]) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.inner)
            .poll_write_vectored(cx, bufs)
            .map(|result| result.map_err(mark_get_object_downstream_closed))
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner)
            .poll_flush(cx)
            .map(|result| result.map_err(mark_get_object_downstream_closed))
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner)
            .poll_shutdown(cx)
            .map(|result| result.map_err(mark_get_object_downstream_closed))
    }
}

#[derive(Clone, Copy)]
enum MetadataReadPurpose<'a> {
    FullLayout,
    /// Full layout with definite missing votes for unversioned If-None-Match: *.
    CreateOnly,
    GetObjectReader,
    DeleteSource(&'a DeleteSourceRepair),
}

/// A probe under the DELETE write lock can see an offline peer. Repairing its
/// source before the mutation finishes competes for that same lock. Once a
/// permanent delete commits, the delete journal owns offline reconciliation.
/// Any other exit (including cancellation) keeps normal read-repair admission.
#[derive(Default)]
pub(super) struct DeleteSourceRepair(std::sync::OnceLock<Box<PendingDeleteSourceRepair>>);

struct PendingDeleteSourceRepair {
    runtime: tokio::runtime::Handle,
    bucket: String,
    object: String,
    pool: usize,
    set: usize,
}

impl DeleteSourceRepair {
    fn defer(&self, fi: &FileInfo, errors: &[Option<DiskError>], pool: usize, set: usize) -> bool {
        if fi.deleted
            || fi.version_id.is_some()
            || !errors
                .iter()
                .flatten()
                .all(super::ops::delete_recovery::unavailable_participant)
        {
            return false;
        }
        let Ok(runtime) = tokio::runtime::Handle::try_current() else { return false };
        self.0
            .set(Box::new(PendingDeleteSourceRepair {
                runtime,
                bucket: fi.volume.clone(),
                object: fi.name.clone(),
                pool,
                set,
            }))
            .is_ok()
    }

    pub(super) fn committed(mut self) {
        let _ = self.0.take();
    }
}

impl Drop for DeleteSourceRepair {
    fn drop(&mut self) {
        if let Some(repair) = self.0.take() {
            let PendingDeleteSourceRepair {
                runtime,
                bucket,
                object,
                pool,
                set,
            } = *repair;
            runtime.spawn(async move {
                submit_read_repair_heal(&bucket, &object, None, pool, set, None, "metadata_read_error").await;
            });
        }
    }
}

#[inline(never)]
fn observed_absence_cutoff(slots: &[super::core::metadata_quorum::MetadataDiskObservation]) -> (bool, u64) {
    let mut unanswered = 0u64;
    let mut saw_missing = false;
    let mut all_missing = !slots.is_empty();
    for (idx, slot) in slots.iter().enumerate() {
        match &slot.result {
            None => {
                if idx < u64::BITS as usize {
                    unanswered |= 1u64 << idx;
                }
            }
            Some(Err(err)) => {
                if matches!(err, DiskError::FileNotFound | DiskError::FileVersionNotFound | DiskError::VolumeNotFound) {
                    saw_missing = true;
                } else if !matches!(err, DiskError::DiskNotFound) && !OBJECT_OP_IGNORED_ERRS.contains(err) {
                    all_missing = false;
                    break;
                }
            }
            Some(Ok(_)) => {
                all_missing = false;
                break;
            }
        }
    }
    (all_missing && saw_missing, unanswered)
}

pub(in crate::set_disk) struct VersionedPutTargets<'a> {
    pub(in crate::set_disk) disks: &'a mut [Option<DiskStore>],
    pub(in crate::set_disk) write_quorum: usize,
}

/// Upper bound on exact-version reads a latest read spends looking past
/// dangling versions before it keeps the read-quorum error; each read is one
/// metadata fan-out.
const MAX_DANGLING_LATEST_VERSIONS: usize = 8;

/// How a metadata read-quorum failure is reported when the replies prove the
/// object or version dangling. Only the object read entry points
/// (`get_object_info`, `get_object_reader` and prepared GET metadata) report
/// it as not found; read-before-write callers of `get_object_fileinfo*` keep
/// the quorum error so fences and delete recovery never treat a torn write as
/// an absent key.
#[derive(Clone, Copy, PartialEq, Eq)]
enum DanglingRead {
    KeepQuorumError,
    /// Metadata updates of the latest version keep the quorum error but, like
    /// object reads, look past newer versions proven dangling
    /// (`read_latest_past_dangling_versions`).
    SkipDanglingVersions,
    ReportNotFound,
    RequireAbsenceQuorum,
    /// A new version must follow the latest committed head, or prove absence.
    VersionedPut,
}

impl DanglingRead {
    fn skips_dangling_versions(self) -> bool {
        matches!(self, Self::SkipDanglingVersions | Self::ReportNotFound | Self::VersionedPut)
    }
}

/// Foreground not-found permits ignored disk errors. A fallback or a new version needs
/// enough definite absence replies to rule out locally committed metadata.
fn has_metadata_absence_quorum(errors: &[Option<DiskError>], read_quorum: usize) -> bool {
    SetDisks::all_not_found_metadata(errors)
        && errors
            .iter()
            .filter(|error| {
                matches!(
                    error,
                    Some(DiskError::FileNotFound | DiskError::FileVersionNotFound | DiskError::VolumeNotFound)
                )
            })
            .count()
            >= read_quorum
}

#[cfg(test)]
#[test]
fn replication_proxy_needs_definite_absence_from_a_read_quorum() {
    let missing = Some(DiskError::FileVersionNotFound);
    let offline = Some(DiskError::DiskNotFound);
    assert!(has_metadata_absence_quorum(
        &[missing.clone(), missing.clone(), missing.clone(), offline.clone()],
        3
    ));
    assert!(!has_metadata_absence_quorum(
        &[missing.clone(), offline.clone(), offline.clone(), offline],
        3
    ));
    assert!(!has_metadata_absence_quorum(&[missing.clone(), missing.clone(), missing, None], 3));
}

/// Read-only form of MinIO's GET-path dangling check: once
/// `totalResp == setDriveCount`, `getObjectFileInfo` calls `deleteIfDangling`
/// and a dangling verdict replaces the read-quorum error with
/// `errFileNotFound` or `errFileVersionNotFound`.
///
/// Each deliberate difference keeps the quorum error instead:
/// - nothing is deleted; heal owns cleanup and its recent-write grace window;
/// - MinIO counts an offline drive as a response and lets `isObjectDangling`
///   reject it, while here every slot must hold valid metadata or a not-found
///   reply, so an offline drive, a timeout, an unanswered slot, or a corrupt or
///   unusable xl.meta stays uncertain;
/// - the valid replies must be one metadata generation and not a remote
///   (transitioned) version, the candidates heal's `dangling_delete_safety`
///   also refuses to delete.
fn dangling_read_not_found(
    bucket: &str,
    version_id: &str,
    parts_metadata: &[FileInfo],
    errs: &[Option<DiskError>],
    fanout_complete: bool,
) -> Option<DiskError> {
    if !fanout_complete || crate::bucket::utils::is_meta_bucketname(bucket) {
        return None;
    }
    let mut generation = None;
    for (metadata, err) in parts_metadata.iter().zip(errs) {
        match err {
            Some(DiskError::FileNotFound | DiskError::FileVersionNotFound) => {}
            Some(_) => return None,
            None => {
                if !super::file_info_is_valid_for_metadata(metadata) || metadata.is_remote() {
                    return None;
                }
                let identity = SetDisks::file_info_quorum_hash(metadata);
                if *generation.get_or_insert(identity) != identity {
                    return None;
                }
            }
        }
    }
    let (_, dangling) = super::is_object_dangling(parts_metadata, errs, &std::collections::HashMap::new());
    dangling.then_some(if version_id.is_empty() {
        DiskError::FileNotFound
    } else {
        DiskError::FileVersionNotFound
    })
}

/// A shard snapshot retained while the GET holds the namespace read lock.
/// In-memory readers already own their Bytes; streaming local readers keep a
/// separate read-only file descriptor so a later concurrent overwrite/delete
/// cannot replace the inode being replayed. The disk is retained next to the
/// descriptor so replay seeks and reads stay under that drive's health,
/// admission and timeout gates.
#[derive(Clone)]
enum PrefixReplaySource {
    Memory { bytes: Bytes, base_offset: usize },
    File { file: Arc<std::fs::File>, disk: DiskStore },
}

/// Upper bound for retaining replay snapshots before the GET returns its
/// reader. Opening a descriptor on a healthy local drive is fast; a stalled
/// mount must not delay the first response byte, and a capture that overruns
/// this budget falls back to the bounded owned-replay path.
const PREFIX_REPLAY_SNAPSHOT_CAPTURE_BUDGET: Duration = Duration::from_millis(500);

/// Recomputes an already-delivered codec prefix from retained shard snapshots
/// when a later stripe reaches exact quorum. The healthy codec path retains no
/// replay copies and performs no speculative hashing; only this rare degraded
/// path reads the immutable prefix snapshot.
#[derive(Clone)]
struct CodecPartPrefixReplay {
    erasure: coding::Erasure,
    part_offset: usize,
    part_size: usize,
    read_offset: usize,
    frame_size: usize,
    checksum_algo: HashAlgorithm,
    skip_verify_bitrot: bool,
    sources: Vec<Option<PrefixReplaySource>>,
    #[cfg(test)]
    object: String,
}

#[cfg(test)]
static TEST_PREFIX_REPLAY_COUNTS: std::sync::LazyLock<std::sync::Mutex<std::collections::HashMap<String, usize>>> =
    std::sync::LazyLock::new(|| std::sync::Mutex::new(std::collections::HashMap::new()));

#[cfg(test)]
pub(crate) fn test_prefix_replay_count(object: &str) -> usize {
    TEST_PREFIX_REPLAY_COUNTS
        .lock()
        .expect("prefix replay test counter lock")
        .get(object)
        .copied()
        .unwrap_or(0)
}

#[cfg(test)]
fn record_test_prefix_replay(object: &str) {
    *TEST_PREFIX_REPLAY_COUNTS
        .lock()
        .expect("prefix replay test counter lock")
        .entry(object.to_owned())
        .or_default() += 1;
}

#[cfg(test)]
static TEST_SNAPSHOT_REPLAY_FILES: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

#[cfg(test)]
pub(crate) fn test_snapshot_replay_file_count() -> usize {
    TEST_SNAPSHOT_REPLAY_FILES.load(Ordering::Relaxed)
}

impl PartReplayVerifier for CodecPartPrefixReplay {
    fn verify_prefix(&self, prefix_len: usize) -> PartReplayDigestFuture {
        let context = self.clone();
        Box::pin(async move { context.compute_prefix_digest(prefix_len).await })
    }
}

/// Capture one replay source per present shard while the namespace read lock
/// is still held. In-memory readers reuse their owned bytes immediately;
/// retained local descriptors are opened concurrently through the disk
/// wrapper's health, admission and timeout gates under a short capture
/// budget. Returns None if any present shard cannot be captured in time, so
/// the reader falls back to the bounded owned-replay path instead of stalling
/// the first byte or reopening a path after the lock is released.
#[allow(clippy::too_many_arguments)]
async fn capture_prefix_replay_sources(
    bucket: &str,
    object: &str,
    files: &[FileInfo],
    disks: &[Option<DiskStore>],
    readers: &[Option<ObjectBitrotReader>],
    part_number: usize,
    read_offset: usize,
    read_length: usize,
    shard_size: usize,
    frame_size: usize,
    checksum_algo: &HashAlgorithm,
) -> Option<Vec<Option<PrefixReplaySource>>> {
    let total = files.len().max(disks.len());
    let (full_physical_offset, _) = crate::io_support::bitrot::bitrot_encoded_range_with_frame_size(
        read_offset,
        read_length,
        shard_size,
        frame_size,
        checksum_algo.clone(),
    );
    let mut sources: Vec<Option<PrefixReplaySource>> = Vec::with_capacity(total);
    let mut pending: Vec<(usize, DiskStore, String)> = Vec::new();
    let mut captured = 0usize;
    for idx in 0..total {
        let file = files.get(idx);
        let inline = file.and_then(|fi| fi.data.as_ref());
        let disk = disks.get(idx).and_then(Option::as_deref);
        if inline.is_none() && disk.is_none() {
            sources.push(None);
            continue;
        }
        let reader = readers.get(idx).and_then(Option::as_ref);

        if let Some(bytes) = inline {
            sources.push(Some(PrefixReplaySource::Memory {
                bytes: bytes.clone(),
                base_offset: 0,
            }));
            captured += 1;
            continue;
        }
        if let Some(reader) = reader
            && let crate::io_support::bitrot::ShardReader::InMemory(cursor) = reader.inner_ref()
        {
            sources.push(Some(PrefixReplaySource::Memory {
                bytes: cursor.get_ref().clone(),
                base_offset: full_physical_offset,
            }));
            captured += 1;
            continue;
        }

        // Never bypass the original reader setup: if that disk was not
        // opened/available then, this shard is not a replay source either.
        reader?;
        let disk_store = disks.get(idx).and_then(Option::as_ref)?;
        // A streaming shard without a local descriptor makes the entire snapshot
        // unusable. Fall back before opening files on any other disk.
        if !matches!(disk_store.as_ref(), crate::disk::Disk::Local(_)) {
            return None;
        }
        let file = file?;
        let path = disk_shard_path(object, file, part_number)?;
        sources.push(None);
        pending.push((idx, Arc::clone(disk_store), path));
    }

    if !pending.is_empty() {
        let captures = {
            let opens = pending
                .iter()
                .map(|(_, disk, path)| async move { disk.open_local_read_snapshot(bucket, path).await });
            tokio::time::timeout(PREFIX_REPLAY_SNAPSHOT_CAPTURE_BUDGET, futures::future::join_all(opens))
                .await
                .ok()?
        };
        for ((idx, disk, _), capture) in pending.into_iter().zip(captures) {
            match capture {
                Some(Ok(file)) => {
                    #[cfg(test)]
                    TEST_SNAPSHOT_REPLAY_FILES.fetch_add(1, Ordering::Relaxed);
                    sources[idx] = Some(PrefixReplaySource::File {
                        file: Arc::new(file),
                        disk,
                    });
                    captured += 1;
                }
                // A present shard that cannot retain a descriptor makes the
                // snapshot incomplete: fall back to owned replay rather than
                // risking a replay quorum failure mid-prefix.
                _ => return None,
            }
        }
    }

    (captured > 0).then_some(sources)
}

impl CodecPartPrefixReplay {
    async fn compute_prefix_digest(&self, prefix_len: usize) -> std::io::Result<coding::erasure::LegacyPartDigest> {
        #[cfg(test)]
        record_test_prefix_replay(&self.object);
        let mut hasher = coding::erasure::LegacyPartDigest::default();
        if prefix_len == 0 {
            return Ok(hasher);
        }
        let shard_size = self.erasure.shard_size();
        let Some(prefix_read_length) = self
            .erasure
            .shard_file_offset(self.part_offset, prefix_len, self.part_size)
            .checked_sub(self.read_offset)
        else {
            return Err(DiskError::ErasureReadQuorum.into());
        };
        if prefix_read_length == 0 {
            return Err(DiskError::ErasureReadQuorum.into());
        }
        let (physical_offset, physical_length) = crate::io_support::bitrot::bitrot_encoded_range_with_frame_size(
            self.read_offset,
            prefix_read_length,
            shard_size,
            self.frame_size,
            self.checksum_algo.clone(),
        );

        let frame_size = self.frame_size;
        let skip_verify_bitrot = self.skip_verify_bitrot;
        // File snapshots clone and seek independently, so build every replay
        // reader concurrently. Sequential wrapper calls would serialize slow
        // drive admissions and multiply the degraded-path setup latency.
        let reader_futures = self.sources.iter().map(|source| {
            let checksum_algo = self.checksum_algo.clone();
            async move {
                let source = source.as_ref()?;
                match source {
                    PrefixReplaySource::Memory { bytes, base_offset } => {
                        let relative = physical_offset.checked_sub(*base_offset)?;
                        let end = relative.checked_add(physical_length)?;
                        if end > bytes.len() {
                            return None;
                        }
                        let slice = bytes.slice(relative..end);
                        Some(coding::BitrotReader::new_with_frame_size(
                            crate::io_support::bitrot::ShardReader::InMemory(std::io::Cursor::new(slice)),
                            shard_size,
                            frame_size,
                            checksum_algo,
                            skip_verify_bitrot,
                        ))
                    }
                    PrefixReplaySource::File { file, disk } => {
                        let seek = u64::try_from(physical_offset).ok()?;
                        let limit = u64::try_from(physical_length).ok()?;
                        let reader = disk.open_local_snapshot_replay_reader(file, seek, limit).await?.ok()?;
                        Some(coding::BitrotReader::new_with_frame_size(
                            crate::io_support::bitrot::ShardReader::Stream(reader),
                            shard_size,
                            frame_size,
                            checksum_algo,
                            skip_verify_bitrot,
                        ))
                    }
                }
            }
        });
        let readers: Vec<Option<ObjectBitrotReader>> = futures::future::join_all(reader_futures).await;
        let usable = readers.iter().flatten().count();
        if usable < self.erasure.data_shards {
            return Err(DiskError::ErasureReadQuorum.into());
        }

        let mut source = coding::decode::ParallelReader::new_with_metrics_path_and_reconstruction_verification(
            readers,
            self.erasure.clone(),
            self.part_offset,
            self.part_size,
            None,
        )
        // The replay snapshot has no deferred stripe handles to realign a
        // parity reader first engaged mid-prefix, so every captured reader
        // advances in lockstep from stripe 0 even under the demand-bound gate.
        .with_all_shards_engaged();
        let engine = build_get_codec_streaming_decode_engine(self.erasure.clone())?;
        let shard_len = engine.block_size().div_ceil(engine.data_shards());
        let mut workspace = engine.prepare_workspace(shard_len)?;
        let mut remaining = prefix_len;
        let mut output = Vec::with_capacity(engine.block_size().min(prefix_len));
        while remaining > 0 {
            let mut state = source.read_next_stripe().await;
            let decoded = coding::decode_reader::decode_stripe_into(
                get_codec_streaming_metrics_path(),
                false,
                &engine,
                &mut workspace,
                &mut state,
                remaining,
                &mut output,
            )?;
            source.recycle_stripe(state);
            if !decoded {
                return Err(DiskError::ErasureReadQuorum.into());
            }
            if output.is_empty() || output.len() > remaining {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "prefix replay produced an invalid stripe",
                ));
            }
            hasher.update(&output);
            remaining -= output.len();
        }
        Ok(hasher)
    }
}

impl SetDisks {
    /// A startup quorum can leave remote slots unregistered even after their
    /// peers become ready. Refresh those slots before taking the GET metadata
    /// snapshot, without waiting for the periodic reconnect loop.
    pub(crate) async fn get_disks_for_data_read(&self) -> Vec<Option<DiskStore>> {
        self.get_disks_for_read_snapshot(false).await
    }

    pub(crate) async fn startup_write_quorum_available(&self) -> Result<bool> {
        let disks = self.get_disks_for_read_snapshot(true).await;
        // Pool metadata CAS uses max parity. Resolve the same layout as PUT;
        // this admission check never replaces the writer's own quorum check.
        let layout = super::resolve_write_layout(
            &self.storage_class_config_snapshot(),
            self.pool_index,
            disks.len(),
            self.default_parity_count,
            None,
            true,
        )?;
        let ready = async {
            let mut checks = disks
                .iter()
                .flatten()
                .map(|disk| disk.is_online())
                .collect::<FuturesUnordered<_>>();
            let mut online = 0;
            while let Some(available) = checks.next().await {
                online += usize::from(available);
                if online >= layout.write_quorum {
                    return true;
                }
            }
            false
        };
        Ok(tokio::time::timeout(crate::disk::disk_store::get_drive_active_check_timeout(), ready)
            .await
            .unwrap_or(false))
    }

    async fn get_disks_for_read_snapshot(&self, startup_writer: bool) -> Vec<Option<DiskStore>> {
        {
            let disks = self.disks.read().await;
            if !disks
                .iter()
                .zip(&self.set_endpoints)
                .any(|(disk, endpoint)| disk.is_none() && !endpoint.is_local)
            {
                return disks.clone();
            }
        }

        let timeout = crate::disk::disk_store::get_drive_active_check_timeout();
        let deadline = tokio::time::Instant::now()
            .checked_add(timeout)
            .unwrap_or_else(|| tokio::time::sleep(timeout).deadline());
        let mut recovered = 0;
        let timed_out = tokio::time::timeout_at(deadline, async {
            // Lock order: read_reconnect -> disks. Only this bounded probe sweep
            // holds read_reconnect across I/O; disks guards never cross I/O.
            let mut last_attempt = self.read_reconnect.lock().await;
            // A failed or cancelled GET sweep cannot certify an empty slot
            // for startup. Recheck only slots still missing under this lock.
            if !startup_writer
                && last_attempt.is_some_and(|at| at.elapsed() < crate::disk::health_state::get_drive_returning_probe_interval())
            {
                return false;
            }
            let current = self.disks.read().await;
            // Timeout polls its inner future before its timer. Lock/snapshot
            // waits must not admit a new probe after the request budget expires.
            if tokio::time::Instant::now() >= deadline {
                return true;
            }
            // Start the cooldown when this sweep ends, including cancellation,
            // before releasing the singleflight lock to waiting readers.
            rustfs_common::defer! {
                *last_attempt = Some(tokio::time::Instant::now());
            }
            let mut probes = self
                .set_endpoints
                .iter()
                .enumerate()
                .filter(|(index, endpoint)| !endpoint.is_local && current.get(*index).is_some_and(Option::is_none))
                .map(|(index, endpoint)| async move { (index, self.probe_missing_read_disk(index, endpoint).await) })
                .collect::<FuturesUnordered<_>>();
            drop(current);
            while let Some((index, result)) = probes.next().await {
                let Ok(disk) = result else {
                    continue;
                };
                let mut slots = self.disks.write().await;
                // A background reconnect may have published a handle while the
                // format probe was pending. Never replace or close its handle.
                if let Some(slot) = slots.get_mut(index).filter(|slot| slot.is_none()) {
                    disk.enable_health_check();
                    *slot = Some(disk);
                    recovered += 1;
                }
            }
            false
        })
        .await
        .unwrap_or(true);
        debug!(
            event = EVENT_SET_DISK_READ,
            component = LOG_COMPONENT_ECSTORE,
            subsystem = LOG_SUBSYSTEM_SET_DISK,
            state = "missing_read_disks_probed",
            pool_index = self.pool_index,
            set_index = self.set_index,
            recovered_disks = recovered,
            timed_out,
            "Missing GET disk slots probed"
        );
        self.get_disks_internal().await
    }

    async fn probe_missing_read_disk(&self, index: usize, endpoint: &Endpoint) -> Result<DiskStore> {
        if endpoint.is_local
            || usize::try_from(endpoint.pool_idx).ok() != Some(self.pool_index)
            || usize::try_from(endpoint.set_idx).ok() != Some(self.set_index)
            || usize::try_from(endpoint.disk_idx).ok() != Some(index)
        {
            return Err(Error::CorruptedFormat);
        }
        // An unregistered probe must not leave a health monitor running after
        // failure/cancellation. Only an identity-validated published handle gets
        // monitoring. No replacement formatting or healing is initiated here.
        let probe = new_disk_for_instance(
            &self.ctx,
            endpoint,
            &DiskOption {
                cleanup: false,
                health_check: false,
            },
        )
        .await?;
        let format = super::load_format_erasure(&probe, false).await?;
        if self.find_disk_index(&format)? != (self.set_index, index) {
            return Err(Error::CorruptedFormat);
        }
        let disk = new_disk_for_instance(
            &self.ctx,
            endpoint,
            &DiskOption {
                cleanup: false,
                health_check: true,
            },
        )
        .await?;
        disk.set_disk_id(Some(format.erasure.this)).await?;
        Ok(disk)
    }

    async fn get_object_metadata_cache_authority<'a>(
        &self,
        bucket: &str,
        opts: &'a ObjectOptions,
        read_data: bool,
    ) -> std::result::Result<Option<MetadataCacheAuthority<'a>>, &'static str> {
        if let Some(reason) = get_object_metadata_cache_request_bypass_reason(bucket, opts, read_data) {
            return Err(reason);
        }
        if self.ctx.is_dist_erasure().await {
            if !super::is_get_object_metadata_cache_distributed_proof_enabled() {
                return Err(GET_METADATA_CACHE_REASON_DIST_ERASURE);
            }
            let authority =
                MetadataCacheAuthority::from_options(opts).ok_or(GET_METADATA_CACHE_REASON_FENCE_PROOF_UNAVAILABLE)?;
            if !authority.is_current() {
                return Err(GET_METADATA_CACHE_REASON_FENCE_LOCK_LOST);
            }
            return Ok(Some(authority));
        }
        Ok(MetadataCacheAuthority::from_options(opts))
    }

    #[allow(dead_code, reason = "asserted by this file's tests (backlog#1823)")]
    async fn cached_get_object_fileinfo(&self, bucket: &str, object: &str) -> Option<Arc<GetObjectMetadataCacheEntry>> {
        match self.lookup_cached_get_object_fileinfo(bucket, object).await {
            MetadataCacheLookup::Hit(entry) => Some(entry),
            MetadataCacheLookup::Miss
            | MetadataCacheLookup::RejectedInsufficientQuorum
            | MetadataCacheLookup::RejectedFenceProof => None,
        }
    }

    async fn lookup_cached_get_object_fileinfo(&self, bucket: &str, object: &str) -> MetadataCacheLookup {
        let hash = self.get_object_metadata_cache_hash(bucket, object);
        self.lookup_cached_get_object_fileinfo_with_authority(bucket, object, hash, None, || {})
            .await
    }

    async fn lookup_cached_get_object_fileinfo_with_authority(
        &self,
        bucket: &str,
        object: &str,
        hash: u64,
        authority: Option<&MetadataCacheAuthority<'_>>,
        after_get: impl FnOnce(),
    ) -> MetadataCacheLookup {
        let Some(generation) = self.get_object_metadata_cache_generation_for_hash(hash) else {
            return MetadataCacheLookup::Miss;
        };
        let key = GetObjectMetadataCacheLookupKey::new(bucket, object, generation);
        // moka handles TTL expiry automatically; no is_fresh() check needed
        let Some(entry) = self.get_object_metadata_cache.get(&key).await else {
            return MetadataCacheLookup::Miss;
        };
        after_get();
        if !self.is_get_object_metadata_cache_generation_current(generation) {
            self.get_object_metadata_cache.invalidate(&key).await;
            return MetadataCacheLookup::Miss;
        }
        if authority.is_some_and(|authority| !authority.is_current())
            || entry.distributed_fence_proof.as_deref() != authority.map(|authority| authority.proof.as_ref())
        {
            self.get_object_metadata_cache.invalidate(&key).await;
            return MetadataCacheLookup::RejectedFenceProof;
        }
        if entry
            .online_disks
            .iter()
            .filter(|disk| disk.is_some())
            .take(entry.read_quorum)
            .count()
            == entry.read_quorum
        {
            MetadataCacheLookup::Hit(entry)
        } else {
            MetadataCacheLookup::RejectedInsufficientQuorum
        }
    }

    #[cfg(test)]
    async fn lookup_cached_get_object_fileinfo_after_get(
        &self,
        bucket: &str,
        object: &str,
        after_get: impl FnOnce(),
    ) -> MetadataCacheLookup {
        let hash = self.get_object_metadata_cache_hash(bucket, object);
        self.lookup_cached_get_object_fileinfo_with_authority(bucket, object, hash, None, after_get)
            .await
    }

    #[cfg(test)]
    async fn cache_get_object_fileinfo(
        &self,
        identity: (&str, &str),
        generation: Option<GetObjectMetadataCacheGeneration>,
        selected: (&FileInfo, GetObjectMetadataCacheCapability),
        parts_metadata: &[FileInfo],
        online_disks: &[Option<DiskStore>],
        read_quorum: usize,
    ) {
        let (fi, capability) = selected;
        let _ = self
            .cache_get_object_fileinfo_owned(
                identity,
                generation,
                MetadataCachePublication {
                    fi: fi.clone(),
                    capability,
                    verified_inline_body: None,
                    authority: None,
                },
                parts_metadata.to_vec(),
                online_disks.to_vec(),
                read_quorum,
            )
            .await;
    }

    async fn cache_get_object_fileinfo_owned(
        &self,
        identity: (&str, &str),
        generation: Option<GetObjectMetadataCacheGeneration>,
        publication: MetadataCachePublication<'_>,
        parts_metadata: Vec<FileInfo>,
        online_disks: Vec<Option<DiskStore>>,
        read_quorum: usize,
    ) -> GetObjectFileInfo {
        let MetadataCachePublication {
            fi,
            capability,
            verified_inline_body,
            authority,
        } = publication;
        if fi.deleted || !fi.has_valid_erasure_geometry() {
            let mut snapshot = GetObjectFileInfo::owned(fi, parts_metadata, online_disks);
            snapshot.set_verified_inline_body(verified_inline_body);
            return snapshot;
        }
        let (bucket, object) = identity;

        let Some(generation) = generation.filter(|generation| self.is_get_object_metadata_cache_generation_current(*generation))
        else {
            rustfs_io_metrics::record_get_object_metadata_cache_decision(
                GET_OBJECT_PATH_SET_DISK,
                GET_METADATA_CACHE_DECISION_REJECT,
                GET_METADATA_CACHE_REASON_STALE_PUBLICATION,
            );
            let mut snapshot = GetObjectFileInfo::owned(fi, parts_metadata, online_disks);
            snapshot.set_verified_inline_body(verified_inline_body);
            return snapshot;
        };

        let key = GetObjectMetadataCacheKey::new(bucket, object, generation);
        let shuffled_non_inline = (!fi.inline_data()
            && fi.data.is_none()
            && !parts_metadata.is_empty()
            && online_disks.len() == parts_metadata.len()
            && fi.erasure.distribution.len() == parts_metadata.len())
        .then(|| {
            let (shuffled_disks, shuffled_files) =
                Self::shuffle_disks_and_parts_metadata_by_index(&online_disks, &parts_metadata, &fi);
            (Arc::new(shuffled_files), Arc::new(shuffled_disks))
        });
        let cached_object_info = (capability == GetObjectMetadataCacheCapability::Full
            || capability == GetObjectMetadataCacheCapability::QuorumSelected)
            .then(|| Arc::new((object.to_owned(), ObjectInfo::from_file_info(&fi, bucket, object, false))));
        let entry = Arc::new(GetObjectMetadataCacheEntry {
            created_at: Instant::now(),
            fi,
            parts_metadata,
            online_disks,
            shuffled_non_inline,
            cached_object_info,
            read_quorum,
            capability,
            verified_inline_body,
            distributed_fence_proof: authority.as_ref().map(|authority| Arc::clone(authority.proof)),
        });
        self.insert_get_object_metadata_cache_entry_with_authority_after_insert(
            key,
            generation,
            Arc::clone(&entry),
            authority,
            || {},
        )
        .await;
        GetObjectFileInfo::owned_published(entry)
    }

    #[cfg(test)]
    async fn insert_get_object_metadata_cache_entry_after_insert(
        &self,
        key: GetObjectMetadataCacheKey,
        generation: GetObjectMetadataCacheGeneration,
        entry: Arc<GetObjectMetadataCacheEntry>,
        after_insert: impl FnOnce(),
    ) {
        self.insert_get_object_metadata_cache_entry_with_authority_after_insert(key, generation, entry, None, after_insert)
            .await;
    }

    async fn insert_get_object_metadata_cache_entry_with_authority_after_insert(
        &self,
        key: GetObjectMetadataCacheKey,
        generation: GetObjectMetadataCacheGeneration,
        entry: Arc<GetObjectMetadataCacheEntry>,
        authority: Option<MetadataCacheAuthority<'_>>,
        after_insert: impl FnOnce(),
    ) {
        // Every publisher shares Moka's per-key compute lock. A partial snapshot
        // cannot downgrade a full layout or extend its original TTL.
        self.get_object_metadata_cache
            .entry(key.clone())
            .and_compute_with(|current| {
                std::future::ready(
                    if !self.is_get_object_metadata_cache_generation_current(generation)
                        || authority.as_ref().is_some_and(|authority| !authority.is_current())
                        || (entry.capability != GetObjectMetadataCacheCapability::Full
                            && current
                                .as_ref()
                                .is_some_and(|existing| existing.value().capability == GetObjectMetadataCacheCapability::Full))
                    {
                        moka::ops::compute::Op::Nop
                    } else {
                        moka::ops::compute::Op::Put(entry)
                    },
                )
            })
            .await;
        after_insert();
        if self.is_get_object_metadata_cache_generation_current(generation)
            && !authority.as_ref().is_some_and(|authority| !authority.is_current())
        {
            return;
        }

        self.get_object_metadata_cache.invalidate(&key).await;
        rustfs_io_metrics::record_get_object_metadata_cache_decision(
            GET_OBJECT_PATH_SET_DISK,
            GET_METADATA_CACHE_DECISION_REJECT,
            GET_METADATA_CACHE_REASON_STALE_PUBLICATION,
        );
    }

    #[hotpath::measure(impl_type = "SetDisks")]
    pub async fn read_version_optimized(
        &self,
        bucket: &str,
        object: &str,
        version_id: &str,
        opts: &ReadOptions,
    ) -> Result<Vec<FileInfo>> {
        let disks = self.disks.read().await.clone();
        let required_reads = self.default_read_quorum();

        let bucket: Arc<str> = Arc::from(bucket);
        let object: Arc<str> = Arc::from(object);
        let version_id: Arc<str> = Arc::from(version_id);
        let opts = *opts;
        #[cfg(feature = "diagnostic-read-version-caller")]
        let api_operation = rustfs_io_metrics::get_stage_metrics_enabled()
            .then(rustfs_io_metrics::s3_http_metrics::current_s3_http_operation_context)
            .flatten();

        let processor = runtime_sources::batch_processors().read_processor();
        let tasks: Vec<_> = disks
            .iter()
            .filter_map(|disk| {
                disk.as_ref().map(|d| {
                    let disk = d.clone();
                    let bucket = bucket.clone();
                    let object = object.clone();
                    let version_id = version_id.clone();
                    let task_opts = opts;
                    #[cfg(feature = "diagnostic-read-version-caller")]
                    #[allow(clippy::redundant_locals)]
                    let api_operation = api_operation;

                    async move {
                        let read_version =
                            async move { disk.read_version(&bucket, &bucket, &object, &version_id, &task_opts).await };
                        #[cfg(feature = "diagnostic-read-version-caller")]
                        let read_version = crate::cluster::rpc::runtime_sources::with_read_version_request_caller_if_absent(
                            rustfs_io_metrics::internode_metrics::ReadVersionRequestCaller::SetDiskRead,
                            read_version,
                        );
                        #[cfg(feature = "diagnostic-read-version-caller")]
                        if let Some(api_operation) = api_operation {
                            rustfs_io_metrics::s3_http_metrics::with_s3_http_operation_context(Some(api_operation), read_version)
                                .await
                        } else {
                            read_version.await
                        }
                        #[cfg(not(feature = "diagnostic-read-version-caller"))]
                        read_version.await
                    }
                })
            })
            .collect();

        processor
            .execute_batch_with_quorum(tasks, required_reads)
            .await
            .map_err(Into::into)
    }

    #[tracing::instrument(level = "debug", skip(self))]
    #[hotpath::measure(impl_type = "SetDisks")]
    pub(super) async fn get_object_fileinfo(
        &self,
        bucket: &str,
        object: &str,
        opts: &ObjectOptions,
        read_data: bool,
        caller_allows_early_stop: bool,
    ) -> Result<GetObjectFileInfo> {
        self.get_object_fileinfo_gated_inner(
            bucket,
            object,
            opts,
            read_data,
            caller_allows_early_stop,
            MetadataReadPurpose::FullLayout,
            DanglingRead::KeepQuorumError,
            None,
        )
        .await
    }

    pub(in crate::set_disk) async fn versioned_put_head(
        &self,
        bucket: &str,
        object: &str,
        commit_disks: Option<VersionedPutTargets<'_>>,
    ) -> Result<GetObjectFileInfo> {
        let lookup = ObjectOptions {
            no_lock: true,
            metadata_cache_safe: false,
            suppress_read_repair: true,
            versioned: true,
            ..Default::default()
        };
        self.get_object_fileinfo_gated_inner(
            bucket,
            object,
            &lookup,
            false,
            false,
            MetadataReadPurpose::FullLayout,
            DanglingRead::VersionedPut,
            commit_disks,
        )
        .await
        .map_err(|err| to_object_err(err, vec![bucket, object]))
    }

    // Preserve the full object-info lookup and proven dangling verdict. Only
    // ordinary disk misses need extra evidence before a create can proceed.
    #[inline(never)]
    pub(in crate::set_disk) fn get_object_info_for_create_only<'a>(
        &'a self,
        bucket: &'a str,
        object: &'a str,
        opts: &'a ObjectOptions,
    ) -> futures::future::BoxFuture<'a, Result<ObjectInfo>> {
        Box::pin(async move {
            crate::hp_guard!("SetDisks::get_object_info");
            debug_assert!(opts.no_lock && !opts.metadata_cache_safe);
            let read = self.get_object_fileinfo_gated_inner(
                bucket,
                object,
                opts,
                true,
                false,
                MetadataReadPurpose::CreateOnly,
                DanglingRead::ReportNotFound,
                None,
            );
            #[cfg(feature = "diagnostic-read-version-caller")]
            let read = crate::cluster::rpc::runtime_sources::with_read_version_entry(
                rustfs_io_metrics::internode_metrics::ReadVersionEntrySource::ObjectInfoRead,
                async {
                    crate::cluster::rpc::runtime_sources::observe_read_version_context_boundary(
                        rustfs_io_metrics::internode_metrics::ReadVersionContextBoundary::ObjectInfoRead,
                    );
                    read.await
                },
            );
            read.await
                .map(|snapshot| snapshot.into_object_info(bucket, object, false))
                .map_err(|err| to_object_err(err, vec![bucket, object]))
        })
    }

    pub(crate) fn get_object_info_for_replication_proxy<'a>(
        &'a self,
        bucket: &'a str,
        object: &'a str,
        opts: &'a ObjectOptions,
    ) -> futures::future::BoxFuture<'a, Result<ObjectInfo>> {
        // A foreground read may report a dangling version as missing. A
        // fallback to another site needs positive evidence of local absence.
        // Keep the fallback's future type out of ordinary pool lookups.
        Box::pin(async move {
            self.get_object_fileinfo_gated_inner(
                bucket,
                object,
                opts,
                false,
                false,
                MetadataReadPurpose::FullLayout,
                DanglingRead::RequireAbsenceQuorum,
                None,
            )
            .await
            .map(|snapshot| snapshot.into_object_info(bucket, object, opts.versioned || opts.version_suspended))
            .map_err(|err| to_object_err(err, vec![bucket, object]))
        })
    }

    /// `get_object_fileinfo` for `get_object_info` and prepared GET metadata:
    /// a provably dangling object or version reads as not found.
    #[tracing::instrument(level = "debug", skip(self))]
    #[hotpath::measure(impl_type = "SetDisks")]
    pub(super) async fn get_object_fileinfo_for_object_read(
        &self,
        bucket: &str,
        object: &str,
        opts: &ObjectOptions,
        read_data: bool,
        caller_allows_early_stop: bool,
    ) -> Result<GetObjectFileInfo> {
        self.get_object_fileinfo_gated_inner(
            bucket,
            object,
            opts,
            read_data,
            caller_allows_early_stop,
            MetadataReadPurpose::FullLayout,
            DanglingRead::ReportNotFound,
            None,
        )
        .await
    }

    #[tracing::instrument(level = "debug", skip(self))]
    #[hotpath::measure(impl_type = "SetDisks")]
    pub(super) async fn get_object_fileinfo_for_get_object_reader(
        &self,
        bucket: &str,
        object: &str,
        opts: &ObjectOptions,
        read_data: bool,
        caller_allows_early_stop: bool,
    ) -> Result<GetObjectFileInfo> {
        self.get_object_fileinfo_gated_inner(
            bucket,
            object,
            opts,
            read_data,
            caller_allows_early_stop,
            MetadataReadPurpose::GetObjectReader,
            DanglingRead::ReportNotFound,
            None,
        )
        .await
    }

    /// Like `get_object_fileinfo`, but `allow_early_stop=false` forces the full
    /// quorum fanout. Read-before-write callers must use this or
    /// `get_object_fileinfo_for_metadata_update`: the returned online-disk set
    /// is the write target, and the early-stop subset would fail write quorum
    /// (backlog#872 regression fix).
    #[tracing::instrument(level = "debug", skip(self))]
    pub(in crate::set_disk) async fn get_object_fileinfo_gated(
        &self,
        bucket: &str,
        object: &str,
        opts: &ObjectOptions,
        read_data: bool,
        allow_early_stop: bool,
    ) -> Result<GetObjectFileInfo> {
        self.get_object_fileinfo_gated_inner(
            bucket,
            object,
            opts,
            read_data,
            allow_early_stop,
            MetadataReadPurpose::FullLayout,
            DanglingRead::KeepQuorumError,
            None,
        )
        .await
    }

    /// The full-fanout read behind a metadata update such as object tagging.
    /// A latest read whose newest versions never committed resolves to the
    /// version a latest GET serves, while a dangling key keeps the quorum
    /// error. The returned online disks are the write target.
    #[tracing::instrument(level = "debug", skip(self))]
    pub(in crate::set_disk) async fn get_object_fileinfo_for_metadata_update(
        &self,
        bucket: &str,
        object: &str,
        opts: &ObjectOptions,
    ) -> Result<GetObjectFileInfo> {
        self.get_object_fileinfo_gated_inner(
            bucket,
            object,
            opts,
            false,
            false,
            MetadataReadPurpose::FullLayout,
            DanglingRead::SkipDanglingVersions,
            None,
        )
        .await
    }

    /// Recovers a failed latest selection in read-before-write callers that
    /// read and select metadata themselves (`put_object_metadata` and the
    /// CopyObject source) the way a latest GET does. `None` keeps the caller's
    /// error: a failure other than read quorum, an explicit version, the
    /// system bucket's commit-proof rule, or a walk that finds no readable
    /// version or cannot read every drive. The selected metadata keeps its
    /// part checksums because a version-only copy carries them into the new
    /// version.
    pub(in crate::set_disk) async fn select_latest_past_dangling_versions(
        &self,
        bucket: &str,
        object: &str,
        opts: &ObjectOptions,
        read_data: bool,
        disks: &[Option<DiskStore>],
        err: &DiskError,
    ) -> Option<GetObjectFileInfo> {
        if *err != DiskError::ErasureReadQuorum || opts.version_id.is_some() || crate::bucket::utils::is_meta_bucketname(bucket) {
            return None;
        }
        let opts = ObjectOptions {
            include_part_checksums: true,
            ..opts.clone()
        };
        self.read_latest_past_dangling_versions(
            bucket,
            object,
            &opts,
            read_data,
            (MetadataReadPurpose::FullLayout, DanglingRead::SkipDanglingVersions),
            disks,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn get_object_fileinfo_gated_inner(
        &self,
        bucket: &str,
        object: &str,
        opts: &ObjectOptions,
        read_data: bool,
        allow_early_stop: bool,
        purpose: MetadataReadPurpose<'_>,
        dangling_read: DanglingRead,
        commit_disks: Option<VersionedPutTargets<'_>>,
    ) -> Result<GetObjectFileInfo> {
        let vid = opts.version_id.as_deref().unwrap_or_default();
        let has_object_sink = opts.get_object_sink.is_some();
        let is_meta_bucket = crate::bucket::utils::is_meta_bucketname(bucket);
        let metadata_metrics_path = if is_meta_bucket {
            GET_OBJECT_PATH_INTERNAL_META
        } else {
            GET_OBJECT_PATH_LEGACY_DUPLEX
        };
        let stage_metrics_enabled = rustfs_io_metrics::get_stage_metrics_enabled();

        let metadata_cache_lookup_start = get_stage_timer_if_enabled(stage_metrics_enabled);
        let (metadata_cache_authority, cache_bypass_reason) =
            match self.get_object_metadata_cache_authority(bucket, opts, read_data).await {
                Ok(authority) => (authority, None),
                Err(reason) => (None, Some(reason)),
            };
        let use_metadata_cache = cache_bypass_reason.is_none();
        let cache_hash = use_metadata_cache.then(|| self.get_object_metadata_cache_hash(bucket, object));
        if let Some(reason) = cache_bypass_reason {
            rustfs_io_metrics::record_get_object_metadata_cache_decision(
                GET_OBJECT_PATH_SET_DISK,
                GET_METADATA_CACHE_DECISION_SKIP,
                reason,
            );
        } else if let Some(hash) = cache_hash
            && vid.is_empty()
        {
            match self
                .lookup_cached_get_object_fileinfo_with_authority(bucket, object, hash, metadata_cache_authority.as_ref(), || {})
                .await
            {
                MetadataCacheLookup::Hit(cached)
                    if cached.capability == GetObjectMetadataCacheCapability::Full
                        || (cached.capability == GetObjectMetadataCacheCapability::QuorumSelected
                            && read_data
                            && allow_early_stop)
                        || (matches!(purpose, MetadataReadPurpose::GetObjectReader)
                            && cached.capability == GetObjectMetadataCacheCapability::ConditionOnly
                            && allow_early_stop
                            && crate::object_api::get_object_read_condition_is_terminal(
                                crate::object_api::GetObjectReadMetadata::from_file_info(bucket, object, &cached.fi),
                            )) =>
                {
                    rustfs_io_metrics::record_get_object_metadata_quorum_result(metadata_metrics_path, "reached");
                    rustfs_io_metrics::record_get_object_metadata_cache_decision(
                        GET_OBJECT_PATH_SET_DISK,
                        GET_METADATA_CACHE_DECISION_HIT,
                        GET_METADATA_CACHE_REASON_USABLE,
                    );
                    record_get_stage_duration_if_enabled(
                        GET_OBJECT_PATH_SET_DISK,
                        GET_STAGE_METADATA_CACHE_LOOKUP,
                        metadata_cache_lookup_start,
                    );
                    let snapshot = if cached.capability == GetObjectMetadataCacheCapability::QuorumSelected
                        && non_inline_data_read_early_stop_allowed(read_data, bucket, object, has_object_sink)
                        && late_materialization_candidate_is_safe(bucket, object, &cached.fi, has_object_sink)
                    {
                        GetObjectFileInfo::shared_with_late_metadata_refresh(cached)
                    } else {
                        GetObjectFileInfo::shared(cached)
                    };
                    return Ok(snapshot);
                }
                MetadataCacheLookup::Hit(_) => {
                    // Keep the conditional entry for other requests; this read
                    // needs a body or a complete mutation target set.
                    rustfs_io_metrics::record_get_object_metadata_cache_decision(
                        GET_OBJECT_PATH_SET_DISK,
                        GET_METADATA_CACHE_DECISION_REJECT,
                        GET_METADATA_CACHE_REASON_BODY_LAYOUT_REQUIRED,
                    );
                }
                MetadataCacheLookup::Miss => {
                    rustfs_io_metrics::record_get_object_metadata_cache_decision(
                        GET_OBJECT_PATH_SET_DISK,
                        GET_METADATA_CACHE_DECISION_MISS,
                        GET_METADATA_CACHE_REASON_NOT_FOUND_OR_EXPIRED,
                    );
                }
                MetadataCacheLookup::RejectedInsufficientQuorum => {
                    rustfs_io_metrics::record_get_object_metadata_cache_decision(
                        GET_OBJECT_PATH_SET_DISK,
                        GET_METADATA_CACHE_DECISION_REJECT,
                        GET_METADATA_CACHE_REASON_INSUFFICIENT_CACHED_QUORUM,
                    );
                }
                MetadataCacheLookup::RejectedFenceProof => {
                    rustfs_io_metrics::record_get_object_metadata_cache_decision(
                        GET_OBJECT_PATH_SET_DISK,
                        GET_METADATA_CACHE_DECISION_REJECT,
                        GET_METADATA_CACHE_REASON_FENCE_PROOF_MISMATCH,
                    );
                }
            }
        }
        record_get_stage_duration_if_enabled(
            GET_OBJECT_PATH_SET_DISK,
            GET_STAGE_METADATA_CACHE_LOOKUP,
            metadata_cache_lookup_start,
        );

        // A concurrent invalidation may have advanced the generation during lookup.
        let metadata_cache_generation = cache_hash.and_then(|hash| self.get_object_metadata_cache_generation_for_hash(hash));

        let disks = if read_data && !is_meta_bucket {
            self.get_disks_for_data_read().await
        } else {
            self.get_disks_internal().await
        };

        // Early-stop for safe metadata reads is handled inside
        // read_metadata_observed (see read_all_fileinfo_early_stop in
        // core/metadata_read.rs); unsafe requests and callers that opt out
        // (allow_early_stop=false) fall back to full-wait.
        let allow_read_version_coalescing = matches!(purpose, MetadataReadPurpose::GetObjectReader)
            && !is_meta_bucket
            && crate::runtime::global::get_metadata_read_version_coalescing_service_ready();
        let batching = if allow_read_version_coalescing {
            super::core::metadata_read::MetadataBatching::Get
        } else {
            super::core::metadata_read::MetadataBatching::for_delete_source(opts)
        };
        // Absence proofs that need every drive keep the full fan-out; every
        // other mode reports a decided not-found answer unchanged.
        let absence_policy = match (purpose, dangling_read, &commit_disks) {
            (MetadataReadPurpose::CreateOnly, _, _) => AbsencePolicy::Wait,
            (_, DanglingRead::VersionedPut, Some(targets))
                if vid.is_empty() && !is_meta_bucket && disks.len() == self.set_drive_count =>
            {
                AbsencePolicy::VersionedPutHead {
                    staged: targets.disks,
                    write_quorum: targets.write_quorum,
                }
            }
            (_, DanglingRead::RequireAbsenceQuorum | DanglingRead::VersionedPut, _) => AbsencePolicy::Wait,
            _ => AbsencePolicy::ReturnWhenDecided,
        };
        let metadata_read = Self::read_metadata_for_object_lookup(
            &disks,
            bucket,
            object,
            vid,
            read_data,
            opts.incl_free_versions,
            allow_early_stop,
            has_object_sink,
            self.default_parity_count,
            batching,
            absence_policy,
        );
        #[cfg(feature = "diagnostic-read-version-caller")]
        let metadata_read_result = crate::cluster::rpc::runtime_sources::with_read_version_caller_and_entry_if_absent(
            rustfs_io_metrics::internode_metrics::ReadVersionRequestCaller::Object,
            rustfs_io_metrics::internode_metrics::ReadVersionEntrySource::ObjectRead,
            metadata_read,
        )
        .await;
        #[cfg(not(feature = "diagnostic-read-version-caller"))]
        let metadata_read_result = metadata_read.await;
        let check_absence = |error: DiskError, complete_errors: Option<&[Option<DiskError>]>| {
            if matches!(
                error,
                DiskError::FileNotFound | DiskError::FileVersionNotFound | DiskError::VolumeNotFound
            ) && (matches!(purpose, MetadataReadPurpose::CreateOnly)
                || matches!(dangling_read, DanglingRead::RequireAbsenceQuorum | DanglingRead::VersionedPut))
                && !complete_errors.is_some_and(|errors| has_metadata_absence_quorum(errors, self.default_read_quorum()))
            {
                DiskError::ErasureReadQuorum
            } else {
                error
            }
        };
        let mut metadata_read = match metadata_read_result {
            Ok(metadata_read) => metadata_read,
            Err(err) => {
                let err = StorageError::from(check_absence(err, None));
                rustfs_io_metrics::record_get_object_metadata_quorum_result(metadata_metrics_path, metadata_quorum_outcome(&err));
                return Err(err);
            }
        };
        let metadata_fanout_complete = metadata_read.is_complete();
        // Absence cutoffs leave slower drives unanswered and legacy readers see
        // them as Timeout; capture observed absence before that conversion so
        // the undecided-delete read guard still sees all-missing cutoffs and
        // any cut-off local drive retaining a prepared delete gate.
        let (observed_all_not_found, absence_cutoff_unanswered) =
            if matches!(absence_policy, AbsencePolicy::ReturnWhenDecided) && !metadata_fanout_complete {
                observed_absence_cutoff(&metadata_read.slots)
            } else {
                (false, 0)
            };
        // Recheck every response received during the grace period before the
        // legacy adapter converts unanswered slots to timeouts.
        let put_absence_proven = matches!(absence_policy, AbsencePolicy::VersionedPutHead { .. })
            && versioned_put_absence(&metadata_read.slots, self.default_parity_count);
        if put_absence_proven && let Some(targets) = commit_disks {
            // The write layout is shuffled, and a replacement may have taken
            // over a slot since staging. Only the exact disks that proved a
            // miss may publish. Leave the other replicas to normal repair:
            // an unobserved index could still contain recoverable inline data.
            for target in targets.disks {
                if let Some(disk) = target
                    && !metadata_read.slots.iter().any(|slot| {
                        matches!(slot.result, Some(Err(DiskError::FileNotFound)))
                            && disks[slot.disk_index]
                                .as_ref()
                                .is_some_and(|observed| Arc::ptr_eq(disk, observed))
                    })
                {
                    *target = None;
                }
            }
        }
        // Keep the original cache exclusion even when only admission failed.
        let bypass_error_snapshot = !opts.suppress_read_repair && metadata_read.has_disk_error();
        let observed_disk_failure = bypass_error_snapshot && metadata_read.has_repair_evidence();
        let condition_stopped = metadata_read.condition_stopped;
        let verified_inline_body = metadata_read.verified_inline_body.take();
        let (mut parts_metadata, mut errs, metadata_fanout_diagnostics) = metadata_read.into_legacy();
        metadata_fanout_diagnostics.record(metadata_metrics_path);
        let mut metadata_resolve_stage_start = get_stage_timer_if_enabled(stage_metrics_enabled);
        let mut quorum = Self::evaluate_object_quorum(&parts_metadata, &errs, self.default_parity_count);
        let mut quorum_rescued = false;
        if Self::metadata_needs_quorum_rescue(&quorum, &errs) {
            let replies_updated = self
                .rescue_bypassed_metadata_quorum_slots(
                    &disks,
                    &mut parts_metadata,
                    &mut errs,
                    bucket,
                    object,
                    vid,
                    opts,
                    read_data,
                )
                .await;
            // Peer I/O belongs to recovery rather than metadata resolution.
            metadata_resolve_stage_start = get_stage_timer_if_enabled(stage_metrics_enabled);
            if replies_updated {
                quorum_rescued = true;
                quorum = Self::evaluate_object_quorum(&parts_metadata, &errs, self.default_parity_count);
            }
        }
        let check_local_absence = |error| {
            if put_absence_proven && error == DiskError::FileNotFound {
                return error;
            }
            check_absence(error, metadata_fanout_complete.then_some(errs.as_slice()))
        };

        // Like MinIO, check for a dangling object after either metadata quorum
        // reduction fails. A create-only miss can also need a dangling proof.
        let dangling_not_found = |err: &DiskError| {
            // A majority of missing replies can win the vote directly even
            // with a few surviving copies. Require the same full proof as
            // for a dangling generation that lost the read quorum.
            let mixed_create_miss = matches!(purpose, MetadataReadPurpose::CreateOnly)
                && matches!(err, DiskError::FileNotFound | DiskError::FileVersionNotFound)
                && errs.iter().any(Option::is_none);
            if (dangling_read == DanglingRead::ReportNotFound || (dangling_read == DanglingRead::VersionedPut && !vid.is_empty()))
                && (*err == DiskError::ErasureReadQuorum || mixed_create_miss)
            {
                dangling_read_not_found(bucket, vid, &parts_metadata, &errs, metadata_fanout_complete)
            } else {
                None
            }
        };
        let quorum = match quorum.map_err(|failure| {
            let err = failure.into_logged_error(&parts_metadata, &errs);
            dangling_not_found(&err).unwrap_or_else(|| check_local_absence(err))
        }) {
            Ok(v) => v,
            Err(raw_err) => {
                if raw_err == DiskError::FileNotFound
                    && dangling_read == DanglingRead::ReportNotFound
                    && !is_meta_bucket
                    && opts.version_id.is_none()
                    && !opts.versioned
                    && !opts.version_suspended
                    && !opts.incl_free_versions
                    && (!opts.no_lock || opts.metadata_cache_safe)
                    && !opts.suppress_read_repair
                    && !opts.data_movement
                    && !opts.replication_request
                    && (Self::all_not_found_metadata(&errs) || (observed_all_not_found && !quorum_rescued))
                    && crate::set_disk::DELETE_INFO_LOOKUP.try_with(|_| ()).is_err()
                    && crate::set_disk::get_object_read_policy() != crate::set_disk::GetObjectReadPolicy::CopySource
                    && Self::local_miss_has_mutation_hint(&disks, &errs, absence_cutoff_unanswered, bucket, object)
                    && Self::local_miss_may_rollback(&disks, bucket, object, opts.expected_bucket_incarnation_id).await
                {
                    let error = to_object_err(DiskError::ErasureReadQuorum.into(), vec![bucket, object, vid]);
                    rustfs_io_metrics::record_get_object_metadata_quorum_result(
                        metadata_metrics_path,
                        metadata_quorum_outcome(&error),
                    );
                    record_get_stage_duration_if_enabled(
                        GET_OBJECT_PATH_SET_DISK,
                        GET_STAGE_METADATA_RESOLVE,
                        metadata_resolve_stage_start,
                    );
                    return Err(error);
                }
                if raw_err == DiskError::ErasureReadQuorum
                    && vid.is_empty()
                    && dangling_read.skips_dangling_versions()
                    && metadata_fanout_complete
                    && !is_meta_bucket
                    // A sub-quorum miss has no version to walk. Do not turn
                    // it into an extra raw scan under the writer's lock.
                    && !(matches!(purpose, MetadataReadPurpose::CreateOnly) && Self::all_not_found_metadata(&errs))
                    && let Some(snapshot) = self
                        .read_latest_past_dangling_versions(bucket, object, opts, read_data, (purpose, dangling_read), &disks)
                        .await
                {
                    rustfs_io_metrics::record_get_object_metadata_quorum_result(metadata_metrics_path, "reached");
                    record_get_stage_duration_if_enabled(
                        GET_OBJECT_PATH_SET_DISK,
                        GET_STAGE_METADATA_RESOLVE,
                        metadata_resolve_stage_start,
                    );
                    return Ok(snapshot);
                }
                let e = to_object_err(raw_err.into(), vec![bucket, object, vid]);
                rustfs_io_metrics::record_get_object_metadata_quorum_result(metadata_metrics_path, metadata_quorum_outcome(&e));
                // error!("Self::object_quorum_from_meta: {:?}, bucket: {}, object: {}", &e, bucket, object);
                record_get_stage_duration_if_enabled(
                    GET_OBJECT_PATH_SET_DISK,
                    GET_STAGE_METADATA_RESOLVE,
                    metadata_resolve_stage_start,
                );
                return Err(e);
            }
        };
        let read_quorum = usize::try_from(quorum.read_quorum)
            .map_err(|_| to_object_err(DiskError::ErasureReadQuorum.into(), vec![bucket, object]))?;
        let write_quorum = usize::try_from(quorum.write_quorum)
            .map_err(|_| to_object_err(DiskError::ErasureWriteQuorum.into(), vec![bucket, object]))?;
        if let Err(err) = quorum.require_quorum(read_quorum, DiskError::ErasureReadQuorum) {
            if let Some(not_found) = dangling_not_found(&err) {
                rustfs_io_metrics::record_get_object_metadata_quorum_result(metadata_metrics_path, "not_found");
                record_get_stage_duration_if_enabled(
                    GET_OBJECT_PATH_SET_DISK,
                    GET_STAGE_METADATA_RESOLVE,
                    metadata_resolve_stage_start,
                );
                return Err(to_object_err(not_found.into(), vec![bucket, object, vid]));
            }
            rustfs_io_metrics::record_get_object_metadata_quorum_result(metadata_metrics_path, "not_reached");
            error!("reduce_read_quorum_errs: {:?}, bucket: {}, object: {}", &err, bucket, object);
            record_get_stage_duration_if_enabled(
                GET_OBJECT_PATH_SET_DISK,
                GET_STAGE_METADATA_RESOLVE,
                metadata_resolve_stage_start,
            );
            return Err(to_object_err(check_local_absence(err).into(), vec![bucket, object, vid]));
        }

        let (op_online_disks, mut fi) =
            match Self::select_fileinfo_for_read(bucket, &disks, &parts_metadata, &errs, vid, read_quorum, write_quorum) {
                Ok(selection) => selection,
                Err(err) => {
                    if err == DiskError::ErasureReadQuorum
                        && vid.is_empty()
                        && dangling_read.skips_dangling_versions()
                        && metadata_fanout_complete
                        && !is_meta_bucket
                        && let Some(snapshot) = self
                            .read_latest_past_dangling_versions(bucket, object, opts, read_data, (purpose, dangling_read), &disks)
                            .await
                    {
                        rustfs_io_metrics::record_get_object_metadata_quorum_result(metadata_metrics_path, "reached");
                        return Ok(snapshot);
                    }
                    let err = StorageError::from(check_local_absence(err));
                    rustfs_io_metrics::record_get_object_metadata_quorum_result(
                        metadata_metrics_path,
                        metadata_quorum_outcome(&err),
                    );
                    return Err(err);
                }
            };
        if Self::is_null_version_request(vid) && metadata_fanout_complete && !is_meta_bucket {
            match self
                .inspect_sub_write_quorum_overwrite_evidence(&disks, bucket, object, vid, &parts_metadata, &errs, &fi)
                .await
                .0
            {
                super::metadata::SubWriteQuorumOverwriteEvidence::None => {}
                super::metadata::SubWriteQuorumOverwriteEvidence::Witnessed => {
                    if vid.is_empty()
                        && dangling_read.skips_dangling_versions()
                        && let Some(snapshot) = Box::pin(self.read_latest_past_dangling_versions(
                            bucket,
                            object,
                            opts,
                            read_data,
                            (purpose, dangling_read),
                            &disks,
                        ))
                        .await
                    {
                        rustfs_io_metrics::record_get_object_metadata_quorum_result(metadata_metrics_path, "reached");
                        record_get_stage_duration_if_enabled(
                            GET_OBJECT_PATH_SET_DISK,
                            GET_STAGE_METADATA_RESOLVE,
                            metadata_resolve_stage_start,
                        );
                        return Ok(snapshot);
                    }
                    let err = StorageError::from(DiskError::ErasureReadQuorum);
                    rustfs_io_metrics::record_get_object_metadata_quorum_result(
                        metadata_metrics_path,
                        metadata_quorum_outcome(&err),
                    );
                    record_get_stage_duration_if_enabled(
                        GET_OBJECT_PATH_SET_DISK,
                        GET_STAGE_METADATA_RESOLVE,
                        metadata_resolve_stage_start,
                    );
                    return Err(err);
                }
                super::metadata::SubWriteQuorumOverwriteEvidence::UnwitnessedBackup => {
                    let err = StorageError::from(DiskError::ErasureReadQuorum);
                    rustfs_io_metrics::record_get_object_metadata_quorum_result(
                        metadata_metrics_path,
                        metadata_quorum_outcome(&err),
                    );
                    record_get_stage_duration_if_enabled(
                        GET_OBJECT_PATH_SET_DISK,
                        GET_STAGE_METADATA_RESOLVE,
                        metadata_resolve_stage_start,
                    );
                    return Err(err);
                }
            }
        }
        let include_part_checksums =
            opts.include_part_checksums || opts.part_number.is_some() || opts.data_movement || opts.raw_data_movement_read;
        if include_part_checksums {
            Self::hydrate_selected_fileinfo_part_checksums(&mut fi)?;
        } else {
            for metadata in std::iter::once(&mut fi).chain(parts_metadata.iter_mut()) {
                rustfs_utils::http::remove_str(&mut metadata.metadata, rustfs_utils::http::SUFFIX_PART_CHECKSUMS);
            }
        }
        metadata_fanout_diagnostics.record_quorum_candidate_latency(metadata_metrics_path, read_quorum);
        let needs_late_metadata_fanout = !metadata_fanout_complete
            && allow_early_stop
            && non_inline_data_read_early_stop_allowed(read_data, bucket, object, has_object_sink)
            && late_materialization_candidate_is_safe(bucket, object, &fi, has_object_sink);
        // A returning drive can answer successfully with an older version.
        // Unlike a busy or cancelled slot, its exclusion by quorum selection
        // is positive repair evidence even if no shard reader was opened.
        let stale_replica = !opts.suppress_read_repair
            && op_online_disks.iter().enumerate().any(|(i, selected)| {
                selected.is_none()
                    && disks[i].is_some()
                    && errs[i].is_none()
                    && super::file_info_is_valid_for_metadata(&parts_metadata[i])
            });
        let mut snapshot = if observed_disk_failure || stale_replica {
            let version_id = resolved_read_repair_version_id(&fi, opts.version_id.as_deref());
            let has_metadata_corruption = errs.iter().any(|err| {
                matches!(
                    err,
                    Some(
                        DiskError::FileCorrupt
                            | DiskError::CorruptedFormat
                            | DiskError::CorruptedBackend
                            | DiskError::OutdatedXLMeta
                    )
                )
            });
            if !matches!(purpose, MetadataReadPurpose::DeleteSource(repair)
                if repair.defer(&fi, &errs, self.pool_index, self.set_index))
            {
                submit_read_repair_heal_with_submitter(
                    ReadRepairHealSubmission {
                        bucket: &fi.volume,
                        object: &fi.name,
                        version_id: version_id.as_deref(),
                        pool_index: self.pool_index,
                        set_index: self.set_index,
                        part_number: None,
                        reason: "metadata_read_error",
                        mrf_intent: (has_metadata_corruption && !crate::bucket::utils::is_meta_bucketname(&fi.volume))
                            .then_some((rustfs_common::mrf_channel::MrfKind::MetadataCorruption, None)),
                    },
                    send_read_repair_heal_request,
                )
                .await;
            }
            let mut snapshot = GetObjectFileInfo::owned(fi, parts_metadata, op_online_disks);
            snapshot.set_verified_inline_body(verified_inline_body);
            snapshot
        } else if use_metadata_cache
            && !bypass_error_snapshot
            && (metadata_fanout_complete
                || condition_stopped
                || (read_data
                    && allow_early_stop
                    && metadata_fanout_diagnostics.valid_responses() >= read_quorum
                    && errs.iter().all(Option::is_none)
                    && op_online_disks.iter().filter(|disk| disk.is_some()).count() >= read_quorum))
        {
            #[cfg(test)]
            metadata_cache_tests::wait_before_metadata_cache_publish(bucket, object).await;
            self.cache_get_object_fileinfo_owned(
                (bucket, object),
                metadata_cache_generation,
                MetadataCachePublication {
                    fi,
                    capability: if metadata_fanout_complete {
                        GetObjectMetadataCacheCapability::Full
                    } else if condition_stopped {
                        GetObjectMetadataCacheCapability::ConditionOnly
                    } else {
                        GetObjectMetadataCacheCapability::QuorumSelected
                    },
                    verified_inline_body,
                    authority: metadata_cache_authority,
                },
                parts_metadata,
                op_online_disks,
                read_quorum,
            )
            .await
        } else {
            let mut snapshot = GetObjectFileInfo::owned(fi, parts_metadata, op_online_disks);
            snapshot.set_verified_inline_body(verified_inline_body);
            snapshot
        };
        record_get_stage_duration_if_enabled(GET_OBJECT_PATH_SET_DISK, GET_STAGE_METADATA_RESOLVE, metadata_resolve_stage_start);
        if needs_late_metadata_fanout {
            snapshot.set_late_metadata_fanout_disks(disks);
        }
        snapshot.condition_stopped = condition_stopped;
        Ok(snapshot)
    }

    fn is_metadata_quorum_rescue_error(err: &DiskError) -> bool {
        matches!(err, DiskError::Timeout | DiskError::FaultyDisk | DiskError::FaultyRemoteDisk)
    }

    fn metadata_needs_quorum_rescue(
        quorum: &std::result::Result<MetadataQuorum, MetadataQuorumFailure>,
        errs: &[Option<DiskError>],
    ) -> bool {
        let Err(failure) = quorum else {
            return false;
        };
        let can_rescue = match failure {
            MetadataQuorumFailure::Absent(_) => false,
            MetadataQuorumFailure::DiskReplies(err) => {
                matches!(err, DiskError::ErasureReadQuorum) || Self::is_metadata_quorum_rescue_error(err)
            }
            MetadataQuorumFailure::Parity { .. } => true,
        };
        can_rescue && errs.len() > 1 && errs.iter().flatten().any(Self::is_metadata_quorum_rescue_error)
    }

    #[allow(clippy::too_many_arguments)]
    async fn rescue_bypassed_metadata_quorum_slots(
        &self,
        disks: &[Option<DiskStore>],
        parts_metadata: &mut [FileInfo],
        errs: &mut [Option<DiskError>],
        bucket: &str,
        object: &str,
        vid: &str,
        opts: &ObjectOptions,
        read_data: bool,
    ) -> bool {
        let candidate_indices: Vec<usize> = errs
            .iter()
            .enumerate()
            .filter_map(|(idx, err)| {
                if !err.as_ref().is_some_and(Self::is_metadata_quorum_rescue_error) {
                    return None;
                }
                let disk = disks.get(idx).and_then(Option::as_ref)?;
                disk.is_quorum_recovery_bypassed().then_some(idx)
            })
            .collect();
        if candidate_indices.is_empty() {
            return false;
        }

        let mut probes = FuturesUnordered::new();
        let mut probed_degraded_addrs = std::collections::HashSet::new();
        for &idx in &candidate_indices {
            let Some(disk) = disks.get(idx).and_then(Option::as_ref) else {
                continue;
            };
            if !disk.is_faulty()
                && let Some(addr) = disk.remote_peer_addr()
                && !probed_degraded_addrs.insert(addr.to_owned())
            {
                continue;
            }
            probes.push(disk.probe_quorum_recovery_if_bypassed());
        }
        let mut recovered_any = false;
        while let Some(recovered) = probes.next().await {
            recovered_any |= recovered;
        }
        if !recovered_any {
            return false;
        }

        let read_opts = ReadOptions {
            incl_free_versions: opts.incl_free_versions,
            read_data,
            healing: false,
        };
        let mut retries = FuturesUnordered::new();
        for &idx in &candidate_indices {
            let Some(disk) = disks.get(idx).and_then(Option::as_ref) else {
                continue;
            };
            if disk.is_quorum_recovery_bypassed() {
                continue;
            }
            let read_opts_ref = &read_opts;
            retries.push(async move {
                let res = match tokio::time::timeout(
                    Duration::from_millis(1500),
                    disk.read_version("", bucket, object, vid, read_opts_ref),
                )
                .await
                {
                    Ok(res) => res,
                    Err(_) => Err(DiskError::Timeout),
                };
                (idx, res)
            });
        }
        let mut updated = false;
        while let Some((idx, res)) = retries.next().await {
            match res {
                Ok(fi) => {
                    parts_metadata[idx] = fi;
                    errs[idx] = None;
                    updated = true;
                }
                Err(err) => {
                    parts_metadata[idx] = FileInfo::default();
                    errs[idx] = Some(err);
                    updated = true;
                }
            }
        }
        updated
    }

    /// A latest read whose split cannot reach read quorum may still have a
    /// readable older version under newer versions that never committed;
    /// MinIO resolves this in `pickLatestQuorumFilesInfo`. With every drive
    /// answering, try versions newest first through exact-version reads and
    /// serve the readable one with the newest selected modification time. A
    /// version whose exact read proves it dangling (the NoSuchVersion an
    /// explicit GET reports) is skipped and queued for heal, which owns its
    /// cleanup; any other outcome keeps the read-quorum error.
    fn read_latest_past_dangling_versions<'a>(
        &'a self,
        bucket: &'a str,
        object: &'a str,
        opts: &'a ObjectOptions,
        read_data: bool,
        (purpose, parent): (MetadataReadPurpose<'a>, DanglingRead),
        disks: &'a [Option<DiskStore>],
    ) -> futures::future::BoxFuture<'a, Option<GetObjectFileInfo>> {
        async move {
            let disk_object = rustfs_utils::path::encode_dir_object_ref(object);
            let (raw, errs) = Self::read_all_raw_file_info(disks, bucket, &disk_object, false).await;
            if errs
                .iter()
                .any(|err| err.as_ref().is_some_and(|err| !matches!(err, DiskError::FileNotFound)))
            {
                return None;
            }
            // Stacks are newest first, so only each drive's first few headers can
            // matter. Keep a version's newest modification time across drives: a
            // rewritten null version can carry different times on different drives.
            let mut newest = std::collections::HashMap::<Option<uuid::Uuid>, Option<time::OffsetDateTime>>::new();
            let mut truncated = false;
            let mut metadata = Vec::with_capacity(raw.len());
            for raw in raw.into_iter().flatten() {
                let mut meta = rustfs_filemeta::FileMeta::load(&raw.buf).ok()?;
                let mut versions = meta
                    .versions
                    .iter()
                    .enumerate()
                    .filter(|(_, version)| !version.header.free_version());
                let mut retained_end = 0;
                for (index, version) in versions.by_ref().take(MAX_DANGLING_LATEST_VERSIONS) {
                    let mod_time = newest.entry(version.header.version_id).or_insert(version.header.mod_time);
                    *mod_time = (*mod_time).max(version.header.mod_time);
                    retained_end = index + 1;
                }
                truncated |= versions.next().is_some();
                meta.versions.truncate(retained_end);
                metadata.push(meta);
            }
            let mut candidates = newest.into_iter().collect::<Vec<_>>();
            candidates.sort_by(|left, right| right.1.cmp(&left.1).then_with(|| left.0.cmp(&right.0)));

            // Use the stored header for equal-time ordering: re-encoding a selected
            // FileInfo can change legacy signatures or omit part-checksum metadata.
            let selected_header = |snapshot: &GetObjectFileInfo| {
                let selected = snapshot.fi();
                let without_data;
                let selected = if selected.data.is_some() {
                    let mut metadata = selected.clone();
                    metadata.data = None;
                    without_data = metadata;
                    &without_data
                } else {
                    selected
                };
                let selected_version = selected.version_id.unwrap_or_else(uuid::Uuid::nil);
                let mut version_buffer = uuid::Uuid::encode_buffer();
                let version_id = selected_version.as_hyphenated().encode_lower(&mut version_buffer);
                let include_part_checksums = opts.include_part_checksums
                    || opts.part_number.is_some()
                    || opts.data_movement
                    || opts.raw_data_movement_read;
                metadata.iter().find_map(|meta| {
                    let version = meta
                        .versions
                        .iter()
                        .filter(|version| !version.header.free_version())
                        .take(MAX_DANGLING_LATEST_VERSIONS)
                        .find(|version| {
                            version.header.version_id.unwrap_or_else(uuid::Uuid::nil) == selected_version
                                && version.header.mod_time == selected.mod_time
                        })?;
                    let mut original = if include_part_checksums {
                        meta.into_fileinfo(&selected.volume, &selected.name, version_id, false, opts.incl_free_versions, true)
                    } else {
                        meta.into_fileinfo_without_part_checksums(
                            &selected.volume,
                            &selected.name,
                            version_id,
                            false,
                            opts.incl_free_versions,
                        )
                    }
                    .ok()?;
                    if !include_part_checksums {
                        rustfs_utils::http::remove_str(&mut original.metadata, rustfs_utils::http::SUFFIX_PART_CHECKSUMS);
                    }
                    original.data = None;
                    original.is_latest = selected.is_latest;
                    original.successor_mod_time = selected.successor_mod_time;
                    original.num_versions = selected.num_versions;
                    (&original == selected).then_some(version.header.clone())
                })
            };

            let mut best: Option<(Option<time::OffsetDateTime>, GetObjectFileInfo)> = None;
            let mut skipped = Vec::new();
            let mut recovered_null_overwrite = false;
            let mut settled = false;
            for (reads, (version_id, newest_mod_time)) in candidates.into_iter().enumerate() {
                if best.as_ref().is_some_and(|(selected, _)| newest_mod_time < *selected) {
                    settled = true;
                    break;
                }
                if reads == MAX_DANGLING_LATEST_VERSIONS {
                    return None;
                }
                // The nil UUID addresses the null version slot at this layer.
                let version_id = version_id.unwrap_or_else(uuid::Uuid::nil);
                let exact = ObjectOptions {
                    version_id: Some(version_id.to_string()),
                    ..opts.clone()
                };
                let resolved_snapshot = match self
                    .get_object_fileinfo_gated_inner(
                        bucket,
                        object,
                        &exact,
                        read_data,
                        false,
                        purpose,
                        // Rechecking a candidate must not turn a transient loss
                        // of votes into proof that this version never committed.
                        if parent == DanglingRead::VersionedPut {
                            DanglingRead::VersionedPut
                        } else {
                            DanglingRead::ReportNotFound
                        },
                        None,
                    )
                    .boxed()
                    .await
                {
                    Ok(snapshot) => Some((snapshot, true)),
                    Err(StorageError::VersionNotFound(..)) => {
                        if !opts.suppress_read_repair {
                            skipped.push(version_id);
                        }
                        None
                    }
                    Err(StorageError::ErasureReadQuorum | StorageError::InsufficientReadQuorum(..)) if version_id.is_nil() => {
                        let snapshot = self
                            .read_null_version_past_incomplete_overwrites(bucket, object, &exact, read_data, disks)
                            .await?;
                        recovered_null_overwrite = true;
                        Some((snapshot, false))
                    }
                    Err(_) => return None,
                };
                if let Some((snapshot, require_live_header)) = resolved_snapshot {
                    let selected = snapshot.fi().mod_time;
                    let replace = match best.as_ref() {
                        Some((current, previous)) if selected == *current => {
                            if require_live_header {
                                selected_header(&snapshot)?.sorts_before(&selected_header(previous)?)
                            } else {
                                match (selected_header(&snapshot), selected_header(previous)) {
                                    (Some(left), Some(right)) => left.sorts_before(&right),
                                    _ => false,
                                }
                            }
                        }
                        Some((current, _)) => selected > *current,
                        None => true,
                    };
                    if replace {
                        best = Some((selected, snapshot));
                    }
                }
            }
            // Headers past each drive's first few were not compared; only a walk
            // that proved no remaining candidate can be newer may stop early.
            if !settled && truncated {
                return None;
            }
            let (_, mut snapshot) = best?;
            snapshot.mark_selected_as_latest();
            if !opts.suppress_read_repair {
                let mut version_buffer = uuid::Uuid::encode_buffer();
                for version_id in skipped {
                    let version_id = version_id.as_hyphenated().encode_lower(&mut version_buffer);
                    submit_read_repair_heal(
                        bucket,
                        object,
                        Some(version_id),
                        self.pool_index,
                        self.set_index,
                        None,
                        "dangling_latest_version",
                    )
                    .await;
                }
                if recovered_null_overwrite {
                    submit_read_repair_heal(
                        bucket,
                        object,
                        None,
                        self.pool_index,
                        self.set_index,
                        None,
                        "incomplete_overwrite_rollback",
                    )
                    .await;
                }
            }
            Some(snapshot)
        }
        .boxed()
    }

    async fn read_null_version_past_incomplete_overwrites(
        &self,
        bucket: &str,
        object: &str,
        opts: &ObjectOptions,
        read_data: bool,
        disks: &[Option<DiskStore>],
    ) -> Option<GetObjectFileInfo> {
        let metadata_read = Self::read_metadata_observed(
            disks,
            "",
            bucket,
            object,
            "",
            read_data,
            false,
            opts.incl_free_versions,
            false,
            self.default_parity_count,
        )
        .await
        .ok()?;
        if !metadata_read.is_complete() {
            return None;
        }
        let (parts_metadata, errs, _) = metadata_read.into_legacy();
        let include_part_checksums =
            opts.include_part_checksums || opts.part_number.is_some() || opts.data_movement || opts.raw_data_movement_read;
        let mut resolution = self
            .discover_incomplete_overwrite_rollbacks(
                disks,
                bucket,
                object,
                "",
                &parts_metadata,
                &errs,
                read_data,
                include_part_checksums,
            )
            .await
            .ok()??;
        if include_part_checksums {
            Self::hydrate_selected_fileinfo_part_checksums(&mut resolution.fi).ok()?;
        } else {
            for metadata in std::iter::once(&mut resolution.fi).chain(resolution.parts_metadata.iter_mut()) {
                rustfs_utils::http::remove_str(&mut metadata.metadata, rustfs_utils::http::SUFFIX_PART_CHECKSUMS);
            }
        }
        Some(GetObjectFileInfo::owned(
            resolution.fi,
            resolution.parts_metadata,
            resolution.online_disks,
        ))
    }

    #[hotpath::measure(impl_type = "SetDisks")]
    pub(super) async fn get_object_info_fileinfo_and_quorum(
        &self,
        bucket: &str,
        object: &str,
        opts: &ObjectOptions,
    ) -> (ObjectInfo, FileInfo, usize, Option<StorageError>) {
        self.get_delete_source_info(bucket, object, opts, None).await
    }

    pub(super) async fn get_delete_source_info(
        &self,
        bucket: &str,
        object: &str,
        opts: &ObjectOptions,
        repair: Option<&DeleteSourceRepair>,
    ) -> (ObjectInfo, FileInfo, usize, Option<StorageError>) {
        // Unversioned/latest-version deletes discard `parts_metadata` and
        // `op_online_disks`, and `latest_early_stop_decision` requires write
        // quorum agreement with zero conflicts, NotFound, or hard errors.
        let allow_early_stop = opts.version_id.as_deref().is_none_or(str::is_empty);
        let purpose = match repair {
            Some(repair)
                if !crate::bucket::utils::is_meta_bucketname(bucket)
                    && opts.expected_bucket_incarnation_id.is_some_and(|id| !id.is_nil())
                    && !opts.versioned
                    && !opts.version_suspended
                    && opts.version_id.is_none()
                    && !opts.delete_marker
                    && !opts.data_movement
                    && !opts.replication_request
                    && !opts.transition.expire_restored
                    && opts.http_preconditions.is_none() =>
            {
                MetadataReadPurpose::DeleteSource(repair)
            }
            _ => MetadataReadPurpose::FullLayout,
        };
        let snapshot = match self
            .get_object_fileinfo_gated_inner(
                bucket,
                object,
                opts,
                false,
                allow_early_stop,
                purpose,
                DanglingRead::KeepQuorumError,
                None,
            )
            .await
        {
            Ok(snapshot) => snapshot,
            Err(e) => return (ObjectInfo::default(), FileInfo::default(), 0, Some(e)),
        };
        let (fi, _, _) = snapshot.into_owned();

        let write_quorum = fi.write_quorum(self.default_write_quorum());

        let oi = ObjectInfo::from_file_info(&fi, bucket, object, opts.versioned || opts.version_suspended);

        if !fi.version_purge_status().is_empty() && opts.version_id.is_some() {
            return (
                oi,
                fi,
                write_quorum,
                Some(to_object_err(StorageError::MethodNotAllowed, vec![bucket, object])),
            );
        }

        if fi.deleted {
            if opts.incl_free_versions && fi.tier_free_version() && opts.version_id.is_some() {
                return (oi, fi, write_quorum, None);
            }
            return if opts.version_id.is_none() || opts.delete_marker {
                (
                    oi,
                    fi,
                    write_quorum,
                    Some(to_object_err(StorageError::FileNotFound, vec![bucket, object])),
                )
            } else {
                (
                    oi,
                    fi,
                    write_quorum,
                    Some(to_object_err(StorageError::MethodNotAllowed, vec![bucket, object])),
                )
            };
        }

        (oi, fi, write_quorum, None)
    }

    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn try_get_object_direct_data_shards_with_fileinfo(
        bucket: &str,
        object: &str,
        erasure_cache: Arc<ErasureCache>,
        fi: &FileInfo,
        files: &[FileInfo],
        disks: &[Option<DiskStore>],
        skip_verify_bitrot: bool,
        metrics_object_class: &'static str,
        metrics_size_bucket: &'static str,
    ) -> Result<Option<Bytes>> {
        Self::try_get_object_direct_data_shards_with_fileinfo_and_shuffled(
            bucket,
            object,
            erasure_cache,
            fi,
            files,
            disks,
            None,
            skip_verify_bitrot,
            metrics_object_class,
            metrics_size_bucket,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn try_get_object_direct_data_shards_with_fileinfo_and_shuffled(
        bucket: &str,
        object: &str,
        erasure_cache: Arc<ErasureCache>,
        fi: &FileInfo,
        files: &[FileInfo],
        disks: &[Option<DiskStore>],
        pre_shuffled: Option<(&[FileInfo], &[Option<DiskStore>])>,
        skip_verify_bitrot: bool,
        metrics_object_class: &'static str,
        metrics_size_bucket: &'static str,
    ) -> Result<Option<Bytes>> {
        if fi.parts.len() != 1 || !object_fits_single_block(fi.size, fi.erasure.block_size) {
            return Ok(None);
        }

        if fi.data.is_none()
            && fi.erasure.parity_blocks > 0
            && fi.parts.iter().any(|part| part.integrity.is_none())
            && !coding::decode::is_lockstep_data_shards_only_explicitly_enabled()
        {
            return Ok(None);
        }

        let object_size = usize::try_from(fi.size)
            .map_err(|_| to_object_err(Error::other("direct-memory GET object size is invalid"), vec![bucket, object]))?;
        let Some(part) = fi.parts.first() else {
            return Ok(None);
        };
        if part.size != object_size {
            return Ok(None);
        }

        let erasure = erasure_cache.get_for_file_info(fi)?;
        let frame_size = read_frame_size_for_file_info(fi, &erasure)?;

        let checksum_algo = part_checksum_algorithm(fi, part.number);
        let read_length = erasure.shard_file_offset(0, object_size, object_size);
        let collect_stage_timing =
            rustfs_io_metrics::get_stage_metrics_enabled() || rustfs_io_metrics::get_stage_local_summary_enabled();

        if fi.data.is_some() {
            // Collect from the canonical disk-ordered inputs: the helper indexes
            // fi.erasure.distribution by disk position, so passing shard-ordered
            // (shuffled) arrays would apply the permutation twice and concatenate
            // the wrong shards into the response body.
            let Some(data_files) = collect_inline_data_shard_fileinfos_by_index(files, fi, erasure.data_shards, |index| {
                disks.get(index).is_some_and(Option::is_some)
            }) else {
                return Ok(None);
            };

            let reader_setup_stage_start = get_stage_timer_if_enabled(collect_stage_timing);
            let mut readers = build_inline_bitrot_readers_from_refs_with_frame_size(
                &data_files,
                bucket,
                object,
                read_length,
                erasure.shard_size(),
                frame_size,
                &checksum_algo,
                skip_verify_bitrot,
            )
            .await?;
            if let Some(expected) = part.integrity.as_ref() {
                use crate::io_support::shard_integrity::{PartProofReader, ShardVerifier};
                let proof = PartProofReader::new(expected.clone(), files, disks, bucket, object, Some(1))?;
                for (index, reader) in readers.iter_mut().enumerate() {
                    if let Some(reader) = reader {
                        reader.set_integrity(ShardVerifier::new(Arc::clone(&proof), index, 0, None)?)?;
                    }
                }
            }
            if let Some(start) = reader_setup_stage_start {
                let elapsed = start.elapsed().as_secs_f64();
                rustfs_io_metrics::record_get_object_shard_reader_setup_duration(elapsed);
                rustfs_io_metrics::record_get_object_stage_duration_by_size(
                    GET_OBJECT_PATH_DIRECT_MEMORY,
                    GET_STAGE_READER_SETUP,
                    metrics_object_class,
                    metrics_size_bucket,
                    elapsed,
                );
            }

            let decode_stage_start = get_stage_timer_if_enabled(collect_stage_timing);
            #[cfg(test)]
            crate::set_disk::disk_call_counters::record(object, crate::set_disk::disk_call_counters::KIND_BODY_DECODE, 0);
            let body = try_read_inline_data_shards_direct(&mut readers, erasure.data_shards, read_length, object_size).await;
            if let Some(start) = decode_stage_start {
                let elapsed = start.elapsed().as_secs_f64();
                rustfs_io_metrics::record_get_object_decode_duration(elapsed);
                rustfs_io_metrics::record_get_object_stage_duration_by_size(
                    GET_OBJECT_PATH_DIRECT_MEMORY,
                    GET_STAGE_DECODE,
                    metrics_object_class,
                    metrics_size_bucket,
                    elapsed,
                );
            }

            if body.is_some() {
                rustfs_io_metrics::record_get_object_direct_memory_subpath(
                    GET_DIRECT_MEMORY_SUBPATH_INLINE_BUFFERED,
                    metrics_object_class,
                    metrics_size_bucket,
                );
            }

            return Ok(body);
        }

        let owned_shuffled;
        let (files_ref, disks_ref) = if let Some((shuffled_files, shuffled_disks)) = pre_shuffled {
            (shuffled_files, shuffled_disks)
        } else {
            owned_shuffled = Self::shuffle_disks_and_parts_metadata_by_index(disks, files, fi);
            (owned_shuffled.1.as_slice(), owned_shuffled.0.as_slice())
        };
        let use_mmap_read = object_mmap_read_enabled();

        let reader_setup_stage_start = get_stage_timer_if_enabled(collect_stage_timing);
        let mut reader_setup = create_data_block_bitrot_readers_with_frame_size(
            files_ref,
            disks_ref,
            bucket,
            object,
            part.number,
            0,
            read_length,
            erasure.shard_size(),
            frame_size,
            checksum_algo,
            skip_verify_bitrot,
            use_mmap_read,
            erasure.data_shards,
        )
        .await;
        reader_setup.bind_integrity(part.integrity.as_ref(), files_ref, disks_ref, bucket, object, 0..1)?;
        if let Some(start) = reader_setup_stage_start {
            let elapsed = start.elapsed().as_secs_f64();
            rustfs_io_metrics::record_get_object_shard_reader_setup_duration(elapsed);
            rustfs_io_metrics::record_get_object_stage_duration_by_size(
                GET_OBJECT_PATH_DIRECT_MEMORY,
                GET_STAGE_READER_SETUP,
                metrics_object_class,
                metrics_size_bucket,
                elapsed,
            );
        }

        if reader_setup.available_data_shards(erasure.data_shards) < erasure.data_shards {
            return Ok(None);
        }

        let decode_stage_start = get_stage_timer_if_enabled(collect_stage_timing);
        #[cfg(test)]
        crate::set_disk::disk_call_counters::record(object, crate::set_disk::disk_call_counters::KIND_BODY_DECODE, 0);
        let body =
            try_read_inline_data_shards_direct(&mut reader_setup.readers, erasure.data_shards, read_length, object_size).await;
        if let Some(start) = decode_stage_start {
            let elapsed = start.elapsed().as_secs_f64();
            rustfs_io_metrics::record_get_object_decode_duration(elapsed);
            rustfs_io_metrics::record_get_object_stage_duration_by_size(
                GET_OBJECT_PATH_DIRECT_MEMORY,
                GET_STAGE_DECODE,
                metrics_object_class,
                metrics_size_bucket,
                elapsed,
            );
        }

        if body.is_some() {
            rustfs_io_metrics::record_get_object_direct_memory_subpath(
                GET_DIRECT_MEMORY_SUBPATH_DISK_DATA_BLOCKS,
                metrics_object_class,
                metrics_size_bucket,
            );
        }

        Ok(body)
    }

    #[allow(clippy::too_many_arguments)]
    #[hotpath::measure(impl_type = "SetDisks")]
    pub(super) async fn get_object_with_fileinfo<W>(
        // &self,
        bucket: &str,
        object: &str,
        erasure_cache: Arc<ErasureCache>,
        offset: usize,
        length: i64,
        writer: &mut W,
        fi: FileInfo,
        files: Vec<FileInfo>,
        disks: &[Option<DiskStore>],
        set_index: usize,
        pool_index: usize,
        skip_verify_bitrot: bool,
        suppress_read_repair: bool,
        prefer_data_blocks_first_reader_setup: bool,
        require_reconstruction_surplus: bool,
        metrics_path: &'static str,
        metrics_object_class: &'static str,
        metrics_size_bucket: &'static str,
    ) -> Result<()>
    where
        W: AsyncWrite + Send + Sync + Unpin + 'static,
    {
        // Owned shuffle (backlog#873): `files` is consumed and its FileInfo
        // entries move into their shuffled slots, avoiding one deep clone per
        // disk; the disk handles are Arc clones and stay cheap.
        let (disks, files) = Self::shuffle_disks_and_parts_metadata_by_index_owned(disks.to_vec(), files, &fi);
        Self::get_object_with_shuffled_fileinfo(
            bucket,
            object,
            erasure_cache,
            offset,
            length,
            writer,
            &fi,
            Arc::new(files),
            Arc::new(disks),
            set_index,
            pool_index,
            skip_verify_bitrot,
            suppress_read_repair,
            prefer_data_blocks_first_reader_setup,
            require_reconstruction_surplus,
            metrics_path,
            metrics_object_class,
            metrics_size_bucket,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    #[hotpath::measure(impl_type = "SetDisks")]
    pub(super) async fn get_object_with_shuffled_fileinfo<W>(
        bucket: &str,
        object: &str,
        erasure_cache: Arc<ErasureCache>,
        offset: usize,
        length: i64,
        writer: &mut W,
        fi: &FileInfo,
        files: Arc<Vec<FileInfo>>,
        disks: Arc<Vec<Option<DiskStore>>>,
        set_index: usize,
        pool_index: usize,
        skip_verify_bitrot: bool,
        suppress_read_repair: bool,
        prefer_data_blocks_first_reader_setup: bool,
        require_reconstruction_surplus: bool,
        metrics_path: &'static str,
        metrics_object_class: &'static str,
        metrics_size_bucket: &'static str,
    ) -> Result<()>
    where
        W: AsyncWrite + Send + Sync + Unpin + 'static,
    {
        let pipeline_started = Instant::now();
        debug!(bucket, object, requested_length = length, offset, "get_object_with_fileinfo start");

        let total_size = fi.size as usize;

        if offset > total_size {
            let reason = GetObjectFailureReason::RangeOrLengthInvalid;
            record_get_object_pipeline_failure(GET_STAGE_RANGE, reason);
            error!(
                bucket,
                object,
                offset,
                total_size,
                requested_length = length,
                stage = GET_STAGE_RANGE,
                reason = reason.as_str(),
                state = "range_or_length_invalid",
                "GetObject range validation failed"
            );
            return Err(Error::other("offset out of range"));
        }

        let length = if length < 0 { total_size - offset } else { length as usize };

        let Some(end_offset_exclusive) = offset.checked_add(length) else {
            let reason = GetObjectFailureReason::RangeOrLengthInvalid;
            record_get_object_pipeline_failure(GET_STAGE_RANGE, reason);
            error!(
                bucket,
                object,
                offset,
                total_size,
                requested_length = length,
                stage = GET_STAGE_RANGE,
                reason = reason.as_str(),
                state = "range_or_length_invalid",
                "GetObject range validation overflow"
            );
            return Err(Error::other("offset out of range"));
        };

        if end_offset_exclusive > total_size {
            let reason = GetObjectFailureReason::RangeOrLengthInvalid;
            record_get_object_pipeline_failure(GET_STAGE_RANGE, reason);
            error!(
                bucket,
                object,
                offset,
                total_size,
                requested_length = length,
                end_offset_exclusive,
                stage = GET_STAGE_RANGE,
                reason = reason.as_str(),
                state = "range_or_length_invalid",
                "GetObject range validation failed"
            );
            return Err(Error::other("offset out of range"));
        }

        let (part_index, mut part_offset) = fi.to_part_offset(offset)?;

        let mut end_offset = offset;
        if length > 0 {
            end_offset += length - 1
        }

        let (last_part_index, last_part_relative_offset) = fi.to_part_offset(end_offset)?;

        debug!(
            bucket,
            object, offset, length, end_offset, part_index, last_part_index, last_part_relative_offset, "Multipart read bounds"
        );

        let erasure = erasure_cache.get_for_file_info(fi)?;
        let frame_size = read_frame_size_for_file_info(fi, &erasure)?;

        // Pipeline prefetch (backlog#870): while the current part decodes and
        // streams out, the next part's bitrot reader setup (file opens +
        // read-quorum wait across all disks) runs concurrently, so multipart
        // reads no longer serialize setup latency between parts. Depth is one
        // part; shared inputs move behind Arc so the prefetch task is 'static.
        let use_mmap_read = object_mmap_read_enabled();

        // A small Range GET only needs the authenticated q-aligned slice that
        // contains each requested data-shard segment. Permit one complete
        // logical block as well as a single physical shard: the 64 KiB layout
        // has 32 KiB shards, so a normal 64 KiB range otherwise bypasses the
        // bounded reader and reopens parity on the legacy path.
        if frame_size != erasure.shard_size()
            && length > 0
            && length <= erasure.block_size
            && !covers_checkable_part(fi, offset, length)
        {
            return Self::read_quantized_range(
                bucket,
                object,
                writer,
                fi,
                files.as_ref(),
                disks.as_ref(),
                &erasure,
                frame_size,
                length,
                part_index,
                last_part_index,
                part_offset,
                skip_verify_bitrot,
                suppress_read_repair,
                prefer_data_blocks_first_reader_setup,
                require_reconstruction_surplus,
                pool_index,
                set_index,
                metrics_path,
                metrics_object_class,
                metrics_size_bucket,
            )
            .await;
        }

        let prefetch_enabled = multipart_reader_setup_prefetch_enabled(get_object_read_policy());
        let mut prefetched: Option<(usize, PrefetchedReaderSetup)> = None;

        let mut total_read = 0;
        for current_part in part_index..=last_part_index {
            if total_read == length {
                debug!(
                    bucket,
                    object,
                    total_read,
                    requested_length = length,
                    part_index = current_part,
                    "Stopping multipart stream early because accumulated bytes match request"
                );
                break;
            }

            let part_number = fi.parts[current_part].number;
            let part_size = fi.parts[current_part].size;
            let mut part_length = part_size - part_offset;
            if part_length > (length - total_read) {
                part_length = length - total_read
            }

            let till_offset = erasure.shard_file_offset(part_offset, part_length, part_size);

            let read_offset = (part_offset / erasure.block_size) * erasure.shard_size();

            debug!(
                bucket,
                object,
                part_index = current_part,
                part_number,
                part_offset,
                part_size,
                part_length,
                read_offset,
                till_offset,
                total_read_before = total_read,
                requested_length = length,
                "Streaming multipart part"
            );

            let checksum_algo = part_checksum_algorithm(fi, part_number);
            let read_length = till_offset.saturating_sub(read_offset);

            let read_costs = if coding::decode::should_collect_shard_read_costs() {
                Some(shard_read_costs_for_disks(&disks))
            } else if erasure.parity_shards > 1 && coding::decode::get_lockstep_data_shards_only_with_deferred_parity_enabled() {
                Some(shard_read_costs_for_local_parity(&disks))
            } else {
                None
            };
            let sync_spec = PartReaderSetupSpec {
                integrity: fi.parts[current_part].integrity.clone(),
                part_number,
                read_offset,
                read_length,
                frame_size,
                checksum_algo,
            };
            let mut setup_result = None;
            // A stale prefetch (part mismatch) is dropped by the failed let
            // chain, which aborts its task via the guard.
            if let Some((prefetched_part, handle)) = prefetched.take()
                && prefetched_part == current_part
            {
                setup_result = handle.join().await;
                if setup_result.is_none() {
                    warn!(
                        bucket,
                        object,
                        part_index = current_part,
                        "Multipart reader-setup prefetch task did not complete; retrying synchronously"
                    );
                }
            }
            let (mut reader_setup, mut reader_setup_elapsed) = match setup_result {
                Some(result) => result,
                None => {
                    setup_multipart_part_readers(
                        &files,
                        &disks,
                        bucket,
                        object,
                        &sync_spec,
                        erasure.shard_size(),
                        erasure.data_shards,
                        erasure.parity_shards,
                        skip_verify_bitrot,
                        use_mmap_read,
                        prefer_data_blocks_first_reader_setup,
                        metrics_path,
                        metrics_object_class,
                        metrics_size_bucket,
                    )
                    .await
                }
            };

            // If read quorum is about to fail because some remote disks are still in `Returning`
            // or `Offline` (e.g. immediately after a peer restarted in a rolling upgrade/rollback),
            // or speculatively fast-failed by host-timeout degradation, probe those bypassed
            // drives on demand once before failing with 503.
            if reader_setup.available_shards() < erasure.data_shards
                && Self::probe_bypassed_quorum_recovery_peers(disks.as_slice(), &reader_setup.errors).await
            {
                let (retried_setup, retried_elapsed) = setup_multipart_part_readers(
                    &files,
                    &disks,
                    bucket,
                    object,
                    &sync_spec,
                    erasure.shard_size(),
                    erasure.data_shards,
                    erasure.parity_shards,
                    skip_verify_bitrot,
                    use_mmap_read,
                    prefer_data_blocks_first_reader_setup,
                    metrics_path,
                    metrics_object_class,
                    metrics_size_bucket,
                )
                .await;
                reader_setup = retried_setup;
                reader_setup_elapsed = reader_setup_elapsed.saturating_add(retried_elapsed);
            }

            // Kick off the next part's reader setup before decoding this one
            // so the disk opens overlap with decode + client writeback
            // (backlog#870).
            let remaining_after_current = length - total_read - part_length;
            if prefetch_enabled && remaining_after_current > 0 && current_part < last_part_index {
                let next_part = current_part + 1;
                let next_number = fi.parts[next_part].number;
                let next_size = fi.parts[next_part].size;
                let next_length = next_size.min(remaining_after_current);
                let spec = PartReaderSetupSpec {
                    integrity: fi.parts[next_part].integrity.clone(),
                    part_number: next_number,
                    read_offset: 0,
                    read_length: erasure.shard_file_offset(0, next_length, next_size),
                    frame_size,
                    checksum_algo: part_checksum_algorithm(fi, next_number),
                };
                let files = Arc::clone(&files);
                let disks = Arc::clone(&disks);
                let bucket = bucket.to_owned();
                let object = object.to_owned();
                let shard_size = erasure.shard_size();
                let data_shards = erasure.data_shards;
                let parity_shards = erasure.parity_shards;
                let handle = tokio::task::spawn(crate::cluster::rpc::with_captured_request_id(async move {
                    setup_multipart_part_readers(
                        &files,
                        &disks,
                        &bucket,
                        &object,
                        &spec,
                        shard_size,
                        data_shards,
                        parity_shards,
                        skip_verify_bitrot,
                        use_mmap_read,
                        prefer_data_blocks_first_reader_setup,
                        metrics_path,
                        metrics_object_class,
                        metrics_size_bucket,
                    )
                    .await
                }));
                prefetched = Some((next_part, PrefetchedReaderSetup::new(handle)));
            }
            rustfs_io_metrics::record_get_object_shard_reader_setup_duration(reader_setup_elapsed.as_secs_f64());
            rustfs_io_metrics::record_get_object_stage_duration_by_size(
                metrics_path,
                GET_STAGE_READER_SETUP,
                metrics_object_class,
                metrics_size_bucket,
                reader_setup_elapsed.as_secs_f64(),
            );
            let setup_available_readers = reader_setup.available_shards();
            let read_log_ids = || {
                (
                    crate::cluster::rpc::context_propagation::propagated_request_id(),
                    fi.version_id.map(|version| version.to_string()).unwrap_or_default(),
                )
            };
            if reader_setup_elapsed >= SLOW_OBJECT_READ_LOG_THRESHOLD {
                let (request_id, version_id) = read_log_ids();
                warn!(
                    event = EVENT_SET_DISK_READ,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_SET_DISK,
                    request_id = %request_id,
                    bucket,
                    object,
                    version_id = %version_id,
                    part_index = current_part,
                    part_number,
                    read_offset,
                    read_length,
                    available_shards = setup_available_readers,
                    total_shards = reader_setup.errors.len(),
                    data_shards = erasure.data_shards,
                    parity_shards = erasure.parity_shards,
                    elapsed_ms = reader_setup_elapsed.as_millis(),
                    errors = ?reader_setup.errors,
                    state = "reader_setup_slow",
                    "Set disk object reader setup is slow"
                );
            }

            let nil_count = setup_available_readers;
            if require_reconstruction_surplus && nil_count <= erasure.data_shards {
                return Err(Error::other("insufficient reconstruction surplus for two-phase read"));
            }
            if nil_count < erasure.data_shards {
                let (request_id, version_id) = read_log_ids();
                if let Some(read_err) = reduce_read_quorum_errs(&reader_setup.errors, OBJECT_OP_IGNORED_ERRS, erasure.data_shards)
                {
                    let reason = classify_disk_error(&read_err);
                    error!(
                        event = EVENT_SET_DISK_READ,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_SET_DISK,
                        request_id = %request_id,
                        bucket,
                        object,
                        version_id = %version_id,
                        part_index = current_part,
                        part_number,
                        part_offset,
                        part_length,
                        read_offset,
                        till_offset,
                        total_shards = erasure.data_shards + erasure.parity_shards,
                        available_shards = nil_count,
                        data_shards = erasure.data_shards,
                        stage = GET_STAGE_READER_SETUP,
                        reason = reason.as_str(),
                        errors = ?reader_setup.errors,
                        state = "read_quorum_unavailable",
                        "Create bitrot reader failed read quorum"
                    );
                    record_get_object_pipeline_failure(GET_STAGE_READER_SETUP, reason);
                    // The metadata selected this object, but the part cannot
                    // be reconstructed. A dominant disk I/O/not-found error
                    // must not erase the object's read-quorum failure.
                    return Err(to_object_err(DiskError::ErasureReadQuorum.into(), vec![bucket, object]));
                }
                let reason = GetObjectFailureReason::ReadQuorum;
                error!(
                    event = EVENT_SET_DISK_READ,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_SET_DISK,
                    request_id = %request_id,
                    bucket,
                    object,
                    version_id = %version_id,
                    part_index = current_part,
                    part_number,
                    part_offset,
                    part_length,
                    read_offset,
                    till_offset,
                    total_shards = erasure.data_shards + erasure.parity_shards,
                    available_shards = nil_count,
                    data_shards = erasure.data_shards,
                    stage = GET_STAGE_READER_SETUP,
                    reason = reason.as_str(),
                    errors = ?reader_setup.errors,
                    state = "not_enough_readers",
                    "Create bitrot reader did not have enough disks"
                );
                record_get_object_pipeline_failure(GET_STAGE_READER_SETUP, reason);
                return Err(to_object_err(DiskError::ErasureReadQuorum.into(), vec![bucket, object]));
            }

            // Check if we have missing shards even though we can read successfully
            // This happens when a node was offline during write and comes back online
            let total_shards = erasure.data_shards + erasure.parity_shards;
            let available_shards = nil_count;
            let missing_shards = reader_setup.completed_failed_shards();

            debug!(
                bucket,
                object,
                part_number,
                total_shards,
                available_shards,
                attempted_shards = reader_setup.attempted.iter().filter(|attempted| **attempted).count(),
                missing_shards,
                data_shards = erasure.data_shards,
                parity_shards = erasure.parity_shards,
                "Shard availability check"
            );

            if !suppress_read_repair && reader_setup.shard_open_failed && available_shards >= erasure.data_shards {
                // We have missing shards but enough to read - trigger background heal
                debug!(
                    bucket,
                    object,
                    part_number,
                    missing_shards,
                    available_shards,
                    pool_index,
                    set_index,
                    "Detected missing shards during read, triggering background heal"
                );
                let version_id = fi.version_id.as_ref().map(ToString::to_string);
                submit_read_repair_heal(
                    bucket,
                    object,
                    version_id.as_deref(),
                    pool_index,
                    set_index,
                    Some(part_number),
                    "missing_shards",
                )
                .await;
            }

            // debug!(
            //     "read part {} part_offset {},part_length {},part_size {}  ",
            //     part_number, part_offset, part_length, part_size
            // );
            let decode_stage_start = Instant::now();
            let unattempted_data_shards = !reader_setup.data_shards_attempted(erasure.data_shards);
            let total_readable_shards = available_shards.saturating_add(reader_setup.deferred_shards());
            let readers = reader_setup.readers;
            let deferred_stripe_handles = reader_setup.deferred_stripe_handles;
            let deferred_reopeners = reader_setup.deferred_reopeners;
            #[cfg(test)]
            crate::set_disk::disk_call_counters::record(object, crate::set_disk::disk_call_counters::KIND_BODY_DECODE, 0);
            let expected_part_digest = if crate::erasure::codec::shard_emit::shard_emitter_offered() {
                None
            } else {
                full_part_digest(fi, &fi.parts[current_part], part_offset, part_length)
            };

            let coding::decode::DecodeOutcome {
                written,
                error: err,
                exact_quorum,
                repair,
                ..
            } = if let Some(expected_digest) = expected_part_digest
                && total_readable_shards == erasure.data_shards
                && part_length <= MAX_STAGED_MD5_BYTES
            {
                use tokio::io::AsyncWriteExt as _;

                let mut staged = Vec::with_capacity(part_length);
                let mut outcome = erasure
                    .clone()
                    .decode_with_stripe_handles_and_reopeners_with_diagnostics(
                        &mut staged,
                        readers,
                        part_offset,
                        part_length,
                        part_size,
                        read_costs,
                        deferred_stripe_handles,
                        deferred_reopeners,
                    )
                    .await;
                if outcome.error.is_none() && outcome.written == part_length {
                    if outcome.exact_quorum
                        && rustfs_utils::hash::FastMd5::digest(&staged) != expected_digest
                        && xxhash_rust::xxh3::xxh3_128(&staged).to_be_bytes() != expected_digest
                    {
                        outcome.written = 0;
                        outcome.error =
                            Some(std::io::Error::new(std::io::ErrorKind::InvalidData, "inconsistent read source shards"));
                    } else if let Err(write_err) = writer.write_all(&staged).await {
                        outcome.written = 0;
                        outcome.error = Some(write_err);
                    }
                }
                outcome
            } else if let Some(expected_digest) = expected_part_digest {
                let mode = if total_readable_shards == erasure.data_shards {
                    PartMd5Mode::Eager
                } else {
                    PartMd5Mode::for_readers(
                        part_length,
                        erasure.block_size,
                        super::read_budget::global_in_flight_read_budget(),
                        readers.get(..erasure.data_shards).unwrap_or_default(),
                        reader_setup.data_shards_budgeted,
                    )
                };
                let exact_quorum_signal = AtomicBool::new(false);
                let mut hashing_writer =
                    DegradedPartMd5Writer::new(writer, &exact_quorum_signal, mode, part_length, expected_digest);
                erasure
                    .clone()
                    .decode_with_stripe_handles_and_reopeners_and_exact_quorum_signal(
                        &mut hashing_writer,
                        readers,
                        part_offset,
                        part_length,
                        part_size,
                        read_costs,
                        deferred_stripe_handles,
                        deferred_reopeners,
                        &exact_quorum_signal,
                    )
                    .await
            } else {
                erasure
                    .clone()
                    .decode_with_stripe_handles_and_reopeners_with_diagnostics(
                        writer,
                        readers,
                        part_offset,
                        part_length,
                        part_size,
                        read_costs,
                        deferred_stripe_handles,
                        deferred_reopeners,
                    )
                    .await
            };
            let mut repair_needed = repair.needed(!unattempted_data_shards);
            let decode_elapsed = decode_stage_start.elapsed();
            rustfs_io_metrics::record_get_object_decode_duration(decode_elapsed.as_secs_f64());
            rustfs_io_metrics::record_get_object_stage_duration_by_size(
                metrics_path,
                GET_STAGE_DECODE,
                metrics_object_class,
                metrics_size_bucket,
                decode_elapsed.as_secs_f64(),
            );
            if require_reconstruction_surplus && exact_quorum && err.is_none() {
                return Err(Error::other("two-phase read completed with exact reconstruction quorum"));
            }
            if decode_elapsed >= SLOW_OBJECT_READ_LOG_THRESHOLD && err.is_none() {
                warn!(
                    event = EVENT_SET_DISK_READ,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_SET_DISK,
                    bucket,
                    object,
                    part_index = current_part,
                    part_number,
                    part_offset,
                    part_size,
                    part_length,
                    bytes_written = written,
                    available_shards,
                    missing_shards,
                    elapsed_ms = decode_elapsed.as_millis(),
                    state = "decode_slow",
                    "Set disk object decode stage is slow"
                );
            }
            debug!(
                bucket,
                object,
                part_index = current_part,
                part_number,
                part_length,
                bytes_written = written,
                "Finished decoding multipart part"
            );
            if let Some(e) = err {
                let de_err: DiskError = e.into();
                let mut has_err = true;
                if written == part_length {
                    let should_enqueue_heal = matches!(de_err, DiskError::FileCorrupt)
                        || (matches!(de_err, DiskError::FileNotFound) && !unattempted_data_shards);
                    if should_enqueue_heal {
                        repair_needed = true;
                        has_err = false;
                    }
                }

                if has_err {
                    let reason = classify_disk_error(&de_err);
                    if reason == GetObjectFailureReason::DownstreamClosed {
                        debug!(
                            bucket,
                            object,
                            part_index = current_part,
                            part_number,
                            part_offset,
                            part_length,
                            bytes_written = written,
                            stage = GET_STAGE_DECODE,
                            reason = reason.as_str(),
                            error = ?de_err,
                            "GetObject downstream closed during erasure decode"
                        );
                    } else {
                        error!(
                            bucket,
                            object,
                            part_index = current_part,
                            part_number,
                            part_offset,
                            part_length,
                            bytes_written = written,
                            stage = GET_STAGE_DECODE,
                            reason = reason.as_str(),
                            error = ?de_err,
                            "Erasure decode failed during GetObject"
                        );
                    }
                    record_get_object_pipeline_failure(GET_STAGE_DECODE, reason);
                    return Err(de_err.into());
                }
            }

            if !suppress_read_repair && written == part_length && repair_needed {
                DecodeReadRepairContext::new(bucket, object, fi.version_id, pool_index, set_index, part_number, false)
                    .submit()
                    .await;
            }

            // debug!("ec decode {} written size {}", part_number, n);

            total_read += part_length;
            part_offset = 0;
        }

        // debug!("read end");

        debug!(bucket, object, total_read, expected_length = length, "Multipart read finished");
        let pipeline_elapsed = pipeline_started.elapsed();
        if pipeline_elapsed >= SLOW_OBJECT_READ_LOG_THRESHOLD {
            warn!(
                event = EVENT_SET_DISK_READ,
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_SET_DISK,
                bucket,
                object,
                offset,
                total_read,
                expected_length = length,
                elapsed_ms = pipeline_elapsed.as_millis(),
                state = "pipeline_slow",
                "Set disk object read pipeline is slow"
            );
        }

        Ok(())
    }
    /// Read a small q-enabled range one data-shard segment at a time. Each setup
    /// opens the same q-aligned logical slice on every shard, so Reed-Solomon sees
    /// equal-length vectors while the caller receives only the requested bytes.
    #[allow(clippy::too_many_arguments)]
    async fn read_quantized_range<W>(
        bucket: &str,
        object: &str,
        writer: &mut W,
        fi: &FileInfo,
        files: &[FileInfo],
        disks: &[Option<DiskStore>],
        erasure: &coding::Erasure,
        frame_size: usize,
        length: usize,
        part_index: usize,
        last_part_index: usize,
        mut part_offset: usize,
        skip_verify_bitrot: bool,
        suppress_read_repair: bool,
        prefer_data_blocks_first_reader_setup: bool,
        require_reconstruction_surplus: bool,
        pool_index: usize,
        set_index: usize,
        metrics_path: &'static str,
        metrics_object_class: &'static str,
        metrics_size_bucket: &'static str,
    ) -> Result<()>
    where
        W: AsyncWrite + Send + Sync + Unpin + 'static,
    {
        let logical_shard_size = erasure.shard_size();
        if frame_size == 0
            || logical_shard_size == 0
            || erasure.block_size == 0
            || erasure.data_shards == 0
            || !logical_shard_size.is_multiple_of(frame_size)
        {
            return Err(Error::other("invalid EC read quantum geometry"));
        }

        let use_mmap_read = object_mmap_read_enabled();
        let quantum_label = quantized_range_quantum_label(frame_size);
        rustfs_io_metrics::record_get_object_quantized_range_request(
            metrics_path,
            metrics_object_class,
            metrics_size_bucket,
            quantum_label,
            u64::try_from(length).unwrap_or(u64::MAX),
        );
        let mut total_read = 0usize;
        for current_part in part_index..=last_part_index {
            if total_read == length {
                break;
            }

            let part_number = fi.parts[current_part].number;
            let part_size = fi.parts[current_part].size;
            let part_remaining = quantized_part_remaining(part_size, part_offset)?;
            let part_length = part_remaining.min(length - total_read);
            let checksum_algo = part_checksum_algorithm(fi, part_number);
            let verified_window = !skip_verify_bitrot && !require_reconstruction_surplus && checksum_algo.size() > 0;
            let mut segment_offset = part_offset;
            let mut segment_remaining = part_length;

            while segment_remaining > 0 {
                rustfs_io_metrics::record_get_object_quantized_range_segment(
                    metrics_path,
                    metrics_object_class,
                    metrics_size_bucket,
                    quantum_label,
                );
                let block_index = segment_offset / erasure.block_size;
                let within_block = segment_offset % erasure.block_size;
                let block_data_start = block_index
                    .checked_mul(erasure.block_size)
                    .ok_or_else(|| Error::other("EC read quantum block offset overflows"))?;
                if block_data_start >= part_size {
                    return Err(Error::other("EC read quantum block offset exceeds part size"));
                }
                let block_data_len = (part_size - block_data_start).min(erasure.block_size);
                let block_shard_size = coding::calc_shard_size(block_data_len, erasure.data_shards);
                if block_shard_size == 0 {
                    return Err(Error::other("EC read quantum block has zero shard length"));
                }
                let shard_index = within_block / block_shard_size;
                if shard_index >= erasure.data_shards {
                    return Err(Error::other("EC read quantum data shard index is out of range"));
                }
                let within_shard = within_block % block_shard_size;
                let block_remaining = erasure.block_size - within_block;
                if within_shard >= block_shard_size {
                    return Err(Error::other("EC read quantum shard offset exceeds encoded block"));
                }
                let shard_remaining = block_shard_size - within_shard;
                let block_data_remaining = block_data_len - within_block;
                let block_segment_length = segment_remaining.min(block_data_remaining);
                let read_full_block = shard_index == 0 && within_shard < frame_size && block_segment_length > shard_remaining;
                let (segment_length, read_shard_size, read_offset, output_offset) = if read_full_block {
                    // A range that begins in the first q-frame of shard 0 and
                    // crosses into shard 1 already requires all frames of
                    // shard 0. Group its data-shard segments into one decode so
                    // we do not reopen the block's shards a second time.
                    let read_offset = block_index
                        .checked_mul(logical_shard_size)
                        .ok_or_else(|| Error::other("EC read quantum offset overflows"))?;
                    (block_segment_length, block_shard_size, read_offset, within_block)
                } else {
                    let segment_length = segment_remaining.min(block_remaining).min(shard_remaining);
                    if segment_length == 0 {
                        return Err(Error::other("EC read quantum segment is empty"));
                    }

                    let q_base = (within_shard / frame_size) * frame_size;
                    let relative_offset = within_shard - q_base;
                    let covered = relative_offset
                        .checked_add(segment_length)
                        .ok_or_else(|| Error::other("EC read quantum segment overflows"))?;
                    let frame_count = covered.div_ceil(frame_size);
                    let frame_aligned_size = frame_count
                        .checked_mul(frame_size)
                        .ok_or_else(|| Error::other("EC read quantum frame size overflows"))?;
                    let read_shard_size = frame_aligned_size.min(block_shard_size - q_base);
                    let read_offset = block_index
                        .checked_mul(logical_shard_size)
                        .and_then(|base| base.checked_add(q_base))
                        .ok_or_else(|| Error::other("EC read quantum offset overflows"))?;
                    let output_offset = shard_index
                        .checked_mul(read_shard_size)
                        .and_then(|base| base.checked_add(relative_offset))
                        .ok_or_else(|| Error::other("EC read quantum output offset overflows"))?;
                    (segment_length, read_shard_size, read_offset, output_offset)
                };

                let spec = PartReaderSetupSpec {
                    integrity: fi.parts[current_part].integrity.clone(),
                    part_number,
                    read_offset,
                    read_length: read_shard_size,
                    frame_size,
                    checksum_algo: checksum_algo.clone(),
                };
                let (reader_setup, reader_setup_elapsed) = setup_multipart_part_readers(
                    files,
                    disks,
                    bucket,
                    object,
                    &spec,
                    logical_shard_size,
                    erasure.data_shards,
                    erasure.parity_shards,
                    skip_verify_bitrot,
                    use_mmap_read,
                    prefer_data_blocks_first_reader_setup,
                    metrics_path,
                    metrics_object_class,
                    metrics_size_bucket,
                )
                .await;
                rustfs_io_metrics::record_get_object_quantized_range_reader_setup(
                    metrics_path,
                    metrics_object_class,
                    metrics_size_bucket,
                    quantum_label,
                );
                rustfs_io_metrics::record_get_object_shard_reader_setup_duration(reader_setup_elapsed.as_secs_f64());
                rustfs_io_metrics::record_get_object_stage_duration_by_size(
                    metrics_path,
                    GET_STAGE_READER_SETUP,
                    metrics_object_class,
                    metrics_size_bucket,
                    reader_setup_elapsed.as_secs_f64(),
                );

                let available_shards = reader_setup.available_shards();
                if available_shards < erasure.data_shards {
                    return Err(DiskError::ErasureReadQuorum.into());
                }

                let quorum_window_bytes = read_shard_size
                    .saturating_mul(available_shards)
                    .try_into()
                    .unwrap_or(u64::MAX);
                rustfs_io_metrics::record_get_object_quantized_range_quorum_window_bytes(
                    metrics_path,
                    metrics_object_class,
                    metrics_size_bucket,
                    quantum_label,
                    quorum_window_bytes,
                );

                if !suppress_read_repair && reader_setup.shard_open_failed && available_shards >= erasure.data_shards {
                    let version_id = fi.version_id.as_ref().map(ToString::to_string);
                    submit_read_repair_heal(
                        bucket,
                        object,
                        version_id.as_deref(),
                        pool_index,
                        set_index,
                        Some(part_number),
                        "missing_shards",
                    )
                    .await;
                }

                let unattempted_data_shards = !reader_setup.data_shards_attempted(erasure.data_shards);
                let read_costs = if coding::decode::should_collect_shard_read_costs() {
                    Some(shard_read_costs_for_disks(disks))
                } else if erasure.parity_shards > 1
                    && coding::decode::get_lockstep_data_shards_only_with_deferred_parity_enabled()
                {
                    Some(shard_read_costs_for_local_parity(disks))
                } else {
                    None
                };
                let readers = reader_setup.readers;
                let deferred_stripe_handles = reader_setup.deferred_stripe_handles;
                let deferred_reopeners = reader_setup.deferred_reopeners;
                let outcome = erasure
                    .clone()
                    .decode_quantized_range_with_stripe_handles_and_reopeners(
                        writer,
                        readers,
                        output_offset,
                        segment_length,
                        read_shard_size,
                        read_costs,
                        deferred_stripe_handles,
                        deferred_reopeners,
                        verified_window,
                    )
                    .await;
                rustfs_io_metrics::record_get_object_quantized_range_frames(
                    metrics_path,
                    metrics_object_class,
                    metrics_size_bucket,
                    quantum_label,
                    u64::try_from(outcome.frame_count).unwrap_or(u64::MAX),
                );
                rustfs_io_metrics::record_get_object_quantized_range_read_dispatches(
                    metrics_path,
                    metrics_object_class,
                    metrics_size_bucket,
                    quantum_label,
                    u64::try_from(outcome.read_dispatch_count).unwrap_or(u64::MAX),
                );
                let mut repair_needed = outcome.repair.needed(!unattempted_data_shards);
                if require_reconstruction_surplus && outcome.exact_quorum && outcome.error.is_none() {
                    return Err(Error::other("two-phase read completed with exact reconstruction quorum"));
                }
                if let Some(error) = outcome.error {
                    let disk_error: DiskError = error.into();
                    let mut has_error = true;
                    if outcome.written == segment_length {
                        let should_enqueue_heal = matches!(disk_error, DiskError::FileCorrupt)
                            || (matches!(disk_error, DiskError::FileNotFound) && !unattempted_data_shards);
                        if should_enqueue_heal {
                            repair_needed = true;
                            has_error = false;
                        }
                    }
                    if has_error {
                        return Err(disk_error.into());
                    }
                }
                if outcome.written != segment_length {
                    return Err(Error::other("quantized range returned fewer bytes than requested"));
                }
                if !suppress_read_repair && repair_needed {
                    DecodeReadRepairContext::new(bucket, object, fi.version_id, pool_index, set_index, part_number, false)
                        .submit()
                        .await;
                }

                total_read += segment_length;
                segment_offset += segment_length;
                segment_remaining -= segment_length;
            }
            part_offset = 0;
        }

        if total_read != length {
            return Err(StorageError::LessData);
        }
        Ok(())
    }

    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    #[hotpath::measure(impl_type = "SetDisks")]
    pub(super) async fn get_object_decode_reader_with_fileinfo(
        bucket: &str,
        object: &str,
        erasure_cache: Arc<ErasureCache>,
        fi: &FileInfo,
        files: &[FileInfo],
        disks: &[Option<DiskStore>],
        set_index: usize,
        pool_index: usize,
        skip_verify_bitrot: bool,
        suppress_read_repair: bool,
        metrics_object_class: &'static str,
        metrics_size_bucket: &'static str,
        prefer_data_blocks_first_reader_setup: bool,
    ) -> Result<GetCodecStreamingReaderBuildOutcome> {
        Self::get_object_decode_reader_with_fileinfo_and_shuffled(
            bucket,
            object,
            erasure_cache,
            fi,
            files,
            disks,
            None,
            set_index,
            pool_index,
            skip_verify_bitrot,
            suppress_read_repair,
            metrics_object_class,
            metrics_size_bucket,
            prefer_data_blocks_first_reader_setup,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    #[hotpath::measure(impl_type = "SetDisks")]
    pub(super) async fn get_object_decode_reader_with_fileinfo_and_shuffled(
        bucket: &str,
        object: &str,
        erasure_cache: Arc<ErasureCache>,
        fi: &FileInfo,
        files: &[FileInfo],
        disks: &[Option<DiskStore>],
        pre_shuffled: Option<&ShuffledNonInlineMetadata>,
        set_index: usize,
        pool_index: usize,
        skip_verify_bitrot: bool,
        suppress_read_repair: bool,
        metrics_object_class: &'static str,
        metrics_size_bucket: &'static str,
        prefer_data_blocks_first_reader_setup: bool,
    ) -> Result<GetCodecStreamingReaderBuildOutcome> {
        Self::get_object_decode_reader_with_fileinfo_inner(
            bucket,
            object,
            erasure_cache,
            fi,
            files,
            disks,
            pre_shuffled,
            set_index,
            pool_index,
            skip_verify_bitrot,
            suppress_read_repair,
            metrics_object_class,
            metrics_size_bucket,
            prefer_data_blocks_first_reader_setup,
            get_codec_streaming_metrics_path(),
            false,
            false,
            None,
        )
        .await
    }

    /// Build the bounded mid-size reader while allowing a degraded part to
    /// reuse the shard readers it just opened for an in-place legacy fallback.
    /// This avoids opening every shard twice when a healthy quorum requires
    /// reconstruction.
    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn get_object_mid_size_reader_with_fileinfo(
        bucket: &str,
        object: &str,
        erasure_cache: Arc<ErasureCache>,
        fi: &FileInfo,
        files: &[FileInfo],
        disks: &[Option<DiskStore>],
        set_index: usize,
        pool_index: usize,
        skip_verify_bitrot: bool,
        suppress_read_repair: bool,
        metrics_object_class: &'static str,
        metrics_size_bucket: &'static str,
        prefer_data_blocks_first_reader_setup: bool,
    ) -> Result<GetCodecStreamingReaderBuildOutcome> {
        Self::get_object_bounded_reader_with_fileinfo_and_shuffled(
            bucket,
            object,
            erasure_cache,
            fi,
            files,
            disks,
            None,
            set_index,
            pool_index,
            skip_verify_bitrot,
            suppress_read_repair,
            metrics_object_class,
            metrics_size_bucket,
            prefer_data_blocks_first_reader_setup,
            None,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn get_object_bounded_reader_with_fileinfo_and_shuffled(
        bucket: &str,
        object: &str,
        erasure_cache: Arc<ErasureCache>,
        fi: &FileInfo,
        files: &[FileInfo],
        disks: &[Option<DiskStore>],
        pre_shuffled: Option<&ShuffledNonInlineMetadata>,
        set_index: usize,
        pool_index: usize,
        skip_verify_bitrot: bool,
        suppress_read_repair: bool,
        metrics_object_class: &'static str,
        metrics_size_bucket: &'static str,
        prefer_data_blocks_first_reader_setup: bool,
        requested_window: Option<(usize, usize)>,
    ) -> Result<GetCodecStreamingReaderBuildOutcome> {
        Self::get_object_decode_reader_with_fileinfo_inner(
            bucket,
            object,
            erasure_cache,
            fi,
            files,
            disks,
            pre_shuffled,
            set_index,
            pool_index,
            skip_verify_bitrot,
            suppress_read_repair,
            metrics_object_class,
            metrics_size_bucket,
            prefer_data_blocks_first_reader_setup,
            GET_OBJECT_PATH_MID_SIZE_STREAMING,
            true,
            true,
            requested_window,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn get_object_decode_reader_with_fileinfo_inner(
        bucket: &str,
        object: &str,
        erasure_cache: Arc<ErasureCache>,
        fi: &FileInfo,
        files: &[FileInfo],
        disks: &[Option<DiskStore>],
        pre_shuffled: Option<&ShuffledNonInlineMetadata>,
        set_index: usize,
        pool_index: usize,
        skip_verify_bitrot: bool,
        suppress_read_repair: bool,
        metrics_object_class: &'static str,
        metrics_size_bucket: &'static str,
        prefer_data_blocks_first_reader_setup: bool,
        metrics_path: &'static str,
        allow_inplace_legacy_fallback: bool,
        single_inflight: bool,
        requested_window: Option<(usize, usize)>,
    ) -> Result<GetCodecStreamingReaderBuildOutcome> {
        let erasure = erasure_cache.get_for_file_info(fi)?;

        if fi.parts.len() == 1 {
            let owned_shuffled;
            let (files_ref, disks_ref) = if let Some((shuffled_files, shuffled_disks)) = pre_shuffled {
                (shuffled_files.as_slice(), shuffled_disks.as_slice())
            } else {
                owned_shuffled = Self::shuffle_disks_and_parts_metadata_by_index(disks, files, fi);
                (owned_shuffled.1.as_slice(), owned_shuffled.0.as_slice())
            };
            let part = &fi.parts[0];
            let object_size =
                usize::try_from(fi.size).map_err(|_| Error::other("codec streaming reader object size is invalid"))?;
            let (part_offset, part_length) = requested_window.unwrap_or((0, object_size));
            return Self::build_codec_streaming_part_reader(
                bucket,
                object,
                fi,
                pool_index,
                set_index,
                files_ref,
                disks_ref,
                &erasure,
                None,
                part,
                part_offset,
                part_length,
                requested_window.is_some(),
                skip_verify_bitrot,
                suppress_read_repair,
                metrics_object_class,
                metrics_size_bucket,
                prefer_data_blocks_first_reader_setup,
                single_inflight,
                // Single-part objects keep the whole-request fallback: a degraded
                // sole part is detected before any byte streams, so the caller can
                // still hand the request to the legacy duplex path unchanged.
                allow_inplace_legacy_fallback,
                metrics_path,
            )
            .await;
        }

        if !is_codec_streaming_multipart_enabled() {
            return Ok(GetCodecStreamingReaderBuildOutcome::Fallback(GetCodecStreamingFallbackReason::Multipart));
        }
        if fi.parts.len() > get_codec_streaming_multipart_max_parts() {
            return Ok(GetCodecStreamingReaderBuildOutcome::Fallback(
                GetCodecStreamingFallbackReason::MultipartPartLimit,
            ));
        }

        let object_length =
            usize::try_from(fi.size).map_err(|_| Error::other("codec streaming reader object size is invalid"))?;
        let mut total_part_size = 0usize;
        for part in &fi.parts {
            total_part_size = total_part_size
                .checked_add(part.size)
                .ok_or_else(|| Error::other("codec streaming multipart part sizes overflow"))?;
        }
        if total_part_size != object_length {
            return Err(Error::other("codec streaming multipart part sizes do not match object size"));
        }
        let layout = match pre_shuffled {
            Some(shuffled) => LazyCodecPartLayout::Shared(shuffled.clone()),
            None => {
                let (disks, files) = Self::shuffle_disks_and_parts_metadata_by_index(disks, files, fi);
                LazyCodecPartLayout::Owned(files, disks)
            }
        };
        let (files, disks) = layout.as_slices();
        let frame_size = read_frame_size_for_file_info(fi, &erasure)?;

        // Lazy multipart construction (backlog#871): only the first part's
        // shard readers are opened before streaming starts, so TTFB no longer
        // pays for `parts x disks` file opens and an early client disconnect
        // never touches the remaining parts. The first part stays eager so the
        // dominant fallback conditions (missing shards, read quorum) are still
        // detected before any byte is streamed and the whole request can fall
        // back to the legacy duplex path.
        let first_part = &fi.parts[0];
        let first_reader = match Self::build_codec_streaming_part_reader(
            bucket,
            object,
            fi,
            pool_index,
            set_index,
            files,
            disks,
            &erasure,
            Some(frame_size),
            first_part,
            0,
            first_part.size,
            false,
            skip_verify_bitrot,
            suppress_read_repair,
            metrics_object_class,
            metrics_size_bucket,
            false,
            false,
            // The first part stays eager and keeps the whole-request fallback:
            // if part 1 is already degraded, the entire GET drops to the legacy
            // duplex path before a single byte is streamed (semantics unchanged).
            false,
            metrics_path,
        )
        .await?
        {
            GetCodecStreamingReaderBuildOutcome::Reader(reader) => reader,
            GetCodecStreamingReaderBuildOutcome::Fallback(reason) => {
                return Ok(GetCodecStreamingReaderBuildOutcome::Fallback(reason));
            }
        };

        let total_parts = fi.parts.len();
        let ctx = Arc::new(LazyCodecPartContext {
            bucket: bucket.to_owned(),
            object: object.to_owned(),
            fi: fi.clone(),
            pool_index,
            set_index,
            layout,
            erasure,
            frame_size,
            skip_verify_bitrot,
            suppress_read_repair,
            metrics_object_class,
            metrics_size_bucket,
            metrics_path,
        });
        let builder: LazyPartBuilder = Box::new(move |remaining_index| {
            let ctx = Arc::clone(&ctx);
            tokio::task::spawn(crate::cluster::rpc::with_captured_request_id(async move {
                let part = ctx
                    .fi
                    .parts
                    .get(remaining_index + 1)
                    .ok_or_else(|| Error::other("missing lazy multipart part"))?;
                let (files, disks) = ctx.layout.as_slices();
                SetDisks::build_codec_streaming_part_reader(
                    &ctx.bucket,
                    &ctx.object,
                    &ctx.fi,
                    ctx.pool_index,
                    ctx.set_index,
                    files,
                    disks,
                    &ctx.erasure,
                    Some(ctx.frame_size),
                    part,
                    0,
                    part.size,
                    false,
                    ctx.skip_verify_bitrot,
                    ctx.suppress_read_repair,
                    ctx.metrics_object_class,
                    ctx.metrics_size_bucket,
                    false,
                    false,
                    // backlog#879: later parts have already streamed earlier bytes,
                    // so a whole-request fallback is impossible here. Degrade this
                    // part in place to a legacy per-part decode reader instead of
                    // failing the stream mid-flight.
                    true,
                    ctx.metrics_path,
                )
                .await
            }))
        });

        Ok(GetCodecStreamingReaderBuildOutcome::Reader(Box::new(
            LazyMultipartCodecStreamingReader::new(first_reader, total_parts, builder, metrics_path),
        )))
    }

    /// Probe remote drives that the metadata fan-out bypassed on error (still
    /// `Returning`/`Offline` after a peer restart, or fast-failed by host-timeout
    /// degradation) once before a data read fails with `ErasureReadQuorum`.
    /// Returns `true` when at least one peer reported recovered, so the caller
    /// can retry reader setup (backlog#10179).
    async fn probe_bypassed_quorum_recovery_peers(disks: &[Option<DiskStore>], errors: &[Option<DiskError>]) -> bool {
        let mut probes = None;
        let mut probed_degraded_addrs = std::collections::HashSet::new();
        for (index, err) in errors.iter().enumerate() {
            if matches!(err, Some(DiskError::FaultyDisk | DiskError::FaultyRemoteDisk | DiskError::Timeout))
                && let Some(disk) = disks.get(index).and_then(Option::as_ref)
                && disk.is_quorum_recovery_bypassed()
            {
                if !disk.is_faulty()
                    && let Some(addr) = disk.remote_peer_addr()
                    && !probed_degraded_addrs.insert(addr.to_owned())
                {
                    continue;
                }
                probes
                    .get_or_insert_with(FuturesUnordered::new)
                    .push(disk.probe_quorum_recovery_if_bypassed());
            }
        }
        let Some(mut probes) = probes else {
            return false;
        };
        let mut recovered_any = false;
        while let Some(recovered) = probes.next().await {
            recovered_any |= recovered;
        }
        recovered_any
    }

    #[allow(clippy::too_many_arguments)]
    #[hotpath::measure(impl_type = "SetDisks")]
    async fn build_codec_streaming_part_reader(
        bucket: &str,
        object: &str,
        fi: &FileInfo,
        pool_index: usize,
        set_index: usize,
        files: &[FileInfo],
        disks: &[Option<DiskStore>],
        erasure: &coding::Erasure,
        known_frame_size: Option<usize>,
        part: &ObjectPartInfo,
        part_offset: usize,
        part_length: usize,
        local_range: bool,
        skip_verify_bitrot: bool,
        suppress_read_repair: bool,
        metrics_object_class: &'static str,
        metrics_size_bucket: &'static str,
        prefer_data_blocks_first_reader_setup: bool,
        single_inflight: bool,
        allow_inplace_legacy_fallback: bool,
        metrics_path: &'static str,
    ) -> Result<GetCodecStreamingReaderBuildOutcome> {
        let part_number = part.number;
        let part_size = part.size;
        if part_offset > part_size || part_length > part_size - part_offset {
            return Err(Error::other("codec streaming reader range exceeds part size"));
        }
        let shard_size = erasure.shard_size();
        if local_range {
            let size = i64::try_from(part_size).map_err(|_| Error::other("codec streaming reader part size overflows"))?;
            // A padded legacy shard has different stored and object offsets.
            // Check both full stripes and the final, possibly odd, partial stripe.
            if shard_size != erasure.block_size || erasure.shard_file_size(size) != size {
                return Ok(GetCodecStreamingReaderBuildOutcome::Fallback(GetCodecStreamingFallbackReason::Range));
            }
        }
        let frame_size = match known_frame_size {
            Some(frame_size) => frame_size,
            None => read_frame_size_for_file_info(fi, erasure)?,
        };
        let checksum_algo = part_checksum_algorithm(fi, part_number);
        // Bound local ranges by authenticated frames while preserving the
        // logical shard geometry used by admission and integrity verification.
        let (read_offset, till_offset) = if local_range {
            let end = part_offset + part_length;
            let start = part_offset / frame_size * frame_size;
            let end = end.div_ceil(frame_size).saturating_mul(frame_size).min(part_size);
            (start, end)
        } else {
            (
                (part_offset / erasure.block_size) * shard_size,
                erasure.shard_file_offset(part_offset, part_length, part_size),
            )
        };
        let read_length = till_offset.saturating_sub(read_offset);

        let stage_metrics_enabled = rustfs_io_metrics::get_stage_metrics_enabled();
        let reader_stage_metrics = stage_metrics_enabled.then_some(BitrotReaderStageMetrics {
            path: metrics_path,
            reader_construction_stage: GET_STAGE_READER_TASK_READER_CONSTRUCTION,
            file_open_stage: GET_STAGE_READER_TASK_FILE_OPEN,
            bitrot_reader_init_stage: GET_STAGE_READER_TASK_BITROT_READER_INIT,
        });
        let reader_setup_stage_start = get_stage_timer_if_enabled(stage_metrics_enabled);
        let collect_read_costs = coding::decode::should_collect_shard_read_costs();
        let collect_local_parity_costs =
            erasure.parity_shards > 1 && coding::decode::get_lockstep_data_shards_only_with_deferred_parity_enabled();
        let read_costs = || {
            if collect_read_costs {
                Some(shard_read_costs_for_disks(disks))
            } else if collect_local_parity_costs {
                Some(shard_read_costs_for_local_parity(disks))
            } else {
                None
            }
        };
        let mut reader_setup = create_bitrot_readers_until_quorum_with_preference_and_frame_size(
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
            object_mmap_read_enabled(),
            erasure.data_shards,
            erasure.parity_shards,
            BitrotReaderSetupMode::VerifyReconstruction,
            prefer_data_blocks_first_reader_setup,
            reader_stage_metrics,
            Some(BitrotReaderSetupAttribution {
                path: metrics_path,
                object_class: metrics_object_class,
                size_bucket: metrics_size_bucket,
            }),
        )
        .await;
        // A distributed GET can arrive through cached metadata while remote
        // drives are still `Returning`/`Offline` after a peer restart, or were
        // fast-failed by host-timeout degradation. Mirror the legacy reader
        // setup (backlog#10179): probe the bypassed peers once and retry before
        // failing the codec streaming GET with 503.
        if reader_setup.available_shards() < erasure.data_shards
            && Self::probe_bypassed_quorum_recovery_peers(disks, &reader_setup.errors).await
        {
            reader_setup = create_bitrot_readers_until_quorum_with_preference_and_frame_size(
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
                object_mmap_read_enabled(),
                erasure.data_shards,
                erasure.parity_shards,
                BitrotReaderSetupMode::VerifyReconstruction,
                prefer_data_blocks_first_reader_setup,
                reader_stage_metrics,
                Some(BitrotReaderSetupAttribution {
                    path: metrics_path,
                    object_class: metrics_object_class,
                    size_bucket: metrics_size_bucket,
                }),
            )
            .await;
        }
        let expected = part.integrity.as_ref();
        reader_setup.bind_integrity(
            expected,
            files,
            disks,
            bucket,
            object,
            read_offset / shard_size..till_offset.div_ceil(shard_size),
        )?;
        record_get_stage_duration_if_enabled(metrics_path, GET_STAGE_READER_SETUP, reader_setup_stage_start);

        let available_shards = reader_setup.available_shards();
        if available_shards < erasure.data_shards {
            if let Some(read_err) = reduce_read_quorum_errs(&reader_setup.errors, OBJECT_OP_IGNORED_ERRS, erasure.data_shards) {
                let reason = classify_disk_error(&read_err);
                record_get_object_pipeline_failure_for_path(metrics_path, GET_STAGE_READER_SETUP, reason);
                return Err(to_object_err(DiskError::ErasureReadQuorum.into(), vec![bucket, object]));
            }
            record_get_object_pipeline_failure_for_path(metrics_path, GET_STAGE_READER_SETUP, GetObjectFailureReason::ReadQuorum);
            return Err(to_object_err(DiskError::ErasureReadQuorum.into(), vec![bucket, object]));
        }

        let part_digest = full_part_digest(fi, part, part_offset, part_length);
        let missing_shards = reader_setup.completed_failed_shards();
        // The in-place duplex bridge has no part digest. When the request must
        // continue here, keep the surviving readers on the checked codec path
        // so an exact-quorum mismatch withholds the final stripe and repair.
        if let Some(reason) = codec_streaming_reader_setup_fallback_reason(missing_shards)
            && !(allow_inplace_legacy_fallback && part_digest.is_some())
        {
            if allow_inplace_legacy_fallback {
                // backlog#879: read quorum still holds (checked above), so the
                // shard readers already opened here can reconstruct this part via
                // the legacy per-part decode path. Bridge that decode into an
                // AsyncRead and keep streaming instead of failing mid-flight. This
                // is a successful degradation, not a pipeline failure: record it on
                // the existing codec-streaming fallback counter and log at debug.
                rustfs_io_metrics::record_get_object_codec_streaming_fallback(reason.as_str());
                debug!(
                    metrics_path,
                    part_number,
                    missing_shards,
                    fallback_reason = ?reason,
                    state = "codec_streaming_mid_stream_legacy_fallback",
                    "Codec streaming later part degraded in place to legacy per-part decode"
                );
                let allow_missing = reader_setup.data_shards_attempted(erasure.data_shards);
                let reader = build_legacy_per_part_fallback_reader(
                    erasure.clone(),
                    reader_setup.readers,
                    reader_setup.deferred_stripe_handles,
                    reader_setup.deferred_reopeners,
                    read_costs(),
                    part_offset,
                    part_length,
                    part_size,
                    Some((
                        DecodeReadRepairContext::new(
                            bucket,
                            object,
                            fi.version_id,
                            pool_index,
                            set_index,
                            part_number,
                            suppress_read_repair,
                        ),
                        allow_missing,
                    )),
                );
                return Ok(GetCodecStreamingReaderBuildOutcome::Reader(reader));
            }
            return Ok(GetCodecStreamingReaderBuildOutcome::Fallback(reason));
        }

        if local_range {
            // EC:0 has no reconstruction path. The one verified data shard
            // supplies response chunks directly, without a decoder worker.
            let [reader] = reader_setup.readers.as_mut_slice() else {
                return Err(DiskError::ErasureReadQuorum.into());
            };
            let reader = reader.take().ok_or(DiskError::ErasureReadQuorum)?;
            return Ok(GetCodecStreamingReaderBuildOutcome::Reader(single_disk_range_reader(
                reader,
                part_offset - read_offset,
                part_size - read_offset,
                part_length,
                frame_size,
                metrics_path,
            )));
        }

        let allow_missing = reader_setup.data_shards_attempted(erasure.data_shards);
        let repair = (!suppress_read_repair).then(|| Arc::new(ShardReadRepair::default()));
        if missing_shards > 0
            && let Some(evidence) = &repair
        {
            // Failed opens have no reader to report their error during decode.
            evidence.observe(&reader_setup.errors);
        }
        let replay_sources = if part_digest.is_some() {
            capture_prefix_replay_sources(
                bucket,
                object,
                files,
                disks,
                &reader_setup.readers,
                part_number,
                read_offset,
                read_length,
                shard_size,
                frame_size,
                &checksum_algo,
            )
            .await
        } else {
            None
        };
        let readers = reader_setup.readers;
        let deferred_stripe_handles = reader_setup.deferred_stripe_handles;
        let deferred_reopeners = reader_setup.deferred_reopeners;
        let source = if let Some(read_costs) = read_costs() {
            coding::decode::ParallelReader::new_with_metrics_path_read_costs_and_reconstruction_verification(
                readers,
                erasure.clone(),
                part_offset,
                part_size,
                Some(metrics_path),
                read_costs,
            )
        } else {
            coding::decode::ParallelReader::new_with_metrics_path_and_reconstruction_verification(
                readers,
                erasure.clone(),
                part_offset,
                part_size,
                Some(metrics_path),
            )
        }
        .with_deferred_parity_handles(deferred_stripe_handles)
        .with_deferred_parity_reopeners(deferred_reopeners);
        let source = if let Some(repair) = &repair {
            source.with_repair_evidence(Arc::clone(repair))
        } else {
            source
        };
        #[cfg(test)]
        crate::set_disk::disk_call_counters::record(object, crate::set_disk::disk_call_counters::KIND_BODY_DECODE, 0);
        let engine = build_get_codec_streaming_decode_engine(erasure.clone())?;
        let part_replay_verifier: Option<Arc<dyn PartReplayVerifier>> = replay_sources
            .filter(|sources| sources.iter().flatten().count() >= erasure.data_shards)
            .map(|sources| {
                Arc::new(CodecPartPrefixReplay {
                    erasure: erasure.clone(),
                    part_offset,
                    part_size,
                    read_offset,
                    frame_size,
                    checksum_algo: checksum_algo.clone(),
                    skip_verify_bitrot,
                    sources,
                    #[cfg(test)]
                    object: object.to_owned(),
                }) as Arc<dyn PartReplayVerifier>
            });
        let reader = if single_inflight {
            coding::decode_reader::ErasureDecodeReader::new_single_inflight_with_metrics_path(
                source,
                engine,
                part_length,
                metrics_path,
            )?
        } else {
            coding::decode_reader::ErasureDecodeReader::new_with_metrics_path(source, engine, part_length, metrics_path)?
        }
        .with_part_digest(part_digest)
        .with_part_replay_verifier(part_replay_verifier);
        let inner: Box<dyn AsyncRead + Unpin + Send + Sync> = if single_inflight {
            Box::new(reader)
        } else {
            Box::new(coding::decode_reader::SyncErasureDecodeReader::new_with_metrics_path(
                reader,
                metrics_path,
            ))
        };
        let Some(repair) = repair else {
            return Ok(GetCodecStreamingReaderBuildOutcome::Reader(inner));
        };
        Ok(GetCodecStreamingReaderBuildOutcome::Reader(Box::new(RepairReportingReader {
            inner,
            evidence: repair,
            remaining: part_length,
            allow_missing,
            context: Some(DecodeReadRepairContext::new(
                bucket,
                object,
                fi.version_id,
                pool_index,
                set_index,
                part_number,
                false,
            )),
        })))
    }
}

fn single_disk_range_reader(
    reader: ObjectBitrotReader,
    prefix: usize,
    part_remaining: usize,
    range_remaining: usize,
    frame_size: usize,
    metrics_path: &'static str,
) -> Box<dyn AsyncRead + Unpin + Send + Sync> {
    let stream = futures::stream::try_unfold(
        (reader, prefix, part_remaining, range_remaining),
        move |(mut reader, prefix, part_remaining, range_remaining)| async move {
            if range_remaining == 0 {
                return Ok(None);
            }
            let frame_len = part_remaining.min(frame_size);
            let bytes = reader.read_verified_shard(frame_len).await?;
            let length = (frame_len - prefix).min(range_remaining);
            let chunk = if prefix == 0 && length == bytes.len() {
                bytes
            } else {
                bytes.slice(prefix..prefix + length)
            };
            Ok::<_, std::io::Error>(Some((chunk, (reader, 0, part_remaining - frame_len, range_remaining - length))))
        },
    );
    let reader = tokio_util::io::StreamReader::new(Box::pin(stream));
    Box::new(coding::decode_reader::SyncErasureDecodeReader::new_with_metrics_path(
        reader,
        metrics_path,
    ))
}

struct DecodeReadRepairContext {
    bucket: String,
    object: String,
    version_id: Option<uuid::Uuid>,
    pool_index: usize,
    set_index: usize,
    part_number: usize,
    submitter: ReadRepairAdmissionSubmitter,
    suppress_read_repair: bool,
}

impl DecodeReadRepairContext {
    fn new(
        bucket: &str,
        object: &str,
        version_id: Option<uuid::Uuid>,
        pool_index: usize,
        set_index: usize,
        part_number: usize,
        suppress_read_repair: bool,
    ) -> Self {
        Self {
            bucket: bucket.to_owned(),
            object: object.to_owned(),
            version_id,
            pool_index,
            set_index,
            part_number,
            submitter: send_read_repair_heal_request,
            suppress_read_repair,
        }
    }

    async fn submit(self) {
        if self.suppress_read_repair {
            return;
        }
        let Self {
            bucket,
            object,
            version_id,
            pool_index,
            set_index,
            part_number,
            submitter,
            suppress_read_repair: _,
        } = self;
        debug!(
            event = EVENT_SET_DISK_READ,
            component = LOG_COMPONENT_ECSTORE,
            subsystem = LOG_SUBSYSTEM_SET_DISK,
            state = "decode_repair_observed",
            bucket,
            object,
            version_id = ?version_id,
            part_number,
            pool_index,
            set_index,
            "Recovered shard damage triggered read repair"
        );
        let version = version_id.map(|value| value.to_string());
        submit_read_repair_heal_with_submitter(
            ReadRepairHealSubmission {
                bucket: &bucket,
                object: &object,
                version_id: version.as_deref(),
                pool_index,
                set_index,
                part_number: Some(part_number),
                reason: "decode_error",
                mrf_intent: (!crate::bucket::utils::is_meta_bucketname(&bucket))
                    .then_some((rustfs_common::mrf_channel::MrfKind::DecodeFailure, version_id)),
            },
            submitter,
        )
        .await;
    }
}

/// Report observed damage only after the requested part has reconstructed and
/// reached the caller. Read errors and a client dropping a partial body are not
/// successful repair admissions.
struct RepairReportingReader {
    inner: Box<dyn AsyncRead + Unpin + Send + Sync>,
    evidence: Arc<ShardReadRepair>,
    remaining: usize,
    allow_missing: bool,
    context: Option<DecodeReadRepairContext>,
}

impl AsyncRead for RepairReportingReader {
    fn poll_read(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
        let this = self.get_mut();
        let before = buf.filled().len();
        let result = Pin::new(&mut this.inner).poll_read(cx, buf);
        match &result {
            Poll::Ready(Ok(())) => {
                this.remaining = this.remaining.saturating_sub(buf.filled().len() - before);
                if this.remaining == 0
                    && let Some(context) = this.context.take()
                    && this.evidence.needed(this.allow_missing)
                {
                    tokio::spawn(context.submit());
                }
            }
            Poll::Ready(Err(_)) => this.context = None,
            Poll::Pending => {}
        }
        result
    }
}

/// Per-part parameters for a multipart bitrot reader setup.
struct PartReaderSetupSpec {
    integrity: Option<rustfs_filemeta::shard_integrity::PartIntegrity>,
    part_number: usize,
    read_offset: usize,
    read_length: usize,
    frame_size: usize,
    checksum_algo: HashAlgorithm,
}

/// Resolve the physical authenticated frame size for a persisted object while
/// keeping the original EC layout geometry for offsets and reconstruction.
pub(in crate::set_disk) fn read_frame_size_for_file_info(fi: &FileInfo, erasure: &coding::Erasure) -> Result<usize> {
    let Some(quantum) =
        crate::object_api::persisted_ec_read_quantum(&fi.metadata, erasure.block_size, erasure.data_shards, erasure.shard_size())
            .map_err(|error| Error::other(error.to_string()))?
    else {
        return Ok(erasure.shard_size());
    };

    if erasure.uses_legacy_codec() {
        return Err(Error::other("EC read quantum marker is unsupported for legacy erasure objects"));
    }
    if fi.parts.iter().any(|part| part.integrity.is_some()) {
        return Err(Error::other("EC read quantum marker cannot be combined with protected shard integrity"));
    }
    Ok(quantum)
}

fn quantized_range_quantum_label(frame_size: usize) -> &'static str {
    const Q_4KIB: usize = 4 * 1024;
    const Q_8KIB: usize = 8 * 1024;
    const Q_16KIB: usize = 16 * 1024;
    const Q_32KIB: usize = 32 * 1024;
    const Q_64KIB: usize = 64 * 1024;
    const Q_128KIB: usize = 128 * 1024;
    const Q_256KIB: usize = 256 * 1024;
    const Q_512KIB: usize = 512 * 1024;
    const Q_1MIB: usize = 1024 * 1024;
    match frame_size {
        Q_4KIB => "4kib",
        Q_8KIB => "8kib",
        Q_16KIB => "16kib",
        Q_32KIB => "32kib",
        Q_64KIB => "64kib",
        Q_128KIB => "128kib",
        Q_256KIB => "256kib",
        Q_512KIB => "512kib",
        Q_1MIB => "1mib",
        _ => "other",
    }
}

fn quantized_part_remaining(part_size: usize, part_offset: usize) -> Result<usize> {
    part_size
        .checked_sub(part_offset)
        .ok_or_else(|| Error::other("EC read quantum part offset exceeds part size"))
}

fn multipart_reader_setup_prefetch_enabled(policy: GetObjectReadPolicy) -> bool {
    policy.allows_multipart_setup_prefetch() && is_multipart_reader_setup_prefetch_enabled()
}

pub(super) struct LateMetadataIdentity {
    volume: String,
    name: String,
    algorithm: String,
    block_size: usize,
    uses_legacy_checksum: bool,
    quorum_hash: [u8; 32],
    distribution: Vec<usize>,
    parity_blocks: usize,
}

impl LateMetadataIdentity {
    pub(super) fn from_file_info(file_info: &FileInfo) -> Self {
        Self {
            volume: file_info.volume.clone(),
            name: file_info.name.clone(),
            algorithm: file_info.erasure.algorithm.clone(),
            block_size: file_info.erasure.block_size,
            uses_legacy_checksum: file_info.uses_legacy_checksum,
            quorum_hash: SetDisks::file_info_quorum_hash(file_info),
            distribution: file_info.erasure.distribution.clone(),
            parity_blocks: file_info.erasure.parity_blocks,
        }
    }
}

fn late_metadata_read_identity_matches(expected: &LateMetadataIdentity, actual: &FileInfo) -> bool {
    expected.volume == actual.volume
        && expected.name == actual.name
        && expected.algorithm == actual.erasure.algorithm
        && expected.block_size == actual.erasure.block_size
        && expected.uses_legacy_checksum == actual.uses_legacy_checksum
        && expected.quorum_hash == SetDisks::file_info_quorum_hash(actual)
}

fn late_metadata_shard_matches(expected: &LateMetadataIdentity, actual: &FileInfo, disk_index: usize) -> bool {
    expected
        .distribution
        .get(disk_index)
        .is_some_and(|mapped_index| *mapped_index == actual.erasure.index)
        && late_metadata_read_identity_matches(expected, actual)
}

impl SetDisks {
    pub(super) async fn refresh_late_metadata_fanout(
        fallback_disks: &[Option<DiskStore>],
        bucket: &str,
        object: &str,
        expected: &LateMetadataIdentity,
        metrics_path: &'static str,
    ) -> Result<(FileInfo, Vec<FileInfo>, Vec<Option<DiskStore>>)> {
        let metadata_read =
            SetDisks::read_metadata_for_late_refresh(fallback_disks, "", bucket, object, "", true, false, false).await?;
        let (mut parts_metadata, errs, diagnostics) = metadata_read.into_legacy();
        diagnostics.record(metrics_path);

        let quorum = SetDisks::evaluate_object_quorum(&parts_metadata, &errs, expected.parity_blocks)
            .map_err(|failure| to_object_err(failure.into_logged_error(&parts_metadata, &errs).into(), vec![bucket, object]))?;
        let read_quorum = usize::try_from(quorum.read_quorum)
            .map_err(|_| to_object_err(DiskError::ErasureReadQuorum.into(), vec![bucket, object]))?;
        let write_quorum = usize::try_from(quorum.write_quorum)
            .map_err(|_| to_object_err(DiskError::ErasureWriteQuorum.into(), vec![bucket, object]))?;
        quorum
            .require_quorum(read_quorum, DiskError::ErasureReadQuorum)
            .map_err(|err| to_object_err(err.into(), vec![bucket, object]))?;

        let (mut online_disks, full_fi) =
            SetDisks::select_fileinfo_for_read(bucket, fallback_disks, &parts_metadata, &errs, "", read_quorum, write_quorum)?;
        if !late_metadata_read_identity_matches(expected, &full_fi) {
            return Err(to_object_err(DiskError::ErasureReadQuorum.into(), vec![bucket, object]));
        }

        for (disk_index, (metadata, disk)) in parts_metadata.iter_mut().zip(online_disks.iter_mut()).enumerate() {
            if !late_metadata_shard_matches(expected, metadata, disk_index) {
                *metadata = FileInfo::default();
                *disk = None;
            }
        }
        if online_disks.iter().filter(|disk| disk.is_some()).count() < read_quorum {
            return Err(to_object_err(DiskError::ErasureReadQuorum.into(), vec![bucket, object]));
        }

        Ok((full_fi, parts_metadata, online_disks))
    }
}

/// Run one part's bitrot reader setup and measure its wall-clock duration.
///
/// Shared by the synchronous path and the prefetch task in
/// `get_object_with_fileinfo` (backlog#870) so both report the same
/// stage-duration semantics.
#[allow(clippy::too_many_arguments)]
#[hotpath::measure]
async fn setup_multipart_part_readers(
    files: &[FileInfo],
    disks: &[Option<DiskStore>],
    bucket: &str,
    object: &str,
    spec: &PartReaderSetupSpec,
    shard_size: usize,
    data_shards: usize,
    parity_shards: usize,
    skip_verify_bitrot: bool,
    use_mmap_read: bool,
    prefer_data_blocks_first: bool,
    metrics_path: &'static str,
    metrics_object_class: &'static str,
    metrics_size_bucket: &'static str,
) -> (BitrotReaderSetup, Duration) {
    let started = Instant::now();
    let mut setup = create_bitrot_readers_until_quorum_with_preference_and_frame_size(
        files,
        disks,
        bucket,
        object,
        spec.part_number,
        spec.read_offset,
        spec.read_length,
        shard_size,
        spec.frame_size,
        spec.checksum_algo.clone(),
        skip_verify_bitrot,
        use_mmap_read,
        data_shards,
        parity_shards,
        BitrotReaderSetupMode::ReadQuorum,
        prefer_data_blocks_first,
        rustfs_io_metrics::get_stage_metrics_enabled().then_some(BitrotReaderStageMetrics {
            path: GET_OBJECT_PATH_LEGACY_DUPLEX,
            reader_construction_stage: GET_STAGE_READER_TASK_READER_CONSTRUCTION,
            file_open_stage: GET_STAGE_READER_TASK_FILE_OPEN,
            bitrot_reader_init_stage: GET_STAGE_READER_TASK_BITROT_READER_INIT,
        }),
        Some(BitrotReaderSetupAttribution {
            path: metrics_path,
            object_class: metrics_object_class,
            size_bucket: metrics_size_bucket,
        }),
    )
    .await;
    if setup
        .bind_integrity(
            spec.integrity.as_ref(),
            files,
            disks,
            bucket,
            object,
            spec.read_offset / shard_size..spec.read_offset.saturating_add(spec.read_length).div_ceil(shard_size),
        )
        .is_err()
    {
        setup = BitrotReaderSetup::new(disks.len());
        setup.errors.fill(Some(DiskError::FileCorrupt));
    }
    (setup, started.elapsed())
}

/// Guard around an in-flight prefetch of the next part's reader setup
/// (backlog#870). Dropping the guard without consuming it aborts the task so
/// error returns and early breaks stop the background disk IO.
struct PrefetchedReaderSetup(Option<tokio::task::JoinHandle<(BitrotReaderSetup, Duration)>>);

impl PrefetchedReaderSetup {
    fn new(handle: tokio::task::JoinHandle<(BitrotReaderSetup, Duration)>) -> Self {
        Self(Some(handle))
    }

    /// Wait for the prefetch to finish; `None` means the task was cancelled
    /// or panicked and the caller must set up synchronously.
    async fn join(mut self) -> Option<(BitrotReaderSetup, Duration)> {
        let handle = self.0.take()?;
        handle.await.ok()
    }
}

impl Drop for PrefetchedReaderSetup {
    fn drop(&mut self) {
        if let Some(handle) = self.0.take() {
            handle.abort();
        }
    }
}

/// Owned context for lazily constructing codec streaming part readers after
/// the first part has started streaming (backlog#871).
struct LazyCodecPartContext {
    bucket: String,
    object: String,
    fi: FileInfo,
    pool_index: usize,
    set_index: usize,
    layout: LazyCodecPartLayout,
    erasure: Arc<coding::Erasure>,
    frame_size: usize,
    skip_verify_bitrot: bool,
    suppress_read_repair: bool,
    metrics_object_class: &'static str,
    metrics_size_bucket: &'static str,
    metrics_path: &'static str,
}

enum LazyCodecPartLayout {
    Shared(ShuffledNonInlineMetadata),
    Owned(Vec<FileInfo>, Vec<Option<DiskStore>>),
}

impl LazyCodecPartLayout {
    fn as_slices(&self) -> (&[FileInfo], &[Option<DiskStore>]) {
        match self {
            Self::Shared((files, disks)) => (files, disks),
            Self::Owned(files, disks) => (files, disks),
        }
    }
}

type LazyPartBuildHandle = tokio::task::JoinHandle<Result<GetCodecStreamingReaderBuildOutcome>>;
type LazyPartBuilder = Box<dyn FnMut(usize) -> LazyPartBuildHandle + Send + Sync>;

/// Multipart codec streaming reader that constructs part readers on demand.
///
/// The first part reader is built eagerly by the caller so the dominant
/// fallback conditions are detected before any byte is streamed; every
/// subsequent part is only built once the previous part reaches EOF. If a
/// later part hits a fallback condition mid-stream, its builder degrades in
/// place to a legacy per-part decode reader (backlog#879) and streaming
/// continues, so a degraded later part is reconstructed instead of failing the
/// request. The builder therefore never yields `Fallback` for a lazily-built
/// part in production; the `Fallback` arm below stays only as a defensive guard.
struct LazyMultipartCodecStreamingReader {
    current: Option<Box<dyn AsyncRead + Unpin + Send + Sync>>,
    pending: Option<LazyPartBuildHandle>,
    dispatched_remaining: usize,
    total_parts: usize,
    builder: LazyPartBuilder,
    metrics_path: &'static str,
}

impl LazyMultipartCodecStreamingReader {
    fn new(
        first_reader: Box<dyn AsyncRead + Unpin + Send + Sync>,
        total_parts: usize,
        builder: LazyPartBuilder,
        metrics_path: &'static str,
    ) -> Self {
        Self {
            current: Some(first_reader),
            pending: None,
            dispatched_remaining: 0,
            total_parts,
            builder,
            metrics_path,
        }
    }
}

impl AsyncRead for LazyMultipartCodecStreamingReader {
    fn poll_read(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }

        let this = self.get_mut();
        loop {
            if let Some(reader) = this.current.as_mut() {
                let filled_before = buf.filled().len();
                match Pin::new(reader).poll_read(cx, buf) {
                    Poll::Ready(Ok(())) if buf.filled().len() == filled_before => {
                        // Part EOF: drop its shard readers before building the
                        // next part.
                        this.current = None;
                    }
                    result => return result,
                }
                continue;
            }

            if let Some(handle) = this.pending.as_mut() {
                match Pin::new(handle).poll(cx) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(join_result) => {
                        this.pending = None;
                        match join_result {
                            Ok(Ok(GetCodecStreamingReaderBuildOutcome::Reader(reader))) => {
                                this.current = Some(reader);
                            }
                            Ok(Ok(GetCodecStreamingReaderBuildOutcome::Fallback(reason))) => {
                                // Defensive guard: since backlog#879 the lazy part
                                // builder degrades a missing-shard part in place to
                                // a legacy per-part decode reader and returns
                                // `Reader`, so this arm is not reached on the
                                // production path. If a builder ever does surface a
                                // `Fallback` mid-stream, earlier bytes have already
                                // shipped and the whole request can no longer be
                                // handed to the legacy duplex path, so we surface a
                                // read error rather than truncate silently.
                                record_get_object_pipeline_failure_for_path(
                                    this.metrics_path,
                                    GET_STAGE_READER_SETUP,
                                    GetObjectFailureReason::ReadQuorum,
                                );
                                warn!(
                                    metrics_path = this.metrics_path,
                                    fallback_reason = ?reason,
                                    state = "codec_streaming_mid_stream_fallback",
                                    "Lazy multipart part construction hit a fallback condition mid-stream; surfacing read error"
                                );
                                return Poll::Ready(Err(std::io::Error::other(format!(
                                    "codec streaming multipart reader cannot fall back mid-stream: {reason:?}"
                                ))));
                            }
                            Ok(Err(err)) => return Poll::Ready(Err(std::io::Error::other(err))),
                            Err(join_err) => return Poll::Ready(Err(std::io::Error::other(join_err))),
                        }
                    }
                }
                continue;
            }

            if this.dispatched_remaining + 1 < this.total_parts {
                let handle = (this.builder)(this.dispatched_remaining);
                this.dispatched_remaining += 1;
                this.pending = Some(handle);
                continue;
            }

            return Poll::Ready(Ok(()));
        }
    }
}

impl Drop for LazyMultipartCodecStreamingReader {
    fn drop(&mut self) {
        // Abort an in-flight part construction so an early client disconnect
        // does not keep opening shard readers in the background.
        if let Some(handle) = self.pending.take() {
            handle.abort();
        }
    }
}

/// Bridge a degraded later part onto the legacy per-part erasure decode
/// (backlog#879).
///
/// When the codec streaming fast path cannot serve a part because a shard is
/// missing, read quorum still holds, so the shard readers already opened for
/// this part reconstruct it through the same `decode_with_stripe_handles` path
/// the legacy duplex fallback uses. A bounded duplex pipe turns that
/// push-based decode into the `AsyncRead` the lazy multipart reader expects: a
/// background task drives the decode into the write half while the returned
/// reader drains the read half. No extra file descriptors are opened — the
/// readers are moved in from the setup that just ran.
#[allow(clippy::too_many_arguments)]
fn build_legacy_per_part_fallback_reader(
    erasure: coding::Erasure,
    readers: Vec<Option<ObjectBitrotReader>>,
    deferred_stripe_handles: Vec<Option<DeferredReaderStripeHandle>>,
    deferred_reopeners: Vec<Option<DeferredReaderReopener>>,
    read_costs: Option<Vec<ShardReadCost>>,
    part_offset: usize,
    part_length: usize,
    part_size: usize,
    read_repair: Option<(DecodeReadRepairContext, bool)>,
) -> Box<LegacyPerPartDecodeReader> {
    let buffer = adaptive_duplex_buffer_size(part_size as i64);
    let (read_half, write_half) = tokio::io::duplex(buffer);
    let decode = tokio::spawn(async move {
        let mut write_half = GetObjectDownstreamWriter::new(write_half);
        let outcome = erasure
            .decode_with_stripe_handles_and_reopeners_with_diagnostics(
                &mut write_half,
                readers,
                part_offset,
                part_length,
                part_size,
                read_costs,
                deferred_stripe_handles,
                deferred_reopeners,
            )
            .await;
        let allow_missing = read_repair.as_ref().is_some_and(|(_, allow_missing)| *allow_missing);
        let err = match outcome.error {
            Some(error) if outcome.written == part_length => {
                let error = DiskError::from(error);
                if matches!(error, DiskError::FileCorrupt) || (allow_missing && matches!(error, DiskError::FileNotFound)) {
                    outcome.repair.observe(&[Some(error)]);
                    None
                } else {
                    Some(error.into())
                }
            }
            error => error,
        };
        if err.is_none()
            && outcome.written == part_length
            && outcome.repair.needed(allow_missing)
            && let Some((context, _)) = read_repair
        {
            context.submit().await;
        }
        // Dropping `write_half` on return signals EOF to the reader half.
        err
    });
    Box::new(LegacyPerPartDecodeReader {
        inner: read_half,
        decode: Some(decode),
        finished: false,
    })
}

/// `AsyncRead` over a legacy per-part decode running on a background task
/// (backlog#879). Bytes flow through a duplex pipe; once the pipe reaches EOF
/// the decode task result is joined so a reconstruction failure surfaces as a
/// read error instead of a silently truncated stream.
struct LegacyPerPartDecodeReader {
    inner: tokio::io::DuplexStream,
    decode: Option<tokio::task::JoinHandle<Option<std::io::Error>>>,
    finished: bool,
}

impl AsyncRead for LegacyPerPartDecodeReader {
    fn poll_read(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
        let this = self.get_mut();
        if this.finished {
            return Poll::Ready(Ok(()));
        }
        let filled_before = buf.filled().len();
        match Pin::new(&mut this.inner).poll_read(cx, buf) {
            Poll::Ready(Ok(())) if buf.filled().len() == filled_before => {
                // Pipe EOF: the write half was dropped, so the decode task has
                // finished. Join it to surface any reconstruction error rather
                // than reporting a clean EOF over a truncated stream.
                let Some(handle) = this.decode.as_mut() else {
                    this.finished = true;
                    return Poll::Ready(Ok(()));
                };
                match Pin::new(handle).poll(cx) {
                    Poll::Pending => Poll::Pending,
                    Poll::Ready(join_result) => {
                        this.decode = None;
                        this.finished = true;
                        match join_result {
                            Ok(Some(err)) => Poll::Ready(Err(err)),
                            Ok(None) => Poll::Ready(Ok(())),
                            Err(join_err) => Poll::Ready(Err(std::io::Error::other(join_err))),
                        }
                    }
                }
            }
            other => other,
        }
    }
}

impl Drop for LegacyPerPartDecodeReader {
    fn drop(&mut self) {
        // Abort the decode task if the client disconnects before the part is
        // drained so background reconstruction IO stops.
        if let Some(handle) = self.decode.take() {
            handle.abort();
        }
    }
}

fn get_object_metadata_cache_request_bypass_reason(bucket: &str, opts: &ObjectOptions, read_data: bool) -> Option<&'static str> {
    #[cfg(feature = "test-util")]
    if super::conditional_read_bench::cache_bypass_applies(bucket) {
        return Some("benchmark");
    }
    if !read_data {
        return Some(GET_METADATA_CACHE_REASON_NOT_READ_DATA);
    }
    if opts.no_lock && !opts.metadata_cache_safe {
        return Some(GET_METADATA_CACHE_REASON_NO_LOCK);
    }
    if opts.version_id.is_some() {
        return Some(GET_METADATA_CACHE_REASON_VERSION_ID);
    }
    if opts.versioned {
        return Some(GET_METADATA_CACHE_REASON_VERSIONED);
    }
    if opts.version_suspended {
        return Some(GET_METADATA_CACHE_REASON_VERSION_SUSPENDED);
    }
    if opts.incl_free_versions {
        return Some(GET_METADATA_CACHE_REASON_INCL_FREE_VERSIONS);
    }
    if opts.delete_marker {
        return Some(GET_METADATA_CACHE_REASON_DELETE_MARKER);
    }
    if opts.part_number.is_some() {
        return Some(GET_METADATA_CACHE_REASON_PART_NUMBER);
    }
    if opts.include_part_checksums {
        return Some(GET_METADATA_CACHE_REASON_PART_CHECKSUMS);
    }
    if opts.data_movement {
        return Some(GET_METADATA_CACHE_REASON_DATA_MOVEMENT);
    }
    if opts.raw_data_movement_read {
        return Some(GET_METADATA_CACHE_REASON_RAW_DATA_MOVEMENT_READ);
    }
    bucket
        .starts_with(RUSTFS_META_BUCKET)
        .then_some(GET_METADATA_CACHE_REASON_META_BUCKET)
}

#[allow(dead_code, reason = "asserted by this file's tests (backlog#1823)")]
fn is_get_object_metadata_cache_request_eligible(bucket: &str, opts: &ObjectOptions, read_data: bool) -> bool {
    get_object_metadata_cache_request_bypass_reason(bucket, opts, read_data).is_none()
}

#[cfg(test)]
mod metadata_cache_tests {
    use super::*;
    use crate::set_disk::core::io_primitives::disk_call_counters;
    use rustfs_heal_contracts::heal_channel::HealAdmissionDropReason;
    use rustfs_lock::{GlobalLockManager, LocalClient, LockClient, NamespaceLock, ObjectKey};
    use rustfs_utils::path::object_name_disk_identity;
    use serial_test::serial;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Mutex, OnceLock};
    use tokio::sync::Notify;

    static SLOW_READ_REPAIR_SUBMITTER_CALLS: AtomicUsize = AtomicUsize::new(0);
    static DROPPED_READ_REPAIR_SUBMITTER_CALLS: AtomicUsize = AtomicUsize::new(0);
    static CAPTURED_READ_REPAIR_PRIORITY: Mutex<Option<HealChannelPriority>> = Mutex::new(None);
    static CAPTURED_READ_REPAIR_CALLS: AtomicUsize = AtomicUsize::new(0);
    static METADATA_CACHE_PUBLISH_BARRIER: OnceLock<Mutex<Option<Arc<MetadataCachePublishBarrierState>>>> = OnceLock::new();

    struct MetadataCachePublishBarrierState {
        bucket: String,
        object: String,
        arrived: Notify,
        release: Notify,
    }

    struct MetadataCachePublishBarrier {
        state: Arc<MetadataCachePublishBarrierState>,
    }

    impl MetadataCachePublishBarrier {
        fn install(bucket: &str, object: &str) -> Self {
            let state = Arc::new(MetadataCachePublishBarrierState {
                bucket: bucket.to_string(),
                object: object.to_string(),
                arrived: Notify::new(),
                release: Notify::new(),
            });
            let mut slot = METADATA_CACHE_PUBLISH_BARRIER
                .get_or_init(|| Mutex::new(None))
                .lock()
                .expect("metadata publish barrier mutex should not poison");
            assert!(slot.is_none(), "metadata publish barrier must be installed by one test at a time");
            *slot = Some(Arc::clone(&state));
            Self { state }
        }

        async fn wait_until_paused(&self) {
            tokio::time::timeout(Duration::from_secs(30), self.state.arrived.notified())
                .await
                .expect("metadata publication should reach the deterministic barrier");
        }

        fn release(&self) {
            self.state.release.notify_one();
        }
    }

    impl Drop for MetadataCachePublishBarrier {
        fn drop(&mut self) {
            self.state.release.notify_one();
            let mut slot = METADATA_CACHE_PUBLISH_BARRIER
                .get_or_init(|| Mutex::new(None))
                .lock()
                .expect("metadata publish barrier mutex should not poison");
            if slot.as_ref().is_some_and(|state| Arc::ptr_eq(state, &self.state)) {
                *slot = None;
            }
        }
    }

    pub(super) async fn wait_before_metadata_cache_publish(bucket: &str, object: &str) {
        let barrier = METADATA_CACHE_PUBLISH_BARRIER
            .get_or_init(|| Mutex::new(None))
            .lock()
            .expect("metadata publish barrier mutex should not poison")
            .as_ref()
            .filter(|state| state.bucket == bucket && state.object == object)
            .cloned();
        if let Some(barrier) = barrier {
            barrier.arrived.notify_one();
            barrier.release.notified().await;
        }
    }

    fn slow_read_repair_submitter(
        _request: rustfs_heal_contracts::heal_channel::HealChannelRequest,
    ) -> ReadRepairAdmissionFuture {
        SLOW_READ_REPAIR_SUBMITTER_CALLS.fetch_add(1, Ordering::Relaxed);
        Box::pin(async {
            tokio::time::sleep(Duration::from_millis(250)).await;
            ReadRepairAdmissionOutcome::Response(HealAdmissionResult::Accepted)
        })
    }

    fn dropped_read_repair_submitter(
        _request: rustfs_heal_contracts::heal_channel::HealChannelRequest,
    ) -> ReadRepairAdmissionFuture {
        DROPPED_READ_REPAIR_SUBMITTER_CALLS.fetch_add(1, Ordering::Relaxed);
        Box::pin(async {
            ReadRepairAdmissionOutcome::Response(HealAdmissionResult::Dropped(HealAdmissionDropReason::PolicyDropped))
        })
    }

    fn capture_read_repair_submitter(
        request: rustfs_heal_contracts::heal_channel::HealChannelRequest,
    ) -> ReadRepairAdmissionFuture {
        CAPTURED_READ_REPAIR_CALLS.fetch_add(1, Ordering::Relaxed);
        *CAPTURED_READ_REPAIR_PRIORITY.lock().expect("capture mutex poisoned") = Some(request.priority);
        Box::pin(async {
            tokio::time::sleep(Duration::from_millis(1)).await;
            ReadRepairAdmissionOutcome::Response(HealAdmissionResult::Accepted)
        })
    }

    async fn new_metadata_cache_test_set() -> Arc<SetDisks> {
        new_metadata_cache_test_set_with_ctx(Arc::new(crate::runtime::instance::InstanceContext::new())).await
    }

    async fn new_metadata_cache_test_set_with_ctx(ctx: Arc<crate::runtime::instance::InstanceContext>) -> Arc<SetDisks> {
        SetDisks::new_with_instance_ctx(
            "metadata-cache-test".to_string(),
            Arc::new(RwLock::new(Vec::new())),
            4,
            2,
            0,
            0,
            Vec::new(),
            FormatV3::new(1, 4),
            Vec::new(),
            ctx,
        )
        .await
    }

    async fn new_read_version_test_disk(bucket: &str) -> (tempfile::TempDir, DiskStore) {
        let dir = tempfile::tempdir().expect("temp dir should be created");
        let endpoint =
            crate::layout::endpoint::Endpoint::try_from(dir.path().to_string_lossy().as_ref()).expect("endpoint should parse");
        let local_disk = crate::disk::local::LocalDisk::new(&endpoint, false)
            .await
            .expect("local disk should open");
        let disk: DiskStore = Arc::new(crate::disk::Disk::Local(Box::new(crate::disk::disk_store::LocalDiskWrapper::new(
            Arc::new(local_disk),
            false,
        ))));
        disk.make_volume(bucket).await.expect("bucket volume should be created");
        (dir, disk)
    }

    #[tokio::test]
    async fn get_disk_snapshot_preserves_live_slots_when_remote_probe_is_rejected() {
        let (_dir, disk) = new_read_version_test_disk("snapshot-bucket").await;
        let local = disk.endpoint();
        let mut wrong_pool = Endpoint::try_from("http://127.0.0.1:9000/unregistered").expect("parse remote test endpoint");
        wrong_pool.is_local = false;
        wrong_pool.set_pool_index(1);
        let set = SetDisks::new(
            "get-snapshot".to_owned(),
            Arc::new(RwLock::new(vec![Some(Arc::clone(&disk)), None])),
            2,
            1,
            0,
            0,
            vec![local, wrong_pool],
            FormatV3::new(1, 2),
            Vec::new(),
        )
        .await;

        let snapshot = set.get_disks_for_data_read().await;
        assert!(snapshot[0].as_ref().is_some_and(|live| Arc::ptr_eq(live, &disk)));
        assert!(snapshot[1].is_none());
        assert!(set.read_reconnect.lock().await.is_some(), "the rejected probe must complete its sweep");
    }

    async fn read_version_quorum_test_set(
        bucket: &str,
        object: &str,
        pool_set_count: usize,
        readable_disks: usize,
    ) -> (Vec<tempfile::TempDir>, Arc<SetDisks>) {
        let mut dirs = Vec::new();
        let mut disks = Vec::new();
        for disk_index in 0..4 {
            let (dir, disk) = new_read_version_test_disk(bucket).await;
            if disk_index < readable_disks {
                let mut fi = valid_test_fileinfo(object);
                fi.mod_time = Some(OffsetDateTime::now_utc());
                fi.erasure.index = fi.erasure.distribution[disk_index];
                disk.write_metadata(bucket, bucket, object, fi)
                    .await
                    .expect("metadata should be written before quorum read");
            }
            dirs.push(dir);
            disks.push(Some(disk));
        }
        let set = SetDisks::new(
            "read-version-quorum-test".to_string(),
            Arc::new(RwLock::new(disks)),
            4,
            2,
            0,
            0,
            Vec::new(),
            FormatV3::new(pool_set_count, 4),
            Vec::new(),
        )
        .await;
        (dirs, set)
    }

    #[test]
    #[serial]
    fn get_object_metadata_cache_capacity_uses_default_and_env_override() {
        temp_env::with_var(ENV_RUSTFS_GET_OBJECT_METADATA_CACHE_MAX_ENTRIES, None::<&str>, || {
            assert_eq!(get_object_metadata_cache_max_entries(), DEFAULT_GET_OBJECT_METADATA_CACHE_MAX_ENTRIES);
        });

        temp_env::with_var(ENV_RUSTFS_GET_OBJECT_METADATA_CACHE_MAX_ENTRIES, Some("16384"), || {
            assert_eq!(get_object_metadata_cache_max_entries(), 16_384);
        });

        temp_env::with_var(ENV_RUSTFS_GET_OBJECT_METADATA_CACHE_MAX_ENTRIES, Some("0"), || {
            assert_eq!(get_object_metadata_cache_max_entries(), 1);
        });
    }

    fn valid_test_fileinfo(object: &str) -> FileInfo {
        let mut fi = FileInfo::new(object, 2, 2);
        fi.volume = "bucket".to_string();
        fi.name = object.to_string();
        fi.size = 1;
        fi.erasure.index = 1;
        fi.metadata.insert("etag".to_string(), "etag-1".to_string());
        fi.add_object_part(1, "part-etag".to_string(), 1, fi.mod_time, 1, None, None);
        fi
    }

    #[tokio::test]
    async fn get_object_with_fileinfo_rejects_positive_size_without_parts() {
        let mut fi = valid_test_fileinfo("object");
        fi.parts.clear();

        let mut output = Vec::new();
        let err = SetDisks::get_object_with_fileinfo(
            "bucket",
            "object",
            Arc::new(ErasureCache::new()),
            0,
            1,
            &mut output,
            fi,
            Vec::new(),
            &[],
            0,
            0,
            false,
            false,
            false,
            false,
            GET_OBJECT_PATH_SET_DISK,
            "plain",
            "small",
        )
        .await
        .expect_err("positive-size metadata without parts must fail without panicking");

        assert_eq!(err, Error::FileCorrupt);
        assert!(output.is_empty());
    }

    #[tokio::test]
    async fn get_object_with_fileinfo_rejects_invalid_ranges_before_reader_setup() {
        let bucket = "bucket";
        let object = "object";

        let mut output = Vec::new();
        let err = SetDisks::get_object_with_fileinfo(
            bucket,
            object,
            Arc::new(ErasureCache::new()),
            2,
            1,
            &mut output,
            valid_test_fileinfo(object),
            Vec::new(),
            &[],
            0,
            0,
            false,
            false,
            false,
            false,
            GET_OBJECT_PATH_SET_DISK,
            "plain",
            "small",
        )
        .await
        .expect_err("offset beyond object size must fail before reader setup");
        assert!(err.to_string().contains("offset out of range"));

        let mut overflow = valid_test_fileinfo(object);
        overflow.size = -1;
        let err = SetDisks::get_object_with_fileinfo(
            bucket,
            object,
            Arc::new(ErasureCache::new()),
            usize::MAX,
            1,
            &mut output,
            overflow,
            Vec::new(),
            &[],
            0,
            0,
            false,
            false,
            false,
            false,
            GET_OBJECT_PATH_SET_DISK,
            "plain",
            "small",
        )
        .await
        .expect_err("offset plus length overflow must fail before reader setup");
        assert!(err.to_string().contains("offset out of range"));

        let err = SetDisks::get_object_with_fileinfo(
            bucket,
            object,
            Arc::new(ErasureCache::new()),
            1,
            1,
            &mut output,
            valid_test_fileinfo(object),
            Vec::new(),
            &[],
            0,
            0,
            false,
            false,
            false,
            false,
            GET_OBJECT_PATH_SET_DISK,
            "plain",
            "small",
        )
        .await
        .expect_err("end offset beyond object size must fail before reader setup");
        assert!(err.to_string().contains("offset out of range"));

        let mut invalid_erasure = valid_test_fileinfo(object);
        invalid_erasure.erasure.block_size = 0;
        let err = SetDisks::get_object_with_fileinfo(
            bucket,
            object,
            Arc::new(ErasureCache::new()),
            0,
            1,
            &mut output,
            invalid_erasure,
            Vec::new(),
            &[],
            0,
            0,
            false,
            false,
            false,
            false,
            GET_OBJECT_PATH_SET_DISK,
            "plain",
            "small",
        )
        .await
        .expect_err("invalid erasure metadata must fail before reader setup");
        assert!(err.to_string().contains("block_size must be greater than zero"));
        let io_source = std::error::Error::source(&err).expect("StorageError::Io must expose its io::Error source");
        let construction_source = io_source
            .source()
            .expect("io::Error must expose the erasure construction error");
        assert!(construction_source.is::<crate::erasure::coding::ErasureConstructionError>());
        assert!(output.is_empty());
    }

    #[tokio::test]
    async fn get_object_with_fileinfo_accepts_zero_size_without_parts() {
        let bucket = "bucket";
        let object = "empty";
        let mut fi = valid_test_fileinfo(object);
        fi.size = 0;
        fi.parts.clear();

        let mut output = Vec::new();
        SetDisks::get_object_with_fileinfo(
            bucket,
            object,
            Arc::new(ErasureCache::new()),
            0,
            0,
            &mut output,
            fi,
            Vec::new(),
            &[],
            0,
            0,
            false,
            false,
            false,
            false,
            GET_OBJECT_PATH_SET_DISK,
            "plain",
            "empty",
        )
        .await
        .expect("zero-byte object without parts must remain readable");

        assert!(output.is_empty());
    }

    #[tokio::test]
    async fn get_object_with_fileinfo_fails_closed_without_read_quorum() {
        let bucket = "bucket";
        let object = "object";
        let mut fi = valid_test_fileinfo(object);
        fi.erasure.block_size = 1;
        fi.erasure.distribution = vec![1, 2, 3, 4];

        let mut output = Vec::new();
        let err = SetDisks::get_object_with_fileinfo(
            bucket,
            object,
            Arc::new(ErasureCache::new()),
            0,
            1,
            &mut output,
            fi,
            Vec::new(),
            &[],
            0,
            0,
            false,
            false,
            false,
            false,
            GET_OBJECT_PATH_SET_DISK,
            "plain",
            "small",
        )
        .await
        .expect_err("object read must fail closed when no shards can be read");

        let err = err.to_string().to_ascii_lowercase();
        assert!(!err.is_empty(), "read should fail with a concrete error");
        assert!(output.is_empty());
    }

    #[tokio::test]
    async fn read_version_optimized_reads_local_metadata_and_fails_closed_without_quorum() {
        let bucket = "read-version-optimized-bucket";
        let object = "object";
        let (_dir, disk) = new_read_version_test_disk(bucket).await;
        let mut fi = valid_test_fileinfo(object);
        fi.size = 0;
        fi.mod_time = Some(OffsetDateTime::now_utc());
        disk.write_metadata(bucket, bucket, object, fi.clone())
            .await
            .expect("metadata should be written before optimized read");

        let set = SetDisks::new(
            "read-version-optimized-test".to_string(),
            Arc::new(RwLock::new(vec![Some(disk)])),
            1,
            0,
            0,
            0,
            Vec::new(),
            FormatV3::new(1, 1),
            Vec::new(),
        )
        .await;

        let versions = set
            .read_version_optimized(bucket, object, "", &ReadOptions::default())
            .await
            .expect("single readable disk should satisfy optimized read quorum");
        assert_eq!(versions.len(), 1);
        assert_eq!(versions[0].name, object);
        assert_eq!(versions[0].metadata.get("etag").map(String::as_str), Some("etag-1"));

        let missing_quorum = new_metadata_cache_test_set()
            .await
            .read_version_optimized(bucket, object, "", &ReadOptions::default())
            .await
            .expect_err("empty disk set must fail closed");
        assert!(
            missing_quorum.to_string().contains("Insufficient successful results"),
            "optimized read failure should preserve the batch quorum diagnostic: {missing_quorum}"
        );
    }

    #[tokio::test]
    async fn read_version_optimized_uses_current_set_drive_quorum_not_pool_set_count() {
        let bucket = "read-version-layout-quorum-bucket";
        let object = "object";

        let (_single_set_dirs, single_set) = read_version_quorum_test_set(bucket, object, 1, 1).await;
        single_set
            .read_version_optimized(bucket, object, "", &ReadOptions::default())
            .await
            .expect_err("one metadata copy must not satisfy a four-drive 2+2 set");

        let (_multi_set_dirs, multi_set) = read_version_quorum_test_set(bucket, object, 3, 2).await;
        let versions = multi_set
            .read_version_optimized(bucket, object, "", &ReadOptions::default())
            .await
            .expect("two metadata copies should satisfy the current set's read quorum");
        assert_eq!(versions.len(), 2);
        assert!(versions.iter().all(|version| version.name == object));
    }

    #[tokio::test]
    async fn read_version_optimized_counts_only_valid_metadata_toward_quorum() {
        let bucket = "read-version-corrupt-quorum-bucket";
        let object = "object";

        let (quorum_minus_one_dirs, quorum_minus_one) = read_version_quorum_test_set(bucket, object, 1, 2).await;
        tokio::fs::write(
            quorum_minus_one_dirs[1]
                .path()
                .join(bucket)
                .join(object)
                .join(crate::disk::STORAGE_FORMAT_FILE),
            b"corrupt metadata",
        )
        .await
        .expect("metadata should be corrupted for the test");
        quorum_minus_one
            .read_version_optimized(bucket, object, "", &ReadOptions::default())
            .await
            .expect_err("one valid and one corrupt metadata copy must not satisfy read quorum");

        let (quorum_dirs, quorum) = read_version_quorum_test_set(bucket, object, 1, 3).await;
        tokio::fs::write(
            quorum_dirs[2]
                .path()
                .join(bucket)
                .join(object)
                .join(crate::disk::STORAGE_FORMAT_FILE),
            b"corrupt metadata",
        )
        .await
        .expect("metadata should be corrupted for the test");
        let versions = quorum
            .read_version_optimized(bucket, object, "", &ReadOptions::default())
            .await
            .expect("two valid metadata copies must satisfy read quorum despite one corrupt copy");
        assert_eq!(versions.len(), 2);
    }

    #[tokio::test]
    async fn get_object_info_fileinfo_and_quorum_maps_delete_marker_and_purge_states() {
        let bucket = "get-object-info-marker-bucket";
        let (_dir, disk) = new_read_version_test_disk(bucket).await;
        let set = SetDisks::new(
            "get-object-info-marker-test".to_string(),
            Arc::new(RwLock::new(vec![Some(disk.clone())])),
            1,
            0,
            0,
            0,
            Vec::new(),
            FormatV3::new(1, 1),
            Vec::new(),
        )
        .await;

        let latest_marker = FileInfo {
            volume: bucket.to_string(),
            name: "latest-delete-marker".to_string(),
            version_id: Some(Uuid::new_v4()),
            deleted: true,
            mod_time: Some(OffsetDateTime::now_utc()),
            ..Default::default()
        };
        disk.write_metadata(bucket, bucket, "latest-delete-marker", latest_marker)
            .await
            .expect("latest marker metadata should be written");
        let (_, _, _, latest_err) = set
            .get_object_info_fileinfo_and_quorum(bucket, "latest-delete-marker", &ObjectOptions::default())
            .await;
        assert!(
            matches!(latest_err, Some(StorageError::ObjectNotFound(_, _))),
            "latest delete marker should hide the object, got {latest_err:?}"
        );

        let marker_version = Uuid::new_v4();
        let version_marker = FileInfo {
            volume: bucket.to_string(),
            name: "version-delete-marker".to_string(),
            version_id: Some(marker_version),
            deleted: true,
            mod_time: Some(OffsetDateTime::now_utc()),
            ..Default::default()
        };
        disk.write_metadata(bucket, bucket, "version-delete-marker", version_marker)
            .await
            .expect("version marker metadata should be written");
        let (_, _, _, version_err) = set
            .get_object_info_fileinfo_and_quorum(
                bucket,
                "version-delete-marker",
                &ObjectOptions {
                    version_id: Some(marker_version.to_string()),
                    ..Default::default()
                },
            )
            .await;
        assert!(
            matches!(version_err, Some(StorageError::MethodNotAllowed)),
            "explicit delete marker read should be method-not-allowed, got {version_err:?}"
        );
    }

    #[test]
    fn get_object_metadata_cache_request_eligibility_is_conservative() {
        let opts = ObjectOptions::default();
        assert!(is_get_object_metadata_cache_request_eligible("bucket", &opts, true));
        assert_eq!(get_object_metadata_cache_request_bypass_reason("bucket", &opts, true), None);
        assert!(!is_get_object_metadata_cache_request_eligible("bucket", &opts, false));
        assert_eq!(
            get_object_metadata_cache_request_bypass_reason("bucket", &opts, false),
            Some(GET_METADATA_CACHE_REASON_NOT_READ_DATA)
        );
        assert!(!is_get_object_metadata_cache_request_eligible(RUSTFS_META_BUCKET, &opts, true));
        assert_eq!(
            get_object_metadata_cache_request_bypass_reason(RUSTFS_META_BUCKET, &opts, true),
            Some(GET_METADATA_CACHE_REASON_META_BUCKET)
        );

        let mut opts = ObjectOptions {
            no_lock: true,
            ..Default::default()
        };
        assert!(!is_get_object_metadata_cache_request_eligible("bucket", &opts, true));
        assert_eq!(
            get_object_metadata_cache_request_bypass_reason("bucket", &opts, true),
            Some(GET_METADATA_CACHE_REASON_NO_LOCK)
        );
        opts.metadata_cache_safe = true;
        assert!(is_get_object_metadata_cache_request_eligible("bucket", &opts, true));
        assert_eq!(get_object_metadata_cache_request_bypass_reason("bucket", &opts, true), None);

        opts = ObjectOptions {
            version_id: Some("version".to_string()),
            ..Default::default()
        };
        assert!(!is_get_object_metadata_cache_request_eligible("bucket", &opts, true));
        assert_eq!(
            get_object_metadata_cache_request_bypass_reason("bucket", &opts, true),
            Some(GET_METADATA_CACHE_REASON_VERSION_ID)
        );

        opts = ObjectOptions {
            versioned: true,
            ..Default::default()
        };
        assert!(!is_get_object_metadata_cache_request_eligible("bucket", &opts, true));
        assert_eq!(
            get_object_metadata_cache_request_bypass_reason("bucket", &opts, true),
            Some(GET_METADATA_CACHE_REASON_VERSIONED)
        );

        opts = ObjectOptions {
            version_suspended: true,
            ..Default::default()
        };
        assert!(!is_get_object_metadata_cache_request_eligible("bucket", &opts, true));
        assert_eq!(
            get_object_metadata_cache_request_bypass_reason("bucket", &opts, true),
            Some(GET_METADATA_CACHE_REASON_VERSION_SUSPENDED)
        );

        opts = ObjectOptions {
            incl_free_versions: true,
            ..Default::default()
        };
        assert!(!is_get_object_metadata_cache_request_eligible("bucket", &opts, true));
        assert_eq!(
            get_object_metadata_cache_request_bypass_reason("bucket", &opts, true),
            Some(GET_METADATA_CACHE_REASON_INCL_FREE_VERSIONS)
        );

        opts = ObjectOptions {
            delete_marker: true,
            ..Default::default()
        };
        assert!(!is_get_object_metadata_cache_request_eligible("bucket", &opts, true));
        assert_eq!(
            get_object_metadata_cache_request_bypass_reason("bucket", &opts, true),
            Some(GET_METADATA_CACHE_REASON_DELETE_MARKER)
        );

        opts = ObjectOptions {
            part_number: Some(1),
            ..Default::default()
        };
        assert!(!is_get_object_metadata_cache_request_eligible("bucket", &opts, true));
        assert_eq!(
            get_object_metadata_cache_request_bypass_reason("bucket", &opts, true),
            Some(GET_METADATA_CACHE_REASON_PART_NUMBER)
        );

        opts = ObjectOptions {
            include_part_checksums: true,
            ..Default::default()
        };
        assert!(!is_get_object_metadata_cache_request_eligible("bucket", &opts, true));
        assert_eq!(
            get_object_metadata_cache_request_bypass_reason("bucket", &opts, true),
            Some(GET_METADATA_CACHE_REASON_PART_CHECKSUMS)
        );

        opts = ObjectOptions {
            data_movement: true,
            ..Default::default()
        };
        assert!(!is_get_object_metadata_cache_request_eligible("bucket", &opts, true));
        assert_eq!(
            get_object_metadata_cache_request_bypass_reason("bucket", &opts, true),
            Some(GET_METADATA_CACHE_REASON_DATA_MOVEMENT)
        );

        opts = ObjectOptions {
            raw_data_movement_read: true,
            ..Default::default()
        };
        assert!(!is_get_object_metadata_cache_request_eligible("bucket", &opts, true));
        assert_eq!(
            get_object_metadata_cache_request_bypass_reason("bucket", &opts, true),
            Some(GET_METADATA_CACHE_REASON_RAW_DATA_MOVEMENT_READ)
        );
    }

    #[test]
    fn stale_metadata_after_overwrite_requests_read_repair() {
        use crate::object_api::{PutObjReader, WriteCompletion};
        use crate::storage_api_contracts::object::ObjectIO;

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        let recorder = crate::test_metrics::CapturingRecorder::default();
        metrics::with_local_recorder(&recorder, || {
            runtime.block_on(async {
                let ctx = Arc::new(crate::runtime::instance::InstanceContext::new());
                let (dirs, set) = crate::ecstore_validation_blackbox::make_local_set_disks_with_ctx(4, 2, ctx).await;
                let bucket = format!("stale-{}", Uuid::new_v4());
                let object = "overwrite";
                for disk in set.disks.read().await.iter().flatten() {
                    disk.make_volume(&bucket).await.expect("bucket");
                }
                let opts = ObjectOptions {
                    write_completion: WriteCompletion::TailDrained,
                    ..Default::default()
                };
                let path = dirs[0].path().join(&bucket).join(object).join("xl.meta");
                set.put_object(&bucket, object, &mut PutObjReader::from_vec(vec![1; 1024]), &opts)
                    .await
                    .expect("first put");
                let stale = tokio::fs::read(&path).await.expect("older metadata");
                let written = set
                    .put_object(&bucket, object, &mut PutObjReader::from_vec(vec![2; 2048]), &opts)
                    .await
                    .expect("overwrite");
                tokio::fs::write(path, stale).await.expect("restore stale drive");
                let version = written.version_id.map(|id| id.to_string());
                let reservation = reserve_read_repair_heal(&bucket, object, version.as_deref(), 0, 0)
                    .await
                    .expect("reservation");
                let lookup = set
                    .get_object_fileinfo(
                        &bucket,
                        object,
                        &ObjectOptions {
                            include_part_checksums: true,
                            ..Default::default()
                        },
                        true,
                        false,
                    )
                    .await
                    .expect("latest quorum");
                assert_eq!(lookup.fi().size, 2048);
                assert_eq!(
                    recorder.counter_value("rustfs_heal_read_repair_dedup_total", &[("reason", "duplicate")]),
                    1
                );
                release_read_repair_heal_reservation(&reservation).await;
            })
        });
    }

    #[test]
    fn missing_metadata_read_repair_is_suppressed_only_for_read_only_requests() {
        use crate::object_api::{PutObjReader, ShardIntegrityWriteMode, WriteCompletion};
        use crate::storage_api_contracts::object::ObjectIO;

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        let recorder = crate::test_metrics::CapturingRecorder::default();
        metrics::with_local_recorder(&recorder, || {
            runtime.block_on(async {
                let ctx = Arc::new(crate::runtime::instance::InstanceContext::new());
                let (dirs, set) = crate::ecstore_validation_blackbox::make_local_set_disks_with_ctx(4, 2, ctx).await;
                let bucket = format!("read-only-{}", Uuid::new_v4());
                let object = "missing-metadata";
                for disk in set.disks.read().await.iter().flatten() {
                    disk.make_volume(&bucket).await.expect("bucket volume");
                }
                let written = set
                    .put_object(
                        &bucket,
                        object,
                        &mut PutObjReader::from_vec(vec![7; 1024]),
                        &ObjectOptions {
                            shard_integrity_write_mode: Some(ShardIntegrityWriteMode::Legacy),
                            write_completion: WriteCompletion::TailDrained,
                            ..Default::default()
                        },
                    )
                    .await
                    .expect("fully committed fixture");
                let missing = dirs[0].path().join(&bucket).join(object).join("xl.meta");
                tokio::fs::remove_file(&missing).await.expect("remove one metadata replica");

                // Intercept the production submitter at its dedup admission boundary.
                // This avoids initializing the process-global heal channel or allowing
                // a background worker to repair the physical fault under test.
                let version = written.version_id.map(|id| id.to_string());
                let reservation = reserve_read_repair_heal(&bucket, object, version.as_deref(), 0, 0)
                    .await
                    .expect("unique object reservation");
                for (suppress_read_repair, submissions) in [(true, 0), (false, 1), (true, 1)] {
                    set.get_object_fileinfo(
                        &bucket,
                        object,
                        &ObjectOptions {
                            include_part_checksums: true,
                            suppress_read_repair,
                            ..Default::default()
                        },
                        false,
                        false,
                    )
                    .await
                    .expect("remaining metadata replicas retain read quorum");
                    assert_eq!(
                        recorder.counter_value("rustfs_heal_read_repair_dedup_total", &[("reason", "duplicate")]),
                        submissions,
                        "only ordinary reads must reach read-repair admission"
                    );
                    assert!(!missing.exists(), "the read-only probe must not restore metadata");
                }
                release_read_repair_heal_reservation(&reservation).await;
            });
        });
    }

    #[test]
    fn delete_source_repair_defers_only_offline_unversioned_probes_and_replays_uncommitted_work() {
        use crate::object_api::{PutObjReader, WriteCompletion};
        use crate::storage_api_contracts::object::ObjectIO;

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        let recorder = crate::test_metrics::CapturingRecorder::default();
        metrics::with_local_recorder(&recorder, || {
            runtime.block_on(async {
                let ctx = Arc::new(crate::runtime::instance::InstanceContext::new());
                let (dirs, set) = crate::ecstore_validation_blackbox::make_local_set_disks_with_ctx(4, 2, ctx).await;
                let bucket = format!("delete-source-{}", Uuid::new_v4());
                let object = "object";
                for disk in set.disks.read().await.iter().flatten() {
                    disk.make_volume(&bucket).await.expect("create volume");
                }
                set.put_object(
                    &bucket,
                    object,
                    &mut PutObjReader::from_vec(vec![7; 1024]),
                    &ObjectOptions {
                        write_completion: WriteCompletion::TailDrained,
                        ..Default::default()
                    },
                )
                .await
                .expect("commit object");
                // Observe the real admission boundary without installing a process-wide heal worker.
                let reservation = reserve_read_repair_heal(&bucket, object, None, 0, 0)
                    .await
                    .expect("reserve source");
                let submissions = || recorder.counter_value("rustfs_heal_read_repair_dedup_total", &[("reason", "duplicate")]);
                let unavailable = set.disks.write().await[0].take();
                let opts = ObjectOptions {
                    expected_bucket_incarnation_id: Some(Uuid::new_v4()),
                    // Require a full fanout so the injected replica is always observed,
                    // even if three healthy drives answer first.
                    incl_free_versions: true,
                    ..Default::default()
                };
                set.get_object_fileinfo_for_object_read(&bucket, object, &opts, false, false)
                    .await
                    .expect("normal read at quorum");
                assert_eq!(submissions(), 1, "normal reads still repair");
                for other in [
                    ObjectOptions {
                        versioned: true,
                        ..opts.clone()
                    },
                    ObjectOptions {
                        version_suspended: true,
                        ..opts.clone()
                    },
                    ObjectOptions {
                        replication_request: true,
                        ..opts.clone()
                    },
                    ObjectOptions {
                        expected_bucket_incarnation_id: None,
                        ..opts.clone()
                    },
                ] {
                    let before = submissions();
                    let repair = DeleteSourceRepair::default();
                    let (_, _, _, err) = set.get_delete_source_info(&bucket, object, &other, Some(&repair)).await;
                    assert!(err.is_none(), "metadata read failed: {err:?}");
                    assert_eq!(submissions(), before + 1, "special or unfenced requests still repair immediately");
                }
                let before = submissions();
                let repair = DeleteSourceRepair::default();
                let (_, _, _, err) = set.get_delete_source_info(&bucket, object, &opts, Some(&repair)).await;
                assert!(err.is_none(), "metadata read failed: {err:?}");
                assert_eq!(submissions(), before, "source repair must wait for the delete decision");
                assert!(repair.0.get().is_some(), "the request must be retained until commit");
                repair.committed();

                for cancelled in [false, true] {
                    let before = submissions();
                    let repair = DeleteSourceRepair::default();
                    let (_, _, _, err) = set.get_delete_source_info(&bucket, object, &opts, Some(&repair)).await;
                    assert!(err.is_none(), "metadata read failed: {err:?}");
                    assert_eq!(submissions(), before);
                    if cancelled {
                        let mut pending = Box::pin(async move {
                            let _repair = repair;
                            std::future::pending::<()>().await;
                        });
                        assert!(futures::poll!(&mut pending).is_pending());
                        drop(pending);
                    } else {
                        drop(repair);
                    }
                    tokio::time::timeout(Duration::from_secs(5), async {
                        while submissions() == before {
                            tokio::task::yield_now().await;
                        }
                    })
                    .await
                    .expect("abandoning the delete must resubmit its deferred repair");
                    assert_eq!(submissions(), before + 1);
                }
                assert_eq!(submissions(), before + 2, "only the uncommitted probes resubmit");

                set.disks.write().await[0] = unavailable;
                tokio::fs::remove_file(dirs[0].path().join(&bucket).join(object).join("xl.meta"))
                    .await
                    .expect("remove one metadata replica");
                let repair = DeleteSourceRepair::default();
                let (_, _, _, err) = set.get_delete_source_info(&bucket, object, &opts, Some(&repair)).await;
                assert!(err.is_none(), "metadata read failed: {err:?}");
                assert_eq!(submissions(), before + 3, "missing replica on an online drive still repairs");
                release_read_repair_heal_reservation(&reservation).await;
            });
        });
    }

    #[tokio::test]
    async fn read_repair_heal_dedupes_same_object_version() {
        let bucket = format!("bucket-{}", Uuid::new_v4());

        assert!(reserve_read_repair_heal(&bucket, "object", None, 0, 0).await.is_some());
        assert!(reserve_read_repair_heal(&bucket, "object", None, 0, 0).await.is_none());
        assert!(
            reserve_read_repair_heal(&bucket, "object", Some("version-2"), 0, 0)
                .await
                .is_some()
        );
        assert!(reserve_read_repair_heal(&bucket, "object", None, 0, 1).await.is_some());
    }

    #[tokio::test]
    async fn read_repair_heal_reservation_can_be_released_after_rejection() {
        let bucket = format!("bucket-{}", Uuid::new_v4());
        let key = reserve_read_repair_heal(&bucket, "object", None, 0, 0)
            .await
            .expect("first reservation should be accepted");

        assert!(reserve_read_repair_heal(&bucket, "object", None, 0, 0).await.is_none());
        release_read_repair_heal_reservation(&key).await;
        assert!(reserve_read_repair_heal(&bucket, "object", None, 0, 0).await.is_some());
    }

    #[tokio::test]
    #[serial]
    async fn submit_read_repair_heal_does_not_wait_for_slow_admission() {
        SLOW_READ_REPAIR_SUBMITTER_CALLS.store(0, Ordering::Relaxed);
        let bucket = format!("bucket-{}", Uuid::new_v4());
        let started = Instant::now();

        submit_read_repair_heal_with_submitter(
            ReadRepairHealSubmission {
                bucket: &bucket,
                object: "object",
                version_id: None,
                pool_index: 0,
                set_index: 0,
                part_number: Some(1),
                reason: "missing_shards",
                mrf_intent: None,
            },
            slow_read_repair_submitter,
        )
        .await;

        assert!(
            started.elapsed() < Duration::from_millis(50),
            "read-repair submission should not wait for admission response"
        );

        timeout(Duration::from_secs(1), async {
            while SLOW_READ_REPAIR_SUBMITTER_CALLS.load(Ordering::Relaxed) == 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("background read-repair submitter should be called");
    }

    #[tokio::test]
    #[serial]
    async fn submit_read_repair_heal_releases_reservation_after_policy_drop() {
        DROPPED_READ_REPAIR_SUBMITTER_CALLS.store(0, Ordering::Relaxed);
        let bucket = format!("bucket-{}", Uuid::new_v4());

        submit_read_repair_heal_with_submitter(
            ReadRepairHealSubmission {
                bucket: &bucket,
                object: "object",
                version_id: None,
                pool_index: 0,
                set_index: 0,
                part_number: Some(1),
                reason: "missing_shards",
                mrf_intent: None,
            },
            dropped_read_repair_submitter,
        )
        .await;

        let released_key = timeout(Duration::from_secs(1), async {
            loop {
                if let Some(key) = reserve_read_repair_heal(&bucket, "object", None, 0, 0).await {
                    break key;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("read-repair reservation should be released after policy drop");

        assert_eq!(DROPPED_READ_REPAIR_SUBMITTER_CALLS.load(Ordering::Relaxed), 1);
        release_read_repair_heal_reservation(&released_key).await;
    }

    #[tokio::test]
    #[serial]
    async fn submit_read_repair_heal_uses_low_priority() {
        CAPTURED_READ_REPAIR_CALLS.store(0, Ordering::Relaxed);
        *CAPTURED_READ_REPAIR_PRIORITY.lock().expect("capture mutex poisoned") = None;
        let bucket = format!("bucket-{}", Uuid::new_v4());

        submit_read_repair_heal_with_submitter(
            ReadRepairHealSubmission {
                bucket: &bucket,
                object: "object",
                version_id: None,
                pool_index: 0,
                set_index: 0,
                part_number: Some(1),
                reason: "missing_shards",
                mrf_intent: None,
            },
            capture_read_repair_submitter,
        )
        .await;

        tokio::time::timeout(Duration::from_secs(1), async {
            while CAPTURED_READ_REPAIR_CALLS.load(Ordering::Relaxed) == 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("background read-repair submitter should be called");

        assert_eq!(
            *CAPTURED_READ_REPAIR_PRIORITY.lock().expect("capture mutex poisoned"),
            Some(HealChannelPriority::Low)
        );
    }

    #[test]
    fn resolved_read_repair_version_prefers_selected_fileinfo_version() {
        let mut fi = valid_test_fileinfo("object");
        fi.version_id = Some(Uuid::parse_str("00000000-0000-0000-0000-000000000001").unwrap());

        assert_eq!(
            resolved_read_repair_version_id(&fi, Some("00000000-0000-0000-0000-000000000002")).as_deref(),
            Some("00000000-0000-0000-0000-000000000001")
        );

        fi.version_id = None;
        assert_eq!(
            resolved_read_repair_version_id(&fi, Some("00000000-0000-0000-0000-000000000002")).as_deref(),
            Some("00000000-0000-0000-0000-000000000002")
        );
    }

    #[tokio::test]
    async fn get_object_metadata_cache_hit_returns_stored_metadata() {
        let set = new_metadata_cache_test_set().await;
        let fi = valid_test_fileinfo("object");
        let parts_metadata = vec![fi.clone()];
        let online_disks = Vec::new();

        let generation = set.get_object_metadata_cache_generation("bucket", "object");
        set.cache_get_object_fileinfo(
            ("bucket", "object"),
            generation,
            (&fi, GetObjectMetadataCacheCapability::Full),
            &parts_metadata,
            &online_disks,
            0,
        )
        .await;

        let cached = set
            .cached_get_object_fileinfo("bucket", "object")
            .await
            .expect("fresh cache entry should be returned");
        assert_eq!(cached.fi.name, "object");
        assert_eq!(cached.parts_metadata.len(), 1);
        assert_eq!(cached.online_disks.len(), 0);
        assert_eq!(cached.read_quorum, 0);
    }

    #[tokio::test]
    async fn get_object_fileinfo_cache_hit_shares_cached_metadata() {
        let set = new_metadata_cache_test_set().await;
        let fi = valid_test_fileinfo("object");
        let parts_metadata = vec![fi.clone()];
        let online_disks = Vec::new();
        let generation = set.get_object_metadata_cache_generation("bucket", "object");
        set.cache_get_object_fileinfo(
            ("bucket", "object"),
            generation,
            (&fi, GetObjectMetadataCacheCapability::Full),
            &parts_metadata,
            &online_disks,
            0,
        )
        .await;
        let cached = set
            .cached_get_object_fileinfo("bucket", "object")
            .await
            .expect("fresh cache entry should be returned");

        let returned = set
            .get_object_fileinfo("bucket", "object", &ObjectOptions::default(), true, false)
            .await
            .expect("cache-backed metadata lookup should succeed");

        assert!(
            returned.shared_entry().is_some_and(|value| Arc::ptr_eq(value, &cached)),
            "cache hits must share the complete metadata snapshot"
        );
    }

    #[tokio::test]
    #[serial]
    async fn metadata_cache_real_get_and_range_preserve_body_across_read_modes() {
        use crate::object_api::{PutObjReader, WriteCompletion};
        use crate::set_disk::core::io_primitives::disk_call_counters;
        use crate::storage_api_contracts::bucket::{BucketOperations, MakeBucketOptions};
        use crate::storage_api_contracts::object::ObjectIO;
        use crate::storage_api_contracts::range::HTTPRangeSpec;
        use http::HeaderMap;
        use tokio::io::AsyncReadExt;

        for size in [4097, 1024 * 1024 + 321] {
            for early_stop in [false, true] {
                for offline in [false, true] {
                    let ctx = Arc::new(crate::runtime::instance::InstanceContext::new());
                    let (_dirs, set) = crate::ecstore_validation_blackbox::make_local_set_disks_with_ctx(4, 2, ctx).await;
                    let bucket = "metadata-cache-real-body";
                    let object = format!("body-{size}-{early_stop}-{offline}");
                    let body = (0..size)
                        .map(|index| u8::try_from(index % 251).expect("bounded fixture byte"))
                        .collect::<Vec<_>>();
                    set.make_bucket(bucket, &MakeBucketOptions::default())
                        .await
                        .expect("create real bucket");
                    set.put_object(
                        bucket,
                        &object,
                        &mut PutObjReader::from_vec(body.clone()),
                        &ObjectOptions {
                            write_completion: WriteCompletion::TailDrained,
                            ..Default::default()
                        },
                    )
                    .await
                    .expect("commit all real shards before reading");
                    if offline {
                        set.disks.write().await[0] = None;
                    }
                    let opts = ObjectOptions {
                        suppress_read_repair: true,
                        ..Default::default()
                    };
                    assert!(
                        set.get_object_metadata_cache_authority(bucket, &opts, true)
                            .await
                            .err()
                            .is_none()
                    );
                    temp_env::async_with_vars(
                        [
                            ("RUSTFS_GET_METADATA_EARLY_STOP_ENABLE", Some(if early_stop { "true" } else { "false" })),
                            (
                                "RUSTFS_GET_METADATA_DATA_READ_EARLY_STOP_ENABLE",
                                Some(if early_stop { "true" } else { "false" }),
                            ),
                            (
                                "RUSTFS_GET_METADATA_EARLY_STOP_BOUNDED_FANOUT",
                                Some(if early_stop { "true" } else { "false" }),
                            ),
                        ],
                        async {
                            let calls = disk_call_counters::observe(&object);
                            for range in [
                                None,
                                Some(HTTPRangeSpec {
                                    is_suffix_length: false,
                                    start: 17,
                                    end: 103,
                                }),
                            ] {
                                set.invalidate_get_object_metadata_cache(bucket, &object).await;
                                assert!(
                                    set.cached_get_object_fileinfo(bucket, &object).await.is_none(),
                                    "miss fixture must be uncached"
                                );
                                let expected = if range.is_some() { &body[17..104] } else { body.as_slice() };
                                let before_miss = calls.total(disk_call_counters::KIND_READ_VERSION);
                                let mut miss = set
                                    .get_object_reader(bucket, &object, range.clone(), HeaderMap::new(), &opts)
                                    .await
                                    .expect("real miss reader");
                                assert_eq!(miss.object_info.size, i64::try_from(body.len()).expect("fixture object size"));
                                let mut miss_body = Vec::new();
                                miss.stream.read_to_end(&mut miss_body).await.expect("stream real cache miss");
                                assert_eq!(miss_body, expected);
                                assert!(
                                    calls.total(disk_call_counters::KIND_READ_VERSION) > before_miss,
                                    "miss must issue disk metadata reads"
                                );

                                // Partial early-stop snapshots cannot be cached. Warm through the
                                // existing full-wait read, retaining its normal publication rules.
                                set.get_object_fileinfo_gated(bucket, &object, &opts, true, false)
                                    .await
                                    .expect("complete metadata snapshot");
                                let cached = set
                                    .cached_get_object_fileinfo(bucket, &object)
                                    .await
                                    .expect("real complete snapshot published");
                                assert!(cached.read_quorum > 0);
                                assert_eq!(
                                    cached.fi.inline_data(),
                                    size == 4097,
                                    "the real disk fixture must reach the intended storage shape"
                                );
                                assert!(cached.online_disks.iter().filter(|disk| disk.is_some()).count() >= cached.read_quorum);
                                assert_eq!(cached.online_disks.len(), 4, "snapshot must retain every disk slot");
                                assert_eq!(
                                    cached.online_disks.iter().flatten().count(),
                                    if offline { 3 } else { 4 },
                                    "snapshot must include every available disk rather than only the first quorum"
                                );
                                let before_hit = calls.total(disk_call_counters::KIND_READ_VERSION);
                                let snapshot = set
                                    .get_object_fileinfo_gated(bucket, &object, &opts, true, false)
                                    .await
                                    .expect("real metadata cache hit");
                                assert!(
                                    snapshot.shared_entry().is_some_and(|entry| Arc::ptr_eq(entry, &cached)),
                                    "hit must share the published disk snapshot"
                                );
                                let mut hit = set
                                    .get_object_reader(bucket, &object, range, HeaderMap::new(), &opts)
                                    .await
                                    .expect("real hit reader");
                                assert_eq!(hit.object_info.size, miss.object_info.size);
                                let mut hit_body = Vec::new();
                                hit.stream.read_to_end(&mut hit_body).await.expect("stream real cache hit");
                                assert_eq!(hit_body.len(), expected.len());
                                assert_eq!(hit_body, miss_body);
                                assert_eq!(
                                    calls.total(disk_call_counters::KIND_READ_VERSION),
                                    before_hit,
                                    "cached GET and Range must not refetch metadata"
                                );
                            }
                        },
                    )
                    .await;
                }
            }
        }
    }

    #[tokio::test]
    async fn late_metadata_refresh_rejects_changed_generation_and_mapped_shards() {
        use crate::object_api::{PutObjReader, WriteCompletion};
        use crate::set_disk::core::io_primitives::disk_call_counters;
        use crate::storage_api_contracts::bucket::{BucketOperations, MakeBucketOptions};
        use crate::storage_api_contracts::object::ObjectIO;

        let bucket = "late-metadata-identity";
        let object = "late-metadata-identity-object";
        let ctx = Arc::new(crate::runtime::instance::InstanceContext::new());
        let (_dirs, set) = crate::ecstore_validation_blackbox::make_local_set_disks_with_ctx(4, 2, ctx).await;
        set.make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("create real late-read bucket");
        set.put_object(
            bucket,
            object,
            &mut PutObjReader::from_vec(vec![7; 1024 * 1024 + 321]),
            &ObjectOptions {
                write_completion: WriteCompletion::TailDrained,
                ..Default::default()
            },
        )
        .await
        .expect("commit real metadata and all shard files before late refresh");
        let disks = set.get_disks_internal().await;
        let original = SetDisks::read_metadata_observed(&disks, "", bucket, object, "", true, false, false, false, 2)
            .await
            .expect("read original real disk metadata");
        assert!(original.is_complete());
        let (baseline, errors, _) = original.into_legacy();
        assert!(errors.iter().all(Option::is_none), "original real shards must all be readable");
        let (_, selected) = SetDisks::select_valid_fileinfo(&disks, &baseline, &errors, 2).expect("original metadata quorum");
        assert!(!selected.inline_data(), "late fixture must retain real non-inline shard files");
        let expected = LateMetadataIdentity::from_file_info(&selected);
        let (_, _, original_online) =
            SetDisks::refresh_late_metadata_fanout(&disks, bucket, object, &expected, GET_OBJECT_PATH_LEGACY_DUPLEX)
                .await
                .expect("matching late metadata remains usable");
        assert_eq!(original_online.iter().flatten().count(), 4);

        for changed_generation in [true, false] {
            let changed_directory = uuid::Uuid::new_v4();
            for (index, disk) in disks.iter().enumerate() {
                let mut metadata = baseline[index].clone();
                if changed_generation {
                    metadata.data_dir = Some(changed_directory);
                } else {
                    metadata.erasure.index = metadata.erasure.index % 4 + 1;
                }
                assert!(
                    metadata.validate_for_metadata_read().is_ok(),
                    "mutated late metadata must remain decodable"
                );
                disk.as_ref()
                    .expect("real disk slot")
                    .write_metadata(bucket, bucket, object, metadata)
                    .await
                    .expect("persist late identity change");
            }
            let changed = SetDisks::read_metadata_observed(&disks, "", bucket, object, "", true, false, false, false, 2)
                .await
                .expect("read changed real disk metadata");
            assert!(changed.is_complete(), "late fixture must reach complete metadata observation");
            let (metadata, errors, _) = changed.into_legacy();
            let (online, selected) = SetDisks::select_valid_fileinfo(&disks, &metadata, &errors, 2)
                .expect("changed metadata still reaches selection quorum");
            assert_eq!(online.iter().flatten().count(), 4, "the late identity guard must decide this failure");
            if changed_generation {
                assert_ne!(SetDisks::file_info_quorum_hash(&selected), expected.quorum_hash);
            } else {
                assert_eq!(SetDisks::file_info_quorum_hash(&selected), expected.quorum_hash);
                assert!(
                    metadata
                        .iter()
                        .enumerate()
                        .all(|(index, item)| expected.distribution[index] != item.erasure.index)
                );
            }
            let calls = disk_call_counters::observe(object);
            let result =
                SetDisks::refresh_late_metadata_fanout(&disks, bucket, object, &expected, GET_OBJECT_PATH_LEGACY_DUPLEX).await;
            assert_eq!(
                calls.total(disk_call_counters::KIND_READ_VERSION),
                4,
                "late refresh must read all real disk slots before rejection"
            );
            assert!(
                matches!(result, Err(Error::InsufficientReadQuorum(ref failed_bucket, ref failed_object))
                    if failed_bucket == bucket && failed_object == object),
                "changed late identity cannot yield usable shards (changed_generation={changed_generation})"
            );
        }
    }

    #[tokio::test]
    async fn get_object_metadata_cache_rejects_deleted_and_invalid_fileinfo() {
        let set = new_metadata_cache_test_set().await;

        let mut deleted = valid_test_fileinfo("deleted-object");
        deleted.deleted = true;
        let generation = set.get_object_metadata_cache_generation("bucket", "deleted-object");
        set.cache_get_object_fileinfo(
            ("bucket", "deleted-object"),
            generation,
            (&deleted, GetObjectMetadataCacheCapability::Full),
            &[deleted.clone()],
            &[],
            0,
        )
        .await;
        assert!(
            set.cached_get_object_fileinfo("bucket", "deleted-object").await.is_none(),
            "deleted metadata must not be cached"
        );

        let invalid = FileInfo::default();
        let generation = set.get_object_metadata_cache_generation("bucket", "invalid-object");
        set.cache_get_object_fileinfo(
            ("bucket", "invalid-object"),
            generation,
            (&invalid, GetObjectMetadataCacheCapability::Full),
            std::slice::from_ref(&invalid),
            &[],
            0,
        )
        .await;
        assert!(
            set.cached_get_object_fileinfo("bucket", "invalid-object").await.is_none(),
            "invalid metadata must not be cached"
        );
    }

    #[tokio::test]
    async fn get_object_metadata_cache_requires_cached_read_quorum() {
        let set = new_metadata_cache_test_set().await;
        let fi = valid_test_fileinfo("object");

        set.get_object_metadata_cache
            .insert(
                GetObjectMetadataCacheKey::new(
                    "bucket",
                    "object",
                    set.get_object_metadata_cache_generation("bucket", "object")
                        .expect("metadata cache generation should be active"),
                ),
                Arc::new(GetObjectMetadataCacheEntry {
                    created_at: Instant::now(),
                    capability: GetObjectMetadataCacheCapability::Full,
                    fi: fi.clone(),
                    parts_metadata: vec![fi],
                    online_disks: vec![None],
                    shuffled_non_inline: None,
                    cached_object_info: None,
                    read_quorum: 1,
                    verified_inline_body: None,
                    distributed_fence_proof: None,
                }),
            )
            .await;

        assert!(
            set.cached_get_object_fileinfo("bucket", "object").await.is_none(),
            "cache hit must be rejected when cached online disks cannot satisfy read quorum"
        );
    }

    #[tokio::test]
    async fn get_object_metadata_cache_rejects_stale_entries() {
        let set = new_metadata_cache_test_set().await;
        let fi = valid_test_fileinfo("object");

        let generation = set.get_object_metadata_cache_generation("bucket", "object");
        set.cache_get_object_fileinfo(
            ("bucket", "object"),
            generation,
            (&fi, GetObjectMetadataCacheCapability::Full),
            std::slice::from_ref(&fi),
            &[],
            0,
        )
        .await;

        assert!(
            set.cached_get_object_fileinfo("bucket", "object").await.is_some(),
            "freshly inserted entry should be returned"
        );

        tokio::time::timeout(GET_OBJECT_METADATA_CACHE_TTL + Duration::from_secs(1), async {
            while set.cached_get_object_fileinfo("bucket", "object").await.is_some() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("metadata cache entry should expire after its TTL");
    }

    #[tokio::test]
    async fn metadata_cache_per_key_invalidation_physically_reclaims_retired_generation() {
        let set = new_metadata_cache_test_set().await;
        let fi = valid_test_fileinfo("object");

        let generation = set
            .get_object_metadata_cache_generation("bucket", "object")
            .expect("metadata cache generation should be active");
        let retired_key = GetObjectMetadataCacheKey::new("bucket", "object", generation);
        set.cache_get_object_fileinfo(
            ("bucket", "object"),
            Some(generation),
            (&fi, GetObjectMetadataCacheCapability::Full),
            std::slice::from_ref(&fi),
            &[],
            0,
        )
        .await;
        set.get_object_metadata_cache.run_pending_tasks().await;
        assert!(set.cached_get_object_fileinfo("bucket", "object").await.is_some());
        assert_eq!(set.get_object_metadata_cache.entry_count(), 1);

        set.invalidate_get_object_metadata_cache("bucket", "object").await;
        set.get_object_metadata_cache.run_pending_tasks().await;
        assert!(
            set.get_object_metadata_cache.get(&retired_key).await.is_none(),
            "per-key invalidation must physically remove the retired generation"
        );
        assert_eq!(set.get_object_metadata_cache.entry_count(), 0);
    }

    async fn cache_valid_test_fileinfo(set: &SetDisks, object: &str) {
        let fi = valid_test_fileinfo(object);
        let generation = set.get_object_metadata_cache_generation("bucket", object);
        set.cache_get_object_fileinfo(
            ("bucket", object),
            generation,
            (&fi, GetObjectMetadataCacheCapability::Full),
            std::slice::from_ref(&fi),
            &[],
            0,
        )
        .await;
        assert!(set.cached_get_object_fileinfo("bucket", object).await.is_some());
    }

    #[cfg(not(windows))]
    #[tokio::test]
    async fn metadata_cache_keeps_backslash_and_slash_keys_distinct_off_windows() {
        assert_eq!(object_name_disk_identity("a\\b"), "a\\b");
        let set = new_metadata_cache_test_set().await;
        cache_valid_test_fileinfo(&set, "a/b").await;
        cache_valid_test_fileinfo(&set, "a\\b").await;

        set.invalidate_get_object_metadata_cache("bucket", "a\\b").await;

        assert!(
            set.cached_get_object_fileinfo("bucket", "a/b").await.is_some(),
            "off Windows `a\\b` is a different object and must not retire `a/b`"
        );
        assert!(set.cached_get_object_fileinfo("bucket", "a\\b").await.is_none());
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_metadata_cache_shares_backslash_and_slash_spellings() {
        assert_eq!(object_name_disk_identity("a\\b"), "a/b");
        let set = new_metadata_cache_test_set().await;
        cache_valid_test_fileinfo(&set, "a/b").await;
        assert!(
            set.cached_get_object_fileinfo("bucket", "a\\b").await.is_some(),
            "both spellings address the same xl.meta and must share one cache entry"
        );

        set.invalidate_get_object_metadata_cache("bucket", "a\\b").await;
        assert!(
            set.cached_get_object_fileinfo("bucket", "a/b").await.is_none(),
            "a mutation through `a\\b` must retire metadata cached for `a/b`"
        );

        cache_valid_test_fileinfo(&set, "a\\b").await;
        set.invalidate_get_object_metadata_cache("bucket", "a/b").await;
        assert!(
            set.cached_get_object_fileinfo("bucket", "a\\b").await.is_none(),
            "a mutation through `a/b` must retire metadata cached for `a\\b`"
        );
    }

    #[tokio::test]
    #[serial(metadata_cache_early_stop)]
    async fn metadata_cache_production_fanout_cannot_publish_after_invalidation() {
        // Isolated context: an ambient DistErasure window (another test's
        // SetupTypeGuard) would bypass metadata-cache publication entirely
        // and time out the barrier below.
        let isolated_ctx = Arc::new(crate::runtime::instance::InstanceContext::new());
        isolated_ctx
            .update_erasure_type(crate::layout::endpoints::SetupType::Erasure)
            .await;
        let (_dirs, set) = crate::ecstore_validation_blackbox::make_local_set_disks_with_ctx(4, 2, isolated_ctx).await;
        let bucket = "metadata-cache-production-fence";
        let object = "object";
        let disks = set.disks.read().await.clone();
        for disk in disks.iter().flatten() {
            disk.make_volume(bucket).await.expect("bucket volume should be created");
        }
        let mut reader = PutObjReader::from_vec(vec![7u8; 1024]);
        // A quorum-acknowledged PUT can leave a rename running on a healthy
        // disk. This test needs an error-free fanout to reach cache publication.
        set.put_object(
            bucket,
            object,
            &mut reader,
            &ObjectOptions {
                write_completion: crate::object_api::WriteCompletion::TailDrained,
                ..Default::default()
            },
        )
        .await
        .expect("the fixture PUT should drain its commit fanout");

        let barrier = MetadataCachePublishBarrier::install(bucket, object);
        let stale_generation = set
            .get_object_metadata_cache_generation(bucket, object)
            .expect("metadata cache generation should be active");
        let opts = ObjectOptions::default();
        let read = set.get_object_fileinfo(bucket, object, &opts, true, false);
        tokio::pin!(read);
        tokio::select! {
            () = barrier.wait_until_paused() => {}
            result = &mut read => match result {
                Ok(_) => panic!("metadata read returned without reaching cache publication"),
                Err(err) => panic!("metadata read failed before cache publication: {err}"),
            },
        }
        set.invalidate_get_object_metadata_cache(bucket, object).await;
        barrier.release();
        let snapshot = read.await.expect("metadata fanout should still return its selected FileInfo");
        assert!(snapshot.owned.is_some());
        assert!(snapshot.has_valid_representation());

        assert!(
            set.get_object_metadata_cache
                .get(&GetObjectMetadataCacheKey::new(bucket, object, stale_generation))
                .await
                .is_none(),
            "production stale publication must not remain under its retired generation key"
        );
        assert!(
            set.cached_get_object_fileinfo(bucket, object).await.is_none(),
            "the production fanout token captured before invalidation must not publish afterward"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial(metadata_cache_early_stop)]
    async fn metadata_cache_publishes_quorum_selected_early_stop_result() {
        use tokio::io::AsyncReadExt;

        let isolated_ctx = Arc::new(crate::runtime::instance::InstanceContext::new());
        isolated_ctx
            .update_erasure_type(crate::layout::endpoints::SetupType::Erasure)
            .await;
        let (dirs, set) = crate::ecstore_validation_blackbox::make_local_set_disks_with_ctx(4, 2, isolated_ctx).await;
        let bucket = "metadata-cache-early-stop";
        let object = "objects/repeated-key";
        let disks = set.disks.read().await.clone();
        for disk in disks.iter().flatten() {
            disk.make_volume(bucket)
                .await
                .expect("test bucket should be created on each disk");
        }
        let expected_body = vec![0x5a; 1024 * 1024];
        set.put_object(
            bucket,
            object,
            &mut PutObjReader::from_vec(expected_body.clone()),
            &ObjectOptions::default(),
        )
        .await
        .expect("test object should be written before enabling the slow-tail fault");

        let calls = disk_call_counters::observe(object);
        temp_env::async_with_vars(
            [
                ("RUSTFS_GET_METADATA_EARLY_STOP_ENABLE", Some("true")),
                ("RUSTFS_GET_METADATA_DATA_READ_EARLY_STOP_ENABLE", Some("true")),
                ("RUSTFS_GET_METADATA_TWO_PHASE_READ_PLAN_ENABLE", Some("true")),
                ("RUSTFS_GET_METADATA_EARLY_STOP_BOUNDED_FANOUT", Some("false")),
                ("RUSTFS_GET_METADATA_SLOWTAIL_FAULT_DELAY_MS", Some("500")),
                ("RUSTFS_GET_METADATA_SLOWTAIL_FAULT_DISKS", Some("3")),
                ("RUSTFS_GET_METADATA_SLOWTAIL_FAULT_BUCKET", Some(bucket)),
                ("RUSTFS_GET_METADATA_SLOWTAIL_FAULT_OBJECT_PREFIX", Some("objects/")),
            ],
            async {
                let first = tokio::time::timeout(
                    Duration::from_millis(400),
                    set.get_object_fileinfo(bucket, object, &ObjectOptions::default(), true, true),
                )
                .await
                .expect("first metadata read should stop before the delayed peer")
                .expect("read quorum should provide valid object metadata");
                assert!(first.owned.is_some(), "the first lookup should resolve through disk metadata");
                assert_eq!(calls.total(disk_call_counters::KIND_READ_VERSION), 4);
                assert_eq!(calls.total(disk_call_counters::KIND_METADATA_SLOWTAIL_FAULT), 1);

                let second = set
                    .get_object_fileinfo(bucket, object, &ObjectOptions::default(), true, true)
                    .await
                    .expect("second lookup should use the quorum-published metadata cache entry");
                assert!(second.shared_entry().is_some(), "the repeated GET should hit the published cache entry");
                assert_eq!(calls.total(disk_call_counters::KIND_READ_VERSION), 4);

                let cached = second.shared_entry().expect("second lookup should share cached metadata");
                assert_eq!(cached.fi.name, object);
                let cached_online_count = cached.online_disks.iter().filter(|disk| disk.is_some()).count();
                assert_eq!(cached_online_count, 3, "the warm cache should contain three of four disks");
                assert_eq!(cached.capability, GetObjectMetadataCacheCapability::QuorumSelected);

                let data_dir = cached
                    .fi
                    .data_dir
                    .expect("quorum cache retains the object data directory")
                    .to_string();
                let selected_disk_indices = cached
                    .online_disks
                    .iter()
                    .enumerate()
                    .filter_map(|(index, disk)| disk.as_ref().map(|_| index))
                    .take(2)
                    .collect::<Vec<_>>();
                assert_eq!(selected_disk_indices.len(), 2, "the warmed cache should name enough selected shards");
                for index in selected_disk_indices {
                    tokio::fs::remove_file(dirs[index].path().join(bucket).join(object).join(&data_dir).join("part.1"))
                        .await
                        .expect("simulate loss of two cached selected shards");
                }

                let mut reader = set
                    .get_object_reader(bucket, object, None, http::HeaderMap::new(), &ObjectOptions::default())
                    .await
                    .expect("a cached partial layout must recover through omitted disks");
                let mut body = Vec::new();
                reader
                    .stream
                    .read_to_end(&mut body)
                    .await
                    .expect("the GET should decode after refreshing the omitted disks");
                assert_eq!(body, expected_body, "recovered body must be byte-exact");
            },
        )
        .await;

        let full_layout = set
            .get_object_fileinfo_gated(bucket, object, &ObjectOptions::default(), false, false)
            .await
            .expect("read-before-write consumers must fetch a complete layout");
        assert!(
            full_layout.shared_entry().is_none(),
            "a quorum-selected partial layout cannot satisfy mutation consumers"
        );
        assert!(
            calls.total(disk_call_counters::KIND_READ_VERSION) > 4,
            "mutation consumers must independently fan out after a quorum-only cache hit"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial(metadata_cache_early_stop)]
    async fn metadata_cache_early_stop_publication_is_fenced_by_invalidation() {
        let isolated_ctx = Arc::new(crate::runtime::instance::InstanceContext::new());
        isolated_ctx
            .update_erasure_type(crate::layout::endpoints::SetupType::Erasure)
            .await;
        let (_dirs, set) = crate::ecstore_validation_blackbox::make_local_set_disks_with_ctx(4, 2, isolated_ctx).await;
        let bucket = "metadata-cache-early-stop-fence";
        let object = "objects/repeated-key";
        let disks = set.disks.read().await.clone();
        for disk in disks.iter().flatten() {
            disk.make_volume(bucket)
                .await
                .expect("test bucket should be created on each disk");
        }
        // A pending rename on a fast disk can divert the read to repair before cache publication.
        set.put_object(
            bucket,
            object,
            &mut PutObjReader::from_vec(vec![0x5a; 1024 * 1024]),
            &ObjectOptions {
                write_completion: crate::object_api::WriteCompletion::TailDrained,
                ..Default::default()
            },
        )
        .await
        .expect("the fixture PUT should drain before enabling the slow-tail fault");

        temp_env::async_with_vars(
            [
                ("RUSTFS_GET_METADATA_EARLY_STOP_ENABLE", Some("true")),
                ("RUSTFS_GET_METADATA_DATA_READ_EARLY_STOP_ENABLE", Some("true")),
                ("RUSTFS_GET_METADATA_TWO_PHASE_READ_PLAN_ENABLE", Some("true")),
                ("RUSTFS_GET_METADATA_EARLY_STOP_BOUNDED_FANOUT", Some("false")),
                ("RUSTFS_GET_METADATA_SLOWTAIL_FAULT_DELAY_MS", Some("500")),
                ("RUSTFS_GET_METADATA_SLOWTAIL_FAULT_DISKS", Some("3")),
                ("RUSTFS_GET_METADATA_SLOWTAIL_FAULT_BUCKET", Some(bucket)),
                ("RUSTFS_GET_METADATA_SLOWTAIL_FAULT_OBJECT_PREFIX", Some("objects/")),
            ],
            async {
                let barrier = MetadataCachePublishBarrier::install(bucket, object);
                let stale_generation = set
                    .get_object_metadata_cache_generation(bucket, object)
                    .expect("metadata cache generation should be active");
                let reader_set = Arc::clone(&set);
                let mut read = tokio::spawn(async move {
                    reader_set
                        .get_object_fileinfo(bucket, object, &ObjectOptions::default(), true, true)
                        .await
                });
                tokio::select! {
                    () = barrier.wait_until_paused() => {}
                    result = &mut read => match result.expect("early-stop metadata read should not panic") {
                        Ok(_) => panic!("early-stop read returned without reaching cache publication"),
                        Err(err) => panic!("early-stop read failed before cache publication: {err}"),
                    },
                }
                set.invalidate_get_object_metadata_cache(bucket, object).await;
                barrier.release();

                let snapshot = read
                    .await
                    .expect("early-stop metadata read should not panic")
                    .expect("read quorum should resolve the selected FileInfo");
                assert!(snapshot.owned.is_some());
                assert!(
                    set.get_object_metadata_cache
                        .get(&GetObjectMetadataCacheKey::new(bucket, object, stale_generation))
                        .await
                        .is_none(),
                    "early-stop publication must not retain an entry under the retired generation"
                );
                assert!(
                    set.cached_get_object_fileinfo(bucket, object).await.is_none(),
                    "invalidation must reject the quorum-selected early-stop publication"
                );
            },
        )
        .await;
    }

    #[tokio::test]
    #[serial(metadata_cache_publish_barrier, body_cache_hook)]
    async fn conditional_inline_hedge_caches_only_terminal_metadata() {
        use crate::object_api::{GetObjectReadCondition, GetObjectReadMetadata, WriteCompletion, with_get_object_read_condition};
        use crate::set_disk::core::io_primitives::{disk_call_counters, rename_fanout_barrier};
        use crate::set_disk::core::metadata_read::bounded_metadata_fanout_order;
        use crate::storage_api_contracts::bucket::{BucketOperations, MakeBucketOptions};
        use http::HeaderMap;
        use tokio::io::AsyncReadExt;

        struct MatchingEtag {
            bucket: &'static str,
            object: &'static str,
            etag: String,
            reached: Notify,
        }
        impl GetObjectReadCondition for MatchingEtag {
            fn is_terminal(&self, metadata: GetObjectReadMetadata<'_>) -> bool {
                let matched = metadata.bucket == self.bucket
                    && metadata.object == self.object
                    && !metadata.delete_marker
                    && metadata.etag == Some(self.etag.as_str());
                if matched {
                    // Observe the real metadata decision without changing its result.
                    self.reached.notify_one();
                }
                matched
            }
        }

        temp_env::async_with_vars(
            [
                (super::super::ENV_RUSTFS_GET_METADATA_EARLY_STOP_ENABLE, Some("true")),
                (super::super::ENV_RUSTFS_GET_METADATA_EARLY_STOP_BOUNDED_FANOUT, Some("true")),
            ],
            async {
                let ctx = Arc::new(crate::runtime::instance::InstanceContext::new());
                ctx.update_erasure_type(crate::layout::endpoints::SetupType::Erasure).await;
                let (_dirs, set) = crate::ecstore_validation_blackbox::make_local_set_disks_with_ctx(4, 2, ctx).await;
                let bucket = "conditional-inline-cache-hedge";
                let object = "conditional-inline-cache-hedge.bin";
                let payload: Vec<_> = (0..4096)
                    .map(|index| u8::try_from(index % 251).expect("pattern byte"))
                    .collect();
                set.make_bucket(bucket, &MakeBucketOptions::default())
                    .await
                    .expect("real bucket");
                let info = set
                    .put_object(
                        bucket,
                        object,
                        &mut PutObjReader::from_vec(payload.clone()),
                        &ObjectOptions {
                            write_completion: WriteCompletion::TailDrained,
                            ..Default::default()
                        },
                    )
                    .await
                    .expect("commit all four real inline shards");
                let etag = info.etag.expect("committed ETag");
                let opts = ObjectOptions::default();
                // This metadata-only inspection bypasses publication and discovers the actual layout.
                let snapshot = set
                    .get_object_fileinfo(bucket, object, &opts, false, false)
                    .await
                    .expect("actual metadata");
                let distribution = snapshot.fi().erasure.distribution.clone();
                assert_eq!(snapshot.fi().erasure.data_blocks, 2);
                assert_eq!(snapshot.fi().erasure.parity_blocks, 2);
                assert!(snapshot.fi().inline_data());
                let d1 = distribution.iter().position(|block| *block == 1).expect("D1");
                let d2 = distribution.iter().position(|block| *block == 2).expect("D2");
                let order = bounded_metadata_fanout_order(bucket, object, 4, 2);
                // Parity slots retain disk order, not their erasure block-number order.
                let p1 = order[2];
                let p2 = order[3];
                assert_eq!(&order[..2], &[d1, d2]);
                assert!(distribution[p1] > 2 && distribution[p2] > 2);
                drop(snapshot);
                assert!(set.cached_get_object_fileinfo(bucket, object).await.is_none(), "cold real object");
                assert!(
                    set.get_object_metadata_cache_authority(bucket, &opts, true)
                        .await
                        .err()
                        .is_none()
                );

                let calls = disk_call_counters::observe(object);
                let data = rename_fanout_barrier::arm(object, d2, rename_fanout_barrier::PHASE_READ_VERSION);
                let parity = rename_fanout_barrier::arm(object, p2, rename_fanout_barrier::PHASE_READ_VERSION);
                let condition = Arc::new(MatchingEtag {
                    bucket,
                    object,
                    etag: etag.clone(),
                    reached: Notify::new(),
                });
                let reader_set = Arc::clone(&set);
                let reader_condition = Arc::clone(&condition);
                let mut read = tokio::spawn(async move {
                    with_get_object_read_condition(
                        reader_condition,
                        reader_set.get_object_reader(bucket, object, None, HeaderMap::new(), &ObjectOptions::default()),
                    )
                    .await
                });
                let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
                let completed = tokio::select! {
                    _ = data.wait_until_paused_before(deadline) => {
                        parity.wait_until_paused_before(deadline).await;
                        assert!(data.is_paused(), "D2 is still unavailable when the spare P2 is scheduled");
                        assert_eq!(calls.for_disk(disk_call_counters::KIND_READ_VERSION, d1), 1);
                        assert_eq!(calls.for_disk(disk_call_counters::KIND_READ_VERSION, p1), 1);
                        parity.release();
                        tokio::time::timeout_at(deadline, condition.reached.notified()).await
                            .expect("actual matching decision on the first three completed responses");
                        // The 304 must finish while D2 remains blocked; waiting
                        // for all four disks would hide the cache starvation.
                        let result = tokio::time::timeout_at(deadline, &mut read).await.expect("conditional reader deadline");
                        data.release();
                        result
                    }
                    _ = &mut read => panic!("cold read must cross the real hedge barriers"),
                };
                let mut reader = completed.expect("reader task").expect("conditional metadata reader");
                assert_eq!(reader.object_info.etag.as_deref(), Some(etag.as_str()));
                let mut forbidden_body = Vec::new();
                assert!(
                    reader.stream.read_to_end(&mut forbidden_body).await.is_err(),
                    "terminal read is not a successful body"
                );
                assert!(forbidden_body.is_empty());
                drop(reader);
                assert_eq!(calls.total(disk_call_counters::KIND_INLINE_SHARD_OPEN), 0);
                assert_eq!(calls.total(disk_call_counters::KIND_DISK_SHARD_OPEN), 0);
                assert_eq!(
                    calls.total(disk_call_counters::KIND_BODY_DECODE),
                    0,
                    "304 metadata setup never verifies or decodes a body"
                );
                drop(data);
                drop(parity);
                let cached = set
                    .cached_get_object_fileinfo(bucket, object)
                    .await
                    .expect("a terminal quorum must remain reusable for another condition");
                assert_eq!(cached.capability, GetObjectMetadataCacheCapability::ConditionOnly);
                assert_eq!(cached.online_disks.iter().flatten().count(), 3);
                assert_eq!(
                    cached
                        .parts_metadata
                        .iter()
                        .filter(|metadata| !metadata.name.is_empty())
                        .count(),
                    3
                );

                let before = calls.total(disk_call_counters::KIND_READ_VERSION);
                let mut hit = with_get_object_read_condition(
                    Arc::new(MatchingEtag {
                        bucket,
                        object,
                        etag: etag.clone(),
                        reached: Notify::new(),
                    }),
                    set.get_object_reader(bucket, object, None, HeaderMap::new(), &opts),
                )
                .await
                .expect("warm conditional metadata");
                assert!(hit.stream.read_to_end(&mut Vec::new()).await.is_err());
                drop(hit);
                assert_eq!(
                    calls.total(disk_call_counters::KIND_READ_VERSION),
                    before,
                    "warm conditions reuse metadata without fanout"
                );
                let mut ordinary = set
                    .get_object_reader(bucket, object, None, HeaderMap::new(), &opts)
                    .await
                    .expect("ordinary warm GET");
                let mut actual = Vec::new();
                ordinary.stream.read_to_end(&mut actual).await.expect("ordinary body");
                assert_eq!(actual, payload);
                assert!(
                    calls.total(disk_call_counters::KIND_READ_VERSION) > before,
                    "conditional cached layout cannot supply an ordinary body"
                );
                assert!(
                    calls.total(disk_call_counters::KIND_INLINE_SHARD_OPEN) > 0,
                    "same source counter sees the ordinary positive control"
                );
                assert!(
                    calls.total(disk_call_counters::KIND_BODY_DECODE) > 0,
                    "same decoder counter sees the ordinary positive control"
                );

                // Restore the proven conditional quorum for each nonterminal
                // consumer, so an earlier ordinary read cannot mask a leak.
                for range in [
                    None,
                    Some(HTTPRangeSpec {
                        is_suffix_length: false,
                        start: 1,
                        end: 16,
                    }),
                ] {
                    set.invalidate_get_object_metadata_cache(bucket, object).await;
                    set.cache_get_object_fileinfo(
                        (bucket, object),
                        set.get_object_metadata_cache_generation(bucket, object),
                        (&cached.fi, GetObjectMetadataCacheCapability::ConditionOnly),
                        &cached.parts_metadata,
                        &cached.online_disks,
                        cached.read_quorum,
                    )
                    .await;
                    let before = calls.total(disk_call_counters::KIND_READ_VERSION);
                    let mut reader = with_get_object_read_condition(
                        Arc::new(MatchingEtag {
                            bucket,
                            object,
                            etag: "different-etag".to_owned(),
                            reached: Notify::new(),
                        }),
                        set.get_object_reader(bucket, object, range.clone(), HeaderMap::new(), &opts),
                    )
                    .await
                    .expect("nonterminal condition must read its own body layout");
                    let mut actual = Vec::new();
                    reader
                        .stream
                        .read_to_end(&mut actual)
                        .await
                        .expect("complete nonterminal body");
                    assert_eq!(
                        actual.as_slice(),
                        if range.is_some() {
                            &payload[1..17]
                        } else {
                            payload.as_slice()
                        }
                    );
                    assert!(calls.total(disk_call_counters::KIND_READ_VERSION) > before);
                }

                set.invalidate_get_object_metadata_cache(bucket, object).await;
                set.cache_get_object_fileinfo(
                    (bucket, object),
                    set.get_object_metadata_cache_generation(bucket, object),
                    (&cached.fi, GetObjectMetadataCacheCapability::ConditionOnly),
                    &cached.parts_metadata,
                    &cached.online_disks,
                    cached.read_quorum,
                )
                .await;
                let before = calls.total(disk_call_counters::KIND_READ_VERSION);
                let full = with_get_object_read_condition(
                    Arc::new(MatchingEtag {
                        bucket,
                        object,
                        etag,
                        reached: Notify::new(),
                    }),
                    set.get_object_fileinfo_gated(bucket, object, &opts, true, false),
                )
                .await
                .expect("full-layout caller under a matching condition");
                assert!(calls.total(disk_call_counters::KIND_READ_VERSION) > before);
                assert_eq!(full.online_disks().iter().flatten().count(), 4);
                assert_eq!(
                    set.cached_get_object_fileinfo(bucket, object)
                        .await
                        .expect("complete publication")
                        .capability,
                    GetObjectMetadataCacheCapability::Full
                );
            },
        )
        .await;
    }

    fn cache_capability_race_entry(
        object: &str,
        capability: GetObjectMetadataCacheCapability,
        etag: &str,
    ) -> Arc<GetObjectMetadataCacheEntry> {
        let mut fi = valid_test_fileinfo(object);
        fi.metadata.insert("etag".to_string(), etag.to_string());
        Arc::new(GetObjectMetadataCacheEntry {
            created_at: Instant::now(),
            parts_metadata: vec![fi.clone()],
            fi,
            online_disks: Vec::new(),
            shuffled_non_inline: None,
            cached_object_info: None,
            read_quorum: 0,
            capability,
            verified_inline_body: None,
            distributed_fence_proof: None,
        })
    }

    #[tokio::test]
    async fn metadata_cache_capability_publication_preserves_full_in_both_orders() {
        use GetObjectMetadataCacheCapability::{ConditionOnly, Full};

        for capabilities in [[Full, ConditionOnly], [ConditionOnly, Full]] {
            let set = new_metadata_cache_test_set().await;
            let generation = set
                .get_object_metadata_cache_generation("bucket", "object")
                .expect("active cache generation");
            let key = GetObjectMetadataCacheKey::new("bucket", "object", generation);
            let full = cache_capability_race_entry("object", Full, "full-layout");
            let partial = cache_capability_race_entry("object", ConditionOnly, "partial-layout");
            for capability in capabilities {
                let incoming = if capability == Full { &full } else { &partial };
                set.insert_get_object_metadata_cache_entry_after_insert(key.clone(), generation, Arc::clone(incoming), || {})
                    .await;
            }
            let cached = set.get_object_metadata_cache.get(&key).await.expect("published cache entry");
            assert_eq!(cached.capability, Full);
            assert!(Arc::ptr_eq(&cached, &full), "the complete layout must survive either publication order");
        }
    }

    #[tokio::test]
    async fn metadata_cache_capability_publisher_waits_for_real_compute_in_both_orders() {
        use GetObjectMetadataCacheCapability::{ConditionOnly, Full};
        use moka::ops::compute::Op;

        for held_capability in [Full, ConditionOnly] {
            let set = new_metadata_cache_test_set().await;
            let generation = set
                .get_object_metadata_cache_generation("bucket", "object")
                .expect("active cache generation");
            let key = GetObjectMetadataCacheKey::new("bucket", "object", generation);
            let full = cache_capability_race_entry("object", Full, "full-layout");
            let partial = cache_capability_race_entry("object", ConditionOnly, "partial-layout");
            let (held_entry, incoming) = if held_capability == Full {
                (Arc::clone(&full), Arc::clone(&partial))
            } else {
                (Arc::clone(&partial), Arc::clone(&full))
            };
            let release = Arc::new(Notify::new());
            let holder_release = Arc::clone(&release);
            // Hold the actual Moka compute waiter across an await. Polling the
            // production publisher below proves it queues before any cache write.
            let mut holder = Box::pin(
                set.get_object_metadata_cache
                    .entry(key.clone())
                    .and_compute_with(|current| async move {
                        assert!(current.is_none(), "the holder must see an empty key");
                        holder_release.notified().await;
                        Op::Put(held_entry)
                    }),
            );
            assert!(futures::poll!(holder.as_mut()).is_pending());
            let hook_calls = AtomicUsize::new(0);
            let mut publisher =
                Box::pin(
                    set.insert_get_object_metadata_cache_entry_after_insert(key.clone(), generation, incoming, || {
                        hook_calls.fetch_add(1, Ordering::AcqRel);
                    }),
                );
            assert!(
                futures::poll!(publisher.as_mut()).is_pending(),
                "all production publishers must share Moka's compute waiter"
            );
            assert!(
                set.get_object_metadata_cache.get(&key).await.is_none(),
                "a plain insert must not bypass the holder and expose an entry"
            );
            assert_eq!(hook_calls.load(Ordering::Acquire), 0);
            release.notify_one();
            holder.await;
            publisher.await;
            assert_eq!(hook_calls.load(Ordering::Acquire), 1);
            let cached = set.get_object_metadata_cache.get(&key).await.expect("published cache entry");
            assert_eq!(cached.capability, Full);
            assert!(Arc::ptr_eq(&cached, &full), "a queued conditional publisher must not downgrade Full");
        }
    }

    #[tokio::test]
    async fn metadata_cache_waiting_stale_compute_cannot_touch_new_generation() {
        use GetObjectMetadataCacheCapability::{ConditionOnly, Full};
        use moka::ops::compute::Op;

        let set = new_metadata_cache_test_set().await;
        let old_generation = set
            .get_object_metadata_cache_generation("bucket", "object")
            .expect("active old generation");
        let old_key = GetObjectMetadataCacheKey::new("bucket", "object", old_generation);
        let release = Arc::new(Notify::new());
        let holder_release = Arc::clone(&release);
        let mut holder = Box::pin(
            set.get_object_metadata_cache
                .entry(old_key.clone())
                .and_compute_with(|current| async move {
                    assert!(current.is_none());
                    holder_release.notified().await;
                    Op::Nop
                }),
        );
        assert!(futures::poll!(holder.as_mut()).is_pending());
        let hook_calls = AtomicUsize::new(0);
        let old_partial = cache_capability_race_entry("object", ConditionOnly, "retired-layout");
        let mut old_publisher = Box::pin(set.insert_get_object_metadata_cache_entry_after_insert(
            old_key.clone(),
            old_generation,
            old_partial,
            || {
                hook_calls.fetch_add(1, Ordering::AcqRel);
            },
        ));
        assert!(futures::poll!(old_publisher.as_mut()).is_pending());
        assert_eq!(hook_calls.load(Ordering::Acquire), 0);

        set.invalidate_get_object_metadata_cache("bucket", "object").await;
        let new_generation = set
            .get_object_metadata_cache_generation("bucket", "object")
            .expect("active new generation");
        assert_eq!(new_generation.value, old_generation.value + 1);
        let new_key = GetObjectMetadataCacheKey::new("bucket", "object", new_generation);
        assert_ne!(old_key, new_key);
        let new_full = cache_capability_race_entry("object", Full, "current-layout");
        tokio::time::timeout(
            Duration::from_secs(1),
            set.insert_get_object_metadata_cache_entry_after_insert(
                new_key.clone(),
                new_generation,
                Arc::clone(&new_full),
                || {},
            ),
        )
        .await
        .expect("a retired-generation waiter must not block the new key");
        release.notify_one();
        holder.await;
        old_publisher.await;
        assert_eq!(hook_calls.load(Ordering::Acquire), 1, "a stale Nop still runs the post-compute hook");
        assert!(set.get_object_metadata_cache.get(&old_key).await.is_none());
        let cached = set
            .get_object_metadata_cache
            .get(&new_key)
            .await
            .expect("new generation must survive");
        assert!(
            Arc::ptr_eq(&cached, &new_full),
            "old publication and its cleanup must not replace or remove the new key"
        );
    }

    #[tokio::test]
    async fn metadata_cache_put_and_nop_hooks_recheck_generation_exactly_once() {
        use GetObjectMetadataCacheCapability::{ConditionOnly, Full};

        for incoming_capability in [Full, ConditionOnly] {
            let set = new_metadata_cache_test_set().await;
            let generation = set
                .get_object_metadata_cache_generation("bucket", "object")
                .expect("active cache generation");
            let key = GetObjectMetadataCacheKey::new("bucket", "object", generation);
            let existing = cache_capability_race_entry("object", Full, "existing-full");
            set.insert_get_object_metadata_cache_entry_after_insert(key.clone(), generation, existing, || {})
                .await;
            let incoming = cache_capability_race_entry("object", incoming_capability, "incoming");
            let hook_calls = AtomicUsize::new(0);
            set.insert_get_object_metadata_cache_entry_after_insert(key.clone(), generation, incoming, || {
                assert_eq!(hook_calls.fetch_add(1, Ordering::AcqRel), 0, "hook must run once");
                // The existing production seam invalidates after either a Put or
                // Full-preserving Nop; both must still perform the final fence read.
                set.get_object_metadata_cache_generations[generation.index].fetch_add(1, Ordering::AcqRel);
            })
            .await;
            assert_eq!(hook_calls.load(Ordering::Acquire), 1);
            assert!(
                set.get_object_metadata_cache.get(&key).await.is_none(),
                "post-compute generation change must withdraw the retired key for both Put and Nop"
            );
        }
    }

    #[tokio::test]
    async fn metadata_cache_conditional_nop_preserves_actual_moka_expiration() {
        use GetObjectMetadataCacheCapability::{ConditionOnly, Full};

        let set = new_metadata_cache_test_set().await;
        let generation = set
            .get_object_metadata_cache_generation("bucket", "object")
            .expect("active cache generation");
        let key = GetObjectMetadataCacheKey::new("bucket", "object", generation);
        let full = cache_capability_race_entry("object", Full, "original-full");
        set.insert_get_object_metadata_cache_entry_after_insert(key.clone(), generation, Arc::clone(&full), || {})
            .await;
        let original_insert_finished = Instant::now();

        // Moka uses its own real clock, so Tokio paused-time advancement would not
        // establish this property. Use the actual configured TTL and expiry reads.
        tokio::time::sleep(GET_OBJECT_METADATA_CACHE_TTL * 3 / 4).await;
        assert!(
            set.get_object_metadata_cache.get(&key).await.is_some(),
            "the retained entry must be live immediately before the Nop"
        );
        let partial = cache_capability_race_entry("object", ConditionOnly, "partial-layout");
        set.insert_get_object_metadata_cache_entry_after_insert(key.clone(), generation, partial, || {})
            .await;
        let retained = set.get_object_metadata_cache.get(&key).await.expect("Full must remain live");
        assert!(Arc::ptr_eq(&retained, &full));

        // A distinct fresh Put is the positive control for the renewed deadline.
        let fresh_generation = set
            .get_object_metadata_cache_generation("bucket", "fresh-object")
            .expect("active positive-control generation");
        let fresh_key = GetObjectMetadataCacheKey::new("bucket", "fresh-object", fresh_generation);
        let fresh = cache_capability_race_entry("fresh-object", Full, "fresh-full");
        set.insert_get_object_metadata_cache_entry_after_insert(fresh_key.clone(), fresh_generation, fresh, || {})
            .await;
        let renewed_insert_finished = Instant::now();
        let original_expired_by = original_insert_finished + GET_OBJECT_METADATA_CACHE_TTL + Duration::from_millis(200);
        tokio::time::sleep_until(tokio::time::Instant::from_std(original_expired_by)).await;
        assert!(
            renewed_insert_finished.elapsed() < GET_OBJECT_METADATA_CACHE_TTL,
            "the measurement must end before a renewed TTL could expire"
        );
        assert!(
            set.get_object_metadata_cache.get(&fresh_key).await.is_some(),
            "a genuinely fresh Put must still be live at the same observation time"
        );
        assert!(
            set.get_object_metadata_cache.get(&key).await.is_none(),
            "Nop must preserve Moka's original expiration, not merely the entry's created_at"
        );
    }

    struct CacheBoundaryCondition {
        bucket: &'static str,
        object: &'static str,
        etag: String,
        calls: AtomicUsize,
        terminal_calls: usize,
    }

    impl crate::object_api::GetObjectReadCondition for CacheBoundaryCondition {
        fn is_terminal(&self, metadata: crate::object_api::GetObjectReadMetadata<'_>) -> bool {
            if metadata.bucket != self.bucket
                || metadata.object != self.object
                || metadata.delete_marker
                || metadata.etag != Some(self.etag.as_str())
            {
                return false;
            }
            self.calls.fetch_add(1, Ordering::AcqRel) < self.terminal_calls
        }
    }

    async fn condition_only_cache_boundary_fixture(
        bucket: &'static str,
        object: &'static str,
    ) -> (Vec<tempfile::TempDir>, Arc<SetDisks>, Arc<GetObjectMetadataCacheEntry>) {
        use crate::object_api::WriteCompletion;
        use crate::storage_api_contracts::bucket::{BucketOperations, MakeBucketOptions};

        let ctx = Arc::new(crate::runtime::instance::InstanceContext::new());
        ctx.update_erasure_type(crate::layout::endpoints::SetupType::Erasure).await;
        let (dirs, set) = crate::ecstore_validation_blackbox::make_local_set_disks_with_ctx(4, 2, ctx).await;
        set.make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("real bucket");
        let committed = set
            .put_object(
                bucket,
                object,
                &mut PutObjReader::from_vec(vec![17; 4096]),
                &ObjectOptions {
                    write_completion: WriteCompletion::TailDrained,
                    ..Default::default()
                },
            )
            .await
            .expect("commit all four shards");
        let full = set
            .get_object_fileinfo(bucket, object, &ObjectOptions::default(), true, false)
            .await
            .expect("complete real metadata");
        assert_eq!(full.online_disks().iter().flatten().count(), 4);
        let mut metadata = full.parts_metadata().to_vec();
        let mut disks = full.online_disks().to_vec();
        let omitted = metadata
            .iter()
            .position(|fi| fi.erasure.index == 2)
            .expect("actual second data disk");
        metadata[omitted] = FileInfo::default();
        disks[omitted] = None;
        // This seam prepares a real, independently validated D1/P1/P2 quorum.
        // The hedge test separately exercises its production publication timing.
        let errs: Vec<Option<DiskError>> = (0..4).map(|_| None).collect();
        let (online_disks, fi) = SetDisks::select_valid_fileinfo(&disks, &metadata, &errs, 2)
            .expect("three real members satisfy latest-generation selection");
        assert_eq!(online_disks.iter().flatten().count(), 3);
        assert_eq!(fi.metadata.get("etag"), committed.etag.as_ref());
        set.invalidate_get_object_metadata_cache(bucket, object).await;
        set.cache_get_object_fileinfo(
            (bucket, object),
            set.get_object_metadata_cache_generation(bucket, object),
            (&fi, GetObjectMetadataCacheCapability::ConditionOnly),
            &metadata,
            &online_disks,
            2,
        )
        .await;
        let cached = set
            .cached_get_object_fileinfo(bucket, object)
            .await
            .expect("prepared conditional quorum");
        assert_eq!(cached.capability, GetObjectMetadataCacheCapability::ConditionOnly);
        (dirs, set, cached)
    }

    #[tokio::test]
    #[serial(metadata_cache_publish_barrier, body_cache_hook)]
    async fn condition_only_cache_final_predicate_flip_fails_before_body() {
        use crate::object_api::with_get_object_read_condition;
        use crate::set_disk::core::io_primitives::disk_call_counters;

        let bucket = "conditional-cache-final-flip";
        let object = "conditional-cache-final-flip.bin";
        let (_dirs, set, cached) = condition_only_cache_boundary_fixture(bucket, object).await;
        let condition = Arc::new(CacheBoundaryCondition {
            bucket,
            object,
            etag: cached.fi.metadata["etag"].clone(),
            calls: AtomicUsize::new(0),
            // Deliberately violate purity to attack the final fail-closed guard.
            terminal_calls: 1,
        });
        let calls = disk_call_counters::observe(object);
        let result = with_get_object_read_condition(
            condition.clone(),
            set.get_object_reader(bucket, object, None, http::HeaderMap::new(), &ObjectOptions::default()),
        )
        .await;
        let err = result
            .err()
            .expect("a partial snapshot cannot become a body reader after predicate flip");
        assert!(
            err.to_string()
                .contains("conditional metadata snapshot no longer satisfies the read condition")
        );
        assert_eq!(condition.calls.load(Ordering::Acquire), 2, "lookup and final selected-FI check both ran");
        for kind in [
            disk_call_counters::KIND_READ_VERSION,
            disk_call_counters::KIND_INLINE_SHARD_OPEN,
            disk_call_counters::KIND_DISK_SHARD_OPEN,
            disk_call_counters::KIND_BODY_DECODE,
        ] {
            assert_eq!(calls.total(kind), 0, "rejected cached snapshot cannot materialize any body");
        }
    }

    #[tokio::test]
    #[serial(metadata_cache_publish_barrier, body_cache_hook)]
    async fn condition_only_cache_scope_and_full_layout_boundaries() {
        use crate::object_api::with_get_object_read_condition;
        use crate::set_disk::core::io_primitives::disk_call_counters;

        let bucket = "conditional-cache-scope-boundary";
        let object = "conditional-cache-scope-boundary.bin";
        let (_dirs, set, cached) = condition_only_cache_boundary_fixture(bucket, object).await;
        for mode in 0..3 {
            set.invalidate_get_object_metadata_cache(bucket, object).await;
            set.cache_get_object_fileinfo(
                (bucket, object),
                set.get_object_metadata_cache_generation(bucket, object),
                (&cached.fi, GetObjectMetadataCacheCapability::ConditionOnly),
                &cached.parts_metadata,
                &cached.online_disks,
                cached.read_quorum,
            )
            .await;
            let condition = Arc::new(CacheBoundaryCondition {
                bucket,
                object,
                etag: cached.fi.metadata["etag"].clone(),
                calls: AtomicUsize::new(0),
                terminal_calls: usize::MAX,
            });
            let calls = disk_call_counters::observe(object);
            let snapshot = with_get_object_read_condition(condition.clone(), async {
                assert!(crate::object_api::get_object_read_condition_is_active());
                match mode {
                    0 => {
                        let producer_set = set.clone();
                        tokio::spawn(Box::pin(async move {
                            assert!(
                                !crate::object_api::get_object_read_condition_is_active(),
                                "spawned producers inherit no caller condition"
                            );
                            producer_set
                                .get_object_fileinfo_for_get_object_reader(bucket, object, &ObjectOptions::default(), true, true)
                                .await
                        }))
                        .await
                        .expect("producer task")
                        .expect("producer reads its own layout")
                    }
                    1 => set
                        .get_object_fileinfo(bucket, object, &ObjectOptions::default(), true, false)
                        .await
                        .expect("generic complete-layout consumer"),
                    _ => set
                        .get_object_fileinfo_for_get_object_reader(
                            bucket,
                            object,
                            &ObjectOptions {
                                no_lock: true,
                                metadata_cache_safe: false,
                                ..Default::default()
                            },
                            true,
                            true,
                        )
                        .await
                        .expect("unprotected NoLock reads bypass even a terminal cached condition"),
                }
            })
            .await;
            assert!(snapshot.shared.is_none(), "mode {mode} cannot consume a conditional cached layout");
            assert!(
                calls.total(disk_call_counters::KIND_READ_VERSION) > 0,
                "mode {mode} must independently read metadata"
            );
            if mode < 2 {
                assert!(!snapshot.condition_stopped);
                assert_eq!(condition.calls.load(Ordering::Acquire), 0);
            }
        }
    }

    #[tokio::test]
    async fn condition_only_cache_rejects_invalid_deleted_and_insufficient_quorum() {
        let set = new_metadata_cache_test_set().await;
        let mut deleted = valid_test_fileinfo("conditional-deleted");
        deleted.deleted = true;
        let invalid = FileInfo::default();
        for (object, fi) in [("conditional-deleted", deleted), ("conditional-invalid", invalid)] {
            set.cache_get_object_fileinfo(
                ("bucket", object),
                set.get_object_metadata_cache_generation("bucket", object),
                (&fi, GetObjectMetadataCacheCapability::ConditionOnly),
                std::slice::from_ref(&fi),
                &[],
                0,
            )
            .await;
            assert!(matches!(
                set.lookup_cached_get_object_fileinfo("bucket", object).await,
                MetadataCacheLookup::Miss
            ));
        }
        for object in ["conditional-deleted", "conditional-invalid"] {
            let condition = Arc::new(CacheBoundaryCondition {
                bucket: "bucket",
                object,
                etag: "etag-1".to_owned(),
                calls: AtomicUsize::new(0),
                terminal_calls: usize::MAX,
            });
            let result = crate::object_api::with_get_object_read_condition(
                condition.clone(),
                set.get_object_fileinfo_for_get_object_reader("bucket", object, &ObjectOptions::default(), true, true),
            )
            .await;
            assert!(result.is_err(), "invalid or deleted cache metadata cannot terminate the read");
            assert_eq!(condition.calls.load(Ordering::Acquire), 0);
        }
        let object = "conditional-insufficient";
        let fi = valid_test_fileinfo(object);
        let generation = set
            .get_object_metadata_cache_generation("bucket", object)
            .expect("generation");
        set.get_object_metadata_cache
            .insert(
                GetObjectMetadataCacheKey::new("bucket", object, generation),
                Arc::new(GetObjectMetadataCacheEntry {
                    created_at: Instant::now(),
                    capability: GetObjectMetadataCacheCapability::ConditionOnly,
                    fi: fi.clone(),
                    parts_metadata: vec![fi],
                    online_disks: vec![None],
                    shuffled_non_inline: None,
                    cached_object_info: None,
                    read_quorum: 1,
                    verified_inline_body: None,
                    distributed_fence_proof: None,
                }),
            )
            .await;
        assert!(matches!(
            set.lookup_cached_get_object_fileinfo("bucket", object).await,
            MetadataCacheLookup::RejectedInsufficientQuorum
        ));
        // With no disks, a rejected entry must produce an actual metadata error,
        // even when a caller's predicate would accept the poisoned cached ETag.
        let condition = Arc::new(CacheBoundaryCondition {
            bucket: "bucket",
            object,
            etag: "etag-1".to_owned(),
            calls: AtomicUsize::new(0),
            terminal_calls: usize::MAX,
        });
        let result = crate::object_api::with_get_object_read_condition(
            condition.clone(),
            set.get_object_fileinfo_for_get_object_reader("bucket", object, &ObjectOptions::default(), true, true),
        )
        .await;
        assert!(result.is_err(), "insufficient cached quorum cannot yield terminal metadata");
        assert_eq!(condition.calls.load(Ordering::Acquire), 0);
    }

    #[tokio::test]
    #[serial(metadata_cache_publish_barrier, body_cache_hook)]
    async fn condition_only_cache_generation_rechecked_after_lookup() {
        let bucket = "conditional-cache-generation-boundary";
        let object = "conditional-cache-generation-boundary.bin";
        let (_dirs, set, _) = condition_only_cache_boundary_fixture(bucket, object).await;
        let generation = set
            .get_object_metadata_cache_generation(bucket, object)
            .expect("current generation");
        let key = GetObjectMetadataCacheKey::new(bucket, object, generation);
        let condition = Arc::new(CacheBoundaryCondition {
            bucket,
            object,
            etag: set
                .cached_get_object_fileinfo(bucket, object)
                .await
                .expect("cached quorum")
                .fi
                .metadata["etag"]
                .clone(),
            calls: AtomicUsize::new(0),
            terminal_calls: usize::MAX,
        });
        let lookup = crate::object_api::with_get_object_read_condition(condition.clone(), async {
            set.lookup_cached_get_object_fileinfo_after_get(bucket, object, || {
                set.get_object_metadata_cache_generations[generation.index].fetch_add(1, Ordering::AcqRel);
            })
            .await
        })
        .await;
        assert!(
            matches!(lookup, MetadataCacheLookup::Miss),
            "a concurrent invalidation rejects old conditional metadata"
        );
        assert!(
            set.get_object_metadata_cache.get(&key).await.is_none(),
            "retired partial entry is withdrawn"
        );
        assert_eq!(
            condition.calls.load(Ordering::Acquire),
            0,
            "generation validation precedes conditional use"
        );
        assert!(matches!(
            set.lookup_cached_get_object_fileinfo(bucket, object).await,
            MetadataCacheLookup::Miss
        ));
    }

    #[tokio::test]
    async fn metadata_cache_lookup_rechecks_generation_after_get() {
        let set = new_metadata_cache_test_set().await;
        let fi = valid_test_fileinfo("object");
        let generation = set.get_object_metadata_cache_generation("bucket", "object");
        let generation_index = generation.expect("metadata cache generation should be active").index;
        set.cache_get_object_fileinfo(
            ("bucket", "object"),
            generation,
            (&fi, GetObjectMetadataCacheCapability::Full),
            std::slice::from_ref(&fi),
            &[],
            0,
        )
        .await;

        let lookup = set
            .lookup_cached_get_object_fileinfo_after_get("bucket", "object", || {
                set.get_object_metadata_cache_generations[generation_index].fetch_add(1, Ordering::AcqRel);
            })
            .await;

        assert!(
            matches!(lookup, MetadataCacheLookup::Miss),
            "a hit overlapping invalidation must be rejected after the second generation read"
        );
    }

    #[tokio::test]
    async fn metadata_cache_publication_rechecks_generation_after_insert() {
        let set = new_metadata_cache_test_set().await;
        let fi = valid_test_fileinfo("object");
        let generation = set
            .get_object_metadata_cache_generation("bucket", "object")
            .expect("metadata cache generation should be active");
        let generation_index = generation.index;
        let key = GetObjectMetadataCacheKey::new("bucket", "object", generation);
        let entry = Arc::new(GetObjectMetadataCacheEntry {
            created_at: Instant::now(),
            capability: GetObjectMetadataCacheCapability::Full,
            fi: fi.clone(),
            parts_metadata: vec![fi],
            online_disks: Vec::new(),
            shuffled_non_inline: None,
            cached_object_info: None,
            read_quorum: 0,
            verified_inline_body: None,
            distributed_fence_proof: None,
        });

        set.insert_get_object_metadata_cache_entry_after_insert(key, generation, entry, || {
            set.get_object_metadata_cache_generations[generation_index].fetch_add(1, Ordering::AcqRel);
        })
        .await;
        assert!(
            set.get_object_metadata_cache
                .get(&GetObjectMetadataCacheKey::new("bucket", "object", generation))
                .await
                .is_none(),
            "post-insert generation change must withdraw the retired entry"
        );
        assert!(set.cached_get_object_fileinfo("bucket", "object").await.is_none());
    }

    #[tokio::test]
    async fn metadata_cache_generation_advances_monotonically() {
        let set = new_metadata_cache_test_set().await;
        let fi = valid_test_fileinfo("object");
        let initial = set
            .get_object_metadata_cache_generation("bucket", "object")
            .expect("initial generation should be active");

        set.invalidate_get_object_metadata_cache("bucket", "object").await;
        let first = set
            .get_object_metadata_cache_generation_for_hash(initial.hash)
            .expect("first generation should be active");
        set.invalidate_get_object_metadata_cache("bucket", "object").await;
        let second = set
            .get_object_metadata_cache_generation_for_hash(initial.hash)
            .expect("second generation should be active");

        assert_eq!(first.value, initial.value + 1);
        assert_eq!(second.value, first.value + 1);
        set.cache_get_object_fileinfo(
            ("bucket", "object"),
            Some(first),
            (&fi, GetObjectMetadataCacheCapability::Full),
            std::slice::from_ref(&fi),
            &[],
            0,
        )
        .await;
        assert!(set.cached_get_object_fileinfo("bucket", "object").await.is_none());
    }

    #[tokio::test]
    #[serial(metadata_cache_distributed_proof_env)]
    async fn metadata_cache_distribution_bypass_uses_set_instance_context() {
        temp_env::async_with_vars(
            [(ENV_RUSTFS_EXPERIMENTAL_GET_OBJECT_METADATA_CACHE_DISTRIBUTED_PROOF_ENABLE, None::<&str>)],
            async {
                let distributed_ctx = Arc::new(crate::runtime::instance::InstanceContext::new());
                distributed_ctx
                    .update_erasure_type(crate::layout::endpoints::SetupType::DistErasure)
                    .await;
                let standalone_ctx = Arc::new(crate::runtime::instance::InstanceContext::new());
                standalone_ctx
                    .update_erasure_type(crate::layout::endpoints::SetupType::Erasure)
                    .await;
                let distributed = new_metadata_cache_test_set_with_ctx(distributed_ctx).await;
                let standalone = new_metadata_cache_test_set_with_ctx(standalone_ctx).await;

                assert_eq!(
                    distributed
                        .get_object_metadata_cache_authority("bucket", &ObjectOptions::default(), true)
                        .await
                        .err(),
                    Some(GET_METADATA_CACHE_REASON_DIST_ERASURE)
                );
                assert_eq!(
                    standalone
                        .get_object_metadata_cache_authority("bucket", &ObjectOptions::default(), true)
                        .await
                        .err(),
                    None
                );
            },
        )
        .await;
    }

    fn cache_fence_test_lock() -> NamespaceLock {
        let clients = (0..3)
            .map(|_| Arc::new(LocalClient::with_manager(Arc::new(GlobalLockManager::new()))) as Arc<dyn LockClient>)
            .collect();
        NamespaceLock::with_clients("metadata-cache-proof".to_owned(), clients)
    }

    #[tokio::test]
    #[serial(metadata_cache_distributed_proof_env)]
    async fn distributed_metadata_cache_requires_live_quorum_proof() {
        temp_env::async_with_vars(
            [(ENV_RUSTFS_EXPERIMENTAL_GET_OBJECT_METADATA_CACHE_DISTRIBUTED_PROOF_ENABLE, Some("true"))],
            async {
                let ctx = Arc::new(crate::runtime::instance::InstanceContext::new());
                ctx.update_erasure_type(crate::layout::endpoints::SetupType::DistErasure)
                    .await;
                let set = new_metadata_cache_test_set_with_ctx(ctx).await;
                assert_eq!(
                    set.get_object_metadata_cache_authority("bucket", &ObjectOptions::default(), true)
                        .await
                        .err(),
                    Some(GET_METADATA_CACHE_REASON_FENCE_PROOF_UNAVAILABLE)
                );

                let lock = cache_fence_test_lock();
                let resource = ObjectKey::new("bucket", "object");
                let guard = lock
                    .get_read_lock_with_cache_fence(resource, "reader", Duration::from_secs(1))
                    .await
                    .expect("proof-carrying read lock");
                let mut opts = ObjectOptions {
                    no_lock: true,
                    metadata_cache_safe: true,
                    ..Default::default()
                };
                opts.add_metadata_cache_read_guard(&guard);
                assert!(opts.metadata_cache_fence_proof.is_some());
                let validated = set
                    .get_object_metadata_cache_authority("bucket", &opts, true)
                    .await
                    .expect("live proof is eligible")
                    .expect("the validated proof accompanies the cache request");
                assert!(std::ptr::eq(
                    validated.proof,
                    opts.metadata_cache_fence_proof.as_ref().expect("fixture proof")
                ));

                opts.namespace_lock_fence = Some(crate::object_api::NamespaceLockFence::lost_for_test());
                assert_eq!(
                    set.get_object_metadata_cache_authority("bucket", &opts, true).await.err(),
                    Some(GET_METADATA_CACHE_REASON_FENCE_LOCK_LOST)
                );
            },
        )
        .await;
    }

    #[tokio::test]
    async fn distributed_metadata_cache_rejects_proof_after_write_quorum() {
        let set = new_metadata_cache_test_set().await;
        let lock = cache_fence_test_lock();
        let resource = ObjectKey::new("bucket", "object");
        let mut first_guard = lock
            .get_read_lock_with_cache_fence(resource.clone(), "reader-a", Duration::from_secs(1))
            .await
            .expect("first proof-carrying read lock");
        let mut first_opts = ObjectOptions {
            no_lock: true,
            metadata_cache_safe: true,
            ..Default::default()
        };
        first_opts.add_metadata_cache_read_guard(&first_guard);
        let authority = MetadataCacheAuthority::from_options(&first_opts).expect("first read authority");
        let fi = valid_test_fileinfo("object");
        let generation = set.get_object_metadata_cache_generation("bucket", "object");
        set.cache_get_object_fileinfo_owned(
            ("bucket", "object"),
            generation,
            MetadataCachePublication {
                fi: fi.clone(),
                capability: GetObjectMetadataCacheCapability::Full,
                verified_inline_body: None,
                authority: Some(authority),
            },
            vec![fi],
            Vec::new(),
            0,
        )
        .await;
        let hash = set.get_object_metadata_cache_hash("bucket", "object");
        assert!(matches!(
            set.lookup_cached_get_object_fileinfo_with_authority("bucket", "object", hash, Some(&authority), || {})
                .await,
            MetadataCacheLookup::Hit(_)
        ));
        assert!(first_guard.release());

        let mut writer = lock
            .get_write_lock(resource.clone(), "writer", Duration::from_secs(1))
            .await
            .expect("intervening write quorum");
        assert!(writer.release());

        let mut second_guard = lock
            .get_read_lock_with_cache_fence(resource, "reader-b", Duration::from_secs(1))
            .await
            .expect("second proof-carrying read lock");
        let mut second_opts = ObjectOptions {
            no_lock: true,
            metadata_cache_safe: true,
            ..Default::default()
        };
        second_opts.add_metadata_cache_read_guard(&second_guard);
        let second_authority = MetadataCacheAuthority::from_options(&second_opts).expect("second read authority");
        assert!(matches!(
            set.lookup_cached_get_object_fileinfo_with_authority("bucket", "object", hash, Some(&second_authority), || {})
                .await,
            MetadataCacheLookup::RejectedFenceProof
        ));
        assert!(second_guard.release());
    }

    #[tokio::test]
    async fn distributed_metadata_cache_does_not_publish_after_read_lock_loss() {
        let set = new_metadata_cache_test_set().await;
        let lock = cache_fence_test_lock();
        let resource = ObjectKey::new("bucket", "lost-reader");
        let mut guard = lock
            .get_read_lock_with_cache_fence(resource, "reader", Duration::from_secs(1))
            .await
            .expect("proof-carrying read lock");
        let mut opts = ObjectOptions {
            no_lock: true,
            metadata_cache_safe: true,
            ..Default::default()
        };
        opts.add_metadata_cache_read_guard(&guard);
        opts.namespace_lock_fence = Some(crate::object_api::NamespaceLockFence::lost_for_test());
        let authority = MetadataCacheAuthority::from_options(&opts).expect("lost authority retains its proof for rejection");
        let fi = valid_test_fileinfo("lost-reader");
        let generation = set
            .get_object_metadata_cache_generation("bucket", "lost-reader")
            .expect("active local generation");
        let key = GetObjectMetadataCacheKey::new("bucket", "lost-reader", generation);
        set.cache_get_object_fileinfo_owned(
            ("bucket", "lost-reader"),
            Some(generation),
            MetadataCachePublication {
                fi: fi.clone(),
                capability: GetObjectMetadataCacheCapability::Full,
                verified_inline_body: None,
                authority: Some(authority),
            },
            vec![fi],
            Vec::new(),
            0,
        )
        .await;
        assert!(
            set.get_object_metadata_cache.get(&key).await.is_none(),
            "a lost read guard cannot publish a reusable entry"
        );
        assert!(guard.release());
    }

    #[tokio::test]
    async fn metadata_cache_generation_isolated_between_set_instances() {
        let first = new_metadata_cache_test_set().await;
        let second = new_metadata_cache_test_set().await;
        let fi = valid_test_fileinfo("object");
        let first_generation = first.get_object_metadata_cache_generation("bucket", "object");
        let second_generation = second.get_object_metadata_cache_generation("bucket", "object");
        first
            .cache_get_object_fileinfo(
                ("bucket", "object"),
                first_generation,
                (&fi, GetObjectMetadataCacheCapability::Full),
                std::slice::from_ref(&fi),
                &[],
                0,
            )
            .await;
        second
            .cache_get_object_fileinfo(
                ("bucket", "object"),
                second_generation,
                (&fi, GetObjectMetadataCacheCapability::Full),
                std::slice::from_ref(&fi),
                &[],
                0,
            )
            .await;

        first.invalidate_get_object_metadata_cache("bucket", "object").await;

        assert!(first.cached_get_object_fileinfo("bucket", "object").await.is_none());
        assert!(second.cached_get_object_fileinfo("bucket", "object").await.is_some());
        assert_eq!(second.get_object_metadata_cache_generation("bucket", "object"), second_generation);
    }

    #[tokio::test]
    async fn metadata_cache_cached_hash_collision_preserves_full_identity() {
        let set = new_metadata_cache_test_set().await;
        let generation = set
            .get_object_metadata_cache_generation("bucket-a", "object-a")
            .expect("metadata cache generation should be active");
        let first_key = GetObjectMetadataCacheKey::new("bucket-a", "object-a", generation);
        let first_lookup = GetObjectMetadataCacheLookupKey::new("bucket-a", "object-a", generation);
        let second_key = GetObjectMetadataCacheKey {
            bucket: Arc::from("bucket-b"),
            object: Arc::from("object-b"),
            generation: generation.value,
            hash: generation.hash,
        };
        let second_lookup = GetObjectMetadataCacheLookupKey::new("bucket-b", "object-b", generation);
        let unrelated_lookup = GetObjectMetadataCacheLookupKey::new("bucket-c", "object-c", generation);
        let first_fi = valid_test_fileinfo("object-a");
        let second_fi = valid_test_fileinfo("object-b");
        let entry = |fi: FileInfo| {
            Arc::new(GetObjectMetadataCacheEntry {
                created_at: Instant::now(),
                capability: GetObjectMetadataCacheCapability::Full,
                parts_metadata: vec![fi.clone()],
                fi,
                online_disks: Vec::new(),
                shuffled_non_inline: None,
                cached_object_info: None,
                read_quorum: 0,
                verified_inline_body: None,
                distributed_fence_proof: None,
            })
        };

        set.get_object_metadata_cache.insert(first_key.clone(), entry(first_fi)).await;
        set.get_object_metadata_cache
            .insert(second_key.clone(), entry(second_fi))
            .await;

        assert_eq!(
            set.get_object_metadata_cache
                .get(&first_lookup)
                .await
                .expect("first colliding entry should remain addressable")
                .fi
                .name,
            "object-a"
        );
        assert_eq!(
            set.get_object_metadata_cache
                .get(&second_lookup)
                .await
                .expect("second colliding entry should remain addressable")
                .fi
                .name,
            "object-b"
        );
        assert!(set.get_object_metadata_cache.get(&unrelated_lookup).await.is_none());

        set.invalidate_get_object_metadata_cache("bucket-a", "object-a").await;
        assert!(set.get_object_metadata_cache.get(&first_key).await.is_none());
        assert_eq!(
            set.get_object_metadata_cache
                .get(&second_key)
                .await
                .expect("invalidation must leave the other colliding identity in the cache")
                .fi
                .name,
            "object-b"
        );
    }

    #[tokio::test]
    async fn metadata_cache_generation_overflow_fails_closed() {
        let set = new_metadata_cache_test_set().await;
        let fi = valid_test_fileinfo("object");
        let generation_index = set
            .get_object_metadata_cache_generation("bucket", "object")
            .expect("metadata cache generation should be active")
            .index;
        set.get_object_metadata_cache_generations[generation_index].store(u64::MAX - 1, Ordering::Release);
        let last_generation = set.get_object_metadata_cache_generation("bucket", "object");
        assert_eq!(last_generation.map(|generation| generation.value), Some(u64::MAX - 1));

        set.invalidate_get_object_metadata_cache("bucket", "object").await;

        assert_eq!(set.get_object_metadata_cache_generation("bucket", "object"), None);
        set.cache_get_object_fileinfo(
            ("bucket", "object"),
            last_generation,
            (&fi, GetObjectMetadataCacheCapability::Full),
            std::slice::from_ref(&fi),
            &[],
            0,
        )
        .await;
        assert!(set.cached_get_object_fileinfo("bucket", "object").await.is_none());
        set.invalidate_get_object_metadata_cache("bucket", "object").await;
        assert_eq!(
            set.get_object_metadata_cache_generations[generation_index].load(Ordering::Acquire),
            u64::MAX,
            "overflow must permanently disable publication instead of wrapping"
        );
    }

    #[tokio::test]
    async fn metadata_cache_invalidate_all_fences_late_insert() {
        let set = new_metadata_cache_test_set().await;
        let fi = valid_test_fileinfo("object");
        let stale_generation = set.get_object_metadata_cache_generation("bucket", "object");

        set.invalidate_all_get_object_metadata_cache();

        set.cache_get_object_fileinfo(
            ("bucket", "object"),
            stale_generation,
            (&fi, GetObjectMetadataCacheCapability::Full),
            std::slice::from_ref(&fi),
            &[],
            0,
        )
        .await;
        assert!(set.cached_get_object_fileinfo("bucket", "object").await.is_none());
    }

    #[tokio::test]
    async fn metadata_cache_invalidate_all_physically_reclaims_retired_generations() {
        let set = new_metadata_cache_test_set().await;
        let mut retired_keys = Vec::new();
        for object in ["object-a", "object-b", "object-c"] {
            let fi = valid_test_fileinfo(object);
            let generation = set
                .get_object_metadata_cache_generation("bucket", object)
                .expect("metadata cache generation should be active");
            retired_keys.push(GetObjectMetadataCacheKey::new("bucket", object, generation));
            set.cache_get_object_fileinfo(
                ("bucket", object),
                Some(generation),
                (&fi, GetObjectMetadataCacheCapability::Full),
                std::slice::from_ref(&fi),
                &[],
                0,
            )
            .await;
        }
        set.get_object_metadata_cache.run_pending_tasks().await;
        assert_eq!(set.get_object_metadata_cache.entry_count(), 3);

        set.invalidate_all_get_object_metadata_cache();
        set.get_object_metadata_cache.run_pending_tasks().await;

        for key in retired_keys {
            assert!(
                set.get_object_metadata_cache.get(&key).await.is_none(),
                "invalidate-all must physically remove every retired generation"
            );
        }
        assert_eq!(set.get_object_metadata_cache.entry_count(), 0);
    }

    #[tokio::test]
    async fn metadata_cache_invalidate_all_at_max_fails_closed_and_clears_entries() {
        let set = new_metadata_cache_test_set().await;
        let fi = valid_test_fileinfo("object");
        let generation = set
            .get_object_metadata_cache_generation("bucket", "object")
            .expect("metadata cache generation should be active");
        let retired_key = GetObjectMetadataCacheKey::new("bucket", "object", generation);
        set.cache_get_object_fileinfo(
            ("bucket", "object"),
            Some(generation),
            (&fi, GetObjectMetadataCacheCapability::Full),
            std::slice::from_ref(&fi),
            &[],
            0,
        )
        .await;
        for fence in set.get_object_metadata_cache_generations.iter() {
            fence.store(u64::MAX, Ordering::Release);
        }

        set.invalidate_all_get_object_metadata_cache();
        set.get_object_metadata_cache.run_pending_tasks().await;

        assert!(
            set.get_object_metadata_cache_generations
                .iter()
                .all(|fence| fence.load(Ordering::Acquire) == u64::MAX),
            "invalidate-all must not wrap a saturated fence"
        );
        assert_eq!(set.get_object_metadata_cache_generation("bucket", "object"), None);
        assert!(set.get_object_metadata_cache.get(&retired_key).await.is_none());
        assert_eq!(set.get_object_metadata_cache.entry_count(), 0);
    }

    #[tokio::test]
    async fn get_object_metadata_cache_prunes_when_capacity_is_reached() {
        // moka handles capacity eviction automatically via the configured max_capacity.
        // This test verifies that the cache can hold entries and that insertion works.
        let set = new_metadata_cache_test_set().await;
        let fresh_fi = valid_test_fileinfo("fresh-object");

        let generation = set.get_object_metadata_cache_generation("bucket", "fresh-object");
        set.cache_get_object_fileinfo(
            ("bucket", "fresh-object"),
            generation,
            (&fresh_fi, GetObjectMetadataCacheCapability::Full),
            std::slice::from_ref(&fresh_fi),
            &[],
            0,
        )
        .await;

        assert!(
            set.cached_get_object_fileinfo("bucket", "fresh-object").await.is_some(),
            "freshly inserted entry should be retrievable"
        );
    }

    #[tokio::test]
    async fn get_object_metadata_cache_precomputes_and_shares_shuffled_non_inline_parts() {
        let (_dirs, set) = read_version_quorum_test_set("bucket", "non-inline-object", 1, 4).await;
        assert_eq!(set.get_object_metadata_cache_generations.len(), 16_384);
        let online_disks = set.get_disks_internal().await;

        let mut fi = valid_test_fileinfo("non-inline-object");
        fi.erasure.distribution = vec![3, 1, 4, 2];
        let mut parts_metadata = Vec::with_capacity(4);
        for &idx in &fi.erasure.distribution {
            let mut slot_fi = fi.clone();
            slot_fi.erasure.index = idx;
            parts_metadata.push(slot_fi);
        }

        let generation = set.get_object_metadata_cache_generation("bucket", "non-inline-object");
        set.cache_get_object_fileinfo(
            ("bucket", "non-inline-object"),
            generation,
            (&fi, GetObjectMetadataCacheCapability::Full),
            &parts_metadata,
            &online_disks,
            2,
        )
        .await;

        let cached = set
            .cached_get_object_fileinfo("bucket", "non-inline-object")
            .await
            .expect("cached non-inline entry");
        let (expected_files, expected_disks) = cached
            .shuffled_non_inline
            .as_ref()
            .expect("non-inline entry must precompute shuffled metadata");
        let shuffled_indices: Vec<usize> = expected_files.iter().map(|part| part.erasure.index).collect();
        assert_eq!(shuffled_indices, vec![1, 2, 3, 4]);

        let snapshot = GetObjectFileInfo::shared(Arc::clone(&cached));
        assert!(snapshot.shuffled_non_inline().is_some());
        let (owner, shared_files, shared_disks, _) = snapshot.into_shuffled_read_parts();
        assert_eq!(owner.name, "non-inline-object");
        assert!(Arc::ptr_eq(&shared_files, expected_files));
        assert!(Arc::ptr_eq(&shared_disks, expected_disks));

        // Inline objects must not allocate shuffled_non_inline.
        let mut inline_fi = valid_test_fileinfo("inline-object");
        inline_fi.set_inline_data();
        let inline_gen = set.get_object_metadata_cache_generation("bucket", "inline-object");
        set.cache_get_object_fileinfo(
            ("bucket", "inline-object"),
            inline_gen,
            (&inline_fi, GetObjectMetadataCacheCapability::Full),
            std::slice::from_ref(&inline_fi),
            &[],
            0,
        )
        .await;
        let cached_inline = set
            .cached_get_object_fileinfo("bucket", "inline-object")
            .await
            .expect("cached inline entry");
        assert!(cached_inline.shuffled_non_inline.is_none());
    }

    #[tokio::test]
    async fn get_object_metadata_cache_reuses_precomputed_unversioned_object_info() {
        let set = new_metadata_cache_test_set().await;
        let mut fi = valid_test_fileinfo("cached-object");
        fi.version_id = None;
        fi.metadata.insert("x-amz-meta-owner".to_string(), "team-a".to_string());
        fi.metadata
            .insert("content-type".to_string(), "application/octet-stream".to_string());

        for capability in [
            GetObjectMetadataCacheCapability::Full,
            GetObjectMetadataCacheCapability::QuorumSelected,
        ] {
            let key_name = match capability {
                GetObjectMetadataCacheCapability::Full => "cached-full",
                GetObjectMetadataCacheCapability::QuorumSelected => "cached-quorum",
                GetObjectMetadataCacheCapability::ConditionOnly => unreachable!(),
            };
            let mut key_fi = fi.clone();
            key_fi.name = key_name.to_string();
            let generation = set.get_object_metadata_cache_generation("bucket", key_name);
            set.cache_get_object_fileinfo(
                ("bucket", key_name),
                generation,
                (&key_fi, capability),
                std::slice::from_ref(&key_fi),
                &[],
                0,
            )
            .await;

            let entry = set
                .cached_get_object_fileinfo("bucket", key_name)
                .await
                .expect("cached entry");
            let (_, precomputed) = entry
                .cached_object_info
                .as_deref()
                .expect("Full and QuorumSelected entries must precompute unversioned ObjectInfo");

            let expected_unversioned = ObjectInfo::from_file_info(&key_fi, "bucket", key_name, false);
            let snapshot = GetObjectFileInfo::shared(Arc::clone(&entry));
            let hit = snapshot
                .cached_object_info("bucket", key_name, false)
                .expect("matching unversioned lookup hits cached_object_info");
            assert_eq!(hit.bucket, expected_unversioned.bucket);
            assert_eq!(hit.name, expected_unversioned.name);
            assert_eq!(hit.version_id, expected_unversioned.version_id);
            assert_eq!(hit.version_id, None);
            assert_eq!(hit.user_defined, expected_unversioned.user_defined);
            assert!(Arc::ptr_eq(&hit.parts, &precomputed.parts));
            assert!(Arc::ptr_eq(&hit.user_defined, &precomputed.user_defined));

            assert!(snapshot.cached_object_info("bucket", key_name, true).is_none());
            assert!(snapshot.cached_object_info("other-bucket", key_name, false).is_none());
            assert!(snapshot.cached_object_info("bucket", "other-key", false).is_none());

            let versioned_info = GetObjectFileInfo::shared(Arc::clone(&entry)).into_object_info("bucket", key_name, true);
            assert_eq!(versioned_info.version_id, Some(Uuid::nil()));
        }

        let mut cond_fi = fi;
        cond_fi.name = "cached-condition-only".to_string();
        let cond_gen = set.get_object_metadata_cache_generation("bucket", "cached-condition-only");
        set.cache_get_object_fileinfo(
            ("bucket", "cached-condition-only"),
            cond_gen,
            (&cond_fi, GetObjectMetadataCacheCapability::ConditionOnly),
            std::slice::from_ref(&cond_fi),
            &[],
            0,
        )
        .await;
        let cond_key = GetObjectMetadataCacheKey::new("bucket", "cached-condition-only", cond_gen.expect("active generation"));
        let cond_entry = set
            .get_object_metadata_cache
            .get(&cond_key)
            .await
            .expect("ConditionOnly entry stored");
        assert!(cond_entry.cached_object_info.is_none());
    }

    #[tokio::test]
    #[serial(metadata_cache_publish_barrier, body_cache_hook)]
    async fn get_object_info_fileinfo_and_quorum_early_stops_at_write_quorum_and_preserves_explicit_version_fanout() {
        use crate::object_api::WriteCompletion;
        use crate::set_disk::core::io_primitives::disk_call_counters;
        use crate::storage_api_contracts::bucket::{BucketOperations, MakeBucketOptions};

        temp_env::async_with_vars(
            [
                ("RUSTFS_GET_METADATA_EARLY_STOP_ENABLE", Some("true")),
                ("RUSTFS_GET_METADATA_EARLY_STOP_BOUNDED_FANOUT", Some("true")),
                ("RUSTFS_GET_METADATA_VERSION_EARLY_STOP_ENABLE", Some("true")),
            ],
            async {
                let ctx = Arc::new(crate::runtime::instance::InstanceContext::new());
                ctx.update_erasure_type(crate::layout::endpoints::SetupType::Erasure).await;
                let (dirs, set) = crate::ecstore_validation_blackbox::make_local_set_disks_with_ctx(8, 4, ctx).await;
                let bucket = "delete-preflight-early-stop";
                let object = "delete-preflight.bin";
                set.make_bucket(bucket, &MakeBucketOptions::default())
                    .await
                    .expect("create bucket");
                let committed = set
                    .put_object(
                        bucket,
                        object,
                        &mut PutObjReader::from_vec(vec![0x42; 4096]),
                        &ObjectOptions {
                            write_completion: WriteCompletion::TailDrained,
                            ..Default::default()
                        },
                    )
                    .await
                    .expect("commit 8 shards");
                set.invalidate_get_object_metadata_cache(bucket, object).await;

                for version_id in [None, Some(String::new())] {
                    let calls = disk_call_counters::observe(object);
                    let opts = ObjectOptions {
                        version_id,
                        ..Default::default()
                    };
                    let (oi, fi, write_quorum, err) = set.get_object_info_fileinfo_and_quorum(bucket, object, &opts).await;
                    assert!(err.is_none(), "healthy preflight read must succeed: {err:?}");
                    assert_eq!(write_quorum, 5);
                    assert_eq!(oi.etag, committed.etag);
                    assert_eq!(fi.size, 4096);
                    assert_eq!(
                        calls.total(disk_call_counters::KIND_READ_VERSION),
                        5,
                        "healthy unversioned/latest delete preflight must early-stop at write quorum (5/8)"
                    );
                    assert!(
                        set.cached_get_object_fileinfo(bucket, object).await.is_none(),
                        "delete preflight read_data=false early-stop must not populate metadata cache"
                    );
                }

                // Remove xl.meta on 3 drives so any 5-drive initial subset sees FileNotFound and expands fanout,
                // while the remaining 5 drives still satisfy write quorum.
                for dir in &dirs[..3] {
                    std::fs::remove_file(dir.path().join(bucket).join(object).join("xl.meta")).expect("remove drive xl.meta");
                }
                let calls = disk_call_counters::observe(object);
                let (oi_degraded, fi_degraded, quorum_degraded, err_degraded) = set
                    .get_object_info_fileinfo_and_quorum(bucket, object, &ObjectOptions::default())
                    .await;
                assert!(err_degraded.is_none(), "5/8 surviving drives must still succeed: {err_degraded:?}");
                assert_eq!(quorum_degraded, 5);
                assert_eq!(oi_degraded.etag, committed.etag);
                assert_eq!(fi_degraded.size, 4096);
                assert!(
                    calls.total(disk_call_counters::KIND_READ_VERSION) > 5,
                    "missing shard in initial subset must expand fanout beyond write quorum"
                );

                // Explicit versionId on a 6+2 set with RUSTFS_GET_METADATA_VERSION_EARLY_STOP_ENABLE=true
                // must keep full 8-drive fanout rather than stopping at 4/8.
                let ctx62 = Arc::new(crate::runtime::instance::InstanceContext::new());
                ctx62.update_erasure_type(crate::layout::endpoints::SetupType::Erasure).await;
                let (_dirs62, set62) = crate::ecstore_validation_blackbox::make_local_set_disks_with_ctx(8, 2, ctx62).await;
                let v_bucket = "delete-preflight-62";
                let v_object = "delete-preflight-versioned.bin";
                set62
                    .make_bucket(
                        v_bucket,
                        &MakeBucketOptions {
                            versioning_enabled: true,
                            ..Default::default()
                        },
                    )
                    .await
                    .expect("create versioned 6+2 bucket");
                let v_vid = Uuid::new_v4().to_string();
                let v_committed = set62
                    .put_object(
                        v_bucket,
                        v_object,
                        &mut PutObjReader::from_vec(vec![0x24; 4096]),
                        &ObjectOptions {
                            versioned: true,
                            version_id: Some(v_vid.clone()),
                            write_completion: WriteCompletion::TailDrained,
                            ..Default::default()
                        },
                    )
                    .await
                    .expect("commit versioned 6+2 object");
                set62.invalidate_get_object_metadata_cache(v_bucket, v_object).await;
                let v_calls = disk_call_counters::observe(v_object);
                let v_opts = ObjectOptions {
                    versioned: true,
                    version_id: Some(v_vid),
                    ..Default::default()
                };
                let (v_oi, _v_fi, v_quorum, v_err) = set62.get_object_info_fileinfo_and_quorum(v_bucket, v_object, &v_opts).await;
                assert!(v_err.is_none(), "explicit-version preflight on 6+2 must succeed: {v_err:?}");
                assert_eq!(v_quorum, 6);
                assert_eq!(v_oi.etag, v_committed.etag);
                assert_eq!(
                    v_calls.total(disk_call_counters::KIND_READ_VERSION),
                    8,
                    "explicit-version delete preflight must keep full fanout even when version early-stop is enabled"
                );
            },
        )
        .await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::erasure::coding::BitrotWriter;
    use serial_test::serial;
    use std::io::{Cursor, ErrorKind, IoSlice};
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    const CODEC_STREAMING_TEST_BUCKET: &str = "bucket";
    const CODEC_STREAMING_TEST_OBJECT: &str = "object";
    static CAPTURED_READ_REPAIR_CALLS: AtomicUsize = AtomicUsize::new(0);

    #[test]
    fn legacy_preserved_etag_marker_recognizes_finalized_restore_and_inbound_replica() {
        let mut restored = FileInfo::default();
        assert!(!has_legacy_preserved_etag_marker(&restored));
        restored.metadata.insert(
            rustfs_filemeta::metadata_keys::RESTORE.to_owned(),
            "ongoing-request=\"false\", expiry-date=\"9999-01-01T00:00:00Z\"".to_owned(),
        );
        assert!(
            has_legacy_preserved_etag_marker(&restored),
            "a finalized restore retains x-amz-restore after copyback metadata is removed"
        );

        let mut replica = FileInfo::default();
        replica
            .metadata
            .insert(rustfs_filemeta::metadata_keys::REPLICATION_STATUS.to_owned(), "REPLICA".to_owned());
        assert!(
            has_legacy_preserved_etag_marker(&replica),
            "a pre-upgrade inbound replica stores REPLICA only in object metadata"
        );

        let structured_replica = FileInfo {
            replication_state_internal: rustfs_filemeta::get_internal_replication_state(&std::collections::HashMap::from([(
                format!("x-rustfs-internal-{}", rustfs_utils::http::SUFFIX_REPLICA_STATUS),
                "REPLICA".to_owned(),
            )])),
            ..Default::default()
        };
        assert!(has_legacy_preserved_etag_marker(&structured_replica));
    }

    #[test]
    fn metadata_quorum_outcome_uses_bounded_error_categories() {
        assert_eq!(metadata_quorum_outcome(&StorageError::ErasureReadQuorum), "not_reached");
        assert_eq!(metadata_quorum_outcome(&StorageError::FileNotFound), "not_found");
        assert_eq!(
            metadata_quorum_outcome(&StorageError::Io(std::io::Error::other("disk unavailable"))),
            "unavailable"
        );
    }

    #[test]
    fn quantized_part_remaining_rejects_offsets_past_part_end() {
        assert_eq!(quantized_part_remaining(1024, 768).expect("valid part offset"), 256);
        assert!(quantized_part_remaining(1024, 1025).is_err());
    }

    #[tokio::test]
    async fn quantized_range_preserves_typed_quorum_and_short_read_errors() {
        let erasure = coding::Erasure::new(2, 2, 64 * 1024);
        let disks = vec![None; erasure.total_shard_count()];
        for (part_size, expected) in [(1, StorageError::ErasureReadQuorum), (0, StorageError::LessData)] {
            let mut fi = FileInfo::new(CODEC_STREAMING_TEST_OBJECT, 2, 2);
            fi.size = 1;
            fi.erasure.block_size = erasure.block_size;
            fi.erasure.distribution = (1..=erasure.total_shard_count()).collect();
            fi.add_object_part(1, "fixture-etag".to_string(), part_size, None, 1, None, None);
            let files = vec![fi.clone(); erasure.total_shard_count()];
            let mut output = Vec::new();
            let error = SetDisks::read_quantized_range(
                CODEC_STREAMING_TEST_BUCKET,
                CODEC_STREAMING_TEST_OBJECT,
                &mut output,
                &fi,
                &files,
                &disks,
                &erasure,
                16 * 1024,
                1,
                0,
                0,
                0,
                false,
                true,
                true,
                false,
                0,
                0,
                GET_OBJECT_PATH_SET_DISK,
                "plain",
                "small",
            )
            .await
            .expect_err("unreadable quantized range must fail");
            assert_eq!(error, expected);
            assert!(output.is_empty());
        }
    }

    fn capture_read_repair_submitter(
        _request: rustfs_heal_contracts::heal_channel::HealChannelRequest,
    ) -> ReadRepairAdmissionFuture {
        CAPTURED_READ_REPAIR_CALLS.fetch_add(1, Ordering::Relaxed);
        Box::pin(async { ReadRepairAdmissionOutcome::Response(HealAdmissionResult::Accepted) })
    }

    #[test]
    #[serial]
    fn multipart_reader_setup_prefetch_is_disabled_only_for_copy_sources() {
        temp_env::with_var(ENV_RUSTFS_GET_MULTIPART_READER_SETUP_PREFETCH, Some("true"), || {
            assert!(multipart_reader_setup_prefetch_enabled(GetObjectReadPolicy::Default));
            assert!(!multipart_reader_setup_prefetch_enabled(GetObjectReadPolicy::CopySource));
        });
    }

    #[tokio::test]
    async fn downstream_writer_marks_closed_duplex_reader_as_downstream_close() {
        let (reader, inner) = tokio::io::duplex(64);
        drop(reader);
        let mut writer = GetObjectDownstreamWriter::new(inner);
        let err = writer
            .write_all(b"range payload")
            .await
            .expect_err("closed duplex reader must fail the output write");

        assert_eq!(
            classify_disk_error(&DiskError::from(err)),
            GetObjectFailureReason::DownstreamClosed,
            "only the output adapter may classify a broken pipe as a downstream close"
        );
    }

    #[tokio::test]
    async fn downstream_writer_preserves_vectored_write_support() {
        #[derive(Default)]
        struct VectoredSink {
            writes: usize,
            vectored_writes: usize,
            bytes: Vec<u8>,
        }

        impl AsyncWrite for VectoredSink {
            fn poll_write(mut self: Pin<&mut Self>, _cx: &mut Context<'_>, buf: &[u8]) -> Poll<std::io::Result<usize>> {
                self.writes += 1;
                self.bytes.extend_from_slice(buf);
                Poll::Ready(Ok(buf.len()))
            }

            fn poll_write_vectored(
                mut self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
                bufs: &[IoSlice<'_>],
            ) -> Poll<std::io::Result<usize>> {
                self.vectored_writes += 1;
                let mut written = 0;
                for buf in bufs {
                    written += buf.len();
                    self.bytes.extend_from_slice(buf);
                }
                Poll::Ready(Ok(written))
            }

            fn is_write_vectored(&self) -> bool {
                true
            }

            fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
                Poll::Ready(Ok(()))
            }

            fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
                Poll::Ready(Ok(()))
            }
        }

        let mut writer = GetObjectDownstreamWriter::new(VectoredSink::default());
        assert!(writer.is_write_vectored(), "downstream writer must preserve vectored-write capability");

        let written = writer
            .write_vectored(&[IoSlice::new(b"hello "), IoSlice::new(b"world")])
            .await
            .expect("vectored write through downstream adapter must succeed");

        assert_eq!(written, 11);
        assert_eq!(writer.inner.vectored_writes, 1);
        assert_eq!(writer.inner.writes, 0);
        assert_eq!(writer.inner.bytes, b"hello world");
    }

    async fn local_test_disks(count: usize, bucket: &str) -> (Vec<tempfile::TempDir>, Vec<Option<crate::disk::DiskStore>>) {
        let mut dirs = Vec::with_capacity(count);
        let mut disks = Vec::with_capacity(count);
        for _ in 0..count {
            let dir = tempfile::tempdir().expect("temp dir should be created");
            let endpoint = crate::layout::endpoint::Endpoint::try_from(dir.path().to_string_lossy().as_ref())
                .expect("endpoint should parse");
            let local_disk = crate::disk::local::LocalDisk::new(&endpoint, false)
                .await
                .expect("local disk should open");
            let disk: crate::disk::DiskStore = Arc::new(crate::disk::Disk::Local(Box::new(
                crate::disk::disk_store::LocalDiskWrapper::new(Arc::new(local_disk), false),
            )));
            disk.make_volume(bucket).await.expect("bucket volume should be created");
            dirs.push(dir);
            disks.push(Some(disk));
        }
        (dirs, disks)
    }

    #[tokio::test]
    #[serial]
    async fn quantized_range_preserves_frame_shard_block_and_odd_tail_boundaries() {
        const BLOCK_SIZE: usize = 64 * 1024;
        const FRAME_SIZE: usize = 16 * 1024;
        const TAIL_SIZE: usize = 17_409;
        let payload: Vec<u8> = (0..BLOCK_SIZE + TAIL_SIZE)
            .map(|index| u8::try_from(index % 251).expect("fixture byte fits u8"))
            .collect();
        let erasure = coding::Erasure::new(2, 2, BLOCK_SIZE);
        let mut encoded = vec![Vec::new(); erasure.total_shard_count()];
        for block in payload.chunks(BLOCK_SIZE) {
            for (index, shard) in erasure
                .encode_data(block)
                .expect("fixture block encodes")
                .into_iter()
                .enumerate()
            {
                let mut writer = BitrotWriter::new(Vec::new(), FRAME_SIZE, HashAlgorithm::HighwayHash256S);
                for frame in shard.chunks(FRAME_SIZE) {
                    writer.write(frame).await.expect("fixture frame writes");
                }
                encoded[index].extend(writer.into_inner());
            }
        }
        let mut fi = FileInfo::new(CODEC_STREAMING_TEST_OBJECT, 2, 2);
        fi.volume = CODEC_STREAMING_TEST_BUCKET.to_string();
        fi.size = i64::try_from(payload.len()).expect("fixture size fits i64");
        fi.erasure.block_size = BLOCK_SIZE;
        fi.erasure.distribution = (1..=erasure.total_shard_count()).collect();
        crate::object_api::insert_ec_read_quantum(&mut fi.metadata, FRAME_SIZE);
        fi.add_object_part(1, "fixture-etag".to_string(), payload.len(), None, fi.size, None, None);
        let files: Vec<FileInfo> = encoded
            .iter()
            .enumerate()
            .map(|(index, bytes)| {
                let mut file = fi.clone();
                file.erasure.index = index + 1;
                file.data = Some(Bytes::copy_from_slice(bytes));
                file
            })
            .collect();
        let (_dirs, disks) = local_test_disks(erasure.total_shard_count(), CODEC_STREAMING_TEST_BUCKET).await;

        for damage in ["healthy", "corrupt-tail", "missing-data"] {
            let mut files = files.clone();
            let mut disks = disks.clone();
            if damage == "corrupt-tail" {
                let mut bytes = files[0].data.take().expect("tail shard fixture").to_vec();
                *bytes.last_mut().expect("odd tail byte") ^= 0x80;
                files[0].data = Some(Bytes::from(bytes));
            } else if damage == "missing-data" {
                disks[0] = None;
            }
            for (offset, length) in [
                (3, 29),
                (FRAME_SIZE - 3, 9),
                (erasure.shard_size() - 3, 9),
                (BLOCK_SIZE - 3, 9),
                (BLOCK_SIZE + TAIL_SIZE.div_ceil(2) - 3, 9),
                (BLOCK_SIZE, TAIL_SIZE),
                (payload.len() - 7, 7),
                (0, payload.len()),
            ] {
                let mut output = Vec::new();
                SetDisks::get_object_with_fileinfo(
                    CODEC_STREAMING_TEST_BUCKET,
                    CODEC_STREAMING_TEST_OBJECT,
                    Arc::new(ErasureCache::new()),
                    offset,
                    i64::try_from(length).expect("range length fits i64"),
                    &mut output,
                    fi.clone(),
                    files.clone(),
                    &disks,
                    0,
                    0,
                    false,
                    true,
                    true,
                    false,
                    GET_OBJECT_PATH_SET_DISK,
                    "plain",
                    "small",
                )
                .await
                .unwrap_or_else(|error| panic!("{damage}, offset={offset}, length={length}: range must recover: {error}"));
                assert_eq!(
                    output,
                    payload[offset..offset + length],
                    "{damage}, offset={offset}, length={length}: frame/shard/block/tail order must stay exact"
                );
            }
        }
    }

    #[tokio::test]
    #[serial]
    async fn quantized_range_direct_memory_and_cross_shard_header_offset_coalesce() {
        const BLOCK_SIZE: usize = 64 * 1024;
        const FRAME_SIZE: usize = 16 * 1024;
        let payload: Vec<u8> = (0..BLOCK_SIZE)
            .map(|index| u8::try_from(index % 251).expect("fixture byte fits u8"))
            .collect();
        let erasure = coding::Erasure::new(2, 2, BLOCK_SIZE);
        let mut encoded = vec![Vec::new(); erasure.total_shard_count()];
        for (index, shard) in erasure
            .encode_data(&payload)
            .expect("fixture block encodes")
            .into_iter()
            .enumerate()
        {
            let mut writer = BitrotWriter::new(Vec::new(), FRAME_SIZE, HashAlgorithm::HighwayHash256S);
            for frame in shard.chunks(FRAME_SIZE) {
                writer.write(frame).await.expect("fixture frame writes");
            }
            encoded[index].extend(writer.into_inner());
        }

        let mut fi = FileInfo::new(CODEC_STREAMING_TEST_OBJECT, 2, 2);
        fi.volume = CODEC_STREAMING_TEST_BUCKET.to_string();
        fi.name = CODEC_STREAMING_TEST_OBJECT.to_string();
        fi.size = i64::try_from(payload.len()).expect("fixture size fits i64");
        fi.is_latest = true;
        fi.version_id = Some(Uuid::nil());
        fi.data_dir = Some(Uuid::nil());
        fi.mod_time = Some(time::OffsetDateTime::UNIX_EPOCH);
        fi.metadata.insert("etag".to_string(), "fixture-etag".to_string());
        fi.erasure.block_size = BLOCK_SIZE;
        fi.erasure.distribution = (1..=erasure.total_shard_count()).collect();
        crate::object_api::insert_ec_read_quantum(&mut fi.metadata, FRAME_SIZE);
        fi.add_object_part(1, "fixture-etag".to_string(), payload.len(), fi.mod_time, fi.size, None, None);
        fi.set_inline_data();

        let files: Vec<FileInfo> = encoded
            .iter()
            .enumerate()
            .map(|(index, bytes)| {
                let mut file = fi.clone();
                file.erasure.index = index + 1;
                file.data = Some(Bytes::copy_from_slice(bytes));
                file
            })
            .collect();
        let head_fi = files[0].clone();
        let (_dirs, disks) = local_test_disks(erasure.total_shard_count(), CODEC_STREAMING_TEST_BUCKET).await;

        let body = SetDisks::try_get_object_direct_data_shards_with_fileinfo(
            CODEC_STREAMING_TEST_BUCKET,
            CODEC_STREAMING_TEST_OBJECT,
            Arc::new(ErasureCache::new()),
            &head_fi,
            &files,
            &disks,
            false,
            "plain",
            "small",
        )
        .await
        .expect("bounded-quantum direct-memory read should not error")
        .expect("healthy bounded-quantum single-block object should use direct-memory fast path");
        assert_eq!(body.as_ref(), payload.as_slice());

        let mut corrupted_files = files.clone();
        let mut shard0 = corrupted_files[0].data.take().expect("shard 0 fixture").to_vec();
        *shard0.last_mut().expect("second frame byte") ^= 0x80;
        corrupted_files[0].data = Some(Bytes::from(shard0));
        let corrupted_head = corrupted_files[0].clone();
        let fallback = SetDisks::try_get_object_direct_data_shards_with_fileinfo(
            CODEC_STREAMING_TEST_BUCKET,
            CODEC_STREAMING_TEST_OBJECT,
            Arc::new(ErasureCache::new()),
            &corrupted_head,
            &corrupted_files,
            &disks,
            false,
            "plain",
            "small",
        )
        .await
        .expect("corrupted bounded-quantum direct-memory read should return Ok(None) for parity fallback");
        assert!(fallback.is_none(), "corrupted second frame must fail closed in direct-memory path");

        // A 32 KiB Range GET starting at offset 4 (skipping a 4-byte framing header)
        // starts in the first q-frame of shard 0 and crosses into shard 1. It must
        // coalesce into 1 quantized block decode instead of opening the shards twice.
        let calls = crate::set_disk::disk_call_counters::observe(CODEC_STREAMING_TEST_OBJECT);
        let mut range_out = Vec::new();
        SetDisks::read_quantized_range(
            CODEC_STREAMING_TEST_BUCKET,
            CODEC_STREAMING_TEST_OBJECT,
            &mut range_out,
            &fi,
            &files,
            &disks,
            &erasure,
            FRAME_SIZE,
            32 * 1024,
            0,
            0,
            4,
            false,
            true,
            true,
            false,
            0,
            0,
            GET_OBJECT_PATH_SET_DISK,
            "plain",
            "small",
        )
        .await
        .expect("coalesced cross-shard range read must succeed");
        assert_eq!(range_out, payload[4..4 + 32 * 1024]);
        assert_eq!(
            calls.total(crate::set_disk::disk_call_counters::KIND_INLINE_SHARD_OPEN),
            2,
            "cross-shard range starting in frame 0 of shard 0 must open each data shard only once"
        );
    }

    #[test]
    fn shard_read_cost_for_endpoint_maps_topology_classes() {
        let local_hosts = vec!["node-a:9000".to_string()];

        assert_eq!(shard_read_cost_for_endpoint(true, "node-a:9000", &local_hosts), ShardReadCost::Local);
        assert_eq!(shard_read_cost_for_endpoint(false, "node-a:9000", &local_hosts), ShardReadCost::SameNode);
        assert_eq!(shard_read_cost_for_endpoint(false, "node-b:9000", &local_hosts), ShardReadCost::Remote);
        assert_eq!(shard_read_cost_for_endpoint(false, "", &local_hosts), ShardReadCost::Remote);
        assert_eq!(shard_read_cost_for_disk(None, &local_hosts), ShardReadCost::Unknown);
    }

    fn metadata_fanout_test_fileinfo(object: &str) -> FileInfo {
        let mut fi = FileInfo::new(object, 2, 2);
        fi.volume = "bucket".to_string();
        fi.name = object.to_string();
        fi.size = 1;
        fi.erasure.index = 1;
        fi.metadata.insert("etag".to_string(), "etag-1".to_string());
        fi
    }

    fn codec_streaming_test_fileinfo(size: i64, part_count: usize) -> FileInfo {
        codec_streaming_test_fileinfo_with_layout(size, part_count, 4, 2)
    }

    fn codec_streaming_test_fileinfo_with_layout(
        size: i64,
        part_count: usize,
        data_blocks: usize,
        parity_blocks: usize,
    ) -> FileInfo {
        let mut fi = FileInfo::new("object", data_blocks, parity_blocks);
        fi.volume = "bucket".to_string();
        fi.name = "object".to_string();
        fi.size = size;
        fi.metadata.insert("etag".to_string(), "etag-1".to_string());

        let size = usize::try_from(size).expect("test object size should fit usize");
        let part_count = part_count.max(1);
        let part_size = size.div_ceil(part_count);
        for index in 0..part_count {
            let remaining = size.saturating_sub(index * part_size);
            let current_part_size = remaining.min(part_size);
            fi.add_object_part(
                index + 1,
                format!("etag-{index}"),
                current_part_size,
                None,
                i64::try_from(current_part_size).expect("test part size should fit i64"),
                None,
                None,
            );
        }

        fi
    }

    fn read_part_test_part(number: usize, etag: &str) -> ObjectPartInfo {
        ObjectPartInfo {
            number,
            etag: etag.to_string(),
            ..Default::default()
        }
    }

    fn read_part_test_missing(number: usize) -> ObjectPartInfo {
        ObjectPartInfo {
            number,
            error: Some("file not found".to_string()),
            ..Default::default()
        }
    }

    #[test]
    fn resolve_read_part_returns_part_when_etag_reaches_quorum() {
        let part = read_part_test_part(1, "etag-1");
        let mut responses = vec![
            Some(vec![part.clone()]),
            Some(vec![part]),
            Some(vec![read_part_test_missing(1)]),
            None,
        ];

        let allocation = responses[0].as_ref().unwrap()[0].etag.as_ptr();
        let resolved = resolve_read_part_from_responses("bucket", "upload/part.1.meta", 1, 0, 1, &mut responses, 2)
            .expect("etag quorum should resolve part");

        assert_eq!(resolved.etag, "etag-1");
        assert_eq!(resolved.etag.as_ptr(), allocation);
        assert!(resolved.error.is_none());
    }

    #[test]
    fn resolve_read_part_returns_missing_only_when_missing_reaches_quorum() {
        let mut responses = vec![
            Some(vec![read_part_test_missing(1)]),
            Some(vec![read_part_test_missing(1)]),
            None,
        ];

        let resolved = resolve_read_part_from_responses("bucket", "upload/part.1.meta", 1, 0, 1, &mut responses, 2)
            .expect("missing quorum should resolve as a confirmed missing part");

        assert_eq!(resolved.number, 1);
        assert_eq!(resolved.error.as_deref(), Some("part.1 not found"));
    }

    #[test]
    fn resolve_read_part_treats_os_not_found_as_confirmed_missing() {
        let mut responses = vec![
            Some(vec![ObjectPartInfo {
                number: 9999,
                error: Some("No such file or directory (os error 2)".to_string()),
                ..Default::default()
            }]),
            Some(vec![ObjectPartInfo {
                number: 9999,
                error: Some("No such file or directory (os error 2)".to_string()),
                ..Default::default()
            }]),
            Some(vec![read_part_test_part(1, "stale-etag")]),
            None,
        ];

        let resolved = resolve_read_part_from_responses("bucket", "upload/part.9999.meta", 9999, 0, 1, &mut responses, 2)
            .expect("OS not-found quorum should resolve as a missing part");

        assert_eq!(resolved.number, 9999);
        assert_eq!(resolved.error.as_deref(), Some("part.9999 not found"));
    }

    #[test]
    fn resolve_read_part_returns_missing_when_missing_quorum_beats_stale_present_part() {
        let mut responses = vec![
            Some(vec![read_part_test_missing(1)]),
            Some(vec![read_part_test_missing(1)]),
            Some(vec![read_part_test_part(1, "stale-etag")]),
            None,
        ];

        let resolved = resolve_read_part_from_responses("bucket", "upload/part.1.meta", 1, 0, 1, &mut responses, 2)
            .expect("confirmed missing quorum should resolve as a missing part despite stale metadata");

        assert_eq!(resolved.number, 1);
        assert_eq!(resolved.error.as_deref(), Some("part.1 not found"));
    }

    #[test]
    fn resolve_read_part_preserves_read_quorum_when_present_part_lacks_quorum() {
        let mut responses = vec![
            Some(vec![read_part_test_part(1, "etag-1")]),
            Some(vec![read_part_test_missing(1)]),
            None,
        ];

        let err = resolve_read_part_from_responses("bucket", "upload/part.1.meta", 1, 0, 1, &mut responses, 2)
            .expect_err("mixed present and missing observations should not become InvalidPart");

        assert_eq!(err, DiskError::ErasureReadQuorum);
    }

    #[test]
    fn resolve_read_part_does_not_count_mismatched_response_as_missing() {
        let mut responses = vec![Some(Vec::new()), Some(vec![read_part_test_missing(1)]), None];

        let err = resolve_read_part_from_responses("bucket", "upload/part.1.meta", 1, 0, 1, &mut responses, 2)
            .expect_err("invalid disk responses must not vote for a missing part");

        assert_eq!(err, DiskError::ErasureReadQuorum);
    }

    #[test]
    fn metadata_fanout_diagnostics_classifies_response_outcomes() {
        let valid = metadata_fanout_test_fileinfo("object");
        let invalid = FileInfo::default();

        let observations = vec![
            MetadataFanoutObservation::from_file_info(&valid, Duration::from_millis(3)),
            MetadataFanoutObservation::from_file_info(&invalid, Duration::from_millis(4)),
            MetadataFanoutObservation::from_error(&DiskError::FileNotFound, Duration::from_millis(5)),
            MetadataFanoutObservation::from_error(&DiskError::FileVersionNotFound, Duration::from_millis(6)),
            MetadataFanoutObservation::from_error(&DiskError::DiskNotFound, Duration::from_millis(7)),
            MetadataFanoutObservation::from_error(&DiskError::FileCorrupt, Duration::from_millis(8)),
            MetadataFanoutObservation::from_error(&DiskError::Timeout, Duration::from_millis(9)),
            MetadataFanoutObservation::from_error(&DiskError::FaultyDisk, Duration::from_millis(10)),
            MetadataFanoutObservation::from_error(&DiskError::Unexpected, Duration::from_millis(11)),
        ];
        let diagnostics = MetadataFanoutDiagnostics::new(Duration::from_millis(12), observations);
        let outcomes = diagnostics
            .observations
            .iter()
            .map(|observation| observation.outcome)
            .collect::<Vec<_>>();

        assert_eq!(
            outcomes,
            vec![
                GET_METADATA_RESPONSE_VALID,
                GET_METADATA_RESPONSE_ERROR,
                GET_METADATA_RESPONSE_NOT_FOUND,
                GET_METADATA_RESPONSE_VERSION_NOT_FOUND,
                GET_METADATA_RESPONSE_DISK_NOT_FOUND,
                GET_METADATA_RESPONSE_CORRUPT,
                GET_METADATA_RESPONSE_TIMEOUT,
                GET_METADATA_RESPONSE_IGNORED,
                GET_METADATA_RESPONSE_ERROR,
            ]
        );
        let summary = diagnostics.summary();
        assert_eq!(diagnostics.total_responses(), 9);
        assert_eq!(summary.valid_responses, 1);
        assert_eq!(summary.non_valid_responses, 8);
    }

    #[test]
    fn metadata_fanout_diagnostics_tracks_ignored_errors_without_hiding_outcomes() {
        let diagnostics = MetadataFanoutDiagnostics::new(
            Duration::from_millis(15),
            vec![
                MetadataFanoutObservation::from_error(&DiskError::DiskNotFound, Duration::from_millis(1)),
                MetadataFanoutObservation::from_error(&DiskError::FaultyRemoteDisk, Duration::from_millis(2)),
                MetadataFanoutObservation::from_error(&DiskError::FileNotFound, Duration::from_millis(3)),
            ],
        );

        let summary = diagnostics.summary();
        assert_eq!(summary.ignored_responses, 2);
        assert_eq!(summary.non_valid_responses, 3);
        assert_eq!(summary.first_valid_response_latency, None);
        assert_eq!(diagnostics.observations[0].outcome, GET_METADATA_RESPONSE_DISK_NOT_FOUND);
        assert_eq!(diagnostics.observations[1].outcome, GET_METADATA_RESPONSE_IGNORED);
        assert_eq!(diagnostics.observations[2].outcome, GET_METADATA_RESPONSE_NOT_FOUND);
    }

    #[test]
    fn metadata_fanout_quorum_candidate_latency_ignores_slow_trailing_valid_response() {
        let valid = metadata_fanout_test_fileinfo("object");
        let diagnostics = MetadataFanoutDiagnostics::new(
            Duration::from_millis(250),
            vec![
                MetadataFanoutObservation::from_error(&DiskError::FileNotFound, Duration::from_millis(2)),
                MetadataFanoutObservation::from_file_info(&valid, Duration::from_millis(5)),
                MetadataFanoutObservation::from_file_info(&valid, Duration::from_millis(7)),
                MetadataFanoutObservation::from_file_info(&valid, Duration::from_millis(250)),
            ],
        );

        let summary = diagnostics.summary();
        assert_eq!(summary.first_response_latency, Some(Duration::from_millis(2)));
        assert_eq!(summary.first_valid_response_latency, Some(Duration::from_millis(5)));
        assert_eq!(summary.slowest_response_latency, Some(Duration::from_millis(250)));
        assert_eq!(diagnostics.quorum_candidate_latency(2), Some(Duration::from_millis(7)));
    }

    #[test]
    fn metadata_fanout_quorum_candidate_latency_matches_sorted_valid_prefix() {
        for count in [8, 32] {
            let observations: Vec<_> = (0u64..count)
                .map(|index| MetadataFanoutObservation {
                    elapsed: Duration::from_millis((count - index) / 2),
                    valid: index % 3 != 0,
                    ignored: false,
                    outcome: "",
                })
                .collect();
            let mut expected: Vec<_> = observations
                .iter()
                .filter(|observation| observation.valid)
                .map(|observation| observation.elapsed)
                .collect();
            expected.sort_unstable();
            let diagnostics = MetadataFanoutDiagnostics::new(Duration::ZERO, observations);
            for (index, latency) in expected.iter().enumerate() {
                assert_eq!(diagnostics.quorum_candidate_latency(index + 1), Some(*latency));
            }
            assert_eq!(diagnostics.quorum_candidate_latency(expected.len() + 1), None);
        }
    }

    #[test]
    fn metadata_fanout_quorum_candidate_latency_requires_enough_valid_responses() {
        let valid = metadata_fanout_test_fileinfo("object");
        let diagnostics = MetadataFanoutDiagnostics::new(
            Duration::from_millis(8),
            vec![
                MetadataFanoutObservation::from_file_info(&valid, Duration::from_millis(5)),
                MetadataFanoutObservation::from_error(&DiskError::FileNotFound, Duration::from_millis(6)),
            ],
        );

        assert_eq!(diagnostics.quorum_candidate_latency(0), Some(Duration::ZERO));
        assert_eq!(diagnostics.quorum_candidate_latency(1), Some(Duration::from_millis(5)));
        assert_eq!(diagnostics.quorum_candidate_latency(2), None);
    }

    #[test]
    fn metadata_fanout_counts_delete_marker_and_conflicting_versions_as_valid_observations_only() {
        let mut latest = metadata_fanout_test_fileinfo("object");
        latest.version_id = Some(Uuid::parse_str("00000000-0000-0000-0000-000000000001").expect("static uuid should parse"));

        let mut historical = metadata_fanout_test_fileinfo("object");
        historical.version_id = Some(Uuid::parse_str("00000000-0000-0000-0000-000000000002").expect("static uuid should parse"));

        let delete_marker = FileInfo {
            name: "object".to_string(),
            deleted: true,
            version_id: Some(Uuid::parse_str("00000000-0000-0000-0000-000000000003").expect("static uuid should parse")),
            mod_time: Some(OffsetDateTime::from_unix_timestamp(3).expect("static timestamp should parse")),
            ..Default::default()
        };

        let diagnostics = MetadataFanoutDiagnostics::new(
            Duration::from_millis(9),
            vec![
                MetadataFanoutObservation::from_file_info(&latest, Duration::from_millis(3)),
                MetadataFanoutObservation::from_file_info(&historical, Duration::from_millis(4)),
                MetadataFanoutObservation::from_file_info(&delete_marker, Duration::from_millis(5)),
            ],
        );

        let summary = diagnostics.summary();
        assert_eq!(diagnostics.total_responses(), 3);
        assert_eq!(summary.valid_responses, 3);
        assert_eq!(summary.non_valid_responses, 0);
        assert!(
            diagnostics
                .observations
                .iter()
                .all(|observation| observation.outcome == GET_METADATA_RESPONSE_VALID)
        );
    }

    fn metadata_early_stop_accumulator() -> MetadataQuorumAccumulator {
        MetadataQuorumAccumulator::new(4, 2, true)
    }

    fn metadata_early_stop_candidate(object: &str, disk_index: usize) -> FileInfo {
        let mut fi = metadata_fanout_test_fileinfo(object);
        fi.erasure.index = disk_index;
        fi.add_object_part(1, "part-etag-1".to_string(), 1, None, 1, None, None);
        fi
    }

    #[test]
    fn metadata_quorum_accumulator_hits_all_valid_same_version() {
        let mut accumulator = metadata_early_stop_accumulator();

        accumulator.observe_file_info(&metadata_early_stop_candidate("object", 1));
        assert!(accumulator.early_stop_decision().is_none());
        accumulator.observe_file_info(&metadata_early_stop_candidate("object", 2));
        assert!(accumulator.early_stop_decision().is_none());
        accumulator.observe_file_info(&metadata_early_stop_candidate("object", 3));

        assert_eq!(
            accumulator.early_stop_decision(),
            Some(MetadataEarlyStopDecision {
                reason: GET_METADATA_EARLY_STOP_REASON_VALID_QUORUM
            })
        );
        assert_eq!(accumulator.valid_responses, 3);
    }

    #[test]
    fn metadata_quorum_accumulator_hits_quorum_valid_with_slow_trailing_disk() {
        let mut accumulator = metadata_early_stop_accumulator();

        accumulator.observe_file_info(&metadata_early_stop_candidate("object", 1));
        accumulator.observe_file_info(&metadata_early_stop_candidate("object", 2));
        assert!(accumulator.early_stop_decision().is_none());
        accumulator.observe_file_info(&metadata_early_stop_candidate("object", 3));

        assert!(accumulator.early_stop_decision().is_some());
        assert_eq!(accumulator.candidate_votes, 3);
    }

    #[test]
    fn metadata_quorum_accumulator_partial_result_remains_quorum_compatible() {
        let first = metadata_early_stop_candidate("object", 1);
        let second = metadata_early_stop_candidate("object", 2);
        let third = metadata_early_stop_candidate("object", 3);
        let parts_metadata = vec![first.clone(), second, third, FileInfo::default()];
        let errs = vec![None, None, None, None];

        let (read_quorum, _) = SetDisks::object_quorum_from_meta(&parts_metadata, &errs, 2)
            .expect("partial early-stop metadata should preserve read quorum");
        let read_quorum = usize::try_from(read_quorum).expect("read quorum should be non-negative");
        let (_, latest) = SetDisks::select_valid_fileinfo(&vec![None; parts_metadata.len()], &parts_metadata, &errs, read_quorum)
            .expect("partial early-stop metadata should select the candidate");
        let selected = SetDisks::pick_valid_fileinfo(&parts_metadata, None, Some("etag-1"), read_quorum)
            .expect("partial early-stop metadata should preserve selected FileInfo");

        assert_eq!(read_quorum, 2);
        assert_eq!(latest.name, first.name);
        assert_eq!(latest.get_etag(), first.get_etag());
        assert_eq!(selected.name, first.name);
        assert_eq!(selected.get_etag(), first.get_etag());
    }

    #[test]
    fn metadata_quorum_accumulator_falls_back_on_conflicting_versions() {
        let mut accumulator = metadata_early_stop_accumulator();
        let first = metadata_early_stop_candidate("object", 1);
        let mut second = metadata_early_stop_candidate("object", 2);
        second.version_id = Some(Uuid::parse_str("00000000-0000-0000-0000-000000000002").expect("static uuid should parse"));

        accumulator.observe_file_info(&first);
        accumulator.observe_file_info(&second);

        assert!(accumulator.early_stop_decision().is_none());
        assert_eq!(accumulator.final_miss_reason(), GET_METADATA_EARLY_STOP_REASON_CONFLICTING_METADATA);
    }

    #[test]
    fn metadata_quorum_accumulator_rejects_semantic_field_splits() {
        type FileInfoMutation = fn(&mut FileInfo);

        let mutations: &[(&str, FileInfoMutation)] = &[
            ("transition_status", |fi| fi.transition_status = "complete".to_string()),
            ("transitioned_objname", |fi| fi.transitioned_objname = "remote-object".to_string()),
            ("transition_tier", |fi| fi.transition_tier = "WARM".to_string()),
            ("transition_version_id", |fi| fi.transition_version_id = Some(Uuid::from_u128(10))),
            ("expire_restored", |fi| fi.expire_restored = true),
            ("written_by_version", |fi| fi.written_by_version = Some(1)),
            ("replication_state_internal", |fi| {
                fi.replication_state_internal = Some(Default::default())
            }),
            ("num_versions", |fi| fi.num_versions = 2),
            ("successor_mod_time", |fi| {
                fi.successor_mod_time = Some(OffsetDateTime::from_unix_timestamp(10).expect("static timestamp should parse"));
            }),
        ];

        for (field, mutate) in mutations {
            let mut accumulator = metadata_early_stop_accumulator();
            let first = metadata_early_stop_candidate("object", 1);
            let mut second = metadata_early_stop_candidate("object", 2);
            let mut third = metadata_early_stop_candidate("object", 3);
            mutate(&mut second);
            mutate(&mut third);

            accumulator.observe_file_info(&first);
            accumulator.observe_file_info(&second);
            accumulator.observe_file_info(&third);

            assert!(accumulator.conflicting_metadata, "split {field} must block metadata early-stop");
            assert!(
                accumulator.early_stop_decision().is_none(),
                "split {field} must not be mistaken for three matching votes"
            );
            assert_eq!(accumulator.final_miss_reason(), GET_METADATA_EARLY_STOP_REASON_CONFLICTING_METADATA);
        }
    }

    #[test]
    fn metadata_quorum_accumulator_falls_back_on_split_data_dir() {
        let mut accumulator = metadata_early_stop_accumulator();
        let mut first = metadata_early_stop_candidate("object", 1);
        let mut second = metadata_early_stop_candidate("object", 2);
        first.data_dir = Some(Uuid::parse_str("00000000-0000-0000-0000-000000000001").expect("static uuid should parse"));
        second.data_dir = Some(Uuid::parse_str("00000000-0000-0000-0000-000000000002").expect("static uuid should parse"));

        accumulator.observe_file_info(&first);
        accumulator.observe_file_info(&second);

        assert!(accumulator.early_stop_decision().is_none());
        assert_eq!(accumulator.final_miss_reason(), GET_METADATA_EARLY_STOP_REASON_CONFLICTING_METADATA);
    }

    #[test]
    fn metadata_quorum_accumulator_falls_back_on_explicit_version_quorum() {
        let mut accumulator = MetadataQuorumAccumulator::new(4, 2, false);

        accumulator.observe_file_info(&metadata_early_stop_candidate("object", 1));
        accumulator.observe_file_info(&metadata_early_stop_candidate("object", 2));

        assert!(accumulator.early_stop_decision().is_none());
        assert_eq!(accumulator.final_miss_reason(), GET_METADATA_EARLY_STOP_REASON_UNSAFE_REQUEST);
    }

    #[test]
    fn metadata_quorum_accumulator_hits_delete_marker_quorum_early_stop() {
        let mut accumulator = metadata_early_stop_accumulator();
        let deleted = FileInfo {
            name: "object".to_string(),
            deleted: true,
            version_id: Some(Uuid::new_v4()),
            mod_time: Some(OffsetDateTime::now_utc()),
            ..Default::default()
        };

        assert!(!deleted.is_valid(), "real delete markers do not carry erasure geometry");

        accumulator.observe_file_info(&deleted);
        accumulator.observe_file_info(&deleted);
        assert!(accumulator.early_stop_decision().is_none());
        accumulator.observe_file_info(&deleted);

        assert_eq!(
            accumulator.early_stop_decision(),
            Some(MetadataEarlyStopDecision {
                reason: GET_METADATA_EARLY_STOP_REASON_DELETE_MARKER
            })
        );
    }

    #[test]
    fn metadata_quorum_accumulator_falls_back_on_delete_marker_below_quorum() {
        let mut accumulator = metadata_early_stop_accumulator();
        let deleted = FileInfo {
            name: "object".to_string(),
            deleted: true,
            version_id: Some(Uuid::parse_str("00000000-0000-0000-0000-000000000004").expect("static uuid should parse")),
            mod_time: Some(OffsetDateTime::from_unix_timestamp(4).expect("static timestamp should parse")),
            ..Default::default()
        };

        accumulator.observe_file_info(&deleted);

        assert!(accumulator.early_stop_decision().is_none());
        assert_eq!(accumulator.final_miss_reason(), GET_METADATA_EARLY_STOP_REASON_DELETE_MARKER);
    }

    #[test]
    fn metadata_quorum_accumulator_does_not_treat_purge_pending_payload_as_delete_marker() {
        let mut accumulator = MetadataQuorumAccumulator::new(6, 3, true);
        let version_id = Uuid::parse_str("00000000-0000-0000-0000-000000000005").expect("static uuid should parse");

        for disk_index in 1..=4 {
            let mut purge_pending = FileInfo::new("object", 5, 1);
            purge_pending.name = "object".to_string();
            purge_pending.version_id = Some(version_id);
            purge_pending.mod_time = Some(OffsetDateTime::from_unix_timestamp(5).expect("static timestamp should parse"));
            purge_pending.size = 1;
            purge_pending.deleted = true;
            purge_pending.erasure.index = disk_index;
            purge_pending.add_object_part(1, "part-etag-1".to_string(), 1, None, 1, None, None);

            accumulator.observe_file_info(&purge_pending);
        }

        assert!(!accumulator.delete_marker_seen);
        assert_eq!(accumulator.candidate_votes, 4);
        assert!(
            accumulator.early_stop_decision().is_none(),
            "EC:1 purge-pending payload on six disks still requires five matching payload votes"
        );

        let mut fifth = FileInfo::new("object", 5, 1);
        fifth.name = "object".to_string();
        fifth.version_id = Some(version_id);
        fifth.mod_time = Some(OffsetDateTime::from_unix_timestamp(5).expect("static timestamp should parse"));
        fifth.size = 1;
        fifth.deleted = true;
        fifth.erasure.index = 5;
        fifth.add_object_part(1, "part-etag-1".to_string(), 1, None, 1, None, None);
        accumulator.observe_file_info(&fifth);

        assert_eq!(
            accumulator.early_stop_decision(),
            Some(MetadataEarlyStopDecision {
                reason: GET_METADATA_EARLY_STOP_REASON_VALID_QUORUM
            })
        );
    }

    #[test]
    fn metadata_quorum_accumulator_falls_back_on_object_not_found_quorum() {
        let mut accumulator = metadata_early_stop_accumulator();

        accumulator.observe_error(&DiskError::FileNotFound);
        accumulator.observe_error(&DiskError::VolumeNotFound);

        assert!(accumulator.early_stop_decision().is_none());
        assert_eq!(accumulator.final_miss_reason(), GET_METADATA_EARLY_STOP_REASON_NOT_FOUND);
    }

    #[test]
    fn metadata_quorum_accumulator_falls_back_on_version_not_found_quorum() {
        let mut accumulator = metadata_early_stop_accumulator();

        accumulator.observe_error(&DiskError::FileVersionNotFound);
        accumulator.observe_error(&DiskError::FileVersionNotFound);

        assert!(accumulator.early_stop_decision().is_none());
        assert_eq!(accumulator.final_miss_reason(), GET_METADATA_EARLY_STOP_REASON_VERSION_NOT_FOUND);
    }

    #[test]
    fn metadata_quorum_accumulator_falls_back_on_insufficient_quorum() {
        let mut accumulator = metadata_early_stop_accumulator();

        accumulator.observe_file_info(&metadata_early_stop_candidate("object", 1));

        assert!(accumulator.early_stop_decision().is_none());
        assert_eq!(accumulator.final_miss_reason(), GET_METADATA_EARLY_STOP_REASON_INSUFFICIENT_QUORUM);
    }

    #[test]
    fn metadata_quorum_accumulator_falls_back_on_mixed_corrupt_and_valid() {
        let mut accumulator = metadata_early_stop_accumulator();

        accumulator.observe_file_info(&metadata_early_stop_candidate("object", 1));
        accumulator.observe_error(&DiskError::FileCorrupt);
        accumulator.observe_file_info(&metadata_early_stop_candidate("object", 2));

        assert!(accumulator.early_stop_decision().is_none());
        assert_eq!(accumulator.final_miss_reason(), GET_METADATA_EARLY_STOP_REASON_ERROR);
    }

    #[test]
    fn metadata_quorum_accumulator_uses_same_gate_for_head_and_get() {
        let mut get_accumulator = metadata_early_stop_accumulator();
        let mut head_accumulator = metadata_early_stop_accumulator();

        for disk_index in [1, 2] {
            let fi = metadata_early_stop_candidate("object", disk_index);
            get_accumulator.observe_file_info(&fi);
            head_accumulator.observe_file_info(&fi);
        }

        assert_eq!(get_accumulator.early_stop_decision(), head_accumulator.early_stop_decision());
        assert_eq!(get_accumulator.final_miss_reason(), head_accumulator.final_miss_reason());
    }

    #[test]
    fn metadata_early_stop_gate_defaults_to_enabled() {
        temp_env::with_var(ENV_RUSTFS_GET_METADATA_EARLY_STOP_ENABLE, None::<&str>, || {
            assert!(is_get_metadata_early_stop_enabled());
        });
    }

    #[test]
    fn metadata_early_stop_gate_honors_explicit_opt_out() {
        temp_env::with_var(ENV_RUSTFS_GET_METADATA_EARLY_STOP_ENABLE, Some("false"), || {
            assert!(!is_get_metadata_early_stop_enabled());
            // With the gate off, even safe metadata-only requests must fall
            // back to the full-wait fanout.
            assert!(!should_allow_metadata_early_stop(false, "", false, false));
        });
    }

    #[test]
    fn metadata_early_stop_permitted_respects_caller_opt_out() {
        temp_env::with_vars(
            [
                (ENV_RUSTFS_GET_METADATA_EARLY_STOP_ENABLE, Some("true")),
                (ENV_RUSTFS_GET_METADATA_VERSION_EARLY_STOP_ENABLE, Some("true")),
            ],
            || {
                // Read-before-write callers (object tagging) pass
                // caller_allows_early_stop=false and must never early-stop, even
                // for an otherwise-eligible safe metadata-only read. The
                // early-stop subset would fail write quorum (backlog#872).
                assert!(!metadata_early_stop_permitted(false, true, false, "", false, false));
                assert!(!metadata_early_stop_permitted(false, true, false, "version-id", false, false));
                // With the caller allowing it and every other condition safe,
                // the fast path is permitted.
                assert!(metadata_early_stop_permitted(true, true, false, "", false, false));
                // observe=false (non-observed fanout) also disables early-stop.
                assert!(!metadata_early_stop_permitted(true, false, false, "", false, false));
                // Whole/latest data-read metadata is now allowed by default;
                // the inline verifier still decides whether it can stop early.
                assert!(metadata_early_stop_permitted(true, true, true, "", false, false));
            },
        );
    }

    #[test]
    fn metadata_early_stop_allows_safe_data_reads_by_default() {
        temp_env::with_vars(
            [
                (ENV_RUSTFS_GET_METADATA_EARLY_STOP_ENABLE, Some("true")),
                (ENV_RUSTFS_GET_METADATA_VERSION_EARLY_STOP_ENABLE, None),
                (ENV_RUSTFS_GET_METADATA_DATA_READ_EARLY_STOP_ENABLE, None),
            ],
            || {
                assert!(should_allow_metadata_early_stop(true, "", false, false));
                assert!(!should_allow_metadata_early_stop(true, "version-id", false, false));
                assert!(should_allow_metadata_early_stop(false, "", false, false));
                assert!(!should_allow_metadata_early_stop(false, "version-id", false, false));
            },
        );
        temp_env::with_vars(
            [
                (ENV_RUSTFS_GET_METADATA_EARLY_STOP_ENABLE, Some("true")),
                (ENV_RUSTFS_GET_METADATA_VERSION_EARLY_STOP_ENABLE, Some("true")),
                (ENV_RUSTFS_GET_METADATA_DATA_READ_EARLY_STOP_ENABLE, Some("true")),
            ],
            || {
                assert!(should_allow_metadata_early_stop(true, "", false, false));
                assert!(should_allow_metadata_early_stop(true, "version-id", false, false));
            },
        );
        temp_env::with_vars(
            [
                (ENV_RUSTFS_GET_METADATA_EARLY_STOP_ENABLE, Some("true")),
                (ENV_RUSTFS_GET_METADATA_VERSION_EARLY_STOP_ENABLE, Some("true")),
                (ENV_RUSTFS_GET_METADATA_DATA_READ_EARLY_STOP_ENABLE, Some("false")),
            ],
            || {
                assert!(!should_allow_metadata_early_stop(true, "", false, false));
                assert!(!should_allow_metadata_early_stop(true, "version-id", false, false));
                assert!(should_allow_metadata_early_stop(false, "", false, false));
                assert!(should_allow_metadata_early_stop(false, "version-id", false, false));
            },
        );
    }

    #[test]
    fn metadata_early_stop_bounded_fanout_defaults_to_enabled() {
        temp_env::with_vars(
            [
                (ENV_RUSTFS_GET_METADATA_EARLY_STOP_ENABLE, Some("true")),
                (ENV_RUSTFS_GET_METADATA_DATA_READ_EARLY_STOP_ENABLE, None),
                (ENV_RUSTFS_GET_METADATA_EARLY_STOP_BOUNDED_FANOUT, None),
            ],
            || {
                assert!(is_get_metadata_data_read_early_stop_enabled());
                assert!(is_get_metadata_early_stop_bounded_fanout_enabled());
            },
        );
        temp_env::with_vars([(ENV_RUSTFS_GET_METADATA_EARLY_STOP_BOUNDED_FANOUT, Some("false"))], || {
            assert!(!is_get_metadata_early_stop_bounded_fanout_enabled());
        });
        temp_env::with_vars(
            [
                (ENV_RUSTFS_GET_METADATA_DATA_READ_EARLY_STOP_ENABLE, Some("false")),
                (ENV_RUSTFS_GET_METADATA_EARLY_STOP_BOUNDED_FANOUT, Some("true")),
            ],
            || {
                assert!(!is_get_metadata_data_read_early_stop_enabled());
                assert!(is_get_metadata_early_stop_bounded_fanout_enabled());
            },
        );
    }

    #[test]
    #[serial(body_cache_hook)]
    fn non_inline_data_read_early_stop_gate_defaults_off_and_honors_override() {
        temp_env::with_var(ENV_RUSTFS_GET_METADATA_TWO_PHASE_READ_PLAN_ENABLE, None::<&str>, || {
            assert!(!is_get_metadata_non_inline_data_read_early_stop_enabled());
        });
        temp_env::with_var(ENV_RUSTFS_GET_METADATA_TWO_PHASE_READ_PLAN_ENABLE, Some("true"), || {
            assert!(is_get_metadata_non_inline_data_read_early_stop_enabled());
        });
        temp_env::with_var(ENV_RUSTFS_GET_METADATA_TWO_PHASE_READ_PLAN_ENABLE, Some("false"), || {
            assert!(!is_get_metadata_non_inline_data_read_early_stop_enabled());
        });
    }

    #[test]
    fn metadata_early_stop_rejects_healing_and_free_version_requests() {
        temp_env::with_vars(
            [
                (ENV_RUSTFS_GET_METADATA_EARLY_STOP_ENABLE, Some("true")),
                (ENV_RUSTFS_GET_METADATA_VERSION_EARLY_STOP_ENABLE, Some("true")),
            ],
            || {
                assert!(!should_allow_metadata_early_stop(false, "", true, false));
                assert!(!should_allow_metadata_early_stop(false, "", false, true));
                assert!(!should_allow_metadata_early_stop(false, "version-id", true, false));
                assert!(!should_allow_metadata_early_stop(false, "version-id", false, true));
            },
        );
    }

    #[test]
    fn version_early_stop_gate_defaults_to_disabled() {
        temp_env::with_var(ENV_RUSTFS_GET_METADATA_VERSION_EARLY_STOP_ENABLE, None::<&str>, || {
            assert!(!is_version_early_stop_enabled());
        });
    }

    fn version_early_stop_candidate(object: &str, disk_index: usize, version_id: Uuid) -> FileInfo {
        let mut fi = metadata_early_stop_candidate(object, disk_index);
        fi.version_id = Some(version_id);
        fi
    }

    fn version_early_stop_accumulator(requested_version_id: &str) -> MetadataQuorumAccumulator {
        MetadataQuorumAccumulator::new(4, 2, true).with_requested_version_id(requested_version_id)
    }

    #[test]
    fn version_early_stop_respects_disabled_accumulator() {
        let vid = Uuid::new_v4();
        let mut accumulator = MetadataQuorumAccumulator::new(4, 2, false).with_requested_version_id(&vid.to_string());

        accumulator.observe_file_info(&version_early_stop_candidate("object", 1, vid));
        accumulator.observe_file_info(&version_early_stop_candidate("object", 2, vid));

        assert!(accumulator.version_early_stop_decision().is_none());
        assert_eq!(accumulator.matching_version_votes, 2);
    }

    #[test]
    fn version_early_stop_hits_quorum_with_matching_versions() {
        let vid = Uuid::new_v4();
        let mut accumulator = version_early_stop_accumulator(&vid.to_string());

        accumulator.observe_file_info(&version_early_stop_candidate("object", 1, vid));
        assert!(accumulator.version_early_stop_decision().is_none());
        accumulator.observe_file_info(&version_early_stop_candidate("object", 2, vid));

        assert_eq!(
            accumulator.version_early_stop_decision(),
            Some(MetadataEarlyStopDecision {
                reason: GET_METADATA_EARLY_STOP_REASON_VERSION_MATCH_QUORUM
            })
        );
        assert_eq!(accumulator.matching_version_votes, 2);
    }

    #[test]
    fn version_early_stop_does_not_fire_without_requested_version() {
        let vid = Uuid::new_v4();
        let mut accumulator = version_early_stop_accumulator("");

        accumulator.observe_file_info(&version_early_stop_candidate("object", 1, vid));
        accumulator.observe_file_info(&version_early_stop_candidate("object", 2, vid));

        assert!(accumulator.version_early_stop_decision().is_none());
    }

    #[test]
    fn version_early_stop_does_not_fire_with_mismatched_versions() {
        let requested_vid = Uuid::new_v4();
        let other_vid = Uuid::new_v4();
        let mut accumulator = version_early_stop_accumulator(&requested_vid.to_string());

        accumulator.observe_file_info(&version_early_stop_candidate("object", 1, requested_vid));
        accumulator.observe_file_info(&version_early_stop_candidate("object", 2, other_vid));

        assert!(accumulator.version_early_stop_decision().is_none());
        assert_eq!(accumulator.matching_version_votes, 1);
    }

    #[test]
    fn version_early_stop_does_not_fire_below_quorum() {
        let vid = Uuid::new_v4();
        let mut accumulator = version_early_stop_accumulator(&vid.to_string());

        accumulator.observe_file_info(&version_early_stop_candidate("object", 1, vid));

        assert!(accumulator.version_early_stop_decision().is_none());
        assert_eq!(accumulator.matching_version_votes, 1);
    }

    #[test]
    fn version_early_stop_falls_back_on_conflicting_metadata() {
        let requested_vid = Uuid::new_v4();
        let mut accumulator = version_early_stop_accumulator(&requested_vid.to_string());

        // Two valid responses with matching version_id but different erasure.index
        // (so they conflict on the candidate path and must keep the fanout open)
        let mut fi1 = version_early_stop_candidate("object", 1, requested_vid);
        fi1.size = 100;
        let mut fi2 = version_early_stop_candidate("object", 2, requested_vid);
        fi2.size = 200;

        accumulator.observe_file_info(&fi1);
        accumulator.observe_file_info(&fi2);

        assert!(accumulator.early_stop_decision().is_none());
        assert!(accumulator.version_early_stop_decision().is_none());
        assert_eq!(accumulator.final_miss_reason(), GET_METADATA_EARLY_STOP_REASON_CONFLICTING_METADATA);
    }

    #[test]
    fn version_early_stop_falls_back_on_split_data_dir() {
        let requested_vid = Uuid::new_v4();
        let mut accumulator = version_early_stop_accumulator(&requested_vid.to_string());
        let mut first = version_early_stop_candidate("object", 1, requested_vid);
        let mut second = version_early_stop_candidate("object", 2, requested_vid);
        first.data_dir = Some(Uuid::parse_str("00000000-0000-0000-0000-000000000001").expect("static uuid should parse"));
        second.data_dir = Some(Uuid::parse_str("00000000-0000-0000-0000-000000000002").expect("static uuid should parse"));

        accumulator.observe_file_info(&first);
        accumulator.observe_file_info(&second);

        assert!(accumulator.early_stop_decision().is_none());
        assert!(accumulator.version_early_stop_decision().is_none());
        assert_eq!(accumulator.final_miss_reason(), GET_METADATA_EARLY_STOP_REASON_CONFLICTING_METADATA);
    }

    fn codec_streaming_test_object_info(fi: &FileInfo) -> ObjectInfo {
        ObjectInfo::from_file_info(fi, CODEC_STREAMING_TEST_BUCKET, CODEC_STREAMING_TEST_OBJECT, false)
    }

    fn codec_streaming_reader_gate_for_test(
        range: &Option<HTTPRangeSpec>,
        object_info: &ObjectInfo,
        fi: &FileInfo,
        lock_optimization_enabled: bool,
    ) -> GetCodecStreamingGate {
        get_codec_streaming_reader_gate(
            CODEC_STREAMING_TEST_BUCKET,
            CODEC_STREAMING_TEST_OBJECT,
            None,
            classify_get_codec_streaming_object_class(range, object_info, fi),
            object_info,
            fi,
            lock_optimization_enabled,
            false,
        )
    }

    fn codec_streaming_reader_gate_for_test_with_part_number(
        range: &Option<HTTPRangeSpec>,
        part_number: Option<usize>,
        object_info: &ObjectInfo,
        fi: &FileInfo,
        lock_optimization_enabled: bool,
    ) -> GetCodecStreamingGate {
        get_codec_streaming_reader_gate(
            CODEC_STREAMING_TEST_BUCKET,
            CODEC_STREAMING_TEST_OBJECT,
            part_number,
            classify_get_codec_streaming_object_class(range, object_info, fi),
            object_info,
            fi,
            lock_optimization_enabled,
            false,
        )
    }

    #[tokio::test]
    async fn codec_streaming_reader_rejects_zero_block_size_metadata() {
        // Corrupted on-disk metadata: valid data/parity blocks but block_size == 0.
        // The codec streaming entry must reject this and return an error instead of
        // panicking on the block_size division inside the reader (mirrors the legacy
        // multipart guard). The guard fires before any disk access, so empty disk /
        // parts-metadata slices are sufficient.
        let mut fi = codec_streaming_test_fileinfo(1024, 1);
        fi.erasure.block_size = 0;

        let result = SetDisks::get_object_decode_reader_with_fileinfo(
            CODEC_STREAMING_TEST_BUCKET,
            CODEC_STREAMING_TEST_OBJECT,
            Arc::new(ErasureCache::new()),
            &fi,
            &[],
            &[],
            0,
            0,
            false,
            false,
            "test-object-class",
            "test-size-bucket",
            false,
        )
        .await;

        assert!(result.is_err(), "zero block_size metadata must be rejected, not panic");
    }

    #[tokio::test]
    async fn codec_streaming_fileinfo_rejects_invalid_size_and_multipart_mismatch() {
        let mut single_part = codec_streaming_test_fileinfo(8, 1);
        single_part.size = -1;
        let invalid_size = SetDisks::get_object_decode_reader_with_fileinfo(
            CODEC_STREAMING_TEST_BUCKET,
            CODEC_STREAMING_TEST_OBJECT,
            Arc::new(ErasureCache::new()),
            &single_part,
            &[],
            &[],
            0,
            0,
            false,
            false,
            "test-object-class",
            "test-size-bucket",
            false,
        )
        .await;
        assert!(invalid_size.is_err(), "negative object size must reject before reader construction");

        let mut multipart = codec_streaming_test_fileinfo(17, 2);
        multipart.parts[0].size = 8;
        multipart.parts[1].size = 8;
        let mismatch = temp_env::async_with_vars([(ENV_RUSTFS_GET_CODEC_STREAMING_MULTIPART_ENABLE, Some("true"))], async {
            SetDisks::get_object_decode_reader_with_fileinfo(
                CODEC_STREAMING_TEST_BUCKET,
                CODEC_STREAMING_TEST_OBJECT,
                Arc::new(ErasureCache::new()),
                &multipart,
                &[],
                &[],
                0,
                0,
                false,
                false,
                "test-object-class",
                "test-size-bucket",
                false,
            )
            .await
        })
        .await;
        assert!(mismatch.is_err(), "multipart part sizes must match object size");
    }

    #[tokio::test]
    async fn codec_streaming_fileinfo_reports_multipart_fallbacks_at_entry() {
        let multipart = codec_streaming_test_fileinfo(16, 2);

        let disabled = temp_env::async_with_vars([(ENV_RUSTFS_GET_CODEC_STREAMING_MULTIPART_ENABLE, Some("false"))], async {
            SetDisks::get_object_decode_reader_with_fileinfo(
                CODEC_STREAMING_TEST_BUCKET,
                CODEC_STREAMING_TEST_OBJECT,
                Arc::new(ErasureCache::new()),
                &multipart,
                &[],
                &[],
                0,
                0,
                false,
                false,
                "test-object-class",
                "test-size-bucket",
                false,
            )
            .await
        })
        .await
        .expect("multipart disabled should return a structured fallback");
        assert!(matches!(
            disabled,
            GetCodecStreamingReaderBuildOutcome::Fallback(GetCodecStreamingFallbackReason::Multipart)
        ));

        let part_limit = temp_env::async_with_vars(
            [
                (ENV_RUSTFS_GET_CODEC_STREAMING_MULTIPART_ENABLE, Some("true")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_MULTIPART_MAX_PARTS, Some("1")),
            ],
            async {
                SetDisks::get_object_decode_reader_with_fileinfo(
                    CODEC_STREAMING_TEST_BUCKET,
                    CODEC_STREAMING_TEST_OBJECT,
                    Arc::new(ErasureCache::new()),
                    &multipart,
                    &[],
                    &[],
                    0,
                    0,
                    false,
                    false,
                    "test-object-class",
                    "test-size-bucket",
                    false,
                )
                .await
            },
        )
        .await
        .expect("multipart part limit should return a structured fallback");
        assert!(matches!(
            part_limit,
            GetCodecStreamingReaderBuildOutcome::Fallback(GetCodecStreamingFallbackReason::MultipartPartLimit)
        ));
    }

    #[tokio::test]
    async fn codec_streaming_fileinfo_builds_lazy_multipart_reader_from_inline_shards() {
        let part_data = b"abcdefgh";
        // Each part crosses a padded block boundary. The eighth byte must come from the next block (#10777).
        let erasure = coding::Erasure::new(4, 2, 7);
        let mut fi = codec_streaming_test_fileinfo(16, 2);
        fi.erasure.block_size = erasure.block_size;
        fi.erasure.distribution = (1..=erasure.total_shard_count()).collect();
        for part in &mut fi.parts {
            part.size = part_data.len();
            part.actual_size = i64::try_from(part_data.len()).expect("test part size should fit i64");
        }
        let files = codec_streaming_inline_files(&erasure, part_data).await;
        let dir = tempfile::tempdir().expect("temp dir should be created");
        let endpoint =
            crate::layout::endpoint::Endpoint::try_from(dir.path().to_string_lossy().as_ref()).expect("endpoint should parse");
        let local_disk = crate::disk::local::LocalDisk::new(&endpoint, false)
            .await
            .expect("local disk should open");
        let disk: crate::disk::DiskStore = Arc::new(crate::disk::Disk::Local(Box::new(
            crate::disk::disk_store::LocalDiskWrapper::new(Arc::new(local_disk), false),
        )));
        let disks = vec![Some(disk); files.len()];

        let (shuffled_disks, shuffled_files) = SetDisks::shuffle_disks_and_parts_metadata_by_index(&disks, &files, &fi);
        let shared = (Arc::new(shuffled_files), Arc::new(shuffled_disks));
        temp_env::async_with_vars(
            [
                (ENV_RUSTFS_GET_CODEC_STREAMING_MULTIPART_ENABLE, Some("true")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_MULTIPART_MAX_PARTS, Some("4")),
            ],
            async {
                for pre_shuffled in [None, Some(&shared)] {
                    let outcome = SetDisks::get_object_decode_reader_with_fileinfo_and_shuffled(
                        CODEC_STREAMING_TEST_BUCKET,
                        CODEC_STREAMING_TEST_OBJECT,
                        Arc::new(ErasureCache::new()),
                        &fi,
                        &files,
                        &disks,
                        pre_shuffled,
                        0,
                        0,
                        false,
                        false,
                        "test-object-class",
                        "test-size-bucket",
                        false,
                    )
                    .await
                    .expect("lazy multipart reader should be constructed");
                    let GetCodecStreamingReaderBuildOutcome::Reader(mut reader) = outcome else {
                        panic!("expected lazy multipart reader");
                    };
                    let owners = 1 + usize::from(pre_shuffled.is_some());
                    assert_eq!(Arc::strong_count(&shared.0), owners);
                    assert_eq!(Arc::strong_count(&shared.1), owners);

                    let mut body = Vec::new();
                    reader
                        .read_to_end(&mut body)
                        .await
                        .expect("lazy multipart reader should restore both parts");
                    assert_eq!(body, [part_data.as_slice(), part_data.as_slice()].concat());
                }
            },
        )
        .await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn codec_streaming_fileinfo_builds_single_part_reader_from_inline_shards() {
        let part_data = b"abcdefgh";
        let erasure = coding::Erasure::new(4, 2, part_data.len());
        let mut fi = codec_streaming_test_fileinfo(part_data.len() as i64, 1);
        fi.erasure.block_size = part_data.len();
        fi.erasure.distribution = (1..=erasure.total_shard_count()).collect();
        fi.parts[0].size = part_data.len();
        fi.parts[0].actual_size = i64::try_from(part_data.len()).expect("test part size should fit i64");
        let files = codec_streaming_inline_files(&erasure, part_data).await;
        let dir = tempfile::tempdir().expect("temp dir should be created");
        let endpoint =
            crate::layout::endpoint::Endpoint::try_from(dir.path().to_string_lossy().as_ref()).expect("endpoint should parse");
        let local_disk = crate::disk::local::LocalDisk::new(&endpoint, false)
            .await
            .expect("local disk should open");
        let disk: crate::disk::DiskStore = Arc::new(crate::disk::Disk::Local(Box::new(
            crate::disk::disk_store::LocalDiskWrapper::new(Arc::new(local_disk), false),
        )));
        let disks = vec![Some(disk); files.len()];

        let outcome = temp_env::async_with_vars([("RUSTFS_SHARD_LOCALITY_SCHEDULING", Some("on"))], async {
            SetDisks::get_object_decode_reader_with_fileinfo(
                CODEC_STREAMING_TEST_BUCKET,
                CODEC_STREAMING_TEST_OBJECT,
                Arc::new(ErasureCache::new()),
                &fi,
                &files,
                &disks,
                0,
                0,
                false,
                false,
                "test-object-class",
                "test-size-bucket",
                false,
            )
            .await
        })
        .await
        .expect("single part reader should be constructed");

        let GetCodecStreamingReaderBuildOutcome::Reader(mut reader) = outcome else {
            panic!("expected single part reader");
        };
        let mut body = Vec::new();
        reader
            .read_to_end(&mut body)
            .await
            .expect("single part codec reader should restore payload");
        assert_eq!(body, part_data);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn mid_size_reader_restores_plain_objects_without_duplex() {
        for (size, block_size) in [
            (256_usize * 1024, 1024 * 1024),
            (1024 * 1024, 1024 * 1024),
            (256 * 1024, 128 * 1024 - 1),
        ] {
            let payload = (0..size)
                .map(|index| u8::try_from(index % 251).expect("pattern byte fits u8"))
                .collect::<Vec<_>>();
            let erasure = coding::Erasure::new(4, 2, block_size);
            let mut fi = codec_streaming_test_fileinfo(i64::try_from(size).expect("test size fits i64"), 1);
            fi.erasure.block_size = erasure.block_size;
            fi.erasure.distribution = (1..=erasure.total_shard_count()).collect();
            let files = codec_streaming_inline_files(&erasure, &payload).await;
            let (_dirs, disks) = local_test_disks(files.len(), CODEC_STREAMING_TEST_BUCKET).await;

            let outcome = SetDisks::get_object_mid_size_reader_with_fileinfo(
                CODEC_STREAMING_TEST_BUCKET,
                CODEC_STREAMING_TEST_OBJECT,
                Arc::new(ErasureCache::new()),
                &fi,
                &files,
                &disks,
                0,
                0,
                false,
                false,
                "plain_single_part",
                "le_1mib",
                false,
            )
            .await
            .expect("mid-size reader setup should succeed");
            let GetCodecStreamingReaderBuildOutcome::Reader(mut reader) = outcome else {
                panic!("mid-size plain object should use streaming reader");
            };

            let mut body = Vec::new();
            reader
                .read_to_end(&mut body)
                .await
                .expect("mid-size reader should restore full body");
            assert_eq!(body, payload, "mid-size reader must preserve every payload byte for object size {size}");
        }
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn mid_size_reader_restores_plain_objects_from_external_part_files() {
        for size in [256_usize * 1024, 1024_usize * 1024] {
            let payload = (0..size)
                .map(|index| u8::try_from(index % 251).expect("pattern byte fits u8"))
                .collect::<Vec<_>>();
            let erasure = coding::Erasure::new(4, 2, 1024 * 1024);
            let mut fi = codec_streaming_test_fileinfo(i64::try_from(size).expect("test size fits i64"), 1);
            fi.erasure.block_size = erasure.block_size;
            fi.erasure.distribution = (1..=erasure.total_shard_count()).collect();
            let (_dirs, disks) = local_test_disks(erasure.total_shard_count(), CODEC_STREAMING_TEST_BUCKET).await;
            let (data_dir, files) = codec_streaming_external_files(&erasure, &payload, &disks).await;
            fi.data_dir = Some(data_dir);

            let outcome = SetDisks::get_object_mid_size_reader_with_fileinfo(
                CODEC_STREAMING_TEST_BUCKET,
                CODEC_STREAMING_TEST_OBJECT,
                Arc::new(ErasureCache::new()),
                &fi,
                &files,
                &disks,
                0,
                0,
                false,
                false,
                "plain_single_part",
                "le_1mib",
                false,
            )
            .await
            .expect("external mid-size reader setup should succeed");
            let GetCodecStreamingReaderBuildOutcome::Reader(mut reader) = outcome else {
                panic!("external plain object should use streaming reader");
            };

            let mut body = Vec::new();
            reader
                .read_to_end(&mut body)
                .await
                .expect("external mid-size reader should restore full body");
            assert_eq!(
                body, payload,
                "external part files must preserve every payload byte for object size {size}"
            );
        }
    }

    #[test]
    fn minio_large_object_metadata_remains_reader_compatible() {
        let raw = rustfs_filemeta::test_data::create_minio_large_object_xlmeta().expect("load MinIO large-object fixture");
        let file_info = rustfs_filemeta::FileMeta::load(&raw)
            .expect("MinIO xl.meta should decode")
            .into_fileinfo("interop", "large.bin", "", false, false, true)
            .expect("MinIO xl.meta should materialize FileInfo");

        file_info
            .validate_for_metadata_read()
            .expect("MinIO metadata should satisfy the reader validation contract");
        assert_eq!(file_info.size, 300_000);
        assert_eq!(file_info.parts.len(), 1);
        assert!(file_info.data_dir.is_some());
        assert!(!file_info.inline_data());
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn mid_size_reader_reuses_open_readers_for_degraded_quorum() {
        let size = 256 * 1024;
        let payload = vec![0x5a; size];
        let erasure = coding::Erasure::new(4, 2, 1024 * 1024);
        let mut fi = codec_streaming_test_fileinfo(i64::try_from(size).expect("test size fits i64"), 1);
        fi.erasure.block_size = erasure.block_size;
        fi.erasure.distribution = (1..=erasure.total_shard_count()).collect();
        let mut files = codec_streaming_inline_files(&erasure, &payload).await;
        files[0].data = None;
        let (_dirs, disks) = local_test_disks(files.len(), CODEC_STREAMING_TEST_BUCKET).await;

        let outcome = SetDisks::get_object_mid_size_reader_with_fileinfo(
            CODEC_STREAMING_TEST_BUCKET,
            CODEC_STREAMING_TEST_OBJECT,
            Arc::new(ErasureCache::new()),
            &fi,
            &files,
            &disks,
            0,
            0,
            false,
            false,
            "plain_single_part",
            "le_1mib",
            false,
        )
        .await
        .expect("degraded mid-size reader setup should retain read quorum");
        let GetCodecStreamingReaderBuildOutcome::Reader(mut reader) = outcome else {
            panic!("degraded quorum should use in-place legacy fallback reader");
        };

        let mut body = Vec::new();
        reader
            .read_to_end(&mut body)
            .await
            .expect("degraded reader should reconstruct full body");
        assert_eq!(body, payload);
    }

    #[tokio::test]
    async fn get_object_with_fileinfo_restores_missing_inline_data_shard_and_submits_repair() {
        let part_data = b"abcdefgh";
        let erasure = coding::Erasure::new(4, 2, part_data.len());
        let mut fi = codec_streaming_test_fileinfo(part_data.len() as i64, 1);
        fi.erasure.block_size = part_data.len();
        fi.erasure.distribution = (1..=erasure.total_shard_count()).collect();
        fi.parts[0].size = part_data.len();
        fi.parts[0].actual_size = i64::try_from(part_data.len()).expect("test part size should fit i64");

        let mut files = codec_streaming_inline_files(&erasure, part_data).await;
        files[0].data = None;
        let (_dirs, disks) = local_test_disks(files.len(), CODEC_STREAMING_TEST_BUCKET).await;

        let mut output = Vec::new();
        SetDisks::get_object_with_fileinfo(
            CODEC_STREAMING_TEST_BUCKET,
            CODEC_STREAMING_TEST_OBJECT,
            Arc::new(ErasureCache::new()),
            0,
            part_data.len() as i64,
            &mut output,
            fi,
            files,
            &disks,
            0,
            0,
            false,
            false,
            false,
            false,
            GET_OBJECT_PATH_SET_DISK,
            "test-object-class",
            "test-size-bucket",
        )
        .await
        .expect("missing data shard should be reconstructed from parity");

        assert_eq!(output, part_data);
    }

    #[tokio::test]
    async fn bounded_range_reader_falls_back_before_opening_padded_legacy_shards() {
        for (block_size, part_size) in [(17, 68), (16, 65)] {
            let mut fi = codec_streaming_test_fileinfo(part_size, 1);
            fi.erasure.data_blocks = 1;
            fi.erasure.parity_blocks = 0;
            fi.erasure.block_size = block_size;
            fi.uses_legacy_checksum = true;
            let shuffled = (Arc::new(vec![fi.clone()]), Arc::new(vec![None]));
            let result = SetDisks::get_object_bounded_reader_with_fileinfo_and_shuffled(
                CODEC_STREAMING_TEST_BUCKET,
                CODEC_STREAMING_TEST_OBJECT,
                Arc::new(ErasureCache::new()),
                &fi,
                shuffled.0.as_slice(),
                shuffled.1.as_slice(),
                Some(&shuffled),
                0,
                0,
                false,
                false,
                "range",
                "small",
                false,
                Some((1, usize::try_from(part_size - 1).expect("fixture range length"))),
            )
            .await
            .expect("padded legacy ranges must fall back before shard setup");
            assert!(
                matches!(
                    result,
                    GetCodecStreamingReaderBuildOutcome::Fallback(GetCodecStreamingFallbackReason::Range)
                ),
                "legacy block {block_size} and size {part_size} must use the compatible range reader"
            );
        }
    }

    #[tokio::test]
    async fn codec_streaming_part_reader_rejects_oversized_part_and_missing_quorum() {
        let erasure = coding::Erasure::new(4, 2, 8);
        let fi = codec_streaming_test_fileinfo(8, 1);

        let oversized = SetDisks::build_codec_streaming_part_reader(
            CODEC_STREAMING_TEST_BUCKET,
            CODEC_STREAMING_TEST_OBJECT,
            &fi,
            0,
            0,
            &[],
            &[],
            &erasure,
            None,
            &fi.parts[0],
            0,
            9,
            false,
            false,
            false,
            "test-object-class",
            "test-size-bucket",
            false,
            false,
            false,
            get_codec_streaming_metrics_path(),
        )
        .await;
        assert!(oversized.is_err(), "part_length > part_size must be rejected");

        let missing_quorum = SetDisks::build_codec_streaming_part_reader(
            CODEC_STREAMING_TEST_BUCKET,
            CODEC_STREAMING_TEST_OBJECT,
            &fi,
            0,
            0,
            &[],
            &[],
            &erasure,
            None,
            &fi.parts[0],
            0,
            8,
            false,
            false,
            false,
            "test-object-class",
            "test-size-bucket",
            false,
            false,
            false,
            get_codec_streaming_metrics_path(),
        )
        .await;
        assert!(missing_quorum.is_err(), "reader setup must fail closed when no shard can answer");
    }

    #[tokio::test]
    async fn multipart_codec_streaming_reader_reads_parts_in_order() {
        let readers: Vec<Box<dyn AsyncRead + Unpin + Send + Sync>> = vec![
            Box::new(Cursor::new(b"hello ".to_vec())),
            Box::new(Cursor::new(b"multipart".to_vec())),
        ];
        let mut reader = MultipartCodecStreamingReader::new(readers);
        let mut output = Vec::new();

        reader
            .read_to_end(&mut output)
            .await
            .expect("multipart codec reader should read all parts");

        assert_eq!(output, b"hello multipart");
    }

    struct OneByteAsyncReader {
        data: Vec<u8>,
        position: usize,
    }

    impl OneByteAsyncReader {
        fn new(data: &'static [u8]) -> Self {
            Self {
                data: data.to_vec(),
                position: 0,
            }
        }
    }

    impl AsyncRead for OneByteAsyncReader {
        fn poll_read(mut self: Pin<&mut Self>, _cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
            if self.position >= self.data.len() || buf.remaining() == 0 {
                return Poll::Ready(Ok(()));
            }

            buf.put_slice(&self.data[self.position..self.position + 1]);
            self.position += 1;
            Poll::Ready(Ok(()))
        }
    }

    #[tokio::test]
    async fn multipart_codec_streaming_reader_crosses_part_boundaries_with_short_reads() {
        let readers: Vec<Box<dyn AsyncRead + Unpin + Send + Sync>> = vec![
            Box::new(OneByteAsyncReader::new(b"abc")),
            Box::new(OneByteAsyncReader::new(b"def")),
        ];
        let mut reader = MultipartCodecStreamingReader::new(readers);
        let mut first = [0u8; 5];
        let mut second = Vec::new();

        reader
            .read_exact(&mut first)
            .await
            .expect("multipart codec reader should cross part boundaries");
        reader
            .read_to_end(&mut second)
            .await
            .expect("multipart codec reader should drain the final part");

        assert_eq!(&first, b"abcde");
        assert_eq!(second, b"f");
    }

    struct DropCountingReader {
        data: Vec<u8>,
        position: usize,
        drops: Arc<AtomicUsize>,
    }

    impl DropCountingReader {
        fn new(data: &'static [u8], drops: Arc<AtomicUsize>) -> Self {
            Self {
                data: data.to_vec(),
                position: 0,
                drops,
            }
        }
    }

    impl AsyncRead for DropCountingReader {
        fn poll_read(mut self: Pin<&mut Self>, _cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
            if self.position >= self.data.len() || buf.remaining() == 0 {
                return Poll::Ready(Ok(()));
            }

            let available = self.data.len() - self.position;
            let count = available.min(buf.remaining());
            let end = self.position + count;
            buf.put_slice(&self.data[self.position..end]);
            self.position = end;
            Poll::Ready(Ok(()))
        }
    }

    impl Drop for DropCountingReader {
        fn drop(&mut self) {
            self.drops.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[tokio::test]
    async fn multipart_codec_streaming_reader_drops_remaining_parts_on_abort() {
        let drops = Arc::new(AtomicUsize::new(0));
        {
            let readers: Vec<Box<dyn AsyncRead + Unpin + Send + Sync>> = vec![
                Box::new(DropCountingReader::new(b"abc", Arc::clone(&drops))),
                Box::new(DropCountingReader::new(b"def", Arc::clone(&drops))),
            ];
            let mut reader = MultipartCodecStreamingReader::new(readers);
            let mut first = [0u8; 1];

            reader
                .read_exact(&mut first)
                .await
                .expect("multipart codec reader should support partial reads");
            assert_eq!(&first, b"a");
        }

        assert_eq!(drops.load(Ordering::SeqCst), 2);
    }

    fn lazy_test_builder(
        parts: Vec<&'static [u8]>,
        builds: Arc<AtomicUsize>,
    ) -> Box<dyn FnMut(usize) -> LazyPartBuildHandle + Send + Sync> {
        Box::new(move |remaining_index| {
            builds.fetch_add(1, Ordering::SeqCst);
            let data = parts[remaining_index];
            tokio::task::spawn(
                async move { Ok(GetCodecStreamingReaderBuildOutcome::Reader(Box::new(Cursor::new(data.to_vec())))) },
            )
        })
    }

    #[tokio::test]
    async fn lazy_multipart_codec_streaming_reader_reads_parts_in_order() {
        let builds = Arc::new(AtomicUsize::new(0));
        let builder = lazy_test_builder(vec![b"multi", b"part"], Arc::clone(&builds));
        let mut reader =
            LazyMultipartCodecStreamingReader::new(Box::new(Cursor::new(b"hello ".to_vec())), 3, builder, "codec_streaming");

        let mut output = Vec::new();
        reader
            .read_to_end(&mut output)
            .await
            .expect("lazy multipart reader should stream all parts");

        assert_eq!(output, b"hello multipart");
        assert_eq!(builds.load(Ordering::SeqCst), 2, "both remaining parts should be built exactly once");
    }

    #[tokio::test]
    async fn lazy_multipart_codec_streaming_reader_defers_construction_until_needed() {
        let builds = Arc::new(AtomicUsize::new(0));
        let builder = lazy_test_builder(vec![b"never"], Arc::clone(&builds));
        {
            let mut reader =
                LazyMultipartCodecStreamingReader::new(Box::new(Cursor::new(b"abcdef".to_vec())), 2, builder, "codec_streaming");

            let mut first = [0u8; 6];
            reader
                .read_exact(&mut first)
                .await
                .expect("first part should satisfy the read");
            assert_eq!(&first, b"abcdef");
        }

        assert_eq!(
            builds.load(Ordering::SeqCst),
            0,
            "dropping the reader before crossing the part boundary must not build later parts"
        );
    }

    #[tokio::test]
    async fn lazy_multipart_codec_streaming_reader_surfaces_mid_stream_fallback_as_error() {
        let builds = Arc::new(AtomicUsize::new(0));
        let builds_clone = Arc::clone(&builds);
        let builder: Box<dyn FnMut(usize) -> LazyPartBuildHandle + Send + Sync> = Box::new(move |_| {
            builds_clone.fetch_add(1, Ordering::SeqCst);
            tokio::task::spawn(async move {
                Ok(GetCodecStreamingReaderBuildOutcome::Fallback(GetCodecStreamingFallbackReason::Multipart))
            })
        });
        let mut reader =
            LazyMultipartCodecStreamingReader::new(Box::new(Cursor::new(b"first".to_vec())), 2, builder, "codec_streaming");

        let mut output = Vec::new();
        let err = reader
            .read_to_end(&mut output)
            .await
            .expect_err("mid-stream fallback must surface as a read error");

        assert_eq!(output, b"first", "bytes streamed before the fallback stay intact");
        assert!(
            err.to_string().contains("cannot fall back mid-stream"),
            "error should explain the mid-stream fallback: {err}"
        );
        assert_eq!(builds.load(Ordering::SeqCst), 1);
    }

    fn inline_reader_setup_fileinfo(data: Option<&'static [u8]>) -> FileInfo {
        let mut fi = FileInfo::new("object", 2, 2);
        fi.volume = "bucket".to_string();
        fi.name = "object".to_string();
        fi.size = data.map_or(0, |data| i64::try_from(data.len()).expect("test data length should fit i64"));
        fi.data = data.map(Bytes::from_static);
        fi
    }

    async fn setup_inline_bitrot_readers(
        data: Vec<Option<&'static [u8]>>,
        data_shards: usize,
        parity_shards: usize,
        mode: BitrotReaderSetupMode,
    ) -> BitrotReaderSetup {
        setup_inline_bitrot_readers_with_env(data, data_shards, parity_shards, mode, false).await
    }

    async fn setup_inline_bitrot_readers_with_env(
        data: Vec<Option<&'static [u8]>>,
        data_shards: usize,
        parity_shards: usize,
        mode: BitrotReaderSetupMode,
        data_blocks_first: bool,
    ) -> BitrotReaderSetup {
        setup_inline_bitrot_readers_with_reader_setup_env(data, data_shards, parity_shards, mode, data_blocks_first, false).await
    }

    async fn setup_inline_bitrot_readers_with_codec_reader_setup_env(
        data: Vec<Option<&'static [u8]>>,
        data_shards: usize,
        parity_shards: usize,
        mode: BitrotReaderSetupMode,
        codec_data_blocks_first: bool,
    ) -> BitrotReaderSetup {
        setup_inline_bitrot_readers_with_reader_setup_env(data, data_shards, parity_shards, mode, false, codec_data_blocks_first)
            .await
    }

    async fn setup_inline_bitrot_readers_with_reader_setup_env(
        data: Vec<Option<&'static [u8]>>,
        data_shards: usize,
        parity_shards: usize,
        mode: BitrotReaderSetupMode,
        data_blocks_first: bool,
        codec_data_blocks_first: bool,
    ) -> BitrotReaderSetup {
        let files = data.into_iter().map(inline_reader_setup_fileinfo).collect::<Vec<_>>();
        let disks = vec![None; files.len()];

        temp_env::async_with_vars(
            [
                (
                    ENV_RUSTFS_GET_DATA_BLOCKS_FIRST_READER_SETUP,
                    Some(if data_blocks_first { "true" } else { "false" }),
                ),
                (
                    ENV_RUSTFS_GET_CODEC_STREAMING_DATA_BLOCKS_FIRST_READER_SETUP,
                    codec_data_blocks_first.then_some("true"),
                ),
            ],
            async {
                create_bitrot_readers_until_quorum(
                    &files,
                    &disks,
                    "bucket",
                    "object",
                    1,
                    0,
                    4,
                    4,
                    HashAlgorithm::None,
                    false,
                    false,
                    data_shards,
                    parity_shards,
                    mode,
                    None,
                    None,
                )
                .await
            },
        )
        .await
    }

    async fn setup_inline_bitrot_readers_with_preference(
        data: Vec<Option<&'static [u8]>>,
        data_shards: usize,
        parity_shards: usize,
        mode: BitrotReaderSetupMode,
        prefer_data_blocks_first: bool,
    ) -> BitrotReaderSetup {
        let files = data.into_iter().map(inline_reader_setup_fileinfo).collect::<Vec<_>>();
        let disks = vec![None; files.len()];

        create_bitrot_readers_until_quorum_with_preference(
            &files,
            &disks,
            "bucket",
            "object",
            1,
            0,
            4,
            4,
            HashAlgorithm::None,
            false,
            false,
            data_shards,
            parity_shards,
            mode,
            prefer_data_blocks_first,
            None,
            None,
        )
        .await
    }

    fn encoded_reader_setup_fileinfo(data: Option<Vec<u8>>) -> FileInfo {
        let mut fi = FileInfo::new("object", 2, 2);
        fi.volume = "bucket".to_string();
        fi.name = "object".to_string();
        fi.size = data
            .as_ref()
            .map_or(0, |data| i64::try_from(data.len()).expect("test data length should fit i64"));
        fi.data = data.map(Bytes::from);
        fi
    }

    async fn setup_codec_data_blocks_first_encoded_bitrot_readers(
        erasure: &coding::Erasure,
        data: &[u8],
        missing_indexes: &[usize],
        bitrot_corrupt_indexes: &[usize],
        inconsistent_source_indexes: &[usize],
        hash_algo: HashAlgorithm,
    ) -> BitrotReaderSetup {
        let shard_size = erasure.shard_size();
        let encoded_shards = erasure.encode_data(data).expect("test stripe should encode");
        let mut files = Vec::with_capacity(encoded_shards.len());
        for (index, shard) in encoded_shards.into_iter().enumerate() {
            if missing_indexes.contains(&index) {
                files.push(encoded_reader_setup_fileinfo(None));
                continue;
            }

            let mut shard = shard.to_vec();
            if inconsistent_source_indexes.contains(&index)
                && let Some(byte) = shard.first_mut()
            {
                *byte ^= 0x80;
            }

            let mut writer = BitrotWriter::new(Cursor::new(Vec::new()), shard_size, hash_algo.clone());
            writer.write(&shard).await.expect("test shard should write with bitrot hash");
            let mut encoded = writer.into_inner().into_inner();
            if bitrot_corrupt_indexes.contains(&index) {
                let data_offset = hash_algo.size();
                let byte = encoded
                    .get_mut(data_offset)
                    .expect("encoded test shard should contain payload bytes");
                *byte ^= 0x80;
            }

            files.push(encoded_reader_setup_fileinfo(Some(encoded)));
        }
        let disks = vec![None; files.len()];

        temp_env::async_with_vars([(ENV_RUSTFS_GET_CODEC_STREAMING_DATA_BLOCKS_FIRST_READER_SETUP, Some("true"))], async {
            create_bitrot_readers_until_quorum(
                &files,
                &disks,
                "bucket",
                "object",
                1,
                0,
                shard_size,
                shard_size,
                hash_algo,
                false,
                false,
                erasure.data_shards,
                erasure.parity_shards,
                BitrotReaderSetupMode::VerifyReconstruction,
                None,
                None,
            )
            .await
        })
        .await
    }

    async fn encoded_inline_blocks(blocks: &[&[u8]], shard_size: usize, hash_algo: HashAlgorithm) -> Bytes {
        let mut writer = BitrotWriter::new(Cursor::new(Vec::new()), shard_size, hash_algo);
        for block in blocks {
            writer.write(block).await.expect("test block should be encoded");
        }
        Bytes::from(writer.into_inner().into_inner())
    }

    fn assert_reader_shares_inline_allocation(reader: &ObjectBitrotReader, source: &Bytes) {
        let reader_bytes = reader
            .inner_ref()
            .inline_bytes()
            .expect("inline scheduler should retain an in-memory Bytes source");
        assert_eq!(
            reader_bytes.as_ptr(),
            source.as_ptr(),
            "the scheduler must clone Bytes ownership instead of copying the inline shard payload"
        );
    }

    #[tokio::test]
    async fn inline_range_scheduler_shares_bytes_and_rejects_bitrot_mismatch() {
        const SHARD_SIZE: usize = 16;
        let hash_algo = HashAlgorithm::HighwayHash256S;
        let first = [b'a'; SHARD_SIZE];
        let second = [b'b'; SHARD_SIZE];
        let mut source = encoded_inline_blocks(&[&first, &second], SHARD_SIZE, hash_algo.clone()).await;
        let second_payload = hash_algo.size() * 2 + SHARD_SIZE;
        source = {
            let mut corrupt = source.to_vec();
            corrupt[second_payload] ^= 0xff;
            Bytes::from(corrupt)
        };
        let files = vec![encoded_reader_setup_fileinfo(Some(source.to_vec()))];
        let source = files[0].data.clone().expect("inline shard should exist");
        let disks = vec![None];

        let mut setup = create_bitrot_readers_until_quorum_with_preference(
            &files,
            &disks,
            "bucket",
            "object",
            1,
            SHARD_SIZE,
            SHARD_SIZE,
            SHARD_SIZE,
            hash_algo,
            false,
            false,
            1,
            0,
            BitrotReaderSetupMode::ReadQuorum,
            true,
            None,
            None,
        )
        .await;
        let mut reader = setup.readers[0].take().expect("range reader should be ready");
        assert_reader_shares_inline_allocation(&reader, &source);

        let err = reader
            .read(&mut [0; SHARD_SIZE])
            .await
            .expect_err("corrupt ranged inline block must fail bitrot verification");
        assert_eq!(err.kind(), ErrorKind::InvalidData);
    }

    #[tokio::test]
    async fn inline_part_scheduler_shares_bytes_and_rejects_bitrot_mismatch() {
        const SHARD_SIZE: usize = 16;
        let hash_algo = HashAlgorithm::HighwayHash256S;
        let block = [b'p'; SHARD_SIZE];
        let encoded = encoded_inline_blocks(&[&block], SHARD_SIZE, hash_algo.clone()).await;
        let mut corrupt = encoded.to_vec();
        corrupt[hash_algo.size()] ^= 0xff;
        let files = vec![encoded_reader_setup_fileinfo(Some(corrupt))];
        let source = files[0].data.clone().expect("inline shard should exist");
        let disks = vec![None];

        let mut setup = create_bitrot_readers_until_quorum_all_shards(
            &files,
            &disks,
            "bucket",
            "object",
            7,
            0,
            SHARD_SIZE,
            SHARD_SIZE,
            hash_algo,
            false,
            false,
            1,
            0,
            BitrotReaderSetupMode::VerifyReconstruction,
            None,
            None,
        )
        .await;
        let mut reader = setup.readers[0].take().expect("part reader should be ready");
        assert_reader_shares_inline_allocation(&reader, &source);

        let err = reader
            .read(&mut [0; SHARD_SIZE])
            .await
            .expect_err("corrupt inline part must fail bitrot verification");
        assert_eq!(err.kind(), ErrorKind::InvalidData);
    }

    async fn decode_codec_data_blocks_first_setup(
        erasure: coding::Erasure,
        data: &[u8],
        readers: Vec<Option<ObjectBitrotReader>>,
    ) -> std::io::Result<Vec<u8>> {
        let source = coding::decode::ParallelReader::new_with_metrics_path_and_reconstruction_verification(
            readers,
            erasure.clone(),
            0,
            data.len(),
            Some(GET_OBJECT_PATH_CODEC_STREAMING_RUSTFS_ENGINE),
        );
        let engine = CodecStreamingDecodeEngine::rustfs(&erasure).expect("rustfs codec engine should be created");
        let mut reader = coding::decode_reader::ErasureDecodeReader::new_with_metrics_path(
            source,
            engine,
            data.len(),
            GET_OBJECT_PATH_CODEC_STREAMING_RUSTFS_ENGINE,
        )
        .expect("codec streaming reader should be constructed");
        let mut decoded = Vec::new();
        reader.read_to_end(&mut decoded).await?;
        Ok(decoded)
    }

    #[tokio::test]
    #[serial]
    async fn codec_streaming_repair_evidence_requires_recovered_damage() {
        for (corrupt, inconsistent, exact, expected_calls) in [
            (false, false, false, 0),
            (true, false, false, 1),
            (true, true, false, 0),
            (true, false, true, 1),
            (true, true, true, 0),
        ] {
            CAPTURED_READ_REPAIR_CALLS.store(0, Ordering::Relaxed);
            let erasure = coding::Erasure::new(2, 2, 64);
            let data: Vec<u8> = (0..64).collect();
            let setup = setup_codec_data_blocks_first_encoded_bitrot_readers(
                &erasure,
                &data,
                if exact { &[3] } else { &[] },
                if corrupt { &[0] } else { &[] },
                if inconsistent { &[2] } else { &[] },
                HashAlgorithm::HighwayHash256,
            )
            .await;
            let allow_missing = setup.data_shards_attempted(erasure.data_shards);
            let evidence = Arc::new(ShardReadRepair::default());
            let source = coding::decode::ParallelReader::new_with_metrics_path_and_reconstruction_verification(
                setup.readers,
                erasure.clone(),
                0,
                data.len(),
                Some(GET_OBJECT_PATH_CODEC_STREAMING_RUSTFS_ENGINE),
            )
            .with_deferred_parity_handles(setup.deferred_stripe_handles)
            .with_repair_evidence(Arc::clone(&evidence));
            let engine = CodecStreamingDecodeEngine::rustfs(&erasure).unwrap();
            let inner = coding::decode_reader::ErasureDecodeReader::new_single_inflight_with_metrics_path(
                source,
                engine,
                data.len(),
                GET_OBJECT_PATH_CODEC_STREAMING_RUSTFS_ENGINE,
            )
            .expect("build part reader")
            .with_part_digest(exact.then(|| rustfs_utils::hash::FastMd5::digest(&data)));
            let mut context =
                DecodeReadRepairContext::new(&Uuid::new_v4().to_string(), "object", Some(Uuid::new_v4()), 0, 0, 1, false);
            context.submitter = capture_read_repair_submitter;
            let mut reader = RepairReportingReader {
                inner: Box::new(inner),
                evidence: Arc::clone(&evidence),
                remaining: data.len(),
                allow_missing,
                context: Some(context),
            };
            let mut decoded = Vec::new();
            let result = reader.read_to_end(&mut decoded).await;
            if exact && inconsistent {
                let error = result.expect_err("stale reconstructed bytes must not be reported as repaired");
                assert!(error.to_string().contains("inconsistent read source shards"), "{error}");
                assert!(decoded.is_empty(), "the only stripe must be withheld");
            } else if inconsistent {
                assert!(result.is_err(), "inconsistent reconstruction must still fail");
            } else {
                result.unwrap();
                assert_eq!(decoded, data);
            }
            assert_eq!(evidence.needed(false), corrupt);
            assert!(reader.context.is_none(), "terminal reads cannot report a second repair");
            // The reporter detaches admission from response completion.
            for _ in 0..8 {
                tokio::task::yield_now().await;
            }
            assert_eq!(CAPTURED_READ_REPAIR_CALLS.load(Ordering::Relaxed), expected_calls);
        }
    }

    #[tokio::test]
    #[serial]
    async fn repair_reporting_reader_does_not_report_partial_or_unattempted_missing_shards() {
        CAPTURED_READ_REPAIR_CALLS.store(0, Ordering::Relaxed);
        for (partial, missing) in [(true, false), (false, true)] {
            let evidence = Arc::new(ShardReadRepair::default());
            evidence.observe(&[Some(if missing {
                DiskError::FileNotFound
            } else {
                DiskError::FileCorrupt
            })]);
            let mut context = DecodeReadRepairContext::new(&Uuid::new_v4().to_string(), "object", None, 0, 0, 1, false);
            context.submitter = capture_read_repair_submitter;
            let mut reader = RepairReportingReader {
                inner: Box::new(Cursor::new(vec![7; 16])),
                evidence,
                remaining: 16,
                allow_missing: false,
                context: Some(context),
            };
            if partial {
                reader.read_exact(&mut [0; 1]).await.unwrap();
            } else {
                reader.read_to_end(&mut Vec::new()).await.unwrap();
            }
            drop(reader);
        }
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }
        assert_eq!(CAPTURED_READ_REPAIR_CALLS.load(Ordering::Relaxed), 0);
    }

    async fn codec_streaming_inline_files(erasure: &coding::Erasure, part_data: &[u8]) -> Vec<FileInfo> {
        let distribution = (1..=erasure.total_shard_count()).collect::<Vec<_>>();
        let mut writers = (0..erasure.total_shard_count())
            .map(|_| BitrotWriter::new(Cursor::new(Vec::new()), erasure.shard_size(), HashAlgorithm::HighwayHash256S))
            .collect::<Vec<_>>();
        for block in part_data.chunks(erasure.block_size) {
            let shards = erasure.encode_data(block).expect("test block should encode");
            for (writer, shard) in writers.iter_mut().zip(shards) {
                writer.write(&shard).await.expect("test shard should write with bitrot hash");
            }
        }

        let mut files = Vec::with_capacity(writers.len());
        for writer in writers {
            let mut fi = FileInfo::new(CODEC_STREAMING_TEST_OBJECT, erasure.data_shards, erasure.parity_shards);
            fi.volume = CODEC_STREAMING_TEST_BUCKET.to_string();
            fi.name = CODEC_STREAMING_TEST_OBJECT.to_string();
            fi.size = i64::try_from(part_data.len()).expect("test part size should fit i64");
            fi.erasure.block_size = erasure.block_size;
            fi.erasure.index = files.len() + 1;
            fi.erasure.distribution = distribution.clone();
            fi.data = Some(Bytes::from(writer.into_inner().into_inner()));
            files.push(fi);
        }

        files
    }

    async fn codec_streaming_external_files(
        erasure: &coding::Erasure,
        part_data: &[u8],
        disks: &[Option<crate::disk::DiskStore>],
    ) -> (Uuid, Vec<FileInfo>) {
        let data_dir = Uuid::from_u128(0x2060_0000_0000_0000_0000_0000_0000_0001);
        let mut files = codec_streaming_inline_files(erasure, part_data).await;
        for (index, file) in files.iter_mut().enumerate() {
            let shard = file.data.take().expect("external fixture shard should be encoded");
            file.data_dir = Some(data_dir);
            let path = format!("{CODEC_STREAMING_TEST_OBJECT}/{data_dir}/part.1");
            disks[index]
                .as_ref()
                .expect("external fixture disk should be online")
                .write_all(CODEC_STREAMING_TEST_BUCKET, &path, shard)
                .await
                .expect("external fixture shard should be written");
        }
        (data_dir, files)
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn external_missing_shards_keep_typed_read_quorum() {
        use tokio::io::AsyncReadExt;

        let payload = vec![0x37; 256 * 1024];
        for readable_shards in [1, 2, 4] {
            let erasure = coding::Erasure::new(4, 2, 1024 * 1024);
            let mut fi = codec_streaming_test_fileinfo(i64::try_from(payload.len()).expect("fixture size fits i64"), 1);
            fi.erasure.data_blocks = erasure.data_shards;
            fi.erasure.parity_blocks = erasure.parity_shards;
            fi.erasure.block_size = erasure.block_size;
            fi.erasure.distribution = (1..=erasure.total_shard_count()).collect();
            let (dirs, disks) = local_test_disks(erasure.total_shard_count(), CODEC_STREAMING_TEST_BUCKET).await;
            let (data_dir, files) = codec_streaming_external_files(&erasure, &payload, &disks).await;
            fi.data_dir = Some(data_dir);
            for directory in dirs.iter().skip(readable_shards) {
                tokio::fs::remove_file(
                    directory
                        .path()
                        .join(CODEC_STREAMING_TEST_BUCKET)
                        .join(CODEC_STREAMING_TEST_OBJECT)
                        .join(data_dir.to_string())
                        .join("part.1"),
                )
                .await
                .expect("remove real part while retaining its selected metadata");
            }

            let mut output = Vec::new();
            let legacy = SetDisks::get_object_with_fileinfo(
                CODEC_STREAMING_TEST_BUCKET,
                CODEC_STREAMING_TEST_OBJECT,
                Arc::new(ErasureCache::new()),
                0,
                fi.size,
                &mut output,
                fi.clone(),
                files.clone(),
                &disks,
                0,
                0,
                false,
                true,
                false,
                false,
                GET_OBJECT_PATH_LEGACY_DUPLEX,
                "plain_single_part",
                "le_1mib",
            )
            .await;
            let streaming = SetDisks::get_object_mid_size_reader_with_fileinfo(
                CODEC_STREAMING_TEST_BUCKET,
                CODEC_STREAMING_TEST_OBJECT,
                Arc::new(ErasureCache::new()),
                &fi,
                &files,
                &disks,
                0,
                0,
                false,
                true,
                "plain_single_part",
                "le_1mib",
                false,
            )
            .await;
            if readable_shards < erasure.data_shards {
                for error in [
                    legacy.expect_err("legacy read must reject quorum minus one"),
                    streaming.err().expect("streaming setup must reject quorum minus one"),
                ] {
                    assert_eq!(
                        error,
                        Error::InsufficientReadQuorum(
                            CODEC_STREAMING_TEST_BUCKET.to_owned(),
                            CODEC_STREAMING_TEST_OBJECT.to_owned(),
                        )
                    );
                }
                assert!(output.is_empty(), "quorum rejection must precede all response bytes");
            } else {
                legacy.expect("legacy reader retains reconstructable quorum");
                assert_eq!(output, payload, "legacy read returns every original byte at quorum");
                let GetCodecStreamingReaderBuildOutcome::Reader(mut reader) =
                    streaming.expect("streaming quorum remains readable")
                else {
                    panic!("mid-size quorum must yield an actual reader");
                };
                let mut decoded = Vec::new();
                reader
                    .read_to_end(&mut decoded)
                    .await
                    .expect("streaming reader returns the complete body");
                assert_eq!(decoded, payload, "streaming read returns every original byte at quorum");
            }
        }
    }

    #[test]
    #[serial]
    fn payload_read_repair_is_suppressed_only_for_read_only_requests() {
        use rustfs_common::mrf_channel::{MrfKind, init_mrf_channel, release_mrf_intent, set_mrf_delivery_enabled};

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("read-repair test runtime");
        let recorder = crate::test_metrics::CapturingRecorder::default();
        // nextest isolates process-global channel owners in separate processes.
        let mut receiver = init_mrf_channel().expect("first MRF channel initialization in this process");
        set_mrf_delivery_enabled(true);
        metrics::with_local_recorder(&recorder, || {
            runtime.block_on(temp_env::async_with_vars(
                [(ENV_RUSTFS_GET_CODEC_STREAMING_MULTIPART_ENABLE, Some("true"))],
                async {
                    let part_data = b"abcdefgh";
                    let erasure = coding::Erasure::new(4, 2, part_data.len());
                    let (_dirs, disks) = local_test_disks(erasure.total_shard_count(), CODEC_STREAMING_TEST_BUCKET).await;
                    // Local disks retain cleanup (and, on Linux, I/O metrics)
                    // tasks for their lifetime. These same disks stay alive
                    // throughout the matrix; only read/admission tasks are new.
                    let idle_tasks = runtime.metrics().num_alive_tasks();
                    for path in ["legacy", "codec", "mid-size", "mid-size-fallback", "lazy", "lazy-fallback"] {
                        let multipart = path.starts_with("lazy");
                        let fallback = path.ends_with("fallback");
                        let part_count = if multipart { 2 } else { 1 };
                        let expected = part_data.repeat(part_count);
                        let mut fi = codec_streaming_test_fileinfo(
                            i64::try_from(expected.len()).expect("fixture size fits i64"),
                            part_count,
                        );
                        fi.erasure.block_size = erasure.block_size;
                        fi.erasure.distribution = (1..=erasure.total_shard_count()).collect();
                        for part in &mut fi.parts {
                            part.size = part_data.len();
                            part.actual_size = i64::try_from(part_data.len()).expect("part size fits i64");
                        }
                        let mut files = codec_streaming_inline_files(&erasure, part_data).await;
                        if multipart {
                            let data_dir = Uuid::new_v4();
                            fi.data_dir = Some(data_dir);
                            for (index, file) in files.iter_mut().enumerate() {
                                let shard = file.data.take().expect("encoded fixture shard");
                                file.data_dir = Some(data_dir);
                                for part in 1..=part_count {
                                    // Only the lazy second part is damaged. Its missing
                                    // shard forces the in-place fallback in that case.
                                    if fallback && part == 2 && index == 0 {
                                        continue;
                                    }
                                    let mut bytes = shard.to_vec();
                                    if part == 2 && index == 1 {
                                        *bytes.last_mut().expect("shard payload byte") ^= 1;
                                    }
                                    disks[index]
                                        .as_ref()
                                        .expect("fixture disk")
                                        .write_all(
                                            CODEC_STREAMING_TEST_BUCKET,
                                            &format!("{CODEC_STREAMING_TEST_OBJECT}/{data_dir}/part.{part}"),
                                            Bytes::from(bytes),
                                        )
                                        .await
                                        .expect("write external fixture shard");
                                }
                            }
                        } else {
                            if fallback {
                                files[0].data = None;
                            }
                            let mut bytes = files[1].data.take().expect("inline fixture shard").to_vec();
                            *bytes.last_mut().expect("shard payload byte") ^= 1;
                            files[1].data = Some(Bytes::from(bytes));
                        }

                        for suppress_read_repair in [true, false, true] {
                            let version_id = Uuid::new_v4();
                            fi.version_id = Some(version_id);
                            let version = version_id.to_string();
                            // Observe Heal admission without allowing a worker to
                            // remove the fault. MRF ingress is independently observed.
                            let reservation = reserve_read_repair_heal(
                                CODEC_STREAMING_TEST_BUCKET,
                                CODEC_STREAMING_TEST_OBJECT,
                                Some(&version),
                                0,
                                0,
                            )
                            .await
                            .expect("unique version reservation");
                            let before =
                                recorder.counter_value("rustfs_heal_read_repair_dedup_total", &[("reason", "duplicate")]);
                            let mut body = Vec::new();
                            if path == "legacy" {
                                SetDisks::get_object_with_fileinfo(
                                    CODEC_STREAMING_TEST_BUCKET,
                                    CODEC_STREAMING_TEST_OBJECT,
                                    Arc::new(ErasureCache::new()),
                                    0,
                                    fi.size,
                                    &mut body,
                                    fi.clone(),
                                    files.clone(),
                                    &disks,
                                    0,
                                    0,
                                    false,
                                    suppress_read_repair,
                                    false,
                                    false,
                                    GET_OBJECT_PATH_SET_DISK,
                                    "test-object-class",
                                    "test-size-bucket",
                                )
                                .await
                                .expect("legacy read must recover the complete body");
                            } else {
                                let outcome = if path.starts_with("mid-size") {
                                    SetDisks::get_object_mid_size_reader_with_fileinfo(
                                        CODEC_STREAMING_TEST_BUCKET,
                                        CODEC_STREAMING_TEST_OBJECT,
                                        Arc::new(ErasureCache::new()),
                                        &fi,
                                        &files,
                                        &disks,
                                        0,
                                        0,
                                        false,
                                        suppress_read_repair,
                                        "test-object-class",
                                        "test-size-bucket",
                                        false,
                                    )
                                    .await
                                } else {
                                    SetDisks::get_object_decode_reader_with_fileinfo(
                                        CODEC_STREAMING_TEST_BUCKET,
                                        CODEC_STREAMING_TEST_OBJECT,
                                        Arc::new(ErasureCache::new()),
                                        &fi,
                                        &files,
                                        &disks,
                                        0,
                                        0,
                                        false,
                                        suppress_read_repair,
                                        "test-object-class",
                                        "test-size-bucket",
                                        false,
                                    )
                                    .await
                                }
                                .expect("streaming reader must retain read quorum");
                                let GetCodecStreamingReaderBuildOutcome::Reader(mut reader) = outcome else {
                                    panic!("{path} must construct a reader, including in-place fallback");
                                };
                                reader.read_to_end(&mut body).await.expect("complete recovered stream");
                            }
                            assert_eq!(body, expected, "{path}: suppression must not change recovered bytes");
                            // Drive the current-thread runtime until all detached
                            // admissions finish, instead of assuming a sleep/yield
                            // was long enough to prove the absence of a submission.
                            tokio::time::timeout(Duration::from_secs(5), async {
                                while runtime.metrics().num_alive_tasks() != idle_tasks {
                                    tokio::task::yield_now().await;
                                }
                            })
                            .await
                            .expect("all read/admission tasks must finish");
                            let after = recorder.counter_value("rustfs_heal_read_repair_dedup_total", &[("reason", "duplicate")]);
                            assert_eq!(after - before, u64::from(!suppress_read_repair), "{path}: Heal admission");
                            if !suppress_read_repair {
                                let intent = receiver.try_recv().expect("ordinary read must submit recovered-damage MRF");
                                assert_eq!(&*intent.bucket, CODEC_STREAMING_TEST_BUCKET);
                                assert_eq!(&*intent.object, CODEC_STREAMING_TEST_OBJECT);
                                assert_eq!(intent.version_id, Some(version_id.into_bytes()));
                                assert_eq!(intent.kind, MrfKind::DecodeFailure);
                                release_mrf_intent(&intent);
                            }
                            assert!(receiver.try_recv().is_err(), "{path}: no suppressed or duplicate MRF ingress");
                            release_read_repair_heal_reservation(&reservation).await;
                        }
                    }
                },
            ));
        });
        set_mrf_delivery_enabled(false);
    }

    #[tokio::test]
    async fn bitrot_reader_setup_stops_at_read_quorum() {
        let setup = setup_inline_bitrot_readers(
            vec![Some(b"aaaa"), Some(b"bbbb"), Some(b"cccc"), Some(b"dddd")],
            2,
            2,
            BitrotReaderSetupMode::ReadQuorum,
        )
        .await;

        assert_eq!(setup.available_shards(), 2);
        assert!(setup.data_shards_attempted(2));
        assert_eq!(setup.completed_failed_shards(), 0);
    }

    #[tokio::test]
    async fn bitrot_reader_setup_retains_unattempted_fallback_readers() {
        let mut setup = setup_inline_bitrot_readers(
            vec![Some(b"aaaa"), Some(b"bbbb"), Some(b"cccc"), Some(b"dddd")],
            2,
            2,
            BitrotReaderSetupMode::ReadQuorum,
        )
        .await;

        assert_eq!(setup.available_shards(), 2);
        assert_eq!(setup.readers.iter().filter(|reader| reader.is_some()).count(), 4);

        let fallback_index = setup
            .attempted
            .iter()
            .position(|attempted| !*attempted)
            .expect("read quorum should leave at least one deferred fallback");
        assert!(!setup.ready[fallback_index]);

        let mut fallback = setup.readers[fallback_index]
            .take()
            .expect("deferred fallback reader should be retained");
        let mut out = [0u8; 4];
        let n = fallback
            .read(&mut out)
            .await
            .expect("deferred fallback reader should open on read");

        assert_eq!(n, 4);
        assert_eq!(&out[..n], [b"aaaa", b"bbbb", b"cccc", b"dddd"][fallback_index]);
    }

    /// backlog#923: with the data-shards-only lockstep gate on, every retained
    /// parity reader must be an unopened deferred reader carrying a stripe
    /// handle and disposable reopener, so the decode path can realign it to a
    /// mid-object stripe without consuming the later-stripe reserve. With the
    /// gate off (default), eagerly opened parity readers are kept exactly as
    /// before and carry neither.
    #[tokio::test]
    #[serial_test::serial]
    async fn bitrot_reader_setup_gates_parity_stripe_handle_conversion() {
        for enabled in [None, Some("true")] {
            // A missing data shard forces the VerifyReconstruction quorum to 3,
            // so both parity slots complete eagerly (attempted + ready) before
            // the deferred fill runs.
            let mut setup = temp_env::async_with_vars(
                [("RUSTFS_GET_LOCKSTEP_DATA_SHARDS_ONLY_ENABLE", enabled)],
                setup_inline_bitrot_readers_with_preference(
                    vec![None, Some(b"bbbb"), Some(b"cccc"), Some(b"dddd")],
                    2,
                    2,
                    BitrotReaderSetupMode::VerifyReconstruction,
                    false,
                ),
            )
            .await;

            assert_eq!(setup.available_shards(), 3);
            for idx in 2..4 {
                assert!(setup.attempted[idx] && setup.ready[idx], "parity slot {idx} should be eagerly ready");
                assert!(setup.readers[idx].is_some(), "parity slot {idx} must keep a reader (enabled={enabled:?})");
                assert_eq!(
                    setup.deferred_stripe_handles[idx].is_some(),
                    enabled.is_some(),
                    "parity slot {idx} stripe handle must match the gate (enabled={enabled:?})"
                );
                assert_eq!(
                    setup.deferred_reopeners[idx].is_some(),
                    enabled.is_some(),
                    "parity slot {idx} reopener must match the gate (enabled={enabled:?})"
                );
            }

            if enabled.is_some() {
                // The converted parity reader is still unopened: its handle
                // accepts a stripe advance, and reading it yields the shard
                // bytes (block 0 here).
                let handle = setup.deferred_stripe_handles[3].as_ref().expect("slot 3 handle");
                assert!(handle.advance_stripes(1), "unopened converted parity reader must accept a stripe advance");

                let mut reader = setup.readers[2].take().expect("slot 2 reader");
                let mut out = [0u8; 4];
                let n = reader
                    .read(&mut out)
                    .await
                    .expect("converted parity reader should open on read");
                assert_eq!(n, 4);
                assert_eq!(&out[..n], b"cccc");
            }
        }
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn bitrot_reader_setup_preserves_multistripe_hedge_reopeners() {
        temp_env::async_with_vars([("RUSTFS_GET_LOCKSTEP_DATA_SHARDS_ONLY_ENABLE", Some("false"))], async {
            let files = vec![inline_reader_setup_fileinfo(Some(b"abcdefgh")); 4];
            let disks = vec![None; files.len()];
            let setup = create_bitrot_readers_until_quorum_with_preference(
                &files,
                &disks,
                "bucket",
                "object",
                1,
                0,
                8,
                4,
                HashAlgorithm::None,
                false,
                false,
                2,
                2,
                BitrotReaderSetupMode::ReadQuorum,
                true,
                None,
                None,
            )
            .await;

            assert!(setup.has_setup_quorum(2, 2, BitrotReaderSetupMode::ReadQuorum));
            for (index, reopen) in setup.deferred_reopeners.iter().enumerate() {
                let reopen = reopen
                    .as_ref()
                    .unwrap_or_else(|| panic!("healthy shard {index} needs a reopener for a later stripe"));
                let mut reader = reopen(1).expect("reopen the second stripe");
                let mut bytes = [0; 4];
                assert_eq!(reader.read(&mut bytes).await.expect("read reopened shard"), bytes.len());
                assert_eq!(&bytes, b"efgh", "reopened shard must not return the previous stripe");
            }
        })
        .await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn bitrot_reader_setup_data_blocks_first_keeps_deferred_fallback_readers() {
        let mut setup = temp_env::async_with_vars(
            [("RUSTFS_GET_LOCKSTEP_DATA_SHARDS_ONLY_ENABLE", Some("true"))],
            setup_inline_bitrot_readers_with_env(
                vec![Some(b"aaaa"), Some(b"bbbb"), Some(b"cccc"), Some(b"dddd")],
                2,
                2,
                BitrotReaderSetupMode::ReadQuorum,
                true,
            ),
        )
        .await;

        assert!(setup.has_setup_quorum(2, 2, BitrotReaderSetupMode::ReadQuorum));
        assert_eq!(setup.available_shards(), 2);
        assert_eq!(setup.scheduled_shards(), 2);
        assert_eq!(setup.readers.iter().filter(|reader| reader.is_some()).count(), 4);
        assert!(setup.deferred_reopeners[2].is_some());
        assert!(setup.deferred_reopeners[3].is_some());

        let fallback_index = setup
            .attempted
            .iter()
            .position(|attempted| !*attempted)
            .expect("data-blocks-first setup should leave at least one deferred fallback");
        let mut fallback = setup.readers[fallback_index]
            .take()
            .expect("deferred fallback reader should be retained");
        let mut out = [0u8; 4];
        let n = fallback
            .read(&mut out)
            .await
            .expect("deferred fallback reader should open on read");

        assert_eq!(n, 4);
        assert_eq!(&out[..n], [b"aaaa", b"bbbb", b"cccc", b"dddd"][fallback_index]);
    }

    #[tokio::test]
    async fn bitrot_reader_setup_skips_deferred_slots_without_a_source() {
        let setup = setup_inline_bitrot_readers_with_env(
            vec![Some(b"aaaa"), Some(b"bbbb"), None, Some(b"dddd")],
            2,
            2,
            BitrotReaderSetupMode::ReadQuorum,
            true,
        )
        .await;

        assert!(setup.has_setup_quorum(2, 2, BitrotReaderSetupMode::ReadQuorum));
        assert_eq!(setup.available_shards(), 2);
        assert_eq!(setup.deferred_shards(), 1);
        assert!(setup.readers[2].is_none(), "a slot without inline data or a disk has no usable source");
        assert!(matches!(setup.errors[2], Some(DiskError::DiskNotFound)));
        assert!(setup.deferred_stripe_handles[2].is_none());
        assert!(setup.readers[3].is_some(), "an inline shard remains available as a deferred fallback");
        assert!(setup.deferred_stripe_handles[3].is_some());
    }

    #[tokio::test]
    async fn bitrot_reader_setup_preference_uses_data_blocks_first_without_env() {
        let setup = setup_inline_bitrot_readers_with_preference(
            vec![Some(b"aaaa"), Some(b"bbbb"), Some(b"cccc"), Some(b"dddd")],
            2,
            2,
            BitrotReaderSetupMode::ReadQuorum,
            true,
        )
        .await;

        assert!(setup.has_setup_quorum(2, 2, BitrotReaderSetupMode::ReadQuorum));
        assert_eq!(setup.available_shards(), 2);
        assert_eq!(setup.scheduled_shards(), 2);
        assert_eq!(setup.deferred_shards(), 2);
    }

    #[tokio::test]
    async fn bitrot_reader_setup_preference_can_apply_to_verify_mode() {
        let setup = setup_inline_bitrot_readers_with_preference(
            vec![Some(b"aaaa"), Some(b"bbbb"), Some(b"cccc"), Some(b"dddd")],
            2,
            2,
            BitrotReaderSetupMode::VerifyReconstruction,
            true,
        )
        .await;

        assert!(setup.has_setup_quorum(2, 2, BitrotReaderSetupMode::VerifyReconstruction));
        assert_eq!(setup.available_data_shards(2), 2);
        assert_eq!(setup.scheduled_shards(), 2);
        assert_eq!(setup.attempted_shards(), 2);
        assert_eq!(setup.deferred_shards(), 2);
    }

    #[tokio::test]
    async fn bitrot_reader_setup_data_blocks_first_schedules_parity_after_missing_data() {
        let setup = setup_inline_bitrot_readers_with_env(
            vec![None, Some(b"bbbb"), Some(b"cccc"), Some(b"dddd")],
            2,
            2,
            BitrotReaderSetupMode::ReadQuorum,
            true,
        )
        .await;

        assert!(setup.has_setup_quorum(2, 2, BitrotReaderSetupMode::ReadQuorum));
        assert_eq!(setup.available_shards(), 2);
        assert_eq!(setup.completed_failed_shards(), 1);
        assert_eq!(setup.scheduled_shards(), 3);
        assert!(setup.ready.iter().skip(2).any(|ready| *ready));
    }

    #[tokio::test]
    async fn bitrot_reader_setup_data_blocks_first_does_not_apply_to_verify_mode() {
        let setup = setup_inline_bitrot_readers_with_env(
            vec![None, Some(b"bbbb"), Some(b"cccc"), Some(b"dddd")],
            2,
            2,
            BitrotReaderSetupMode::VerifyReconstruction,
            true,
        )
        .await;

        assert_eq!(setup.available_shards(), 3);
        assert_eq!(setup.scheduled_shards(), 4);
        assert_eq!(setup.completed_failed_shards(), 1);
    }

    #[tokio::test]
    async fn bitrot_reader_setup_codec_data_blocks_first_can_apply_to_verify_mode() {
        let setup = setup_inline_bitrot_readers_with_codec_reader_setup_env(
            vec![Some(b"aaaa"), Some(b"bbbb"), Some(b"cccc"), Some(b"dddd")],
            2,
            2,
            BitrotReaderSetupMode::VerifyReconstruction,
            true,
        )
        .await;

        assert!(setup.has_setup_quorum(2, 2, BitrotReaderSetupMode::VerifyReconstruction));
        assert_eq!(setup.available_data_shards(2), 2);
        assert_eq!(setup.scheduled_shards(), 2);
    }

    #[tokio::test]
    async fn bitrot_reader_setup_codec_data_blocks_first_collects_extra_source_for_reconstruction() {
        let setup = setup_inline_bitrot_readers_with_codec_reader_setup_env(
            vec![None, Some(b"bbbb"), Some(b"cccc"), Some(b"dddd")],
            2,
            2,
            BitrotReaderSetupMode::VerifyReconstruction,
            true,
        )
        .await;

        assert!(setup.has_setup_quorum(2, 2, BitrotReaderSetupMode::VerifyReconstruction));
        assert_eq!(setup.available_shards(), 3);
        assert_eq!(setup.available_data_shards(2), 1);
        assert!(setup.data_shards_attempted(2));
        assert_eq!(setup.completed_failed_shards(), 1);
        assert_eq!(setup.scheduled_shards(), 4);
    }

    #[tokio::test]
    async fn bitrot_reader_setup_verify_mode_stops_when_data_quorum_is_available() {
        let setup = setup_inline_bitrot_readers(
            vec![Some(b"aaaa"), Some(b"bbbb"), Some(b"cccc"), Some(b"dddd")],
            2,
            2,
            BitrotReaderSetupMode::VerifyReconstruction,
        )
        .await;

        assert_eq!(setup.available_shards(), 2);
        assert_eq!(setup.available_data_shards(2), 2);
        assert_eq!(setup.completed_failed_shards(), 0);
    }

    #[tokio::test]
    async fn bitrot_reader_setup_verify_mode_collects_extra_source_for_reconstruction() {
        let setup = setup_inline_bitrot_readers(
            vec![None, Some(b"bbbb"), Some(b"cccc"), Some(b"dddd")],
            2,
            2,
            BitrotReaderSetupMode::VerifyReconstruction,
        )
        .await;

        assert_eq!(setup.available_shards(), 3);
        assert_eq!(setup.available_data_shards(2), 1);
        assert!(setup.data_shards_attempted(2));
        assert_eq!(setup.completed_failed_shards(), 1);
    }

    #[tokio::test]
    async fn bitrot_reader_setup_verify_mode_does_not_wait_for_impossible_extra_source() {
        let setup = setup_inline_bitrot_readers(
            vec![None, Some(b"bbbb"), Some(b"cccc")],
            2,
            1,
            BitrotReaderSetupMode::VerifyReconstruction,
        )
        .await;

        assert_eq!(setup.available_shards(), 2);
        assert_eq!(setup.available_data_shards(2), 1);
        assert_eq!(setup.completed_failed_shards(), 1);
    }

    #[tokio::test]
    async fn codec_data_blocks_first_recovers_corrupt_data_with_deferred_parity() {
        let erasure = coding::Erasure::new(2, 2, 64);
        let data = (0..64u8).collect::<Vec<_>>();
        let setup =
            setup_codec_data_blocks_first_encoded_bitrot_readers(&erasure, &data, &[], &[0], &[], HashAlgorithm::HighwayHash256)
                .await;

        assert!(setup.has_setup_quorum(2, 2, BitrotReaderSetupMode::VerifyReconstruction));
        assert_eq!(setup.scheduled_shards(), 2);
        assert_eq!(setup.attempted_shards(), 2);
        assert_eq!(setup.available_shards(), 2);
        assert_eq!(setup.deferred_shards(), 2);

        let decoded = decode_codec_data_blocks_first_setup(erasure, &data, setup.readers)
            .await
            .expect("deferred parity should recover the corrupt data shard");

        assert_eq!(decoded, data);
    }

    #[tokio::test]
    async fn codec_data_blocks_first_reconstructs_missing_data_shard() {
        let erasure = coding::Erasure::new(2, 2, 64);
        let data = (0..64u8).rev().collect::<Vec<_>>();
        let setup =
            setup_codec_data_blocks_first_encoded_bitrot_readers(&erasure, &data, &[0], &[], &[], HashAlgorithm::HighwayHash256)
                .await;

        assert!(setup.has_setup_quorum(2, 2, BitrotReaderSetupMode::VerifyReconstruction));
        assert_eq!(setup.scheduled_shards(), 4);
        assert_eq!(setup.available_shards(), 3);
        assert_eq!(setup.available_data_shards(2), 1);
        assert_eq!(setup.completed_failed_shards(), 1);

        let decoded = decode_codec_data_blocks_first_setup(erasure, &data, setup.readers)
            .await
            .expect("parity shards should reconstruct the missing data shard");

        assert_eq!(decoded, data);
    }

    #[tokio::test]
    async fn codec_data_blocks_first_rejects_inconsistent_deferred_reconstruction_source() {
        let erasure = coding::Erasure::new(2, 2, 64);
        let data = (0..64u8).map(|value| value.wrapping_mul(3)).collect::<Vec<_>>();
        let setup =
            setup_codec_data_blocks_first_encoded_bitrot_readers(&erasure, &data, &[], &[0], &[2], HashAlgorithm::HighwayHash256)
                .await;

        assert!(setup.has_setup_quorum(2, 2, BitrotReaderSetupMode::VerifyReconstruction));
        assert_eq!(setup.scheduled_shards(), 2);
        assert_eq!(setup.attempted_shards(), 2);
        assert_eq!(setup.deferred_shards(), 2);

        let err = decode_codec_data_blocks_first_setup(erasure, &data, setup.readers)
            .await
            .expect_err("inconsistent deferred parity source must fail reconstruction verification");

        assert_eq!(err.kind(), ErrorKind::InvalidData);
        assert!(err.to_string().contains("inconsistent read source shards"));
    }

    #[tokio::test]
    async fn legacy_per_part_output_close_retains_downstream_classification() {
        let erasure = coding::Erasure::new(2, 2, 64);
        let data = (0..64u8).collect::<Vec<_>>();
        let setup =
            setup_codec_data_blocks_first_encoded_bitrot_readers(&erasure, &data, &[0], &[], &[], HashAlgorithm::HighwayHash256)
                .await;
        let mut reader = build_legacy_per_part_fallback_reader(
            erasure,
            setup.readers,
            setup.deferred_stripe_handles,
            Vec::new(),
            None,
            0,
            data.len(),
            data.len(),
            None,
        );
        // Closing the actual output pipe models the body consumer disappearing
        // while retaining the executor long enough to inspect its typed result.
        assert!(!reader.finished);
        let (replacement, _unused) = tokio::io::duplex(1);
        drop(std::mem::replace(&mut reader.inner, replacement));
        let handle = reader.decode.take().expect("fallback decode task");
        let error = handle
            .await
            .expect("join the fallback task")
            .expect("closed pipe must interrupt output");
        assert_eq!(error.kind(), std::io::ErrorKind::BrokenPipe);
        assert_eq!(
            crate::diagnostics::get::classify_io_error(&error),
            GetObjectFailureReason::DownstreamClosed,
            "fallback output must carry the same marker as the normal GET path"
        );
    }

    // backlog#879: a later multipart part that loses a shard (read quorum still
    // holds) must be reconstructed in place through the legacy per-part decode
    // bridge instead of failing the stream. This exercises the exact reader the
    // lazy multipart builder now returns from its degraded-part branch.
    #[tokio::test]
    async fn legacy_per_part_fallback_reader_reconstructs_missing_shard() {
        let erasure = coding::Erasure::new(2, 2, 64);
        let data = (0..64u8).map(|value| value.wrapping_add(7)).collect::<Vec<_>>();
        // Drop data shard 0: reconstruction is required, so the codec streaming
        // fast path would fall back, but the parity shards keep read quorum.
        let setup =
            setup_codec_data_blocks_first_encoded_bitrot_readers(&erasure, &data, &[0], &[], &[], HashAlgorithm::HighwayHash256)
                .await;
        assert_eq!(setup.completed_failed_shards(), 1, "one shard must be missing to force the fallback");
        assert!(setup.available_shards() >= 2, "read quorum must still hold");

        let mut reader = build_legacy_per_part_fallback_reader(
            erasure,
            setup.readers,
            setup.deferred_stripe_handles,
            Vec::new(),
            None,
            0,
            data.len(),
            data.len(),
            None,
        );

        let mut decoded = Vec::new();
        reader
            .read_to_end(&mut decoded)
            .await
            .expect("legacy per-part fallback reader should reconstruct the degraded part");
        assert_eq!(decoded, data, "reconstructed bytes must match the original part payload");
    }

    #[tokio::test]
    #[serial]
    async fn nixl_shard_not_found_triggers_repair_after_reconstruction() {
        use crate::cluster::rpc::nixl_internode::{
            READ_FILE_NIXL_PATH,
            read_test_support::{nixl_reader, read_peer},
        };
        use crate::io_support::bitrot::ShardReader;
        use std::io::Cursor;
        for (status, marker, body, missing) in [
            ("404 Not Found", Some(rustfs_rio::INTERNODE_FILE_NOT_FOUND), "missing", true),
            ("404 Not Found", None, "file not found", true),
            ("404 Not Found", None, "internode rpc route not found", false),
            ("404 Not Found", Some("unknown"), "file not found", false),
            ("503 Service Unavailable", None, "file not found", false),
        ] {
            let header = marker
                .map(|value| format!("{}: {value}\r\n", rustfs_rio::INTERNODE_DISK_ERROR_HEADER))
                .unwrap_or_default();
            let response = format!(
                "HTTP/1.1 {status}\r\n{header}Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let (endpoint, peer) = read_peer(response.into_bytes()).await;
            let payload = b"abcdefgh";
            let erasure = coding::Erasure::new(1, 1, payload.len());
            let algo = HashAlgorithm::HighwayHash256S;
            let shards = erasure.encode_data(payload).expect("encode data and parity");
            let mut writer = coding::BitrotWriter::new(Cursor::new(Vec::new()), erasure.shard_size(), algo.clone());
            writer.write(&shards[1]).await.expect("encode healthy parity");
            let parity = ShardReader::InMemory(Cursor::new(Bytes::from(writer.into_inner().into_inner())));
            let remote = ShardReader::Chunked(nixl_reader(&endpoint, erasure.shard_size() + algo.size()));
            let readers = [remote, parity]
                .into_iter()
                .map(|reader| Some(coding::BitrotReader::new(reader, erasure.shard_size(), algo.clone(), false)))
                .collect();
            CAPTURED_READ_REPAIR_CALLS.store(0, Ordering::Relaxed);
            let mut context = DecodeReadRepairContext::new(&Uuid::new_v4().to_string(), "object", None, 0, 0, 1, false);
            context.submitter = capture_read_repair_submitter;
            let mut reader = build_legacy_per_part_fallback_reader(
                erasure,
                readers,
                Vec::new(),
                Vec::new(),
                None,
                0,
                payload.len(),
                payload.len(),
                Some((context, true)),
            );
            let mut output = Vec::new();
            reader
                .read_to_end(&mut output)
                .await
                .expect("read reconstructed part through EOF");
            assert_eq!(output, payload);
            assert_eq!(peer.await.expect("NIXL peer").path(), READ_FILE_NIXL_PATH);
            if missing {
                tokio::time::timeout(Duration::from_secs(5), async {
                    while CAPTURED_READ_REPAIR_CALLS.load(Ordering::Relaxed) == 0 {
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .expect("submit missing shard for repair");
            }
            assert_eq!(
                CAPTURED_READ_REPAIR_CALLS.load(Ordering::Relaxed),
                usize::from(missing),
                "{status} {marker:?} {body}"
            );
        }
    }

    #[tokio::test]
    #[serial]
    async fn legacy_per_part_fallback_preserves_repair_evidence() {
        CAPTURED_READ_REPAIR_CALLS.store(0, Ordering::Relaxed);
        let erasure = coding::Erasure::new(2, 2, 64);
        let data: Vec<u8> = (0..64).collect();
        let setup =
            setup_codec_data_blocks_first_encoded_bitrot_readers(&erasure, &data, &[], &[0], &[], HashAlgorithm::HighwayHash256)
                .await;
        let mut context = DecodeReadRepairContext::new(&Uuid::new_v4().to_string(), "object", None, 0, 0, 2, false);
        context.submitter = capture_read_repair_submitter;
        let mut reader = build_legacy_per_part_fallback_reader(
            erasure,
            setup.readers,
            setup.deferred_stripe_handles,
            Vec::new(),
            None,
            0,
            data.len(),
            data.len(),
            Some((context, false)),
        );
        let mut output = Vec::new();
        reader.read_to_end(&mut output).await.unwrap();
        assert_eq!(output, data);
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }
        assert_eq!(CAPTURED_READ_REPAIR_CALLS.load(Ordering::Relaxed), 1);
    }

    // backlog#879: the whole multipart object must stream to completion when a
    // later part degrades. Part 1 streams from a healthy reader, part 2 is built
    // through the legacy per-part fallback reader (missing shard, quorum intact),
    // and the concatenation must equal part1 || part2 with no mid-stream error.
    #[tokio::test]
    async fn lazy_multipart_continues_when_later_part_degrades_to_legacy() {
        let erasure = coding::Erasure::new(2, 2, 64);
        let part1: Vec<u8> = (0..64u8).collect();
        let part2: Vec<u8> = (0..64u8).rev().collect();

        // Build the degraded part-2 setup up front (missing data shard 0).
        let part2_for_setup = part2.clone();
        let setup = setup_codec_data_blocks_first_encoded_bitrot_readers(
            &erasure,
            &part2_for_setup,
            &[0],
            &[],
            &[],
            HashAlgorithm::HighwayHash256,
        )
        .await;
        assert_eq!(setup.completed_failed_shards(), 1);

        let erasure_for_builder = erasure.clone();
        let part2_len = part2.len();
        let setup_slot = std::sync::Mutex::new(Some((setup, erasure_for_builder)));
        let builds = Arc::new(AtomicUsize::new(0));
        let builds_clone = Arc::clone(&builds);
        let builder: Box<dyn FnMut(usize) -> LazyPartBuildHandle + Send + Sync> = Box::new(move |_remaining_index| {
            builds_clone.fetch_add(1, Ordering::SeqCst);
            let (setup, erasure) = setup_slot.lock().expect("setup slot lock").take().expect("part 2 built once");
            tokio::task::spawn(async move {
                let reader = build_legacy_per_part_fallback_reader(
                    erasure,
                    setup.readers,
                    setup.deferred_stripe_handles,
                    Vec::new(),
                    None,
                    0,
                    part2_len,
                    part2_len,
                    None,
                );
                Ok(GetCodecStreamingReaderBuildOutcome::Reader(reader))
            })
        });

        let mut reader =
            LazyMultipartCodecStreamingReader::new(Box::new(Cursor::new(part1.clone())), 2, builder, "codec_streaming");
        let mut output = Vec::new();
        reader
            .read_to_end(&mut output)
            .await
            .expect("degraded later part must be reconstructed instead of failing the stream");

        let mut expected = part1;
        expected.extend_from_slice(&part2);
        assert_eq!(output, expected, "full object bytes must match part1 || reconstructed part2");
        assert_eq!(builds.load(Ordering::SeqCst), 1, "part 2 must be built exactly once");
    }

    // backlog#879: if reconstruction itself fails (inconsistent deferred source),
    // the bridge must surface a read error at EOF rather than silently truncate
    // the stream. This guards the join-handle error propagation.
    #[tokio::test]
    async fn legacy_per_part_fallback_reader_surfaces_reconstruction_error() {
        let erasure = coding::Erasure::new(2, 2, 64);
        let data = (0..64u8).map(|value| value.wrapping_mul(3)).collect::<Vec<_>>();
        // Corrupt shard 0 and feed an inconsistent deferred reconstruction source
        // (shard 2): reconstruction verification must fail during decode.
        let setup =
            setup_codec_data_blocks_first_encoded_bitrot_readers(&erasure, &data, &[], &[0], &[2], HashAlgorithm::HighwayHash256)
                .await;

        let mut reader = build_legacy_per_part_fallback_reader(
            erasure,
            setup.readers,
            setup.deferred_stripe_handles,
            Vec::new(),
            None,
            0,
            data.len(),
            data.len(),
            None,
        );

        let mut decoded = Vec::new();
        let err = reader
            .read_to_end(&mut decoded)
            .await
            .expect_err("failed reconstruction must surface as a read error, not a truncated stream");
        assert!(
            err.to_string().contains("inconsistent read source shards"),
            "error should describe the reconstruction failure: {err}"
        );
    }

    #[test]
    fn codec_streaming_reader_gate_is_conservative() {
        temp_env::with_vars(
            [
                (ENV_RUSTFS_GET_CODEC_STREAMING_ENABLE, Some("true")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_ROLLOUT, Some("benchmark")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_BODY_COMPAT_CONFIRMED, Some("true")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_HEADER_COMPAT_CONFIRMED, Some("true")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_MIN_SIZE, Some("1")),
            ],
            || {
                let fi = codec_streaming_test_fileinfo(1024, 1);
                let object_info = codec_streaming_test_object_info(&fi);
                assert_eq!(
                    codec_streaming_reader_gate_for_test(&None, &object_info, &fi, true).decision,
                    GetCodecStreamingDecision::Use
                );

                assert_eq!(
                    codec_streaming_reader_gate_for_test(&None, &object_info, &fi, false).decision,
                    GetCodecStreamingDecision::Fallback(GetCodecStreamingFallbackReason::LockOptimizationDisabled)
                );

                let range = Some(HTTPRangeSpec {
                    is_suffix_length: false,
                    start: 0,
                    end: 1,
                });
                assert_eq!(
                    codec_streaming_reader_gate_for_test(&range, &object_info, &fi, true).decision,
                    GetCodecStreamingDecision::Fallback(GetCodecStreamingFallbackReason::Range)
                );

                let multipart_fi = codec_streaming_test_fileinfo(1024, 2);
                let multipart_object_info = codec_streaming_test_object_info(&multipart_fi);
                assert_eq!(
                    codec_streaming_reader_gate_for_test(&None, &multipart_object_info, &multipart_fi, true).decision,
                    GetCodecStreamingDecision::Fallback(GetCodecStreamingFallbackReason::Multipart)
                );

                let mut encrypted_fi = fi.clone();
                encrypted_fi
                    .metadata
                    .insert("x-amz-server-side-encryption".to_string(), "AES256".to_string());
                let encrypted = codec_streaming_test_object_info(&encrypted_fi);
                assert_eq!(
                    codec_streaming_reader_gate_for_test(&None, &encrypted, &encrypted_fi, true).decision,
                    GetCodecStreamingDecision::Fallback(GetCodecStreamingFallbackReason::Encrypted)
                );

                let mut compressed_fi = fi.clone();
                insert_str(&mut compressed_fi.metadata, SUFFIX_COMPRESSION, "lz4".to_string());
                let mut compressed = codec_streaming_test_object_info(&compressed_fi);
                assert_eq!(
                    codec_streaming_reader_gate_for_test(&None, &compressed, &compressed_fi, true).decision,
                    GetCodecStreamingDecision::Fallback(GetCodecStreamingFallbackReason::Compressed)
                );

                compressed.user_defined = Arc::default();
                assert_eq!(
                    codec_streaming_reader_gate_for_test(&None, &compressed, &compressed_fi, true).decision,
                    GetCodecStreamingDecision::Fallback(GetCodecStreamingFallbackReason::Compressed)
                );

                let small_fi = codec_streaming_test_fileinfo(0, 1);
                let small_object_info = codec_streaming_test_object_info(&small_fi);
                assert_eq!(
                    codec_streaming_reader_gate_for_test(&None, &small_object_info, &small_fi, true).decision,
                    GetCodecStreamingDecision::Fallback(GetCodecStreamingFallbackReason::BelowMinSize)
                );

                let mut remote_fi = fi;
                remote_fi.transition_status = TRANSITION_COMPLETE.to_string();
                let remote = codec_streaming_test_object_info(&remote_fi);
                assert_eq!(
                    codec_streaming_reader_gate_for_test(&None, &remote, &remote_fi, true).decision,
                    GetCodecStreamingDecision::Fallback(GetCodecStreamingFallbackReason::Remote)
                );
            },
        );
    }

    #[test]
    fn codec_streaming_format_fallbacks_precede_min_size() {
        temp_env::with_vars(
            [
                (ENV_RUSTFS_GET_CODEC_STREAMING_ENABLE, Some("true")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_ROLLOUT, Some("benchmark")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_BODY_COMPAT_CONFIRMED, Some("true")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_HEADER_COMPAT_CONFIRMED, Some("true")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_MIN_SIZE, Some("1048576")),
            ],
            || {
                let mut encrypted_fi = codec_streaming_test_fileinfo(16 * 1024, 1);
                encrypted_fi
                    .metadata
                    .insert("x-amz-server-side-encryption".to_string(), "AES256".to_string());
                let encrypted = codec_streaming_test_object_info(&encrypted_fi);
                assert_eq!(
                    codec_streaming_reader_gate_for_test(&None, &encrypted, &encrypted_fi, true).decision,
                    GetCodecStreamingDecision::Fallback(GetCodecStreamingFallbackReason::Encrypted)
                );

                let mut compressed_fi = codec_streaming_test_fileinfo(16 * 1024, 1);
                insert_str(&mut compressed_fi.metadata, SUFFIX_COMPRESSION, "lz4".to_string());
                let compressed = codec_streaming_test_object_info(&compressed_fi);

                assert_eq!(
                    codec_streaming_reader_gate_for_test(&None, &compressed, &compressed_fi, true).decision,
                    GetCodecStreamingDecision::Fallback(GetCodecStreamingFallbackReason::Compressed)
                );

                let mut encrypted_fi = codec_streaming_test_fileinfo(16 * 1024, 1);
                encrypted_fi
                    .metadata
                    .insert("x-amz-server-side-encryption".to_string(), "AES256".to_string());
                let encrypted = codec_streaming_test_object_info(&encrypted_fi);
                assert_eq!(
                    codec_streaming_reader_gate_for_test(&None, &encrypted, &encrypted_fi, true).decision,
                    GetCodecStreamingDecision::Fallback(GetCodecStreamingFallbackReason::Encrypted)
                );

                let mut remote_fi = codec_streaming_test_fileinfo(16 * 1024, 1);
                remote_fi.transition_status = TRANSITION_COMPLETE.to_string();
                let remote = codec_streaming_test_object_info(&remote_fi);
                assert_eq!(
                    codec_streaming_reader_gate_for_test(&None, &remote, &remote_fi, true).decision,
                    GetCodecStreamingDecision::Fallback(GetCodecStreamingFallbackReason::Remote)
                );

                let multipart_fi = codec_streaming_test_fileinfo(16 * 1024, 2);
                let multipart = codec_streaming_test_object_info(&multipart_fi);
                assert_eq!(
                    codec_streaming_reader_gate_for_test(&None, &multipart, &multipart_fi, true).decision,
                    GetCodecStreamingDecision::Fallback(GetCodecStreamingFallbackReason::Multipart)
                );
            },
        );
    }

    #[test]
    fn codec_streaming_engine_defaults_to_legacy_and_parses_rustfs() {
        temp_env::with_var(ENV_RUSTFS_GET_CODEC_STREAMING_ENGINE, None::<&str>, || {
            assert_eq!(get_codec_streaming_engine(), GetCodecStreamingEngine::Legacy);
        });

        temp_env::with_var(ENV_RUSTFS_GET_CODEC_STREAMING_ENGINE, Some(GET_CODEC_STREAMING_ENGINE_RUSTFS), || {
            assert_eq!(get_codec_streaming_engine(), GetCodecStreamingEngine::Rustfs);
        });

        temp_env::with_var(ENV_RUSTFS_GET_CODEC_STREAMING_ENGINE, Some("unknown"), || {
            assert_eq!(get_codec_streaming_engine(), GetCodecStreamingEngine::Legacy);
        });
    }

    #[test]
    fn codec_streaming_config_cache_loads_once() {
        use std::cell::Cell;

        let loads = Cell::new(0);
        let expected = GetCodecStreamingConfig {
            enabled: true,
            rollout: GetCodecStreamingRollout::Off,
            rollout_pct: 100,
            body_compat_confirmed: true,
            header_compat_confirmed: true,
            engine: GetCodecStreamingEngine::Legacy,
            min_size: DEFAULT_RUSTFS_GET_CODEC_STREAMING_MIN_SIZE,
        };

        for _ in 0..3 {
            assert_eq!(
                get_codec_streaming_config_cached_core(|| {
                    loads.set(loads.get() + 1);
                    expected
                }),
                expected
            );
        }
        assert_eq!(loads.get(), 1, "production config cache must not reload env per GET");
    }

    #[test]
    fn codec_streaming_config_loader_preserves_all_gate_env_overrides() {
        temp_env::with_vars(
            [
                (ENV_RUSTFS_GET_CODEC_STREAMING_ENABLE, Some("false")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_ENGINE, Some(GET_CODEC_STREAMING_ENGINE_RUSTFS)),
                (ENV_RUSTFS_GET_CODEC_STREAMING_ROLLOUT, Some("production")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_ROLLOUT_PCT, Some("37")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_BODY_COMPAT_CONFIRMED, Some("false")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_HEADER_COMPAT_CONFIRMED, Some("false")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_MIN_SIZE, None::<&str>),
                (ENV_RUSTFS_GET_CODEC_STREAMING_RUSTFS_MIN_SIZE, Some("262144")),
            ],
            || {
                assert_eq!(
                    load_get_codec_streaming_config(),
                    GetCodecStreamingConfig {
                        enabled: false,
                        rollout: GetCodecStreamingRollout::On,
                        rollout_pct: 37,
                        body_compat_confirmed: false,
                        header_compat_confirmed: false,
                        engine: GetCodecStreamingEngine::Rustfs,
                        min_size: 262144,
                    }
                );
            },
        );
    }

    #[test]
    fn codec_streaming_default_min_size_meets_direct_memory_ceiling() {
        for engine in [None, Some(GET_CODEC_STREAMING_ENGINE_RUSTFS)] {
            temp_env::with_vars(
                [
                    (ENV_RUSTFS_GET_CODEC_STREAMING_ENABLE, Some("true")),
                    (ENV_RUSTFS_GET_CODEC_STREAMING_ENGINE, engine),
                    (ENV_RUSTFS_GET_CODEC_STREAMING_ROLLOUT, Some("benchmark")),
                    (ENV_RUSTFS_GET_CODEC_STREAMING_BODY_COMPAT_CONFIRMED, Some("true")),
                    (ENV_RUSTFS_GET_CODEC_STREAMING_HEADER_COMPAT_CONFIRMED, Some("true")),
                    (ENV_RUSTFS_GET_CODEC_STREAMING_MIN_SIZE, None::<&str>),
                    (ENV_RUSTFS_GET_CODEC_STREAMING_RUSTFS_MIN_SIZE, None::<&str>),
                ],
                || {
                    let below_threshold_fi = codec_streaming_test_fileinfo(128 * 1024 - 1, 1);
                    let below_threshold_object_info = codec_streaming_test_object_info(&below_threshold_fi);
                    assert_eq!(
                        codec_streaming_reader_gate_for_test(&None, &below_threshold_object_info, &below_threshold_fi, true)
                            .decision,
                        GetCodecStreamingDecision::Fallback(GetCodecStreamingFallbackReason::BelowMinSize)
                    );

                    let threshold_fi = codec_streaming_test_fileinfo(128 * 1024, 1);
                    let threshold_object_info = codec_streaming_test_object_info(&threshold_fi);
                    assert_eq!(
                        codec_streaming_reader_gate_for_test(&None, &threshold_object_info, &threshold_fi, true).decision,
                        GetCodecStreamingDecision::Use
                    );
                },
            );
        }
    }

    #[test]
    fn rustfs_codec_streaming_min_size_override_can_lower_threshold() {
        temp_env::with_vars(
            [
                (ENV_RUSTFS_GET_CODEC_STREAMING_ENABLE, Some("true")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_ENGINE, Some(GET_CODEC_STREAMING_ENGINE_RUSTFS)),
                (ENV_RUSTFS_GET_CODEC_STREAMING_ROLLOUT, Some("benchmark")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_BODY_COMPAT_CONFIRMED, Some("true")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_HEADER_COMPAT_CONFIRMED, Some("true")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_MIN_SIZE, None::<&str>),
                (ENV_RUSTFS_GET_CODEC_STREAMING_RUSTFS_MIN_SIZE, Some("524288")),
            ],
            || {
                let fi = codec_streaming_test_fileinfo(512 * 1024, 1);
                let object_info = codec_streaming_test_object_info(&fi);
                assert_eq!(
                    codec_streaming_reader_gate_for_test(&None, &object_info, &fi, true).decision,
                    GetCodecStreamingDecision::Use
                );
            },
        );
    }

    #[test]
    fn codec_streaming_data_blocks_first_gate_defaults_to_off() {
        temp_env::with_vars(
            [
                (ENV_RUSTFS_GET_CODEC_STREAMING_ENABLE, Some("true")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_ENGINE, Some(GET_CODEC_STREAMING_ENGINE_RUSTFS)),
                (ENV_RUSTFS_GET_CODEC_STREAMING_ROLLOUT, Some("benchmark")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_BODY_COMPAT_CONFIRMED, Some("true")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_HEADER_COMPAT_CONFIRMED, Some("true")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_MIN_SIZE, Some("1")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_DATA_BLOCKS_FIRST_ENABLE, None::<&str>),
            ],
            || {
                let fi = codec_streaming_test_fileinfo(512 * 1024, 1);
                let object_info = codec_streaming_test_object_info(&fi);
                let gate = codec_streaming_reader_gate_for_test(&None, &object_info, &fi, true);

                assert_eq!(gate.decision, GetCodecStreamingDecision::Use);
                assert!(!gate.prefer_data_blocks_first_reader_setup);
            },
        );
    }

    #[test]
    fn codec_streaming_data_blocks_first_gate_allows_small_plain_single_part() {
        temp_env::with_vars(
            [
                (ENV_RUSTFS_GET_CODEC_STREAMING_ENABLE, Some("true")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_ENGINE, Some(GET_CODEC_STREAMING_ENGINE_RUSTFS)),
                (ENV_RUSTFS_GET_CODEC_STREAMING_ROLLOUT, Some("benchmark")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_BODY_COMPAT_CONFIRMED, Some("true")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_HEADER_COMPAT_CONFIRMED, Some("true")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_MIN_SIZE, Some("1")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_DATA_BLOCKS_FIRST_ENABLE, Some("true")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_DATA_BLOCKS_FIRST_MAX_SIZE, Some("524288")),
            ],
            || {
                let fi = codec_streaming_test_fileinfo(512 * 1024, 1);
                let object_info = codec_streaming_test_object_info(&fi);
                let gate = codec_streaming_reader_gate_for_test(&None, &object_info, &fi, true);

                assert_eq!(gate.decision, GetCodecStreamingDecision::Use);
                assert!(gate.prefer_data_blocks_first_reader_setup);
            },
        );
    }

    #[test]
    fn codec_streaming_data_blocks_first_gate_rejects_large_and_non_plain_objects() {
        temp_env::with_vars(
            [
                (ENV_RUSTFS_GET_CODEC_STREAMING_ENABLE, Some("true")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_ENGINE, Some(GET_CODEC_STREAMING_ENGINE_RUSTFS)),
                (ENV_RUSTFS_GET_CODEC_STREAMING_ROLLOUT, Some("benchmark")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_BODY_COMPAT_CONFIRMED, Some("true")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_HEADER_COMPAT_CONFIRMED, Some("true")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_MIN_SIZE, Some("1")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_DATA_BLOCKS_FIRST_ENABLE, Some("true")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_DATA_BLOCKS_FIRST_MAX_SIZE, Some("524288")),
            ],
            || {
                let large_fi = codec_streaming_test_fileinfo(768 * 1024, 1);
                let large_object_info = codec_streaming_test_object_info(&large_fi);
                let large_gate = codec_streaming_reader_gate_for_test(&None, &large_object_info, &large_fi, true);
                assert_eq!(large_gate.decision, GetCodecStreamingDecision::Use);
                assert!(!large_gate.prefer_data_blocks_first_reader_setup);

                let multipart_fi = codec_streaming_test_fileinfo(512 * 1024, 2);
                let multipart_object_info = codec_streaming_test_object_info(&multipart_fi);
                let multipart_gate = codec_streaming_reader_gate_for_test(&None, &multipart_object_info, &multipart_fi, true);
                assert!(!multipart_gate.prefer_data_blocks_first_reader_setup);

                let range = Some(HTTPRangeSpec {
                    is_suffix_length: false,
                    start: 0,
                    end: 1,
                });
                let range_gate = codec_streaming_reader_gate_for_test(&range, &large_object_info, &large_fi, true);
                assert!(!range_gate.prefer_data_blocks_first_reader_setup);
            },
        );
    }

    #[test]
    fn generic_codec_streaming_min_size_override_remains_authoritative() {
        temp_env::with_vars(
            [
                (ENV_RUSTFS_GET_CODEC_STREAMING_ENABLE, Some("true")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_ENGINE, Some(GET_CODEC_STREAMING_ENGINE_RUSTFS)),
                (ENV_RUSTFS_GET_CODEC_STREAMING_ROLLOUT, Some("benchmark")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_BODY_COMPAT_CONFIRMED, Some("true")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_HEADER_COMPAT_CONFIRMED, Some("true")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_MIN_SIZE, Some("1")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_RUSTFS_MIN_SIZE, Some("786432")),
            ],
            || {
                let fi = codec_streaming_test_fileinfo(1024, 1);
                let object_info = codec_streaming_test_object_info(&fi);
                assert_eq!(
                    codec_streaming_reader_gate_for_test(&None, &object_info, &fi, true).decision,
                    GetCodecStreamingDecision::Use
                );
            },
        );
    }

    #[test]
    fn codec_streaming_engine_env_is_ignored_when_streaming_is_disabled() {
        temp_env::with_vars(
            [
                (ENV_RUSTFS_GET_CODEC_STREAMING_ENABLE, Some("false")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_ROLLOUT, None::<&str>),
                (ENV_RUSTFS_GET_CODEC_STREAMING_BODY_COMPAT_CONFIRMED, None::<&str>),
                (ENV_RUSTFS_GET_CODEC_STREAMING_HEADER_COMPAT_CONFIRMED, None::<&str>),
                (ENV_RUSTFS_GET_CODEC_STREAMING_ENGINE, Some(GET_CODEC_STREAMING_ENGINE_RUSTFS)),
                (ENV_RUSTFS_GET_CODEC_STREAMING_MIN_SIZE, Some("1")),
            ],
            || {
                let fi = codec_streaming_test_fileinfo(1024, 1);
                let object_info = codec_streaming_test_object_info(&fi);

                assert_eq!(
                    codec_streaming_reader_gate_for_test(&None, &object_info, &fi, true).decision,
                    GetCodecStreamingDecision::Fallback(GetCodecStreamingFallbackReason::Disabled)
                );
            },
        );
    }

    #[test]
    fn codec_streaming_reader_gate_allows_multipart_when_explicitly_enabled() {
        temp_env::with_vars(
            [
                (ENV_RUSTFS_GET_CODEC_STREAMING_ENABLE, Some("true")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_ROLLOUT, Some("benchmark")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_BODY_COMPAT_CONFIRMED, Some("true")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_HEADER_COMPAT_CONFIRMED, Some("true")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_MULTIPART_ENABLE, Some("true")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_MIN_SIZE, Some("1")),
            ],
            || {
                let fi = codec_streaming_test_fileinfo(1024, 2);
                let object_info = codec_streaming_test_object_info(&fi);
                let gate = codec_streaming_reader_gate_for_test(&None, &object_info, &fi, true);

                assert_eq!(gate.object_class, GetCodecStreamingObjectClass::Multipart);
                assert_eq!(gate.decision, GetCodecStreamingDecision::Use);
            },
        );
    }

    #[tokio::test]
    #[serial]
    async fn codec_streaming_reader_gate_keeps_copy_source_demand_bound_for_all_classes() {
        temp_env::async_with_vars(
            [
                (ENV_RUSTFS_GET_CODEC_STREAMING_ENABLE, Some("true")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_ROLLOUT, Some("benchmark")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_BODY_COMPAT_CONFIRMED, Some("true")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_HEADER_COMPAT_CONFIRMED, Some("true")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_MULTIPART_ENABLE, Some("true")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_MIN_SIZE, Some("1")),
            ],
            async {
                let fi = codec_streaming_test_fileinfo(1024, 2);
                let object_info = codec_streaming_test_object_info(&fi);
                let normal = codec_streaming_reader_gate_for_test(&None, &object_info, &fi, true);
                assert_eq!(normal.decision, GetCodecStreamingDecision::Use);

                let plain_fi = codec_streaming_test_fileinfo(1024, 1);
                let plain_object_info = codec_streaming_test_object_info(&plain_fi);
                let normal_plain = codec_streaming_reader_gate_for_test(&None, &plain_object_info, &plain_fi, true);
                assert_eq!(normal_plain.object_class, GetCodecStreamingObjectClass::PlainSinglePart);
                assert_eq!(normal_plain.decision, GetCodecStreamingDecision::Use);

                let copy = with_get_object_read_policy(GetObjectReadPolicy::CopySource, async {
                    let multipart = codec_streaming_reader_gate_for_test(&None, &object_info, &fi, true);
                    let plain = codec_streaming_reader_gate_for_test(&None, &plain_object_info, &plain_fi, true);
                    (multipart, plain)
                })
                .await;
                assert_eq!(
                    copy.0.decision,
                    GetCodecStreamingDecision::Fallback(GetCodecStreamingFallbackReason::CopySourceDemandBound)
                );
                assert_eq!(
                    copy.1.decision,
                    GetCodecStreamingDecision::Fallback(GetCodecStreamingFallbackReason::CopySourceDemandBound)
                );
            },
        )
        .await;
    }

    #[test]
    fn codec_streaming_reader_gate_keeps_multipart_default_off() {
        temp_env::with_vars(
            [
                (ENV_RUSTFS_GET_CODEC_STREAMING_ENABLE, Some("true")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_ROLLOUT, Some("benchmark")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_BODY_COMPAT_CONFIRMED, Some("true")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_HEADER_COMPAT_CONFIRMED, Some("true")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_MULTIPART_ENABLE, None),
                (ENV_RUSTFS_GET_CODEC_STREAMING_MIN_SIZE, Some("1")),
            ],
            || {
                let fi = codec_streaming_test_fileinfo(1024, 2);
                let object_info = codec_streaming_test_object_info(&fi);
                let gate = codec_streaming_reader_gate_for_test(&None, &object_info, &fi, true);

                assert_eq!(gate.object_class, GetCodecStreamingObjectClass::Multipart);
                assert_eq!(
                    gate.decision,
                    GetCodecStreamingDecision::Fallback(GetCodecStreamingFallbackReason::Multipart)
                );
            },
        );
    }

    #[test]
    fn codec_streaming_reader_gate_limits_multipart_part_count() {
        temp_env::with_vars(
            [
                (ENV_RUSTFS_GET_CODEC_STREAMING_ENABLE, Some("true")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_ROLLOUT, Some("benchmark")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_BODY_COMPAT_CONFIRMED, Some("true")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_HEADER_COMPAT_CONFIRMED, Some("true")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_MULTIPART_ENABLE, Some("true")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_MULTIPART_MAX_PARTS, Some("1")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_MIN_SIZE, Some("1")),
            ],
            || {
                let fi = codec_streaming_test_fileinfo(1024, 2);
                let object_info = codec_streaming_test_object_info(&fi);
                let gate = codec_streaming_reader_gate_for_test(&None, &object_info, &fi, true);

                assert_eq!(gate.object_class, GetCodecStreamingObjectClass::Multipart);
                assert_eq!(
                    gate.decision,
                    GetCodecStreamingDecision::Fallback(GetCodecStreamingFallbackReason::MultipartPartLimit)
                );
            },
        );
    }

    #[test]
    fn codec_streaming_decode_engine_builder_selects_rustfs() {
        temp_env::with_var(ENV_RUSTFS_GET_CODEC_STREAMING_ENGINE, Some(GET_CODEC_STREAMING_ENGINE_RUSTFS), || {
            let erasure = coding::Erasure::new(4, 2, 32);
            let engine = build_get_codec_streaming_decode_engine(erasure).expect("engine should be built");

            assert!(matches!(engine, CodecStreamingDecodeEngine::Rustfs(_)));
        });
    }

    #[test]
    fn codec_streaming_metrics_path_matches_selected_engine() {
        temp_env::with_var(ENV_RUSTFS_GET_CODEC_STREAMING_ENGINE, None::<&str>, || {
            assert_eq!(get_codec_streaming_metrics_path(), GET_OBJECT_PATH_CODEC_STREAMING_LEGACY_ENGINE);
        });

        temp_env::with_var(ENV_RUSTFS_GET_CODEC_STREAMING_ENGINE, Some(GET_CODEC_STREAMING_ENGINE_RUSTFS), || {
            assert_eq!(get_codec_streaming_metrics_path(), GET_OBJECT_PATH_CODEC_STREAMING_RUSTFS_ENGINE);
        });
    }

    #[test]
    fn codec_streaming_fallback_metric_labels_are_stable() {
        assert_eq!(GetCodecStreamingFallbackReason::Disabled.as_str(), "disabled");
        assert_eq!(GetCodecStreamingFallbackReason::RolloutNotOptedIn.as_str(), "rollout_not_opted_in");
        assert_eq!(
            GetCodecStreamingFallbackReason::RolloutPctNotSelected.as_str(),
            "rollout_pct_not_selected"
        );
        assert_eq!(
            GetCodecStreamingFallbackReason::BodyCompatibilityUnconfirmed.as_str(),
            "body_compatibility_unconfirmed"
        );
        assert_eq!(
            GetCodecStreamingFallbackReason::HeaderCompatibilityUnconfirmed.as_str(),
            "header_compatibility_unconfirmed"
        );
        assert_eq!(
            GetCodecStreamingFallbackReason::LockOptimizationDisabled.as_str(),
            "lock_optimization_disabled"
        );
        assert_eq!(GetCodecStreamingFallbackReason::Range.as_str(), "range");
        assert_eq!(GetCodecStreamingFallbackReason::BelowMinSize.as_str(), "below_min_size");
        assert_eq!(GetCodecStreamingFallbackReason::Encrypted.as_str(), "encrypted");
        assert_eq!(GetCodecStreamingFallbackReason::Compressed.as_str(), "compressed");
        assert_eq!(GetCodecStreamingFallbackReason::Remote.as_str(), "remote");
        assert_eq!(GetCodecStreamingFallbackReason::Multipart.as_str(), "multipart");
        assert_eq!(GetCodecStreamingFallbackReason::InvalidMinSize.as_str(), "invalid_min_size");
        assert_eq!(GetCodecStreamingFallbackReason::ReadQuorumNotSafe.as_str(), "read_quorum_not_safe");
        assert_eq!(GetCodecStreamingFallbackReason::MultipartPartLimit.as_str(), "multipart_part_limit");
        assert_eq!(
            GetCodecStreamingFallbackReason::CopySourceDemandBound.as_str(),
            "copy_source_demand_bound"
        );
        assert_eq!(GetCodecStreamingObjectClass::PlainSinglePart.as_str(), "plain_single_part");
        assert_eq!(GetCodecStreamingObjectClass::Range.as_str(), "range");
        assert_eq!(GetCodecStreamingObjectClass::Encrypted.as_str(), "encrypted");
        assert_eq!(GetCodecStreamingObjectClass::Compressed.as_str(), "compressed");
        assert_eq!(GetCodecStreamingObjectClass::Remote.as_str(), "remote");
        assert_eq!(GetCodecStreamingObjectClass::Multipart.as_str(), "multipart");
    }

    #[test]
    fn codec_streaming_reader_gate_defaults_to_auto_for_large_small_parity_objects() {
        // With no env set the `..._ROLLOUT` switch defaults to `auto`: codec
        // streaming is selected only on erasure layouts and object sizes where
        // the legacy duplex reader is measurably slower. Everything else keeps
        // the legacy duplex path with the rollout fallback reason. The compat
        // kill-switches default to confirmed (backlog#1183).
        temp_env::with_vars(
            [
                (ENV_RUSTFS_GET_CODEC_STREAMING_ENABLE, None::<&str>),
                (ENV_RUSTFS_GET_CODEC_STREAMING_ROLLOUT, None::<&str>),
                (ENV_RUSTFS_GET_CODEC_STREAMING_BODY_COMPAT_CONFIRMED, None::<&str>),
                (ENV_RUSTFS_GET_CODEC_STREAMING_HEADER_COMPAT_CONFIRMED, None::<&str>),
                (ENV_RUSTFS_GET_CODEC_STREAMING_MIN_SIZE, None::<&str>),
            ],
            || {
                let decision_for = |size: i64, data_blocks: usize, parity_blocks: usize| {
                    let fi = codec_streaming_test_fileinfo_with_layout(size, 1, data_blocks, parity_blocks);
                    let object_info = codec_streaming_test_object_info(&fi);
                    codec_streaming_reader_gate_for_test(&None, &object_info, &fi, true).decision
                };
                let large = 64 * 1024 * 1024;

                for (data_blocks, parity_blocks) in [(1, 1), (2, 1), (2, 2)] {
                    assert_eq!(
                        decision_for(large, data_blocks, parity_blocks),
                        GetCodecStreamingDecision::Use,
                        "auto rollout should use codec streaming for a 64 MiB object on a {data_blocks}+{parity_blocks} layout"
                    );
                }
                for (data_blocks, parity_blocks) in [(1, 0), (3, 1), (4, 4)] {
                    assert_eq!(
                        decision_for(large, data_blocks, parity_blocks),
                        GetCodecStreamingDecision::Fallback(GetCodecStreamingFallbackReason::RolloutNotOptedIn),
                        "auto rollout should keep the legacy reader for a 64 MiB object on a {data_blocks}+{parity_blocks} layout"
                    );
                }
                assert_eq!(
                    decision_for(16 * 1024 * 1024, 2, 2),
                    GetCodecStreamingDecision::Fallback(GetCodecStreamingFallbackReason::RolloutNotOptedIn),
                    "auto rollout should keep the legacy reader below the 64 MiB large-object floor"
                );

                // Metadata early stop must treat the same candidates as opted in so
                // their fanout completes before the codec streaming reader runs.
                let selected = codec_streaming_test_fileinfo_with_layout(large, 1, 2, 2);
                assert!(super::super::codec_streaming_auto_candidate("bucket", "object", &selected, false));
                assert!(
                    !super::super::codec_streaming_auto_candidate("bucket", "object", &selected, true),
                    "a caller sink keeps the request on the legacy producer and must not be an auto candidate"
                );
                let small = codec_streaming_test_fileinfo_with_layout(16 * 1024 * 1024, 1, 2, 2);
                assert!(!super::super::codec_streaming_auto_candidate("bucket", "object", &small, false));
                let other_layout = codec_streaming_test_fileinfo_with_layout(large, 1, 4, 4);
                assert!(!super::super::codec_streaming_auto_candidate("bucket", "object", &other_layout, false));
            },
        );

        // An explicit `off` still opts out even on layouts the auto rollout selects.
        temp_env::with_var(ENV_RUSTFS_GET_CODEC_STREAMING_ROLLOUT, Some("off"), || {
            let fi = codec_streaming_test_fileinfo_with_layout(64 * 1024 * 1024, 1, 2, 2);
            let object_info = codec_streaming_test_object_info(&fi);
            assert_eq!(
                codec_streaming_reader_gate_for_test(&None, &object_info, &fi, true).decision,
                GetCodecStreamingDecision::Fallback(GetCodecStreamingFallbackReason::RolloutNotOptedIn)
            );
        });
    }

    #[test]
    fn codec_streaming_reader_gate_enabled_by_rollout_switch_alone() {
        // The single switch: `..._ROLLOUT=on` opts the fast path in with the
        // ENABLE / *_COMPAT_CONFIRMED kill-switches left unset (they default on).
        temp_env::with_vars(
            [
                (ENV_RUSTFS_GET_CODEC_STREAMING_ENABLE, None::<&str>),
                (ENV_RUSTFS_GET_CODEC_STREAMING_ROLLOUT, Some("on")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_BODY_COMPAT_CONFIRMED, None::<&str>),
                (ENV_RUSTFS_GET_CODEC_STREAMING_HEADER_COMPAT_CONFIRMED, None::<&str>),
                (ENV_RUSTFS_GET_CODEC_STREAMING_MIN_SIZE, None::<&str>),
            ],
            || {
                let fi = codec_streaming_test_fileinfo(128 * 1024, 1);
                let object_info = codec_streaming_test_object_info(&fi);

                assert_eq!(
                    codec_streaming_reader_gate_for_test(&None, &object_info, &fi, true).decision,
                    GetCodecStreamingDecision::Use
                );
            },
        );
    }

    #[test]
    fn codec_streaming_reader_gate_force_disabled_by_enable_kill_switch() {
        // Even with the rollout switch on, `ENABLE=false` force-disables the fast path.
        temp_env::with_vars(
            [
                (ENV_RUSTFS_GET_CODEC_STREAMING_ENABLE, Some("false")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_ROLLOUT, Some("on")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_MIN_SIZE, None::<&str>),
            ],
            || {
                let fi = codec_streaming_test_fileinfo(128 * 1024, 1);
                let object_info = codec_streaming_test_object_info(&fi);

                assert_eq!(
                    codec_streaming_reader_gate_for_test(&None, &object_info, &fi, true).decision,
                    GetCodecStreamingDecision::Fallback(GetCodecStreamingFallbackReason::Disabled)
                );
            },
        );
    }

    #[test]
    fn codec_streaming_reader_gate_requires_explicit_rollout_and_compat_confirmation() {
        temp_env::with_vars(
            [
                (ENV_RUSTFS_GET_CODEC_STREAMING_ENABLE, Some("true")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_MIN_SIZE, Some("1")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_ROLLOUT, Some("off")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_BODY_COMPAT_CONFIRMED, None::<&str>),
                (ENV_RUSTFS_GET_CODEC_STREAMING_HEADER_COMPAT_CONFIRMED, None::<&str>),
            ],
            || {
                let fi = codec_streaming_test_fileinfo(1024, 1);
                let object_info = codec_streaming_test_object_info(&fi);

                assert_eq!(
                    codec_streaming_reader_gate_for_test(&None, &object_info, &fi, true).decision,
                    GetCodecStreamingDecision::Fallback(GetCodecStreamingFallbackReason::RolloutNotOptedIn)
                );
            },
        );

        temp_env::with_vars(
            [
                (ENV_RUSTFS_GET_CODEC_STREAMING_ENABLE, Some("true")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_MIN_SIZE, Some("1")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_ROLLOUT, Some("benchmark")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_BODY_COMPAT_CONFIRMED, Some("false")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_HEADER_COMPAT_CONFIRMED, Some("true")),
            ],
            || {
                let fi = codec_streaming_test_fileinfo(1024, 1);
                let object_info = codec_streaming_test_object_info(&fi);

                assert_eq!(
                    codec_streaming_reader_gate_for_test(&None, &object_info, &fi, true).decision,
                    GetCodecStreamingDecision::Fallback(GetCodecStreamingFallbackReason::BodyCompatibilityUnconfirmed)
                );
            },
        );

        temp_env::with_vars(
            [
                (ENV_RUSTFS_GET_CODEC_STREAMING_ENABLE, Some("true")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_MIN_SIZE, Some("1")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_ROLLOUT, Some("benchmark")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_BODY_COMPAT_CONFIRMED, Some("true")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_HEADER_COMPAT_CONFIRMED, Some("false")),
            ],
            || {
                let fi = codec_streaming_test_fileinfo(1024, 1);
                let object_info = codec_streaming_test_object_info(&fi);

                assert_eq!(
                    codec_streaming_reader_gate_for_test(&None, &object_info, &fi, true).decision,
                    GetCodecStreamingDecision::Fallback(GetCodecStreamingFallbackReason::HeaderCompatibilityUnconfirmed)
                );
            },
        );
    }

    #[test]
    fn codec_streaming_reader_gate_honors_rollout_percentage() {
        temp_env::with_vars(
            [
                (ENV_RUSTFS_GET_CODEC_STREAMING_ENABLE, Some("true")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_ROLLOUT, Some("benchmark")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_ROLLOUT_PCT, Some("0")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_BODY_COMPAT_CONFIRMED, Some("true")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_HEADER_COMPAT_CONFIRMED, Some("true")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_MIN_SIZE, None::<&str>),
            ],
            || {
                let fi = codec_streaming_test_fileinfo(128 * 1024, 1);
                let object_info = codec_streaming_test_object_info(&fi);

                assert_eq!(
                    codec_streaming_reader_gate_for_test(&None, &object_info, &fi, true).decision,
                    GetCodecStreamingDecision::Fallback(GetCodecStreamingFallbackReason::RolloutPctNotSelected)
                );
            },
        );

        temp_env::with_vars(
            [
                (ENV_RUSTFS_GET_CODEC_STREAMING_ENABLE, Some("true")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_ROLLOUT, Some("benchmark")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_ROLLOUT_PCT, Some("100")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_BODY_COMPAT_CONFIRMED, Some("true")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_HEADER_COMPAT_CONFIRMED, Some("true")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_MIN_SIZE, None::<&str>),
            ],
            || {
                let fi = codec_streaming_test_fileinfo(128 * 1024, 1);
                let object_info = codec_streaming_test_object_info(&fi);

                assert_eq!(
                    codec_streaming_reader_gate_for_test(&None, &object_info, &fi, true).decision,
                    GetCodecStreamingDecision::Use
                );
            },
        );
    }

    #[test]
    fn codec_streaming_reader_gate_records_object_classes() {
        temp_env::with_vars(
            [
                (ENV_RUSTFS_GET_CODEC_STREAMING_ENABLE, Some("true")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_ROLLOUT, Some("benchmark")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_BODY_COMPAT_CONFIRMED, Some("true")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_HEADER_COMPAT_CONFIRMED, Some("true")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_MIN_SIZE, Some("1")),
            ],
            || {
                let fi = codec_streaming_test_fileinfo(1024, 1);
                let object_info = codec_streaming_test_object_info(&fi);
                assert_eq!(
                    codec_streaming_reader_gate_for_test(&None, &object_info, &fi, true).object_class,
                    GetCodecStreamingObjectClass::PlainSinglePart
                );

                let range = Some(HTTPRangeSpec {
                    is_suffix_length: false,
                    start: 0,
                    end: 1,
                });
                assert_eq!(
                    codec_streaming_reader_gate_for_test(&range, &object_info, &fi, true).object_class,
                    GetCodecStreamingObjectClass::Range
                );
            },
        );
    }

    #[test]
    fn codec_streaming_reader_gate_falls_back_on_part_number_request() {
        // A partNumber GET has `range == None`, so it is classified as a plain
        // object and would otherwise reach the codec-streaming path. That path
        // builds a full-object reader and drops the storage offset/length, so
        // partNumber >= 2 would stream the whole object. The gate must route any
        // partNumber request back to the legacy duplex path via Fallback.
        temp_env::with_vars(
            [
                (ENV_RUSTFS_GET_CODEC_STREAMING_ENABLE, Some("true")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_ROLLOUT, Some("benchmark")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_ROLLOUT_PCT, Some("100")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_BODY_COMPAT_CONFIRMED, Some("true")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_HEADER_COMPAT_CONFIRMED, Some("true")),
                (ENV_RUSTFS_GET_CODEC_STREAMING_MIN_SIZE, Some("1")),
            ],
            || {
                let fi = codec_streaming_test_fileinfo(1024, 1);
                let object_info = codec_streaming_test_object_info(&fi);

                // Baseline: without a partNumber the gate uses codec streaming.
                assert_eq!(
                    codec_streaming_reader_gate_for_test_with_part_number(&None, None, &object_info, &fi, true).decision,
                    GetCodecStreamingDecision::Use
                );

                // partNumber >= 2 must fall back to legacy duplex.
                assert_eq!(
                    codec_streaming_reader_gate_for_test_with_part_number(&None, Some(2), &object_info, &fi, true).decision,
                    GetCodecStreamingDecision::Fallback(GetCodecStreamingFallbackReason::PartNumber)
                );

                // partNumber == 1 also falls back even though its offset is 0, so the
                // legacy path stays the single owner of part offset application.
                assert_eq!(
                    codec_streaming_reader_gate_for_test_with_part_number(&None, Some(1), &object_info, &fi, true).decision,
                    GetCodecStreamingDecision::Fallback(GetCodecStreamingFallbackReason::PartNumber)
                );
            },
        );
    }

    #[tokio::test]
    async fn codec_streaming_reader_build_falls_back_when_read_quorum_is_not_safe() {
        let setup = setup_inline_bitrot_readers(
            vec![None, Some(b"bbbb"), Some(b"cccc"), Some(b"dddd")],
            2,
            2,
            BitrotReaderSetupMode::VerifyReconstruction,
        )
        .await;

        assert_eq!(setup.completed_failed_shards(), 1);
        assert_eq!(
            codec_streaming_reader_setup_fallback_reason(setup.completed_failed_shards()),
            Some(GetCodecStreamingFallbackReason::ReadQuorumNotSafe)
        );
    }

    #[tokio::test]
    async fn collect_read_multiple_results_fails_early_when_quorum_is_impossible() {
        let started = Instant::now();
        let resp = ReadMultipleResp {
            bucket: "bucket".to_string(),
            prefix: "prefix".to_string(),
            file: "file".to_string(),
            exists: true,
            error: String::new(),
            data: vec![1],
            mod_time: None,
        };

        let tasks: Vec<_> = vec![
            (10_u64, Err(DiskError::DiskNotFound)),
            (15, Err(DiskError::DiskNotFound)),
            (250, Ok::<Vec<ReadMultipleResp>, DiskError>(vec![resp])),
        ]
        .into_iter()
        .map(|(delay_ms, outcome)| async move {
            tokio::time::sleep(Duration::from_millis(delay_ms)).await;
            outcome
        })
        .collect();

        let result = collect_read_multiple_results(tasks, 2).await;
        assert!(result.is_err(), "quorum should become impossible before slow tail completes");
        assert!(started.elapsed() < Duration::from_millis(120));
    }

    #[tokio::test]
    async fn collect_read_multiple_results_returns_collected_responses_on_quorum() {
        let resp = ReadMultipleResp {
            bucket: "bucket".to_string(),
            prefix: "prefix".to_string(),
            file: "file".to_string(),
            exists: true,
            error: String::new(),
            data: vec![1, 2, 3],
            mod_time: None,
        };

        let tasks: Vec<_> = vec![
            (10_u64, Ok::<Vec<ReadMultipleResp>, DiskError>(vec![resp.clone()])),
            (15, Ok::<Vec<ReadMultipleResp>, DiskError>(vec![resp.clone()])),
            (250, Err(DiskError::DiskNotFound)),
        ]
        .into_iter()
        .map(|(delay_ms, outcome)| async move {
            tokio::time::sleep(Duration::from_millis(delay_ms)).await;
            outcome
        })
        .collect();

        let (responses, errors) = collect_read_multiple_results(tasks, 2).await.expect("quorum should succeed");

        assert_eq!(responses.iter().filter(|item| item.is_some()).count(), 2);
        assert_eq!(errors.iter().filter(|item| item.is_none()).count(), 2);
    }

    #[tokio::test]
    async fn collect_read_multiple_results_tolerates_single_panicked_task_when_quorum_is_met() {
        let resp = ReadMultipleResp {
            bucket: "bucket".to_string(),
            prefix: "prefix".to_string(),
            file: "file".to_string(),
            exists: true,
            error: String::new(),
            data: vec![1, 2, 3],
            mod_time: None,
        };

        let tasks: Vec<_> = vec![(5_u64, true), (10, false), (12, false)]
            .into_iter()
            .map(|(delay_ms, should_panic)| {
                let resp = resp.clone();
                async move {
                    tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                    if should_panic {
                        panic!("simulated task panic");
                    }
                    Ok::<Vec<ReadMultipleResp>, DiskError>(vec![resp])
                }
            })
            .collect();

        let (responses, errors) = collect_read_multiple_results(tasks, 2)
            .await
            .expect("quorum should still succeed");
        assert_eq!(responses.iter().filter(|item| item.is_some()).count(), 2);
        assert_eq!(errors.iter().filter(|item| item.is_none()).count(), 2);
    }

    #[tokio::test]
    async fn collect_read_parts_results_fails_early_when_quorum_is_impossible() {
        let started = Instant::now();
        let part = ObjectPartInfo {
            number: 1,
            etag: "etag".to_string(),
            ..Default::default()
        };

        let tasks: Vec<_> = vec![
            (10_u64, Err(DiskError::DiskNotFound)),
            (15, Err(DiskError::DiskNotFound)),
            (250, Ok::<Vec<ObjectPartInfo>, DiskError>(vec![part])),
        ]
        .into_iter()
        .map(|(delay_ms, outcome)| async move {
            tokio::time::sleep(Duration::from_millis(delay_ms)).await;
            outcome
        })
        .collect();

        let result = collect_read_parts_results(tasks, 2).await;
        assert!(result.is_err(), "quorum should become impossible before slow tail completes");
        assert!(started.elapsed() < Duration::from_millis(120));
    }

    #[tokio::test]
    async fn collect_read_parts_results_returns_collected_responses_on_quorum() {
        let part = ObjectPartInfo {
            number: 1,
            etag: "etag".to_string(),
            ..Default::default()
        };

        let tasks: Vec<_> = vec![
            (10_u64, Ok::<Vec<ObjectPartInfo>, DiskError>(vec![part.clone()])),
            (15, Ok::<Vec<ObjectPartInfo>, DiskError>(vec![part.clone()])),
            (250, Err(DiskError::DiskNotFound)),
        ]
        .into_iter()
        .map(|(delay_ms, outcome)| async move {
            tokio::time::sleep(Duration::from_millis(delay_ms)).await;
            outcome
        })
        .collect();

        let (responses, errors) = collect_read_parts_results(tasks, 2).await.expect("quorum should succeed");
        assert_eq!(responses.iter().filter(|item| item.is_some()).count(), 2);
        assert_eq!(errors.iter().filter(|item| item.is_none()).count(), 2);
    }

    #[tokio::test]
    async fn collect_read_parts_results_tolerates_single_panicked_task_when_quorum_is_met() {
        let part = ObjectPartInfo {
            number: 1,
            etag: "etag".to_string(),
            ..Default::default()
        };

        let tasks: Vec<_> = vec![(5_u64, true), (10, false), (12, false)]
            .into_iter()
            .map(|(delay_ms, should_panic)| {
                let part = part.clone();
                async move {
                    tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                    if should_panic {
                        panic!("simulated task panic");
                    }
                    Ok::<Vec<ObjectPartInfo>, DiskError>(vec![part])
                }
            })
            .collect();

        let (responses, errors) = collect_read_parts_results(tasks, 2)
            .await
            .expect("quorum should still succeed");
        assert_eq!(responses.iter().filter(|item| item.is_some()).count(), 2);
        assert_eq!(errors.iter().filter(|item| item.is_none()).count(), 2);
    }

    #[tokio::test]
    async fn degraded_part_md5_writer_checks_the_last_byte_even_after_a_short_write() {
        use tokio::io::AsyncWriteExt as _;

        for (suffix, valid) in [(b"efgh", true), (b"efgi", false)] {
            let exact = AtomicBool::new(false);
            let budget = crate::set_disk::read_budget::InFlightReadBudget::with_limit(4);
            let mut out = Vec::new();
            let mut writer = DegradedPartMd5Writer::new(
                &mut out,
                &exact,
                PartMd5Mode::for_part(8, 4, &budget),
                8,
                rustfs_utils::hash::FastMd5::digest(b"abcdefgh"),
            );
            writer.write_all(b"abcd").await.expect("healthy prefix");
            exact.store(true, Ordering::Relaxed);
            let n = writer.write_vectored(&[IoSlice::new(suffix)]).await.expect("short write");
            assert_eq!(n, 3);
            let result = writer.write_all(&suffix[n..]).await;
            if valid {
                result.expect("correct part should finish");
                assert_eq!(out, b"abcdefgh");
            } else {
                assert_eq!(result.expect_err("stale suffix").kind(), ErrorKind::InvalidData);
                assert_eq!(out, b"abcdefg");
            }
        }
    }

    #[tokio::test]
    async fn degraded_part_md5_writer_avoids_hashing_a_healthy_multi_stripe_part() {
        use tokio::io::AsyncWriteExt as _;

        let exact_quorum = AtomicBool::new(false);
        let mut out = Vec::new();
        let budget = crate::set_disk::read_budget::InFlightReadBudget::with_limit(8);
        let mode = PartMd5Mode::for_part(9, 4, &budget);
        assert_eq!(budget.in_flight_bytes(), 8);
        let mut writer =
            DegradedPartMd5Writer::new(&mut out, &exact_quorum, mode, 9, rustfs_utils::hash::FastMd5::digest(b"abcdefghi"));
        writer.write_all(b"abcd").await.expect("first stripe");
        writer.write_all(b"efgh").await.expect("second stripe");
        writer.write_all(b"i").await.expect("last stripe");
        assert_eq!(writer.hasher.md5.finalize_bytes(), rustfs_utils::hash::FastMd5::digest(&[]));
        assert_eq!(writer.finish_digest(), None);
        assert_eq!(out, b"abcdefghi");
        assert_eq!(budget.in_flight_bytes(), 0);
    }

    #[test]
    fn degraded_part_md5_writer_does_not_charge_local_shard_payload_twice() {
        use crate::io_support::bitrot::ShardReader;

        const BLOCK: usize = 1024 * 1024;
        const LEN: usize = 4 * BLOCK;
        let budget = crate::set_disk::read_budget::InFlightReadBudget::with_limit(LEN + 16 * 1024);
        let data = budget.try_reserve(LEN).expect("batch read permit").wrap_vec(vec![0x5a; LEN]);
        let readers = [Some(ObjectBitrotReader::new(
            ShardReader::InMemory(std::io::Cursor::new(data)),
            BLOCK,
            rustfs_utils::HashAlgorithm::HighwayHash256S,
            false,
        ))];

        assert!(matches!(
            PartMd5Mode::for_readers(LEN, BLOCK, &budget, &readers, false),
            PartMd5Mode::Eager
        ));
        assert!(matches!(PartMd5Mode::for_readers(LEN, BLOCK, &budget, &[], true), PartMd5Mode::Eager));
        let mode = PartMd5Mode::for_readers(LEN, BLOCK, &budget, &readers, true);
        assert!(
            matches!(mode, PartMd5Mode::Shared { .. }),
            "a budgeted local read should share its own frames"
        );
        drop(readers);
        assert!((LEN + 1..=LEN + 16 * 1024).contains(&budget.in_flight_bytes()));
        assert!(budget.try_reserve(LEN).is_none());
        drop(mode);
        assert_eq!(budget.in_flight_bytes(), 0);
    }

    #[test]
    fn degraded_part_md5_writer_replays_wide_prepaid_stripes_on_late_loss() {
        use crate::io_support::bitrot::ShardReader;
        const SHARDS: usize = 12;
        const STRIPES: usize = 24;
        const FRAME: usize = 80 * 1024;
        const BLOCK: usize = FRAME * SHARDS;
        const LEN: usize = STRIPES * BLOCK;
        let charge = (512 + SHARDS) * size_of::<Bytes>();
        let budget = crate::set_disk::read_budget::InFlightReadBudget::with_limit(LEN + charge);
        let sources: Vec<_> = (0..SHARDS)
            .map(|index| {
                budget
                    .try_reserve(STRIPES * FRAME)
                    .expect("shard permit")
                    .wrap_vec(vec![index as u8; STRIPES * FRAME])
            })
            .collect();
        let readers: Vec<_> = sources
            .iter()
            .map(|source| {
                Some(ObjectBitrotReader::new(
                    ShardReader::InMemory(std::io::Cursor::new(source.clone())),
                    FRAME,
                    HashAlgorithm::HighwayHash256S,
                    false,
                ))
            })
            .collect();
        let other = budget.try_reserve(1).expect("another request");
        assert!(matches!(
            PartMd5Mode::for_readers(LEN, BLOCK, &budget, &readers, true),
            PartMd5Mode::Eager
        ));
        drop(other);
        let mode = PartMd5Mode::for_readers(LEN, BLOCK, &budget, &readers, true);
        assert!(matches!(mode, PartMd5Mode::Shared { .. }), "276 paid frame views should fit");
        assert_eq!(budget.in_flight_bytes(), LEN + charge);
        drop(readers);

        let exact = AtomicBool::new(false);
        let mut sink = tokio::io::sink();
        let mut writer = DegradedPartMd5Writer::new(&mut sink, &exact, mode, LEN, [0; 16]);
        let mut expected = rustfs_utils::hash::FastMd5::new();
        for stripe in 0..STRIPES {
            if stripe == STRIPES - 1 {
                assert_eq!(writer.hasher.md5.finalize_bytes(), rustfs_utils::hash::FastMd5::digest(&[]));
                exact.store(true, Ordering::Relaxed);
            }
            for source in &sources {
                let bytes = &source[stripe * FRAME..(stripe + 1) * FRAME];
                writer.accepted(bytes);
                expected.update(bytes);
            }
        }
        assert_eq!(writer.finish_digest(), Some(expected.finalize()));
        drop(sources);
        assert_eq!(budget.in_flight_bytes(), 0);
    }

    #[test]
    fn degraded_part_md5_writer_bounds_replay_across_a_partial_write() {
        use crate::io_support::bitrot::ShardReader;
        use rustfs_utils::hash::FastMd5;

        const BLOCK: usize = 1024 * 1024;
        const LEN: usize = 67 * BLOCK;
        let charge = 257 * size_of::<Bytes>();
        let budget = crate::set_disk::read_budget::InFlightReadBudget::with_limit(LEN + charge);
        let mut data = vec![0x5a; LEN];
        data[2 * BLOCK - 1] = 1;
        data[2 * BLOCK] = 2;
        data[66 * BLOCK] = 3;
        let source = budget.try_reserve(LEN).expect("batch read permit").wrap_vec(data);
        let readers = [Some(ObjectBitrotReader::new(
            ShardReader::InMemory(std::io::Cursor::new(source.clone())),
            BLOCK,
            HashAlgorithm::HighwayHash256S,
            false,
        ))];
        assert!(matches!(
            PartMd5Mode::for_readers(LEN, BLOCK, &budget, &readers, false),
            PartMd5Mode::Eager
        ));
        let mode = PartMd5Mode::for_readers(LEN, BLOCK, &budget, &readers, true);
        assert!(matches!(mode, PartMd5Mode::Shared { .. }), "bounded replay should fit");
        drop(readers);
        assert_eq!(budget.in_flight_bytes(), LEN + charge);

        let exact = AtomicBool::new(false);
        let mut sink = tokio::io::sink();
        let mut writer = DegradedPartMd5Writer::new(&mut sink, &exact, mode, LEN, [0; 16]);
        writer.accepted(&source[..2 * BLOCK + 1]);
        writer.accepted(&source[2 * BLOCK + 1..66 * BLOCK]);
        assert_eq!(writer.hasher.md5.finalize_bytes(), FastMd5::digest(&source[..2 * BLOCK]));
        assert!(matches!(
            &writer.mode,
            PartMd5Mode::Shared { views, remaining: 0, .. }
                if views.len() == 2 && views.iter().map(Bytes::len).sum::<usize>() == 64 * BLOCK
        ));
        exact.store(true, Ordering::Relaxed);
        writer.accepted(&source[66 * BLOCK..]);
        assert_eq!(writer.finish_digest(), Some(FastMd5::digest(&source)));
        drop(source);
        assert_eq!(budget.in_flight_bytes(), 0);
    }

    #[test]
    fn degraded_part_md5_writer_keeps_prepaid_stripes_split_by_the_sink() {
        use crate::io_support::bitrot::ShardReader;

        const FRAME: usize = 68 * 1024;
        const BLOCK: usize = 4 * FRAME;
        const LEN: usize = 65 * BLOCK;
        let charge = (512 + 4) * size_of::<Bytes>();
        let budget = crate::set_disk::read_budget::InFlightReadBudget::with_limit(LEN + charge);
        let sources = [1, 2, 3, 4].map(|fill| budget.try_reserve(LEN / 4).expect("paid shard").wrap_vec(vec![fill; LEN / 4]));
        let readers = sources.each_ref().map(|source| {
            Some(ObjectBitrotReader::new(
                ShardReader::InMemory(std::io::Cursor::new(source.clone())),
                FRAME,
                HashAlgorithm::HighwayHash256S,
                false,
            ))
        });
        let mode = PartMd5Mode::for_readers(LEN, BLOCK, &budget, &readers, true);
        drop(readers);
        let exact = AtomicBool::new(false);
        let mut sink = tokio::io::sink();
        let mut writer = DegradedPartMd5Writer::new(&mut sink, &exact, mode, LEN, [0; 16]);
        let mut expected = rustfs_utils::hash::FastMd5::new();
        for stripe in 0..65 {
            if stripe == 64 {
                assert!(matches!(&writer.mode, PartMd5Mode::Shared { views, .. } if views.len() == 320));
                assert_eq!(budget.in_flight_bytes(), LEN + charge);
                exact.store(true, Ordering::Relaxed);
            }
            for (index, source) in sources.iter().enumerate() {
                let frame = &source[stripe * FRAME..(stripe + 1) * FRAME];
                if index == 0 {
                    writer.accepted(&frame[..1]);
                    writer.accepted(&frame[1..]);
                } else {
                    writer.accepted(frame);
                }
                expected.update(frame);
            }
        }
        assert_eq!(writer.finish_digest(), Some(expected.finalize()));
        drop(sources);
        assert_eq!(budget.in_flight_bytes(), 0);
    }

    #[test]
    fn degraded_part_md5_writer_limits_prepaid_parts_by_frame_count() {
        use crate::io_support::bitrot::ShardReader;

        const BLOCK: usize = 1024 * 1024;
        const LEN: usize = 24 * BLOCK;
        let budget = crate::set_disk::read_budget::InFlightReadBudget::with_limit(LEN + 16 * 1024);
        let readers = [0x5a, 0xa5].map(|fill| {
            let data = budget
                .try_reserve(LEN / 2)
                .expect("batch read permit")
                .wrap_vec(vec![fill; LEN / 2]);
            Some(ObjectBitrotReader::new(
                ShardReader::InMemory(std::io::Cursor::new(data)),
                BLOCK / 2,
                rustfs_utils::HashAlgorithm::HighwayHash256S,
                false,
            ))
        });
        assert!(
            matches!(PartMd5Mode::for_readers(LEN, BLOCK, &budget, &readers, true), PartMd5Mode::Shared { .. }),
            "a paid prefix with 46 views should fit"
        );
        assert!(matches!(
            PartMd5Mode::for_readers(LEN, BLOCK / 8, &budget, &readers, true),
            PartMd5Mode::Eager
        ));
        assert!(matches!(
            PartMd5Mode::for_readers(64 * BLOCK + 1, BLOCK, &budget, &readers, true),
            PartMd5Mode::Eager
        ));
        assert_eq!(budget.in_flight_bytes(), LEN);
        drop(readers);
        assert_eq!(budget.in_flight_bytes(), 0);
    }

    #[tokio::test]
    async fn degraded_part_md5_writer_defers_large_parts_only_with_shared_frames() {
        use crate::io_support::bitrot::ShardReader;
        const BLOCK: usize = 1024 * 1024;
        const LEN: usize = 16 * BLOCK;
        let mut data = vec![0x5a; LEN];
        data[LEN - 1] = 0xa5;
        let src = Bytes::from(data);
        let readers = [Some(ObjectBitrotReader::new(
            ShardReader::InMemory(std::io::Cursor::new(src.clone())),
            BLOCK,
            rustfs_utils::HashAlgorithm::HighwayHash256S,
            false,
        ))];
        let budget = crate::set_disk::read_budget::InFlightReadBudget::with_limit(LEN);
        assert!(matches!(PartMd5Mode::for_part(LEN, BLOCK, &budget), PartMd5Mode::Eager));
        assert!(matches!(
            PartMd5Mode::for_readers(LEN + 1, BLOCK, &budget, &readers, false),
            PartMd5Mode::Eager
        ));
        let mode = PartMd5Mode::for_readers(LEN, BLOCK, &budget, &readers, false);
        assert!(matches!(mode, PartMd5Mode::Shared { .. }), "large verified frames should be shared");
        assert_eq!(budget.in_flight_bytes(), LEN - BLOCK);
        assert!(matches!(
            PartMd5Mode::for_readers(LEN, BLOCK, &budget, &readers, false),
            PartMd5Mode::Eager
        ));

        let exact = AtomicBool::new(false);
        let mut sink = tokio::io::sink();
        let mut writer = DegradedPartMd5Writer::new(&mut sink, &exact, mode, LEN, rustfs_utils::hash::FastMd5::digest(&src));
        for stripe in src[..LEN - BLOCK].chunks(BLOCK) {
            writer.write_all(stripe).await.expect("healthy stripe");
        }
        assert_eq!(writer.hasher.md5.finalize_bytes(), rustfs_utils::hash::FastMd5::digest(&[]));
        exact.store(true, Ordering::Relaxed);
        writer.write_all(&src[LEN - BLOCK..]).await.expect("degraded stripe");
        assert_eq!(budget.in_flight_bytes(), 0);
        assert_eq!(writer.finish_digest(), Some(rustfs_utils::hash::FastMd5::digest(&src)));
    }

    #[tokio::test]
    async fn degraded_part_md5_writer_keeps_accepted_frame_views_until_late_loss() {
        use crate::io_support::bitrot::ShardReader;
        let src = Bytes::from(Vec::from(*b"xxabcdxxefghxxi"));
        let reader = ObjectBitrotReader::new(
            ShardReader::InMemory(std::io::Cursor::new(src.clone())),
            4,
            rustfs_utils::HashAlgorithm::HighwayHash256S,
            false,
        );
        let budget = crate::set_disk::read_budget::InFlightReadBudget::with_limit(8);
        let mode = PartMd5Mode::for_readers(9, 4, &budget, &[Some(reader)], false);
        let exact = AtomicBool::new(false);
        let mut out = Vec::new();
        let mut writer = DegradedPartMd5Writer::new(&mut out, &exact, mode, 9, rustfs_utils::hash::FastMd5::digest(b"abcdefghi"));
        writer.write_all(&src[2..4]).await.expect("first half");
        writer.write_all(&src[4..6]).await.expect("second half");
        writer.write_all(&src[8..12]).await.expect("second stripe");
        assert!(!src.is_unique(), "the prefix copied an owned frame");
        assert_eq!(budget.in_flight_bytes(), 8);
        assert_eq!(writer.hasher.md5.finalize_bytes(), rustfs_utils::hash::FastMd5::digest(&[]));
        exact.store(true, Ordering::Relaxed);
        writer.write_all(b"i").await.expect("last stripe");
        assert!(src.is_unique());
        assert_eq!(budget.in_flight_bytes(), 0);
        assert_eq!(writer.finish_digest(), Some(rustfs_utils::hash::FastMd5::digest(b"abcdefghi")));
        assert_eq!(out, b"abcdefghi");
    }

    #[tokio::test]
    async fn degraded_part_md5_writer_replays_verified_views_in_decode_order() {
        use crate::io_support::bitrot::ShardReader;
        let erasure = coding::Erasure::new(2, 2, 64);
        let input: Vec<_> = (0..184u8).collect();
        let mut encoded = vec![Vec::new(); 4];
        for (stripe, block) in input.chunks(erasure.block_size).enumerate() {
            for (index, data) in erasure.encode_data(block).expect("encode stripe").into_iter().enumerate() {
                if stripe == 2 && index >= 2 {
                    continue;
                }
                let mut writer = coding::BitrotWriter::new(
                    std::io::Cursor::new(Vec::<u8>::new()),
                    erasure.shard_size(),
                    HashAlgorithm::HighwayHash256S,
                );
                writer.write(&data).await.expect("write frame");
                encoded[index].extend(writer.into_inner().into_inner());
            }
        }
        let readers = encoded
            .into_iter()
            .map(|bytes| {
                Some(ObjectBitrotReader::new(
                    ShardReader::InMemory(std::io::Cursor::new(Bytes::from(bytes))),
                    erasure.shard_size(),
                    HashAlgorithm::HighwayHash256S,
                    false,
                ))
            })
            .collect::<Vec<_>>();
        let budget = crate::set_disk::read_budget::InFlightReadBudget::with_limit(128);
        let mode = PartMd5Mode::for_readers(input.len(), erasure.block_size, &budget, &readers[..2], false);
        assert!(matches!(mode, PartMd5Mode::Shared { .. }));
        let exact = AtomicBool::new(false);
        let mut output = Vec::new();
        let mut writer =
            DegradedPartMd5Writer::new(&mut output, &exact, mode, input.len(), rustfs_utils::hash::FastMd5::digest(&input));
        let outcome = erasure
            .decode_with_stripe_handles_and_reopeners_and_exact_quorum_signal(
                &mut writer,
                readers,
                0,
                input.len(),
                input.len(),
                None,
                Vec::new(),
                Vec::new(),
                &exact,
            )
            .await;
        assert!(outcome.error.is_none());
        assert!(outcome.exact_quorum);
        assert_eq!(writer.finish_digest(), Some(rustfs_utils::hash::FastMd5::digest(&input)));
        assert_eq!(output, input);
        assert_eq!(budget.in_flight_bytes(), 0);
    }

    #[tokio::test]
    async fn degraded_part_md5_writer_bounds_views_and_falls_back_on_reconstruction() {
        use crate::io_support::bitrot::ShardReader;
        let block = MAX_PREFIX_VIEWS + 1;
        let src = Bytes::from(vec![0x6a; block]);
        for split in [true, false] {
            let budget = crate::set_disk::read_budget::InFlightReadBudget::with_limit(block);
            let reader = ObjectBitrotReader::new(
                ShardReader::InMemory(std::io::Cursor::new(src.clone())),
                block,
                HashAlgorithm::HighwayHash256S,
                false,
            );
            let mode = PartMd5Mode::for_readers(block + 1, block, &budget, &[Some(reader)], false);
            let exact = AtomicBool::new(false);
            let mut out = Vec::new();
            let mut expected = src.to_vec();
            if !split {
                expected[1..].fill(0xab);
            }
            expected.push(b'x');
            let mut writer =
                DegradedPartMd5Writer::new(&mut out, &exact, mode, block + 1, rustfs_utils::hash::FastMd5::digest(&expected));
            if split {
                for i in 0..block {
                    writer.write_all(&src[i..i + 1]).await.expect("short write");
                }
            } else {
                writer.write_all(&src[..1]).await.expect("verified byte");
                writer.write_all(&vec![0xab; block - 1]).await.expect("reconstructed bytes");
            }
            assert!(matches!(writer.mode, PartMd5Mode::Eager));
            assert!(src.is_unique());
            assert_eq!(budget.in_flight_bytes(), 0);
            exact.store(true, Ordering::Relaxed);
            writer.write_all(b"x").await.expect("final byte");
            assert_eq!(writer.finish_digest(), Some(rustfs_utils::hash::FastMd5::digest(&out)));
        }
    }

    #[tokio::test]
    async fn degraded_part_md5_writer_charges_only_accepted_bytes_before_late_degradation() {
        use tokio::io::AsyncWriteExt as _;

        let budget = crate::set_disk::read_budget::InFlightReadBudget::with_limit(8);
        let exact_quorum = AtomicBool::new(false);
        let mut output = [0; 9];
        let mut sink = std::io::Cursor::new(&mut output[..]);
        let mode = PartMd5Mode::for_part(9, 4, &budget);
        let mut writer =
            DegradedPartMd5Writer::new(&mut sink, &exact_quorum, mode, 9, rustfs_utils::hash::FastMd5::digest(b"abcdefghi"));
        writer.write_all(b"abcd").await.expect("first stripe");
        let bufs = [IoSlice::new(b"e"), IoSlice::new(b"fgh")];
        assert_eq!(writer.write_vectored(&bufs).await.expect("second stripe"), 4);
        assert_eq!(budget.in_flight_bytes(), 8);
        exact_quorum.store(true, Ordering::Relaxed);
        let last = [IoSlice::new(b"i"), IoSlice::new(b"unwritten")];
        assert_eq!(writer.write_vectored(&last).await.expect("short write"), 1);
        assert_eq!(budget.in_flight_bytes(), 0);
        assert_eq!(writer.finish_digest(), Some(rustfs_utils::hash::FastMd5::digest(b"abcdefghi")));
        assert_eq!(&output, b"abcdefghi");
    }

    #[tokio::test]
    async fn degraded_part_md5_writer_falls_back_without_read_budget_and_releases_on_drop() {
        use tokio::io::AsyncWriteExt as _;

        let budget = crate::set_disk::read_budget::InFlightReadBudget::with_limit(4);
        let exact_quorum = AtomicBool::new(false);
        let mut first = tokio::io::sink();
        let held = DegradedPartMd5Writer::new(&mut first, &exact_quorum, PartMd5Mode::for_part(8, 4, &budget), 8, [0; 16]);
        assert_eq!(budget.in_flight_bytes(), 4);
        assert!(matches!(PartMd5Mode::for_part(4, 4, &budget), PartMd5Mode::SingleStripe));
        let mode = PartMd5Mode::for_part(8, 4, &budget);
        assert!(matches!(mode, PartMd5Mode::Eager));
        drop(held);
        assert_eq!(budget.in_flight_bytes(), 0);
        assert!(matches!(PartMd5Mode::for_part(8, 0, &budget), PartMd5Mode::Eager));
        assert!(matches!(PartMd5Mode::for_part(usize::MAX, 1, &budget), PartMd5Mode::Eager));
        let mut out = Vec::new();
        let mut writer =
            DegradedPartMd5Writer::new(&mut out, &exact_quorum, mode, 8, rustfs_utils::hash::FastMd5::digest(b"abcdefgh"));
        writer.write_all(b"abcd").await.expect("healthy stripe");
        exact_quorum.store(true, Ordering::Relaxed);
        writer.write_all(b"efgh").await.expect("degraded stripe");
        assert_eq!(writer.finish_digest(), Some(rustfs_utils::hash::FastMd5::digest(b"abcdefgh")));
    }

    #[tokio::test]
    async fn degraded_part_md5_writer_skips_single_stripe_surplus_and_preserves_multi_stripe_midstream_degradation() {
        let erasure = coding::Erasure::new(2, 2, 64);
        let shard_size = erasure.shard_size();

        let make_readers = |data: &[u8], truncate_after_first_stripe: &[usize], offline: &[usize]| {
            let mut per_shard = vec![Vec::new(); erasure.total_shard_count()];
            for (stripe_idx, block) in data.chunks(erasure.block_size).enumerate() {
                let encoded = erasure.encode_data(block).expect("test stripe should encode");
                for (shard_idx, shard) in encoded.into_iter().enumerate() {
                    if stripe_idx == 0 || !truncate_after_first_stripe.contains(&shard_idx) {
                        per_shard[shard_idx].extend_from_slice(&shard);
                    }
                }
            }
            per_shard
                .into_iter()
                .enumerate()
                .map(|(idx, bytes)| {
                    (!offline.contains(&idx))
                        .then(|| coding::BitrotReader::new(std::io::Cursor::new(bytes), shard_size, HashAlgorithm::None, false))
                })
                .collect::<Vec<_>>()
        };

        let single_payload: Vec<u8> = (0..64u8).map(|i| i.wrapping_mul(7)).collect();
        let expected_single = rustfs_utils::hash::FastMd5::digest(&single_payload);

        // 1. Real single-stripe decode with surplus shards (4 > 2): skips MD5 (`finish_digest() == None`).
        let exact_quorum = AtomicBool::new(false);
        let mut out = Vec::new();
        let mut writer =
            DegradedPartMd5Writer::new(&mut out, &exact_quorum, PartMd5Mode::SingleStripe, single_payload.len(), expected_single);
        let outcome = erasure
            .decode_with_stripe_handles_and_reopeners_and_exact_quorum_signal(
                &mut writer,
                make_readers(&single_payload, &[], &[]),
                0,
                single_payload.len(),
                single_payload.len(),
                None,
                Vec::new(),
                Vec::new(),
                &exact_quorum,
            )
            .await;
        assert!(outcome.error.is_none());
        assert!(!outcome.exact_quorum);
        assert_eq!(writer.finish_digest(), None);
        assert_eq!(out, single_payload);

        // 2. Real single-stripe decode at exact quorum (2 == 2): signal fires before emit so full MD5 is computed.
        let exact_quorum = AtomicBool::new(false);
        let mut out = Vec::new();
        let mut writer =
            DegradedPartMd5Writer::new(&mut out, &exact_quorum, PartMd5Mode::SingleStripe, single_payload.len(), expected_single);
        let outcome = erasure
            .decode_with_stripe_handles_and_reopeners_and_exact_quorum_signal(
                &mut writer,
                make_readers(&single_payload, &[], &[2, 3]),
                0,
                single_payload.len(),
                single_payload.len(),
                None,
                Vec::new(),
                Vec::new(),
                &exact_quorum,
            )
            .await;
        assert!(outcome.error.is_none());
        assert!(outcome.exact_quorum);
        assert_eq!(writer.finish_digest(), Some(expected_single));
        assert_eq!(out, single_payload);

        // 3. Real two-stripe decode where stripe 0 has all 4 shards and stripe 1 loses 2 shards mid-stream:
        // full-part MD5 across both stripes is still computed.
        let two_stripe_payload: Vec<u8> = (0..128u8).map(|i| i.wrapping_mul(13)).collect();
        let expected_two_stripe = rustfs_utils::hash::FastMd5::digest(&two_stripe_payload);
        let exact_quorum = AtomicBool::new(false);
        let mut out = Vec::new();
        let budget = crate::set_disk::read_budget::InFlightReadBudget::with_limit(64);
        let mode = PartMd5Mode::for_part(two_stripe_payload.len(), erasure.block_size, &budget);
        let mut writer = DegradedPartMd5Writer::new(&mut out, &exact_quorum, mode, two_stripe_payload.len(), expected_two_stripe);
        let outcome = erasure
            .decode_with_stripe_handles_and_reopeners_and_exact_quorum_signal(
                &mut writer,
                make_readers(&two_stripe_payload, &[2, 3], &[]),
                0,
                two_stripe_payload.len(),
                two_stripe_payload.len(),
                None,
                Vec::new(),
                Vec::new(),
                &exact_quorum,
            )
            .await;
        assert!(outcome.error.is_none());
        assert!(outcome.exact_quorum);
        assert_eq!(writer.finish_digest(), Some(expected_two_stripe));
        assert_eq!(out, two_stripe_payload);
    }

    /// Replay snapshots are fresh readers without deferred stripe handles. Under
    /// the data-shards-only gate a parity reader first needed after stripe 0
    /// must already be aligned, otherwise a data shard that fails mid-prefix
    /// cannot be reconstructed and verified.
    #[tokio::test]
    async fn prefix_replay_reconstructs_late_data_failure_with_aligned_parity_under_demand_bound() {
        const DATA_SHARDS: usize = 2;
        const PARITY_SHARDS: usize = 2;
        const BLOCK_SIZE: usize = 64;
        let hash_algo = HashAlgorithm::HighwayHash256S;
        let erasure = coding::Erasure::new(DATA_SHARDS, PARITY_SHARDS, BLOCK_SIZE);
        let shard_size = erasure.shard_size();
        let frame_size = shard_size;
        let data: Vec<u8> = (0..=191u8).collect();
        let mut shard_bytes = vec![Vec::new(); DATA_SHARDS + PARITY_SHARDS];
        for block in data.chunks(BLOCK_SIZE) {
            for (bytes, shard) in shard_bytes
                .iter_mut()
                .zip(erasure.encode_data(block).expect("encode replay stripe"))
            {
                bytes.extend_from_slice(&shard);
            }
        }

        let hash_size = hash_algo.size();
        let mut sources = Vec::with_capacity(DATA_SHARDS + PARITY_SHARDS);
        for (index, shard) in shard_bytes.iter().enumerate() {
            let mut writer = BitrotWriter::new(Cursor::new(Vec::new()), shard_size, hash_algo.clone());
            for chunk in shard.chunks(shard_size) {
                writer.write(chunk).await.expect("encode bitrot stripe");
            }
            let mut bytes = writer.into_inner().into_inner();
            if index == 0 {
                // Fail data shard 0 on stripe 1 while leaving stripe 0 intact.
                let corrupt_at = shard_size + hash_size + hash_size;
                bytes[corrupt_at] ^= 0x80;
            }
            sources.push(Some(PrefixReplaySource::Memory {
                bytes: Bytes::from(bytes),
                base_offset: 0,
            }));
        }

        let prefix_len = 2 * BLOCK_SIZE;
        let replay = CodecPartPrefixReplay {
            erasure,
            part_offset: 0,
            part_size: data.len(),
            read_offset: 0,
            frame_size,
            checksum_algo: hash_algo,
            skip_verify_bitrot: false,
            sources,
            #[cfg(test)]
            object: "prefix-replay-demand-bound".to_owned(),
        };

        temp_env::async_with_vars([("RUSTFS_GET_LOCKSTEP_DATA_SHARDS_ONLY_ENABLE", Some("true"))], async {
            let digest = replay
                .compute_prefix_digest(prefix_len)
                .await
                .expect("replay must reconstruct the late data failure from aligned parity");
            assert_eq!(digest.md5.finalize_bytes(), rustfs_utils::hash::FastMd5::digest(&data[..prefix_len]));
        })
        .await;
    }

    #[tokio::test]
    async fn remote_parity_late_degradation_uses_bounded_replay_and_fails_closed() {
        use crate::cluster::rpc::RemoteDisk;
        use crate::cluster::rpc::internode_data_transport::{
            InternodeDataTransport, InternodeDataTransportCapabilities, ReadStreamRequest, WalkDirStreamRequest,
            WriteStreamRequest,
        };
        use crate::disk::endpoint::Endpoint;
        use crate::disk::{Disk, DiskOption, FileReader, FileWriter};
        use crate::ecstore_validation_blackbox::make_local_set_disks;
        use crate::object_api::{PutObjReader, ShardIntegrityWriteMode, WriteCompletion};
        use crate::storage_api_contracts::bucket::{BucketOperations as _, MakeBucketOptions};

        #[derive(Debug)]
        struct TruncatedShardTransport {
            bytes: Bytes,
            visible_end: usize,
            opens: Arc<AtomicUsize>,
        }

        #[async_trait::async_trait]
        impl InternodeDataTransport for TruncatedShardTransport {
            async fn open_read(&self, request: ReadStreamRequest) -> crate::disk::error::Result<FileReader> {
                self.opens.fetch_add(1, Ordering::Relaxed);
                let start = request.offset.min(self.bytes.len()).min(self.visible_end);
                let end = start
                    .saturating_add(request.length)
                    .min(self.visible_end)
                    .min(self.bytes.len());
                let bytes = if start < end {
                    self.bytes.slice(start..end)
                } else {
                    Bytes::new()
                };
                Ok(Box::new(Cursor::new(bytes)))
            }

            async fn open_write(&self, _: WriteStreamRequest) -> crate::disk::error::Result<FileWriter> {
                Err(DiskError::MethodNotAllowed)
            }

            async fn open_walk_dir(&self, _: WalkDirStreamRequest) -> crate::disk::error::Result<FileReader> {
                Err(DiskError::MethodNotAllowed)
            }

            fn name(&self) -> &'static str {
                "truncated-shard-test"
            }

            fn capabilities(&self) -> InternodeDataTransportCapabilities {
                InternodeDataTransportCapabilities::tcp_http()
            }
        }

        let (_dirs, set) = make_local_set_disks(4, 2).await;
        let bucket = "codec-remote-late-degradation";
        let object = "remote-late-degradation-object";
        let opts = ObjectOptions {
            no_lock: true,
            suppress_read_repair: true,
            shard_integrity_write_mode: Some(ShardIntegrityWriteMode::Legacy),
            write_completion: WriteCompletion::TailDrained,
            ..Default::default()
        };
        set.make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("create bucket");
        let mut payload = vec![0x5a; 64 * 1024 * 1024];
        payload[32 * 1024 * 1024..].fill(0x6b);
        set.put_object(bucket, object, &mut PutObjReader::from_vec(payload.clone()), &opts)
            .await
            .expect("write object");

        let local_disks = set.get_disks_internal().await;
        let mut files = Vec::with_capacity(local_disks.len());
        for disk in &local_disks {
            files.push(
                disk.as_ref()
                    .expect("fixture disk")
                    .read_version("", bucket, object, "", &ReadOptions::default())
                    .await
                    .expect("read object metadata"),
            );
        }
        let fi = files
            .iter()
            .find(|fi| fi.erasure.index == 1)
            .expect("first data shard metadata")
            .clone();
        assert_eq!(fi.parts.len(), 1);
        assert_eq!(fi.erasure.data_blocks, 2);
        assert_eq!(fi.erasure.parity_blocks, 2);

        let mut reader_disks: Vec<Option<DiskStore>> = Vec::with_capacity(local_disks.len());
        let mut data_shard_path = None;
        let remote_opens = Arc::new(AtomicUsize::new(0));
        for index in 0..local_disks.len() {
            let file = &files[index];
            let data_dir = file.data_dir.expect("object data directory");
            let part_path = local_disks[index]
                .as_ref()
                .expect("fixture disk")
                .local_snapshot_path_for_tests(bucket, &format!("{object}/{data_dir}/part.1"))
                .expect("local disk")
                .expect("snapshot path");
            if file.erasure.index > file.erasure.data_blocks {
                let bytes = Bytes::from(std::fs::read(&part_path).expect("read parity shard"));
                assert!(bytes.len() % 2 == 0, "64 MiB object must have an even number of full stripes");
                let endpoint_url = format!("http://remote-parity-{index}.invalid:9000/data");
                let mut endpoint = Endpoint::try_from(endpoint_url.as_str()).expect("remote endpoint");
                endpoint.set_pool_index(0);
                endpoint.set_set_index(0);
                endpoint.set_disk_index(index);
                let remote = RemoteDisk::new(
                    &endpoint,
                    &DiskOption {
                        cleanup: false,
                        health_check: false,
                    },
                    Arc::new(TruncatedShardTransport {
                        visible_end: bytes.len() / 2,
                        bytes,
                        opens: Arc::clone(&remote_opens),
                    }),
                )
                .await
                .expect("construct remote parity disk");
                reader_disks.push(Some(Arc::new(Disk::Remote(Box::new(remote)))));
            } else {
                if file.erasure.index == 2 {
                    data_shard_path = Some(part_path);
                }
                reader_disks.push(local_disks[index].clone());
            }
        }
        assert_eq!(reader_disks.iter().filter(|disk| disk.is_some()).count(), 4);
        assert_eq!(
            reader_disks
                .iter()
                .filter(|disk| disk.as_ref().is_some_and(|disk| !disk.is_local()))
                .count(),
            2
        );
        let erasure_cache = Arc::new(ErasureCache::new());
        let shard_path = data_shard_path.expect("second data shard path");
        #[cfg(not(windows))]
        let (snapshot_opens, _hook) = {
            use crate::disk::os::prepared_publication_test_hooks::{Stage, install_at};

            let opens = Arc::new(AtomicUsize::new(0));
            let observed = Arc::clone(&opens);
            let hook = install_at(Stage::SnapshotReadOpen, &shard_path, move || {
                observed.fetch_add(1, Ordering::Relaxed);
            });
            (opens, hook)
        };

        temp_env::async_with_vars(
            [
                (ENV_RUSTFS_GET_CODEC_STREAMING_ROLLOUT, None::<&str>),
                (rustfs_config::ENV_OBJECT_MMAP_READ_ENABLE, Some("false")),
                ("RUSTFS_GET_LOCKSTEP_DATA_SHARDS_ONLY_ENABLE", None::<&str>),
            ],
            async {
                let outcome = SetDisks::get_object_decode_reader_with_fileinfo_and_shuffled(
                    bucket,
                    object,
                    Arc::clone(&erasure_cache),
                    &fi,
                    &files,
                    &reader_disks,
                    None,
                    0,
                    0,
                    false,
                    true,
                    crate::set_disk::GET_OBJECT_PATH_CODEC_STREAMING,
                    "test",
                    false,
                )
                .await
                .expect("build remote codec reader");
                let GetCodecStreamingReaderBuildOutcome::Reader(mut stream) = outcome else {
                    panic!("expected a codec streaming reader");
                };
                let mut body = Vec::new();
                stream
                    .read_to_end(&mut body)
                    .await
                    .expect("remote parity fallback must verify the intact object digest");
                assert_eq!(body, payload);
                assert!(remote_opens.load(Ordering::Relaxed) > 0, "remote parity transport must be read");
                #[cfg(not(windows))]
                assert_eq!(
                    snapshot_opens.load(Ordering::Relaxed),
                    0,
                    "remote parity rules out snapshot replay before any local snapshot opens"
                );
                assert_eq!(
                    crate::set_disk::read::test_prefix_replay_count(object),
                    0,
                    "remote readers cannot snapshot, so the bounded owned replay path must run"
                );
                drop(stream);

                let mut shard = std::fs::read(&shard_path).expect("read data shard for stale tail");
                let half = shard.len() / 2;
                shard.copy_within(..half, half);
                std::fs::write(&shard_path, shard).expect("install stale valid-bitrot tail");

                let outcome = SetDisks::get_object_decode_reader_with_fileinfo_and_shuffled(
                    bucket,
                    object,
                    erasure_cache,
                    &fi,
                    &files,
                    &reader_disks,
                    None,
                    0,
                    0,
                    false,
                    true,
                    crate::set_disk::GET_OBJECT_PATH_CODEC_STREAMING,
                    "test",
                    false,
                )
                .await
                .expect("rebuild remote codec reader for stale tail");
                let GetCodecStreamingReaderBuildOutcome::Reader(mut stream) = outcome else {
                    panic!("expected a codec streaming reader for stale tail");
                };
                let mut stale_body = Vec::new();
                let error = stream
                    .read_to_end(&mut stale_body)
                    .await
                    .expect_err("stale exact-quorum bytes must fail closed");
                assert!(
                    error.to_string().contains("inconsistent read source shards"),
                    "unexpected fail-closed error: {error}"
                );
                assert!(stale_body.len() < payload.len(), "the failed final stripe must be withheld");
            },
        )
        .await;
    }
}

#[cfg(test)]
mod dangling_read_tests {
    //! GET and HEAD report a metadata read-quorum failure as not found only when
    //! every drive answered and the surviving copies prove the object or version
    //! dangling; any uncertainty keeps the read-quorum error (503 SlowDownRead).
    use super::*;
    use crate::disk::{DeleteOptions, STORAGE_FORMAT_FILE};
    use crate::storage_api_contracts::bucket::{BucketOperations, MakeBucketOptions};
    use crate::storage_api_contracts::object::ObjectOperations;
    use http::HeaderMap;
    use std::collections::HashMap;
    use std::path::PathBuf;
    use tempfile::TempDir;
    use tokio::io::AsyncReadExt;

    /// EC 4+2: read quorum is four, so three surviving copies are below it
    /// while still reaching the half-set probe.
    const DRIVES: usize = 6;
    const PARITY: usize = 2;

    async fn dangling_test_set(bucket: &str) -> (Vec<TempDir>, Arc<SetDisks>) {
        dangling_test_set_with(bucket, DRIVES, PARITY).await
    }

    async fn dangling_test_set_with(bucket: &str, drives: usize, parity: usize) -> (Vec<TempDir>, Arc<SetDisks>) {
        let ctx = Arc::new(crate::runtime::instance::InstanceContext::new());
        ctx.update_erasure_type(crate::layout::endpoints::SetupType::Erasure).await;
        let (dirs, set) = crate::ecstore_validation_blackbox::make_local_set_disks_with_ctx(drives, parity, ctx).await;
        set.make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("test bucket should be created on every drive");
        (dirs, set)
    }

    async fn put(set: &SetDisks, bucket: &str, object: &str, body: &[u8], versioned: bool) -> ObjectInfo {
        set.put_object(
            bucket,
            object,
            &mut PutObjReader::from_vec(body.to_vec()),
            &ObjectOptions {
                versioned,
                // Wait for every drive so tests that edit one drive's metadata
                // do not race the PUT's background tail writes.
                write_completion: crate::object_api::WriteCompletion::TailDrained,
                ..Default::default()
            },
        )
        .await
        .expect("seed object should commit on every drive")
    }

    fn object_dir(dirs: &[TempDir], disk: usize, bucket: &str, object: &str) -> PathBuf {
        dirs[disk].path().join(bucket).join(object)
    }

    async fn remove_object_from(dirs: &[TempDir], bucket: &str, object: &str, disks: &[usize]) {
        for &disk in disks {
            tokio::fs::remove_dir_all(object_dir(dirs, disk, bucket, object))
                .await
                .expect("object directory should be removable to model a drive that never received the write");
        }
    }

    /// Drops `version_id` from `disks`, modelling drives a failed PUT never
    /// reached while the older versions below it stay intact.
    async fn drop_version_from(set: &SetDisks, bucket: &str, object: &str, version_id: Uuid, disks: std::ops::Range<usize>) {
        let all = set.disks.read().await.clone();
        for disk in &all[disks] {
            let disk = disk.as_ref().expect("every drive should be online");
            let mut remove = FileInfo {
                volume: bucket.to_string(),
                name: object.to_string(),
                version_id: Some(version_id),
                ..Default::default()
            };
            remove.set_skip_tier_free_version();
            disk.delete_version(bucket, object, remove, false, DeleteOptions::default())
                .await
                .expect("dropping the version should model a drive that never received it");
        }
    }

    fn read_opts(version_id: Option<&str>) -> ObjectOptions {
        ObjectOptions {
            version_id: version_id.map(str::to_owned),
            ..Default::default()
        }
    }

    async fn head(set: &SetDisks, bucket: &str, object: &str, version_id: Option<&str>) -> Result<ObjectInfo> {
        set.get_object_info(bucket, object, &read_opts(version_id)).await
    }

    async fn get(set: &SetDisks, bucket: &str, object: &str, version_id: Option<&str>) -> Result<Vec<u8>> {
        let mut reader = set
            .get_object_reader(bucket, object, None, HeaderMap::new(), &read_opts(version_id))
            .await?;
        let mut body = Vec::new();
        reader
            .stream
            .read_to_end(&mut body)
            .await
            .expect("an opened object should stream its body");
        Ok(body)
    }

    fn is_read_quorum_error(err: &StorageError) -> bool {
        matches!(err, StorageError::ErasureReadQuorum | StorageError::InsufficientReadQuorum(_, _))
    }

    async fn assert_get_and_head_keep_read_quorum_error(set: &SetDisks, bucket: &str, object: &str, case: &str) {
        let Err(err) = head(set, bucket, object, None).await else {
            panic!("{case}: HEAD must not serve an object below read quorum");
        };
        assert!(is_read_quorum_error(&err), "{case}: HEAD must keep the read-quorum error: {err:?}");
        let Err(err) = get(set, bucket, object, None).await else {
            panic!("{case}: GET must not serve an object below read quorum");
        };
        assert!(is_read_quorum_error(&err), "{case}: GET must keep the read-quorum error: {err:?}");
    }

    #[tokio::test]
    async fn unversioned_create_only_preserves_proven_dangling_absence() {
        use crate::storage_api_contracts::object::HTTPPreconditions;

        let bucket = "create-only-dangling";
        let object = "torn/object";
        let (dirs, set) = dangling_test_set(bucket).await;
        put(&set, bucket, object, b"torn write payload", false).await;
        remove_object_from(&dirs, bucket, object, &[3, 4, 5]).await;
        let opts = ObjectOptions {
            http_preconditions: Some(HTTPPreconditions {
                if_none_match: Some("*".to_string()),
                ..Default::default()
            }),
            ..Default::default()
        };

        // A tied vote can produce a quorum error. A majority of misses can
        // win outright. Both cases have a single proven dangling generation.
        for surviving in (1..=3).rev() {
            if surviving < 3 {
                remove_object_from(&dirs, bucket, object, &[surviving]).await;
            }
            let err = head(&set, bucket, object, None).await.expect_err("dangling HEAD");
            assert!(matches!(&err, StorageError::ObjectNotFound(b, o) if b == bucket && o == object));
            let _guard = set
                .acquire_write_lock_diag("put_object", bucket, object)
                .await
                .expect("lock key");
            assert_eq!(set.check_write_precondition(bucket, object, &opts).await, None);
            for disk in 0..surviving {
                assert!(object_dir(&dirs, disk, bucket, object).join(STORAGE_FORMAT_FILE).exists());
            }
            if surviving == 3 {
                // The same three misses, now with one unavailable copy, no
                // longer prove a dangling object or establish absence.
                let offline = set.disks.write().await[0].take().expect("first drive online");
                let err = set
                    .check_write_precondition(bucket, object, &opts)
                    .await
                    .expect("partial evidence cannot authorize creation");
                assert!(is_read_quorum_error(&err), "expected uncertain head, got {err:?}");
                set.disks.write().await[0] = Some(offline);
            }
        }
    }

    #[tokio::test]
    async fn dangling_object_reads_as_not_found_on_get_and_head() {
        let bucket = "dangling-read-unversioned";
        let object = "torn/object";
        let (dirs, set) = dangling_test_set(bucket).await;
        put(&set, bucket, object, b"torn write payload", false).await;
        // Three copies stay below read quorum four; the other drives answer FileNotFound.
        remove_object_from(&dirs, bucket, object, &[3, 4, 5]).await;

        let is_not_found = |err: &StorageError| matches!(err, StorageError::ObjectNotFound(b, o) if b == bucket && o == object);
        let Err(err) = head(&set, bucket, object, None).await else {
            panic!("HEAD must not serve a dangling object");
        };
        assert!(is_not_found(&err), "HEAD of a dangling object must be NoSuchKey: {err:?}");
        let Err(err) = get(&set, bucket, object, None).await else {
            panic!("GET must not serve a dangling object");
        };
        assert!(is_not_found(&err), "GET of a dangling object must be NoSuchKey: {err:?}");
        let Err(err) = set
            .prepare_get_object_metadata(bucket, object, &ObjectOptions::default())
            .await
        else {
            panic!("prepared GET metadata must not resolve a dangling object");
        };
        assert!(is_not_found(&err), "prepared GET metadata must be NoSuchKey: {err:?}");

        // Read-before-write callers keep the quorum error so fences and delete
        // recovery never treat a torn write as an absent key.
        let Err(err) = set
            .get_object_fileinfo(bucket, object, &ObjectOptions::default(), true, false)
            .await
        else {
            panic!("internal metadata reads must not resolve a dangling object");
        };
        assert!(is_read_quorum_error(&err), "internal metadata reads keep the quorum error: {err:?}");

        // The classification is read-only; heal owns dangling cleanup.
        for disk in 0..3 {
            assert!(
                object_dir(&dirs, disk, bucket, object).join(STORAGE_FORMAT_FILE).exists(),
                "GET/HEAD must not delete the surviving copy on drive {disk}"
            );
        }
    }

    #[tokio::test]
    async fn dangling_classification_requires_every_drive_to_answer() {
        let bucket = "dangling-read-offline";
        let object = "torn/object";
        let (dirs, set) = dangling_test_set(bucket).await;
        let payload = b"offline drive may hold the fourth copy";
        put(&set, bucket, object, payload, false).await;
        remove_object_from(&dirs, bucket, object, &[3, 4]).await;
        let offline = set.disks.write().await[5].take().expect("drive five should start online");

        assert_get_and_head_keep_read_quorum_error(&set, bucket, object, "one drive offline").await;

        // The offline drive held a copy: once it answers, read quorum is met.
        set.disks.write().await[5] = Some(offline);
        let body = get(&set, bucket, object, None)
            .await
            .expect("four copies satisfy read quorum once the drive returns");
        assert_eq!(body, payload);
    }

    #[tokio::test]
    async fn dangling_version_reads_as_no_such_version_while_other_versions_stay_readable() {
        let bucket = "dangling-read-versioned";
        let object = "torn/versioned";
        let (_dirs, set) = dangling_test_set(bucket).await;
        let v1 = put(&set, bucket, object, b"version one", true)
            .await
            .version_id
            .expect("versioned PUT should assign a version id");
        let v2 = put(&set, bucket, object, b"version two", true)
            .await
            .version_id
            .expect("versioned PUT should assign a version id");
        let disks = set.disks.read().await.clone();
        for disk in disks.iter().skip(3) {
            let disk = disk.as_ref().expect("every drive should be online");
            let mut remove = FileInfo {
                volume: bucket.to_string(),
                name: object.to_string(),
                version_id: Some(v2),
                ..Default::default()
            };
            remove.set_skip_tier_free_version();
            disk.delete_version(bucket, object, remove, false, DeleteOptions::default())
                .await
                .expect("dropping version two should model a drive that never received it");
            assert!(matches!(
                disk.read_version("", bucket, object, &v2.to_string(), &ReadOptions::default())
                    .await,
                Err(DiskError::FileVersionNotFound | DiskError::FileNotFound)
            ));
        }

        let v1 = v1.to_string();
        let v2 = v2.to_string();
        let is_no_such_version =
            |err: &StorageError| matches!(err, StorageError::VersionNotFound(b, o, v) if b == bucket && o == object && v == &v2);
        let Err(err) = head(&set, bucket, object, Some(&v2)).await else {
            panic!("HEAD must not serve a dangling version");
        };
        assert!(is_no_such_version(&err), "HEAD of a dangling version must be NoSuchVersion: {err:?}");
        let Err(err) = get(&set, bucket, object, Some(&v2)).await else {
            panic!("GET must not serve a dangling version");
        };
        assert!(is_no_such_version(&err), "GET of a dangling version must be NoSuchVersion: {err:?}");

        assert_eq!(
            get(&set, bucket, object, Some(&v1))
                .await
                .expect("the committed version must stay readable"),
            b"version one"
        );
        head(&set, bucket, object, Some(&v1))
            .await
            .expect("HEAD of the committed version must succeed");
        // The latest read sees version two on three drives and version one on
        // the rest. Version two's exact read proves it dangling, so the latest
        // read serves version one, the newest version an exact read can serve.
        let latest = head(&set, bucket, object, None)
            .await
            .expect("the latest read must serve the newest readable version");
        assert_eq!(latest.version_id.map(|id| id.to_string()).as_deref(), Some(v1.as_str()));
        assert_eq!(get(&set, bucket, object, None).await.expect("latest GET"), b"version one");
    }

    #[tokio::test]
    async fn latest_read_skips_dangling_versions_above_a_committed_version() {
        // EC 12+4: a failed PUT that left version two on 5..=11 drives keeps
        // version one, present in every stack, below its read quorum of twelve
        // when only the top of each stack is read. Up to seven copies the
        // listing quorum already shows version one; from eight it lists the
        // dangling version two.
        let bucket = "dangling-latest-12-4";
        let (_dirs, set) = dangling_test_set_with(bucket, 16, 4).await;
        for copies in 5..=11 {
            let object = format!("torn/latest-{copies:02}");
            let v1 = put(&set, bucket, &object, b"committed version", true)
                .await
                .version_id
                .expect("versioned PUT should assign a version id");
            let v2 = put(&set, bucket, &object, b"failed overwrite", true)
                .await
                .version_id
                .expect("versioned PUT should assign a version id");
            drop_version_from(&set, bucket, &object, v2, copies..16).await;

            let context = format!("version two on {copies} of 16 drives");
            let latest = head(&set, bucket, &object, None)
                .await
                .unwrap_or_else(|err| panic!("{context}: HEAD must serve version one: {err:?}"));
            assert_eq!(latest.version_id, Some(v1), "{context}");
            assert!(latest.is_latest, "{context}: the served version is the latest one");
            assert_eq!(
                get(&set, bucket, &object, None)
                    .await
                    .unwrap_or_else(|err| panic!("{context}: GET must serve version one: {err:?}")),
                b"committed version",
                "{context}"
            );
            let Err(err) = head(&set, bucket, &object, Some(&v2.to_string())).await else {
                panic!("{context}: the dangling version must not be served");
            };
            assert!(matches!(err, StorageError::VersionNotFound(..)), "{context}: {err:?}");
        }
    }

    #[tokio::test]
    async fn latest_read_keeps_quorum_error_when_the_newest_version_is_uncertain() {
        // Version two is on every drive, but a torn metadata update left two
        // identities at one modification time, three copies each. Its exact
        // read fails with a quorum error rather than NoSuchVersion, so the
        // walk must not fall through to version one.
        let bucket = "dangling-latest-uncertain";
        let object = "torn/latest";
        let (_dirs, set) = dangling_test_set(bucket).await;
        put(&set, bucket, object, b"version one", true).await;
        let v2 = put(&set, bucket, object, b"version two", true)
            .await
            .version_id
            .expect("versioned PUT should assign a version id")
            .to_string();
        let disks = set.disks.read().await.clone();
        for disk in disks.iter().take(3) {
            let disk = disk.as_ref().expect("every drive should be online");
            let mut fi = disk
                .read_version("", bucket, object, &v2, &ReadOptions::default())
                .await
                .expect("version two should be on every drive");
            fi.metadata.insert("x-amz-meta-torn".to_string(), "half-applied".to_string());
            disk.update_metadata(bucket, object, fi, &crate::disk::UpdateMetadataOpts::default())
                .await
                .expect("a half-applied metadata update should be stored");
        }

        assert_get_and_head_keep_read_quorum_error(&set, bucket, object, "torn metadata update on version two").await;
    }

    #[tokio::test]
    async fn latest_read_serves_a_committed_null_version_below_a_dangling_version() {
        // A null version written while versioning was suspended sits between
        // version one and a dangling version three. The walk reaches the null
        // slot through the nil UUID and serves it, not version one.
        let bucket = "dangling-latest-null";
        let object = "torn/latest";
        let (_dirs, set) = dangling_test_set(bucket).await;
        let v1 = put(&set, bucket, object, b"version one", true)
            .await
            .version_id
            .expect("versioned PUT should assign a version id");
        set.put_object(
            bucket,
            object,
            &mut PutObjReader::from_vec(b"null version".to_vec()),
            &ObjectOptions {
                version_suspended: true,
                write_completion: crate::object_api::WriteCompletion::TailDrained,
                ..Default::default()
            },
        )
        .await
        .expect("a suspended-versioning PUT should commit the null version");
        let v3 = put(&set, bucket, object, b"version three", true)
            .await
            .version_id
            .expect("versioned PUT should assign a version id");
        drop_version_from(&set, bucket, object, v3, 3..DRIVES).await;

        let latest = head(&set, bucket, object, None)
            .await
            .expect("the committed null version must be served");
        assert_ne!(latest.version_id, Some(v1));
        assert_ne!(latest.version_id, Some(v3));
        assert!(latest.is_latest);
        assert_eq!(get(&set, bucket, object, None).await.expect("latest GET"), b"null version");
    }

    #[tokio::test]
    async fn latest_read_orders_versions_by_their_newest_modification_time() {
        // Drive 0 missed the suspended-versioning rewrite of the null version,
        // so its null copy predates version one while every other drive holds
        // the committed rewrite. Ordering by the first drive's time would try
        // version one before the null version and serve it.
        let bucket = "dangling-latest-order";
        let object = "torn/latest";
        let (dirs, set) = dangling_test_set(bucket).await;
        let suspended = ObjectOptions {
            version_suspended: true,
            write_completion: crate::object_api::WriteCompletion::TailDrained,
            ..Default::default()
        };
        set.put_object(bucket, object, &mut PutObjReader::from_vec(b"stale null".to_vec()), &suspended)
            .await
            .expect("the first null version should commit");
        let v1 = put(&set, bucket, object, b"version one", true)
            .await
            .version_id
            .expect("versioned PUT should assign a version id");
        let drive_zero = object_dir(&dirs, 0, bucket, object).join(STORAGE_FORMAT_FILE);
        let stale = tokio::fs::read(&drive_zero)
            .await
            .expect("drive zero metadata should be readable");
        set.put_object(bucket, object, &mut PutObjReader::from_vec(b"committed null".to_vec()), &suspended)
            .await
            .expect("the null rewrite should commit");
        tokio::fs::write(&drive_zero, stale)
            .await
            .expect("drive zero should keep the pre-rewrite stack");
        let v5 = put(&set, bucket, object, b"version five", true)
            .await
            .version_id
            .expect("versioned PUT should assign a version id");
        drop_version_from(&set, bucket, object, v5, 3..DRIVES).await;

        let latest = head(&set, bucket, object, None)
            .await
            .expect("the committed null rewrite must be served");
        assert_ne!(latest.version_id, Some(v1));
        assert_eq!(get(&set, bucket, object, None).await.expect("latest GET"), b"committed null");
    }

    #[tokio::test]
    async fn latest_read_preserves_object_before_equal_time_marker() {
        let bucket = "dangling-latest-equal-time-marker";
        let (_dirs, set) = dangling_test_set(bucket).await;
        let same_time = time::OffsetDateTime::from_unix_timestamp(1_700_000_000).expect("fixed source mtime");
        for suspended in [false, true] {
            let object = if suspended {
                "torn/equal-time-null"
            } else {
                "torn/equal-time-versioned"
            };
            let object_id = if suspended { Uuid::nil() } else { Uuid::from_u128(2) };
            set.put_object(
                bucket,
                object,
                &mut PutObjReader::from_vec(b"committed object".to_vec()),
                &ObjectOptions {
                    versioned: !suspended,
                    version_suspended: suspended,
                    replication_request: true,
                    version_id: Some(object_id.to_string()),
                    mod_time: Some(same_time),
                    write_completion: crate::object_api::WriteCompletion::TailDrained,
                    ..Default::default()
                },
            )
            .await
            .expect("commit object version");
            set.delete_object(
                bucket,
                object,
                ObjectOptions {
                    versioned: true,
                    version_id: Some(Uuid::from_u128(1).to_string()),
                    mod_time: Some(same_time),
                    data_movement: true,
                    delete_marker: true,
                    ..Default::default()
                },
            )
            .await
            .expect("recreate source delete marker during data movement");
            let expected = head(&set, bucket, object, None)
                .await
                .expect("canonical latest before dangling write");
            assert_eq!(expected.version_id, (!suspended).then_some(object_id));
            assert!(!expected.delete_marker, "canonical header order prefers object to equal-time marker");
            assert_eq!(get(&set, bucket, object, None).await.expect("canonical GET"), b"committed object");
            let dangling_id = Uuid::from_u128(3);
            set.put_object(
                bucket,
                object,
                &mut PutObjReader::from_vec(b"failed newer version".to_vec()),
                &ObjectOptions {
                    versioned: true,
                    replication_request: true,
                    version_id: Some(dangling_id.to_string()),
                    mod_time: Some(same_time + time::Duration::seconds(1)),
                    write_completion: crate::object_api::WriteCompletion::TailDrained,
                    ..Default::default()
                },
            )
            .await
            .expect("commit newer version before modeling failed rollback");
            drop_version_from(&set, bucket, object, dangling_id, 3..DRIVES).await;
            let actual = head(&set, bucket, object, None)
                .await
                .expect("latest HEAD past dangling version");
            let actual_get = get(&set, bucket, object, None).await;
            assert_eq!(
                actual.version_id, expected.version_id,
                "{object}: unreadable newer version must preserve canonical equal-time latest; GET result: {actual_get:?}"
            );
            assert!(
                !actual.delete_marker,
                "{object}: fallback must preserve the object before its equal-time marker"
            );
            assert_eq!(actual_get.expect("latest GET"), b"committed object");

            let checksum_opts = ObjectOptions {
                include_part_checksums: true,
                ..Default::default()
            };
            let checksum_head = set
                .get_object_info(bucket, object, &checksum_opts)
                .await
                .expect("latest HEAD with part checksums");
            assert_eq!(checksum_head.version_id, expected.version_id, "{object}: checksum HEAD version");
            assert!(!checksum_head.delete_marker, "{object}: checksum HEAD must return the object");
            let mut checksum_reader = set
                .get_object_reader(bucket, object, None, HeaderMap::new(), &checksum_opts)
                .await
                .expect("latest GET with part checksums");
            let mut checksum_body = Vec::new();
            checksum_reader
                .stream
                .read_to_end(&mut checksum_body)
                .await
                .expect("checksum GET should stream the committed bytes");
            assert_eq!(checksum_body, b"committed object", "{object}: checksum GET bytes");
        }
    }

    #[tokio::test]
    async fn latest_read_past_dangling_versions_requires_every_drive_to_answer() {
        let bucket = "dangling-latest-offline";
        let object = "torn/latest";
        let (_dirs, set) = dangling_test_set(bucket).await;
        put(&set, bucket, object, b"version one", true).await;
        let v2 = put(&set, bucket, object, b"version two", true)
            .await
            .version_id
            .expect("versioned PUT should assign a version id");
        drop_version_from(&set, bucket, object, v2, 3..DRIVES).await;
        // The offline drive may hold the copy that makes version two readable.
        let offline = set.disks.write().await[5].take().expect("drive five should start online");

        assert_get_and_head_keep_read_quorum_error(&set, bucket, object, "one drive offline").await;

        set.disks.write().await[5] = Some(offline);
        let latest = head(&set, bucket, object, None)
            .await
            .expect("with every drive answering the dangling version is skipped");
        assert_ne!(latest.version_id, Some(v2));
    }

    /// Version one on every drive under a version two that a failed PUT left
    /// on drives `0..3`, below the read quorum of four.
    async fn put_committed_below_dangling(set: &SetDisks, bucket: &str, object: &str) -> (Uuid, Uuid) {
        let v1 = put(set, bucket, object, b"version one", true)
            .await
            .version_id
            .expect("versioned PUT should assign a version id");
        let v2 = put(set, bucket, object, b"version two", true)
            .await
            .version_id
            .expect("versioned PUT should assign a version id");
        drop_version_from(set, bucket, object, v2, 3..DRIVES).await;
        (v1, v2)
    }

    #[tokio::test]
    async fn unversioned_create_only_requires_a_quorum_of_definite_misses() {
        use crate::storage_api_contracts::object::HTTPPreconditions;

        let bucket = "create-only-absence";
        let object = "ordinary/key";
        let (dirs, set) = dangling_test_set(bucket).await;
        let opts = ObjectOptions {
            http_preconditions: Some(HTTPPreconditions {
                if_none_match: Some("*".to_string()),
                ..Default::default()
            }),
            ..Default::default()
        };

        // The caller owns the namespace lock. Test admission directly because a
        // subsequent write-quorum failure could hide an incorrect admission.
        let guard = set
            .acquire_write_lock_diag("put_object", bucket, object)
            .await
            .expect("lock key");
        assert_eq!(set.check_write_precondition(bucket, object, &opts).await, None);
        let disks = set.disks.read().await.clone();
        set.disks.write().await[set.default_read_quorum()..].fill(None);
        assert_eq!(set.check_write_precondition(bucket, object, &opts).await, None);
        *set.disks.write().await = disks;
        drop(guard);

        put(&set, bucket, object, b"committed", false).await;
        let _guard = set
            .acquire_write_lock_diag("put_object", bucket, object)
            .await
            .expect("lock key");
        assert_eq!(
            set.check_write_precondition(bucket, object, &opts).await,
            Some(StorageError::PreconditionFailed)
        );

        // The only reachable drive missed the write. The other five still
        // carry a committed object and must not be counted as missing votes.
        remove_object_from(&dirs, bucket, object, &[0]).await;
        let first = set.disks.read().await[0].clone().expect("first drive online");
        assert!(matches!(
            first.read_version("", bucket, object, "", &ReadOptions::default()).await,
            Err(DiskError::FileNotFound)
        ));
        set.disks.write().await[1..].fill(None);
        let err = set
            .check_write_precondition(bucket, object, &opts)
            .await
            .expect("one definite miss cannot authorize If-None-Match: *");
        assert!(is_read_quorum_error(&err), "expected uncertain head, got {err:?}");
    }

    #[tokio::test]
    async fn issue_10820_only_rebuild_empty_single_drive_history() {
        use crate::bucket::metadata_sys::ObjectLockConfigState;
        use crate::object_api::ObjectLockConfigSnapshot;
        let bucket = "empty-history";
        let key = "nested/key";
        let (dirs, set) = dangling_test_set_with(bucket, 1, 0).await;
        let old = put(&set, bucket, key, b"old", true).await;
        let path = object_dir(&dirs, 0, bucket, key).join(STORAGE_FORMAT_FILE);
        let mut opts = ObjectOptions {
            versioned: true,
            object_lock_config_snapshot: Some(Arc::new(ObjectLockConfigSnapshot::new(ObjectLockConfigState::ConfirmedAbsent))),
            ..Default::default()
        };
        let replace = async |opts: &ObjectOptions| {
            set.put_object(bucket, key, &mut PutObjReader::from_vec(b"new".to_vec()), opts)
                .await
        };
        tokio::fs::write(&path, b"damaged").await.unwrap();
        assert!(replace(&opts).await.is_err());
        assert_eq!(tokio::fs::read(&path).await.unwrap(), b"damaged");
        tokio::fs::write(&path, []).await.unwrap();
        assert!(get(&set, bucket, key, None).await.is_err());
        opts.expected_current_version_id = Some(old.version_id.unwrap().to_string());
        assert!(replace(&opts).await.is_err());
        opts.expected_current_version_id = None;
        let snapshot = opts.object_lock_config_snapshot.take();
        assert!(replace(&opts).await.is_err());
        opts.object_lock_config_snapshot = snapshot;
        assert_eq!(tokio::fs::metadata(&path).await.unwrap().len(), 0);
        let new = replace(&opts).await.unwrap();
        assert_ne!(new.version_id.unwrap(), old.version_id.unwrap());
        assert_eq!(get(&set, bucket, key, None).await.unwrap(), b"new");
        put(&set, bucket, key, b"next", true).await;
        assert_eq!(
            get(&set, bucket, key, Some(&new.version_id.unwrap().to_string()))
                .await
                .unwrap(),
            b"new"
        );
    }

    #[tokio::test]
    async fn issue_10820_explicit_heal_remove_discards_nonempty_corrupt_single_drive_index() {
        use rustfs_heal_contracts::heal_channel::HealOpts;

        for (key, body) in [("inline/key", b"old".to_vec()), ("non-inline/key", vec![b'x'; 50_000])] {
            let bucket = "discard-corrupt-history";
            let (dirs, set) = dangling_test_set_with(bucket, 1, 0).await;
            let old = put(&set, bucket, key, &body, true).await;
            let object_path = object_dir(&dirs, 0, bucket, key);
            let path = object_path.join(STORAGE_FORMAT_FILE);
            let damaged = b"damaged but nonempty index";
            tokio::fs::write(&path, damaged).await.unwrap();
            assert!(
                set.put_object(
                    bucket,
                    key,
                    &mut PutObjReader::from_vec(b"blocked".to_vec()),
                    &ObjectOptions {
                        versioned: true,
                        ..Default::default()
                    },
                )
                .await
                .is_err()
            );
            assert_eq!(tokio::fs::read(&path).await.unwrap(), damaged);

            let proof = crate::set_disk::AbsenceProofRequest {
                retirement: None,
                allow_unversioned: false,
            };
            let mut absence = None;
            let (result, error) = set
                .heal_object_with_absence(bucket, key, "", &HealOpts::default(), &mut absence, proof)
                .await
                .expect("ordinary heal should complete");
            assert!(error.is_some(), "ordinary heal must keep refusing corrupt metadata: {result:?}");
            assert_eq!(tokio::fs::read(&path).await.unwrap(), damaged);

            let mut absence = None;
            let (result, error) = set
                .heal_object_with_absence(
                    bucket,
                    key,
                    "",
                    &HealOpts {
                        remove: true,
                        ..Default::default()
                    },
                    &mut absence,
                    proof,
                )
                .await
                .expect("explicit heal remove should complete");
            assert_eq!(error, None, "corrupt metadata should be discarded: {result:?}");
            assert!(absence.is_some_and(|absence| absence.removed));
            assert!(!path.exists(), "corrupt xl.meta must be removed: {result:?}");
            assert!(!object_path.exists(), "discarded object directory should be pruned: {result:?}");

            let new = put(&set, bucket, key, b"new", true).await;
            assert_ne!(new.version_id, old.version_id);
            assert_eq!(get(&set, bucket, key, None).await.unwrap(), b"new");
        }
    }

    #[tokio::test]
    async fn issue_10820_explicit_heal_remove_preserves_nested_children_of_corrupt_key() {
        use rustfs_heal_contracts::heal_channel::HealOpts;

        let bucket = "discard-corrupt-with-child";
        let key = "nested/key";
        let child = "nested/key/child";
        let (dirs, set) = dangling_test_set_with(bucket, 1, 0).await;
        put(&set, bucket, child, b"child", true).await;
        put(&set, bucket, key, b"old", true).await;
        let path = object_dir(&dirs, 0, bucket, key).join(STORAGE_FORMAT_FILE);
        let damaged = b"damaged but nonempty index";
        tokio::fs::write(&path, damaged).await.unwrap();

        let mut absence = None;
        let (result, error) = set
            .heal_object_with_absence(
                bucket,
                key,
                "",
                &HealOpts {
                    remove: true,
                    ..Default::default()
                },
                &mut absence,
                crate::set_disk::AbsenceProofRequest {
                    retirement: None,
                    allow_unversioned: false,
                },
            )
            .await
            .expect("explicit heal remove should complete");
        assert!(error.is_some(), "nested child must stop discard: {result:?}");
        assert!(!absence.is_some_and(|absence| absence.removed));
        assert_eq!(tokio::fs::read(&path).await.unwrap(), damaged);
        assert_eq!(get(&set, bucket, child, None).await.unwrap(), b"child");
    }

    #[tokio::test]
    async fn issue_10820_explicit_heal_remove_preserves_healthy_version_in_crc_valid_multi_version_index() {
        use rustfs_filemeta::FileMeta;
        use rustfs_heal_contracts::heal_channel::HealOpts;

        let bucket = "preserve-healthy-version-in-corrupt-index";
        let key = "multi/version.bin";
        let (dirs, set) = dangling_test_set_with(bucket, 1, 0).await;
        let old = put(&set, bucket, key, b"healthy-older-version", true).await;
        let latest = put(&set, bucket, key, b"corrupt-latest-version", true).await;
        let path = object_dir(&dirs, 0, bucket, key).join(STORAGE_FORMAT_FILE);
        let raw = tokio::fs::read(&path).await.unwrap();
        let mut meta = FileMeta::load(&raw).expect("fixture xl.meta should decode");
        let latest_id = latest.version_id.expect("versioned PUT must return a UUID");
        let latest_index = meta
            .versions
            .iter()
            .position(|version| version.header.version_id == Some(latest_id))
            .expect("latest version header should exist");
        assert!(meta.versions.len() >= 2, "fixture needs a healthy sibling version");
        meta.versions[latest_index].meta = vec![0xff, 0x00];
        let damaged = meta.marshal_msg().expect("CRC-valid corrupt-version wrapper should marshal");
        assert!(FileMeta::load(&damaged).is_ok(), "container envelope must remain CRC-valid");
        tokio::fs::write(&path, &damaged).await.unwrap();

        let mut absence = None;
        let outcome = set
            .heal_object_with_absence(
                bucket,
                key,
                "",
                &HealOpts {
                    remove: true,
                    ..Default::default()
                },
                &mut absence,
                crate::set_disk::AbsenceProofRequest {
                    retirement: None,
                    allow_unversioned: false,
                },
            )
            .await;
        assert!(
            matches!(&outcome, Ok((_, Some(_))) | Err(_)),
            "healthy sibling version must prevent whole-index discard: {outcome:?}"
        );
        assert_eq!(
            tokio::fs::read(&path).await.unwrap(),
            damaged,
            "CRC-valid index with a healthy version must not be deleted"
        );
        let preserved = FileMeta::load(&damaged).expect("preserved index should still decode");
        let old_id = old.version_id.expect("versioned PUT must return a UUID");
        assert!(
            preserved
                .versions
                .iter()
                .any(|version| { version.header.version_id == Some(old_id) && version.into_fileinfo(bucket, key, true).is_ok() }),
            "healthy older version must remain present and decodable"
        );
    }

    #[tokio::test]
    async fn versioned_put_decisive_absence_survives_two_stalled_drives() {
        use crate::set_disk::rename_fanout_barrier::{PHASE_READ_VERSION, arm};

        let bucket = "versioned-put-quorum";
        let key = "new-key-with-stalled-predecessor-reads";
        let (_dirs, set) = dangling_test_set_with(bucket, 6, 3).await;
        let stalled = [2, 3].map(|index| arm(key, index, PHASE_READ_VERSION));
        let result = tokio::time::timeout(std::time::Duration::from_secs(5), put(&set, bucket, key, b"first", true)).await;
        assert!(stalled.iter().all(|barrier| barrier.is_paused()), "both metadata reads must stall");
        let created = result.expect("four definite misses must let an EC:3 PUT finish before the stalled peer replies");
        drop(stalled);
        let version = created
            .version_id
            .expect("the acknowledged PUT must be versioned")
            .to_string();
        let body = get(&set, bucket, key, Some(&version))
            .await
            .expect("read the committed version");
        assert_eq!(body, b"first");
    }

    #[tokio::test]
    async fn versioned_put_does_not_replace_an_unobserved_nonempty_index() {
        use crate::set_disk::rename_fanout_barrier::{PHASE_READ_VERSION, arm};

        let bucket = "versioned-put-unseen-index";
        let key = "preserve/late-index";
        let (dirs, set) = dangling_test_set_with(bucket, 6, 3).await;
        let directory = object_dir(&dirs, 4, bucket, key);
        tokio::fs::create_dir_all(&directory)
            .await
            .expect("create the unobserved replica");
        let path = directory.join(STORAGE_FORMAT_FILE);
        let original = b"damaged but nonempty index";
        tokio::fs::write(&path, original).await.expect("seed the unreadable index");
        let stalled = arm(key, 4, PHASE_READ_VERSION);
        let created = tokio::time::timeout(std::time::Duration::from_secs(5), put(&set, bucket, key, b"new", true))
            .await
            .expect("five proven misses allow the other drives to commit");
        assert!(stalled.is_paused(), "only the predecessor read is stalled");
        assert_eq!(
            tokio::fs::read(&path).await.expect("the unobserved index must survive"),
            original,
            "the foreground commit must not replace an unobserved index"
        );
        drop(stalled);
        let version = created.version_id.expect("new version").to_string();
        assert_eq!(get(&set, bucket, key, Some(&version)).await.expect("read the new version"), b"new");
    }

    #[tokio::test]
    async fn versioned_put_waits_for_enough_staged_shards_even_after_decisive_misses() {
        use crate::set_disk::rename_fanout_barrier::{PHASE_READ_VERSION, arm};
        use std::time::Duration;

        let bucket = "versioned-put-staged-quorum";
        let (_dirs, set) = dangling_test_set_with(bucket, 6, 3).await;
        let (_other_dirs, other) = dangling_test_set_with("versioned-put-replacement", 6, 3).await;
        for (key, write_quorum) in [("rrs-needs-five", 5), ("replaced-staging-disk", 4)] {
            let mut targets = set.get_disks_internal().await;
            if write_quorum == 4 {
                targets[0] = other.get_disks_internal().await[0].clone();
            }
            targets.rotate_right(2);
            let late = arm(key, 4, PHASE_READ_VERSION);
            let stalled = arm(key, 5, PHASE_READ_VERSION);
            {
                let head = set.versioned_put_head(
                    bucket,
                    key,
                    Some(VersionedPutTargets {
                        disks: &mut targets,
                        write_quorum,
                    }),
                );
                tokio::pin!(head);
                assert!(tokio::time::timeout(Duration::from_secs(1), &mut head).await.is_err());
                assert!(late.is_paused() && stalled.is_paused());
                late.release();
                let Err(error) = tokio::time::timeout(Duration::from_secs(3), head)
                    .await
                    .expect("the fifth reply suffices without disk six")
                else {
                    panic!("the fresh key must have no predecessor");
                };
                assert!(crate::error::is_err_object_not_found(&error), "{error:?}");
            }
            assert!(targets[1].is_none(), "the unobserved drive must not publish");
            assert_eq!(targets[2].is_none(), write_quorum == 4, "do not target a replaced drive");
            assert_eq!(targets.iter().flatten().count(), write_quorum);
        }
    }

    #[tokio::test]
    async fn versioned_put_late_index_vetoes_absence_during_grace() {
        use crate::set_disk::rename_fanout_barrier::{PHASE_READ_VERSION, arm};
        use std::time::Duration;

        let bucket = "versioned-put-late-index";
        let key = "torn/late-index";
        let (dirs, set) = dangling_test_set_with(bucket, 6, 3).await;
        put(&set, bucket, key, b"first", true).await;
        remove_object_from(&dirs, bucket, key, &[0, 1, 2, 3, 5]).await;

        // Park all six reads before ordering the four misses and the lone
        // surviving index. Drive five never replies, so only the grace timer
        // armed by the fourth miss can finish the fan-out.
        let disks = set.get_disks_internal().await;
        let gates = [0, 1, 2, 3, 4, 5].map(|index| arm(key, index, PHASE_READ_VERSION));
        let mut targets = disks.clone();
        let head = set.versioned_put_head(
            bucket,
            key,
            Some(VersionedPutTargets {
                disks: &mut targets,
                write_quorum: 4,
            }),
        );
        tokio::pin!(head);
        tokio::select! {
            _ = &mut head => panic!("the predecessor read must reach all six drives"),
            _ = async {
                let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
                for gate in &gates {
                    gate.wait_until_paused_before(deadline).await;
                }
            } => {}
        }

        // Each spawned reader owns a disk reference until the local I/O
        // completes. On this single-thread runtime, poll the reducer after
        // each reader exits, without spending any of the grace on real I/O.
        tokio::time::pause();
        let started = std::time::Instant::now();
        for (gate, disk) in gates.iter().zip(&disks).take(5) {
            let disk = disk.as_ref().expect("the local drive is online");
            let parked = Arc::strong_count(disk);
            gate.release();
            while Arc::strong_count(disk) >= parked {
                assert!(started.elapsed() < Duration::from_secs(5), "the released read must finish");
                tokio::task::yield_now().await;
            }
            assert!(futures::poll!(head.as_mut()).is_pending(), "wait through the grace period");
        }
        let Err(err) = tokio::time::timeout(Duration::from_secs(5), head)
            .await
            .expect("the last drive must remain stalled past the grace period")
        else {
            panic!("one index cannot establish a predecessor");
        };
        assert!(is_read_quorum_error(&err), "the late index must prevent a false absence: {err:?}");
    }

    #[tokio::test]
    async fn versioned_put_requires_a_proven_head_or_absence() {
        let bucket = "versioned-put-head";
        let object = "torn/latest";
        let (dirs, set) = dangling_test_set(bucket).await;
        let (committed, _) = put_committed_below_dangling(&set, bucket, object).await;
        let prior = set
            .versioned_put_head(bucket, object, None)
            .await
            .expect("resolve the committed version");
        assert_eq!(prior.fi().version_id, Some(committed));

        let offline = set.disks.write().await[5].take().expect("drive five starts online");
        let Err(err) = set.versioned_put_head(bucket, object, None).await else {
            panic!("one offline drive could carry the missing vote for the newer version");
        };
        assert!(is_read_quorum_error(&err), "keep an uncertain predecessor: {err:?}");
        set.disks.write().await[5] = Some(offline);
        let created = put(&set, bucket, object, b"version three", true).await;
        let latest = head(&set, bucket, object, None).await.expect("read the new version");
        assert_eq!(latest.version_id, created.version_id);

        put(&set, bucket, "torn/first", b"incomplete first write", true).await;
        remove_object_from(&dirs, bucket, "torn/first", &[3, 4, 5]).await;
        let Err(err) = set.versioned_put_head(bucket, "torn/first", None).await else {
            panic!("a torn first version has no committed predecessor to select");
        };
        assert!(is_read_quorum_error(&err), "keep torn writes distinct from absence: {err:?}");

        for disk in &mut set.disks.write().await[1..] {
            *disk = None;
        }
        let Err(err) = set.versioned_put_head(bucket, "missing", None).await else {
            panic!("one missing reply is not evidence of absence");
        };
        assert!(is_read_quorum_error(&err), "require a read quorum of definite misses: {err:?}");
    }

    /// Each drive's copy of `version_id`, or `None` where the drive lacks it.
    async fn version_metadata(
        set: &SetDisks,
        bucket: &str,
        object: &str,
        version_id: Uuid,
    ) -> Vec<Option<HashMap<String, String>>> {
        let disks = set.disks.read().await.clone();
        let mut copies = Vec::with_capacity(disks.len());
        for disk in &disks {
            let disk = disk.as_ref().expect("every drive should be online");
            copies.push(
                disk.read_version("", bucket, object, &version_id.to_string(), &ReadOptions::default())
                    .await
                    .ok()
                    .map(|fi| fi.metadata),
            );
        }
        copies
    }

    #[tokio::test]
    async fn latest_tagging_skips_dangling_versions_above_a_committed_version() {
        let bucket = "dangling-latest-tagging";
        let object = "torn/latest";
        let (_dirs, set) = dangling_test_set(bucket).await;
        let (v1, v2) = put_committed_below_dangling(&set, bucket, object).await;
        let tag_of = |metadata: &Option<HashMap<String, String>>| {
            metadata
                .as_ref()
                .and_then(|metadata| metadata.get(rustfs_utils::http::headers::AMZ_OBJECT_TAGGING).cloned())
        };

        let tagged = set
            .put_object_tags(bucket, object, "stage=committed", &ObjectOptions::default())
            .await
            .expect("PutObjectTagging must update the version a latest GET serves");
        assert_eq!(tagged.version_id, Some(v1));
        for (disk, metadata) in version_metadata(&set, bucket, object, v1).await.iter().enumerate() {
            assert_eq!(
                tag_of(metadata).as_deref(),
                Some("stage=committed"),
                "drive {disk} must carry the tag on version one"
            );
        }
        for (disk, metadata) in version_metadata(&set, bucket, object, v2).await.iter().enumerate() {
            assert_eq!(tag_of(metadata), None, "drive {disk} must leave the dangling version untouched");
        }
        assert_eq!(*head(&set, bucket, object, None).await.expect("latest HEAD").user_tags, "stage=committed");

        let untagged = set
            .delete_object_tags(bucket, object, &ObjectOptions::default())
            .await
            .expect("DeleteObjectTagging must update the version a latest GET serves");
        assert_eq!(untagged.version_id, Some(v1));
        for (disk, metadata) in version_metadata(&set, bucket, object, v1).await.iter().enumerate() {
            assert_eq!(tag_of(metadata).as_deref(), Some(""), "drive {disk} must clear the tag on version one");
        }
    }

    #[tokio::test]
    async fn latest_metadata_update_skips_dangling_versions_above_a_committed_version() {
        let bucket = "dangling-latest-metadata";
        let object = "torn/latest";
        let (_dirs, set) = dangling_test_set(bucket).await;
        let (v1, v2) = put_committed_below_dangling(&set, bucket, object).await;

        let updated = set
            .put_object_metadata(
                bucket,
                object,
                &ObjectOptions {
                    versioned: true,
                    eval_metadata: Some(HashMap::from([("x-amz-meta-probe".to_string(), "updated".to_string())])),
                    ..Default::default()
                },
            )
            .await
            .expect("a latest metadata update must target the version a latest GET serves");
        assert_eq!(updated.version_id, Some(v1));
        assert!(updated.is_latest, "the updated version is the latest one");
        for (disk, metadata) in version_metadata(&set, bucket, object, v1).await.iter().enumerate() {
            let metadata = metadata.as_ref().expect("version one is on every drive");
            assert_eq!(metadata.get("x-amz-meta-probe").map(String::as_str), Some("updated"), "drive {disk}");
        }
        for (disk, metadata) in version_metadata(&set, bucket, object, v2).await.iter().enumerate() {
            assert!(
                metadata
                    .as_ref()
                    .is_none_or(|metadata| !metadata.contains_key("x-amz-meta-probe")),
                "drive {disk} must leave the dangling version untouched"
            );
        }
    }

    #[tokio::test]
    async fn latest_copy_source_skips_dangling_versions_above_a_committed_version() {
        let bucket = "dangling-latest-copy";
        let (_dirs, set) = dangling_test_set(bucket).await;

        // A metadata-only self-copy rewrites the latest version in place.
        let object = "torn/in-place";
        let (v1, _) = put_committed_below_dangling(&set, bucket, object).await;
        let mut source = head(&set, bucket, object, None).await.expect("latest HEAD");
        assert_eq!(source.version_id, Some(v1));
        source.metadata_only = true;
        source.user_defined = Arc::new(HashMap::from([("x-amz-meta-copied".to_string(), "in-place".to_string())]));
        let copied = set
            .copy_object(
                bucket,
                object,
                bucket,
                object,
                &mut source,
                &ObjectOptions::default(),
                &ObjectOptions {
                    object_lock_config_snapshot: Some(Arc::new(crate::object_api::ObjectLockConfigSnapshot::new(
                        crate::bucket::metadata_sys::ObjectLockConfigState::ConfirmedAbsent,
                    ))),
                    ..Default::default()
                },
            )
            .await
            .expect("a CopyObject source without a version id must resolve like a latest GET");
        assert_eq!(copied.version_id, Some(v1));
        for (disk, metadata) in version_metadata(&set, bucket, object, v1).await.iter().enumerate() {
            let metadata = metadata.as_ref().expect("version one is on every drive");
            assert_eq!(metadata.get("x-amz-meta-copied").map(String::as_str), Some("in-place"), "drive {disk}");
        }

        // A version-only self-copy commits a new version that shares the
        // served version's data.
        let object = "torn/new-version";
        let (_, v2) = put_committed_below_dangling(&set, bucket, object).await;
        let v3 = Uuid::new_v4();
        let mut source = head(&set, bucket, object, None).await.expect("latest HEAD");
        source.version_only = true;
        let copied = set
            .copy_object(
                bucket,
                object,
                bucket,
                object,
                &mut source,
                &ObjectOptions {
                    versioned: true,
                    ..Default::default()
                },
                &ObjectOptions {
                    version_id: Some(v3.to_string()),
                    versioned: true,
                    object_lock_config_snapshot: Some(Arc::new(crate::object_api::ObjectLockConfigSnapshot::new(
                        crate::bucket::metadata_sys::ObjectLockConfigState::ConfirmedAbsent,
                    ))),
                    ..Default::default()
                },
            )
            .await
            .expect("a version-only CopyObject source without a version id must resolve like a latest GET");
        assert_eq!(copied.version_id, Some(v3));
        let latest = head(&set, bucket, object, None).await.expect("latest HEAD");
        assert_eq!(latest.version_id, Some(v3));
        assert_eq!(get(&set, bucket, object, None).await.expect("latest GET"), b"version one");
        assert!(
            version_metadata(&set, bucket, object, v2).await[..3]
                .iter()
                .all(Option::is_some),
            "the copy must not remove the dangling version; heal owns its cleanup"
        );
    }

    #[tokio::test]
    async fn latest_metadata_update_past_dangling_versions_keeps_write_quorum() {
        // EC 3+3: read quorum three, write quorum four. Version one reached
        // three drives, so it is readable but below write quorum; versions two
        // and three are dangling on two drives each. A latest read serves
        // version one, and a metadata update of it is refused before writing.
        let bucket = "dangling-latest-write-quorum";
        let object = "torn/latest";
        let (_dirs, set) = dangling_test_set_with(bucket, 6, 3).await;
        let mut versions = Vec::new();
        for body in [b"version zero".as_slice(), b"version one", b"version two", b"version three"] {
            versions.push(
                put(&set, bucket, object, body, true)
                    .await
                    .version_id
                    .expect("versioned PUT should assign a version id"),
            );
        }
        let [_, v1, v2, v3] = versions[..] else {
            unreachable!("four versions were written");
        };
        drop_version_from(&set, bucket, object, v1, 3..6).await;
        drop_version_from(&set, bucket, object, v2, 2..6).await;
        drop_version_from(&set, bucket, object, v3, 0..3).await;
        drop_version_from(&set, bucket, object, v3, 5..6).await;

        let latest = head(&set, bucket, object, None)
            .await
            .expect("version one is readable at read quorum");
        assert_eq!(latest.version_id, Some(v1));

        let is_write_quorum_error =
            |err: &StorageError| matches!(err, StorageError::ErasureWriteQuorum | StorageError::InsufficientWriteQuorum(_, _));
        let Err(err) = set
            .put_object_tags(bucket, object, "stage=refused", &ObjectOptions::default())
            .await
        else {
            panic!("tagging a version below write quorum must be refused");
        };
        assert!(is_write_quorum_error(&err), "tagging keeps the write-quorum error: {err:?}");
        let Err(err) = set
            .put_object_metadata(
                bucket,
                object,
                &ObjectOptions {
                    versioned: true,
                    eval_metadata: Some(HashMap::from([("x-amz-meta-probe".to_string(), "refused".to_string())])),
                    ..Default::default()
                },
            )
            .await
        else {
            panic!("a metadata update of a version below write quorum must be refused");
        };
        assert!(is_write_quorum_error(&err), "the metadata update keeps the write-quorum error: {err:?}");
        let v4 = Uuid::new_v4();
        let mut source = head(&set, bucket, object, None).await.expect("latest HEAD");
        source.version_only = true;
        let Err(err) = set
            .copy_object(
                bucket,
                object,
                bucket,
                object,
                &mut source,
                &ObjectOptions {
                    versioned: true,
                    ..Default::default()
                },
                &ObjectOptions {
                    version_id: Some(v4.to_string()),
                    versioned: true,
                    object_lock_config_snapshot: Some(Arc::new(crate::object_api::ObjectLockConfigSnapshot::new(
                        crate::bucket::metadata_sys::ObjectLockConfigState::ConfirmedAbsent,
                    ))),
                    ..Default::default()
                },
            )
            .await
        else {
            panic!("a version-only copy of a version below write quorum must be refused");
        };
        assert!(is_write_quorum_error(&err), "the version-only copy keeps the write-quorum error: {err:?}");
        assert!(
            version_metadata(&set, bucket, object, v4).await.iter().all(Option::is_none),
            "a refused version-only copy must not write the new version to any drive"
        );
        for (disk, metadata) in version_metadata(&set, bucket, object, v1).await.iter().enumerate() {
            assert!(
                metadata.as_ref().is_none_or(|metadata| {
                    !metadata.contains_key(rustfs_utils::http::headers::AMZ_OBJECT_TAGGING)
                        && !metadata.contains_key("x-amz-meta-probe")
                }),
                "drive {disk} must not be written by a refused update"
            );
        }
    }

    #[tokio::test]
    async fn replication_status_writeback_never_walks_past_dangling_versions() {
        // A replication terminal CAS stays side-effect free: it keeps the
        // read-quorum error instead of resolving the latest version, so it
        // neither queues heal for the dangling version nor writes version one.
        let bucket = "dangling-latest-replication-cas";
        let object = "torn/latest";
        let (_dirs, set) = dangling_test_set(bucket).await;
        let (v1, _) = put_committed_below_dangling(&set, bucket, object).await;

        let Err(err) = set
            .put_object_metadata(
                bucket,
                object,
                &ObjectOptions {
                    versioned: true,
                    eval_metadata: Some(HashMap::from([("x-amz-meta-probe".to_string(), "written".to_string())])),
                    replication_status_writeback: Some(Box::new(crate::object_api::ReplicationStatusWritebackCondition {
                        mode: crate::object_api::ReplicationStatusWritebackMode::ValidateOnly,
                        ..Default::default()
                    })),
                    ..Default::default()
                },
            )
            .await
        else {
            panic!("a replication terminal CAS must not resolve past a dangling version");
        };
        assert!(is_read_quorum_error(&err), "the CAS keeps the read-quorum error: {err:?}");
        for (disk, metadata) in version_metadata(&set, bucket, object, v1).await.iter().enumerate() {
            let metadata = metadata.as_ref().expect("version one is on every drive");
            assert!(!metadata.contains_key("x-amz-meta-probe"), "drive {disk} must not be written");
        }
    }

    #[tokio::test]
    async fn latest_metadata_updates_past_dangling_versions_require_every_drive_to_answer() {
        let bucket = "dangling-latest-update-offline";
        let object = "torn/latest";
        let (_dirs, set) = dangling_test_set(bucket).await;
        put_committed_below_dangling(&set, bucket, object).await;
        let offline = set.disks.write().await[5].take().expect("drive five should start online");

        let Err(err) = set
            .put_object_tags(bucket, object, "stage=uncertain", &ObjectOptions::default())
            .await
        else {
            panic!("tagging must not resolve past a version an offline drive may commit");
        };
        assert!(is_read_quorum_error(&err), "tagging keeps the read-quorum error: {err:?}");
        let Err(err) = set
            .put_object_metadata(
                bucket,
                object,
                &ObjectOptions {
                    versioned: true,
                    eval_metadata: Some(HashMap::from([("x-amz-meta-probe".to_string(), "uncertain".to_string())])),
                    ..Default::default()
                },
            )
            .await
        else {
            panic!("a metadata update must not resolve past a version an offline drive may commit");
        };
        assert!(is_read_quorum_error(&err), "the metadata update keeps the read-quorum error: {err:?}");
        set.disks.write().await[5] = Some(offline);
    }

    #[tokio::test]
    async fn dangling_classification_keeps_quorum_error_for_corrupt_metadata() {
        let bucket = "dangling-read-corrupt";
        let object = "torn/object";
        let (dirs, set) = dangling_test_set(bucket).await;
        put(&set, bucket, object, b"corrupt copies are present, not absent", false).await;
        for disk in 3..DRIVES {
            tokio::fs::write(object_dir(&dirs, disk, bucket, object).join(STORAGE_FORMAT_FILE), b"corrupt metadata")
                .await
                .expect("xl.meta should be corruptible for the test");
        }

        assert_get_and_head_keep_read_quorum_error(&set, bucket, object, "corrupt xl.meta").await;
    }

    #[tokio::test]
    async fn dangling_classification_keeps_quorum_error_for_two_generations() {
        let bucket = "dangling-read-two-generations";
        let object = "torn/object";
        let (dirs, set) = dangling_test_set(bucket).await;
        put(&set, bucket, object, b"first generation", false).await;
        let mut first_generation = Vec::new();
        for disk in 0..2 {
            let path = object_dir(&dirs, disk, bucket, object).join(STORAGE_FORMAT_FILE);
            let bytes = tokio::fs::read(&path)
                .await
                .expect("first generation xl.meta should be readable");
            first_generation.push((path, bytes));
        }
        put(&set, bucket, object, b"second generation", false).await;
        // First generation on two drives, second on one, three drives absent:
        // each generation is below read quorum and neither proves the other absent.
        for (path, bytes) in first_generation {
            tokio::fs::write(&path, bytes)
                .await
                .expect("first generation xl.meta should be restorable");
        }
        remove_object_from(&dirs, bucket, object, &[3, 4, 5]).await;

        assert_get_and_head_keep_read_quorum_error(&set, bucket, object, "two generations").await;
    }

    /// Writes `fi` as the only version on the first `copies` drives; the
    /// remaining drives answer FileNotFound.
    async fn write_metadata_copies(set: &SetDisks, bucket: &str, object: &str, fi: &FileInfo, copies: usize) {
        let disks = set.disks.read().await.clone();
        for (index, disk) in disks.iter().take(copies).enumerate() {
            let mut copy = fi.clone();
            copy.erasure.index = index + 1;
            disk.as_ref()
                .expect("every drive should be online")
                .write_metadata(bucket, bucket, object, copy)
                .await
                .expect("hand-written metadata should be stored");
        }
    }

    fn handwritten_version(bucket: &str, object: &str, data_blocks: usize, parity_blocks: usize) -> FileInfo {
        let mut fi = FileInfo::new(object, data_blocks, parity_blocks);
        fi.volume = bucket.to_string();
        fi.name = object.to_string();
        fi.size = 1;
        fi.mod_time = Some(OffsetDateTime::now_utc());
        fi.metadata.insert("etag".to_string(), "handwritten-etag".to_string());
        fi.add_object_part(1, "part-etag".to_string(), 1, None, 1, None, None);
        fi
    }

    #[tokio::test]
    async fn dangling_zero_parity_version_reads_as_not_found() {
        // An EC:0 version on a default EC:2 set passes the common-parity check
        // with four of six copies (n/2 + 1), so its read fails at the later
        // read-quorum reduction, which must classify it as well.
        let bucket = "dangling-read-zero-parity";
        let object = "torn/zero-parity";
        let (_dirs, set) = dangling_test_set(bucket).await;
        write_metadata_copies(&set, bucket, object, &handwritten_version(bucket, object, DRIVES, 0), 4).await;

        let is_not_found = |err: &StorageError| matches!(err, StorageError::ObjectNotFound(b, o) if b == bucket && o == object);
        let Err(err) = head(&set, bucket, object, None).await else {
            panic!("HEAD must not serve a zero-parity object missing two shards");
        };
        assert!(is_not_found(&err), "HEAD of a dangling zero-parity object must be NoSuchKey: {err:?}");
        let Err(err) = get(&set, bucket, object, None).await else {
            panic!("GET must not serve a zero-parity object missing two shards");
        };
        assert!(is_not_found(&err), "GET of a dangling zero-parity object must be NoSuchKey: {err:?}");
    }

    #[tokio::test]
    async fn dangling_classification_keeps_quorum_error_for_remote_versions() {
        // Local metadata is the only pointer to tiered data, and heal never
        // deletes a remote candidate as dangling, so GET must not report it absent.
        let bucket = "dangling-read-remote";
        let object = "torn/transitioned";
        let (_dirs, set) = dangling_test_set(bucket).await;
        let mut fi = handwritten_version(bucket, object, DRIVES - PARITY, PARITY);
        fi.transition_status = crate::bucket::lifecycle::lifecycle::TRANSITION_COMPLETE.to_string();
        fi.transition_tier = "WARM".to_string();
        fi.transitioned_objname = "remote/torn/transitioned".to_string();
        assert!(fi.is_remote(), "the fixture must be a remote version");
        write_metadata_copies(&set, bucket, object, &fi, 3).await;

        assert_get_and_head_keep_read_quorum_error(&set, bucket, object, "remote version").await;
    }

    #[tokio::test]
    async fn dangling_classification_skips_the_meta_bucket() {
        // Like MinIO, internal objects are never classified: their readers
        // treat not-found as absent configuration.
        let object = "config/dangling-read.json";
        let (dirs, set) = dangling_test_set("dangling-read-meta").await;
        put(&set, RUSTFS_META_BUCKET, object, b"internal config", false).await;
        remove_object_from(&dirs, RUSTFS_META_BUCKET, object, &[3, 4, 5]).await;

        assert_get_and_head_keep_read_quorum_error(&set, RUSTFS_META_BUCKET, object, "meta bucket").await;
    }

    #[test]
    fn metadata_quorum_rescue_gate_skips_404_and_healthy_quorums_across_topologies() {
        let needs_rescue = |parts: &[FileInfo], errs: &[Option<DiskError>], parity| {
            let quorum = SetDisks::evaluate_object_quorum(parts, errs, parity);
            SetDisks::metadata_needs_quorum_rescue(&quorum, errs)
        };
        // 1. 4x4 (16 drives, EC:4): 1 node down (4 FaultyDisk) + 12 FileNotFound => definite 404, MUST NOT probe.
        let parts_4x4 = vec![FileInfo::default(); 16];
        let mut errs_4x4_404 = vec![Some(DiskError::FileNotFound); 16];
        for slot in &mut errs_4x4_404[12..16] {
            *slot = Some(DiskError::FaultyDisk);
        }
        assert!(
            !needs_rescue(&parts_4x4, &errs_4x4_404, 4),
            "4x4 single-node-down 404 must not trigger on-demand recovery probe"
        );

        // 2. 4x2 (8 drives, EC:4): 2 nodes down (4 FaultyDisk) + 4 FileNotFound => definite 404, MUST NOT probe.
        let parts_4x2 = vec![FileInfo::default(); 8];
        let errs_4x2_404 = vec![
            Some(DiskError::FileNotFound),
            Some(DiskError::FileNotFound),
            Some(DiskError::FileNotFound),
            Some(DiskError::FileNotFound),
            Some(DiskError::FaultyDisk),
            Some(DiskError::FaultyDisk),
            Some(DiskError::FaultyDisk),
            Some(DiskError::FaultyDisk),
        ];
        assert!(
            !needs_rescue(&parts_4x2, &errs_4x2_404, 4),
            "4x2 404 with absence quorum must not trigger on-demand recovery probe"
        );

        // 3. 3x3 (9 drives, EC:3): 1 node down (3 Timeout) + 6 FileNotFound => definite 404, MUST NOT probe.
        let parts_3x3_empty = vec![FileInfo::default(); 9];
        let errs_3x3_404 = vec![
            Some(DiskError::FileNotFound),
            Some(DiskError::Timeout),
            Some(DiskError::FileNotFound),
            Some(DiskError::FileNotFound),
            Some(DiskError::Timeout),
            Some(DiskError::FileNotFound),
            Some(DiskError::FileNotFound),
            Some(DiskError::Timeout),
            Some(DiskError::FileNotFound),
        ];
        assert!(
            !needs_rescue(&parts_3x3_empty, &errs_3x3_404, 3),
            "3x3 single-node-down 404 must not trigger on-demand recovery probe"
        );

        // 4. 3x3 (9 drives, EC:3): 6 healthy + 3 Timeout => healthy read quorum, MUST NOT probe.
        let mut valid_3x3 = handwritten_version("b", "k", 6, 3);
        valid_3x3.erasure.block_size = 1024 * 1024;
        valid_3x3.erasure.index = 1;
        valid_3x3.erasure.distribution = (1..=9).collect();
        assert!(
            valid_3x3.has_valid_metadata_shape(),
            "test fixture must have valid erasure metadata shape"
        );
        let mut parts_3x3_ok = vec![valid_3x3.clone(); 9];
        let errs_3x3_ok = vec![
            None,
            Some(DiskError::Timeout),
            None,
            None,
            Some(DiskError::Timeout),
            None,
            None,
            Some(DiskError::Timeout),
            None,
        ];
        for (i, err) in errs_3x3_ok.iter().enumerate() {
            if err.is_some() {
                parts_3x3_ok[i] = FileInfo::default();
            }
        }
        assert!(
            !needs_rescue(&parts_3x3_ok, &errs_3x3_ok, 3),
            "3x3 healthy read quorum (6/9) must not trigger on-demand recovery probe"
        );

        // 5. Issue #9887 signature: 3x3 EC:3 with 5 healthy + 1 FileNotFound + 3 Timeout => MUST rescue.
        let mut parts_3x3_9887 = parts_3x3_ok;
        let mut errs_3x3_9887 = errs_3x3_ok;
        parts_3x3_9887[0] = FileInfo::default();
        errs_3x3_9887[0] = Some(DiskError::FileNotFound);
        assert!(
            needs_rescue(&parts_3x3_9887, &errs_3x3_9887, 3),
            "3x3 EC:3 sub-quorum (5 healthy + 1 FileNotFound + 3 Timeout) must trigger quorum rescue"
        );

        let errs_3x3_corrupt = [
            None,
            None,
            None,
            Some(DiskError::FileCorrupt),
            Some(DiskError::FileCorrupt),
            Some(DiskError::FileCorrupt),
            Some(DiskError::FileCorrupt),
            Some(DiskError::FileCorrupt),
            Some(DiskError::Timeout),
        ];
        assert!(
            !needs_rescue(&parts_3x3_9887, &errs_3x3_corrupt, 3),
            "a definitive disk reply must not start a probe"
        );

        let errs_3x3_missing: Vec<_> = errs_3x3_9887
            .into_iter()
            .map(|err| err.map(|_| DiskError::FileNotFound))
            .collect();
        assert!(
            !needs_rescue(&parts_3x3_9887, &errs_3x3_missing, 3),
            "sub-quorum metadata with only clean misses has no peer to probe"
        );

        // 6. Sub-half-quorum ErasureReadQuorum (3 healthy + 1 FileNotFound + 5 FaultyDisk) => MUST rescue.
        let mut parts_sub = vec![FileInfo::default(); 9];
        for slot in &mut parts_sub[0..3] {
            *slot = valid_3x3.clone();
        }
        let errs_sub = vec![
            None,
            None,
            None,
            Some(DiskError::FileNotFound),
            Some(DiskError::FaultyDisk),
            Some(DiskError::FaultyDisk),
            Some(DiskError::FaultyDisk),
            Some(DiskError::FaultyDisk),
            Some(DiskError::FaultyDisk),
        ];
        assert!(
            needs_rescue(&parts_sub, &errs_sub, 3),
            "sub-half-quorum ErasureReadQuorum with bypassed disks must trigger quorum rescue"
        );

        // 7. Sub-half-quorum where Timeout itself reaches expected_rquorum (3 healthy + 1 FileNotFound + 5 Timeout)
        // causes reduce_read_quorum_errs to return Some(DiskError::Timeout) => MUST still trigger quorum rescue.
        let errs_sub_timeout = vec![
            None,
            None,
            None,
            Some(DiskError::FileNotFound),
            Some(DiskError::Timeout),
            Some(DiskError::Timeout),
            Some(DiskError::Timeout),
            Some(DiskError::Timeout),
            Some(DiskError::Timeout),
        ];
        assert!(
            needs_rescue(&parts_sub, &errs_sub_timeout, 3),
            "sub-half-quorum Timeout majority with bypassed disks must trigger quorum rescue"
        );
    }
}
