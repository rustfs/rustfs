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

//! Metadata read scheduling, cancellation and coalescing owned by `SetDisks`.
//! Quorum decisions consume slot observations in `metadata_quorum`.

#[cfg(test)]
use super::io_primitives::{disk_call_counters, rename_fanout_barrier};
use super::metadata_quorum::{
    MetadataAbsenceTally, MetadataDiskObservation, MetadataQuorumAccumulator, is_metadata_fanout_ignored_error,
    metadata_early_stop_candidate_matches, versioned_put_absence,
};
use crate::diagnostics::get::{
    GET_METADATA_EARLY_STOP_REASON_DATA_READ_INLINE_BODY_VERIFY, GET_METADATA_EARLY_STOP_REASON_DATA_READ_INLINE_DELETED,
    GET_METADATA_EARLY_STOP_REASON_DATA_READ_INLINE_GEOMETRY, GET_METADATA_EARLY_STOP_REASON_DATA_READ_INLINE_MISSING_SHARD,
    GET_METADATA_EARLY_STOP_REASON_DATA_READ_INLINE_NOT_INLINE, GET_METADATA_EARLY_STOP_REASON_DATA_READ_INLINE_PART_SHAPE,
    GET_METADATA_EARLY_STOP_REASON_DATA_READ_INLINE_REMOTE, GET_METADATA_EARLY_STOP_REASON_DATA_READ_INLINE_SIZE,
    GET_METADATA_EARLY_STOP_REASON_DATA_READ_INLINE_TRANSFORMED, GET_METADATA_EARLY_STOP_REASON_INSUFFICIENT_QUORUM,
    GET_METADATA_EARLY_STOP_REASON_NOT_FOUND, GET_METADATA_EARLY_STOP_REASON_UNSAFE_REQUEST, GET_METADATA_RESPONSE_CORRUPT,
    GET_METADATA_RESPONSE_DISK_NOT_FOUND, GET_METADATA_RESPONSE_ERROR, GET_METADATA_RESPONSE_IGNORED,
    GET_METADATA_RESPONSE_NOT_FOUND, GET_METADATA_RESPONSE_TIMEOUT, GET_METADATA_RESPONSE_VALID,
    GET_METADATA_RESPONSE_VERSION_NOT_FOUND, GET_OBJECT_PATH_INTERNAL_META, GET_OBJECT_PATH_LEGACY_DUPLEX,
};
use crate::disk::disk_store::get_drive_metadata_timeout;
use crate::disk::{
    self, BATCH_READ_VERSION_MAX_ITEMS, BatchReadVersionItem, BatchReadVersionReq, BatchReadVersionResp, Disk, DiskAPI,
};
use crate::layout::disks_layout::MAX_ERASURE_SET_DRIVE_COUNT;
use crate::set_disk::{
    DiskError, DiskStore, FileInfo, ReadOptions, SetDisks, codec_streaming_auto_candidate, codec_streaming_rollout_applies,
    collect_inline_data_shard_fileinfos_from_observations, file_info_is_valid_for_metadata, get_metadata_slowtail_fault_request,
    inline_body_buffering_miss_reason, is_get_metadata_data_read_early_stop_enabled,
    is_get_metadata_early_stop_bounded_fanout_enabled, is_get_metadata_early_stop_enabled,
    is_get_metadata_non_inline_data_read_early_stop_enabled, is_version_early_stop_enabled, object_fits_single_block,
    try_decode_inline_data_shards,
};
use futures::future::join_all;
use metrics::counter;
use rustfs_io_metrics::internode_metrics::{
    INTERNODE_STAGE_BATCH_READ_VERSION_COALESCER_WAIT, INTERNODE_STAGE_BATCH_READ_VERSION_RESPONSE_MAP,
};
#[cfg(test)]
use std::collections::HashSet;
use std::{
    collections::HashMap,
    future::Future,
    pin::Pin,
    sync::{Arc, OnceLock},
    task::{Context, Poll},
    time::{Duration, Instant},
};
use tokio::sync::{Mutex, oneshot};
use tokio::task::JoinSet;

struct MetadataReadTarget {
    text: String,
    bucket_len: usize,
    object_len: usize,
    version_len: usize,
    has_bucket_alias: bool,
}

impl MetadataReadTarget {
    fn new(original_bucket: &str, bucket: &str, object: &str, version_id: &str) -> Self {
        let bucket_alias = (original_bucket != bucket).then_some(original_bucket);
        let bucket_len = bucket.len();
        let object_len = object.len();
        let version_len = version_id.len();
        let mut text = String::with_capacity(bucket_len + object_len + version_len + bucket_alias.map_or(0, str::len));
        // The recorded lengths are byte boundaries between whole UTF-8 strings.
        text.push_str(bucket);
        text.push_str(object);
        text.push_str(version_id);
        if let Some(bucket_alias) = bucket_alias {
            text.push_str(bucket_alias);
        }
        Self {
            text,
            bucket_len,
            object_len,
            version_len,
            has_bucket_alias: bucket_alias.is_some(),
        }
    }

    fn parts(&self) -> (&str, &str, &str, &str) {
        let (bucket, rest) = self.text.split_at(self.bucket_len);
        // Latest-version reads usually have no version or bucket alias bytes.
        if rest.len() == self.object_len {
            let original_bucket = if self.has_bucket_alias { "" } else { bucket };
            return (original_bucket, bucket, rest, "");
        }
        let (object, remainder) = rest.split_at(self.object_len);
        let (version_id, alias) = remainder.split_at(self.version_len);
        (if self.has_bucket_alias { alias } else { bucket }, bucket, object, version_id)
    }
}

#[derive(Debug)]
pub(in crate::set_disk) struct MetadataReadResult {
    pub(in crate::set_disk) slots: Vec<MetadataDiskObservation>,
    pub(in crate::set_disk) diagnostics: MetadataFanoutDiagnostics,
    // Keep legacy quorum slots unavailable without attributing a local cancellation to a disk.
    quorum_grace_elapsed: bool,
    pub(in crate::set_disk) condition_stopped: bool,
    pub(in crate::set_disk) verified_inline_body: Option<bytes::Bytes>,
}

impl MetadataReadResult {
    fn pending(total_disks: usize) -> Vec<MetadataDiskObservation> {
        (0..total_disks)
            .map(|disk_index| MetadataDiskObservation {
                disk_index,
                result: None,
            })
            .collect()
    }

    pub(in crate::set_disk) fn is_complete(&self) -> bool {
        self.slots.iter().all(|slot| slot.result.is_some())
    }

    pub(in crate::set_disk) fn has_disk_error(&self) -> bool {
        self.slots.iter().any(|slot| matches!(slot.result, Some(Err(_))))
    }

    // Admission pressure leaves the slot unavailable but says nothing about
    // its metadata. Inspect observations before grace tails become timeouts.
    pub(in crate::set_disk) fn has_repair_evidence(&self) -> bool {
        self.slots
            .iter()
            .any(|slot| matches!(&slot.result, Some(Err(error)) if !matches!(error, DiskError::DiskOngoingReq)))
    }

    /// Legacy quorum/layout helpers still require aligned slices. Only this
    /// boundary produces their empty placeholders; the scheduler and reducer
    /// never infer a response from a default `FileInfo` or a missing error.
    // RUSTFS_COMPAT_TODO(backlog-2253-metadata-observation-adapter): Existing layout, shard and exact-version writer/delete callers still consume aligned slices. Remove after those consumers use typed observations in a separate cleanup.
    pub(in crate::set_disk) fn into_legacy(self) -> (Vec<FileInfo>, Vec<Option<DiskError>>, MetadataFanoutDiagnostics) {
        let mut metadata = Vec::with_capacity(self.slots.len());
        let mut errors = Vec::with_capacity(self.slots.len());
        for slot in self.slots {
            match slot.result {
                None => {
                    metadata.push(FileInfo::default());
                    errors.push(self.quorum_grace_elapsed.then_some(DiskError::Timeout));
                }
                Some(Ok(file_info)) => {
                    metadata.push(file_info);
                    errors.push(None);
                }
                Some(Err(error)) => {
                    metadata.push(FileInfo::default());
                    errors.push(Some(error));
                }
            }
        }
        (metadata, errors, self.diagnostics)
    }
}

pub(super) const ENV_RUSTFS_GET_METADATA_READ_VERSION_COALESCE: &str = "RUSTFS_GET_METADATA_READ_VERSION_COALESCE";
pub(super) const ENV_RUSTFS_GET_METADATA_READ_VERSION_COALESCE_DELAY_MICROS: &str =
    "RUSTFS_GET_METADATA_READ_VERSION_COALESCE_DELAY_MICROS";
const DEFAULT_GET_METADATA_READ_VERSION_COALESCE_DELAY_MICROS: u64 = 200;
const METRIC_GET_METADATA_READ_VERSION_COALESCER_TOTAL: &str = "rustfs_get_metadata_read_version_coalescer_total";
const INLINE_READ_VERSION_BATCH_ITEMS: usize = 8;

fn metadata_metrics_path(bucket: &str) -> &'static str {
    if crate::bucket::utils::is_meta_bucketname(bucket) {
        GET_OBJECT_PATH_INTERNAL_META
    } else {
        GET_OBJECT_PATH_LEGACY_DUPLEX
    }
}

#[cfg(test)]
pub(super) fn metadata_distribution_key(bucket: &str, object: &str) -> String {
    [bucket, object].join("/")
}

fn read_version_coalescing_enabled() -> bool {
    let enabled = || {
        rustfs_utils::get_env_opt_str(ENV_RUSTFS_GET_METADATA_READ_VERSION_COALESCE)
            .is_some_and(|value| value.eq_ignore_ascii_case("auto") || value.eq_ignore_ascii_case("on"))
    };

    #[cfg(test)]
    {
        enabled()
    }

    #[cfg(not(test))]
    {
        static ENABLED: OnceLock<bool> = OnceLock::new();
        *ENABLED.get_or_init(enabled)
    }
}

fn read_version_coalescing_delay() -> Duration {
    #[cfg(test)]
    {
        let micros = rustfs_utils::get_env_u64(
            ENV_RUSTFS_GET_METADATA_READ_VERSION_COALESCE_DELAY_MICROS,
            DEFAULT_GET_METADATA_READ_VERSION_COALESCE_DELAY_MICROS,
        );
        Duration::from_micros(micros)
    }

    #[cfg(not(test))]
    {
        static DELAY: OnceLock<Duration> = OnceLock::new();
        *DELAY.get_or_init(|| {
            Duration::from_micros(rustfs_utils::get_env_u64(
                ENV_RUSTFS_GET_METADATA_READ_VERSION_COALESCE_DELAY_MICROS,
                DEFAULT_GET_METADATA_READ_VERSION_COALESCE_DELAY_MICROS,
            ))
        })
    }
}

struct CoalescedReadVersionRequest {
    item: BatchReadVersionItem,
    tx: oneshot::Sender<disk::error::Result<FileInfo>>,
    #[cfg(feature = "diagnostic-read-version-caller")]
    context: crate::cluster::rpc::runtime_sources::ReadVersionDiagnosticContext,
}

impl CoalescedReadVersionRequest {
    fn new(item: BatchReadVersionItem, tx: oneshot::Sender<disk::error::Result<FileInfo>>) -> Self {
        #[cfg(feature = "diagnostic-read-version-caller")]
        let context = crate::cluster::rpc::runtime_sources::ReadVersionDiagnosticContext::capture();
        #[cfg(feature = "diagnostic-read-version-caller")]
        context.observe(rustfs_io_metrics::internode_metrics::ReadVersionContextBoundary::CoalescerEnqueue);
        Self {
            item,
            tx,
            #[cfg(feature = "diagnostic-read-version-caller")]
            context,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct ExpectedBatchReadVersionItem {
    pub(super) path: String,
    pub(super) version_id: String,
}

impl From<&BatchReadVersionItem> for ExpectedBatchReadVersionItem {
    fn from(item: &BatchReadVersionItem) -> Self {
        Self {
            path: item.path.clone(),
            version_id: item.version_id.clone(),
        }
    }
}

#[derive(Clone, Copy)]
pub(in crate::set_disk) enum AbsencePolicy<'a> {
    Wait,
    ReturnWhenDecided,
    VersionedPutHead {
        staged: &'a [Option<DiskStore>],
        write_quorum: usize,
    },
}

impl AbsencePolicy<'_> {
    fn can_commit_absence(self, slots: &[MetadataDiskObservation], disks: &[Option<DiskStore>], parity: usize) -> bool {
        let Self::VersionedPutHead { staged, write_quorum } = self else {
            return false;
        };
        // The storage class used for this write can require more shards than
        // the default read policy. Failed staging slots cannot publish either.
        versioned_put_absence(slots, parity)
            && slots
                .iter()
                .filter(|slot| {
                    matches!(slot.result, Some(Err(DiskError::FileNotFound)))
                        && disks[slot.disk_index]
                            .as_ref()
                            .is_some_and(|disk| staged.iter().flatten().any(|target| Arc::ptr_eq(disk, target)))
                })
                .count()
                >= write_quorum
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub(in crate::set_disk) enum MetadataBatching {
    Disabled,
    Get,
    DeleteProbe,
    DeleteSource,
}

impl MetadataBatching {
    pub(in crate::set_disk) fn for_delete_source(opts: &crate::object_api::ObjectOptions) -> Self {
        if opts.bulk_delete_io_budget.is_some() && opts.no_lock && opts.version_id.is_none() && !opts.suppress_read_repair {
            Self::DeleteSource
        } else {
            Self::Disabled
        }
    }

    fn enabled(self) -> bool {
        match self {
            Self::Disabled => false,
            Self::Get => read_version_coalescing_enabled(),
            Self::DeleteProbe | Self::DeleteSource => crate::cluster::rpc::remote_disk::absence_batch_enabled(),
        }
    }
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
struct ReadVersionCoalescerKey {
    // Responses echo path and version, but not the bucket. Never mix delete
    // probes for identical paths in different buckets, or with GET requests.
    delete_lane: Option<(MetadataBatching, String)>,
    disk: usize,
    incl_free_versions: bool,
    read_data: bool,
    healing: bool,
}

impl ReadVersionCoalescerKey {
    fn new(disk: usize, opts: &ReadOptions, batching: MetadataBatching, volume: &str) -> Self {
        Self {
            delete_lane: matches!(batching, MetadataBatching::DeleteProbe | MetadataBatching::DeleteSource)
                .then(|| (batching, volume.to_owned())),
            disk,
            incl_free_versions: opts.incl_free_versions,
            read_data: opts.read_data,
            healing: opts.healing,
        }
    }
}

#[derive(Default)]
struct ReadVersionCoalescer {
    lanes: HashMap<ReadVersionCoalescerKey, ReadVersionCoalescerLane>,
}

#[derive(Default)]
struct ReadVersionCoalescerLane {
    pending: Vec<CoalescedReadVersionRequest>,
    delayed_flush: Option<tokio::task::AbortHandle>,
}

fn read_version_coalescer(key: &ReadVersionCoalescerKey) -> &'static Mutex<ReadVersionCoalescer> {
    // A distributed marker lookup can enqueue thousands of drive reads.
    // Keep unrelated drives and GET requests out of the same FIFO queue.
    if key.delete_lane.is_some() {
        static DELETE: OnceLock<[Mutex<ReadVersionCoalescer>; 64]> = OnceLock::new();
        let shards = DELETE.get_or_init(|| std::array::from_fn(|_| Mutex::default()));
        return &shards[(key.disk >> 6) % shards.len()];
    }
    static COALESCER: OnceLock<Mutex<ReadVersionCoalescer>> = OnceLock::new();
    COALESCER.get_or_init(|| Mutex::new(ReadVersionCoalescer::default()))
}

fn record_read_version_coalescer_event(event: &'static str, item_count: usize) {
    counter!(
        METRIC_GET_METADATA_READ_VERSION_COALESCER_TOTAL,
        "event" => event,
        "item_count" => item_count.to_string()
    )
    .increment(1);
}

fn batch_read_version_stage_timer() -> Option<Instant> {
    rustfs_io_metrics::get_stage_metrics_enabled().then(Instant::now)
}

fn record_batch_read_version_stage(stage: &'static str, started_at: Option<Instant>) {
    if let Some(started_at) = started_at {
        crate::cluster::rpc::runtime_sources::record_remote_disk_grpc_batch_read_version_stage(stage, started_at.elapsed());
    }
}

async fn read_version_via_coalescer(
    disk: DiskStore,
    org_bucket: &str,
    bucket: &str,
    object: &str,
    version_id: &str,
    opts: &ReadOptions,
    batching: MetadataBatching,
) -> disk::error::Result<FileInfo> {
    if !batching.enabled() {
        if batching == MetadataBatching::Get
            && opts.read_data
            && !opts.healing
            && matches!(disk.as_ref(), Disk::Remote(_))
            && let Ok(mode @ (rustfs_protos::ReadStreamMode::Auto | rustfs_protos::ReadStreamMode::On)) =
                rustfs_protos::ReadStreamMode::configured()
        {
            return crate::cluster::rpc::read_version_stream::GET_MODE
                .scope(mode, disk.read_version(org_bucket, bucket, object, version_id, opts))
                .await;
        }
        #[cfg(feature = "diagnostic-read-version-caller")]
        return crate::cluster::rpc::runtime_sources::with_read_version_request_caller_if_absent(
            rustfs_io_metrics::internode_metrics::ReadVersionRequestCaller::MetadataRead,
            disk.read_version(org_bucket, bucket, object, version_id, opts),
        )
        .await;
        #[cfg(not(feature = "diagnostic-read-version-caller"))]
        return disk.read_version(org_bucket, bucket, object, version_id, opts).await;
    }
    if !matches!(disk.as_ref(), Disk::Remote(_)) {
        record_read_version_coalescer_event("bypass_non_remote", 1);
        #[cfg(feature = "diagnostic-read-version-caller")]
        return crate::cluster::rpc::runtime_sources::with_read_version_request_caller_if_absent(
            rustfs_io_metrics::internode_metrics::ReadVersionRequestCaller::MetadataRead,
            disk.read_version(org_bucket, bucket, object, version_id, opts),
        )
        .await;
        #[cfg(not(feature = "diagnostic-read-version-caller"))]
        return disk.read_version(org_bucket, bucket, object, version_id, opts).await;
    }

    let item = BatchReadVersionItem {
        org_volume: org_bucket.to_string(),
        volume: bucket.to_string(),
        path: object.to_string(),
        version_id: version_id.to_string(),
    };
    enqueue_coalesced_read_version(disk, item, opts, batching).await
}

pub(super) async fn enqueue_coalesced_read_version(
    disk: DiskStore,
    item: BatchReadVersionItem,
    opts: &ReadOptions,
    batching: MetadataBatching,
) -> disk::error::Result<FileInfo> {
    let (tx, rx) = oneshot::channel();
    let lane_key = ReadVersionCoalescerKey::new(Arc::as_ptr(&disk) as usize, opts, batching, &item.volume);
    let request = CoalescedReadVersionRequest::new(item, tx);
    let pending = {
        let mut coalescer = read_version_coalescer(&lane_key).lock().await;
        let lane = coalescer.lanes.entry(lane_key.clone()).or_default();
        lane.pending.push(request);
        // Keep inline data and per-object metadata bounded on the delete path.
        let limit = if batching == MetadataBatching::DeleteSource {
            crate::object_api::BULK_DELETE_SOURCE_READS.min(BATCH_READ_VERSION_MAX_ITEMS)
        } else {
            BATCH_READ_VERSION_MAX_ITEMS
        };
        if lane.pending.len() >= limit {
            coalescer.lanes.remove(&lane_key).map(|lane| {
                if let Some(delayed_flush) = lane.delayed_flush {
                    delayed_flush.abort();
                }
                lane.pending
            })
        } else {
            if lane.delayed_flush.is_none() {
                let disk = disk.clone();
                let task_opts = *opts;
                let lane_key = lane_key.clone();
                let delay = tokio::time::sleep(if lane_key.delete_lane.is_some() {
                    Duration::from_micros(DEFAULT_GET_METADATA_READ_VERSION_COALESCE_DELAY_MICROS)
                } else {
                    read_version_coalescing_delay()
                });
                let task = tokio::spawn(async move {
                    delay.await;
                    flush_read_version_coalescer_lane(lane_key, tokio::task::id(), disk, task_opts).await;
                });
                lane.delayed_flush = Some(task.abort_handle());
            }
            None
        }
    };

    if let Some(pending) = pending {
        // A source lookup can finish at quorum and cancel this waiter. Other
        // objects sharing the full batch must still receive their responses.
        if batching == MetadataBatching::DeleteSource {
            tokio::spawn(flush_read_version_coalescer_pending(lane_key, disk, *opts, pending));
        } else {
            // Keep the batch RPC out of every per-drive GET and HEAD future.
            Box::pin(flush_read_version_coalescer_pending(lane_key, disk, *opts, pending)).await;
        }
    }

    let wait_started = batch_read_version_stage_timer();
    let response = rx
        .await
        .unwrap_or_else(|_| Err(DiskError::other("coalesced read_version response channel closed")));
    record_batch_read_version_stage(INTERNODE_STAGE_BATCH_READ_VERSION_COALESCER_WAIT, wait_started);
    response
}

async fn flush_read_version_coalescer_lane(
    lane_key: ReadVersionCoalescerKey,
    task_id: tokio::task::Id,
    disk: DiskStore,
    opts: ReadOptions,
) {
    let pending = {
        let mut coalescer = read_version_coalescer(&lane_key).lock().await;
        // A full batch may have drained this lane and another may use its key.
        match coalescer.lanes.entry(lane_key.clone()) {
            std::collections::hash_map::Entry::Occupied(lane)
                if lane.get().delayed_flush.as_ref().is_some_and(|flush| flush.id() == task_id) =>
            {
                lane.remove().pending
            }
            _ => return,
        }
    };
    flush_read_version_coalescer_pending(lane_key, disk, opts, pending).await;
}

async fn flush_read_version_coalescer_pending(
    lane_key: ReadVersionCoalescerKey,
    disk: DiskStore,
    opts: ReadOptions,
    mut pending: Vec<CoalescedReadVersionRequest>,
) {
    pending.retain(|request| !request.tx.is_closed());
    if pending.is_empty() {
        return;
    }

    #[cfg(test)]
    {
        let mut observed_paths = HashSet::new();
        for request in &pending {
            if observed_paths.insert(request.item.path.as_str()) {
                disk_call_counters::record(&request.item.path, disk_call_counters::KIND_BATCH_READ_VERSION, lane_key.disk);
            }
        }
    }

    let mut senders: smallvec::SmallVec<_, INLINE_READ_VERSION_BATCH_ITEMS> = smallvec::SmallVec::with_capacity(pending.len());
    let mut items = Vec::with_capacity(pending.len());
    #[cfg(feature = "diagnostic-read-version-caller")]
    let mut contexts = Vec::with_capacity(pending.len());
    for request in pending {
        senders.push(request.tx);
        items.push(request.item);
        #[cfg(feature = "diagnostic-read-version-caller")]
        contexts.push(request.context);
    }

    let expected_items: smallvec::SmallVec<_, INLINE_READ_VERSION_BATCH_ITEMS> =
        items.iter().map(ExpectedBatchReadVersionItem::from).collect();
    record_read_version_coalescer_event("attempted_batch", items.len());
    let batch = async {
        let req = BatchReadVersionReq { items, opts };
        match (&lane_key.delete_lane, disk.as_ref()) {
            (Some((MetadataBatching::DeleteSource, volume)), Disk::Remote(remote)) => {
                let mut responses = remote.batch_read_version_for_absence(req).await?;
                resolve_delete_sources(&disk, volume, &opts, &expected_items, &mut responses).await?;
                Ok(responses)
            }
            (Some(_), Disk::Remote(remote)) => remote.batch_read_version_for_absence(req).await,
            _ => disk.batch_read_version(req).await,
        }
    };
    #[cfg(feature = "diagnostic-read-version-caller")]
    let batch = crate::cluster::rpc::runtime_sources::with_read_version_batch_contexts(contexts, batch);
    let result = match tokio::time::timeout(get_drive_metadata_timeout(), batch).await {
        Ok(result) => result,
        Err(_) => Err(DiskError::Timeout),
    };
    match result {
        Ok(responses) if lane_key.delete_lane.is_some() && responses.len() != expected_items.len() => {
            for tx in senders {
                let _ = tx.send(Err(DiskError::FileCorrupt));
            }
        }
        Ok(responses) => {
            let map_started = batch_read_version_stage_timer();
            let results = map_batch_read_version_responses(&expected_items, responses);
            record_batch_read_version_stage(INTERNODE_STAGE_BATCH_READ_VERSION_RESPONSE_MAP, map_started);
            for (tx, result) in senders.into_iter().zip(results) {
                let _ = tx.send(result);
            }
        }
        Err(err) => {
            let message = err.to_string();
            for tx in senders {
                let _ = tx.send(Err(DiskError::other(message.clone())));
            }
        }
    }
}

pub(super) async fn resolve_delete_sources(
    disk: &DiskStore,
    volume: &str,
    opts: &ReadOptions,
    expected: &[ExpectedBatchReadVersionItem],
    responses: &mut [BatchReadVersionResp],
) -> disk::error::Result<()> {
    validate_delete_sources(volume, expected, responses)?;
    // beta.11 implements the batch RPC but omits error codes. Only a
    // fresh unary read can distinguish a miss from a storage error.
    let mut legacy = Vec::new();
    for item in responses {
        if !item.success && item.error_code == 0 {
            legacy.push(async move {
                match disk.read_version("", volume, &item.path, &item.version_id, opts).await {
                    Ok(info) => {
                        if info.volume != volume || info.name != item.path {
                            return Err(DiskError::FileCorrupt);
                        }
                        item.file_info = info;
                        item.success = true;
                        item.error.clear();
                    }
                    Err(error) => {
                        item.error_code = error.to_u32();
                        item.error = error.to_string();
                    }
                }
                Ok(())
            });
        }
    }
    futures::future::try_join_all(legacy).await?;
    Ok(())
}

fn validate_delete_sources(
    volume: &str,
    expected: &[ExpectedBatchReadVersionItem],
    responses: &mut [BatchReadVersionResp],
) -> disk::error::Result<()> {
    if responses.len() != expected.len() {
        return Err(DiskError::FileCorrupt);
    }
    responses.sort_unstable_by_key(|item| item.index);
    for (index, (item, request)) in responses.iter().zip(expected).enumerate() {
        if item.index != index
            || item.path != request.path
            || item.version_id != request.version_id
            || (item.success && (item.error_code != 0 || item.file_info.volume != volume || item.file_info.name != request.path))
        {
            return Err(DiskError::FileCorrupt);
        }
    }
    Ok(())
}

pub(super) fn map_batch_read_version_responses(
    expected_items: &[ExpectedBatchReadVersionItem],
    mut responses: Vec<BatchReadVersionResp>,
) -> impl Iterator<Item = crate::disk::error::Result<FileInfo>> {
    let complete = responses.len() == expected_items.len() && {
        let verified_prefix = responses
            .iter()
            .zip(expected_items)
            .enumerate()
            .take_while(|(index, (response, expected))| {
                response.index == *index && batch_read_version_identity_matches(expected, response)
            })
            .count();
        verified_prefix == responses.len()
            || try_restore_complete_batch_read_version_order(expected_items, &mut responses, verified_prefix)
    };
    let (ordered, indexed) = if complete {
        (responses, Vec::new())
    } else {
        let mut results = Vec::new();
        results.resize_with(expected_items.len(), || None);
        for response in responses {
            let Some(expected) = expected_items.get(response.index) else {
                continue;
            };
            let slot = &mut results[response.index];
            *slot = Some(if slot.is_some() {
                Err(DiskError::other("coalesced read_version response duplicate index"))
            } else if !batch_read_version_identity_matches(expected, &response) {
                Err(DiskError::other("coalesced read_version response identity mismatch"))
            } else {
                map_batch_read_version_item(response)
            });
        }
        (Vec::new(), results)
    };
    ordered.into_iter().map(map_batch_read_version_item).chain(
        indexed
            .into_iter()
            .map(|slot| slot.unwrap_or_else(|| Err(DiskError::other("coalesced read_version response missing")))),
    )
}

fn try_restore_complete_batch_read_version_order(
    expected_items: &[ExpectedBatchReadVersionItem],
    responses: &mut [BatchReadVersionResp],
    verified_prefix: usize,
) -> bool {
    if responses.len() != expected_items.len() || responses.len() > u128::BITS as usize {
        return false;
    }
    // These responses already matched both their position and identity.
    let mut seen = (1_u128 << verified_prefix) - 1;
    for response in &responses[verified_prefix..] {
        let Some(expected) = expected_items.get(response.index) else {
            return false;
        };
        let bit = 1_u128 << response.index;
        if (seen & bit) != 0 || !batch_read_version_identity_matches(expected, response) {
            return false;
        }
        seen |= bit;
    }
    disk::restore_batch_read_version_order(responses);
    true
}

fn batch_read_version_identity_matches(expected: &ExpectedBatchReadVersionItem, response: &BatchReadVersionResp) -> bool {
    response.path == expected.path && response.version_id == expected.version_id
}

fn map_batch_read_version_item(response: BatchReadVersionResp) -> crate::disk::error::Result<FileInfo> {
    if response.success {
        Ok(response.file_info)
    } else {
        Err(batch_read_version_response_error(response.error_code, response.error))
    }
}

fn batch_read_version_response_error(error_code: u32, error: String) -> DiskError {
    match DiskError::from_u32(error_code) {
        Some(DiskError::Io(_)) | None => DiskError::other(error),
        Some(error) => error,
    }
}

pub(in crate::set_disk) fn bounded_metadata_fanout_order(
    bucket: &str,
    object: &str,
    total_disks: usize,
    default_parity_count: usize,
) -> smallvec::SmallVec<usize, MAX_ERASURE_SET_DRIVE_COUNT> {
    let mut order = smallvec::SmallVec::with_capacity(total_disks);
    if default_parity_count == 0 || default_parity_count >= total_disks {
        order.extend(0..total_disks);
        return order;
    }

    let data_blocks = total_disks - default_parity_count;
    let offset = (FileInfo::distribution_start(bucket, object, total_disks) + 1) % total_disks;
    let data_start = (total_disks - offset) % total_disks;
    let data_end = data_start + data_blocks;
    // The data slots follow logical block order across the wrap.
    order.extend(data_start..data_end.min(total_disks));
    order.extend(0..data_end.saturating_sub(total_disks));

    // Parity slots follow physical disk order, so emit any wrapped slots first.
    let parity_start = data_end % total_disks;
    let parity_end = parity_start + default_parity_count;
    order.extend(0..parity_end.saturating_sub(total_disks));
    order.extend(parity_start..parity_end.min(total_disks));
    order
}

struct AbortOnDropJoinHandle<T>(tokio::task::JoinHandle<T>);

impl<T> Future for AbortOnDropJoinHandle<T> {
    type Output = std::result::Result<T, tokio::task::JoinError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.0).poll(cx)
    }
}

impl<T> Drop for AbortOnDropJoinHandle<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

#[derive(Clone, Copy, Debug)]
pub(in crate::set_disk) struct MetadataFanoutObservation {
    pub(in crate::set_disk) outcome: &'static str,
    pub(in crate::set_disk) elapsed: Duration,
    pub(in crate::set_disk) valid: bool,
    pub(in crate::set_disk) ignored: bool,
}

impl MetadataFanoutObservation {
    pub(in crate::set_disk) fn from_file_info(file_info: &FileInfo, elapsed: Duration) -> Self {
        Self::from_validity(file_info_is_valid_for_metadata(file_info), elapsed)
    }

    fn from_validity(valid: bool, elapsed: Duration) -> Self {
        if valid {
            Self {
                outcome: GET_METADATA_RESPONSE_VALID,
                elapsed,
                valid: true,
                ignored: false,
            }
        } else {
            Self {
                outcome: GET_METADATA_RESPONSE_ERROR,
                elapsed,
                valid: false,
                ignored: false,
            }
        }
    }

    pub(in crate::set_disk) fn from_error(err: &DiskError, elapsed: Duration) -> Self {
        Self {
            outcome: classify_metadata_response_error(err),
            elapsed,
            valid: false,
            ignored: is_metadata_fanout_ignored_error(err),
        }
    }
}

#[derive(Clone, Debug, Default)]
pub(in crate::set_disk) struct MetadataFanoutDiagnostics {
    pub(in crate::set_disk) fanout_duration: Duration,
    pub(in crate::set_disk) observations: Vec<MetadataFanoutObservation>,
}

pub(in crate::set_disk) struct MetadataFanoutSummary {
    pub(in crate::set_disk) first_response_latency: Option<Duration>,
    pub(in crate::set_disk) first_valid_response_latency: Option<Duration>,
    pub(in crate::set_disk) slowest_response_latency: Option<Duration>,
    pub(in crate::set_disk) valid_responses: usize,
    pub(in crate::set_disk) ignored_responses: usize,
    pub(in crate::set_disk) non_valid_responses: usize,
}

impl MetadataFanoutDiagnostics {
    pub(in crate::set_disk) fn new(fanout_duration: Duration, observations: Vec<MetadataFanoutObservation>) -> Self {
        Self {
            fanout_duration,
            observations,
        }
    }

    pub(in crate::set_disk) fn total_responses(&self) -> usize {
        self.observations.len()
    }

    pub(in crate::set_disk) fn valid_responses(&self) -> usize {
        self.observations.iter().filter(|observation| observation.valid).count()
    }

    pub(in crate::set_disk) fn summary(&self) -> MetadataFanoutSummary {
        let mut first_response = Duration::MAX;
        let mut first_valid_response = Duration::MAX;
        let mut slowest_response = Duration::ZERO;
        let mut valid = 0;
        let mut ignored = 0;
        for observation in &self.observations {
            first_response = first_response.min(observation.elapsed);
            slowest_response = slowest_response.max(observation.elapsed);
            if observation.valid {
                first_valid_response = first_valid_response.min(observation.elapsed);
                valid += 1;
            }
            ignored += usize::from(observation.ignored);
        }

        MetadataFanoutSummary {
            first_response_latency: (!self.observations.is_empty()).then_some(first_response),
            first_valid_response_latency: (valid != 0).then_some(first_valid_response),
            slowest_response_latency: (!self.observations.is_empty()).then_some(slowest_response),
            valid_responses: valid,
            ignored_responses: ignored,
            non_valid_responses: self.total_responses() - valid,
        }
    }

    pub(in crate::set_disk) fn quorum_candidate_latency(&self, read_quorum: usize) -> Option<Duration> {
        if read_quorum == 0 {
            return Some(Duration::ZERO);
        }

        let mut valid_latencies: smallvec::SmallVec<Duration, MAX_ERASURE_SET_DRIVE_COUNT> = self
            .observations
            .iter()
            .filter(|observation| observation.valid)
            .map(|observation| observation.elapsed)
            .collect();
        if read_quorum > valid_latencies.len() {
            return None;
        }
        let (_, latency, _) = valid_latencies.select_nth_unstable(read_quorum - 1);
        Some(*latency)
    }

    pub(in crate::set_disk) fn record(&self, path: &'static str) {
        if !rustfs_io_metrics::get_stage_metrics_enabled() {
            return;
        }
        rustfs_io_metrics::record_get_object_metadata_fanout_duration(path, self.fanout_duration.as_secs_f64());
        let summary = self.summary();
        if let Some(latency) = summary.first_response_latency {
            rustfs_io_metrics::record_get_object_first_metadata_response_latency(path, latency.as_secs_f64());
        }
        if let Some(latency) = summary.first_valid_response_latency {
            rustfs_io_metrics::record_get_object_first_valid_metadata_response_latency(path, latency.as_secs_f64());
        }
        if let Some(latency) = summary.slowest_response_latency {
            rustfs_io_metrics::record_get_object_slowest_metadata_response_latency(path, latency.as_secs_f64());
        }
        rustfs_io_metrics::record_get_object_metadata_fanout_shape(
            path,
            self.total_responses(),
            summary.valid_responses,
            summary.ignored_responses,
            summary.non_valid_responses,
        );
        for observation in &self.observations {
            rustfs_io_metrics::record_get_object_metadata_response(path, observation.outcome);
        }
    }

    pub(in crate::set_disk) fn record_quorum_candidate_latency(&self, path: &'static str, read_quorum: usize) {
        if !rustfs_io_metrics::get_stage_metrics_enabled() {
            return;
        }
        if let Some(latency) = self.quorum_candidate_latency(read_quorum) {
            rustfs_io_metrics::record_get_object_metadata_quorum_result(path, "reached");
            rustfs_io_metrics::record_get_object_quorum_reached_latency(path, latency.as_secs_f64());
        }
    }
}

#[cfg(test)]
pub(in crate::set_disk) async fn data_read_early_stop_inline_body_miss_reason(
    _bucket: &str,
    _object: &str,
    candidate: &FileInfo,
    parts_metadata: &[FileInfo],
    disks: &[Option<DiskStore>],
) -> Option<&'static str> {
    verify_inline_body_from_observations(
        _object,
        candidate,
        parts_metadata
            .iter()
            .enumerate()
            .map(|(index, metadata)| (index, Some(metadata))),
        disks,
    )
    .err()
}

fn verify_inline_body_from_observations<'a>(
    _object: &str,
    candidate: &FileInfo,
    observations: impl IntoIterator<Item = (usize, Option<&'a FileInfo>)>,
    disks: &[Option<DiskStore>],
) -> Result<bytes::Bytes, &'static str> {
    if let Some(reason) = data_read_early_stop_inline_candidate_miss_reason(candidate) {
        return Err(reason);
    }

    let data_shards = candidate.erasure.data_blocks;
    if data_shards == 0
        || candidate.erasure.block_size == 0
        || (candidate.erasure.parity_blocks > 0
            && candidate.uses_legacy_checksum
            && !reed_solomon_simd::ReedSolomonEncoder::supports(data_shards, candidate.erasure.parity_blocks))
    {
        return Err(GET_METADATA_EARLY_STOP_REASON_DATA_READ_INLINE_GEOMETRY);
    }
    let data_files = collect_inline_data_shard_fileinfos_from_observations(observations, candidate, data_shards, |index| {
        disks.get(index).is_some_and(Option::is_some)
    })?;

    try_decode_inline_data_shards(_object, candidate, &data_files, false)
        .ok_or(GET_METADATA_EARLY_STOP_REASON_DATA_READ_INLINE_BODY_VERIFY)
}

fn data_read_early_stop_inline_candidate_miss_reason(candidate: &FileInfo) -> Option<&'static str> {
    // `inline_data` excludes remote objects; this diagnostic reports them separately.
    if !rustfs_utils::http::contains_key_str(&candidate.metadata, rustfs_utils::http::SUFFIX_INLINE_DATA) {
        return Some(GET_METADATA_EARLY_STOP_REASON_DATA_READ_INLINE_NOT_INLINE);
    }
    if candidate.is_compressed()
        || candidate
            .metadata
            .keys()
            .any(|key| rustfs_utils::http::is_object_encryption_marker(key))
    {
        return Some(GET_METADATA_EARLY_STOP_REASON_DATA_READ_INLINE_TRANSFORMED);
    }
    if candidate.is_remote() {
        return Some(GET_METADATA_EARLY_STOP_REASON_DATA_READ_INLINE_REMOTE);
    }
    if candidate.deleted {
        return Some(GET_METADATA_EARLY_STOP_REASON_DATA_READ_INLINE_DELETED);
    }
    if candidate.size <= 0 {
        return Some(GET_METADATA_EARLY_STOP_REASON_DATA_READ_INLINE_SIZE);
    }
    if candidate.parts.len() != 1 {
        return Some(GET_METADATA_EARLY_STOP_REASON_DATA_READ_INLINE_PART_SHAPE);
    }
    if !candidate.has_valid_erasure_geometry() {
        return Some(GET_METADATA_EARLY_STOP_REASON_DATA_READ_INLINE_GEOMETRY);
    }

    let Ok(object_size) = usize::try_from(candidate.size) else {
        return Some(GET_METADATA_EARLY_STOP_REASON_DATA_READ_INLINE_SIZE);
    };
    if candidate.parts.first().is_none_or(|part| part.size != object_size) {
        return Some(GET_METADATA_EARLY_STOP_REASON_DATA_READ_INLINE_PART_SHAPE);
    }
    inline_body_buffering_miss_reason(candidate)
}

pub(in crate::set_disk) fn non_inline_data_read_candidate_is_safe(candidate: &FileInfo) -> bool {
    if candidate.inline_data()
        || candidate.is_compressed()
        || candidate.is_remote()
        || candidate
            .metadata
            .keys()
            .any(|key| rustfs_utils::http::is_object_encryption_marker(key))
        || candidate.parts.len() != 1
    {
        return false;
    }
    candidate.has_valid_erasure_geometry()
}

pub(in crate::set_disk) fn late_materialization_candidate_is_safe(
    bucket: &str,
    object: &str,
    candidate: &FileInfo,
    has_object_sink: bool,
) -> bool {
    non_inline_data_read_candidate_is_safe(candidate)
        && candidate.size > 512 * 1024
        && object_fits_single_block(candidate.size, candidate.erasure.block_size)
        && !codec_streaming_auto_candidate(bucket, object, candidate, has_object_sink)
}

pub(in crate::set_disk) fn non_inline_data_read_early_stop_allowed(
    read_data: bool,
    bucket: &str,
    object: &str,
    has_object_sink: bool,
) -> bool {
    read_data
        && is_get_metadata_non_inline_data_read_early_stop_enabled()
        && !codec_streaming_rollout_applies(bucket, object, has_object_sink)
}

const NON_INLINE_SINGLE_PENDING_HEDGE_DELAY: Duration = Duration::from_millis(100);
/// Delay before fanning out remaining spare disks when multiple initial disks
/// in bounded-fanout mode are simultaneously unresponsive (e.g., a SIGSTOP'd
/// node owning 4 drives in a 3x4 set).
const BOUNDED_FANOUT_MULTI_PENDING_HEDGE_DELAY: Duration = Duration::from_millis(100);
/// Post-quorum straggler grace once all disks have been queried and a valid,
/// conflict-free read quorum has already been observed. Prevents hung drives
/// from pinning GET latency to the full 5s drive metadata timeout.
pub(in crate::set_disk) const METADATA_POST_QUORUM_STRAGGLER_GRACE: Duration = Duration::from_millis(250);
/// Post-quorum straggler grace for non-healing full-wait metadata reads
/// once a verified, conflict-free write/read quorum has already replied.
const FULL_WAIT_POST_QUORUM_STRAGGLER_GRACE: Duration = Duration::from_millis(350);

fn data_read_inline_missing_shards_are_pending(
    candidate: &FileInfo,
    slots: &[MetadataDiskObservation],
    disks: &[Option<DiskStore>],
    is_scheduled: impl Fn(usize) -> bool,
) -> bool {
    let data_shards = candidate.erasure.data_blocks;
    if data_shards == 0
        || candidate.erasure.block_size == 0
        || !candidate.has_valid_erasure_geometry()
        || (candidate.erasure.parity_blocks > 0
            && candidate.uses_legacy_checksum
            && !reed_solomon_simd::ReedSolomonEncoder::supports(data_shards, candidate.erasure.parity_blocks))
    {
        return false;
    }
    let distribution = &candidate.erasure.distribution;
    let mut data_shards_seen_or_pending: smallvec::SmallVec<bool, MAX_ERASURE_SET_DRIVE_COUNT> =
        std::iter::repeat_n(false, data_shards).collect();
    let mut missing_pending_data_shards = 0usize;

    for slot in slots {
        let disk_index = slot.disk_index;
        let Some(&block_index) = distribution.get(disk_index) else {
            return false;
        };
        if block_index == 0 || block_index > data_shards {
            continue;
        }
        if !disks.get(disk_index).is_some_and(Option::is_some) {
            return false;
        }

        let data_slot = block_index - 1;
        if slot.file_info().is_none_or(|metadata| metadata.name.is_empty()) {
            if slot.result.is_none() && is_scheduled(disk_index) {
                data_shards_seen_or_pending[data_slot] = true;
                missing_pending_data_shards = missing_pending_data_shards.saturating_add(1);
                continue;
            }
            return false;
        }
        let Some(file_info) = slot.file_info() else { return false };
        if file_info.erasure.index != block_index
            || !file_info.has_valid_erasure_geometry()
            || !metadata_early_stop_candidate_matches(file_info, candidate)
            || file_info.data.as_ref().is_none_or(|data| data.is_empty())
        {
            return false;
        }
        data_shards_seen_or_pending[data_slot] = true;
    }

    missing_pending_data_shards > 0 && data_shards_seen_or_pending.into_iter().all(|seen_or_pending| seen_or_pending)
}

pub(in crate::set_disk) fn classify_metadata_response_error(err: &DiskError) -> &'static str {
    match err {
        DiskError::FileNotFound | DiskError::VolumeNotFound => GET_METADATA_RESPONSE_NOT_FOUND,
        DiskError::FileVersionNotFound => GET_METADATA_RESPONSE_VERSION_NOT_FOUND,
        DiskError::DiskNotFound => GET_METADATA_RESPONSE_DISK_NOT_FOUND,
        DiskError::FileCorrupt | DiskError::CorruptedFormat | DiskError::CorruptedBackend | DiskError::OutdatedXLMeta => {
            GET_METADATA_RESPONSE_CORRUPT
        }
        DiskError::Timeout => GET_METADATA_RESPONSE_TIMEOUT,
        DiskError::FaultyDisk | DiskError::FaultyRemoteDisk => GET_METADATA_RESPONSE_IGNORED,
        _ => GET_METADATA_RESPONSE_ERROR,
    }
}

pub(in crate::set_disk) fn should_allow_metadata_early_stop(
    read_data: bool,
    version_id: &str,
    healing: bool,
    incl_free_versions: bool,
) -> bool {
    if read_data && !is_get_metadata_data_read_early_stop_enabled() {
        return false;
    }

    (is_get_metadata_early_stop_enabled() && version_id.is_empty() && !healing && !incl_free_versions)
        || (is_version_early_stop_enabled() && !version_id.is_empty() && !healing && !incl_free_versions)
}

/// Final gate for the metadata early-stop fast path.
///
/// `caller_allows_early_stop=false` unconditionally forces the full quorum
/// fanout so read-before-write callers (object tagging) get the complete
/// online-disk set as their write target; the early-stop subset would only
/// carry read quorum and fail write quorum (backlog#872 regression).
pub(in crate::set_disk) fn metadata_early_stop_permitted(
    caller_allows_early_stop: bool,
    observe: bool,
    read_data: bool,
    version_id: &str,
    healing: bool,
    incl_free_versions: bool,
) -> bool {
    caller_allows_early_stop && observe && should_allow_metadata_early_stop(read_data, version_id, healing, incl_free_versions)
}

impl SetDisks {
    #[allow(clippy::too_many_arguments)]
    #[tracing::instrument(level = "debug", skip(disks))]
    pub(in crate::set_disk) async fn read_metadata(
        disks: &[Option<DiskStore>],
        org_bucket: &str,
        bucket: &str,
        object: &str,
        version_id: &str,
        read_data: bool,
        healing: bool,
        incl_free_versions: bool,
    ) -> disk::error::Result<MetadataReadResult> {
        Self::read_metadata_inner(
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
        .await
    }

    // A clean miss needs every drive. Poll all probes together without allocating
    // a task, quorum accumulator or a FileInfo result slot for each missing shard.
    pub(in crate::set_disk) async fn probe_all_drives_missing(
        disks: &[Option<DiskStore>],
        bucket: &str,
        object: &str,
        incl_free_versions: bool,
    ) -> Option<MetadataFanoutDiagnostics> {
        let start = Instant::now();
        let opts = ReadOptions {
            incl_free_versions,
            read_data: false,
            healing: false,
        };
        let slowtail = get_metadata_slowtail_fault_request(bucket, object, false);
        let slowtail = slowtail.as_ref();
        let probes = disks.iter().enumerate().map(|(index, disk)| async move {
            let disk = disk.as_ref()?;
            let started = Instant::now();
            Self::record_read_version_call(object, index);
            #[cfg(test)]
            Self::read_version_fanout_barrier(object, index).await;
            if let Some(delay) = slowtail.and_then(|fault| fault.delay_for_disk(index)) {
                Self::record_metadata_slowtail_fault(object, index);
                tokio::time::sleep(delay).await;
            }
            let result =
                read_version_via_coalescer(disk.clone(), "", bucket, object, "", &opts, MetadataBatching::DeleteProbe).await;
            matches!(result, Err(DiskError::FileNotFound))
                .then(|| MetadataFanoutObservation::from_error(&DiskError::FileNotFound, started.elapsed()))
        });
        let observations = join_all(probes).await;
        rustfs_io_metrics::record_get_object_metadata_fanout_lifecycle(
            metadata_metrics_path(bucket),
            disks.len(),
            disks.len(),
            0,
        );
        Some(MetadataFanoutDiagnostics::new(
            start.elapsed(),
            observations.into_iter().collect::<Option<_>>()?,
        ))
    }

    #[allow(clippy::too_many_arguments)]
    pub(in crate::set_disk) async fn read_metadata_observed(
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
    ) -> disk::error::Result<MetadataReadResult> {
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
    }

    /// The metadata fan-out behind an object lookup (`get_object_fileinfo*`).
    ///
    /// Ordinary lookups may return a decided absence immediately. A versioned
    /// PUT instead dispatches every drive and gives outstanding reads the same
    /// grace as a matching head before validating the final observations.
    #[allow(clippy::too_many_arguments)]
    pub(in crate::set_disk) async fn read_metadata_for_object_lookup(
        disks: &[Option<DiskStore>],
        bucket: &str,
        object: &str,
        version_id: &str,
        read_data: bool,
        incl_free_versions: bool,
        caller_allows_early_stop: bool,
        has_object_sink: bool,
        default_parity_count: usize,
        batching: MetadataBatching,
        absence_policy: AbsencePolicy<'_>,
    ) -> disk::error::Result<MetadataReadResult> {
        Self::read_metadata_inner(
            disks,
            "",
            bucket,
            object,
            version_id,
            read_data,
            false,
            incl_free_versions,
            true,
            caller_allows_early_stop,
            has_object_sink,
            default_parity_count,
            batching,
            absence_policy,
        )
        .await
    }

    /// Full-wait metadata refresh used after a quorum-selected partial layout
    /// failed data-read quorum and must recover through omitted slower disks.
    #[allow(clippy::too_many_arguments)]
    pub(in crate::set_disk) async fn read_metadata_for_late_refresh(
        disks: &[Option<DiskStore>],
        org_bucket: &str,
        bucket: &str,
        object: &str,
        version_id: &str,
        read_data: bool,
        healing: bool,
        incl_free_versions: bool,
    ) -> disk::error::Result<MetadataReadResult> {
        Self::read_metadata_full_wait(
            disks,
            org_bucket,
            bucket,
            object,
            version_id,
            read_data,
            healing,
            incl_free_versions,
            true,
            MetadataBatching::Disabled,
            false,
            0,
            AbsencePolicy::Wait,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub(in crate::set_disk) async fn read_metadata_inner(
        disks: &[Option<DiskStore>],
        org_bucket: &str,
        bucket: &str,
        object: &str,
        version_id: &str,
        read_data: bool,
        healing: bool,
        incl_free_versions: bool,
        observe: bool,
        // When false, the caller opts out of the early-stop fast path even for
        // otherwise-eligible reads. Read-before-write callers (e.g. object
        // tagging) must set this so the returned online-disk set reflects the
        // full quorum fanout rather than the early-stop subset — writing to the
        // subset would fail write quorum (backlog#872 regression).
        caller_allows_early_stop: bool,
        // A caller-provided GET sink keeps the request on the legacy producer,
        // so metadata early-stop must not exclude it as codec streaming.
        has_object_sink: bool,
        default_parity_count: usize,
        batching: MetadataBatching,
        absence_policy: AbsencePolicy<'_>,
    ) -> disk::error::Result<MetadataReadResult> {
        let early_stop_enabled =
            caller_allows_early_stop && observe && (is_get_metadata_early_stop_enabled() || is_version_early_stop_enabled());
        let allow_early_stop =
            metadata_early_stop_permitted(caller_allows_early_stop, observe, read_data, version_id, healing, incl_free_versions);
        if allow_early_stop {
            return Self::read_metadata_early_stop(
                disks,
                org_bucket,
                bucket,
                object,
                version_id,
                read_data,
                healing,
                incl_free_versions,
                non_inline_data_read_early_stop_allowed(read_data, bucket, object, has_object_sink),
                has_object_sink,
                default_parity_count,
                batching,
                matches!(absence_policy, AbsencePolicy::ReturnWhenDecided),
            )
            .await;
        }
        if early_stop_enabled {
            let metrics_path = metadata_metrics_path(bucket);
            rustfs_io_metrics::record_get_object_metadata_early_stop_miss(
                metrics_path,
                GET_METADATA_EARLY_STOP_REASON_UNSAFE_REQUEST,
            );
            rustfs_io_metrics::record_get_object_metadata_early_stop_saved_responses(metrics_path, 0);
        }

        Self::read_metadata_full_wait(
            disks,
            org_bucket,
            bucket,
            object,
            version_id,
            read_data,
            healing,
            incl_free_versions,
            observe,
            batching,
            true,
            default_parity_count,
            absence_policy,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn read_metadata_full_wait(
        disks: &[Option<DiskStore>],
        org_bucket: &str,
        bucket: &str,
        object: &str,
        version_id: &str,
        read_data: bool,
        healing: bool,
        incl_free_versions: bool,
        observe: bool,
        batching: MetadataBatching,
        allow_straggler_cutoff: bool,
        default_parity_count: usize,
        absence_policy: AbsencePolicy<'_>,
    ) -> disk::error::Result<MetadataReadResult> {
        let timing_enabled = observe && rustfs_io_metrics::get_stage_metrics_enabled();
        let fanout_start = timing_enabled.then(Instant::now);
        let mut slots = MetadataReadResult::pending(disks.len());
        let mut observations = observe.then(|| Vec::with_capacity(disks.len()));
        let scheduled_count = disks.len();
        let opts = ReadOptions {
            incl_free_versions,
            read_data,
            healing,
        };
        let target = Arc::new(MetadataReadTarget::new(org_bucket, bucket, object, version_id));
        let slowtail_fault = get_metadata_slowtail_fault_request(bucket, object, read_data);
        #[cfg(feature = "diagnostic-read-version-caller")]
        let diagnostic_context = crate::cluster::rpc::runtime_sources::ReadVersionDiagnosticContext::capture_entry(
            rustfs_io_metrics::internode_metrics::ReadVersionEntrySource::MetadataRead,
        );
        let futures = disks.iter().enumerate().filter_map(|(disk_index, disk)| {
            let Some(disk) = disk.clone() else {
                let error = DiskError::DiskNotFound;
                if let Some(observations) = &mut observations {
                    observations.push(MetadataFanoutObservation::from_error(&error, Duration::ZERO));
                }
                slots[disk_index].result = Some(Err(error));
                return None;
            };
            let task_opts = opts;
            let target = Arc::clone(&target);
            let slowtail_fault = slowtail_fault.clone();
            #[cfg(feature = "diagnostic-read-version-caller")]
            #[allow(clippy::redundant_locals)]
            let diagnostic_context = diagnostic_context;
            let read = crate::cluster::rpc::with_captured_request_id(async move {
                let read = async move {
                    let (original_bucket, bucket, object, version_id) = target.parts();
                    let response_start = timing_enabled.then(Instant::now);
                    Self::record_read_version_call(object, disk_index);
                    #[cfg(test)]
                    Self::read_version_fanout_barrier(object, disk_index).await;
                    if let Some(delay) = slowtail_fault.as_ref().and_then(|fault| fault.delay_for_disk(disk_index)) {
                        Self::record_metadata_slowtail_fault(object, disk_index);
                        tokio::time::sleep(delay).await;
                    }
                    let result =
                        read_version_via_coalescer(disk, original_bucket, bucket, object, version_id, &task_opts, batching).await;
                    let elapsed = response_start.map_or(Duration::ZERO, |start| start.elapsed());
                    (result, elapsed)
                };
                #[cfg(feature = "diagnostic-read-version-caller")]
                return crate::cluster::rpc::runtime_sources::with_read_version_diagnostic_context(
                    diagnostic_context,
                    rustfs_io_metrics::internode_metrics::ReadVersionContextBoundary::FullWait,
                    read,
                )
                .await;
                #[cfg(not(feature = "diagnostic-read-version-caller"))]
                read.await
            });
            // Poll bulk source reads in the existing fan-out. Keep the same
            // straggler grace, cancellation and per-drive panic isolation.
            use futures::FutureExt as _;
            let task = if batching == MetadataBatching::DeleteSource {
                // Erase the nested RPC future before downstream streams check Send.
                let pending = std::panic::AssertUnwindSafe(read).catch_unwind().boxed();
                async move { pending.await.map_err(|_| ()) }.left_future()
            } else {
                AbortOnDropJoinHandle(tokio::spawn(read))
                    .map(|result| result.map_err(|_| ()))
                    .right_future()
            };
            Some((disk_index, task))
        });
        let futures = futures.map(|(index, task)| async move { (index, task.await) });

        // Non-healing metadata reads (e.g. bucket metadata / incarnation checks
        // during PUT) should not stall for the full 5s drive timeout on a hung
        // local or remote drive once a clean, conflict-free quorum has already
        // replied. Late-refresh recovery explicitly opts out so omitted slower
        // disks can still be discovered after a partial layout fails data quorum.
        let bound_stragglers = !healing && !incl_free_versions && allow_straggler_cutoff;
        let mut absence_decided = false;
        if bound_stragglers {
            use futures::stream::{FuturesUnordered, StreamExt};

            let fanout_host_progress: smallvec::SmallVec<u64, MAX_ERASURE_SET_DRIVE_COUNT> = disks
                .iter()
                .map(|disk| match disk.as_deref() {
                    Some(Disk::Remote(remote)) => remote.host_completed_ops(),
                    _ => 0,
                })
                .collect();

            let mut pending: FuturesUnordered<_> = futures.collect();
            let mut valid_candidate_index: Option<usize> = None;
            let mut matching_votes = 0usize;
            let mut conflicting = false;
            let mut required_quorum: Option<usize> = None;
            let mut absence = MetadataAbsenceTally::default();
            let grace_sleep = None;
            tokio::pin!(grace_sleep);

            loop {
                let next = if let Some(sleep) = grace_sleep.as_mut().as_pin_mut() {
                    tokio::select! {
                        biased;
                        item = pending.next() => item,
                        _ = sleep => None,
                    }
                } else {
                    pending.next().await
                };
                let Some((index, join_result)) = next else {
                    break;
                };
                match join_result {
                    Ok((res, elapsed)) => match res {
                        Ok(file_info) => {
                            // Votes only determine whether to arm the grace timer.
                            let can_vote = grace_sleep.is_none() && !conflicting;
                            let valid = if let Some(observations) = &mut observations {
                                let observation = MetadataFanoutObservation::from_file_info(&file_info, elapsed);
                                let valid = observation.valid;
                                observations.push(observation);
                                valid
                            } else {
                                can_vote && file_info_is_valid_for_metadata(&file_info)
                            };
                            if can_vote && valid {
                                if let Some(candidate) = valid_candidate_index.and_then(|slot| slots[slot].file_info()) {
                                    if metadata_early_stop_candidate_matches(candidate, &file_info) {
                                        matching_votes = matching_votes.saturating_add(1);
                                    } else {
                                        conflicting = true;
                                    }
                                } else {
                                    let data_blocks = file_info.erasure.data_blocks;
                                    let parity_blocks = file_info.erasure.parity_blocks;
                                    if data_blocks > 0 && data_blocks + parity_blocks == disks.len() {
                                        required_quorum = Some(if data_blocks == parity_blocks {
                                            data_blocks.saturating_add(1)
                                        } else {
                                            data_blocks
                                        });
                                    }
                                    valid_candidate_index = Some(index);
                                    matching_votes = 1;
                                }
                            }
                            slots[index].result = Some(Ok(file_info));
                        }
                        Err(e) => {
                            if let Some(observations) = &mut observations {
                                observations.push(MetadataFanoutObservation::from_error(&e, elapsed));
                            }
                            absence.observe(&e);
                            slots[index].result = Some(Err(e));
                        }
                    },
                    Err(_join_err) => {
                        if let Some(observations) = &mut observations {
                            observations.push(MetadataFanoutObservation::from_error(&DiskError::Unexpected, Duration::ZERO));
                        }
                        slots[index].result = Some(Err(DiskError::Unexpected));
                    }
                }
                if matches!(absence_policy, AbsencePolicy::ReturnWhenDecided)
                    && !pending.is_empty()
                    && absence.is_decided(disks.len(), default_parity_count, !version_id.is_empty())
                {
                    // The slower drives cannot change the not-found answer.
                    // Their slots stay unanswered: legacy readers see them as
                    // unavailable (Timeout), but they are not recorded as
                    // stalled stragglers below.
                    absence_decided = true;
                    break;
                }
                if grace_sleep.is_none()
                    && !pending.is_empty()
                    && ((!conflicting && required_quorum.is_some_and(|quorum| matching_votes >= quorum))
                        || (absence.is_decided(disks.len(), default_parity_count, false)
                            && absence_policy.can_commit_absence(&slots, disks, default_parity_count)))
                {
                    grace_sleep.set(Some(tokio::time::sleep(FULL_WAIT_POST_QUORUM_STRAGGLER_GRACE)));
                }
            }
            // Dropping remaining `AbortOnDropJoinHandle`s aborts hung tasks.
            drop(pending);
            for slot in &mut slots {
                // An absence cutoff cancels the tail without a grace window,
                // so a drive still running then is not a stalled straggler.
                if slot.result.is_none()
                    && !absence_decided
                    && let Some(Some(disk)) = disks.get(slot.disk_index)
                    && let Disk::Remote(remote) = disk.as_ref()
                {
                    remote.record_straggler_timeout_if_stalled(fanout_host_progress[slot.disk_index]);
                }
            }
        } else {
            // Wait for all futures to complete
            let results = join_all(futures).await;

            for (index, join_result) in results {
                match join_result {
                    Ok((res, elapsed)) => match res {
                        Ok(file_info) => {
                            if let Some(observations) = &mut observations {
                                observations.push(MetadataFanoutObservation::from_file_info(&file_info, elapsed));
                            }
                            slots[index].result = Some(Ok(file_info));
                        }
                        Err(e) => {
                            if let Some(observations) = &mut observations {
                                observations.push(MetadataFanoutObservation::from_error(&e, elapsed));
                            }
                            slots[index].result = Some(Err(e));
                        }
                    },
                    Err(_join_err) => {
                        // A spawned task panicked — treat as unexpected disk error
                        if let Some(observations) = &mut observations {
                            observations.push(MetadataFanoutObservation::from_error(&DiskError::Unexpected, Duration::ZERO));
                        }
                        slots[index].result = Some(Err(DiskError::Unexpected));
                    }
                }
            }
        }
        let diagnostics = observations.map_or_else(MetadataFanoutDiagnostics::default, |observations| {
            MetadataFanoutDiagnostics::new(fanout_start.map_or(Duration::ZERO, |start| start.elapsed()), observations)
        });
        let cancelled = slots.iter().filter(|slot| slot.result.is_none()).count();
        if observe {
            if absence_decided {
                // Count the cutoff like the early-stop fan-out's, so unlocked
                // pool lookups show up beside locked reads.
                let metrics_path = metadata_metrics_path(bucket);
                rustfs_io_metrics::record_get_object_metadata_early_stop_hit(
                    metrics_path,
                    GET_METADATA_EARLY_STOP_REASON_NOT_FOUND,
                );
                rustfs_io_metrics::record_get_object_metadata_early_stop_saved_responses(metrics_path, cancelled);
            }
            rustfs_io_metrics::record_get_object_metadata_fanout_lifecycle(
                metadata_metrics_path(bucket),
                scheduled_count,
                scheduled_count.saturating_sub(cancelled),
                cancelled,
            );
        }
        Ok(MetadataReadResult {
            quorum_grace_elapsed: cancelled != 0,
            slots,
            diagnostics,
            condition_stopped: false,
            verified_inline_body: None,
        })
    }

    #[allow(clippy::too_many_arguments)]
    async fn read_metadata_early_stop(
        disks: &[Option<DiskStore>],
        org_bucket: &str,
        bucket: &str,
        object: &str,
        version_id: &str,
        read_data: bool,
        healing: bool,
        incl_free_versions: bool,
        allow_non_inline_data_read_early_stop: bool,
        has_object_sink: bool,
        default_parity_count: usize,
        batching: MetadataBatching,
        allow_absence_cutoff: bool,
    ) -> disk::error::Result<MetadataReadResult> {
        let stage_metrics_enabled = rustfs_io_metrics::get_stage_metrics_enabled();
        let fanout_start = stage_metrics_enabled.then(Instant::now);
        let mut slots = MetadataReadResult::pending(disks.len());
        let mut tasks = smallvec::SmallVec::<_, MAX_ERASURE_SET_DRIVE_COUNT>::with_capacity(disks.len());
        tasks.resize(disks.len(), None);
        let mut observations = Vec::with_capacity(disks.len());
        let mut accumulator =
            MetadataQuorumAccumulator::new(disks.len(), default_parity_count, true).with_requested_version_id(version_id);
        let mut absence = MetadataAbsenceTally::default();
        let opts = ReadOptions {
            incl_free_versions,
            read_data,
            healing,
        };
        let target = Arc::new(MetadataReadTarget::new(org_bucket, bucket, object, version_id));
        let metrics_path = metadata_metrics_path(bucket);
        let mut join_set = JoinSet::new();
        let bounded_fanout = is_get_metadata_early_stop_bounded_fanout_enabled();
        let fanout_order = if bounded_fanout {
            bounded_metadata_fanout_order(bucket, object, disks.len(), default_parity_count)
        } else {
            smallvec::SmallVec::new()
        };
        let mut next_fanout_index = 0usize;
        let mut scheduled_count = 0usize;
        let mut force_full_wait = false;
        let read_condition_active = read_data && crate::object_api::get_object_read_condition_is_active();
        let mut final_miss_reason_override = None;
        let mut non_inline_candidate_eligible = None;
        let mut single_pending_hedge_deadline = None;
        let mut multi_pending_hedge_deadline: Option<tokio::time::Instant> = None;
        let mut post_quorum_straggler_deadline: Option<tokio::time::Instant> = None;
        let slowtail_fault = get_metadata_slowtail_fault_request(bucket, object, read_data);
        #[cfg(feature = "diagnostic-read-version-caller")]
        let diagnostic_context = crate::cluster::rpc::runtime_sources::ReadVersionDiagnosticContext::capture_entry(
            rustfs_io_metrics::internode_metrics::ReadVersionEntrySource::MetadataRead,
        );
        let spawn_read_version = |join_set: &mut JoinSet<(usize, disk::error::Result<FileInfo>, Duration)>,
                                  tasks: &mut [Option<(tokio::task::Id, u64)>],
                                  index: usize,
                                  disk: Option<DiskStore>| {
            let host_completed_before = match disk.as_deref() {
                Some(Disk::Remote(remote)) => remote.host_completed_ops(),
                _ => 0,
            };
            let task_opts = opts;
            let target = Arc::clone(&target);
            let slowtail_fault = slowtail_fault.clone();
            #[cfg(feature = "diagnostic-read-version-caller")]
            #[allow(clippy::redundant_locals)]
            let diagnostic_context = diagnostic_context;
            let task = join_set.spawn(crate::cluster::rpc::with_captured_request_id(async move {
                let read = async move {
                    let (original_bucket, bucket, object, version_id) = target.parts();
                    let response_start = stage_metrics_enabled.then(Instant::now);
                    let result = if let Some(disk) = disk {
                        #[cfg(test)]
                        let _fanout_task_guard = rename_fanout_barrier::task_guard(object);
                        Self::record_read_version_call(object, index);
                        #[cfg(test)]
                        Self::read_version_fanout_barrier(object, index).await;
                        if let Some(delay) = slowtail_fault.as_ref().and_then(|fault| fault.delay_for_disk(index)) {
                            Self::record_metadata_slowtail_fault(object, index);
                            #[cfg(test)]
                            rename_fanout_barrier::checkpoint(
                                object,
                                index,
                                rename_fanout_barrier::PHASE_METADATA_SLOWTAIL_FAULT,
                            )
                            .await;
                            tokio::time::sleep(delay).await;
                        }
                        read_version_via_coalescer(disk, original_bucket, bucket, object, version_id, &task_opts, batching).await
                    } else {
                        Err(DiskError::DiskNotFound)
                    };
                    (index, result, response_start.map_or(Duration::ZERO, |s| s.elapsed()))
                };
                #[cfg(feature = "diagnostic-read-version-caller")]
                return crate::cluster::rpc::runtime_sources::with_read_version_diagnostic_context(
                    diagnostic_context,
                    rustfs_io_metrics::internode_metrics::ReadVersionContextBoundary::EarlyStop,
                    read,
                )
                .await;
                #[cfg(not(feature = "diagnostic-read-version-caller"))]
                read.await
            }));
            tasks[index] = Some((task.id(), host_completed_before));
        };

        if bounded_fanout {
            let initial_target = accumulator.default_write_quorum().min(disks.len());
            while next_fanout_index < initial_target {
                let disk_index = fanout_order[next_fanout_index];
                if let Some(disk) = disks.get(disk_index).cloned() {
                    spawn_read_version(&mut join_set, &mut tasks, disk_index, disk);
                    scheduled_count = scheduled_count.saturating_add(1);
                }
                next_fanout_index = next_fanout_index.saturating_add(1);
            }
        } else {
            for (index, disk) in disks.iter().cloned().enumerate() {
                spawn_read_version(&mut join_set, &mut tasks, index, disk);
                scheduled_count = scheduled_count.saturating_add(1);
            }
        }

        if bounded_fanout && next_fanout_index < disks.len() && join_set.len() > 1 {
            multi_pending_hedge_deadline = Some(tokio::time::Instant::now() + BOUNDED_FANOUT_MULTI_PENDING_HEDGE_DELAY);
        }

        #[derive(Clone, Copy)]
        enum MetadataWaitTimer {
            SinglePendingHedge,
            MultiPendingHedge,
            PostQuorumStragglerGrace,
        }

        let mut wait_sleep = std::pin::pin!(None::<tokio::time::Sleep>);
        loop {
            let mut defer_pending_inline_data_shard = false;
            let active_timer = [
                single_pending_hedge_deadline.map(|d| (d, MetadataWaitTimer::SinglePendingHedge)),
                multi_pending_hedge_deadline.map(|d| (d, MetadataWaitTimer::MultiPendingHedge)),
                post_quorum_straggler_deadline.map(|d| (d, MetadataWaitTimer::PostQuorumStragglerGrace)),
            ]
            .into_iter()
            .flatten()
            .min_by_key(|(deadline, _)| *deadline);

            let result = if let Some((deadline, timer_kind)) = active_timer {
                if let Some(mut sleep) = wait_sleep.as_mut().as_pin_mut() {
                    if sleep.deadline() != deadline {
                        sleep.as_mut().reset(deadline);
                    }
                } else {
                    wait_sleep.set(Some(tokio::time::sleep_until(deadline)));
                }
                let sleep = wait_sleep
                    .as_mut()
                    .as_pin_mut()
                    .expect("active metadata deadline has a timer");
                tokio::select! {
                    result = join_set.join_next_with_id() => result,
                    _ = async {
                        sleep.await;
                        #[cfg(test)]
                        if matches!(
                            timer_kind,
                            MetadataWaitTimer::SinglePendingHedge | MetadataWaitTimer::MultiPendingHedge
                        ) {
                            rename_fanout_barrier::checkpoint(
                                object,
                                0,
                                rename_fanout_barrier::PHASE_NON_INLINE_HEDGE_TIMER,
                            )
                            .await;
                        }
                    } => {
                        match timer_kind {
                            MetadataWaitTimer::SinglePendingHedge => {
                                single_pending_hedge_deadline = None;
                                if bounded_fanout
                                    && !force_full_wait
                                    && join_set.len() == 1
                                    && non_inline_candidate_eligible == Some(true)
                                    && !accumulator.candidate_has_read_reserve()
                                    && next_fanout_index < disks.len()
                                {
                                    while next_fanout_index < disks.len() {
                                        let disk_index = fanout_order[next_fanout_index];
                                        next_fanout_index = next_fanout_index.saturating_add(1);
                                        if let Some(disk) = disks.get(disk_index).cloned() {
                                            spawn_read_version(&mut join_set, &mut tasks, disk_index, disk);
                                            scheduled_count = scheduled_count.saturating_add(1);
                                            break;
                                        }
                                    }
                                }
                            }
                            MetadataWaitTimer::MultiPendingHedge => {
                                multi_pending_hedge_deadline = None;
                                // Multiple initial disks are still unanswered after 100ms
                                // (e.g., a SIGSTOP'd node holding 4 drives in a 3x4 set).
                                // Fan out all remaining spare drives immediately so healthy
                                // parity/data nodes can establish read quorum without paying
                                // the full 5s drive metadata timeout.
                                if bounded_fanout && next_fanout_index < disks.len() && join_set.len() > 1 {
                                    while next_fanout_index < disks.len() {
                                        let disk_index = fanout_order[next_fanout_index];
                                        next_fanout_index = next_fanout_index.saturating_add(1);
                                        if let Some(disk) = disks.get(disk_index).cloned() {
                                            spawn_read_version(&mut join_set, &mut tasks, disk_index, disk);
                                            scheduled_count = scheduled_count.saturating_add(1);
                                        }
                                    }
                                }
                            }
                            MetadataWaitTimer::PostQuorumStragglerGrace => {
                                // All disks have been dispatched and a verified, conflict-free
                                // read quorum is already in hand. Abort the hung tail tasks and
                                // return immediately so EC reconstruction can proceed in <500ms.
                                join_set.abort_all();
                                let mut cancelled_count = 0usize;
                                while let Some(join_result) = join_set.join_next_with_id().await {
                                    if matches!(join_result, Err(join_error) if join_error.is_cancelled()) {
                                        cancelled_count = cancelled_count.saturating_add(1);
                                    }
                                }
                                let elapsed = fanout_start.map_or(Duration::ZERO, |s| s.elapsed());
                                for slot in &mut slots {
                                    if slot.result.is_none()
                                        && let Some((_, host_completed_before)) = tasks[slot.disk_index]
                                        && let Some(Some(disk)) = disks.get(slot.disk_index)
                                        && let Disk::Remote(remote) = disk.as_ref()
                                    {
                                        remote.record_straggler_timeout_if_stalled(host_completed_before);
                                    }
                                }
                                rustfs_io_metrics::record_get_object_metadata_early_stop_hit(
                                    metrics_path,
                                    crate::diagnostics::get::GET_METADATA_EARLY_STOP_REASON_VALID_QUORUM,
                                );
                                rustfs_io_metrics::record_get_object_metadata_early_stop_saved_responses(
                                    metrics_path,
                                    cancelled_count,
                                );
                                rustfs_io_metrics::record_get_object_metadata_fanout_lifecycle(
                                    metrics_path,
                                    scheduled_count,
                                    scheduled_count.saturating_sub(cancelled_count),
                                    cancelled_count,
                                );
                                let diagnostics = MetadataFanoutDiagnostics::new(elapsed, observations);
                                return Ok(MetadataReadResult {
                                    quorum_grace_elapsed: true,
                                    slots,
                                    diagnostics,
                                    condition_stopped: false,
                                    verified_inline_body: None,
                                });
                            }
                        }
                        continue;
                    }
                }
            } else {
                wait_sleep.set(None);
                join_set.join_next_with_id().await
            };
            let Some(result) = result else { break };
            match result {
                Ok((_task_id, (index, res, elapsed))) => match res {
                    Ok(file_info) => {
                        let valid = accumulator.observe_file_info_at(index, &file_info);
                        observations.push(MetadataFanoutObservation::from_validity(valid, elapsed));
                        let inline_candidate_miss_reason = if bounded_fanout && read_data && !force_full_wait {
                            data_read_early_stop_inline_candidate_miss_reason(&file_info)
                        } else {
                            None
                        };
                        slots[index].result = Some(Ok(file_info));
                        if allow_non_inline_data_read_early_stop && non_inline_candidate_eligible.is_none() {
                            non_inline_candidate_eligible = accumulator.candidate.as_ref().map(|candidate| {
                                non_inline_data_read_candidate_is_safe(candidate)
                                    && !codec_streaming_auto_candidate(bucket, object, candidate, has_object_sink)
                            });
                        }
                        if bounded_fanout
                            && read_data
                            && !force_full_wait
                            && let Some(reason) = inline_candidate_miss_reason
                            && !(non_inline_candidate_eligible == Some(true)
                                && reason == GET_METADATA_EARLY_STOP_REASON_DATA_READ_INLINE_NOT_INLINE)
                        {
                            force_full_wait = true;
                            final_miss_reason_override.get_or_insert(reason);
                        }
                    }
                    Err(err) => {
                        observations.push(MetadataFanoutObservation::from_error(&err, elapsed));
                        absence.observe(&err);
                        slots[index].result = Some(Err(err));
                        accumulator.observe(&slots[index]);
                    }
                },
                Err(join_error) => {
                    let err = DiskError::Unexpected;
                    observations.push(MetadataFanoutObservation::from_error(
                        &err,
                        fanout_start.map_or(Duration::ZERO, |s| s.elapsed()),
                    ));
                    if let Some(index) = tasks
                        .iter()
                        .position(|task| task.is_some_and(|(id, _)| id == join_error.id()))
                    {
                        slots[index].result = Some(Err(err));
                        accumulator.observe(&slots[index]);
                    }
                }
            }

            // Unanswered drives, dispatched or not, cannot change a decided
            // not-found answer; stop instead of waiting out the straggler grace.
            let unanswered = disks.len().saturating_sub(observations.len());
            if allow_absence_cutoff
                && unanswered > 0
                && absence.is_decided(disks.len(), default_parity_count, !version_id.is_empty())
            {
                join_set.abort_all();
                rustfs_io_metrics::record_get_object_metadata_early_stop_hit(
                    metrics_path,
                    GET_METADATA_EARLY_STOP_REASON_NOT_FOUND,
                );
                rustfs_io_metrics::record_get_object_metadata_early_stop_saved_responses(metrics_path, unanswered);
                let mut cancelled_count = 0usize;
                while let Some(join_result) = join_set.join_next_with_id().await {
                    if matches!(join_result, Err(join_error) if join_error.is_cancelled()) {
                        cancelled_count = cancelled_count.saturating_add(1);
                    }
                }
                rustfs_io_metrics::record_get_object_metadata_fanout_lifecycle(
                    metrics_path,
                    scheduled_count,
                    scheduled_count.saturating_sub(cancelled_count),
                    cancelled_count,
                );
                let diagnostics =
                    MetadataFanoutDiagnostics::new(fanout_start.map_or(Duration::ZERO, |s| s.elapsed()), observations);
                return Ok(MetadataReadResult {
                    // Unanswered drives stay unavailable to legacy readers, as
                    // after a valid-quorum grace.
                    quorum_grace_elapsed: true,
                    slots,
                    diagnostics,
                    condition_stopped: false,
                    verified_inline_body: None,
                });
            }

            if (!force_full_wait || read_condition_active)
                && let Some(decision) = accumulator
                    .early_stop_decision()
                    .or_else(|| accumulator.version_early_stop_decision())
            {
                let condition_stopped = read_condition_active
                    && decision.reason == crate::diagnostics::get::GET_METADATA_EARLY_STOP_REASON_VALID_QUORUM
                    && accumulator.candidate.as_ref().is_some_and(|candidate| {
                        !candidate.deleted
                            && crate::object_api::get_object_read_condition_is_terminal(
                                crate::object_api::GetObjectReadMetadata::from_file_info(bucket, object, candidate),
                            )
                    });
                let mut verified_inline_body = None;
                let should_return_early = if condition_stopped {
                    true
                } else if force_full_wait {
                    false
                } else if read_data {
                    match accumulator.candidate.as_ref() {
                        Some(_candidate) if non_inline_candidate_eligible == Some(true) => {
                            accumulator.candidate_has_read_reserve()
                        }
                        Some(candidate) => match verify_inline_body_from_observations(
                            object,
                            candidate,
                            slots.iter().map(|slot| (slot.disk_index, slot.file_info())),
                            disks,
                        ) {
                            Ok(body) => {
                                verified_inline_body = Some(body);
                                true
                            }
                            Err(reason) => {
                                final_miss_reason_override = Some(reason);
                                if bounded_fanout
                                    && reason == GET_METADATA_EARLY_STOP_REASON_DATA_READ_INLINE_MISSING_SHARD
                                    && data_read_inline_missing_shards_are_pending(candidate, &slots, disks, |index| {
                                        tasks.get(index).is_some_and(Option::is_some)
                                    })
                                {
                                    defer_pending_inline_data_shard = true;
                                } else {
                                    force_full_wait = true;
                                }
                                false
                            }
                        },
                        None => {
                            force_full_wait = true;
                            final_miss_reason_override = Some(GET_METADATA_EARLY_STOP_REASON_INSUFFICIENT_QUORUM);
                            false
                        }
                    }
                } else {
                    true
                };

                if should_return_early {
                    let saved_responses = if bounded_fanout {
                        disks.len().saturating_sub(observations.len())
                    } else {
                        join_set.len()
                    };
                    join_set.abort_all();
                    rustfs_io_metrics::record_get_object_metadata_early_stop_hit(metrics_path, decision.reason);
                    rustfs_io_metrics::record_get_object_metadata_early_stop_saved_responses(metrics_path, saved_responses);
                    let mut cancelled_count = 0usize;
                    while let Some(join_result) = join_set.join_next_with_id().await {
                        match join_result {
                            Err(join_error) if join_error.is_cancelled() => {
                                cancelled_count = cancelled_count.saturating_add(1);
                            }
                            _ => {}
                        }
                    }
                    rustfs_io_metrics::record_get_object_metadata_fanout_lifecycle(
                        metrics_path,
                        scheduled_count,
                        scheduled_count.saturating_sub(cancelled_count),
                        cancelled_count,
                    );
                    let diagnostics =
                        MetadataFanoutDiagnostics::new(fanout_start.map_or(Duration::ZERO, |s| s.elapsed()), observations);
                    return Ok(MetadataReadResult {
                        quorum_grace_elapsed: false,
                        slots,
                        diagnostics,
                        condition_stopped,
                        verified_inline_body,
                    });
                }
            }

            let pending_responses = join_set.len();
            // Inline verification can still depend on a missing data shard;
            // issue one immediate spare when only that shard remains. The
            // non-inline path keeps its delayed hedge below to avoid healthy
            // reads paying speculative I/O before the candidate is classified.
            let should_hedge_single_pending_inline_read = read_data
                && !force_full_wait
                && !defer_pending_inline_data_shard
                && pending_responses == 1
                && non_inline_candidate_eligible != Some(true)
                && accumulator.can_still_reach_early_stop_with_pending(pending_responses);
            // A non-inline plan must retain one extra matching shard as a
            // reconstruction reserve. Schedule that reserve only after the
            // candidate is known to be eligible, so inline GETs do not pay an
            // extra fanout and the healthy path remains allocation-free.
            let needs_non_inline_read_reserve = non_inline_candidate_eligible == Some(true)
                && !accumulator.candidate_has_read_reserve()
                && accumulator
                    .candidate_read_reserve_target()
                    .is_some_and(|reserve_target| scheduled_count < reserve_target || pending_responses == 0);
            if bounded_fanout
                && !force_full_wait
                && (needs_non_inline_read_reserve || should_hedge_single_pending_inline_read)
                && next_fanout_index < disks.len()
            {
                let disk_index = fanout_order[next_fanout_index];
                if let Some(disk) = disks.get(disk_index).cloned() {
                    spawn_read_version(&mut join_set, &mut tasks, disk_index, disk);
                    scheduled_count = scheduled_count.saturating_add(1);
                }
                next_fanout_index = next_fanout_index.saturating_add(1);
            } else if bounded_fanout && force_full_wait {
                while next_fanout_index < disks.len() {
                    let disk_index = fanout_order[next_fanout_index];
                    if let Some(disk) = disks.get(disk_index).cloned() {
                        spawn_read_version(&mut join_set, &mut tasks, disk_index, disk);
                        scheduled_count = scheduled_count.saturating_add(1);
                    }
                    next_fanout_index = next_fanout_index.saturating_add(1);
                }
            } else if bounded_fanout
                && !defer_pending_inline_data_shard
                && next_fanout_index < disks.len()
                && !accumulator.can_still_reach_early_stop_with_pending(pending_responses)
            {
                let disk_index = fanout_order[next_fanout_index];
                if let Some(disk) = disks.get(disk_index).cloned() {
                    spawn_read_version(&mut join_set, &mut tasks, disk_index, disk);
                    scheduled_count = scheduled_count.saturating_add(1);
                }
                next_fanout_index = next_fanout_index.saturating_add(1);
            }
            if bounded_fanout
                && !force_full_wait
                && !defer_pending_inline_data_shard
                && join_set.len() == 1
                && non_inline_candidate_eligible == Some(true)
                && !accumulator.candidate_has_read_reserve()
                && accumulator.can_still_reach_early_stop_with_pending(join_set.len())
                && next_fanout_index < disks.len()
            {
                single_pending_hedge_deadline
                    .get_or_insert_with(|| tokio::time::Instant::now() + NON_INLINE_SINGLE_PENDING_HEDGE_DELAY);
            } else {
                single_pending_hedge_deadline = None;
            }
            if bounded_fanout && next_fanout_index < disks.len() && join_set.len() > 1 {
                multi_pending_hedge_deadline
                    .get_or_insert_with(|| tokio::time::Instant::now() + BOUNDED_FANOUT_MULTI_PENDING_HEDGE_DELAY);
            } else {
                multi_pending_hedge_deadline = None;
            }
            let all_disks_dispatched = !bounded_fanout || next_fanout_index >= disks.len();
            let valid_quorum_reached = accumulator
                .early_stop_decision()
                .or_else(|| accumulator.version_early_stop_decision())
                .is_some()
                || accumulator.candidate.as_ref().is_some_and(|candidate| {
                    candidate.size == 0
                        && accumulator.not_found_responses == 0
                        && accumulator.version_not_found_responses == 0
                        && accumulator.candidate_votes >= accumulator.default_write_quorum()
                });
            let not_found_quorum_reached = accumulator.valid_responses == 0
                && !accumulator.delete_marker_seen
                && accumulator.not_found_responses >= accumulator.missing_response_quorum();
            let quorum_ready_for_straggler_grace = all_disks_dispatched
                && !join_set.is_empty()
                && !accumulator.conflicting_metadata
                && !accumulator.delete_marker_seen
                && accumulator.hard_errors == 0
                && ((valid_quorum_reached
                    && (!read_data
                        || non_inline_candidate_eligible == Some(true)
                        || accumulator
                            .candidate
                            .as_ref()
                            .is_some_and(|candidate| accumulator.candidate_votes >= candidate.erasure.data_blocks)))
                    || not_found_quorum_reached);
            if quorum_ready_for_straggler_grace {
                post_quorum_straggler_deadline
                    .get_or_insert_with(|| tokio::time::Instant::now() + METADATA_POST_QUORUM_STRAGGLER_GRACE);
            } else {
                post_quorum_straggler_deadline = None;
            }
        }

        let accumulator_miss_reason = accumulator.final_miss_reason();
        let final_miss_reason = match (final_miss_reason_override, accumulator_miss_reason) {
            (Some(reason), GET_METADATA_EARLY_STOP_REASON_INSUFFICIENT_QUORUM) => reason,
            _ => accumulator_miss_reason,
        };
        rustfs_io_metrics::record_get_object_metadata_early_stop_miss(metrics_path, final_miss_reason);
        rustfs_io_metrics::record_get_object_metadata_early_stop_saved_responses(metrics_path, 0);
        rustfs_io_metrics::record_get_object_metadata_fanout_lifecycle(metrics_path, scheduled_count, scheduled_count, 0);
        let diagnostics = MetadataFanoutDiagnostics::new(fanout_start.map_or(Duration::ZERO, |s| s.elapsed()), observations);
        Ok(MetadataReadResult {
            quorum_grace_elapsed: false,
            slots,
            diagnostics,
            condition_stopped: false,
            verified_inline_body: None,
        })
    }

    /// Test-only seam that records one per-disk `read_version` metadata RPC for
    /// the call-counter registry (backlog#1325). In production this is inlined to
    /// nothing and adds no behavior; only the `#[cfg(test)]` variant touches the
    /// registry. Placed inside the fan-out spawn tasks so counts are observed
    /// even though the increments run on arbitrary runtime worker threads.
    #[cfg(test)]
    #[inline]
    fn record_read_version_call(object: &str, disk_index: usize) {
        disk_call_counters::record(object, disk_call_counters::KIND_READ_VERSION, disk_index);
    }

    #[cfg(not(test))]
    #[inline(always)]
    fn record_read_version_call(_object: &str, _disk_index: usize) {}

    #[cfg(test)]
    #[inline]
    fn record_metadata_slowtail_fault(object: &str, disk_index: usize) {
        disk_call_counters::record(object, disk_call_counters::KIND_METADATA_SLOWTAIL_FAULT, disk_index);
    }

    #[cfg(not(test))]
    #[inline(always)]
    fn record_metadata_slowtail_fault(_object: &str, _disk_index: usize) {}

    #[cfg(test)]
    #[inline]
    async fn read_version_fanout_barrier(object: &str, disk_index: usize) {
        rename_fanout_barrier::checkpoint(object, disk_index, rename_fanout_barrier::PHASE_READ_VERSION).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn complete_batch_read_version_responses_reorder_in_place_only_after_validation() {
        let expected = ["a", "b", "c"].map(|name| ExpectedBatchReadVersionItem {
            path: name.to_owned(),
            version_id: "version".to_owned(),
        });
        let response = |index: usize| BatchReadVersionResp {
            index,
            path: expected[index].path.clone(),
            version_id: expected[index].version_id.clone(),
            ..Default::default()
        };
        let mut shuffled = [response(0), response(2), response(1)];
        assert!(try_restore_complete_batch_read_version_order(&expected, &mut shuffled, 1));
        assert_eq!(shuffled.map(|response| response.index), [0, 1, 2]);

        let mut duplicate = [response(0), response(0), response(2)];
        assert!(!try_restore_complete_batch_read_version_order(&expected, &mut duplicate, 1));
        let mut wrong_version = [response(0), response(2), response(1)];
        wrong_version[1].version_id.clear();
        assert!(!try_restore_complete_batch_read_version_order(&expected, &mut wrong_version, 1));
        assert_eq!(wrong_version.map(|response| response.index), [0, 2, 1]);
    }

    #[test]
    fn metadata_read_target_preserves_bucket_alias_and_version() {
        let plain = MetadataReadTarget::new("bucket", "bucket", "object", "");
        assert_eq!(plain.parts(), ("bucket", "bucket", "object", ""));

        let mapped = MetadataReadTarget::new("original", "resolved", "prefix/对象", "version");
        assert_eq!(mapped.parts(), ("original", "resolved", "prefix/对象", "version"));

        let empty_original = MetadataReadTarget::new("", "bucket", "object", "");
        assert_eq!(empty_original.parts(), ("", "bucket", "object", ""));

        let aliased_latest = MetadataReadTarget::new("original", "bucket", "object", "");
        assert_eq!(aliased_latest.parts(), ("original", "bucket", "object", ""));
    }

    #[tokio::test]
    async fn coalescer_skips_cancelled_items_before_batch_dispatch() {
        let directory = tempfile::tempdir().expect("create fixture disk");
        let endpoint = disk::endpoint::Endpoint::try_from(directory.path().to_str().expect("UTF-8 fixture path"))
            .expect("valid local endpoint");
        let disk = disk::new_disk(
            &endpoint,
            &disk::DiskOption {
                cleanup: false,
                health_check: false,
            },
        )
        .await
        .expect("local disk opens");
        let bucket = "coalescer-cancel-bucket";
        disk.make_volume(bucket).await.expect("fixture bucket");
        let opts = ReadOptions::default();
        let lane = ReadVersionCoalescerKey::new(Arc::as_ptr(&disk) as usize, &opts, MetadataBatching::Get, "");
        let cancelled = "cancelled-coalescer-object";
        let live = "live-coalescer-object";
        let item = |object: &str| BatchReadVersionItem {
            org_volume: bucket.to_owned(),
            volume: bucket.to_owned(),
            path: object.to_owned(),
            version_id: String::new(),
        };
        let cancelled_calls = disk_call_counters::observe(cancelled);
        let live_calls = disk_call_counters::observe(live);
        let (cancelled_tx, cancelled_rx) = oneshot::channel();
        drop(cancelled_rx);
        let (live_tx, live_rx) = oneshot::channel();

        flush_read_version_coalescer_pending(
            lane.clone(),
            disk.clone(),
            opts,
            vec![
                CoalescedReadVersionRequest::new(item(cancelled), cancelled_tx),
                CoalescedReadVersionRequest::new(item(live), live_tx),
            ],
        )
        .await;

        assert!(matches!(
            live_rx.await.expect("active slot receives its disk error"),
            Err(DiskError::FileNotFound)
        ));
        assert_eq!(live_calls.total(disk_call_counters::KIND_BATCH_READ_VERSION), 1);
        assert_eq!(cancelled_calls.total(disk_call_counters::KIND_BATCH_READ_VERSION), 0);

        let (tx, rx) = oneshot::channel();
        drop(rx);
        flush_read_version_coalescer_pending(lane, disk, opts, vec![CoalescedReadVersionRequest::new(item(cancelled), tx)]).await;
        assert_eq!(cancelled_calls.total(disk_call_counters::KIND_BATCH_READ_VERSION), 0);
    }
    #[tokio::test]
    async fn coalescer_deadline_starts_at_admission_and_skips_replaced_lane() {
        let directory = tempfile::tempdir().expect("create fixture disk");
        let endpoint = disk::endpoint::Endpoint::try_from(directory.path().to_str().expect("UTF-8 fixture path"))
            .expect("valid local endpoint");
        let disk = disk::new_disk(
            &endpoint,
            &disk::DiskOption {
                cleanup: false,
                health_check: false,
            },
        )
        .await
        .expect("fixture disk");
        let opts = ReadOptions::default();
        let key = ReadVersionCoalescerKey::new(Arc::as_ptr(&disk) as usize, &opts, MetadataBatching::Get, "");
        let item = || BatchReadVersionItem {
            org_volume: "coalescer-deadline-bucket".to_owned(),
            volume: "coalescer-deadline-bucket".to_owned(),
            path: "coalescer-deadline-object".to_owned(),
            version_id: String::new(),
        };

        temp_env::async_with_vars([(ENV_RUSTFS_GET_METADATA_READ_VERSION_COALESCE_DELAY_MICROS, Some("1000000"))], async {
            tokio::time::pause();
            let delay = Duration::from_secs(1);
            let mut queued = Box::pin(enqueue_coalesced_read_version(disk.clone(), item(), &opts, MetadataBatching::Get));
            assert!(futures::poll!(queued.as_mut()).is_pending());
            drop(queued);
            // Advance before the spawned flusher has had a chance to poll.
            tokio::time::advance(delay + Duration::from_millis(1)).await;
            tokio::task::yield_now().await;
            assert!(!read_version_coalescer(&key).lock().await.lanes.contains_key(&key));

            let mut old = Box::pin(enqueue_coalesced_read_version(disk.clone(), item(), &opts, MetadataBatching::Get));
            assert!(futures::poll!(old.as_mut()).is_pending());
            drop(old);
            read_version_coalescer(&key)
                .lock()
                .await
                .lanes
                .remove(&key)
                .expect("simulate the original lane draining at capacity");
            tokio::time::advance(delay / 2).await;
            let mut replacement = Box::pin(enqueue_coalesced_read_version(disk.clone(), item(), &opts, MetadataBatching::Get));
            assert!(futures::poll!(replacement.as_mut()).is_pending());
            drop(replacement);
            tokio::time::advance(delay / 2 + Duration::from_millis(1)).await;
            tokio::task::yield_now().await;
            assert!(read_version_coalescer(&key).lock().await.lanes.contains_key(&key));
            tokio::time::advance(delay).await;
            tokio::task::yield_now().await;
            assert!(!read_version_coalescer(&key).lock().await.lanes.contains_key(&key));

            let mut queued = Box::pin(enqueue_coalesced_read_version(disk.clone(), item(), &opts, MetadataBatching::Get));
            assert!(futures::poll!(queued.as_mut()).is_pending());
            drop(queued);
            let delayed_flush = {
                let mut coalescer = read_version_coalescer(&key).lock().await;
                let lane = coalescer.lanes.get_mut(&key).expect("queued lane");
                for _ in 0..BATCH_READ_VERSION_MAX_ITEMS - 2 {
                    let (tx, rx) = oneshot::channel();
                    drop(rx);
                    lane.pending.push(CoalescedReadVersionRequest::new(item(), tx));
                }
                lane.delayed_flush.as_ref().expect("scheduled delay").clone()
            };

            let before_fill = tokio::time::Instant::now();
            let mut last = std::pin::pin!(enqueue_coalesced_read_version(disk, item(), &opts, MetadataBatching::Get));
            let _ = futures::poll!(last.as_mut());
            for _ in 0..4 {
                if delayed_flush.is_finished() {
                    break;
                }
                tokio::task::yield_now().await;
            }
            assert!(delayed_flush.is_finished(), "a full batch cancels its delayed task");
            assert!(before_fill.elapsed() < delay);
        })
        .await;
    }
}

#[cfg(test)]
mod delete_probe_tests {
    use super::*;

    #[test]
    fn bulk_delete_source_only_coalesces_locked_latest_window_reads() {
        let mut opts = crate::object_api::ObjectOptions {
            no_lock: true,
            ..Default::default()
        };
        assert_eq!(MetadataBatching::for_delete_source(&opts), MetadataBatching::Disabled);
        opts.bulk_delete_io_budget = Some(Arc::default());
        assert_eq!(MetadataBatching::for_delete_source(&opts), MetadataBatching::DeleteSource);
        opts.no_lock = false;
        assert_eq!(MetadataBatching::for_delete_source(&opts), MetadataBatching::Disabled);
        opts.no_lock = true;
        opts.version_id = Some("null".into());
        assert_eq!(MetadataBatching::for_delete_source(&opts), MetadataBatching::Disabled);
        opts.version_id = None;
        opts.suppress_read_repair = true;
        assert_eq!(MetadataBatching::for_delete_source(&opts), MetadataBatching::Disabled);
    }

    #[test]
    fn bulk_delete_source_validates_wire_and_file_identities_before_legacy_reread() {
        let expected = ["a", "b"].map(|name| ExpectedBatchReadVersionItem {
            path: name.into(),
            version_id: String::new(),
        });
        let legacy = BatchReadVersionResp {
            index: 1,
            path: "b".into(),
            error: DiskError::FileNotFound.to_string(),
            ..Default::default()
        };
        let found = BatchReadVersionResp {
            path: "a".into(),
            success: true,
            file_info: FileInfo {
                name: "a".into(),
                volume: "bucket".into(),
                ..Default::default()
            },
            ..Default::default()
        };
        let mut rows = [legacy.clone(), found.clone()];
        assert!(validate_delete_sources("bucket", &expected, &mut rows).is_ok());
        assert_eq!(rows[0].path, "a");
        assert!(validate_delete_sources("other", &expected, &mut rows).is_err());
        rows[0].file_info.name = "b".into();
        assert!(validate_delete_sources("bucket", &expected, &mut rows).is_err());
        assert!(validate_delete_sources("bucket", &expected, &mut [found.clone(), found]).is_err());
        assert!(validate_delete_sources("bucket", &expected, &mut [legacy]).is_err());
    }

    #[test]
    fn bulk_delete_probe_isolates_buckets_and_get_requests() {
        let lane = |volume: &str, batching| ReadVersionCoalescerKey::new(1, &ReadOptions::default(), batching, volume);
        assert_ne!(lane("a", MetadataBatching::DeleteProbe), lane("b", MetadataBatching::DeleteProbe));
        assert_ne!(lane("a", MetadataBatching::DeleteProbe), lane("a", MetadataBatching::Get));
        assert_ne!(lane("a", MetadataBatching::DeleteSource), lane("a", MetadataBatching::DeleteProbe));
        assert_ne!(lane("a", MetadataBatching::DeleteSource), lane("b", MetadataBatching::DeleteSource));
        assert_ne!(lane("a", MetadataBatching::DeleteSource), lane("a", MetadataBatching::Get));
        assert_eq!(lane("a", MetadataBatching::Get), lane("b", MetadataBatching::Get));
    }

    #[test]
    fn bulk_delete_probe_requires_typed_not_found_for_each_matching_key() {
        let expected = ["a", "b"].map(|name| ExpectedBatchReadVersionItem {
            path: name.into(),
            version_id: String::new(),
        });
        let missing = |index: usize| BatchReadVersionResp {
            index,
            path: expected[index].path.clone(),
            error: DiskError::FileNotFound.to_string(),
            error_code: DiskError::FileNotFound.to_u32(),
            ..Default::default()
        };
        let clean = |responses| {
            map_batch_read_version_responses(&expected, responses).all(|slot| matches!(slot, Err(DiskError::FileNotFound)))
        };
        assert!(clean(vec![missing(1), missing(0)]));
        assert!(!clean(vec![missing(0)]));
        assert!(!clean(vec![missing(0), missing(0)]));
        assert!(!clean(vec![
            missing(0),
            BatchReadVersionResp {
                error_code: 0,
                ..missing(1)
            }
        ]));
        assert!(!clean(vec![
            missing(0),
            BatchReadVersionResp {
                path: "other".into(),
                ..missing(1)
            }
        ]));
        assert!(!clean(vec![
            missing(0),
            BatchReadVersionResp {
                success: true,
                ..missing(1)
            }
        ]));
    }
}

#[cfg(test)]
mod quorum_grace_tests {
    use super::*;

    #[test]
    fn busy_metadata_slots_preserve_quorum_errors_without_requesting_repair() {
        let mut read = MetadataReadResult {
            slots: MetadataReadResult::pending(4),
            diagnostics: MetadataFanoutDiagnostics::default(),
            quorum_grace_elapsed: false,
            condition_stopped: false,
            verified_inline_body: None,
        };
        for slot in &mut read.slots[..3] {
            slot.result = Some(Ok(FileInfo::default()));
        }
        read.slots[3].result = Some(Err(DiskError::DiskOngoingReq));
        assert!(read.is_complete());
        assert!(read.has_disk_error());
        assert!(!read.has_repair_evidence());
        for error in [
            DiskError::FileNotFound,
            DiskError::FileVersionNotFound,
            DiskError::FileCorrupt,
        ] {
            read.slots[1].result = Some(Err(error));
            assert!(read.has_repair_evidence());
        }
        let (_, errors, _) = read.into_legacy();
        assert_eq!(errors, vec![None, Some(DiskError::FileCorrupt), None, Some(DiskError::DiskOngoingReq)]);
    }

    #[test]
    fn cancelled_quorum_tail_is_unavailable_without_triggering_read_repair() {
        let mut slots = MetadataReadResult::pending(4);
        for slot in &mut slots[..3] {
            slot.result = Some(Ok(FileInfo::default()));
        }
        let mut read = MetadataReadResult {
            slots,
            diagnostics: MetadataFanoutDiagnostics::default(),
            quorum_grace_elapsed: true,
            condition_stopped: false,
            verified_inline_body: None,
        };
        assert!(!read.is_complete());
        assert!(!read.has_disk_error());
        assert!(!read.has_repair_evidence());
        read.slots[0].result = Some(Err(DiskError::FileCorrupt));
        assert!(read.has_disk_error());
        assert!(read.has_repair_evidence());
        let (_, errors, _) = read.into_legacy();
        assert_eq!(errors, vec![Some(DiskError::FileCorrupt), None, None, Some(DiskError::Timeout)]);
    }
}
