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

// #730: data-movement migration keeps staged cleanup helpers until copy paths converge.

pub(crate) mod backpressure;
#[cfg(feature = "e2e-test-hooks")]
pub(crate) mod e2e_barrier;
pub(crate) mod scanner_backlog;

use crate::core::pools::{
    DecommissionCapacityOwner, decommission_capacity_mutation_id, decommission_capacity_target_gate_busy_index,
};
use crate::disk::error::DiskError;
use crate::error::{
    Error, Result, is_err_data_movement_overwrite, is_err_invalid_upload_id, is_err_object_not_found, is_err_version_not_found,
};
use crate::object_api::{GetObjectReader, ObjectInfo, ObjectOptions, PutObjReader};
use crate::set_disk::{SetDisks, get_lock_acquire_timeout};
use crate::storage_api_contracts::{
    multipart::CompletePart,
    namespace::NamespaceLocking as _,
    object::{HTTPPreconditions, ObjectOperations as _},
};
use crate::store::{BucketIncarnationFenceGuard, DecommissionFixedReadAnchor, ECStore, SourceCleanupMutationFence};
use bytes::Bytes;
use futures::FutureExt as _;
use rustfs_filemeta::shard_integrity::{
    SUFFIX_INLINE_INTEGRITY, SUFFIX_SHARD_INTEGRITY, SUFFIX_UPLOAD_INTEGRITY, descriptor_from_metadata,
};
use rustfs_filemeta::{FileInfo, FileInfoVersions, ObjectPartInfo};
use rustfs_rio::{EtagResolvable, HashReader, HashReaderDetector, Index, TryGetIndex};
use rustfs_utils::http::{
    AMZ_OBJECT_TAGGING, SUFFIX_ACTUAL_SIZE, SUFFIX_COMPRESSION_SIZE, SUFFIX_CRC, SUFFIX_DATA_MOVED, SUFFIX_DATA_MOVED_TAGS,
    SUFFIX_DATA_MOVEMENT_UPLOAD, SUFFIX_PART_CHECKSUMS, SUFFIX_TRANSITION_STATUS, SUFFIX_TRANSITION_TIER,
    SUFFIX_TRANSITIONED_OBJECTNAME, SUFFIX_TRANSITIONED_VERSION_ID, SUFFIX_TRANSITIONED_VERSION_STATE,
    strip_internal_prefix_preserving_case,
};
use rustfs_utils::path::encode_dir_object;
use std::collections::{BTreeMap, HashMap};
use std::pin::Pin;
use std::sync::{
    Arc, LazyLock, Mutex,
    atomic::{AtomicBool, Ordering},
};
use std::task::{Context, Poll};
use std::time::{Duration as StdDuration, Instant as StdInstant};
use time::format_description::well_known::Rfc3339;
use tokio::io::{AsyncRead, BufReader, ReadBuf};
use tracing::{debug, error, info, warn};

type SharedDataMovementStream = Arc<Mutex<Box<dyn AsyncRead + Unpin + Send + Sync>>>;
const LOG_COMPONENT_ECSTORE: &str = "ecstore";
const LOG_SUBSYSTEM_DATA_MOVEMENT: &str = "data_movement";
const EVENT_DATA_MOVEMENT_MULTIPART_ABORT_FAILED: &str = "data_movement_multipart_abort_failed";
const EVENT_DATA_MOVEMENT_EQUIVALENT_TARGET: &str = "data_movement_equivalent_target";
const EVENT_DATA_MOVEMENT_CAPACITY_GATE_BUSY: &str = "data_movement_capacity_gate_busy";
const DATA_MOVEMENT_MULTIPART_ABORT_RETRY_ATTEMPTS: usize = 3;
const DATA_MOVEMENT_MULTIPART_ABORT_RETRY_DELAY_SECS: u64 = 60;
const DATA_MOVEMENT_CAPACITY_GATE_BUSY_LOG_WINDOW: StdDuration = StdDuration::from_secs(5);
const DATA_MOVEMENT_CAPACITY_GATE_BUSY_LOG_MAX_KEYS: usize = 256;
const DATA_MOVEMENT_CAPACITY_GATE_ABORT_RETRY_BASE_MS: u64 = 250;
const DATA_MOVEMENT_CAPACITY_GATE_ABORT_RETRY_MAX_MS: u64 = 2_000;
const DATA_MOVEMENT_CAPACITY_GATE_ABORT_RETRY_JITTER_MS: u64 = 250;

pub struct IndexedDataMovementReader<R> {
    inner: R,
    index: Option<Index>,
}

impl<R> IndexedDataMovementReader<R> {
    pub fn new(inner: R, index: Option<Index>) -> Self {
        Self { inner, index }
    }
}

impl<R: AsyncRead + Unpin + Send + Sync> AsyncRead for IndexedDataMovementReader<R> {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner)
            .poll_read(cx, buf)
            .map(|result| result.map_err(data_movement_source_stream_error))
    }
}

impl<R: AsyncRead + Unpin + Send + Sync> EtagResolvable for IndexedDataMovementReader<R> {}

impl<R: AsyncRead + Unpin + Send + Sync> HashReaderDetector for IndexedDataMovementReader<R> {}

impl<R: AsyncRead + Unpin + Send + Sync> TryGetIndex for IndexedDataMovementReader<R> {
    fn try_get_index(&self) -> Option<&Index> {
        self.index.as_ref()
    }
}

pub fn decode_part_index(index: Option<&Bytes>) -> Option<Index> {
    let bytes = index?;
    let mut decoded = Index::new();
    if decoded.load(bytes.as_ref()).is_ok() {
        Some(decoded)
    } else {
        None
    }
}

struct DataMovementPartReader {
    inner: SharedDataMovementStream,
    remaining: u64,
}

impl DataMovementPartReader {
    fn new(inner: SharedDataMovementStream, size: u64) -> Self {
        Self { inner, remaining: size }
    }
}

impl AsyncRead for DataMovementPartReader {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
        if self.remaining == 0 || buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }

        let allowed = buf.remaining().min(usize::try_from(self.remaining).unwrap_or(usize::MAX));
        let target = buf.initialize_unfilled_to(allowed);
        let mut limited_buf = ReadBuf::new(target);

        let poll = {
            let mut inner = self
                .inner
                .lock()
                .map_err(|_| std::io::Error::other("data movement stream lock poisoned"))?;
            Pin::new(&mut **inner).poll_read(cx, &mut limited_buf)
        };

        if let Poll::Ready(Ok(())) = &poll {
            let read = limited_buf.filled().len();
            buf.advance(read);
            self.remaining = self.remaining.saturating_sub(u64::try_from(read).unwrap_or(u64::MAX));
        }

        poll
    }
}

impl EtagResolvable for DataMovementPartReader {}

impl HashReaderDetector for DataMovementPartReader {}

fn put_obj_reader_from_part_stream(
    stream: SharedDataMovementStream,
    size: i64,
    actual_size: i64,
    index: Option<Index>,
) -> Result<PutObjReader> {
    let limit = u64::try_from(size).map_err(|_| Error::other("part size overflow"))?;
    let reader = IndexedDataMovementReader::new(DataMovementPartReader::new(stream, limit), index);
    let hash_reader = HashReader::from_reader(reader, size, actual_size, None, None, false)?;
    Ok(PutObjReader::new(hash_reader))
}

pub fn new_multipart_abort_flag() -> Arc<AtomicBool> {
    Arc::new(AtomicBool::new(true))
}

pub fn should_abort_multipart_upload(flag: &Arc<AtomicBool>) -> bool {
    flag.load(Ordering::Relaxed)
}

pub fn mark_multipart_upload_completed(flag: &Arc<AtomicBool>) {
    flag.store(false, Ordering::Relaxed);
}

#[cfg(all(test, feature = "test-util"))]
struct DataMovementMultipartAbortBarrierState {
    bucket: String,
    object: String,
    arrived: tokio::sync::Notify,
    release: tokio::sync::Notify,
}

#[cfg(all(test, feature = "test-util"))]
pub(crate) struct DataMovementMultipartAbortBarrier {
    state: Arc<DataMovementMultipartAbortBarrierState>,
}

#[cfg(all(test, feature = "test-util"))]
static DATA_MOVEMENT_MULTIPART_ABORT_BARRIER: std::sync::OnceLock<
    std::sync::Mutex<Option<Arc<DataMovementMultipartAbortBarrierState>>>,
> = std::sync::OnceLock::new();

#[cfg(all(test, feature = "test-util"))]
impl DataMovementMultipartAbortBarrier {
    pub(crate) fn install(bucket: &str, object: &str) -> Self {
        let state = Arc::new(DataMovementMultipartAbortBarrierState {
            bucket: bucket.to_string(),
            object: object.to_string(),
            arrived: tokio::sync::Notify::new(),
            release: tokio::sync::Notify::new(),
        });
        let mut slot = DATA_MOVEMENT_MULTIPART_ABORT_BARRIER
            .get_or_init(|| std::sync::Mutex::new(None))
            .lock()
            .expect("data movement multipart abort barrier mutex should not poison");
        assert!(slot.is_none(), "data movement multipart abort barrier must be unique");
        *slot = Some(Arc::clone(&state));
        Self { state }
    }

    pub(crate) async fn wait_until_paused(&self) {
        tokio::time::timeout(StdDuration::from_secs(30), self.state.arrived.notified())
            .await
            .expect("data movement multipart failure should reach abort cleanup");
    }
}

#[cfg(all(test, feature = "test-util"))]
impl Drop for DataMovementMultipartAbortBarrier {
    fn drop(&mut self) {
        self.state.release.notify_one();
        let mut slot = DATA_MOVEMENT_MULTIPART_ABORT_BARRIER
            .get_or_init(|| std::sync::Mutex::new(None))
            .lock()
            .expect("data movement multipart abort barrier mutex should not poison");
        if slot.as_ref().is_some_and(|state| Arc::ptr_eq(state, &self.state)) {
            *slot = None;
        }
    }
}

#[cfg(all(test, feature = "test-util"))]
async fn pause_data_movement_multipart_before_abort(bucket: &str, object: &str) {
    let barrier = DATA_MOVEMENT_MULTIPART_ABORT_BARRIER
        .get_or_init(|| std::sync::Mutex::new(None))
        .lock()
        .expect("data movement multipart abort barrier mutex should not poison")
        .as_ref()
        .filter(|barrier| barrier.bucket == bucket && barrier.object == object)
        .cloned();
    if let Some(barrier) = barrier {
        barrier.arrived.notify_one();
        barrier.release.notified().await;
    }
}

fn data_movement_abort_opts(
    object_info: &ObjectInfo,
    src_pool_idx: usize,
    expected_bucket_incarnation_id: Option<uuid::Uuid>,
    lock_lost_signal: Option<&Arc<rustfs_lock::distributed_lock::LockLostSignal>>,
    capacity_owner: Option<DecommissionCapacityOwner>,
) -> ObjectOptions {
    let mut opts = ObjectOptions {
        data_movement: true,
        src_pool_idx,
        versioned: object_info.version_id.is_some(),
        version_id: object_info.version_id.map(|version_id| version_id.to_string()),
        mod_time: object_info.mod_time,
        expected_bucket_incarnation_id,
        ..Default::default()
    };
    if let Some(capacity_owner) = capacity_owner {
        capacity_owner.apply_to(&mut opts);
    }
    if let Some(signal) = lock_lost_signal {
        opts.add_namespace_lock_lost_signal(Arc::clone(signal));
    }
    opts
}

fn insert_data_movement_checksum(user_defined: &mut HashMap<String, String>, object_info: &ObjectInfo) {
    rustfs_utils::http::remove_header_map(user_defined, rustfs_utils::http::SUFFIX_REPLICATION_SSEC_CRC);
    if let Some(checksum) = object_info.checksum.as_ref().filter(|checksum| !checksum.is_empty()) {
        rustfs_utils::http::insert_header_map(
            user_defined,
            rustfs_utils::http::SUFFIX_REPLICATION_SSEC_CRC,
            base64_simd::STANDARD.encode_to_string(checksum),
        );
    }
}

fn data_movement_upload_identity_parts(version_id: Option<&str>, mod_time: Option<time::OffsetDateTime>) -> String {
    let version_id = version_id.unwrap_or("none");
    let mod_time = mod_time.map_or_else(|| "none".to_string(), |mod_time| mod_time.unix_timestamp_nanos().to_string());
    format!("v1:{version_id}:{mod_time}")
}

fn data_movement_upload_identity(object_info: &ObjectInfo) -> String {
    let version_id = object_info.version_id.map(|version_id| version_id.to_string());
    data_movement_upload_identity_parts(version_id.as_deref(), object_info.mod_time)
}

pub(crate) fn data_movement_upload_identity_from_options(opts: &ObjectOptions) -> String {
    data_movement_upload_identity_parts(opts.version_id.as_deref(), opts.mod_time)
}

fn data_movement_new_multipart_opts(object_info: &ObjectInfo, src_pool_idx: usize) -> ObjectOptions {
    let mut user_defined = data_movement_user_defined(object_info);
    let upload_identity = data_movement_upload_identity(object_info);
    rustfs_utils::http::insert_str(&mut user_defined, SUFFIX_DATA_MOVEMENT_UPLOAD, upload_identity);
    ObjectOptions {
        versioned: object_info.version_id.is_some(),
        version_id: Some(data_movement_exact_version_id(object_info.version_id)),
        user_defined,
        preserve_etag: object_info.etag.clone(),
        src_pool_idx,
        data_movement: true,
        shard_integrity_write_mode: Some(object_info.shard_integrity_write_mode()),
        ..ObjectOptions::with_capacity_expected_data_bytes(usize::try_from(object_info.size).ok())
    }
}

pub(crate) fn data_movement_user_defined(object_info: &ObjectInfo) -> HashMap<String, String> {
    let mut user_defined = object_info
        .user_defined
        .iter()
        .filter(|(key, _)| {
            !is_data_movement_internal_metadata(key, SUFFIX_DATA_MOVEMENT_UPLOAD)
                && !is_data_movement_internal_metadata(key, SUFFIX_PART_CHECKSUMS)
                && !is_data_movement_internal_metadata(key, crate::disk::local::admin_publication::BODY)
                && !is_data_movement_internal_metadata(key, crate::disk::local::admin_publication::PROTECTION)
        })
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect::<HashMap<_, _>>();
    let remove_canonical = |metadata: &mut HashMap<String, String>, suffix: &str| {
        metadata.remove(&rustfs_utils::http::internal_key_rustfs(suffix));
        metadata.remove(&format!("{}{suffix}", rustfs_utils::http::MINIO_INTERNAL_PREFIX));
    };
    if object_info.checksum.as_ref().is_some_and(|checksum| !checksum.is_empty()) {
        rustfs_utils::http::remove_str(&mut user_defined, SUFFIX_CRC);
    } else {
        remove_canonical(&mut user_defined, SUFFIX_CRC);
    }
    for (suffix, value) in [
        (SUFFIX_TRANSITION_STATUS, object_info.transitioned_object.status.as_str()),
        (SUFFIX_TRANSITIONED_OBJECTNAME, object_info.transitioned_object.name.as_str()),
        (SUFFIX_TRANSITION_TIER, object_info.transitioned_object.tier.as_str()),
    ] {
        if value.is_empty() {
            remove_canonical(&mut user_defined, suffix);
            continue;
        }
        rustfs_utils::http::remove_str(&mut user_defined, suffix);
        rustfs_utils::http::insert_str(&mut user_defined, suffix, value.to_string());
    }
    if object_info.transitioned_object.version_id.is_empty() {
        let version_is_semantically_empty = user_defined
            .iter()
            .filter(|(key, _)| is_data_movement_internal_metadata(key, SUFFIX_TRANSITIONED_VERSION_ID))
            .all(|(_, value)| is_empty_data_movement_transition_version(value));
        if version_is_semantically_empty {
            remove_canonical(&mut user_defined, SUFFIX_TRANSITIONED_VERSION_ID);
        }
    } else {
        rustfs_utils::http::remove_str(&mut user_defined, SUFFIX_TRANSITIONED_VERSION_ID);
        rustfs_utils::http::insert_str(
            &mut user_defined,
            SUFFIX_TRANSITIONED_VERSION_ID,
            object_info.transitioned_object.version_id.clone(),
        );
    }
    let transition_version_state = (object_info.transition_version_state != rustfs_filemeta::TransitionVersionState::Unknown)
        .then(|| object_info.transition_version_state.as_str());
    if let Some(transition_version_state) = transition_version_state {
        rustfs_utils::http::remove_str(&mut user_defined, SUFFIX_TRANSITIONED_VERSION_STATE);
        rustfs_utils::http::insert_str(
            &mut user_defined,
            SUFFIX_TRANSITIONED_VERSION_STATE,
            transition_version_state.to_string(),
        );
    } else {
        remove_canonical(&mut user_defined, SUFFIX_TRANSITIONED_VERSION_STATE);
    }
    user_defined.remove(rustfs_rio::RUSTFS_MULTIPART_CHECKSUM);
    user_defined.remove(rustfs_rio::RUSTFS_MULTIPART_CHECKSUM_TYPE);
    insert_data_movement_checksum(&mut user_defined, object_info);
    rustfs_utils::http::metadata_compat::remove_str(&mut user_defined, crate::object_api::LOGICAL_BODY_REVISION_SUFFIX);
    if let Some(logical_rev) = object_info.logical_body_revision() {
        rustfs_utils::http::insert_str(
            &mut user_defined,
            crate::object_api::LOGICAL_BODY_REVISION_SUFFIX,
            logical_rev.to_string(),
        );
    }
    if let Some(tags) = object_info.persisted_user_tags() {
        user_defined.insert(AMZ_OBJECT_TAGGING.to_string(), tags.to_owned());
    }
    if let Some(expires) = object_info.expires
        && let Ok(expires) = expires.format(&Rfc3339)
    {
        user_defined.insert("expires".to_string(), expires);
    }
    user_defined
}

fn data_movement_part_checksums(parts: &[ObjectPartInfo]) -> Result<Option<String>> {
    let mut part_checksums = BTreeMap::<usize, BTreeMap<String, String>>::new();
    for part in parts {
        let Some(checksums) = part.checksums.as_ref().filter(|checksums| !checksums.is_empty()) else {
            continue;
        };
        let checksums = checksums.iter().map(|(key, value)| (key.clone(), value.clone())).collect();
        if part_checksums.insert(part.number, checksums).is_some() {
            return Err(Error::other("data movement source has duplicate part numbers"));
        }
    }
    if part_checksums.is_empty() {
        return Ok(None);
    }
    let part_checksums = part_checksums
        .into_iter()
        .map(|(part_number, checksums)| (part_number, checksums.into_iter().collect::<Vec<_>>()))
        .collect::<Vec<_>>();
    serde_json::to_string(&part_checksums)
        .map(Some)
        .map_err(|err| Error::other(format!("data movement part checksum metadata encode failed: {err}")))
}

pub(crate) fn prepare_tiered_data_movement_file_info(file_info: &mut rustfs_filemeta::FileInfo) -> Result<()> {
    prepare_tiered_data_movement_file_info_for(file_info, data_movement_part_checksum_writer_enabled())
}

fn prepare_tiered_data_movement_file_info_for(file_info: &mut rustfs_filemeta::FileInfo, writer_enabled: bool) -> Result<()> {
    rustfs_utils::http::remove_str(&mut file_info.metadata, crate::disk::local::admin_publication::BODY);
    rustfs_utils::http::remove_str(&mut file_info.metadata, crate::disk::local::admin_publication::PROTECTION);
    if !writer_enabled {
        rustfs_utils::http::remove_str(&mut file_info.metadata, SUFFIX_PART_CHECKSUMS);
        for part in &mut file_info.parts {
            part.checksums = None;
        }
        return Ok(());
    }

    SetDisks::hydrate_selected_fileinfo_part_checksums(file_info).map_err(|_| Error::FileCorrupt)?;
    rustfs_utils::http::remove_str(&mut file_info.metadata, SUFFIX_PART_CHECKSUMS);
    if let Some(encoded) = data_movement_part_checksums(&file_info.parts)? {
        rustfs_utils::http::insert_str(&mut file_info.metadata, SUFFIX_PART_CHECKSUMS, encoded);
    }
    Ok(())
}

fn data_movement_part_checksum_writer_enabled_for(requested: bool, fleet_confirmed: bool) -> bool {
    requested && fleet_confirmed
}

fn data_movement_part_checksum_writer_enabled() -> bool {
    data_movement_part_checksum_writer_enabled_for(
        rustfs_utils::get_env_bool(
            rustfs_config::ENV_DATA_MOVEMENT_PART_CHECKSUMS_WRITE,
            rustfs_config::DEFAULT_DATA_MOVEMENT_PART_CHECKSUMS_WRITE,
        ),
        rustfs_utils::get_env_bool(
            rustfs_config::ENV_DATA_MOVEMENT_PART_CHECKSUMS_FLEET_CONFIRMED,
            rustfs_config::DEFAULT_DATA_MOVEMENT_PART_CHECKSUMS_FLEET_CONFIRMED,
        ),
    )
}

fn should_use_multipart_data_movement(object_info: &ObjectInfo, has_part_checksums: bool) -> bool {
    object_info.is_multipart()
        || has_part_checksums
        || object_info.parts.len() > 1
        || object_info.parts.first().is_some_and(|part| part.number != 1)
}

/// An adopted object can omit its object ETag or individual part ETags.
/// Keep the source manifest so a retry can identify the final copy exactly.
#[doc(hidden)]
#[derive(Clone)]
pub struct DataMovementPartEtags(Arc<Vec<ObjectPartInfo>>);

impl DataMovementPartEtags {
    fn from_source(source: &ObjectInfo) -> Option<Self> {
        (source.etag.as_ref().is_none_or(String::is_empty) || source.parts.iter().any(|part| part.etag.is_empty()))
            .then(|| Self(Arc::clone(&source.parts)))
    }

    // A normal PUT uses the same ETag for the object and part 1. A move
    // needs the original part only when that assumption would change it.
    fn for_single_put(source: &ObjectInfo) -> Option<Self> {
        let [part] = source.parts.as_slice() else {
            return None;
        };
        (source.etag.as_deref() != Some(part.etag.as_str())).then(|| Self(Arc::clone(&source.parts)))
    }

    pub(crate) fn restore_single_put(&self, part: &mut ObjectPartInfo) -> Result<()> {
        let [source] = self.0.as_slice() else {
            return Err(Error::PartMissingOrCorrupt);
        };
        if source.number != part.number || source.size != part.size {
            return Err(Error::PartMissingOrCorrupt);
        }
        part.etag.clone_from(&source.etag);
        Ok(())
    }

    pub(crate) fn restore_missing(&self, parts: &mut [ObjectPartInfo]) -> Result<Option<[u8; 32]>> {
        use crate::disk::multipart_source::MovementPartEtagsDigest;
        if self.0.len() != parts.len()
            || self.0.iter().zip(parts.iter()).any(|(source, staged)| {
                source.number != staged.number
                    || source.size != staged.size
                    || staged.etag.is_empty()
                    || (!source.etag.is_empty() && source.etag != staged.etag)
            })
        {
            return Err(Error::PartMissingOrCorrupt);
        }
        let mut digest = None;
        for (source, staged) in self.0.iter().zip(parts) {
            if source.etag.is_empty() {
                digest.get_or_insert_with(MovementPartEtagsDigest::new).add(staged)?;
                staged.etag.clear();
            }
        }
        Ok(digest.map(MovementPartEtagsDigest::finish))
    }
}

fn data_movement_complete_multipart_opts(
    object_info: &ObjectInfo,
    src_pool_idx: usize,
    preserve_part_checksums: bool,
) -> Result<ObjectOptions> {
    let mut user_defined = HashMap::new();
    insert_data_movement_checksum(&mut user_defined, object_info);
    let actual_size = object_info
        .get_actual_size()
        .map_err(|err| Error::other(format!("data movement source actual size is invalid: {err}")))?;
    if actual_size < 0 {
        return Err(Error::other("data movement source actual size is unknown"));
    }
    rustfs_utils::http::insert_str(&mut user_defined, SUFFIX_ACTUAL_SIZE, actual_size.to_string());
    if preserve_part_checksums && let Some(encoded) = data_movement_part_checksums(&object_info.parts)? {
        rustfs_utils::http::insert_str(&mut user_defined, SUFFIX_PART_CHECKSUMS, encoded);
    }
    Ok(ObjectOptions {
        versioned: object_info.version_id.is_some(),
        version_id: Some(data_movement_exact_version_id(object_info.version_id)),
        http_preconditions: Some(data_movement_target_precondition()),
        data_movement: true,
        mod_time: object_info.mod_time,
        preserve_etag: object_info.etag.clone(),
        data_movement_part_etags: DataMovementPartEtags::from_source(object_info),
        user_defined,
        src_pool_idx,
        ..ObjectOptions::with_capacity_expected_data_bytes(usize::try_from(object_info.size).ok())
    })
}

fn data_movement_put_object_opts(object_info: &ObjectInfo, src_pool_idx: usize) -> ObjectOptions {
    ObjectOptions {
        versioned: object_info.version_id.is_some(),
        src_pool_idx,
        data_movement: true,
        shard_integrity_write_mode: Some(object_info.shard_integrity_write_mode()),
        version_id: Some(data_movement_exact_version_id(object_info.version_id)),
        http_preconditions: Some(data_movement_target_precondition()),
        mod_time: object_info.mod_time,
        user_defined: data_movement_user_defined(object_info),
        preserve_etag: object_info.etag.clone(),
        data_movement_part_etags: DataMovementPartEtags::for_single_put(object_info),
        ..Default::default()
    }
}

/// Exact `ObjectOptions::version_id` selector for one migrated version.
///
/// `None` selects the latest version, so the null version (stored with an
/// absent or nil UUID) is addressed by the nil UUID. Otherwise a source read or
/// target lookup resolves to a newer version or a delete marker instead.
pub(crate) fn data_movement_exact_version_id(version_id: Option<uuid::Uuid>) -> String {
    version_id.unwrap_or_else(uuid::Uuid::nil).to_string()
}

fn is_unversioned_data_movement_object(object_info: &ObjectInfo) -> bool {
    object_info.version_id.is_none_or(|version_id| version_id.is_nil())
}

pub(crate) fn data_movement_target_precondition() -> HTTPPreconditions {
    HTTPPreconditions {
        if_none_match: Some("*".to_string()),
        ..Default::default()
    }
}

fn is_owned_data_movement_metadata(user_defined: &HashMap<String, String>, user_tags: &str) -> bool {
    let rustfs_marker = rustfs_utils::http::internal_key_rustfs(SUFFIX_DATA_MOVED);
    let minio_marker = format!("{}{SUFFIX_DATA_MOVED}", rustfs_utils::http::MINIO_INTERNAL_PREFIX);
    if rustfs_utils::http::get_consistent_str(user_defined, SUFFIX_DATA_MOVED) != Some("true")
        || user_defined.get(&rustfs_marker).map(String::as_str) != Some("true")
        || user_defined.get(&minio_marker).map(String::as_str) != Some("true")
    {
        return false;
    }

    let tags_proof = format!("v1:{user_tags}");
    let rustfs_tags_proof = rustfs_utils::http::internal_key_rustfs(SUFFIX_DATA_MOVED_TAGS);
    let minio_tags_proof = format!("{}{SUFFIX_DATA_MOVED_TAGS}", rustfs_utils::http::MINIO_INTERNAL_PREFIX);
    rustfs_utils::http::get_consistent_str(user_defined, SUFFIX_DATA_MOVED_TAGS) == Some(tags_proof.as_str())
        && user_defined.get(&rustfs_tags_proof).map(String::as_str) == Some(tags_proof.as_str())
        && user_defined.get(&minio_tags_proof).map(String::as_str) == Some(tags_proof.as_str())
}

pub(crate) fn is_owned_data_movement_target(target: &ObjectInfo) -> bool {
    is_owned_data_movement_metadata(&target.user_defined, target.user_tags.as_str())
}

pub(crate) fn is_owned_data_movement_file_info(file_info: &rustfs_filemeta::FileInfo) -> bool {
    let user_tags = file_info
        .metadata
        .get(AMZ_OBJECT_TAGGING)
        .map(String::as_str)
        .unwrap_or_default();
    is_owned_data_movement_metadata(&file_info.metadata, user_tags)
}

pub(crate) fn can_replace_stale_data_movement_target(target: &ObjectInfo, opts: &ObjectOptions) -> bool {
    let Some(preconditions) = opts.http_preconditions.as_ref() else {
        return false;
    };
    if !opts.data_movement
        || preconditions.if_none_match_value() != Some("*")
        || preconditions.if_match_value().is_some()
        || target.delete_marker
    {
        return false;
    }

    if !is_owned_data_movement_target(target) {
        return false;
    }

    // The null version is addressed by the nil UUID but surfaces without an id.
    let expected_version = match opts.version_id.as_deref() {
        Some(expected) => uuid::Uuid::parse_str(expected).ok(),
        None => Some(uuid::Uuid::nil()),
    };
    let version_matches = expected_version == Some(target.version_id.unwrap_or_else(uuid::Uuid::nil));

    version_matches
        && target
            .mod_time
            .zip(opts.mod_time)
            .is_some_and(|(target_time, source_time)| target_time < source_time)
}

fn data_movement_put_object_reader(
    bucket: &str,
    object_info: &ObjectInfo,
    rd: GetObjectReader,
    op_label: &str,
) -> Result<PutObjReader> {
    let actual_size = object_info
        .get_actual_size()
        .map_err(|err| data_movement_stage_error(op_label, "prepare_put_object", bucket, object_info.name.as_str(), err))?;
    let index = object_info
        .parts
        .first()
        .and_then(|part| decode_part_index(part.index.as_ref()));
    let reader = IndexedDataMovementReader::new(BufReader::new(rd.stream), index);
    let hrd = HashReader::from_stream(reader, object_info.size, actual_size, None, None, false)
        .map_err(|err| data_movement_stage_error(op_label, "prepare_put_object", bucket, object_info.name.as_str(), err))?;
    Ok(PutObjReader::new(hrd))
}

fn resolve_data_movement_abort_result(
    op_label: &str,
    bucket: &str,
    object: &str,
    upload_id: &str,
    primary_err: Error,
    abort_err: Error,
) -> Error {
    data_movement_context_error(
        format!(
            "{op_label}: abort_multipart_upload failed for {bucket}/{object} upload {upload_id} after error {primary_err}: {abort_err}"
        ),
        abort_err,
    )
}

/// A data-movement stage failure that keeps the error it wrapped.
///
/// The rendered message is byte-identical to the `format!` this replaced, so
/// logs and any message-matching callers are unaffected. What changes is that
/// the original error stays reachable through `source()`, which is what lets
/// the decommission loop classify by type instead of by substring
/// (backlog#1827 T2).
#[derive(Debug)]
struct DataMovementStageError {
    rendered: String,
    stage: Option<String>,
    source: Box<dyn std::error::Error + Send + Sync>,
}

impl std::fmt::Display for DataMovementStageError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.rendered)
    }
}

impl std::error::Error for DataMovementStageError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.source.as_ref())
    }
}

pub(crate) fn data_movement_context_error<E>(rendered: String, err: E) -> Error
where
    E: std::error::Error + Send + Sync + 'static,
{
    Error::other(DataMovementStageError {
        rendered,
        stage: None,
        source: Box::new(err),
    })
}

fn data_movement_stage_error<E>(op_label: &str, stage: &str, bucket: &str, object: &str, err: E) -> Error
where
    E: std::error::Error + Send + Sync + 'static,
{
    Error::other(DataMovementStageError {
        rendered: format!("{op_label}: {stage} failed for {bucket}/{object}: {err}"),
        stage: Some(stage.to_owned()),
        source: Box::new(err),
    })
}

pub(crate) fn data_movement_error_is_stage(err: &Error, stage: &str) -> bool {
    let Error::Io(io_err) = err else {
        return false;
    };
    io_err
        .get_ref()
        .and_then(|source| source.downcast_ref::<DataMovementStageError>())
        .is_some_and(|source| source.stage.as_deref() == Some(stage))
}

#[cfg(test)]
pub(crate) fn data_movement_stage_error_for_test(op_label: &str, stage: &str, bucket: &str, object: &str, err: Error) -> Error {
    data_movement_stage_error(op_label, stage, bucket, object, err)
}

/// Recover the error a [`data_movement_stage_error`] wrapped, if this is one.
///
/// `Error::other` boxes through `std::io::Error`, so the chain is
/// `StorageError::Io` -> `DataMovementStageError` -> the original error.
pub(crate) fn data_movement_stage_source(err: &Error) -> Option<&Error> {
    let Error::Io(io_err) = err else {
        return None;
    };
    let source = io_err.get_ref()?;
    if let Some(failure) = source.downcast_ref::<DataMovementSourceReadFailure>() {
        return Some(&failure.0);
    }
    let source = &source.downcast_ref::<DataMovementStageError>()?.source;
    source.downcast_ref::<Error>().or_else(|| {
        source
            .downcast_ref::<DataMovementSourceReadFailure>()
            .map(|failure| &failure.0)
    })
}

/// Recover a concrete typed error wrapped by [`data_movement_stage_error`].
pub(crate) fn data_movement_stage_source_as<T>(err: &Error) -> Option<&T>
where
    T: std::error::Error + 'static,
{
    let Error::Io(io_err) = err else {
        return None;
    };
    io_err
        .get_ref()?
        .downcast_ref::<DataMovementStageError>()?
        .source
        .downcast_ref::<T>()
}

#[derive(Debug, thiserror::Error)]
#[error("{0}")]
struct DataMovementSourceReadFailure(#[source] Error);

pub(crate) fn is_data_movement_source_read_error(err: &Error) -> bool {
    if data_movement_stage_source_as::<DataMovementSourceReadFailure>(err).is_some()
        || matches!(err, Error::Io(io_err) if io_err.get_ref().is_some_and(|source| source.is::<DataMovementSourceReadFailure>()))
    {
        return true;
    }
    data_movement_stage_source(err).is_some_and(is_data_movement_source_read_error)
}

fn data_movement_source_stream_error(err: std::io::Error) -> std::io::Error {
    let Some(source) = err.get_ref() else {
        return err;
    };
    let is_quorum = matches!(
        source.downcast_ref::<Error>(),
        Some(
            Error::ErasureReadQuorum
                | Error::ErasureWriteQuorum
                | Error::InsufficientReadQuorum(_, _)
                | Error::InsufficientWriteQuorum(_, _)
        )
    ) || matches!(
        source.downcast_ref::<DiskError>(),
        Some(DiskError::ErasureReadQuorum | DiskError::ErasureWriteQuorum)
    );
    if !is_quorum {
        return err;
    }
    std::io::Error::new(err.kind(), DataMovementSourceReadFailure(Error::from(err)))
}

/// Keep source metadata quorum failures distinct from target writes so
/// decommission retains its per-object failure policy.
pub(crate) fn data_movement_source_read_error(bucket: &str, object: &str, err: Error) -> Error {
    if matches!(
        err,
        Error::ErasureReadQuorum
            | Error::ErasureWriteQuorum
            | Error::InsufficientReadQuorum(_, _)
            | Error::InsufficientWriteQuorum(_, _)
    ) {
        return data_movement_context_error(
            format!("data movement source read failed for {bucket}/{object}: {err}"),
            DataMovementSourceReadFailure(err),
        );
    }
    err
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DataMovementStageErrorSeverity {
    /// Retryable contention on a target pool's capacity mutation gate; the
    /// caller releases object locks and retries with backoff.
    RetryableTargetCapacityGateBusy { target_pool_index: usize },
    /// Non-retryable or hard failure (including capacity-exhausted rejections)
    /// that must remain visible at `ERROR`.
    Error,
}

fn classify_data_movement_stage_error_severity(err: &Error) -> DataMovementStageErrorSeverity {
    match decommission_capacity_target_gate_busy_index(err) {
        Some(target_pool_index) => DataMovementStageErrorSeverity::RetryableTargetCapacityGateBusy { target_pool_index },
        None => DataMovementStageErrorSeverity::Error,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CapacityGateBusyLogDecision {
    EmitWarn { suppressed: u64 },
    EmitDebug,
}

#[derive(Debug, Clone, Copy)]
struct CapacityGateBusyLogState {
    last_logged_at: StdInstant,
    suppressed: u64,
}

struct CapacityGateBusyLogLimiter {
    window: StdDuration,
    max_keys: usize,
    entries: HashMap<(&'static str, usize), CapacityGateBusyLogState>,
}

impl CapacityGateBusyLogLimiter {
    fn new(window: StdDuration, max_keys: usize) -> Self {
        Self {
            window,
            max_keys: max_keys.max(1),
            entries: HashMap::new(),
        }
    }

    fn check_at(&mut self, stage: &'static str, target_pool_index: usize, now: StdInstant) -> CapacityGateBusyLogDecision {
        let key = (stage, target_pool_index);
        if let Some(entry) = self.entries.get_mut(&key) {
            if now.saturating_duration_since(entry.last_logged_at) >= self.window {
                let suppressed = std::mem::take(&mut entry.suppressed);
                entry.last_logged_at = now;
                return CapacityGateBusyLogDecision::EmitWarn { suppressed };
            }
            entry.suppressed = entry.suppressed.saturating_add(1);
            return CapacityGateBusyLogDecision::EmitDebug;
        }

        if self.entries.len() >= self.max_keys {
            self.entries
                .retain(|_, entry| now.saturating_duration_since(entry.last_logged_at) < self.window);
            if self.entries.len() >= self.max_keys
                && let Some(oldest_key) = self
                    .entries
                    .iter()
                    .min_by_key(|(_, entry)| entry.last_logged_at)
                    .map(|(entry_key, _)| *entry_key)
            {
                self.entries.remove(&oldest_key);
            }
        }

        self.entries.insert(
            key,
            CapacityGateBusyLogState {
                last_logged_at: now,
                suppressed: 0,
            },
        );
        CapacityGateBusyLogDecision::EmitWarn { suppressed: 0 }
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.entries.len()
    }
}

static CAPACITY_GATE_BUSY_LOG_LIMITER: LazyLock<Mutex<CapacityGateBusyLogLimiter>> = LazyLock::new(|| {
    Mutex::new(CapacityGateBusyLogLimiter::new(
        DATA_MOVEMENT_CAPACITY_GATE_BUSY_LOG_WINDOW,
        DATA_MOVEMENT_CAPACITY_GATE_BUSY_LOG_MAX_KEYS,
    ))
});

fn log_data_movement_stage_error_with_limiter(
    limiter: &Mutex<CapacityGateBusyLogLimiter>,
    now: StdInstant,
    op_label: &str,
    stage: &'static str,
    bucket: &str,
    object: &str,
    err: &Error,
) {
    match classify_data_movement_stage_error_severity(err) {
        DataMovementStageErrorSeverity::RetryableTargetCapacityGateBusy { target_pool_index } => {
            let decision =
                limiter
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .check_at(stage, target_pool_index, now);
            match decision {
                CapacityGateBusyLogDecision::EmitWarn { suppressed } => {
                    warn!(
                        event = EVENT_DATA_MOVEMENT_CAPACITY_GATE_BUSY,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_DATA_MOVEMENT,
                        result = "retryable",
                        operation = op_label,
                        stage,
                        target_pool_index,
                        bucket,
                        object,
                        suppressed,
                        error = %err,
                        "data movement deferred by busy target capacity mutation gate"
                    );
                }
                CapacityGateBusyLogDecision::EmitDebug => {
                    debug!(
                        event = EVENT_DATA_MOVEMENT_CAPACITY_GATE_BUSY,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_DATA_MOVEMENT,
                        result = "retryable_suppressed",
                        operation = op_label,
                        stage,
                        target_pool_index,
                        bucket,
                        object,
                        error = %err,
                        "data movement deferred by busy target capacity mutation gate"
                    );
                }
            }
        }
        DataMovementStageErrorSeverity::Error => {
            error!("{op_label}: {stage} err {:?}", err);
        }
    }
}

fn log_data_movement_stage_error(op_label: &str, stage: &'static str, bucket: &str, object: &str, err: &Error) {
    log_data_movement_stage_error_with_limiter(
        &CAPACITY_GATE_BUSY_LOG_LIMITER,
        StdInstant::now(),
        op_label,
        stage,
        bucket,
        object,
        err,
    );
}

fn data_movement_multipart_abort_retry_delay(attempt: usize, upload_id: &str, gate_busy: bool) -> StdDuration {
    if !gate_busy {
        return StdDuration::from_secs(DATA_MOVEMENT_MULTIPART_ABORT_RETRY_DELAY_SECS);
    }
    let shift = u32::try_from(attempt.saturating_sub(1)).unwrap_or(u32::MAX).min(4);
    let base_ms = DATA_MOVEMENT_CAPACITY_GATE_ABORT_RETRY_BASE_MS
        .saturating_mul(1u64 << shift)
        .min(DATA_MOVEMENT_CAPACITY_GATE_ABORT_RETRY_MAX_MS);
    let hash = upload_id.bytes().fold(0xcbf2_9ce4_8422_2325u64, |acc, byte| {
        acc.wrapping_mul(0x0000_0100_0000_01b3) ^ u64::from(byte)
    });
    let jitter_ms = hash.wrapping_add(attempt as u64) % DATA_MOVEMENT_CAPACITY_GATE_ABORT_RETRY_JITTER_MS;
    StdDuration::from_millis(base_ms.saturating_add(jitter_ms))
}

#[allow(clippy::too_many_arguments)]
fn schedule_data_movement_multipart_abort_cleanup(
    store: Arc<ECStore>,
    target_pool_idx: usize,
    bucket: String,
    object: String,
    upload_id: String,
    opts: ObjectOptions,
    op_label: &str,
    initial_gate_busy: bool,
) {
    let op_label = op_label.to_string();
    tokio::spawn(async move {
        let mut last_gate_busy = initial_gate_busy;
        for attempt in 1..=DATA_MOVEMENT_MULTIPART_ABORT_RETRY_ATTEMPTS {
            tokio::time::sleep(data_movement_multipart_abort_retry_delay(attempt, &upload_id, last_gate_busy)).await;

            if store.pools.get(target_pool_idx).is_none() {
                error!(
                    "{op_label}: background abort_multipart_upload cleanup skipped for {bucket}/{object} upload {upload_id}: target pool {target_pool_idx} is out of range"
                );
                return;
            }

            let mut cleanup_opts = opts.clone();
            let _multipart_mutation_fence = match DecommissionCapacityOwner::from_options(&cleanup_opts) {
                Some(owner) => match store.acquire_decommission_multipart_mutation_fence(owner).await {
                    Ok(fence) => {
                        fence.add_namespace_lock_fence(&mut cleanup_opts);
                        Some(fence)
                    }
                    Err(err) => {
                        last_gate_busy = matches!(
                            classify_data_movement_stage_error_severity(&err),
                            DataMovementStageErrorSeverity::RetryableTargetCapacityGateBusy { .. }
                        );
                        if last_gate_busy {
                            log_data_movement_stage_error(&op_label, "background_abort_fence", &bucket, &object, &err);
                        } else {
                            error!(
                                "{op_label}: background abort_multipart_upload cleanup could not fence {bucket}/{object} upload {upload_id} on attempt {attempt}: {err:?}"
                            );
                        }
                        continue;
                    }
                },
                None => None,
            };

            match store
                .abort_multipart_upload_for_data_movement(target_pool_idx, &bucket, &object, &upload_id, &cleanup_opts)
                .await
            {
                Ok(()) => {
                    info!(
                        "{op_label}: background abort_multipart_upload cleanup succeeded for {bucket}/{object} upload {upload_id} on attempt {attempt}"
                    );
                    return;
                }
                Err(err) if is_err_invalid_upload_id(&err) => {
                    info!(
                        "{op_label}: background abort_multipart_upload cleanup found {bucket}/{object} upload {upload_id} already removed"
                    );
                    return;
                }
                Err(err) => {
                    last_gate_busy = matches!(
                        classify_data_movement_stage_error_severity(&err),
                        DataMovementStageErrorSeverity::RetryableTargetCapacityGateBusy { .. }
                    );
                    if last_gate_busy {
                        log_data_movement_stage_error(&op_label, "background_abort_multipart_upload", &bucket, &object, &err);
                    } else {
                        error!(
                            "{op_label}: background abort_multipart_upload cleanup attempt {attempt} failed for {bucket}/{object} upload {upload_id}: {err:?}"
                        );
                    }
                }
            }
        }

        crate::bucket::lifecycle::bucket_lifecycle_ops::schedule_stale_multipart_upload_cleanup_once(store);
    });
}

fn should_check_data_movement_overwrite_resume(err: &Error) -> bool {
    is_err_data_movement_overwrite(err) || is_err_invalid_upload_id(err) || matches!(err, Error::PreconditionFailed)
}

fn effective_actual_size(info: &ObjectInfo) -> Option<i64> {
    info.get_actual_size().ok()
}

fn effective_part_actual_size(part: &ObjectPartInfo) -> Option<i64> {
    (part.actual_size != 0)
        .then_some(part.actual_size)
        .or_else(|| i64::try_from(part.size).ok())
}

fn is_equivalent_data_movement_part(source: &ObjectPartInfo, target: &ObjectPartInfo, compare_checksums: bool) -> bool {
    // Multipart migration rewrites part timestamps.
    source.number == target.number
        && source.etag == target.etag
        && source.size == target.size
        && matches!(
            (effective_part_actual_size(source), effective_part_actual_size(target)),
            (Some(source_size), Some(target_size)) if source_size == target_size
        )
        // A missing target compression index selects the safe full-read fallback.
        && (target.index.is_none() || source.index == target.index)
        && (!compare_checksums
            || source.checksums.as_ref().filter(|checksums| !checksums.is_empty())
                == target.checksums.as_ref().filter(|checksums| !checksums.is_empty()))
}

pub(crate) fn data_movement_parts_by_number(parts: &[ObjectPartInfo]) -> Option<HashMap<usize, &ObjectPartInfo>> {
    let mut parts_by_number = HashMap::with_capacity(parts.len());
    for part in parts {
        if parts_by_number.insert(part.number, part).is_some() {
            return None;
        }
    }

    Some(parts_by_number)
}

pub(crate) fn are_equivalent_data_movement_parts(source: &[ObjectPartInfo], target: &[ObjectPartInfo]) -> bool {
    are_equivalent_data_movement_parts_for(source, target, true)
}

fn are_equivalent_data_movement_parts_for(source: &[ObjectPartInfo], target: &[ObjectPartInfo], compare_checksums: bool) -> bool {
    if source.len() != target.len() {
        return false;
    }

    let Some(source_parts) = data_movement_parts_by_number(source) else {
        return false;
    };
    let Some(target_parts) = data_movement_parts_by_number(target) else {
        return false;
    };

    source_parts.iter().all(|(number, source_part)| {
        target_parts
            .get(number)
            .is_some_and(|target_part| is_equivalent_data_movement_part(source_part, target_part, compare_checksums))
    })
}

fn is_data_movement_internal_metadata(key: &str, suffix: &str) -> bool {
    strip_internal_prefix_preserving_case(key).is_some_and(|candidate| candidate.eq_ignore_ascii_case(suffix))
}

fn is_canonical_data_movement_internal_metadata(key: &str, suffix: &str) -> bool {
    key.strip_prefix(rustfs_utils::http::RUSTFS_INTERNAL_PREFIX) == Some(suffix)
        || key.strip_prefix(rustfs_utils::http::MINIO_INTERNAL_PREFIX) == Some(suffix)
}

fn data_movement_layout_marker_presence(object_info: &ObjectInfo) -> Option<bool> {
    if !rustfs_utils::http::contains_key_str(&object_info.user_defined, crate::object_api::ENCRYPTED_PART_LAYOUT_QUORUM_SUFFIX) {
        return Some(false);
    }
    let data_dir = object_info.data_dir.filter(|data_dir| !data_dir.is_nil())?;
    let mut expected_buf = [0_u8; 36];
    let expected = data_dir.hyphenated().encode_lower(&mut expected_buf);
    crate::object_api::has_encrypted_part_layout_marker(
        &object_info.user_defined,
        crate::object_api::ENCRYPTED_PART_LAYOUT_QUORUM_SUFFIX,
        expected,
    )
    .then_some(true)
}

fn data_movement_size_marker_presence(object_info: &ObjectInfo, suffix: &str, expected: i64) -> Option<bool> {
    let mut present = false;
    for (key, value) in object_info.user_defined.iter() {
        if !is_data_movement_internal_metadata(key, suffix) {
            continue;
        }
        present = true;
        if value.parse::<i64>().ok() != Some(expected) {
            return None;
        }
    }
    Some(present)
}

fn data_movement_checksum_marker_presence(object_info: &ObjectInfo) -> Option<bool> {
    let mut present = false;
    for (key, value) in object_info.user_defined.iter() {
        if !is_data_movement_internal_metadata(key, SUFFIX_CRC) {
            continue;
        }
        let Some(checksum) = object_info.checksum.as_deref().filter(|checksum| !checksum.is_empty()) else {
            if value.is_empty() {
                continue;
            }
            return None;
        };
        present = true;
        match std::str::from_utf8(checksum) {
            Ok(checksum) if value != checksum => return None,
            Err(_) if !value.is_empty() => return None,
            _ => {}
        }
    }
    Some(present)
}

fn is_compatible_data_movement_marker_presence(source: Option<bool>, target: Option<bool>) -> bool {
    matches!((source, target), (Some(false), Some(_)) | (Some(true), Some(true)))
}

// A plain legacy PUT has independent size evidence in its only part. Do not
// infer the missing marker from a transformed or multipart representation.
fn plain_put_records_size(info: &ObjectInfo, size: i64) -> bool {
    let [part] = info.parts.as_slice() else {
        return false;
    };
    info.size == size
        && part.actual_size == size
        && i64::try_from(part.size) == Ok(size)
        && part.number == 1
        && part.checksums.as_ref().is_none_or(|checksums| checksums.is_empty())
        && !part.encrypted_etag
        && !info.delete_marker
        && info.mod_time.is_some()
        && info
            .etag
            .as_ref()
            .is_some_and(|etag| etag.len() == 32 && etag.bytes().all(|b| b.is_ascii_hexdigit()))
        && !info.is_compressed()
        && !info.is_encrypted()
        && info.transitioned_object.status.is_empty()
        && !info.user_defined.keys().any(|key| {
            is_data_movement_internal_metadata(key, SUFFIX_DATA_MOVEMENT_UPLOAD)
                || crate::disk::multipart_source::is_publication_metadata_key(key)
        })
}

fn is_empty_data_movement_transition_version(value: &str) -> bool {
    value.is_empty()
        || uuid::Uuid::from_slice(value.as_bytes()).is_ok_and(|version_id| version_id.is_nil())
        || uuid::Uuid::parse_str(value).is_ok_and(|version_id| version_id.is_nil())
}

fn is_data_movement_rewritten_transition_metadata(object_info: &ObjectInfo, key: &str) -> bool {
    let state = (object_info.transition_version_state != rustfs_filemeta::TransitionVersionState::Unknown)
        .then(|| object_info.transition_version_state.as_str());
    [
        (SUFFIX_TRANSITION_STATUS, Some(object_info.transitioned_object.status.as_str())),
        (SUFFIX_TRANSITIONED_OBJECTNAME, Some(object_info.transitioned_object.name.as_str())),
        (SUFFIX_TRANSITIONED_VERSION_ID, Some(object_info.transitioned_object.version_id.as_str())),
        (SUFFIX_TRANSITIONED_VERSION_STATE, state),
        (SUFFIX_TRANSITION_TIER, Some(object_info.transitioned_object.tier.as_str())),
    ]
    .iter()
    .any(|(suffix, expected)| {
        let canonical = is_canonical_data_movement_internal_metadata(key, suffix);
        let preserves_unusable_version = *suffix == SUFFIX_TRANSITIONED_VERSION_ID
            && expected == &Some("")
            && object_info
                .user_defined
                .get(key)
                .is_some_and(|value| !is_empty_data_movement_transition_version(value));
        canonical && !preserves_unusable_version
            || expected.is_some_and(|expected| {
                !expected.is_empty()
                    && is_data_movement_internal_metadata(key, suffix)
                    && rustfs_utils::http::get_consistent_str(&object_info.user_defined, suffix) == Some(expected)
            })
    })
}

fn data_movement_publication_marker_valid(object_info: &ObjectInfo) -> bool {
    use crate::disk::multipart_source::{SourceConditionV1, publication_identity_from_metadata};

    let publication = match publication_identity_from_metadata(&object_info.user_defined) {
        Ok(Some(publication)) => publication,
        Ok(None) => return true,
        Err(_) => return false,
    };
    if publication.final_data_dir.is_nil() {
        return false;
    }
    SourceConditionV1 {
        lineage: publication.lineage,
        generation: publication.source_generation,
        attempt: publication.attempt,
        movement_part_etags_sha256: None,
    }
    .validate()
    .is_ok()
}

fn data_movement_logical_body_revision_marker_presence(object_info: &ObjectInfo) -> Option<bool> {
    let mut found: Option<uuid::Uuid> = None;
    for (key, value) in object_info.user_defined.iter() {
        if !is_data_movement_internal_metadata(key, crate::object_api::LOGICAL_BODY_REVISION_SUFFIX) {
            continue;
        }
        let parsed = uuid::Uuid::parse_str(value.trim()).ok().filter(|id| !id.is_nil())?;
        if found.is_some_and(|existing| existing != parsed) {
            return None;
        }
        found = Some(parsed);
    }
    if found.is_some() && object_info.data_dir.is_none_or(|dir| dir.is_nil()) {
        return None;
    }
    Some(found.is_some())
}

/// Only validated, independently encoded copies can compare without their
/// physical proofs. Keep the raw fields in same-copy and unmarked comparisons.
fn has_valid_migrated_shard_proofs(info: &ObjectInfo) -> bool {
    let Ok(Some(commitments)) = descriptor_from_metadata(&info.user_defined) else {
        return false;
    };
    let Some(first) = commitments.first() else { return false };
    if usize::from(first.layout.data) != info.data_blocks
        || usize::from(first.layout.parity) != info.parity_blocks
        || usize::try_from(first.layout.block_size).ok() != info.ec_block_size
        || commitments.len() != info.parts.len()
        || rustfs_utils::http::contains_key_str(&info.user_defined, SUFFIX_UPLOAD_INTEGRITY)
        || !commitments.iter().zip(info.parts.iter()).all(|(proof, part)| {
            part.integrity.as_ref() == Some(proof)
                && usize::try_from(proof.number).ok() == Some(part.number)
                && usize::try_from(proof.size).ok() == Some(part.size)
        })
    {
        return false;
    }
    if rustfs_utils::http::contains_key_str(&info.user_defined, SUFFIX_INLINE_INTEGRITY) {
        return commitments.len() == 1
            && rustfs_utils::http::get_consistent_str(&info.user_defined, SUFFIX_INLINE_INTEGRITY)
                .and_then(|value| crate::io_support::shard_integrity::decode_inline_index(first, value))
                .is_some();
    }
    !info.inlined
}

fn is_data_movement_rewritten_metadata(
    object_info: &ObjectInfo,
    key: &str,
    normalize_compression_size: bool,
    independent_shard_proofs: bool,
) -> bool {
    [
        SUFFIX_DATA_MOVED,
        SUFFIX_DATA_MOVED_TAGS,
        SUFFIX_DATA_MOVEMENT_UPLOAD,
        SUFFIX_ACTUAL_SIZE,
        SUFFIX_CRC,
        SUFFIX_PART_CHECKSUMS,
        // Inline placement is local to each physical copy, like its data directory.
        rustfs_utils::http::SUFFIX_INLINE_DATA,
        crate::object_api::ENCRYPTED_PART_LAYOUT_QUORUM_SUFFIX,
        crate::object_api::LOGICAL_BODY_REVISION_SUFFIX,
        crate::disk::local::admin_publication::BODY,
        crate::disk::local::admin_publication::PROTECTION,
    ]
    .iter()
    .any(|suffix| is_data_movement_internal_metadata(key, suffix))
        || (independent_shard_proofs
            && [SUFFIX_SHARD_INTEGRITY, SUFFIX_INLINE_INTEGRITY]
                .iter()
                .any(|suffix| is_data_movement_internal_metadata(key, suffix)))
        || crate::disk::multipart_source::is_publication_metadata_key(key)
        || is_data_movement_rewritten_transition_metadata(object_info, key)
        || key == rustfs_rio::RUSTFS_MULTIPART_CHECKSUM
        || key == rustfs_rio::RUSTFS_MULTIPART_CHECKSUM_TYPE
        || normalize_compression_size && is_data_movement_internal_metadata(key, SUFFIX_COMPRESSION_SIZE)
}

pub(crate) fn is_equivalent_data_movement_metadata(
    source: &ObjectInfo,
    target: &ObjectInfo,
    source_actual_size: i64,
    target_actual_size: i64,
) -> bool {
    if !is_compatible_data_movement_marker_presence(
        data_movement_checksum_marker_presence(source),
        data_movement_checksum_marker_presence(target),
    ) {
        return false;
    }

    // Copy can retain a native publication after changing the current key,
    // version or placement. Validate that historical record's structure, then
    // exclude only this per-copy provenance from content equivalence. Actual
    // current scope/content remain independently compared below; this grants
    // no native write-quorum proof or Complete replay authority.
    if !data_movement_publication_marker_valid(source) || !data_movement_publication_marker_valid(target) {
        return false;
    }
    let normalize_compression_size = source.is_compressed() && target.is_compressed();
    if normalize_compression_size
        && !is_compatible_data_movement_marker_presence(
            data_movement_size_marker_presence(source, SUFFIX_COMPRESSION_SIZE, source.size),
            data_movement_size_marker_presence(target, SUFFIX_COMPRESSION_SIZE, target.size),
        )
    {
        return false;
    }
    let Some(source_layout) = data_movement_layout_marker_presence(source) else {
        return false;
    };
    let Some(target_layout) = data_movement_layout_marker_presence(target) else {
        return false;
    };
    if (source_layout || target_layout)
        && !(source.data_dir.is_some_and(|data_dir| !data_dir.is_nil())
            && target.data_dir.is_some_and(|data_dir| !data_dir.is_nil()))
    {
        return false;
    }
    let Some(source_has_logical_rev_marker) = data_movement_logical_body_revision_marker_presence(source) else {
        return false;
    };
    let Some(target_has_logical_rev_marker) = data_movement_logical_body_revision_marker_presence(target) else {
        return false;
    };
    // An interrupted/deferred rebalance can leave the original unmoved client
    // copy on the target pool (no logical-body-revision marker because its own
    // `data_dir` IS the logical body revision) alongside the moved copy on the
    // source pool (which carries `data-moved` + `logical-body-revision-v1`).
    // Allow reverse-direction reconciliation only when the target is an unmoved
    // copy whose `logical_body_revision()` (`data_dir`) matches the source's
    // stamped revision identically; a migrated copy that dropped the marker
    // still fails closed.
    let logical_rev_matches_preexisting_origin = source_has_logical_rev_marker
        && !target_has_logical_rev_marker
        && !is_owned_data_movement_target(target)
        && is_owned_data_movement_target(source);
    if !logical_rev_matches_preexisting_origin
        && !is_compatible_data_movement_marker_presence(Some(source_has_logical_rev_marker), Some(target_has_logical_rev_marker))
    {
        return false;
    }
    if (source_has_logical_rev_marker || target_has_logical_rev_marker)
        && source.logical_body_revision() != target.logical_body_revision()
    {
        return false;
    }

    // Older plain PUTs stored the size on the part only. Rebalance adds an
    // actual-size marker. On the return trip the original did not lose it.
    let source_size_marker = data_movement_size_marker_presence(source, SUFFIX_ACTUAL_SIZE, source_actual_size);
    let target_size_marker = data_movement_size_marker_presence(target, SUFFIX_ACTUAL_SIZE, target_actual_size);
    if !is_compatible_data_movement_marker_presence(source_size_marker, target_size_marker) {
        let returning_to_plain_origin = logical_rev_matches_preexisting_origin
            && source_size_marker == Some(true)
            && target_size_marker == Some(false)
            && source.data_dir != target.data_dir
            && source_actual_size == target_actual_size
            && !source_layout
            && !target_layout
            && plain_put_records_size(source, source_actual_size)
            && plain_put_records_size(target, target_actual_size)
            && !target.user_defined.keys().any(|key| {
                is_data_movement_internal_metadata(key, SUFFIX_DATA_MOVED)
                    || is_data_movement_internal_metadata(key, SUFFIX_DATA_MOVED_TAGS)
            });
        if !returning_to_plain_origin {
            return false;
        }
    }

    let independent_shard_proofs = source.data_dir != target.data_dir
        && source.data_dir.is_some_and(|dir| !dir.is_nil())
        && target.data_dir.is_some_and(|dir| !dir.is_nil())
        && (source.shard_integrity_write_mode() == crate::object_api::ShardIntegrityWriteMode::Protected
            || target.shard_integrity_write_mode() == crate::object_api::ShardIntegrityWriteMode::Protected)
        && (is_owned_data_movement_target(target) || is_owned_data_movement_target(source));
    if independent_shard_proofs && !(has_valid_migrated_shard_proofs(source) && has_valid_migrated_shard_proofs(target)) {
        return false;
    }

    source
        .user_defined
        .iter()
        .filter(|(key, _)| {
            !is_data_movement_rewritten_metadata(source, key, normalize_compression_size, independent_shard_proofs)
        })
        .all(|(key, value)| target.user_defined.get(key) == Some(value))
        && target
            .user_defined
            .iter()
            .filter(|(key, _)| {
                !is_data_movement_rewritten_metadata(target, key, normalize_compression_size, independent_shard_proofs)
            })
            .all(|(key, value)| source.user_defined.get(key) == Some(value))
}

/// A listing can encounter either physical copy first. Migration verification
/// itself remains directional so it still detects metadata lost on the target.
pub(crate) fn equivalent_listed_object_versions(left: &ObjectInfo, right: &ObjectInfo) -> bool {
    is_equivalent_data_movement_object_identity(left, right, true, true)
        || is_equivalent_data_movement_object_identity(right, left, true, true)
}

pub(crate) fn is_equivalent_data_movement_object_identity(
    source: &ObjectInfo,
    target: &ObjectInfo,
    compare_mod_time: bool,
    compare_part_checksums: bool,
) -> bool {
    source.bucket == target.bucket
        && source.name == target.name
        && is_equivalent_data_movement_object_fields(source, target, compare_mod_time, compare_part_checksums)
}

// Exact-delete capacity reconciliation reads a target at a fixed physical key.
// Keep its checked encoded-name contract separate from logical-key equality.
pub(crate) fn is_equivalent_data_movement_capacity_target(source: &ObjectInfo, target: &ObjectInfo) -> bool {
    source.bucket == target.bucket
        && source.name == rustfs_utils::path::decode_dir_object(&target.name)
        && is_equivalent_data_movement_object_fields(source, target, true, false)
}

fn is_equivalent_data_movement_tag_set(source: &ObjectInfo, target: &ObjectInfo) -> bool {
    // Older movers omitted an explicit empty tag field. Accept that omission
    // only on a proven migration copy of the same logical body, in either
    // direction. A client edit clears the movement proof.
    let moved = match (source.persisted_user_tags(), target.persisted_user_tags()) {
        (Some(""), None) => target,
        (None, Some("")) => source,
        (left, right) => return left == right,
    };
    source.mod_time.is_some()
        && source.mod_time == target.mod_time
        && data_movement_logical_body_revision_marker_presence(moved) == Some(true)
        && is_owned_data_movement_target(moved)
}

fn is_equivalent_data_movement_object_fields(
    source: &ObjectInfo,
    target: &ObjectInfo,
    compare_mod_time: bool,
    compare_part_checksums: bool,
) -> bool {
    let (Some(source_actual_size), Some(target_actual_size)) = (effective_actual_size(source), effective_actual_size(target))
    else {
        return false;
    };

    source.version_id == target.version_id
        && source.delete_marker == target.delete_marker
        && source.size == target.size
        && source_actual_size == target_actual_size
        && source.etag == target.etag
        && source.checksum == target.checksum
        && (!compare_mod_time || source.mod_time == target.mod_time)
        && source.storage_class == target.storage_class
        && is_equivalent_data_movement_metadata(source, target, source_actual_size, target_actual_size)
        && is_equivalent_data_movement_tag_set(source, target)
        && source.expires == target.expires
        && source.replication_status_internal == target.replication_status_internal
        && source.replication_status == target.replication_status
        && source.version_purge_status_internal == target.version_purge_status_internal
        && source.version_purge_status == target.version_purge_status
        && source.transitioned_object.name == target.transitioned_object.name
        && source.transitioned_object.version_id == target.transitioned_object.version_id
        && source.transitioned_object.tier == target.transitioned_object.tier
        && source.transitioned_object.free_version == target.transitioned_object.free_version
        && source.transitioned_object.status == target.transitioned_object.status
        && source.transition_version_state == target.transition_version_state
        && are_equivalent_data_movement_parts_for(&source.parts, &target.parts, compare_part_checksums)
}

#[cfg(test)]
fn is_equivalent_data_movement_object(source: &ObjectInfo, target: &ObjectInfo) -> bool {
    is_equivalent_data_movement_object_identity(source, target, true, true)
}

fn is_superseding_unversioned_data_movement_object(source: &ObjectInfo, target: &ObjectInfo) -> bool {
    is_unversioned_data_movement_object(source)
        && is_unversioned_data_movement_object(target)
        && source
            .mod_time
            .zip(target.mod_time)
            .is_some_and(|(source_time, target_time)| target_time > source_time)
}

fn is_data_movement_upload_takeover_target(source: &ObjectInfo, target: &ObjectInfo, compare_part_checksums: bool) -> bool {
    let identity = data_movement_upload_identity(source);
    source.mod_time.is_some()
        && rustfs_utils::http::get_consistent_str(&target.user_defined, SUFFIX_DATA_MOVEMENT_UPLOAD) == Some(identity.as_str())
        && is_equivalent_data_movement_object_identity(source, target, false, compare_part_checksums)
}

fn is_legacy_data_movement_checksum_target(source: &ObjectInfo, target: &ObjectInfo) -> bool {
    let has_checksums = |part: &ObjectPartInfo| part.checksums.as_ref().is_some_and(|checksums| !checksums.is_empty());
    source.parts.iter().any(has_checksums)
        && target.parts.iter().all(|part| part.checksums.is_none())
        && !rustfs_utils::http::contains_key_str(&target.user_defined, SUFFIX_PART_CHECKSUMS)
        && is_owned_data_movement_target(target)
        && is_equivalent_data_movement_object_identity(source, target, true, false)
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct SourceCleanupPartIdentity {
    number: usize,
    etag: String,
    size: usize,
    actual_size: i64,
    mod_time: Option<time::OffsetDateTime>,
    index: Option<Vec<u8>>,
    checksums: BTreeMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct SourceCleanupErasureIdentity {
    algorithm: String,
    data_blocks: usize,
    parity_blocks: usize,
    block_size: usize,
    distribution: Vec<usize>,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct SourceCleanupVersionIdentity {
    name: String,
    version_id: Option<uuid::Uuid>,
    deleted: bool,
    mod_time: Option<time::OffsetDateTime>,
    size: i64,
    etag: Option<String>,
    checksum: Option<Vec<u8>>,
    data_dir: Option<uuid::Uuid>,
    transition_status: String,
    transitioned_objname: String,
    transition_tier: String,
    transition_version_id: Option<uuid::Uuid>,
    transition_version: Option<String>,
    transition_version_state: &'static str,
    expire_restored: bool,
    erasure: SourceCleanupErasureIdentity,
    metadata: BTreeMap<String, String>,
    parts: Vec<SourceCleanupPartIdentity>,
}

fn source_cleanup_erasure_identity(erasure: &rustfs_filemeta::ErasureInfo) -> SourceCleanupErasureIdentity {
    SourceCleanupErasureIdentity {
        algorithm: erasure.algorithm.clone(),
        data_blocks: erasure.data_blocks,
        parity_blocks: erasure.parity_blocks,
        block_size: erasure.block_size,
        distribution: erasure.distribution.clone(),
    }
}

fn source_cleanup_part_identity(part: &ObjectPartInfo) -> SourceCleanupPartIdentity {
    SourceCleanupPartIdentity {
        number: part.number,
        etag: part.etag.clone(),
        size: part.size,
        actual_size: part.actual_size,
        mod_time: part.mod_time,
        index: part.index.as_ref().map(|index| index.to_vec()),
        checksums: part
            .checksums
            .as_ref()
            .map(|checksums| checksums.iter().map(|(key, value)| (key.clone(), value.clone())).collect())
            .unwrap_or_default(),
    }
}

pub(crate) fn source_cleanup_version_identity(version: &FileInfo) -> SourceCleanupVersionIdentity {
    let mut parts: Vec<_> = version.parts.iter().map(source_cleanup_part_identity).collect();
    parts.sort();

    SourceCleanupVersionIdentity {
        name: version.name.clone(),
        version_id: version.version_id,
        deleted: version.deleted,
        mod_time: version.mod_time,
        size: version.size,
        etag: version.get_etag(),
        checksum: version.checksum.as_ref().map(|checksum| checksum.to_vec()),
        data_dir: version.data_dir,
        transition_status: version.transition_status.clone(),
        transitioned_objname: version.transitioned_objname.clone(),
        transition_tier: version.transition_tier.clone(),
        transition_version_id: version.transition_version_id,
        transition_version: version.transition_version.clone(),
        transition_version_state: version.transition_version_state.as_str(),
        expire_restored: version.expire_restored,
        erasure: source_cleanup_erasure_identity(&version.erasure),
        metadata: version
            .metadata
            .iter()
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect(),
        parts,
    }
}

/// Source versions whose transitioned remote object a committed data-movement
/// copy now references from the target pool.
///
/// Removing a transitioned version from xl.meta normally appends a tier free
/// version that owns the remote delete. After a move the target copy is the
/// live reference to that remote object, so the source must not get an owner
/// of its own: it would fail the decommission post-check and could only be
/// consumed once the target copy is gone. A version that did not move keeps
/// its free version: one lifecycle expired during the move, or one a newer
/// unversioned target object superseded ([`DataMovementCopy::Superseded`]).
#[doc(hidden)]
#[derive(Clone)]
pub struct TransferredTierVersions(Arc<[SourceCleanupVersionIdentity]>);

impl TransferredTierVersions {
    fn new(versions: &[SourceCleanupVersionIdentity]) -> Option<Self> {
        (!versions.is_empty()).then(|| Self(versions.iter().cloned().map(Self::without_name).collect()))
    }

    // Every version of one cleanup belongs to the same key, but the mover and
    // the delete name a directory object differently.
    fn without_name(mut identity: SourceCleanupVersionIdentity) -> SourceCleanupVersionIdentity {
        identity.name.clear();
        identity
    }

    pub(crate) fn contains(&self, version: &FileInfo) -> bool {
        self.0.contains(&Self::without_name(source_cleanup_version_identity(version)))
    }
}

impl std::fmt::Debug for TransferredTierVersions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("TransferredTierVersions").field(&self.0.len()).finish()
    }
}

fn source_cleanup_versions_match_with_allowed_missing(
    expected: &FileInfoVersions,
    current: &FileInfoVersions,
    allowed_missing: &[SourceCleanupVersionIdentity],
) -> bool {
    let mut expected_free_versions: Vec<_> = expected.free_versions.iter().map(source_cleanup_version_identity).collect();
    let mut current_free_versions: Vec<_> = current.free_versions.iter().map(source_cleanup_version_identity).collect();
    expected_free_versions.sort();
    current_free_versions.sort();
    if expected_free_versions != current_free_versions {
        return false;
    }

    let mut expected_counts = BTreeMap::new();
    for identity in expected.versions.iter().map(source_cleanup_version_identity) {
        *expected_counts.entry(identity).or_insert(0usize) += 1;
    }

    for identity in current.versions.iter().map(source_cleanup_version_identity) {
        let Some(count) = expected_counts.get_mut(&identity) else {
            return false;
        };

        *count = count.saturating_sub(1);
        if *count == 0 {
            expected_counts.remove(&identity);
        }
    }

    let mut allowed_counts = BTreeMap::new();
    for identity in allowed_missing.iter().cloned() {
        *allowed_counts.entry(identity).or_insert(0usize) += 1;
    }

    expected_counts
        .into_iter()
        .all(|(identity, count)| allowed_counts.get(&identity).copied().unwrap_or_default() >= count)
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum SourceCleanupError {
    #[error("source versions changed after migration started")]
    SourceChanged,
    #[error(transparent)]
    Storage(#[from] Error),
}

#[derive(Clone, Default)]
pub(crate) struct SourceCleanupBucketFence<'a> {
    pub(crate) metadata_owner: Option<Arc<BucketIncarnationFenceGuard>>,
    pub(crate) expected_incarnation_id: Option<uuid::Uuid>,
    pub(crate) lifecycle_guard: Option<&'a rustfs_lock::NamespaceLockGuard>,
    pub(crate) namespace_lock_lost_signal: Option<Arc<rustfs_lock::distributed_lock::LockLostSignal>>,
    pub(crate) object_mutation_fence: Option<&'a SourceCleanupMutationFence>,
}

/// Removes versions a mover skipped as not found from the cleanup snapshot.
///
/// "Not found" only makes a version safe to clean up if it is really gone.
/// Without it in the snapshot, the preflight reports `SourceChanged` while
/// that exact version still exists instead of deleting it with the entry.
pub(crate) fn source_cleanup_expected_without_vanished<'a>(
    expected: &'a FileInfoVersions,
    vanished: &[SourceCleanupVersionIdentity],
) -> std::borrow::Cow<'a, FileInfoVersions> {
    if vanished.is_empty() {
        return std::borrow::Cow::Borrowed(expected);
    }

    let mut remaining = vanished.to_vec();
    let mut narrowed = expected.clone();
    narrowed.versions.retain(|version| {
        let identity = source_cleanup_version_identity(version);
        match remaining.iter().position(|vanished| *vanished == identity) {
            Some(index) => {
                remaining.swap_remove(index);
                false
            }
            None => true,
        }
    });
    std::borrow::Cow::Owned(narrowed)
}

fn ensure_source_cleanup_versions_match(
    expected: &FileInfoVersions,
    current: &FileInfoVersions,
    allowed_missing: &[SourceCleanupVersionIdentity],
) -> std::result::Result<(), SourceCleanupError> {
    if source_cleanup_versions_match_with_allowed_missing(expected, current, allowed_missing) {
        Ok(())
    } else {
        Err(SourceCleanupError::SourceChanged)
    }
}

fn source_cleanup_preflight_error(op_label: &str, bucket: &str, object: &str, err: Error) -> Error {
    data_movement_stage_error(op_label, "source cleanup preflight", bucket, object, err)
}

pub(crate) async fn ensure_source_cleanup_versions_unchanged(
    set: Arc<SetDisks>,
    bucket: &str,
    object: &str,
    expected: &FileInfoVersions,
    allowed_missing: &[SourceCleanupVersionIdentity],
    op_label: &str,
) -> std::result::Result<(), SourceCleanupError> {
    let Some(current) = set
        .load_file_info_versions_exact(bucket, object)
        .await
        .map_err(|err| source_cleanup_preflight_error(op_label, bucket, object, err))?
    else {
        return Ok(());
    };

    ensure_source_cleanup_versions_match(expected, &current, allowed_missing)
}

#[cfg(any(test, feature = "test-util"))]
struct SourceCleanupDeleteBarrierState {
    bucket: String,
    object: String,
    fence_pending: tokio::sync::Notify,
    arrived: tokio::sync::Notify,
    is_paused: AtomicBool,
    release: tokio::sync::Notify,
}

#[cfg(any(test, feature = "test-util"))]
#[allow(
    dead_code,
    reason = "installed by set_disk object tests behind `--features test-util` (backlog#1823)"
)]
pub struct SourceCleanupDeleteBarrier {
    state: Arc<SourceCleanupDeleteBarrierState>,
}

#[cfg(any(test, feature = "test-util"))]
static SOURCE_CLEANUP_DELETE_BARRIERS: std::sync::OnceLock<std::sync::Mutex<Vec<Arc<SourceCleanupDeleteBarrierState>>>> =
    std::sync::OnceLock::new();

#[cfg(any(test, feature = "test-util"))]
#[allow(
    dead_code,
    reason = "installed by set_disk object tests behind `--features test-util` (backlog#1823)"
)]
impl SourceCleanupDeleteBarrier {
    pub fn install(bucket: &str, object: &str) -> Self {
        let state = Arc::new(SourceCleanupDeleteBarrierState {
            bucket: bucket.to_string(),
            object: object.to_string(),
            fence_pending: tokio::sync::Notify::new(),
            arrived: tokio::sync::Notify::new(),
            is_paused: AtomicBool::new(false),
            release: tokio::sync::Notify::new(),
        });
        let mut barriers = SOURCE_CLEANUP_DELETE_BARRIERS
            .get_or_init(|| std::sync::Mutex::new(Vec::new()))
            .lock()
            .expect("source cleanup delete barrier mutex should not poison");
        assert!(
            !barriers
                .iter()
                .any(|barrier| barrier.bucket == bucket && barrier.object == object),
            "source cleanup delete barrier must be unique per object"
        );
        barriers.push(Arc::clone(&state));
        Self { state }
    }

    pub async fn wait_until_paused(&self) {
        tokio::time::timeout(StdDuration::from_secs(30), self.state.arrived.notified())
            .await
            .expect("source cleanup should reach the pre-delete barrier");
    }

    pub(crate) async fn wait_until_fence_pending(&self) {
        tokio::time::timeout(StdDuration::from_secs(30), self.state.fence_pending.notified())
            .await
            .expect("source cleanup should attempt the fixed mutation fence");
    }

    pub(crate) fn is_paused(&self) -> bool {
        self.state.is_paused.load(Ordering::Acquire)
    }

    pub fn release(&self) {
        self.state.release.notify_one();
    }
}

#[cfg(test)]
pub(crate) fn notify_source_cleanup_mutation_fence_pending(bucket: &str, object: &str) {
    let barrier = SOURCE_CLEANUP_DELETE_BARRIERS
        .get_or_init(|| std::sync::Mutex::new(Vec::new()))
        .lock()
        .expect("source cleanup delete barrier mutex should not poison")
        .iter()
        .find(|barrier| barrier.bucket == bucket && barrier.object == object)
        .cloned();
    if let Some(barrier) = barrier {
        barrier.fence_pending.notify_one();
    }
}

#[cfg(any(test, feature = "test-util"))]
impl Drop for SourceCleanupDeleteBarrier {
    fn drop(&mut self) {
        self.state.release.notify_one();
        let mut barriers = SOURCE_CLEANUP_DELETE_BARRIERS
            .get_or_init(|| std::sync::Mutex::new(Vec::new()))
            .lock()
            .expect("source cleanup delete barrier mutex should not poison");
        barriers.retain(|state| !Arc::ptr_eq(state, &self.state));
    }
}

#[cfg(any(test, feature = "test-util"))]
async fn pause_source_cleanup_before_delete(bucket: &str, object: &str) {
    let barrier = SOURCE_CLEANUP_DELETE_BARRIERS
        .get_or_init(|| std::sync::Mutex::new(Vec::new()))
        .lock()
        .expect("source cleanup delete barrier mutex should not poison")
        .iter()
        .find(|barrier| barrier.bucket == bucket && barrier.object == object)
        .cloned();
    if let Some(barrier) = barrier {
        barrier.is_paused.store(true, Ordering::Release);
        barrier.arrived.notify_one();
        barrier.release.notified().await;
    }
}

/// `transferred_tier_versions` lists the transitioned versions whose copy
/// settled as [`DataMovementCopy::Committed`]; see [`TransferredTierVersions`].
#[allow(clippy::too_many_arguments)]
pub(crate) async fn cleanup_source_entry_if_unchanged(
    set: Arc<SetDisks>,
    bucket: &str,
    object: &str,
    expected: &FileInfoVersions,
    allowed_missing: &[SourceCleanupVersionIdentity],
    transferred_tier_versions: &[SourceCleanupVersionIdentity],
    bucket_fence: SourceCleanupBucketFence<'_>,
    op_label: &str,
) -> std::result::Result<ObjectInfo, SourceCleanupError> {
    let cleanup_key = encode_dir_object(object);
    let source_guard = if bucket_fence
        .object_mutation_fence
        .is_some_and(SourceCleanupMutationFence::source_lock_covered)
    {
        None
    } else {
        let ns_lock = set.new_ns_lock(bucket, cleanup_key.as_str()).await?;
        Some(
            ns_lock
                .get_write_lock(get_lock_acquire_timeout())
                .await
                .map_err(Error::from)?,
        )
    };

    if bucket_fence
        .lifecycle_guard
        .is_some_and(rustfs_lock::NamespaceLockGuard::is_lock_lost)
    {
        return Err(SourceCleanupError::Storage(Error::other(format!(
            "{op_label}: bucket incarnation fence was lost before source cleanup"
        ))));
    }
    if bucket_fence
        .object_mutation_fence
        .is_some_and(SourceCleanupMutationFence::is_lock_lost)
    {
        return Err(SourceCleanupError::Storage(Error::other(format!(
            "{op_label}: object mutation fence was lost before source cleanup"
        ))));
    }

    ensure_source_cleanup_versions_unchanged(set.clone(), bucket, object, expected, allowed_missing, op_label).await?;

    #[cfg(any(test, feature = "test-util"))]
    pause_source_cleanup_before_delete(bucket, object).await;
    #[cfg(feature = "e2e-test-hooks")]
    e2e_barrier::wait(op_label, bucket, object, e2e_barrier::STAGE_BEFORE_SOURCE_CLEANUP)
        .await
        .map_err(|err| SourceCleanupError::Storage(Error::from(err)))?;

    let mut opts = ObjectOptions {
        delete_prefix: true,
        delete_prefix_object: true,
        data_movement: true,
        data_movement_transferred_tier_versions: TransferredTierVersions::new(transferred_tier_versions),
        no_lock: true,
        expected_bucket_incarnation_id: bucket_fence.expected_incarnation_id,
        ..Default::default()
    };
    if let Some(source_guard) = source_guard.as_ref() {
        opts.add_namespace_lock_guard(source_guard);
    }
    if let Some(object_mutation_fence) = bucket_fence.object_mutation_fence {
        object_mutation_fence.add_namespace_lock_fence(&mut opts);
    }
    if let Some(bucket_lifecycle_guard) = bucket_fence.lifecycle_guard {
        opts.add_bucket_lifecycle_lock_guard(bucket_lifecycle_guard);
    }
    if let Some(owner) = bucket_fence.metadata_owner {
        owner.attach_owner_to_object_options(&mut opts);
    }
    if let Some(signal) = bucket_fence.namespace_lock_lost_signal {
        opts.add_namespace_lock_lost_signal(signal);
    }
    let result = set.delete_object(bucket, cleanup_key.as_str(), opts).await;
    if result.is_ok() {
        crate::store::list_objects::observe_scanner_namespace_mutations(bucket, 1);
    }
    result.map_err(SourceCleanupError::from)
}

fn should_check_data_movement_resume_target(src_pool_idx: usize, target_pool_idx: usize) -> bool {
    target_pool_idx != src_pool_idx
}

async fn find_data_movement_target_info(
    store: &ECStore,
    target_pool_idx: usize,
    bucket: &str,
    object_info: &ObjectInfo,
) -> Result<Option<ObjectInfo>> {
    let opts = ObjectOptions {
        versioned: object_info.version_id.is_some(),
        version_id: Some(data_movement_exact_version_id(object_info.version_id)),
        no_lock: true,
        include_part_checksums: true,
        ..Default::default()
    };
    let object = encode_dir_object(object_info.name.as_str());

    let Some(pool) = store.pools.get(target_pool_idx) else {
        return Err(Error::other(format!(
            "data movement resume target pool {target_pool_idx} is out of range for {bucket}/{object}"
        )));
    };

    match pool.get_object_info(bucket, object.as_str(), &opts).await {
        Ok(target_info) => Ok(Some(target_info)),
        Err(err) if is_err_object_not_found(&err) || is_err_version_not_found(&err) => Ok(None),
        Err(err) => Err(err),
    }
}

/// The pool that already holds this exact source version, for a caller that
/// carries no decommission capacity owner: rebalance, and a decommission
/// without a capacity reservation. A run that stops after the target commit
/// and before the source cleanup leaves the version in both pools; without
/// this lookup the next run uploads every part again and learns of the copy
/// only when the create-only completion is refused. Only the strict identity
/// match settles here; the looser matches stay with the completion path. A
/// lookup that fails or finds no equivalent copy leaves the decision to the
/// normal path, which repeats the lookup and reports its own stage.
///
/// The caller removes the source on this answer, so the copy must also be on
/// a write quorum of the target set's drives. The object read behind the
/// identity match answers from read quorum; a copy held only there leaves the
/// decision to the normal path too, which needs a write quorum to start.
async fn find_equivalent_multipart_target(
    store: &ECStore,
    src_pool_idx: usize,
    bucket: &str,
    object_info: &ObjectInfo,
    new_multipart_opts: &ObjectOptions,
    compare_part_checksums: bool,
) -> Option<usize> {
    let target_pool_idx = store
        .select_data_movement_pool_idx(bucket, &object_info.name, -1, new_multipart_opts, false)
        .await
        .ok()?;
    if !should_check_data_movement_resume_target(src_pool_idx, target_pool_idx) {
        return None;
    }
    let target = find_data_movement_target_info(store, target_pool_idx, bucket, object_info)
        .await
        .ok()??;
    if !is_equivalent_data_movement_object_identity(object_info, &target, true, compare_part_checksums) {
        return None;
    }
    data_movement_target_has_write_quorum(store, target_pool_idx, bucket, &target)
        .await
        .ok()?
        .then_some(target_pool_idx)
}

async fn data_movement_target_has_write_quorum(
    store: &ECStore,
    pool_idx: usize,
    bucket: &str,
    target: &ObjectInfo,
) -> Result<bool> {
    let object = encode_dir_object(&target.name);
    let pool = store
        .pools
        .get(pool_idx)
        .ok_or_else(|| Error::other_with_context("unknown data movement target pool", format!("pool index {pool_idx}")))?;
    pool.get_disks_by_key(&object)
        .holds_version_on_write_quorum(bucket, &object, target.version_id.unwrap_or_else(uuid::Uuid::nil), target.data_dir)
        .await
}

pub(crate) fn decommission_system_record_kind(bucket: &str, object: &str) -> Option<&'static str> {
    let prefix = crate::core::pools::decommission_meta_record_prefix(bucket, object)?;
    // Specific labels refine diagnostics and incarnation checks, never the
    // scope of protection. Unknown records under a migrated root are live too.
    if let Some(kind) = crate::bucket::migration::legacy_iam_migration_record_kind(object) {
        return Some(kind);
    }
    match object {
        "config/config.json" => return Some("server configuration"),
        "config/tier-config.bin" => return Some("tier configuration"),
        _ => {}
    }
    for (prefix, kind) in [
        ("config/mfa/", "MFA"),
        ("config/iam/plugin-delegations/", "IAM plugin delegation"),
    ] {
        if object
            .strip_prefix(prefix)
            .is_some_and(|key| !key.is_empty() && !key.ends_with('/'))
        {
            return Some(kind);
        }
    }
    if let Some((_, file)) = crate::core::pools::decommission_bucket_metadata_path(bucket, object) {
        return Some(match file {
            crate::bucket::metadata::BUCKET_METADATA_FILE => "bucket metadata",
            crate::bucket::metadata::BUCKET_INCARNATION_FILE => "bucket incarnation",
            ".replication/resync.bin" => "replication resync",
            _ => prefix,
        });
    }
    Some(prefix)
}

/// A concurrent legacy import could create the same system record on two
/// pools with different modification times. A create-only PUT cannot replace
/// an older, unowned target. Refuse it before recording a capacity intent for
/// a write that cannot commit. This observation never authorizes source cleanup.
fn check_decommission_system_record(
    bucket: &str,
    source: &ObjectInfo,
    target: &ObjectInfo,
    source_pool: usize,
    target_pool: usize,
) -> Result<()> {
    if source_pool == target_pool {
        return Ok(());
    }
    let Some(record) = decommission_system_record_kind(bucket, &source.name) else {
        return Ok(());
    };

    // Proof on the source or a partial marker on the target cannot authorize
    // replacement. Leave genuine target ownership and upload takeover intact.
    if ![source, target]
        .into_iter()
        .all(|info| is_unversioned_data_movement_object(info) && !info.delete_marker)
    {
        return Ok(());
    }
    let can_replace =
        is_owned_data_movement_target(target) && source.mod_time.zip(target.mod_time).is_some_and(|(src, dst)| src > dst);
    let different_incarnation = record == "bucket incarnation" && (source.etag.is_none() || source.etag != target.etag);
    if different_incarnation
        || !(can_replace
            || is_superseding_unversioned_data_movement_object(source, target)
            || matches_data_movement_copy(source, target, data_movement_part_checksum_writer_enabled()))
    {
        let cause = Error::PreconditionFailed;
        return Err(data_movement_context_error(
            format!(
                "{cause}: {record} conflict between source pool {source_pool} and target pool {target_pool}. \
                 Keep both pools attached and collect decommission status and server logs \
                 for support before retrying. Do not edit system files."
            ),
            cause,
        ));
    }
    Ok(())
}

fn matches_data_movement_copy(source: &ObjectInfo, target: &ObjectInfo, compare_part_checksums: bool) -> bool {
    is_equivalent_data_movement_object_identity(source, target, true, compare_part_checksums)
        || (compare_part_checksums && is_legacy_data_movement_checksum_target(source, target))
        || is_data_movement_upload_takeover_target(source, target, compare_part_checksums)
}

fn is_live_system_record(bucket: &str, source: &ObjectInfo) -> bool {
    is_unversioned_data_movement_object(source)
        && !source.delete_marker
        && decommission_system_record_kind(bucket, &source.name).is_some()
}

/// The caller verified identity and write quorum. Neither a capacity reservation
/// nor bytes charged for other keys prove that this particular copy was moved.
/// Recheck the record itself even during cleanup, when there is no capacity owner.
async fn reconcile_system_record_copy(
    store: &ECStore,
    owner: Option<DecommissionCapacityOwner>,
    idx: usize,
    source: &ObjectInfo,
    target: &ObjectInfo,
    copy: DataMovementCopy,
) -> Result<()> {
    if copy == DataMovementCopy::Committed
        && !is_owned_data_movement_target(target)
        && !is_owned_data_movement_target(source)
        && !is_data_movement_upload_takeover_target(source, target, data_movement_part_checksum_writer_enabled())
    {
        return Err(Error::PreconditionFailed);
    }
    if let Some(owner) = owner
        && store.check_decommission_system_record_capacity(owner, idx).await?
    {
        // A verified copy or a newer native overwrite costs no new bytes. Settle
        // only this mutation on its original pool, always at the source size.
        let bytes = usize::try_from(source.size).map_err(|_| Error::other("system record has unknown source size"))?;
        store
            .reconcile_decommission_capacity_after_overwrite_resume(owner, idx, bytes, true)
            .await?;
    }
    Ok(())
}

/// A capacity plan only selects destinations for new bytes. It cannot hide
/// existing system records from reads or make a different pool authoritative.
/// Run under the fixed object fence both before admission and before cleanup.
async fn inspect_system_record_targets(
    store: &ECStore,
    source_pool: usize,
    bucket: &str,
    source: &ObjectInfo,
    owner: Option<DecommissionCapacityOwner>,
) -> Result<Option<DataMovementCopy>> {
    let mut existing = None;
    for idx in 0..store.pools.len() {
        if idx == source_pool {
            continue;
        }
        let Some(target) = find_data_movement_target_info(store, idx, bucket, source).await? else {
            continue;
        };
        check_decommission_system_record(bucket, source, &target, source_pool, idx)?;
        // Do not choose between independently published survivors, or
        // overwrite a delete marker under a live-record proof.
        if existing.is_some()
            || target.delete_marker
            || !is_unversioned_data_movement_object(&target)
            || store.is_pool_rebalancing(idx).await
        {
            return Err(Error::PreconditionFailed);
        }
        existing = Some((idx, target));
    }
    let Some((idx, target)) = existing else {
        return Ok(None);
    };
    store.pool_meta.read().await.ensure_system_record_target_eligible(idx)?;
    let copy = if matches_data_movement_copy(source, &target, data_movement_part_checksum_writer_enabled()) {
        DataMovementCopy::Committed
    } else if is_superseding_unversioned_data_movement_object(source, &target) {
        DataMovementCopy::Superseded
    } else {
        // Only an older migration-owned copy may be replaced in place.
        // Do not strand an interrupted write on a different pool.
        if let Some(owner) = owner {
            store.check_decommission_system_record_capacity(owner, idx).await?;
        }
        return Ok(None);
    };
    if !data_movement_target_has_write_quorum(store, idx, bucket, &target).await? {
        return Err(Error::ErasureWriteQuorum);
    }
    reconcile_system_record_copy(store, owner, idx, source, &target, copy).await?;
    Ok(Some(copy))
}

pub(crate) async fn verify_decommission_system_record_cleanup(
    store: &ECStore,
    source_pool: usize,
    bucket: &str,
    object: &str,
) -> Result<()> {
    let probe = ObjectInfo {
        bucket: bucket.to_owned(),
        name: object.to_owned(),
        ..Default::default()
    };
    let Some(source) = find_data_movement_target_info(store, source_pool, bucket, &probe).await? else {
        // A normal read can hide a dangling minority. Accept a clean
        // deletion only after the same exact disk check used for cleanup.
        let set = store.pools[source_pool].get_disks_by_key(object);
        if set.load_file_info_versions_exact(bucket, object).await?.is_none() {
            return Ok(());
        }
        return Err(Error::PreconditionFailed);
    };
    if source.delete_marker
        || inspect_system_record_targets(store, source_pool, bucket, &source, None)
            .await?
            .is_none()
    {
        // All pools answered, but the destination that justified cleanup
        // disappeared or no longer qualifies. A replay has no memory of that
        // observation and could republish the obsolete source as a new record.
        return Err(data_movement_context_error(
            format!(
                "System record changed before cleanup of source pool {source_pool}. Keep all pools attached and verify the surviving configuration before restarting decommission."
            ),
            Error::PreconditionFailed,
        ));
    }
    Ok(())
}

/// Inspect the exact version before admitting a target write. A retry can
/// inherit a settled copy from this reservation or from a canceled one.
pub(crate) async fn reconcile_existing_decommission_copy(
    store: &ECStore,
    target_pool_idx: usize,
    bucket: &str,
    source: &ObjectInfo,
    owner: DecommissionCapacityOwner,
) -> Result<Option<ObjectInfo>> {
    let Some(target) = find_data_movement_target_info(store, target_pool_idx, bucket, source).await? else {
        return Ok(None);
    };
    let system_record = is_live_system_record(bucket, source);
    if system_record {
        check_decommission_system_record(bucket, source, &target, owner.source_pool_index, target_pool_idx)?;
    }
    if !is_equivalent_data_movement_object_identity(source, &target, true, data_movement_part_checksum_writer_enabled()) {
        // A new winner appeared after the all-pool probe. Retry that probe
        // instead of reserving space for a conditional write that cannot win.
        if system_record && is_superseding_unversioned_data_movement_object(source, &target) {
            return Err(Error::PreconditionFailed);
        }
        return Ok(None);
    }
    if !data_movement_target_has_write_quorum(store, target_pool_idx, bucket, &target).await? {
        return Err(Error::ErasureWriteQuorum);
    }
    if system_record {
        reconcile_system_record_copy(store, Some(owner), target_pool_idx, source, &target, DataMovementCopy::Committed).await?;
    } else {
        store
            .reconcile_decommission_capacity_for_preexisting_target(owner, target_pool_idx, source, &target)
            .await?;
    }
    Ok(Some(target))
}

/// How a data-movement copy settled on its target pool.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DataMovementCopy {
    /// The target holds this exact source version, committed by this copy or
    /// found equivalent from an earlier attempt, so it also holds any remote
    /// tier tuple of the version.
    Committed,
    /// A newer unversioned object on the target replaced the source. The
    /// target holds no copy of the source and no reference to its remote tier
    /// object.
    Superseded,
}

#[allow(dead_code, reason = "resume adjudication asserted by this file's tests (backlog#1823)")]
fn resolve_data_movement_overwrite_resume_result(
    err: &Error,
    target_result: Result<Option<ObjectInfo>>,
    source: &ObjectInfo,
    src_pool_idx: usize,
    target_pool_idx: usize,
) -> Result<bool> {
    Ok(resolve_data_movement_overwrite_resume_copy(
        err,
        target_result,
        source,
        src_pool_idx,
        target_pool_idx,
        data_movement_part_checksum_writer_enabled(),
    )?
    .is_some())
}

#[cfg(test)]
pub(crate) fn resolve_data_movement_overwrite_resume_result_for(
    err: &Error,
    target_result: Result<Option<ObjectInfo>>,
    source: &ObjectInfo,
    src_pool_idx: usize,
    target_pool_idx: usize,
    compare_part_checksums: bool,
) -> Result<bool> {
    Ok(resolve_data_movement_overwrite_resume_copy(
        err,
        target_result,
        source,
        src_pool_idx,
        target_pool_idx,
        compare_part_checksums,
    )?
    .is_some())
}

fn resolve_data_movement_overwrite_resume_copy(
    err: &Error,
    target_result: Result<Option<ObjectInfo>>,
    source: &ObjectInfo,
    src_pool_idx: usize,
    target_pool_idx: usize,
    compare_part_checksums: bool,
) -> Result<Option<(DataMovementCopy, ObjectInfo)>> {
    if scanner_backlog::is_scanner_pause_backlog(&source.bucket, &source.name)
        || !should_check_data_movement_overwrite_resume(err)
        || !should_check_data_movement_resume_target(src_pool_idx, target_pool_idx)
    {
        return Ok(None);
    }

    let Some(target) = target_result? else {
        return Ok(None);
    };

    if matches_data_movement_copy(source, &target, compare_part_checksums) {
        return Ok(Some((DataMovementCopy::Committed, target)));
    }

    Ok(
        (matches!(err, Error::PreconditionFailed) && is_superseding_unversioned_data_movement_object(source, &target))
            .then_some((DataMovementCopy::Superseded, target)),
    )
}

#[derive(Clone, Copy)]
struct DataMovementOverwriteCapacity {
    owner: Option<DecommissionCapacityOwner>,
    expected_data_bytes: Option<usize>,
}

async fn should_treat_data_movement_overwrite_as_complete(
    store: &ECStore,
    pool_indices: (usize, usize),
    bucket: &str,
    object_info: &ObjectInfo,
    err: &Error,
    compare_part_checksums: bool,
    capacity: DataMovementOverwriteCapacity,
) -> Result<Option<DataMovementCopy>> {
    if !should_check_data_movement_overwrite_resume(err) {
        return Ok(None);
    }
    let (src_pool_idx, target_pool_idx) = pool_indices;

    let Some((copy, target)) = resolve_data_movement_overwrite_resume_copy(
        err,
        find_data_movement_target_info(store, target_pool_idx, bucket, object_info).await,
        object_info,
        src_pool_idx,
        target_pool_idx,
        compare_part_checksums,
    )?
    else {
        return Ok(None);
    };

    // A newer imported configuration is the only remaining authority after
    // cleanup. Prove it survives on write quorum even when it superseded the
    // source rather than being copied by this worker.
    let requires_write_quorum = match copy {
        DataMovementCopy::Committed => true,
        DataMovementCopy::Superseded => {
            // The winner of a racing create must obey the same incarnation
            // boundary as a record observed before admission.
            check_decommission_system_record(bucket, object_info, &target, src_pool_idx, target_pool_idx)?;
            !target.delete_marker
                && !object_info.delete_marker
                && decommission_system_record_kind(bucket, &object_info.name).is_some()
        }
    };
    if requires_write_quorum && !data_movement_target_has_write_quorum(store, target_pool_idx, bucket, &target).await? {
        return Err(Error::ErasureWriteQuorum);
    }
    if let Some(owner) = capacity.owner {
        if is_live_system_record(bucket, object_info) {
            reconcile_system_record_copy(store, Some(owner), target_pool_idx, object_info, &target, copy).await?;
            return Ok(Some(copy));
        }
        let expected_data_bytes = capacity
            .expected_data_bytes
            .ok_or_else(|| Error::other("equivalent data-movement target cannot reconcile unknown committed data size"))?;
        let preexisting_or_superseded = copy == DataMovementCopy::Superseded
            || is_owned_data_movement_target(&target)
            || is_owned_data_movement_target(object_info);
        store
            .reconcile_decommission_capacity_after_overwrite_resume(
                owner,
                target_pool_idx,
                expected_data_bytes,
                preexisting_or_superseded,
            )
            .await?;
    }
    Ok(Some(copy))
}

fn data_movement_part_stage_error(
    op_label: &str,
    stage: &str,
    bucket: &str,
    object: &str,
    part_number: usize,
    err: Error,
) -> Error {
    let rendered = format!("{op_label}: {stage} failed for {bucket}/{object} part {part_number}: {err}");
    if matches!(
        &err,
        Error::DecommissionCapacityBlocked { .. } | Error::DecommissionCapacityGateBusy { .. }
    ) || (stage == "put_object_part"
        && matches!(
            &err,
            Error::ErasureReadQuorum
                | Error::ErasureWriteQuorum
                | Error::InsufficientReadQuorum(_, _)
                | Error::InsufficientWriteQuorum(_, _)
        ))
    {
        return data_movement_context_error(rendered, err);
    }
    // A missing target part is not evidence that the source can be deleted.
    // Keep other part errors opaque to the source-cleanup classifiers.
    Error::other(rendered)
}

#[cfg(test)]
pub(crate) fn data_movement_part_stage_error_for_test(
    op_label: &str,
    stage: &str,
    bucket: &str,
    object: &str,
    part_number: usize,
    err: Error,
) -> Error {
    data_movement_part_stage_error(op_label, stage, bucket, object, part_number, err)
}

fn is_data_movement_part_read_error(err: &Error) -> bool {
    fn is_unexpected_eof(err: &std::io::Error) -> bool {
        err.kind() == std::io::ErrorKind::UnexpectedEof
            || err
                .get_ref()
                .and_then(|inner| inner.downcast_ref::<std::io::Error>())
                .is_some_and(is_unexpected_eof)
    }

    is_data_movement_source_read_error(err) || matches!(err, Error::Io(io_err) if is_unexpected_eof(io_err))
}

fn data_movement_part_upload_failure_stage(err: &Error) -> &'static str {
    if is_data_movement_part_read_error(err) {
        "read_part"
    } else {
        "put_object_part"
    }
}

#[cfg(test)]
pub(crate) async fn migrate_decommission_object(
    store: Arc<ECStore>,
    pool_idx: usize,
    bucket: String,
    rd: GetObjectReader,
    source_bucket_incarnation_id: Option<uuid::Uuid>,
    op_label: &str,
    capacity_owner: Option<DecommissionCapacityOwner>,
) -> Result<DataMovementCopy> {
    migrate_decommission_object_fenced(
        store,
        pool_idx,
        bucket,
        rd,
        source_bucket_incarnation_id.map(DecommissionCopyBucketFence::Incarnation),
        op_label,
        capacity_owner,
    )
    .await
}

pub(crate) enum DecommissionCopyBucketFence {
    Incarnation(uuid::Uuid),
    // The copy runs in its own task. Retain the lease even if the entry
    // future is dropped while cancellation is propagating to that task.
    Metadata(Arc<BucketIncarnationFenceGuard>),
}

pub(crate) async fn migrate_decommission_object_fenced(
    store: Arc<ECStore>,
    pool_idx: usize,
    bucket: String,
    rd: GetObjectReader,
    bucket_fence: Option<DecommissionCopyBucketFence>,
    op_label: &str,
    capacity_owner: Option<DecommissionCapacityOwner>,
) -> Result<DataMovementCopy> {
    let source = rd.object_info.clone();
    let mutation_fence = store
        .acquire_decommission_object_mutation_fence(&bucket, &source.name)
        .await?;
    let current = find_data_movement_target_info(store.as_ref(), pool_idx, &bucket, &source).await;
    #[cfg(test)]
    let current = crate::core::pools::decommission_test_wrap_result("source_recheck", &bucket, &source.name, 0, current);
    let current = current
        .map_err(|err| data_movement_source_read_error(&bucket, &source.name, err))?
        .ok_or(Error::FileNotFound)?;
    if source.data_dir != current.data_dir
        || source.inlined != current.inlined
        || !is_equivalent_data_movement_object_identity(&source, &current, true, false)
    {
        return Err(Error::FileNotFound);
    }

    let (source_bucket_incarnation_id, metadata_owner) = match bucket_fence {
        Some(DecommissionCopyBucketFence::Incarnation(id)) => (Some(id), None),
        Some(DecommissionCopyBucketFence::Metadata(owner)) => (None, Some(owner)),
        None => (None, None),
    };
    let lifecycle_loss = metadata_owner
        .as_ref()
        .and_then(|owner| owner.namespace_lock_guard())
        .and_then(crate::core::pools::decommission_lock_lost_signal);
    migrate_object_inner(
        store,
        pool_idx,
        bucket,
        rd,
        source_bucket_incarnation_id,
        op_label,
        lifecycle_loss,
        metadata_owner,
        capacity_owner,
        Some(mutation_fence),
    )
    .await
}

#[cfg(test)]
pub(crate) async fn migrate_object(
    store: Arc<ECStore>,
    pool_idx: usize,
    bucket: String,
    rd: GetObjectReader,
    source_bucket_incarnation_id: Option<uuid::Uuid>,
    op_label: &str,
) -> Result<DataMovementCopy> {
    migrate_object_with_lock_lost_signal(store, pool_idx, bucket, rd, source_bucket_incarnation_id, op_label, None).await
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn migrate_object_with_lock_lost_signal(
    store: Arc<ECStore>,
    pool_idx: usize,
    bucket: String,
    rd: GetObjectReader,
    source_bucket_incarnation_id: Option<uuid::Uuid>,
    op_label: &str,
    lock_lost_signal: Option<Arc<rustfs_lock::distributed_lock::LockLostSignal>>,
) -> Result<DataMovementCopy> {
    migrate_object_inner(
        store,
        pool_idx,
        bucket,
        rd,
        source_bucket_incarnation_id,
        op_label,
        lock_lost_signal,
        None,
        None,
        None,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn migrate_object_inner(
    store: Arc<ECStore>,
    pool_idx: usize,
    bucket: String,
    rd: GetObjectReader,
    source_bucket_incarnation_id: Option<uuid::Uuid>,
    op_label: &str,
    lock_lost_signal: Option<Arc<rustfs_lock::distributed_lock::LockLostSignal>>,
    metadata_owner: Option<Arc<BucketIncarnationFenceGuard>>,
    capacity_owner: Option<DecommissionCapacityOwner>,
    mutation_fence: Option<DecommissionFixedReadAnchor>,
) -> Result<DataMovementCopy> {
    async move {
        if scanner_backlog::is_scanner_pause_backlog(&bucket, &rd.object_info.name) {
            return Err(Error::other("scanner pause backlog requires native retirement handoff"));
        }
        let mut mutation_fence = mutation_fence;
        let object_info = rd.object_info.clone();
        let capacity_owner = capacity_owner.map(|owner| {
            let version_id = object_info.version_id.map(|version_id| version_id.to_string());
            let mutation_id = owner.mutation_id.unwrap_or_else(|| {
                decommission_capacity_mutation_id(
                    owner,
                    &bucket,
                    &object_info.name,
                    version_id.as_deref(),
                    object_info.delete_marker,
                    object_info.mod_time,
                )
            });
            owner.with_mutation_id(mutation_id)
        });
        if mutation_fence.is_some()
            && is_live_system_record(&bucket, &object_info)
            && let Some(copy) = inspect_system_record_targets(&store, pool_idx, &bucket, &object_info, capacity_owner).await?
        {
            return Ok(copy);
        }
        // Both PUT and multipart rebalance publication must serialize with
        // store-level deletes, even when neither physical set shares the fixed
        // lock domain. Decommission supplies its own read anchor at commit.
        let remote_tuple_publication_fence = store
            .acquire_remote_tuple_publication_fence(&bucket, pool_idx, &object_info, mutation_fence.is_none())
            .await?;
        let has_part_checksums = object_info
            .parts
            .iter()
            .any(|part| part.checksums.as_ref().is_some_and(|checksums| !checksums.is_empty()));

        let preserve_part_checksums = data_movement_part_checksum_writer_enabled();
        let capacity_expected_data_bytes = usize::try_from(object_info.size).ok();

        if should_use_multipart_data_movement(&object_info, has_part_checksums) {
            // The decommission object fence already covers the source/target
            // namespace for this migration. Acquiring the synthetic multipart
            // fence while holding that read lock deadlocks local lock domains;
            // retain the extra fence only for callers without the outer fence.
            let multipart_mutation_fence = match (capacity_owner, mutation_fence.is_some()) {
                (Some(owner), false) => Some(store.acquire_decommission_multipart_mutation_fence(owner).await?),
                _ => None,
            };
            let mut new_multipart_opts = data_movement_new_multipart_opts(&object_info, pool_idx);
            if let Some(capacity_owner) = capacity_owner {
                capacity_owner.apply_to(&mut new_multipart_opts);
            }
            new_multipart_opts.expected_bucket_incarnation_id = source_bucket_incarnation_id;
            if let Some(signal) = lock_lost_signal.as_ref() {
                new_multipart_opts.add_namespace_lock_lost_signal(Arc::clone(signal));
            }
            if let Some(fence) = multipart_mutation_fence.as_ref() {
                fence.add_namespace_lock_fence(&mut new_multipart_opts);
            }
            if let Some(owner) = capacity_owner {
                let existing_target_pool_idx = store
                    .select_data_movement_pool_idx(&bucket, &object_info.name, -1, &new_multipart_opts, false)
                    .await?;
                if existing_target_pool_idx != pool_idx
                    && reconcile_existing_decommission_copy(
                        store.as_ref(),
                        existing_target_pool_idx,
                        &bucket,
                        &object_info,
                        owner,
                    )
                    .await?
                    .is_some()
                {
                    info!(
                        "{op_label}: multipart upload restart reconciled equivalent target for {}/{}",
                        bucket.as_str(),
                        object_info.name.as_str()
                    );
                    return Ok(DataMovementCopy::Committed);
                }
                let mut cleanup_opts = data_movement_abort_opts(
                    &object_info,
                    pool_idx,
                    source_bucket_incarnation_id,
                    lock_lost_signal.as_ref(),
                    capacity_owner,
                );
                if let Some(anchor) = mutation_fence.as_ref() {
                    anchor.guard().add_namespace_lock_fence(&mut cleanup_opts);
                }
                if let Some(fence) = multipart_mutation_fence.as_ref() {
                    fence.add_namespace_lock_fence(&mut cleanup_opts);
                }
                for target_pool_idx in store.decommission_capacity_cleanup_target_indices(owner).await? {
                    store
                        .reconcile_multipart_uploads_for_data_movement(
                            target_pool_idx,
                            &bucket,
                            &object_info.name,
                            &data_movement_upload_identity(&object_info),
                            &cleanup_opts,
                        )
                        .await
                        .map_err(|err| {
                            data_movement_stage_error(
                                op_label,
                                "reconcile_multipart_upload",
                                bucket.as_str(),
                                object_info.name.as_str(),
                                err,
                            )
                        })?;
                }
            } else if let Some(target_pool_idx) = find_equivalent_multipart_target(
                store.as_ref(),
                pool_idx,
                &bucket,
                &object_info,
                &new_multipart_opts,
                preserve_part_checksums,
            )
            .await
            {
                info!(
                    event = EVENT_DATA_MOVEMENT_EQUIVALENT_TARGET,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_DATA_MOVEMENT,
                    result = "skipped",
                    operation = op_label,
                    bucket = bucket.as_str(),
                    object = object_info.name.as_str(),
                    target_pool = target_pool_idx,
                    "data movement multipart copy skipped for an equivalent target"
                );
                return Ok(DataMovementCopy::Committed);
            }
            let (res, target_pool_idx, expected_bucket_incarnation_id) = match store
                .handle_new_multipart_upload_with_pool_idx(
                    &bucket,
                    &object_info.name,
                    &new_multipart_opts,
                    mutation_fence.as_ref().map(DecommissionFixedReadAnchor::guard),
                )
                .await
            {
                Ok(res) => res,
                Err(err) => {
                    log_data_movement_stage_error(
                        op_label,
                        "new_multipart_upload",
                        bucket.as_str(),
                        object_info.name.as_str(),
                        &err,
                    );
                    return Err(data_movement_stage_error(
                        op_label,
                        "new_multipart_upload",
                        bucket.as_str(),
                        object_info.name.as_str(),
                        err,
                    ));
                }
            };
            let abort_multipart_flag = new_multipart_abort_flag();
            let multipart_result: Result<DataMovementCopy> = async {
                let mut parts = vec![CompletePart::default(); object_info.parts.len()];
                let reader = Arc::new(Mutex::new(rd.stream));
                for (i, part) in object_info.parts.iter().enumerate() {
                    let part_size = i64::try_from(part.size).map_err(|_| {
                        data_movement_part_stage_error(
                            op_label,
                            "prepare_part",
                            bucket.as_str(),
                            object_info.name.as_str(),
                            part.number,
                            Error::other("part size overflow"),
                        )
                    })?;
                    let part_actual_size = if part.actual_size == 0 { part_size } else { part.actual_size };
                    let index = decode_part_index(part.index.as_ref());
                    let mut data =
                        put_obj_reader_from_part_stream(reader.clone(), part_size, part_actual_size, index).map_err(|err| {
                            data_movement_part_stage_error(
                                op_label,
                                "prepare_part",
                                bucket.as_str(),
                                object_info.name.as_str(),
                                part.number,
                                err,
                            )
                        })?;
                    let mut part_opts = ObjectOptions {
                        part_number: Some(part.number),
                        preserve_etag: (!part.etag.is_empty()).then(|| part.etag.clone()),
                        data_movement: true,
                        src_pool_idx: pool_idx,
                        expected_bucket_incarnation_id,
                        ..Default::default()
                    };
                    if let Some(capacity_owner) = capacity_owner {
                        capacity_owner.apply_to(&mut part_opts);
                    }
                    if let Some(signal) = lock_lost_signal.as_ref() {
                        part_opts.add_namespace_lock_lost_signal(Arc::clone(signal));
                    }
                    if let Some(fence) = multipart_mutation_fence.as_ref() {
                        fence.add_namespace_lock_fence(&mut part_opts);
                    }
                    let pi = match store
                        .put_object_part_for_data_movement(
                            target_pool_idx,
                            &bucket,
                            &object_info.name,
                            &res.upload_id,
                            &mut data,
                            &part_opts,
                        )
                        .await
                    {
                        Ok(pi) => pi,
                        Err(err) => {
                            match classify_data_movement_stage_error_severity(&err) {
                                DataMovementStageErrorSeverity::RetryableTargetCapacityGateBusy { .. } => {
                                    log_data_movement_stage_error(
                                        op_label,
                                        "put_object_part",
                                        bucket.as_str(),
                                        object_info.name.as_str(),
                                        &err,
                                    );
                                }
                                DataMovementStageErrorSeverity::Error => {
                                    error!("{op_label}: put_object_part {i} err {:?}", &err);
                                }
                            }
                            let stage = data_movement_part_upload_failure_stage(&err);
                            return Err(data_movement_part_stage_error(
                                op_label,
                                stage,
                                bucket.as_str(),
                                object_info.name.as_str(),
                                part.number,
                                err,
                            ));
                        }
                    };

                    parts[i] = CompletePart {
                        part_num: pi.part_num,
                        etag: pi.etag,
                        ..Default::default()
                    };
                }

                #[cfg(feature = "e2e-test-hooks")]
                e2e_barrier::wait(
                    op_label,
                    bucket.as_str(),
                    object_info.name.as_str(),
                    e2e_barrier::STAGE_BEFORE_TARGET_COMMIT,
                )
                .await
                .map_err(|err| {
                    data_movement_stage_error(
                        op_label,
                        "complete_multipart_upload",
                        bucket.as_str(),
                        object_info.name.as_str(),
                        Error::from(err),
                    )
                })?;
                let mut complete_multipart_opts =
                    data_movement_complete_multipart_opts(&object_info, pool_idx, preserve_part_checksums).map_err(|err| {
                        data_movement_stage_error(
                            op_label,
                            "prepare_complete_multipart",
                            bucket.as_str(),
                            object_info.name.as_str(),
                            err,
                        )
                    })?;
                if let Some(capacity_owner) = capacity_owner {
                    capacity_owner.apply_to(&mut complete_multipart_opts);
                }
                complete_multipart_opts.expected_bucket_incarnation_id = expected_bucket_incarnation_id;
                if let Some(owner) = metadata_owner.as_ref() {
                    Arc::clone(owner).attach_owner_to_object_options(&mut complete_multipart_opts);
                }
                if let Some(signal) = lock_lost_signal.as_ref() {
                    complete_multipart_opts.add_namespace_lock_lost_signal(Arc::clone(signal));
                }
                if let Some(fence) = multipart_mutation_fence.as_ref() {
                    fence.add_namespace_lock_fence(&mut complete_multipart_opts);
                }
                let remote_tuple_publication_fence = match mutation_fence.take() {
                    Some(anchor) => remote_tuple_publication_fence.under_fixed_read_anchor(anchor)?,
                    None => remote_tuple_publication_fence,
                };
                if let Err(err) = store
                    .clone()
                    .complete_multipart_upload_for_data_movement_with_publication_fence(
                        target_pool_idx,
                        &bucket,
                        &object_info.name,
                        &res.upload_id,
                        parts,
                        &complete_multipart_opts,
                        remote_tuple_publication_fence,
                    )
                    .await
                {
                    if let Some(copy) = should_treat_data_movement_overwrite_as_complete(
                        store.as_ref(),
                        (pool_idx, target_pool_idx),
                        bucket.as_str(),
                        &object_info,
                        &err,
                        preserve_part_checksums,
                        DataMovementOverwriteCapacity {
                            owner: capacity_owner,
                            expected_data_bytes: capacity_expected_data_bytes,
                        },
                    )
                    .await?
                    {
                        info!(
                            "{op_label}: complete_multipart_upload overwrite resolved by equivalent target for {}/{}",
                            bucket.as_str(),
                            object_info.name.as_str()
                        );
                        return Ok(copy);
                    }

                    log_data_movement_stage_error(
                        op_label,
                        "complete_multipart_upload",
                        bucket.as_str(),
                        object_info.name.as_str(),
                        &err,
                    );
                    return Err(data_movement_stage_error(
                        op_label,
                        "complete_multipart_upload",
                        bucket.as_str(),
                        object_info.name.as_str(),
                        err,
                    ));
                }

                mark_multipart_upload_completed(&abort_multipart_flag);
                Ok(DataMovementCopy::Committed)
            }
            .await;

            if let Ok(copy) = multipart_result
                && should_abort_multipart_upload(&abort_multipart_flag)
            {
                let mut abort_opts = data_movement_abort_opts(
                    &object_info,
                    pool_idx,
                    expected_bucket_incarnation_id,
                    lock_lost_signal.as_ref(),
                    capacity_owner,
                );
                if let Some(anchor) = mutation_fence.as_ref() {
                    anchor.guard().add_namespace_lock_fence(&mut abort_opts);
                }
                if let Some(fence) = multipart_mutation_fence.as_ref() {
                    fence.add_namespace_lock_fence(&mut abort_opts);
                }
                let abort_result = store
                    .abort_multipart_upload_for_data_movement(
                        target_pool_idx,
                        &bucket,
                        &object_info.name,
                        &res.upload_id,
                        &abort_opts,
                    )
                    .await;
                match abort_result {
                    Ok(()) => return Ok(copy),
                    Err(abort_err) if is_err_invalid_upload_id(&abort_err) => {
                        if let Some(copy) = should_treat_data_movement_overwrite_as_complete(
                            store.as_ref(),
                            (pool_idx, target_pool_idx),
                            bucket.as_str(),
                            &object_info,
                            &abort_err,
                            preserve_part_checksums,
                            DataMovementOverwriteCapacity {
                                owner: capacity_owner,
                                expected_data_bytes: capacity_expected_data_bytes,
                            },
                        )
                        .await?
                        {
                            return Ok(copy);
                        }
                        return Err(data_movement_stage_error(
                            op_label,
                            "verify_superseded_multipart",
                            bucket.as_str(),
                            object_info.name.as_str(),
                            abort_err,
                        ));
                    }
                    Err(abort_err) => {
                        let gate_busy = matches!(
                            classify_data_movement_stage_error_severity(&abort_err),
                            DataMovementStageErrorSeverity::RetryableTargetCapacityGateBusy { .. }
                        );
                        if gate_busy {
                            log_data_movement_stage_error(
                                op_label,
                                "abort_superseded_multipart",
                                bucket.as_str(),
                                object_info.name.as_str(),
                                &abort_err,
                            );
                        } else {
                            error!(
                                event = EVENT_DATA_MOVEMENT_MULTIPART_ABORT_FAILED,
                                component = LOG_COMPONENT_ECSTORE,
                                subsystem = LOG_SUBSYSTEM_DATA_MOVEMENT,
                                result = "error",
                                operation = op_label,
                                error = ?abort_err,
                                "data movement multipart abort failed"
                            );
                        }
                        schedule_data_movement_multipart_abort_cleanup(
                            store.clone(),
                            target_pool_idx,
                            bucket.clone(),
                            object_info.name.clone(),
                            res.upload_id.clone(),
                            abort_opts,
                            op_label,
                            gate_busy,
                        );
                        return Err(data_movement_stage_error(
                            op_label,
                            "abort_superseded_multipart",
                            bucket.as_str(),
                            object_info.name.as_str(),
                            abort_err,
                        ));
                    }
                }
            }

            if let Err(primary_err) = multipart_result {
                if should_abort_multipart_upload(&abort_multipart_flag) {
                    #[cfg(all(test, feature = "test-util"))]
                    pause_data_movement_multipart_before_abort(&bucket, &object_info.name).await;
                    let mut abort_opts = data_movement_abort_opts(
                        &object_info,
                        pool_idx,
                        expected_bucket_incarnation_id,
                        lock_lost_signal.as_ref(),
                        capacity_owner,
                    );
                    if let Some(anchor) = mutation_fence.as_ref() {
                        anchor.guard().add_namespace_lock_fence(&mut abort_opts);
                    }
                    if let Some(fence) = multipart_mutation_fence.as_ref() {
                        fence.add_namespace_lock_fence(&mut abort_opts);
                    }
                    return match store
                        .abort_multipart_upload_for_data_movement(
                            target_pool_idx,
                            &bucket,
                            &object_info.name,
                            &res.upload_id,
                            &abort_opts,
                        )
                        .await
                    {
                        Ok(()) => Err(primary_err),
                        Err(abort_err) => {
                            let gate_busy = matches!(
                                classify_data_movement_stage_error_severity(&abort_err),
                                DataMovementStageErrorSeverity::RetryableTargetCapacityGateBusy { .. }
                            );
                            log_data_movement_stage_error(
                                op_label,
                                "abort_multipart_upload",
                                bucket.as_str(),
                                object_info.name.as_str(),
                                &abort_err,
                            );
                            schedule_data_movement_multipart_abort_cleanup(
                                store.clone(),
                                target_pool_idx,
                                bucket.clone(),
                                object_info.name.clone(),
                                res.upload_id.clone(),
                                abort_opts,
                                op_label,
                                gate_busy,
                            );
                            Err(resolve_data_movement_abort_result(
                                op_label,
                                bucket.as_str(),
                                object_info.name.as_str(),
                                res.upload_id.as_str(),
                                primary_err,
                                abort_err,
                            ))
                        }
                    };
                }
                return Err(primary_err);
            }

            return multipart_result;
        }

        let mut data = data_movement_put_object_reader(bucket.as_str(), &object_info, rd, op_label)?;

        let mut put_opts = data_movement_put_object_opts(&object_info, pool_idx);
        if let Some(capacity_owner) = capacity_owner {
            capacity_owner.apply_to(&mut put_opts);
        }
        put_opts.expected_bucket_incarnation_id = source_bucket_incarnation_id;
        if let Some(owner) = metadata_owner {
            owner.attach_owner_to_object_options(&mut put_opts);
        }
        if let Some(signal) = lock_lost_signal {
            put_opts.add_namespace_lock_lost_signal(signal);
        }
        let remote_tuple_publication_fence = match mutation_fence.take() {
            Some(anchor) => remote_tuple_publication_fence.under_fixed_read_anchor(anchor)?,
            None => remote_tuple_publication_fence,
        };
        let (target_pool_idx, put_result) = store
            .put_object_for_data_movement_with_publication_fence(
                &bucket,
                &object_info.name,
                &mut data,
                &put_opts,
                remote_tuple_publication_fence,
            )
            .await
            .map_err(|err| data_movement_stage_error(op_label, "prepare_put_object", &bucket, &object_info.name, err))?;
        if let Err(err) = put_result {
            if let Some(copy) = should_treat_data_movement_overwrite_as_complete(
                store.as_ref(),
                (pool_idx, target_pool_idx),
                bucket.as_str(),
                &object_info,
                &err,
                preserve_part_checksums,
                DataMovementOverwriteCapacity {
                    owner: capacity_owner,
                    expected_data_bytes: capacity_expected_data_bytes,
                },
            )
            .await?
            {
                info!(
                    "{op_label}: put_object overwrite resolved by equivalent target for {}/{}",
                    bucket.as_str(),
                    object_info.name.as_str()
                );
                return Ok(copy);
            }

            log_data_movement_stage_error(op_label, "put_object", bucket.as_str(), object_info.name.as_str(), &err);
            return Err(data_movement_stage_error(
                op_label,
                "put_object",
                bucket.as_str(),
                object_info.name.as_str(),
                err,
            ));
        }

        Ok(DataMovementCopy::Committed)
    }
    .boxed()
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn protected_decommission_retry_requires_target_write_quorum() {
        use crate::storage_api_contracts::bucket::{BucketOperations as _, MakeBucketOptions};
        use crate::storage_api_contracts::object::ObjectIO as _;

        let (_dirs, store, _peer) =
            Box::pin(crate::services::rebalance::test_two_pool_stores_with_isolated_node_contexts(None)).await;
        let bucket = "protected-decommission-quorum";
        let object = "object";
        Box::pin(store.make_bucket(bucket, &MakeBucketOptions::default()))
            .await
            .expect("create bucket");
        let incarnation = store.bucket_incarnation_id(bucket).await.expect("bucket incarnation");
        let pool = &store.pools[1];
        let set = pool.get_disks_by_key(object);
        let disks = set.disk_inventory().await;
        assert_eq!(disks.len(), 2);
        Box::pin(pool.put_object(
            bucket,
            object,
            &mut PutObjReader::from_vec(b"protected".to_vec()),
            &ObjectOptions {
                expected_bucket_incarnation_id: Some(incarnation),
                shard_integrity_write_mode: Some(crate::object_api::ShardIntegrityWriteMode::Protected),
                ..Default::default()
            },
        ))
        .await
        .expect("commit on both target disks");
        let version = pool
            .get_object_info(bucket, object, &ObjectOptions::default())
            .await
            .expect("published version");
        let adjudicate = || {
            should_treat_data_movement_overwrite_as_complete(
                &store,
                (0, 1),
                bucket,
                &version,
                &Error::PreconditionFailed,
                true,
                DataMovementOverwriteCapacity {
                    owner: None,
                    expected_data_bytes: Some(9),
                },
            )
        };
        set.disks.write().await[1] = None;
        assert!(
            find_data_movement_target_info(&store, 1, bucket, &version)
                .await
                .expect("read quorum")
                .is_some()
        );
        assert_eq!(adjudicate().await, Err(Error::ErasureWriteQuorum));
        set.disks.write().await[1] = disks[1].clone();
        assert_eq!(adjudicate().await, Ok(Some(DataMovementCopy::Committed)));
    }

    #[tokio::test]
    async fn issue_11024_unowned_system_record_after_conditional_put_rejection() {
        use crate::core::pools::{
            DecommissionErasureLayout, DecommissionPoolCapacityInfo, set_decommission_capacity_info_overrides_for_test,
        };
        use crate::storage_api_contracts::object::ObjectIO as _;

        let (_dirs, store, _peer) =
            Box::pin(crate::services::rebalance::test_two_pool_stores_with_isolated_node_contexts(None)).await;
        let bucket = crate::disk::RUSTFS_META_BUCKET;
        let key = "config/iam/format.json";
        let layout = DecommissionErasureLayout { data: 1, parity: 0 };
        set_decommission_capacity_info_overrides_for_test(
            store.id,
            vec![vec![
                DecommissionPoolCapacityInfo::for_test(0, layout, 0, 64 << 20, 64 << 20),
                DecommissionPoolCapacityInfo::for_test(1, layout, 1 << 30, 1 << 30, 0),
            ]],
        );
        Box::pin(store.save_current_pool_meta_for_decommission_start(&[0], Vec::new()))
            .await
            .expect("activate a reservation");
        let reservation = store.pool_meta.read().await.pools[0]
            .decommission
            .as_ref()
            .and_then(|info| info.capacity_reservation.clone())
            .expect("active reservation");
        let owner = DecommissionCapacityOwner {
            source_pool_index: 0,
            operation_id: reservation.operation_id,
            generation: reservation.generation,
            owner_nonce: reservation.owner_nonce,
            mutation_id: Some(uuid::Uuid::new_v4()),
        };
        Box::pin(store.pools[1].put_object(
            bucket,
            key,
            &mut PutObjReader::from_vec(b"native".to_vec()),
            &ObjectOptions::default(),
        ))
        .await
        .expect("a native writer wins the conditional race");
        let source = store.pools[1]
            .get_object_info(bucket, key, &ObjectOptions::default())
            .await
            .expect("identical source fields");
        assert!(!is_owned_data_movement_target(&source));

        // A rejected create has released its own new intent. Neither a
        // capacity error nor a successful overwrite is a safe outcome.
        let result = should_treat_data_movement_overwrite_as_complete(
            &store,
            (0, 1),
            bucket,
            &source,
            &Error::PreconditionFailed,
            true,
            DataMovementOverwriteCapacity {
                owner: Some(owner),
                expected_data_bytes: Some(6),
            },
        )
        .await;
        assert_eq!(result, Err(Error::PreconditionFailed));
    }

    #[tokio::test]
    async fn issue_11024_superseding_system_config_requires_target_write_quorum() {
        use crate::storage_api_contracts::object::ObjectIO as _;

        let (_dirs, store, _peer) =
            Box::pin(crate::services::rebalance::test_two_pool_stores_with_isolated_node_contexts(None)).await;
        let bucket = crate::disk::RUSTFS_META_BUCKET;
        let pool = &store.pools[1];
        let now = OffsetDateTime::now_utc();
        for (key, protected) in [
            ("config/iam/groups/team/members.json", true),
            ("buckets/interop/.metadata.bin", true),
            ("buckets/interop/.bucket-incarnation", true),
            ("buckets/interop/.replication/resync.bin", true),
            ("config/config.json", true),
            ("config/tier-config.bin", true),
            ("config/mfa/person/totp.json", true),
            ("config/iam/plugin-delegations/v1/app/owner.json", true),
            ("config/unrelated.json", true),
            ("config/kms_config.json", true),
            ("buckets/interop/hourly-lifecycle/settings.json", true),
            ("s3tables/catalog/tables/orders/@latest", true),
            ("s3vectors/catalog/indexes/photos/@latest", true),
            ("ilm/tier-delete-journal/entry.json", true),
            ("config-other/unrelated.json", false),
        ] {
            verify_decommission_system_record_cleanup(&store, 0, bucket, key)
                .await
                .expect("a cleanly deleted source requires no target proof");
            let set = pool.get_disks_by_key(key);
            let disks = set.disk_inventory().await;
            assert_eq!(disks.len(), 2);
            let published = Box::pin(pool.put_object(
                bucket,
                key,
                &mut PutObjReader::from_vec(b"newer".to_vec()),
                &ObjectOptions {
                    mod_time: Some(now),
                    ..Default::default()
                },
            ))
            .await
            .expect("publish the newer target");
            let source = ObjectInfo {
                bucket: bucket.to_owned(),
                name: key.to_owned(),
                mod_time: Some(now - time::Duration::SECOND),
                etag: published.etag,
                ..Default::default()
            };
            if key.ends_with(crate::bucket::metadata::BUCKET_INCARNATION_FILE) {
                let conflicting = ObjectInfo {
                    etag: Some("prior-incarnation".to_owned()),
                    ..source.clone()
                };
                let error = should_treat_data_movement_overwrite_as_complete(
                    &store,
                    (0, 1),
                    bucket,
                    &conflicting,
                    &Error::PreconditionFailed,
                    true,
                    DataMovementOverwriteCapacity {
                        owner: None,
                        expected_data_bytes: None,
                    },
                )
                .await
                .expect_err("a racing native write cannot replace the bucket incarnation");
                assert!(matches!(data_movement_stage_source(&error), Some(Error::PreconditionFailed)));
            }
            let adjudicate = || {
                should_treat_data_movement_overwrite_as_complete(
                    &store,
                    (0, 1),
                    bucket,
                    &source,
                    &Error::PreconditionFailed,
                    true,
                    DataMovementOverwriteCapacity {
                        owner: None,
                        expected_data_bytes: None,
                    },
                )
            };
            set.disks.write().await[1] = None;
            assert!(
                find_data_movement_target_info(&store, 1, bucket, &source)
                    .await
                    .expect("read quorum")
                    .is_some(),
                "{key}"
            );
            if protected {
                assert_eq!(adjudicate().await, Err(Error::ErasureWriteQuorum), "{key}");
            } else {
                assert_eq!(adjudicate().await, Ok(Some(DataMovementCopy::Superseded)), "{key}");
            }
            set.disks.write().await[1] = disks[1].clone();
            assert_eq!(adjudicate().await, Ok(Some(DataMovementCopy::Superseded)), "{key}");
        }
    }

    #[test]
    fn data_movement_retains_source_shard_integrity_mode() {
        use crate::object_api::ShardIntegrityWriteMode;
        let mut source = ObjectInfo::default();
        for mode in [ShardIntegrityWriteMode::Legacy, ShardIntegrityWriteMode::Protected] {
            if mode == ShardIntegrityWriteMode::Protected {
                // A declaration selects protected I/O; the source reader still
                // rejects this deliberately incomplete descriptor before commit.
                rustfs_utils::http::insert_str(
                    Arc::make_mut(&mut source.user_defined),
                    rustfs_filemeta::shard_integrity::SUFFIX_SHARD_INTEGRITY,
                    "invalid".to_owned(),
                );
            }
            let put = data_movement_put_object_opts(&source, 0);
            let multipart = data_movement_new_multipart_opts(&source, 0);
            assert_eq!(put.shard_integrity_write_mode, Some(mode));
            assert_eq!(multipart.shard_integrity_write_mode, Some(mode));
        }
    }
    use crate::bucket::replication::{ReplicationStatusType, VersionPurgeStatusType};
    use rustfs_filemeta::metadata_keys;
    use rustfs_rio::{Checksum, ChecksumType};
    use std::collections::HashMap;
    use std::io::Cursor;
    use std::sync::atomic::AtomicUsize;
    use time::OffsetDateTime;
    use tokio::io::AsyncReadExt;
    use uuid::Uuid;

    struct MaxReadRequestReader {
        remaining: u64,
        max_request: usize,
        largest_request: Arc<AtomicUsize>,
    }

    impl MaxReadRequestReader {
        fn new(remaining: u64, max_request: usize, largest_request: Arc<AtomicUsize>) -> Self {
            Self {
                remaining,
                max_request,
                largest_request,
            }
        }
    }

    impl AsyncRead for MaxReadRequestReader {
        fn poll_read(mut self: Pin<&mut Self>, _cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
            let requested = buf.remaining();
            self.largest_request.fetch_max(requested, Ordering::Relaxed);
            if requested > self.max_request {
                return Poll::Ready(Err(std::io::Error::other(format!("oversized read request: {requested}"))));
            }
            if self.remaining == 0 || requested == 0 {
                return Poll::Ready(Ok(()));
            }

            let read = requested.min(usize::try_from(self.remaining).unwrap_or(usize::MAX));
            let target = buf.initialize_unfilled_to(read);
            target.fill(b'x');
            buf.advance(read);
            self.remaining = self.remaining.saturating_sub(u64::try_from(read).unwrap_or(u64::MAX));
            Poll::Ready(Ok(()))
        }
    }

    fn assert_data_movement_metadata_equivalent(source: &ObjectInfo, target: &ObjectInfo) {
        assert_eq!(source.version_id, target.version_id);
        assert_eq!(source.etag, target.etag);
        assert_eq!(source.size, target.size);
        assert_eq!(effective_actual_size(source), effective_actual_size(target));
        assert_eq!(source.mod_time, target.mod_time);
        assert_eq!(source.user_defined, target.user_defined);
        assert_eq!(source.storage_class, target.storage_class);
        assert_eq!(source.checksum, target.checksum);
        assert_eq!(source.replication_status_internal, target.replication_status_internal);
        assert_eq!(source.replication_status, target.replication_status);
        assert_eq!(source.version_purge_status_internal, target.version_purge_status_internal);
        assert_eq!(source.version_purge_status, target.version_purge_status);
        assert_eq!(
            source.user_defined.get(metadata_keys::OBJECT_LOCK_MODE),
            target.user_defined.get(metadata_keys::OBJECT_LOCK_MODE)
        );
        assert_eq!(
            source.user_defined.get(metadata_keys::OBJECT_LOCK_RETAIN_UNTIL_DATE),
            target.user_defined.get(metadata_keys::OBJECT_LOCK_RETAIN_UNTIL_DATE)
        );
        assert_eq!(
            source.user_defined.get(metadata_keys::OBJECT_LOCK_LEGAL_HOLD),
            target.user_defined.get(metadata_keys::OBJECT_LOCK_LEGAL_HOLD)
        );
        assert_eq!(source.parts.len(), target.parts.len());
        for (source_part, target_part) in source.parts.iter().zip(target.parts.iter()) {
            assert_eq!(source_part.number, target_part.number);
            assert_eq!(source_part.etag, target_part.etag);
            assert_eq!(source_part.size, target_part.size);
            assert_eq!(source_part.actual_size, target_part.actual_size);
            assert_eq!(source_part.checksums, target_part.checksums);
        }
    }

    fn cleanup_test_file_info(name: &str, version_id: Uuid, metadata_value: &str) -> FileInfo {
        FileInfo {
            name: name.to_string(),
            version_id: Some(version_id),
            size: 128,
            mod_time: Some(OffsetDateTime::UNIX_EPOCH),
            data_dir: Some(Uuid::from_u128(100)),
            checksum: Some(Bytes::from_static(b"object-checksum")),
            metadata: HashMap::from([
                ("etag".to_string(), "etag-value".to_string()),
                ("x-amz-meta-key".to_string(), metadata_value.to_string()),
            ]),
            parts: vec![ObjectPartInfo {
                number: 1,
                etag: "part-etag".to_string(),
                size: 128,
                actual_size: 128,
                mod_time: Some(OffsetDateTime::UNIX_EPOCH),
                checksums: Some(HashMap::from([(ChecksumType::CRC32C.to_string(), "part-checksum".to_string())])),
                ..Default::default()
            }],
            ..Default::default()
        }
    }

    fn cleanup_test_versions(versions: Vec<FileInfo>) -> FileInfoVersions {
        FileInfoVersions {
            name: "object.txt".to_string(),
            versions,
            ..Default::default()
        }
    }

    #[test]
    fn test_source_cleanup_version_identities_accept_same_versions_out_of_order() {
        let first = cleanup_test_file_info("object.txt", Uuid::from_u128(1), "first");
        let second = cleanup_test_file_info("object.txt", Uuid::from_u128(2), "second");
        let expected = cleanup_test_versions(vec![first.clone(), second.clone()]);
        let current = cleanup_test_versions(vec![second, first]);

        assert!(source_cleanup_versions_match_with_allowed_missing(&expected, &current, &[]));
    }

    #[test]
    fn test_rebalance_entry_cleanup_preflight_rejects_changed_source_metadata() {
        let expected = cleanup_test_versions(vec![cleanup_test_file_info("object.txt", Uuid::from_u128(1), "source")]);
        let current = cleanup_test_versions(vec![cleanup_test_file_info("object.txt", Uuid::from_u128(1), "changed")]);

        let err = ensure_source_cleanup_versions_match(&expected, &current, &[])
            .expect_err("changed source metadata must defer cleanup");
        assert!(matches!(err, SourceCleanupError::SourceChanged));
    }

    #[test]
    fn test_source_cleanup_preflight_rejects_changed_or_missing_free_version() {
        let mut expected = cleanup_test_versions(vec![cleanup_test_file_info("object.txt", Uuid::from_u128(1), "source")]);
        expected.free_versions = vec![cleanup_test_file_info("object.txt", Uuid::from_u128(2), "tier-cleanup")];

        let mut changed = expected.clone();
        changed.free_versions[0]
            .metadata
            .insert("x-amz-meta-key".to_string(), "changed".to_string());
        assert!(!source_cleanup_versions_match_with_allowed_missing(&expected, &changed, &[]));

        let mut missing = expected.clone();
        missing.free_versions.clear();
        assert!(!source_cleanup_versions_match_with_allowed_missing(&expected, &missing, &[]));
    }

    #[test]
    fn test_source_cleanup_preflight_rejects_changed_transition_or_erasure() {
        let expected = cleanup_test_versions(vec![cleanup_test_file_info("object.txt", Uuid::from_u128(1), "source")]);
        let mut current = expected.clone();
        current.versions[0].transition_tier = "COLD".to_string();
        let err = ensure_source_cleanup_versions_match(&expected, &current, &[])
            .expect_err("transition metadata changes must defer cleanup");
        assert!(matches!(err, SourceCleanupError::SourceChanged));

        let mut current = expected.clone();
        current.versions[0].erasure.algorithm = "changed".to_string();
        let err = ensure_source_cleanup_versions_match(&expected, &current, &[])
            .expect_err("erasure metadata changes must defer cleanup");
        assert!(matches!(err, SourceCleanupError::SourceChanged));
    }

    #[test]
    fn test_source_cleanup_preflight_ignores_per_disk_erasure_fields() {
        let mut expected = cleanup_test_versions(vec![cleanup_test_file_info("object.txt", Uuid::from_u128(1), "source")]);
        expected.versions[0].erasure.checksums = vec![rustfs_filemeta::ChecksumInfo {
            part_number: 1,
            hash: Bytes::from_static(b"disk-a-checksum"),
            ..Default::default()
        }];
        let mut current = expected.clone();
        current.versions[0].erasure.index = 7;
        current.versions[0].erasure.checksums[0].hash = Bytes::from_static(b"disk-b-checksum");

        assert!(source_cleanup_versions_match_with_allowed_missing(&expected, &current, &[]));
    }

    #[test]
    fn test_decommission_entry_cleanup_preflight_rejects_added_source_version() {
        let expected = cleanup_test_versions(vec![cleanup_test_file_info("object.txt", Uuid::from_u128(1), "source")]);
        let current = cleanup_test_versions(vec![
            cleanup_test_file_info("object.txt", Uuid::from_u128(1), "source"),
            cleanup_test_file_info("object.txt", Uuid::from_u128(2), "new-version"),
        ]);

        let err = ensure_source_cleanup_versions_match(&expected, &current, &[])
            .expect_err("an added source version must defer cleanup");
        assert!(matches!(err, SourceCleanupError::SourceChanged));
    }

    #[test]
    fn test_decommission_cleanup_preflight_accepts_allowed_expired_missing_version() {
        let migrated = cleanup_test_file_info("object.txt", Uuid::from_u128(1), "migrated");
        let expired = cleanup_test_file_info("object.txt", Uuid::from_u128(2), "expired");
        let expected = cleanup_test_versions(vec![migrated.clone(), expired.clone()]);
        let current = cleanup_test_versions(vec![migrated]);
        let allowed_missing = vec![source_cleanup_version_identity(&expired)];

        assert!(source_cleanup_versions_match_with_allowed_missing(&expected, &current, &allowed_missing));
    }

    #[test]
    fn test_decommission_cleanup_preflight_accepts_migrated_free_version_consumed_from_source() {
        let migrated = cleanup_test_file_info("object.txt", Uuid::from_u128(1), "migrated");
        let mut free_version = cleanup_test_file_info("object.txt", Uuid::from_u128(2), "tier-cleanup");
        free_version.deleted = true;
        free_version.set_tier_free_version();
        let expected = cleanup_test_versions(vec![migrated.clone(), free_version.clone()]);
        let current = cleanup_test_versions(vec![migrated]);
        let allowed_missing = vec![source_cleanup_version_identity(&free_version)];

        assert!(source_cleanup_versions_match_with_allowed_missing(&expected, &current, &allowed_missing));
    }

    #[test]
    fn test_decommission_cleanup_preflight_rejects_unexpected_missing_version() {
        let migrated = cleanup_test_file_info("object.txt", Uuid::from_u128(1), "migrated");
        let protected = cleanup_test_file_info("object.txt", Uuid::from_u128(2), "protected");
        let expected = cleanup_test_versions(vec![migrated.clone(), protected]);
        let current = cleanup_test_versions(vec![migrated]);

        let err = ensure_source_cleanup_versions_match(&expected, &current, &[])
            .expect_err("an unexpected missing version must defer cleanup");
        assert!(matches!(err, SourceCleanupError::SourceChanged));
    }

    #[test]
    fn test_decommission_cleanup_preflight_rejects_new_version_with_allowed_missing() {
        let migrated = cleanup_test_file_info("object.txt", Uuid::from_u128(1), "migrated");
        let expired = cleanup_test_file_info("object.txt", Uuid::from_u128(2), "expired");
        let new_version = cleanup_test_file_info("object.txt", Uuid::from_u128(3), "new-version");
        let expected = cleanup_test_versions(vec![migrated.clone(), expired.clone()]);
        let current = cleanup_test_versions(vec![migrated, new_version]);
        let allowed_missing = vec![source_cleanup_version_identity(&expired)];

        let err = ensure_source_cleanup_versions_match(&expected, &current, &allowed_missing)
            .expect_err("a new source version must defer cleanup even when an expired version may be missing");
        assert!(matches!(err, SourceCleanupError::SourceChanged));
    }

    #[test]
    fn source_cleanup_preflight_requires_vanished_versions_to_be_gone() {
        let mut marker = cleanup_test_file_info("object.txt", Uuid::from_u128(1), "marker");
        marker.deleted = true;
        let mut null_version = cleanup_test_file_info("object.txt", Uuid::nil(), "null");
        null_version.version_id = None;
        let expected = cleanup_test_versions(vec![marker.clone(), null_version.clone()]);
        let vanished = vec![source_cleanup_version_identity(&null_version)];
        let narrowed = source_cleanup_expected_without_vanished(&expected, &vanished);
        assert_eq!(narrowed.versions.len(), 1);
        assert!(matches!(
            source_cleanup_expected_without_vanished(&expected, &[]),
            std::borrow::Cow::Borrowed(_)
        ));

        // The unchanged source used to pass the preflight even though the mover
        // never copied the version it reported as not found.
        let unchanged = cleanup_test_versions(vec![marker.clone(), null_version]);
        assert!(source_cleanup_versions_match_with_allowed_missing(&expected, &unchanged, &[]));
        let err = ensure_source_cleanup_versions_match(&narrowed, &unchanged, &[])
            .expect_err("a version skipped as not found must not be deleted while it still exists");
        assert!(matches!(err, SourceCleanupError::SourceChanged));

        let gone = cleanup_test_versions(vec![marker]);
        ensure_source_cleanup_versions_match(&narrowed, &gone, &[])
            .expect("a version that really vanished must not block cleanup");
    }

    #[test]
    fn test_new_multipart_abort_flag_defaults_to_abort_enabled() {
        let flag = new_multipart_abort_flag();
        assert!(should_abort_multipart_upload(&flag));
    }

    #[test]
    fn test_mark_multipart_upload_completed_disables_abort_cleanup() {
        let flag = new_multipart_abort_flag();
        mark_multipart_upload_completed(&flag);
        assert!(!should_abort_multipart_upload(&flag));
    }

    #[test]
    fn test_resolve_data_movement_abort_result_wraps_abort_context() {
        let err = resolve_data_movement_abort_result(
            "rebalance_object",
            "bucket-a",
            "object-a",
            "upload-1",
            Error::SlowDown,
            Error::OperationCanceled,
        );
        let message = err.to_string();
        assert!(message.contains("rebalance_object: abort_multipart_upload failed"));
        assert!(message.contains("bucket-a/object-a"));
        assert!(message.contains("upload upload-1"));
        assert!(message.contains(Error::SlowDown.to_string().as_str()));
        assert!(matches!(data_movement_stage_source(&err), Some(Error::OperationCanceled)));
    }

    #[test]
    fn test_data_movement_stage_error_includes_stage_and_object() {
        let err = data_movement_stage_error("rebalance_object", "put_object", "bucket-a", "object-a", Error::SlowDown);
        let message = err.to_string();
        assert!(message.contains("rebalance_object: put_object failed for bucket-a/object-a"));
        assert!(message.contains(Error::SlowDown.to_string().as_str()));
    }

    #[test]
    fn stage_error_renders_exactly_as_the_format_it_replaced() {
        // The wrapper gained a source; its message must not have moved, or log
        // scrapers and any message-matching caller would break (backlog#1827 T2).
        // `Error::other` renders through `StorageError::Io`, which prefixes
        // "Io error: " — that was true of the `format!` this replaced too, so
        // the full string is what must stay stable.
        let err = data_movement_stage_error("rebalance_object", "put_object", "bucket-a", "object-a", Error::SlowDown);
        assert_eq!(
            err.to_string(),
            format!("Io error: rebalance_object: put_object failed for bucket-a/object-a: {}", Error::SlowDown)
        );
        assert_eq!(
            err.to_string(),
            Error::other(format!("rebalance_object: put_object failed for bucket-a/object-a: {}", Error::SlowDown)).to_string()
        );
    }

    #[test]
    fn stage_error_keeps_the_wrapped_error_recoverable() {
        for original in [Error::DiskFull, Error::StorageFull, Error::FileNotFound, Error::SlowDown] {
            let wrapped =
                data_movement_stage_error("decommission_object", "put_object", "bucket-a", "object-a", original.clone());
            let recovered = data_movement_stage_source(&wrapped).expect("the wrapped error must be recoverable");
            assert_eq!(recovered.to_string(), original.to_string());
        }
    }

    #[test]
    fn source_cleanup_preflight_error_preserves_display_and_typed_source() {
        for original in [
            Error::Timeout,
            Error::ErasureReadQuorum,
            Error::InsufficientReadQuorum("bkt-logs".to_owned(), "prod/image/000109.jpg".to_owned()),
            Error::FileAccessDenied,
        ] {
            let wrapped = source_cleanup_preflight_error("rebalance", "bkt-logs", "prod/image/000109.jpg", original.clone());
            assert_eq!(
                wrapped.to_string(),
                Error::other(format!(
                    "rebalance: source cleanup preflight failed for bkt-logs/prod/image/000109.jpg: {original}"
                ))
                .to_string()
            );
            assert!(data_movement_error_is_stage(&wrapped, "source cleanup preflight"));
            let recovered = data_movement_stage_source(&wrapped).expect("preflight error must preserve its typed source");
            assert_eq!(recovered.to_string(), original.to_string());
        }
    }

    #[test]
    fn stage_source_ignores_errors_it_did_not_wrap() {
        assert!(data_movement_stage_source(&Error::DiskFull).is_none());
        assert!(data_movement_stage_source(&Error::other("plain io error")).is_none());
    }

    #[test]
    fn source_read_quorum_error_keeps_its_source_and_origin() {
        let original = Error::InsufficientReadQuorum("bucket-a".to_owned(), "object-a".to_owned());
        let wrapped = data_movement_source_read_error("bucket-a", "object-a", original.clone());
        let failure = data_movement_stage_source_as::<DataMovementSourceReadFailure>(&wrapped)
            .expect("the error must retain its source-read origin");
        let source = std::error::Error::source(failure)
            .and_then(|source| source.downcast_ref::<Error>())
            .expect("the original storage error must remain in the error chain");
        assert_eq!(source.to_string(), original.to_string());
        assert!(is_data_movement_source_read_error(&wrapped));
        assert!(matches!(data_movement_stage_source(&wrapped), Some(Error::InsufficientReadQuorum(_, _))));

        assert!(matches!(
            data_movement_source_read_error("bucket-a", "object-a", Error::FileNotFound),
            Error::FileNotFound
        ));
        assert!(matches!(
            data_movement_source_read_error("bucket-a", "object-a", Error::DiskFull),
            Error::DiskFull
        ));
    }

    #[test]
    fn source_stream_quorum_keeps_its_kind_origin_and_original_error_through_put_stage() {
        for source_error in [
            std::io::Error::new(std::io::ErrorKind::InvalidData, Error::ErasureReadQuorum),
            std::io::Error::new(std::io::ErrorKind::InvalidData, DiskError::ErasureReadQuorum),
        ] {
            let marked = data_movement_source_stream_error(source_error);
            assert_eq!(marked.kind(), std::io::ErrorKind::InvalidData);
            let source = Error::from(marked);
            assert!(is_data_movement_source_read_error(&source));
            assert_eq!(data_movement_part_upload_failure_stage(&source), "read_part");
            let wrapped = data_movement_stage_error("decommission_object", "put_object", "bucket-a", "object-a", source);
            assert!(is_data_movement_source_read_error(&wrapped));
            // Rebalance unwraps each stage before checking whether quorum is transient.
            let mut original = &wrapped;
            while let Some(source) = data_movement_stage_source(original) {
                original = source;
            }
            assert!(matches!(original, Error::ErasureReadQuorum));
        }
        let unrelated = data_movement_source_stream_error(std::io::Error::new(std::io::ErrorKind::TimedOut, "source timeout"));
        assert_eq!(unrelated.kind(), std::io::ErrorKind::TimedOut);
        assert_eq!(unrelated.to_string(), "source timeout");
    }

    #[test]
    fn test_data_movement_part_stage_error_includes_stage_object_and_part() {
        let err =
            data_movement_part_stage_error("rebalance_object", "put_object_part", "bucket-a", "object-a", 7, Error::SlowDown);
        let message = err.to_string();
        assert_eq!(
            message,
            Error::other(format!(
                "rebalance_object: put_object_part failed for bucket-a/object-a part 7: {}",
                Error::SlowDown
            ))
            .to_string()
        );
        assert!(data_movement_stage_source(&err).is_none());
    }

    #[test]
    fn test_data_movement_part_upload_failure_stage_reports_short_read() {
        let err = Error::Io(std::io::Error::new(std::io::ErrorKind::UnexpectedEof, "short part"));

        assert_eq!(data_movement_part_upload_failure_stage(&err), "read_part");
    }

    #[test]
    fn test_data_movement_part_upload_failure_stage_keeps_write_errors() {
        for target_error in [
            Error::SlowDown,
            Error::ErasureReadQuorum,
            Error::ErasureWriteQuorum,
            Error::InsufficientReadQuorum("bucket-a".to_owned(), "object-a".to_owned()),
            Error::InsufficientWriteQuorum("bucket-a".to_owned(), "object-a".to_owned()),
        ] {
            assert_eq!(data_movement_part_upload_failure_stage(&target_error), "put_object_part");
        }
    }

    #[test]
    fn test_should_check_data_movement_overwrite_resume_accepts_conflict_errors() {
        assert!(should_check_data_movement_overwrite_resume(&Error::DataMovementOverwriteErr(
            "bucket-a".to_string(),
            "object-a".to_string(),
            "version-a".to_string(),
        )));
        assert!(should_check_data_movement_overwrite_resume(&Error::PreconditionFailed));
        assert!(!should_check_data_movement_overwrite_resume(&Error::SlowDown));
    }

    #[test]
    fn test_decode_part_index_returns_none_when_absent() {
        assert!(decode_part_index(None).is_none());
    }

    #[test]
    fn test_decode_part_index_returns_none_for_invalid_payload() {
        let invalid = Bytes::from_static(b"not-a-valid-index");
        assert!(decode_part_index(Some(&invalid)).is_none());
    }

    #[test]
    fn test_decode_part_index_returns_some_for_valid_payload() {
        let mut index = Index::new();
        index.add(0, 0).expect("first index entry should be accepted");
        index
            .add(2_097_152, 2_097_152)
            .expect("second index entry should advance totals");

        let encoded = index.into_vec();
        let decoded = decode_part_index(Some(&encoded)).expect("valid index payload should decode");

        assert_eq!(decoded.total_uncompressed, 2_097_152);
        assert_eq!(decoded.total_compressed, 2_097_152);
    }

    #[test]
    fn test_data_movement_checksum_is_preserved_opaque() {
        let checksum = Bytes::from_static(b"sealed-or-plaintext-checksum");
        let object_info = ObjectInfo {
            checksum: Some(checksum.clone()),
            ..Default::default()
        };
        let opts = data_movement_put_object_opts(&object_info, 0);
        let encoded = rustfs_utils::http::get_header_map(&opts.user_defined, rustfs_utils::http::SUFFIX_REPLICATION_SSEC_CRC)
            .expect("data movement must carry the persisted checksum out of band");

        assert_eq!(
            base64_simd::STANDARD
                .decode_to_vec(&encoded)
                .expect("checksum marker should decode"),
            checksum
        );
        assert!(!rustfs_utils::http::contains_key_str(&opts.user_defined, SUFFIX_CRC));
    }

    #[tokio::test]
    async fn test_data_movement_single_part_raw_reader_does_not_validate_source_etag() {
        let raw_payload = b"raw-encrypted-or-compressed-bytes".to_vec();
        let object_info = ObjectInfo {
            name: "object.txt".to_string(),
            size: i64::try_from(raw_payload.len()).expect("test payload size should fit i64"),
            actual_size: 128,
            etag: Some("logical-source-etag".to_string()),
            ..Default::default()
        };
        let rd = GetObjectReader {
            stream: Box::new(Cursor::new(raw_payload.clone())),
            object_info: object_info.clone(),
            buffered_body: None,
            body_source: Default::default(),
        };

        let mut data = data_movement_put_object_reader("bucket-a", &object_info, rd, "test_migration")
            .expect("raw data movement reader should ignore source ETag during stream validation");
        let mut migrated = Vec::new();
        data.stream
            .read_to_end(&mut migrated)
            .await
            .expect("raw data movement reader should consume payload without ETag mismatch");

        assert_eq!(migrated, raw_payload);
    }

    #[test]
    fn test_data_movement_empty_checksum_adds_no_passthrough_marker() {
        let mut object_info = ObjectInfo {
            size: 32,
            actual_size: 128,
            etag: Some("etag-value".to_string()),
            checksum: Some(Bytes::new()),
            ..Default::default()
        };
        rustfs_utils::http::insert_header_map(
            Arc::make_mut(&mut object_info.user_defined),
            rustfs_utils::http::SUFFIX_REPLICATION_SSEC_CRC,
            "stale-checksum",
        );

        let opts = data_movement_put_object_opts(&object_info, 0);

        assert!(
            rustfs_utils::http::get_header_map(&opts.user_defined, rustfs_utils::http::SUFFIX_REPLICATION_SSEC_CRC,).is_none()
        );
    }

    #[test]
    fn test_data_movement_multipart_opts_strip_upload_checksum_contract() {
        let object_info = ObjectInfo {
            user_defined: Arc::new(HashMap::from([
                (rustfs_rio::RUSTFS_MULTIPART_CHECKSUM.to_string(), ChecksumType::CRC64_NVME.to_string()),
                (
                    rustfs_rio::RUSTFS_MULTIPART_CHECKSUM_TYPE.to_string(),
                    ChecksumType::CRC64_NVME.obj_type().to_string(),
                ),
            ])),
            ..Default::default()
        };

        let opts = data_movement_new_multipart_opts(&object_info, 0);

        assert!(!opts.user_defined.contains_key(rustfs_rio::RUSTFS_MULTIPART_CHECKSUM));
        assert!(!opts.user_defined.contains_key(rustfs_rio::RUSTFS_MULTIPART_CHECKSUM_TYPE));
    }

    #[test]
    fn test_data_movement_multipart_opts_defer_part_checksums_until_completion() {
        let object_info = ObjectInfo {
            parts: Arc::new(vec![ObjectPartInfo {
                number: 2,
                checksums: Some(HashMap::from([(ChecksumType::CRC32C.to_string(), "crc32c-value".to_string())])),
                ..Default::default()
            }]),
            ..Default::default()
        };

        let new_opts = data_movement_new_multipart_opts(&object_info, 0);
        let compatible_opts =
            data_movement_complete_multipart_opts(&object_info, 0, false).expect("compatible opts should be created");
        let complete_opts =
            data_movement_complete_multipart_opts(&object_info, 0, true).expect("complete opts should be created");

        assert!(!rustfs_utils::http::contains_key_str(&new_opts.user_defined, SUFFIX_PART_CHECKSUMS));
        assert!(rustfs_utils::http::contains_key_str(&new_opts.user_defined, SUFFIX_DATA_MOVEMENT_UPLOAD));
        assert!(!rustfs_utils::http::contains_key_str(
            &compatible_opts.user_defined,
            SUFFIX_PART_CHECKSUMS
        ));
        assert_eq!(
            rustfs_utils::http::get_consistent_str(&complete_opts.user_defined, SUFFIX_PART_CHECKSUMS),
            Some(r#"[[2,[["CRC32C","crc32c-value"]]]]"#)
        );
    }

    #[test]
    fn test_data_movement_part_checksum_writer_requires_fleet_confirmation() {
        let object_info = ObjectInfo {
            parts: Arc::new(vec![ObjectPartInfo {
                checksums: Some(HashMap::from([("CRC32C".to_string(), "AAAAAA==".to_string())])),
                ..Default::default()
            }]),
            ..Default::default()
        };

        assert!(!data_movement_part_checksum_writer_enabled_for(false, false));
        assert!(!data_movement_part_checksum_writer_enabled_for(true, false));
        assert!(!data_movement_part_checksum_writer_enabled_for(false, true));
        assert!(data_movement_part_checksum_writer_enabled_for(true, true));
        let mut compatible = FileInfo {
            parts: object_info.parts.as_ref().clone(),
            ..Default::default()
        };
        prepare_tiered_data_movement_file_info_for(&mut compatible, false)
            .expect("disabled sidecar writer should preserve data movement compatibility");
        assert!(compatible.parts.iter().all(|part| part.checksums.is_none()));
        assert!(!rustfs_utils::http::contains_key_str(&compatible.metadata, SUFFIX_PART_CHECKSUMS));

        let empty = ObjectInfo {
            parts: Arc::new(vec![ObjectPartInfo {
                checksums: Some(HashMap::new()),
                ..Default::default()
            }]),
            ..Default::default()
        };
        assert_eq!(
            data_movement_part_checksums(&empty.parts).expect("empty checksum maps should normalize"),
            None
        );
        assert!(
            !empty
                .parts
                .iter()
                .any(|part| part.checksums.as_ref().is_some_and(|checksums| !checksums.is_empty()))
        );
    }

    #[test]
    fn test_tiered_data_movement_prepares_and_validates_part_checksum_sidecar() {
        let valid_checksums = HashMap::from([("CRC32C".to_string(), "AAAAAA==".to_string())]);
        let mut valid = FileInfo {
            parts: vec![ObjectPartInfo {
                number: 1,
                checksums: Some(valid_checksums),
                ..Default::default()
            }],
            ..Default::default()
        };
        let mut compatible = valid.clone();
        prepare_tiered_data_movement_file_info_for(&mut compatible, false)
            .expect("disabled sidecar writer should omit optional part checksums");
        assert!(compatible.parts.iter().all(|part| part.checksums.is_none()));
        assert!(!rustfs_utils::http::contains_key_str(&compatible.metadata, SUFFIX_PART_CHECKSUMS));
        prepare_tiered_data_movement_file_info_for(&mut valid, true).expect("valid legacy part checksums should be encoded");
        assert_eq!(
            rustfs_utils::http::get_consistent_str(&valid.metadata, SUFFIX_PART_CHECKSUMS),
            Some(r#"[[1,[["CRC32C","AAAAAA=="]]]]"#)
        );

        let mut invalid = FileInfo {
            parts: vec![ObjectPartInfo {
                number: 1,
                checksums: Some(HashMap::from([("CRC32C".to_string(), "not-base64".to_string())])),
                ..Default::default()
            }],
            ..Default::default()
        };
        assert!(matches!(
            prepare_tiered_data_movement_file_info_for(&mut invalid, true),
            Err(Error::FileCorrupt)
        ));
    }

    #[test]
    fn test_data_movement_preserves_multipart_topology_with_opaque_etag() {
        let object_info = ObjectInfo {
            etag: Some("0123456789abcdef0123456789abcdef".to_string()),
            parts: Arc::new(vec![
                ObjectPartInfo {
                    number: 2,
                    ..Default::default()
                },
                ObjectPartInfo {
                    number: 7,
                    ..Default::default()
                },
            ]),
            ..Default::default()
        };
        assert!(object_info.is_multipart());
        assert!(should_use_multipart_data_movement(&object_info, false));

        let single_nonstandard_part = ObjectInfo {
            parts: Arc::new(vec![ObjectPartInfo {
                number: 7,
                ..Default::default()
            }]),
            ..object_info
        };
        assert!(should_use_multipart_data_movement(&single_nonstandard_part, false));
    }

    #[test]
    fn test_data_movement_part_reader_uses_stored_part_size_for_raw_stream() {
        let source_part = ObjectPartInfo {
            number: 1,
            size: 32,
            actual_size: 128,
            etag: "etag-1".to_string(),
            ..Default::default()
        };

        let part_size = i64::try_from(source_part.size).expect("part size fits");
        let part_actual_size = if source_part.actual_size > 0 {
            source_part.actual_size
        } else {
            part_size
        };

        assert_eq!(part_size, 32);
        assert_eq!(part_actual_size, 128);
    }

    #[tokio::test]
    async fn test_multipart_part_stream_preserves_boundaries() {
        let stream: Box<dyn AsyncRead + Unpin + Send + Sync> = Box::new(Cursor::new(b"abcdef".to_vec()));
        let shared = Arc::new(Mutex::new(stream));

        let mut first =
            put_obj_reader_from_part_stream(shared.clone(), 3, 3, None).expect("first bounded part reader should be created");
        let mut first_data = Vec::new();
        first
            .stream
            .read_to_end(&mut first_data)
            .await
            .expect("first part should read only its boundary");

        let mut second =
            put_obj_reader_from_part_stream(shared, 3, 3, None).expect("second bounded part reader should be created");
        let mut second_data = Vec::new();
        second
            .stream
            .read_to_end(&mut second_data)
            .await
            .expect("second part should continue at the next boundary");

        assert_eq!(first_data, b"abc");
        assert_eq!(second_data, b"def");
    }

    #[tokio::test]
    async fn test_multipart_part_stream_does_not_request_full_large_part() {
        let largest_request = Arc::new(AtomicUsize::new(0));
        let stream: Box<dyn AsyncRead + Unpin + Send + Sync> =
            Box::new(MaxReadRequestReader::new(16 * 1024 * 1024, 8 * 1024, largest_request.clone()));
        let shared = Arc::new(Mutex::new(stream));
        let mut data = put_obj_reader_from_part_stream(shared, 16 * 1024 * 1024, 16 * 1024 * 1024, None)
            .expect("large bounded part reader should be created without allocating part size");

        let mut buf = [0u8; 8 * 1024];
        let read = data
            .stream
            .read(&mut buf)
            .await
            .expect("bounded reader should satisfy a small read against a large advertised part");

        assert_eq!(read, buf.len());
        assert!(largest_request.load(Ordering::Relaxed) <= buf.len());
    }

    #[tokio::test]
    async fn test_multipart_part_stream_reports_short_part() {
        let stream: Box<dyn AsyncRead + Unpin + Send + Sync> = Box::new(Cursor::new(b"abc".to_vec()));
        let shared = Arc::new(Mutex::new(stream));
        let mut data = put_obj_reader_from_part_stream(shared, 5, 5, None).expect("short bounded part reader should be created");

        let err = data
            .stream
            .read_to_end(&mut Vec::new())
            .await
            .expect_err("short source stream should fail the part reader");

        assert_eq!(err.kind(), std::io::ErrorKind::UnexpectedEof);
    }

    #[test]
    fn test_multipart_part_stream_preserves_index() {
        let mut index = Index::new();
        index.add(0, 0).expect("index entry should be accepted");

        let stream: Box<dyn AsyncRead + Unpin + Send + Sync> = Box::new(Cursor::new(b"abc".to_vec()));
        let shared = Arc::new(Mutex::new(stream));
        let data = put_obj_reader_from_part_stream(shared, 3, 3, Some(index))
            .expect("bounded part reader should retain compression index");

        assert!(data.stream.try_get_index().is_some());
    }

    #[test]
    fn test_data_movement_metadata_equivalence_accepts_required_fields() {
        let version_id = Uuid::nil();
        let mod_time = OffsetDateTime::UNIX_EPOCH;
        let metadata = Arc::new(HashMap::from([
            ("x-amz-meta-key".to_string(), "value".to_string()),
            (rustfs_filemeta::metadata_keys::STORAGE_CLASS.to_string(), "STANDARD_IA".to_string()),
            (metadata_keys::OBJECT_LOCK_MODE.to_string(), "GOVERNANCE".to_string()),
            (
                metadata_keys::OBJECT_LOCK_RETAIN_UNTIL_DATE.to_string(),
                "2030-01-01T00:00:00Z".to_string(),
            ),
            (metadata_keys::OBJECT_LOCK_LEGAL_HOLD.to_string(), "ON".to_string()),
        ]));
        let part = ObjectPartInfo {
            number: 1,
            etag: "part-etag".to_string(),
            size: 128,
            actual_size: 128,
            checksums: Some(HashMap::from([(ChecksumType::CRC32C.to_string(), "part-checksum".to_string())])),
            ..Default::default()
        };
        let info = ObjectInfo {
            version_id: Some(version_id),
            etag: Some("etag-value".to_string()),
            size: 128,
            actual_size: 128,
            mod_time: Some(mod_time),
            user_defined: metadata,
            storage_class: Some("STANDARD_IA".to_string()),
            checksum: Some(Bytes::from_static(b"object-checksum")),
            replication_status_internal: Some("arn:minio:replication:target=COMPLETED;".to_string()),
            replication_status: ReplicationStatusType::Completed,
            version_purge_status_internal: Some("arn:minio:replication:target=PENDING;".to_string()),
            version_purge_status: VersionPurgeStatusType::Pending,
            parts: Arc::new(vec![part]),
            ..Default::default()
        };

        assert_data_movement_metadata_equivalent(&info, &info.clone());
    }

    #[test]
    fn test_data_movement_opts_preserve_replication_and_object_lock_metadata() {
        let version_id = Uuid::nil();
        let object_info = ObjectInfo {
            version_id: Some(version_id),
            user_defined: Arc::new(HashMap::from([
                (
                    rustfs_utils::http::SUFFIX_REPLICATION_STATUS.to_string(),
                    "arn:minio:target=PENDING;".to_string(),
                ),
                (metadata_keys::OBJECT_LOCK_MODE.to_string(), "COMPLIANCE".to_string()),
                (
                    metadata_keys::OBJECT_LOCK_RETAIN_UNTIL_DATE.to_string(),
                    "2031-01-01T00:00:00Z".to_string(),
                ),
                (metadata_keys::OBJECT_LOCK_LEGAL_HOLD.to_string(), "ON".to_string()),
            ])),
            ..Default::default()
        };

        let put_opts = data_movement_put_object_opts(&object_info, 3);
        let new_multipart_opts = data_movement_new_multipart_opts(&object_info, 3);

        assert_eq!(
            put_opts.user_defined.get(rustfs_utils::http::SUFFIX_REPLICATION_STATUS),
            Some(&"arn:minio:target=PENDING;".to_string())
        );
        assert_eq!(
            new_multipart_opts.user_defined.get(metadata_keys::OBJECT_LOCK_MODE),
            Some(&"COMPLIANCE".to_string())
        );
        assert_eq!(
            put_opts.user_defined.get(metadata_keys::OBJECT_LOCK_RETAIN_UNTIL_DATE),
            Some(&"2031-01-01T00:00:00Z".to_string())
        );
        assert_eq!(
            new_multipart_opts.user_defined.get(metadata_keys::OBJECT_LOCK_LEGAL_HOLD),
            Some(&"ON".to_string())
        );
    }

    #[test]
    fn test_data_movement_opts_preserve_tags_and_expires() {
        let expires = OffsetDateTime::from_unix_timestamp(2_000).expect("valid timestamp");
        let object_info = ObjectInfo {
            user_defined: Arc::new(HashMap::from([("x-amz-meta-key".to_string(), "value".to_string())])),
            user_tags: Arc::new("tag=value".to_string()),
            expires: Some(expires),
            ..Default::default()
        };

        let put_opts = data_movement_put_object_opts(&object_info, 1);
        let multipart_opts = data_movement_new_multipart_opts(&object_info, 1);

        assert_eq!(
            put_opts
                .user_defined
                .get(rustfs_utils::http::AMZ_OBJECT_TAGGING)
                .map(String::as_str),
            Some("tag=value")
        );
        assert_eq!(
            multipart_opts
                .user_defined
                .get(rustfs_utils::http::AMZ_OBJECT_TAGGING)
                .map(String::as_str),
            Some("tag=value")
        );
        assert!(put_opts.user_defined.contains_key("expires"));
        assert!(multipart_opts.user_defined.contains_key("expires"));
        assert_eq!(put_opts.user_defined.get("x-amz-meta-key").map(String::as_str), Some("value"));
    }

    #[test]
    fn moving_a_legacy_tag_clear_preserves_the_deletion_revision() {
        let incarnation = Uuid::new_v4();
        let source = ObjectInfo {
            data_dir: Some(Uuid::new_v4()),
            mod_time: Some(OffsetDateTime::from_unix_timestamp(2_000).unwrap()),
            explicit_tag_clear: true,
            ..Default::default()
        };
        let expected = source.deletion_revision(incarnation).unwrap();
        let put = data_movement_put_object_opts(&source, 1);
        let multipart = data_movement_new_multipart_opts(&source, 1);
        let complete = data_movement_complete_multipart_opts(&source, 1, false).unwrap();
        for (metadata, mod_time) in [(put.user_defined, put.mod_time), (multipart.user_defined, complete.mod_time)] {
            let fi = FileInfo {
                data_dir: Some(Uuid::new_v4()),
                mod_time,
                metadata,
                ..Default::default()
            };
            let moved = ObjectInfo::from_file_info(&fi, "bucket", "key", false);
            assert!(moved.explicit_tag_clear);
            assert_eq!(moved.deletion_revision(incarnation), Some(expected));
        }
    }

    #[test]
    fn test_data_movement_opts_canonicalize_derived_binary_metadata() {
        let transition_version = Uuid::from_u128(400).to_string();
        let checksum = Checksum::new_from_data(ChecksumType::CRC32C, b"checksum-payload")
            .expect("checksum should be created")
            .to_bytes(&[]);
        let mut object_info = ObjectInfo {
            checksum: Some(checksum),
            transitioned_object: crate::storage_api_contracts::lifecycle::TransitionedObject {
                name: "remote/object".to_string(),
                version_id: transition_version.clone(),
                tier: "WARM".to_string(),
                status: rustfs_filemeta::TRANSITION_COMPLETE.to_string(),
                ..Default::default()
            },
            transition_version_state: rustfs_filemeta::TransitionVersionState::Exact,
            ..Default::default()
        };
        Arc::make_mut(&mut object_info.user_defined)
            .insert(format!("{}{SUFFIX_CRC}", rustfs_utils::http::MINIO_INTERNAL_PREFIX), String::new());
        Arc::make_mut(&mut object_info.user_defined).insert(
            format!("{}{SUFFIX_TRANSITIONED_VERSION_ID}", rustfs_utils::http::MINIO_INTERNAL_PREFIX),
            String::new(),
        );

        let metadata = data_movement_new_multipart_opts(&object_info, 1).user_defined;

        assert!(!rustfs_utils::http::contains_key_str(&metadata, SUFFIX_CRC));
        assert_eq!(
            rustfs_utils::http::get_consistent_str(&metadata, SUFFIX_TRANSITIONED_VERSION_ID),
            Some(transition_version.as_str())
        );
        assert_eq!(
            rustfs_utils::http::get_consistent_str(&metadata, SUFFIX_TRANSITIONED_VERSION_STATE),
            Some("exact")
        );
    }

    #[test]
    fn test_data_movement_opts_preserve_unusable_transition_versions() {
        for value in ["opaque\0version".to_string(), "x".repeat(1_025)] {
            let key = rustfs_utils::http::internal_key_rustfs(SUFFIX_TRANSITIONED_VERSION_ID);
            let mut source = overwrite_equivalence_source();
            source.user_defined = Arc::new(HashMap::from([(key.clone(), value.clone())]));

            let opts = data_movement_new_multipart_opts(&source, 0);
            assert_eq!(opts.user_defined.get(&key), Some(&value));

            let mut target = source.clone();
            let different_value = if value.contains('\0') {
                "different\0version".to_string()
            } else {
                "y".repeat(1_025)
            };
            Arc::make_mut(&mut target.user_defined).insert(key, different_value);
            assert!(!overwrite_resume_for_target(&source, target));
        }
    }

    #[test]
    fn test_data_movement_new_multipart_opts_preserves_etag_and_version() {
        let version_id = Uuid::nil();
        let object_info = ObjectInfo {
            version_id: Some(version_id),
            etag: Some("etag-value".to_string()),
            user_defined: Arc::new(std::collections::HashMap::from([("x-amz-meta-key".to_string(), "value".to_string())])),
            ..Default::default()
        };

        let opts = data_movement_new_multipart_opts(&object_info, 7);

        assert!(opts.versioned);
        assert_eq!(opts.version_id.as_deref(), Some(version_id.to_string().as_str()));
        assert_eq!(opts.preserve_etag.as_deref(), Some("etag-value"));
        assert_eq!(opts.user_defined.get("x-amz-meta-key").map(String::as_str), Some("value"));
        assert_eq!(opts.src_pool_idx, 7);
        assert!(opts.data_movement);
    }

    #[test]
    fn minio_single_put_move_requires_a_matching_stored_part() {
        let mut source = ObjectInfo::default();
        assert!(data_movement_put_object_opts(&source, 0).data_movement_part_etags.is_none());
        source.etag = Some("original".to_owned());
        let mut part = ObjectPartInfo {
            number: 1,
            size: 2048,
            etag: "original".to_owned(),
            ..Default::default()
        };
        source.parts = Arc::new(vec![part.clone()]);
        assert!(data_movement_put_object_opts(&source, 0).data_movement_part_etags.is_none());
        Arc::make_mut(&mut source.parts)[0].etag.clear();
        let context = data_movement_put_object_opts(&source, 0)
            .data_movement_part_etags
            .expect("separate source part ETag");
        part.size += 1;
        assert_eq!(context.restore_single_put(&mut part), Err(Error::PartMissingOrCorrupt));
        part.size -= 1;
        part.number = 2;
        assert_eq!(context.restore_single_put(&mut part), Err(Error::PartMissingOrCorrupt));
        assert_eq!(part.etag, "original");
        part.number = 1;
        context.restore_single_put(&mut part).expect("matching part");
        assert_eq!(part, source.parts[0]);
    }

    #[test]
    fn minio_multipart_move_restores_only_missing_part_etags_after_verification() {
        let mut source = ObjectInfo {
            etag: Some("opaque-object-etag".to_owned()),
            parts: Arc::new(vec![
                ObjectPartInfo {
                    number: 2,
                    size: 12,
                    actual_size: 30,
                    index: Some(Bytes::from_static(b"index")),
                    checksums: Some(HashMap::from([("CRC32".to_owned(), "checksum".to_owned())])),
                    ..Default::default()
                },
                ObjectPartInfo {
                    number: 7,
                    size: 4,
                    etag: "opaque-part-etag".to_owned(),
                    ..Default::default()
                },
            ]),
            ..Default::default()
        };
        let opts = data_movement_complete_multipart_opts(&source, 0, true).expect("prepare internal completion");
        assert_eq!(opts.preserve_etag, source.etag);
        let context = opts
            .data_movement_part_etags
            .expect("missing source ETag needs a publication context");
        let mut staged = source.parts.as_ref().clone();
        staged[0].etag = "computed-transfer-etag".to_owned();
        assert!(!are_equivalent_data_movement_parts(&source.parts, &staged));

        for failure in ["count", "number", "size", "empty", "mismatch"] {
            let mut invalid = staged.clone();
            match failure {
                "count" => invalid.truncate(1),
                "number" => invalid[1].number = 3,
                "size" => invalid[1].size += 1,
                "empty" => invalid[0].etag.clear(),
                "mismatch" => invalid[1].etag.push('!'),
                _ => unreachable!(),
            }
            let before = invalid.clone();
            assert_eq!(context.restore_missing(&mut invalid), Err(Error::PartMissingOrCorrupt), "{failure}");
            assert_eq!(invalid, before, "the entire manifest must be checked before restoration");
        }

        assert!(
            context
                .restore_missing(&mut staged)
                .expect("verified transfer manifest")
                .is_some()
        );
        assert_eq!(staged, *source.parts);
        Arc::make_mut(&mut source.parts)[0].etag = "native-etag".to_owned();
        let native = data_movement_complete_multipart_opts(&source, 0, true).expect("prepare native completion");
        assert!(native.data_movement_part_etags.is_none());
    }

    #[test]
    fn test_data_movement_complete_multipart_opts_preserves_mod_time_version_and_etag() {
        let mod_time = OffsetDateTime::now_utc();
        let version_id = Uuid::from_u128(7);
        let object_info = ObjectInfo {
            version_id: Some(version_id),
            mod_time: Some(mod_time),
            etag: Some("etag-value".to_string()),
            ..Default::default()
        };

        let opts = data_movement_complete_multipart_opts(&object_info, 7, false).expect("complete opts should encode metadata");

        assert!(opts.versioned);
        assert!(opts.data_movement);
        assert_eq!(opts.mod_time, Some(mod_time));
        assert_eq!(opts.version_id.as_deref(), Some(version_id.to_string().as_str()));
        assert_eq!(opts.preserve_etag.as_deref(), Some("etag-value"));
        assert_eq!(opts.src_pool_idx, 7);
        assert_eq!(
            opts.http_preconditions
                .as_ref()
                .and_then(HTTPPreconditions::if_none_match_value),
            Some("*")
        );
    }

    #[test]
    fn test_data_movement_put_object_opts_preserves_version_and_etag() {
        let version_id = Uuid::from_u128(9);
        let object_info = ObjectInfo {
            version_id: Some(version_id),
            mod_time: Some(OffsetDateTime::UNIX_EPOCH),
            etag: Some("etag-value".to_string()),
            user_defined: Arc::new(std::collections::HashMap::from([("x-amz-meta-key".to_string(), "value".to_string())])),
            ..Default::default()
        };

        let opts = data_movement_put_object_opts(&object_info, 9);

        assert!(opts.versioned);
        assert_eq!(opts.version_id.as_deref(), Some(version_id.to_string().as_str()));
        assert_eq!(opts.preserve_etag.as_deref(), Some("etag-value"));
        assert_eq!(opts.user_defined.get("x-amz-meta-key").map(String::as_str), Some("value"));
        assert_eq!(opts.src_pool_idx, 9);
        assert!(opts.data_movement);
        assert_eq!(opts.mod_time, object_info.mod_time);
        assert_eq!(
            opts.http_preconditions
                .as_ref()
                .and_then(HTTPPreconditions::if_none_match_value),
            Some("*")
        );
    }

    #[test]
    fn data_movement_target_opts_address_the_null_version_exactly() {
        let nil = Uuid::nil().to_string();
        assert_eq!(data_movement_exact_version_id(None), nil);
        assert_eq!(data_movement_exact_version_id(Some(Uuid::nil())), nil);
        assert_eq!(data_movement_exact_version_id(Some(Uuid::from_u128(9))), Uuid::from_u128(9).to_string());

        // The null version keeps its unversioned write semantics, but the
        // target precondition must not resolve to a newer version or marker.
        let null_version = ObjectInfo {
            mod_time: Some(OffsetDateTime::UNIX_EPOCH),
            ..Default::default()
        };
        let put = data_movement_put_object_opts(&null_version, 0);
        let new_multipart = data_movement_new_multipart_opts(&null_version, 0);
        let complete =
            data_movement_complete_multipart_opts(&null_version, 0, false).expect("complete opts should encode metadata");
        for opts in [&put, &new_multipart, &complete] {
            assert!(!opts.versioned);
            assert_eq!(opts.version_id.as_deref(), Some(nil.as_str()));
        }
    }

    #[test]
    fn test_data_movement_put_opts_do_not_persist_multipart_part_checksums() {
        let object_info = ObjectInfo {
            etag: Some("0123456789abcdef0123456789abcdef".to_string()),
            parts: Arc::new(vec![
                ObjectPartInfo {
                    number: 1,
                    checksums: Some(HashMap::from([("CRC32C".to_string(), "AAAAAA==".to_string())])),
                    ..Default::default()
                },
                ObjectPartInfo {
                    number: 2,
                    checksums: Some(HashMap::from([("CRC32C".to_string(), "BBBBBB==".to_string())])),
                    ..Default::default()
                },
            ]),
            ..Default::default()
        };

        assert!(object_info.is_multipart());
        assert!(object_info.parts.iter().any(|part| part.checksums.is_some()));
        let opts = data_movement_put_object_opts(&object_info, 0);
        assert!(!rustfs_utils::http::contains_key_str(&opts.user_defined, SUFFIX_PART_CHECKSUMS));
    }

    #[test]
    fn test_data_movement_put_and_complete_require_absent_target() {
        for version_id in [None, Some(Uuid::nil()), Some(Uuid::from_u128(1))] {
            let object_info = ObjectInfo {
                version_id,
                ..Default::default()
            };

            let put_opts = data_movement_put_object_opts(&object_info, 9);
            let complete_opts =
                data_movement_complete_multipart_opts(&object_info, 9, false).expect("complete opts should encode metadata");

            assert_eq!(
                put_opts
                    .http_preconditions
                    .as_ref()
                    .and_then(HTTPPreconditions::if_none_match_value),
                Some("*")
            );
            assert_eq!(
                complete_opts
                    .http_preconditions
                    .as_ref()
                    .and_then(HTTPPreconditions::if_none_match_value),
                Some("*")
            );
        }
    }

    #[test]
    fn test_stale_data_movement_target_replacement_requires_exact_owned_generation() {
        let version_id = Uuid::from_u128(41);
        let source_time = OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(2);
        let opts = ObjectOptions {
            data_movement: true,
            versioned: true,
            version_id: Some(version_id.to_string()),
            mod_time: Some(source_time),
            http_preconditions: Some(data_movement_target_precondition()),
            ..Default::default()
        };
        let mut metadata = HashMap::new();
        rustfs_utils::http::insert_str(&mut metadata, SUFFIX_DATA_MOVED, "true".to_string());
        rustfs_utils::http::insert_str(&mut metadata, SUFFIX_DATA_MOVED_TAGS, "v1:".to_string());
        let target = ObjectInfo {
            version_id: Some(version_id),
            mod_time: Some(source_time - time::Duration::SECOND),
            user_defined: Arc::new(metadata),
            ..Default::default()
        };

        assert!(can_replace_stale_data_movement_target(&target, &opts));

        let mut client_target = target.clone();
        client_target.user_defined = Arc::new(HashMap::new());
        assert!(!can_replace_stale_data_movement_target(&client_target, &opts));

        let mut single_marker = target.clone();
        Arc::make_mut(&mut single_marker.user_defined)
            .remove(&format!("{}{SUFFIX_DATA_MOVED}", rustfs_utils::http::MINIO_INTERNAL_PREFIX));
        assert!(!can_replace_stale_data_movement_target(&single_marker, &opts));

        let mut conflicting_marker = target.clone();
        Arc::make_mut(&mut conflicting_marker.user_defined).insert(
            format!("{}{SUFFIX_DATA_MOVED}", rustfs_utils::http::MINIO_INTERNAL_PREFIX),
            "false".to_string(),
        );
        assert!(!can_replace_stale_data_movement_target(&conflicting_marker, &opts));

        let mut retagged_target = target.clone();
        retagged_target.user_tags = Arc::new("acknowledged=true".to_string());
        assert!(!can_replace_stale_data_movement_target(&retagged_target, &opts));

        let mut retagged_owned_target = retagged_target;
        rustfs_utils::http::insert_str(
            Arc::make_mut(&mut retagged_owned_target.user_defined),
            SUFFIX_DATA_MOVED_TAGS,
            "v1:acknowledged=true".to_string(),
        );
        assert!(can_replace_stale_data_movement_target(&retagged_owned_target, &opts));

        let mut different_version = target.clone();
        different_version.version_id = Some(Uuid::from_u128(42));
        assert!(!can_replace_stale_data_movement_target(&different_version, &opts));

        let mut same_generation = target.clone();
        same_generation.mod_time = Some(source_time);
        assert!(!can_replace_stale_data_movement_target(&same_generation, &opts));

        let null_opts = ObjectOptions {
            versioned: false,
            version_id: Some(data_movement_exact_version_id(None)),
            ..opts.clone()
        };
        let mut null_target = target.clone();
        null_target.version_id = None;
        assert!(can_replace_stale_data_movement_target(&null_target, &null_opts));
        assert!(!can_replace_stale_data_movement_target(&target, &null_opts));

        let mut delete_marker = target;
        delete_marker.delete_marker = true;
        assert!(!can_replace_stale_data_movement_target(&delete_marker, &opts));
    }

    #[test]
    fn data_movement_identity_keeps_logical_directory_and_literal_suffix_distinct() {
        let fi = FileInfo {
            version_id: Some(Uuid::from_u128(1)),
            mod_time: Some(OffsetDateTime::UNIX_EPOCH),
            size: 10,
            metadata: HashMap::from([("etag".to_owned(), "directory-etag".to_owned())]),
            ..Default::default()
        };
        let source = ObjectInfo::from_file_info(&fi, "bucket", "directory/", true);
        let target = ObjectInfo::from_file_info(&fi, "bucket", &encode_dir_object("directory/"), true);
        assert_eq!(target.name, "directory/", "real metadata construction returns the logical name");
        assert!(is_equivalent_data_movement_object_identity(&source, &target, true, false));
        assert!(is_equivalent_data_movement_capacity_target(&source, &target));

        let literal = ObjectInfo {
            name: "directory__XLDIR__".to_owned(),
            ..target
        };
        assert!(crate::bucket::utils::is_valid_object_name(&literal.name));
        assert!(crate::bucket::utils::is_valid_object_name(&source.name));
        assert!(!is_equivalent_data_movement_object_identity(&source, &literal, true, false));
    }

    #[tokio::test]
    async fn data_movement_equivalence_validates_each_real_native_multipart_publication() {
        use crate::disk::DiskAPI as _;
        use crate::disk::multipart_source::{is_publication_metadata_key, publication_identity_from_metadata};
        use crate::storage_api_contracts::multipart::MultipartOperations as _;
        use crate::storage_api_contracts::object::{ObjectIO as _, ObjectOperations as _};

        let (_source_dirs, source_disks, source_set) = crate::set_disk::hermetic_set_disks_isolated(4).await;
        let (_target_dirs, target_disks, target_set) = crate::set_disk::hermetic_set_disks_isolated(4).await;
        let bucket = "native-multipart-migration-equivalence";
        let object = "native-multipart-migration-equivalence-object";
        for disk in source_disks.iter().chain(&target_disks) {
            disk.make_volume(bucket).await.expect("create both real bucket volumes");
        }
        let body = vec![0x39; 1 << 20];
        let upload = source_set
            .new_multipart_upload(bucket, object, &ObjectOptions::default())
            .await
            .expect("real source upload");
        let part = source_set
            .put_object_part(
                bucket,
                object,
                &upload.upload_id,
                1,
                &mut PutObjReader::from_vec(body.clone()),
                &ObjectOptions::default(),
            )
            .await
            .expect("real source part");
        source_set
            .clone()
            .complete_multipart_upload(
                bucket,
                object,
                &upload.upload_id,
                vec![CompletePart {
                    part_num: part.part_num,
                    etag: part.etag,
                    ..Default::default()
                }],
                &ObjectOptions::default(),
            )
            .await
            .expect("real native source publication");
        let source = source_set
            .get_object_info(bucket, object, &ObjectOptions::default())
            .await
            .expect("actual committed source metadata");
        let create_opts = data_movement_new_multipart_opts(&source, 0);
        let moved_upload = target_set
            .new_multipart_upload(bucket, object, &create_opts)
            .await
            .expect("real temporary transfer upload");
        let part_opts = ObjectOptions {
            part_number: Some(source.parts[0].number),
            preserve_etag: Some(source.parts[0].etag.clone()),
            data_movement: true,
            ..Default::default()
        };
        let part = target_set
            .put_object_part(
                bucket,
                object,
                &moved_upload.upload_id,
                1,
                &mut PutObjReader::from_vec(body.clone()),
                &part_opts,
            )
            .await
            .expect("real transfer part");
        let complete_opts = data_movement_complete_multipart_opts(&source, 0, false).expect("compatible transfer options");
        target_set
            .clone()
            .complete_multipart_upload(
                bucket,
                object,
                &moved_upload.upload_id,
                vec![CompletePart {
                    part_num: part.part_num,
                    etag: part.etag,
                    ..Default::default()
                }],
                &complete_opts,
            )
            .await
            .expect("real native migration publication");
        let target = target_set
            .get_object_info(bucket, object, &ObjectOptions::default())
            .await
            .expect("actual committed target metadata");
        let source_publication = publication_identity_from_metadata(&source.user_defined)
            .expect("source tuple decodes")
            .expect("source producer retained its native tuple");
        let target_publication = publication_identity_from_metadata(&target.user_defined)
            .expect("target tuple decodes")
            .expect("target producer retained its own native tuple");
        assert_ne!(
            source_publication, target_publication,
            "physical publications have distinct attempts and directories"
        );
        assert_ne!(source.data_dir, target.data_dir);
        assert!(
            are_equivalent_data_movement_parts(&source.parts, &target.parts),
            "the real transport preserves each part ETag"
        );
        assert!(is_equivalent_data_movement_object(&source, &target));
        assert_eq!(
            resolve_data_movement_overwrite_resume_copy(
                &Error::PreconditionFailed,
                Ok(Some(target.clone())),
                &source,
                0,
                1,
                false,
            )
            .expect("actual equivalent target resolves the failed create-only condition")
            .map(|(copy, _)| copy),
            Some(DataMovementCopy::Committed)
        );
        for set in [&source_set, &target_set] {
            let mut reader = set
                .get_object_reader(bucket, object, None, http::HeaderMap::new(), &ObjectOptions::default())
                .await
                .expect("actual source and target bodies");
            let mut actual = Vec::new();
            reader.stream.read_to_end(&mut actual).await.expect("read full actual body");
            assert_eq!(actual, body);
        }
        for changed in [
            "data-dir",
            "version",
            "mtime",
            "bucket",
            "key",
            "user-metadata",
            "etag",
            "checksum",
            "parts",
            "condition",
            "status",
            "unknown",
        ] {
            let mut invalid = target.clone();
            match changed {
                "data-dir" => {
                    let mut historical = publication_identity_from_metadata(&invalid.user_defined)
                        .expect("real tuple decodes")
                        .expect("real tuple exists");
                    historical.final_data_dir = Uuid::nil();
                    let encoded = hex_simd::encode_to_string(
                        rmp_serde::to_vec_named(&historical).expect("encode structurally invalid historical tuple"),
                        hex_simd::AsciiCase::Lower,
                    );
                    for (key, value) in Arc::make_mut(&mut invalid.user_defined).iter_mut() {
                        if is_publication_metadata_key(key) {
                            value.clone_from(&encoded);
                        }
                    }
                }
                "version" => invalid.version_id = Some(Uuid::new_v4()),
                "mtime" => invalid.mod_time = invalid.mod_time.map(|time| time + time::Duration::seconds(1)),
                "bucket" => invalid.bucket.push_str("-other"),
                "key" => invalid.name.push_str("-other"),
                "etag" => invalid.etag = Some("different-current-etag".to_owned()),
                "checksum" => invalid.checksum = Some(Bytes::from_static(b"different-current-checksum")),
                "parts" => Arc::make_mut(&mut invalid.parts)[0].etag.push_str("-other"),
                "user-metadata" => {
                    Arc::make_mut(&mut invalid.user_defined).insert("x-amz-meta-extra".to_owned(), "changed".to_owned());
                }
                suffix => rustfs_utils::http::insert_str(
                    Arc::make_mut(&mut invalid.user_defined),
                    &format!("multipart-source-{suffix}"),
                    "unexpected".to_owned(),
                ),
            }
            assert!(
                !is_equivalent_data_movement_object(&source, &invalid),
                "{changed} cannot bypass metadata equivalence"
            );
        }
        let mut malformed = target.clone();
        for (key, value) in Arc::make_mut(&mut malformed.user_defined).iter_mut() {
            if is_publication_metadata_key(key) {
                *value = "malformed".to_owned();
            }
        }
        assert!(
            !is_equivalent_data_movement_object(&source, &malformed),
            "malformed publication cannot be ignored"
        );
        let mut conflicting = target.clone();
        let aliases = conflicting
            .user_defined
            .keys()
            .filter(|key| is_publication_metadata_key(key))
            .cloned()
            .collect::<Vec<_>>();
        assert_eq!(aliases.len(), 2, "actual writer stores both canonical publication aliases");
        Arc::make_mut(&mut conflicting.user_defined).insert(aliases[0].clone(), "conflicting".to_owned());
        assert!(
            !is_equivalent_data_movement_object(&source, &conflicting),
            "conflicting aliases cannot be ignored"
        );
        let mut malformed_source = source.clone();
        for (key, value) in Arc::make_mut(&mut malformed_source.user_defined).iter_mut() {
            if is_publication_metadata_key(key) {
                *value = "malformed-source".to_owned();
            }
        }
        assert!(
            !is_equivalent_data_movement_object(&malformed_source, &target),
            "a malformed present source publication cannot be projected away"
        );
        let mut takeover = target.clone();
        takeover.mod_time = source.mod_time.map(|time| time + time::Duration::seconds(1));
        rustfs_utils::http::insert_str(
            Arc::make_mut(&mut takeover.user_defined),
            SUFFIX_DATA_MOVEMENT_UPLOAD,
            data_movement_upload_identity(&source),
        );
        assert!(is_data_movement_upload_takeover_target(&source, &takeover, true));
        rustfs_utils::http::insert_str(
            Arc::make_mut(&mut takeover.user_defined),
            SUFFIX_DATA_MOVEMENT_UPLOAD,
            "different-transfer-identity".to_owned(),
        );
        assert!(
            !is_data_movement_upload_takeover_target(&source, &takeover, true),
            "historical publication cannot bypass the exact current transfer identity"
        );
        let mut legacy = target.clone();
        Arc::make_mut(&mut legacy.user_defined).retain(|key, _| !is_publication_metadata_key(key));
        assert!(
            is_equivalent_data_movement_object(&source, &legacy),
            "a legacy destination may lack per-copy provenance"
        );
    }

    #[test]
    fn test_is_equivalent_data_movement_object_accepts_matching_metadata() {
        let version_id = Uuid::nil();
        let info = ObjectInfo {
            version_id: Some(version_id),
            size: 128,
            actual_size: 96,
            etag: Some("etag-value".to_string()),
            checksum: Some(Bytes::from_static(b"checksum")),
            mod_time: Some(OffsetDateTime::UNIX_EPOCH),
            ..Default::default()
        };

        assert!(is_equivalent_data_movement_object(&info, &info.clone()));
    }

    #[test]
    fn test_is_equivalent_data_movement_object_rejects_content_mismatch() {
        let source = ObjectInfo {
            version_id: Some(Uuid::nil()),
            size: 128,
            actual_size: 96,
            etag: Some("etag-source".to_string()),
            checksum: Some(Bytes::from_static(b"checksum-source")),
            mod_time: Some(OffsetDateTime::UNIX_EPOCH),
            ..Default::default()
        };
        let target = ObjectInfo {
            etag: Some("etag-target".to_string()),
            checksum: Some(Bytes::from_static(b"checksum-target")),
            ..source.clone()
        };

        assert!(!is_equivalent_data_movement_object(&source, &target));
    }

    #[test]
    fn test_is_equivalent_data_movement_object_rejects_user_metadata_mismatch() {
        let source = ObjectInfo {
            version_id: Some(Uuid::nil()),
            size: 128,
            etag: Some("etag-value".to_string()),
            user_defined: Arc::new(HashMap::from([("x-amz-meta-key".to_string(), "source".to_string())])),
            storage_class: Some("STANDARD_IA".to_string()),
            ..Default::default()
        };
        let target = ObjectInfo {
            user_defined: Arc::new(HashMap::from([("x-amz-meta-key".to_string(), "target".to_string())])),
            ..source.clone()
        };

        assert!(!is_equivalent_data_movement_object(&source, &target));
    }

    #[test]
    fn test_is_equivalent_data_movement_object_rejects_storage_class_mismatch() {
        let source = ObjectInfo {
            version_id: Some(Uuid::nil()),
            size: 128,
            etag: Some("etag-value".to_string()),
            storage_class: Some("STANDARD_IA".to_string()),
            ..Default::default()
        };
        let target = ObjectInfo {
            storage_class: Some("STANDARD".to_string()),
            ..source.clone()
        };

        assert!(!is_equivalent_data_movement_object(&source, &target));
    }

    #[test]
    fn test_is_equivalent_data_movement_object_uses_effective_actual_size() {
        let source = ObjectInfo {
            size: 128,
            actual_size: 0,
            etag: Some("etag-value".to_string()),
            ..Default::default()
        };
        let target = ObjectInfo {
            size: 128,
            actual_size: 128,
            etag: Some("etag-value".to_string()),
            ..Default::default()
        };

        assert!(is_equivalent_data_movement_object(&source, &target));
    }

    fn overwrite_equivalence_source() -> ObjectInfo {
        let part = ObjectPartInfo {
            number: 1,
            etag: "part-etag".to_string(),
            size: 128,
            actual_size: 128,
            mod_time: Some(OffsetDateTime::UNIX_EPOCH),
            index: Some(Bytes::from_static(&[1, 2, 3])),
            checksums: Some(HashMap::from([(ChecksumType::CRC32C.to_string(), "part-checksum".to_string())])),
            ..Default::default()
        };

        ObjectInfo {
            version_id: Some(Uuid::from_u128(1)),
            size: 128,
            actual_size: 128,
            etag: Some("etag-value".to_string()),
            checksum: Some(Bytes::from_static(b"object-checksum")),
            mod_time: Some(OffsetDateTime::UNIX_EPOCH),
            user_defined: Arc::new(HashMap::from([("x-amz-meta-key".to_string(), "value".to_string())])),
            user_tags: Arc::new("tag=value".to_string()),
            expires: Some(OffsetDateTime::from_unix_timestamp(2_000).expect("valid expires timestamp")),
            storage_class: Some("STANDARD_IA".to_string()),
            replication_status_internal: Some("arn:minio:replication:target=COMPLETED;".to_string()),
            replication_status: ReplicationStatusType::Completed,
            version_purge_status_internal: Some("arn:minio:replication:target=PENDING;".to_string()),
            version_purge_status: VersionPurgeStatusType::Pending,
            parts: Arc::new(vec![part]),
            ..Default::default()
        }
    }

    fn overwrite_resume_for_target(source: &ObjectInfo, target: ObjectInfo) -> bool {
        overwrite_resume_for_target_with_checksums(source, target, data_movement_part_checksum_writer_enabled())
    }

    fn overwrite_resume_for_target_with_checksums(source: &ObjectInfo, target: ObjectInfo, compare_part_checksums: bool) -> bool {
        let err = Error::DataMovementOverwriteErr("bucket".to_string(), "object".to_string(), "version".to_string());
        resolve_data_movement_overwrite_resume_result_for(&err, Ok(Some(target)), source, 0, 1, compare_part_checksums)
            .expect("overwrite target should be evaluated")
    }

    #[test]
    fn test_data_movement_overwrite_resume_accepts_full_equivalence() {
        let source = overwrite_equivalence_source();

        assert!(overwrite_resume_for_target(&source, source.clone()));
    }

    fn scanner_backlog_replica_pair() -> (ObjectInfo, ObjectInfo) {
        let source = ObjectInfo {
            bucket: crate::disk::RUSTFS_META_BUCKET.to_string(),
            name: "buckets/.scanner-pause-backlog.json".to_string(),
            version_id: None,
            mod_time: Some(OffsetDateTime::UNIX_EPOCH + time::Duration::SECOND),
            ..overwrite_equivalence_source()
        };
        let target = ObjectInfo {
            mod_time: Some(OffsetDateTime::UNIX_EPOCH),
            ..source.clone()
        };
        (source, target)
    }

    fn scanner_backlog_precondition_resumes(source: &ObjectInfo, target: ObjectInfo) -> bool {
        resolve_data_movement_overwrite_resume_result_for(&Error::PreconditionFailed, Ok(Some(target)), source, 0, 1, true)
            .expect("scanner replica conflict should be adjudicated")
    }

    #[test]
    fn test_scanner_backlog_resume_requires_native_cohort_proof_even_for_identical_payload() {
        let (source, target) = scanner_backlog_replica_pair();
        assert!(!is_owned_data_movement_target(&target), "native scanner writes are not migration copies");
        assert!(!is_equivalent_data_movement_object(&source, &target));
        assert!(
            !scanner_backlog_precondition_resumes(&source, target),
            "a single identical replica cannot prove native cohort authority"
        );
    }

    #[test]
    fn test_scanner_backlog_resume_rejects_newer_timestamp_and_full_single_replica_identity() {
        let (source, mut target) = scanner_backlog_replica_pair();
        target.mod_time = source.mod_time.map(|time| time + time::Duration::SECOND);
        target.etag = Some("different-native-ledger".to_string());
        assert!(!scanner_backlog_precondition_resumes(&source, target));
        assert!(!scanner_backlog_precondition_resumes(&source, source.clone()));
    }

    #[test]
    fn test_scanner_backlog_resume_rejects_changed_payload_or_metadata() {
        let (source, target) = scanner_backlog_replica_pair();
        let mut different_etag = target.clone();
        different_etag.etag = Some("different-ledger-generation".to_string());
        let mut different_size = target.clone();
        different_size.size += 1;
        let mut different_checksum = target.clone();
        different_checksum.checksum = Some(Bytes::from_static(b"different-checksum"));
        let mut different_metadata = target.clone();
        Arc::make_mut(&mut different_metadata.user_defined).insert("x-amz-meta-key".to_string(), "different".to_string());
        let mut different_tags = target.clone();
        different_tags.user_tags = Arc::new("tag=changed".to_string());
        let mut different_parts = target.clone();
        Arc::make_mut(&mut different_parts.parts)[0].etag = "different-part".to_string();
        let mut different_tier = target;
        different_tier.transitioned_object.tier = "different-tier".to_string();
        for (label, different) in [
            ("etag", different_etag),
            ("size", different_size),
            ("checksum", different_checksum),
            ("metadata", different_metadata),
            ("tags", different_tags),
            ("parts", different_parts),
            ("tier", different_tier),
        ] {
            assert!(
                !scanner_backlog_precondition_resumes(&source, different),
                "replica-local timestamps do not authorize a changed {label}"
            );
        }
    }

    #[test]
    fn test_scanner_backlog_resume_rejects_other_namespaces_and_incomplete_identity() {
        let (source, target) = scanner_backlog_replica_pair();
        for (bucket, name) in [
            ("user-bucket", "buckets/.scanner-pause-backlog.json"),
            (crate::disk::RUSTFS_META_BUCKET, "buckets/.scanner-pause-backlog.json.bkp"),
            (crate::disk::RUSTFS_META_BUCKET, "buckets/.usage-cache.bin"),
        ] {
            let mut source = source.clone();
            let mut target = target.clone();
            for replica in [&mut source, &mut target] {
                replica.bucket = bucket.to_string();
                replica.name = name.to_string();
            }
            assert!(!scanner_backlog_precondition_resumes(&source, target), "out-of-scope key {bucket}/{name}");
        }
        for missing in ["etag", "empty-etag", "source-time", "target-time", "version", "delete-marker"] {
            let mut source = source.clone();
            let mut target = target.clone();
            match missing {
                "etag" => {
                    source.etag = None;
                    target.etag = None;
                }
                "empty-etag" => {
                    source.etag = Some(String::new());
                    target.etag = Some(String::new());
                }
                "source-time" => source.mod_time = None,
                "target-time" => target.mod_time = None,
                "version" => {
                    source.version_id = Some(Uuid::from_u128(1));
                    target.version_id = source.version_id;
                }
                "delete-marker" => {
                    source.delete_marker = true;
                    target.delete_marker = true;
                }
                _ => unreachable!("all identity variants are enumerated above"),
            }
            assert!(!scanner_backlog_precondition_resumes(&source, target), "unsupported identity: {missing}");
        }
    }

    #[test]
    fn test_scanner_backlog_resume_requires_a_cross_pool_precondition_conflict() {
        let (source, target) = scanner_backlog_replica_pair();
        for (err, target_pool) in [
            (Error::PreconditionFailed, 0),
            (Error::SlowDown, 1),
            (
                Error::InvalidUploadID(source.bucket.clone(), source.name.clone(), "upload".to_string()),
                1,
            ),
        ] {
            assert!(
                !resolve_data_movement_overwrite_resume_result_for(&err, Ok(Some(target.clone())), &source, 0, target_pool, true)
                    .expect("non-resumable conflict should return false")
            );
        }
    }

    #[test]
    fn test_data_movement_overwrite_resume_accepts_part_mod_time_drift() {
        let source = overwrite_equivalence_source();
        let mut target = source.clone();
        let mut parts = target.parts.as_ref().clone();
        parts[0].mod_time = Some(OffsetDateTime::UNIX_EPOCH + time::Duration::SECOND);
        target.parts = Arc::new(parts);

        assert!(overwrite_resume_for_target(&source, target));
    }

    #[test]
    fn test_data_movement_overwrite_resume_accepts_legacy_part_actual_size_fallback() {
        let mut source = overwrite_equivalence_source();
        let mut source_parts = source.parts.as_ref().clone();
        source_parts[0].actual_size = 0;
        source.parts = Arc::new(source_parts);
        let mut target = source.clone();
        let mut target_parts = target.parts.as_ref().clone();
        target_parts[0].actual_size = i64::try_from(target_parts[0].size).expect("part size should fit i64");
        target.parts = Arc::new(target_parts);

        assert!(overwrite_resume_for_target(&source, target));
    }

    #[test]
    fn test_data_movement_overwrite_resume_preserves_negative_part_actual_size() {
        let mut source = overwrite_equivalence_source();
        let mut source_parts = source.parts.as_ref().clone();
        source_parts[0].actual_size = -1;
        source.parts = Arc::new(source_parts);

        let mut target = source.clone();
        let mut target_parts = target.parts.as_ref().clone();
        target_parts[0].actual_size = i64::try_from(target_parts[0].size).expect("part size should fit i64");
        target.parts = Arc::new(target_parts);
        assert!(!overwrite_resume_for_target(&source, target));

        assert!(overwrite_resume_for_target(&source, source.clone()));
    }

    #[test]
    fn test_data_movement_identity_accepts_inline_layout_change_only() {
        let source = overwrite_equivalence_source();
        let mut target = source.clone();
        rustfs_utils::http::insert_str(
            Arc::make_mut(&mut target.user_defined),
            rustfs_utils::http::SUFFIX_INLINE_DATA,
            "true".to_string(),
        );
        assert!(is_equivalent_data_movement_object(&source, &target));
        assert!(is_equivalent_data_movement_object(&target, &source));

        Arc::make_mut(&mut target.user_defined).insert("x-amz-meta-inline-data".to_string(), "user value".to_string());
        assert!(!is_equivalent_data_movement_object(&source, &target));
        assert!(!is_equivalent_data_movement_object(&target, &source));
    }

    #[test]
    fn test_data_movement_overwrite_resume_accepts_destination_marker() {
        let source = overwrite_equivalence_source();
        let mut target = source.clone();
        let mut metadata = target.user_defined.as_ref().clone();
        rustfs_utils::http::insert_str(&mut metadata, SUFFIX_DATA_MOVED, "true".to_string());
        target.user_defined = Arc::new(metadata);

        assert!(overwrite_resume_for_target(&source, target));
    }

    #[test]
    fn test_data_movement_overwrite_resume_accepts_compatible_internal_aliases() {
        for suffix in [SUFFIX_ACTUAL_SIZE, SUFFIX_COMPRESSION_SIZE] {
            let mut source = overwrite_equivalence_source();
            let mut source_metadata = source.user_defined.as_ref().clone();
            if suffix == SUFFIX_COMPRESSION_SIZE {
                rustfs_utils::http::insert_str(
                    &mut source_metadata,
                    rustfs_utils::http::SUFFIX_COMPRESSION,
                    "klauspost/compress/s2".to_string(),
                );
            }
            source_metadata.insert(format!("X-Minio-Internal-{suffix}"), "000128".to_string());
            source.user_defined = Arc::new(source_metadata);

            let mut target = source.clone();
            let mut target_metadata = target.user_defined.as_ref().clone();
            rustfs_utils::http::insert_str(&mut target_metadata, suffix, "128".to_string());
            target.user_defined = Arc::new(target_metadata);

            assert!(
                overwrite_resume_for_target(&source, target),
                "compatible aliases for {suffix} should match"
            );

            let mut source_without_marker = source;
            rustfs_utils::http::remove_str(Arc::make_mut(&mut source_without_marker.user_defined), suffix);
            let mut target_with_generated_marker = source_without_marker.clone();
            rustfs_utils::http::insert_str(
                Arc::make_mut(&mut target_with_generated_marker.user_defined),
                suffix,
                "128".to_string(),
            );
            assert!(
                overwrite_resume_for_target(&source_without_marker, target_with_generated_marker),
                "a generated target marker for {suffix} should match"
            );
        }
    }

    #[test]
    fn test_data_movement_overwrite_resume_rejects_conflicting_internal_aliases() {
        for suffix in [SUFFIX_ACTUAL_SIZE, SUFFIX_COMPRESSION_SIZE] {
            let mut source = overwrite_equivalence_source();
            if suffix == SUFFIX_COMPRESSION_SIZE {
                rustfs_utils::http::insert_str(
                    Arc::make_mut(&mut source.user_defined),
                    rustfs_utils::http::SUFFIX_COMPRESSION,
                    "klauspost/compress/s2".to_string(),
                );
            }
            let mut target = source.clone();
            let mut metadata = target.user_defined.as_ref().clone();
            rustfs_utils::http::insert_str(&mut metadata, suffix, "128".to_string());
            metadata.insert(rustfs_utils::http::internal_key_rustfs(suffix), "64".to_string());
            target.user_defined = Arc::new(metadata);

            assert!(
                !overwrite_resume_for_target(&source, target),
                "conflicting aliases for {suffix} must fail closed"
            );

            rustfs_utils::http::insert_str(Arc::make_mut(&mut source.user_defined), suffix, "128".to_string());
            let mut target_without_marker = source.clone();
            rustfs_utils::http::remove_str(Arc::make_mut(&mut target_without_marker.user_defined), suffix);
            assert!(
                !overwrite_resume_for_target(&source, target_without_marker),
                "a missing target marker for {suffix} must fail closed"
            );
        }
    }

    #[test]
    fn test_data_movement_overwrite_resume_rejects_unreadable_actual_size() {
        let mut source = overwrite_equivalence_source();
        source.actual_size = 0;
        rustfs_utils::http::insert_str(
            Arc::make_mut(&mut source.user_defined),
            rustfs_utils::http::SUFFIX_COMPRESSION,
            "klauspost/compress/s2".to_string(),
        );
        rustfs_utils::http::insert_str(
            Arc::make_mut(&mut source.user_defined),
            SUFFIX_ACTUAL_SIZE,
            "invalid-source-size".to_string(),
        );
        let mut target = source.clone();
        rustfs_utils::http::insert_str(
            Arc::make_mut(&mut target.user_defined),
            SUFFIX_ACTUAL_SIZE,
            "invalid-target-size".to_string(),
        );

        assert!(!overwrite_resume_for_target(&source, target));
    }

    #[test]
    fn test_data_movement_overwrite_resume_rejects_missing_unreadable_actual_size() {
        let mut source = overwrite_equivalence_source();
        source.actual_size = 0;
        rustfs_utils::http::insert_str(
            Arc::make_mut(&mut source.user_defined),
            rustfs_utils::http::SUFFIX_COMPRESSION,
            "klauspost/compress/s2".to_string(),
        );
        let mut parts = source.parts.as_ref().clone();
        parts[0].actual_size = 0;
        source.parts = Arc::new(parts);

        assert!(!overwrite_resume_for_target(&source, source.clone()));
    }

    #[test]
    fn test_data_movement_overwrite_resume_accepts_checksum_alias_expansion() {
        let mut source = overwrite_equivalence_source();
        let checksum = rustfs_rio::Checksum::new_from_data(ChecksumType::CRC32C, b"checksum-payload")
            .expect("checksum should be created")
            .to_bytes(&[]);
        assert!(
            std::str::from_utf8(&checksum).is_err(),
            "wire checksum should exercise non-UTF-8 metadata"
        );
        source.checksum = Some(checksum);
        Arc::make_mut(&mut source.user_defined)
            .insert(format!("{}{SUFFIX_CRC}", rustfs_utils::http::MINIO_INTERNAL_PREFIX), String::new());

        let mut target = source.clone();
        rustfs_utils::http::insert_str(Arc::make_mut(&mut target.user_defined), SUFFIX_CRC, String::new());

        assert!(overwrite_resume_for_target(&source, target));
    }

    #[test]
    fn test_data_movement_overwrite_resume_accepts_empty_checksum_normalization() {
        let mut source = overwrite_equivalence_source();
        source.checksum = None;
        source.user_defined = Arc::new(HashMap::from([(
            format!("{}{SUFFIX_CRC}", rustfs_utils::http::MINIO_INTERNAL_PREFIX),
            String::new(),
        )]));
        let mut target = source.clone();
        target.user_defined = Arc::new(HashMap::new());

        assert!(is_equivalent_data_movement_object(&source, &target));
    }

    #[test]
    fn test_data_movement_overwrite_resume_rejects_checksum_alias_conflict() {
        let mut source = overwrite_equivalence_source();
        rustfs_utils::http::insert_str(Arc::make_mut(&mut source.user_defined), SUFFIX_CRC, "object-checksum".to_string());
        let mut target_without_marker = source.clone();
        rustfs_utils::http::remove_str(Arc::make_mut(&mut target_without_marker.user_defined), SUFFIX_CRC);
        assert!(!overwrite_resume_for_target(&source, target_without_marker));

        let mut target = source.clone();
        rustfs_utils::http::insert_str(Arc::make_mut(&mut target.user_defined), SUFFIX_CRC, "different".to_string());

        assert!(!overwrite_resume_for_target(&source, target));
    }

    #[test]
    fn test_data_movement_overwrite_resume_accepts_transition_alias_expansion() {
        let mut source = overwrite_equivalence_source();
        source.transitioned_object.name = "remote/object".to_string();
        source.transitioned_object.version_id = Uuid::from_u128(300).to_string();
        source.transitioned_object.tier = "WARM".to_string();
        source.transitioned_object.status = rustfs_filemeta::TRANSITION_COMPLETE.to_string();
        source.transition_version_state = rustfs_filemeta::TransitionVersionState::Exact;
        let markers = [
            (SUFFIX_TRANSITION_STATUS, source.transitioned_object.status.as_str()),
            (SUFFIX_TRANSITIONED_OBJECTNAME, source.transitioned_object.name.as_str()),
            (SUFFIX_TRANSITIONED_VERSION_ID, source.transitioned_object.version_id.as_str()),
            (SUFFIX_TRANSITIONED_VERSION_STATE, "exact"),
            (SUFFIX_TRANSITION_TIER, source.transitioned_object.tier.as_str()),
        ];
        for (suffix, value) in markers {
            Arc::make_mut(&mut source.user_defined)
                .insert(format!("{}{suffix}", rustfs_utils::http::MINIO_INTERNAL_PREFIX), value.to_string());
        }

        let mut target = source.clone();
        for (suffix, value) in markers {
            rustfs_utils::http::insert_str(Arc::make_mut(&mut target.user_defined), suffix, value.to_string());
        }
        assert!(overwrite_resume_for_target(&source, target.clone()));

        target.transitioned_object.tier = "OTHER".to_string();
        assert!(!overwrite_resume_for_target(&source, target));
    }

    #[test]
    fn test_data_movement_overwrite_resume_accepts_empty_transition_marker_normalization() {
        for value in [
            String::new(),
            "\0".repeat(16),
            Uuid::nil().to_string(),
            Uuid::nil().simple().to_string(),
        ] {
            let mut source = overwrite_equivalence_source();
            Arc::make_mut(&mut source.user_defined).insert(
                format!("{}{SUFFIX_TRANSITIONED_VERSION_ID}", rustfs_utils::http::MINIO_INTERNAL_PREFIX),
                value,
            );
            Arc::make_mut(&mut source.user_defined).insert(
                format!("{}{SUFFIX_TRANSITIONED_VERSION_STATE}", rustfs_utils::http::MINIO_INTERNAL_PREFIX),
                "unknown".to_string(),
            );
            let mut target = source.clone();
            rustfs_utils::http::remove_str(Arc::make_mut(&mut target.user_defined), SUFFIX_TRANSITIONED_VERSION_ID);
            rustfs_utils::http::remove_str(Arc::make_mut(&mut target.user_defined), SUFFIX_TRANSITIONED_VERSION_STATE);

            assert!(overwrite_resume_for_target(&source, target));
        }
    }

    #[test]
    fn test_data_movement_overwrite_resume_rejects_unparsed_transition_case_alias_mismatch() {
        let mut source = overwrite_equivalence_source();
        Arc::make_mut(&mut source.user_defined).insert("X-Minio-Internal-transition-tier".to_string(), "source-tier".to_string());
        let mut target = source.clone();
        Arc::make_mut(&mut target.user_defined).insert("X-Minio-Internal-transition-tier".to_string(), "target-tier".to_string());

        assert!(!overwrite_resume_for_target(&source, target));
    }

    #[test]
    fn test_data_movement_overwrite_resume_accepts_rebuilt_transition_case_alias() {
        let mut source = overwrite_equivalence_source();
        source.transitioned_object.tier = "WARM".to_string();
        rustfs_utils::http::insert_str(Arc::make_mut(&mut source.user_defined), SUFFIX_TRANSITION_TIER, "WARM".to_string());
        Arc::make_mut(&mut source.user_defined).insert("X-Minio-Internal-transition-tier".to_string(), "WARM".to_string());
        let mut target = source.clone();
        Arc::make_mut(&mut target.user_defined).remove("X-Minio-Internal-transition-tier");

        assert!(overwrite_resume_for_target(&source, target));
    }

    #[test]
    fn test_data_movement_overwrite_resume_accepts_target_local_layout_marker() {
        let source_data_dir = Uuid::from_u128(100);
        let mut source = overwrite_equivalence_source();
        source.data_dir = Some(source_data_dir);
        let mut source_metadata = source.user_defined.as_ref().clone();
        rustfs_utils::http::insert_str(
            &mut source_metadata,
            crate::object_api::ENCRYPTED_PART_LAYOUT_QUORUM_SUFFIX,
            source_data_dir.to_string(),
        );
        source.user_defined = Arc::new(source_metadata);

        let target_data_dir = Uuid::from_u128(200);
        let mut target = source.clone();
        target.data_dir = Some(target_data_dir);
        let mut target_metadata = target.user_defined.as_ref().clone();
        rustfs_utils::http::insert_str(
            &mut target_metadata,
            crate::object_api::ENCRYPTED_PART_LAYOUT_QUORUM_SUFFIX,
            target_data_dir.to_string(),
        );
        target.user_defined = Arc::new(target_metadata);
        assert!(overwrite_resume_for_target(&source, target.clone()));

        let mut target_without_marker = target.clone();
        rustfs_utils::http::remove_str(
            Arc::make_mut(&mut target_without_marker.user_defined),
            crate::object_api::ENCRYPTED_PART_LAYOUT_QUORUM_SUFFIX,
        );
        assert!(overwrite_resume_for_target(&source, target_without_marker.clone()));
        target_without_marker.data_dir = None;
        assert!(!overwrite_resume_for_target(&source, target_without_marker));

        let mut source_without_marker = source.clone();
        rustfs_utils::http::remove_str(
            Arc::make_mut(&mut source_without_marker.user_defined),
            crate::object_api::ENCRYPTED_PART_LAYOUT_QUORUM_SUFFIX,
        );
        assert!(overwrite_resume_for_target(&source_without_marker, target.clone()));
        source_without_marker.data_dir = Some(Uuid::nil());
        assert!(!overwrite_resume_for_target(&source_without_marker, target.clone()));

        let mut invalid_target_metadata = target.user_defined.as_ref().clone();
        rustfs_utils::http::insert_str(
            &mut invalid_target_metadata,
            crate::object_api::ENCRYPTED_PART_LAYOUT_QUORUM_SUFFIX,
            source_data_dir.to_string(),
        );
        target.user_defined = Arc::new(invalid_target_metadata);
        assert!(!overwrite_resume_for_target(&source, target));
    }

    #[test]
    fn test_data_movement_overwrite_resume_rejects_missing_part_checksum() {
        let source = overwrite_equivalence_source();
        let mut target = source.clone();
        let mut parts = target.parts.as_ref().clone();
        parts[0].checksums = None;
        target.parts = Arc::new(parts);

        assert!(!overwrite_resume_for_target_with_checksums(&source, target, true));
    }

    #[test]
    fn test_data_movement_overwrite_resume_accepts_dropped_part_index() {
        let source = overwrite_equivalence_source();
        let mut target = source.clone();
        let mut parts = target.parts.as_ref().clone();
        parts[0].index = None;
        target.parts = Arc::new(parts);

        assert!(overwrite_resume_for_target(&source, target));
    }

    #[test]
    fn test_data_movement_overwrite_resume_rejects_target_only_part_index() {
        let mut source = overwrite_equivalence_source();
        let mut source_parts = source.parts.as_ref().clone();
        source_parts[0].index = None;
        source.parts = Arc::new(source_parts);
        let mut target = source.clone();
        let mut target_parts = target.parts.as_ref().clone();
        target_parts[0].index = Some(Bytes::from_static(&[9]));
        target.parts = Arc::new(target_parts);

        assert!(!overwrite_resume_for_target(&source, target));
    }

    #[test]
    fn test_data_movement_overwrite_resume_accepts_generated_part_checksum_marker() {
        let source = overwrite_equivalence_source();
        let mut target = source.clone();
        rustfs_utils::http::insert_str(
            Arc::make_mut(&mut target.user_defined),
            SUFFIX_PART_CHECKSUMS,
            r#"[[1,[["CRC32C","part-checksum"]]]]"#.to_string(),
        );

        assert!(overwrite_resume_for_target(&source, target));
    }

    fn overwrite_equivalence_source_with_two_parts() -> ObjectInfo {
        let source = overwrite_equivalence_source();
        let mut parts = source.parts.as_ref().clone();
        let mut second_part = parts[0].clone();
        second_part.number = 2;
        second_part.etag = "part-etag-2".to_string();
        second_part.index = Some(Bytes::from_static(&[4, 5, 6]));
        second_part.checksums = Some(HashMap::from([(ChecksumType::CRC32C.to_string(), "part-checksum-2".to_string())]));
        parts.push(second_part);

        ObjectInfo {
            parts: Arc::new(parts),
            ..source
        }
    }

    #[test]
    fn test_data_movement_overwrite_resume_accepts_parts_reordered_by_number() {
        let source = overwrite_equivalence_source_with_two_parts();
        let mut target = source.clone();
        let mut parts = target.parts.as_ref().clone();
        parts.reverse();
        target.parts = Arc::new(parts);

        assert!(overwrite_resume_for_target(&source, target));
    }

    #[test]
    fn test_data_movement_overwrite_resume_rejects_duplicate_part_number() {
        let source = overwrite_equivalence_source_with_two_parts();
        let mut target = source.clone();
        let mut parts = target.parts.as_ref().clone();
        parts[1].number = parts[0].number;
        target.parts = Arc::new(parts);

        assert!(!overwrite_resume_for_target(&source, target));
    }

    #[test]
    fn test_data_movement_overwrite_resume_rejects_version_purge_mismatch() {
        let source = overwrite_equivalence_source();
        let target = ObjectInfo {
            version_purge_status_internal: Some("arn:minio:replication:target=COMPLETE;".to_string()),
            version_purge_status: VersionPurgeStatusType::Complete,
            ..source.clone()
        };

        assert!(!overwrite_resume_for_target(&source, target));
    }

    #[test]
    fn test_data_movement_overwrite_resume_rejects_replication_mismatch() {
        let source = overwrite_equivalence_source();
        let target = ObjectInfo {
            replication_status_internal: Some("arn:minio:replication:target=FAILED;".to_string()),
            replication_status: ReplicationStatusType::Failed,
            ..source.clone()
        };

        assert!(!overwrite_resume_for_target(&source, target));
    }

    #[test]
    fn test_data_movement_overwrite_resume_recognizes_a_legacy_moved_tag_clear() {
        let source = ObjectInfo {
            data_dir: Some(Uuid::new_v4()),
            mod_time: Some(OffsetDateTime::UNIX_EPOCH),
            explicit_tag_clear: true,
            ..Default::default()
        };
        let mut file = FileInfo {
            data_dir: Some(Uuid::new_v4()),
            metadata: data_movement_user_defined(&source),
            ..Default::default()
        };
        // Old movers wrote the empty tag proof but omitted the empty tag field.
        assert_eq!(file.metadata.remove(AMZ_OBJECT_TAGGING).as_deref(), Some(""));
        file.set_data_moved();
        let legacy = ObjectInfo {
            data_dir: file.data_dir,
            user_defined: Arc::new(file.metadata.clone()),
            explicit_tag_clear: false,
            ..source.clone()
        };
        assert!(overwrite_resume_for_target(&source, legacy.clone()));
        assert!(overwrite_resume_for_target(&legacy, source.clone()));

        let mut changed = source.clone();
        changed.data_dir = Some(Uuid::new_v4());
        assert!(!overwrite_resume_for_target(&changed, legacy.clone()));
        file.acknowledge_data_movement();
        let unowned = ObjectInfo {
            user_defined: Arc::new(file.metadata),
            ..legacy
        };
        assert!(!overwrite_resume_for_target(&source, unowned));
    }

    #[test]
    fn test_data_movement_overwrite_resume_rejects_tag_mismatch() {
        let source = overwrite_equivalence_source();
        let target = ObjectInfo {
            user_tags: Arc::new(String::new()),
            ..source.clone()
        };

        assert!(!overwrite_resume_for_target(&source, target));
    }

    #[test]
    fn test_data_movement_overwrite_resume_rejects_expires_mismatch() {
        let source = overwrite_equivalence_source();
        let target = ObjectInfo {
            expires: None,
            ..source.clone()
        };

        assert!(!overwrite_resume_for_target(&source, target));
    }

    #[test]
    fn test_resolve_data_movement_overwrite_resume_result_accepts_equivalent_target() {
        let source = ObjectInfo {
            version_id: Some(Uuid::nil()),
            size: 128,
            etag: Some("etag-value".to_string()),
            mod_time: Some(OffsetDateTime::UNIX_EPOCH),
            ..Default::default()
        };
        let err = Error::DataMovementOverwriteErr("bucket".to_string(), "object".to_string(), "version".to_string());

        let should_resume = resolve_data_movement_overwrite_resume_result(&err, Ok(Some(source.clone())), &source, 0, 1)
            .expect("equivalent overwrite target should be evaluated");

        assert!(should_resume);
    }

    #[test]
    fn test_overwrite_resume_accepts_owned_target_without_legacy_checksum_sidecar() {
        let mut source = overwrite_equivalence_source();
        let mut source_parts = source.parts.as_ref().clone();
        source_parts.push(ObjectPartInfo {
            number: 2,
            etag: "second-part-etag".to_string(),
            size: 64,
            actual_size: 64,
            checksums: Some(HashMap::from([(ChecksumType::CRC32C.to_string(), "second-part-checksum".to_string())])),
            ..Default::default()
        });
        source.parts = Arc::new(source_parts);
        let mut target = source.clone();
        let mut target_parts = target.parts.as_ref().clone();
        for part in &mut target_parts {
            part.checksums = None;
        }
        target.parts = Arc::new(target_parts);
        let err = Error::DataMovementOverwriteErr("bucket".to_string(), "object".to_string(), "version".to_string());

        assert!(
            resolve_data_movement_overwrite_resume_result_for(&err, Ok(Some(target.clone())), &source, 0, 1, false)
                .expect("compatible migration should accept an omitted optional checksum sidecar")
        );
        assert!(
            !resolve_data_movement_overwrite_resume_result_for(&err, Ok(Some(target)), &source, 0, 1, true)
                .expect("an unowned target must not bypass fleet-confirmed checksum comparison")
        );

        let mut owned_target = source.clone();
        let mut owned_target_parts = owned_target.parts.as_ref().clone();
        for part in &mut owned_target_parts {
            part.checksums = None;
        }
        owned_target.parts = Arc::new(owned_target_parts);
        rustfs_utils::http::insert_str(Arc::make_mut(&mut owned_target.user_defined), SUFFIX_DATA_MOVED, "true".to_string());
        rustfs_utils::http::insert_str(
            Arc::make_mut(&mut owned_target.user_defined),
            SUFFIX_DATA_MOVED_TAGS,
            "v1:tag=value".to_string(),
        );
        assert!(
            resolve_data_movement_overwrite_resume_result_for(&err, Ok(Some(owned_target.clone())), &source, 0, 1, true,)
                .expect("an owned pre-gate target should remain compatible after enabling checksum persistence")
        );

        let mut partial_target = owned_target.clone();
        let mut partial_target_parts = partial_target.parts.as_ref().clone();
        partial_target_parts[0].checksums.clone_from(&source.parts[0].checksums);
        partial_target.parts = Arc::new(partial_target_parts);
        assert!(
            !resolve_data_movement_overwrite_resume_result_for(&err, Ok(Some(partial_target)), &source, 0, 1, true)
                .expect("a partially missing checksum sidecar must fail closed")
        );

        let mut corrupt_target = owned_target.clone();
        rustfs_utils::http::insert_str(Arc::make_mut(&mut corrupt_target.user_defined), SUFFIX_PART_CHECKSUMS, String::new());
        assert!(
            !resolve_data_movement_overwrite_resume_result_for(&err, Ok(Some(corrupt_target)), &source, 0, 1, true)
                .expect("a present but empty checksum sidecar must fail closed")
        );

        let mut conflicting_target = owned_target;
        let mut conflicting_target_parts = conflicting_target.parts.as_ref().clone();
        conflicting_target_parts[0].checksums = Some(HashMap::from([(
            ChecksumType::CRC32C.to_string(),
            "conflicting-part-checksum".to_string(),
        )]));
        conflicting_target.parts = Arc::new(conflicting_target_parts);
        assert!(
            !resolve_data_movement_overwrite_resume_result_for(&err, Ok(Some(conflicting_target)), &source, 0, 1, true)
                .expect("a conflicting checksum sidecar must fail closed")
        );
    }

    #[test]
    fn test_invalid_upload_accepts_versioned_target_taken_over_by_old_node() {
        let mut source = overwrite_equivalence_source();
        let mut source_parts = source.parts.as_ref().clone();
        source_parts[0].checksums = None;
        source.parts = Arc::new(source_parts);
        let mut target = ObjectInfo {
            mod_time: OffsetDateTime::UNIX_EPOCH.checked_add(time::Duration::SECOND),
            ..source.clone()
        };
        let err = Error::InvalidUploadID("bucket".to_string(), "object".to_string(), "upload-id".to_string());
        assert!(
            !resolve_data_movement_overwrite_resume_result(&err, Ok(Some(target.clone())), &source, 0, 1)
                .expect("an unrelated invalid upload must not accept a different target")
        );
        let upload_identity = data_movement_upload_identity(&source);
        rustfs_utils::http::insert_str(Arc::make_mut(&mut target.user_defined), SUFFIX_DATA_MOVEMENT_UPLOAD, upload_identity);
        let should_resume = resolve_data_movement_overwrite_resume_result(&err, Ok(Some(target.clone())), &source, 0, 1)
            .expect("an old-node completion must make its target version authoritative");

        assert!(should_resume);

        target.etag = Some("etag-client-write".to_string());
        assert!(
            !resolve_data_movement_overwrite_resume_result(&err, Ok(Some(target.clone())), &source, 0, 1)
                .expect("a takeover target with changed content must be rejected")
        );

        target.etag.clone_from(&source.etag);
        target.parts = Arc::new(Vec::new());
        assert!(
            !resolve_data_movement_overwrite_resume_result(&err, Ok(Some(target.clone())), &source, 0, 1)
                .expect("a partial old-node completion must not replace the source")
        );

        target.parts.clone_from(&source.parts);
        let mut newer_source = source.clone();
        newer_source.mod_time = OffsetDateTime::UNIX_EPOCH.checked_add(time::Duration::SECOND * 2);
        assert!(
            !resolve_data_movement_overwrite_resume_result(&err, Ok(Some(target)), &newer_source, 0, 1)
                .expect("a stale takeover marker must not accept a newer source generation")
        );

        let mut missing_time_source = source.clone();
        missing_time_source.mod_time = None;
        let mut missing_time_target = missing_time_source.clone();
        missing_time_target.mod_time = OffsetDateTime::UNIX_EPOCH.checked_add(time::Duration::SECOND);
        let upload_identity = data_movement_upload_identity(&missing_time_source);
        rustfs_utils::http::insert_str(
            Arc::make_mut(&mut missing_time_target.user_defined),
            SUFFIX_DATA_MOVEMENT_UPLOAD,
            upload_identity,
        );
        assert!(
            !resolve_data_movement_overwrite_resume_result(&err, Ok(Some(missing_time_target)), &missing_time_source, 0, 1)
                .expect("a takeover target must not replace a source with no generation timestamp")
        );

        let legacy_source = overwrite_equivalence_source();
        let mut legacy_target = legacy_source.clone();
        legacy_target.mod_time = OffsetDateTime::UNIX_EPOCH.checked_add(time::Duration::SECOND);
        let mut legacy_target_parts = legacy_target.parts.as_ref().clone();
        legacy_target_parts[0].checksums = None;
        legacy_target.parts = Arc::new(legacy_target_parts);
        let upload_identity = data_movement_upload_identity(&legacy_source);
        rustfs_utils::http::insert_str(
            Arc::make_mut(&mut legacy_target.user_defined),
            SUFFIX_DATA_MOVEMENT_UPLOAD,
            upload_identity,
        );
        assert!(
            !resolve_data_movement_overwrite_resume_result_for(&err, Ok(Some(legacy_target)), &legacy_source, 0, 1, true)
                .expect("an old-node takeover must not discard legacy part checksums")
        );
    }

    #[test]
    fn issue_11024_system_record_conflicts_preserve_the_precondition_and_existing_resume_paths() {
        let bucket = crate::disk::RUSTFS_META_BUCKET;
        let mut source = ObjectInfo {
            bucket: bucket.to_owned(),
            name: "config/iam/format.json".to_owned(),
            mod_time: Some(OffsetDateTime::now_utc()),
            ..Default::default()
        };
        let mut target = ObjectInfo {
            mod_time: Some(OffsetDateTime::UNIX_EPOCH),
            ..source.clone()
        };
        for (key, kind) in [
            ("config/iam/format.json", "IAM format"),
            ("config/iam/users/person/identity.json", "IAM identity"),
            ("config/iam/service-accounts/person/identity.json", "IAM identity"),
            ("config/iam/sts/person/identity.json", "IAM identity"),
            ("config/iam/groups/team/members.json", "IAM group"),
            ("config/iam/policies/role/policy.json", "IAM policy"),
            ("config/iam/policydb/users/person.json", "IAM policy mapping"),
            ("buckets/interop/.metadata.bin", "bucket metadata"),
        ] {
            source.name = key.to_owned();
            target.name = key.to_owned();
            let err = check_decommission_system_record(bucket, &source, &target, 0, 2).expect_err("older unowned target");
            assert!(matches!(data_movement_stage_source(&err), Some(Error::PreconditionFailed)));
            let message = err.to_string();
            assert!(message.contains(kind) && message.contains("source pool 0") && message.contains("target pool 2"));
            assert!(message.contains("Keep both pools attached"));
            assert!(!message.contains(key) && !message.contains("person"));
            check_decommission_system_record("ordinary", &source, &target, 0, 1).expect("user key");
            check_decommission_system_record(bucket, &source, &source, 0, 1).expect("same generation");
            check_decommission_system_record(bucket, &target, &source, 0, 1).expect("newer target");
            let mut owned = target.clone();
            let metadata = Arc::make_mut(&mut owned.user_defined);
            rustfs_utils::http::insert_str(metadata, SUFFIX_DATA_MOVED, "true".to_owned());
            rustfs_utils::http::insert_str(metadata, SUFFIX_DATA_MOVED_TAGS, "v1:".to_owned());
            assert!(is_owned_data_movement_target(&owned));
            check_decommission_system_record(bucket, &source, &owned, 0, 1).expect("owned replacement");
            let previous_move = ObjectInfo {
                mod_time: source.mod_time,
                ..owned.clone()
            };
            check_decommission_system_record(bucket, &previous_move, &target, 0, 1).expect_err("source ownership alone");
            let mut partial = target.clone();
            Arc::make_mut(&mut partial.user_defined)
                .insert(rustfs_utils::http::internal_key_rustfs(SUFFIX_DATA_MOVED), "true".to_owned());
            check_decommission_system_record(bucket, &source, &partial, 0, 1).expect_err("single marker");
            let mut takeover = target.clone();
            rustfs_utils::http::insert_str(
                Arc::make_mut(&mut takeover.user_defined),
                SUFFIX_DATA_MOVEMENT_UPLOAD,
                data_movement_upload_identity(&source),
            );
            check_decommission_system_record(bucket, &source, &takeover, 0, 1).expect("matching old-node takeover");
            takeover.etag = Some("unrelated".to_owned());
            check_decommission_system_record(bucket, &source, &takeover, 0, 1).expect_err("mismatched takeover");
        }
        for (key, prefix) in [
            ("config/iam/format.json.old", "config"),
            ("config/iam/groups/team/members.json.old", "config"),
            ("config/iam/users/person/other.json", "config"),
            ("buckets/interop/nested/.metadata.bin", "buckets"),
        ] {
            source.name = key.to_owned();
            target.name = key.to_owned();
            assert_eq!(decommission_system_record_kind(bucket, key), Some(prefix));
            check_decommission_system_record(bucket, &source, &target, 0, 1).expect_err("generic system record conflict");
        }
        for key in [
            "config/iam/plugin-delegations/",
            "config/mfa/",
            "buckets//.metadata.bin",
            "buckets/photos/.usage-cache.bin",
            "buckets/photos/.usage-progress.json",
            scanner_backlog::SCANNER_PAUSE_BACKLOG_PATH,
            "s3tables-old/catalog/head",
            "s3express/state.json",
            "tmp/config/config.json",
        ] {
            source.name = key.to_owned();
            target.name = key.to_owned();
            assert_eq!(decommission_system_record_kind(bucket, key), None, "{key}");
            check_decommission_system_record(bucket, &source, &target, 0, 1).expect("outside generic retirement");
        }
    }

    #[test]
    fn issue_11028_system_record_scope_follows_retired_namespaces() {
        let bucket = crate::disk::RUSTFS_META_BUCKET;
        for key in [
            "config/erasure-ec-lock.json",
            "config/iam/initial-access.json",
            "config/replication/state.json",
            "config/replication-v2/state.json",
            "buckets/.usage.v2.json",
            "buckets/interop/hourly-lifecycle/rules.json",
            "ilm/recovery-controls/control.json",
            "s3tables/catalog/namespaces/analytics/@latest",
            "s3vectors/catalog/indexes/photos/@latest",
        ] {
            assert!(decommission_system_record_kind(bucket, key).is_some(), "{key}");
            assert_eq!(decommission_system_record_kind("ordinary", key), None);
        }
    }

    #[test]
    fn test_precondition_conflict_accepts_newer_unversioned_target() {
        for version_id in [None, Some(Uuid::nil())] {
            let source = ObjectInfo {
                version_id,
                size: 128,
                etag: Some("etag-source".to_string()),
                mod_time: Some(OffsetDateTime::UNIX_EPOCH),
                ..Default::default()
            };
            let target = ObjectInfo {
                etag: Some("etag-client-write".to_string()),
                mod_time: OffsetDateTime::UNIX_EPOCH.checked_add(time::Duration::SECOND),
                ..source.clone()
            };

            let should_resume =
                resolve_data_movement_overwrite_resume_result(&Error::PreconditionFailed, Ok(Some(target)), &source, 0, 1)
                    .expect("precondition conflict target should be evaluated");

            assert!(should_resume);
        }
    }

    #[test]
    fn test_precondition_conflict_accepts_equivalent_target() {
        let source = ObjectInfo {
            size: 128,
            etag: Some("etag-source".to_string()),
            mod_time: Some(OffsetDateTime::UNIX_EPOCH),
            ..Default::default()
        };

        let should_resume =
            resolve_data_movement_overwrite_resume_result(&Error::PreconditionFailed, Ok(Some(source.clone())), &source, 0, 1)
                .expect("equivalent precondition target should be evaluated");

        assert!(should_resume);
    }

    #[test]
    fn test_precondition_conflict_rejects_non_newer_unversioned_target() {
        let source = ObjectInfo {
            size: 128,
            etag: Some("etag-source".to_string()),
            mod_time: Some(OffsetDateTime::UNIX_EPOCH),
            ..Default::default()
        };
        let target = ObjectInfo {
            etag: Some("etag-conflict".to_string()),
            ..source.clone()
        };

        let should_resume =
            resolve_data_movement_overwrite_resume_result(&Error::PreconditionFailed, Ok(Some(target)), &source, 0, 1)
                .expect("precondition conflict target should be evaluated");

        assert!(!should_resume);
    }

    #[test]
    fn test_precondition_conflict_accepts_only_newer_null_delete_marker() {
        for version_id in [None, Some(Uuid::nil())] {
            let source = ObjectInfo {
                version_id,
                size: 128,
                etag: Some("etag-source".to_string()),
                mod_time: Some(OffsetDateTime::UNIX_EPOCH),
                ..Default::default()
            };
            let target = ObjectInfo {
                delete_marker: true,
                etag: None,
                mod_time: OffsetDateTime::UNIX_EPOCH.checked_add(time::Duration::SECOND),
                ..source.clone()
            };

            assert!(
                resolve_data_movement_overwrite_resume_result(
                    &Error::PreconditionFailed,
                    Ok(Some(target.clone())),
                    &source,
                    0,
                    1,
                )
                .expect("newer null delete marker should be evaluated")
            );

            let mut same_time = target.clone();
            same_time.mod_time = source.mod_time;
            assert!(
                !resolve_data_movement_overwrite_resume_result(&Error::PreconditionFailed, Ok(Some(same_time)), &source, 0, 1,)
                    .expect("same-generation null delete marker should be rejected")
            );

            let mut versioned = target;
            versioned.version_id = Some(Uuid::new_v4());
            assert!(
                !resolve_data_movement_overwrite_resume_result(&Error::PreconditionFailed, Ok(Some(versioned)), &source, 0, 1,)
                    .expect("a UUID delete marker must not erase a null source version")
            );
        }
    }

    /// The resume adjudication tells a target that holds the source version
    /// (equivalent, an old node's upload takeover, a legacy checksum target)
    /// from a newer unversioned object that replaced it, and accepts neither
    /// when the target's remote tier tuple differs (rustfs/backlog#2873).
    #[test]
    fn overwrite_resume_copy_separates_committed_from_superseded_targets() {
        let classify = |err: &Error, target: &ObjectInfo, source: &ObjectInfo| {
            resolve_data_movement_overwrite_resume_copy(err, Ok(Some(target.clone())), source, 0, 1, true)
                .expect("the target should be evaluated")
                .map(|(copy, _)| copy)
        };
        let overwrite = Error::DataMovementOverwriteErr("bucket".to_string(), "object".to_string(), "version".to_string());
        let mut source = overwrite_equivalence_source();
        source.transitioned_object.status = rustfs_filemeta::TRANSITION_COMPLETE.to_string();
        source.transitioned_object.tier = "WARM".to_string();
        source.transitioned_object.name = "remote/object".to_string();
        source.transitioned_object.version_id = "remote-version".to_string();

        assert_eq!(classify(&overwrite, &source, &source), Some(DataMovementCopy::Committed));

        let mut legacy = source.clone();
        let mut legacy_parts = legacy.parts.as_ref().clone();
        legacy_parts[0].checksums = None;
        legacy.parts = Arc::new(legacy_parts);
        let legacy_metadata = Arc::make_mut(&mut legacy.user_defined);
        rustfs_utils::http::insert_str(legacy_metadata, SUFFIX_DATA_MOVED, "true".to_string());
        rustfs_utils::http::insert_str(legacy_metadata, SUFFIX_DATA_MOVED_TAGS, "v1:tag=value".to_string());
        assert_eq!(classify(&overwrite, &legacy, &source), Some(DataMovementCopy::Committed));

        let mut takeover_source = source.clone();
        let mut takeover_parts = takeover_source.parts.as_ref().clone();
        takeover_parts[0].checksums = None;
        takeover_source.parts = Arc::new(takeover_parts);
        let mut takeover = ObjectInfo {
            mod_time: OffsetDateTime::UNIX_EPOCH.checked_add(time::Duration::SECOND),
            ..takeover_source.clone()
        };
        rustfs_utils::http::insert_str(
            Arc::make_mut(&mut takeover.user_defined),
            SUFFIX_DATA_MOVEMENT_UPLOAD,
            data_movement_upload_identity(&takeover_source),
        );
        let invalid_upload = Error::InvalidUploadID("bucket".to_string(), "object".to_string(), "upload-id".to_string());
        assert_eq!(classify(&invalid_upload, &takeover, &takeover_source), Some(DataMovementCopy::Committed));

        for (err, target, target_source) in [
            (&overwrite, &source, &source),
            (&overwrite, &legacy, &source),
            (&invalid_upload, &takeover, &takeover_source),
        ] {
            let mut other_remote = target.clone();
            other_remote.transitioned_object.name = "remote/other".to_string();
            assert_eq!(
                classify(err, &other_remote, target_source),
                None,
                "a different remote tuple is not a copy"
            );
        }

        let mut null_source = source;
        null_source.version_id = None;
        let newer_null = ObjectInfo {
            etag: Some("etag-client-write".to_string()),
            mod_time: OffsetDateTime::UNIX_EPOCH.checked_add(time::Duration::SECOND),
            transitioned_object: Default::default(),
            ..null_source.clone()
        };
        assert_eq!(
            classify(&Error::PreconditionFailed, &newer_null, &null_source),
            Some(DataMovementCopy::Superseded)
        );
        assert_eq!(
            classify(&overwrite, &newer_null, &null_source),
            None,
            "only a precondition conflict can be superseded"
        );
    }

    #[test]
    fn test_overwrite_error_rejects_newer_unversioned_target() {
        let source = ObjectInfo {
            size: 128,
            etag: Some("etag-source".to_string()),
            mod_time: Some(OffsetDateTime::UNIX_EPOCH),
            ..Default::default()
        };
        let target = ObjectInfo {
            etag: Some("etag-client-write".to_string()),
            mod_time: OffsetDateTime::UNIX_EPOCH.checked_add(time::Duration::SECOND),
            ..source.clone()
        };
        let err = Error::DataMovementOverwriteErr("bucket".to_string(), "object".to_string(), "version".to_string());

        let should_resume = resolve_data_movement_overwrite_resume_result(&err, Ok(Some(target)), &source, 0, 1)
            .expect("pool-selection overwrite must require target equivalence");

        assert!(!should_resume);
    }

    #[test]
    fn test_precondition_conflict_rejects_newer_versioned_target() {
        let source = ObjectInfo {
            size: 128,
            etag: Some("etag-source".to_string()),
            mod_time: Some(OffsetDateTime::UNIX_EPOCH),
            ..Default::default()
        };
        let target = ObjectInfo {
            version_id: Some(Uuid::from_u128(2)),
            etag: Some("etag-conflict".to_string()),
            mod_time: OffsetDateTime::UNIX_EPOCH.checked_add(time::Duration::SECOND),
            ..source.clone()
        };

        let should_resume =
            resolve_data_movement_overwrite_resume_result(&Error::PreconditionFailed, Ok(Some(target)), &source, 0, 1)
                .expect("versioned conflict target should be evaluated");

        assert!(!should_resume);
    }

    #[test]
    fn test_precondition_conflict_rejects_versioned_source_with_unversioned_target() {
        let source = ObjectInfo {
            version_id: Some(Uuid::from_u128(1)),
            size: 128,
            etag: Some("etag-source".to_string()),
            mod_time: Some(OffsetDateTime::UNIX_EPOCH),
            ..Default::default()
        };
        let target = ObjectInfo {
            version_id: None,
            etag: Some("etag-conflict".to_string()),
            mod_time: OffsetDateTime::UNIX_EPOCH.checked_add(time::Duration::SECOND),
            ..source.clone()
        };

        let should_resume =
            resolve_data_movement_overwrite_resume_result(&Error::PreconditionFailed, Ok(Some(target)), &source, 0, 1)
                .expect("versioned source conflict should be evaluated");

        assert!(!should_resume);
    }

    #[test]
    fn test_rebalance_overwrite_resume_accepts_equivalent_target_version() {
        let source = ObjectInfo {
            version_id: Some(Uuid::from_u128(1)),
            size: 128,
            etag: Some("etag-value".to_string()),
            mod_time: Some(OffsetDateTime::UNIX_EPOCH),
            user_defined: Arc::new(HashMap::from([("x-amz-meta-key".to_string(), "value".to_string())])),
            ..Default::default()
        };
        let err = Error::DataMovementOverwriteErr("bucket".to_string(), "object".to_string(), "version".to_string());

        let should_resume = resolve_data_movement_overwrite_resume_result(&err, Ok(Some(source.clone())), &source, 2, 3)
            .expect("rebalance overwrite should converge when the target version is equivalent");

        assert!(should_resume);
    }

    #[test]
    fn test_resolve_data_movement_overwrite_resume_result_rejects_source_pool_target() {
        let source = ObjectInfo {
            version_id: Some(Uuid::nil()),
            size: 128,
            etag: Some("etag-value".to_string()),
            mod_time: Some(OffsetDateTime::UNIX_EPOCH),
            ..Default::default()
        };
        let err = Error::DataMovementOverwriteErr("bucket".to_string(), "object".to_string(), "version".to_string());

        let should_resume = resolve_data_movement_overwrite_resume_result(&err, Ok(Some(source.clone())), &source, 0, 0)
            .expect("source-pool target should be rejected before target lookup");

        assert!(!should_resume);
    }

    #[test]
    fn test_rebalance_overwrite_resume_rejects_different_target_version() {
        let source = ObjectInfo {
            version_id: Some(Uuid::from_u128(1)),
            size: 128,
            etag: Some("etag-value".to_string()),
            mod_time: Some(OffsetDateTime::UNIX_EPOCH),
            ..Default::default()
        };
        let target = ObjectInfo {
            version_id: Some(Uuid::from_u128(2)),
            ..source.clone()
        };
        let err = Error::DataMovementOverwriteErr("bucket".to_string(), "object".to_string(), "version".to_string());

        let should_resume = resolve_data_movement_overwrite_resume_result(&err, Ok(Some(target)), &source, 2, 3)
            .expect("rebalance overwrite should evaluate a different target version");

        assert!(!should_resume);
    }

    #[test]
    fn test_resolve_data_movement_overwrite_resume_result_rejects_non_equivalent_target() {
        let source = ObjectInfo {
            version_id: Some(Uuid::nil()),
            size: 128,
            etag: Some("etag-source".to_string()),
            ..Default::default()
        };
        let target = ObjectInfo {
            etag: Some("etag-target".to_string()),
            ..source.clone()
        };
        let err = Error::DataMovementOverwriteErr("bucket".to_string(), "object".to_string(), "version".to_string());

        let should_resume = resolve_data_movement_overwrite_resume_result(&err, Ok(Some(target)), &source, 0, 1)
            .expect("non-equivalent overwrite target should be evaluated");

        assert!(!should_resume);
    }

    #[test]
    fn test_resolve_data_movement_overwrite_resume_result_propagates_target_lookup_error() {
        let source = ObjectInfo::default();
        let err = Error::DataMovementOverwriteErr("bucket".to_string(), "object".to_string(), "version".to_string());
        let result = resolve_data_movement_overwrite_resume_result(&err, Err(Error::SlowDown), &source, 0, 1);

        assert!(matches!(result, Err(Error::SlowDown)));
    }

    #[test]
    fn test_resolve_data_movement_overwrite_resume_result_ignores_non_overwrite_error() {
        let source = ObjectInfo::default();
        let result = resolve_data_movement_overwrite_resume_result(&Error::SlowDown, Err(Error::FileAccessDenied), &source, 0, 1)
            .expect("non-overwrite errors should not query target equivalence");

        assert!(!result);
    }

    #[test]
    fn decommission_reconciles_only_the_original_plain_copy_without_an_actual_size_marker() {
        let etag = "0123456789abcdef0123456789abcdef";
        let origin = ObjectInfo {
            bucket: "source".to_owned(),
            name: "image.jpg".to_owned(),
            size: 64,
            actual_size: 64,
            etag: Some(etag.to_owned()),
            parts: Arc::new(vec![ObjectPartInfo {
                number: 1,
                size: 64,
                actual_size: 64,
                etag: etag.to_owned(),
                ..Default::default()
            }]),
            mod_time: Some(OffsetDateTime::UNIX_EPOCH),
            data_dir: Some(Uuid::from_u128(1)),
            ..Default::default()
        };
        let mut metadata = data_movement_user_defined(&origin);
        rustfs_utils::http::insert_str(&mut metadata, SUFFIX_DATA_MOVED, "true".to_owned());
        rustfs_utils::http::insert_str(&mut metadata, SUFFIX_DATA_MOVED_TAGS, "v1:".to_owned());
        rustfs_utils::http::insert_str(&mut metadata, SUFFIX_ACTUAL_SIZE, "64".to_owned());
        let moved = ObjectInfo {
            data_dir: Some(Uuid::from_u128(2)),
            user_defined: Arc::new(metadata),
            ..origin.clone()
        };
        assert!(is_equivalent_data_movement_object(&moved, &origin));
        let mut other = origin.clone();
        other.data_dir = Some(Uuid::from_u128(3));
        assert!(!is_equivalent_data_movement_object(&moved, &other));
        for (suffix, value) in [
            (SUFFIX_ACTUAL_SIZE, "63"),
            (SUFFIX_DATA_MOVED, "true"),
            (SUFFIX_DATA_MOVED_TAGS, "v1:"),
        ] {
            let mut damaged = origin.clone();
            rustfs_utils::http::insert_str(Arc::make_mut(&mut damaged.user_defined), suffix, value.to_owned());
            assert!(!is_equivalent_data_movement_object(&moved, &damaged), "invalid origin {suffix}");
        }
        let mut invalid = moved.clone();
        Arc::make_mut(&mut invalid.user_defined)
            .insert(rustfs_utils::http::internal_key_rustfs(SUFFIX_ACTUAL_SIZE), "63".to_owned());
        assert!(!is_equivalent_data_movement_object(&invalid, &origin));
        let mut same_copy = moved.clone();
        same_copy.data_dir = origin.data_dir;
        assert!(!is_equivalent_data_movement_object(&same_copy, &origin));
        // Matching fields on both sides must not turn an MPU or missing proof into a plain PUT.
        let reject = |mutate: fn(&mut ObjectInfo)| {
            let (mut from, mut to) = (moved.clone(), origin.clone());
            mutate(&mut from);
            mutate(&mut to);
            assert!(!is_equivalent_data_movement_object(&from, &to));
        };
        reject(|info| info.etag = None);
        reject(|info| info.mod_time = None);
        reject(|info| info.etag = Some("0123456789abcdef0123456789abcdef-1".to_owned()));
        reject(|info| Arc::make_mut(&mut info.parts)[0].actual_size = 0);
        reject(|info| {
            let parts = Arc::make_mut(&mut info.parts);
            parts.push(ObjectPartInfo {
                number: 2,
                ..parts[0].clone()
            });
        });
        reject(|info| {
            rustfs_utils::http::insert_str(
                Arc::make_mut(&mut info.user_defined),
                SUFFIX_DATA_MOVEMENT_UPLOAD,
                "upload".to_owned(),
            );
        });
    }

    #[test]
    fn test_data_movement_preserves_logical_body_revision_across_hops_and_passes_equivalence() {
        let d1 = Uuid::from_u128(0x1111);
        let d2 = Uuid::from_u128(0x2222);
        let d3 = Uuid::from_u128(0x3333);
        let source = ObjectInfo {
            bucket: "vec-bucket".to_string(),
            name: "manifest.json".to_string(),
            size: 64,
            actual_size: 64,
            etag: Some("etag-1".to_string()),
            mod_time: Some(OffsetDateTime::UNIX_EPOCH),
            data_dir: Some(d1),
            ..Default::default()
        };
        assert_eq!(source.logical_body_revision(), Some(d1));

        let hop1 = ObjectInfo {
            data_dir: Some(d2),
            user_defined: Arc::new(data_movement_user_defined(&source)),
            ..source.clone()
        };
        assert_eq!(hop1.logical_body_revision(), Some(d1));
        assert!(is_equivalent_data_movement_object(&source, &hop1));

        let hop2 = ObjectInfo {
            data_dir: Some(d3),
            user_defined: Arc::new(data_movement_user_defined(&hop1)),
            ..hop1.clone()
        };
        assert_eq!(hop2.logical_body_revision(), Some(d1));
        assert!(is_equivalent_data_movement_object(&hop1, &hop2));
        assert!(is_equivalent_data_movement_object(&source, &hop2));

        // Reverse-direction reconciliation: when an interrupted/deferred rebalance
        // leaves both the original unmoved client copy (data_dir = d1, no marker)
        // on pool 0 and the moved copy (data_dir = d2, data-moved = true,
        // logical-body-revision-v1 = d1) on pool 1, decommissioning pool 1 back to
        // pool 0 must recognize the preexisting original copy as equivalent.
        let mut owned_hop1_meta = data_movement_user_defined(&source);
        rustfs_utils::http::insert_str(&mut owned_hop1_meta, SUFFIX_DATA_MOVED, "true".to_string());
        rustfs_utils::http::insert_str(&mut owned_hop1_meta, SUFFIX_DATA_MOVED_TAGS, "v1:".to_string());
        let owned_hop1 = ObjectInfo {
            data_dir: Some(d2),
            user_defined: Arc::new(owned_hop1_meta),
            ..source.clone()
        };
        assert!(is_equivalent_data_movement_object(&owned_hop1, &source));

        // A migrated target that dropped the logical-body-revision marker must
        // still fail closed even if its data_dir collides with the original id.
        let mut migrated_dropped_marker_meta = HashMap::new();
        rustfs_utils::http::insert_str(&mut migrated_dropped_marker_meta, SUFFIX_DATA_MOVED, "true".to_string());
        rustfs_utils::http::insert_str(&mut migrated_dropped_marker_meta, SUFFIX_DATA_MOVED_TAGS, "v1:".to_string());
        let migrated_dropped_marker = ObjectInfo {
            data_dir: Some(d1),
            user_defined: Arc::new(migrated_dropped_marker_meta),
            ..source.clone()
        };
        assert!(!is_equivalent_data_movement_object(&owned_hop1, &migrated_dropped_marker));

        // An unmoved target whose data_dir does not match the moved source's
        // logical body revision must fail closed.
        let different_origin = ObjectInfo {
            data_dir: Some(d3),
            user_defined: Arc::new(HashMap::new()),
            ..source.clone()
        };
        assert!(!is_equivalent_data_movement_object(&owned_hop1, &different_origin));

        // Dropping the marker after the object has already been migrated must fail equivalence.
        let dropped_marker = ObjectInfo {
            data_dir: Some(d3),
            user_defined: Arc::new(HashMap::new()),
            ..hop1.clone()
        };
        assert!(!is_equivalent_data_movement_object(&hop1, &dropped_marker));
        assert!(!is_equivalent_data_movement_object(&hop1, &source));

        // Mismatched or malformed logical body revision markers must fail equivalence.
        let mut wrong_meta = data_movement_user_defined(&source);
        rustfs_utils::http::metadata_compat::remove_str(&mut wrong_meta, crate::object_api::LOGICAL_BODY_REVISION_SUFFIX);
        rustfs_utils::http::insert_str(
            &mut wrong_meta,
            crate::object_api::LOGICAL_BODY_REVISION_SUFFIX,
            Uuid::from_u128(0x9999).to_string(),
        );
        let wrong_rev = ObjectInfo {
            data_dir: Some(d2),
            user_defined: Arc::new(wrong_meta),
            ..source.clone()
        };
        assert!(!is_equivalent_data_movement_object(&source, &wrong_rev));

        let mut malformed_meta = HashMap::new();
        rustfs_utils::http::insert_str(
            &mut malformed_meta,
            crate::object_api::LOGICAL_BODY_REVISION_SUFFIX,
            "not-a-valid-uuid".to_string(),
        );
        let malformed = ObjectInfo {
            data_dir: Some(d2),
            user_defined: Arc::new(malformed_meta),
            ..source.clone()
        };
        assert!(!is_equivalent_data_movement_object(&source, &malformed));
    }

    #[test]
    fn data_movement_strips_admin_publication_and_protection_markers() {
        let body_id = Uuid::new_v4().to_string();
        let protection_id = Uuid::new_v4().to_string();
        let mut user_defined = HashMap::from([("content-type".to_string(), "application/octet-stream".to_string())]);
        rustfs_utils::http::insert_str(&mut user_defined, crate::disk::local::admin_publication::BODY, body_id.clone());
        rustfs_utils::http::insert_str(
            &mut user_defined,
            crate::disk::local::admin_publication::PROTECTION,
            protection_id.clone(),
        );
        user_defined.insert(
            format!(
                "{}{}",
                rustfs_utils::http::MINIO_INTERNAL_PREFIX,
                crate::disk::local::admin_publication::BODY
            ),
            body_id,
        );
        user_defined.insert(
            format!(
                "{}{}",
                rustfs_utils::http::MINIO_INTERNAL_PREFIX,
                crate::disk::local::admin_publication::PROTECTION
            ),
            protection_id,
        );
        let d1 = Uuid::from_u128(0x1234);
        let source = ObjectInfo {
            bucket: "bucket".to_string(),
            name: "admin-key".to_string(),
            size: 16,
            actual_size: 16,
            data_dir: Some(d1),
            user_defined: Arc::new(user_defined.clone()),
            ..Default::default()
        };

        let moved_meta = data_movement_user_defined(&source);
        assert_eq!(moved_meta.get("content-type").map(String::as_str), Some("application/octet-stream"));
        assert!(!rustfs_utils::http::contains_key_str(
            &moved_meta,
            crate::disk::local::admin_publication::BODY
        ));
        assert!(!rustfs_utils::http::contains_key_str(
            &moved_meta,
            crate::disk::local::admin_publication::PROTECTION
        ));

        let target = ObjectInfo {
            data_dir: Some(Uuid::from_u128(0x5678)),
            user_defined: Arc::new(moved_meta),
            ..source.clone()
        };
        assert!(is_equivalent_data_movement_metadata(&source, &target, 16, 16));

        for writer_enabled in [false, true] {
            let mut fi = rustfs_filemeta::FileInfo::new("bucket/admin-key", 2, 2);
            fi.metadata = user_defined.clone();
            prepare_tiered_data_movement_file_info_for(&mut fi, writer_enabled).expect("strip tiered markers");
            assert!(!rustfs_utils::http::contains_key_str(
                &fi.metadata,
                crate::disk::local::admin_publication::BODY
            ));
            assert!(!rustfs_utils::http::contains_key_str(
                &fi.metadata,
                crate::disk::local::admin_publication::PROTECTION
            ));
        }
    }

    #[test]
    fn capacity_gate_busy_classification_and_rate_limited_logging_preserves_hard_capacity_errors() {
        use std::sync::{Arc, Mutex as StdMutex};
        use tracing::{Event, Level, Subscriber, field::Visit};
        use tracing_subscriber::{Layer, Registry, layer::Context as LayerContext, layer::SubscriberExt};

        #[derive(Debug, Default)]
        struct RecordedEvent {
            level: Option<Level>,
            suppressed: Option<u64>,
            stage: Option<String>,
        }

        impl Visit for RecordedEvent {
            fn record_u64(&mut self, field: &tracing::field::Field, value: u64) {
                if field.name() == "suppressed" {
                    self.suppressed = Some(value);
                }
            }

            fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
                if field.name() == "stage" {
                    self.stage = Some(value.to_owned());
                }
            }

            fn record_debug(&mut self, _field: &tracing::field::Field, _value: &dyn std::fmt::Debug) {}
        }

        struct CaptureLayer(Arc<StdMutex<Vec<RecordedEvent>>>);

        impl<S: Subscriber> Layer<S> for CaptureLayer {
            fn on_event(&self, event: &Event<'_>, _ctx: LayerContext<'_, S>) {
                let mut record = RecordedEvent {
                    level: Some(*event.metadata().level()),
                    ..Default::default()
                };
                event.record(&mut record);
                self.0.lock().expect("capture lock").push(record);
            }
        }

        let gate_busy = crate::core::pools::decommission_target_gate_busy_error(0);
        let wrapped_gate_busy = data_movement_stage_error("decommission_object", "put_object", "b", "k", gate_busy.clone());
        assert_eq!(
            classify_data_movement_stage_error_severity(&gate_busy),
            DataMovementStageErrorSeverity::RetryableTargetCapacityGateBusy { target_pool_index: 0 }
        );
        assert_eq!(
            classify_data_movement_stage_error_severity(&wrapped_gate_busy),
            DataMovementStageErrorSeverity::RetryableTargetCapacityGateBusy { target_pool_index: 0 }
        );

        // Real capacity exhaustion and stale-owner rejections must remain hard ERROR logs.
        let capacity_full = Error::DecommissionCapacityBlocked {
            message: "target pool 0 has insufficient free space".to_owned(),
        };
        let owner_stale = Error::DecommissionCapacityBlocked {
            message: "decommission capacity owner is stale".to_owned(),
        };
        for hard_err in [&capacity_full, &owner_stale, &Error::StorageFull] {
            assert_eq!(
                classify_data_movement_stage_error_severity(hard_err),
                DataMovementStageErrorSeverity::Error
            );
        }

        let limiter = StdMutex::new(CapacityGateBusyLogLimiter::new(StdDuration::from_secs(5), 2));
        let captured = Arc::new(StdMutex::new(Vec::new()));
        let subscriber = Registry::default().with(CaptureLayer(Arc::clone(&captured)));
        let t0 = StdInstant::now();

        tracing::subscriber::with_default(subscriber, || {
            log_data_movement_stage_error_with_limiter(&limiter, t0, "decommission_object", "put_object", "b", "k1", &gate_busy);
            log_data_movement_stage_error_with_limiter(
                &limiter,
                t0 + StdDuration::from_secs(1),
                "decommission_object",
                "put_object",
                "b",
                "k2",
                &gate_busy,
            );
            log_data_movement_stage_error_with_limiter(
                &limiter,
                t0 + StdDuration::from_secs(2),
                "decommission_object",
                "put_object",
                "b",
                "k3",
                &gate_busy,
            );
            log_data_movement_stage_error_with_limiter(
                &limiter,
                t0 + StdDuration::from_secs(5),
                "decommission_object",
                "put_object",
                "b",
                "k4",
                &gate_busy,
            );
            log_data_movement_stage_error_with_limiter(
                &limiter,
                t0 + StdDuration::from_secs(5),
                "decommission_object",
                "put_object",
                "b",
                "k5",
                &capacity_full,
            );
        });

        let events = captured.lock().expect("capture lock");
        assert_eq!(events.len(), 5);
        assert_eq!(events[0].level, Some(Level::WARN));
        assert_eq!(events[0].suppressed, Some(0));
        assert_eq!(events[0].stage.as_deref(), Some("put_object"));
        assert_eq!(events[1].level, Some(Level::DEBUG));
        assert_eq!(events[2].level, Some(Level::DEBUG));
        assert_eq!(events[3].level, Some(Level::WARN));
        assert_eq!(events[3].suppressed, Some(2));
        assert_eq!(events[4].level, Some(Level::ERROR), "hard capacity exhaustion must still log ERROR");

        // Cardinality stays bounded by max_keys.
        let mut bounded = limiter.lock().expect("limiter lock");
        let t1 = t0 + StdDuration::from_secs(6);
        assert_eq!(
            bounded.check_at("put_object", 1, t1),
            CapacityGateBusyLogDecision::EmitWarn { suppressed: 0 }
        );
        assert_eq!(
            bounded.check_at("put_object", 2, t1),
            CapacityGateBusyLogDecision::EmitWarn { suppressed: 0 }
        );
        assert_eq!(
            bounded.check_at("put_object", 3, t1),
            CapacityGateBusyLogDecision::EmitWarn { suppressed: 0 }
        );
        assert!(bounded.len() <= 2);

        // Background multipart abort uses short jittered backoff only for target-gate-busy errors.
        let non_gate_delay = data_movement_multipart_abort_retry_delay(1, "upload-a", false);
        assert_eq!(non_gate_delay, StdDuration::from_secs(DATA_MOVEMENT_MULTIPART_ABORT_RETRY_DELAY_SECS));
        let busy_d1 = data_movement_multipart_abort_retry_delay(1, "upload-a", true);
        let busy_d2 = data_movement_multipart_abort_retry_delay(2, "upload-a", true);
        assert!(busy_d1 >= StdDuration::from_millis(250) && busy_d1 < StdDuration::from_millis(500));
        assert!(busy_d2 >= StdDuration::from_millis(500) && busy_d2 < StdDuration::from_millis(750));
    }
}
