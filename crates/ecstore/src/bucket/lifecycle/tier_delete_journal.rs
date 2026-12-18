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

use futures::future::BoxFuture;
use std::{
    collections::{HashMap, HashSet, VecDeque},
    future::Future,
    sync::{
        Arc, Mutex, OnceLock, Weak,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use futures::{FutureExt as _, StreamExt};
use rand::RngExt as _;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio_util::sync::CancellationToken;
use tracing::{debug, warn};

#[cfg(all(test, feature = "test-util"))]
use std::sync::atomic::AtomicUsize;

use crate::bucket::lifecycle::config_boundary;
use crate::bucket::lifecycle::durable_namespace::{
    TIER_DELETE_JOURNAL_NAMESPACE, TIER_DELETE_JOURNAL_V6_NAMESPACE, validate_durable_ilm_record,
};
use crate::bucket::lifecycle::recovery_control::{
    IlmRecoveryClassification, IlmRecoveryControl, IlmRecoveryControlIdentity, IlmRecoveryErrorCode, IlmRecoveryProtocol,
    load_recovery_control, observe_recovery_source, save_recovery_control_if_absent,
};
use crate::bucket::lifecycle::runtime_boundary;
use crate::bucket::lifecycle::tier_sweeper::{
    Jentry, TierDeleteDispatchBinding, TierDeleteJournalState, TierDeleteSourceIdentity,
    delete_confirmed_transition_candidate_exact_with_lease_idempotent, delete_object_from_remote_tier_with_lease_idempotent,
};
use crate::disk::RUSTFS_META_BUCKET;
use crate::error::{Error, Result, is_err_strict_volume_not_found};
use crate::object_api::{GetObjectReader, ObjectInfo, ObjectOptions, PutObjReader};
use crate::services::notification_sys::{
    TierDeleteJournalFleetProofToken, acquire_tier_delete_journal_fleet_proof, tier_delete_journal_fleet_proof_matches,
    tier_delete_journal_topology_generation,
};
use crate::services::tier::tier::{TierConfigMgr, tier_destination_id_from_metadata};
use crate::storage_api_contracts::{
    list::ListOperations as _,
    namespace::NamespaceLocking as _,
    object::{DeletedObject, HTTPPreconditions, ObjectIO, ObjectOperations, ObjectToDelete},
    range::HTTPRangeSpec,
};
use crate::store::ECStore;
use rustfs_filemeta::FileInfo;

type DispatchManifestWithEtag = (TierDeleteDispatchManifest, String);
type DispatchRecordWithEtag = (TierDeleteDispatchRecord, String);
type JournalEntryWithEtag = (Jentry, String);

pub(crate) const LOG_COMPONENT_ECSTORE: &str = "ecstore";
pub(crate) const LOG_SUBSYSTEM_LIFECYCLE: &str = "lifecycle";
pub(crate) const EVENT_LIFECYCLE_TIER_DELETE_JOURNAL: &str = "lifecycle_tier_delete_journal";

// Keep one page small enough that slow remote tiers remain bounded by per-entry
// deadlines and worker concurrency. A production pass may consume multiple
// successful pages while its wall-clock budget remains.
pub const DEFAULT_TIER_DELETE_JOURNAL_RECOVERY_LIMIT: usize = 8;
const TIER_DELETE_JOURNAL_RECOVERY_INTERVAL: Duration = Duration::from_secs(60);
const TIER_DELETE_JOURNAL_RECOVERY_MAX_IDLE_INTERVAL: Duration = Duration::from_secs(5 * 60);
const TIER_DELETE_JOURNAL_RECOVERY_TIMEOUT: Duration = Duration::from_secs(300);
const TIER_DELETE_JOURNAL_RECOVERY_PASS_BUDGET: Duration = Duration::from_secs(240);
const TIER_DELETE_REMOTE_DEADLINE: Duration = Duration::from_secs(30);
const TIER_DELETE_JOURNAL_ENTRY_RECOVERY_TIMEOUT: Duration = Duration::from_secs(90);
const TIER_DELETE_JOURNAL_RECOVERY_CONCURRENCY: usize = 4;
const TIER_DELETE_DISPATCH_MANIFEST_RECOVERY_TIMEOUT: Duration = Duration::from_secs(120);
const TIER_DELETE_DISPATCH_MANIFEST_RECOVERY_CONCURRENCY: usize = 4;
const TIER_DELETE_DISPATCH_MEMBER_READ_CONCURRENCY: usize = 32;
const TIER_DELETE_DISPATCH_MEMBER_DELETE_CONCURRENCY: usize = 32;
const TIER_DELETE_DISPATCH_PREPARE_CONCURRENCY: usize = 16;
const TIER_DELETE_DISPATCH_CAS_CONCURRENCY: usize = 32;
const TIER_DELETE_JOURNAL_VERSION: u8 = 2;
pub(crate) const TIER_DELETE_JOURNAL_V1_RECOVERY_SCHEMA: &str = "rustfs-tier-delete-journal-v1";
pub(crate) const TIER_DELETE_JOURNAL_V2_RECOVERY_SCHEMA: &str = "rustfs-tier-delete-journal-v2";
const TIER_DELETE_JOURNAL_UNKNOWN_RECOVERY_SCHEMA: &str = "rustfs-tier-delete-journal-unknown";
const TIER_DELETE_JOURNAL_V1_RECOVERY_CLASS: &str = "tier_delete_journal_v1";
const TIER_DELETE_JOURNAL_V2_RECOVERY_CLASS: &str = "tier_delete_journal_v2";
const TIER_DELETE_JOURNAL_CORRUPT_RECOVERY_CLASS: &str = "tier_delete_journal_corrupt";
const CORRUPT_TIER_DELETE_JOURNAL_IDENTITY: &str = "corrupt";
const TIER_DELETE_JOURNAL_EXACT_VERSION: u8 = 3;
const TIER_DELETE_JOURNAL_STATE_VERSION: u8 = 4;
const TIER_DELETE_JOURNAL_TRANSACTION_VERSION: u8 = 5;
// v6 is the first transaction journal whose Committed state is allowed to be
// the sole remote-cleanup owner. Readers capped at v5 reject this version and
// therefore cannot bypass the all-pool live-source proof during a rolling
// upgrade or downgrade.
// RUSTFS_COMPAT_TODO(backlog-2097-tier-delete-journal-v6): retain v1-v5 readers and the v6 downgrade fence for safe rollback. Remove after every supported rollback release preserves v6 sole-owner journals without remote deletion.
const TIER_DELETE_JOURNAL_SOLE_OWNER_VERSION: u8 = 6;
/// Common list prefix covering both the byte-compatible v1-v5 namespace and
/// the operation-scoped v6 namespace.
pub(crate) const TIER_DELETE_JOURNAL_PREFIX: &str = "ilm/tier-delete-journal";
pub(crate) const TIER_DELETE_JOURNAL_LEGACY_PREFIX: &str = TIER_DELETE_JOURNAL_NAMESPACE.prefix;
pub(crate) const TIER_DELETE_JOURNAL_V6_PREFIX: &str = TIER_DELETE_JOURNAL_V6_NAMESPACE.prefix;
pub(crate) const TIER_DELETE_DISPATCH_MANIFEST_PREFIX: &str = "ilm/tier-delete-dispatch-manifests/";
const TIER_DELETE_DISPATCH_MANIFEST_VERSION: u8 = 1;
// RUSTFS_COMPAT_TODO(backlog-2133-tier-delete-chunk-parent): retain the v1 single-manifest reader and fail-closed root sentinel while supported rollback releases do not understand chunk parents. Remove after every supported rollback release validates the parent/child protocol and no retained v1 manifest remains.
const TIER_DELETE_DISPATCH_PARENT_VERSION: u8 = 1;
const TIER_DELETE_DISPATCH_PARENT_RECORD_TYPE: &str = "chunked_parent";
const TIER_DELETE_DISPATCH_CHUNK_PATH: &str = "chunks";
pub(crate) const MAX_TIER_DELETE_DISPATCH_MANIFEST_SIZE: usize = 32 * 1024 * 1024;
const MAX_TIER_DELETE_DISPATCH_JOURNALS: usize = 200_000;

#[cfg(all(test, feature = "test-util"))]
static TIER_DELETE_DISPATCH_BATCH_LIMIT_FOR_TEST: AtomicUsize = AtomicUsize::new(0);

pub(crate) fn tier_delete_dispatch_batch_limit() -> usize {
    #[cfg(all(test, feature = "test-util"))]
    {
        let configured = TIER_DELETE_DISPATCH_BATCH_LIMIT_FOR_TEST.load(Ordering::Acquire);
        if configured != 0 {
            return configured;
        }
    }
    MAX_TIER_DELETE_DISPATCH_JOURNALS
}

#[cfg(all(test, feature = "test-util"))]
pub(crate) struct TierDeleteDispatchBatchLimitGuard;

#[cfg(all(test, feature = "test-util"))]
impl TierDeleteDispatchBatchLimitGuard {
    pub(crate) fn install(limit: usize) -> Self {
        assert!(limit > 0 && limit <= MAX_TIER_DELETE_DISPATCH_JOURNALS);
        TIER_DELETE_DISPATCH_BATCH_LIMIT_FOR_TEST
            .compare_exchange(0, limit, Ordering::AcqRel, Ordering::Acquire)
            .expect("tier delete dispatch batch limit test override must be exclusive");
        Self
    }
}

#[cfg(all(test, feature = "test-util"))]
impl Drop for TierDeleteDispatchBatchLimitGuard {
    fn drop(&mut self) {
        TIER_DELETE_DISPATCH_BATCH_LIMIT_FOR_TEST.store(0, Ordering::Release);
    }
}

#[cfg(all(test, feature = "test-util"))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TierDeleteChunkTestStage {
    ParentPersisted,
    ChildManifestPersisted,
    ParentBound,
    DispatchAuthorized,
    LocalReplayCompleted,
    ChildCompleted,
    ParentProgressed,
    FinalLocalDeletionCompleted,
    ParentCompleted,
}

#[cfg(all(test, feature = "test-util"))]
struct TierDeleteChunkTestBarrierState {
    stage: TierDeleteChunkTestStage,
    arrived: tokio::sync::Notify,
    release: tokio::sync::Notify,
}

#[cfg(all(test, feature = "test-util"))]
pub(crate) struct TierDeleteChunkTestBarrier {
    state: Arc<TierDeleteChunkTestBarrierState>,
}

#[cfg(all(test, feature = "test-util"))]
static TIER_DELETE_CHUNK_TEST_BARRIER: OnceLock<Mutex<Option<Arc<TierDeleteChunkTestBarrierState>>>> = OnceLock::new();

#[cfg(all(test, feature = "test-util"))]
impl TierDeleteChunkTestBarrier {
    pub(crate) fn install(stage: TierDeleteChunkTestStage) -> Self {
        let state = Arc::new(TierDeleteChunkTestBarrierState {
            stage,
            arrived: tokio::sync::Notify::new(),
            release: tokio::sync::Notify::new(),
        });
        let mut slot = TIER_DELETE_CHUNK_TEST_BARRIER
            .get_or_init(|| Mutex::new(None))
            .lock()
            .expect("tier delete chunk test barrier should not poison");
        assert!(slot.is_none(), "tier delete chunk test barrier must not already be installed");
        *slot = Some(Arc::clone(&state));
        Self { state }
    }

    pub(crate) async fn wait_until_paused(&self) {
        self.state.arrived.notified().await;
    }
}

#[cfg(all(test, feature = "test-util"))]
impl Drop for TierDeleteChunkTestBarrier {
    fn drop(&mut self) {
        self.state.release.notify_one();
        if let Some(slot) = TIER_DELETE_CHUNK_TEST_BARRIER.get() {
            let mut slot = slot.lock().expect("tier delete chunk test barrier should not poison");
            if slot.as_ref().is_some_and(|current| Arc::ptr_eq(current, &self.state)) {
                *slot = None;
            }
        }
    }
}

#[cfg(all(test, feature = "test-util"))]
pub(crate) async fn tier_delete_chunk_test_pause(stage: TierDeleteChunkTestStage) {
    let state = TIER_DELETE_CHUNK_TEST_BARRIER
        .get_or_init(|| Mutex::new(None))
        .lock()
        .expect("tier delete chunk test barrier should not poison")
        .as_ref()
        .filter(|state| state.stage == stage)
        .cloned();
    if let Some(state) = state {
        state.arrived.notify_one();
        state.release.notified().await;
    }
}

fn valid_tier_delete_topology_generation(generation: &str) -> bool {
    generation.len() == 64 && generation.bytes().all(|byte| byte.is_ascii_hexdigit())
}

pub(crate) fn tier_delete_source_matches_dispatch_scope(
    source: &TierDeleteSourceIdentity,
    bucket: &str,
    persisted_prefix: &str,
) -> bool {
    let logical_prefix = rustfs_utils::path::decode_dir_object(persisted_prefix);
    source.bucket == bucket && !source.object.is_empty() && source.object.starts_with(&logical_prefix)
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) enum TierDeleteDispatchManifestState {
    Preparing,
    DispatchAuthorized,
    Aborting,
    Aborted,
    Completed,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct TierDeleteDispatchManifest {
    version: u8,
    operation_id: uuid::Uuid,
    bucket: String,
    bucket_incarnation: uuid::Uuid,
    prefix: String,
    journal_names: Vec<String>,
    journal_set_sha256: String,
    journal_count: u64,
    topology_generation: String,
    state: TierDeleteDispatchManifestState,
}

impl TierDeleteDispatchManifest {
    fn validate(&self, object_name: &str) -> Result<()> {
        if self.version != TIER_DELETE_DISPATCH_MANIFEST_VERSION
            || self.operation_id.is_nil()
            || self.bucket.is_empty()
            || self.bucket_incarnation.is_nil()
            || self.journal_names.len() > MAX_TIER_DELETE_DISPATCH_JOURNALS
            || self.journal_count != self.journal_names.len() as u64
            || !valid_tier_delete_topology_generation(&self.topology_generation)
        {
            return Err(Error::other("tier delete dispatch manifest is invalid"));
        }
        let expected_journal_prefix = format!("{TIER_DELETE_JOURNAL_V6_PREFIX}{}/", self.operation_id.simple());
        if !self.journal_names.windows(2).all(|pair| pair[0] < pair[1])
            || self
                .journal_names
                .iter()
                .any(|name| !name.starts_with(&expected_journal_prefix) || !name.ends_with(".json"))
            || tier_delete_dispatch_journal_set_digest(&self.journal_names) != self.journal_set_sha256
            || !tier_delete_dispatch_manifest_path_matches(self, object_name)
        {
            return Err(Error::other("tier delete dispatch manifest binding is invalid"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(crate) enum TierDeleteDispatchParentState {
    Active,
    Completed,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct TierDeleteDispatchChunkBinding {
    sequence: u64,
    operation_id: uuid::Uuid,
    manifest_object: String,
    journal_set_sha256: String,
    journal_count: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct TierDeleteDispatchParent {
    version: u8,
    record_type: String,
    operation_id: uuid::Uuid,
    bucket: String,
    bucket_incarnation: uuid::Uuid,
    prefix: String,
    topology_generation: String,
    revision: u64,
    next_chunk_sequence: u64,
    completed_journal_count: u64,
    active_chunk: Option<TierDeleteDispatchChunkBinding>,
    state: TierDeleteDispatchParentState,
}

impl TierDeleteDispatchParent {
    fn validate(&self, object_name: &str) -> Result<()> {
        let max_journal_count = u64::try_from(MAX_TIER_DELETE_DISPATCH_JOURNALS)
            .map_err(|_| Error::other("tier delete dispatch journal limit is not representable"))?;
        if self.version != TIER_DELETE_DISPATCH_PARENT_VERSION
            || self.record_type != TIER_DELETE_DISPATCH_PARENT_RECORD_TYPE
            || self.operation_id.is_nil()
            || self.bucket.is_empty()
            || self.bucket_incarnation.is_nil()
            || !valid_tier_delete_topology_generation(&self.topology_generation)
            || tier_delete_dispatch_manifest_object_name(&self.bucket, self.bucket_incarnation, &self.prefix) != object_name
            || (self.state == TierDeleteDispatchParentState::Completed && self.active_chunk.is_some())
            || self.next_chunk_sequence > self.revision
            || self.completed_journal_count < self.next_chunk_sequence
            || ((self.next_chunk_sequence == 0) != (self.completed_journal_count == 0))
        {
            return Err(Error::other("tier delete dispatch parent binding is invalid"));
        }
        if let Some(chunk) = &self.active_chunk
            && (self.state != TierDeleteDispatchParentState::Active
                || chunk.sequence != self.next_chunk_sequence
                || chunk.operation_id.is_nil()
                || chunk.journal_count == 0
                || chunk.journal_count > max_journal_count
                || chunk.manifest_object
                    != tier_delete_dispatch_chunk_manifest_object_name(
                        &self.bucket,
                        self.bucket_incarnation,
                        &self.prefix,
                        chunk.operation_id,
                    )
                || !rustfs_utils::crypto::is_sha256_checksum(&chunk.journal_set_sha256))
        {
            return Err(Error::other("tier delete dispatch parent chunk binding is invalid"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone)]
struct TierDeleteDispatchParentAdvance {
    parent_manifest_object: String,
    parent_operation_id: uuid::Uuid,
    chunk: TierDeleteDispatchChunkBinding,
}

enum TierDeleteDispatchRecord {
    Manifest(TierDeleteDispatchManifest),
    Parent(TierDeleteDispatchParent),
}

fn tier_delete_dispatch_journal_set_digest(names: &[String]) -> String {
    let mut hasher = Sha256::new();
    for name in names {
        hasher.update((name.len() as u64).to_be_bytes());
        hasher.update(name.as_bytes());
    }
    rustfs_utils::crypto::hex(hasher.finalize().as_slice())
}

fn tier_delete_dispatch_manifest_digest(bucket: &str, incarnation: uuid::Uuid, prefix: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bucket.as_bytes());
    hasher.update([0]);
    hasher.update(incarnation.as_bytes());
    hasher.update([0]);
    hasher.update(prefix.as_bytes());
    rustfs_utils::crypto::hex(hasher.finalize().as_slice())
}

fn tier_delete_dispatch_manifest_object_name(bucket: &str, incarnation: uuid::Uuid, prefix: &str) -> String {
    format!(
        "{TIER_DELETE_DISPATCH_MANIFEST_PREFIX}{}.json",
        tier_delete_dispatch_manifest_digest(bucket, incarnation, prefix)
    )
}

fn tier_delete_dispatch_chunk_manifest_object_name(
    bucket: &str,
    incarnation: uuid::Uuid,
    prefix: &str,
    operation_id: uuid::Uuid,
) -> String {
    format!(
        "{TIER_DELETE_DISPATCH_MANIFEST_PREFIX}{TIER_DELETE_DISPATCH_CHUNK_PATH}/{}/{}.json",
        tier_delete_dispatch_manifest_digest(bucket, incarnation, prefix),
        operation_id.simple()
    )
}

fn tier_delete_dispatch_manifest_path_matches(manifest: &TierDeleteDispatchManifest, object_name: &str) -> bool {
    let parent_digest = tier_delete_dispatch_manifest_digest(&manifest.bucket, manifest.bucket_incarnation, &manifest.prefix);
    object_name == format!("{TIER_DELETE_DISPATCH_MANIFEST_PREFIX}{parent_digest}.json")
        || object_name
            == format!(
                "{TIER_DELETE_DISPATCH_MANIFEST_PREFIX}{TIER_DELETE_DISPATCH_CHUNK_PATH}/{parent_digest}/{}.json",
                manifest.operation_id.simple()
            )
}

fn tier_delete_dispatch_operation_lock_name(manifest_object: &str) -> String {
    format!("{manifest_object}.operation-lock")
}

fn ensure_dispatch_lock_current(
    bucket_fence: &crate::object_api::NamespaceLockFence,
    operation_guard: &rustfs_lock::NamespaceLockGuard,
) -> Result<()> {
    if bucket_fence.is_lock_lost() || operation_guard.is_lock_lost() {
        return Err(Error::other("tier delete dispatch namespace fence was lost"));
    }
    Ok(())
}

fn dispatch_write_fences_current(
    bucket_fence: &crate::object_api::NamespaceLockFence,
    operation_guard: &rustfs_lock::NamespaceLockGuard,
    fleet_proof: &TierDeleteJournalFleetProofToken,
    topology_generation: &str,
) -> bool {
    !bucket_fence.is_lock_lost()
        && !operation_guard.is_lock_lost()
        && tier_delete_journal_fleet_proof_matches(fleet_proof)
        && tier_delete_journal_topology_generation(fleet_proof) == topology_generation
}

fn encode_tier_delete_dispatch_manifest(manifest: &TierDeleteDispatchManifest) -> Result<Vec<u8>> {
    let data = serde_json::to_vec(manifest)
        .map_err(|err| Error::other_with_context("encode tier delete dispatch manifest failed", err))?;
    if data.len() > MAX_TIER_DELETE_DISPATCH_MANIFEST_SIZE {
        return Err(Error::other("tier delete dispatch manifest is too large"));
    }
    Ok(data)
}

fn encode_tier_delete_dispatch_parent(parent: &TierDeleteDispatchParent) -> Result<Vec<u8>> {
    let data =
        serde_json::to_vec(parent).map_err(|err| Error::other_with_context("encode tier delete dispatch parent failed", err))?;
    if data.len() > MAX_TIER_DELETE_DISPATCH_MANIFEST_SIZE {
        return Err(Error::other("tier delete dispatch parent is too large"));
    }
    Ok(data)
}

fn decode_tier_delete_dispatch_manifest(data: &[u8], object_name: &str) -> Result<TierDeleteDispatchManifest> {
    if data.len() > MAX_TIER_DELETE_DISPATCH_MANIFEST_SIZE {
        return Err(Error::other("tier delete dispatch manifest is too large"));
    }
    let manifest: TierDeleteDispatchManifest = serde_json::from_slice(data)
        .map_err(|err| Error::other_with_context("decode tier delete dispatch manifest failed", err))?;
    manifest.validate(object_name)?;
    Ok(manifest)
}

fn decode_tier_delete_dispatch_record(data: &[u8], object_name: &str) -> Result<TierDeleteDispatchRecord> {
    if data.len() > MAX_TIER_DELETE_DISPATCH_MANIFEST_SIZE {
        return Err(Error::other("tier delete dispatch record is too large"));
    }
    match decode_tier_delete_dispatch_manifest(data, object_name) {
        Ok(manifest) => Ok(TierDeleteDispatchRecord::Manifest(manifest)),
        Err(manifest_error) => {
            let parent: TierDeleteDispatchParent = serde_json::from_slice(data).map_err(|parent_error| {
                Error::other_with_context(
                    "decode tier delete dispatch record failed",
                    format!("manifest: {manifest_error}; parent: {parent_error}"),
                )
            })?;
            parent.validate(object_name)?;
            Ok(TierDeleteDispatchRecord::Parent(parent))
        }
    }
}

pub(crate) enum TierDeleteDispatchDurableRecord {
    Manifest {
        operation_id: uuid::Uuid,
        identity_sha256: String,
        state: TierDeleteDispatchManifestState,
    },
    Parent {
        operation_id: uuid::Uuid,
        identity_sha256: String,
        revision: u64,
        next_chunk_sequence: u64,
        completed_journal_count: u64,
        active_chunk_identity_sha256: Option<String>,
        completed: bool,
    },
}

pub(crate) fn validate_tier_delete_dispatch_manifest_record(
    object_name: &str,
    data: &[u8],
) -> Result<TierDeleteDispatchDurableRecord> {
    match decode_tier_delete_dispatch_record(data, object_name)? {
        TierDeleteDispatchRecord::Manifest(manifest) => {
            let identity = serde_json::to_vec(&(
                manifest.version,
                manifest.operation_id,
                &manifest.bucket,
                manifest.bucket_incarnation,
                &manifest.prefix,
                &manifest.journal_names,
                &manifest.journal_set_sha256,
                manifest.journal_count,
                &manifest.topology_generation,
            ))
            .map_err(Error::other)?;
            Ok(TierDeleteDispatchDurableRecord::Manifest {
                operation_id: manifest.operation_id,
                identity_sha256: rustfs_utils::crypto::hex_sha256(&identity, ToOwned::to_owned),
                state: manifest.state,
            })
        }
        TierDeleteDispatchRecord::Parent(parent) => {
            let identity = serde_json::to_vec(&(
                parent.version,
                &parent.record_type,
                parent.operation_id,
                &parent.bucket,
                parent.bucket_incarnation,
                &parent.prefix,
                &parent.topology_generation,
            ))
            .map_err(Error::other)?;
            let active_chunk_identity_sha256 = parent
                .active_chunk
                .as_ref()
                .map(|chunk| serde_json::to_vec(chunk).map(|data| rustfs_utils::crypto::hex_sha256(&data, ToOwned::to_owned)))
                .transpose()
                .map_err(Error::other)?;
            Ok(TierDeleteDispatchDurableRecord::Parent {
                operation_id: parent.operation_id,
                identity_sha256: rustfs_utils::crypto::hex_sha256(&identity, ToOwned::to_owned),
                revision: parent.revision,
                next_chunk_sequence: parent.next_chunk_sequence,
                completed_journal_count: parent.completed_journal_count,
                active_chunk_identity_sha256,
                completed: parent.state == TierDeleteDispatchParentState::Completed,
            })
        }
    }
}

/// Return the fleet generation durably bound to a v6 manifest or journal.
/// Legacy v1-v5 records deliberately return `None` and retain their existing
/// cleanup compatibility behavior.
pub(crate) fn durable_ilm_v6_topology_generation(object_name: &str, data: &[u8]) -> Result<Option<String>> {
    if object_name.starts_with(TIER_DELETE_DISPATCH_MANIFEST_PREFIX) {
        return decode_tier_delete_dispatch_record(data, object_name).map(|record| {
            Some(match record {
                TierDeleteDispatchRecord::Manifest(manifest) => manifest.topology_generation,
                TierDeleteDispatchRecord::Parent(parent) => parent.topology_generation,
            })
        });
    }
    if object_name.starts_with(TIER_DELETE_JOURNAL_V6_PREFIX) {
        let entry = decode_tier_delete_journal_entry(data)?;
        if entry.persisted_version != TIER_DELETE_JOURNAL_SOLE_OWNER_VERSION
            || tier_delete_journal_object_name(&entry) != object_name
        {
            return Err(Error::other("tier delete journal v6 topology binding does not match its path"));
        }
        let generation = entry
            .dispatch
            .ok_or_else(|| Error::other("tier delete journal v6 topology binding is missing"))?
            .topology_generation;
        if !valid_tier_delete_topology_generation(&generation) {
            return Err(Error::other("tier delete journal v6 topology generation is invalid"));
        }
        return Ok(Some(generation));
    }
    Ok(None)
}

#[cfg(test)]
pub(crate) fn test_tier_delete_dispatch_manifest_record(
    operation_id: uuid::Uuid,
    state: TierDeleteDispatchManifestState,
) -> (String, Vec<u8>) {
    let bucket = "durable-manifest-bucket";
    let bucket_incarnation = uuid::Uuid::from_u128(1);
    let prefix = "archive/";
    let object_name = tier_delete_dispatch_manifest_object_name(bucket, bucket_incarnation, prefix);
    let manifest = TierDeleteDispatchManifest {
        version: TIER_DELETE_DISPATCH_MANIFEST_VERSION,
        operation_id,
        bucket: bucket.to_string(),
        bucket_incarnation,
        prefix: prefix.to_string(),
        journal_names: Vec::new(),
        journal_set_sha256: tier_delete_dispatch_journal_set_digest(&[]),
        journal_count: 0,
        topology_generation: "a".repeat(64),
        state,
    };
    let data = encode_tier_delete_dispatch_manifest(&manifest).expect("test dispatch manifest should encode");
    (object_name, data)
}

struct DispatchedJournalPermit {
    manifest_object: String,
    manifest: TierDeleteDispatchManifest,
    authorized_etag: String,
    entries: Vec<Jentry>,
    fleet_proof: TierDeleteJournalFleetProofToken,
    parent_advance: Option<TierDeleteDispatchParentAdvance>,
}

struct TierDeleteDispatchAuthorizationInner {
    manifest_object: String,
    operation_id: uuid::Uuid,
    bucket: String,
    bucket_incarnation: uuid::Uuid,
    prefix: String,
    journal_set_sha256: String,
    journal_entry_indexes: std::collections::BTreeMap<String, usize>,
    entries: Arc<[Jentry]>,
    topology_generation: String,
    fleet_proof: TierDeleteJournalFleetProofToken,
    mutation_started: AtomicBool,
}

#[doc(hidden)]
#[derive(Clone)]
pub struct TierDeleteDispatchAuthorization(Arc<TierDeleteDispatchAuthorizationInner>);

impl std::fmt::Debug for TierDeleteDispatchAuthorization {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("TierDeleteDispatchAuthorization")
            .field("operation_id", &self.0.operation_id)
            .field("journal_count", &self.0.journal_entry_indexes.len())
            .field("mutation_started", &self.mutation_started())
            .finish()
    }
}

impl TierDeleteDispatchAuthorization {
    fn ensure_fleet_proof_current(&self) -> Result<()> {
        if !tier_delete_journal_fleet_proof_matches(&self.0.fleet_proof)
            || tier_delete_journal_topology_generation(&self.0.fleet_proof) != self.0.topology_generation
        {
            return Err(Error::other("tier delete dispatch authorization fleet proof is stale"));
        }
        Ok(())
    }

    pub(crate) fn ensure_current(&self, bucket: &str, incarnation: uuid::Uuid, prefix: &str) -> Result<()> {
        if self.0.bucket != bucket || self.0.bucket_incarnation != incarnation || self.0.prefix != prefix {
            return Err(Error::other(
                "tier delete dispatch authorization is stale or belongs to another operation",
            ));
        }
        self.ensure_fleet_proof_current()
    }

    pub(crate) fn mark_mutation_started(&self, bucket: &str, incarnation: uuid::Uuid, prefix: &str) -> Result<()> {
        self.ensure_current(bucket, incarnation, prefix)?;
        self.0.mutation_started.store(true, Ordering::Release);
        Ok(())
    }

    pub(crate) fn mutation_started(&self) -> bool {
        self.0.mutation_started.load(Ordering::Acquire)
    }

    fn bound_journal_entry(&self, entry: &Jentry) -> Result<(String, Jentry)> {
        // This method is called immediately before each authorized local
        // source mutation. Re-check the fleet generation here because the
        // caller may have waited for physical object locks after admission.
        self.ensure_fleet_proof_current()?;
        let source = entry
            .source
            .as_ref()
            .filter(|source| source.has_stable_identity())
            .ok_or_else(|| Error::other("tier delete dispatch candidate has no stable source identity"))?;
        if !tier_delete_source_matches_dispatch_scope(source, &self.0.bucket, &self.0.prefix)
            || !entry.can_replace_tier_free_version()
        {
            return Err(Error::other("tier delete dispatch candidate is outside its authorized source scope"));
        }
        let mut bound = entry.clone();
        bound.persisted_version = 0;
        bound.state = TierDeleteJournalState::Prepared;
        bound.dispatch = Some(TierDeleteDispatchBinding {
            operation_id: self.0.operation_id,
            manifest_object: self.0.manifest_object.clone(),
            journal_set_sha256: self.0.journal_set_sha256.clone(),
            topology_generation: self.0.topology_generation.clone(),
        });
        Ok((tier_delete_journal_object_name(&bound), bound))
    }

    pub(crate) fn authorizes_journal_entry(&self, entry: &Jentry) -> Result<bool> {
        let (name, bound) = self.bound_journal_entry(entry)?;
        Ok(self
            .0
            .journal_entry_indexes
            .get(&name)
            .and_then(|index| self.0.entries.get(*index))
            .is_some_and(|expected| same_tier_delete_authorization_identity(expected, &bound)))
    }

    pub(crate) fn authorized_journal_name(&self, entry: &Jentry) -> Result<String> {
        let (name, bound) = self.bound_journal_entry(entry)?;
        if !self
            .0
            .journal_entry_indexes
            .get(&name)
            .and_then(|index| self.0.entries.get(*index))
            .is_some_and(|expected| same_tier_delete_authorization_identity(expected, &bound))
        {
            return Err(Error::other("tier delete dispatch does not authorize this exact cleanup identity"));
        }
        Ok(name)
    }
}

pub(crate) struct PreparedTierDeleteDispatch {
    permit: Option<DispatchedJournalPermit>,
    predecessor_replay_required: bool,
}

pub(crate) enum TierDeleteChunkParentInspection {
    NoParent,
    LegacyManifest,
    Ready(String),
    Resume(Box<PreparedTierDeleteDispatch>),
    RetryRequired,
}

pub(crate) struct ActiveTierDeleteDispatch {
    manifest_object: String,
    manifest: TierDeleteDispatchManifest,
    authorized_etag: String,
    entries: Arc<[Jentry]>,
    authorization: TierDeleteDispatchAuthorization,
    predecessor_replay_required: bool,
    parent_advance: Option<TierDeleteDispatchParentAdvance>,
}

impl PreparedTierDeleteDispatch {
    pub(crate) fn entries(&self) -> Result<&[Jentry]> {
        self.permit
            .as_ref()
            .map(|permit| permit.entries.as_slice())
            .ok_or_else(|| Error::other("tier delete dispatch permit was already consumed"))
    }

    pub(crate) fn require_exact_predecessor_replay(&mut self) {
        self.predecessor_replay_required = true;
    }

    pub(crate) fn consume(mut self, bucket: &str, incarnation: uuid::Uuid, prefix: &str) -> Result<ActiveTierDeleteDispatch> {
        let permit = self
            .permit
            .take()
            .ok_or_else(|| Error::other("tier delete dispatch permit was already consumed"))?;
        if permit.manifest.state != TierDeleteDispatchManifestState::DispatchAuthorized
            || permit.manifest.bucket != bucket
            || permit.manifest.bucket_incarnation != incarnation
            || permit.manifest.prefix != prefix
            || permit.manifest.validate(&permit.manifest_object).is_err()
            || permit.entries.len() != permit.manifest.journal_names.len()
            || !permit
                .entries
                .iter()
                .zip(&permit.manifest.journal_names)
                .all(|(entry, name)| tier_delete_journal_object_name(entry) == name.as_str())
            || !tier_delete_journal_fleet_proof_matches(&permit.fleet_proof)
            || tier_delete_journal_topology_generation(&permit.fleet_proof) != permit.manifest.topology_generation
            || permit.parent_advance.as_ref().is_some_and(|parent| {
                parent.chunk.manifest_object != permit.manifest_object
                    || parent.chunk.operation_id != permit.manifest.operation_id
                    || parent.chunk.journal_set_sha256 != permit.manifest.journal_set_sha256
                    || parent.chunk.journal_count != permit.manifest.journal_count
            })
        {
            return Err(Error::other("tier delete dispatch permit validation failed"));
        }
        if permit.parent_advance.is_none()
            && permit.manifest_object != tier_delete_dispatch_manifest_object_name(bucket, incarnation, prefix)
        {
            return Err(Error::other("unbound tier delete child dispatch cannot authorize local mutation"));
        }
        let entries = Arc::<[Jentry]>::from(permit.entries);
        let journal_entry_indexes = permit
            .manifest
            .journal_names
            .iter()
            .cloned()
            .enumerate()
            .map(|(index, name)| (name, index))
            .collect();
        let authorization = TierDeleteDispatchAuthorization(Arc::new(TierDeleteDispatchAuthorizationInner {
            manifest_object: permit.manifest_object.clone(),
            operation_id: permit.manifest.operation_id,
            bucket: permit.manifest.bucket.clone(),
            bucket_incarnation: permit.manifest.bucket_incarnation,
            prefix: permit.manifest.prefix.clone(),
            journal_set_sha256: permit.manifest.journal_set_sha256.clone(),
            journal_entry_indexes,
            entries: Arc::clone(&entries),
            topology_generation: permit.manifest.topology_generation.clone(),
            fleet_proof: permit.fleet_proof,
            mutation_started: AtomicBool::new(false),
        }));
        Ok(ActiveTierDeleteDispatch {
            manifest_object: permit.manifest_object,
            manifest: permit.manifest,
            authorized_etag: permit.authorized_etag,
            entries,
            authorization,
            predecessor_replay_required: self.predecessor_replay_required,
            parent_advance: permit.parent_advance,
        })
    }
}

impl ActiveTierDeleteDispatch {
    pub(crate) fn authorization(&self) -> TierDeleteDispatchAuthorization {
        self.authorization.clone()
    }

    pub(crate) fn entries(&self) -> &[Jentry] {
        &self.entries
    }

    pub(crate) fn predecessor_replay_required(&self) -> bool {
        self.predecessor_replay_required
    }

    pub(crate) fn is_chunked(&self) -> bool {
        self.parent_advance.is_some()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct PersistedTierDeleteJournalEntry {
    version: u8,
    obj_name: String,
    version_id: String,
    tier_name: String,
    #[serde(default)]
    backend_identity: Option<[u8; 32]>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    version_id_exact: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    version_state: Option<rustfs_filemeta::TransitionVersionState>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    state: Option<TierDeleteJournalState>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    source: Option<TierDeleteSourceIdentity>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    dispatch: Option<TierDeleteDispatchBinding>,
}

impl PersistedTierDeleteJournalEntry {
    fn validate_legacy_recovery_shape(&self) -> Result<()> {
        let has_later_version_fields = self.version_id_exact.is_some()
            || self.version_state.is_some()
            || self.state.is_some()
            || self.source.is_some()
            || self.dispatch.is_some();
        match self.version {
            1 if self.backend_identity.is_none() && !has_later_version_fields => Ok(()),
            TIER_DELETE_JOURNAL_VERSION if self.backend_identity.is_some() && !has_later_version_fields => Ok(()),
            1 => Err(Error::other("tier delete journal v1 entry contains fields from a later version")),
            TIER_DELETE_JOURNAL_VERSION => Err(Error::other(
                "tier delete journal v2 entry is missing its identity or contains fields from a later version",
            )),
            _ => Err(Error::other("tier delete journal is not an exportable legacy version")),
        }
    }

    fn from_jentry(je: &Jentry) -> Result<Self> {
        validate_version_state(je.version_state, &je.version_id, je.version_id_exact)?;
        let legacy_unknown = je.version_state == rustfs_filemeta::TransitionVersionState::Unknown;
        let version = if je.dispatch.is_some() {
            if !je
                .dispatch
                .as_ref()
                .is_some_and(|dispatch| valid_tier_delete_topology_generation(&dispatch.topology_generation))
            {
                return Err(Error::other("tier delete v6 transaction has an invalid topology generation"));
            }
            if je.backend_identity.is_none() {
                return Err(Error::other("tier delete transaction is missing its backend identity"));
            }
            if !je.source.as_ref().is_some_and(TierDeleteSourceIdentity::has_stable_identity) {
                return Err(Error::other("tier delete v6 transaction is missing its stable source identity"));
            }
            TIER_DELETE_JOURNAL_SOLE_OWNER_VERSION
        } else if je.persisted_version == TIER_DELETE_JOURNAL_TRANSACTION_VERSION {
            // A decoded v5 may be inspected or checkpointed by compatibility
            // tooling, but new online transactions are never emitted as v5.
            TIER_DELETE_JOURNAL_TRANSACTION_VERSION
        } else if je.source.is_some() || matches!(je.state, TierDeleteJournalState::Prepared | TierDeleteJournalState::Dispatched)
        {
            return Err(Error::other("new sole-owner tier delete journal requires a dispatch manifest binding"));
        } else if legacy_unknown {
            if je.backend_identity.is_some() {
                TIER_DELETE_JOURNAL_VERSION
            } else {
                1
            }
        } else {
            if je.backend_identity.is_none() {
                return Err(Error::other("new tier delete journal entry is missing its backend identity"));
            }
            TIER_DELETE_JOURNAL_STATE_VERSION
        };
        Ok(Self {
            version,
            obj_name: je.obj_name.clone(),
            version_id: je.version_id.clone(),
            tier_name: je.tier_name.clone(),
            backend_identity: je.backend_identity,
            version_id_exact: je.version_id_exact.then_some(true),
            version_state: (!legacy_unknown).then_some(je.version_state),
            state: (version == TIER_DELETE_JOURNAL_TRANSACTION_VERSION || version == TIER_DELETE_JOURNAL_SOLE_OWNER_VERSION)
                .then_some(je.state),
            source: (version == TIER_DELETE_JOURNAL_TRANSACTION_VERSION || version == TIER_DELETE_JOURNAL_SOLE_OWNER_VERSION)
                .then(|| je.source.clone())
                .flatten(),
            dispatch: (version == TIER_DELETE_JOURNAL_SOLE_OWNER_VERSION)
                .then(|| je.dispatch.clone())
                .flatten(),
        })
    }

    fn into_jentry(self) -> Result<Jentry> {
        // Empty `version_id` is a legal sentinel for objects transitioned to an
        // unversioned remote tier (see AGENTS.md: a tier version of `None`/`""`
        // means the tier bucket is unversioned, so the remote delete is issued
        // without a versionId). Only reject entries missing the object or tier
        // name, which are always populated for a TRANSITION_COMPLETE object.
        if self.obj_name.is_empty() || self.tier_name.is_empty() {
            return Err(Error::other("tier delete journal entry is incomplete"));
        }
        if self.version != TIER_DELETE_JOURNAL_EXACT_VERSION
            && self.version != TIER_DELETE_JOURNAL_STATE_VERSION
            && self.version != TIER_DELETE_JOURNAL_TRANSACTION_VERSION
            && self.version != TIER_DELETE_JOURNAL_SOLE_OWNER_VERSION
            && self.version_id_exact.unwrap_or(false)
        {
            return Err(Error::other(
                "legacy tier delete journal entry has an unsupported exact version constraint",
            ));
        }
        let persisted_version = self.version;
        let (backend_identity, version_id_exact, version_state, state, source, dispatch) = match self.version {
            1 => (
                None,
                false,
                rustfs_filemeta::TransitionVersionState::Unknown,
                TierDeleteJournalState::Committed,
                None,
                None,
            ),
            TIER_DELETE_JOURNAL_VERSION => (
                Some(
                    self.backend_identity
                        .ok_or_else(|| Error::other("tier delete journal v2 entry is missing its backend identity"))?,
                ),
                false,
                rustfs_filemeta::TransitionVersionState::Unknown,
                TierDeleteJournalState::Committed,
                None,
                None,
            ),
            TIER_DELETE_JOURNAL_EXACT_VERSION => {
                if self.version_id.is_empty() || self.version_id_exact != Some(true) {
                    return Err(Error::other("tier delete journal v3 entry is missing its exact version constraint"));
                }
                (
                    Some(
                        self.backend_identity
                            .ok_or_else(|| Error::other("tier delete journal v3 entry is missing its backend identity"))?,
                    ),
                    true,
                    rustfs_filemeta::TransitionVersionState::Exact,
                    TierDeleteJournalState::Committed,
                    None,
                    None,
                )
            }
            TIER_DELETE_JOURNAL_STATE_VERSION => {
                let state = self
                    .version_state
                    .ok_or_else(|| Error::other("tier delete journal v4 entry is missing its version state"))?;
                let exact = self.version_id_exact.unwrap_or(false);
                validate_version_state(state, &self.version_id, exact)?;
                (
                    Some(
                        self.backend_identity
                            .ok_or_else(|| Error::other("tier delete journal v4 entry is missing its backend identity"))?,
                    ),
                    exact,
                    state,
                    TierDeleteJournalState::Committed,
                    None,
                    None,
                )
            }
            TIER_DELETE_JOURNAL_TRANSACTION_VERSION | TIER_DELETE_JOURNAL_SOLE_OWNER_VERSION => {
                let version = self.version;
                let state = self.state.ok_or_else(|| {
                    Error::other_with_context("tier delete journal entry is missing its state", format!("journal v{version}"))
                })?;
                let source = self.source.ok_or_else(|| {
                    Error::other_with_context(
                        "tier delete journal entry is missing its source identity",
                        format!("journal v{version}"),
                    )
                })?;
                let exact = self.version_id_exact.unwrap_or(false);
                let version_state = self.version_state.ok_or_else(|| {
                    Error::other_with_context(
                        "tier delete journal entry is missing its version state",
                        format!("journal v{version}"),
                    )
                })?;
                validate_version_state(version_state, &self.version_id, exact)?;
                let dispatch = if version == TIER_DELETE_JOURNAL_SOLE_OWNER_VERSION {
                    let dispatch = self
                        .dispatch
                        .ok_or_else(|| Error::other("tier delete journal v6 entry is missing its dispatch binding"))?;
                    if !valid_tier_delete_topology_generation(&dispatch.topology_generation) {
                        return Err(Error::other("tier delete journal v6 entry has an invalid topology generation"));
                    }
                    Some(dispatch)
                } else {
                    if self.dispatch.is_some() {
                        return Err(Error::other("tier delete journal v5 entry has an unsupported dispatch binding"));
                    }
                    None
                };
                (
                    Some(self.backend_identity.ok_or_else(|| {
                        Error::other_with_context(
                            "tier delete journal entry is missing its backend identity",
                            format!("journal v{version}"),
                        )
                    })?),
                    exact,
                    version_state,
                    state,
                    Some(source),
                    dispatch,
                )
            }
            version => return Err(Error::other(format!("unsupported tier delete journal version {version}"))),
        };
        Ok(Jentry {
            persisted_version,
            obj_name: self.obj_name,
            version_id: self.version_id,
            tier_name: self.tier_name,
            backend_identity,
            version_id_exact,
            version_state,
            state,
            source,
            dispatch,
        })
    }
}

fn validate_version_state(
    state: rustfs_filemeta::TransitionVersionState,
    version_id: &str,
    version_id_exact: bool,
) -> Result<()> {
    use rustfs_filemeta::TransitionVersionState::{Exact, KnownDisabled, SuspendedNull, Unknown};

    let valid = match state {
        Unknown => !version_id_exact,
        KnownDisabled => version_id.is_empty() && !version_id_exact,
        SuspendedNull => version_id == "null" && version_id_exact,
        Exact => !version_id.is_empty() && version_id != "null" && version_id_exact,
    };
    if !valid {
        return Err(Error::other("tier delete journal version state conflicts with its version id"));
    }
    Ok(())
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TierDeleteJournalRecoveryStats {
    pub scanned: usize,
    pub deleted: usize,
    pub failed: usize,
    pub next_marker: Option<String>,
    pub truncated: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TierDeleteDispatchManifestRecoveryStats {
    pub scanned: usize,
    pub advanced: usize,
    pub deleted: usize,
    pub retained: usize,
    pub failed: usize,
    pub next_marker: Option<String>,
    pub truncated: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct TierDeleteJournalRecoveryPassStats {
    pub manifest_pages: usize,
    pub journal_pages: usize,
    pub manifest_errors: usize,
    pub journal_errors: usize,
    pub deadline_exhausted: bool,
    pub canceled: bool,
    pub manifests: TierDeleteDispatchManifestRecoveryStats,
    pub journals: TierDeleteJournalRecoveryStats,
}

pub(crate) fn tier_delete_journal_object_name(je: &Jentry) -> String {
    let digest = tier_delete_journal_identity_digest(je);
    if let Some(dispatch) = &je.dispatch {
        return format!(
            "{TIER_DELETE_JOURNAL_V6_PREFIX}{}/{}.json",
            dispatch.operation_id.simple(),
            rustfs_utils::crypto::hex(digest.as_ref())
        );
    }
    format!("{TIER_DELETE_JOURNAL_LEGACY_PREFIX}{}.json", rustfs_utils::crypto::hex(digest.as_ref()))
}

fn tier_delete_journal_v6_object_name(je: &Jentry, operation_id: uuid::Uuid) -> String {
    let digest = tier_delete_journal_identity_digest(je);
    format!(
        "{TIER_DELETE_JOURNAL_V6_PREFIX}{}/{}.json",
        operation_id.simple(),
        rustfs_utils::crypto::hex(digest.as_ref())
    )
}

fn tier_delete_journal_identity_digest(je: &Jentry) -> impl AsRef<[u8]> {
    let mut hasher = Sha256::new();
    hasher.update(je.tier_name.as_bytes());
    hasher.update([0]);
    hasher.update(je.obj_name.as_bytes());
    hasher.update([0]);
    hasher.update(je.version_id.as_bytes());
    if let Some(backend_identity) = je.backend_identity {
        hasher.update([0]);
        hasher.update(backend_identity);
    }
    if je.version_id_exact {
        hasher.update([0]);
        hasher.update(b"exact-version-id");
    }
    if let Some(source) = &je.source {
        hasher.update([0]);
        hasher.update(source.bucket.as_bytes());
        hasher.update([0]);
        hasher.update(source.object.as_bytes());
        hasher.update([0]);
        hasher.update(source.version_id.as_deref().unwrap_or_default().as_bytes());
        hasher.update([0]);
        hasher.update(source.data_dir.as_deref().unwrap_or_default().as_bytes());
        hasher.update([0]);
        hasher.update(source.etag.as_deref().unwrap_or_default().as_bytes());
        hasher.update([0]);
        hasher.update(source.mod_time.as_deref().unwrap_or_default().as_bytes());
    }
    hasher.finalize()
}

pub(crate) fn decode_tier_delete_journal_entry(data: &[u8]) -> Result<Jentry> {
    let persisted: PersistedTierDeleteJournalEntry =
        serde_json::from_slice(data).map_err(|err| Error::other(format!("decode tier delete journal failed: {err}")))?;
    persisted.into_jentry()
}

pub(crate) fn encode_tier_delete_journal_entry(je: &Jentry) -> Result<Vec<u8>> {
    serde_json::to_vec(&PersistedTierDeleteJournalEntry::from_jentry(je)?)
        .map_err(|err| Error::other(format!("encode tier delete journal failed: {err}")))
}

fn read_tier_delete_dispatch_manifest(
    api: Arc<ECStore>,
    object_name: &str,
) -> BoxFuture<'_, Result<Option<DispatchManifestWithEtag>>> {
    Box::pin(async move {
        match config_boundary::read_config_with_metadata(api, object_name, &ObjectOptions::default()).await {
            Ok((data, metadata)) => {
                let etag = metadata
                    .etag
                    .ok_or_else(|| Error::other("tier delete dispatch manifest has no entity tag"))?;
                Ok(Some((decode_tier_delete_dispatch_manifest(&data, object_name)?, etag)))
            }
            Err(Error::ConfigNotFound) | Err(Error::FileNotFound) => Ok(None),
            Err(err) => Err(err),
        }
    })
}

fn read_tier_delete_dispatch_record(
    api: Arc<ECStore>,
    object_name: &str,
) -> BoxFuture<'_, Result<Option<DispatchRecordWithEtag>>> {
    Box::pin(async move {
        match config_boundary::read_config_with_metadata(api, object_name, &ObjectOptions::default()).await {
            Ok((data, metadata)) => {
                let etag = metadata
                    .etag
                    .ok_or_else(|| Error::other("tier delete dispatch record has no entity tag"))?;
                Ok(Some((decode_tier_delete_dispatch_record(&data, object_name)?, etag)))
            }
            Err(Error::ConfigNotFound) | Err(Error::FileNotFound) => Ok(None),
            Err(err) => Err(err),
        }
    })
}

fn read_tier_delete_journal_with_etag(api: Arc<ECStore>, name: &str) -> BoxFuture<'_, Result<Option<JournalEntryWithEtag>>> {
    Box::pin(async move {
        match config_boundary::read_config_with_metadata(api, name, &ObjectOptions::default()).await {
            Ok((data, metadata)) => {
                let etag = metadata
                    .etag
                    .ok_or_else(|| Error::other("tier delete journal has no entity tag"))?;
                Ok(Some((decode_tier_delete_journal_entry(&data)?, etag)))
            }
            Err(Error::ConfigNotFound) | Err(Error::FileNotFound) => Ok(None),
            Err(err) => Err(err),
        }
    })
}

#[cfg(all(test, feature = "test-util"))]
async fn save_config_if_none(api: Arc<ECStore>, name: &str, data: Vec<u8>) -> Result<()> {
    save_config_if_none_fenced(api, name, data, &|| true).await
}

fn ensure_durable_write_fence(fences_current: &impl Fn() -> bool, edge: &str) -> Result<()> {
    if fences_current() {
        Ok(())
    } else {
        Err(Error::other_with_context("durable ILM write fence changed", edge.to_owned()))
    }
}

#[derive(Debug)]
struct DecommissionCheckpointTargetsIncompleteError {
    source: Error,
}

impl std::fmt::Display for DecommissionCheckpointTargetsIncompleteError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "decommission durable ILM checkpoint was not confirmed on every receipt-bearing target: {}",
            self.source
        )
    }
}

impl std::error::Error for DecommissionCheckpointTargetsIncompleteError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.source)
    }
}

fn decommission_checkpoint_targets_incomplete(error: Error) -> Error {
    Error::other(DecommissionCheckpointTargetsIncompleteError { source: error })
}

fn is_decommission_checkpoint_targets_incomplete(error: &Error) -> bool {
    matches!(error, Error::Io(io_error) if io_error
        .get_ref()
        .is_some_and(|source| source.is::<DecommissionCheckpointTargetsIncompleteError>()))
}

#[cfg(all(test, feature = "test-util"))]
#[derive(Clone, Copy, PartialEq, Eq)]
enum TierDeleteDispatchRollbackTestStage {
    Delete,
    Confirmation,
}

#[cfg(all(test, feature = "test-util"))]
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum TierDeleteDispatchMemberReadTestStage {
    Validation,
    Authorized,
    Completed,
    Completion,
}

#[cfg(all(test, feature = "test-util"))]
struct TierDeleteDispatchMemberReadTestState {
    stage: TierDeleteDispatchMemberReadTestStage,
    pause_arrived: tokio::sync::Notify,
    pause_release: CancellationToken,
    entry_count: AtomicUsize,
    authorized_progress_count: AtomicUsize,
    in_flight: AtomicUsize,
}

#[cfg(all(test, feature = "test-util"))]
pub(crate) struct TierDeleteDispatchMemberReadTestHook {
    state: Arc<TierDeleteDispatchMemberReadTestState>,
}

#[cfg(all(test, feature = "test-util"))]
struct TierDeleteDispatchMemberReadTestPermit {
    state: Arc<TierDeleteDispatchMemberReadTestState>,
}

#[cfg(all(test, feature = "test-util"))]
static TIER_DELETE_DISPATCH_MEMBER_READ_TEST_HOOK: OnceLock<Mutex<Option<Arc<TierDeleteDispatchMemberReadTestState>>>> =
    OnceLock::new();

#[cfg(all(test, feature = "test-util"))]
impl TierDeleteDispatchMemberReadTestHook {
    pub(crate) fn install_pause(stage: TierDeleteDispatchMemberReadTestStage) -> Self {
        let state = Arc::new(TierDeleteDispatchMemberReadTestState {
            stage,
            pause_arrived: tokio::sync::Notify::new(),
            pause_release: CancellationToken::new(),
            entry_count: AtomicUsize::new(0),
            authorized_progress_count: AtomicUsize::new(0),
            in_flight: AtomicUsize::new(0),
        });
        let mut slot = TIER_DELETE_DISPATCH_MEMBER_READ_TEST_HOOK
            .get_or_init(|| Mutex::new(None))
            .lock()
            .expect("tier delete dispatch member read test hook should not poison");
        assert!(slot.is_none(), "tier delete dispatch member read test hook must be unique");
        *slot = Some(Arc::clone(&state));
        Self { state }
    }

    pub(crate) async fn wait_until_read_pause_count(&self, expected: usize) {
        while self.state.entry_count.load(Ordering::Acquire) < expected {
            self.state.pause_arrived.notified().await;
        }
    }

    pub(crate) fn release_all_reads(&self) {
        self.state.pause_release.cancel();
    }

    pub(crate) fn entry_count(&self) -> usize {
        self.state.entry_count.load(Ordering::Acquire)
    }

    pub(crate) fn authorized_progress_count(&self) -> usize {
        self.state.authorized_progress_count.load(Ordering::Acquire)
    }

    pub(crate) fn in_flight(&self) -> usize {
        self.state.in_flight.load(Ordering::Acquire)
    }
}

#[cfg(all(test, feature = "test-util"))]
impl Drop for TierDeleteDispatchMemberReadTestHook {
    fn drop(&mut self) {
        self.state.pause_release.cancel();
        let mut slot = TIER_DELETE_DISPATCH_MEMBER_READ_TEST_HOOK
            .get_or_init(|| Mutex::new(None))
            .lock()
            .expect("tier delete dispatch member read test hook should not poison");
        if slot.as_ref().is_some_and(|state| Arc::ptr_eq(state, &self.state)) {
            *slot = None;
        }
    }
}

#[cfg(all(test, feature = "test-util"))]
impl Drop for TierDeleteDispatchMemberReadTestPermit {
    fn drop(&mut self) {
        let previous = self.state.in_flight.fetch_sub(1, Ordering::AcqRel);
        debug_assert!(previous > 0, "tier delete dispatch member read test hook underflow");
    }
}

#[cfg(all(test, feature = "test-util"))]
async fn tier_delete_dispatch_member_read_test_hook(
    stage: TierDeleteDispatchMemberReadTestStage,
) -> Option<TierDeleteDispatchMemberReadTestPermit> {
    let state = TIER_DELETE_DISPATCH_MEMBER_READ_TEST_HOOK
        .get_or_init(|| Mutex::new(None))
        .lock()
        .expect("tier delete dispatch member read test hook should not poison")
        .clone();
    let state = state.filter(|state| state.stage == stage)?;
    state.entry_count.fetch_add(1, Ordering::AcqRel);
    state.in_flight.fetch_add(1, Ordering::AcqRel);
    state.pause_arrived.notify_waiters();
    state.pause_release.cancelled().await;
    Some(TierDeleteDispatchMemberReadTestPermit { state })
}

#[cfg(all(test, feature = "test-util"))]
fn tier_delete_dispatch_authorized_progress_test_observed() {
    let state = TIER_DELETE_DISPATCH_MEMBER_READ_TEST_HOOK
        .get_or_init(|| Mutex::new(None))
        .lock()
        .expect("tier delete dispatch member read test hook should not poison")
        .clone();
    if let Some(state) = state.filter(|state| state.stage == TierDeleteDispatchMemberReadTestStage::Authorized) {
        state.authorized_progress_count.fetch_add(1, Ordering::AcqRel);
    }
}

#[cfg(all(test, feature = "test-util"))]
struct TierDeleteDispatchRollbackTestState {
    pause_delete_name: Option<String>,
    pause_all_deletes: bool,
    pause_all_except_delete_name: Option<String>,
    watch_delete_name: Option<String>,
    fail_delete_name: Option<String>,
    fail_confirmation_name: Option<String>,
    pause_arrived: tokio::sync::Notify,
    pause_release: tokio::sync::Notify,
    pause_all_release: CancellationToken,
    watch_arrived: tokio::sync::Notify,
    pause_seen: AtomicBool,
    pause_count: AtomicUsize,
    delete_entry_count: AtomicUsize,
    watch_seen: AtomicBool,
    in_flight: AtomicUsize,
    max_in_flight: AtomicUsize,
}

#[cfg(all(test, feature = "test-util"))]
pub(crate) struct TierDeleteDispatchRollbackTestHook {
    state: Arc<TierDeleteDispatchRollbackTestState>,
}

#[cfg(all(test, feature = "test-util"))]
struct TierDeleteDispatchRollbackTestPermit {
    state: Arc<TierDeleteDispatchRollbackTestState>,
}

#[cfg(all(test, feature = "test-util"))]
static TIER_DELETE_DISPATCH_ROLLBACK_TEST_HOOK: OnceLock<Mutex<Option<Arc<TierDeleteDispatchRollbackTestState>>>> =
    OnceLock::new();

#[cfg(all(test, feature = "test-util"))]
impl TierDeleteDispatchRollbackTestHook {
    fn install(state: TierDeleteDispatchRollbackTestState) -> Self {
        let state = Arc::new(state);
        let mut slot = TIER_DELETE_DISPATCH_ROLLBACK_TEST_HOOK
            .get_or_init(|| Mutex::new(None))
            .lock()
            .expect("tier delete dispatch rollback test hook should not poison");
        assert!(slot.is_none(), "tier delete dispatch rollback test hook must be unique");
        *slot = Some(Arc::clone(&state));
        Self { state }
    }

    pub(crate) fn install_slow_delete(pause_delete_name: &str, watch_delete_name: &str) -> Self {
        Self::install(TierDeleteDispatchRollbackTestState {
            pause_delete_name: Some(pause_delete_name.to_string()),
            pause_all_deletes: false,
            pause_all_except_delete_name: None,
            watch_delete_name: Some(watch_delete_name.to_string()),
            fail_delete_name: None,
            fail_confirmation_name: None,
            pause_arrived: tokio::sync::Notify::new(),
            pause_release: tokio::sync::Notify::new(),
            pause_all_release: CancellationToken::new(),
            watch_arrived: tokio::sync::Notify::new(),
            pause_seen: AtomicBool::new(false),
            pause_count: AtomicUsize::new(0),
            delete_entry_count: AtomicUsize::new(0),
            watch_seen: AtomicBool::new(false),
            in_flight: AtomicUsize::new(0),
            max_in_flight: AtomicUsize::new(0),
        })
    }

    pub(crate) fn install_delete_failure(fail_delete_name: &str) -> Self {
        Self::install(TierDeleteDispatchRollbackTestState {
            pause_delete_name: None,
            pause_all_deletes: false,
            pause_all_except_delete_name: None,
            watch_delete_name: None,
            fail_delete_name: Some(fail_delete_name.to_string()),
            fail_confirmation_name: None,
            pause_arrived: tokio::sync::Notify::new(),
            pause_release: tokio::sync::Notify::new(),
            pause_all_release: CancellationToken::new(),
            watch_arrived: tokio::sync::Notify::new(),
            pause_seen: AtomicBool::new(false),
            pause_count: AtomicUsize::new(0),
            delete_entry_count: AtomicUsize::new(0),
            watch_seen: AtomicBool::new(false),
            in_flight: AtomicUsize::new(0),
            max_in_flight: AtomicUsize::new(0),
        })
    }

    pub(crate) fn install_confirmation_failure(fail_confirmation_name: &str) -> Self {
        Self::install(TierDeleteDispatchRollbackTestState {
            pause_delete_name: None,
            pause_all_deletes: false,
            pause_all_except_delete_name: None,
            watch_delete_name: None,
            fail_delete_name: None,
            fail_confirmation_name: Some(fail_confirmation_name.to_string()),
            pause_arrived: tokio::sync::Notify::new(),
            pause_release: tokio::sync::Notify::new(),
            pause_all_release: CancellationToken::new(),
            watch_arrived: tokio::sync::Notify::new(),
            pause_seen: AtomicBool::new(false),
            pause_count: AtomicUsize::new(0),
            delete_entry_count: AtomicUsize::new(0),
            watch_seen: AtomicBool::new(false),
            in_flight: AtomicUsize::new(0),
            max_in_flight: AtomicUsize::new(0),
        })
    }

    pub(crate) fn install_pause_all_deletes() -> Self {
        Self::install(TierDeleteDispatchRollbackTestState {
            pause_delete_name: None,
            pause_all_deletes: true,
            pause_all_except_delete_name: None,
            watch_delete_name: None,
            fail_delete_name: None,
            fail_confirmation_name: None,
            pause_arrived: tokio::sync::Notify::new(),
            pause_release: tokio::sync::Notify::new(),
            pause_all_release: CancellationToken::new(),
            watch_arrived: tokio::sync::Notify::new(),
            pause_seen: AtomicBool::new(false),
            pause_count: AtomicUsize::new(0),
            delete_entry_count: AtomicUsize::new(0),
            watch_seen: AtomicBool::new(false),
            in_flight: AtomicUsize::new(0),
            max_in_flight: AtomicUsize::new(0),
        })
    }

    pub(crate) fn install_pause_all_except_delete(delete_name: &str) -> Self {
        Self::install(TierDeleteDispatchRollbackTestState {
            pause_delete_name: None,
            pause_all_deletes: false,
            pause_all_except_delete_name: Some(delete_name.to_string()),
            watch_delete_name: None,
            fail_delete_name: None,
            fail_confirmation_name: None,
            pause_arrived: tokio::sync::Notify::new(),
            pause_release: tokio::sync::Notify::new(),
            pause_all_release: CancellationToken::new(),
            watch_arrived: tokio::sync::Notify::new(),
            pause_seen: AtomicBool::new(false),
            pause_count: AtomicUsize::new(0),
            delete_entry_count: AtomicUsize::new(0),
            watch_seen: AtomicBool::new(false),
            in_flight: AtomicUsize::new(0),
            max_in_flight: AtomicUsize::new(0),
        })
    }

    pub(crate) async fn wait_until_delete_paused(&self) {
        while !self.state.pause_seen.load(Ordering::Acquire) {
            self.state.pause_arrived.notified().await;
        }
    }

    pub(crate) async fn wait_until_delete_observed(&self) {
        while !self.state.watch_seen.load(Ordering::Acquire) {
            self.state.watch_arrived.notified().await;
        }
    }

    pub(crate) async fn wait_until_delete_pause_count(&self, expected: usize) {
        while self.state.pause_count.load(Ordering::Acquire) < expected {
            self.state.pause_arrived.notified().await;
        }
    }

    pub(crate) fn release_delete(&self) {
        self.state.pause_release.notify_one();
    }

    pub(crate) fn release_all_deletes(&self) {
        self.state.pause_all_release.cancel();
    }

    pub(crate) fn delete_entry_count(&self) -> usize {
        self.state.delete_entry_count.load(Ordering::Acquire)
    }

    pub(crate) fn max_in_flight(&self) -> usize {
        self.state.max_in_flight.load(Ordering::Acquire)
    }
}

#[cfg(all(test, feature = "test-util"))]
impl Drop for TierDeleteDispatchRollbackTestHook {
    fn drop(&mut self) {
        self.state.pause_release.notify_one();
        self.state.pause_all_release.cancel();
        let mut slot = TIER_DELETE_DISPATCH_ROLLBACK_TEST_HOOK
            .get_or_init(|| Mutex::new(None))
            .lock()
            .expect("tier delete dispatch rollback test hook should not poison");
        if slot.as_ref().is_some_and(|state| Arc::ptr_eq(state, &self.state)) {
            *slot = None;
        }
    }
}

#[cfg(all(test, feature = "test-util"))]
impl Drop for TierDeleteDispatchRollbackTestPermit {
    fn drop(&mut self) {
        let previous = self.state.in_flight.fetch_sub(1, Ordering::AcqRel);
        debug_assert!(previous > 0, "tier delete dispatch rollback test hook underflow");
    }
}

#[cfg(all(test, feature = "test-util"))]
async fn tier_delete_dispatch_rollback_test_hook(
    stage: TierDeleteDispatchRollbackTestStage,
    name: &str,
) -> Result<Option<TierDeleteDispatchRollbackTestPermit>> {
    let state = TIER_DELETE_DISPATCH_ROLLBACK_TEST_HOOK
        .get_or_init(|| Mutex::new(None))
        .lock()
        .expect("tier delete dispatch rollback test hook should not poison")
        .clone();
    let Some(state) = state else {
        return Ok(None);
    };
    let current = state.in_flight.fetch_add(1, Ordering::AcqRel) + 1;
    state.max_in_flight.fetch_max(current, Ordering::AcqRel);
    let permit = TierDeleteDispatchRollbackTestPermit { state: state.clone() };

    if stage == TierDeleteDispatchRollbackTestStage::Delete {
        state.delete_entry_count.fetch_add(1, Ordering::AcqRel);
    }

    if stage == TierDeleteDispatchRollbackTestStage::Delete && state.watch_delete_name.as_deref() == Some(name) {
        state.watch_seen.store(true, Ordering::Release);
        state.watch_arrived.notify_one();
    }
    let pause_all = state.pause_all_deletes
        || state
            .pause_all_except_delete_name
            .as_deref()
            .is_some_and(|except| except != name);
    if stage == TierDeleteDispatchRollbackTestStage::Delete && pause_all {
        state.pause_count.fetch_add(1, Ordering::AcqRel);
        state.pause_arrived.notify_waiters();
        state.pause_all_release.cancelled().await;
    } else if stage == TierDeleteDispatchRollbackTestStage::Delete && state.pause_delete_name.as_deref() == Some(name) {
        state.pause_seen.store(true, Ordering::Release);
        state.pause_count.store(1, Ordering::Release);
        state.pause_arrived.notify_one();
        state.pause_release.notified().await;
    }
    let fail = match stage {
        TierDeleteDispatchRollbackTestStage::Delete => state.fail_delete_name.as_deref() == Some(name),
        TierDeleteDispatchRollbackTestStage::Confirmation => state.fail_confirmation_name.as_deref() == Some(name),
    };
    if fail {
        return Err(Error::other(match stage {
            TierDeleteDispatchRollbackTestStage::Delete => "injected tier delete dispatch rollback delete failure",
            TierDeleteDispatchRollbackTestStage::Confirmation => "injected tier delete dispatch rollback confirmation failure",
        }));
    }
    Ok(Some(permit))
}

#[cfg(all(test, feature = "test-util"))]
struct DecommissionCheckpointTargetFailureState {
    target_pool_index: usize,
}

#[cfg(all(test, feature = "test-util"))]
pub(crate) struct DecommissionCheckpointTargetFailureHook {
    state: Arc<DecommissionCheckpointTargetFailureState>,
}

#[cfg(all(test, feature = "test-util"))]
static DECOMMISSION_CHECKPOINT_TARGET_FAILURE_HOOK: std::sync::OnceLock<
    std::sync::Mutex<Option<Arc<DecommissionCheckpointTargetFailureState>>>,
> = std::sync::OnceLock::new();

#[cfg(all(test, feature = "test-util"))]
impl DecommissionCheckpointTargetFailureHook {
    pub(crate) fn install(target_pool_index: usize) -> Self {
        let state = Arc::new(DecommissionCheckpointTargetFailureState { target_pool_index });
        let mut slot = DECOMMISSION_CHECKPOINT_TARGET_FAILURE_HOOK
            .get_or_init(|| std::sync::Mutex::new(None))
            .lock()
            .expect("decommission checkpoint target failure hook should not poison");
        assert!(slot.is_none(), "decommission checkpoint target failure hook must be unique");
        *slot = Some(Arc::clone(&state));
        Self { state }
    }
}

#[cfg(all(test, feature = "test-util"))]
impl Drop for DecommissionCheckpointTargetFailureHook {
    fn drop(&mut self) {
        let mut slot = DECOMMISSION_CHECKPOINT_TARGET_FAILURE_HOOK
            .get_or_init(|| std::sync::Mutex::new(None))
            .lock()
            .expect("decommission checkpoint target failure hook should not poison");
        if slot.as_ref().is_some_and(|state| Arc::ptr_eq(state, &self.state)) {
            *slot = None;
        }
    }
}

#[cfg(all(test, feature = "test-util"))]
fn fail_decommission_checkpoint_target_for_test(target_pool_index: usize) -> bool {
    DECOMMISSION_CHECKPOINT_TARGET_FAILURE_HOOK
        .get_or_init(|| std::sync::Mutex::new(None))
        .lock()
        .expect("decommission checkpoint target failure hook should not poison")
        .as_ref()
        .is_some_and(|state| state.target_pool_index == target_pool_index)
}

fn save_config_if_none_fenced<'a>(
    api: Arc<ECStore>,
    name: &'a str,
    data: Vec<u8>,
    fences_current: &'a (impl Fn() -> bool + Sync),
) -> BoxFuture<'a, Result<()>> {
    Box::pin(async move {
        ensure_durable_write_fence(fences_current, "before If-None-Match save")?;
        let write = config_boundary::save_config_with_opts(
            api.clone(),
            name,
            data.clone(),
            &ObjectOptions {
                max_parity: true,
                write_completion: crate::object_api::WriteCompletion::TailDrained,
                http_preconditions: Some(HTTPPreconditions {
                    if_none_match: Some("*".to_string()),
                    ..Default::default()
                }),
                ..Default::default()
            },
        )
        .await;
        ensure_durable_write_fence(fences_current, "during If-None-Match save")?;
        match write {
            Ok(()) => record_durable_config_progress_fenced(api, name, &data, fences_current).await,
            Err(Error::PreconditionFailed) => {
                let observed = config_boundary::read_config(api.clone(), name).await;
                ensure_durable_write_fence(fences_current, "during If-None-Match confirmation read")?;
                match observed {
                    Ok(observed) if observed == data => {
                        record_durable_config_progress_fenced(api, name, &data, fences_current).await
                    }
                    _ => Err(Error::PreconditionFailed),
                }
            }
            Err(write_err) => {
                let observed = config_boundary::read_config(api.clone(), name).await;
                ensure_durable_write_fence(fences_current, "during ambiguous If-None-Match confirmation read")?;
                match observed {
                    Ok(observed) if observed == data => {
                        record_durable_config_progress_fenced(api, name, &data, fences_current).await
                    }
                    _ => Err(write_err),
                }
            }
        }
    })
}

fn save_decommission_manifest_checkpoint_if_match<'a>(
    api: Arc<ECStore>,
    name: &'a str,
    next_data: &'a [u8],
    etag: &'a str,
    fences_current: &'a (impl Fn() -> bool + Sync),
) -> BoxFuture<'a, Result<bool>> {
    Box::pin(async move {
        let Some(targets) = api.decommission_durable_ilm_checkpoint_targets(name, next_data, etag).await? else {
            return Ok(false);
        };
        let encoded_name = rustfs_utils::path::encode_dir_object(name);
        let mut first_write_error = None;
        for target in &targets {
            ensure_durable_write_fence(fences_current, "before decommission checkpoint namespace lock")?;
            let guards = api
                .acquire_data_movement_publication_write_locks(
                    RUSTFS_META_BUCKET,
                    &encoded_name,
                    target.source_pool_index,
                    target.target_pool_index,
                    true,
                )
                .await?;
            ensure_durable_write_fence(fences_current, "before decommission checkpoint capacity admission")?;
            if guards.iter().any(crate::store::ObjectLockDiagGuard::is_lock_lost) {
                return Err(Error::other("decommission checkpoint publication lock was lost"));
            }

            let pool = api.pools[target.target_pool_index].clone();
            let (observed_data, observed_metadata) = config_boundary::read_config_with_metadata(
                pool.clone(),
                name,
                &ObjectOptions {
                    no_lock: true,
                    ..Default::default()
                },
            )
            .await?;
            if observed_data.len() > MAX_TIER_DELETE_DISPATCH_MANIFEST_SIZE {
                return Err(Error::other("decommission checkpoint target exceeds the manifest size limit"));
            }
            let observed_etag = observed_metadata
                .etag
                .filter(|etag| !etag.trim().is_empty())
                .ok_or_else(|| Error::other("decommission checkpoint target is missing an ETag"))?;
            if observed_data.as_slice() == next_data {
                if api
                    .has_decommission_capacity_temporary_mutation_state(target.target_pool_index, target.capacity_owner)
                    .await
                {
                    api.reconcile_decommission_capacity_after_equivalent_temporary_target(
                        target.capacity_owner,
                        target.target_pool_index,
                        next_data.len(),
                    )
                    .await?;
                }
                if guards.iter().any(crate::store::ObjectLockDiagGuard::is_lock_lost) {
                    return Err(Error::other("decommission checkpoint publication lock was lost during capacity replay"));
                }
                continue;
            }
            if target.already_committed || target.target_etag.as_deref() != Some(observed_etag.as_str()) {
                first_write_error = Some(Error::PreconditionFailed);
                break;
            }

            let mut opts = ObjectOptions {
                max_parity: true,
                write_completion: crate::object_api::WriteCompletion::TailDrained,
                no_lock: true,
                http_preconditions: Some(HTTPPreconditions {
                    if_match: Some(observed_etag),
                    ..Default::default()
                }),
                ..Default::default()
            };
            for guard in &guards {
                guard.add_namespace_lock_fence(&mut opts);
            }
            target.capacity_owner.apply_to(&mut opts);
            #[cfg(all(test, feature = "test-util"))]
            if fail_decommission_checkpoint_target_for_test(target.target_pool_index) {
                first_write_error = Some(Error::other_with_context(
                    "injected decommission checkpoint target failure",
                    format!("target pool {}", target.target_pool_index),
                ));
                break;
            }
            let write_data = next_data.to_vec();
            let write = api
                .run_decommission_capacity_non_growing_replacement_with_capacity_lease(
                    target.target_pool_index,
                    Some(target.capacity_owner),
                    Some(next_data.len()),
                    |capacity_lease| async move {
                        let mut opts = opts;
                        if let Some(signal) = capacity_lease.as_ref() {
                            opts.add_namespace_lock_lost_signal(signal.clone());
                            if signal.is_lost() {
                                return Err(Error::other("decommission checkpoint capacity lease was lost before save"));
                            }
                        }
                        let result = config_boundary::save_config_with_opts(pool, name, write_data, &opts).await;
                        if capacity_lease.as_ref().is_some_and(|signal| signal.is_lost()) {
                            return Err(Error::other("decommission checkpoint capacity lease was lost during save"));
                        }
                        result
                    },
                )
                .await;
            let publication_lost = guards.iter().any(crate::store::ObjectLockDiagGuard::is_lock_lost);
            if let Err(err) = ensure_durable_write_fence(fences_current, "during decommission checkpoint save") {
                first_write_error = Some(err);
                break;
            }
            if publication_lost {
                first_write_error = Some(Error::other("decommission checkpoint publication lock was lost during save"));
                break;
            }
            if let Err(err) = write {
                first_write_error = Some(err);
                break;
            }
            drop(guards);
        }

        if let Some(write_error) = first_write_error {
            // A target PUT may have committed even when its caller observed an
            // error. Confirm every receipt-bearing target independently; never let
            // one globally visible copy advance receipts for a partial update.
            for target in &targets {
                ensure_durable_write_fence(fences_current, "before decommission checkpoint confirmation")?;
                let guards = api
                    .acquire_data_movement_publication_write_locks(
                        RUSTFS_META_BUCKET,
                        &encoded_name,
                        target.source_pool_index,
                        target.target_pool_index,
                        true,
                    )
                    .await?;
                let observed = config_boundary::read_config_with_metadata(
                    api.pools[target.target_pool_index].clone(),
                    name,
                    &ObjectOptions {
                        no_lock: true,
                        ..Default::default()
                    },
                )
                .await;
                let Ok((observed_data, _)) = observed else {
                    return Err(write_error);
                };
                if observed_data.as_slice() != next_data {
                    return Err(write_error);
                }
                if api
                    .has_decommission_capacity_temporary_mutation_state(target.target_pool_index, target.capacity_owner)
                    .await
                {
                    api.reconcile_decommission_capacity_after_equivalent_temporary_target(
                        target.capacity_owner,
                        target.target_pool_index,
                        next_data.len(),
                    )
                    .await?;
                }
                if guards.iter().any(crate::store::ObjectLockDiagGuard::is_lock_lost) {
                    return Err(Error::other("decommission checkpoint publication lock was lost during confirmation"));
                }
            }
        }
        Ok(true)
    })
}

fn save_config_if_match_fenced<'a>(
    api: Arc<ECStore>,
    name: &'a str,
    data: Vec<u8>,
    etag: &'a str,
    fences_current: &'a (impl Fn() -> bool + Sync),
) -> BoxFuture<'a, Result<()>> {
    Box::pin(async move {
        ensure_durable_write_fence(fences_current, "before If-Match save")?;
        match save_decommission_manifest_checkpoint_if_match(api.clone(), name, &data, etag, fences_current).await {
            Ok(true) => {
                ensure_durable_write_fence(fences_current, "during decommission If-Match save")?;
                return record_durable_config_progress_fenced(api, name, &data, fences_current).await;
            }
            Ok(false) => {}
            Err(err) => return Err(decommission_checkpoint_targets_incomplete(err)),
        }
        let write = config_boundary::save_config_with_opts(
            api.clone(),
            name,
            data.clone(),
            &ObjectOptions {
                max_parity: true,
                write_completion: crate::object_api::WriteCompletion::TailDrained,
                http_preconditions: Some(HTTPPreconditions {
                    if_match: Some(etag.to_string()),
                    ..Default::default()
                }),
                ..Default::default()
            },
        )
        .await;
        ensure_durable_write_fence(fences_current, "during If-Match save")?;
        match write {
            Ok(()) => record_durable_config_progress_fenced(api, name, &data, fences_current).await,
            Err(Error::PreconditionFailed) => {
                let observed = config_boundary::read_config(api.clone(), name).await;
                ensure_durable_write_fence(fences_current, "during If-Match confirmation read")?;
                match observed {
                    Ok(observed) if observed == data => {
                        record_durable_config_progress_fenced(api, name, &data, fences_current).await
                    }
                    _ => Err(Error::PreconditionFailed),
                }
            }
            Err(write_err) => {
                let observed = config_boundary::read_config(api.clone(), name).await;
                ensure_durable_write_fence(fences_current, "during ambiguous If-Match confirmation read")?;
                match observed {
                    Ok(observed) if observed == data => {
                        record_durable_config_progress_fenced(api, name, &data, fences_current).await
                    }
                    _ => Err(write_err),
                }
            }
        }
    })
}

fn record_durable_config_progress_fenced<'a>(
    api: Arc<ECStore>,
    name: &'a str,
    data: &'a [u8],
    fences_current: &'a (impl Fn() -> bool + Sync),
) -> BoxFuture<'a, Result<()>> {
    Box::pin(async move {
        // Keep this receipt update retryable independently from the config write:
        // both save helpers recognize an already-persisted byte-identical target
        // and repair a crash between the quorum write and receipt advancement.
        ensure_durable_write_fence(fences_current, "before decommission progress receipt")?;
        let result = api.record_durable_ilm_decommission_progress(name, data).boxed().await;
        ensure_durable_write_fence(fences_current, "during decommission progress receipt")?;
        result
    })
}

fn record_tier_delete_journal_progress_fenced<'a>(
    api: Arc<ECStore>,
    name: &'a str,
    entry: &'a Jentry,
    fences_current: &'a (impl Fn() -> bool + Sync),
) -> BoxFuture<'a, Result<()>> {
    Box::pin(async move {
        record_durable_config_progress_fenced(api, name, &encode_tier_delete_journal_entry(entry)?, fences_current).await
    })
}

fn record_tier_delete_dispatch_manifest_progress_fenced<'a>(
    api: Arc<ECStore>,
    name: &'a str,
    manifest: &'a TierDeleteDispatchManifest,
    fences_current: &'a (impl Fn() -> bool + Sync),
) -> BoxFuture<'a, Result<()>> {
    Box::pin(async move {
        record_durable_config_progress_fenced(api, name, &encode_tier_delete_dispatch_manifest(manifest)?, fences_current).await
    })
}

fn record_tier_delete_dispatch_parent_progress_fenced<'a>(
    api: Arc<ECStore>,
    name: &'a str,
    parent: &'a TierDeleteDispatchParent,
    fences_current: &'a (impl Fn() -> bool + Sync),
) -> BoxFuture<'a, Result<()>> {
    Box::pin(async move {
        record_durable_config_progress_fenced(api, name, &encode_tier_delete_dispatch_parent(parent)?, fences_current).await
    })
}

fn delete_durable_config_if_match<'a>(
    api: Arc<ECStore>,
    name: &'a str,
    current_data: &'a [u8],
    current_etag: &'a str,
    fences_current: &'a (impl Fn() -> bool + Sync),
) -> BoxFuture<'a, Result<()>> {
    Box::pin(async move {
        if !fences_current() {
            return Err(Error::other("durable ILM terminal cleanup fence changed before terminal receipt"));
        }
        // Terminal receipt is the durable authorization to remove every copy a
        // pool decommission may have staged. It must precede the first delete.
        let target_pool_indices = api
            .record_durable_ilm_decommission_terminal_target_pools(name, current_data)
            .boxed()
            .await?;
        if !fences_current() {
            return Err(Error::other("durable ILM terminal cleanup fence changed after terminal receipt"));
        }
        let terminal_record = validate_durable_ilm_record(name, current_data)?;
        if let Some(target_pool_indices) = target_pool_indices {
            for target_pool_idx in target_pool_indices {
                if !fences_current() {
                    return Err(Error::other("durable ILM terminal cleanup fence changed before target cleanup"));
                }
                match config_boundary::delete_config(api.pools[target_pool_idx].clone(), name).await {
                    Ok(()) | Err(Error::ConfigNotFound) | Err(Error::FileNotFound) => {}
                    Err(err) => return Err(err),
                }
                if !fences_current() {
                    return Err(Error::other("durable ILM terminal cleanup fence changed during target cleanup"));
                }
            }
            // The source pool remains the decommission owner's durable checkpoint
            // until its verified cleanup consumes the terminal receipt. A global
            // delete here would erase that source after only proving target-copy
            // cleanup, defeating restart recovery.
            return Ok(());
        }

        // A logical config key may be visible from more than one pool while a
        // decommission is active. Delete one byte-identical ETag generation at a
        // time and strongly re-read after every attempt; never delete a successor
        // operation that reuses a manifest path.
        let mut etag = current_etag.to_string();
        for _ in 0..api.pools.len().saturating_add(3) {
            if !fences_current() {
                return Err(Error::other("durable ILM terminal cleanup fence changed before ETag deletion"));
            }
            let delete = config_boundary::delete_config_if_match(api.clone(), name, &etag).await;
            let observed = match config_boundary::read_config_with_metadata(api.clone(), name, &ObjectOptions::default()).await {
                Ok(observed) => Some(observed),
                Err(Error::ConfigNotFound) | Err(Error::FileNotFound) => None,
                Err(err) => return Err(err),
            };
            if !fences_current() {
                return Err(Error::other("durable ILM terminal cleanup fence changed during ETag deletion"));
            }
            let Some((observed_data, metadata)) = observed else {
                return Ok(());
            };
            let observed_etag = metadata
                .etag
                .filter(|etag| !etag.trim().is_empty())
                .ok_or_else(|| Error::other("durable ILM record has no entity tag during terminal cleanup"))?;
            if observed_data != current_data {
                let observed_record = validate_durable_ilm_record(name, &observed_data)?;
                let same_terminal_history = observed_record.namespace == terminal_record.namespace
                    && observed_record.id_kind == terminal_record.id_kind
                    && observed_record.id == terminal_record.id
                    && observed_record
                        .checkpoint
                        .is_predecessor_of_terminal(&terminal_record.checkpoint);
                if !same_terminal_history
                    || !matches!(
                        &delete,
                        Ok(()) | Err(Error::ConfigNotFound) | Err(Error::FileNotFound) | Err(Error::PreconditionFailed)
                    )
                {
                    return Err(Error::PreconditionFailed);
                }
                // The exact terminal ETag was removed and exposed an older
                // generation of the same immutable operation. The operation lock
                // (manifest) or operation-scoped v6 path (journal) excludes ABA,
                // so purge the remaining historical versions before confirming.
                if !fences_current() {
                    return Err(Error::other("durable ILM terminal cleanup fence changed before history purge"));
                }
                match config_boundary::delete_config(api.clone(), name).await {
                    Ok(()) | Err(Error::ConfigNotFound) | Err(Error::FileNotFound) => {
                        if !fences_current() {
                            return Err(Error::other("durable ILM terminal cleanup fence changed during history purge"));
                        }
                        continue;
                    }
                    Err(err) => return Err(err),
                }
            }
            match delete {
                Ok(()) | Err(Error::ConfigNotFound) | Err(Error::FileNotFound) | Err(Error::PreconditionFailed) => {
                    etag = observed_etag;
                }
                Err(_) if observed_etag != etag => etag = observed_etag,
                Err(err) => return Err(err),
            }
        }
        Err(Error::other("durable ILM terminal cleanup retained too many visible pool generations"))
    })
}

#[cfg(all(test, feature = "test-util"))]
pub(crate) async fn install_test_tier_delete_dispatch_fixture(
    api: Arc<ECStore>,
    bucket: &str,
    bucket_incarnation: uuid::Uuid,
    prefix: &str,
    entries: Vec<(Jentry, Option<TierDeleteJournalState>)>,
    manifest_state: TierDeleteDispatchManifestState,
) -> Result<(String, Vec<Jentry>)> {
    let fleet_proof =
        acquire_tier_delete_journal_fleet_proof().ok_or_else(|| Error::other("test dispatch fixture requires a fleet proof"))?;
    let topology_generation = tier_delete_journal_topology_generation(&fleet_proof);
    let manifest_name = tier_delete_dispatch_manifest_object_name(bucket, bucket_incarnation, prefix);
    let operation_id = uuid::Uuid::new_v4();
    let mut states_by_name = std::collections::BTreeMap::new();
    let raw_entries = entries
        .into_iter()
        .map(|(entry, state)| {
            let name = tier_delete_journal_v6_object_name(&entry, operation_id);
            if states_by_name.insert(name, state).is_some() {
                return Err(Error::other("test dispatch fixture contains a duplicate journal name"));
            }
            Ok(entry)
        })
        .collect::<Result<Vec<_>>>()?;
    let journal_names = states_by_name.keys().cloned().collect::<Vec<_>>();
    let manifest = TierDeleteDispatchManifest {
        version: TIER_DELETE_DISPATCH_MANIFEST_VERSION,
        operation_id,
        bucket: bucket.to_string(),
        bucket_incarnation,
        prefix: prefix.to_string(),
        journal_set_sha256: tier_delete_dispatch_journal_set_digest(&journal_names),
        journal_count: journal_names.len() as u64,
        journal_names,
        topology_generation,
        state: manifest_state,
    };
    let mut bound = bind_dispatch_entries(
        raw_entries,
        manifest.operation_id,
        &manifest_name,
        &manifest.journal_set_sha256,
        &manifest.topology_generation,
    )?;
    save_config_if_none(api.clone(), &manifest_name, encode_tier_delete_dispatch_manifest(&manifest)?).await?;
    for entry in &mut bound {
        let name = tier_delete_journal_object_name(entry);
        let Some(state) = states_by_name
            .remove(&name)
            .ok_or_else(|| Error::other("test dispatch fixture state is missing"))?
        else {
            continue;
        };
        entry.state = state;
        save_config_if_none(api.clone(), &name, encode_tier_delete_journal_entry(entry)?).await?;
    }
    Ok((manifest_name, bound))
}

#[cfg(all(test, feature = "test-util"))]
pub(crate) async fn test_tier_delete_dispatch_manifest_state(
    api: Arc<ECStore>,
    manifest_name: &str,
) -> Result<Option<TierDeleteDispatchManifestState>> {
    Ok(read_tier_delete_dispatch_manifest(api, manifest_name)
        .await?
        .map(|(manifest, _)| manifest.state))
}

#[cfg(all(test, feature = "test-util"))]
pub(crate) async fn test_tier_delete_dispatch_manifest_checkpoint(
    api: Arc<ECStore>,
    manifest_name: &str,
    next_state: TierDeleteDispatchManifestState,
) -> Result<(Vec<u8>, String)> {
    let (mut manifest, etag) = read_tier_delete_dispatch_manifest(api, manifest_name)
        .await?
        .ok_or(Error::ConfigNotFound)?;
    manifest.state = next_state;
    Ok((encode_tier_delete_dispatch_manifest(&manifest)?, etag))
}

fn bind_dispatch_entries(
    entries: Vec<Jentry>,
    operation_id: uuid::Uuid,
    manifest_object: &str,
    journal_set_sha256: &str,
    topology_generation: &str,
) -> Result<Vec<Jentry>> {
    let mut entries = entries;
    entries.sort_by_cached_key(|entry| tier_delete_journal_v6_object_name(entry, operation_id));
    let mut bound = Vec::with_capacity(entries.len());
    let mut last_name: Option<String> = None;
    for mut entry in entries {
        if !entry.can_replace_tier_free_version() {
            return Err(Error::other(
                "tier delete dispatch contains a transitioned source without a stable exact cleanup identity",
            ));
        }
        let name = tier_delete_journal_v6_object_name(&entry, operation_id);
        entry.persisted_version = 0;
        entry.state = TierDeleteJournalState::Prepared;
        entry.dispatch = Some(TierDeleteDispatchBinding {
            operation_id,
            manifest_object: manifest_object.to_string(),
            journal_set_sha256: journal_set_sha256.to_string(),
            topology_generation: topology_generation.to_string(),
        });
        debug_assert_eq!(tier_delete_journal_object_name(&entry), name);
        if last_name.as_ref() == Some(&name) {
            let previous = bound
                .last()
                .ok_or_else(|| Error::other("tier delete dispatch duplicate accounting failed"))?;
            if !same_tier_delete_journal_identity(previous, &entry) {
                return Err(Error::other("tier delete dispatch contains conflicting duplicate journal names"));
            }
            continue;
        }
        last_name = Some(name);
        bound.push(entry);
    }
    Ok(bound)
}

fn tier_delete_dispatch_desired_names(entries: &[Jentry], operation_id: uuid::Uuid) -> Result<Vec<String>> {
    if entries.len() > MAX_TIER_DELETE_DISPATCH_JOURNALS {
        return Err(Error::other("tier delete dispatch contains too many journals"));
    }
    let mut names = Vec::with_capacity(entries.len());
    for entry in entries {
        if !entry.can_replace_tier_free_version() {
            return Err(Error::other(
                "tier delete dispatch contains a transitioned source without a stable exact cleanup identity",
            ));
        }
        names.push(tier_delete_journal_v6_object_name(entry, operation_id));
    }
    names.sort();
    names.dedup();
    Ok(names)
}

fn validate_bound_journal(
    manifest: &TierDeleteDispatchManifest,
    manifest_object: &str,
    name: &str,
    entry: &Jentry,
) -> Result<()> {
    // Callers pass a manifest already validated at its decode/create boundary.
    // Keep this member check O(1); rehashing the whole manifest here would be
    // quadratic across a maximum-sized batch.
    let dispatch_matches = entry.dispatch.as_ref().is_some_and(|binding| {
        binding.operation_id == manifest.operation_id
            && binding.manifest_object == manifest_object
            && binding.journal_set_sha256 == manifest.journal_set_sha256
            && binding.topology_generation == manifest.topology_generation
    });
    if entry.persisted_version != TIER_DELETE_JOURNAL_SOLE_OWNER_VERSION
        || tier_delete_journal_object_name(entry) != name
        || !dispatch_matches
    {
        return Err(Error::other("tier delete journal does not match its dispatch manifest"));
    }
    Ok(())
}

fn load_complete_dispatch_journal_set<'a>(
    api: Arc<ECStore>,
    manifest_object: &'a str,
    manifest: &'a TierDeleteDispatchManifest,
    allowed_states: &'a [TierDeleteJournalState],
    fences_current: &'a (impl Fn() -> bool + Sync),
) -> BoxFuture<'a, Result<Vec<Jentry>>> {
    Box::pin(async move {
        let mut reads = futures::stream::iter((0..manifest.journal_names.len()).map(|index| {
            let api = api.clone();
            let name = manifest.journal_names[index].clone();
            async move {
                let (entry, _) = read_tier_delete_journal_with_etag(api.clone(), &name)
                    .await?
                    .ok_or_else(|| Error::other("tier delete dispatch manifest references a missing journal"))?;
                validate_bound_journal(manifest, manifest_object, &name, &entry)?;
                if !allowed_states.contains(&entry.state) {
                    return Err(Error::other("tier delete dispatch journal has an invalid state"));
                }
                record_tier_delete_journal_progress_fenced(api, &name, &entry, fences_current).await?;
                Ok::<_, Error>((index, entry))
            }
        }))
        .buffer_unordered(TIER_DELETE_DISPATCH_MEMBER_READ_CONCURRENCY);
        let mut entries = vec![None; manifest.journal_names.len()];
        let mut first_error = None;
        while let Some(result) = reads.next().await {
            match result {
                Ok((index, entry)) => entries[index] = Some(entry),
                Err(err) if first_error.is_none() => first_error = Some(err),
                Err(_) => {}
            }
        }
        if let Some(err) = first_error {
            return Err(err);
        }
        entries
            .into_iter()
            .collect::<Option<Vec<_>>>()
            .ok_or_else(|| Error::other("tier delete dispatch journal validation produced an incomplete set"))
    })
}

fn persist_prepared_dispatch_journal<'a>(
    api: Arc<ECStore>,
    manifest_object: &'a str,
    manifest: &'a TierDeleteDispatchManifest,
    entry: &'a Jentry,
    fences_current: &'a (impl Fn() -> bool + Sync),
) -> BoxFuture<'a, Result<()>> {
    Box::pin(async move {
        let name = tier_delete_journal_object_name(entry);
        for _ in 0..4 {
            if let Some((current, _)) = read_tier_delete_journal_with_etag(api.clone(), &name).await? {
                validate_bound_journal(manifest, manifest_object, &name, &current)?;
                if !same_tier_delete_journal_identity(&current, entry) {
                    return Err(Error::other("tier delete journal key is occupied by another cleanup identity"));
                }
                record_tier_delete_journal_progress_fenced(api.clone(), &name, &current, fences_current).await?;
                return match current.state {
                    TierDeleteJournalState::Prepared | TierDeleteJournalState::Dispatched => Ok(()),
                    TierDeleteJournalState::Committed => {
                        Err(Error::other("a completed tier delete journal cannot be rebound to a preparing operation"))
                    }
                };
            }
            match save_config_if_none_fenced(api.clone(), &name, encode_tier_delete_journal_entry(entry)?, fences_current).await {
                Ok(()) | Err(Error::PreconditionFailed) => continue,
                Err(err) => return Err(err),
            }
        }
        Err(Error::other("tier delete journal changed repeatedly during prepare"))
    })
}

fn dispatch_prepared_journal<'a>(
    api: Arc<ECStore>,
    manifest_object: &'a str,
    manifest: &'a TierDeleteDispatchManifest,
    expected: &'a Jentry,
    fences_current: &'a (impl Fn() -> bool + Sync),
) -> BoxFuture<'a, Result<Jentry>> {
    Box::pin(async move {
        let name = tier_delete_journal_object_name(expected);
        for _ in 0..4 {
            let (mut current, etag) = read_tier_delete_journal_with_etag(api.clone(), &name)
                .await?
                .ok_or_else(|| Error::other("prepared tier delete journal disappeared before dispatch"))?;
            validate_bound_journal(manifest, manifest_object, &name, &current)?;
            if !same_tier_delete_journal_identity(&current, expected) {
                return Err(Error::other("prepared tier delete journal changed identity before dispatch"));
            }
            match current.state {
                TierDeleteJournalState::Dispatched => {
                    record_tier_delete_journal_progress_fenced(api.clone(), &name, &current, fences_current).await?;
                    return Ok(current);
                }
                TierDeleteJournalState::Committed => {
                    record_tier_delete_journal_progress_fenced(api.clone(), &name, &current, fences_current).await?;
                    return Err(Error::other("prepared tier delete journal was committed before dispatch authorization"));
                }
                TierDeleteJournalState::Prepared => {}
            }
            current.state = TierDeleteJournalState::Dispatched;
            match save_config_if_match_fenced(
                api.clone(),
                &name,
                encode_tier_delete_journal_entry(&current)?,
                &etag,
                fences_current,
            )
            .await
            {
                Ok(()) | Err(Error::PreconditionFailed) => continue,
                Err(err) => return Err(err),
            }
        }
        Err(Error::other("tier delete journal changed repeatedly during dispatch"))
    })
}

fn ensure_tier_delete_dispatch_member_scan_fence(fences_current: &impl Fn() -> bool) -> Result<()> {
    if fences_current() {
        Ok(())
    } else {
        Err(Error::other("tier delete dispatch member scan fence changed"))
    }
}

fn validate_staged_dispatch_journal_set<'a>(
    api: Arc<ECStore>,
    manifest_object: &'a str,
    manifest: &'a TierDeleteDispatchManifest,
    fences_current: &'a (impl Fn() -> bool + Sync),
) -> BoxFuture<'a, Result<()>> {
    Box::pin(async move {
        ensure_tier_delete_dispatch_member_scan_fence(fences_current)?;
        let stopped = Arc::new(AtomicBool::new(false));
        let make_read = |name: String| {
            let api = api.clone();
            let stopped = stopped.clone();
            async move {
                if stopped.load(Ordering::Acquire) {
                    return Ok::<_, Error>(());
                }
                let result = async {
                    ensure_tier_delete_dispatch_member_scan_fence(fences_current)?;
                    #[cfg(all(test, feature = "test-util"))]
                    let _test_permit =
                        tier_delete_dispatch_member_read_test_hook(TierDeleteDispatchMemberReadTestStage::Validation).await;
                    ensure_tier_delete_dispatch_member_scan_fence(fences_current)?;
                    let observed = read_tier_delete_journal_with_etag(api, &name).await?;
                    ensure_tier_delete_dispatch_member_scan_fence(fences_current)?;
                    let Some((entry, _)) = observed else {
                        return Ok(());
                    };
                    validate_bound_journal(manifest, manifest_object, &name, &entry)?;
                    if !matches!(entry.state, TierDeleteJournalState::Prepared | TierDeleteJournalState::Dispatched) {
                        return Err(Error::other("an uncommitted tier delete dispatch contains a committed journal"));
                    }
                    Ok(())
                }
                .await;
                if result.is_err() {
                    stopped.store(true, Ordering::Release);
                }
                result
            }
        };
        let mut next = 0;
        let mut reads = futures::stream::FuturesUnordered::new();
        while next < manifest.journal_names.len() && reads.len() < TIER_DELETE_DISPATCH_MEMBER_READ_CONCURRENCY {
            reads.push(make_read(manifest.journal_names[next].clone()));
            next += 1;
        }
        let mut first_error = None;
        while let Some(result) = reads.next().await {
            if let Err(err) = result
                && first_error.is_none()
            {
                first_error = Some(err);
            }
            if first_error.is_none() && !stopped.load(Ordering::Acquire) {
                if let Err(err) = ensure_tier_delete_dispatch_member_scan_fence(fences_current) {
                    stopped.store(true, Ordering::Release);
                    first_error = Some(err);
                } else if next < manifest.journal_names.len() {
                    reads.push(make_read(manifest.journal_names[next].clone()));
                    next += 1;
                }
            }
        }
        match first_error {
            Some(err) => Err(err),
            None => Ok(()),
        }
    })
}

fn delete_staged_dispatch_journal_set<'a, F>(
    api: Arc<ECStore>,
    manifest_object: &'a str,
    manifest: &'a TierDeleteDispatchManifest,
    fences_current: &'a F,
) -> BoxFuture<'a, Result<()>>
where
    F: Fn() -> bool + Sync + 'a,
{
    Box::pin(async move {
        // Validate the complete immutable set before deleting its first member so
        // a corrupt binding or impossible Committed state quarantines the whole
        // operation rather than producing a partial rollback.
        validate_staged_dispatch_journal_set(api.clone(), manifest_object, manifest, fences_current).await?;

        // The validation barrier above must drain before this stream is created.
        // Once deletion starts, stop admitting useful work after the first error
        // but drain the at-most-bounded in-flight set so no detached mutation
        // escapes the manifest operation/fleet fences.
        let delete_stopped = Arc::new(AtomicBool::new(false));
        let mut deletes = futures::stream::iter(manifest.journal_names.iter().cloned().map(|name| {
            let api = api.clone();
            let delete_stopped = delete_stopped.clone();
            async move {
                if delete_stopped.load(Ordering::Acquire) {
                    return Ok(());
                }
                let result = async {
                    #[cfg(all(test, feature = "test-util"))]
                    let _test_permit =
                        tier_delete_dispatch_rollback_test_hook(TierDeleteDispatchRollbackTestStage::Delete, &name).await?;
                    if !fences_current() {
                        return Err(Error::other("tier delete dispatch rollback fence changed"));
                    }
                    let Some((entry, etag)) = read_tier_delete_journal_with_etag(api.clone(), &name).await? else {
                        return Ok(());
                    };
                    validate_bound_journal(manifest, manifest_object, &name, &entry)?;
                    if !matches!(entry.state, TierDeleteJournalState::Prepared | TierDeleteJournalState::Dispatched) {
                        return Err(Error::other("an uncommitted tier delete dispatch contains a committed journal"));
                    }
                    if !fences_current() {
                        return Err(Error::other("tier delete dispatch rollback fence changed"));
                    }
                    let data = encode_tier_delete_journal_entry(&entry)?;
                    match delete_durable_config_if_match(api, &name, &data, &etag, fences_current).await {
                        Ok(()) | Err(Error::ConfigNotFound) => Ok(()),
                        Err(Error::PreconditionFailed) => {
                            Err(Error::other("tier delete dispatch journal changed during rollback"))
                        }
                        Err(err) => Err(err),
                    }
                }
                .await;
                if result.is_err() {
                    delete_stopped.store(true, Ordering::Release);
                }
                result
            }
        }))
        .buffer_unordered(TIER_DELETE_DISPATCH_MEMBER_DELETE_CONCURRENCY);
        let mut first_error = None;
        while let Some(result) = deletes.next().await {
            if let Err(err) = result
                && first_error.is_none()
            {
                first_error = Some(err);
            }
        }
        drop(deletes);
        if let Some(err) = first_error {
            return Err(err);
        }

        let confirmation_stopped = Arc::new(AtomicBool::new(false));
        let mut confirmations = futures::stream::iter(manifest.journal_names.iter().cloned().map(|name| {
            let api = api.clone();
            let confirmation_stopped = confirmation_stopped.clone();
            async move {
                if confirmation_stopped.load(Ordering::Acquire) {
                    return Ok(());
                }
                let result = async {
                    #[cfg(all(test, feature = "test-util"))]
                    let _test_permit =
                        tier_delete_dispatch_rollback_test_hook(TierDeleteDispatchRollbackTestStage::Confirmation, &name).await?;
                    if !fences_current() {
                        return Err(Error::other("tier delete dispatch rollback fence changed"));
                    }
                    if let Some((entry, _)) = read_tier_delete_journal_with_etag(api.clone(), &name).await? {
                        let data = encode_tier_delete_journal_entry(&entry)?;
                        if !api.durable_ilm_terminal_receipt_covers_active_source(&name, &data).await? {
                            return Err(Error::other("tier delete dispatch rollback retained a journal"));
                        }
                    }
                    Ok(())
                }
                .await;
                if result.is_err() {
                    confirmation_stopped.store(true, Ordering::Release);
                }
                result
            }
        }))
        .buffer_unordered(TIER_DELETE_DISPATCH_MEMBER_READ_CONCURRENCY);
        let mut first_error = None;
        while let Some(result) = confirmations.next().await {
            if let Err(err) = result
                && first_error.is_none()
            {
                first_error = Some(err);
            }
        }
        drop(confirmations);
        match first_error {
            Some(err) => Err(err),
            None => Ok(()),
        }
    })
}

fn seal_and_rollback_preparing_dispatch<'a>(
    api: Arc<ECStore>,
    manifest_name: &'a str,
    expected: &'a TierDeleteDispatchManifest,
    fleet_proof: &'a TierDeleteJournalFleetProofToken,
    bucket_fence: &'a crate::object_api::NamespaceLockFence,
    operation_guard: &'a rustfs_lock::NamespaceLockGuard,
) -> BoxFuture<'a, Result<()>> {
    Box::pin(async move {
        let fences_current =
            || dispatch_write_fences_current(bucket_fence, operation_guard, fleet_proof, &expected.topology_generation);
        if !fences_current() {
            return Err(Error::other("tier delete dispatch rollback fence changed"));
        }
        let Some((mut current, etag)) = read_tier_delete_dispatch_manifest(api.clone(), manifest_name).await? else {
            return Ok(());
        };
        if current.operation_id != expected.operation_id
            || current.journal_set_sha256 != expected.journal_set_sha256
            || current.state != TierDeleteDispatchManifestState::Preparing
        {
            return Err(Error::other(
                "tier delete dispatch cannot be rolled back after authorization or identity change",
            ));
        }
        current.state = TierDeleteDispatchManifestState::Aborting;
        if !fences_current() {
            return Err(Error::other("tier delete dispatch rollback fence changed"));
        }
        save_config_if_match_fenced(
            api.clone(),
            manifest_name,
            encode_tier_delete_dispatch_manifest(&current)?,
            &etag,
            &fences_current,
        )
        .await?;
        let (mut sealed, sealed_etag) = read_tier_delete_dispatch_manifest(api.clone(), manifest_name)
            .await?
            .ok_or_else(|| Error::other("sealed tier delete dispatch manifest disappeared"))?;
        if sealed.operation_id != expected.operation_id || sealed.state != TierDeleteDispatchManifestState::Aborting {
            return Err(Error::other("tier delete dispatch rollback seal changed"));
        }
        delete_staged_dispatch_journal_set(api.clone(), manifest_name, &sealed, &fences_current).await?;
        sealed.state = TierDeleteDispatchManifestState::Aborted;
        if !fences_current() {
            return Err(Error::other("tier delete dispatch rollback fence changed"));
        }
        save_config_if_match_fenced(
            api,
            manifest_name,
            encode_tier_delete_dispatch_manifest(&sealed)?,
            &sealed_etag,
            &fences_current,
        )
        .await
    })
}

fn authorized_dispatch_permit<'a>(
    api: Arc<ECStore>,
    manifest_name: &'a str,
    fleet_proof: TierDeleteJournalFleetProofToken,
    bucket_fence: &'a crate::object_api::NamespaceLockFence,
    operation_guard: &'a rustfs_lock::NamespaceLockGuard,
) -> BoxFuture<'a, Result<PreparedTierDeleteDispatch>> {
    Box::pin(async move {
        authorized_dispatch_permit_with_parent(api, manifest_name, fleet_proof, bucket_fence, operation_guard, None, None).await
    })
}

fn authorized_dispatch_permit_with_parent<'a>(
    api: Arc<ECStore>,
    manifest_name: &'a str,
    fleet_proof: TierDeleteJournalFleetProofToken,
    bucket_fence: &'a crate::object_api::NamespaceLockFence,
    operation_guard: &'a rustfs_lock::NamespaceLockGuard,
    parent_operation_guard: Option<&'a rustfs_lock::NamespaceLockGuard>,
    parent_advance: Option<TierDeleteDispatchParentAdvance>,
) -> BoxFuture<'a, Result<PreparedTierDeleteDispatch>> {
    Box::pin(async move {
        let is_chunked = parent_advance.is_some();
        let (manifest, authorized_etag) = read_tier_delete_dispatch_manifest(api.clone(), manifest_name)
            .await?
            .ok_or_else(|| Error::other("authorized tier delete dispatch manifest disappeared"))?;
        if manifest.state != TierDeleteDispatchManifestState::DispatchAuthorized
            || !tier_delete_journal_fleet_proof_matches(&fleet_proof)
            || tier_delete_journal_topology_generation(&fleet_proof) != manifest.topology_generation
        {
            return Err(Error::other("tier delete dispatch authorization is stale or unconfirmed"));
        }
        let entries = {
            let fences_current = || {
                dispatch_write_fences_current(bucket_fence, operation_guard, &fleet_proof, &manifest.topology_generation)
                    && parent_operation_guard.is_none_or(|guard| !guard.is_lock_lost())
            };
            record_tier_delete_dispatch_manifest_progress_fenced(api.clone(), manifest_name, &manifest, &fences_current).await?;
            load_complete_dispatch_journal_set(
                api,
                manifest_name,
                &manifest,
                &[TierDeleteJournalState::Dispatched, TierDeleteJournalState::Committed],
                &fences_current,
            )
            .await?
        };
        Ok(PreparedTierDeleteDispatch {
            permit: Some(DispatchedJournalPermit {
                manifest_object: manifest_name.to_string(),
                manifest,
                authorized_etag,
                entries,
                fleet_proof,
                parent_advance,
            }),
            predecessor_replay_required: is_chunked,
        })
    })
}

fn tier_delete_dispatch_child_matches_parent(
    parent: &TierDeleteDispatchParent,
    binding: &TierDeleteDispatchChunkBinding,
    child: &TierDeleteDispatchManifest,
) -> bool {
    // Every caller supplies a child decoded against `binding.manifest_object`,
    // which already verifies the path, sorted member set, and full digest.
    // Keep the parent comparison O(1) for a maximum-sized child.
    child.operation_id == binding.operation_id
        && child.bucket == parent.bucket
        && child.bucket_incarnation == parent.bucket_incarnation
        && child.prefix == parent.prefix
        && child.topology_generation == parent.topology_generation
        && child.journal_set_sha256 == binding.journal_set_sha256
        && child.journal_count == binding.journal_count
}

fn tier_delete_dispatch_parent_fences_current(
    bucket_fence: &crate::object_api::NamespaceLockFence,
    operation_guard: &rustfs_lock::NamespaceLockGuard,
    fleet_proof: &TierDeleteJournalFleetProofToken,
    parent: &TierDeleteDispatchParent,
) -> bool {
    dispatch_write_fences_current(bucket_fence, operation_guard, fleet_proof, &parent.topology_generation)
}

fn cas_tier_delete_dispatch_parent<'a>(
    api: Arc<ECStore>,
    object_name: &'a str,
    expected: &'a TierDeleteDispatchParent,
    expected_etag: &'a str,
    next: &'a TierDeleteDispatchParent,
    fences_current: &'a (impl Fn() -> bool + Sync),
) -> BoxFuture<'a, Result<(TierDeleteDispatchParent, String)>> {
    Box::pin(async move {
        expected.validate(object_name)?;
        next.validate(object_name)?;
        if expected.operation_id != next.operation_id || !fences_current() {
            return Err(Error::other("tier delete dispatch parent fence changed before progress"));
        }
        let write = save_config_if_match_fenced(
            api.clone(),
            object_name,
            encode_tier_delete_dispatch_parent(next)?,
            expected_etag,
            fences_current,
        )
        .await;
        if write.as_ref().is_err_and(is_decommission_checkpoint_targets_incomplete) {
            return Err(write.expect_err("decommission checkpoint result should remain an error"));
        }
        let observed = read_tier_delete_dispatch_record(api, object_name).await?;
        if !fences_current() {
            return Err(Error::other("tier delete dispatch parent fence changed during progress"));
        }
        match observed {
            Some((TierDeleteDispatchRecord::Parent(observed), etag)) if observed == *next => Ok((observed, etag)),
            _ => match write {
                Ok(()) | Err(Error::PreconditionFailed) => {
                    Err(Error::other("tier delete dispatch parent changed during progress"))
                }
                Err(err) => Err(err),
            },
        }
    })
}

fn tier_delete_dispatch_chunk_journal_namespace_empty(
    api: Arc<ECStore>,
    operation_id: uuid::Uuid,
) -> BoxFuture<'static, Result<bool>> {
    Box::pin(async move {
        let prefix = format!("{TIER_DELETE_JOURNAL_V6_PREFIX}{}/", operation_id.simple());
        let list = api
            .list_objects_v2(RUSTFS_META_BUCKET, &prefix, None, None, 1, false, None, false)
            .await?;
        Ok(list.objects.is_empty())
    })
}

pub(crate) fn inspect_tier_delete_chunk_parent<'a>(
    api: Arc<ECStore>,
    bucket: &'a str,
    bucket_incarnation: uuid::Uuid,
    prefix: &'a str,
    bucket_fence: &'a crate::object_api::NamespaceLockFence,
) -> BoxFuture<'a, Result<TierDeleteChunkParentInspection>> {
    Box::pin(async move {
        let parent_name = tier_delete_dispatch_manifest_object_name(bucket, bucket_incarnation, prefix);
        let Some((record, _)) = read_tier_delete_dispatch_record(api.clone(), &parent_name).await? else {
            return Ok(TierDeleteChunkParentInspection::NoParent);
        };
        let TierDeleteDispatchRecord::Parent(observed_parent) = record else {
            return Ok(TierDeleteChunkParentInspection::LegacyManifest);
        };
        let fleet_proof = acquire_tier_delete_journal_fleet_proof()
            .ok_or_else(|| Error::other("tier delete chunk parent fleet capability is unavailable"))?;
        if observed_parent.bucket != bucket
            || observed_parent.bucket_incarnation != bucket_incarnation
            || observed_parent.prefix != prefix
            || tier_delete_journal_topology_generation(&fleet_proof) != observed_parent.topology_generation
        {
            return Err(Error::other("an incompatible tier delete chunk parent already owns this prefix"));
        }
        // Lock order: caller-held bucket lifecycle WRITE -> parent operation ->
        // child operation (only while reconstructing an Authorized child permit).
        let parent_lock = api
            .new_ns_lock(RUSTFS_META_BUCKET, &tier_delete_dispatch_operation_lock_name(&parent_name))
            .await?;
        let parent_guard = parent_lock
            .get_write_lock(crate::set_disk::get_lock_acquire_timeout())
            .await?;
        let (parent, parent_etag) = match read_tier_delete_dispatch_record(api.clone(), &parent_name).await? {
            Some((TierDeleteDispatchRecord::Parent(parent), etag)) => (parent, etag),
            Some((TierDeleteDispatchRecord::Manifest(_), _)) => {
                return Err(Error::other("tier delete chunk parent was replaced by a legacy manifest"));
            }
            None => return Ok(TierDeleteChunkParentInspection::RetryRequired),
        };
        if parent != observed_parent
            || !tier_delete_dispatch_parent_fences_current(bucket_fence, &parent_guard, &fleet_proof, &parent)
        {
            return Err(Error::other("tier delete chunk parent changed during inspection"));
        }
        {
            let fences_current =
                || tier_delete_dispatch_parent_fences_current(bucket_fence, &parent_guard, &fleet_proof, &parent);
            record_tier_delete_dispatch_parent_progress_fenced(api.clone(), &parent_name, &parent, &fences_current).await?;
        }
        if parent.state == TierDeleteDispatchParentState::Completed {
            return Ok(TierDeleteChunkParentInspection::RetryRequired);
        }
        let Some(binding) = parent.active_chunk.clone() else {
            return Ok(TierDeleteChunkParentInspection::Ready(parent.topology_generation.clone()));
        };
        let fences_current = || tier_delete_dispatch_parent_fences_current(bucket_fence, &parent_guard, &fleet_proof, &parent);
        let child = read_tier_delete_dispatch_manifest(api.clone(), &binding.manifest_object).await?;
        let Some((child, _)) = child else {
            if !tier_delete_dispatch_chunk_journal_namespace_empty(api.clone(), binding.operation_id).await? {
                return Err(Error::other("tier delete chunk parent references a missing child with retained journals"));
            }
            let mut next = parent.clone();
            next.revision = next
                .revision
                .checked_add(1)
                .ok_or_else(|| Error::other("tier delete chunk parent revision overflow"))?;
            next.active_chunk = None;
            cas_tier_delete_dispatch_parent(api, &parent_name, &parent, &parent_etag, &next, &fences_current).await?;
            return Ok(TierDeleteChunkParentInspection::RetryRequired);
        };
        if !tier_delete_dispatch_child_matches_parent(&parent, &binding, &child) {
            return Err(Error::other("tier delete chunk parent child binding changed"));
        }
        match child.state {
            TierDeleteDispatchManifestState::DispatchAuthorized => {
                let child_lock = api
                    .new_ns_lock(RUSTFS_META_BUCKET, &tier_delete_dispatch_operation_lock_name(&binding.manifest_object))
                    .await?;
                let child_guard = child_lock.get_write_lock(crate::set_disk::get_lock_acquire_timeout()).await?;
                let advance = TierDeleteDispatchParentAdvance {
                    parent_manifest_object: parent_name,
                    parent_operation_id: parent.operation_id,
                    chunk: binding,
                };
                let child_manifest_object = advance.chunk.manifest_object.clone();
                let prepared = authorized_dispatch_permit_with_parent(
                    api,
                    &child_manifest_object,
                    fleet_proof,
                    bucket_fence,
                    &child_guard,
                    Some(&parent_guard),
                    Some(advance),
                )
                .await?;
                Ok(TierDeleteChunkParentInspection::Resume(Box::new(prepared)))
            }
            TierDeleteDispatchManifestState::Completed => {
                let mut next = parent.clone();
                next.revision = next
                    .revision
                    .checked_add(1)
                    .ok_or_else(|| Error::other("tier delete chunk parent revision overflow"))?;
                next.next_chunk_sequence = next
                    .next_chunk_sequence
                    .checked_add(1)
                    .ok_or_else(|| Error::other("tier delete chunk parent sequence overflow"))?;
                next.completed_journal_count = next
                    .completed_journal_count
                    .checked_add(binding.journal_count)
                    .ok_or_else(|| Error::other("tier delete chunk parent journal count overflow"))?;
                next.active_chunk = None;
                cas_tier_delete_dispatch_parent(api, &parent_name, &parent, &parent_etag, &next, &fences_current).await?;
                Ok(TierDeleteChunkParentInspection::RetryRequired)
            }
            TierDeleteDispatchManifestState::Preparing
            | TierDeleteDispatchManifestState::Aborting
            | TierDeleteDispatchManifestState::Aborted => Ok(TierDeleteChunkParentInspection::RetryRequired),
        }
    })
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn prepare_tier_delete_chunk_dispatch<'a>(
    api: Arc<ECStore>,
    bucket: &'a str,
    bucket_incarnation: uuid::Uuid,
    prefix: &'a str,
    entries: Vec<Jentry>,
    create_parent_if_missing: bool,
    fleet_proof: TierDeleteJournalFleetProofToken,
    bucket_fence: &'a crate::object_api::NamespaceLockFence,
) -> BoxFuture<'a, Result<PreparedTierDeleteDispatch>> {
    Box::pin(async move {
        if entries.is_empty()
            || entries.len() > tier_delete_dispatch_batch_limit()
            || bucket_incarnation.is_nil()
            || bucket_fence.is_lock_lost()
            || !tier_delete_journal_fleet_proof_matches(&fleet_proof)
        {
            return Err(Error::other("tier delete chunk dispatch input is invalid or stale"));
        }
        let topology_generation = tier_delete_journal_topology_generation(&fleet_proof);
        let parent_name = tier_delete_dispatch_manifest_object_name(bucket, bucket_incarnation, prefix);
        // Lock order: caller-held bucket lifecycle WRITE -> parent operation ->
        // newly created child operation. Completion releases the child lock before
        // reacquiring the parent lock, so no child -> parent nesting exists.
        let parent_lock = api
            .new_ns_lock(RUSTFS_META_BUCKET, &tier_delete_dispatch_operation_lock_name(&parent_name))
            .await?;
        let parent_guard = parent_lock
            .get_write_lock(crate::set_disk::get_lock_acquire_timeout())
            .await?;
        let (parent, parent_etag) = loop {
            let observed = read_tier_delete_dispatch_record(api.clone(), &parent_name).await?;
            match observed {
                Some((TierDeleteDispatchRecord::Parent(parent), etag)) => break (parent, etag),
                Some((TierDeleteDispatchRecord::Manifest(_), _)) => {
                    return Err(Error::other("a legacy tier delete dispatch already owns this prefix"));
                }
                None if !create_parent_if_missing => {
                    return Err(Error::other("tier delete chunk parent disappeared before batch creation"));
                }
                None => {
                    let parent = TierDeleteDispatchParent {
                        version: TIER_DELETE_DISPATCH_PARENT_VERSION,
                        record_type: TIER_DELETE_DISPATCH_PARENT_RECORD_TYPE.to_string(),
                        operation_id: uuid::Uuid::new_v4(),
                        bucket: bucket.to_string(),
                        bucket_incarnation,
                        prefix: prefix.to_string(),
                        topology_generation: topology_generation.clone(),
                        revision: 0,
                        next_chunk_sequence: 0,
                        completed_journal_count: 0,
                        active_chunk: None,
                        state: TierDeleteDispatchParentState::Active,
                    };
                    parent.validate(&parent_name)?;
                    let fences_current =
                        || tier_delete_dispatch_parent_fences_current(bucket_fence, &parent_guard, &fleet_proof, &parent);
                    match save_config_if_none_fenced(
                        api.clone(),
                        &parent_name,
                        encode_tier_delete_dispatch_parent(&parent)?,
                        &fences_current,
                    )
                    .await
                    {
                        Ok(()) | Err(Error::PreconditionFailed) => continue,
                        Err(err) => return Err(err),
                    }
                }
            }
        };
        if parent.bucket != bucket
            || parent.bucket_incarnation != bucket_incarnation
            || parent.prefix != prefix
            || parent.topology_generation != topology_generation
            || parent.state != TierDeleteDispatchParentState::Active
            || parent.active_chunk.is_some()
        {
            return Err(Error::other("tier delete chunk parent is not ready for a successor batch"));
        }
        #[cfg(all(test, feature = "test-util"))]
        tier_delete_chunk_test_pause(TierDeleteChunkTestStage::ParentPersisted).await;
        let child_operation_id = uuid::Uuid::new_v4();
        let journal_names = tier_delete_dispatch_desired_names(&entries, child_operation_id)?;
        let journal_set_sha256 = tier_delete_dispatch_journal_set_digest(&journal_names);
        let child_name = tier_delete_dispatch_chunk_manifest_object_name(bucket, bucket_incarnation, prefix, child_operation_id);
        let child = TierDeleteDispatchManifest {
            version: TIER_DELETE_DISPATCH_MANIFEST_VERSION,
            operation_id: child_operation_id,
            bucket: bucket.to_string(),
            bucket_incarnation,
            prefix: prefix.to_string(),
            journal_count: journal_names
                .len()
                .try_into()
                .map_err(|_| Error::other("tier delete chunk journal count is not representable"))?,
            journal_names,
            journal_set_sha256: journal_set_sha256.clone(),
            topology_generation,
            state: TierDeleteDispatchManifestState::Preparing,
        };
        let child_lock = api
            .new_ns_lock(RUSTFS_META_BUCKET, &tier_delete_dispatch_operation_lock_name(&child_name))
            .await?;
        let child_guard = child_lock.get_write_lock(crate::set_disk::get_lock_acquire_timeout()).await?;
        let (child_etag, binding) = {
            let write_fences_current = || {
                tier_delete_dispatch_parent_fences_current(bucket_fence, &parent_guard, &fleet_proof, &parent)
                    && !child_guard.is_lock_lost()
            };
            match save_config_if_none_fenced(
                api.clone(),
                &child_name,
                encode_tier_delete_dispatch_manifest(&child)?,
                &write_fences_current,
            )
            .await
            {
                Ok(()) | Err(Error::PreconditionFailed) => {}
                Err(err) => return Err(err),
            }
            let (observed_child, child_etag) = read_tier_delete_dispatch_manifest(api.clone(), &child_name)
                .await?
                .ok_or_else(|| Error::other("tier delete chunk manifest disappeared after creation"))?;
            if observed_child != child || !write_fences_current() {
                return Err(Error::other("tier delete chunk manifest changed during creation"));
            }
            #[cfg(all(test, feature = "test-util"))]
            tier_delete_chunk_test_pause(TierDeleteChunkTestStage::ChildManifestPersisted).await;
            let binding = TierDeleteDispatchChunkBinding {
                sequence: parent.next_chunk_sequence,
                operation_id: child_operation_id,
                manifest_object: child_name.clone(),
                journal_set_sha256,
                journal_count: child.journal_count,
            };
            let mut bound_parent = parent.clone();
            bound_parent.revision = bound_parent
                .revision
                .checked_add(1)
                .ok_or_else(|| Error::other("tier delete chunk parent revision overflow"))?;
            bound_parent.active_chunk = Some(binding.clone());
            if let Err(err) = cas_tier_delete_dispatch_parent(
                api.clone(),
                &parent_name,
                &parent,
                &parent_etag,
                &bound_parent,
                &write_fences_current,
            )
            .await
            {
                let _ = seal_and_rollback_preparing_dispatch(api, &child_name, &child, &fleet_proof, bucket_fence, &child_guard)
                    .await;
                return Err(err);
            }
            (child_etag, binding)
        };
        #[cfg(all(test, feature = "test-util"))]
        tier_delete_chunk_test_pause(TierDeleteChunkTestStage::ParentBound).await;
        let parent_advance = TierDeleteDispatchParentAdvance {
            parent_manifest_object: parent_name,
            parent_operation_id: parent.operation_id,
            chunk: binding,
        };
        let prepared = finish_preparing_tier_delete_dispatch(
            api,
            &child_name,
            child,
            child_etag,
            entries,
            fleet_proof,
            bucket_fence,
            &child_guard,
            Some(&parent_guard),
            Some(parent_advance),
        )
        .await?;
        #[cfg(all(test, feature = "test-util"))]
        tier_delete_chunk_test_pause(TierDeleteChunkTestStage::DispatchAuthorized).await;
        Ok(prepared)
    })
}

pub(crate) fn complete_tier_delete_chunk_parent<'a>(
    api: Arc<ECStore>,
    bucket: &'a str,
    bucket_incarnation: uuid::Uuid,
    prefix: &'a str,
    bucket_fence: &'a crate::object_api::NamespaceLockFence,
    fleet_proof: &'a TierDeleteJournalFleetProofToken,
) -> BoxFuture<'a, Result<bool>> {
    Box::pin(async move {
        let parent_name = tier_delete_dispatch_manifest_object_name(bucket, bucket_incarnation, prefix);
        let Some((record, _)) = read_tier_delete_dispatch_record(api.clone(), &parent_name).await? else {
            return Ok(false);
        };
        if matches!(record, TierDeleteDispatchRecord::Manifest(_)) {
            return Ok(false);
        }
        let parent_lock = api
            .new_ns_lock(RUSTFS_META_BUCKET, &tier_delete_dispatch_operation_lock_name(&parent_name))
            .await?;
        let parent_guard = parent_lock
            .get_write_lock(crate::set_disk::get_lock_acquire_timeout())
            .await?;
        let (parent, etag) = match read_tier_delete_dispatch_record(api.clone(), &parent_name).await? {
            Some((TierDeleteDispatchRecord::Parent(parent), etag)) => (parent, etag),
            _ => return Err(Error::other("tier delete chunk parent changed before final completion")),
        };
        if parent.bucket != bucket
            || parent.bucket_incarnation != bucket_incarnation
            || parent.prefix != prefix
            || parent.active_chunk.is_some()
            || tier_delete_journal_topology_generation(fleet_proof) != parent.topology_generation
        {
            return Err(Error::other("tier delete chunk parent is not ready for final completion"));
        }
        if !tier_delete_dispatch_parent_fences_current(bucket_fence, &parent_guard, fleet_proof, &parent) {
            return Err(Error::other("tier delete chunk parent completion fence changed"));
        }
        if parent.state == TierDeleteDispatchParentState::Completed {
            return Ok(true);
        }
        let fences_current = || tier_delete_dispatch_parent_fences_current(bucket_fence, &parent_guard, fleet_proof, &parent);
        record_tier_delete_dispatch_parent_progress_fenced(api.clone(), &parent_name, &parent, &fences_current).await?;
        let mut completed = parent.clone();
        completed.revision = completed
            .revision
            .checked_add(1)
            .ok_or_else(|| Error::other("tier delete chunk parent revision overflow"))?;
        completed.state = TierDeleteDispatchParentState::Completed;
        cas_tier_delete_dispatch_parent(api, &parent_name, &parent, &etag, &completed, &fences_current).await?;
        #[cfg(all(test, feature = "test-util"))]
        tier_delete_chunk_test_pause(TierDeleteChunkTestStage::ParentCompleted).await;
        Ok(true)
    })
}

pub(crate) fn prepare_tier_delete_dispatch<'a>(
    api: Arc<ECStore>,
    bucket: &'a str,
    bucket_incarnation: uuid::Uuid,
    prefix: &'a str,
    entries: Vec<Jentry>,
    fleet_proof: TierDeleteJournalFleetProofToken,
    bucket_fence: &'a crate::object_api::NamespaceLockFence,
) -> BoxFuture<'a, Result<PreparedTierDeleteDispatch>> {
    Box::pin(async move {
        prepare_tier_delete_dispatch_inner(api, bucket, bucket_incarnation, prefix, entries, fleet_proof, bucket_fence, true)
            .boxed()
            .await
    })
}

pub(crate) fn resume_tier_delete_dispatch<'a>(
    api: Arc<ECStore>,
    bucket: &'a str,
    bucket_incarnation: uuid::Uuid,
    prefix: &'a str,
    entries: Vec<Jentry>,
    fleet_proof: TierDeleteJournalFleetProofToken,
    bucket_fence: &'a crate::object_api::NamespaceLockFence,
) -> BoxFuture<'a, Result<PreparedTierDeleteDispatch>> {
    Box::pin(async move {
        prepare_tier_delete_dispatch_inner(api, bucket, bucket_incarnation, prefix, entries, fleet_proof, bucket_fence, false)
            .boxed()
            .await
    })
}

#[allow(clippy::too_many_arguments)]
fn prepare_tier_delete_dispatch_inner<'a>(
    api: Arc<ECStore>,
    bucket: &'a str,
    bucket_incarnation: uuid::Uuid,
    prefix: &'a str,
    entries: Vec<Jentry>,
    fleet_proof: TierDeleteJournalFleetProofToken,
    bucket_fence: &'a crate::object_api::NamespaceLockFence,
    create_if_missing: bool,
) -> BoxFuture<'a, Result<PreparedTierDeleteDispatch>> {
    Box::pin(async move {
        if bucket_incarnation.is_nil() || bucket_fence.is_lock_lost() || !tier_delete_journal_fleet_proof_matches(&fleet_proof) {
            return Err(Error::other("tier delete journal v6 fleet capability is unavailable"));
        }
        let topology_generation = tier_delete_journal_topology_generation(&fleet_proof);
        let manifest_name = tier_delete_dispatch_manifest_object_name(bucket, bucket_incarnation, prefix);
        let operation_lock = api
            .new_ns_lock(RUSTFS_META_BUCKET, &tier_delete_dispatch_operation_lock_name(&manifest_name))
            .await?;
        let operation_guard = operation_lock
            .get_write_lock(crate::set_disk::get_lock_acquire_timeout())
            .await?;
        ensure_dispatch_lock_current(bucket_fence, &operation_guard)?;

        let (manifest, manifest_etag) = loop {
            ensure_dispatch_lock_current(bucket_fence, &operation_guard)?;
            match read_tier_delete_dispatch_manifest(api.clone(), &manifest_name).await? {
                Some((existing, etag)) => {
                    if existing.bucket != bucket
                        || existing.bucket_incarnation != bucket_incarnation
                        || existing.prefix != prefix
                        || existing.topology_generation != topology_generation
                    {
                        return Err(Error::other("an incompatible tier delete dispatch operation already owns this prefix"));
                    }
                    {
                        let fences_current = || {
                            dispatch_write_fences_current(
                                bucket_fence,
                                &operation_guard,
                                &fleet_proof,
                                &existing.topology_generation,
                            )
                        };
                        record_tier_delete_dispatch_manifest_progress_fenced(
                            api.clone(),
                            &manifest_name,
                            &existing,
                            &fences_current,
                        )
                        .await?;
                    }
                    let desired_names = tier_delete_dispatch_desired_names(&entries, existing.operation_id)?;
                    let desired_digest = tier_delete_dispatch_journal_set_digest(&desired_names);
                    match existing.state {
                        TierDeleteDispatchManifestState::Preparing => {
                            if existing.journal_names != desired_names || existing.journal_set_sha256 != desired_digest {
                                return Err(Error::other(
                                    "preparing tier delete dispatch no longer matches the complete source set",
                                ));
                            }
                            break (existing, etag);
                        }
                        TierDeleteDispatchManifestState::DispatchAuthorized => {
                            let predecessor_replay_required = desired_names
                                .iter()
                                .any(|name| existing.journal_names.binary_search(name).is_err());
                            ensure_dispatch_lock_current(bucket_fence, &operation_guard)?;
                            let mut prepared =
                                authorized_dispatch_permit(api, &manifest_name, fleet_proof, bucket_fence, &operation_guard)
                                    .await?;
                            prepared.predecessor_replay_required = predecessor_replay_required;
                            return Ok(prepared);
                        }
                        TierDeleteDispatchManifestState::Completed => {
                            return Err(Error::other("a completed tier delete dispatch is still awaiting durable cleanup"));
                        }
                        TierDeleteDispatchManifestState::Aborting => {
                            return Err(Error::other("a tier delete dispatch rollback is still in progress"));
                        }
                        TierDeleteDispatchManifestState::Aborted => {
                            schedule_aborted_tier_delete_dispatch_cleanup(api.clone(), manifest_name.clone());
                            return Err(Error::other("an aborted tier delete dispatch is awaiting bounded recovery cleanup"));
                        }
                    }
                }
                None => {
                    if !create_if_missing {
                        return Err(Error::other(
                            "legacy tier delete dispatch disappeared; retry to establish a chunk parent if still required",
                        ));
                    }
                    let operation_id = uuid::Uuid::new_v4();
                    let desired_names = tier_delete_dispatch_desired_names(&entries, operation_id)?;
                    let desired_digest = tier_delete_dispatch_journal_set_digest(&desired_names);
                    let new_manifest = TierDeleteDispatchManifest {
                        version: TIER_DELETE_DISPATCH_MANIFEST_VERSION,
                        operation_id,
                        bucket: bucket.to_string(),
                        bucket_incarnation,
                        prefix: prefix.to_string(),
                        journal_names: desired_names.clone(),
                        journal_set_sha256: desired_digest.clone(),
                        journal_count: desired_names.len() as u64,
                        topology_generation: topology_generation.clone(),
                        state: TierDeleteDispatchManifestState::Preparing,
                    };
                    let fences_current =
                        || dispatch_write_fences_current(bucket_fence, &operation_guard, &fleet_proof, &topology_generation);
                    match save_config_if_none_fenced(
                        api.clone(),
                        &manifest_name,
                        encode_tier_delete_dispatch_manifest(&new_manifest)?,
                        &fences_current,
                    )
                    .await
                    {
                        Ok(()) | Err(Error::PreconditionFailed) => continue,
                        Err(err) => return Err(err),
                    }
                }
            }
        };

        finish_preparing_tier_delete_dispatch(
            api,
            &manifest_name,
            manifest,
            manifest_etag,
            entries,
            fleet_proof,
            bucket_fence,
            &operation_guard,
            None,
            None,
        )
        .await
    })
}

#[allow(clippy::too_many_arguments)]
fn finish_preparing_tier_delete_dispatch<'a>(
    api: Arc<ECStore>,
    manifest_name: &'a str,
    manifest: TierDeleteDispatchManifest,
    manifest_etag: String,
    entries: Vec<Jentry>,
    fleet_proof: TierDeleteJournalFleetProofToken,
    bucket_fence: &'a crate::object_api::NamespaceLockFence,
    operation_guard: &'a rustfs_lock::NamespaceLockGuard,
    parent_operation_guard: Option<&'a rustfs_lock::NamespaceLockGuard>,
    parent_advance: Option<TierDeleteDispatchParentAdvance>,
) -> BoxFuture<'a, Result<PreparedTierDeleteDispatch>> {
    Box::pin(async move {
        let mut manifest = manifest;

        let bound = bind_dispatch_entries(
            entries,
            manifest.operation_id,
            manifest_name,
            &manifest.journal_set_sha256,
            &manifest.topology_generation,
        )?;
        let attempt = async {
            let fences_current = || {
                dispatch_write_fences_current(bucket_fence, operation_guard, &fleet_proof, &manifest.topology_generation)
                    && parent_operation_guard.is_none_or(|guard| !guard.is_lock_lost())
            };
            let manifest_ref = &manifest;
            let operation_guard_ref = operation_guard;
            let prepare_stopped = Arc::new(AtomicBool::new(false));
            let mut prepare_writes = futures::stream::iter((0..bound.len()).map(|index| {
                let api = api.clone();
                let prepare_stopped = prepare_stopped.clone();
                let fences_current = &fences_current;
                let manifest = manifest_ref;
                let operation_guard = operation_guard_ref;
                let entry = bound[index].clone();
                async move {
                    if prepare_stopped.load(Ordering::Acquire) {
                        return Ok(());
                    }
                    let result = match ensure_dispatch_lock_current(bucket_fence, operation_guard) {
                        Ok(()) => persist_prepared_dispatch_journal(api, manifest_name, manifest, &entry, fences_current).await,
                        Err(err) => Err(err),
                    };
                    if result.is_err() {
                        prepare_stopped.store(true, Ordering::Release);
                    }
                    result
                }
            }))
            .buffer_unordered(TIER_DELETE_DISPATCH_PREPARE_CONCURRENCY);
            let mut prepare_error = None;
            while let Some(result) = prepare_writes.next().await {
                if let Err(err) = result
                    && prepare_error.is_none()
                {
                    prepare_error = Some(err);
                }
            }
            drop(prepare_writes);
            if let Some(err) = prepare_error {
                return Err(err);
            }

            // Preserve the phase barrier: every Prepared write is durable before
            // any journal is advanced to Dispatched. On the first failure, stop
            // admitting new writes but drain the already-started bounded set
            // before the caller seals and rolls the operation back.
            let dispatch_stopped = Arc::new(AtomicBool::new(false));
            let mut dispatch_writes = futures::stream::iter((0..bound.len()).map(|index| {
                let api = api.clone();
                let dispatch_stopped = dispatch_stopped.clone();
                let fences_current = &fences_current;
                let manifest = manifest_ref;
                let operation_guard = operation_guard_ref;
                let entry = bound[index].clone();
                async move {
                    if dispatch_stopped.load(Ordering::Acquire) {
                        return Ok(());
                    }
                    let result = match ensure_dispatch_lock_current(bucket_fence, operation_guard) {
                        Ok(()) => dispatch_prepared_journal(api, manifest_name, manifest, &entry, fences_current)
                            .await
                            .map(|_| ()),
                        Err(err) => Err(err),
                    };
                    if result.is_err() {
                        dispatch_stopped.store(true, Ordering::Release);
                    }
                    result
                }
            }))
            .buffer_unordered(TIER_DELETE_DISPATCH_CAS_CONCURRENCY);
            let mut dispatch_error = None;
            while let Some(result) = dispatch_writes.next().await {
                if let Err(err) = result
                    && dispatch_error.is_none()
                {
                    dispatch_error = Some(err);
                }
            }
            drop(dispatch_writes);
            if let Some(err) = dispatch_error {
                return Err(err);
            }
            ensure_dispatch_lock_current(bucket_fence, operation_guard)?;
            if !tier_delete_journal_fleet_proof_matches(&fleet_proof)
                || tier_delete_journal_topology_generation(&fleet_proof) != manifest.topology_generation
            {
                return Err(Error::other("tier delete dispatch fleet proof changed before authorization"));
            }
            manifest.state = TierDeleteDispatchManifestState::DispatchAuthorized;
            let authorized_data = encode_tier_delete_dispatch_manifest(&manifest)?;
            match save_config_if_match_fenced(api.clone(), manifest_name, authorized_data, &manifest_etag, &fences_current).await
            {
                Ok(()) => {}
                Err(Error::PreconditionFailed) => {
                    return Err(Error::other("tier delete dispatch manifest changed before authorization"));
                }
                Err(cas_err) if is_decommission_checkpoint_targets_incomplete(&cas_err) => return Err(cas_err),
                Err(cas_err) => {
                    // The write may have reached quorum even if the client saw a
                    // timeout. Only a strong read confirming Authorized permits
                    // mutation; every other outcome is retained for recovery.
                    match read_tier_delete_dispatch_manifest(api.clone(), manifest_name).await {
                        Ok(Some((observed, _)))
                            if observed.operation_id == manifest.operation_id
                                && observed.state == TierDeleteDispatchManifestState::DispatchAuthorized => {}
                        _ => return Err(cas_err),
                    }
                }
            }
            Ok(())
        }
        .await;

        if let Err(err) = attempt {
            let authorized = read_tier_delete_dispatch_manifest(api.clone(), manifest_name)
                .await
                .ok()
                .flatten()
                .is_some_and(|(current, _)| {
                    current.operation_id == manifest.operation_id
                        && current.state == TierDeleteDispatchManifestState::DispatchAuthorized
                });
            if !authorized
                && let Err(rollback_err) = seal_and_rollback_preparing_dispatch(
                    api.clone(),
                    manifest_name,
                    &manifest,
                    &fleet_proof,
                    bucket_fence,
                    operation_guard,
                )
                .await
            {
                warn!(
                    event = EVENT_LIFECYCLE_TIER_DELETE_JOURNAL,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_LIFECYCLE,
                    operation_id = %manifest.operation_id,
                    error = ?rollback_err,
                    "Tier delete dispatch preparation failed and its rollback remains durable for recovery"
                );
            }
            return Err(err);
        }

        // Re-read the exact Authorized manifest and every bound journal before
        // constructing the private one-shot permit.
        ensure_dispatch_lock_current(bucket_fence, operation_guard)?;
        authorized_dispatch_permit_with_parent(
            api,
            manifest_name,
            fleet_proof,
            bucket_fence,
            operation_guard,
            parent_operation_guard,
            parent_advance,
        )
        .await
    })
}

fn commit_dispatched_journal<'a>(
    api: Arc<ECStore>,
    manifest: &'a TierDeleteDispatchManifest,
    expected: &'a Jentry,
    authorization: &'a TierDeleteDispatchAuthorization,
    fences_current: &'a (impl Fn() -> bool + Sync),
) -> BoxFuture<'a, Result<Jentry>> {
    Box::pin(async move {
        let name = tier_delete_journal_object_name(expected);
        #[cfg(all(test, feature = "test-util"))]
        let _test_permit = tier_delete_dispatch_member_read_test_hook(TierDeleteDispatchMemberReadTestStage::Completion).await;
        authorization.ensure_current(&manifest.bucket, manifest.bucket_incarnation, &manifest.prefix)?;
        for _ in 0..4 {
            authorization.ensure_current(&manifest.bucket, manifest.bucket_incarnation, &manifest.prefix)?;
            let (mut current, etag) = read_tier_delete_journal_with_etag(api.clone(), &name)
                .await?
                .ok_or_else(|| Error::other("dispatched tier delete journal disappeared before commit"))?;
            validate_bound_journal(manifest, &authorization.0.manifest_object, &name, &current)?;
            if !same_tier_delete_journal_identity(&current, expected) {
                return Err(Error::other("dispatched tier delete journal changed identity before commit"));
            }
            match current.state {
                TierDeleteJournalState::Committed => {
                    record_tier_delete_journal_progress_fenced(api.clone(), &name, &current, fences_current).await?;
                    authorization.ensure_current(&manifest.bucket, manifest.bucket_incarnation, &manifest.prefix)?;
                    return Ok(current);
                }
                TierDeleteJournalState::Prepared => {
                    return Err(Error::other("prepared tier delete journal was never dispatch-authorized"));
                }
                TierDeleteJournalState::Dispatched => {}
            }
            current.state = TierDeleteJournalState::Committed;
            authorization.ensure_current(&manifest.bucket, manifest.bucket_incarnation, &manifest.prefix)?;
            let result = save_config_if_match_fenced(
                api.clone(),
                &name,
                encode_tier_delete_journal_entry(&current)?,
                &etag,
                fences_current,
            )
            .await;
            authorization.ensure_current(&manifest.bucket, manifest.bucket_incarnation, &manifest.prefix)?;
            match result {
                Ok(()) | Err(Error::PreconditionFailed) => continue,
                Err(err) => return Err(err),
            }
        }
        Err(Error::other("tier delete journal changed repeatedly during commit"))
    })
}

fn advance_tier_delete_chunk_parent<'a>(
    api: Arc<ECStore>,
    active: &'a ActiveTierDeleteDispatch,
    bucket_fence: &'a crate::object_api::NamespaceLockFence,
) -> BoxFuture<'a, Result<()>> {
    Box::pin(async move {
        let Some(advance) = active.parent_advance.as_ref() else {
            return Ok(());
        };
        let parent_lock = api
            .new_ns_lock(
                RUSTFS_META_BUCKET,
                &tier_delete_dispatch_operation_lock_name(&advance.parent_manifest_object),
            )
            .await?;
        let parent_guard = parent_lock
            .get_write_lock(crate::set_disk::get_lock_acquire_timeout())
            .await?;
        let (parent, parent_etag) = match read_tier_delete_dispatch_record(api.clone(), &advance.parent_manifest_object).await? {
            Some((TierDeleteDispatchRecord::Parent(parent), etag)) => (parent, etag),
            _ => return Err(Error::other("tier delete chunk parent disappeared before batch progress")),
        };
        if parent.operation_id != advance.parent_operation_id
            || parent.state != TierDeleteDispatchParentState::Active
            || parent.active_chunk.as_ref() != Some(&advance.chunk)
            || parent.bucket != active.manifest.bucket
            || parent.bucket_incarnation != active.manifest.bucket_incarnation
            || parent.prefix != active.manifest.prefix
            || parent.topology_generation != active.manifest.topology_generation
        {
            return Err(Error::other("tier delete chunk parent changed before batch progress"));
        }
        let (child, _) = read_tier_delete_dispatch_manifest(api.clone(), &advance.chunk.manifest_object)
            .await?
            .ok_or_else(|| Error::other("completed tier delete child manifest disappeared before parent progress"))?;
        if child.state != TierDeleteDispatchManifestState::Completed
            || !tier_delete_dispatch_child_matches_parent(&parent, &advance.chunk, &child)
        {
            return Err(Error::other("tier delete child is not durably completed before parent progress"));
        }
        let fences_current = || {
            !bucket_fence.is_lock_lost()
                && !parent_guard.is_lock_lost()
                && active
                    .authorization
                    .ensure_current(&active.manifest.bucket, active.manifest.bucket_incarnation, &active.manifest.prefix)
                    .is_ok()
        };
        record_tier_delete_dispatch_parent_progress_fenced(
            api.clone(),
            &advance.parent_manifest_object,
            &parent,
            &fences_current,
        )
        .await?;
        let mut next = parent.clone();
        next.revision = next
            .revision
            .checked_add(1)
            .ok_or_else(|| Error::other("tier delete chunk parent revision overflow"))?;
        next.next_chunk_sequence = next
            .next_chunk_sequence
            .checked_add(1)
            .ok_or_else(|| Error::other("tier delete chunk parent sequence overflow"))?;
        next.completed_journal_count = next
            .completed_journal_count
            .checked_add(advance.chunk.journal_count)
            .ok_or_else(|| Error::other("tier delete chunk parent journal count overflow"))?;
        next.active_chunk = None;
        cas_tier_delete_dispatch_parent(api, &advance.parent_manifest_object, &parent, &parent_etag, &next, &fences_current)
            .await?;
        #[cfg(all(test, feature = "test-util"))]
        tier_delete_chunk_test_pause(TierDeleteChunkTestStage::ParentProgressed).await;
        Ok(())
    })
}

pub(crate) fn complete_tier_delete_dispatch<'a>(
    api: Arc<ECStore>,
    active: &'a ActiveTierDeleteDispatch,
    bucket_fence: &'a crate::object_api::NamespaceLockFence,
) -> BoxFuture<'a, Result<()>> {
    Box::pin(async move {
        active.authorization.ensure_current(
            &active.manifest.bucket,
            active.manifest.bucket_incarnation,
            &active.manifest.prefix,
        )?;
        if !active.authorization.mutation_started() {
            return Err(Error::other("tier delete dispatch cannot commit before its local mutation starts"));
        }
        // The caller holds bucket lifecycle WRITE. Scope the child operation lock
        // so it is released before `advance_tier_delete_chunk_parent` takes the
        // parent operation lock.
        {
            let manifest_name = active.manifest_object.clone();
            let operation_lock = api
                .new_ns_lock(RUSTFS_META_BUCKET, &tier_delete_dispatch_operation_lock_name(&manifest_name))
                .await?;
            let operation_guard = operation_lock
                .get_write_lock(crate::set_disk::get_lock_acquire_timeout())
                .await?;
            let fences_current = || {
                !bucket_fence.is_lock_lost()
                    && !operation_guard.is_lock_lost()
                    && active
                        .authorization
                        .ensure_current(&active.manifest.bucket, active.manifest.bucket_incarnation, &active.manifest.prefix)
                        .is_ok()
            };
            ensure_durable_write_fence(&fences_current, "before tier delete dispatch completion")?;
            let make_commit = |index: usize| {
                let api = api.clone();
                let fences_current = &fences_current;
                async move {
                    active.authorization.ensure_current(
                        &active.manifest.bucket,
                        active.manifest.bucket_incarnation,
                        &active.manifest.prefix,
                    )?;
                    commit_dispatched_journal(
                        api,
                        &active.manifest,
                        &active.entries[index],
                        &active.authorization,
                        fences_current,
                    )
                    .await
                    .map(|entry| (index, entry))
                }
            };
            let mut next = 0;
            let mut commits = futures::stream::FuturesUnordered::new();
            while next < active.entries.len() && commits.len() < TIER_DELETE_DISPATCH_CAS_CONCURRENCY {
                commits.push(make_commit(next));
                next += 1;
            }
            let mut committed_entries = vec![None; active.entries.len()];
            let mut first_error = None;
            while let Some(result) = commits.next().await {
                match result {
                    Ok((index, entry)) => committed_entries[index] = Some(entry),
                    Err(err) if first_error.is_none() => first_error = Some(err),
                    Err(_) => {}
                }
                // A failed member CAS leaves the Authorized manifest and every
                // already-committed member recoverable. Stop admitting tail work,
                // but drain the bounded in-flight set before releasing the operation lock.
                if first_error.is_none() && next < active.entries.len() {
                    commits.push(make_commit(next));
                    next += 1;
                }
            }
            if let Some(err) = first_error {
                return Err(err);
            }
            let committed_entries = committed_entries
                .into_iter()
                .collect::<Option<Vec<_>>>()
                .ok_or_else(|| Error::other("tier delete dispatch completion omitted a journal"))?;

            active.authorization.ensure_current(
                &active.manifest.bucket,
                active.manifest.bucket_incarnation,
                &active.manifest.prefix,
            )?;
            let (mut current, etag) = read_tier_delete_dispatch_manifest(api.clone(), &manifest_name)
                .await?
                .ok_or_else(|| Error::other("authorized tier delete dispatch manifest disappeared before completion"))?;
            if current.operation_id != active.manifest.operation_id
                || current.journal_set_sha256 != active.manifest.journal_set_sha256
                || current.state != TierDeleteDispatchManifestState::DispatchAuthorized
                || (etag != active.authorized_etag && current != active.manifest)
            {
                return Err(Error::other("tier delete dispatch manifest changed before completion"));
            }
            current.state = TierDeleteDispatchManifestState::Completed;
            active.authorization.ensure_current(
                &active.manifest.bucket,
                active.manifest.bucket_incarnation,
                &active.manifest.prefix,
            )?;
            let completion = save_config_if_match_fenced(
                api.clone(),
                &manifest_name,
                encode_tier_delete_dispatch_manifest(&current)?,
                &etag,
                &fences_current,
            )
            .await;
            active.authorization.ensure_current(
                &active.manifest.bucket,
                active.manifest.bucket_incarnation,
                &active.manifest.prefix,
            )?;
            completion?;

            #[cfg(all(test, feature = "test-util"))]
            if active.is_chunked() {
                tier_delete_chunk_test_pause(TierDeleteChunkTestStage::ChildCompleted).await;
            }

            for entry in committed_entries {
                if let Err(err) = enqueue_committed_tier_delete_journal_entry(&entry).await {
                    debug!(
                        event = EVENT_LIFECYCLE_TIER_DELETE_JOURNAL,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_LIFECYCLE,
                        operation_id = %current.operation_id,
                        error = ?err,
                        "Committed tier delete dispatch will be picked up by periodic recovery"
                    );
                }
            }
        }

        advance_tier_delete_chunk_parent(api, active, bucket_fence).await?;

        Ok(())
    })
}

pub fn record_tier_delete_journal_backend_identity(
    je: &mut Jentry,
    metadata: &std::collections::HashMap<String, String>,
) -> std::io::Result<()> {
    if let Some(identity) = tier_destination_id_from_metadata(metadata)? {
        je.backend_identity = Some(identity);
    }
    Ok(())
}

pub fn persist_tier_delete_journal_entry<'a, S>(api: Arc<S>, je: &'a Jentry) -> BoxFuture<'a, std::io::Result<()>>
where
    S: ObjectIO<
            Error = Error,
            RangeSpec = HTTPRangeSpec,
            HeaderMap = http::HeaderMap,
            ObjectOptions = ObjectOptions,
            ObjectInfo = ObjectInfo,
            GetObjectReader = GetObjectReader,
            PutObjectReader = PutObjReader,
        > + Send
        + Sync
        + 'a,
{
    Box::pin(async move {
        let data = encode_tier_delete_journal_entry(je).map_err(std::io::Error::other)?;
        if je.state == TierDeleteJournalState::Prepared && je.source.is_some() {
            let name = tier_delete_journal_object_name(je);
            for _ in 0..3 {
                match config_boundary::save_config_with_opts(
                    api.clone(),
                    &name,
                    data.clone(),
                    &ObjectOptions {
                        max_parity: true,
                        write_completion: crate::object_api::WriteCompletion::TailDrained,
                        http_preconditions: Some(HTTPPreconditions {
                            if_none_match: Some("*".to_string()),
                            ..Default::default()
                        }),
                        ..Default::default()
                    },
                )
                .await
                {
                    Ok(()) => return Ok(()),
                    Err(Error::PreconditionFailed) => {
                        let current = match config_boundary::read_config(api.clone(), &name).await {
                            Ok(current) => decode_tier_delete_journal_entry(&current).map_err(std::io::Error::other)?,
                            Err(Error::ConfigNotFound) | Err(Error::FileNotFound) => continue,
                            Err(err) => return Err(std::io::Error::other(err)),
                        };
                        if !same_tier_delete_journal_identity(&current, je) {
                            return Err(std::io::Error::new(
                                std::io::ErrorKind::WouldBlock,
                                "tier delete journal key is occupied by a different transaction",
                            ));
                        }
                        // A replayed Prepare is idempotent. In particular, never
                        // regress a concurrently committed transaction back to
                        // Prepared.
                        return Ok(());
                    }
                    Err(err) => return Err(std::io::Error::other(err)),
                }
            }
            return Err(std::io::Error::new(
                std::io::ErrorKind::WouldBlock,
                "tier delete journal changed repeatedly during prepare",
            ));
        }
        config_boundary::save_config(api, &tier_delete_journal_object_name(je), data)
            .await
            .map_err(std::io::Error::other)
    })
}

#[allow(
    dead_code,
    reason = "legacy v1-v5 journal writer retained for rollback/source compatibility"
)]
pub fn commit_tier_delete_journal_entry<'a, S>(api: Arc<S>, je: &'a Jentry) -> BoxFuture<'a, std::io::Result<()>>
where
    S: ObjectIO<
            Error = Error,
            RangeSpec = HTTPRangeSpec,
            HeaderMap = http::HeaderMap,
            ObjectOptions = ObjectOptions,
            ObjectInfo = ObjectInfo,
            GetObjectReader = GetObjectReader,
            PutObjectReader = PutObjReader,
        > + Send
        + Sync
        + 'a,
{
    Box::pin(async move {
        let name = tier_delete_journal_object_name(je);
        let mut committed = je.clone();
        committed.state = TierDeleteJournalState::Committed;
        let data = encode_tier_delete_journal_entry(&committed).map_err(std::io::Error::other)?;

        for _ in 0..3 {
            let (current, etag) =
                match config_boundary::read_config_with_metadata(api.clone(), &name, &ObjectOptions::default()).await {
                    Ok((current, metadata)) => (
                        Some(decode_tier_delete_journal_entry(&current).map_err(std::io::Error::other)?),
                        metadata.etag,
                    ),
                    Err(Error::ConfigNotFound) | Err(Error::FileNotFound) => (None, None),
                    Err(err) => return Err(std::io::Error::other(err)),
                };

            if let Some(current) = current {
                if !same_tier_delete_journal_identity(&current, je) {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::WouldBlock,
                        "tier delete journal changed identity before commit",
                    ));
                }
                if current.state == TierDeleteJournalState::Committed {
                    return Ok(());
                }
                let etag = etag.ok_or_else(|| std::io::Error::other("prepared tier delete journal has no entity tag"))?;
                match config_boundary::save_config_with_opts(
                    api.clone(),
                    &name,
                    data.clone(),
                    &ObjectOptions {
                        max_parity: true,
                        write_completion: crate::object_api::WriteCompletion::TailDrained,
                        http_preconditions: Some(HTTPPreconditions {
                            if_match: Some(etag),
                            ..Default::default()
                        }),
                        ..Default::default()
                    },
                )
                .await
                {
                    Ok(()) => return Ok(()),
                    Err(Error::PreconditionFailed) | Err(Error::ConfigNotFound) => continue,
                    Err(err) => return Err(std::io::Error::other(err)),
                }
            } else {
                // Another participant may have aborted the shared Prepared key
                // while this participant committed locally. Recreate only this
                // exact committed identity; its all-pool live-source gate still
                // prevents an early remote deletion.
                match config_boundary::save_config_with_opts(
                    api.clone(),
                    &name,
                    data.clone(),
                    &ObjectOptions {
                        max_parity: true,
                        write_completion: crate::object_api::WriteCompletion::TailDrained,
                        http_preconditions: Some(HTTPPreconditions {
                            if_none_match: Some("*".to_string()),
                            ..Default::default()
                        }),
                        ..Default::default()
                    },
                )
                .await
                {
                    Ok(()) => return Ok(()),
                    Err(Error::PreconditionFailed) => continue,
                    Err(err) => return Err(std::io::Error::other(err)),
                }
            }
        }
        Err(std::io::Error::new(
            std::io::ErrorKind::WouldBlock,
            "tier delete journal changed repeatedly during commit",
        ))
    })
}

fn same_tier_delete_journal_identity(left: &Jentry, right: &Jentry) -> bool {
    left.obj_name == right.obj_name
        && left.version_id == right.version_id
        && left.tier_name == right.tier_name
        && left.backend_identity == right.backend_identity
        && left.version_id_exact == right.version_id_exact
        && left.version_state == right.version_state
        && left.source == right.source
        && left.dispatch == right.dispatch
}

fn same_tier_delete_authorization_identity(expected: &Jentry, candidate: &Jentry) -> bool {
    let mut candidate = candidate.clone();
    if let (Some(expected_source), Some(candidate_source)) = (expected.source.as_ref(), candidate.source.as_mut()) {
        // Bucket versioning can change between the Authorized attempt and its
        // replay. The persisted predecessor mode remains authoritative; every
        // physical source, remote tuple, and dispatch field must still match.
        candidate_source.versioned = expected_source.versioned;
        candidate_source.version_suspended = expected_source.version_suspended;
    }
    same_tier_delete_journal_identity(expected, &candidate)
}

#[allow(dead_code, reason = "abort path for a pending tier delete (backlog#1823)")]
pub fn abort_tier_delete_journal_entry<'a, S>(api: Arc<S>, je: &'a Jentry) -> BoxFuture<'a, std::io::Result<()>>
where
    S: ObjectOperations<
            Error = Error,
            ObjectInfo = ObjectInfo,
            ObjectOptions = ObjectOptions,
            FileInfo = FileInfo,
            ObjectToDelete = ObjectToDelete,
            DeletedObject = DeletedObject,
        > + Send
        + Sync
        + 'a,
{
    Box::pin(async move { remove_tier_delete_journal_entry(api, je).await })
}

#[allow(
    dead_code,
    reason = "legacy v1-v5 prepared-journal cleanup retained for rollback/source compatibility"
)]
pub fn abort_prepared_tier_delete_journal_entry(api: Arc<ECStore>, je: &Jentry) -> BoxFuture<'_, std::io::Result<()>> {
    Box::pin(async move {
        let name = tier_delete_journal_object_name(je);
        let (data, metadata) =
            match config_boundary::read_config_with_metadata(api.clone(), &name, &ObjectOptions::default()).await {
                Ok(result) => result,
                Err(Error::ConfigNotFound) | Err(Error::FileNotFound) => return Ok(()),
                Err(err) => return Err(std::io::Error::other(err)),
            };
        let current = decode_tier_delete_journal_entry(&data).map_err(std::io::Error::other)?;
        if !same_tier_delete_journal_identity(&current, je) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::WouldBlock,
                "prepared tier delete journal changed identity before abort",
            ));
        }
        if current.state != TierDeleteJournalState::Prepared {
            return Ok(());
        }
        let etag = metadata
            .etag
            .ok_or_else(|| std::io::Error::other("prepared tier delete journal has no entity tag"))?;
        match config_boundary::delete_config_if_match(api, &name, &etag).await {
            Ok(()) | Err(Error::ConfigNotFound) => Ok(()),
            Err(Error::PreconditionFailed) => Err(std::io::Error::new(
                std::io::ErrorKind::WouldBlock,
                "prepared tier delete journal changed before abort",
            )),
            Err(err) => Err(std::io::Error::other(err)),
        }
    })
}

pub(crate) fn enqueue_committed_tier_delete_journal_entry(je: &Jentry) -> BoxFuture<'_, std::io::Result<()>> {
    Box::pin(async move {
        let expiry_state = runtime_boundary::expiry_state_handle();
        expiry_state.write().await.enqueue_tier_journal_entry(je)
    })
}

pub fn remove_tier_delete_journal_entry<'a, S>(api: Arc<S>, je: &'a Jentry) -> BoxFuture<'a, std::io::Result<()>>
where
    S: ObjectOperations<
            Error = Error,
            ObjectInfo = ObjectInfo,
            ObjectOptions = ObjectOptions,
            FileInfo = FileInfo,
            ObjectToDelete = ObjectToDelete,
            DeletedObject = DeletedObject,
        > + Send
        + Sync
        + 'a,
{
    Box::pin(async move {
        match config_boundary::delete_config(api, &tier_delete_journal_object_name(je)).await {
            Ok(()) | Err(Error::ConfigNotFound) => Ok(()),
            Err(err) => Err(std::io::Error::other(err)),
        }
    })
}

pub fn process_tier_delete_journal_entry(api: Arc<ECStore>, je: &Jentry) -> BoxFuture<'_, std::io::Result<()>> {
    Box::pin(async move {
        let journal_name = tier_delete_journal_object_name(je);
        // The lock lives at a synthetic namespace key so config I/O on the journal
        // object can still acquire its normal object lock. It serializes the
        // strong-read -> remote DELETE -> ETag-delete transaction across recovery
        // workers and nodes, avoiding avoidable duplicate backend calls.
        let recovery_lock_name = format!("{journal_name}.recovery-lock");
        let recovery_lock = api
            .new_ns_lock(RUSTFS_META_BUCKET, &recovery_lock_name)
            .await
            .map_err(std::io::Error::other)?;
        let _recovery_guard = recovery_lock
            .get_write_lock(crate::set_disk::get_lock_acquire_timeout())
            .await
            .map_err(std::io::Error::other)?;
        let (current, journal_etag) = read_tier_delete_journal_with_etag(api.clone(), &journal_name)
            .await
            .map_err(std::io::Error::other)?
            .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::NotFound, "tier delete journal disappeared"))?;
        if !same_tier_delete_journal_identity(&current, je) {
            metrics::counter!(
                "rustfs_ilm_tier_delete_journal_quarantined_total",
                "reason" => "identity_mismatch"
            )
            .increment(1);
            return Err(std::io::Error::new(
                std::io::ErrorKind::WouldBlock,
                "mismatched tier delete journal is quarantined",
            ));
        }
        match current.persisted_version {
            1 | TIER_DELETE_JOURNAL_VERSION => {
                metrics::counter!(
                    "rustfs_ilm_tier_delete_journal_quarantined_total",
                    "reason" => "legacy_unknown_version_state"
                )
                .increment(1);
                return Err(std::io::Error::new(
                    std::io::ErrorKind::WouldBlock,
                    "v1/v2 tier delete journal with unknown remote version state is quarantined",
                ));
            }
            TIER_DELETE_JOURNAL_EXACT_VERSION | TIER_DELETE_JOURNAL_STATE_VERSION => {
                return process_committed_v3_v4_journal(api, current, journal_etag).await;
            }
            TIER_DELETE_JOURNAL_TRANSACTION_VERSION => {
                return process_v5_journal(api, current, journal_etag).await;
            }
            TIER_DELETE_JOURNAL_SOLE_OWNER_VERSION => {}
            _ => {
                metrics::counter!(
                    "rustfs_ilm_tier_delete_journal_quarantined_total",
                    "reason" => "unsupported_version"
                )
                .increment(1);
                return Err(std::io::Error::new(
                    std::io::ErrorKind::WouldBlock,
                    "unsupported tier delete journal version is quarantined",
                ));
            }
        }
        let manifest = load_manifest_for_journal(api.clone(), &journal_name, &current)
            .await
            .map_err(std::io::Error::other)?;
        match current.state {
            TierDeleteJournalState::Prepared => reconcile_prepared_v6_journal(api, current, journal_etag, manifest).await,
            TierDeleteJournalState::Dispatched => reconcile_dispatched_v6_journal(api, current, journal_etag, manifest).await,
            TierDeleteJournalState::Committed => process_committed_v6_journal(api, current, journal_etag, manifest).await,
        }
    })
}

fn object_info_references_tier_delete(info: &ObjectInfo, je: &Jentry) -> std::io::Result<bool> {
    if info.transitioned_object.status != rustfs_filemeta::TRANSITION_COMPLETE
        || info.transitioned_object.name != je.obj_name
        || info.transitioned_object.tier != je.tier_name
    {
        return Ok(false);
    }
    let source_backend_identity = tier_destination_id_from_metadata(&info.user_defined)?;
    if source_backend_identity.is_some() && source_backend_identity != je.backend_identity {
        return Ok(false);
    }
    if !je.version_id_exact {
        return Ok(true);
    }
    Ok(match info.transition_version_state {
        rustfs_filemeta::TransitionVersionState::Unknown => true,
        rustfs_filemeta::TransitionVersionState::KnownDisabled => false,
        rustfs_filemeta::TransitionVersionState::SuspendedNull | rustfs_filemeta::TransitionVersionState::Exact => {
            info.transitioned_object.version_id == je.version_id
        }
    })
}

fn tier_delete_has_durable_source_or_free_version<'a>(
    api: &'a ECStore,
    source: &'a TierDeleteSourceIdentity,
    je: &'a Jentry,
) -> BoxFuture<'a, std::io::Result<(bool, Vec<crate::store::ObjectLockDiagGuard>)>> {
    Box::pin(async move {
        let lock_object = rustfs_utils::path::encode_dir_object(&source.object);
        let mut lock_opts = ObjectOptions::default();
        let read_guards = api
            .acquire_all_physical_object_read_locks("tier_delete_journal_recovery", &source.bucket, &lock_object, &mut lock_opts)
            .await
            .map_err(std::io::Error::other)?;
        if api.ctx.lock_manager().is_disabled() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::WouldBlock,
                "tier delete journal recovery requires namespace locking",
            ));
        }
        let mut has_durable_owner = false;
        for pool in &api.pools {
            for set in &pool.disk_set {
                let versions = match set.load_file_info_versions_exact(&source.bucket, &source.object).await {
                    Ok(Some(versions)) => versions,
                    Ok(None) => continue,
                    // A quorum-confirmed missing physical volume proves absence in
                    // this set. Every other read/parse/quorum outcome is Unknown.
                    Err(err) if is_err_strict_volume_not_found(&err) => continue,
                    Err(err) => return Err(std::io::Error::other(err)),
                };
                for version in versions.versions.iter().chain(versions.free_versions.iter()) {
                    let info = ObjectInfo::from_file_info(version, &source.bucket, &source.object, source.versioned);
                    if object_info_references_tier_delete(&info, je)? {
                        has_durable_owner = true;
                        break;
                    }
                }
                if has_durable_owner {
                    break;
                }
            }
            if has_durable_owner {
                break;
            }
        }
        if read_guards.iter().any(crate::store::ObjectLockDiagGuard::is_lock_lost) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::WouldBlock,
                "tier delete journal recovery object read lock was lost",
            ));
        }
        Ok((has_durable_owner, read_guards))
    })
}

fn delete_remote_tier_journal_target_with_lease<'a>(
    journal: &'a Jentry,
    lease: &'a crate::services::tier::tier::TierOperationLease,
) -> BoxFuture<'a, std::io::Result<()>> {
    Box::pin(async move {
        let delete = async {
            if journal.version_id_exact {
                delete_confirmed_transition_candidate_exact_with_lease_idempotent(&journal.obj_name, &journal.version_id, lease)
                    .await
            } else {
                delete_object_from_remote_tier_with_lease_idempotent(&journal.obj_name, &journal.version_id, lease, false).await
            }
        };
        tokio::time::timeout(TIER_DELETE_REMOTE_DEADLINE, delete)
            .await
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut, "remote tier delete exceeded its deadline"))??;
        Ok(())
    })
}

fn process_committed_v3_v4_journal(api: Arc<ECStore>, current: Jentry, etag: String) -> BoxFuture<'static, std::io::Result<()>> {
    Box::pin(async move {
        if current.state != TierDeleteJournalState::Committed
            || current.version_state == rustfs_filemeta::TransitionVersionState::Unknown
        {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "v3/v4 tier delete journal has no committed exact remote-version state",
            ));
        }
        let backend_identity = current
            .backend_identity
            .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::InvalidData, "v3/v4 journal has no backend identity"))?;
        let lease = TierConfigMgr::acquire_operation_lease_for_backend_identity(
            &api.tier_config_mgr(),
            &current.tier_name,
            backend_identity,
        )
        .await
        .map_err(std::io::Error::other)?;
        delete_remote_tier_journal_target_with_lease(&current, &lease).await?;
        if !lease.is_current_generation() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::WouldBlock,
                "legacy tier generation changed after remote delete; journal retained",
            ));
        }

        let path = tier_delete_journal_object_name(&current);
        let (observed, observed_etag) = read_tier_delete_journal_with_etag(api.clone(), &path)
            .await
            .map_err(std::io::Error::other)?
            .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::NotFound, "legacy journal disappeared"))?;
        if observed_etag != etag
            || observed.state != TierDeleteJournalState::Committed
            || !same_tier_delete_journal_identity(&observed, &current)
        {
            return Err(std::io::Error::new(
                std::io::ErrorKind::WouldBlock,
                "legacy tier delete journal changed during remote deletion",
            ));
        }
        let observed_data = encode_tier_delete_journal_entry(&observed).map_err(std::io::Error::other)?;
        let fences_current = || lease.is_current_generation();
        delete_durable_config_if_match(api, &path, &observed_data, &observed_etag, &fences_current)
            .await
            .map_err(std::io::Error::other)
    })
}

fn process_v5_journal(api: Arc<ECStore>, current: Jentry, etag: String) -> BoxFuture<'static, std::io::Result<()>> {
    Box::pin(async move {
        let mut current = current;
        let mut etag = etag;

        let source = current
            .source
            .as_ref()
            .filter(|source| source.has_stable_identity())
            .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::InvalidData, "v5 journal has no stable source identity"))?;
        let bucket_guard = api
            .acquire_bucket_lifecycle_read_lock(&source.bucket)
            .await
            .map_err(std::io::Error::other)?;
        let backend_identity = current
            .backend_identity
            .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::InvalidData, "v5 journal has no backend identity"))?;
        let lease = TierConfigMgr::acquire_operation_lease_for_backend_identity(
            &api.tier_config_mgr(),
            &current.tier_name,
            backend_identity,
        )
        .await
        .map_err(std::io::Error::other)?;
        let (present, guards) = tier_delete_has_durable_source_or_free_version(&api, source, &current).await?;
        let fences_current =
            || !bucket_guard.is_lock_lost() && guards.iter().all(|guard| !guard.is_lock_lost()) && lease.is_current_generation();
        if !fences_current() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::WouldBlock,
                "v5 tier delete recovery fence changed",
            ));
        }

        match current.state {
            TierDeleteJournalState::Prepared if present => {
                let path = tier_delete_journal_object_name(&current);
                let result = config_boundary::delete_config_if_match(api, &path, &etag).await;
                if !fences_current() {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::WouldBlock,
                        "v5 prepared journal fence changed during abort",
                    ));
                }
                return match result {
                    Ok(()) | Err(Error::ConfigNotFound) => Ok(()),
                    Err(Error::PreconditionFailed) => Err(std::io::Error::new(
                        std::io::ErrorKind::WouldBlock,
                        "v5 prepared journal changed before abort",
                    )),
                    Err(err) => Err(std::io::Error::other(err)),
                };
            }
            TierDeleteJournalState::Dispatched | TierDeleteJournalState::Committed if present => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::WouldBlock,
                    "v5 tier delete journal retains a durable source or free-version owner",
                ));
            }
            TierDeleteJournalState::Prepared | TierDeleteJournalState::Dispatched => {
                current.state = TierDeleteJournalState::Committed;
                let path = tier_delete_journal_object_name(&current);
                save_config_if_match_fenced(
                    api.clone(),
                    &path,
                    encode_tier_delete_journal_entry(&current).map_err(std::io::Error::other)?,
                    &etag,
                    &fences_current,
                )
                .await
                .map_err(std::io::Error::other)?;
                let (observed, observed_etag) = read_tier_delete_journal_with_etag(api.clone(), &path)
                    .await
                    .map_err(std::io::Error::other)?
                    .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::NotFound, "committed v5 journal disappeared"))?;
                if observed.state != TierDeleteJournalState::Committed || !same_tier_delete_journal_identity(&observed, &current)
                {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::WouldBlock,
                        "v5 journal changed after committed CAS",
                    ));
                }
                current = observed;
                etag = observed_etag;
            }
            TierDeleteJournalState::Committed => {}
        }

        if !fences_current() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::WouldBlock,
                "v5 tier delete fence changed before remote deletion",
            ));
        }
        delete_remote_tier_journal_target_with_lease(&current, &lease).await?;
        if !fences_current() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::WouldBlock,
                "v5 tier delete fence changed after remote deletion; journal retained",
            ));
        }
        let path = tier_delete_journal_object_name(&current);
        let (observed, observed_etag) = read_tier_delete_journal_with_etag(api.clone(), &path)
            .await
            .map_err(std::io::Error::other)?
            .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::NotFound, "committed v5 journal disappeared"))?;
        if observed_etag != etag
            || observed.state != TierDeleteJournalState::Committed
            || !same_tier_delete_journal_identity(&observed, &current)
        {
            return Err(std::io::Error::new(
                std::io::ErrorKind::WouldBlock,
                "v5 tier delete journal changed during remote deletion",
            ));
        }
        let observed_data = encode_tier_delete_journal_entry(&observed).map_err(std::io::Error::other)?;
        delete_durable_config_if_match(api, &path, &observed_data, &observed_etag, &fences_current)
            .await
            .map_err(std::io::Error::other)
    })
}

fn load_manifest_for_journal<'a>(
    api: Arc<ECStore>,
    journal_name: &'a str,
    journal: &'a Jentry,
) -> BoxFuture<'a, Result<TierDeleteDispatchManifest>> {
    Box::pin(async move {
        let binding = journal
            .dispatch
            .as_ref()
            .ok_or_else(|| Error::other("tier delete journal v6 is missing its dispatch binding"))?;
        let (manifest, _) = read_tier_delete_dispatch_manifest(api, &binding.manifest_object)
            .await?
            .ok_or_else(|| Error::other("tier delete dispatch manifest is missing"))?;
        validate_bound_journal(&manifest, &binding.manifest_object, journal_name, journal)?;
        if manifest
            .journal_names
            .binary_search_by(|name| name.as_str().cmp(journal_name))
            .is_err()
        {
            return Err(Error::other("tier delete dispatch manifest does not contain its journal"));
        }
        Ok(manifest)
    })
}

fn acquire_matching_manifest_fleet_proof(
    manifest: &TierDeleteDispatchManifest,
) -> std::io::Result<TierDeleteJournalFleetProofToken> {
    let proof = acquire_tier_delete_journal_fleet_proof().ok_or_else(|| {
        std::io::Error::new(std::io::ErrorKind::WouldBlock, "tier delete journal v6 fleet capability is unavailable")
    })?;
    if tier_delete_journal_topology_generation(&proof) != manifest.topology_generation {
        return Err(std::io::Error::new(
            std::io::ErrorKind::WouldBlock,
            "tier delete journal topology generation changed",
        ));
    }
    Ok(proof)
}

fn reconcile_prepared_v6_journal(
    _api: Arc<ECStore>,
    _current: Jentry,
    _etag: String,
    manifest: TierDeleteDispatchManifest,
) -> BoxFuture<'static, std::io::Result<()>> {
    Box::pin(async move {
        // A Prepared journal is negative authorization evidence. Only the
        // manifest coordinator, while holding the bucket WRITE lock, operation
        // lock, and matching fleet proof, may seal rollback and remove the full
        // immutable journal set. A single-journal worker must never punch a hole
        // in that set even when it observes Aborting/Aborted.
        Err(std::io::Error::new(
            std::io::ErrorKind::WouldBlock,
            format!("prepared tier delete journal is owned by the {:?} manifest coordinator", manifest.state),
        ))
    })
}

fn reconcile_dispatched_v6_journal(
    api: Arc<ECStore>,
    current: Jentry,
    etag: String,
    manifest: TierDeleteDispatchManifest,
) -> BoxFuture<'static, std::io::Result<()>> {
    Box::pin(async move {
        if !matches!(
            manifest.state,
            TierDeleteDispatchManifestState::DispatchAuthorized | TierDeleteDispatchManifestState::Completed
        ) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::WouldBlock,
                "dispatched tier delete journal has no authorized manifest",
            ));
        }
        let fleet_proof = acquire_matching_manifest_fleet_proof(&manifest)?;
        let source = current
            .source
            .as_ref()
            .filter(|source| source.has_stable_identity())
            .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::InvalidData, "v6 journal has no stable source identity"))?;
        let bucket_guard = api
            .acquire_bucket_lifecycle_read_lock(&source.bucket)
            .await
            .map_err(std::io::Error::other)?;
        let backend_identity = current
            .backend_identity
            .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::InvalidData, "v6 journal has no backend identity"))?;
        let lease = TierConfigMgr::acquire_operation_lease_for_backend_identity(
            &api.tier_config_mgr(),
            &current.tier_name,
            backend_identity,
        )
        .await
        .map_err(std::io::Error::other)?;
        let (present, guards) = tier_delete_has_durable_source_or_free_version(&api, source, &current).await?;
        let fences_current = || journal_remote_fences_current(&bucket_guard, &guards, &lease, &fleet_proof, &manifest);
        if present || !fences_current() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::WouldBlock,
                "dispatched tier delete journal still has a source, free-version, or invalid fence",
            ));
        }
        record_tier_delete_journal_progress_fenced(
            api.clone(),
            &tier_delete_journal_object_name(&current),
            &current,
            &fences_current,
        )
        .await
        .map_err(std::io::Error::other)?;
        let mut committed = current.clone();
        committed.state = TierDeleteJournalState::Committed;
        if !fences_current() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::WouldBlock,
                "dispatched tier delete journal fence changed before commit",
            ));
        }
        let commit = save_config_if_match_fenced(
            api.clone(),
            &tier_delete_journal_object_name(&committed),
            encode_tier_delete_journal_entry(&committed).map_err(std::io::Error::other)?,
            &etag,
            &fences_current,
        )
        .await;
        if !fences_current() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::WouldBlock,
                "dispatched tier delete journal fence changed during commit; durable state retained",
            ));
        }
        commit.map_err(std::io::Error::other)?;
        drop(guards);
        drop(lease);
        drop(bucket_guard);
        // The journal CAS is complete, but manifest completion belongs exclusively
        // to the coordinator with its operation lock and bucket WRITE fence.
        Err(std::io::Error::new(
            std::io::ErrorKind::WouldBlock,
            "committed tier delete journal waits for manifest coordinator completion",
        ))
    })
}

fn journal_remote_fences_current(
    bucket_guard: &rustfs_lock::NamespaceLockGuard,
    guards: &[crate::store::ObjectLockDiagGuard],
    lease: &crate::services::tier::tier::TierOperationLease,
    fleet_proof: &TierDeleteJournalFleetProofToken,
    manifest: &TierDeleteDispatchManifest,
) -> bool {
    !bucket_guard.is_lock_lost()
        && guards.iter().all(|guard| !guard.is_lock_lost())
        && lease.is_current_generation()
        && tier_delete_journal_fleet_proof_matches(fleet_proof)
        && tier_delete_journal_topology_generation(fleet_proof) == manifest.topology_generation
}

fn process_committed_v6_journal(
    api: Arc<ECStore>,
    current: Jentry,
    etag: String,
    manifest: TierDeleteDispatchManifest,
) -> BoxFuture<'static, std::io::Result<()>> {
    Box::pin(async move {
        if manifest.state != TierDeleteDispatchManifestState::Completed {
            return Err(std::io::Error::new(
                std::io::ErrorKind::WouldBlock,
                "committed tier delete journal waits for its completed manifest",
            ));
        }
        let fleet_proof = acquire_matching_manifest_fleet_proof(&manifest)?;
        let source = current
            .source
            .as_ref()
            .filter(|source| source.has_stable_identity())
            .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::InvalidData, "v6 journal has no stable source identity"))?;
        let bucket_guard = api
            .acquire_bucket_lifecycle_read_lock(&source.bucket)
            .await
            .map_err(std::io::Error::other)?;
        let backend_identity = current
            .backend_identity
            .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::InvalidData, "v6 journal has no backend identity"))?;
        let lease = TierConfigMgr::acquire_operation_lease_for_backend_identity(
            &api.tier_config_mgr(),
            &current.tier_name,
            backend_identity,
        )
        .await
        .map_err(std::io::Error::other)?;
        let (present, guards) = tier_delete_has_durable_source_or_free_version(&api, source, &current).await?;
        let fences_current = || journal_remote_fences_current(&bucket_guard, &guards, &lease, &fleet_proof, &manifest);
        if present || !fences_current() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::WouldBlock,
                "committed tier delete journal has a durable source owner or invalid fence",
            ));
        }
        record_tier_delete_journal_progress_fenced(
            api.clone(),
            &tier_delete_journal_object_name(&current),
            &current,
            &fences_current,
        )
        .await
        .map_err(std::io::Error::other)?;

        let remote_delete = async {
            if current.version_id_exact {
                delete_confirmed_transition_candidate_exact_with_lease_idempotent(&current.obj_name, &current.version_id, &lease)
                    .await
            } else {
                delete_object_from_remote_tier_with_lease_idempotent(&current.obj_name, &current.version_id, &lease, false).await
            }
        };
        tokio::time::timeout(TIER_DELETE_REMOTE_DEADLINE, remote_delete)
            .await
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut, "remote tier delete exceeded its deadline"))??;
        if !fences_current() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::WouldBlock,
                "tier delete fence changed after remote deletion; durable journal retained",
            ));
        }
        let path = tier_delete_journal_object_name(&current);
        let (observed, observed_etag) = read_tier_delete_journal_with_etag(api.clone(), &path)
            .await
            .map_err(std::io::Error::other)?
            .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::NotFound, "committed journal disappeared"))?;
        if observed_etag != etag
            || observed.state != TierDeleteJournalState::Committed
            || !same_tier_delete_journal_identity(&observed, &current)
        {
            return Err(std::io::Error::new(
                std::io::ErrorKind::WouldBlock,
                "committed tier delete journal changed during remote deletion",
            ));
        }
        if !fences_current() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::WouldBlock,
                "tier delete fence changed before committed journal cleanup; durable journal retained",
            ));
        }
        let observed_data = encode_tier_delete_journal_entry(&observed).map_err(std::io::Error::other)?;
        match delete_durable_config_if_match(api.clone(), &path, &observed_data, &observed_etag, &fences_current).await {
            Ok(()) | Err(Error::ConfigNotFound) => {}
            Err(err) => return Err(std::io::Error::other(err)),
        }
        if !fences_current() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::WouldBlock,
                "tier delete fence changed during committed journal cleanup",
            ));
        }
        drop(guards);
        drop(lease);
        drop(bucket_guard);
        // Completed manifest GC belongs to the manifest coordinator so a stale
        // journal worker cannot erase the last durable operation record.
        Ok(())
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TierDeleteDispatchManifestRecoveryOutcome {
    Advanced,
    Deleted,
    Retained,
}

fn parent_recovery_fences_current(
    bucket_guard: &rustfs_lock::NamespaceLockGuard,
    operation_guard: &rustfs_lock::NamespaceLockGuard,
    fleet_proof: &TierDeleteJournalFleetProofToken,
    parent: &TierDeleteDispatchParent,
    cancel_token: Option<&CancellationToken>,
) -> bool {
    cancel_token.is_none_or(|token| !token.is_cancelled())
        && !bucket_guard.is_lock_lost()
        && !operation_guard.is_lock_lost()
        && tier_delete_journal_fleet_proof_matches(fleet_proof)
        && tier_delete_journal_topology_generation(fleet_proof) == parent.topology_generation
}

fn delete_tier_delete_dispatch_parent_if_match_confirmed<'a>(
    api: Arc<ECStore>,
    parent_name: &'a str,
    parent: &'a TierDeleteDispatchParent,
    etag: &'a str,
    fences_current: &'a (impl Fn() -> bool + Sync),
) -> BoxFuture<'a, Result<()>> {
    Box::pin(async move {
        let data = encode_tier_delete_dispatch_parent(parent)?;
        let delete = delete_durable_config_if_match(api.clone(), parent_name, &data, etag, fences_current).await;
        let observed = read_tier_delete_dispatch_record(api.clone(), parent_name).await?;
        if !fences_current() {
            return Err(Error::other("tier delete dispatch parent recovery fence changed during deletion"));
        }
        match observed {
            None => Ok(()),
            Some((TierDeleteDispatchRecord::Parent(observed), _)) => {
                let observed_data = encode_tier_delete_dispatch_parent(&observed)?;
                if api
                    .durable_ilm_terminal_receipt_covers_active_source(parent_name, &observed_data)
                    .await?
                {
                    Ok(())
                } else {
                    Err(Error::other_with_context(
                        "tier delete dispatch parent changed during deletion",
                        format!("observed {:?}, delete result {:?}", observed.state, delete.as_ref().err()),
                    ))
                }
            }
            Some((TierDeleteDispatchRecord::Manifest(_), _)) => {
                Err(Error::other("tier delete dispatch parent was replaced during deletion"))
            }
        }
    })
}

fn process_tier_delete_dispatch_parent<'a>(
    api: Arc<ECStore>,
    parent_name: &'a str,
    observed_before_lock: &'a TierDeleteDispatchParent,
    cancel_token: Option<&'a CancellationToken>,
) -> BoxFuture<'a, Result<TierDeleteDispatchManifestRecoveryOutcome>> {
    Box::pin(async move {
        if cancel_token.is_some_and(CancellationToken::is_cancelled) {
            return Ok(TierDeleteDispatchManifestRecoveryOutcome::Retained);
        }
        let fleet_proof = acquire_tier_delete_journal_fleet_proof()
            .ok_or_else(|| Error::other("tier delete chunk parent fleet capability is unavailable"))?;
        if tier_delete_journal_topology_generation(&fleet_proof) != observed_before_lock.topology_generation {
            return Err(Error::other("tier delete chunk parent topology generation changed"));
        }
        // Background lock order matches the request path: bucket lifecycle WRITE
        // precedes the parent operation lock. This path never takes a child lock.
        let bucket_guard = api.acquire_bucket_lifecycle_write_lock(&observed_before_lock.bucket).await?;
        let operation_lock = api
            .new_ns_lock(RUSTFS_META_BUCKET, &tier_delete_dispatch_operation_lock_name(parent_name))
            .await?;
        let operation_guard = operation_lock
            .get_write_lock(crate::set_disk::get_lock_acquire_timeout())
            .await?;
        let (parent, etag) = match read_tier_delete_dispatch_record(api.clone(), parent_name).await? {
            Some((TierDeleteDispatchRecord::Parent(parent), etag)) => (parent, etag),
            Some((TierDeleteDispatchRecord::Manifest(_), _)) => {
                return Err(Error::other("tier delete chunk parent was replaced by a legacy manifest"));
            }
            None => return Err(Error::ConfigNotFound),
        };
        if parent.operation_id != observed_before_lock.operation_id
            || parent.bucket != observed_before_lock.bucket
            || !parent_recovery_fences_current(&bucket_guard, &operation_guard, &fleet_proof, &parent, cancel_token)
        {
            return Err(Error::other("tier delete chunk parent recovery fence changed"));
        }
        let fences_current =
            || parent_recovery_fences_current(&bucket_guard, &operation_guard, &fleet_proof, &parent, cancel_token);
        record_tier_delete_dispatch_parent_progress_fenced(api.clone(), parent_name, &parent, &fences_current).await?;
        if parent.state == TierDeleteDispatchParentState::Completed {
            delete_tier_delete_dispatch_parent_if_match_confirmed(api, parent_name, &parent, &etag, &fences_current).await?;
            return Ok(TierDeleteDispatchManifestRecoveryOutcome::Deleted);
        }
        let Some(binding) = parent.active_chunk.clone() else {
            return Ok(TierDeleteDispatchManifestRecoveryOutcome::Retained);
        };
        let child = read_tier_delete_dispatch_manifest(api.clone(), &binding.manifest_object).await?;
        let Some((child, _)) = child else {
            if !tier_delete_dispatch_chunk_journal_namespace_empty(api.clone(), binding.operation_id).await? {
                return Ok(TierDeleteDispatchManifestRecoveryOutcome::Retained);
            }
            let mut next = parent.clone();
            next.revision = next
                .revision
                .checked_add(1)
                .ok_or_else(|| Error::other("tier delete chunk parent revision overflow"))?;
            next.active_chunk = None;
            cas_tier_delete_dispatch_parent(api, parent_name, &parent, &etag, &next, &fences_current).await?;
            return Ok(TierDeleteDispatchManifestRecoveryOutcome::Advanced);
        };
        if !tier_delete_dispatch_child_matches_parent(&parent, &binding, &child) {
            return Err(Error::other("tier delete chunk parent child binding changed during recovery"));
        }
        if child.state != TierDeleteDispatchManifestState::Completed {
            return Ok(TierDeleteDispatchManifestRecoveryOutcome::Retained);
        }
        let mut next = parent.clone();
        next.revision = next
            .revision
            .checked_add(1)
            .ok_or_else(|| Error::other("tier delete chunk parent revision overflow"))?;
        next.next_chunk_sequence = next
            .next_chunk_sequence
            .checked_add(1)
            .ok_or_else(|| Error::other("tier delete chunk parent sequence overflow"))?;
        next.completed_journal_count = next
            .completed_journal_count
            .checked_add(binding.journal_count)
            .ok_or_else(|| Error::other("tier delete chunk parent journal count overflow"))?;
        next.active_chunk = None;
        cas_tier_delete_dispatch_parent(api, parent_name, &parent, &etag, &next, &fences_current).await?;
        Ok(TierDeleteDispatchManifestRecoveryOutcome::Advanced)
    })
}

fn manifest_recovery_fences_current(
    bucket_guard: &rustfs_lock::NamespaceLockGuard,
    operation_guard: &rustfs_lock::NamespaceLockGuard,
    fleet_proof: &TierDeleteJournalFleetProofToken,
    manifest: &TierDeleteDispatchManifest,
    cancel_token: Option<&CancellationToken>,
) -> bool {
    cancel_token.is_none_or(|token| !token.is_cancelled())
        && !bucket_guard.is_lock_lost()
        && !operation_guard.is_lock_lost()
        && tier_delete_journal_fleet_proof_matches(fleet_proof)
        && tier_delete_journal_topology_generation(fleet_proof) == manifest.topology_generation
}

fn cas_tier_delete_dispatch_manifest_state<'a>(
    api: Arc<ECStore>,
    manifest_name: &'a str,
    expected: &'a TierDeleteDispatchManifest,
    expected_etag: &'a str,
    next_state: TierDeleteDispatchManifestState,
    fences_current: &'a (impl Fn() -> bool + Sync),
) -> BoxFuture<'a, Result<(TierDeleteDispatchManifest, String)>> {
    Box::pin(async move {
        if !fences_current() {
            return Err(Error::other(
                "tier delete dispatch manifest recovery fence changed before state transition",
            ));
        }
        let mut next = expected.clone();
        next.state = next_state;
        let write = save_config_if_match_fenced(
            api.clone(),
            manifest_name,
            encode_tier_delete_dispatch_manifest(&next)?,
            expected_etag,
            fences_current,
        )
        .await;
        if write.as_ref().is_err_and(is_decommission_checkpoint_targets_incomplete) {
            return Err(write.expect_err("the decommission checkpoint result should remain an error"));
        }
        let observed = read_tier_delete_dispatch_manifest(api.clone(), manifest_name).await?;
        if !fences_current() {
            return Err(Error::other(
                "tier delete dispatch manifest recovery fence changed during state transition",
            ));
        }
        match observed {
            Some((observed, etag)) if observed == next => Ok((observed, etag)),
            _ => match write {
                Ok(()) | Err(Error::PreconditionFailed) => {
                    Err(Error::other("tier delete dispatch manifest changed during state transition"))
                }
                Err(err) => Err(err),
            },
        }
    })
}

fn delete_tier_delete_dispatch_manifest_if_match_confirmed<'a>(
    api: Arc<ECStore>,
    manifest_name: &'a str,
    manifest: &'a TierDeleteDispatchManifest,
    etag: &'a str,
    fences_current: &'a (impl Fn() -> bool + Sync),
) -> BoxFuture<'a, Result<()>> {
    Box::pin(async move {
        if !fences_current() {
            return Err(Error::other("tier delete dispatch manifest recovery fence changed before deletion"));
        }
        let data = encode_tier_delete_dispatch_manifest(manifest)?;
        let delete = delete_durable_config_if_match(api.clone(), manifest_name, &data, etag, fences_current).await;
        let observed = read_tier_delete_dispatch_manifest(api.clone(), manifest_name).await?;
        if !fences_current() {
            return Err(Error::other("tier delete dispatch manifest recovery fence changed during deletion"));
        }
        match observed {
            None => Ok(()),
            Some((observed, _)) => {
                let observed_data = encode_tier_delete_dispatch_manifest(&observed)?;
                if api
                    .durable_ilm_terminal_receipt_covers_active_source(manifest_name, &observed_data)
                    .await?
                {
                    Ok(())
                } else {
                    Err(Error::other_with_context(
                        "tier delete dispatch manifest changed during deletion",
                        format!("observed {:?}, delete result {:?}", observed.state, delete.as_ref().err()),
                    ))
                }
            }
        }
    })
}

/// Child manifests share the dispatch-record namespace with the legacy/root
/// manifest and are therefore returned by the same recovery listing.  A child
/// that is still bound by an active chunk parent must remain available until
/// the parent records the child completion and advances its sequence/count.
/// The bucket lifecycle WRITE lock held by the caller serializes this check
/// with request-side parent inspection/progress, so no parent lock nesting is
/// needed here.
fn child_dispatch_manifest_is_bound_to_active_parent<'a>(
    api: Arc<ECStore>,
    manifest_name: &'a str,
    manifest: &'a TierDeleteDispatchManifest,
) -> BoxFuture<'a, Result<bool>> {
    Box::pin(async move {
        let parent_name =
            tier_delete_dispatch_manifest_object_name(&manifest.bucket, manifest.bucket_incarnation, &manifest.prefix);
        if parent_name == manifest_name {
            return Ok(false);
        }
        let Some((record, _)) = read_tier_delete_dispatch_record(api, &parent_name).await? else {
            return Ok(false);
        };
        let TierDeleteDispatchRecord::Parent(parent) = record else {
            return Err(Error::other("tier delete child exists beside a legacy root manifest"));
        };
        if parent.bucket != manifest.bucket
            || parent.bucket_incarnation != manifest.bucket_incarnation
            || parent.prefix != manifest.prefix
            || parent.topology_generation != manifest.topology_generation
        {
            return Err(Error::other("tier delete child parent identity changed during recovery"));
        }
        let Some(binding) = parent.active_chunk.as_ref() else {
            return Ok(false);
        };
        if binding.manifest_object != manifest_name {
            return Ok(false);
        }
        if parent.state != TierDeleteDispatchParentState::Active
            || !tier_delete_dispatch_child_matches_parent(&parent, binding, manifest)
        {
            return Err(Error::other("tier delete child binding is inconsistent during recovery"));
        }
        Ok(true)
    })
}

fn authorized_dispatch_all_committed<'a>(
    api: Arc<ECStore>,
    manifest_object: &'a str,
    manifest: &'a TierDeleteDispatchManifest,
    fences_current: &'a (impl Fn() -> bool + Sync),
) -> BoxFuture<'a, Result<bool>> {
    Box::pin(async move {
        ensure_tier_delete_dispatch_member_scan_fence(fences_current)?;
        let stopped = Arc::new(AtomicBool::new(false));
        let make_read = |name: String| {
            let api = api.clone();
            let stopped = stopped.clone();
            async move {
                if stopped.load(Ordering::Acquire) {
                    return Ok::<_, Error>(TierDeleteJournalState::Committed);
                }
                let result = async {
                    ensure_tier_delete_dispatch_member_scan_fence(fences_current)?;
                    #[cfg(all(test, feature = "test-util"))]
                    let _test_permit =
                        tier_delete_dispatch_member_read_test_hook(TierDeleteDispatchMemberReadTestStage::Authorized).await;
                    ensure_tier_delete_dispatch_member_scan_fence(fences_current)?;
                    let observed = read_tier_delete_journal_with_etag(api.clone(), &name).await?;
                    ensure_tier_delete_dispatch_member_scan_fence(fences_current)?;
                    let (entry, _) = observed
                        .ok_or_else(|| Error::other("authorized tier delete dispatch manifest references a missing journal"))?;
                    validate_bound_journal(manifest, manifest_object, &name, &entry)?;
                    #[cfg(all(test, feature = "test-util"))]
                    tier_delete_dispatch_authorized_progress_test_observed();
                    record_tier_delete_journal_progress_fenced(api, &name, &entry, fences_current).await?;
                    Ok(entry.state)
                }
                .await;
                if result.is_err() {
                    stopped.store(true, Ordering::Release);
                }
                result
            }
        };
        let mut next = 0;
        let mut reads = futures::stream::FuturesUnordered::new();
        while next < manifest.journal_names.len() && reads.len() < TIER_DELETE_DISPATCH_MEMBER_READ_CONCURRENCY {
            reads.push(make_read(manifest.journal_names[next].clone()));
            next += 1;
        }
        let mut all_committed = true;
        let mut first_error = None;
        while let Some(result) = reads.next().await {
            match result {
                Ok(TierDeleteJournalState::Committed) => {}
                Ok(TierDeleteJournalState::Dispatched) => all_committed = false,
                Ok(TierDeleteJournalState::Prepared) if first_error.is_none() => {
                    first_error = Some(Error::other(
                        "authorized tier delete dispatch contains a journal that was never dispatched",
                    ));
                }
                Ok(TierDeleteJournalState::Prepared) => {}
                Err(err) if first_error.is_none() => first_error = Some(err),
                Err(_) => {}
            }
            if first_error.is_some() {
                stopped.store(true, Ordering::Release);
            } else if !stopped.load(Ordering::Acquire) {
                if let Err(err) = ensure_tier_delete_dispatch_member_scan_fence(fences_current) {
                    stopped.store(true, Ordering::Release);
                    first_error = Some(err);
                } else if next < manifest.journal_names.len() {
                    reads.push(make_read(manifest.journal_names[next].clone()));
                    next += 1;
                }
            }
        }
        match first_error {
            Some(err) => Err(err),
            None => Ok(all_committed),
        }
    })
}

fn completed_dispatch_has_present_journal<'a>(
    api: Arc<ECStore>,
    manifest_object: &'a str,
    manifest: &'a TierDeleteDispatchManifest,
    fences_current: &'a (impl Fn() -> bool + Sync),
) -> BoxFuture<'a, Result<bool>> {
    Box::pin(async move {
        for chunk in manifest.journal_names.chunks(TIER_DELETE_DISPATCH_MEMBER_READ_CONCURRENCY) {
            ensure_tier_delete_dispatch_member_scan_fence(fences_current)?;
            let stopped = Arc::new(AtomicBool::new(false));
            let mut reads = futures::stream::iter(chunk.iter().cloned().map(|name| {
                let api = api.clone();
                let stopped = stopped.clone();
                async move {
                    if stopped.load(Ordering::Acquire) {
                        return Ok::<_, Error>(None);
                    }
                    let result = async {
                        ensure_tier_delete_dispatch_member_scan_fence(fences_current)?;
                        #[cfg(all(test, feature = "test-util"))]
                        let _test_permit =
                            tier_delete_dispatch_member_read_test_hook(TierDeleteDispatchMemberReadTestStage::Completed).await;
                        ensure_tier_delete_dispatch_member_scan_fence(fences_current)?;
                        let observed = read_tier_delete_journal_with_etag(api, &name).await?;
                        ensure_tier_delete_dispatch_member_scan_fence(fences_current)?;
                        let Some((entry, _)) = observed else {
                            return Ok(None);
                        };
                        validate_bound_journal(manifest, manifest_object, &name, &entry)?;
                        if entry.state != TierDeleteJournalState::Committed {
                            return Err(Error::other("completed tier delete dispatch contains an uncommitted journal"));
                        }
                        Ok(Some((name, entry)))
                    }
                    .await;
                    if result.is_err() {
                        stopped.store(true, Ordering::Release);
                    }
                    result
                }
            }))
            .buffer_unordered(TIER_DELETE_DISPATCH_MEMBER_READ_CONCURRENCY);
            let mut present = None;
            let mut first_error = None;
            while let Some(result) = reads.next().await {
                match result {
                    Ok(Some(found)) if present.is_none() => present = Some(found),
                    Ok(_) => {}
                    Err(err) if first_error.is_none() => first_error = Some(err),
                    Err(_) => {}
                }
            }
            if let Some(err) = first_error {
                return Err(err);
            }
            ensure_tier_delete_dispatch_member_scan_fence(fences_current)?;
            if let Some((name, entry)) = present {
                record_tier_delete_journal_progress_fenced(api.clone(), &name, &entry, fences_current).await?;
                return Ok(true);
            }
        }
        Ok(false)
    })
}

fn process_tier_delete_dispatch_manifest<'a>(
    api: Arc<ECStore>,
    manifest_name: &'a str,
    observed_before_lock: &'a TierDeleteDispatchManifest,
    cancel_token: Option<&'a CancellationToken>,
) -> BoxFuture<'a, Result<TierDeleteDispatchManifestRecoveryOutcome>> {
    Box::pin(async move {
        if cancel_token.is_some_and(CancellationToken::is_cancelled) {
            return Ok(TierDeleteDispatchManifestRecoveryOutcome::Retained);
        }
        // A stale/missing capability may inspect records but must never mutate or
        // delete v6 evidence. The same proof is revalidated at every write edge.
        let fleet_proof = acquire_matching_manifest_fleet_proof(observed_before_lock).map_err(Error::other)?;
        let bucket_guard = api.acquire_bucket_lifecycle_write_lock(&observed_before_lock.bucket).await?;
        if cancel_token.is_some_and(CancellationToken::is_cancelled) {
            return Ok(TierDeleteDispatchManifestRecoveryOutcome::Retained);
        }
        let operation_lock = api
            .new_ns_lock(RUSTFS_META_BUCKET, &tier_delete_dispatch_operation_lock_name(manifest_name))
            .await?;
        let operation_guard = operation_lock
            .get_write_lock(crate::set_disk::get_lock_acquire_timeout())
            .await?;
        let (mut current, mut etag) = read_tier_delete_dispatch_manifest(api.clone(), manifest_name)
            .await?
            .ok_or_else(|| Error::ConfigNotFound)?;
        if current.bucket != observed_before_lock.bucket
            || !manifest_recovery_fences_current(&bucket_guard, &operation_guard, &fleet_proof, &current, cancel_token)
        {
            if cancel_token.is_some_and(CancellationToken::is_cancelled) {
                return Ok(TierDeleteDispatchManifestRecoveryOutcome::Retained);
            }
            return Err(Error::other("tier delete dispatch manifest recovery fence changed"));
        }
        let child_bound_to_active_parent =
            child_dispatch_manifest_is_bound_to_active_parent(api.clone(), manifest_name, &current).await?;
        {
            let fences_current =
                || manifest_recovery_fences_current(&bucket_guard, &operation_guard, &fleet_proof, &current, cancel_token);
            // A prior target PUT may have committed before its temporary capacity
            // progress save. When recovery observes that checkpoint as current,
            // no state CAS is left to trigger the normal already-committed path;
            // reconcile the exact deterministic intent before any later journal
            // mutation can be admitted.
            let current_data = encode_tier_delete_dispatch_manifest(&current)?;
            let _ =
                save_decommission_manifest_checkpoint_if_match(api.clone(), manifest_name, &current_data, &etag, &fences_current)
                    .await?;
            record_tier_delete_dispatch_manifest_progress_fenced(api.clone(), manifest_name, &current, &fences_current).await?;
        }

        if current.state == TierDeleteDispatchManifestState::Preparing {
            let next = {
                let fences_current =
                    || manifest_recovery_fences_current(&bucket_guard, &operation_guard, &fleet_proof, &current, cancel_token);
                cas_tier_delete_dispatch_manifest_state(
                    api.clone(),
                    manifest_name,
                    &current,
                    &etag,
                    TierDeleteDispatchManifestState::Aborting,
                    &fences_current,
                )
                .await?
            };
            (current, etag) = next;
        }

        if matches!(
            current.state,
            TierDeleteDispatchManifestState::Aborting | TierDeleteDispatchManifestState::Aborted
        ) {
            {
                let fences_current =
                    || manifest_recovery_fences_current(&bucket_guard, &operation_guard, &fleet_proof, &current, cancel_token);
                delete_staged_dispatch_journal_set(api.clone(), manifest_name, &current, &fences_current).await?;
            }
            if current.state == TierDeleteDispatchManifestState::Aborting {
                let next = {
                    let fences_current = || {
                        manifest_recovery_fences_current(&bucket_guard, &operation_guard, &fleet_proof, &current, cancel_token)
                    };
                    cas_tier_delete_dispatch_manifest_state(
                        api.clone(),
                        manifest_name,
                        &current,
                        &etag,
                        TierDeleteDispatchManifestState::Aborted,
                        &fences_current,
                    )
                    .await?
                };
                (current, etag) = next;
            }
            if !manifest_recovery_fences_current(&bucket_guard, &operation_guard, &fleet_proof, &current, cancel_token) {
                if cancel_token.is_some_and(CancellationToken::is_cancelled) {
                    return Ok(TierDeleteDispatchManifestRecoveryOutcome::Retained);
                }
                return Err(Error::other("tier delete dispatch manifest recovery fence changed"));
            }
            validate_staged_dispatch_journal_set(api.clone(), manifest_name, &current, &|| {
                manifest_recovery_fences_current(&bucket_guard, &operation_guard, &fleet_proof, &current, cancel_token)
            })
            .await?;
            let fences_current =
                || manifest_recovery_fences_current(&bucket_guard, &operation_guard, &fleet_proof, &current, cancel_token);
            delete_tier_delete_dispatch_manifest_if_match_confirmed(api, manifest_name, &current, &etag, &fences_current).await?;
            return Ok(TierDeleteDispatchManifestRecoveryOutcome::Deleted);
        }

        if current.state == TierDeleteDispatchManifestState::DispatchAuthorized {
            let fences_current =
                || manifest_recovery_fences_current(&bucket_guard, &operation_guard, &fleet_proof, &current, cancel_token);
            if !authorized_dispatch_all_committed(api.clone(), manifest_name, &current, &fences_current).await? {
                return Ok(TierDeleteDispatchManifestRecoveryOutcome::Retained);
            }
            let next = {
                let fences_current =
                    || manifest_recovery_fences_current(&bucket_guard, &operation_guard, &fleet_proof, &current, cancel_token);
                cas_tier_delete_dispatch_manifest_state(
                    api.clone(),
                    manifest_name,
                    &current,
                    &etag,
                    TierDeleteDispatchManifestState::Completed,
                    &fences_current,
                )
                .await?
            };
            (current, etag) = next;
            if !current.journal_names.is_empty() {
                return Ok(TierDeleteDispatchManifestRecoveryOutcome::Advanced);
            }
        }

        if current.state != TierDeleteDispatchManifestState::Completed {
            return Err(Error::other("tier delete dispatch manifest has an unsupported recovery state"));
        }
        let fences_current =
            || manifest_recovery_fences_current(&bucket_guard, &operation_guard, &fleet_proof, &current, cancel_token);
        if completed_dispatch_has_present_journal(api.clone(), manifest_name, &current, &fences_current).await? {
            return Ok(TierDeleteDispatchManifestRecoveryOutcome::Retained);
        }
        if child_bound_to_active_parent {
            // The parent must observe the completed child and durably add its
            // journal count before the child record can be removed.  Otherwise a
            // concurrent child recovery could erase the only evidence needed to
            // advance the parent's sequence.
            return Ok(TierDeleteDispatchManifestRecoveryOutcome::Retained);
        }
        if !manifest_recovery_fences_current(&bucket_guard, &operation_guard, &fleet_proof, &current, cancel_token) {
            if cancel_token.is_some_and(CancellationToken::is_cancelled) {
                return Ok(TierDeleteDispatchManifestRecoveryOutcome::Retained);
            }
            return Err(Error::other("tier delete dispatch manifest recovery fence changed"));
        }
        delete_tier_delete_dispatch_manifest_if_match_confirmed(api, manifest_name, &current, &etag, &fences_current).await?;
        Ok(TierDeleteDispatchManifestRecoveryOutcome::Deleted)
    })
}

#[cfg(all(test, feature = "test-util"))]
pub(crate) async fn recover_test_tier_delete_dispatch_manifest(api: Arc<ECStore>, manifest_name: &str) -> Result<()> {
    let (manifest, _) = read_tier_delete_dispatch_manifest(api.clone(), manifest_name)
        .await?
        .ok_or(Error::ConfigNotFound)?;
    process_tier_delete_dispatch_manifest(api, manifest_name, &manifest, None)
        .await
        .map(|_| ())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TierDeleteDispatchManifestScanOutcome {
    Advanced,
    Deleted,
    Retained,
    Converged,
    Failed,
}

type TierDeleteDispatchManifestRecoveryKey = (uuid::Uuid, String);

#[derive(Default)]
struct TierDeleteDispatchManifestRecoveryRegistry {
    keys: HashSet<TierDeleteDispatchManifestRecoveryKey>,
    active_by_store: HashMap<uuid::Uuid, usize>,
    aborted_by_store: HashMap<uuid::Uuid, VecDeque<(String, Weak<ECStore>)>>,
}

impl TierDeleteDispatchManifestRecoveryRegistry {
    fn try_acquire(&mut self, key: &TierDeleteDispatchManifestRecoveryKey) -> bool {
        if self.keys.contains(key)
            || self.active_by_store.get(&key.0).copied().unwrap_or_default() >= TIER_DELETE_DISPATCH_MANIFEST_RECOVERY_CONCURRENCY
        {
            return false;
        }
        self.keys.insert(key.clone());
        *self.active_by_store.entry(key.0).or_default() += 1;
        true
    }

    fn defer_aborted(&mut self, store_id: uuid::Uuid, object_name: String, api: Weak<ECStore>) {
        let pending = self.aborted_by_store.entry(store_id).or_default();
        if pending.len() < DEFAULT_TIER_DELETE_JOURNAL_RECOVERY_LIMIT && !pending.iter().any(|(name, _)| name == &object_name) {
            pending.push_back((object_name, api));
        }
    }
}

static TIER_DELETE_DISPATCH_MANIFEST_RECOVERIES: OnceLock<Mutex<TierDeleteDispatchManifestRecoveryRegistry>> = OnceLock::new();

struct TierDeleteDispatchManifestRecoveryGuard {
    key: TierDeleteDispatchManifestRecoveryKey,
}

impl TierDeleteDispatchManifestRecoveryGuard {
    fn try_acquire(store_id: uuid::Uuid, object_name: &str) -> Option<Self> {
        let key = (store_id, object_name.to_string());
        let mut recoveries = TIER_DELETE_DISPATCH_MANIFEST_RECOVERIES
            .get_or_init(|| Mutex::new(TierDeleteDispatchManifestRecoveryRegistry::default()))
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        recoveries.try_acquire(&key).then(|| Self { key })
    }

    fn try_acquire_or_defer_aborted(api: &Arc<ECStore>, object_name: String) -> Option<Self> {
        let key = (api.id, object_name.clone());
        let mut recoveries = TIER_DELETE_DISPATCH_MANIFEST_RECOVERIES
            .get_or_init(|| Mutex::new(TierDeleteDispatchManifestRecoveryRegistry::default()))
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if recoveries.try_acquire(&key) {
            return Some(Self { key });
        }
        if recoveries.keys.contains(&key) {
            return None;
        }
        // A follower has no periodic sweep to consume its local wake. Keep at
        // most one page of exact names, with no permit/operation-lock waiters;
        // a completing worker transfers its slot directly to a pending retry.
        // Overflow remains durable and is discovered by the cluster sweep.
        recoveries.defer_aborted(api.id, object_name, Arc::downgrade(api));
        None
    }
}

impl Drop for TierDeleteDispatchManifestRecoveryGuard {
    fn drop(&mut self) {
        let mut recoveries = TIER_DELETE_DISPATCH_MANIFEST_RECOVERIES
            .get_or_init(|| Mutex::new(TierDeleteDispatchManifestRecoveryRegistry::default()))
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !recoveries.keys.remove(&self.key) {
            return;
        }
        let store_id = self.key.0;
        let remove_store = if let Some(active) = recoveries.active_by_store.get_mut(&store_id) {
            *active = active.saturating_sub(1);
            *active == 0
        } else {
            false
        };
        if remove_store {
            recoveries.active_by_store.remove(&store_id);
        }
        let next = loop {
            let Some(pending) = recoveries.aborted_by_store.get_mut(&store_id) else {
                break None;
            };
            let item = pending.pop_front();
            if pending.is_empty() {
                recoveries.aborted_by_store.remove(&store_id);
            }
            let Some((object_name, api)) = item else {
                break None;
            };
            let Some(api) = api.upgrade() else {
                continue;
            };
            if api.ctx.background_cancel_token().is_some_and(|cancel| cancel.is_cancelled()) {
                continue;
            }
            if tokio::runtime::Handle::try_current().is_err() {
                recoveries.aborted_by_store.remove(&store_id);
                break None;
            }
            let key = (store_id, object_name.clone());
            if recoveries.try_acquire(&key) {
                break Some((api, object_name, Self { key }));
            }
        };
        // Admission and slot transfer are atomic. Never spawn while holding the
        // registry lock: the new task may finish and drop its guard immediately.
        drop(recoveries);
        if let Some((api, object_name, guard)) = next {
            drop(spawn_tier_delete_dispatch_manifest_recovery(api, object_name, guard));
        }
    }
}

fn spawn_tier_delete_dispatch_manifest_recovery(
    api: Arc<ECStore>,
    object_name: String,
    guard: TierDeleteDispatchManifestRecoveryGuard,
) -> tokio::task::JoinHandle<TierDeleteDispatchManifestScanOutcome> {
    let cancel_token = api.ctx.background_cancel_token();
    tokio::spawn(async move {
        let _guard = guard;
        // Cancellation fences admission; in-flight mutations drain while their
        // operation/fleet guards and the bounded registry slot remain owned.
        recover_tier_delete_dispatch_manifest_object(api, object_name, cancel_token).await
    })
}

fn recover_tier_delete_dispatch_manifest_object(
    api: Arc<ECStore>,
    object_name: String,
    cancel_token: Option<CancellationToken>,
) -> BoxFuture<'static, TierDeleteDispatchManifestScanOutcome> {
    Box::pin(async move {
        if cancel_token.as_ref().is_some_and(CancellationToken::is_cancelled) {
            return TierDeleteDispatchManifestScanOutcome::Retained;
        }
        let data = match config_boundary::read_config(api.clone(), &object_name).await {
            Ok(data) => data,
            Err(Error::ConfigNotFound) | Err(Error::FileNotFound) => {
                return TierDeleteDispatchManifestScanOutcome::Converged;
            }
            Err(err) => {
                warn!(
                    event = EVENT_LIFECYCLE_TIER_DELETE_JOURNAL,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_LIFECYCLE,
                    manifest_object = %object_name,
                    error = ?err,
                    "Failed to read tier delete dispatch manifest"
                );
                return TierDeleteDispatchManifestScanOutcome::Failed;
            }
        };
        let record = match decode_tier_delete_dispatch_record(&data, &object_name) {
            Ok(record) => record,
            Err(err) => {
                warn!(
                    event = EVENT_LIFECYCLE_TIER_DELETE_JOURNAL,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_LIFECYCLE,
                    manifest_object = %object_name,
                    error = ?err,
                    "Invalid tier delete dispatch record is quarantined"
                );
                return TierDeleteDispatchManifestScanOutcome::Failed;
            }
        };
        let operation_id = match &record {
            TierDeleteDispatchRecord::Manifest(manifest) => manifest.operation_id,
            TierDeleteDispatchRecord::Parent(parent) => parent.operation_id,
        };
        match api
            .durable_ilm_terminal_receipt_covers_active_source(&object_name, &data)
            .await
        {
            Ok(true) => {
                // The remaining copy is the decommission source checkpoint. Its
                // target-side terminal receipt makes the logical operation
                // complete; only decommission verification may remove it.
                return TierDeleteDispatchManifestScanOutcome::Retained;
            }
            Ok(false) => {}
            Err(err) => {
                debug!(
                    event = EVENT_LIFECYCLE_TIER_DELETE_JOURNAL,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_LIFECYCLE,
                    manifest_object = %object_name,
                    operation_id = %operation_id,
                    error = ?err,
                    "Tier delete dispatch terminal source proof will retry later"
                );
                return TierDeleteDispatchManifestScanOutcome::Failed;
            }
        }
        let state = match &record {
            TierDeleteDispatchRecord::Manifest(manifest) => format!("{:?}", manifest.state),
            TierDeleteDispatchRecord::Parent(parent) => format!("parent::{:?}", parent.state),
        };
        let result = match &record {
            TierDeleteDispatchRecord::Manifest(manifest) => {
                process_tier_delete_dispatch_manifest(api, &object_name, manifest, cancel_token.as_ref()).await
            }
            TierDeleteDispatchRecord::Parent(parent) => {
                process_tier_delete_dispatch_parent(api, &object_name, parent, cancel_token.as_ref()).await
            }
        };
        if cancel_token.as_ref().is_some_and(CancellationToken::is_cancelled) {
            // Cancellation is cooperative: every admitted mutation above has
            // already returned while the operation/fleet guards and registry
            // permit were still held. Durable partial progress is intentionally
            // retained for a fresh store instance to replay.
            return TierDeleteDispatchManifestScanOutcome::Retained;
        }
        match result {
            Ok(TierDeleteDispatchManifestRecoveryOutcome::Advanced) => TierDeleteDispatchManifestScanOutcome::Advanced,
            Ok(TierDeleteDispatchManifestRecoveryOutcome::Deleted) => TierDeleteDispatchManifestScanOutcome::Deleted,
            Ok(TierDeleteDispatchManifestRecoveryOutcome::Retained) => TierDeleteDispatchManifestScanOutcome::Retained,
            Err(Error::ConfigNotFound) => TierDeleteDispatchManifestScanOutcome::Converged,
            Err(err) => {
                debug!(
                    event = EVENT_LIFECYCLE_TIER_DELETE_JOURNAL,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_LIFECYCLE,
                    manifest_object = %object_name,
                    operation_id = %operation_id,
                    state = %state,
                    error = ?err,
                    "Tier delete dispatch manifest recovery will retry later"
                );
                TierDeleteDispatchManifestScanOutcome::Failed
            }
        }
    })
}

fn schedule_tier_delete_dispatch_manifest_recovery(
    api: Arc<ECStore>,
    object_name: String,
    recovery_timeout: Duration,
) -> BoxFuture<'static, TierDeleteDispatchManifestScanOutcome> {
    Box::pin(async move {
        let Some(guard) = TierDeleteDispatchManifestRecoveryGuard::try_acquire(api.id, &object_name) else {
            // A prior page timed out while this manifest was still running, or the
            // per-store worker budget is full. Do not queue an operation-lock or
            // worker-permit waiter: the durable record will be observed by a later
            // page after an active worker converges or releases its permit.
            return TierDeleteDispatchManifestScanOutcome::Retained;
        };
        let log_name = object_name.clone();
        let mut recovery = spawn_tier_delete_dispatch_manifest_recovery(api, object_name, guard);
        match tokio::time::timeout(recovery_timeout, &mut recovery).await {
            Ok(Ok(outcome)) => outcome,
            Ok(Err(err)) => {
                warn!(
                    event = EVENT_LIFECYCLE_TIER_DELETE_JOURNAL,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_LIFECYCLE,
                    manifest_object = %log_name,
                    error = ?err,
                    "Tier delete dispatch manifest recovery task failed and will retry later"
                );
                TierDeleteDispatchManifestScanOutcome::Failed
            }
            Err(_) => {
                // Dropping a Tokio JoinHandle detaches rather than cancels the
                // task. The per-store/object guard keeps later pages from queuing
                // duplicates while this bounded worker continues toward the tail
                // of a large manifest under the same operation/fleet fences.
                warn!(
                    event = EVENT_LIFECYCLE_TIER_DELETE_JOURNAL,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_LIFECYCLE,
                    manifest_object = %log_name,
                    timeout_seconds = recovery_timeout.as_secs_f64(),
                    "Tier delete dispatch manifest recovery exceeded its page budget and continues in the background"
                );
                TierDeleteDispatchManifestScanOutcome::Failed
            }
        }
    })
}

fn schedule_aborted_tier_delete_dispatch_cleanup(api: Arc<ECStore>, manifest_name: String) {
    api.ctx.wake_tier_delete_journal_recovery();
    let Some(guard) = TierDeleteDispatchManifestRecoveryGuard::try_acquire_or_defer_aborted(&api, manifest_name.clone()) else {
        return;
    };
    drop(spawn_tier_delete_dispatch_manifest_recovery(api, manifest_name, guard));
}

#[cfg(all(test, feature = "test-util"))]
pub(crate) async fn recover_test_tier_delete_dispatch_manifest_with_page_budget(
    api: Arc<ECStore>,
    manifest_name: &str,
    recovery_timeout: Duration,
) -> bool {
    matches!(
        schedule_tier_delete_dispatch_manifest_recovery(api, manifest_name.to_string(), recovery_timeout).await,
        TierDeleteDispatchManifestScanOutcome::Failed
    )
}

#[cfg(all(test, feature = "test-util"))]
pub(crate) fn tier_delete_dispatch_manifest_recovery_inflight_for_test(api: &ECStore, manifest_name: &str) -> bool {
    TIER_DELETE_DISPATCH_MANIFEST_RECOVERIES
        .get_or_init(|| Mutex::new(TierDeleteDispatchManifestRecoveryRegistry::default()))
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .keys
        .contains(&(api.id, manifest_name.to_string()))
}

#[cfg(all(test, feature = "test-util"))]
pub(crate) fn tier_delete_dispatch_manifest_pending_count_for_test(api: &ECStore) -> usize {
    TIER_DELETE_DISPATCH_MANIFEST_RECOVERIES
        .get_or_init(|| Mutex::new(TierDeleteDispatchManifestRecoveryRegistry::default()))
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .aborted_by_store
        .get(&api.id)
        .map_or(0, VecDeque::len)
}

#[cfg(all(test, feature = "test-util"))]
pub(crate) fn tier_delete_dispatch_manifest_recovery_count_for_test(api: &ECStore) -> usize {
    TIER_DELETE_DISPATCH_MANIFEST_RECOVERIES
        .get_or_init(|| Mutex::new(TierDeleteDispatchManifestRecoveryRegistry::default()))
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .active_by_store
        .get(&api.id)
        .copied()
        .unwrap_or_default()
}

#[cfg(all(test, feature = "test-util"))]
pub(crate) async fn tier_delete_dispatch_manifest_operation_lock_held_for_test(api: Arc<ECStore>, manifest_name: &str) -> bool {
    let Ok(lock) = api
        .new_ns_lock(RUSTFS_META_BUCKET, &tier_delete_dispatch_operation_lock_name(manifest_name))
        .await
    else {
        return false;
    };
    lock.get_write_lock(Duration::from_millis(20)).await.is_err()
}

pub fn recover_tier_delete_dispatch_manifests(
    api: Arc<ECStore>,
    limit: usize,
    marker: Option<String>,
) -> BoxFuture<'static, Result<TierDeleteDispatchManifestRecoveryStats>> {
    Box::pin(async move {
        if limit == 0 {
            return Err(Error::other("tier delete dispatch manifest recovery limit must be greater than zero"));
        }
        let list = api
            .clone()
            .list_objects_v2(
                RUSTFS_META_BUCKET,
                TIER_DELETE_DISPATCH_MANIFEST_PREFIX,
                marker,
                None,
                i32::try_from(limit).unwrap_or(i32::MAX),
                false,
                None,
                false,
            )
            .await?;
        let mut stats = TierDeleteDispatchManifestRecoveryStats {
            scanned: 0,
            advanced: 0,
            deleted: 0,
            retained: 0,
            failed: 0,
            next_marker: list.next_continuation_token,
            truncated: list.is_truncated,
        };
        let mut recoveries = futures::stream::iter(list.objects.into_iter().map(|object| {
            let api = api.clone();
            async move {
                schedule_tier_delete_dispatch_manifest_recovery(api, object.name, TIER_DELETE_DISPATCH_MANIFEST_RECOVERY_TIMEOUT)
                    .await
            }
        }))
        .buffer_unordered(TIER_DELETE_DISPATCH_MANIFEST_RECOVERY_CONCURRENCY);
        while let Some(outcome) = recoveries.next().await {
            stats.scanned += 1;
            match outcome {
                TierDeleteDispatchManifestScanOutcome::Advanced => stats.advanced += 1,
                TierDeleteDispatchManifestScanOutcome::Deleted => stats.deleted += 1,
                TierDeleteDispatchManifestScanOutcome::Retained => stats.retained += 1,
                TierDeleteDispatchManifestScanOutcome::Failed => stats.failed += 1,
                TierDeleteDispatchManifestScanOutcome::Converged => {}
            }
        }
        Ok(stats)
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TierDeleteJournalEntryRecoveryOutcome {
    Deleted,
    Converged,
    Retained,
    Failed,
}

fn canonical_legacy_tier_delete_journal_identity(object_name: &str) -> Option<&str> {
    let identity = object_name
        .strip_prefix(TIER_DELETE_JOURNAL_LEGACY_PREFIX)?
        .strip_suffix(".json")?;
    (rustfs_utils::crypto::is_sha256_checksum(identity)
        && !identity
            .bytes()
            .any(|byte| byte.is_ascii_hexdigit() && byte.is_ascii_uppercase()))
    .then_some(identity)
}

pub(crate) fn validate_legacy_tier_delete_recovery_path(object_name: &str) -> Result<()> {
    canonical_legacy_tier_delete_journal_identity(object_name)
        .map(|_| ())
        .ok_or_else(|| Error::other("legacy tier delete journal path is not canonical"))
}

fn legacy_tier_delete_recovery_descriptor(entry: &Jentry) -> Option<(&'static str, &'static str)> {
    match entry.persisted_version {
        1 => Some((TIER_DELETE_JOURNAL_V1_RECOVERY_SCHEMA, TIER_DELETE_JOURNAL_V1_RECOVERY_CLASS)),
        TIER_DELETE_JOURNAL_VERSION => Some((TIER_DELETE_JOURNAL_V2_RECOVERY_SCHEMA, TIER_DELETE_JOURNAL_V2_RECOVERY_CLASS)),
        _ => None,
    }
}

pub(crate) fn validate_legacy_tier_delete_recovery_source(object_name: &str, source_schema: &str, data: &[u8]) -> Result<()> {
    validate_legacy_tier_delete_recovery_path(object_name)?;
    let persisted: PersistedTierDeleteJournalEntry =
        serde_json::from_slice(data).map_err(|err| Error::other_with_context("decode tier delete journal failed", err))?;
    persisted.validate_legacy_recovery_shape()?;
    let entry = persisted.into_jentry()?;
    let Some((decoded_schema, _)) = legacy_tier_delete_recovery_descriptor(&entry) else {
        return Err(Error::other("tier delete journal is not an exportable legacy version"));
    };
    if decoded_schema != source_schema || tier_delete_journal_object_name(&entry) != object_name {
        return Err(Error::other("legacy tier delete journal identity does not match its recovery source"));
    }
    Ok(())
}

fn legacy_tier_delete_control_matches(
    control: &IlmRecoveryControl,
    identity: &IlmRecoveryControlIdentity,
    generation: &crate::bucket::lifecycle::recovery_control::IlmRecoverySourceGeneration,
    classification: IlmRecoveryClassification,
    error_code: IlmRecoveryErrorCode,
) -> bool {
    control.identity == *identity
        && control.observed_source_generation == *generation
        && control.classification == classification
        && control.last_error_code == error_code
        && control.owner.is_none()
        && control.attempt_count == 0
        && control.consecutive_failure_count == 0
}

fn legacy_tier_delete_control_is_scheduler_fence(control: &IlmRecoveryControl, identity: &IlmRecoveryControlIdentity) -> bool {
    control.identity == *identity && control.owner.is_none() && !control.classification.permits_automatic_attempt()
}

fn persist_legacy_tier_delete_recovery_control<'a>(
    api: Arc<ECStore>,
    object_name: &'a str,
    observed_data: &'a [u8],
    stable_operation_identity: String,
    (source_schema, record_class): (&'static str, &'static str),
    intended_classification: IlmRecoveryClassification,
    intended_error_code: IlmRecoveryErrorCode,
) -> BoxFuture<'a, Result<()>> {
    Box::pin(async move {
        let identity = IlmRecoveryControlIdentity {
            protocol: IlmRecoveryProtocol::TierDeleteJournal,
            canonical_source_path: object_name.to_string(),
            stable_operation_identity,
            record_class: record_class.to_string(),
        };
        let control_id = identity.source_operation_digest().map_err(Error::other)?;
        match load_recovery_control(api.clone(), IlmRecoveryProtocol::TierDeleteJournal, &control_id).await {
            Ok(observed) if legacy_tier_delete_control_is_scheduler_fence(&observed.control, &identity) => return Ok(()),
            Ok(_) => return Err(Error::PreconditionFailed),
            Err(Error::ConfigNotFound) => {}
            Err(err) => return Err(err),
        }

        let source = observe_recovery_source(api.clone(), object_name, source_schema).await?;
        let exact_source = source.is_consistent() && source.canonical_data.as_deref() == Some(observed_data);
        let (classification, error_code) = if exact_source {
            (intended_classification, intended_error_code)
        } else {
            (IlmRecoveryClassification::Corrupt, IlmRecoveryErrorCode::SourceDivergent)
        };
        let candidate = IlmRecoveryControl::new(
            identity.clone(),
            source.generation.clone(),
            classification,
            i64::try_from(time::OffsetDateTime::now_utc().unix_timestamp_nanos())
                .map_err(|_| Error::other("tier delete journal recovery timestamp does not fit i64"))?,
            error_code,
        )
        .map_err(Error::other)?;

        match save_recovery_control_if_absent(api.clone(), &candidate).await {
            Ok(()) | Err(Error::PreconditionFailed) => {}
            Err(save_error) => {
                match load_recovery_control(api.clone(), IlmRecoveryProtocol::TierDeleteJournal, &control_id).await {
                    Ok(observed)
                        if legacy_tier_delete_control_matches(
                            &observed.control,
                            &identity,
                            &source.generation,
                            classification,
                            error_code,
                        ) =>
                    {
                        return Ok(());
                    }
                    Ok(_) | Err(_) => return Err(save_error),
                }
            }
        }

        let observed = load_recovery_control(api, IlmRecoveryProtocol::TierDeleteJournal, &control_id).await?;
        if !legacy_tier_delete_control_matches(&observed.control, &identity, &source.generation, classification, error_code) {
            return Err(Error::PreconditionFailed);
        }
        Ok(())
    })
}

fn retain_corrupt_legacy_tier_delete_journal<'a>(
    api: Arc<ECStore>,
    object_name: &'a str,
    data: &'a [u8],
) -> BoxFuture<'a, Result<()>> {
    Box::pin(async move {
        canonical_legacy_tier_delete_journal_identity(object_name)
            .ok_or_else(|| Error::other("tier delete journal path is not canonical"))?;
        persist_legacy_tier_delete_recovery_control(
            api,
            object_name,
            data,
            CORRUPT_TIER_DELETE_JOURNAL_IDENTITY.to_string(),
            (TIER_DELETE_JOURNAL_UNKNOWN_RECOVERY_SCHEMA, TIER_DELETE_JOURNAL_CORRUPT_RECOVERY_CLASS),
            IlmRecoveryClassification::Corrupt,
            IlmRecoveryErrorCode::SourceCorrupt,
        )
        .await
    })
}

fn recover_tier_delete_journal_entry(
    api: Arc<ECStore>,
    object_name: String,
) -> BoxFuture<'static, TierDeleteJournalEntryRecoveryOutcome> {
    Box::pin(async move {
        let data = match config_boundary::read_config(api.clone(), &object_name).await {
            Ok(data) => data,
            Err(Error::ConfigNotFound) => return TierDeleteJournalEntryRecoveryOutcome::Converged,
            Err(err) => {
                warn!(
                    event = EVENT_LIFECYCLE_TIER_DELETE_JOURNAL,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_LIFECYCLE,
                    journal_object = %object_name,
                    error = ?err,
                    "Failed to read tier delete journal entry"
                );
                return TierDeleteJournalEntryRecoveryOutcome::Failed;
            }
        };

        let je = match decode_tier_delete_journal_entry(&data) {
            Ok(je) => je,
            Err(err) => {
                if canonical_legacy_tier_delete_journal_identity(&object_name).is_some() {
                    return match retain_corrupt_legacy_tier_delete_journal(api, &object_name, &data).await {
                        Ok(()) => TierDeleteJournalEntryRecoveryOutcome::Retained,
                        Err(control_error) => {
                            warn!(
                                event = EVENT_LIFECYCLE_TIER_DELETE_JOURNAL,
                                component = LOG_COMPONENT_ECSTORE,
                                subsystem = LOG_SUBSYSTEM_LIFECYCLE,
                                journal_object = %object_name,
                                error = ?control_error,
                                "Failed to retain corrupt tier delete journal recovery control"
                            );
                            TierDeleteJournalEntryRecoveryOutcome::Failed
                        }
                    };
                }
                warn!(
                    event = EVENT_LIFECYCLE_TIER_DELETE_JOURNAL,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_LIFECYCLE,
                    journal_object = %object_name,
                    error = ?err,
                    "Failed to decode tier delete journal entry"
                );
                return TierDeleteJournalEntryRecoveryOutcome::Failed;
            }
        };

        if tier_delete_journal_object_name(&je) != object_name {
            if canonical_legacy_tier_delete_journal_identity(&object_name).is_some() {
                return match retain_corrupt_legacy_tier_delete_journal(api, &object_name, &data).await {
                    Ok(()) => TierDeleteJournalEntryRecoveryOutcome::Retained,
                    Err(err) => {
                        warn!(
                            event = EVENT_LIFECYCLE_TIER_DELETE_JOURNAL,
                            component = LOG_COMPONENT_ECSTORE,
                            subsystem = LOG_SUBSYSTEM_LIFECYCLE,
                            journal_object = %object_name,
                            error = ?err,
                            "Failed to retain mismatched tier delete journal recovery control"
                        );
                        TierDeleteJournalEntryRecoveryOutcome::Failed
                    }
                };
            }
            warn!(
                event = EVENT_LIFECYCLE_TIER_DELETE_JOURNAL,
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_LIFECYCLE,
                journal_object = %object_name,
                "Tier delete journal content does not match its object name and will be retained"
            );
            return TierDeleteJournalEntryRecoveryOutcome::Failed;
        }

        if let Some((source_schema, record_class)) = legacy_tier_delete_recovery_descriptor(&je) {
            let stable_operation_identity = canonical_legacy_tier_delete_journal_identity(&object_name)
                .expect("decoded legacy journal path was validated against its canonical object name")
                .to_string();
            return match persist_legacy_tier_delete_recovery_control(
                api,
                &object_name,
                &data,
                stable_operation_identity,
                (source_schema, record_class),
                IlmRecoveryClassification::RetainedAmbiguous,
                IlmRecoveryErrorCode::RemoteVersionUnknown,
            )
            .await
            {
                Ok(()) => TierDeleteJournalEntryRecoveryOutcome::Retained,
                Err(err) => {
                    warn!(
                        event = EVENT_LIFECYCLE_TIER_DELETE_JOURNAL,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_LIFECYCLE,
                        journal_object = %object_name,
                        error = ?err,
                        "Failed to retain legacy tier delete journal recovery control"
                    );
                    TierDeleteJournalEntryRecoveryOutcome::Failed
                }
            };
        }

        match api
            .durable_ilm_terminal_receipt_covers_active_source(&object_name, &data)
            .await
        {
            Ok(true) => return TierDeleteJournalEntryRecoveryOutcome::Retained,
            Ok(false) => {}
            Err(err) => {
                debug!(
                    event = EVENT_LIFECYCLE_TIER_DELETE_JOURNAL,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_LIFECYCLE,
                    journal_object = %object_name,
                    error = ?err,
                    "Tier delete journal terminal source proof will retry later"
                );
                return TierDeleteJournalEntryRecoveryOutcome::Failed;
            }
        }

        if je.backend_identity.is_none() {
            warn!(
                event = EVENT_LIFECYCLE_TIER_DELETE_JOURNAL,
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_LIFECYCLE,
                journal_object = %object_name,
                remote_object = %je.obj_name,
                remote_version_id = %je.version_id,
                tier = %je.tier_name,
                "Legacy tier delete journal entry has no durable backend identity and will be retained"
            );
            return TierDeleteJournalEntryRecoveryOutcome::Failed;
        }

        match process_tier_delete_journal_entry(api, &je).await {
            Ok(()) => TierDeleteJournalEntryRecoveryOutcome::Deleted,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                // Another recovery worker may have completed the same journal
                // after this page was listed but before we acquired its recovery
                // lock. The durable obligation has converged.
                TierDeleteJournalEntryRecoveryOutcome::Converged
            }
            Err(err) => {
                debug!(
                    event = EVENT_LIFECYCLE_TIER_DELETE_JOURNAL,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_LIFECYCLE,
                    journal_object = %object_name,
                    remote_object = %je.obj_name,
                    remote_version_id = %je.version_id,
                    tier = %je.tier_name,
                    error = ?err,
                    "Tier delete journal recovery will retry later"
                );
                TierDeleteJournalEntryRecoveryOutcome::Failed
            }
        }
    })
}

pub fn recover_tier_delete_journal_entries(
    api: Arc<ECStore>,
    limit: usize,
    marker: Option<String>,
) -> BoxFuture<'static, Result<TierDeleteJournalRecoveryStats>> {
    Box::pin(async move {
        if limit == 0 {
            return Err(Error::other("tier delete journal recovery limit must be greater than zero"));
        }

        let list = api
            .clone()
            .list_objects_v2(
                RUSTFS_META_BUCKET,
                TIER_DELETE_JOURNAL_PREFIX,
                marker,
                None,
                i32::try_from(limit).unwrap_or(i32::MAX),
                false,
                None,
                false,
            )
            .await?;

        let mut stats = TierDeleteJournalRecoveryStats {
            scanned: 0,
            deleted: 0,
            failed: 0,
            next_marker: list.next_continuation_token,
            truncated: list.is_truncated,
        };
        let mut recoveries = futures::stream::iter(list.objects.into_iter().map(|object| {
            let api = api.clone();
            async move {
                let object_name = object.name;
                match tokio::time::timeout(
                    TIER_DELETE_JOURNAL_ENTRY_RECOVERY_TIMEOUT,
                    recover_tier_delete_journal_entry(api, object_name.clone()),
                )
                .await
                {
                    Ok(outcome) => outcome,
                    Err(_) => {
                        warn!(
                            event = EVENT_LIFECYCLE_TIER_DELETE_JOURNAL,
                            component = LOG_COMPONENT_ECSTORE,
                            subsystem = LOG_SUBSYSTEM_LIFECYCLE,
                            journal_object = %object_name,
                            timeout_seconds = TIER_DELETE_JOURNAL_ENTRY_RECOVERY_TIMEOUT.as_secs(),
                            "Tier delete journal entry recovery timed out and will retry after marker rotation"
                        );
                        TierDeleteJournalEntryRecoveryOutcome::Failed
                    }
                }
            }
        }))
        .buffer_unordered(TIER_DELETE_JOURNAL_RECOVERY_CONCURRENCY);

        while let Some(outcome) = recoveries.next().await {
            stats.scanned += 1;
            match outcome {
                TierDeleteJournalEntryRecoveryOutcome::Deleted => stats.deleted += 1,
                TierDeleteJournalEntryRecoveryOutcome::Failed => stats.failed += 1,
                TierDeleteJournalEntryRecoveryOutcome::Converged | TierDeleteJournalEntryRecoveryOutcome::Retained => {}
            }
        }

        Ok(stats)
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct TierDeleteJournalRecoveryPageStep {
    stop_queue: bool,
    made_progress: bool,
}

fn remaining_recovery_pass_budget(
    deadline: tokio::time::Instant,
    stats: &mut TierDeleteJournalRecoveryPassStats,
) -> Option<Duration> {
    match deadline.checked_duration_since(tokio::time::Instant::now()) {
        Some(remaining) if !remaining.is_zero() => Some(remaining),
        _ => {
            stats.deadline_exhausted = true;
            None
        }
    }
}

fn accumulate_dispatch_manifest_recovery_stats(
    total: &mut TierDeleteDispatchManifestRecoveryStats,
    page: TierDeleteDispatchManifestRecoveryStats,
) {
    total.scanned += page.scanned;
    total.advanced += page.advanced;
    total.deleted += page.deleted;
    total.retained += page.retained;
    total.failed += page.failed;
    total.next_marker = page.next_marker;
    total.truncated = page.truncated;
}

fn accumulate_tier_delete_journal_recovery_stats(
    total: &mut TierDeleteJournalRecoveryStats,
    page: TierDeleteJournalRecoveryStats,
) {
    total.scanned += page.scanned;
    total.deleted += page.deleted;
    total.failed += page.failed;
    total.next_marker = page.next_marker;
    total.truncated = page.truncated;
}

fn recover_tier_delete_dispatch_manifest_pass_page<'a>(
    api: Arc<ECStore>,
    cancel_token: &'a CancellationToken,
    marker: &'a mut Option<String>,
    deadline: tokio::time::Instant,
    stats: &'a mut TierDeleteJournalRecoveryPassStats,
) -> BoxFuture<'a, Option<TierDeleteJournalRecoveryPageStep>> {
    Box::pin(async move {
        if cancel_token.is_cancelled() {
            stats.canceled = true;
            return None;
        }
        let remaining = remaining_recovery_pass_budget(deadline, stats)?;
        let page_marker = marker.clone();
        let recovery =
            recover_tier_delete_dispatch_manifests(api, DEFAULT_TIER_DELETE_JOURNAL_RECOVERY_LIMIT, page_marker.clone());
        let page =
            await_tier_delete_journal_recovery(cancel_token, remaining.min(TIER_DELETE_JOURNAL_RECOVERY_TIMEOUT), recovery).await;
        let Some(page) = page else {
            stats.canceled = true;
            return None;
        };
        match page {
            Ok(page) => {
                stats.manifest_pages += 1;
                let made_progress = page.advanced > 0 || page.deleted > 0;
                let stop_queue = !page.truncated || !made_progress;
                *marker = page.next_marker.clone();
                accumulate_dispatch_manifest_recovery_stats(&mut stats.manifests, page);
                Some(TierDeleteJournalRecoveryPageStep {
                    stop_queue,
                    made_progress,
                })
            }
            Err(err) => {
                stats.manifest_errors += 1;
                warn!(
                    event = EVENT_LIFECYCLE_TIER_DELETE_JOURNAL,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_LIFECYCLE,
                    next_marker = ?page_marker,
                    error = ?err,
                    "Failed to recover tier delete dispatch manifest page"
                );
                Some(TierDeleteJournalRecoveryPageStep {
                    stop_queue: true,
                    made_progress: false,
                })
            }
        }
    })
}

fn recover_tier_delete_journal_pass_page<'a>(
    api: Arc<ECStore>,
    cancel_token: &'a CancellationToken,
    marker: &'a mut Option<String>,
    deadline: tokio::time::Instant,
    stats: &'a mut TierDeleteJournalRecoveryPassStats,
) -> BoxFuture<'a, Option<TierDeleteJournalRecoveryPageStep>> {
    Box::pin(async move {
        if cancel_token.is_cancelled() {
            stats.canceled = true;
            return None;
        }
        let remaining = remaining_recovery_pass_budget(deadline, stats)?;
        let page_marker = marker.clone();
        let recovery = recover_tier_delete_journal_entries(api, DEFAULT_TIER_DELETE_JOURNAL_RECOVERY_LIMIT, page_marker.clone());
        let page =
            await_tier_delete_journal_recovery(cancel_token, remaining.min(TIER_DELETE_JOURNAL_RECOVERY_TIMEOUT), recovery).await;
        let Some(page) = page else {
            stats.canceled = true;
            return None;
        };
        match page {
            Ok(page) => {
                stats.journal_pages += 1;
                let made_progress = page.deleted > 0;
                let stop_queue = !page.truncated || !made_progress;
                *marker = page.next_marker.clone();
                accumulate_tier_delete_journal_recovery_stats(&mut stats.journals, page);
                Some(TierDeleteJournalRecoveryPageStep {
                    stop_queue,
                    made_progress,
                })
            }
            Err(err) => {
                stats.journal_errors += 1;
                warn!(
                    event = EVENT_LIFECYCLE_TIER_DELETE_JOURNAL,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_LIFECYCLE,
                    next_marker = ?page_marker,
                    error = ?err,
                    "Failed to recover tier delete journal page"
                );
                Some(TierDeleteJournalRecoveryPageStep {
                    stop_queue: true,
                    made_progress: false,
                })
            }
        }
    })
}

fn recover_tier_delete_journal_pass<'a>(
    api: Arc<ECStore>,
    cancel_token: &'a CancellationToken,
    manifest_marker: &'a mut Option<String>,
    journal_marker: &'a mut Option<String>,
    budget: Duration,
) -> BoxFuture<'a, TierDeleteJournalRecoveryPassStats> {
    Box::pin(async move {
        let deadline = tokio::time::Instant::now() + budget;
        let mut stats = TierDeleteJournalRecoveryPassStats::default();
        let mut manifest_stopped = false;
        let mut journal_stopped = false;

        while !manifest_stopped || !journal_stopped {
            let mut made_progress = false;
            if !manifest_stopped {
                let Some(step) = recover_tier_delete_dispatch_manifest_pass_page(
                    api.clone(),
                    cancel_token,
                    manifest_marker,
                    deadline,
                    &mut stats,
                )
                .await
                else {
                    return stats;
                };
                manifest_stopped = step.stop_queue;
                made_progress |= step.made_progress;
            }
            if !journal_stopped {
                let Some(step) =
                    recover_tier_delete_journal_pass_page(api.clone(), cancel_token, journal_marker, deadline, &mut stats).await
                else {
                    return stats;
                };
                journal_stopped = step.stop_queue;
                made_progress |= step.made_progress;
            }
            if !made_progress {
                break;
            }
        }

        stats
    })
}

#[cfg(all(test, feature = "test-util"))]
pub(crate) async fn recover_test_tier_delete_journal_pass_with_budget(
    api: Arc<ECStore>,
    cancel_token: &CancellationToken,
    manifest_marker: &mut Option<String>,
    journal_marker: &mut Option<String>,
    budget: Duration,
) -> TierDeleteJournalRecoveryPassStats {
    recover_tier_delete_journal_pass(api, cancel_token, manifest_marker, journal_marker, budget).await
}

fn tier_delete_journal_recovery_pass_is_idle(stats: &TierDeleteJournalRecoveryPassStats) -> bool {
    stats.manifest_pages > 0
        && stats.journal_pages > 0
        && stats.manifest_errors == 0
        && stats.journal_errors == 0
        && !stats.deadline_exhausted
        && !stats.canceled
        && stats.manifests == TierDeleteDispatchManifestRecoveryStats::default()
        && stats.journals == TierDeleteJournalRecoveryStats::default()
}

fn bounded_tier_delete_journal_recovery_delay(delay: Duration, percent: u32) -> Duration {
    (delay.saturating_mul(percent) / 100)
        .clamp(TIER_DELETE_JOURNAL_RECOVERY_INTERVAL, TIER_DELETE_JOURNAL_RECOVERY_MAX_IDLE_INTERVAL)
}

fn jitter_tier_delete_journal_recovery_delay(delay: Duration) -> Duration {
    bounded_tier_delete_journal_recovery_delay(delay, rand::rng().random_range(90..=110))
}

async fn drive_tier_delete_journal_recovery(
    cancel_token: &CancellationToken,
    wait_for_wakeup: impl AsyncFn(),
    mut recover: impl AsyncFnMut() -> TierDeleteJournalRecoveryPassStats,
    jitter_delay: fn(Duration) -> Duration,
) {
    let mut interval = tokio::time::interval(TIER_DELETE_JOURNAL_RECOVERY_INTERVAL);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut idle_interval = TIER_DELETE_JOURNAL_RECOVERY_INTERVAL;

    loop {
        tokio::select! {
            biased;
            _ = cancel_token.cancelled() => return,
            _ = wait_for_wakeup() => {
                idle_interval = TIER_DELETE_JOURNAL_RECOVERY_INTERVAL;
                interval.reset();
            },
            _ = interval.tick() => {},
        }

        let stats = recover().await;
        if stats.canceled {
            return;
        }
        if tier_delete_journal_recovery_pass_is_idle(&stats) {
            // Only a completed empty sweep may defer discovery. Retained,
            // failed, or paginated work keeps the original retry tick budget.
            interval.reset_after(jitter_delay(idle_interval));
            idle_interval = idle_interval
                .saturating_mul(2)
                .min(TIER_DELETE_JOURNAL_RECOVERY_MAX_IDLE_INTERVAL);
        } else {
            idle_interval = TIER_DELETE_JOURNAL_RECOVERY_INTERVAL;
        }
    }
}

pub fn run_tier_delete_journal_recovery_loop(api: Arc<ECStore>, cancel_token: CancellationToken) -> BoxFuture<'static, ()> {
    Box::pin(async move {
        let mut marker: Option<String> = None;
        let mut manifest_marker: Option<String> = None;
        let instance_ctx = api.ctx.clone();
        let fallback_api = std::sync::Arc::downgrade(&api);
        drop(api);
        let wake_context = instance_ctx.clone();
        let recovery_cancel_token = cancel_token.clone();
        drive_tier_delete_journal_recovery(
            &cancel_token,
            async move || wake_context.wait_for_tier_delete_journal_recovery().await,
            async move || {
                let Some(api) = instance_ctx.live_store().or_else(|| fallback_api.upgrade()) else {
                    recovery_cancel_token.cancel();
                    return TierDeleteJournalRecoveryPassStats {
                        canceled: true,
                        ..Default::default()
                    };
                };
                let stats = recover_tier_delete_journal_pass(
                    api,
                    &recovery_cancel_token,
                    &mut manifest_marker,
                    &mut marker,
                    TIER_DELETE_JOURNAL_RECOVERY_PASS_BUDGET,
                )
                .await;
                if stats.canceled {
                    return stats;
                }
                debug!(
                    event = EVENT_LIFECYCLE_TIER_DELETE_JOURNAL,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_LIFECYCLE,
                    manifest_pages = stats.manifest_pages,
                    manifest_scanned = stats.manifests.scanned,
                    manifest_advanced = stats.manifests.advanced,
                    manifest_deleted = stats.manifests.deleted,
                    manifest_retained = stats.manifests.retained,
                    manifest_failed = stats.manifests.failed,
                    manifest_errors = stats.manifest_errors,
                    manifest_truncated = stats.manifests.truncated,
                    manifest_next_marker = ?manifest_marker,
                    journal_pages = stats.journal_pages,
                    journal_scanned = stats.journals.scanned,
                    journal_deleted = stats.journals.deleted,
                    journal_failed = stats.journals.failed,
                    journal_errors = stats.journal_errors,
                    journal_truncated = stats.journals.truncated,
                    journal_next_marker = ?marker,
                    deadline_exhausted = stats.deadline_exhausted,
                    "Recovered tier delete journal pass"
                );
                stats
            },
            jitter_tier_delete_journal_recovery_delay,
        )
        .await;
    })
}

fn await_tier_delete_journal_recovery<'a, T, F>(
    cancel_token: &'a CancellationToken,
    timeout: Duration,
    recovery: F,
) -> BoxFuture<'a, Option<Result<T>>>
where
    F: Future<Output = Result<T>> + Send + 'a,
{
    Box::pin(async move {
        tokio::select! {
            _ = cancel_token.cancelled() => None,
            result = tokio::time::timeout(timeout, recovery) => Some(match result {
                Ok(result) => result,
                Err(_) => Err(Error::other(format!(
                    "tier delete journal recovery timed out after {} seconds",
                    timeout.as_secs()
                ))),
            }),
        }
    })
}

#[cfg(test)]
mod tests {
    use super::{
        PersistedTierDeleteJournalEntry, TIER_DELETE_DISPATCH_MANIFEST_VERSION, TIER_DELETE_DISPATCH_PARENT_RECORD_TYPE,
        TIER_DELETE_DISPATCH_PARENT_VERSION, TIER_DELETE_JOURNAL_EXACT_VERSION, TIER_DELETE_JOURNAL_LEGACY_PREFIX,
        TIER_DELETE_JOURNAL_RECOVERY_INTERVAL, TIER_DELETE_JOURNAL_RECOVERY_MAX_IDLE_INTERVAL,
        TIER_DELETE_JOURNAL_SOLE_OWNER_VERSION, TIER_DELETE_JOURNAL_STATE_VERSION, TIER_DELETE_JOURNAL_TRANSACTION_VERSION,
        TIER_DELETE_JOURNAL_V1_RECOVERY_SCHEMA, TIER_DELETE_JOURNAL_V2_RECOVERY_SCHEMA, TIER_DELETE_JOURNAL_V6_PREFIX,
        TIER_DELETE_JOURNAL_VERSION, TierDeleteDispatchChunkBinding, TierDeleteDispatchManifest,
        TierDeleteDispatchManifestRecoveryStats, TierDeleteDispatchManifestState, TierDeleteDispatchParent,
        TierDeleteDispatchParentState, TierDeleteDispatchRecord, TierDeleteJournalRecoveryPassStats,
        await_tier_delete_journal_recovery, bounded_tier_delete_journal_recovery_delay, decode_tier_delete_dispatch_record,
        decode_tier_delete_journal_entry, drive_tier_delete_journal_recovery, encode_tier_delete_dispatch_manifest,
        encode_tier_delete_dispatch_parent, encode_tier_delete_journal_entry, object_info_references_tier_delete,
        record_tier_delete_journal_backend_identity, same_tier_delete_authorization_identity, same_tier_delete_journal_identity,
        tier_delete_dispatch_child_matches_parent, tier_delete_dispatch_chunk_manifest_object_name,
        tier_delete_dispatch_journal_set_digest, tier_delete_dispatch_manifest_object_name, tier_delete_journal_object_name,
        tier_delete_journal_recovery_pass_is_idle, tier_delete_source_matches_dispatch_scope,
        validate_legacy_tier_delete_recovery_source,
    };
    use crate::bucket::lifecycle::tier_sweeper::{
        Jentry, TierDeleteDispatchBinding, TierDeleteJournalState, TierDeleteSourceIdentity,
    };
    use crate::error::Result;
    use crate::object_api::ObjectInfo;
    use std::time::Duration;
    use tokio_util::sync::CancellationToken;

    fn journal_entry() -> Jentry {
        Jentry {
            persisted_version: 0,
            obj_name: "remote/object".to_string(),
            version_id: "remote-version".to_string(),
            tier_name: "WARM".to_string(),
            backend_identity: Some([7; 32]),
            version_id_exact: true,
            version_state: rustfs_filemeta::TransitionVersionState::Exact,
            state: TierDeleteJournalState::Committed,
            source: None,
            dispatch: None,
        }
    }

    #[test]
    fn aborted_dispatch_pending_retries_are_bounded_deduplicated_and_store_scoped() {
        let mut registry = super::TierDeleteDispatchManifestRecoveryRegistry::default();
        let store = uuid::Uuid::new_v4();
        let other = uuid::Uuid::new_v4();
        for index in 0..super::TIER_DELETE_DISPATCH_MANIFEST_RECOVERY_CONCURRENCY {
            assert!(registry.try_acquire(&(store, format!("active-{index}"))));
        }
        assert!(!registry.try_acquire(&(store, "over-budget".into())));
        for _ in 0..3 {
            registry.defer_aborted(store, "pending-0".into(), std::sync::Weak::new());
        }
        assert_eq!(registry.aborted_by_store[&store].len(), 1, "duplicate requests must coalesce");
        for index in 1..100 {
            registry.defer_aborted(store, format!("pending-{index}"), std::sync::Weak::new());
        }
        let pending = &registry.aborted_by_store[&store];
        assert_eq!(pending.len(), super::DEFAULT_TIER_DELETE_JOURNAL_RECOVERY_LIMIT);
        assert_eq!(pending.front().expect("the first retry remains queued").0, "pending-0");
        assert_eq!(
            pending.back().expect("the page remains bounded").0,
            format!("pending-{}", super::DEFAULT_TIER_DELETE_JOURNAL_RECOVERY_LIMIT - 1)
        );
        registry.defer_aborted(other, "pending-0".into(), std::sync::Weak::new());
        assert_eq!(registry.aborted_by_store[&other].len(), 1);
        assert!(registry.try_acquire(&(other, "independent".into())));
        assert_eq!(
            registry.active_by_store[&store],
            super::TIER_DELETE_DISPATCH_MANIFEST_RECOVERY_CONCURRENCY
        );
    }

    #[test]
    fn aborted_dispatch_pending_retry_discards_dropped_store_without_leaking_slots() {
        let store = uuid::Uuid::new_v4();
        let guard = super::TierDeleteDispatchManifestRecoveryGuard::try_acquire(store, "active")
            .expect("the test store must own one slot");
        assert!(super::TierDeleteDispatchManifestRecoveryGuard::try_acquire(store, "active").is_none());
        {
            let mut registry = super::TIER_DELETE_DISPATCH_MANIFEST_RECOVERIES
                .get_or_init(Default::default)
                .lock()
                .expect("test registry should be available");
            assert_eq!(registry.active_by_store[&store], 1, "a duplicate must not release its owner's slot");
            registry.defer_aborted(store, "dropped-store".into(), std::sync::Weak::new());
        }
        drop(guard);
        let registry = super::TIER_DELETE_DISPATCH_MANIFEST_RECOVERIES
            .get_or_init(Default::default)
            .lock()
            .expect("test registry should be available");
        assert!(!registry.keys.iter().any(|(id, _)| *id == store));
        assert!(!registry.active_by_store.contains_key(&store));
        assert!(!registry.aborted_by_store.contains_key(&store));
    }

    #[test]
    fn chunk_parent_and_child_preserve_the_legacy_fail_closed_fence() {
        let legacy_v1_manifest_path_accepts = |data: &[u8], object_name: &str| {
            serde_json::from_slice::<TierDeleteDispatchManifest>(data).is_ok_and(|manifest| {
                tier_delete_dispatch_manifest_object_name(&manifest.bucket, manifest.bucket_incarnation, &manifest.prefix)
                    == object_name
            })
        };
        let bucket = "chunked-bucket";
        let incarnation = uuid::Uuid::new_v4();
        let prefix = "large/";
        let parent_name = tier_delete_dispatch_manifest_object_name(bucket, incarnation, prefix);
        let parent = TierDeleteDispatchParent {
            version: TIER_DELETE_DISPATCH_PARENT_VERSION,
            record_type: TIER_DELETE_DISPATCH_PARENT_RECORD_TYPE.to_string(),
            operation_id: uuid::Uuid::new_v4(),
            bucket: bucket.to_string(),
            bucket_incarnation: incarnation,
            prefix: prefix.to_string(),
            topology_generation: "a".repeat(64),
            revision: 0,
            next_chunk_sequence: 0,
            completed_journal_count: 0,
            active_chunk: None,
            state: TierDeleteDispatchParentState::Active,
        };
        let parent_data = encode_tier_delete_dispatch_parent(&parent).expect("chunk parent should encode");
        assert!(
            serde_json::from_slice::<TierDeleteDispatchManifest>(&parent_data).is_err(),
            "the legacy v1 manifest codec must reject a chunk-parent root sentinel"
        );
        assert!(matches!(
            decode_tier_delete_dispatch_record(&parent_data, &parent_name).expect("current codec should accept the parent"),
            TierDeleteDispatchRecord::Parent(_)
        ));
        assert!(
            decode_tier_delete_dispatch_record(&parent_data, &format!("{parent_name}.other")).is_err(),
            "a chunk parent must remain bound to the deterministic legacy root"
        );
        let mut impossible_progress = parent.clone();
        impossible_progress.revision = 2;
        impossible_progress.next_chunk_sequence = 2;
        impossible_progress.completed_journal_count = 1;
        let impossible_progress_data =
            encode_tier_delete_dispatch_parent(&impossible_progress).expect("invalid test parent should still serialize");
        assert!(
            decode_tier_delete_dispatch_record(&impossible_progress_data, &parent_name).is_err(),
            "a parent cannot complete fewer journals than its completed child count"
        );

        let child_operation_id = uuid::Uuid::new_v4();
        let child_name = tier_delete_dispatch_chunk_manifest_object_name(bucket, incarnation, prefix, child_operation_id);
        let journal_names = vec![format!(
            "{TIER_DELETE_JOURNAL_V6_PREFIX}{}/{}.json",
            child_operation_id.simple(),
            "b".repeat(64)
        )];
        let journal_set_sha256 = tier_delete_dispatch_journal_set_digest(&journal_names);
        let child = TierDeleteDispatchManifest {
            version: TIER_DELETE_DISPATCH_MANIFEST_VERSION,
            operation_id: child_operation_id,
            bucket: bucket.to_string(),
            bucket_incarnation: incarnation,
            prefix: prefix.to_string(),
            journal_count: 1,
            journal_names,
            journal_set_sha256: journal_set_sha256.clone(),
            topology_generation: "a".repeat(64),
            state: TierDeleteDispatchManifestState::Completed,
        };
        let child_data = encode_tier_delete_dispatch_manifest(&child).expect("chunk child should encode");
        assert_ne!(child_name, parent_name);
        assert!(
            legacy_v1_manifest_path_accepts(&child_data, &parent_name),
            "the unchanged child payload must remain byte-compatible at the legacy root"
        );
        assert!(
            !legacy_v1_manifest_path_accepts(&child_data, &child_name),
            "the legacy root-only path validator must reject an operation-scoped child"
        );
        assert!(matches!(
            decode_tier_delete_dispatch_record(&child_data, &child_name).expect("current codec should accept the child"),
            TierDeleteDispatchRecord::Manifest(_)
        ));
        let wrong_child_name = tier_delete_dispatch_chunk_manifest_object_name(bucket, incarnation, prefix, uuid::Uuid::new_v4());
        assert!(
            decode_tier_delete_dispatch_record(&child_data, &wrong_child_name).is_err(),
            "a child manifest must remain bound to its exact operation-scoped path"
        );

        let binding = TierDeleteDispatchChunkBinding {
            sequence: 0,
            operation_id: child_operation_id,
            manifest_object: child_name,
            journal_set_sha256,
            journal_count: 1,
        };
        let mut bound_parent = parent;
        bound_parent.revision = 1;
        bound_parent.active_chunk = Some(binding.clone());
        bound_parent
            .validate(&parent_name)
            .expect("the exact child binding should produce a valid active parent");
        assert!(tier_delete_dispatch_child_matches_parent(&bound_parent, &binding, &child));
        let mut mismatched_child = child;
        mismatched_child.topology_generation = "c".repeat(64);
        assert!(
            !tier_delete_dispatch_child_matches_parent(&bound_parent, &binding, &mismatched_child),
            "a valid child path and payload cannot bypass the exact parent topology binding"
        );
    }

    fn bound_v6_journal_entry(state: TierDeleteJournalState) -> Jentry {
        let operation_id = uuid::Uuid::new_v4();
        Jentry {
            persisted_version: 0,
            obj_name: "remote/object".to_string(),
            version_id: "remote-version".to_string(),
            tier_name: "WARM".to_string(),
            backend_identity: Some([7; 32]),
            version_id_exact: true,
            version_state: rustfs_filemeta::TransitionVersionState::Exact,
            state,
            source: Some(TierDeleteSourceIdentity {
                bucket: "bucket".to_string(),
                object: "object".to_string(),
                version_id: Some("version".to_string()),
                versioned: true,
                version_suspended: false,
                data_dir: Some("data-dir".to_string()),
                etag: Some("etag".to_string()),
                mod_time: Some("mod-time".to_string()),
            }),
            dispatch: Some(TierDeleteDispatchBinding {
                operation_id,
                manifest_object: "ilm/tier-delete-dispatch-manifests/manifest.json".to_string(),
                journal_set_sha256: "7".repeat(64),
                topology_generation: "8".repeat(64),
            }),
        }
    }

    #[test]
    fn tier_delete_journal_roundtrips_entry() {
        let je = journal_entry();

        let encoded = encode_tier_delete_journal_entry(&je).expect("journal entry should encode");
        let decoded = decode_tier_delete_journal_entry(&encoded).expect("journal entry should decode");

        assert_eq!(decoded.obj_name, je.obj_name);
        assert_eq!(decoded.version_id, je.version_id);
        assert_eq!(decoded.tier_name, je.tier_name);
        assert_eq!(decoded.backend_identity, je.backend_identity);
        assert_eq!(decoded.version_id_exact, je.version_id_exact);
        assert_eq!(decoded.version_state, je.version_state);
    }

    #[test]
    fn tier_delete_journal_object_name_binds_persisted_content() {
        let original = journal_entry();
        let original_name = tier_delete_journal_object_name(&original);
        let mut replaced = original;
        replaced.obj_name = "remote/replaced".to_string();

        assert_ne!(tier_delete_journal_object_name(&replaced), original_name);
    }

    #[test]
    fn dispatch_authorization_identity_normalizes_source_mode_name_collision() {
        let original = bound_v6_journal_entry(TierDeleteJournalState::Dispatched);
        let mut changed = original.clone();
        let source = changed.source.as_mut().expect("bound journal should carry a source identity");
        source.versioned = false;
        source.version_suspended = true;

        assert_eq!(tier_delete_journal_object_name(&original), tier_delete_journal_object_name(&changed));
        assert!(!same_tier_delete_journal_identity(&original, &changed));
        assert!(same_tier_delete_authorization_identity(&original, &changed));
    }

    #[test]
    fn dispatch_scope_compares_persisted_directory_names_logically() {
        let source = TierDeleteSourceIdentity {
            bucket: "bucket".to_string(),
            object: "directory/".to_string(),
            version_id: Some("version".to_string()),
            versioned: true,
            version_suspended: false,
            data_dir: Some("data-dir".to_string()),
            etag: Some("etag".to_string()),
            mod_time: Some("mod-time".to_string()),
        };
        let persisted_prefix = rustfs_utils::path::encode_dir_object("directory/");

        assert!(tier_delete_source_matches_dispatch_scope(&source, "bucket", &persisted_prefix));
        assert!(!tier_delete_source_matches_dispatch_scope(&source, "other-bucket", &persisted_prefix,));
        assert!(!tier_delete_source_matches_dispatch_scope(&source, "bucket", "other/"));
        let mut empty_source = source;
        empty_source.object.clear();
        assert!(!tier_delete_source_matches_dispatch_scope(&empty_source, "bucket", ""));
    }

    #[test]
    fn tier_delete_v6_dispatch_roundtrips_bound_source_identity() {
        let je = bound_v6_journal_entry(TierDeleteJournalState::Prepared);

        let encoded = encode_tier_delete_journal_entry(&je).expect("prepared transaction should encode");
        let value: serde_json::Value = serde_json::from_slice(&encoded).expect("transaction should be JSON");
        assert_eq!(value["version"], serde_json::json!(TIER_DELETE_JOURNAL_SOLE_OWNER_VERSION));
        assert_eq!(value["state"], serde_json::json!("Prepared"));
        assert!(value["source"].is_object());

        let decoded = decode_tier_delete_journal_entry(&encoded).expect("prepared transaction should decode");
        assert_eq!(decoded.persisted_version, TIER_DELETE_JOURNAL_SOLE_OWNER_VERSION);
        assert_eq!(decoded.state, TierDeleteJournalState::Prepared);
        assert_eq!(decoded.source, je.source);
        assert_eq!(decoded.dispatch, je.dispatch);
    }

    #[test]
    fn v6_operation_path_isolated_from_v5_and_successor_operations() {
        let first = bound_v6_journal_entry(TierDeleteJournalState::Prepared);
        let first_path = tier_delete_journal_object_name(&first);
        let first_operation = first.dispatch.as_ref().expect("v6 entry should be bound").operation_id;
        assert!(first_path.starts_with(&format!("{TIER_DELETE_JOURNAL_V6_PREFIX}{}/", first_operation.simple())));

        let mut legacy = first.clone();
        legacy.persisted_version = TIER_DELETE_JOURNAL_TRANSACTION_VERSION;
        legacy.dispatch = None;
        let legacy_path = tier_delete_journal_object_name(&legacy);
        assert!(legacy_path.starts_with(TIER_DELETE_JOURNAL_LEGACY_PREFIX));
        assert_ne!(legacy_path, first_path, "an old v5 writer must not address a v6 record");

        let mut successor = first;
        successor
            .dispatch
            .as_mut()
            .expect("successor should remain bound")
            .operation_id = uuid::Uuid::new_v4();
        let successor_path = tier_delete_journal_object_name(&successor);
        assert_ne!(
            successor_path, first_path,
            "a retry after terminal rollback must not reuse the previous operation receipt key"
        );
    }

    #[test]
    fn sole_owner_transaction_is_rejected_by_previous_v5_reader_and_v5_remains_readable() {
        let je = bound_v6_journal_entry(TierDeleteJournalState::Prepared);

        let encoded = encode_tier_delete_journal_entry(&je).expect("sole-owner transaction should encode");
        let mut persisted: serde_json::Value = serde_json::from_slice(&encoded).expect("transaction should be JSON");
        let written_version = persisted["version"].as_u64().expect("journal version should be numeric");
        assert_eq!(written_version, u64::from(TIER_DELETE_JOURNAL_SOLE_OWNER_VERSION));
        assert!(
            written_version > 5,
            "the previous v5 reader must reject sole-owner records before remote cleanup"
        );
        let previous: super::PersistedTierDeleteJournalEntry =
            serde_json::from_slice(&encoded).expect("the previous reader should parse the shared JSON shape");
        let previous_decode = if previous.version > super::TIER_DELETE_JOURNAL_TRANSACTION_VERSION {
            Err(format!("unsupported tier delete journal version {}", previous.version))
        } else {
            previous.into_jentry().map_err(|err| err.to_string())
        };
        assert_eq!(
            previous_decode.expect_err("the previous v5 decoder must fail closed on v6"),
            "unsupported tier delete journal version 6"
        );

        persisted["version"] = serde_json::json!(5);
        persisted
            .as_object_mut()
            .expect("journal must be an object")
            .remove("dispatch");
        let legacy_v5 = serde_json::to_vec(&persisted).expect("v5 compatibility fixture should encode");
        let decoded = decode_tier_delete_journal_entry(&legacy_v5).expect("the new reader must retain v5 compatibility");
        assert_eq!(decoded.persisted_version, TIER_DELETE_JOURNAL_TRANSACTION_VERSION);
        assert_eq!(decoded.state, TierDeleteJournalState::Prepared);
        assert_eq!(decoded.source, je.source);
        let checkpointed = encode_tier_delete_journal_entry(&decoded).expect("compatibility tooling may checkpoint v5");
        let checkpointed: serde_json::Value =
            serde_json::from_slice(&checkpointed).expect("checkpointed transaction should be JSON");
        assert_eq!(checkpointed["version"], serde_json::json!(TIER_DELETE_JOURNAL_TRANSACTION_VERSION));
        assert!(checkpointed.get("dispatch").is_none());
    }

    #[test]
    fn prepared_recovery_blocks_any_live_reference_to_the_remote_version() {
        let je = journal_entry();
        let mut metadata = std::collections::HashMap::new();
        rustfs_utils::http::metadata_compat::insert_str(
            &mut metadata,
            rustfs_utils::http::metadata_compat::SUFFIX_TRANSITION_TIER_DESTINATION_ID,
            rustfs_utils::crypto::hex(je.backend_identity.expect("test journal should bind a backend")),
        );
        let mut info = ObjectInfo {
            user_defined: std::sync::Arc::new(metadata),
            transitioned_object: crate::storage_api_contracts::lifecycle::TransitionedObject {
                name: je.obj_name.clone(),
                version_id: je.version_id.clone(),
                tier: je.tier_name.clone(),
                status: rustfs_filemeta::TRANSITION_COMPLETE.to_string(),
                ..Default::default()
            },
            transition_version_state: rustfs_filemeta::TransitionVersionState::Exact,
            ..Default::default()
        };

        assert!(object_info_references_tier_delete(&info, &je).expect("matching reference should be valid"));
        info.transitioned_object.version_id = "other-version".to_string();
        assert!(!object_info_references_tier_delete(&info, &je).expect("different exact version should be valid"));
        info.transition_version_state = rustfs_filemeta::TransitionVersionState::Unknown;
        assert!(
            object_info_references_tier_delete(&info, &je).expect("legacy unknown reference should fail closed"),
            "an unknown live source may still reference the journaled remote version"
        );
    }

    #[test]
    fn tier_delete_journal_roundtrips_exact_put_response_constraint() {
        let mut exact = journal_entry();
        exact.version_id = uuid::Uuid::nil().to_string();
        exact.version_id_exact = true;
        let mut normalized = exact.clone();
        normalized.version_id_exact = false;

        let encoded = encode_tier_delete_journal_entry(&exact).expect("exact journal entry should encode");
        let persisted: serde_json::Value = serde_json::from_slice(&encoded).expect("exact journal JSON should decode");
        let decoded = decode_tier_delete_journal_entry(&encoded).expect("exact journal entry should decode");

        assert_eq!(persisted["version"], TIER_DELETE_JOURNAL_STATE_VERSION);
        assert_eq!(persisted["version_id_exact"], true);
        assert!(decoded.version_id_exact);
        assert_ne!(tier_delete_journal_object_name(&exact), tier_delete_journal_object_name(&normalized));
    }

    #[test]
    fn tier_delete_journal_rejects_invalid_exact_version_constraints() {
        let identity = vec![7_u8; 32];
        let invalid = [
            serde_json::json!({
                "version": 1,
                "obj_name": "remote/object",
                "version_id": "exact-version",
                "tier_name": "WARM",
                "version_id_exact": true,
            }),
            serde_json::json!({
                "version": 2,
                "obj_name": "remote/object",
                "version_id": "exact-version",
                "tier_name": "WARM",
                "backend_identity": identity,
                "version_id_exact": true,
            }),
            serde_json::json!({
                "version": TIER_DELETE_JOURNAL_EXACT_VERSION,
                "obj_name": "remote/object",
                "version_id": "",
                "tier_name": "WARM",
                "backend_identity": identity,
                "version_id_exact": true,
            }),
            serde_json::json!({
                "version": TIER_DELETE_JOURNAL_EXACT_VERSION,
                "obj_name": "remote/object",
                "version_id": "exact-version",
                "tier_name": "WARM",
                "backend_identity": identity,
            }),
            serde_json::json!({
                "version": TIER_DELETE_JOURNAL_EXACT_VERSION,
                "obj_name": "remote/object",
                "version_id": "exact-version",
                "tier_name": "WARM",
                "backend_identity": identity,
                "version_id_exact": false,
            }),
            serde_json::json!({
                "version": TIER_DELETE_JOURNAL_EXACT_VERSION,
                "obj_name": "remote/object",
                "version_id": "exact-version",
                "tier_name": "WARM",
                "version_id_exact": true,
            }),
        ];

        for persisted in invalid {
            let encoded = serde_json::to_vec(&persisted).expect("invalid journal fixture should encode");
            decode_tier_delete_journal_entry(&encoded).expect_err("invalid exact journal constraint must fail closed");
        }
    }

    #[test]
    fn tier_delete_journal_rejects_conflicting_v4_version_states() {
        let identity = vec![7_u8; 32];
        let invalid = [
            ("known-disabled", "unexpected", false),
            ("suspended-null", "", true),
            ("suspended-null", "null", false),
            ("exact", "", true),
            ("exact", "null", true),
            ("exact", "version", false),
            ("unknown", "version", true),
        ];

        for (state, version_id, exact) in invalid {
            let persisted = serde_json::json!({
                "version": TIER_DELETE_JOURNAL_STATE_VERSION,
                "obj_name": "remote/object",
                "version_id": version_id,
                "tier_name": "WARM",
                "backend_identity": identity,
                "version_id_exact": exact.then_some(true),
                "version_state": state,
            });
            let encoded = serde_json::to_vec(&persisted).expect("invalid journal fixture should encode");
            decode_tier_delete_journal_entry(&encoded).expect_err("conflicting v4 version state must fail closed");
        }
    }

    #[test]
    fn legacy_journals_decode_with_unknown_version_state() {
        let v1 = br#"{"version":1,"obj_name":"remote/object","version_id":"opaque","tier_name":"WARM"}"#;
        let v2 = br#"{"version":2,"obj_name":"remote/object","version_id":"opaque","tier_name":"WARM","backend_identity":[7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7]}"#;

        for payload in [v1.as_slice(), v2.as_slice()] {
            let decoded = decode_tier_delete_journal_entry(payload).expect("legacy journal should decode");
            assert_eq!(decoded.version_state, rustfs_filemeta::TransitionVersionState::Unknown);
            assert!(!decoded.version_id_exact);
        }
    }

    #[test]
    fn legacy_recovery_export_rejects_fields_from_later_journal_versions() {
        let later = bound_v6_journal_entry(TierDeleteJournalState::Prepared);
        let v1 = PersistedTierDeleteJournalEntry {
            version: 1,
            obj_name: "remote/object".to_string(),
            version_id: "opaque".to_string(),
            tier_name: "WARM".to_string(),
            backend_identity: None,
            version_id_exact: None,
            version_state: None,
            state: None,
            source: None,
            dispatch: None,
        };
        let mut v2 = v1.clone();
        v2.version = TIER_DELETE_JOURNAL_VERSION;
        v2.backend_identity = Some([7; 32]);

        let assert_rejected = |persisted: PersistedTierDeleteJournalEntry, schema: &str| {
            let normalized = persisted
                .clone()
                .into_jentry()
                .expect("the generic compatibility decoder should demonstrate the discarded field");
            let object_name = tier_delete_journal_object_name(&normalized);
            let encoded = serde_json::to_vec(&persisted).expect("mixed-version journal fixture should encode");
            let err = validate_legacy_tier_delete_recovery_source(&object_name, schema, &encoded)
                .expect_err("legacy recovery export must reject fields from later versions");
            assert!(err.to_string().contains("later version"));
        };

        let mut invalid_v1 = Vec::new();
        let mut with_backend = v1.clone();
        with_backend.backend_identity = Some([7; 32]);
        invalid_v1.push(with_backend);
        for persisted in [&v1, &v2] {
            let schema = if persisted.version == 1 {
                TIER_DELETE_JOURNAL_V1_RECOVERY_SCHEMA
            } else {
                TIER_DELETE_JOURNAL_V2_RECOVERY_SCHEMA
            };
            let mut invalid = Vec::new();
            let mut with_exact = persisted.clone();
            with_exact.version_id_exact = Some(false);
            invalid.push(with_exact);
            let mut with_version_state = persisted.clone();
            with_version_state.version_state = Some(rustfs_filemeta::TransitionVersionState::Unknown);
            invalid.push(with_version_state);
            let mut with_state = persisted.clone();
            with_state.state = Some(TierDeleteJournalState::Committed);
            invalid.push(with_state);
            let mut with_source = persisted.clone();
            with_source.source = later.source.clone();
            invalid.push(with_source);
            let mut with_dispatch = persisted.clone();
            with_dispatch.dispatch = later.dispatch.clone();
            invalid.push(with_dispatch);
            for record in invalid {
                assert_rejected(record, schema);
            }
        }
        for record in invalid_v1 {
            assert_rejected(record, TIER_DELETE_JOURNAL_V1_RECOVERY_SCHEMA);
        }
    }

    #[test]
    fn tier_delete_journal_path_is_stable_and_sanitized() {
        let je = journal_entry();

        let first = tier_delete_journal_object_name(&je);
        let second = tier_delete_journal_object_name(&je);

        assert_eq!(first, second);
        assert!(first.starts_with("ilm/tier-delete-journal/"));
        assert!(first.ends_with(".json"));
        assert!(!first.contains("remote/object"));
    }

    #[test]
    fn tier_delete_journal_paths_separate_legacy_and_backend_identities() {
        let mut legacy = journal_entry();
        legacy.backend_identity = None;
        legacy.version_id_exact = false;
        legacy.version_state = rustfs_filemeta::TransitionVersionState::Unknown;
        let mut backend_a = journal_entry();
        backend_a.backend_identity = Some([1; 32]);
        let mut backend_b = journal_entry();
        backend_b.backend_identity = Some([2; 32]);

        assert_eq!(
            tier_delete_journal_object_name(&legacy),
            "ilm/tier-delete-journal/5ba6a7eb6338412b771613a6845a42ae5b8e26b5d201323eb01b38c5b42ff300.json"
        );
        assert_ne!(tier_delete_journal_object_name(&legacy), tier_delete_journal_object_name(&backend_a));
        assert_ne!(tier_delete_journal_object_name(&backend_a), tier_delete_journal_object_name(&backend_b));
    }

    #[test]
    fn tier_delete_journal_v2_requires_backend_identity() {
        let payload = br#"{"version":2,"obj_name":"remote/object","version_id":"v1","tier_name":"WARM"}"#;

        let err = decode_tier_delete_journal_entry(payload).expect_err("v2 entry without identity must fail closed");

        assert!(err.to_string().contains("backend identity"));
    }

    #[test]
    fn tier_delete_journal_uses_persisted_transition_destination_identity() {
        let mut je = journal_entry();
        je.backend_identity = None;
        let identity = [9_u8; 32];
        let mut metadata = std::collections::HashMap::new();
        rustfs_utils::http::metadata_compat::insert_str(
            &mut metadata,
            rustfs_utils::http::metadata_compat::SUFFIX_TRANSITION_TIER_DESTINATION_ID,
            rustfs_utils::crypto::hex(identity),
        );

        record_tier_delete_journal_backend_identity(&mut je, &metadata).expect("persisted transition identity should decode");
        let encoded = encode_tier_delete_journal_entry(&je).expect("identity-bound journal should encode");
        let decoded = decode_tier_delete_journal_entry(&encoded).expect("identity-bound journal should decode");

        assert_eq!(decoded.backend_identity, Some(identity));
    }

    #[test]
    fn tier_delete_journal_without_transition_identity_stays_legacy() {
        let mut je = journal_entry();
        je.backend_identity = None;
        je.version_id_exact = false;
        je.version_state = rustfs_filemeta::TransitionVersionState::Unknown;

        let encoded = encode_tier_delete_journal_entry(&je).expect("legacy journal should remain encodable");
        let persisted: serde_json::Value = serde_json::from_slice(&encoded).expect("journal JSON should decode");

        assert_eq!(persisted["version"], 1);
        assert!(persisted["backend_identity"].is_null());
    }

    #[test]
    fn tier_delete_journal_rejects_incomplete_entry() {
        let payload = br#"{"version":1,"obj_name":"","version_id":"v1","tier_name":"WARM"}"#;

        let err = decode_tier_delete_journal_entry(payload).expect_err("incomplete journal entry should be rejected");

        assert!(err.to_string().contains("incomplete"));
    }

    #[test]
    fn tier_delete_journal_recovers_unversioned_tier_entry() {
        // A remote tier that is unversioned records an empty `version_id`. Such a
        // WAL entry must decode successfully so recovery can drive a versionless
        // remote delete, otherwise the remote object is orphaned and the journal
        // file leaks forever.
        let payload = br#"{"version":1,"obj_name":"remote/object","version_id":"","tier_name":"WARM"}"#;

        let decoded = decode_tier_delete_journal_entry(payload).expect("unversioned tier entry should decode");

        assert_eq!(decoded.obj_name, "remote/object");
        assert!(decoded.version_id.is_empty());
        assert_eq!(decoded.tier_name, "WARM");
        assert_eq!(decoded.backend_identity, None);
    }

    #[test]
    fn tier_delete_journal_rejects_missing_tier_name() {
        let payload = br#"{"version":1,"obj_name":"remote/object","version_id":"v1","tier_name":""}"#;

        let err = decode_tier_delete_journal_entry(payload).expect_err("entry missing tier name should be rejected");

        assert!(err.to_string().contains("incomplete"));
    }

    #[test]
    fn tier_delete_journal_rejects_truncated_payload() {
        // A partially written journal file fails at JSON deserialization, so
        // relaxing the empty-version_id check does not admit truncated records.
        let payload = br#"{"version":1,"obj_name":"remote/object","version_id":""#;

        let err = decode_tier_delete_journal_entry(payload).expect_err("truncated journal payload should be rejected");

        assert!(err.to_string().contains("decode tier delete journal failed"));
    }

    fn empty_recovery_pass() -> TierDeleteJournalRecoveryPassStats {
        TierDeleteJournalRecoveryPassStats {
            manifest_pages: 1,
            journal_pages: 1,
            ..Default::default()
        }
    }

    #[test]
    fn tier_delete_journal_recovery_requires_both_completed_empty_queues_for_idle() {
        assert!(tier_delete_journal_recovery_pass_is_idle(&empty_recovery_pass()));
        let mut cases = Vec::new();
        cases.push(TierDeleteJournalRecoveryPassStats::default());
        for change in [
            |stats: &mut TierDeleteJournalRecoveryPassStats| stats.manifest_pages = 0,
            |stats: &mut TierDeleteJournalRecoveryPassStats| stats.journal_pages = 0,
            |stats: &mut TierDeleteJournalRecoveryPassStats| stats.manifest_errors = 1,
            |stats: &mut TierDeleteJournalRecoveryPassStats| stats.journal_errors = 1,
            |stats: &mut TierDeleteJournalRecoveryPassStats| stats.deadline_exhausted = true,
            |stats: &mut TierDeleteJournalRecoveryPassStats| stats.canceled = true,
            |stats: &mut TierDeleteJournalRecoveryPassStats| stats.manifests.scanned = 1,
            |stats: &mut TierDeleteJournalRecoveryPassStats| stats.manifests.retained = 1,
            |stats: &mut TierDeleteJournalRecoveryPassStats| stats.manifests.failed = 1,
            |stats: &mut TierDeleteJournalRecoveryPassStats| stats.manifests.truncated = true,
            |stats: &mut TierDeleteJournalRecoveryPassStats| stats.manifests.next_marker = Some("next".to_owned()),
            |stats: &mut TierDeleteJournalRecoveryPassStats| stats.journals.scanned = 1,
            |stats: &mut TierDeleteJournalRecoveryPassStats| stats.journals.failed = 1,
            |stats: &mut TierDeleteJournalRecoveryPassStats| stats.journals.truncated = true,
            |stats: &mut TierDeleteJournalRecoveryPassStats| stats.journals.next_marker = Some("next".to_owned()),
        ] {
            let mut stats = empty_recovery_pass();
            change(&mut stats);
            cases.push(stats);
        }
        for stats in cases {
            assert!(
                !tier_delete_journal_recovery_pass_is_idle(&stats),
                "unfinished recovery was considered idle: {stats:?}"
            );
        }
    }

    #[test]
    fn tier_delete_journal_recovery_jitter_preserves_discovery_bounds() {
        for delay in [
            Duration::ZERO,
            Duration::from_secs(60),
            Duration::from_secs(120),
            Duration::from_secs(300),
            Duration::MAX,
        ] {
            for percent in [90, 100, 110] {
                let jittered = bounded_tier_delete_journal_recovery_delay(delay, percent);
                assert!(jittered >= TIER_DELETE_JOURNAL_RECOVERY_INTERVAL);
                assert!(jittered <= TIER_DELETE_JOURNAL_RECOVERY_MAX_IDLE_INTERVAL);
                if delay == Duration::from_secs(120) {
                    assert!((Duration::from_secs(108)..=Duration::from_secs(132)).contains(&jittered));
                }
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn tier_delete_journal_recovery_loop_starts_immediately_backs_off_and_wakes() {
        let cancel = CancellationToken::new();
        let wake = tokio::sync::Notify::new();
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let started = tokio::time::Instant::now();
        let recovery = drive_tier_delete_journal_recovery(
            &cancel,
            async || wake.notified().await,
            async || {
                tx.send(tokio::time::Instant::now()).expect("test must observe each pass");
                empty_recovery_pass()
            },
            |delay| bounded_tier_delete_journal_recovery_delay(delay, 110),
        );
        let exercise = async {
            assert_eq!(rx.recv().await.expect("startup recovery must run"), started);
            let mut elapsed = Duration::ZERO;
            for delay in [66, 132, 264, 300, 300] {
                tokio::time::advance(Duration::from_secs(delay - 1)).await;
                tokio::task::yield_now().await;
                assert!(rx.try_recv().is_err(), "idle pass ran before its backoff");
                tokio::time::advance(Duration::from_secs(1)).await;
                elapsed += Duration::from_secs(delay);
                assert_eq!(rx.recv().await.expect("bounded idle recovery must run"), started + elapsed);
            }
            wake.notify_one();
            assert_eq!(rx.recv().await.expect("notification must bypass idle delay"), started + elapsed);
            let first_idle_delay = Duration::from_secs(66);
            tokio::time::advance(first_idle_delay).await;
            assert_eq!(
                rx.recv().await.expect("wakeup must reset idle backoff"),
                started + elapsed + first_idle_delay
            );
            cancel.cancel();
        };
        tokio::join!(recovery, exercise);
    }

    #[tokio::test(start_paused = true)]
    async fn tier_delete_journal_recovery_loop_preserves_known_work_tick_deadline() {
        let cancel = CancellationToken::new();
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let started = tokio::time::Instant::now();
        let mut pass = 0;
        let recovery = drive_tier_delete_journal_recovery(
            &cancel,
            async || std::future::pending::<()>().await,
            async || {
                tx.send(tokio::time::Instant::now()).expect("test must observe each pass");
                pass += 1;
                if pass <= 3 {
                    return empty_recovery_pass();
                }
                if pass == 4 {
                    tokio::time::sleep(Duration::from_secs(40)).await;
                }
                let mut stats = empty_recovery_pass();
                match pass {
                    4 => {
                        stats.manifests = TierDeleteDispatchManifestRecoveryStats {
                            retained: 1,
                            scanned: 1,
                            ..Default::default()
                        }
                    }
                    5 => stats.manifest_errors = 1,
                    6 => stats.journal_errors = 1,
                    7 => stats.manifests.truncated = true,
                    8 => stats.journals.failed = 1,
                    9 => stats.deadline_exhausted = true,
                    _ => stats.journals.next_marker = Some("next-page".to_owned()),
                }
                stats
            },
            std::convert::identity,
        );
        let exercise = async {
            for expected in [0, 60, 180, 420] {
                assert_eq!(
                    rx.recv().await.expect("idle and work passes must run"),
                    started + Duration::from_secs(expected)
                );
            }
            tokio::time::advance(Duration::from_secs(59)).await;
            tokio::task::yield_now().await;
            assert!(rx.try_recv().is_err(), "known work ran before the next tick");
            tokio::time::advance(Duration::from_secs(1)).await;
            for expected in [480, 540, 600, 660, 720, 780, 840] {
                assert_eq!(
                    rx.recv().await.expect("unfinished work must retain the base tick deadline"),
                    started + Duration::from_secs(expected)
                );
            }
            cancel.cancel();
        };
        tokio::join!(recovery, exercise);
    }

    #[tokio::test(start_paused = true)]
    async fn tier_delete_journal_recovery_loop_keeps_wakeup_received_during_a_pass() {
        let cancel = CancellationToken::new();
        let wake = tokio::sync::Notify::new();
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let started = tokio::time::Instant::now();
        let mut first = true;
        let recovery = drive_tier_delete_journal_recovery(
            &cancel,
            async || wake.notified().await,
            async || {
                tx.send(tokio::time::Instant::now()).expect("test must observe each pass");
                if first {
                    first = false;
                    tokio::time::sleep(Duration::from_secs(40)).await;
                }
                empty_recovery_pass()
            },
            std::convert::identity,
        );
        let exercise = async {
            assert_eq!(rx.recv().await.expect("startup recovery must run"), started);
            wake.notify_one();
            tokio::time::advance(Duration::from_secs(40)).await;
            assert_eq!(
                rx.recv().await.expect("a notification during recovery must remain pending"),
                started + Duration::from_secs(40)
            );
            cancel.cancel();
        };
        tokio::join!(recovery, exercise);
    }

    #[tokio::test(start_paused = true)]
    async fn tier_delete_journal_recovery_loop_cancellation_wins_over_ready_wakeup() {
        let cancel = CancellationToken::new();
        cancel.cancel();
        drive_tier_delete_journal_recovery(
            &cancel,
            async || {},
            async || panic!("shutdown must prevent admission even when a wakeup and startup tick are ready"),
            std::convert::identity,
        )
        .await;
    }

    #[tokio::test]
    async fn tier_delete_journal_recovery_has_a_hard_outer_timeout() {
        let result = await_tier_delete_journal_recovery(
            &CancellationToken::new(),
            Duration::from_millis(10),
            std::future::pending::<Result<()>>(),
        )
        .await
        .expect("an elapsed timeout should return a recovery error")
        .expect_err("a permanently pending recovery must time out");

        assert!(result.to_string().contains("recovery timed out"), "{result}");
    }

    #[tokio::test]
    async fn tier_delete_journal_recovery_drops_in_flight_work_on_shutdown() {
        let cancel = CancellationToken::new();
        cancel.cancel();

        let result =
            await_tier_delete_journal_recovery(&cancel, Duration::from_secs(30), std::future::pending::<Result<()>>()).await;

        assert!(result.is_none(), "shutdown must cancel the in-flight recovery future");
    }
}
