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

use super::rebalance::support::{LatestObjectInfoCandidate, resolve_latest_object_info_candidates_with_pool_state};
use super::*;
use crate::bucket::lifecycle::{
    bucket_lifecycle_ops::{enqueue_committed_free_versions, eval_action_from_lifecycle},
    get_expiry_configs,
    tier_delete_journal::{
        ActiveTierDeleteDispatch, EVENT_LIFECYCLE_TIER_DELETE_JOURNAL, LOG_COMPONENT_ECSTORE, LOG_SUBSYSTEM_LIFECYCLE,
        TierDeleteChunkParentInspection, complete_tier_delete_chunk_parent, complete_tier_delete_dispatch,
        inspect_tier_delete_chunk_parent, prepare_tier_delete_chunk_dispatch, prepare_tier_delete_dispatch,
        record_tier_delete_journal_backend_identity, resume_tier_delete_dispatch, tier_delete_dispatch_batch_limit,
        tier_delete_journal_object_name, tier_delete_source_matches_dispatch_scope,
    },
    tier_sweeper::{
        Jentry, TierDeleteSourceIdentity, attach_tier_delete_source, transitioned_delete_journal_entry_for_source,
        transitioned_force_delete_journal_entry,
    },
};
use crate::bucket::metadata_sys::{
    BucketAuthorityFence, acquire_bucket_metadata_transaction_read_lock_in, get_cached_bucket_incarnation_id_in,
    get_delete_config_from_disk_in, get_object_lock_and_quota_config_from_disk_with_guard_in,
    get_object_lock_config_and_incarnation_from_disk_with_guard_in,
};
use crate::bucket::object_lock::objectlock_sys::{
    check_object_lock_for_deletion_with_state, ensure_recursive_force_delete_allowed_for_state,
};
use crate::bucket::replication::{DeleteReplicationConfigSnapshot, ReplicationObjectBridge};
use crate::bucket::versioning::VersioningApi;
use crate::core::pools::{DecommissionCapacityAdmission, DecommissionCapacityOwner, ensure_decommission_capacity_mutation_id};
use crate::diagnostics::object_lock::ObjectLockAttempt;
use crate::disk::{CurrentDeleteGeneration, OldCurrentSize};
use crate::object_api::{
    NamespaceLockFence, ObjectLockConfigSnapshot, ScannerPublicationCommitScopeGuard, ScannerPublicationCommitState,
    TierFreeVersionReceiptSink,
};
use crate::services::notification_sys::{
    TierDeleteJournalFleetProofToken, acquire_tier_delete_journal_fleet_proof, tier_delete_journal_fleet_proof_matches,
    tier_delete_journal_topology_generation,
};
use crate::services::tier::tier::{TierConfigMgr, TierDestinationId, TierOperationLease, tier_destination_id_from_metadata};
use crate::set_disk::{
    KeyAbsence, SetDisks, get_lock_acquire_timeout, get_object_lock_diag_slow_acquire_threshold,
    get_object_lock_diag_slow_hold_threshold, is_lock_optimization_enabled, is_object_lock_diag_enabled,
};
use crate::storage_api_contracts::{
    namespace::NamespaceLocking as _,
    object::{DeleteAccounting, ObjectIO as _, ObjectOperations as _},
};
use futures::{StreamExt as _, TryStreamExt as _};
use parking_lot::Mutex as ParkingMutex;
use rustfs_filemeta::ObjectPartInfo;
use rustfs_io_metrics::{
    record_object_lock_diag_acquire_duration, record_object_lock_diag_hold_duration, record_object_lock_diag_slow_acquire,
    record_object_lock_diag_slow_hold,
};
use std::collections::HashSet;
use std::{
    fmt,
    pin::Pin,
    sync::atomic::{AtomicBool, Ordering},
    task::{Context, Poll},
    time::{Duration, Instant},
};
use tokio::io::{AsyncRead, ReadBuf};

#[cfg(not(test))]
const RECURSIVE_DELETE_VERSION_SCAN_PAGE_SIZE: i32 = 1000;
#[cfg(test)]
const RECURSIVE_DELETE_VERSION_SCAN_PAGE_SIZE: i32 = 2;
const RESTORE_WORKER_LOCK_PREFIX: &str = "ilm/restore-worker-locks";
const RESTORE_WORKER_LOCK_PROBE_TIMEOUT: Duration = Duration::from_millis(50);
const TIER_DELETE_DISPATCH_LOCAL_REPLAY_CONCURRENCY: usize = 16;

type DeleteObjectsJournalResult = (Vec<DeletedObject>, Vec<Option<Error>>, Vec<Option<DeleteAccounting>>);

/// The current version controls HTTP conditions and commit ordering. A suspended
/// bucket can replace a different, older null version while retaining the current UUID.
pub(crate) struct PutPredecessors {
    current: Option<ObjectInfo>,
    replaced: ReplacedPutVersion,
    had_live_version: bool,
}

enum ReplacedPutVersion {
    Current,
    New,
    Historical(Box<ObjectInfo>),
}

impl PutPredecessors {
    pub(crate) fn current(&self) -> Option<&ObjectInfo> {
        self.current.as_ref()
    }

    pub(crate) fn replaced(&self) -> Option<&ObjectInfo> {
        match &self.replaced {
            ReplacedPutVersion::Current => self.current(),
            ReplacedPutVersion::New => None,
            ReplacedPutVersion::Historical(version) => Some(version),
        }
    }

    pub(crate) fn commit_time(&self, now: OffsetDateTime) -> Result<OffsetDateTime> {
        SetDisks::next_version_commit_time(self.current().and_then(|info| info.mod_time), now)
    }

    pub(crate) fn usage_receipt(&self) -> Result<crate::data_usage::PutUsageReceipt> {
        crate::data_usage::PutUsageReceipt::from_predecessors(self.had_live_version, self.replaced())
    }
}

fn install_tier_free_version_receipt_sink(opts: &mut ObjectOptions) -> Option<TierFreeVersionReceiptSink> {
    if opts.tier_free_version_receipt_sink.is_some() || opts.skip_free_version || opts.delete_prefix {
        return None;
    }

    let sink = TierFreeVersionReceiptSink::new();
    opts.tier_free_version_receipt_sink = Some(sink.clone());
    Some(sink)
}

async fn enqueue_recorded_tier_free_versions(store: &ECStore, sink: Option<TierFreeVersionReceiptSink>) -> usize {
    let Some(sink) = sink else {
        return 0;
    };
    let Ok(receipts) = sink.drain() else {
        return 0;
    };
    enqueue_committed_free_versions(store, receipts).await
}

fn build_tier_delete_journal_entry(
    bucket: &str,
    object: &str,
    opts: &ObjectOptions,
    source: &ObjectInfo,
) -> Result<Option<Jentry>> {
    let version_id = opts.version_id.as_deref().map(Uuid::parse_str).transpose()?;
    let source_object = decode_dir_object(object);
    let entry = if opts.delete_prefix {
        transitioned_force_delete_journal_entry(&source.transitioned_object, source.transition_version_state).map(|mut je| {
            attach_tier_delete_source(&mut je, bucket, source_object.as_str(), source, opts.versioned, opts.version_suspended);
            je
        })
    } else {
        transitioned_delete_journal_entry_for_source(
            version_id,
            opts.versioned,
            opts.version_suspended,
            bucket,
            source_object.as_str(),
            source,
        )
    };
    let Some(mut je) = entry else {
        let lifecycle_exact_object_delete_all = opts.delete_prefix_object && opts.lifecycle_delete_all.is_some();
        if opts.delete_prefix
            && !lifecycle_exact_object_delete_all
            && source.transitioned_object.status == rustfs_filemeta::TRANSITION_COMPLETE
        {
            return Err(Error::other(
                "recursive prefix delete cannot preserve a transitioned source with legacy Unknown remote-version state",
            ));
        }
        return Ok(None);
    };
    record_tier_delete_journal_backend_identity(&mut je, &source.user_defined).map_err(Error::other)?;
    if opts.delete_prefix && !je.can_replace_tier_free_version() {
        return Err(Error::other(
            "recursive prefix delete requires a stable transitioned source and destination identity",
        ));
    }
    Ok(Some(je))
}

async fn prepare_prefix_tier_delete_journal_entries(
    api: &Arc<ECStore>,
    bucket: &str,
    prefix: &str,
    opts: &ObjectOptions,
) -> Result<PreparedPrefixTierDelete> {
    prepare_prefix_tier_delete_journal_entries_inner(api, bucket, prefix, opts)
        .boxed()
        .await
}

type TierDeleteLeaseReference = (String, Option<TierDestinationId>);

fn tier_delete_walk_cancellation_is_expected(truncated: bool, limit_cancellation: bool, error: &Error) -> bool {
    truncated && limit_cancellation && matches!(error, Error::OperationCanceled)
}

fn combine_tier_delete_walk_results(results: impl IntoIterator<Item = Result<()>>) -> Result<()> {
    let mut cancelled = false;
    for result in results {
        match result {
            Ok(()) => {}
            Err(Error::OperationCanceled) => cancelled = true,
            Err(err) => return Err(err),
        }
    }
    if cancelled { Err(Error::OperationCanceled) } else { Ok(()) }
}

async fn acquire_prefix_tier_delete_reference_leases(
    api: &Arc<ECStore>,
    tier_references: &std::collections::HashSet<TierDeleteLeaseReference>,
) -> Result<Vec<TierOperationLease>> {
    let mut tier_references = tier_references.iter().cloned().collect::<Vec<_>>();
    tier_references.sort_unstable();
    let mut leases = Vec::with_capacity(tier_references.len());
    for (tier_name, backend_identity) in tier_references {
        let lease = match backend_identity {
            Some(backend_identity) => {
                TierConfigMgr::acquire_operation_lease_for_backend_identity(&api.tier_config_mgr(), &tier_name, backend_identity)
                    .await
            }
            None => TierConfigMgr::acquire_operation_lease(&api.tier_config_mgr(), &tier_name).await,
        }
        .map_err(Error::other)?;
        leases.push(lease);
    }
    Ok(leases)
}

async fn acquire_prefix_tier_delete_leases(api: &Arc<ECStore>, entries: &[Jentry]) -> Result<Vec<TierOperationLease>> {
    let tier_references = entries
        .iter()
        .map(|entry| (entry.tier_name.clone(), entry.backend_identity))
        .collect::<std::collections::HashSet<_>>();
    acquire_prefix_tier_delete_reference_leases(api, &tier_references).await
}

async fn prepare_prefix_tier_delete_journal_entries_inner(
    api: &Arc<ECStore>,
    bucket: &str,
    prefix: &str,
    opts: &ObjectOptions,
) -> Result<PreparedPrefixTierDelete> {
    let (chunk_parent_active, legacy_manifest_active, chunk_parent_topology_generation) = if is_meta_bucketname(bucket) {
        (false, false, None)
    } else {
        let bucket_incarnation = opts.expected_bucket_incarnation_id.ok_or(StorageError::PreconditionFailed)?;
        let bucket_fence = opts
            .bucket_lifecycle_lock_fence
            .as_ref()
            .ok_or_else(|| Error::other("tier delete dispatch requires a bucket lifecycle write fence"))?;
        match inspect_tier_delete_chunk_parent(Arc::clone(api), bucket, bucket_incarnation, prefix, bucket_fence)
            .boxed()
            .await?
        {
            TierDeleteChunkParentInspection::NoParent => (false, false, None),
            TierDeleteChunkParentInspection::LegacyManifest => (false, true, None),
            TierDeleteChunkParentInspection::Ready(topology_generation) => (true, false, Some(topology_generation)),
            TierDeleteChunkParentInspection::Resume(dispatch) => {
                let leases = acquire_prefix_tier_delete_leases(api, dispatch.entries()?).await?;
                return Ok(PreparedPrefixTierDelete {
                    dispatch: Some(*dispatch),
                    chunk_parent_active: true,
                    chunk_parent_fleet_proof: None,
                    _leases: leases,
                });
            }
            TierDeleteChunkParentInspection::RetryRequired => {
                return Err(Error::other("tier delete chunk parent made durable progress; retry the next batch"));
            }
        }
    };
    let mut tier_references = std::collections::HashSet::<(String, Option<TierDestinationId>)>::new();
    let mut entries_by_name = std::collections::BTreeMap::new();
    let batch_limit = tier_delete_dispatch_batch_limit();
    let logical_prefix = decode_dir_object(prefix);
    let exact_object = opts.delete_prefix_object.then(|| logical_prefix.clone());
    let physical_sets = api
        .pools
        .iter()
        .flat_map(|pool| pool.disk_set.iter().cloned())
        .collect::<Vec<_>>();
    let (tx, mut rx) = tokio::sync::mpsc::channel::<ObjectInfoOrErr>(100);
    let cancellation = tokio_util::sync::CancellationToken::new();
    let limit_cancellation = Arc::new(AtomicBool::new(false));
    let walk_cancel = cancellation.clone();
    let bucket_owned = bucket.to_string();
    let prefix_owned = prefix.to_string();
    let walk = async move {
        let results = futures::stream::iter(physical_sets.into_iter().map(|set| {
            let tx = tx.clone();
            let cancellation = walk_cancel.clone();
            let bucket = bucket_owned.clone();
            let prefix = prefix_owned.clone();
            async move {
                let result = set
                    .walk(
                        cancellation.clone(),
                        &bucket,
                        &prefix,
                        tx,
                        WalkOptions {
                            include_free_versions: true,
                            walkdir_timeout: Some(Duration::ZERO),
                            ..Default::default()
                        },
                    )
                    .await;
                if result.is_err() {
                    cancellation.cancel();
                }
                result
            }
        }))
        .buffer_unordered(4)
        .collect::<Vec<_>>()
        .await;
        drop(tx);
        combine_tier_delete_walk_results(results)
    };
    let collect_limit_cancellation = limit_cancellation.clone();
    let collect = async {
        let mut truncated = false;
        while let Some(result) = rx.recv().await {
            if let Some(err) = result.err {
                // Once limit + 1 has been observed this request can authorize
                // only the exact retained batch; it cannot infer prefix
                // absence or run the raw delete. Drain only the explicit
                // cancellation fallout; a real walker error must still fail
                // the request even when another set reached the limit first.
                if tier_delete_walk_cancellation_is_expected(truncated, collect_limit_cancellation.load(Ordering::Acquire), &err)
                {
                    continue;
                }
                cancellation.cancel();
                return Err(err);
            }
            if truncated {
                continue;
            }
            let Some(source) = result.item else {
                continue;
            };
            let object = decode_dir_object(&source.name);
            if exact_object.as_ref().is_some_and(|expected| expected != &object) {
                continue;
            }
            if exact_object.is_none() && !object.starts_with(&logical_prefix) {
                continue;
            }
            if source.transitioned_object.free_version {
                cancellation.cancel();
                return Err(Error::other(
                    "recursive prefix delete cannot discard an existing tier free-version cleanup obligation",
                ));
            }
            let tier_reference = if source.transitioned_object.status == rustfs_filemeta::TRANSITION_COMPLETE {
                let backend_identity = tier_destination_id_from_metadata(&source.user_defined).map_err(Error::other)?;
                Some((source.transitioned_object.tier.clone(), backend_identity))
            } else {
                None
            };
            if let Some(entry) = build_tier_delete_journal_entry(bucket, &object, opts, &source)? {
                let name = tier_delete_journal_object_name(&entry);
                let at_limit = entries_by_name.len() == batch_limit;
                match entries_by_name.entry(name) {
                    std::collections::btree_map::Entry::Occupied(_) => {}
                    std::collections::btree_map::Entry::Vacant(_) if at_limit => {
                        truncated = true;
                        collect_limit_cancellation.store(true, Ordering::Release);
                        cancellation.cancel();
                    }
                    std::collections::btree_map::Entry::Vacant(slot) => {
                        if let Some(tier_reference) = tier_reference {
                            tier_references.insert(tier_reference);
                        }
                        slot.insert(entry);
                    }
                }
            } else if let Some(tier_reference) = tier_reference {
                tier_references.insert(tier_reference);
            }
        }
        Ok(truncated)
    };
    let (walk_result, collect_result) = tokio::join!(walk, collect);
    let truncated = collect_result?;
    // A truncated walk normally reports OperationCanceled from the physical
    // walkers. That cancellation is expected; any other result is a genuine
    // scan failure and cannot be hidden by the bounded batch.
    if let Err(err) = walk_result
        && !tier_delete_walk_cancellation_is_expected(truncated, limit_cancellation.load(Ordering::Acquire), &err)
    {
        return Err(err);
    }
    let entries = entries_by_name.into_values().collect::<Vec<_>>();
    let mut leased_tier_references = tier_references;
    let mut leases = acquire_prefix_tier_delete_reference_leases(api, &leased_tier_references).await?;
    if entries.is_empty() {
        let chunk_parent_fleet_proof = if let Some(expected_topology) = chunk_parent_topology_generation.as_deref() {
            let fleet_proof = acquire_tier_delete_journal_fleet_proof()
                .ok_or_else(|| Error::other("tier delete chunk parent fleet capability is unavailable"))?;
            if tier_delete_journal_topology_generation(&fleet_proof) != expected_topology {
                return Err(Error::other("tier delete chunk parent topology changed during final source scan"));
            }
            Some(fleet_proof)
        } else {
            None
        };
        return Ok(PreparedPrefixTierDelete {
            dispatch: None,
            chunk_parent_active,
            chunk_parent_fleet_proof,
            _leases: leases,
        });
    }

    let bucket_incarnation = opts.expected_bucket_incarnation_id.ok_or(StorageError::PreconditionFailed)?;
    let bucket_fence = opts
        .bucket_lifecycle_lock_fence
        .as_ref()
        .ok_or_else(|| Error::other("tier delete dispatch requires a bucket lifecycle write fence"))?;
    let fleet_proof = acquire_tier_delete_journal_fleet_proof()
        .ok_or_else(|| Error::other("tier delete journal v6 fleet capability is unavailable"))?;
    if chunk_parent_topology_generation
        .as_deref()
        .is_some_and(|expected| tier_delete_journal_topology_generation(&fleet_proof) != expected)
    {
        return Err(Error::other("tier delete chunk parent topology changed during source scan"));
    }
    let mut dispatch = if !legacy_manifest_active && (chunk_parent_active || truncated) {
        prepare_tier_delete_chunk_dispatch(
            Arc::clone(api),
            bucket,
            bucket_incarnation,
            prefix,
            entries,
            truncated && !chunk_parent_active,
            fleet_proof,
            bucket_fence,
        )
        .boxed()
        .await?
    } else if legacy_manifest_active && truncated {
        resume_tier_delete_dispatch(Arc::clone(api), bucket, bucket_incarnation, prefix, entries, fleet_proof, bucket_fence)
            .await?
    } else {
        prepare_tier_delete_dispatch(Arc::clone(api), bucket, bucket_incarnation, prefix, entries, fleet_proof, bucket_fence)
            .await?
    };
    // A resumed legacy authorization may own predecessors that are absent
    // from this bounded scan. Pin every backend generation in the actual
    // permit before any local mutation, while avoiding duplicate leases for
    // entries already covered by the scan.
    let additional_tier_references = dispatch
        .entries()?
        .iter()
        .map(|entry| (entry.tier_name.clone(), entry.backend_identity))
        .filter(|reference| leased_tier_references.insert(reference.clone()))
        .collect::<std::collections::HashSet<_>>();
    leases.extend(acquire_prefix_tier_delete_reference_leases(api, &additional_tier_references).await?);
    if legacy_manifest_active && truncated {
        dispatch.require_exact_predecessor_replay();
    }
    Ok(PreparedPrefixTierDelete {
        dispatch: Some(dispatch),
        chunk_parent_active: chunk_parent_active || truncated,
        chunk_parent_fleet_proof: None,
        _leases: leases,
    })
}

struct PreparedPrefixTierDelete {
    dispatch: Option<crate::bucket::lifecycle::tier_delete_journal::PreparedTierDeleteDispatch>,
    chunk_parent_active: bool,
    chunk_parent_fleet_proof: Option<TierDeleteJournalFleetProofToken>,
    _leases: Vec<TierOperationLease>,
}

#[cfg(all(test, feature = "test-util"))]
struct PrefixDeleteAfterJournalPrepareBarrierState {
    bucket: String,
    prefix: String,
    arrived: tokio::sync::Notify,
    release: tokio::sync::Notify,
}

#[cfg(all(test, feature = "test-util"))]
pub(crate) struct PrefixDeleteAfterJournalPrepareBarrier {
    state: Arc<PrefixDeleteAfterJournalPrepareBarrierState>,
}

#[cfg(all(test, feature = "test-util"))]
static PREFIX_DELETE_AFTER_JOURNAL_PREPARE_BARRIER: std::sync::OnceLock<
    std::sync::Mutex<Option<Arc<PrefixDeleteAfterJournalPrepareBarrierState>>>,
> = std::sync::OnceLock::new();

#[cfg(all(test, feature = "test-util"))]
impl PrefixDeleteAfterJournalPrepareBarrier {
    pub(crate) fn install(bucket: &str, prefix: &str) -> Self {
        let state = Arc::new(PrefixDeleteAfterJournalPrepareBarrierState {
            bucket: bucket.to_string(),
            prefix: prefix.to_string(),
            arrived: tokio::sync::Notify::new(),
            release: tokio::sync::Notify::new(),
        });
        let mut slot = PREFIX_DELETE_AFTER_JOURNAL_PREPARE_BARRIER
            .get_or_init(|| std::sync::Mutex::new(None))
            .lock()
            .expect("prefix journal barrier mutex should not poison");
        assert!(slot.is_none(), "prefix journal barrier must not already be installed");
        *slot = Some(Arc::clone(&state));
        Self { state }
    }

    pub(crate) async fn wait_until_paused(&self) {
        self.state.arrived.notified().await;
    }

    pub(crate) fn release(&self) {
        self.state.release.notify_one();
    }
}

#[cfg(all(test, feature = "test-util"))]
impl Drop for PrefixDeleteAfterJournalPrepareBarrier {
    fn drop(&mut self) {
        self.state.release.notify_one();
        if let Some(slot) = PREFIX_DELETE_AFTER_JOURNAL_PREPARE_BARRIER.get() {
            let mut slot = slot.lock().expect("prefix journal barrier mutex should not poison");
            if slot.as_ref().is_some_and(|installed| Arc::ptr_eq(installed, &self.state)) {
                *slot = None;
            }
        }
    }
}

#[cfg(all(test, feature = "test-util"))]
async fn pause_prefix_delete_after_journal_prepare(bucket: &str, prefix: &str) {
    let state = PREFIX_DELETE_AFTER_JOURNAL_PREPARE_BARRIER
        .get_or_init(|| std::sync::Mutex::new(None))
        .lock()
        .expect("prefix journal barrier mutex should not poison")
        .as_ref()
        .filter(|state| state.bucket == bucket && state.prefix == prefix)
        .cloned();
    if let Some(state) = state {
        state.arrived.notify_one();
        state.release.notified().await;
    }
}

// Construct only the selected operation off the caller's poll frame. A plain prefix
// delete must not carry the journal state machine into the nested per-disk delete.
#[inline(never)]
fn delete_prefix_with_tier_delete_journal<'a>(
    store: &'a ECStore,
    bucket: &'a str,
    object: &'a str,
    opts: &'a ObjectOptions,
    tier_journal_api: Option<&'a Arc<ECStore>>,
) -> futures::future::BoxFuture<'a, Result<()>> {
    match tier_journal_api {
        Some(api) => Box::pin(delete_prefix_with_active_tier_journal(store, bucket, object, opts, api)),
        None => Box::pin(store.delete_prefix(bucket, object, opts)),
    }
}

async fn delete_prefix_with_active_tier_journal(
    store: &ECStore,
    bucket: &str,
    object: &str,
    opts: &ObjectOptions,
    api: &Arc<ECStore>,
) -> Result<()> {
    async move {
        let PreparedPrefixTierDelete {
            dispatch,
            chunk_parent_active,
            chunk_parent_fleet_proof,
            _leases,
        } = prepare_prefix_tier_delete_journal_entries(api, bucket, object, opts).await?;
        let Some(dispatch) = dispatch else {
            // There is no new remote-cleanup candidate. Keep compatibility-path
            // tier leases and, for a chunked final pass, the matching parent fleet
            // proof alive until local deletion and parent completion both commit.
            let _tier_leases = _leases;
            let mut operation_opts = opts.clone();
            // `tier_delete_journal_api` means a v6 dispatch authorization must be
            // present at every destructive phase.  With no v6 candidate, clear
            // that marker so ordinary objects use the local path and legacy
            // transitioned metadata retains its FreeVersion fallback.
            operation_opts.tier_delete_journal_api = None;
            operation_opts.tier_delete_dispatch_authorization = None;
            let parent_fleet_proof = if chunk_parent_active {
                Some(
                    chunk_parent_fleet_proof
                        .as_ref()
                        .filter(|proof| tier_delete_journal_fleet_proof_matches(proof))
                        .ok_or_else(|| Error::other("tier delete chunk parent fleet proof changed before final deletion"))?,
                )
            } else {
                None
            };
            store.delete_prefix(bucket, object, &operation_opts).await?;
            if let Some(parent_fleet_proof) = parent_fleet_proof {
                #[cfg(all(test, feature = "test-util"))]
                crate::bucket::lifecycle::tier_delete_journal::tier_delete_chunk_test_pause(
                    crate::bucket::lifecycle::tier_delete_journal::TierDeleteChunkTestStage::FinalLocalDeletionCompleted,
                )
                .await;
                let bucket_incarnation = opts.expected_bucket_incarnation_id.ok_or(StorageError::PreconditionFailed)?;
                let bucket_fence = opts
                    .bucket_lifecycle_lock_fence
                    .as_ref()
                    .ok_or_else(|| Error::other("tier delete dispatch requires a bucket lifecycle write fence"))?;
                if !complete_tier_delete_chunk_parent(
                    Arc::clone(api),
                    bucket,
                    bucket_incarnation,
                    object,
                    bucket_fence,
                    parent_fleet_proof,
                )
                .boxed()
                .await?
                {
                    return Err(Error::other("tier delete chunk parent disappeared after final local deletion"));
                }
            }
            return Ok(());
        };
        let bucket_incarnation = opts.expected_bucket_incarnation_id.ok_or(StorageError::PreconditionFailed)?;
        let bucket_fence = opts
            .bucket_lifecycle_lock_fence
            .as_ref()
            .ok_or_else(|| Error::other("tier delete dispatch requires a bucket lifecycle write fence"))?;
        let active = dispatch.consume(bucket, bucket_incarnation, object)?;
        let mut operation_opts = opts.clone();
        operation_opts.tier_delete_dispatch_authorization = Some(active.authorization());

        #[cfg(all(test, feature = "test-util"))]
        pause_prefix_delete_after_journal_prepare(bucket, object).await;

        // Keep every backend generation lease until the whole local operation has
        // either committed its journal set or returned an ambiguous mutation.
        let _tier_leases = _leases;
        if active.predecessor_replay_required() || active.is_chunked() {
            replay_authorized_tier_delete_sources(store, bucket, object, &active, &operation_opts).await?;
            #[cfg(all(test, feature = "test-util"))]
            if active.is_chunked() {
                crate::bucket::lifecycle::tier_delete_journal::tier_delete_chunk_test_pause(
                    crate::bucket::lifecycle::tier_delete_journal::TierDeleteChunkTestStage::LocalReplayCompleted,
                )
                .await;
            }
            complete_tier_delete_dispatch(Arc::clone(api), &active, bucket_fence).await?;
            if active.is_chunked() {
                return Err(Error::other("tier delete chunk completed; retry the next durable batch"));
            }
            return Err(Error::other("authorized tier delete predecessor completed; retry the successor dispatch"));
        }
        let result = store.delete_prefix(bucket, object, &operation_opts).await;
        match result {
            Ok(()) => {
                if let Err(err) = complete_tier_delete_dispatch(Arc::clone(api), &active, bucket_fence).await {
                    warn!(
                        event = EVENT_LIFECYCLE_TIER_DELETE_JOURNAL,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_LIFECYCLE,
                        bucket,
                        prefix = object,
                        error = ?err,
                        "Prefix deletion committed with durable tier cleanup pending"
                    );
                }
                Ok(())
            }
            // Once DispatchAuthorized exists, every failure is mutation-ambiguous.
            // Recovery decides from physical proof; never abort the journals here.
            Err(err) => Err(err),
        }
    }
    .boxed()
    .await
}

async fn replay_authorized_tier_delete_sources(
    store: &ECStore,
    bucket: &str,
    prefix: &str,
    active: &ActiveTierDeleteDispatch,
    opts: &ObjectOptions,
) -> Result<()> {
    let _publication_scope_guard = opts
        .scanner_publication_commit_scope
        .clone()
        .map(ScannerPublicationCommitScopeGuard::new);
    let publication_scope = opts.scanner_publication_commit_scope.as_ref();
    let bucket_incarnation = opts.expected_bucket_incarnation_id.ok_or(StorageError::PreconditionFailed)?;
    let bucket_fence = opts
        .bucket_lifecycle_lock_fence
        .as_ref()
        .ok_or_else(|| Error::other("tier delete dispatch requires a bucket lifecycle write fence"))?;
    let authorization = active.authorization();
    authorization.mark_mutation_started(bucket, bucket_incarnation, prefix)?;

    let mut source_objects = std::collections::HashSet::with_capacity(active.entries().len());
    for entry in active.entries() {
        let source = entry
            .source
            .as_ref()
            .filter(|source| source.has_stable_identity())
            .ok_or_else(|| Error::other("authorized tier delete predecessor has no stable source"))?;
        if !tier_delete_source_matches_replay_scope(source, bucket, prefix, opts.delete_prefix_object) {
            return Err(Error::other("authorized tier delete predecessor source escaped its prefix scope"));
        }
        source_objects.insert(source.object.as_str());
    }

    if let Some(scope) = publication_scope {
        if scope.state() == ScannerPublicationCommitState::Admitted {
            scope
                .try_begin()
                .map_err(|_| Error::other("scanner publication predecessor replay scope cannot start"))?;
        }
        if !scope.can_commit() {
            let _ = scope.mark_indeterminate();
            return Err(StorageError::OperationCanceled);
        }
    }

    let stopped = Arc::new(AtomicBool::new(false));
    // The caller holds bucket lifecycle WRITE. Each bounded future acquires
    // only one logical object's physical lock set and releases it before
    // completion; no future nests locks for two object keys.
    let make_replay = |object: String| {
        let stopped = stopped.clone();
        let authorization = authorization.clone();
        async move {
            if stopped.load(Ordering::Acquire) {
                return Ok::<_, Error>(0usize);
            }
            let result = async {
                if bucket_fence.is_lock_lost() {
                    return Err(Error::other("tier delete dispatch namespace fence was lost during predecessor replay"));
                }
                let encoded_object = encode_dir_object(&object);
                let guards = if opts.delete_prefix_object {
                    store
                        .acquire_remaining_physical_object_write_locks(
                            "tier_delete_dispatch_predecessor_replay",
                            bucket,
                            &encoded_object,
                            opts,
                        )
                        .await?
                } else {
                    store
                        .acquire_all_physical_object_write_locks(
                            "tier_delete_dispatch_predecessor_replay",
                            bucket,
                            &encoded_object,
                        )
                        .await?
                };
                authorization.ensure_current(bucket, bucket_incarnation, prefix)?;
                if publication_scope.is_some_and(|scope| !scope.can_commit()) {
                    return Err(StorageError::OperationCanceled);
                }
                let mut replay_opts = opts.clone();
                replay_opts.no_lock = true;
                replay_opts.delete_prefix = false;
                replay_opts.delete_prefix_object = false;
                for guard in &guards {
                    guard.add_namespace_lock_fence(&mut replay_opts);
                }
                let mut deleted = 0usize;
                for pool in &store.pools {
                    for set in &pool.disk_set {
                        authorization.ensure_current(bucket, bucket_incarnation, prefix)?;
                        deleted = deleted
                            .checked_add(
                                set.replay_authorized_tier_delete_sources(bucket, &object, &authorization, &replay_opts)
                                    .await?,
                            )
                            .ok_or_else(|| Error::other("tier delete dispatch replay count overflow"))?;
                    }
                }
                if bucket_fence.is_lock_lost() || guards.iter().any(ObjectLockDiagGuard::is_lock_lost) {
                    return Err(Error::other("tier delete dispatch namespace fence was lost during predecessor replay"));
                }
                Ok(deleted)
            }
            .await;
            if result.is_err() {
                stopped.store(true, Ordering::Release);
            }
            result
        }
    };
    let mut objects = source_objects.into_iter();
    let mut replays = futures::stream::FuturesUnordered::new();
    for _ in 0..TIER_DELETE_DISPATCH_LOCAL_REPLAY_CONCURRENCY {
        let Some(object) = objects.next().map(ToOwned::to_owned) else {
            break;
        };
        replays.push(make_replay(object));
    }
    let mut deleted = 0usize;
    let mut first_error = None;
    while let Some(result) = replays.next().await {
        match result {
            Ok(count) => {
                deleted = deleted
                    .checked_add(count)
                    .ok_or_else(|| Error::other("tier delete dispatch replay count overflow"))?;
            }
            Err(err) if first_error.is_none() => first_error = Some(err),
            Err(_) => {}
        }
        if first_error.is_none()
            && !stopped.load(Ordering::Acquire)
            && let Some(object) = objects.next().map(ToOwned::to_owned)
        {
            replays.push(make_replay(object));
        }
    }
    if deleted > 0 {
        super::list_objects::observe_scanner_namespace_mutations(bucket, 1);
    }
    if let Some(err) = first_error {
        if publication_scope.is_some_and(|scope| !scope.can_commit())
            && let Some(scope) = publication_scope
        {
            let _ = scope.mark_indeterminate();
        }
        return Err(err);
    }
    if let Some(scope) = publication_scope {
        let _ = scope.mark_committed();
    }
    Ok(())
}

fn tier_delete_source_matches_replay_scope(
    source: &TierDeleteSourceIdentity,
    bucket: &str,
    persisted_prefix: &str,
    exact_object: bool,
) -> bool {
    tier_delete_source_matches_dispatch_scope(source, bucket, persisted_prefix)
        && (!exact_object || source.object == decode_dir_object(persisted_prefix))
}

async fn delete_recursive_prefix_with_tier_delete_journal(
    store: &ECStore,
    bucket: &str,
    object: &str,
    opts: &ObjectOptions,
    tier_journal_api: Option<&Arc<ECStore>>,
) -> Result<()> {
    // Prefix deletes cover multiple object keys; an exact lock on the prefix
    // string would not protect child objects.
    if !is_meta_bucketname(bucket) {
        let state = opts
            .object_lock_config_snapshot
            .as_deref()
            .ok_or_else(|| Error::other("recursive delete is missing its Object Lock configuration snapshot"))?
            .state();
        ensure_recursive_force_delete_allowed_for_state(bucket, state)?;
        let bypass_governance = opts
            .object_lock_delete
            .as_ref()
            .is_some_and(|delete_opts| delete_opts.bypass_governance);
        for pool in &store.pools {
            for set in &pool.disk_set {
                let mut marker = None;
                let mut version_marker = None;
                loop {
                    let page = set
                        .clone()
                        .inner_list_object_versions_for_recursive_delete(
                            bucket,
                            object,
                            marker.clone(),
                            version_marker.clone(),
                            RECURSIVE_DELETE_VERSION_SCAN_PAGE_SIZE,
                        )
                        .await?;
                    for object_info in &page.objects {
                        if check_object_lock_for_deletion_with_state(state, object_info, bypass_governance)?.is_some() {
                            return Err(StorageError::PrefixAccessDenied(bucket.to_string(), object_info.name.clone()));
                        }
                    }
                    if !page.is_truncated {
                        break;
                    }
                    let next_marker = page
                        .next_marker
                        .ok_or_else(|| Error::other("recursive delete version scan did not return a continuation marker"))?;
                    if marker.as_ref() == Some(&next_marker) && version_marker == page.next_version_idmarker {
                        return Err(Error::other("recursive delete version scan did not advance"));
                    }
                    marker = Some(next_marker);
                    version_marker = page.next_version_idmarker;
                }
            }
        }
    }
    if let Some(targets) = &opts.recursive_delete_targets {
        if targets.is_empty() {
            return Ok(());
        }
        // Use the version-aware batch mutation under the lifecycle and metadata
        // guards already held. Neither an empty list nor a missing version is
        // authority to remove an underlying filesystem prefix.
        if opts.delete_replication_config_snapshot.is_none() {
            return Err(Error::other("planned recursive delete requires a delete configuration snapshot"));
        }
        for (key, _) in targets.iter() {
            check_del_obj_args(bucket, key)?;
        }
        let mut exact_opts = opts.clone();
        exact_opts.recursive_delete_targets = None;
        exact_opts.delete_prefix = false;
        exact_opts.version_id = None;
        exact_opts.synthetic_version_id = false;
        for chunk in targets.chunks(1000) {
            let objects = chunk
                .iter()
                .map(|(key, version)| ObjectToDelete {
                    object_name: encode_dir_object(key),
                    version_id: Some(*version),
                    ..Default::default()
                })
                .collect();
            let mut batch_opts = exact_opts.clone();
            let sink = install_tier_free_version_receipt_sink(&mut batch_opts);
            let (_, errors, _) = store.delete_batch_under_bucket_guards(bucket, objects, batch_opts).await;
            enqueue_recorded_tier_free_versions(store, sink).await;
            if let Some(error) = errors
                .into_iter()
                .flatten()
                .find(|err| !is_err_object_not_found(err) && !is_err_version_not_found(err))
            {
                return Err(error);
            }
        }
        return Ok(());
    }
    // A trailing slash selects a directory, not the object at its parent key.
    // Raw filesystem recursion would also remove that object's metadata and
    // data. Preserve it by purging the selected keys individually when they
    // share this physical directory. The bucket write lock covers both scans.
    if object.ends_with('/') && !is_meta_bucketname(bucket) {
        let parent = object.strip_suffix('/').unwrap_or(object);
        for pool in &store.pools {
            for set in &pool.disk_set {
                let page = set
                    .clone()
                    .inner_list_object_versions_for_recursive_delete(bucket, parent, None, None, 1)
                    .await?;
                if page.objects.iter().any(|info| info.name == parent) {
                    return delete_directory_keys_with_tier_delete_journal(store, bucket, object, opts, tier_journal_api).await;
                }
            }
        }
    }
    delete_prefix_with_tier_delete_journal(store, bucket, object, opts, tier_journal_api).await
}

async fn delete_directory_keys_with_tier_delete_journal(
    store: &ECStore,
    bucket: &str,
    prefix: &str,
    opts: &ObjectOptions,
    tier_journal_api: Option<&Arc<ECStore>>,
) -> Result<()> {
    for pool in &store.pools {
        for set in &pool.disk_set {
            let mut previous_keys = std::collections::BTreeSet::new();
            loop {
                // Restart after each bounded batch: its version markers have
                // been deleted, and the bucket write lock excludes new keys.
                let page = set
                    .clone()
                    .inner_list_object_versions_for_recursive_delete(
                        bucket,
                        prefix,
                        None,
                        None,
                        RECURSIVE_DELETE_VERSION_SCAN_PAGE_SIZE,
                    )
                    .await?;
                let keys = page
                    .objects
                    .into_iter()
                    .map(|info| info.name)
                    .filter(|key| key.starts_with(prefix))
                    .collect::<std::collections::BTreeSet<_>>();
                if keys.is_empty() {
                    break;
                }
                if keys == previous_keys {
                    return Err(Error::other("directory deletion did not advance"));
                }
                for key in &keys {
                    let encoded_key = encode_dir_object(key);
                    let mut exact_opts = opts.clone();
                    exact_opts.delete_prefix_object = true;
                    let _guard = store
                        .acquire_object_write_lock_if_needed("delete_object", bucket, &encoded_key, &mut exact_opts)
                        .await?;
                    delete_prefix_with_tier_delete_journal(store, bucket, &encoded_key, &exact_opts, tier_journal_api).await?;
                }
                previous_keys = keys;
            }
        }
    }
    Ok(())
}

/// A GET whose object identity has been resolved while its namespace read lock
/// remains held, but whose body reader has not been constructed yet.
///
/// The application can evaluate request preconditions and cache coordination
/// against [`Self::object_info`] before consuming this value. Dropping it
/// releases the read lock without constructing a body reader.
pub struct PreparedGetObjectReader {
    pool: Arc<Sets>,
    bucket: String,
    object: String,
    range: Option<HTTPRangeSpec>,
    headers: HeaderMap,
    opts: ObjectOptions,
    metadata: crate::set_disk::PreparedGetObjectMetadata,
    read_lock_guard: Option<ObjectLockDiagGuard>,
}

impl PreparedGetObjectReader {
    /// True only while this prepared snapshot still holds a live namespace
    /// read lock. A caller coordinating two objects must check at the join
    /// point, before relying on a lookup that completed earlier.
    #[must_use]
    pub fn has_live_read_lock(&self) -> bool {
        self.read_lock_guard
            .as_ref()
            .is_some_and(|guard| !guard.is_lock_lost() && !guard.guard.as_ref().is_released())
    }

    /// Returns the fresh metadata snapshot protected by this prepared read.
    pub fn object_info(&self) -> &ObjectInfo {
        self.metadata.object_info()
    }

    /// Finishes a metadata-only decision without constructing a body reader.
    pub fn into_object_info(mut self) -> ObjectInfo {
        self.metadata.take_object_info()
    }

    /// Read the whole representation without reacquiring the snapshot or its read lock.
    pub fn clear_range(&mut self) {
        self.range = None;
    }

    /// Replaces the headers used when this prepared value constructs its body reader.
    #[must_use]
    pub fn with_headers(mut self, headers: HeaderMap) -> Self {
        self.headers = headers;
        self
    }

    /// Attach the request's encryption resolver after authorizing this metadata snapshot.
    #[must_use]
    pub fn with_encryption_resolver(mut self, resolver: Arc<dyn crate::object_api::ObjectEncryptionResolver>) -> Self {
        self.opts.read_encryption_resolver = Some(resolver);
        self
    }

    /// Attaches or clears the one-shot body sink before constructing the reader.
    #[must_use]
    pub fn with_sink(mut self, sink: Option<crate::object_api::GetObjectSink>) -> Self {
        self.opts.get_object_sink = sink;
        self
    }

    /// Constructs the body reader while retaining the metadata snapshot's read
    /// lock, then transfers that lock to the returned stream as usual. The
    /// staged caller already performed the authoritative app-layer cache probe,
    /// so the nested set-disk reader must not probe the same hook again.
    pub async fn into_reader(self) -> Result<GetObjectReader> {
        let mut reader =
            crate::object_api::without_get_object_body_cache_hook(self.pool.get_object_reader_with_prepared_metadata(
                &self.bucket,
                &self.object,
                self.range,
                self.headers,
                &self.opts,
                self.metadata,
            ))
            .await?;
        reader.body_source = crate::object_api::GetObjectBodySource::HookMissed;
        Ok(ECStore::attach_read_lock_guard(reader, self.read_lock_guard))
    }

    /// Open the prepared source with bounded copy prefetch and request-owned
    /// cancellation, including cancellation during reader construction.
    pub async fn into_reader_for_copy(self) -> Result<(GetObjectReader, tokio_util::sync::DropGuard)> {
        async move {
            let cancellation = tokio_util::sync::CancellationToken::new();
            let guard = cancellation.clone().drop_guard();
            let reader = crate::set_disk::with_get_object_read_cancellation(
                cancellation,
                crate::set_disk::with_get_object_read_policy(
                    crate::set_disk::GetObjectReadPolicy::CopySource,
                    self.into_reader(),
                ),
            )
            .await?;
            Ok((reader, guard))
        }
        .boxed()
        .await
    }
}

struct LockGuardedReader {
    inner: Box<dyn AsyncRead + Unpin + Send + Sync>,
    guard: Option<ObjectLockDiagGuard>,
}

impl AsyncRead for LockGuardedReader {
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

#[derive(Clone, Copy, Debug)]
enum ObjectLockDiagMode {
    Read,
    Write,
}

impl ObjectLockDiagMode {
    fn as_str(self) -> &'static str {
        match self {
            Self::Read => "read",
            Self::Write => "write",
        }
    }
}

impl fmt::Display for ObjectLockDiagMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

// Under `feature = "dst"`, `rustfs-lock`'s `LockRuntime` carries `DstLockClock`
// instead of its zero-sized production type, widening `NamespaceLockGuard`.
#[cfg_attr(feature = "dst", allow(clippy::large_enum_variant))]
enum ObjectLockOwner {
    Read(rustfs_lock::NamespaceLockGuard),
    Write(Arc<rustfs_lock::NamespaceLockGuard>),
}

impl ObjectLockOwner {
    fn as_ref(&self) -> &rustfs_lock::NamespaceLockGuard {
        match self {
            Self::Read(guard) => guard,
            Self::Write(guard) => guard,
        }
    }
}

pub(crate) struct ObjectLockDiagGuard {
    guard: ObjectLockOwner,
    target: Option<Arc<rustfs_lock::NamespaceLockGuard>>,
    local_queue_guard: Option<crate::set_disk::LocalCommitQueueGuard>,
    write_key: Option<(String, String)>,
    #[cfg(test)]
    test_namespace_lock_fence: Option<NamespaceLockFence>,
    enabled: bool,
    op: &'static str,
    bucket: Option<String>,
    object: Option<String>,
    owner: Option<String>,
    mode: ObjectLockDiagMode,
    acquired_at: Instant,
    _attempt: ObjectLockAttempt,
}

impl ObjectLockDiagGuard {
    fn new(
        guard: rustfs_lock::NamespaceLockGuard,
        enabled: bool,
        op: &'static str,
        bucket: Option<String>,
        object: Option<String>,
        owner: Option<String>,
        mode: ObjectLockDiagMode,
    ) -> Self {
        Self {
            guard: match mode {
                ObjectLockDiagMode::Read => ObjectLockOwner::Read(guard),
                ObjectLockDiagMode::Write => ObjectLockOwner::Write(Arc::new(guard)),
            },
            target: None,
            local_queue_guard: None,
            write_key: None,
            #[cfg(test)]
            test_namespace_lock_fence: None,
            enabled,
            op,
            bucket,
            object,
            owner,
            mode,
            acquired_at: Instant::now(),
            _attempt: ObjectLockAttempt::default(),
        }
    }

    fn with_local_queue_guard(mut self, local_queue_guard: Option<crate::set_disk::LocalCommitQueueGuard>) -> Self {
        self.local_queue_guard = local_queue_guard;
        self
    }

    fn with_attempt(mut self, attempt: ObjectLockAttempt) -> Self {
        self._attempt = attempt;
        self
    }

    fn with_write_key(mut self, bucket: &str, object: &str) -> Self {
        self.write_key = Some((bucket.to_owned(), object.to_owned()));
        self
    }

    pub(crate) fn lock_lost_signal(&self) -> Option<Arc<rustfs_lock::distributed_lock::LockLostSignal>> {
        match self.guard.as_ref() {
            rustfs_lock::NamespaceLockGuard::Standard(guard) => Some(guard.lock_lost()),
            rustfs_lock::NamespaceLockGuard::Fast(_) => None,
        }
    }

    pub(crate) fn is_released(&self) -> bool {
        self.guard.as_ref().is_released() || self.target.as_ref().is_some_and(|guard| guard.is_released())
    }

    pub(crate) fn is_lock_lost(&self) -> bool {
        self.target.as_ref().is_some_and(|target| target.is_lock_lost()) || self.guard.as_ref().is_lock_lost() || {
            #[cfg(test)]
            {
                self.test_namespace_lock_fence
                    .as_ref()
                    .is_some_and(NamespaceLockFence::is_lock_lost)
            }
            #[cfg(not(test))]
            {
                false
            }
        }
    }

    pub(crate) fn target_write_guard(&self) -> Option<&Arc<rustfs_lock::NamespaceLockGuard>> {
        self.target.as_ref().or(match &self.guard {
            ObjectLockOwner::Write(guard) => Some(guard),
            ObjectLockOwner::Read(_) => None,
        })
    }

    pub(crate) fn add_namespace_lock_fence(&self, opts: &mut ObjectOptions) {
        if let Some((bucket, object)) = self.write_key.as_ref()
            && let ObjectLockOwner::Write(guard) = &self.guard
        {
            let no_lock = opts.no_lock;
            opts.add_owned_write_lock(Arc::clone(guard), bucket, object);
            if let Some(target) = &self.target {
                opts.add_owned_write_lock(Arc::clone(target), bucket, object);
            }
            opts.no_lock = no_lock;
        }
        opts.ensure_namespace_lock_fence();
        if let Some(signal) = self.lock_lost_signal() {
            opts.add_namespace_lock_lost_signal(signal);
        }
        #[cfg(test)]
        if let Some(fence) = self.test_namespace_lock_fence.as_ref() {
            opts.add_namespace_lock_fence(fence);
        }
    }
}

#[cfg(test)]
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum DecommissionMutationFenceTestPhase {
    Migration,
    SourceCleanup,
}

#[cfg(test)]
struct DecommissionMutationFenceLossState {
    bucket: String,
    object: String,
    phase: DecommissionMutationFenceTestPhase,
    fence: NamespaceLockFence,
    loss_handle: Arc<std::sync::atomic::AtomicBool>,
}

#[cfg(test)]
pub(crate) struct DecommissionMutationFenceLossHook {
    state: Arc<DecommissionMutationFenceLossState>,
}

#[cfg(test)]
static DECOMMISSION_MUTATION_FENCE_LOSS_HOOK: std::sync::OnceLock<
    std::sync::Mutex<Option<Arc<DecommissionMutationFenceLossState>>>,
> = std::sync::OnceLock::new();

#[cfg(test)]
impl DecommissionMutationFenceLossHook {
    pub(crate) fn install(bucket: &str, object: &str, phase: DecommissionMutationFenceTestPhase) -> Self {
        let (fence, loss_handle) = NamespaceLockFence::loss_handle_for_test();
        let state = Arc::new(DecommissionMutationFenceLossState {
            bucket: bucket.to_string(),
            object: object.to_string(),
            phase,
            fence,
            loss_handle,
        });
        let mut slot = DECOMMISSION_MUTATION_FENCE_LOSS_HOOK
            .get_or_init(|| std::sync::Mutex::new(None))
            .lock()
            .expect("decommission mutation fence loss hooks should not poison");
        assert!(slot.is_none(), "decommission mutation fence loss hook must be unique");
        *slot = Some(Arc::clone(&state));
        Self { state }
    }

    pub(crate) fn mark_lost(&self) {
        self.state.loss_handle.store(true, Ordering::Release);
    }
}

#[cfg(test)]
impl Drop for DecommissionMutationFenceLossHook {
    fn drop(&mut self) {
        let mut slot = DECOMMISSION_MUTATION_FENCE_LOSS_HOOK
            .get_or_init(|| std::sync::Mutex::new(None))
            .lock()
            .expect("decommission mutation fence loss hooks should not poison");
        if slot.as_ref().is_some_and(|hook| Arc::ptr_eq(hook, &self.state)) {
            *slot = None;
        }
    }
}

#[cfg(test)]
fn decommission_mutation_fence_for_test(
    bucket: &str,
    object: &str,
    phase: DecommissionMutationFenceTestPhase,
) -> Option<NamespaceLockFence> {
    DECOMMISSION_MUTATION_FENCE_LOSS_HOOK
        .get_or_init(|| std::sync::Mutex::new(None))
        .lock()
        .expect("decommission mutation fence loss hooks should not poison")
        .as_ref()
        .filter(|hook| hook.bucket == bucket && hook.object == object && hook.phase == phase)
        .map(|hook| hook.fence.clone())
}

#[cfg(all(test, feature = "test-util"))]
struct DecommissionFreeVersionSourceRaceState {
    bucket: String,
    object: String,
    arrived: tokio::sync::Notify,
    release: tokio::sync::Notify,
}

#[cfg(all(test, feature = "test-util"))]
pub(crate) struct DecommissionFreeVersionSourceRaceBarrier {
    state: Arc<DecommissionFreeVersionSourceRaceState>,
}

#[cfg(all(test, feature = "test-util"))]
static DECOMMISSION_FREE_VERSION_SOURCE_RACE_BARRIER: std::sync::OnceLock<
    std::sync::Mutex<Option<Arc<DecommissionFreeVersionSourceRaceState>>>,
> = std::sync::OnceLock::new();

#[cfg(all(test, feature = "test-util"))]
impl DecommissionFreeVersionSourceRaceBarrier {
    pub(crate) fn install(bucket: &str, object: &str) -> Self {
        let state = Arc::new(DecommissionFreeVersionSourceRaceState {
            bucket: bucket.to_string(),
            object: object.to_string(),
            arrived: tokio::sync::Notify::new(),
            release: tokio::sync::Notify::new(),
        });
        let mut slot = DECOMMISSION_FREE_VERSION_SOURCE_RACE_BARRIER
            .get_or_init(|| std::sync::Mutex::new(None))
            .lock()
            .expect("decommission free-version source race barrier should not poison");
        assert!(slot.is_none(), "decommission free-version source race barrier must be unique");
        *slot = Some(Arc::clone(&state));
        Self { state }
    }

    pub(crate) async fn wait_until_paused(&self) {
        tokio::time::timeout(Duration::from_secs(30), self.state.arrived.notified())
            .await
            .expect("decommission should pause before acquiring the free-version source lock");
    }

    pub(crate) fn release(&self) {
        self.state.release.notify_one();
    }
}

#[cfg(all(test, feature = "test-util"))]
impl Drop for DecommissionFreeVersionSourceRaceBarrier {
    fn drop(&mut self) {
        self.state.release.notify_one();
        let mut slot = DECOMMISSION_FREE_VERSION_SOURCE_RACE_BARRIER
            .get_or_init(|| std::sync::Mutex::new(None))
            .lock()
            .expect("decommission free-version source race barrier should not poison");
        if slot.as_ref().is_some_and(|state| Arc::ptr_eq(state, &self.state)) {
            *slot = None;
        }
    }
}

#[cfg(all(test, feature = "test-util"))]
async fn pause_decommission_free_version_before_source_lock(bucket: &str, object: &str) {
    let state = DECOMMISSION_FREE_VERSION_SOURCE_RACE_BARRIER
        .get_or_init(|| std::sync::Mutex::new(None))
        .lock()
        .expect("decommission free-version source race barrier should not poison")
        .as_ref()
        .filter(|state| state.bucket == bucket && state.object == object)
        .cloned();
    if let Some(state) = state {
        state.arrived.notify_one();
        state.release.notified().await;
    }
}

pub(crate) struct SourceCleanupMutationFence {
    guard: ObjectLockDiagGuard,
    source_lock_covered: bool,
}

impl SourceCleanupMutationFence {
    pub(crate) fn source_lock_covered(&self) -> bool {
        self.source_lock_covered
    }

    pub(crate) fn is_lock_lost(&self) -> bool {
        self.guard.is_lock_lost()
    }

    pub(crate) fn add_namespace_lock_fence(&self, opts: &mut ObjectOptions) {
        self.guard.add_namespace_lock_fence(opts);
    }
}

/// A fresh directory revocation lookup. Even a missing watermark keeps
/// the same namespace read lock that excludes its first publication.
pub struct ExpressRevocationRead {
    lock: ObjectLockDiagGuard,
    pub reader: Option<GetObjectReader>,
}

impl ExpressRevocationRead {
    /// Check after joining with the checkpoint read, before confirming a lease.
    #[must_use]
    pub fn has_live_read_lock(&self) -> bool {
        !self.lock.is_lock_lost() && !self.lock.guard.as_ref().is_released()
    }
}

/// Opaque write-lock guard for the RestoreObject accept path; see
/// [`ECStore::acquire_restore_accept_guard`]. Deliberately not a general lock
/// API — it only exists so the accept path's restore-status compare-and-set
/// can span the ecstore/API layer boundary.
pub struct RestoreAcceptGuard(ObjectLockDiagGuard);

impl RestoreAcceptGuard {
    /// True when the underlying namespace lock was lost (e.g. heartbeat
    /// refresh lost quorum). Callers must check this before committing the
    /// restore-status write the guard exists to serialize.
    pub fn is_lock_lost(&self) -> bool {
        self.0.guard.as_ref().is_lock_lost()
    }

    pub fn add_namespace_lock_fence(&self, opts: &mut ObjectOptions) {
        self.0.add_namespace_lock_fence(opts);
    }
}

/// Liveness proof for one asynchronous restore generation. Unlike the object
/// accept/commit locks, this lock lives in the reserved metadata namespace and
/// never blocks reads or unrelated writes of the restored object.
pub struct RestoreWorkerGuard(rustfs_lock::NamespaceLockGuard);

impl RestoreWorkerGuard {
    pub fn is_lock_lost(&self) -> bool {
        self.0.is_lock_lost()
    }
}

impl ObjectLockDiagGuard {
    fn record_hold_diag(&self) {
        if !self.enabled || self.guard.as_ref().is_released() {
            return;
        }

        let hold = self.acquired_at.elapsed();
        record_object_lock_diag_hold_duration(self.op, self.mode.as_str(), hold);
        let threshold = get_object_lock_diag_slow_hold_threshold();
        if hold >= threshold {
            record_object_lock_diag_slow_hold(self.op, self.mode.as_str());
            warn!(
                target: "rustfs_ecstore::object_lock_diag",
                op = self.op,
                bucket = %self.bucket.as_deref().unwrap_or_default(),
                object = %self.object.as_deref().unwrap_or_default(),
                mode = %self.mode,
                owner = %self.owner.as_deref().unwrap_or_default(),
                hold_ms = hold.as_millis(),
                threshold_ms = threshold.as_millis(),
                "object namespace lock held longer than threshold"
            );
        }
    }
}

impl Drop for ObjectLockDiagGuard {
    fn drop(&mut self) {
        self.record_hold_diag();
    }
}

/// A failure to preserve one object generation for a SelectObjectContent read.
#[derive(Debug, Clone, Copy, thiserror::Error)]
#[non_exhaustive]
pub enum SnapshotConsistencyError {
    #[error("namespace locking is disabled for SelectObjectContent")]
    LockingDisabled,
    #[error("SelectObjectContent namespace lock was lost")]
    LockLost,
    #[error("object read semantics changed while SelectObjectContent was running")]
    ObjectChanged,
}

/// Failure while creating a SelectObjectContent snapshot.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum PrepareSelectObjectSnapshotError {
    #[error("storage failed while preparing SelectObjectContent snapshot: {0}")]
    Storage(#[source] StorageError),
    #[error("SelectObjectContent snapshot consistency failure: {0}")]
    Consistency(#[source] SnapshotConsistencyError),
    #[error("SelectObjectContent object has invalid logical size {size}")]
    InvalidLogicalSize { size: i64 },
}

impl From<StorageError> for PrepareSelectObjectSnapshotError {
    fn from(error: StorageError) -> Self {
        Self::Storage(error)
    }
}

impl From<SnapshotConsistencyError> for PrepareSelectObjectSnapshotError {
    fn from(error: SnapshotConsistencyError) -> Self {
        Self::Consistency(error)
    }
}

/// Failure while opening a reader from a SelectObjectContent snapshot.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum SelectObjectSnapshotReadError {
    #[error("storage failed while opening SelectObjectContent snapshot reader: {0}")]
    Storage(#[source] StorageError),
    #[error("SelectObjectContent snapshot consistency failure: {0}")]
    Consistency(#[source] SnapshotConsistencyError),
}

impl From<StorageError> for SelectObjectSnapshotReadError {
    fn from(error: StorageError) -> Self {
        Self::Storage(error)
    }
}

impl From<SnapshotConsistencyError> for SelectObjectSnapshotReadError {
    fn from(error: SnapshotConsistencyError) -> Self {
        Self::Consistency(error)
    }
}

struct SelectObjectSnapshotLease {
    guards: Vec<ObjectLockDiagGuard>,
    lost: Arc<AtomicBool>,
    lock_loss: tokio::sync::watch::Sender<bool>,
    _monitor_shutdown: tokio::sync::watch::Sender<()>,
}

impl SelectObjectSnapshotLease {
    fn new(guards: Vec<ObjectLockDiagGuard>) -> Self {
        let signals = guards.iter().filter_map(ObjectLockDiagGuard::lock_lost_signal);
        let mut waits = signals
            .map(|signal| async move { signal.notified().await })
            .collect::<futures::stream::FuturesUnordered<_>>();
        let lost = Arc::new(AtomicBool::new(false));
        let (lock_loss, _) = tokio::sync::watch::channel(false);
        let (monitor_shutdown, mut shutdown_rx) = tokio::sync::watch::channel(());
        if !waits.is_empty() {
            let task_lost = Arc::clone(&lost);
            let task_lock_loss = lock_loss.clone();
            tokio::spawn(async move {
                tokio::select! {
                    lost = futures::StreamExt::next(&mut waits) => {
                        if lost.is_some() {
                            task_lost.store(true, Ordering::Release);
                            task_lock_loss.send_replace(true);
                        }
                    }
                    _ = shutdown_rx.changed() => {}
                }
            });
        }
        Self {
            guards,
            lost,
            lock_loss,
            _monitor_shutdown: monitor_shutdown,
        }
    }

    fn check(&self) -> std::result::Result<(), SnapshotConsistencyError> {
        if self.is_lost() || self.guards.iter().any(ObjectLockDiagGuard::is_lock_lost) {
            self.lost.store(true, Ordering::Release);
            self.lock_loss.send_replace(true);
            return Err(SnapshotConsistencyError::LockLost);
        }
        Ok(())
    }

    fn is_lost(&self) -> bool {
        self.lost.load(Ordering::Acquire)
    }

    fn subscribe_lock_loss(&self) -> tokio::sync::watch::Receiver<bool> {
        self.lock_loss.subscribe()
    }
}

/// Opaque object generation used by SelectObjectContent. Each range reacquires
/// short namespace read fences and rejects changed read semantics before opening
/// its generation-bound reader. An idle snapshot never blocks object mutations.
pub struct SelectObjectSnapshot {
    store: Arc<ECStore>,
    bucket: String,
    object: String,
    headers: HeaderMap,
    opts: ObjectOptions,
    object_info: ObjectInfo,
    logical_size: u64,
    read_semantics_identity: [u8; 32],
    failure: ParkingMutex<Option<SnapshotConsistencyError>>,
    lease: Arc<SelectObjectSnapshotLease>,
}

impl fmt::Debug for SelectObjectSnapshot {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("SelectObjectSnapshot")
            .field("bucket", &self.bucket)
            .field("object", &self.object)
            .field("logical_size", &self.logical_size)
            .finish_non_exhaustive()
    }
}

impl SelectObjectSnapshot {
    pub fn is_for(&self, bucket: &str, object: &str) -> bool {
        self.bucket == bucket && self.object == encode_dir_object(object)
    }

    pub fn object_info(&self) -> &ObjectInfo {
        &self.object_info
    }

    /// Attach the encryption resolver after authorizing this snapshot. Range
    /// readers still verify the selected generation before using the resolver.
    #[must_use]
    pub fn with_encryption_resolver(mut self, resolver: Arc<dyn crate::object_api::ObjectEncryptionResolver>) -> Self {
        self.opts.read_encryption_resolver = Some(resolver);
        self
    }

    pub fn logical_size(&self) -> u64 {
        self.logical_size
    }

    pub fn matches_version(&self, requested: &str) -> bool {
        select_snapshot_version_matches(self.object_info.version_id, requested)
    }

    pub fn ensure_valid(&self) -> std::result::Result<(), SnapshotConsistencyError> {
        if let Some(failure) = *self.failure.lock() {
            return Err(failure);
        }
        self.lease.check()
    }

    #[cfg(feature = "test-util")]
    pub fn mark_lost_for_test(&self) {
        self.lease.lost.store(true, Ordering::Release);
        self.lease.lock_loss.send_replace(true);
    }

    pub async fn open_reader(
        &self,
        range: Option<HTTPRangeSpec>,
    ) -> std::result::Result<GetObjectReader, SelectObjectSnapshotReadError> {
        let result = self.open_generation_reader(range).await;
        if let Err(SelectObjectSnapshotReadError::Consistency(failure)) = &result {
            *self.failure.lock() = Some(*failure);
        }
        result
    }

    async fn open_generation_reader(
        &self,
        range: Option<HTTPRangeSpec>,
    ) -> std::result::Result<GetObjectReader, SelectObjectSnapshotReadError> {
        self.ensure_valid()?;
        if self.store.ctx.lock_manager().is_disabled() {
            return Err(SnapshotConsistencyError::LockingDisabled.into());
        }
        let mut opts = self.opts.clone();
        opts.no_lock = false;
        let guards = self
            .store
            .acquire_all_object_read_locks("select_object_range", &self.bucket, &self.object, &mut opts)
            .await?;
        let pin_lease = SelectObjectSnapshotLease::new(guards);
        pin_lease.check()?;
        #[cfg(test)]
        tests::pause_select_range_after_lock(&self.bucket, &self.object).await;
        // Re-select across all pools, including on the first range. Metadata
        // captured during prepare is no longer protected after that call returns.
        let (metadata, pool) = self
            .store
            .prepare_select_object_metadata(&self.bucket, &self.object, &opts)
            .await
            .map_err(|error| {
                if is_err_object_not_found(&error)
                    || is_err_version_not_found(&error)
                    || matches!(&error, StorageError::BucketNotFound(_) | StorageError::VolumeNotFound)
                {
                    SelectObjectSnapshotReadError::Consistency(SnapshotConsistencyError::ObjectChanged)
                } else {
                    SelectObjectSnapshotReadError::Storage(error)
                }
            })?;
        pin_lease.check()?;
        if metadata.read_semantics_identity() != self.read_semantics_identity {
            return Err(SnapshotConsistencyError::ObjectChanged.into());
        }
        let mut reader = crate::object_api::without_get_object_body_cache_hook(pool.get_object_reader_with_prepared_metadata(
            &self.bucket,
            &self.object,
            range,
            self.headers.clone(),
            &opts,
            metadata,
        ))
        .await?;
        pin_lease.check()?;
        self.ensure_valid()?;
        reader.body_source = crate::object_api::GetObjectBodySource::HookMissed;
        reader.stream = Box::new(SelectObjectSnapshotReader {
            inner: reader.stream,
            lock_loss_wake: SelectObjectSnapshotLockLossWake::new(self.lease.subscribe_lock_loss()),
            lease: Arc::clone(&self.lease),
        });
        // Streaming/lazy readers retain old FileInfo, inline bytes and data_dir
        // paths, never a current-key lookup. Cleanup can fail the read, but may
        // not select replacement bytes. This is independent of GET's lock knob.
        drop(pin_lease);
        Ok(reader)
    }
}

fn select_snapshot_version_matches(actual: Option<Uuid>, requested: &str) -> bool {
    let requested = requested.trim();
    let requested = if requested.eq_ignore_ascii_case("null") {
        Uuid::nil()
    } else if let Ok(requested) = Uuid::parse_str(requested) {
        requested
    } else {
        return false;
    };
    actual.unwrap_or_else(Uuid::nil) == requested
}

struct SelectObjectSnapshotReader {
    inner: Box<dyn AsyncRead + Unpin + Send + Sync>,
    lock_loss_wake: SelectObjectSnapshotLockLossWake,
    lease: Arc<SelectObjectSnapshotLease>,
}

struct SelectObjectSnapshotLockLossWake {
    stream: tokio_stream::wrappers::WatchStream<bool>,
}

impl SelectObjectSnapshotLockLossWake {
    fn new(receiver: tokio::sync::watch::Receiver<bool>) -> Self {
        Self {
            stream: tokio_stream::wrappers::WatchStream::new(receiver),
        }
    }

    fn poll_lost(&mut self, cx: &mut Context<'_>) -> bool {
        loop {
            match futures::Stream::poll_next(Pin::new(&mut self.stream), cx) {
                Poll::Ready(Some(true)) => return true,
                Poll::Ready(Some(false)) => {}
                Poll::Ready(None) | Poll::Pending => return false,
            }
        }
    }
}

impl AsyncRead for SelectObjectSnapshotReader {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
        if self.lock_loss_wake.poll_lost(cx) || self.lease.is_lost() {
            return Poll::Ready(Err(std::io::Error::other(SnapshotConsistencyError::LockLost)));
        }
        let filled_before = buf.filled().len();
        let poll = Pin::new(&mut self.inner).poll_read(cx, buf);
        if self.lease.check().is_err() {
            buf.set_filled(filled_before);
            return Poll::Ready(Err(std::io::Error::other(SnapshotConsistencyError::LockLost)));
        }
        poll
    }
}

fn log_object_lock_acquire_if_slow(
    op: &'static str,
    bucket: &str,
    object: &str,
    owner: Option<&str>,
    mode: ObjectLockDiagMode,
    elapsed: Duration,
    diag_enabled: bool,
) {
    if !diag_enabled {
        return;
    }

    let threshold = get_object_lock_diag_slow_acquire_threshold();
    record_object_lock_diag_acquire_duration(op, mode.as_str(), elapsed);
    if elapsed >= threshold {
        record_object_lock_diag_slow_acquire(op, mode.as_str());
        warn!(
            target: "rustfs_ecstore::object_lock_diag",
            op,
            bucket,
            object,
            mode = %mode,
            owner = owner.unwrap_or_default(),
            acquire_ms = elapsed.as_millis(),
            threshold_ms = threshold.as_millis(),
            "object namespace lock acquisition exceeded threshold"
        );
    }
}

fn select_data_movement_target_pool(
    existing_pool_idx: Result<usize>,
    src_pool_idx: usize,
    delete_marker: bool,
) -> Result<Option<usize>> {
    match existing_pool_idx {
        Ok(pool_idx) => {
            if delete_marker && pool_idx == src_pool_idx {
                Ok(None)
            } else {
                Ok(Some(pool_idx))
            }
        }
        Err(err) => {
            if is_err_read_quorum(&err) {
                return Err(StorageError::ErasureWriteQuorum);
            }
            if delete_marker && (is_err_object_not_found(&err) || is_err_version_not_found(&err)) {
                Ok(None)
            } else {
                Err(err)
            }
        }
    }
}

fn latest_object_access_delete_marker_error(
    bucket: &str,
    object: &str,
    info: &ObjectInfo,
    opts: &ObjectOptions,
) -> Option<Error> {
    if let Some(error) = info.replication_purge_read_error(opts.version_id.is_some()) {
        return Some(error);
    }
    if !info.delete_marker {
        return None;
    }

    Some(if opts.version_id.is_none() || opts.delete_marker {
        to_object_err(StorageError::FileNotFound, vec![bucket, object])
    } else {
        to_object_err(StorageError::MethodNotAllowed, vec![bucket, object])
    })
}

fn resolve_latest_object_access(
    bucket: &str,
    object: &str,
    info: ObjectInfo,
    idx: usize,
    opts: &ObjectOptions,
) -> Result<(ObjectInfo, usize)> {
    if let Some(err) = latest_object_access_delete_marker_error(bucket, object, &info, opts) {
        return Err(err);
    }

    Ok((info, idx))
}

fn should_create_delete_marker_for_missing_object(opts: &ObjectOptions) -> bool {
    (opts.versioned || opts.version_suspended) && opts.version_id.is_none() && !opts.delete_marker && !opts.data_movement
}

fn latest_versioned_delete_creates_distinct_marker(opts: &ObjectOptions) -> bool {
    opts.versioned
        && !opts.version_suspended
        && opts.version_id.is_none()
        && !opts.delete_marker
        && !opts.data_movement
        && !opts.replication_request
}

#[cfg(any(test, feature = "test-util"))]
struct DeleteAfterObjectLockSnapshotBarrierState {
    bucket: String,
    arrived: tokio::sync::Notify,
    release: tokio::sync::Notify,
    namespace_pending: tokio::sync::Notify,
    namespace_acquired: AtomicBool,
}

#[cfg(any(test, feature = "test-util"))]
pub struct DeleteAfterObjectLockSnapshotBarrier {
    state: Arc<DeleteAfterObjectLockSnapshotBarrierState>,
}

#[cfg(any(test, feature = "test-util"))]
static DELETE_AFTER_OBJECT_LOCK_SNAPSHOT_BARRIER: std::sync::OnceLock<
    std::sync::Mutex<Option<Arc<DeleteAfterObjectLockSnapshotBarrierState>>>,
> = std::sync::OnceLock::new();

#[cfg(any(test, feature = "test-util"))]
impl DeleteAfterObjectLockSnapshotBarrier {
    pub fn install(bucket: &str) -> Self {
        let state = Arc::new(DeleteAfterObjectLockSnapshotBarrierState {
            bucket: bucket.to_string(),
            arrived: tokio::sync::Notify::new(),
            release: tokio::sync::Notify::new(),
            namespace_pending: tokio::sync::Notify::new(),
            namespace_acquired: AtomicBool::new(false),
        });
        let mut slot = DELETE_AFTER_OBJECT_LOCK_SNAPSHOT_BARRIER
            .get_or_init(|| std::sync::Mutex::new(None))
            .lock()
            .expect("delete snapshot barrier mutex should not poison");
        assert!(slot.is_none(), "delete snapshot barrier must not already be installed");
        *slot = Some(Arc::clone(&state));
        Self { state }
    }

    pub async fn wait_until_paused(&self) {
        self.state.arrived.notified().await;
    }

    pub fn release(&self) {
        self.state.release.notify_one();
    }

    pub async fn release_and_wait_until_namespace_pending(&self) {
        let namespace_pending = self.state.namespace_pending.notified();
        self.release();
        tokio::time::timeout(Duration::from_secs(5), namespace_pending)
            .await
            .expect("delete should proceed to its namespace lock after leaving the snapshot barrier");
    }

    pub fn namespace_acquired(&self) -> bool {
        self.state.namespace_acquired.load(Ordering::Acquire)
    }
}

#[cfg(any(test, feature = "test-util"))]
impl Drop for DeleteAfterObjectLockSnapshotBarrier {
    fn drop(&mut self) {
        self.state.release.notify_one();
        if let Some(slot) = DELETE_AFTER_OBJECT_LOCK_SNAPSHOT_BARRIER.get() {
            let mut slot = slot.lock().expect("delete snapshot barrier mutex should not poison");
            if slot.as_ref().is_some_and(|installed| Arc::ptr_eq(installed, &self.state)) {
                *slot = None;
            }
        }
    }
}

#[cfg(any(test, feature = "test-util"))]
async fn pause_delete_after_object_lock_snapshot(bucket: &str) {
    let state = DELETE_AFTER_OBJECT_LOCK_SNAPSHOT_BARRIER
        .get_or_init(|| std::sync::Mutex::new(None))
        .lock()
        .expect("delete snapshot barrier mutex should not poison")
        .as_ref()
        .filter(|state| state.bucket == bucket)
        .cloned();
    if let Some(state) = state {
        state.arrived.notify_one();
        state.release.notified().await;
    }
}

#[cfg(any(test, feature = "test-util"))]
fn notify_delete_namespace_pending(bucket: &str) {
    let state = DELETE_AFTER_OBJECT_LOCK_SNAPSHOT_BARRIER
        .get_or_init(|| std::sync::Mutex::new(None))
        .lock()
        .expect("delete snapshot barrier mutex should not poison")
        .as_ref()
        .filter(|state| state.bucket == bucket)
        .cloned();
    if let Some(state) = state {
        state.namespace_pending.notify_one();
    }
}

#[cfg(any(test, feature = "test-util"))]
fn notify_delete_namespace_acquired(bucket: &str) {
    let state = DELETE_AFTER_OBJECT_LOCK_SNAPSHOT_BARRIER
        .get_or_init(|| std::sync::Mutex::new(None))
        .lock()
        .expect("delete snapshot barrier mutex should not poison")
        .as_ref()
        .filter(|state| state.bucket == bucket)
        .cloned();
    if let Some(state) = state {
        state.namespace_acquired.store(true, Ordering::Release);
    }
}

#[cfg(test)]
struct VersionedDeleteMarkerCommitBarrierState {
    bucket: String,
    object: String,
    arrived: tokio::sync::Notify,
    release: tokio::sync::Notify,
}

#[cfg(test)]
pub(crate) struct VersionedDeleteMarkerCommitBarrier {
    state: Arc<VersionedDeleteMarkerCommitBarrierState>,
}

#[cfg(test)]
static VERSIONED_DELETE_MARKER_COMMIT_BARRIER: std::sync::OnceLock<
    std::sync::Mutex<Option<Arc<VersionedDeleteMarkerCommitBarrierState>>>,
> = std::sync::OnceLock::new();

#[cfg(test)]
impl VersionedDeleteMarkerCommitBarrier {
    pub(crate) fn install(bucket: &str, object: &str) -> Self {
        let state = Arc::new(VersionedDeleteMarkerCommitBarrierState {
            bucket: bucket.to_string(),
            object: object.to_string(),
            arrived: tokio::sync::Notify::new(),
            release: tokio::sync::Notify::new(),
        });
        let mut slot = VERSIONED_DELETE_MARKER_COMMIT_BARRIER
            .get_or_init(|| std::sync::Mutex::new(None))
            .lock()
            .expect("versioned delete-marker commit barrier mutex should not poison");
        assert!(slot.is_none(), "versioned delete-marker commit barrier must be unique");
        *slot = Some(Arc::clone(&state));
        Self { state }
    }

    pub(crate) async fn wait_until_paused(&self) {
        tokio::time::timeout(Duration::from_secs(30), self.state.arrived.notified())
            .await
            .expect("versioned DELETE should reach the post-marker-commit barrier");
    }

    pub(crate) fn release(&self) {
        self.state.release.notify_one();
    }
}

#[cfg(test)]
impl Drop for VersionedDeleteMarkerCommitBarrier {
    fn drop(&mut self) {
        self.state.release.notify_one();
        let mut slot = VERSIONED_DELETE_MARKER_COMMIT_BARRIER
            .get_or_init(|| std::sync::Mutex::new(None))
            .lock()
            .expect("versioned delete-marker commit barrier mutex should not poison");
        if slot.as_ref().is_some_and(|state| Arc::ptr_eq(state, &self.state)) {
            *slot = None;
        }
    }
}

#[cfg(test)]
async fn pause_versioned_delete_marker_after_commit(bucket: &str, object: &str) {
    let state = VERSIONED_DELETE_MARKER_COMMIT_BARRIER
        .get_or_init(|| std::sync::Mutex::new(None))
        .lock()
        .expect("versioned delete-marker commit barrier mutex should not poison")
        .as_ref()
        .filter(|state| state.bucket == bucket && state.object == object)
        .cloned();
    if let Some(state) = state {
        state.arrived.notify_one();
        state.release.notified().await;
    }
}

/// Whether a delete-time lookup miss on a directory key should trigger an orphan
/// empty-directory tree purge (issue #4189).
///
/// The lookup surfaces *version*-not-found here, not object-not-found: `del_opts`
/// pins `version_id = Uuid::nil()` for directory keys, so a missing dir object fails
/// the specific-version lookup. Both misses must be accepted, otherwise the real
/// HTTP delete path (which always sets the nil version) never reaches the purge and
/// the ghost folder survives with a fake 204 — the exact #4189 symptom.
fn should_purge_orphan_dir_on_missing(err: &Error, object: &str) -> bool {
    (is_err_object_not_found(err) || is_err_version_not_found(err)) && rustfs_utils::path::is_dir_object(object)
}

fn version_aware_lookup_opts(opts: &ObjectOptions, no_lock: bool) -> ObjectOptions {
    let mut lookup_opts = opts.clone();
    lookup_opts.no_lock = no_lock;
    if lookup_opts.version_id.is_some() {
        lookup_opts.metadata_chg = true;
    }

    lookup_opts
}

fn data_movement_pool_lookup_opts(opts: &ObjectOptions, no_lock: bool) -> ObjectOptions {
    let mut lookup_opts = writer_pool_lookup_opts(opts, no_lock);
    // A moved null version still joins the pool that holds the object's latest
    // version. A later null-slot overwrite is routed there and must replace it
    // in place rather than leave a second null version in another pool.
    if opts
        .version_id
        .as_deref()
        .and_then(|version_id| Uuid::parse_str(version_id).ok())
        .is_some_and(|version_id| version_id.is_nil())
    {
        lookup_opts.version_id = None;
        lookup_opts.metadata_chg = false;
    }
    lookup_opts
}

fn uses_data_movement_pool_selection(opts: &ObjectOptions) -> bool {
    opts.data_movement && (opts.version_id.is_some() || DecommissionCapacityOwner::from_options(opts).is_some())
}

fn writer_pool_lookup_opts(opts: &ObjectOptions, no_lock: bool) -> ObjectOptions {
    let mut lookup_opts = version_aware_lookup_opts(opts, no_lock);
    lookup_opts.skip_decommissioned = true;
    lookup_opts.skip_rebalancing = true;

    lookup_opts
}

fn requires_rebalance_delete_admission(opts: &ObjectOptions) -> bool {
    // A replica can also purge an explicit marker version with the marker
    // header set. Only a source-header creation is exempt from admission.
    !opts.data_movement && !opts.replica_delete_marker_create && delete_only_releases_capacity(opts)
}

fn delete_pool_lookup_opts(opts: &ObjectOptions, no_lock: bool) -> ObjectOptions {
    let mut lookup_opts = writer_pool_lookup_opts(opts, no_lock);
    lookup_opts.skip_decommissioned = opts.data_movement;
    // Exact deletes use one admitted source set for lookup and dispatch.
    if requires_rebalance_delete_admission(opts) {
        lookup_opts.skip_rebalancing = false;
        lookup_opts.metadata_cache_safe = false;
        lookup_opts.suppress_read_repair = true;
    }
    lookup_opts
}

fn should_delete_from_all_pools(opts: &ObjectOptions, pool_count: usize) -> bool {
    pool_count > 0 && delete_only_releases_capacity(opts)
}

pub(super) fn delete_only_releases_capacity(opts: &ObjectOptions) -> bool {
    !opts.versioned && !opts.version_suspended || opts.version_id.is_some()
}

#[derive(Clone, Copy)]
enum ExternalDecommissionCapacityMode<'a> {
    Mutation,
    Release {
        borrowed_fence: Option<&'a crate::core::pools::PoolMetaReleaseFence>,
    },
}

fn store_delete_object_lock_state<'a>(
    bucket: &str,
    opts: &'a ObjectOptions,
) -> Option<&'a crate::bucket::metadata_sys::ObjectLockConfigState> {
    if is_meta_bucketname(bucket)
        || opts.transition.expire_restored
        || (opts.version_id.is_none() && opts.versioned && !opts.version_suspended)
    {
        return None;
    }
    let state = opts.object_lock_config_snapshot.as_deref()?.state();
    match state {
        crate::bucket::metadata_sys::ObjectLockConfigState::ConfirmedAbsent => None,
        crate::bucket::metadata_sys::ObjectLockConfigState::Configured { .. }
        | crate::bucket::metadata_sys::ObjectLockConfigState::Fabricated => Some(state),
    }
}

fn batch_delete_creates_latest_marker(object: &ObjectToDelete, delete_config_snapshot: &DeleteReplicationConfigSnapshot) -> bool {
    if object.version_id.is_some() {
        return false;
    }

    let object_name = decode_dir_object(&object.object_name);
    let (versioned, version_suspended) = delete_config_snapshot.versioning_config().delete_state(&object_name);
    versioned || version_suspended
}

fn batch_delete_action_key(object: &ObjectToDelete) -> (&str, Option<Uuid>) {
    (object.object_name.as_str(), object.version_id)
}

#[derive(Clone, Copy)]
enum BatchDeleteRoute {
    Inactive,
    AllPools,
    PendingMarker,
    Marker(usize),
}

impl BatchDeleteRoute {
    fn targets(self, pool_idx: usize) -> bool {
        match self {
            Self::Inactive | Self::PendingMarker => false,
            Self::AllPools => true,
            Self::Marker(target) => target == pool_idx,
        }
    }
}

#[cfg(test)]
struct BatchDeletePoolErrorInjectionState {
    bucket: String,
    pool_idx: usize,
    errors: std::collections::HashMap<String, Error>,
    observed: std::sync::atomic::AtomicUsize,
}

#[cfg(test)]
pub(crate) struct BatchDeletePoolErrorInjection {
    state: Arc<BatchDeletePoolErrorInjectionState>,
}

#[cfg(test)]
static BATCH_DELETE_POOL_ERROR_INJECTION: std::sync::OnceLock<std::sync::Mutex<Option<Arc<BatchDeletePoolErrorInjectionState>>>> =
    std::sync::OnceLock::new();

#[cfg(test)]
impl BatchDeletePoolErrorInjection {
    pub(crate) fn install(bucket: &str, pool_idx: usize, errors: Vec<(String, Error)>) -> Self {
        let state = Arc::new(BatchDeletePoolErrorInjectionState {
            bucket: bucket.to_string(),
            pool_idx,
            errors: errors.into_iter().collect(),
            observed: std::sync::atomic::AtomicUsize::new(0),
        });
        let mut slot = BATCH_DELETE_POOL_ERROR_INJECTION
            .get_or_init(|| std::sync::Mutex::new(None))
            .lock()
            .expect("batch delete pool error injection mutex should not poison");
        assert!(slot.is_none(), "batch delete pool error injection must be unique");
        *slot = Some(Arc::clone(&state));
        Self { state }
    }

    pub(crate) fn observed(&self) -> usize {
        self.state.observed.load(Ordering::Acquire)
    }
}

#[cfg(test)]
impl Drop for BatchDeletePoolErrorInjection {
    fn drop(&mut self) {
        let mut slot = BATCH_DELETE_POOL_ERROR_INJECTION
            .get_or_init(|| std::sync::Mutex::new(None))
            .lock()
            .expect("batch delete pool error injection mutex should not poison");
        if slot.as_ref().is_some_and(|state| Arc::ptr_eq(state, &self.state)) {
            *slot = None;
        }
    }
}

#[cfg(test)]
fn inject_batch_delete_pool_errors(
    bucket: &str,
    pool_idx: usize,
    object_names: &[String],
    deleted: &[DeletedObject],
    errors: &mut [Option<Error>],
) {
    let state = BATCH_DELETE_POOL_ERROR_INJECTION
        .get_or_init(|| std::sync::Mutex::new(None))
        .lock()
        .expect("batch delete pool error injection mutex should not poison")
        .as_ref()
        .filter(|state| state.bucket == bucket && state.pool_idx == pool_idx)
        .cloned();
    let Some(state) = state else {
        return;
    };

    for (idx, object_name) in object_names.iter().enumerate() {
        let Some(error) = state.errors.get(object_name) else {
            continue;
        };
        if errors[idx].is_none() && deleted[idx].found {
            errors[idx] = Some(error.clone());
            state.observed.fetch_add(1, Ordering::AcqRel);
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum BatchDeleteOutcome {
    SilentMiss,
    Missing,
    Deleted,
    Failed,
}

fn apply_batch_delete_pool_result(
    selected: &mut Option<BatchDeleteOutcome>,
    deleted: &mut DeletedObject,
    error: &mut Option<Error>,
    pool_delete: DeletedObject,
    pool_error: Option<Error>,
) {
    let outcome = match &pool_error {
        Some(err) if is_err_object_not_found(err) || is_err_version_not_found(err) => BatchDeleteOutcome::Missing,
        Some(_) => BatchDeleteOutcome::Failed,
        None if pool_delete.found => BatchDeleteOutcome::Deleted,
        None => BatchDeleteOutcome::SilentMiss,
    };
    // Results arrive in pool order. Equal priorities keep the first result.
    if selected.is_none_or(|current| outcome > current) {
        *selected = Some(outcome);
        *deleted = pool_delete;
        *error = pool_error;
    }
}

fn transition_restore_pool_opts(opts: &ObjectOptions) -> ObjectOptions {
    let mut lookup_opts = opts.clone();
    // `no_lock` is an internal implementation detail, not transferable
    // authority. Restore deliberately does not hold an outer object write lock,
    // so every final local commit must acquire its own commit-late lock.
    lookup_opts.no_lock = false;
    lookup_opts.skip_decommissioned = true;
    lookup_opts.skip_rebalancing = true;
    lookup_opts
}

fn effective_object_actual_size(info: &ObjectInfo) -> Option<i64> {
    info.get_actual_size().ok()
}

pub(super) fn is_equivalent_data_movement_delete_marker(source: &ObjectInfo, target: &ObjectInfo) -> bool {
    is_data_movement_delete_marker(source)
        && is_data_movement_delete_marker(target)
        && source.version_id == target.version_id
        && source.mod_time == target.mod_time
        && is_equivalent_data_movement_delete_marker_metadata(&source.user_defined, &target.user_defined)
        && source.user_tags == target.user_tags
        && source.replication_status_internal == target.replication_status_internal
        && source.replication_status == target.replication_status
        && source.version_purge_status_internal == target.version_purge_status_internal
        && source.version_purge_status == target.version_purge_status
}

fn is_equivalent_data_movement_delete_marker_metadata(
    source: &HashMap<String, String>,
    target: &HashMap<String, String>,
) -> bool {
    matches!(
        (
            data_movement_delete_marker_metadata_identity(source),
            data_movement_delete_marker_metadata_identity(target)
        ),
        (Some(source), Some(target)) if source == target
    )
}

fn data_movement_delete_marker_metadata_identity(metadata: &HashMap<String, String>) -> Option<HashMap<String, String>> {
    let mut identity = HashMap::with_capacity(metadata.len());
    let mut local_tier_free_version_id = None;
    for (key, value) in metadata {
        let Some(suffix) = rustfs_utils::http::strip_internal_prefix_preserving_case(key) else {
            identity.insert(key.clone(), value.clone());
            continue;
        };

        if suffix.eq_ignore_ascii_case(rustfs_utils::http::SUFFIX_TIER_FV_ID) {
            let version_id = Uuid::parse_str(value).ok().filter(|version_id| !version_id.is_nil())?;
            if local_tier_free_version_id.is_some_and(|expected| expected != version_id) {
                return None;
            }
            local_tier_free_version_id = Some(version_id);
            continue;
        }
        if suffix.eq_ignore_ascii_case(rustfs_utils::http::metadata_compat::SUFFIX_BUCKET_INCARNATION_ID) {
            continue;
        }

        let canonical_suffix = [
            rustfs_utils::http::SUFFIX_REPLICA_TIMESTAMP,
            rustfs_utils::http::SUFFIX_REPLICA_STATUS,
            rustfs_utils::http::SUFFIX_REPLICATION_TIMESTAMP,
            rustfs_utils::http::SUFFIX_REPLICATION_STATUS,
            rustfs_utils::http::SUFFIX_PURGESTATUS,
        ]
        .into_iter()
        .find(|candidate| suffix.eq_ignore_ascii_case(candidate))
        .map(str::to_string)
        .or_else(|| {
            [
                rustfs_utils::http::SUFFIX_REPLICATION_RESET_ARN_PREFIX,
                rustfs_utils::http::SUFFIX_REPLICATION_DELETE_MARKER_VERSION_ARN_PREFIX,
            ]
            .into_iter()
            .find_map(|prefix| {
                suffix
                    .get(..prefix.len())
                    .is_some_and(|candidate| candidate.eq_ignore_ascii_case(prefix))
                    .then(|| format!("{prefix}{}", &suffix[prefix.len()..]))
            })
        })
        .unwrap_or_else(|| suffix.to_string());
        let canonical_value = if canonical_suffix.eq_ignore_ascii_case(rustfs_utils::http::SUFFIX_REPLICA_TIMESTAMP)
            || canonical_suffix.eq_ignore_ascii_case(rustfs_utils::http::SUFFIX_REPLICATION_TIMESTAMP)
        {
            rustfs_filemeta::parse_replication_timestamp(value)?
                .unix_timestamp_nanos()
                .to_string()
        } else {
            value.clone()
        };
        let canonical_key = format!("{}{canonical_suffix}", rustfs_utils::http::RUSTFS_INTERNAL_PREFIX);
        if identity
            .insert(canonical_key, canonical_value.clone())
            .is_some_and(|existing| existing != canonical_value)
        {
            return None;
        }
    }
    for (status_suffix, timestamp_suffix) in [
        (rustfs_utils::http::SUFFIX_REPLICA_STATUS, rustfs_utils::http::SUFFIX_REPLICA_TIMESTAMP),
        (
            rustfs_utils::http::SUFFIX_REPLICATION_STATUS,
            rustfs_utils::http::SUFFIX_REPLICATION_TIMESTAMP,
        ),
    ] {
        let status_key = format!("{}{status_suffix}", rustfs_utils::http::RUSTFS_INTERNAL_PREFIX);
        let timestamp_key = format!("{}{timestamp_suffix}", rustfs_utils::http::RUSTFS_INTERNAL_PREFIX);
        match (identity.contains_key(&status_key), identity.contains_key(&timestamp_key)) {
            (true, false) => {
                identity.insert(timestamp_key, OffsetDateTime::UNIX_EPOCH.unix_timestamp_nanos().to_string());
            }
            (false, true) => return None,
            _ => {}
        }
    }
    Some(identity)
}

fn is_data_movement_delete_marker(info: &ObjectInfo) -> bool {
    info.delete_marker
}

fn is_expected_data_movement_delete_marker_source(source: &ObjectInfo, expected_mod_time: Option<OffsetDateTime>) -> bool {
    is_data_movement_delete_marker(source)
        && source.mod_time.is_some()
        && source.mod_time == expected_mod_time
        && data_movement_delete_marker_metadata_identity(&source.user_defined).is_some()
}

fn current_data_movement_delete_marker_opts(source: &ObjectInfo, opts: &ObjectOptions) -> Option<ObjectOptions> {
    let replica_status = rustfs_utils::http::get_str(&source.user_defined, rustfs_utils::http::SUFFIX_REPLICA_STATUS);
    let replica_timestamp = rustfs_utils::http::get_str(&source.user_defined, rustfs_utils::http::SUFFIX_REPLICA_TIMESTAMP);
    let (replica_status, replica_timestamp) = match (replica_status, replica_timestamp) {
        (None, None) => Default::default(),
        (Some(status), timestamp) => {
            let status = crate::bucket::replication::ReplicationStatusType::from(status.as_str());
            if status.is_empty() {
                return None;
            }
            let timestamp = match timestamp {
                Some(timestamp) => rustfs_filemeta::parse_replication_timestamp(&timestamp)?,
                None => OffsetDateTime::UNIX_EPOCH,
            };
            (status, Some(timestamp))
        }
        (None, Some(_)) => return None,
    };
    let replication_status = rustfs_utils::http::get_str(&source.user_defined, rustfs_utils::http::SUFFIX_REPLICATION_STATUS);
    let replication_timestamp =
        rustfs_utils::http::get_str(&source.user_defined, rustfs_utils::http::SUFFIX_REPLICATION_TIMESTAMP);
    let (replication_status, replication_timestamp, replication_targets) = match (replication_status, replication_timestamp) {
        (None, None) => Default::default(),
        (Some(status), timestamp) => {
            let direct_status = crate::bucket::replication::ReplicationStatusType::from(status.as_str());
            let targets = crate::bucket::replication::replication_statuses_map(status.as_str());
            if direct_status.is_empty() && targets.is_empty() {
                return None;
            }
            let timestamp = match timestamp {
                Some(timestamp) => rustfs_filemeta::parse_replication_timestamp(&timestamp)?,
                None => OffsetDateTime::UNIX_EPOCH,
            };
            (Some(status), Some(timestamp), targets)
        }
        (None, Some(_)) => return None,
    };
    let mut state = source.replication_state();
    if state.target_delete_marker_version_ids_corrupt {
        return None;
    }
    state.replica_status = replica_status;
    state.replica_timestamp = replica_timestamp;
    state.replication_status_internal = replication_status;
    state.replication_timestamp = replication_timestamp;
    state.targets = replication_targets;
    state.replicate_decision_str = source.replication_decision.clone();
    state.delete_marker = true;

    let mut target_opts = opts.clone();
    target_opts.mod_time = source.mod_time;
    target_opts.delete_replication = Some(state);
    Some(target_opts)
}

fn expected_data_movement_tiered_object(source: &rustfs_filemeta::FileInfo) -> ObjectInfo {
    ObjectInfo::from_file_info(source, "", &source.name, source.version_id.is_some())
}

fn is_equivalent_data_movement_tiered_object(source: &rustfs_filemeta::FileInfo, target: &ObjectInfo) -> bool {
    let expected = expected_data_movement_tiered_object(source);
    let Some(source_actual_size) = effective_object_actual_size(&expected) else {
        return false;
    };
    let Some(target_actual_size) = effective_object_actual_size(target) else {
        return false;
    };

    source.version_id == target.version_id
        && !target.delete_marker
        && source.size == target.size
        && source.get_etag() == target.etag
        && source.checksum == target.checksum
        && crate::data_movement::are_equivalent_data_movement_parts(&source.parts, &target.parts)
        && source.mod_time == target.mod_time
        && crate::data_movement::is_equivalent_data_movement_metadata(&expected, target, source_actual_size, target_actual_size)
        && expected.user_tags == target.user_tags
        && expected.expires == target.expires
        && expected.storage_class == target.storage_class
        && expected.replication_status_internal == target.replication_status_internal
        && expected.replication_status == target.replication_status
        && expected.version_purge_status_internal == target.version_purge_status_internal
        && expected.version_purge_status == target.version_purge_status
        && expected.transitioned_object.status == target.transitioned_object.status
        && expected.transition_version_state == target.transition_version_state
        && expected.transitioned_object.name == target.transitioned_object.name
        && expected.transitioned_object.tier == target.transitioned_object.tier
        && expected.transitioned_object.version_id == target.transitioned_object.version_id
        && expected.transitioned_object.free_version == target.transitioned_object.free_version
        && source_actual_size == target_actual_size
}

pub(crate) fn tiered_data_movement_source_matches(
    expected: &rustfs_filemeta::FileInfo,
    current: &rustfs_filemeta::FileInfo,
) -> Result<bool> {
    let expected_backend = crate::services::tier::tier::tier_destination_id_from_metadata(&expected.metadata)?;
    let current_backend = crate::services::tier::tier::tier_destination_id_from_metadata(&current.metadata)?;
    Ok(expected.version_id == current.version_id
        && expected.deleted == current.deleted
        && expected.tier_free_version() == current.tier_free_version()
        && expected.data_dir == current.data_dir
        && expected.mod_time == current.mod_time
        && expected.size == current.size
        && expected.get_etag() == current.get_etag()
        && expected.transition_status == current.transition_status
        && expected.transitioned_objname == current.transitioned_objname
        && expected.transition_tier == current.transition_tier
        && expected.transition_version_id == current.transition_version_id
        && expected.transition_version == current.transition_version
        && expected.transition_version_state == current.transition_version_state
        && expected_backend == current_backend)
}

fn decommission_free_version_overwrite_error(bucket: &str, object: &str, version_id: Option<Uuid>) -> Error {
    StorageError::DataMovementOverwriteErr(
        bucket.to_owned(),
        object.to_owned(),
        version_id.map(|id| id.to_string()).unwrap_or_default(),
    )
}

fn should_check_data_movement_resume_target(src_pool_idx: usize, target_pool_idx: usize) -> bool {
    target_pool_idx != src_pool_idx
}

fn resolve_data_movement_resume_target_pool(
    selected_target_pool_idx: usize,
    resume_target_pool_idx: Option<usize>,
    src_pool_idx: usize,
) -> usize {
    if should_check_data_movement_resume_target(src_pool_idx, selected_target_pool_idx) {
        selected_target_pool_idx
    } else {
        resume_target_pool_idx.unwrap_or(selected_target_pool_idx)
    }
}

fn resolve_data_movement_delete_marker_resume_result(
    target_result: Result<Option<ObjectInfo>>,
    source: &ObjectInfo,
    src_pool_idx: usize,
    target_pool_idx: usize,
) -> Result<bool> {
    if !should_check_data_movement_resume_target(src_pool_idx, target_pool_idx) {
        return Ok(false);
    }

    let Some(target) = target_result? else {
        return Ok(false);
    };

    Ok(is_equivalent_data_movement_delete_marker(source, &target))
}

fn resolve_data_movement_tiered_resume_result(
    target_result: Result<Option<ObjectInfo>>,
    source: &rustfs_filemeta::FileInfo,
    src_pool_idx: usize,
    target_pool_idx: usize,
) -> Result<bool> {
    if !should_check_data_movement_resume_target(src_pool_idx, target_pool_idx) {
        return Ok(false);
    }

    let Some(target) = target_result? else {
        return Ok(false);
    };

    Ok(is_equivalent_data_movement_tiered_object(source, &target))
}

fn return_batch_delete_lock_error(objects: &[ObjectToDelete], err: Error) -> (Vec<DeletedObject>, Vec<Option<Error>>) {
    let del_objects = objects
        .iter()
        .map(|object| DeletedObject {
            object_name: decode_dir_object(&object.object_name),
            version_id: object.version_id,
            ..Default::default()
        })
        .collect();
    let del_errs = objects.iter().map(|_| Some(err.clone())).collect();

    (del_objects, del_errs)
}

fn return_batch_delete_lock_error_with_accounting(
    objects: &[ObjectToDelete],
    err: Error,
) -> (Vec<DeletedObject>, Vec<Option<Error>>, Vec<Option<DeleteAccounting>>) {
    let (deleted, errors) = return_batch_delete_lock_error(objects, err);
    (deleted, errors, vec![None; objects.len()])
}

const EVENT_DETACHED_DELETE_FAILED: &str = "detached_delete_failed";
const EVENT_BULK_DELETE_LOCK_ACQUIRE: &str = "bulk_delete_lock_acquire";
const LOG_SUBSYSTEM_STORE_DELETE: &str = "store_delete";

/// A detached delete only fails to join when it panicked or the runtime is
/// shutting down; report either as a failed delete to the waiting caller.
fn detached_delete_failed(operation: &'static str, err: tokio::task::JoinError) -> Error {
    error!(
        event = EVENT_DETACHED_DELETE_FAILED,
        component = LOG_COMPONENT_ECSTORE,
        subsystem = LOG_SUBSYSTEM_STORE_DELETE,
        operation,
        reason = if err.is_panic() { "task_panicked" } else { "task_cancelled" },
        "Detached delete task failed"
    );
    if err.is_cancelled() {
        Error::OperationCanceled
    } else {
        Error::Unexpected
    }
}

const BULK_DELETE_MIN_WINDOW_KEYS: usize = 8;
const BULK_DELETE_MAX_WINDOWS: usize = 4;
const BULK_DELETE_DISTRIBUTED_MAX_WINDOW_KEYS: usize = 32;
const BULK_DELETE_DISTRIBUTED_MULTI_POOL_MAX_WINDOW_KEYS: usize = 96;

fn delete_paths_are_independent<'a>(names: impl Iterator<Item = &'a str>, fold_case: bool) -> bool {
    let mut paths = HashSet::new();
    for name in names {
        if name.split('/').any(|segment| {
            matches!(segment, "" | "." | "..")
                || (fold_case
                    && (!segment
                        .bytes()
                        .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
                        || rustfs_utils::check_windows_file_name(segment).is_err()))
        }) {
            return false;
        }
        let path = if fold_case {
            std::borrow::Cow::Owned(name.to_ascii_lowercase())
        } else {
            std::borrow::Cow::Borrowed(name)
        };
        if !paths.insert(path) {
            return false;
        }
    }
    paths
        .iter()
        .all(|path| path.match_indices('/').all(|(end, _)| !paths.contains(&path[..end])))
}

// A single source-read wave can share one prepare, publish and finalize fan-out.
// Keep repeated keys on their own schedule so they can release their locks early.
fn can_share_delete_source_wave(objects: &[ObjectToDelete], config: &DeleteReplicationConfigSnapshot) -> bool {
    objects.len() <= crate::object_api::BULK_DELETE_SOURCE_READS
        && config.versioning_config().status.is_none()
        && config.replication_config().is_none()
        && objects.iter().all(|object| {
            object.version_id.is_none()
                && object.expected_identity.is_none()
                && !object.synthetic_version_id
                && !rustfs_utils::path::is_dir_object(&object.object_name)
        })
        && delete_paths_are_independent(
            objects.iter().map(|object| object.object_name.as_str()),
            cfg!(any(windows, target_os = "macos")),
        )
}

#[cfg(test)]
fn delete_lock_windows(objects: Vec<ObjectToDelete>, distributed: bool) -> Vec<Vec<(usize, ObjectToDelete)>> {
    delete_lock_windows_with_max_keys(objects, distributed, BULK_DELETE_DISTRIBUTED_MAX_WINDOW_KEYS)
}

fn delete_lock_windows_with_max_keys(
    objects: Vec<ObjectToDelete>,
    distributed: bool,
    distributed_max_window_keys: usize,
) -> Vec<Vec<(usize, ObjectToDelete)>> {
    let distributed_max_window_keys = distributed_max_window_keys.max(BULK_DELETE_MIN_WINDOW_KEYS);
    let mut identities = HashMap::new();
    let mut key_slots = Vec::new();
    let mut ordinals = Vec::with_capacity(objects.len());
    for object in &objects {
        let identity = rustfs_utils::path::object_name_disk_identity(&object.object_name);
        let ordinal = *identities.entry(identity).or_insert_with(|| {
            key_slots.push(0);
            key_slots.len() - 1
        });
        key_slots[ordinal] += 1;
        ordinals.push(ordinal);
    }

    // Check the already encoded disk names for the entire request before
    // splitting. Overlaps must reach one disk batch so its ordering rules
    // also cover keys that would otherwise land in separate windows.
    if !delete_paths_are_independent(identities.keys().map(AsRef::as_ref), cfg!(any(windows, target_os = "macos"))) {
        return vec![objects.into_iter().enumerate().collect()];
    }

    let key_count = key_slots.len();
    let repeated = key_slots.iter().filter(|&&slots| slots > 1).count();
    let mut assignments = Vec::with_capacity(key_count);
    if distributed && repeated > 0 && repeated < key_count {
        // Repeated keys share a single physical transaction. Schedule them first so
        // their guards release immediately, independently of the distinct keys in
        // this request, while capping every distributed window to keep lock hold
        // times bounded and leave tail keys unlocked until earlier waves finish.
        let repeated_lanes = (repeated * BULK_DELETE_MAX_WINDOWS)
            .div_ceil(key_count)
            .min(BULK_DELETE_MAX_WINDOWS - 1);
        let repeated_width = repeated.div_ceil(repeated_lanes).clamp(1, distributed_max_window_keys);
        let repeated_windows = repeated.div_ceil(repeated_width);
        let single_lanes = BULK_DELETE_MAX_WINDOWS.saturating_sub(repeated_windows).max(1);
        let single_width = (key_count - repeated)
            .div_ceil(single_lanes)
            .clamp(BULK_DELETE_MIN_WINDOW_KEYS, distributed_max_window_keys);
        let (mut next_repeated, mut next_single) = (0, 0);
        for slots in key_slots {
            let window = if slots > 1 {
                let index = next_repeated / repeated_width;
                next_repeated += 1;
                index
            } else {
                let index = repeated_windows + next_single / single_width;
                next_single += 1;
                index
            };
            assignments.push(window);
        }
    } else {
        let width = if distributed {
            key_count
                .div_ceil(BULK_DELETE_MAX_WINDOWS)
                .clamp(BULK_DELETE_MIN_WINDOW_KEYS, distributed_max_window_keys)
        } else {
            BULK_DELETE_MIN_WINDOW_KEYS
        };
        assignments.extend((0..key_count).map(|i| i / width));
    }
    let mut windows: Vec<Vec<_>> = (0..assignments.iter().max().map_or(0, |n| n + 1))
        .map(|_| Vec::new())
        .collect();
    for (index, (object, ordinal)) in objects.into_iter().zip(ordinals).enumerate() {
        windows[assignments[ordinal]].push((index, object));
    }
    windows
}

fn sorted_unique_delete_object_names(objects: &[ObjectToDelete]) -> Vec<std::borrow::Cow<'_, str>> {
    let mut object_names: Vec<_> = objects
        .iter()
        .map(|object| rustfs_utils::path::object_name_disk_identity(&object.object_name))
        .collect();
    object_names.sort_unstable();
    object_names.dedup();
    object_names
}

#[cfg(test)]
static CONDITIONAL_DELETE_POST_ADMISSION_REBALANCE: std::sync::OnceLock<std::sync::Mutex<HashMap<String, usize>>> =
    std::sync::OnceLock::new();

#[cfg(test)]
struct ConditionalDeletePostAdmissionOverwrite {
    pool_idx: usize,
    object: String,
    payload: Vec<u8>,
    versioned: bool,
}

#[cfg(test)]
static CONDITIONAL_DELETE_POST_ADMISSION_OVERWRITE: std::sync::OnceLock<
    std::sync::Mutex<HashMap<String, ConditionalDeletePostAdmissionOverwrite>>,
> = std::sync::OnceLock::new();

#[cfg(test)]
async fn inject_conditional_delete_post_admission_mutations(store: &ECStore, bucket: &str) {
    let pool_idx = CONDITIONAL_DELETE_POST_ADMISSION_REBALANCE
        .get_or_init(|| std::sync::Mutex::new(HashMap::new()))
        .lock()
        .expect("conditional rebalance injection must not poison")
        .remove(bucket);
    if let Some(pool_idx) = pool_idx {
        let mut pool_stats = vec![crate::services::rebalance::RebalanceStats::default(); store.pools.len()];
        pool_stats[pool_idx].participating = true;
        pool_stats[pool_idx].info.status = crate::services::rebalance::RebalStatus::Started;
        *store.rebalance_meta.write().await = Some(crate::services::rebalance::RebalanceMeta {
            pool_stats,
            ..Default::default()
        });
    }
    let overwrite = CONDITIONAL_DELETE_POST_ADMISSION_OVERWRITE
        .get_or_init(|| std::sync::Mutex::new(HashMap::new()))
        .lock()
        .expect("conditional overwrite injection must not poison")
        .remove(bucket);
    if let Some(overwrite) = overwrite {
        // Model a writer in a different lock domain after admission. The
        // destructive path must still compare metadata under the disk lease.
        store.pools[overwrite.pool_idx]
            .put_object(
                bucket,
                &overwrite.object,
                &mut PutObjReader::from_vec(overwrite.payload),
                &ObjectOptions {
                    no_lock: true,
                    versioned: overwrite.versioned,
                    ..Default::default()
                },
            )
            .await
            .expect("post-admission generation overwrite");
    }
}

const CONDITIONAL_DELETE_SNAPSHOT_CONCURRENCY: usize = 16;
const CONDITIONAL_DELETE_CAPABILITY_SET_CONCURRENCY: usize = 16;

#[cfg(test)]
struct ConditionalCapabilitySetProbeGateState {
    started: std::sync::atomic::AtomicUsize,
    active: std::sync::atomic::AtomicUsize,
    max_active: std::sync::atomic::AtomicUsize,
    reject_first: AtomicBool,
    changed: tokio::sync::Notify,
    release: tokio::sync::Semaphore,
}

#[cfg(test)]
struct ConditionalCapabilitySetProbeGate {
    bucket: String,
    state: Arc<ConditionalCapabilitySetProbeGateState>,
    abort_task: Option<tokio::task::AbortHandle>,
}

#[cfg(test)]
static CONDITIONAL_CAPABILITY_SET_PROBE_GATES: std::sync::OnceLock<
    std::sync::Mutex<HashMap<String, Arc<ConditionalCapabilitySetProbeGateState>>>,
> = std::sync::OnceLock::new();

#[cfg(test)]
impl ConditionalCapabilitySetProbeGate {
    fn install(bucket: &str, reject_first: bool) -> Self {
        let state = Arc::new(ConditionalCapabilitySetProbeGateState {
            started: std::sync::atomic::AtomicUsize::new(0),
            active: std::sync::atomic::AtomicUsize::new(0),
            max_active: std::sync::atomic::AtomicUsize::new(0),
            reject_first: AtomicBool::new(reject_first),
            changed: tokio::sync::Notify::new(),
            release: tokio::sync::Semaphore::new(0),
        });
        let previous = CONDITIONAL_CAPABILITY_SET_PROBE_GATES
            .get_or_init(|| std::sync::Mutex::new(HashMap::new()))
            .lock()
            .expect("conditional capability probe gates must not poison")
            .insert(bucket.to_owned(), Arc::clone(&state));
        assert!(previous.is_none(), "one probe gate per test bucket");
        Self {
            bucket: bucket.to_owned(),
            state,
            abort_task: None,
        }
    }

    async fn wait_started(&self, count: usize) {
        tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                let changed = self.state.changed.notified();
                if self.state.started.load(Ordering::Acquire) >= count {
                    break;
                }
                changed.await;
            }
        })
        .await
        .expect("bounded set probes must reach the requested admission count");
    }
}

#[cfg(test)]
impl Drop for ConditionalCapabilitySetProbeGate {
    fn drop(&mut self) {
        if let Some(task) = &self.abort_task {
            task.abort();
        }
        self.state.release.close();
        let mut gates = CONDITIONAL_CAPABILITY_SET_PROBE_GATES
            .get_or_init(|| std::sync::Mutex::new(HashMap::new()))
            .lock()
            .expect("conditional capability probe gates must not poison");
        if gates.get(&self.bucket).is_some_and(|state| Arc::ptr_eq(state, &self.state)) {
            gates.remove(&self.bucket);
        }
    }
}

#[cfg(test)]
struct ConditionalCapabilitySetProbeActivity(Arc<ConditionalCapabilitySetProbeGateState>);

#[cfg(test)]
impl Drop for ConditionalCapabilitySetProbeActivity {
    fn drop(&mut self) {
        self.0.active.fetch_sub(1, Ordering::AcqRel);
    }
}

#[cfg(test)]
async fn await_conditional_capability_set_probe_gate(bucket: &str) -> Result<()> {
    let state = CONDITIONAL_CAPABILITY_SET_PROBE_GATES
        .get_or_init(|| std::sync::Mutex::new(HashMap::new()))
        .lock()
        .expect("conditional capability probe gates must not poison")
        .get(bucket)
        .cloned();
    let Some(state) = state else {
        return Ok(());
    };
    let active = state.active.fetch_add(1, Ordering::AcqRel) + 1;
    let _activity = ConditionalCapabilitySetProbeActivity(Arc::clone(&state));
    state.max_active.fetch_max(active, Ordering::AcqRel);
    state.started.fetch_add(1, Ordering::AcqRel);
    state.changed.notify_one();
    state.release.acquire().await.map_err(|_| Error::OperationCanceled)?.forget();
    if state.reject_first.swap(false, Ordering::AcqRel) {
        return Err(StorageError::GuardedDeleteUnsupported);
    }
    Ok(())
}

struct BatchDeletePhasePlan<'a> {
    /// Unique input positions in request order.
    indices: &'a [usize],
    pool_generations: HashMap<usize, HashMap<String, CurrentDeleteGeneration>>,
    marker_targets: &'a HashMap<String, usize>,
}

struct ConditionalDeleteSnapshot {
    current: ObjectInfo,
    current_pool_idx: usize,
    pool_generations: HashMap<usize, CurrentDeleteGeneration>,
}

fn resolve_conditional_delete_snapshot(
    bucket: &str,
    object: &str,
    results: Vec<(usize, Result<(ObjectInfo, CurrentDeleteGeneration)>)>,
    suspended_pools: &[bool],
    opts: &ObjectOptions,
) -> Result<ConditionalDeleteSnapshot> {
    let mut candidates = Vec::with_capacity(results.len());
    let mut pool_generations = HashMap::with_capacity(results.len());
    for (idx, result) in results {
        match result {
            Ok((info, generation)) => {
                pool_generations.insert(idx, generation);
                candidates.push(LatestObjectInfoCandidate {
                    info: Some(info),
                    idx,
                    err: None,
                });
            }
            Err(error) if is_err_object_not_found(&error) || is_err_version_not_found(&error) => {
                pool_generations.insert(idx, CurrentDeleteGeneration::Absent);
                candidates.push(LatestObjectInfoCandidate {
                    info: None,
                    idx,
                    err: Some(error),
                });
            }
            // A readable old copy cannot establish the condition while a
            // different pool might hold a newer, unreadable generation.
            Err(error) => return Err(error),
        }
    }
    let (current, current_pool_idx) =
        resolve_latest_object_info_candidates_with_pool_state(candidates, suspended_pools, bucket, object, opts)?;
    if current.delete_marker {
        return Err(StorageError::ObjectNotFound(bucket.to_owned(), object.to_owned()));
    }
    Ok(ConditionalDeleteSnapshot {
        current,
        current_pool_idx,
        pool_generations,
    })
}

fn check_batch_delete_condition(object: &ObjectToDelete, snapshot: &ConditionalDeleteSnapshot, bucket: &str) -> Result<()> {
    let Some(condition) = object.delete_condition.as_ref() else {
        return Ok(());
    };
    if object.version_id.is_some() || condition.validate().is_err() {
        return Err(StorageError::InvalidArgument(
            bucket.to_owned(),
            object.object_name.clone(),
            "invalid current-object delete condition".to_owned(),
        ));
    }
    let actual_size = if condition.expected_size().is_some() {
        Some(snapshot.current.get_actual_size()?)
    } else {
        None
    };
    if !condition.matches_object(
        snapshot.current.etag.as_deref().unwrap_or_default(),
        snapshot.current.mod_time,
        actual_size,
    ) {
        return Err(StorageError::PreconditionFailed);
    }
    Ok(())
}

/// A CopyObject branch that writes a fresh local data stream owns new bytes and
/// must not inherit the source version's remote-tier ownership record.  FileMeta
/// exposes internal transition fields through `ObjectInfo::user_defined` for
/// compatibility, so cloning that map verbatim would publish a second owner of
/// the same remote tuple even though the destination has local data.
///
/// Keep this normalization in the store layer so every full-copy branch in
/// `handle_copy_object` shares the same fail-safe boundary. Metadata-only and
/// version-only same-key copies do not use this helper and continue to preserve
/// the existing version's protected state.
fn materialized_copy_options(source: &HashMap<String, String>, dst_opts: &ObjectOptions) -> ObjectOptions {
    let admin_publication = dst_opts
        .admin_publication_id
        .filter(|id| !id.is_nil())
        .zip(dst_opts.expected_bucket_incarnation_id.filter(|id| !id.is_nil()));
    let mut user_defined = materialized_copy_user_defined(source);
    if let Some((attempt, _)) = admin_publication {
        rustfs_utils::http::insert_str(&mut user_defined, crate::disk::local::admin_publication::BODY, attempt.to_string());
    }
    ObjectOptions {
        user_defined,
        admin_publication_id: admin_publication.map(|(attempt, _)| attempt),
        versioned: dst_opts.versioned,
        version_suspended: dst_opts.version_suspended,
        shard_integrity_write_mode: dst_opts.shard_integrity_write_mode,
        version_id: dst_opts.version_id.clone(),
        no_lock: dst_opts.no_lock,
        write_completion: dst_opts.write_completion,
        mod_time: dst_opts.mod_time,
        http_preconditions: dst_opts.http_preconditions.clone(),
        expected_current_version_id: dst_opts.expected_current_version_id.clone(),
        expected_bucket_incarnation_id: dst_opts.expected_bucket_incarnation_id,
        namespace_lock_fence: dst_opts.namespace_lock_fence.clone(),
        write_lock_context: dst_opts.write_lock_context.clone(),
        bucket_lifecycle_lock_fence: dst_opts.bucket_lifecycle_lock_fence.clone(),
        object_lock_config_snapshot: dst_opts.object_lock_config_snapshot.clone(),
        quota_admission: dst_opts.quota_admission,
        ..Default::default()
    }
}

pub(crate) fn materialized_copy_user_defined(source: &HashMap<String, String>) -> HashMap<String, String> {
    let mut metadata = source.clone();
    for suffix in [
        rustfs_utils::http::SUFFIX_INLINE_DATA,
        rustfs_utils::http::SUFFIX_TRANSITION_STATUS,
        rustfs_utils::http::SUFFIX_TRANSITIONED_OBJECTNAME,
        rustfs_utils::http::SUFFIX_TRANSITIONED_VERSION_ID,
        rustfs_utils::http::SUFFIX_TRANSITIONED_VERSION_STATE,
        rustfs_utils::http::SUFFIX_TRANSITION_TIER,
        rustfs_utils::http::SUFFIX_TRANSITION_TIER_DESTINATION_ID,
        rustfs_utils::http::SUFFIX_TRANSITION_TRANSACTION_ID,
        rustfs_utils::http::SUFFIX_FREE_VERSION,
        rustfs_utils::http::SUFFIX_TIER_FV_ID,
        rustfs_utils::http::SUFFIX_TIER_FV_MARKER,
        crate::disk::local::admin_publication::BODY,
        crate::disk::local::admin_publication::PROTECTION,
    ] {
        rustfs_utils::http::metadata_compat::remove_str(&mut metadata, suffix);
    }
    metadata
}

enum RemoteTuplePublicationSource {
    Object(ObjectInfo),
    Tiered(rustfs_filemeta::FileInfo),
}

/// A decommission migration may retain the fixed store domain as a read
/// anchor while it streams bytes. This type cannot authorize publication: it
/// must be consumed and dropped before the commit path acquires the fixed
/// domain as a write lock.
#[must_use = "the fixed read anchor must remain live until publication or migration abort"]
pub(crate) struct DecommissionFixedReadAnchor {
    guard: ObjectLockDiagGuard,
}

impl DecommissionFixedReadAnchor {
    pub(crate) fn guard(&self) -> &ObjectLockDiagGuard {
        &self.guard
    }

    fn is_lock_lost(&self) -> bool {
        self.guard.is_lock_lost()
    }
}

/// Opaque, non-cloneable capability retained by every background path that can
/// publish an existing object identity into a new physical metadata owner.
///
/// The exact tier destination is captured before the copy, but its operation
/// lease and namespace write locks are deliberately deferred until the final
/// metadata commit. The source is then re-read under the same lock set. This
/// keeps large migrations compatible with the commit-late locking contract and
/// avoids pinning a tier generation throughout multipart staging.
#[must_use = "a data-movement publication fence must be consumed by the final target commit"]
pub(crate) struct RemoteTuplePublicationFence {
    store: Arc<ECStore>,
    bucket: String,
    object: String,
    source_pool_idx: usize,
    source: RemoteTuplePublicationSource,
    include_fixed_domain: bool,
    fixed_read_anchor: Option<DecommissionFixedReadAnchor>,
    backend_target: Option<(String, Option<TierDestinationId>)>,
}

/// Locks and tier generation retained from source revalidation through the
/// target rename quorum (and any rename-tail guard handoff).
#[must_use = "the publication commit guard must live through the target metadata commit"]
pub(crate) struct RemoteTuplePublicationCommitGuard {
    guards: Vec<ObjectLockDiagGuard>,
    backend_lease: Option<TierOperationLease>,
    revalidated_tiered_source: Option<rustfs_filemeta::FileInfo>,
}

impl RemoteTuplePublicationCommitGuard {
    pub(crate) fn is_lock_lost(&self) -> bool {
        self.guards.iter().any(ObjectLockDiagGuard::is_lock_lost)
            || self
                .backend_lease
                .as_ref()
                .is_some_and(|lease| !lease.is_current_generation())
    }

    pub(crate) fn add_namespace_lock_fence(&self, opts: &mut ObjectOptions) {
        for guard in &self.guards {
            guard.add_namespace_lock_fence(opts);
        }
    }

    pub(crate) fn revalidated_tiered_source(&self) -> Option<&rustfs_filemeta::FileInfo> {
        self.revalidated_tiered_source.as_ref()
    }
}

fn remote_tuple_publication_target(source: &ObjectInfo) -> std::io::Result<Option<(String, Option<TierDestinationId>)>> {
    if source.transitioned_object.status != rustfs_filemeta::TRANSITION_COMPLETE && !source.transitioned_object.free_version {
        return Ok(None);
    }
    if source.transitioned_object.tier.is_empty() || source.transitioned_object.name.is_empty() {
        return Err(std::io::Error::other(
            "remote tuple publication source is missing its tier or remote object identity",
        ));
    }
    let backend_identity = tier_destination_id_from_metadata(source.user_defined.as_ref())?;
    Ok(Some((source.transitioned_object.tier.clone(), backend_identity)))
}

fn remote_tuple_publication_object_source_matches(expected: &ObjectInfo, current: &ObjectInfo) -> bool {
    let (Ok(expected_actual_size), Ok(current_actual_size)) = (expected.get_actual_size(), current.get_actual_size()) else {
        return false;
    };

    expected.data_dir.is_some_and(|data_dir| !data_dir.is_nil())
        && expected.data_dir == current.data_dir
        && expected.version_id == current.version_id
        && expected.delete_marker == current.delete_marker
        && expected.size == current.size
        && expected_actual_size == current_actual_size
        && expected.etag == current.etag
        && expected.checksum == current.checksum
        && expected.mod_time == current.mod_time
        && expected.storage_class == current.storage_class
        && crate::data_movement::is_equivalent_data_movement_metadata(
            expected,
            current,
            expected_actual_size,
            current_actual_size,
        )
        && expected.user_tags == current.user_tags
        && expected.expires == current.expires
        && expected.replication_status_internal == current.replication_status_internal
        && expected.replication_status == current.replication_status
        && expected.version_purge_status_internal == current.version_purge_status_internal
        && expected.version_purge_status == current.version_purge_status
        && expected.transitioned_object.name == current.transitioned_object.name
        && expected.transitioned_object.version_id == current.transitioned_object.version_id
        && expected.transitioned_object.tier == current.transitioned_object.tier
        && expected.transitioned_object.free_version == current.transitioned_object.free_version
        && expected.transitioned_object.status == current.transitioned_object.status
        && expected.transition_version_state == current.transition_version_state
        && remote_tuple_publication_parts_match(&expected.parts, &current.parts)
}

fn remote_tuple_publication_parts_match(expected: &[ObjectPartInfo], current: &[ObjectPartInfo]) -> bool {
    if expected.len() != current.len() {
        return false;
    }
    let Some(mut current_parts) = crate::data_movement::data_movement_parts_by_number(current) else {
        return false;
    };

    expected.iter().all(|expected_part| {
        current_parts.remove(&expected_part.number).is_some_and(|current_part| {
            current_part.size == expected_part.size
                && current_part.actual_size == expected_part.actual_size
                && current_part.etag == expected_part.etag
        })
    })
}

impl RemoteTuplePublicationFence {
    pub(crate) fn under_fixed_read_anchor(mut self, anchor: DecommissionFixedReadAnchor) -> Result<Self> {
        if self.include_fixed_domain {
            return Err(Error::other(
                "data movement publication capability cannot attach a fixed read anchor after requesting fixed write",
            ));
        }
        if anchor.is_lock_lost() {
            return Err(Error::other(
                "data movement publication capability received an already-lost fixed read anchor",
            ));
        }
        self.include_fixed_domain = self.backend_target.is_some();
        self.fixed_read_anchor = Some(anchor);
        Ok(self)
    }

    pub(crate) fn fixed_read_anchor_guard(&self) -> Option<&ObjectLockDiagGuard> {
        self.fixed_read_anchor.as_ref().map(DecommissionFixedReadAnchor::guard)
    }

    pub(crate) async fn into_commit_guard(
        self,
        target_pool_idx: usize,
        bucket: &str,
        object: &str,
    ) -> Result<RemoteTuplePublicationCommitGuard> {
        let Self {
            store,
            bucket: expected_bucket,
            object: expected_object,
            source_pool_idx,
            source,
            include_fixed_domain,
            fixed_read_anchor,
            backend_target,
        } = self;
        if bucket != expected_bucket || object != expected_object {
            return Err(Error::other_with_context(
                "data movement publication capability target mismatch",
                format!("expected {expected_bucket}/{expected_object}, got {bucket}/{object}"),
            ));
        }
        if fixed_read_anchor
            .as_ref()
            .is_some_and(DecommissionFixedReadAnchor::is_lock_lost)
        {
            return Err(Error::other("data movement publication fixed read anchor was lost before commit"));
        }
        // Never upgrade a held read lock in place. Releasing here keeps the
        // long transfer on a read anchor while the commit obtains a short
        // fixed-domain write lock in the global tier -> namespace order.
        drop(fixed_read_anchor);
        // Tier generation is acquired at the commit boundary, before any
        // namespace lock, preserving bucket -> tier -> namespace lock order.
        let backend_lease = if let Some((tier_name, backend_identity)) = backend_target {
            let manager = store.tier_config_mgr();
            Some(
                match backend_identity {
                    Some(identity) => {
                        TierConfigMgr::acquire_operation_lease_for_backend_identity(&manager, &tier_name, identity).await
                    }
                    None => TierConfigMgr::acquire_operation_lease(&manager, &tier_name).await,
                }
                .map_err(Error::other)?,
            )
        } else {
            None
        };

        let guards = store
            .acquire_data_movement_publication_write_locks(bucket, object, source_pool_idx, target_pool_idx, include_fixed_domain)
            .await?;
        if guards.iter().any(ObjectLockDiagGuard::is_lock_lost)
            || backend_lease.as_ref().is_some_and(|lease| !lease.is_current_generation())
        {
            return Err(Error::other("data movement publication fence was lost before source revalidation"));
        }

        let source_pool = store.pools.get(source_pool_idx).ok_or_else(|| {
            Error::other_with_context("invalid data movement source pool", format!("pool index {source_pool_idx}"))
        })?;
        let mut revalidated_tiered_source = None;
        let source_matches = match source {
            RemoteTuplePublicationSource::Object(expected) => {
                let lookup_opts = ObjectOptions {
                    versioned: expected.version_id.is_some(),
                    version_id: Some(crate::data_movement::data_movement_exact_version_id(expected.version_id)),
                    incl_free_versions: expected.transitioned_object.free_version,
                    include_part_checksums: true,
                    no_lock: true,
                    ..Default::default()
                };
                match source_pool.get_object_info(bucket, object, &lookup_opts).await {
                    Ok(current) => remote_tuple_publication_object_source_matches(&expected, &current),
                    Err(err) if is_err_object_not_found(&err) || is_err_version_not_found(&err) => false,
                    Err(err) => return Err(err),
                }
            }
            RemoteTuplePublicationSource::Tiered(expected) => {
                let logical_object = decode_dir_object(object);
                let current_versions = source_pool
                    .get_disks_by_key(object)
                    .load_file_info_versions_exact(bucket, &logical_object)
                    .await?;
                let is_free_version = expected.tier_free_version();
                let Some(current) = current_versions.as_ref().and_then(|versions| {
                    versions.versions.iter().find(|current| {
                        current.version_id == expected.version_id && current.tier_free_version() == is_free_version
                    })
                }) else {
                    return Err(to_object_err(StorageError::FileNotFound, vec![bucket, object]));
                };
                if tiered_data_movement_source_matches(&expected, current)? {
                    revalidated_tiered_source = Some(current.clone());
                    true
                } else {
                    false
                }
            }
        };
        if !source_matches {
            return Err(StorageError::DataMovementOverwriteErr(
                bucket.to_string(),
                object.to_string(),
                String::new(),
            ));
        }

        let commit_guard = RemoteTuplePublicationCommitGuard {
            guards,
            backend_lease,
            revalidated_tiered_source,
        };
        if commit_guard.is_lock_lost() {
            return Err(Error::other("data movement publication fence was lost after source revalidation"));
        }
        Ok(commit_guard)
    }
}

impl ECStore {
    async fn conditional_delete_snapshot(
        &self,
        bucket: &str,
        object: &str,
        opts: &ObjectOptions,
    ) -> Result<ConditionalDeleteSnapshot> {
        let mut lookup_opts = opts.clone();
        lookup_opts.no_lock = true;
        lookup_opts.metadata_cache_safe = false;
        lookup_opts.metadata_cache_fence_proof = None;
        lookup_opts.suppress_read_repair = true;
        lookup_opts.http_preconditions = None;
        lookup_opts.version_id = None;
        lookup_opts.conditional_delete_generations = None;
        let results = join_all(self.pools.iter().map(|pool| {
            let lookup_opts = &lookup_opts;
            async move {
                (
                    pool.pool_idx,
                    pool.get_disks_by_key(object)
                        .conditional_delete_current_snapshot(bucket, object, lookup_opts)
                        .await,
                )
            }
        }))
        .await;
        let suspended_pools = {
            let pool_meta = self.pool_meta.read().await;
            (0..self.pools.len())
                .map(|idx| pool_meta.is_suspended(idx))
                .collect::<Vec<_>>()
        };
        resolve_conditional_delete_snapshot(bucket, object, results, &suspended_pools, &lookup_opts)
    }

    /// Acquire the pre-copy half of a data-movement publication fence. Legacy
    /// remote objects without a destination identity pin the named tier; an
    /// ordinary local source takes the zero-tier-manager-work `None` lease
    /// branch but still receives source-at-commit validation.
    pub(crate) async fn acquire_remote_tuple_publication_fence(
        self: &Arc<Self>,
        bucket: &str,
        source_pool_idx: usize,
        source: &ObjectInfo,
        include_fixed_domain: bool,
    ) -> Result<RemoteTuplePublicationFence> {
        if self.pools.get(source_pool_idx).is_none() {
            return Err(Error::other_with_context(
                "data movement source pool is out of range",
                format!("pool index {source_pool_idx} for {bucket}/{}", source.name),
            ));
        }
        let backend_target = remote_tuple_publication_target(source).map_err(Error::other)?;
        Ok(RemoteTuplePublicationFence {
            store: Arc::clone(self),
            bucket: bucket.to_string(),
            object: encode_dir_object(&source.name),
            source_pool_idx,
            source: RemoteTuplePublicationSource::Object(source.clone()),
            include_fixed_domain,
            fixed_read_anchor: None,
            backend_target,
        })
    }

    async fn acquire_tiered_remote_tuple_publication_fence(
        self: &Arc<Self>,
        bucket: &str,
        object: &str,
        source_pool_idx: usize,
        source: &rustfs_filemeta::FileInfo,
    ) -> Result<RemoteTuplePublicationFence> {
        let object_info = ObjectInfo::from_file_info(source, bucket, object, true);
        let Some((tier_name, backend_identity)) = remote_tuple_publication_target(&object_info).map_err(Error::other)? else {
            return Err(Error::other("tiered data movement source has no publishable remote tuple"));
        };
        Ok(RemoteTuplePublicationFence {
            store: Arc::clone(self),
            bucket: bucket.to_string(),
            object: encode_dir_object(object),
            source_pool_idx,
            source: RemoteTuplePublicationSource::Tiered(source.clone()),
            include_fixed_domain: true,
            fixed_read_anchor: None,
            backend_target: Some((tier_name, backend_identity)),
        })
    }

    pub(crate) fn is_equivalent_decommission_capacity_target(source: &ObjectInfo, target: &ObjectInfo) -> bool {
        if source.delete_marker {
            source.bucket == target.bucket
                && source.name == decode_dir_object(&target.name)
                && is_equivalent_data_movement_delete_marker(source, target)
        } else {
            crate::data_movement::is_equivalent_data_movement_capacity_target(source, target)
        }
    }

    /// Captures Object Lock state once for a batch of PUTs to the same bucket.
    /// `handle_put_object` only reuses the token for the same store, bucket,
    /// bucket incarnation, and Object Lock configuration revision.
    pub async fn object_lock_config_snapshot(&self, bucket: &str) -> Result<Arc<ObjectLockConfigSnapshot>> {
        check_valid_bucket_name(bucket)?;
        let lifecycle_guard = self.acquire_bucket_lifecycle_read_lock(bucket).await?;
        let metadata_guard = crate::bucket::metadata_sys::acquire_bucket_metadata_transaction_read_lock_in_for_purpose(
            &self.ctx,
            bucket,
            "object_lock_admission_metadata_read",
        )
        .await?;
        let fence = BucketAuthorityFence::from_guards(bucket, &lifecycle_guard, &metadata_guard);
        let (state, bucket_incarnation_id, config_revision) = get_object_lock_config_and_incarnation_from_disk_with_guard_in(
            &self.ctx,
            bucket,
            Some(&lifecycle_guard),
            fence.as_ref(),
        )
        .await?;
        if lifecycle_guard.is_lock_lost() || metadata_guard.is_lock_lost() {
            return Err(Error::other("bucket lifecycle lock was lost while loading the Object Lock snapshot"));
        }
        Ok(Arc::new(ObjectLockConfigSnapshot::for_guarded_store_bucket(
            self.id,
            bucket,
            bucket_incarnation_id,
            config_revision,
            state,
            lifecycle_guard,
            metadata_guard,
        )))
    }

    pub(crate) async fn object_lock_config_snapshot_for_single_put(&self, bucket: &str) -> Result<Arc<ObjectLockConfigSnapshot>> {
        check_valid_bucket_name(bucket)?;
        let lifecycle_lock_started = rustfs_io_metrics::put_stage_timer();
        let lifecycle_guard = self.acquire_bucket_lifecycle_read_lock(bucket).await;
        rustfs_io_metrics::record_put_object_stage_duration_from(
            rustfs_io_metrics::PUT_STAGE_PUT_OBJECT_COMMIT_READY_SNAPSHOT_LIFECYCLE_LOCK,
            lifecycle_lock_started,
        );
        let lifecycle_guard = lifecycle_guard?;

        let metadata_lock_started = rustfs_io_metrics::put_stage_timer();
        let metadata_guard = crate::bucket::metadata_sys::acquire_bucket_metadata_transaction_read_lock_in_for_purpose(
            &self.ctx,
            bucket,
            "object_lock_snapshot_metadata_read",
        )
        .await;
        rustfs_io_metrics::record_put_object_stage_duration_from(
            rustfs_io_metrics::PUT_STAGE_PUT_OBJECT_COMMIT_READY_SNAPSHOT_METADATA_LOCK,
            metadata_lock_started,
        );
        let metadata_guard = metadata_guard?;

        let authority_read_started = rustfs_io_metrics::put_stage_timer();
        let fence = BucketAuthorityFence::from_guards(bucket, &lifecycle_guard, &metadata_guard);
        let authority =
            get_object_lock_and_quota_config_from_disk_with_guard_in(&self.ctx, bucket, Some(&lifecycle_guard), fence.as_ref())
                .await;
        rustfs_io_metrics::record_put_object_stage_duration_from(
            rustfs_io_metrics::PUT_STAGE_PUT_OBJECT_COMMIT_READY_SNAPSHOT_AUTHORITY_READ,
            authority_read_started,
        );
        let (state, bucket_incarnation_id, config_revision, quota_res) = authority?;
        if lifecycle_guard.is_lock_lost() || metadata_guard.is_lock_lost() {
            return Err(Error::other("bucket lifecycle lock was lost while loading the Object Lock snapshot"));
        }
        let snapshot = ObjectLockConfigSnapshot::for_guarded_store_bucket(
            self.id,
            bucket,
            bucket_incarnation_id,
            config_revision,
            state,
            lifecycle_guard,
            metadata_guard,
        );
        if !self.ctx.lock_manager().is_disabled() {
            snapshot.set_fresh_put_quota(quota_res);
        }
        Ok(Arc::new(snapshot))
    }

    pub(crate) async fn object_lock_config_snapshot_under_lifecycle_fence(
        &self,
        bucket: &str,
        lifecycle_fence: &NamespaceLockFence,
    ) -> Result<Arc<ObjectLockConfigSnapshot>> {
        if lifecycle_fence.is_lock_lost() {
            return Err(Error::other("bucket lifecycle lock was lost before loading the Object Lock snapshot"));
        }
        let metadata_guard = crate::bucket::metadata_sys::acquire_bucket_metadata_transaction_read_lock_in_for_purpose(
            &self.ctx,
            bucket,
            "object_lock_completion_metadata_read",
        )
        .await?;
        let (state, bucket_incarnation_id, config_revision) =
            get_object_lock_config_and_incarnation_from_disk_with_guard_in(&self.ctx, bucket, Some(&metadata_guard), None)
                .await?;
        if lifecycle_fence.is_lock_lost() || metadata_guard.is_lock_lost() {
            return Err(Error::other("bucket lock was lost while loading the Object Lock snapshot"));
        }
        Ok(Arc::new(ObjectLockConfigSnapshot::for_store_bucket_under_lifecycle_fence(
            self.id,
            bucket,
            bucket_incarnation_id,
            config_revision,
            state,
            lifecycle_fence.clone(),
            Arc::new(metadata_guard),
        )))
    }

    /// Selects authoritative metadata across all pools under the caller's locks.
    async fn prepare_select_object_metadata(
        &self,
        bucket: &str,
        object: &str,
        opts: &ObjectOptions,
    ) -> Result<(crate::set_disk::PreparedGetObjectMetadata, Arc<Sets>)> {
        // Acquiring the namespace locks marks ordinary GETs cache-safe. A
        // SELECT generation check must instead consult the disks: another node
        // (or another SetDisks owner) can commit without invalidating this cache.
        let mut opts = opts.clone();
        opts.metadata_cache_safe = false;
        opts.metadata_cache_fence_proof = None;
        Ok(if self.single_pool() {
            let pool = Arc::clone(&self.pools[0]);
            let metadata = pool.prepare_get_object_reader_metadata(bucket, object, &opts).await?;
            (metadata, pool)
        } else {
            // Keep the large multi-pool selection future off the caller stack.
            // Debug builds otherwise exceed the common 2 MiB worker stack.
            async {
                let (metadata, pool_idx) = self.prepare_latest_object_metadata_with_idx(bucket, object, &opts).await?;
                let pool = self.pools.get(pool_idx).cloned().ok_or_else(|| {
                    StorageError::other(format!("resolved SelectObjectContent pool index {pool_idx} is out of bounds"))
                })?;
                Ok::<_, StorageError>((metadata, pool))
            }
            .boxed()
            .await?
        })
    }

    /// Captures the initial generation for a SelectObjectContent query under short namespace locks.
    ///
    /// Each range, including the first, reacquires these locks, revalidates the
    /// initial read semantics, and constructs a generation-bound reader before
    /// releasing them. Concurrent mutation may cause a consistency or storage
    /// error; callers must propagate it instead of reporting successful query completion.
    /// Cancelling preparation or a range open drops its guards. Returned snapshots
    /// and readers never retain namespace locks while waiting for client input.
    pub async fn prepare_select_object_snapshot(
        self: &Arc<Self>,
        bucket: &str,
        object: &str,
        headers: &HeaderMap,
        opts: &ObjectOptions,
    ) -> std::result::Result<SelectObjectSnapshot, PrepareSelectObjectSnapshotError> {
        check_get_obj_args(bucket, object)?;

        let object = encode_dir_object(object);
        let mut opts = opts.clone();
        opts.no_lock = false;
        opts.metadata_cache_safe = false;
        opts.metadata_cache_fence_proof = None;
        let read_lock_guards = self
            .acquire_all_object_read_locks("select_object", bucket, &object, &mut opts)
            .await?;
        if self.ctx.lock_manager().is_disabled() {
            return Err(SnapshotConsistencyError::LockingDisabled.into());
        }
        if read_lock_guards.iter().any(ObjectLockDiagGuard::is_lock_lost) {
            return Err(SnapshotConsistencyError::LockLost.into());
        }

        let (mut metadata, _pool) = self.prepare_select_object_metadata(bucket, &object, &opts).await?;
        if read_lock_guards.iter().any(ObjectLockDiagGuard::is_lock_lost) {
            return Err(SnapshotConsistencyError::LockLost.into());
        }
        if let Some(error) = latest_object_access_delete_marker_error(bucket, &object, metadata.object_info(), &opts) {
            return Err(error.into());
        }

        let logical_size_i64 = metadata.object_info().get_actual_size().map_err(StorageError::from)?;
        let logical_size = u64::try_from(logical_size_i64)
            .map_err(|_| PrepareSelectObjectSnapshotError::InvalidLogicalSize { size: logical_size_i64 })?;
        let read_semantics_identity = metadata.read_semantics_identity();
        let object_info = metadata.take_object_info();
        if read_lock_guards.iter().any(ObjectLockDiagGuard::is_lock_lost) {
            return Err(SnapshotConsistencyError::LockLost.into());
        }

        // Snapshot identity survives, but preparation metadata and all namespace
        // fences are released before a caller can wait on client backpressure.
        drop(metadata);
        drop(read_lock_guards);
        Ok(SelectObjectSnapshot {
            store: Arc::clone(self),
            bucket: bucket.to_owned(),
            object,
            headers: rustfs_utils::http::project_ssec_transport_headers(headers),
            opts,
            object_info,
            logical_size,
            read_semantics_identity,
            failure: ParkingMutex::new(None),
            lease: Arc::new(SelectObjectSnapshotLease::new(Vec::new())),
        })
    }

    pub const EXPRESS_REVOCATION_META_KEY: &str = "s3express/revocation.json";

    /// Keep the fixed-domain GET lock even on NotFound. The first conditional
    /// PUT must acquire the corresponding write lock before publication.
    /// A disabled lock manager requires the caller's serial lookup instead.
    pub async fn read_express_revocation_locked(&self) -> Result<Option<ExpressRevocationRead>> {
        if self.ctx.lock_manager().is_disabled() {
            return Ok(None);
        }
        let mut opts = ObjectOptions::default();
        let key = Self::EXPRESS_REVOCATION_META_KEY;
        let guard = self
            .acquire_object_read_lock_if_needed("get_object", RUSTFS_META_BUCKET, key, &mut opts)
            .await?
            .ok_or(StorageError::SlowDown)?;
        // The lock helper sets no_lock for this same key. Use the regular
        // quorum GET without attempting a recursive read behind a queued PUT.
        // An authoritative watermark must never use a caller's body cache.
        let lookup = self.get_object_reader(RUSTFS_META_BUCKET, key, None, HeaderMap::new(), &opts);
        let reader = match crate::object_api::without_get_object_body_cache_hook(lookup).await {
            Ok(reader) => Some(reader),
            Err(err) if is_err_object_not_found(&err) => None,
            Err(err) => return Err(err),
        };
        Ok(Some(ExpressRevocationRead { lock: guard, reader }))
    }

    pub async fn prepare_get_object_reader(
        &self,
        bucket: &str,
        object: &str,
        range: Option<HTTPRangeSpec>,
        headers: HeaderMap,
        opts: &ObjectOptions,
    ) -> Result<PreparedGetObjectReader> {
        check_get_obj_args(bucket, object)?;

        let object = encode_dir_object(object);
        let mut opts = opts.clone();
        let read_lock_guard = self
            .acquire_object_read_lock_if_needed("prepare_get_object", bucket, &object, &mut opts)
            .await?;

        let single_pool = self.single_pool();
        let (metadata, pool) = if single_pool {
            let pool = Arc::clone(&self.pools[0]);
            let metadata = pool
                .prepare_get_object_reader_metadata_for_range(bucket, &object, &range, &opts)
                .await?;
            (metadata, pool)
        } else {
            // Keep the large multi-pool selection future off the caller stack.
            // Debug builds otherwise exceed the common 2 MiB worker stack.
            async {
                let (metadata, pool_idx) = self.prepare_latest_object_metadata_with_idx(bucket, &object, &opts).await?;
                let pool = self
                    .pools
                    .get(pool_idx)
                    .cloned()
                    .ok_or_else(|| Error::other(format!("resolved GET pool index {pool_idx} is out of bounds")))?;
                Ok::<_, Error>((metadata, pool))
            }
            .boxed()
            .await?
        };
        let deletion = if single_pool {
            metadata.object_info().replication_purge_read_error(opts.version_id.is_some())
        } else {
            latest_object_access_delete_marker_error(bucket, &object, metadata.object_info(), &opts)
        };
        if let Some(error) = deletion {
            if read_lock_guard.as_ref().is_some_and(ObjectLockDiagGuard::is_lock_lost) {
                return Err(StorageError::SlowDown);
            }
            return Err(error);
        }

        Ok(PreparedGetObjectReader {
            pool,
            bucket: bucket.to_owned(),
            object,
            range,
            headers,
            opts,
            metadata,
            read_lock_guard,
        })
    }

    fn map_namespace_lock_error(bucket: &str, object: &str, mode: &'static str, err: rustfs_lock::LockError) -> StorageError {
        match err {
            rustfs_lock::LockError::QuorumNotReached { required, achieved } => StorageError::NamespaceLockQuorumUnavailable {
                mode,
                bucket: bucket.to_string(),
                object: object.to_string(),
                required,
                achieved,
            },
            other => StorageError::Lock(other),
        }
    }

    pub(super) async fn acquire_object_write_lock(
        &self,
        op: &'static str,
        bucket: &str,
        object: &str,
    ) -> Result<ObjectLockDiagGuard> {
        let diag_enabled = is_object_lock_diag_enabled();
        let mut ns_lock = self.handle_new_ns_lock(bucket, object).await?;
        // Multi-pool publishers take the fixed domain before extending to
        // physical sets. Use the same first voter as a DeleteObjects window.
        if matches!(op, "put_object_commit" | "data_movement_publication") && !self.single_pool() {
            ns_lock.order_object_writes();
        }
        let acquire_start = Instant::now();
        #[cfg(any(test, feature = "test-util"))]
        if matches!(op, "delete_object" | "delete_objects") {
            notify_delete_namespace_pending(bucket);
        }
        let timeout = get_lock_acquire_timeout();
        let mut attempt = ObjectLockAttempt::start(op, bucket, object, None, &ns_lock, "write", timeout);
        let (result, local_queue_guard) = if !self.single_pool() {
            (ns_lock.get_write_lock_extending(timeout, &[]).await, None)
        } else if op == "delete_object"
            && let Some(fixed_set) = self.pools.first().and_then(|pool| pool.disk_set.first())
        {
            match fixed_set.acquire_write_lock_with_local_queue(op, &ns_lock, timeout).await {
                Ok((guard, local_guard, _contended, _wait)) => (Ok(guard), local_guard),
                Err(err) => (Err(err), None),
            }
        } else {
            (ns_lock.get_write_lock(timeout).await, None)
        };
        attempt.observe(&result);
        let guard = result.map_err(|err| Self::map_namespace_lock_error(bucket, object, "write", err))?;
        let owner = diag_enabled.then(|| ns_lock.owner().to_string());
        log_object_lock_acquire_if_slow(
            op,
            bucket,
            object,
            owner.as_deref(),
            ObjectLockDiagMode::Write,
            acquire_start.elapsed(),
            diag_enabled,
        );

        Ok(ObjectLockDiagGuard::new(
            guard,
            diag_enabled,
            op,
            diag_enabled.then(|| bucket.to_string()),
            diag_enabled.then(|| object.to_string()),
            owner,
            ObjectLockDiagMode::Write,
        )
        .with_local_queue_guard(local_queue_guard)
        .with_attempt(attempt)
        .with_write_key(bucket, object))
    }

    async fn acquire_object_write_lock_if_needed(
        &self,
        op: &'static str,
        bucket: &str,
        object: &str,
        opts: &mut ObjectOptions,
    ) -> Result<Option<ObjectLockDiagGuard>> {
        if opts.no_lock {
            return Ok(None);
        }

        let guard = self.acquire_object_write_lock(op, bucket, object).await?;
        guard.add_namespace_lock_fence(opts);
        opts.no_lock = true;
        opts.write_completion = crate::object_api::WriteCompletion::TailDrained;

        Ok(Some(guard))
    }

    /// Serializes the RestoreObject accept path — the read of the current
    /// `x-amz-restore` status, the ongoing/already-restored decision, and the
    /// metadata write that flips `ongoing-request="true"` — against concurrent
    /// accepts of the same object, making that read-check-write an atomic
    /// compare-and-set (backlog#1304). While the guard is held the caller must
    /// pass `no_lock: true` on its reads/writes of this object, check
    /// [`RestoreAcceptGuard::is_lock_lost`] before the status write, and drop
    /// the guard before starting the tier copy-back so concurrent
    /// HEAD/`get_object_info` stay non-blocking during the restore.
    pub async fn acquire_restore_accept_guard(&self, bucket: &str, object: &str) -> Result<RestoreAcceptGuard> {
        let object = encode_dir_object(object);
        let guard = self
            .acquire_object_write_lock("restore_object_accept", bucket, &object)
            .await?;
        Ok(RestoreAcceptGuard(guard))
    }

    pub async fn check_restore_copyback_compatibility(&self) -> Result<()> {
        crate::services::notification_sys::require_restore_copyback_fleet_capability().await
    }

    /// Acquire the liveness lock for a newly generated restore UUID using the
    /// normal namespace-lock timeout. New generations cannot legitimately
    /// contend, but a distributed quorum can take longer than the short orphan
    /// probe window under load.
    pub async fn acquire_restore_worker_guard(&self, operation_id: Uuid) -> Result<RestoreWorkerGuard> {
        let object = format!("{RESTORE_WORKER_LOCK_PREFIX}/{operation_id}");
        let lock = self.handle_new_ns_lock(RUSTFS_META_BUCKET, &object).await?;
        lock.get_write_lock_quiet(get_lock_acquire_timeout())
            .await
            .map(RestoreWorkerGuard)
            .map_err(|err| Self::map_namespace_lock_error(RUSTFS_META_BUCKET, &object, "restore_worker", err))
    }

    /// Probe the liveness lock for an already-persisted restore UUID.
    /// Contention is returned as `None`; infrastructure/quorum failures remain
    /// typed errors so callers fail closed instead of reaping an active worker.
    pub async fn try_acquire_restore_worker_guard(&self, operation_id: Uuid) -> Result<Option<RestoreWorkerGuard>> {
        let object = format!("{RESTORE_WORKER_LOCK_PREFIX}/{operation_id}");
        let lock = self.handle_new_ns_lock(RUSTFS_META_BUCKET, &object).await?;
        match lock.get_write_lock_quiet(RESTORE_WORKER_LOCK_PROBE_TIMEOUT).await {
            Ok(guard) => Ok(Some(RestoreWorkerGuard(guard))),
            Err(rustfs_lock::LockError::Timeout { .. } | rustfs_lock::LockError::AlreadyLocked { .. }) => Ok(None),
            Err(err) => Err(Self::map_namespace_lock_error(RUSTFS_META_BUCKET, &object, "restore_worker", err)),
        }
    }

    /// Acquire the per-object write locks a bulk delete needs before any
    /// mutation. Each peer receives one batch of unresolved keys per round;
    /// retries share the original deadline and require confirmed cleanup of
    /// partial grants. Outcomes remain independent per key so other keys can
    /// proceed when a contended key exhausts its budget.
    async fn acquire_delete_objects_write_locks(
        &self,
        bucket: &str,
        objects: &[ObjectToDelete],
        opts: &mut ObjectOptions,
    ) -> Result<(Vec<ObjectLockDiagGuard>, HashMap<String, StorageError>)> {
        if opts.no_lock || objects.is_empty() {
            return Ok((Vec::new(), HashMap::new()));
        }

        let identities = sorted_unique_delete_object_names(objects);
        let object_names: Vec<&str> = identities.iter().map(AsRef::as_ref).collect();
        let acquire_started = Instant::now();
        let acquired = self.pools[0].disk_set[0]
            .acquire_object_write_locks_batch(bucket, &object_names, get_lock_acquire_timeout())
            .await;

        let diag_enabled = is_object_lock_diag_enabled();
        let mut guards = Vec::with_capacity(object_names.len());
        let mut failures = HashMap::new();
        for (object, result) in object_names.iter().zip(acquired) {
            match result {
                Ok(guard) => {
                    #[cfg(any(test, feature = "test-util"))]
                    notify_delete_namespace_pending(bucket);
                    guards.push(
                        ObjectLockDiagGuard::new(
                            guard,
                            diag_enabled,
                            "delete_objects",
                            diag_enabled.then(|| bucket.to_string()),
                            diag_enabled.then(|| (*object).to_string()),
                            diag_enabled.then(|| self.pools[0].disk_set[0].locker_owner.clone()),
                            ObjectLockDiagMode::Write,
                        )
                        .with_write_key(bucket, object),
                    );
                }
                Err(error) => {
                    failures.insert((*object).to_owned(), error);
                }
            }
        }
        if failures.is_empty() {
            debug!(
                event = EVENT_BULK_DELETE_LOCK_ACQUIRE,
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_STORE_DELETE,
                result = "success",
                stage = "raw_acquire",
                requested_objects = objects.len(),
                unique_keys = object_names.len(),
                successful_keys = guards.len(),
                failed_keys = failures.len(),
                elapsed_ms = acquire_started.elapsed().as_millis(),
                "Bulk delete namespace lock acquisition completed"
            );
        } else {
            warn!(
                event = EVENT_BULK_DELETE_LOCK_ACQUIRE,
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_STORE_DELETE,
                result = "partial_failure",
                stage = "raw_acquire",
                requested_objects = objects.len(),
                unique_keys = object_names.len(),
                successful_keys = guards.len(),
                failed_keys = failures.len(),
                elapsed_ms = acquire_started.elapsed().as_millis(),
                "Bulk delete namespace lock acquisition failed for some keys"
            );
        }
        opts.no_lock = true;
        for signal in guards.iter().filter_map(ObjectLockDiagGuard::lock_lost_signal) {
            opts.add_namespace_lock_lost_signal(signal);
        }
        opts.ensure_namespace_lock_fence();
        Ok((guards, failures))
    }

    pub(super) async fn acquire_object_read_lock_if_needed(
        &self,
        op: &'static str,
        bucket: &str,
        object: &str,
        opts: &mut ObjectOptions,
    ) -> Result<Option<ObjectLockDiagGuard>> {
        if opts.no_lock {
            return Ok(None);
        }

        let diag_enabled = is_object_lock_diag_enabled();
        let ns_lock = self.handle_new_ns_lock(bucket, object).await?;
        let acquire_start = Instant::now();
        let timeout = get_lock_acquire_timeout();
        let mut attempt = ObjectLockAttempt::start(op, bucket, object, opts.version_id.as_deref(), &ns_lock, "read", timeout);
        let distributed_cache_proof =
            crate::set_disk::is_get_object_metadata_cache_distributed_proof_enabled() && self.ctx.is_dist_erasure().await;
        let result = if distributed_cache_proof {
            ns_lock.get_read_lock_with_cache_fence(timeout).await
        } else {
            ns_lock.get_read_lock(timeout).await
        };
        attempt.observe(&result);
        let guard = result.map_err(|err| Self::map_namespace_lock_error(bucket, object, "read", err))?;
        let owner = diag_enabled.then(|| ns_lock.owner().to_string());
        log_object_lock_acquire_if_slow(
            op,
            bucket,
            object,
            owner.as_deref(),
            ObjectLockDiagMode::Read,
            acquire_start.elapsed(),
            diag_enabled,
        );
        opts.no_lock = true;
        opts.metadata_cache_safe = true;
        if distributed_cache_proof {
            opts.add_metadata_cache_read_guard(&guard);
        }

        Ok(Some(
            ObjectLockDiagGuard::new(
                guard,
                diag_enabled,
                op,
                diag_enabled.then(|| bucket.to_string()),
                diag_enabled.then(|| object.to_string()),
                owner,
                ObjectLockDiagMode::Read,
            )
            .with_attempt(attempt),
        ))
    }

    #[cfg(feature = "test-util")]
    pub async fn save_scanner_pause_backlog_replica(
        self: &Arc<Self>,
        pool_index: usize,
        set_index: usize,
        data: Vec<u8>,
        preconditions: crate::storage_api_contracts::object::HTTPPreconditions,
    ) -> Result<ObjectInfo> {
        let writable_pool_indices = self
            .scanner_pause_backlog_writable_set_disks()
            .await
            .into_iter()
            .map(|set| set.pool_index)
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect();
        self.save_scanner_pause_backlog_replica_for_membership(pool_index, set_index, data, preconditions, writable_pool_indices)
            .await
    }

    /// Publish a native scanner replica without allowing stale pool selection
    /// to race retirement. Failed/canceled membership repair remains permitted.
    /// A canceled waiter cannot release publication fences from an in-flight write.
    pub async fn save_scanner_pause_backlog_replica_for_membership(
        self: &Arc<Self>,
        pool_index: usize,
        set_index: usize,
        data: Vec<u8>,
        preconditions: crate::storage_api_contracts::object::HTTPPreconditions,
        writable_pool_indices: Arc<[usize]>,
    ) -> Result<ObjectInfo> {
        if !writable_pool_indices.contains(&pool_index) {
            return Err(Error::InvalidArgument(
                "scanner-backlog".into(),
                "membership".into(),
                "replica is outside the publication cohort".into(),
            ));
        }
        let set = self
            .pools
            .get(pool_index)
            .and_then(|pool| pool.disk_set.get(set_index))
            .ok_or_else(|| Error::InvalidArgument("scanner-backlog".into(), "replica".into(), "unknown pool or set".into()))?;
        let set = Arc::clone(set);
        let store = Arc::clone(self);
        let write = async move {
            let object = "buckets/.scanner-pause-backlog.json";
            let mut opts = ObjectOptions {
                write_completion: crate::object_api::WriteCompletion::TailDrained,
                ..Default::default()
            };
            // Match migration: fixed object namespace -> durable pool metadata ->
            // actual replica namespace. The replica need not be the hash-routed set.
            let object_guard = if store.single_pool() {
                None
            } else {
                Some(
                    store
                        .acquire_object_write_lock("scanner_backlog_replica", RUSTFS_META_BUCKET, object)
                        .await?,
                )
            };
            // Fence every member of the captured publication cohort. After
            // retirement, a stale fan-out must not stabilize its old record on
            // still-writable targets and invalidate their native rollback point.
            let capacity_guard = if let Some(guard) = object_guard.as_ref() {
                guard.add_namespace_lock_fence(&mut opts);
                opts.no_lock = match store.pools.first().and_then(|pool| pool.disk_set.first()) {
                    Some(fixed) => fixed.shares_namespace_lock_domain(&set).await,
                    None => false,
                };
                let capacity_guard = store
                    .acquire_external_decommission_capacity_fence(
                        &writable_pool_indices,
                        DecommissionCapacityAdmission::ScannerBacklog,
                    )
                    .await?;
                opts.add_namespace_lock_guard(&capacity_guard);
                Some(capacity_guard)
            } else {
                None
            };
            let result = crate::data_movement::scanner_backlog::persist_native_scanner_pause_backlog_replica(
                set,
                data,
                preconditions,
                opts,
                "publish",
            )
            .await;
            drop(capacity_guard);
            drop(object_guard);
            result
        };
        // The set layer may detach its rename owner, even for full-tail writes.
        // Keep these outer guards alive until that owner finishes if scanner exits.
        tokio::spawn(write).await.map_err(Error::from)?
    }

    pub(super) async fn run_external_decommission_capacity_object_mutation<T, F, Fut>(
        &self,
        target_pool_idx: usize,
        bucket: &str,
        lock_object: &str,
        target_object: &str,
        opts: ObjectOptions,
        operation: F,
    ) -> Result<T>
    where
        F: FnOnce(ObjectOptions) -> Fut,
        Fut: std::future::Future<Output = Result<T>>,
    {
        self.run_external_decommission_capacity_object_operation(
            target_pool_idx,
            bucket,
            (lock_object, target_object),
            opts,
            ExternalDecommissionCapacityMode::Mutation,
            operation,
        )
        .await
    }

    pub(super) async fn run_external_decommission_capacity_object_delete<T, F, Fut>(
        &self,
        target_pool_idx: usize,
        bucket: &str,
        lock_object: &str,
        target_object: &str,
        opts: ObjectOptions,
        operation: F,
    ) -> Result<T>
    where
        F: FnOnce(ObjectOptions) -> Fut,
        Fut: std::future::Future<Output = Result<T>>,
    {
        self.run_external_decommission_capacity_object_delete_with_release_fence(
            target_pool_idx,
            bucket,
            (lock_object, target_object),
            opts,
            None,
            operation,
        )
        .await
    }

    pub(super) async fn run_external_decommission_capacity_object_delete_with_release_fence<T, F, Fut>(
        &self,
        target_pool_idx: usize,
        bucket: &str,
        objects: (&str, &str),
        opts: ObjectOptions,
        borrowed_fence: Option<&crate::core::pools::PoolMetaReleaseFence>,
        operation: F,
    ) -> Result<T>
    where
        F: FnOnce(ObjectOptions) -> Fut,
        Fut: std::future::Future<Output = Result<T>>,
    {
        let mode = if delete_only_releases_capacity(&opts) {
            ExternalDecommissionCapacityMode::Release { borrowed_fence }
        } else {
            ExternalDecommissionCapacityMode::Mutation
        };
        self.run_external_decommission_capacity_object_operation(target_pool_idx, bucket, objects, opts, mode, operation)
            .await
    }

    async fn run_external_decommission_capacity_object_operation<T, F, Fut>(
        &self,
        target_pool_idx: usize,
        bucket: &str,
        objects: (&str, &str),
        mut opts: ObjectOptions,
        mode: ExternalDecommissionCapacityMode<'_>,
        operation: F,
    ) -> Result<T>
    where
        F: FnOnce(ObjectOptions) -> Fut,
        Fut: std::future::Future<Output = Result<T>>,
    {
        let (lock_object, target_object) = objects;
        if self.single_pool() {
            return operation(opts).await;
        }
        let reuse_release_fence = matches!(
            mode,
            ExternalDecommissionCapacityMode::Release {
                borrowed_fence: Some(fence)
            } if opts.no_lock && !fence.is_lock_lost()
        );
        let guard = if opts.no_lock {
            None
        } else {
            let target = self.pools[target_pool_idx].get_disks_by_key(target_object);
            let guard = self.acquire_external_commit_namespace(bucket, lock_object, &target).await?;
            guard.add_namespace_lock_fence(&mut opts);
            opts.no_lock = true;
            Some(guard)
        };
        let capacity_guard = match mode {
            ExternalDecommissionCapacityMode::Release { .. } if reuse_release_fence => None,
            ExternalDecommissionCapacityMode::Release { .. } => Some(self.acquire_decommission_capacity_release_fence().await?),
            ExternalDecommissionCapacityMode::Mutation => Some(
                self.acquire_external_decommission_capacity_fence(&[target_pool_idx], DecommissionCapacityAdmission::Mutation)
                    .await?,
            ),
        };
        let result = operation(opts).await;
        drop(capacity_guard);
        drop(guard);
        result
    }

    /// Stage all caller-owned data before entering the fixed namespace and its
    /// target set. Capacity admission follows these guards through publication.
    pub(crate) async fn acquire_external_commit_namespace(
        &self,
        bucket: &str,
        object: &str,
        target: &crate::set_disk::SetDisks,
    ) -> Result<ObjectLockDiagGuard> {
        #[cfg(test)]
        crate::core::pools::notify_decommission_external_object_capacity_released(self.id);
        let mut fixed = self
            .acquire_object_write_lock("external_capacity_order", bucket, object)
            .await?;
        if !self.pools[0].disk_set[0].shares_namespace_lock_domain(target).await {
            let lock = target.new_ns_lock(bucket, object).await?;
            let ObjectLockOwner::Write(owner) = &fixed.guard else { unreachable!("fixed write lock") };
            let guard = lock
                .get_write_lock_extending(get_lock_acquire_timeout(), std::slice::from_ref(owner))
                .await
                .map_err(|err| Self::map_namespace_lock_error(bucket, object, "write", err))?;
            fixed.target = Some(Arc::new(guard));
        }
        Ok(fixed)
    }

    /// Acquire the fixed namespace read lock before the target set read lock
    /// when a multi-pool read-only probe must check decommission capacity afterward.
    pub(crate) async fn acquire_external_read_namespace(
        &self,
        bucket: &str,
        object: &str,
        target: &crate::set_disk::SetDisks,
    ) -> Result<(ObjectLockDiagGuard, Option<rustfs_lock::NamespaceLockGuard>)> {
        let mut opts = ObjectOptions::default();
        let fixed = self
            .acquire_object_read_lock_if_needed("mrf_absence_probe", bucket, object, &mut opts)
            .await?
            .ok_or_else(|| Error::other("MRF absence probe failed to acquire its fixed namespace lock"))?;
        let target_guard = if self.pools[0].disk_set[0].shares_namespace_lock_domain(target).await {
            None
        } else {
            let lock = target.new_ns_lock(bucket, object).await?;
            let guard = lock
                .get_read_lock(get_lock_acquire_timeout())
                .await
                .map_err(|err| Self::map_namespace_lock_error(bucket, object, "read", err))?;
            Some(guard)
        };
        Ok((fixed, target_guard))
    }

    pub(crate) async fn acquire_decommission_object_mutation_fence(
        &self,
        bucket: &str,
        object: &str,
    ) -> Result<DecommissionFixedReadAnchor> {
        if self.ctx.lock_manager().is_disabled() {
            return Err(Error::other("decommission object migration requires namespace locking"));
        }

        #[cfg(test)]
        let test_namespace_lock_fence =
            decommission_mutation_fence_for_test(bucket, object, DecommissionMutationFenceTestPhase::Migration);
        let object = encode_dir_object(object);
        let mut opts = ObjectOptions::default();
        let guard = self
            .acquire_object_read_lock_if_needed("decommission_object", bucket, &object, &mut opts)
            .await?
            .ok_or_else(|| Error::other("decommission object migration failed to acquire its namespace fence"))?;
        #[cfg(test)]
        let guard = {
            let mut guard = guard;
            guard.test_namespace_lock_fence = test_namespace_lock_fence;
            guard
        };
        Ok(DecommissionFixedReadAnchor { guard })
    }

    pub(super) async fn apply_decommission_target_mutation_fence(
        &self,
        target_pool_idx: usize,
        object: &str,
        opts: &mut ObjectOptions,
        mutation_fence: Option<&ObjectLockDiagGuard>,
    ) {
        let Some(mutation_fence) = mutation_fence else {
            return;
        };

        mutation_fence.add_namespace_lock_fence(opts);
        let fixed_set = self.pools.first().and_then(|pool| pool.disk_set.first());
        let target_set = self.pools.get(target_pool_idx).map(|pool| pool.get_disks_by_key(object));
        opts.no_lock = match (fixed_set, target_set) {
            (Some(fixed), Some(target)) => fixed.shares_namespace_lock_domain(&target).await,
            _ => false,
        };
    }

    pub(crate) async fn acquire_decommission_source_cleanup_fence(
        &self,
        bucket: &str,
        object: &str,
        source_set: &SetDisks,
    ) -> Result<SourceCleanupMutationFence> {
        if self.ctx.lock_manager().is_disabled() {
            return Err(Error::other("decommission source cleanup requires namespace locking"));
        }

        #[cfg(test)]
        crate::data_movement::notify_source_cleanup_mutation_fence_pending(bucket, object);
        #[cfg(test)]
        let test_namespace_lock_fence =
            decommission_mutation_fence_for_test(bucket, object, DecommissionMutationFenceTestPhase::SourceCleanup);
        let object = encode_dir_object(object);
        let fixed_set = Arc::clone(&self.pools[0].disk_set[0]);
        let source_lock_covered = fixed_set.shares_namespace_lock_domain(source_set).await;
        // Lock order: fixed store mutation domain first; source cleanup takes its
        // hashed source-domain lock second only when this guard does not cover it.
        let guard = self
            .acquire_object_write_lock("decommission_source_cleanup", bucket, &object)
            .await?;
        #[cfg(test)]
        let guard = {
            let mut guard = guard;
            guard.test_namespace_lock_fence = test_namespace_lock_fence;
            guard
        };

        Ok(SourceCleanupMutationFence {
            guard,
            source_lock_covered,
        })
    }

    pub(crate) async fn acquire_all_object_read_locks(
        &self,
        op: &'static str,
        bucket: &str,
        object: &str,
        opts: &mut ObjectOptions,
    ) -> Result<Vec<ObjectLockDiagGuard>> {
        let diag_enabled = is_object_lock_diag_enabled();
        let mut guards = Vec::with_capacity(self.pools.len() + 1);

        // Lock order is the store fixed domain first, then pool index ascending
        // for each object's hashed set. DELETE and same-key CopyObject use the
        // fixed domain, while PUT commits and data movement use the hashed set.
        let distributed = self.ctx.is_dist_erasure().await;
        if let Some(guard) = self.acquire_object_read_lock_if_needed(op, bucket, object, opts).await? {
            guards.push(guard);
        }
        let fixed_set = Arc::clone(&self.pools[0].disk_set[0]);
        let mut locked_sets = vec![fixed_set];

        for pool in &self.pools {
            let hashed_set = pool.get_disks_by_key(object);
            let mut lock_domain_already_held = !distributed;
            if !lock_domain_already_held {
                for locked_set in &locked_sets {
                    if locked_set.shares_namespace_lock_domain(&hashed_set).await {
                        lock_domain_already_held = true;
                        break;
                    }
                }
            }
            if lock_domain_already_held {
                continue;
            }
            let ns_lock = hashed_set.new_ns_lock(bucket, object).await?;
            let acquire_start = Instant::now();
            let guard = ns_lock
                .get_read_lock(get_lock_acquire_timeout())
                .await
                .map_err(|err| Self::map_namespace_lock_error(bucket, object, "read", err))?;
            let owner = diag_enabled.then(|| ns_lock.owner().to_string());
            log_object_lock_acquire_if_slow(
                op,
                bucket,
                object,
                owner.as_deref(),
                ObjectLockDiagMode::Read,
                acquire_start.elapsed(),
                diag_enabled,
            );
            guards.push(ObjectLockDiagGuard::new(
                guard,
                diag_enabled,
                op,
                diag_enabled.then(|| bucket.to_string()),
                diag_enabled.then(|| object.to_string()),
                owner,
                ObjectLockDiagMode::Read,
            ));
            locked_sets.push(hashed_set);
        }
        Ok(guards)
    }

    /// Acquire the fixed store domain followed by every physical set domain in
    /// stable `(pool_idx, set_idx)` order. This stronger form is reserved for
    /// remote-tuple destruction proofs: old topology generations and failed
    /// movements may leave a valid source outside the current hash-selected
    /// set, so a hashed-only lock/read is not authoritative.
    pub(crate) async fn acquire_all_physical_object_read_locks(
        &self,
        op: &'static str,
        bucket: &str,
        object: &str,
        opts: &mut ObjectOptions,
    ) -> Result<Vec<ObjectLockDiagGuard>> {
        let diag_enabled = is_object_lock_diag_enabled();
        let distributed = self.ctx.is_dist_erasure().await;
        let mut guards = Vec::new();
        if let Some(guard) = self.acquire_object_read_lock_if_needed(op, bucket, object, opts).await? {
            guards.push(guard);
        }

        let fixed_set = Arc::clone(&self.pools[0].disk_set[0]);
        let mut locked_sets = vec![fixed_set];
        for pool in &self.pools {
            for set in &pool.disk_set {
                let mut lock_domain_already_held = !distributed;
                if !lock_domain_already_held {
                    for locked_set in &locked_sets {
                        if locked_set.shares_namespace_lock_domain(set).await {
                            lock_domain_already_held = true;
                            break;
                        }
                    }
                }
                if lock_domain_already_held {
                    continue;
                }
                let ns_lock = set.new_ns_lock(bucket, object).await?;
                let acquire_start = Instant::now();
                let guard = ns_lock
                    .get_read_lock(get_lock_acquire_timeout())
                    .await
                    .map_err(|err| Self::map_namespace_lock_error(bucket, object, "read", err))?;
                let owner = diag_enabled.then(|| ns_lock.owner().to_string());
                log_object_lock_acquire_if_slow(
                    op,
                    bucket,
                    object,
                    owner.as_deref(),
                    ObjectLockDiagMode::Read,
                    acquire_start.elapsed(),
                    diag_enabled,
                );
                guards.push(ObjectLockDiagGuard::new(
                    guard,
                    diag_enabled,
                    op,
                    diag_enabled.then(|| bucket.to_string()),
                    diag_enabled.then(|| object.to_string()),
                    owner,
                    ObjectLockDiagMode::Read,
                ));
                locked_sets.push(Arc::clone(set));
            }
        }
        Ok(guards)
    }

    pub(crate) async fn acquire_all_physical_object_write_locks(
        &self,
        op: &'static str,
        bucket: &str,
        object: &str,
    ) -> Result<Vec<ObjectLockDiagGuard>> {
        self.acquire_physical_object_write_locks_excluding(op, bucket, object, false, Vec::new(), &[])
            .await
    }

    async fn acquire_remaining_physical_object_write_locks(
        &self,
        op: &'static str,
        bucket: &str,
        object: &str,
        opts: &ObjectOptions,
    ) -> Result<Vec<ObjectLockDiagGuard>> {
        self.acquire_physical_object_write_locks_excluding(
            op,
            bucket,
            object,
            true,
            opts.borrowed_write_guards(bucket, object),
            &[],
        )
        .await
    }

    pub(crate) async fn acquire_physical_object_write_locks(
        &self,
        op: &'static str,
        bucket: &str,
        object: &str,
        borrowed: Vec<Arc<rustfs_lock::NamespaceLockGuard>>,
    ) -> Result<Vec<ObjectLockDiagGuard>> {
        let completed = if is_meta_bucketname(bucket) {
            Vec::new()
        } else {
            self.completed_decommission_pools().await
        };
        self.acquire_physical_object_write_locks_excluding(op, bucket, object, !borrowed.is_empty(), borrowed, &completed)
            .await
    }

    async fn acquire_physical_object_write_locks_excluding(
        &self,
        op: &'static str,
        bucket: &str,
        object: &str,
        store_lock_already_held: bool,
        mut held: Vec<Arc<rustfs_lock::NamespaceLockGuard>>,
        excluded_pools: &[usize],
    ) -> Result<Vec<ObjectLockDiagGuard>> {
        // Caller-held bucket lifecycle and tier-generation guards precede the
        // fixed store domain, followed by every distinct physical set domain
        // in stable `(pool_idx, set_idx)` order. Exact-object predecessor
        // replay sets `store_lock_already_held` only while retaining that same
        // fixed-domain write lock.
        if self.ctx.lock_manager().is_disabled() {
            return Err(Error::other("physical object mutation requires namespace locking"));
        }
        let diag_enabled = is_object_lock_diag_enabled();
        let mut guards = Vec::new();
        if !store_lock_already_held {
            let fixed = self.acquire_object_write_lock(op, bucket, object).await?;
            if let ObjectLockOwner::Write(owner) = &fixed.guard {
                held.push(Arc::clone(owner));
            }
            guards.push(fixed);
        }
        let fixed_set = Arc::clone(&self.pools[0].disk_set[0]);
        let mut locked_sets = vec![fixed_set];
        for (idx, pool) in self.pools.iter().enumerate() {
            if excluded_pools.contains(&idx) {
                continue;
            }
            for set in &pool.disk_set {
                let mut lock_domain_already_held = false;
                for locked_set in &locked_sets {
                    if locked_set.shares_namespace_lock_domain(set).await {
                        lock_domain_already_held = true;
                        break;
                    }
                }
                if lock_domain_already_held {
                    continue;
                }
                let ns_lock = set.new_ns_lock(bucket, object).await?;
                let acquire_start = Instant::now();
                let guard = ns_lock
                    .get_write_lock_extending(get_lock_acquire_timeout(), &held)
                    .await
                    .map_err(|err| Self::map_namespace_lock_error(bucket, object, "write", err))?;
                let owner = diag_enabled.then(|| ns_lock.owner().to_string());
                log_object_lock_acquire_if_slow(
                    op,
                    bucket,
                    object,
                    owner.as_deref(),
                    ObjectLockDiagMode::Write,
                    acquire_start.elapsed(),
                    diag_enabled,
                );
                guards.push(
                    ObjectLockDiagGuard::new(
                        guard,
                        diag_enabled,
                        op,
                        diag_enabled.then(|| bucket.to_string()),
                        diag_enabled.then(|| object.to_string()),
                        owner,
                        ObjectLockDiagMode::Write,
                    )
                    .with_write_key(bucket, object),
                );
                if let Some(ObjectLockDiagGuard {
                    guard: ObjectLockOwner::Write(owner),
                    ..
                }) = guards.last()
                {
                    held.push(Arc::clone(owner));
                }
                locked_sets.push(Arc::clone(set));
            }
        }
        Ok(guards)
    }

    pub(crate) async fn acquire_data_movement_publication_write_locks(
        &self,
        bucket: &str,
        object: &str,
        source_pool_idx: usize,
        target_pool_idx: usize,
        include_fixed_domain: bool,
    ) -> Result<Vec<ObjectLockDiagGuard>> {
        if self.ctx.lock_manager().is_disabled() {
            return Err(Error::other("data movement publication requires namespace locking"));
        }
        let distributed = self.ctx.is_dist_erasure().await;
        let diag_enabled = is_object_lock_diag_enabled();
        let mut pool_indices = [source_pool_idx, target_pool_idx];
        pool_indices.sort_unstable();
        let fixed_set = Arc::clone(&self.pools[0].disk_set[0]);
        let mut locked_sets = Vec::with_capacity(3);
        let mut guards = Vec::with_capacity(3);
        #[cfg(test)]
        let test_namespace_lock_fence = decommission_mutation_fence_for_test(
            bucket,
            &decode_dir_object(object),
            DecommissionMutationFenceTestPhase::Migration,
        );

        // Rebalance shares the fixed store domain with single and batch
        // deletes. Acquire it before the physical domains in pool order;
        // partially overlapping domains must extend the same-key grants.
        if include_fixed_domain {
            let guard = self
                .acquire_object_write_lock("data_movement_publication", bucket, object)
                .await?;
            #[cfg(test)]
            let guard = {
                let mut guard = guard;
                guard.test_namespace_lock_fence = test_namespace_lock_fence.clone();
                guard
            };
            guards.push(guard);
            locked_sets.push(fixed_set);
        }
        for pool_idx in pool_indices {
            let pool = self
                .pools
                .get(pool_idx)
                .ok_or_else(|| Error::other(format!("invalid data movement publication pool {pool_idx}")))?;
            let set = pool.get_disks_by_key(object);
            let mut lock_domain_already_held = !locked_sets.is_empty() && !distributed;
            if !lock_domain_already_held {
                for locked_set in &locked_sets {
                    if locked_set.shares_namespace_lock_domain(&set).await {
                        lock_domain_already_held = true;
                        break;
                    }
                }
            }
            if lock_domain_already_held {
                continue;
            }
            let ns_lock = set.new_ns_lock(bucket, object).await?;
            let acquire_start = Instant::now();
            let guard = if include_fixed_domain && !self.single_pool() {
                let held: Vec<_> = guards
                    .iter()
                    .filter_map(ObjectLockDiagGuard::target_write_guard)
                    .cloned()
                    .collect();
                ns_lock.get_write_lock_extending(get_lock_acquire_timeout(), &held).await
            } else {
                ns_lock.get_write_lock(get_lock_acquire_timeout()).await
            }
            .map_err(|err| Self::map_namespace_lock_error(bucket, object, "write", err))?;
            let owner = diag_enabled.then(|| ns_lock.owner().to_string());
            log_object_lock_acquire_if_slow(
                "data_movement_publication",
                bucket,
                object,
                owner.as_deref(),
                ObjectLockDiagMode::Write,
                acquire_start.elapsed(),
                diag_enabled,
            );
            let guard = ObjectLockDiagGuard::new(
                guard,
                diag_enabled,
                "data_movement_publication",
                diag_enabled.then(|| bucket.to_string()),
                diag_enabled.then(|| object.to_string()),
                owner,
                ObjectLockDiagMode::Write,
            )
            .with_write_key(bucket, object);
            #[cfg(test)]
            let guard = {
                let mut guard = guard;
                if guards.is_empty() {
                    guard.test_namespace_lock_fence = test_namespace_lock_fence.clone();
                }
                guard
            };
            guards.push(guard);
            locked_sets.push(set);
        }
        Ok(guards)
    }

    fn attach_read_lock_guard(mut reader: GetObjectReader, guard: Option<ObjectLockDiagGuard>) -> GetObjectReader {
        if is_lock_optimization_enabled() || reader.buffered_body.is_some() {
            return reader;
        }

        if let Some(guard) = guard {
            reader.stream = Box::new(LockGuardedReader {
                inner: reader.stream,
                guard: Some(guard),
            });
        }

        reader
    }

    async fn get_latest_accessible_object_info_with_idx(
        &self,
        bucket: &str,
        object: &str,
        opts: &ObjectOptions,
    ) -> Result<(ObjectInfo, usize)> {
        let (info, idx) = self.get_latest_object_info_with_idx(bucket, object, opts).await?;
        resolve_latest_object_access(bucket, object, info, idx, opts)
    }

    async fn metadata_write_pool_idx(&self, bucket: &str, object: &str, opts: &ObjectOptions) -> Result<usize> {
        if self.single_pool() {
            return Ok(0);
        }
        let (_, idx) = self
            .get_latest_accessible_object_info_with_idx(bucket, object, &writer_pool_lookup_opts(opts, opts.no_lock))
            .await?;
        Ok(idx)
    }

    pub(crate) async fn select_data_movement_pool_idx(
        &self,
        bucket: &str,
        object: &str,
        size: i64,
        opts: &ObjectOptions,
        no_lock: bool,
    ) -> Result<usize> {
        let capacity_owner = DecommissionCapacityOwner::from_options(opts);
        match self
            .get_pool_info_existing_with_opts(bucket, object, &data_movement_pool_lookup_opts(opts, no_lock))
            .await
        {
            Ok((pinfo, _)) => {
                if let Some(owner) = capacity_owner {
                    // A stale owned null record must be replaced in its own pool.
                    // Normal capacity admission still has to reserve that pool.
                    if self.is_decommission_capacity_target_reserved(owner, pinfo.index).await?
                        || (pinfo.index != owner.source_pool_index
                            && opts
                                .version_id
                                .as_deref()
                                .is_none_or(|id| Uuid::parse_str(id).is_ok_and(|version| version.is_nil()))
                            && crate::data_movement::decommission_system_record_kind(bucket, object).is_some())
                    {
                        return Ok(pinfo.index);
                    }
                } else {
                    return Ok(pinfo.index);
                }
            }
            Err(err) => {
                if !is_err_object_not_found(&err) && !is_err_version_not_found(&err) {
                    return Err(err);
                }
            }
        }
        if let Some(owner) = capacity_owner {
            let expected_data_bytes = opts
                .capacity_expected_data_bytes()
                .or_else(|| usize::try_from(size).ok())
                .unwrap_or_default();
            return self
                .select_decommission_capacity_target_pool(owner, expected_data_bytes)
                .await;
        }
        let holder = self
            .data_movement_pool_holding_version(bucket, object, opts.version_id.as_deref(), opts.src_pool_idx)
            .await;
        self.get_available_pool_idx_preferring(bucket, object, size, None, holder)
            .await
            .ok_or(Error::DiskFull)
    }

    /// The target pool that already holds a copy of the exact version being
    /// moved. An attempt that lost write quorum can leave that copy on fewer
    /// drives than read quorum, which the pool lookup reports as absent; a
    /// retry that placed the version on another pool would leave it in two.
    /// Callers still subject the holder to the free-space checks, so a full
    /// holder cannot pin every retry of a deferred entry.
    async fn data_movement_pool_holding_version(
        &self,
        bucket: &str,
        object: &str,
        version_id: Option<&str>,
        src_pool_idx: usize,
    ) -> Option<usize> {
        let version_id = Uuid::parse_str(version_id?).ok()?;
        let holders = join_all(self.pools.iter().enumerate().map(|(pool_idx, pool)| async move {
            // Match the pools the free-space choice can return.
            if pool_idx == src_pool_idx || self.is_suspended(pool_idx).await || self.is_pool_rebalancing(pool_idx).await {
                return None;
            }
            pool.get_disks_by_key(object)
                .holds_version_on_any_drive(bucket, object, version_id)
                .await
                .then_some(pool_idx)
        }))
        .await;
        holders.into_iter().flatten().next()
    }

    async fn find_data_movement_target_info(
        &self,
        bucket: &str,
        object: &str,
        target_pool_idx: usize,
        opts: &ObjectOptions,
    ) -> Result<Option<ObjectInfo>> {
        let mut lookup_opts = version_aware_lookup_opts(opts, true);
        lookup_opts.include_part_checksums = true;

        let Some(pool) = self.pools.get(target_pool_idx) else {
            return Err(Error::other(format!(
                "data movement resume target pool {target_pool_idx} is out of range for {bucket}/{object}"
            )));
        };

        match pool.get_object_info(bucket, object, &lookup_opts).await {
            Ok(info) => Ok(Some(info)),
            Err(err) if is_err_object_not_found(&err) || is_err_version_not_found(&err) => Ok(None),
            Err(err) => Err(err),
        }
    }

    async fn has_equivalent_data_movement_delete_marker(
        &self,
        bucket: &str,
        object: &str,
        source: &ObjectInfo,
        opts: &ObjectOptions,
        target_pool_idx: usize,
    ) -> Result<bool> {
        let equivalent = resolve_data_movement_delete_marker_resume_result(
            self.find_data_movement_target_info(bucket, object, target_pool_idx, opts)
                .await,
            source,
            opts.src_pool_idx,
            target_pool_idx,
        )?;
        if equivalent && let Some(owner) = DecommissionCapacityOwner::from_options(opts) {
            self.reconcile_decommission_capacity_after_equivalent_target(owner, target_pool_idx, 0)
                .await?;
        }
        Ok(equivalent)
    }

    async fn has_equivalent_data_movement_tiered_object(
        &self,
        bucket: &str,
        object: &str,
        source: &rustfs_filemeta::FileInfo,
        opts: &ObjectOptions,
        target_pool_idx: usize,
    ) -> Result<bool> {
        let target_result = self
            .find_data_movement_target_info(bucket, object, target_pool_idx, opts)
            .await;
        let preexisting_migration_copy = target_result.as_ref().ok().and_then(Option::as_ref).is_some_and(|target| {
            crate::data_movement::is_owned_data_movement_target(target)
                || crate::data_movement::is_owned_data_movement_file_info(source)
        });
        let equivalent = resolve_data_movement_tiered_resume_result(target_result, source, opts.src_pool_idx, target_pool_idx)?;
        if equivalent && let Some(owner) = DecommissionCapacityOwner::from_options(opts) {
            let expected_data_bytes = usize::try_from(source.size).unwrap_or_default();
            self.reconcile_decommission_capacity_after_overwrite_resume(
                owner,
                target_pool_idx,
                expected_data_bytes,
                preexisting_migration_copy,
            )
            .await?;
        }
        Ok(equivalent)
    }

    async fn has_equivalent_data_movement_tier_free_version(
        &self,
        bucket: &str,
        object: &str,
        source: &rustfs_filemeta::FileInfo,
        opts: &ObjectOptions,
        target_pool_idx: usize,
    ) -> Result<bool> {
        let pool = self
            .pools
            .get(target_pool_idx)
            .ok_or_else(|| Error::other(format!("invalid tiered data movement target pool {target_pool_idx}")))?;
        let equivalent = pool
            .get_disks_by_key(object)
            .has_decommission_tier_free_version_write_quorum(bucket, object, source, opts)
            .await?;
        if equivalent && let Some(owner) = DecommissionCapacityOwner::from_options(opts) {
            self.reconcile_decommission_capacity_after_equivalent_target(owner, target_pool_idx, 0)
                .await?;
        }
        Ok(equivalent)
    }

    fn resolve_decommission_target_pool_idx_result(result: Result<usize>, bucket: &str, object: &str) -> Result<usize> {
        result.map_err(|err| Error::other(format!("failed to select decommission target pool for {bucket}/{object}: {err}")))
    }

    fn resolve_decommission_tiered_object_result(result: Result<()>, bucket: &str, object: &str) -> Result<()> {
        result.map_err(|err| {
            crate::data_movement::data_movement_context_error(
                format!("failed to decommission tiered object for {bucket}/{object}: {err}"),
                err,
            )
        })
    }

    #[instrument(level = "trace", skip(self, fi, opts))]
    pub(crate) async fn decommission_tiered_object(
        self: &Arc<Self>,
        bucket: &str,
        object: &str,
        fi: &rustfs_filemeta::FileInfo,
        opts: &ObjectOptions,
    ) -> Result<()> {
        check_put_object_args(bucket, object)?;

        let mut opts = opts.clone();
        let is_free_version = fi.tier_free_version();
        if is_free_version {
            opts.incl_free_versions = true;
        }
        let bucket_incarnation_fence = if is_meta_bucketname(bucket) {
            None
        } else {
            let expected = opts
                .expected_bucket_incarnation_id
                .ok_or_else(|| Error::other("tiered data movement is missing its bucket incarnation snapshot"))?;
            let guard = self.acquire_bucket_incarnation_fence(bucket, expected).await?;
            if let Some(namespace_guard) = guard.namespace_lock_guard() {
                opts.add_bucket_lifecycle_lock_guard(namespace_guard);
            }
            Some(guard)
        };

        // Capture exact source/tier identity now; the tier lease and namespace
        // writes are acquired only at the final metadata publication boundary.
        let publication_fence = self
            .acquire_tiered_remote_tuple_publication_fence(bucket, object, opts.src_pool_idx, fi)
            .await?;

        let logical_object = object;
        let object = encode_dir_object(logical_object);
        ensure_decommission_capacity_mutation_id(bucket, &object, &mut opts);
        if self.single_pool() {
            return Self::resolve_decommission_tiered_object_result(
                Err(Error::other("single pool deployments cannot decommission tiered objects")),
                bucket,
                &object,
            );
        }

        let idx = if uses_data_movement_pool_selection(&opts) {
            Self::resolve_decommission_target_pool_idx_result(
                self.select_data_movement_pool_idx(bucket, &object, fi.size, &opts, true)
                    .await,
                bucket,
                &object,
            )?
        } else {
            Self::resolve_decommission_target_pool_idx_result(
                self.get_pool_idx_no_lock(bucket, &object, fi.size).await,
                bucket,
                &object,
            )?
        };
        #[cfg(all(test, feature = "test-util"))]
        if is_free_version {
            pause_decommission_free_version_before_source_lock(bucket, logical_object).await;
        }
        let publication_guard = publication_fence.into_commit_guard(idx, bucket, &object).await?;
        publication_guard.add_namespace_lock_fence(&mut opts);
        opts.no_lock = true;
        let mut fi = publication_guard
            .revalidated_tiered_source()
            .ok_or_else(|| Error::other("tiered data movement publication guard is missing its revalidated source"))?
            .clone();
        if opts.data_movement {
            crate::data_movement::prepare_tiered_data_movement_file_info(&mut fi)?;
        }
        if opts.data_movement && idx == opts.src_pool_idx {
            let resume_target_pool_idx = if let Some(owner) = DecommissionCapacityOwner::from_options(&opts) {
                Some(
                    self.select_decommission_capacity_target_pool(owner, usize::try_from(fi.size).unwrap_or_default())
                        .await?,
                )
            } else {
                self.get_available_pool_idx_excluding(bucket, &object, fi.size, opts.src_pool_idx)
                    .await
            };
            let target_pool_idx = resolve_data_movement_resume_target_pool(idx, resume_target_pool_idx, opts.src_pool_idx);
            if is_free_version && target_pool_idx == opts.src_pool_idx {
                return Err(Error::DiskFull);
            }
            let equivalent = if is_free_version {
                self.has_equivalent_data_movement_tier_free_version(bucket, &object, &fi, &opts, target_pool_idx)
                    .await?
            } else {
                self.has_equivalent_data_movement_tiered_object(bucket, &object, &fi, &opts, target_pool_idx)
                    .await?
            };
            if equivalent {
                return Ok(());
            }

            return Err(decommission_free_version_overwrite_error(bucket, &object, fi.version_id));
        }

        let expected_data_bytes = usize::try_from(fi.size).ok();
        let result = self
            .run_decommission_capacity_admitted_mutation(
                idx,
                DecommissionCapacityOwner::from_options(&opts),
                expected_data_bytes,
                || async {
                    if is_free_version {
                        self.pools[idx]
                            .get_disks_by_key(&object)
                            .decommission_tier_free_version(bucket, &object, &fi, &opts)
                            .await
                    } else {
                        self.pools[idx]
                            .get_disks_by_key(&object)
                            .decommission_tiered_object(bucket, &object, &fi, &opts)
                            .await
                    }
                },
            )
            .await;
        if matches!(result, Err(Error::PreconditionFailed)) {
            if self
                .has_equivalent_data_movement_tiered_object(bucket, &object, &fi, &opts, idx)
                .await?
            {
                return Ok(());
            }
            return Err(StorageError::DataMovementOverwriteErr(
                bucket.to_owned(),
                object,
                opts.version_id.clone().unwrap_or_default(),
            ));
        }
        if bucket_incarnation_fence.as_ref().is_some_and(|guard| guard.is_lock_lost()) {
            return Err(Error::other("tiered data movement bucket incarnation fence was lost during target write"));
        }
        Self::resolve_decommission_tiered_object_result(result, bucket, &object)
    }

    /// Open a source reader for a server-side copy.
    ///
    /// Copy consumers hold the source reader while a destination write can
    /// apply backpressure. Keep that read contract explicit at the storage
    /// boundary so the lower-level legacy multipart pipeline can suppress its
    /// speculative next-part setup without changing the public `ObjectIO`
    /// trait or `ObjectOptions` layout.
    pub async fn get_object_reader_for_copy(
        &self,
        bucket: &str,
        object: &str,
        range: Option<HTTPRangeSpec>,
        h: HeaderMap,
        opts: &ObjectOptions,
    ) -> Result<(GetObjectReader, tokio_util::sync::CancellationToken)> {
        async move {
            let cancellation = tokio_util::sync::CancellationToken::new();
            let reader = crate::set_disk::with_get_object_read_cancellation(
                cancellation.clone(),
                crate::set_disk::with_get_object_read_policy(
                    crate::set_disk::GetObjectReadPolicy::CopySource,
                    self.handle_get_object_reader(bucket, object, range, h, opts),
                ),
            )
            .await?;
            Ok((reader, cancellation))
        }
        .boxed()
        .await
    }

    #[instrument(level = "debug", skip(self, h))]
    #[hotpath::measure(impl_type = "ECStore")]
    pub(super) async fn handle_get_object_reader(
        &self,
        bucket: &str,
        object: &str,
        range: Option<HTTPRangeSpec>,
        h: HeaderMap,
        opts: &ObjectOptions,
    ) -> Result<GetObjectReader> {
        check_get_obj_args(bucket, object)?;

        let object = rustfs_utils::path::encode_dir_object_ref(object);
        let mut lock_opts = (!opts.no_lock).then(|| opts.clone());
        let read_lock_guard = match lock_opts.as_mut() {
            Some(lock_opts) => {
                self.acquire_object_read_lock_if_needed("get_object", bucket, &object, lock_opts)
                    .await?
            }
            None => None,
        };
        let opts = lock_opts.as_ref().unwrap_or(opts);

        let reader = if self.single_pool() {
            self.pools[0]
                .get_object_reader(bucket, object.as_ref(), range, h, opts)
                .await?
        } else {
            // Keep selection plus prepared-open state off the caller stack.
            // Debug builds otherwise exceed the common 2 MiB worker stack.
            async {
                let (metadata, idx) = self.prepare_latest_object_metadata_with_idx(bucket, &object, opts).await?;
                if let Some(error) = latest_object_access_delete_marker_error(bucket, &object, metadata.object_info(), opts) {
                    return Err(error);
                }
                self.pools[idx]
                    .get_object_reader_with_prepared_metadata(bucket, object.as_ref(), range, h, opts, metadata)
                    .await
            }
            .boxed()
            .await?
        };

        Ok(Self::attach_read_lock_guard(reader, read_lock_guard))
    }

    async fn prepare_put_object<'a>(
        &self,
        bucket: &str,
        object: &'a str,
        opts: &ObjectOptions,
    ) -> Result<(std::borrow::Cow<'a, str>, ObjectOptions)> {
        check_new_object_args(bucket, object, opts.data_movement)?;

        let object = rustfs_utils::path::encode_dir_object_ref(object);
        let mut opts = opts.clone();
        if !is_meta_bucketname(bucket) && opts.expected_bucket_incarnation_id.is_none() {
            opts.expected_bucket_incarnation_id = Some(self.bucket_incarnation_id(bucket).await?);
        }
        // A lockless cache bucket has no Object Lock, quota or versioning (the app
        // layer checked the cached state), so the snapshot's lifecycle and
        // metadata-transaction locks and its authoritative metadata read guard
        // nothing it relies on.
        if opts.overwrites_existing_version() && !is_meta_bucketname(bucket) && !opts.is_lockless_cache_write() {
            if opts.object_lock_config_snapshot.is_none() && !opts.no_lock && !opts.data_movement {
                // The request body is client-paced. Acquire configuration and
                // lifecycle guards in SetDisks only once its staging has finished.
                opts.defer_put_object_lock_snapshot = true;
                return Ok((object, opts));
            }
            let expected_incarnation_id = opts
                .expected_bucket_incarnation_id
                .ok_or_else(|| Error::other("destructive PUT is missing its bucket incarnation"))?;
            if opts.object_lock_config_snapshot.is_none() {
                opts.object_lock_config_snapshot = Some(self.object_lock_config_snapshot_for_single_put(bucket).await?);
            }
            let snapshot = match opts.object_lock_config_snapshot.as_ref() {
                Some(snapshot) if snapshot.is_valid_for_destructive_put(self.id, bucket, expected_incarnation_id) => {
                    Arc::clone(snapshot)
                }
                _ => {
                    return Err(Error::other(
                        "Object Lock snapshot does not hold valid target bucket generation and configuration fences",
                    ));
                }
            };
            snapshot.add_lock_fences(&mut opts);
        }
        Ok((object, opts))
    }

    async fn select_put_object_pool_idx(&self, bucket: &str, object: &str, size: i64, opts: &ObjectOptions) -> Result<usize> {
        if self.single_pool() {
            return Ok(0);
        }

        let idx = if uses_data_movement_pool_selection(opts) {
            self.select_data_movement_pool_idx(bucket, object, size, opts, false).await?
        } else if opts.no_lock {
            self.get_pool_idx_no_lock(bucket, object, size).await?
        } else {
            self.get_pool_idx(bucket, object, size).await?
        };

        if opts.data_movement && idx == opts.src_pool_idx {
            return Err(StorageError::DataMovementOverwriteErr(
                bucket.to_owned(),
                object.to_owned(),
                opts.version_id.clone().unwrap_or_default(),
            ));
        }
        Ok(idx)
    }

    #[cfg(test)]
    pub(crate) async fn put_object_for_data_movement(
        self: &Arc<Self>,
        bucket: &str,
        object: &str,
        data: &mut PutObjReader,
        opts: &ObjectOptions,
        mutation_fence: Option<&ObjectLockDiagGuard>,
    ) -> Result<(usize, Result<ObjectInfo>)> {
        self.put_object_for_data_movement_inner(bucket, object, data, opts, mutation_fence, None)
            .await
    }

    pub(crate) async fn put_object_for_data_movement_with_publication_fence(
        self: &Arc<Self>,
        bucket: &str,
        object: &str,
        data: &mut PutObjReader,
        opts: &ObjectOptions,
        publication_fence: RemoteTuplePublicationFence,
    ) -> Result<(usize, Result<ObjectInfo>)> {
        self.put_object_for_data_movement_inner(bucket, object, data, opts, None, Some(publication_fence))
            .await
    }

    async fn put_object_for_data_movement_inner(
        self: &Arc<Self>,
        bucket: &str,
        object: &str,
        data: &mut PutObjReader,
        opts: &ObjectOptions,
        mutation_fence: Option<&ObjectLockDiagGuard>,
        publication_fence: Option<RemoteTuplePublicationFence>,
    ) -> Result<(usize, Result<ObjectInfo>)> {
        async move {
            if !opts.data_movement {
                return Err(Error::other("data movement PUT requires data_movement options"));
            }
            let request_opts = opts;
            let (object, mut opts) = self.prepare_put_object(bucket, object, opts).await?;
            ensure_decommission_capacity_mutation_id(bucket, &object, &mut opts);
            let idx = self
                .select_put_object_pool_idx(bucket, object.as_ref(), data.size(), &opts)
                .await?;
            let fixed_read_anchor = publication_fence
                .as_ref()
                .and_then(RemoteTuplePublicationFence::fixed_read_anchor_guard);
            self.apply_decommission_target_mutation_fence(idx, object.as_ref(), &mut opts, mutation_fence.or(fixed_read_anchor))
                .await;
            let capacity_owner = DecommissionCapacityOwner::from_options(&opts);
            if let Some(owner) = capacity_owner
                && let Some(fence) = publication_fence.as_ref()
                && let RemoteTuplePublicationSource::Object(source) = &fence.source
                && let Some(target) =
                    crate::data_movement::reconcile_existing_decommission_copy(self, idx, bucket, source, owner).await?
            {
                return Ok((idx, Ok(target)));
            }
            let expected_data_bytes = usize::try_from(data.size()).ok();
            let mut transition_opts = opts.clone();
            let object_name: &str = object.as_ref();
            // Rebalance has no capacity reservation. Let SetDisks acquire
            // the ordinary pool.bin read fence after its publication locks,
            // in the same order as deletes. Decommission keeps its own
            // reservation, read anchor and capacity-lease protocol.
            let admit_at_commit = capacity_owner.is_none()
                && publication_fence
                    .as_ref()
                    .is_some_and(|fence| fence.include_fixed_domain && fence.fixed_read_anchor.is_none());
            if admit_at_commit {
                opts.decommission_capacity_admission = Some(Arc::clone(self));
            }
            let publish = |capacity_lease| async move {
                if let Some(capacity_lease) = capacity_lease {
                    opts.add_namespace_lock_lost_signal(capacity_lease);
                }
                let result = match publication_fence {
                    Some(publication_fence) => {
                        self.pools[idx]
                            .put_object_with_old_current_size_for_data_movement(
                                bucket,
                                object_name,
                                data,
                                &opts,
                                publication_fence,
                            )
                            .await
                    }
                    None => {
                        self.pools[idx]
                            .put_object_with_old_current_size(bucket, object_name, data, &opts)
                            .await
                    }
                };
                result.map(|(object_info, _)| object_info)
            };
            let result = if admit_at_commit {
                publish(None).await
            } else if let Some(owner) = capacity_owner
                && !transition_opts.delete_marker
                && crate::data_movement::decommission_system_record_kind(bucket, object_name).is_some()
                && transition_opts
                    .version_id
                    .as_deref()
                    .is_none_or(|id| Uuid::parse_str(id).is_ok_and(|version| version.is_nil()))
                && transition_opts
                    .http_preconditions
                    .as_ref()
                    .is_some_and(|p| p.if_none_match_value() == Some("*"))
            {
                self.run_decommission_capacity_system_record_put(idx, owner, expected_data_bytes, publish)
                    .await
            } else {
                self.run_decommission_capacity_admitted_mutation_with_capacity_lease(
                    idx,
                    capacity_owner,
                    expected_data_bytes,
                    publish,
                )
                .await
            }
            .inspect_err(|err| self.forget_pool_space_after_write_error(idx, object_name, err));
            transition_opts.no_lock = request_opts.no_lock;
            let result = enqueue_transition_after_write(self, result, LcEventSrc::S3PutObject, &transition_opts).await;
            if result.is_ok() {
                list_objects::observe_scanner_namespace_mutations(bucket, 1);
            }
            Ok((idx, result))
        }
        .boxed()
        .await
    }

    /// Compare the logical revision across all pools before publishing a
    /// namespace-only usage update to a writable pool. A suspended source is
    /// retained for decommission to reconcile against the newer target.
    pub(crate) async fn put_usage_snapshot_for_namespace_cleanup(
        &self,
        object: &str,
        expected_revision: Option<&str>,
        data: &mut PutObjReader,
        namespace_guard: Option<&rustfs_lock::NamespaceLockGuard>,
    ) -> Result<ObjectInfo> {
        // The caller owns the bucket namespace and movement guards. Acquire
        // the fixed object domain, then every physical domain in pool order.
        let guards = self
            .acquire_all_physical_object_write_locks("usage_namespace_cleanup", RUSTFS_META_BUCKET, object)
            .await?;
        let mut opts = ObjectOptions {
            no_lock: true,
            max_parity: true,
            write_completion: crate::object_api::WriteCompletion::TailDrained,
            suppress_read_repair: true,
            ..Default::default()
        };
        for guard in &guards {
            guard.add_namespace_lock_fence(&mut opts);
        }
        if let Some(guard) = namespace_guard {
            opts.add_namespace_lock_guard(guard);
        }
        let source = match self
            .get_latest_object_info_for_conditional_write(RUSTFS_META_BUCKET, object, &opts)
            .await
            .and_then(|(info, idx)| resolve_latest_object_access(RUSTFS_META_BUCKET, object, info, idx, &opts))
        {
            Ok((info, _)) => Some(info),
            Err(err) if is_err_object_not_found(&err) || is_err_version_not_found(&err) => None,
            Err(err) => return Err(err),
        };
        if source.as_ref().and_then(|info| info.etag.as_deref()) != expected_revision {
            return Err(StorageError::PreconditionFailed);
        }
        if source.as_ref().is_some_and(|info| {
            info.version_id.is_some_and(|version| !version.is_nil()) || info.etag.as_ref().is_none_or(String::is_empty)
        }) {
            return Err(StorageError::other("usage cleanup requires an unversioned snapshot with a revision"));
        }
        let target = self.get_pool_idx_no_lock(RUSTFS_META_BUCKET, object, data.size()).await?;
        let target_info = match self.pools[target].get_object_info(RUSTFS_META_BUCKET, object, &opts).await {
            Ok(info) => Some(info),
            Err(err) if is_err_object_not_found(&err) || is_err_version_not_found(&err) => None,
            Err(err) => return Err(err),
        };
        opts.http_preconditions = Some(match target_info.as_ref() {
            Some(info) => crate::storage_api_contracts::object::HTTPPreconditions {
                if_match: Some(
                    info.etag
                        .as_ref()
                        .filter(|etag| !etag.is_empty())
                        .cloned()
                        .ok_or_else(|| StorageError::other("usage cleanup target has no revision"))?,
                ),
                ..Default::default()
            },
            None => crate::storage_api_contracts::object::HTTPPreconditions {
                if_none_match: Some("*".to_string()),
                ..Default::default()
            },
        });
        let latest = source
            .iter()
            .chain(target_info.iter())
            .filter_map(|info| info.mod_time)
            .fold(OffsetDateTime::now_utc(), std::cmp::max);
        opts.mod_time = Some(
            latest
                .checked_add(time::Duration::nanoseconds(1))
                .ok_or_else(|| StorageError::other("usage cleanup snapshot timestamp is exhausted"))?,
        );
        opts.decommission_capacity_admission = crate::bucket::metadata_sys::object_store_if_initialized_in(&self.ctx).await;
        self.pools[target].put_object(RUSTFS_META_BUCKET, object, data, &opts).await
    }

    pub(crate) async fn read_current_for_put(
        &self,
        bucket: &str,
        object: &str,
        opts: &ObjectOptions,
    ) -> Result<Option<ObjectInfo>> {
        let mut lookup = opts.clone();
        lookup.version_id = None;
        lookup.http_preconditions = None;
        lookup.no_lock = true;
        lookup.metadata_cache_safe = false;
        lookup.metadata_cache_fence_proof = None;
        lookup.suppress_read_repair = true;
        let current = self
            .get_latest_object_info_for_conditional_write(bucket, object, &lookup)
            .await
            .and_then(|(info, _)| lookup.precondition_check(&info).map(|()| info));
        if let Some(conditions) = &opts.http_preconditions
            && let Some(error) =
                SetDisks::evaluate_write_precondition(current.as_ref().map_err(Clone::clone), conditions, bucket, object, opts)
        {
            return Err(error);
        }
        match current {
            Ok(info) => Ok(Some(info)),
            Err(err) if is_err_object_not_found(&err) || is_err_version_not_found(&err) => Ok(None),
            Err(err) => Err(err),
        }
    }

    /// Read under the fixed and physical object write locks after staging. Both
    /// the latest and an explicitly addressed null must observe the same publication.
    pub(crate) async fn multipool_put_predecessors(
        &self,
        bucket: &str,
        object: &str,
        opts: &ObjectOptions,
    ) -> Result<Box<PutPredecessors>> {
        let current = self.read_current_for_put(bucket, object, opts).await?;
        self.resolve_put_predecessors(bucket, object, opts, current, opts.replaced_version_id()?)
            .await
    }

    pub(crate) async fn resolve_put_predecessors(
        &self,
        bucket: &str,
        object: &str,
        opts: &ObjectOptions,
        current: Option<ObjectInfo>,
        replaced_version_id: Option<Uuid>,
    ) -> Result<Box<PutPredecessors>> {
        let replaces_current = current
            .as_ref()
            .is_some_and(|info| Some(info.version_id.unwrap_or_else(Uuid::nil)) == replaced_version_id);
        let historical_id = replaced_version_id.filter(|_| !replaces_current);
        let mut replaced = if replaces_current {
            ReplacedPutVersion::Current
        } else {
            ReplacedPutVersion::New
        };
        let mut had_live_version = current.as_ref().is_some_and(|info| !info.delete_marker);
        if current.is_some() && (!had_live_version || historical_id.is_some()) {
            // A marker can hide live versions, and the null slot can reside in another set.
            let name = decode_dir_object(object);
            let retired = if is_meta_bucketname(bucket) {
                Vec::new()
            } else {
                self.completed_decommission_pools().await
            };
            let history = self
                .read_object_version_history(bucket, &name, &retired, KeyAbsence::EveryDrive)
                .await?;
            had_live_version = history
                .iter()
                .any(|version| !version.deleted && version.version_purge_status().is_empty());
            if let Some(id) = historical_id
                && let Some(version) = history
                    .into_iter()
                    .find(|v| v.version_id.unwrap_or_else(Uuid::nil) == id && v.version_purge_status().is_empty())
            {
                replaced = ReplacedPutVersion::Historical(Box::new(ObjectInfo::from_owned_file_info(
                    version,
                    bucket,
                    object,
                    opts.versioned || opts.version_suspended,
                )));
            }
        }
        Ok(Box::new(PutPredecessors {
            current,
            replaced,
            had_live_version,
        }))
    }

    pub(super) async fn uses_multipool_put_commit(&self, bucket: &str, object: &str, opts: &ObjectOptions) -> Result<bool> {
        if self.single_pool()
            || opts.data_movement
            || opts.replication_request
            || opts.is_lockless_cache_write()
            || (is_meta_bucketname(bucket) && opts.http_preconditions.is_none())
        {
            return Ok(false);
        }
        Ok(!opts.no_lock || opts.borrows_fixed_write_lock(bucket, object, &self.new_ns_lock(bucket, object).await?)?)
    }

    async fn put_object_in_pool(
        &self,
        selected_pool: Option<usize>,
        bucket: &str,
        object: &str,
        data: &mut PutObjReader,
        opts: &ObjectOptions,
    ) -> Result<(ObjectInfo, Option<OldCurrentSize>)> {
        let multipool_commit = self.uses_multipool_put_commit(bucket, object, opts).await?;
        let mut selected_pool = selected_pool;
        if multipool_commit && opts.should_preflight_put() {
            if selected_pool.is_none() && SetDisks::is_directory_checkpoint_match(bucket, object, opts) {
                selected_pool = self.directory_checkpoint_preflight(bucket, object, opts).await?;
            } else {
                self.read_current_for_put(bucket, object, opts).boxed().await?;
            }
        }
        let idx = match selected_pool {
            Some(idx) => idx,
            None => {
                self.select_put_object_pool_idx(bucket, object, data.size(), opts)
                    .boxed()
                    .await?
            }
        };
        self.pools[idx]
            .get_disks_by_key(object)
            .put_object_in_store(bucket, object, data, opts, self, multipool_commit)
            .await
            .inspect_err(|err| self.forget_pool_space_after_write_error(idx, object, err))
    }

    #[instrument(level = "debug", skip(self, data))]
    #[hotpath::measure(impl_type = "ECStore")]
    pub(super) async fn handle_put_object(
        &self,
        bucket: &str,
        object: &str,
        data: &mut PutObjReader,
        opts: &ObjectOptions,
    ) -> Result<(ObjectInfo, Option<OldCurrentSize>)> {
        let (object, mut opts) = self.prepare_put_object(bucket, object, opts).boxed().await?;
        let receipt_sink = install_tier_free_version_receipt_sink(&mut opts);
        let result = self.put_object_in_pool(None, bucket, &object, data, &opts).boxed().await;
        enqueue_recorded_tier_free_versions(self, receipt_sink).await;
        match result {
            Ok((object_info, old_current_size)) => {
                enqueue_transition_after_write(self, Ok(object_info), LcEventSrc::S3PutObject, &opts)
                    .boxed()
                    .await
                    .map(|object_info| (object_info, old_current_size))
            }
            Err(err) => Err(err),
        }
    }

    #[instrument(level = "trace", skip(self))]
    pub(super) async fn handle_get_object_info(&self, bucket: &str, object: &str, opts: &ObjectOptions) -> Result<ObjectInfo> {
        self.get_object_info_snapshot(bucket, object, opts, false).await
    }

    /// Return metadata for DELETE preflight, including an explicitly addressed
    /// delete marker. GET/HEAD may also use this metadata-only lookup to enrich
    /// an already failed read with marker headers, never to serve marker data;
    /// delete-marker replication uses it to confirm the source marker.
    /// Normal reads must keep using `get_object_info`; authorization and Object
    /// Lock enforcement still belong to the caller and locked delete.
    #[instrument(level = "trace", skip_all)]
    pub async fn get_object_info_for_delete(&self, bucket: &str, object: &str, opts: &ObjectOptions) -> Result<ObjectInfo> {
        crate::set_disk::DELETE_INFO_LOOKUP
            .scope((), self.get_object_info_snapshot(bucket, object, opts, true))
            .await
    }

    /// Preserve marker visibility for HTTP HEAD while retaining the foreground
    /// read contract for ambiguous unversioned deletes.
    #[instrument(level = "trace", skip_all)]
    pub async fn get_object_info_for_head(&self, bucket: &str, object: &str, opts: &ObjectOptions) -> Result<ObjectInfo> {
        self.get_object_info_snapshot(bucket, object, opts, true).await
    }

    /// Resolve the local version under the object read lock before forwarding
    /// a failed read to a replication target. Retains delete markers and
    /// versions pending replicated deletion. Only the request's version
    /// selector and versioning state are used for this metadata lookup.
    ///
    /// # Errors
    ///
    /// Returns object/version-not-found when all relevant pools report
    /// absence. An unavailable quorum or conflicting metadata returns a
    /// storage error so the caller cannot mistake uncertainty for absence.
    pub async fn get_object_info_for_replication_proxy(
        &self,
        bucket: &str,
        object: &str,
        opts: &ObjectOptions,
    ) -> Result<ObjectInfo> {
        check_object_args(bucket, object)?;
        let object = encode_dir_object(object);
        let mut opts = ObjectOptions {
            version_id: opts.version_id.clone(),
            versioned: opts.versioned,
            version_suspended: opts.version_suspended,
            suppress_read_repair: true,
            ..Default::default()
        };
        let guard = self
            .acquire_object_read_lock_if_needed("get_object_info", bucket, &object, &mut opts)
            .await?;
        let info = self
            .get_latest_object_info_for_replication_proxy(bucket, &object, &opts)
            .await;
        if guard.as_ref().is_some_and(ObjectLockDiagGuard::is_lock_lost) {
            return Err(StorageError::SlowDown);
        }
        info
    }

    pub(super) async fn try_confirm_metadata_absent(&self, bucket: &str, objects: &[&str]) -> bool {
        if bucket != RUSTFS_META_BUCKET
            || !(2..=crate::disk::BATCH_READ_VERSION_MAX_ITEMS).contains(&objects.len())
            || !self.single_pool()
            || self.ctx.lock_manager().is_disabled()
            || !crate::cluster::rpc::remote_disk::absence_batch_enabled()
            || !self.ctx.is_dist_erasure().await
        {
            return false;
        }

        let mut keys = objects.to_vec();
        keys.sort_unstable();
        keys.dedup();
        if keys.len() != objects.len()
            || keys
                .iter()
                .any(|key| key.ends_with('/') || check_object_args(bucket, key).is_err())
        {
            return false;
        }
        let pool = &self.pools[0];
        let set = pool.get_disks_by_key(keys[0]);
        if keys[1..].iter().any(|key| !Arc::ptr_eq(&set, &pool.get_disks_by_key(key))) {
            return false;
        }

        // Lock distinct names in lexical order. Hold all read guards through
        // the last disk response so the absence observations overlap.
        let mut guards = Vec::with_capacity(keys.len());
        for key in &keys {
            let mut opts = ObjectOptions::default();
            let Ok(Some(guard)) = self
                .acquire_object_read_lock_if_needed("get_object_info", bucket, key, &mut opts)
                .await
            else {
                return false;
            };
            guards.push(guard);
        }
        set.batch_confirms_absence(bucket, &keys).await && guards.iter().all(|guard| !guard.is_lock_lost())
    }

    async fn get_object_info_snapshot(
        &self,
        bucket: &str,
        object: &str,
        opts: &ObjectOptions,
        allow_delete_marker: bool,
    ) -> Result<ObjectInfo> {
        check_object_args(bucket, object)?;

        let object = encode_dir_object(object);
        let mut opts = opts.clone();
        let started = tracing::enabled!(target: "rustfs_diag_object_metadata", tracing::Level::DEBUG).then(Instant::now);
        debug!(target: "rustfs_diag_object_metadata", skip_lock = opts.no_lock, "Object read lock started");
        let lock = self
            .acquire_object_read_lock_if_needed("get_object_info", bucket, &object, &mut opts)
            .await;
        if let Some(started) = started {
            let outcome = match &lock {
                Ok(Some(_)) => "acquired",
                Ok(None) => "skipped",
                Err(_) => "error",
            };
            debug!(target: "rustfs_diag_object_metadata", elapsed_ms = started.elapsed().as_millis() as u64,
                outcome, "Object read lock finished");
        }
        let _object_lock_guard = lock?;

        let info = if self.single_pool() {
            self.pools[0].get_object_info(bucket, object.as_str(), &opts).await?
        } else if allow_delete_marker {
            self.get_latest_object_info_with_idx(bucket, object.as_str(), &opts).await?.0
        } else {
            self.get_latest_accessible_object_info_with_idx(bucket, object.as_str(), &opts)
                .await?
                .0
        };
        opts.precondition_check(&info)?;
        Ok(info)
    }

    #[instrument(level = "trace", skip(self))]
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn handle_copy_object(
        &self,
        src_bucket: &str,
        src_object: &str,
        dst_bucket: &str,
        dst_object: &str,
        src_info: &mut ObjectInfo,
        src_opts: &ObjectOptions,
        dst_opts: &ObjectOptions,
    ) -> Result<(ObjectInfo, Option<OldCurrentSize>)> {
        check_copy_obj_args(src_bucket, src_object)?;
        if src_bucket == dst_bucket && src_object == dst_object {
            // In-place copies (metadata replace, restore) rewrite a key that
            // already exists, so they must keep working for keys that new
            // writes would no longer accept.
            check_copy_obj_args(dst_bucket, dst_object)?;
        } else {
            // A copy onto another key creates that key: it must be admitted
            // exactly like PutObject, since the copy reaches the pools' own
            // put_object without passing through prepare_put_object.
            check_new_object_args(dst_bucket, dst_object, dst_opts.data_movement)?;
        }

        let src_object = encode_dir_object(src_object);
        let dst_object = encode_dir_object(dst_object);

        let cp_src_dst_same = path_join_buf(&[src_bucket, &src_object]) == path_join_buf(&[dst_bucket, &dst_object]);

        let mut dst_opts = dst_opts.clone();
        dst_opts.inherit_shard_integrity(src_info);
        if !is_meta_bucketname(dst_bucket) && dst_opts.expected_bucket_incarnation_id.is_none() {
            dst_opts.expected_bucket_incarnation_id = Some(self.bucket_incarnation_id(dst_bucket).await?);
        }
        let (_bucket_lifecycle_guard, current_bucket_incarnation_id) =
            if is_meta_bucketname(dst_bucket) || dst_opts.bucket_lifecycle_lock_fence.is_some() {
                (None, dst_opts.expected_bucket_incarnation_id)
            } else {
                let (guard, current_incarnation_id) = self
                    .acquire_bucket_incarnation_fence_for_options(
                        dst_bucket,
                        dst_opts.expected_bucket_incarnation_id,
                        Some(&dst_opts),
                    )
                    .await?;
                guard.attach_to_object_options(&mut dst_opts);
                (Some(guard), Some(current_incarnation_id))
            };
        if dst_opts
            .bucket_lifecycle_lock_fence
            .as_ref()
            .is_some_and(NamespaceLockFence::is_lock_lost)
        {
            return Err(StorageError::namespace_lock_unavailable(
                "copy_object_bucket_generation",
                dst_bucket,
                &dst_object,
            ));
        }
        if dst_opts.overwrites_existing_version() && !is_meta_bucketname(dst_bucket) {
            let incarnation_id =
                current_bucket_incarnation_id.ok_or_else(|| Error::other("copy is missing its bucket incarnation snapshot"))?;
            let lifecycle_fence = dst_opts
                .bucket_lifecycle_lock_fence
                .as_ref()
                .ok_or_else(|| Error::other("copy is missing its bucket lifecycle fence"))?;
            let snapshot = match dst_opts.object_lock_config_snapshot.as_ref() {
                Some(snapshot) => Arc::clone(snapshot),
                None => {
                    self.object_lock_config_snapshot_under_lifecycle_fence(dst_bucket, lifecycle_fence)
                        .await?
                }
            };
            if !snapshot.is_valid_for_destructive_put(self.id, dst_bucket, incarnation_id) {
                return Err(Error::other("copy Object Lock snapshot does not match the target bucket generation"));
            }
            snapshot.add_lock_fences(&mut dst_opts);
            dst_opts.object_lock_config_snapshot = Some(snapshot);
        }
        let _dst_lock_guard = if cp_src_dst_same && dst_opts.expected_current_version_id.is_none() {
            self.acquire_object_write_lock_if_needed("copy_object", dst_bucket, &dst_object, &mut dst_opts)
                .await?
        } else {
            None
        };

        if cp_src_dst_same {
            let pool_idx = if self.single_pool() {
                0
            } else {
                self.get_latest_accessible_object_info_with_idx(
                    src_bucket,
                    &src_object,
                    &version_aware_lookup_opts(src_opts, true),
                )
                .await?
                .1
            };
            let source_pool_writable = !self.is_suspended(pool_idx).await && !self.is_pool_rebalancing(pool_idx).await;

            if source_pool_writable
                && let (Some(src_vid), Some(dst_vid)) = (&src_opts.version_id, &dst_opts.version_id)
                && src_vid == dst_vid
            {
                let capacity_object = dst_object.clone();
                return self
                    .run_external_decommission_capacity_object_mutation(
                        pool_idx,
                        dst_bucket,
                        &capacity_object,
                        &capacity_object,
                        dst_opts.clone(),
                        |opts| async move {
                            self.pools[pool_idx]
                                .copy_object(src_bucket, &src_object, dst_bucket, &dst_object, src_info, src_opts, &opts)
                                .boxed()
                                .await
                        },
                    )
                    .await
                    .inspect_err(|err| self.forget_pool_space_after_write_error(pool_idx, &capacity_object, err))
                    .map(|oi| (oi, None));
            }

            if source_pool_writable && !dst_opts.versioned && src_opts.version_id.is_none() {
                if src_info.metadata_only && src_info.version_id.is_none_or(|v| v.is_nil()) {
                    // Zero-copy update: only xl.meta is rewritten, the data blocks stay as they
                    // are. The caller must therefore guarantee that the destination metadata
                    // still describes the stored bytes, and the resolved source version must be
                    // the null/unversioned entry — never a preserved non-nil UUID version on a
                    // suspended bucket or excluded prefix. In particular a copy that re-derives
                    // encryption material may NOT set metadata_only — that would leave a fresh
                    // DEK beside ciphertext sealed under the old one, permanently destroying the
                    // object. The S3 handler enforces this before calling in (see the
                    // metadata_only decision in rustfs/src/app/object/copy.rs); the sibling
                    // versioned branch below resolves the same risk by rewriting through
                    // put_object (issue #4238).
                    let capacity_object = dst_object.clone();
                    return self
                        .run_external_decommission_capacity_object_mutation(
                            pool_idx,
                            dst_bucket,
                            &capacity_object,
                            &capacity_object,
                            dst_opts.clone(),
                            |opts| async move {
                                self.pools[pool_idx]
                                    .copy_object(src_bucket, &src_object, dst_bucket, &dst_object, src_info, src_opts, &opts)
                                    .boxed()
                                    .await
                            },
                        )
                        .await
                        .inspect_err(|err| self.forget_pool_space_after_write_error(pool_idx, &capacity_object, err))
                        .map(|oi| (oi, None));
                }
                // Materialized self-copy (e.g. transitioned object, encryption change, or
                // non-versioned self-copy over a preserved non-nil UUID version): write a fresh
                // null/unversioned entry into the same pool via put_object.
                let mut put_opts = materialized_copy_options(src_info.user_defined.as_ref(), &dst_opts);
                return if let Some(reader) = src_info.put_object_reader.as_mut() {
                    let receipt_sink = install_tier_free_version_receipt_sink(&mut put_opts);
                    let result = self
                        .put_object_in_pool(Some(pool_idx), dst_bucket, &dst_object, reader, &put_opts)
                        .boxed()
                        .await;
                    enqueue_recorded_tier_free_versions(self, receipt_sink).await;
                    result
                } else {
                    Err(StorageError::InvalidArgument(
                        src_bucket.to_owned(),
                        src_object.to_owned(),
                        "put_object_reader is none".to_owned(),
                    ))
                };
            }

            if source_pool_writable && dst_opts.versioned && src_opts.version_id != dst_opts.version_id {
                // Restoring a specific historical version onto the current key creates a NEW
                // version. When the caller supplies a reader (S3 CopyObject), write the fetched
                // bytes through put_object so any re-encryption/compression applied to the reader
                // stays consistent with the new version's metadata. Sharing the source data_dir via
                // a metadata-only version copy would corrupt SSE/compressed objects (issue #4238).
                if let Some(reader) = src_info.put_object_reader.as_mut() {
                    let mut put_opts = materialized_copy_options(src_info.user_defined.as_ref(), &dst_opts);
                    let receipt_sink = install_tier_free_version_receipt_sink(&mut put_opts);
                    let result = self
                        .put_object_in_pool(Some(pool_idx), dst_bucket, &dst_object, reader, &put_opts)
                        .boxed()
                        .await;
                    enqueue_recorded_tier_free_versions(self, receipt_sink).await;
                    return result;
                }
                src_info.version_only = true;
                let capacity_object = dst_object.clone();
                return self
                    .run_external_decommission_capacity_object_mutation(
                        pool_idx,
                        dst_bucket,
                        &capacity_object,
                        &capacity_object,
                        dst_opts.clone(),
                        |opts| async move {
                            self.pools[pool_idx]
                                .copy_object(src_bucket, &src_object, dst_bucket, &dst_object, src_info, src_opts, &opts)
                                .boxed()
                                .await
                        },
                    )
                    .await
                    .inspect_err(|err| self.forget_pool_space_after_write_error(pool_idx, &capacity_object, err))
                    .map(|oi| (oi, None));
            }
        }

        let pool_idx = if self.single_pool() && !self.is_suspended(0).await && !self.is_pool_rebalancing(0).await {
            0
        } else if dst_opts.no_lock {
            self.get_pool_idx_no_lock(dst_bucket, &dst_object, src_info.size).await?
        } else {
            self.get_pool_idx(dst_bucket, &dst_object, src_info.size).await?
        };
        let dst_object_name = dst_object.as_str();

        let mut put_opts = materialized_copy_options(src_info.user_defined.as_ref(), &dst_opts);

        if let Some(put_object_reader) = src_info.put_object_reader.as_mut() {
            let receipt_sink = install_tier_free_version_receipt_sink(&mut put_opts);
            let result = self
                .put_object_in_pool(Some(pool_idx), dst_bucket, dst_object_name, put_object_reader, &put_opts)
                .boxed()
                .await;
            enqueue_recorded_tier_free_versions(self, receipt_sink).await;
            return result;
        }

        Err(StorageError::InvalidArgument(
            src_bucket.to_owned(),
            src_object.to_owned(),
            "put_object_reader is none".to_owned(),
        ))
    }

    /// Best-effort purge of an orphan directory prefix — an on-disk tree of empty
    /// directories or committed delete residue with no `xl.meta` anywhere. Orphan fragments can sit
    /// on any erasure set of any pool (they are left behind by whichever sets stored
    /// the now-deleted children), so every set is swept. Returns true when at least
    /// one set removed an orphan tree. Hard per-set failures are logged and skipped:
    /// the caller falls back to surfacing the original NotFound.
    pub(super) async fn purge_orphan_dir_object(&self, bucket: &str, object: &str) -> bool {
        let prefix = decode_dir_object(object);
        for pool in self.pools.iter() {
            for set in pool.disk_set.iter() {
                if !set.orphan_purge_has_complete_disk_set().await {
                    return false;
                }
            }
        }

        let mut purged = false;
        for pool in self.pools.iter() {
            for set in pool.disk_set.iter() {
                match set.purge_orphan_dir_object(bucket, &prefix).await {
                    Ok(set_purged) => purged |= set_purged,
                    Err(err) => {
                        warn!(
                            bucket,
                            prefix,
                            pool_index = pool.pool_idx,
                            error = ?err,
                            "failed to purge orphan directory prefix"
                        );
                    }
                }
            }
        }
        purged
    }

    /// Capture the actual copy reader's source before committing a rename destination.
    ///
    /// # Errors
    /// Returns a precondition failure without namespace locking or a reliable generation.
    pub fn capture_rename_source(&self, source: &ObjectInfo) -> Result<Arc<crate::object_api::HourlyExpiryTarget>> {
        if self.ctx.lock_manager().is_disabled()
            || source.delete_marker
            || source.mod_time.is_none()
            || source.etag.as_deref().is_none_or(str::is_empty)
            || (source.data_dir.is_none_or(|id| id.is_nil())
                && source.version_id.is_none_or(|id| id.is_nil())
                && (source.transitioned_object.tier.is_empty() || source.transitioned_object.name.is_empty()))
        {
            return Err(StorageError::PreconditionFailed);
        }
        Ok(Arc::new(source.into()))
    }

    /// Delete one object (or a prefix) on behalf of a caller that may be
    /// dropped mid-way, such as an S3 request whose client disconnects.
    ///
    /// The delete runs to completion on a detached task that owns its locks
    /// and both on-disk phases, so the object is left either intact or fully
    /// deleted, never with its metadata gone and its data still in place.
    pub async fn delete_object_with_tier_delete_journal(
        self: &Arc<Self>,
        bucket: &str,
        object: &str,
        opts: ObjectOptions,
    ) -> Result<ObjectInfo> {
        self.delete_object_with_tier_delete_journal_and_guards(bucket, object, opts, None)
            .await
    }

    /// [`Self::delete_object_with_tier_delete_journal`] for a caller that
    /// holds namespace locks covering the delete and passes only their fences
    /// in `opts`, such as the bucket lifecycle write lock of a recursive delete.
    ///
    /// The guards move into the detached task and are released only after
    /// the delete has finished. Dropping the caller therefore cannot let a
    /// writer into the scope they exclude while the delete is still running.
    pub async fn delete_object_with_tier_delete_journal_and_guards(
        self: &Arc<Self>,
        bucket: &str,
        object: &str,
        opts: ObjectOptions,
        guards: impl IntoIterator<Item = rustfs_lock::NamespaceLockGuard>,
    ) -> Result<ObjectInfo> {
        let guards = Arc::new(guards.into_iter().collect::<Vec<_>>());
        let mut opts = opts;
        opts.delete_mutation_owner = Some(Arc::new((opts.delete_mutation_owner.take(), guards.clone())));
        let store = Arc::clone(self);
        let bucket = bucket.to_owned();
        let object = object.to_owned();
        self.ctx
            .run_detached_mutation(async move {
                let result = store
                    .handle_delete_object_with_journal(&bucket, &object, opts, Some(Arc::clone(&store)))
                    .await;
                if result.is_ok() {
                    list_objects::observe_scanner_namespace_mutations(&bucket, 1);
                }
                // Transient options also retain these guards through late disk I/O.
                drop(guards);
                result
            })
            .await
            .unwrap_or_else(|err| Err(detached_delete_failed("delete_object", err)))
    }

    pub async fn delete_objects_with_tier_delete_journal(
        self: &Arc<Self>,
        bucket: &str,
        objects: Vec<ObjectToDelete>,
        opts: ObjectOptions,
    ) -> (Vec<DeletedObject>, Vec<Option<Error>>) {
        let (deleted, errors, _) = self
            .delete_objects_with_tier_delete_journal_and_accounting(bucket, objects, opts)
            .await;
        (deleted, errors)
    }

    /// Batch form of [`Self::delete_object_with_tier_delete_journal`]: the
    /// whole batch, including its object locks, runs on one detached task.
    pub async fn delete_objects_with_tier_delete_journal_and_accounting(
        self: &Arc<Self>,
        bucket: &str,
        objects: Vec<ObjectToDelete>,
        opts: ObjectOptions,
    ) -> (Vec<DeletedObject>, Vec<Option<Error>>, Vec<Option<DeleteAccounting>>) {
        self.delete_objects_with_journal_owned(bucket, objects, opts, None).await
    }

    /// Delete exact unversioned bodies while retaining a previously acquired lifecycle owner.
    ///
    /// Cancellation detaches the waiter; the owned mutation retains the supplied guard
    /// through its native transaction tail. Retry uncertain outcomes through exact journal
    /// recovery. Receipts describe committed deletion only and do not prove missing bodies.
    ///
    /// # Errors
    /// Returns per-target errors for invalid exact identities, unsupported delete modes,
    /// mismatched store/bucket owners, lost protection, or ordinary delete failures.
    pub async fn delete_objects_with_tier_delete_journal_and_accounting_under_bucket_fence(
        self: &Arc<Self>,
        bucket: &str,
        objects: Vec<ObjectToDelete>,
        opts: ObjectOptions,
        lifecycle_owner: Arc<BucketIncarnationFenceGuard>,
    ) -> (Vec<DeletedObject>, Vec<Option<Error>>, Vec<Option<DeleteAccounting>>) {
        let exact_targets = !objects.is_empty()
            && objects.iter().all(|target| {
                target.version_id.is_none()
                    && !target.synthetic_version_id
                    && target.delete_condition.is_none()
                    && target.delete_marker_replication_status.is_none()
                    && target.version_purge_status.is_none()
                    && target.version_purge_statuses.is_none()
                    && target.replicate_decision_str.is_none()
                    && target
                        .expected_identity
                        .as_ref()
                        .is_some_and(|identity| identity.data_dir.is_some_and(|id| !id.is_nil()) && !identity.delete_marker)
            });
        if !exact_targets
            || !opts.expected_bucket_incarnation_id.is_some_and(|id| !id.is_nil())
            || opts.version_id.is_some()
            || opts.versioned
            || opts.version_suspended
            || opts.no_lock
            || opts.delete_prefix
            || opts.delete_prefix_object
            || opts.recursive_delete_targets.is_some()
            || opts.lifecycle_delete_all.is_some()
            || opts.lifecycle_expiry_policy.is_some()
            || opts.expiration.expire
            || opts
                .object_lock_delete
                .as_ref()
                .is_some_and(|options| options.bypass_governance)
            || opts.replication_request
            || opts.delete_replication.is_some()
            || opts.data_movement
            || opts.data_movement_transferred_tier_versions.is_some()
            || opts.delete_marker
            || opts.synthetic_version_id
            || opts.tier_delete_dispatch_authorization.is_some()
        {
            return return_batch_delete_lock_error_with_accounting(
                &objects,
                StorageError::InvalidArgument(
                    bucket.to_owned(),
                    String::new(),
                    "guarded deletion requires exact unversioned object identities".to_owned(),
                ),
            );
        }
        if let Err(error) = self.validate_bucket_incarnation_fence(&lifecycle_owner, bucket) {
            return return_batch_delete_lock_error_with_accounting(&objects, error);
        }
        let (deleted, errors, mut accounting) = self
            .delete_objects_with_journal_owned(bucket, objects, opts, Some(lifecycle_owner))
            .await;
        // The ordinary idempotent path can return an empty accounting projection
        // for a missing source. Only an observed current-body removal proves this
        // exact unversioned mutation committed.
        for (receipt, error) in accounting.iter_mut().zip(&errors) {
            if error.is_some()
                || receipt
                    .as_ref()
                    .is_some_and(|value| !value.removed_current_object || value.version_id.is_some())
            {
                *receipt = None;
            }
        }
        (deleted, errors, accounting)
    }

    async fn delete_objects_with_journal_owned(
        self: &Arc<Self>,
        bucket: &str,
        objects: Vec<ObjectToDelete>,
        opts: ObjectOptions,
        lifecycle_owner: Option<Arc<BucketIncarnationFenceGuard>>,
    ) -> (Vec<DeletedObject>, Vec<Option<Error>>, Vec<Option<DeleteAccounting>>) {
        let store = Arc::clone(self);
        let bucket = bucket.to_owned();
        let object_count = objects.len();
        self.ctx
            .run_detached_mutation(tracing::Instrument::in_current_span(async move {
                let result = store
                    .handle_delete_objects_with_journal_and_accounting_with_guard(
                        &bucket,
                        objects,
                        opts,
                        Some(Arc::clone(&store)),
                        lifecycle_owner,
                    )
                    .await;
                let success_count = result.1.iter().filter(|err| err.is_none()).count();
                if success_count > 0 {
                    list_objects::observe_scanner_namespace_mutations(&bucket, u64::try_from(success_count).unwrap_or(u64::MAX));
                }
                result
            }))
            .await
            .unwrap_or_else(|err| {
                let err = detached_delete_failed("delete_objects", err);
                (
                    vec![DeletedObject::default(); object_count],
                    vec![Some(err); object_count],
                    vec![None; object_count],
                )
            })
    }

    #[instrument(level = "trace", skip(self))]
    pub(super) async fn handle_delete_object(&self, bucket: &str, object: &str, opts: ObjectOptions) -> Result<ObjectInfo> {
        self.handle_delete_object_with_journal(bucket, object, opts, None).await
    }

    pub(super) async fn handle_delete_object_with_journal(
        &self,
        bucket: &str,
        object: &str,
        opts: ObjectOptions,
        tier_journal_api: Option<Arc<ECStore>>,
    ) -> Result<ObjectInfo> {
        async move {
            let mut opts = opts;
            if opts.delete_recovery_work_budget.is_none() {
                // Reservations are taken up front per disk, so size the request
                // budget for every drive the delete can fan out to.
                let disks = self.pools.iter().map(|pool| pool.set_count * pool.set_drive_count).sum();
                opts.delete_recovery_work_budget = Some(Arc::new(crate::object_api::DeleteRecoveryWorkBudget::for_disks(disks)));
            }
            let receipt_sink = install_tier_free_version_receipt_sink(&mut opts);
            let result = self
                .handle_delete_object_with_journal_inner_boxed(bucket, object, opts, tier_journal_api)
                .await;
            enqueue_recorded_tier_free_versions(self, receipt_sink).await;
            result
        }
        .boxed()
        .await
    }

    /// Take one local routing snapshot under the object write locks. Never
    /// retain the rebalance metadata lock across disk I/O or capacity fences.
    async fn unchecked_delete_sources(&self, checked: &[usize]) -> Vec<usize> {
        let meta = self.rebalance_meta.read().await;
        let Some(meta) = meta.as_ref().filter(|meta| meta.stopped_at.is_none()) else {
            return Vec::new();
        };
        (0..self.pools.len())
            .filter(|&idx| {
                Self::pool_rebalance_status(Some(meta), idx).0 == crate::services::rebalance::RebalStatus::Started
                    && !checked.contains(&idx)
            })
            .collect()
    }

    /// A skipped pool must prove absence of the exact mutation target. A
    /// normal foreground read can project a dangling generation as missing,
    /// so use the same absence quorum as cross-site replication fallback.
    async fn check_skipped_delete_pool(
        &self,
        pool: &Sets,
        bucket: &str,
        object: &str,
        opts: &ObjectOptions,
        state: Option<&crate::bucket::metadata_sys::ObjectLockConfigState>,
    ) -> Result<bool> {
        let bypass_governance = opts
            .object_lock_delete
            .as_ref()
            .is_some_and(|delete_opts| delete_opts.bypass_governance);
        let mut lookup_opts = version_aware_lookup_opts(opts, opts.no_lock);
        lookup_opts.metadata_cache_safe = false;
        lookup_opts.suppress_read_repair = true;
        lookup_opts.http_preconditions = None;
        lookup_opts.skip_decommissioned = false;
        lookup_opts.skip_rebalancing = false;

        let set = pool.get_disks_by_key(object);
        let budget = opts
            .bulk_delete_io_budget
            .as_ref()
            .map(|budget| budget.for_set(pool.pool_idx, set.set_index));
        let _permit = match &budget {
            Some(io) => Some(io.source_reads.acquire().await.map_err(|_| StorageError::SlowDown)?),
            None => None,
        };
        let mut present = false;
        loop {
            let result = if opts.no_lock {
                set.get_object_info_for_replication_proxy(bucket, object, &lookup_opts).await
            } else {
                // WORM-only checks on a suspended pool can precede the
                // deferred undo-delete lock. Retain the pool read lock there.
                pool.get_object_info(bucket, object, &lookup_opts).await
            };
            match result {
                Ok(existing) => {
                    present = true;
                    let Some(state) = state else { break };
                    if lookup_opts.version_id == opts.version_id {
                        opts.precondition_check(&existing)?;
                    }
                    if check_object_lock_for_deletion_with_state(state, &existing, bypass_governance)?.is_some() {
                        return Err(StorageError::PrefixAccessDenied(bucket.to_owned(), object.to_owned()));
                    }
                    if existing.version_id.is_none_or(|version| version.is_nil()) {
                        break;
                    }
                }
                Err(StorageError::MethodNotAllowed) => present = true,
                Err(err) if is_err_object_not_found(&err) || is_err_version_not_found(&err) => {}
                Err(StorageError::ErasureReadQuorum | StorageError::InsufficientReadQuorum(_, _)) => {
                    return Err(StorageError::ErasureWriteQuorum);
                }
                Err(err) => return Err(err),
            }
            if state.is_none() || lookup_opts.version_id.is_some() {
                break;
            }
            // A marker or a UUID head can hide a protected null version.
            lookup_opts.version_id = Some(Uuid::nil().to_string());
            lookup_opts.metadata_chg = true;
        }
        Ok(present)
    }

    fn handle_delete_object_with_journal_inner_boxed<'a>(
        &'a self,
        bucket: &'a str,
        object: &'a str,
        opts: ObjectOptions,
        tier_journal_api: Option<Arc<ECStore>>,
    ) -> futures::future::BoxFuture<'a, Result<ObjectInfo>> {
        Box::pin(self.handle_delete_object_with_journal_inner(bucket, object, opts, tier_journal_api))
    }

    async fn handle_delete_object_with_journal_inner(
        &self,
        bucket: &str,
        object: &str,
        opts: ObjectOptions,
        tier_journal_api: Option<Arc<ECStore>>,
    ) -> Result<ObjectInfo> {
        check_del_obj_args(bucket, object)?;

        if opts.expected_delete_revision.is_some()
            && (opts.delete_prefix
                || opts.no_lock
                || opts.expected_current_version_id.is_some()
                || opts.expected_bucket_incarnation_id.is_none()
                || is_meta_bucketname(bucket)
                || self.ctx.lock_manager().is_disabled())
        {
            return Err(StorageError::PreconditionFailed);
        }

        if opts.rename_source.is_some()
            && (self.ctx.lock_manager().is_disabled()
                || opts.no_lock
                || opts.expected_current_version_id.is_some()
                || opts.delete_prefix
                || opts.version_id.is_some()
                || opts.hourly_expiry_target.is_some())
        {
            return Err(StorageError::PreconditionFailed);
        }
        if (opts.lifecycle_delete_all.is_some() || opts.hourly_expiry_target.is_some() || opts.swift_expiration_target.is_some())
            && self.ctx.lock_manager().is_disabled()
        {
            let message = if opts.lifecycle_delete_all.is_some() {
                "lifecycle delete-all requires namespace locking"
            } else if opts.hourly_expiry_target.is_some() {
                "current-version lifecycle expiry requires namespace locking"
            } else {
                "swift expiration delete requires namespace locking"
            };
            return Err(Error::other(message));
        }

        let _bucket_lifecycle_guard =
            if is_meta_bucketname(bucket) || (opts.delete_prefix && opts.bucket_lifecycle_lock_fence.is_some()) {
                None
            } else if opts.delete_prefix {
                Some(Arc::new(self.acquire_bucket_lifecycle_write_lock(bucket).await?))
            } else {
                Some(Arc::new(self.acquire_bucket_lifecycle_read_lock(bucket).await?))
            };
        let object = if opts.delete_prefix && !opts.delete_prefix_object {
            object.to_owned()
        } else {
            encode_dir_object(object)
        };
        let object = object.as_str();
        let mut opts = opts;
        ensure_decommission_capacity_mutation_id(bucket, object, &mut opts);
        let delete_all_configs = if opts.lifecycle_delete_all.is_some() {
            Some(get_expiry_configs(self, bucket).await?)
        } else {
            None
        };
        opts.tier_delete_journal_api = tier_journal_api.clone();
        if let Some(guard) = _bucket_lifecycle_guard.as_ref() {
            opts.add_bucket_lifecycle_lock_guard(guard);
            opts.delete_mutation_owner = Some(Arc::new((opts.delete_mutation_owner.take(), guard.clone())));
        }

        if !is_meta_bucketname(bucket) {
            get_cached_bucket_incarnation_id_in(&self.ctx, bucket).await?;
        }
        let _object_lock_metadata_guard = if !is_meta_bucketname(bucket) {
            Some(Arc::new(acquire_bucket_metadata_transaction_read_lock_in(&self.ctx, bucket).await?))
        } else {
            None
        };
        if let Some(guard) = _object_lock_metadata_guard.as_ref() {
            opts.add_namespace_lock_guard(guard);
        }
        let current_bucket_incarnation_id = if let Some(metadata_guard) = _object_lock_metadata_guard.as_ref() {
            let guard_ref = _bucket_lifecycle_guard.as_deref().unwrap_or_else(|| metadata_guard.as_ref());
            let fence = _bucket_lifecycle_guard
                .as_deref()
                .and_then(|lifecycle_guard| BucketAuthorityFence::from_guards(bucket, lifecycle_guard, metadata_guard));
            let (state, incarnation_id, config_revision) = get_delete_config_from_disk_in(
                &self.ctx,
                bucket,
                Some(guard_ref),
                fence.as_ref(),
                opts.lifecycle_expiry_policy.as_ref(),
            )
            .await?;
            opts.object_lock_config_snapshot = Some(Arc::new(ObjectLockConfigSnapshot::for_store_bucket_under_lifecycle_fence(
                self.id,
                bucket,
                incarnation_id,
                config_revision,
                state,
                opts.bucket_lifecycle_lock_fence
                    .clone()
                    .unwrap_or_else(NamespaceLockFence::new),
                Arc::clone(metadata_guard),
            )));
            Some(incarnation_id)
        } else {
            None
        };
        if let (Some(expected), Some(current)) = (opts.expected_bucket_incarnation_id, current_bucket_incarnation_id)
            && expected != current
        {
            return Err(StorageError::BucketNotFound(bucket.to_string()));
        }
        if opts.expected_bucket_incarnation_id.is_none() {
            opts.expected_bucket_incarnation_id = current_bucket_incarnation_id;
        }
        #[cfg(any(test, feature = "test-util"))]
        pause_delete_after_object_lock_snapshot(bucket).await;

        if opts.delete_prefix && !opts.delete_prefix_object {
            delete_recursive_prefix_with_tier_delete_journal(self, bucket, object, &opts, tier_journal_api.as_ref()).await?;
            return Ok(ObjectInfo::default());
        }

        let mut _object_lock_guard = if opts.expected_current_version_id.is_none() {
            self.acquire_object_write_lock_if_needed("delete_object", bucket, object, &mut opts)
                .await?
        } else {
            None
        };
        #[cfg(any(test, feature = "test-util"))]
        if _object_lock_guard.is_some() {
            notify_delete_namespace_acquired(bucket);
        }
        if let Some(expected) = opts.expected_delete_revision {
            // The bucket and object locks cover both this observation across all
            // pools and the original S3 delete, including creation of a marker.
            let incarnation = current_bucket_incarnation_id.ok_or(StorageError::PreconditionFailed)?;
            let selected = ObjectOptions {
                version_id: opts.version_id.clone(),
                versioned: opts.versioned,
                version_suspended: opts.version_suspended,
                no_lock: true,
                metadata_cache_safe: false,
                ..Default::default()
            };
            let (current, _) = self
                .get_latest_object_info_for_conditional_write(bucket, object, &selected)
                .await
                .map_err(|err| {
                    if is_err_object_not_found(&err) || is_err_version_not_found(&err) {
                        StorageError::PreconditionFailed
                    } else {
                        err
                    }
                })?;
            if current.deletion_revision(incarnation) != Some(expected) {
                return Err(StorageError::PreconditionFailed);
            }
        }
        if let Some(expected) = opts.hourly_expiry_target.as_ref().or(opts.rename_source.as_ref()) {
            // Recheck under the object write lock. An overwrite, a same-key
            // recreation after deletion, or a tag edit invalidates the event.
            let (current, _) = self
                .get_latest_object_info_for_conditional_write(
                    bucket,
                    object,
                    &ObjectOptions {
                        no_lock: true,
                        metadata_cache_safe: false,
                        ..Default::default()
                    },
                )
                .await?;
            if !expected.matches(&current)
                || (opts.hourly_expiry_target.is_some()
                    && crate::bucket::lifecycle::bucket_lifecycle_ops::lifecycle_replication_blocks_action(&current))
            {
                return Err(StorageError::PreconditionFailed);
            }
        }
        if let Some(expected) = &opts.swift_expiration_target {
            // Recheck the observed generation and current x-delete-at under the
            // object write lock. Same-ETag overwrites and metadata updates must
            // invalidate a stale expiration deletion.
            let (current, _) = self
                .get_latest_object_info_for_conditional_write(
                    bucket,
                    object,
                    &ObjectOptions {
                        no_lock: true,
                        metadata_cache_safe: false,
                        ..Default::default()
                    },
                )
                .await?;
            if !expected.matches(&current) {
                return Err(StorageError::PreconditionFailed);
            }
        }
        if let Some(trigger) = opts.lifecycle_delete_all.as_ref() {
            let configs = delete_all_configs.as_ref().ok_or(StorageError::PreconditionFailed)?;
            let expected_bucket_incarnation_id = opts.expected_bucket_incarnation_id.ok_or(StorageError::PreconditionFailed)?;
            if configs.table_bucket_enabled || configs.bucket_incarnation_id != expected_bucket_incarnation_id {
                return Err(StorageError::PreconditionFailed);
            }
            let lifecycle = configs.lifecycle.as_ref().ok_or(StorageError::PreconditionFailed)?;
            let (mut current, _) = self
                .get_latest_object_info_with_idx(
                    bucket,
                    object,
                    &ObjectOptions {
                        no_lock: true,
                        metadata_cache_safe: false,
                        ..Default::default()
                    },
                )
                .await?;
            let current_version_id = current.version_id.filter(|version_id| !version_id.is_nil());
            if current_version_id != trigger.version_id || current.delete_marker != trigger.delete_marker {
                return Err(StorageError::PreconditionFailed);
            }
            current.name = decode_dir_object(&current.name);
            let current_event = eval_action_from_lifecycle(lifecycle, configs.object_lock.as_deref(), &current).await;
            if current_event.action != trigger.action || current_event.rule_id != trigger.rule_id {
                return Err(StorageError::PreconditionFailed);
            }
        }
        if opts.delete_prefix {
            delete_prefix_with_tier_delete_journal(self, bucket, object, &opts, tier_journal_api.as_ref()).await?;
            return Ok(ObjectInfo::default());
        }

        let creates_latest_marker = latest_versioned_delete_creates_distinct_marker(&opts)
            || (opts.version_suspended && should_create_delete_marker_for_missing_object(&opts));
        let mut gopts = delete_pool_lookup_opts(&opts, true);
        if creates_latest_marker {
            // An unwritable source still owns its current version. Hiding it
            // during lookup would turn a rejected write into a new-pool marker.
            gopts.skip_rebalancing = false;
        }

        if opts.data_movement {
            let existing_pool_info = self.get_pool_info_existing_with_opts(bucket, object, &gopts).await;
            let existing_pool_idx = existing_pool_info
                .as_ref()
                .map(|(pinfo, _)| pinfo.index)
                .map_err(Clone::clone);
            let selected_target_pool_idx =
                match select_data_movement_target_pool(existing_pool_idx, opts.src_pool_idx, opts.delete_marker)? {
                    Some(pool_idx) => pool_idx,
                    None => {
                        if let Some(owner) = DecommissionCapacityOwner::from_options(&opts) {
                            self.select_decommission_capacity_target_pool(owner, 0).await?
                        } else {
                            let holder = self
                                .data_movement_pool_holding_version(bucket, object, opts.version_id.as_deref(), opts.src_pool_idx)
                                .await;
                            self.get_available_pool_idx_preferring(bucket, object, 0, Some(opts.src_pool_idx), holder)
                                .await
                                .ok_or(Error::DiskFull)?
                        }
                    }
                };
            let resume_target_pool_idx = if selected_target_pool_idx == opts.src_pool_idx {
                if let Some(owner) = DecommissionCapacityOwner::from_options(&opts) {
                    Some(self.select_decommission_capacity_target_pool(owner, 0).await?)
                } else {
                    self.get_available_pool_idx_excluding(bucket, object, 0, opts.src_pool_idx)
                        .await
                }
            } else {
                None
            };
            let target_pool_idx =
                resolve_data_movement_resume_target_pool(selected_target_pool_idx, resume_target_pool_idx, opts.src_pool_idx);
            let mut delete_marker_target_opts = None;

            if opts.delete_marker && should_check_data_movement_resume_target(opts.src_pool_idx, target_pool_idx) {
                let source = self
                    .find_data_movement_target_info(bucket, object, opts.src_pool_idx, &opts)
                    .await;
                #[cfg(test)]
                let source =
                    crate::core::pools::decommission_test_wrap_result("delete_marker_source_recheck", bucket, object, 0, source);
                let source = source.map_err(|err| crate::data_movement::data_movement_source_read_error(bucket, object, err))?;
                let Some(source) = source else {
                    return Err(StorageError::DataMovementOverwriteErr(
                        bucket.to_owned(),
                        object.to_owned(),
                        opts.version_id.unwrap_or_default(),
                    ));
                };
                if !is_expected_data_movement_delete_marker_source(&source, opts.mod_time) {
                    return Err(StorageError::DataMovementOverwriteErr(
                        bucket.to_owned(),
                        object.to_owned(),
                        opts.version_id.unwrap_or_default(),
                    ));
                }
                let Some(target_opts) = current_data_movement_delete_marker_opts(&source, &opts) else {
                    return Err(StorageError::DataMovementOverwriteErr(
                        bucket.to_owned(),
                        object.to_owned(),
                        opts.version_id.unwrap_or_default(),
                    ));
                };
                let target = self
                    .find_data_movement_target_info(bucket, object, target_pool_idx, &target_opts)
                    .await?;
                if let Some(target) = target {
                    if !is_equivalent_data_movement_delete_marker(&source, &target) {
                        return Err(StorageError::DataMovementOverwriteErr(
                            bucket.to_owned(),
                            object.to_owned(),
                            opts.version_id.unwrap_or_default(),
                        ));
                    }
                    let marker_version_id = target_opts
                        .version_id
                        .as_deref()
                        .ok_or_else(|| StorageError::other("data movement marker verification requires an exact version id"))?;
                    let confirmation = self.pools[target_pool_idx]
                        .get_disks_by_key(object)
                        .verify_data_movement_delete_marker_write_quorum(bucket, object, marker_version_id)
                        .await;
                    match confirmation {
                        Ok(()) => {
                            if let Some(owner) = DecommissionCapacityOwner::from_options(&target_opts) {
                                self.reconcile_decommission_capacity_after_equivalent_target(owner, target_pool_idx, 0)
                                    .await?;
                            }
                            let mut target = target;
                            target.name = decode_dir_object(object);
                            return Ok(target);
                        }
                        Err(error)
                            if matches!(error, StorageError::ErasureReadQuorum | StorageError::InsufficientReadQuorum(_, _))
                                && target_opts.version_purge_status().is_empty()
                                && target.version_purge_status.is_empty() => {}
                        Err(error) => return Err(error),
                    }
                    if let Some(owner) = DecommissionCapacityOwner::from_options(&target_opts) {
                        self.reconcile_decommission_capacity_after_equivalent_target(owner, target_pool_idx, 0)
                            .await?;
                    }
                    // An exact-version read proves only read quorum. Republish
                    // the same marker so retries restore its write quorum before
                    // a later latest-version lookup or source cleanup can proceed.
                }
                delete_marker_target_opts = Some(target_opts);
            }

            if !should_check_data_movement_resume_target(opts.src_pool_idx, target_pool_idx) {
                if let Ok((source_pool_info, _)) = existing_pool_info
                    && opts.delete_marker
                    && is_data_movement_delete_marker(&source_pool_info.object_info)
                    && self
                        .has_equivalent_data_movement_delete_marker(
                            bucket,
                            object,
                            &source_pool_info.object_info,
                            &opts,
                            target_pool_idx,
                        )
                        .await?
                {
                    let mut obj = source_pool_info.object_info;
                    obj.name = decode_dir_object(object);
                    return Ok(obj);
                }

                return Err(StorageError::DataMovementOverwriteErr(
                    bucket.to_owned(),
                    object.to_owned(),
                    opts.version_id.unwrap_or_default(),
                ));
            }

            let target_opts = delete_marker_target_opts.unwrap_or(opts);
            let mut obj = self
                .run_decommission_capacity_admitted_mutation_with_capacity_lease(
                    target_pool_idx,
                    DecommissionCapacityOwner::from_options(&target_opts),
                    None,
                    |capacity_lease| async move {
                        let mut target_opts = target_opts;
                        if let Some(capacity_lease) = capacity_lease {
                            target_opts.add_namespace_lock_lost_signal(capacity_lease);
                        }
                        self.pools[target_pool_idx].delete_object(bucket, object, target_opts).await
                    },
                )
                .await?;
            obj.name = decode_dir_object(obj.name.as_str());
            return Ok(obj);
        }

        if self.single_pool()
            && !opts.data_movement
            && opts.http_preconditions.is_none()
            && !opts.replication_request
            && !opts.version_suspended
            && !opts.delete_marker
            && !self.is_suspended(0).await
            && !self.is_pool_rebalancing(0).await
        {
            let pool = self.pools[0].clone();
            match self
                .run_external_decommission_capacity_object_delete(0, bucket, object, object, opts.clone(), |opts| async move {
                    pool.delete_object(bucket, object, opts).await
                })
                .await
            {
                Ok(mut res) => {
                    #[cfg(test)]
                    if creates_latest_marker {
                        pause_versioned_delete_marker_after_commit(bucket, object).await;
                    }
                    res.name = decode_dir_object(res.name.as_str());
                    return Ok(res);
                }
                Err(err) if is_err_read_quorum(&err) => return Err(StorageError::ErasureWriteQuorum),
                Err(err) => {
                    if should_purge_orphan_dir_on_missing(&err, object) && self.purge_orphan_dir_object(bucket, object).await {
                        return Ok(ObjectInfo {
                            bucket: bucket.to_owned(),
                            name: decode_dir_object(object),
                            ..Default::default()
                        });
                    }
                    return Err(err);
                }
            }
        }

        let exact_delete = requires_rebalance_delete_admission(&opts);
        if !creates_latest_marker && let Some(state) = store_delete_object_lock_state(bucket, &opts) {
            for pool in &self.pools {
                if self.is_suspended(pool.pool_idx).await || (!exact_delete && self.is_pool_rebalancing(pool.pool_idx).await) {
                    self.check_skipped_delete_pool(pool, bucket, object, &opts, Some(state))
                        .await?;
                }
            }
        }

        let mut sources = Vec::new();
        let existing_pool_info = if creates_latest_marker {
            self.get_pool_info_for_delete_marker(bucket, object, &gopts).await
        } else if exact_delete {
            // A worker publishes the target before cleaning up the source,
            // potentially in different physical lock domains. Prove source
            // absence first, then locate the targets under the store write lock.
            let mut pending = self.unchecked_delete_sources(&sources).await;
            loop {
                if !pending.is_empty() && !opts.no_lock {
                    // Undo-delete normally defers locking until target dispatch.
                    // Source admission also needs the fixed namespace lock.
                    _object_lock_guard = self
                        .acquire_object_write_lock_if_needed("delete_object", bucket, object, &mut opts)
                        .await?;
                }
                let state = store_delete_object_lock_state(bucket, &opts);
                let mut blocked = false;
                for idx in pending {
                    sources.push(idx);
                    // Check every source for WORM before reporting SlowDown.
                    blocked |= self
                        .check_skipped_delete_pool(&self.pools[idx], bucket, object, &opts, state)
                        .await?;
                }
                if blocked {
                    return Err(StorageError::SlowDown);
                }
                let result = self.get_pool_info_for_exact_delete(bucket, object, &gopts, &sources).await;
                pending = self.unchecked_delete_sources(&sources).await;
                if pending.is_empty() {
                    break result;
                }
            }
        } else {
            self.get_pool_info_existing_with_opts(bucket, object, &gopts).await
        };
        let (mut pinfo, errs) = match existing_pool_info {
            Ok(res) => res,
            Err(err) if is_err_read_quorum(&err) => return Err(StorageError::ErasureWriteQuorum),
            Err(err) if is_err_object_not_found(&err) && should_create_delete_marker_for_missing_object(&opts) => {
                let target_pool_idx = self.get_pool_idx_no_lock(bucket, object, 0).await?;
                let pool = self.pools[target_pool_idx].clone();
                let mut obj = self
                    .run_external_decommission_capacity_object_mutation(
                        target_pool_idx,
                        bucket,
                        object,
                        object,
                        opts,
                        |opts| async move { pool.delete_object(bucket, object, opts).await },
                    )
                    .await?;
                #[cfg(test)]
                pause_versioned_delete_marker_after_commit(bucket, object).await;
                obj.name = decode_dir_object(object);
                return Ok(obj);
            }
            Err(err) => {
                // A directory miss may still require an all-pool orphan purge.
                // Acknowledge it only when no rebalance source must be skipped.
                if !sources.is_empty() && should_purge_orphan_dir_on_missing(&err, object) {
                    return Err(StorageError::SlowDown);
                }
                if (is_err_object_not_found(&err) || is_err_version_not_found(&err))
                    && (opts.version_id.is_some() || (!opts.versioned && !opts.version_suspended))
                    && opts.http_preconditions.is_none()
                    && !opts.replication_request
                {
                    let mut reclaimed = None;
                    for pool in &self.pools {
                        if sources.contains(&pool.pool_idx) {
                            continue;
                        }
                        if self.is_suspended(pool.pool_idx).await {
                            return Err(StorageError::SlowDown);
                        }
                        let pool_idx = pool.pool_idx;
                        let pool = pool.clone();
                        match self
                            .run_external_decommission_capacity_object_delete(
                                pool_idx,
                                bucket,
                                object,
                                object,
                                opts.clone(),
                                |opts| async move { pool.delete_object(bucket, object, opts).await },
                            )
                            .await
                        {
                            Ok(result) => reclaimed = Some(result),
                            Err(missing) if is_err_object_not_found(&missing) || is_err_version_not_found(&missing) => {}
                            Err(error) => return Err(error),
                        }
                    }
                    if let Some(mut result) = reclaimed {
                        result.bucket = bucket.to_owned();
                        result.name = decode_dir_object(object);
                        return Ok(result);
                    }
                }
                // A folder key (`prefix/`) with no object metadata may still exist on
                // disk as an orphan empty-directory tree (issue #4189): listings show
                // it as a common prefix, but no regular delete path can remove it.
                // Purge the orphan tree so folder deletes actually take effect.
                if should_purge_orphan_dir_on_missing(&err, object) && self.purge_orphan_dir_object(bucket, object).await {
                    return Ok(ObjectInfo {
                        bucket: bucket.to_owned(),
                        name: decode_dir_object(object),
                        ..Default::default()
                    });
                }
                return Err(err);
            }
        };

        if creates_latest_marker && self.is_suspended(pinfo.index).await {
            let has_active_reservation = self
                .pool_meta
                .read()
                .await
                .has_active_decommission_capacity_reservation(pinfo.index);
            if has_active_reservation {
                pinfo.index = self.get_pool_idx_no_lock(bucket, object, 0).await?;
            }
        }

        if pinfo.object_info.delete_marker && opts.version_id.is_none() && !creates_latest_marker {
            pinfo.object_info.name = decode_dir_object(object);
            return Ok(pinfo.object_info);
        }

        if opts.data_movement && opts.src_pool_idx == pinfo.index {
            return Err(StorageError::DataMovementOverwriteErr(
                bucket.to_owned(),
                object.to_owned(),
                opts.version_id.unwrap_or_default(),
            ));
        }

        if should_delete_from_all_pools(&opts, errs.len()) {
            let mut obj = self
                .delete_object_from_all_pools(bucket, object, &opts, &pinfo.object_info, errs)
                .await?;
            obj.name = decode_dir_object(object);
            return Ok(obj);
        }

        for pool in self.pools.iter() {
            if creates_latest_marker && pool.pool_idx != pinfo.index {
                continue;
            }
            if self.is_suspended(pool.pool_idx).await
                || sources.contains(&pool.pool_idx)
                || (!exact_delete && self.is_pool_rebalancing(pool.pool_idx).await)
            {
                if creates_latest_marker {
                    return Err(StorageError::SlowDown);
                }
                continue;
            }

            let pool_idx = pool.pool_idx;
            let pool = pool.clone();
            match self
                .run_external_decommission_capacity_object_delete(
                    pool_idx,
                    bucket,
                    object,
                    object,
                    opts.clone(),
                    |opts| async move { pool.delete_object(bucket, object, opts).await },
                )
                .await
            {
                Ok(res) => {
                    #[cfg(test)]
                    pause_versioned_delete_marker_after_commit(bucket, object).await;
                    let mut obj = res;
                    obj.name = decode_dir_object(object);
                    return Ok(obj);
                }
                Err(err) => {
                    if creates_latest_marker || (!is_err_object_not_found(&err) && !is_err_version_not_found(&err)) {
                        return Err(err);
                    }
                }
            }
        }

        if let Some(ver) = opts.version_id {
            return Err(StorageError::VersionNotFound(bucket.to_owned(), object.to_owned(), ver));
        }

        Err(StorageError::ObjectNotFound(bucket.to_owned(), object.to_owned()))
    }

    #[instrument(level = "trace", skip(self, objects, opts))]
    pub(super) async fn handle_delete_objects(
        &self,
        bucket: &str,
        objects: Vec<ObjectToDelete>,
        opts: ObjectOptions,
    ) -> (Vec<DeletedObject>, Vec<Option<Error>>) {
        self.handle_delete_objects_with_journal(bucket, objects, opts, None).await
    }

    pub(super) async fn handle_delete_objects_with_journal(
        &self,
        bucket: &str,
        objects: Vec<ObjectToDelete>,
        opts: ObjectOptions,
        tier_journal_api: Option<Arc<ECStore>>,
    ) -> (Vec<DeletedObject>, Vec<Option<Error>>) {
        let (deleted, errors, _) = self
            .handle_delete_objects_with_journal_and_accounting(bucket, objects, opts, tier_journal_api)
            .await;
        (deleted, errors)
    }

    pub(super) async fn handle_delete_objects_with_journal_and_accounting(
        &self,
        bucket: &str,
        objects: Vec<ObjectToDelete>,
        opts: ObjectOptions,
        tier_journal_api: Option<Arc<ECStore>>,
    ) -> (Vec<DeletedObject>, Vec<Option<Error>>, Vec<Option<DeleteAccounting>>) {
        self.handle_delete_objects_with_journal_and_accounting_with_guard(bucket, objects, opts, tier_journal_api, None)
            .await
    }

    fn handle_delete_objects_with_journal_and_accounting_with_guard<'a>(
        &'a self,
        bucket: &'a str,
        objects: Vec<ObjectToDelete>,
        opts: ObjectOptions,
        tier_journal_api: Option<Arc<ECStore>>,
        lifecycle_owner: Option<Arc<BucketIncarnationFenceGuard>>,
    ) -> futures::future::BoxFuture<'a, DeleteObjectsJournalResult> {
        Box::pin(async move {
            let count = objects.len();
            let mut deleted = vec![DeletedObject::default(); count];
            let mut errors: Vec<Option<Error>> = (0..count).map(|_| None).collect();
            let mut accounting = vec![None; count];
            let mut valid_objects = Vec::with_capacity(count);
            let mut valid_indices = Vec::with_capacity(count);
            // Validate the literal key before encoding it or taking locks. A
            // dot-segment key must never reach filesystem path resolution.
            for (index, object) in objects.into_iter().enumerate() {
                match check_del_obj_args(bucket, &object.object_name) {
                    Ok(()) => {
                        valid_indices.push(index);
                        valid_objects.push(object);
                    }
                    Err(err) => errors[index] = Some(err),
                }
            }
            if valid_objects.is_empty() {
                return (deleted, errors, accounting);
            }
            let mut opts = opts;
            if opts.delete_recovery_work_budget.is_none() {
                // Reservations are taken up front per disk, so size the request
                // budget for every drive the delete can fan out to.
                let disks = self.pools.iter().map(|pool| pool.set_count * pool.set_drive_count).sum();
                opts.delete_recovery_work_budget = Some(Arc::new(crate::object_api::DeleteRecoveryWorkBudget::for_disks(disks)));
            }
            let receipt_sink = install_tier_free_version_receipt_sink(&mut opts);
            let (valid_deleted, valid_errors, valid_accounting) = self
                .handle_delete_objects_with_journal_and_accounting_inner(
                    bucket,
                    valid_objects,
                    opts,
                    tier_journal_api,
                    lifecycle_owner,
                )
                .await;
            enqueue_recorded_tier_free_versions(self, receipt_sink).await;
            for (index, ((object, error), receipt)) in valid_indices
                .into_iter()
                .zip(valid_deleted.into_iter().zip(valid_errors).zip(valid_accounting))
            {
                deleted[index] = object;
                errors[index] = error;
                accounting[index] = receipt;
            }
            (deleted, errors, accounting)
        })
    }

    /// Each phase owns separate disk transactions, receipts, and rollback.
    /// The caller retains the batch namespace locks across both phases.
    async fn run_batch_delete_phase(
        &self,
        bucket: &str,
        objects: &[ObjectToDelete],
        opts: &ObjectOptions,
        plan: BatchDeletePhasePlan<'_>,
    ) -> (Vec<DeletedObject>, Vec<Option<Error>>, Vec<Option<DeleteAccounting>>) {
        let BatchDeletePhasePlan {
            indices,
            mut pool_generations,
            marker_targets: conditional_marker_targets,
        } = plan;
        debug_assert!(indices.windows(2).all(|pair| pair[0] < pair[1]));
        let mut del_objects = vec![DeletedObject::default(); objects.len()];
        let mut del_errs = vec![None; objects.len()];
        let mut accounting = vec![None; objects.len()];
        let delete_config_snapshot = opts
            .delete_replication_config_snapshot
            .as_deref()
            .expect("batch delete replication config snapshot should be loaded");
        let mut routes = vec![BatchDeleteRoute::Inactive; objects.len()];
        let mut has_markers = false;
        let mut pending_markers = 0;
        for &idx in indices {
            let object = &objects[idx];
            if !batch_delete_creates_latest_marker(object, delete_config_snapshot) {
                routes[idx] = BatchDeleteRoute::AllPools;
                continue;
            }
            has_markers = true;
            // Rebalancing cannot replace the owner used to admit a conditional delete.
            if let Some(&pool_idx) = conditional_marker_targets.get(&object.object_name) {
                routes[idx] = BatchDeleteRoute::Marker(pool_idx);
            } else {
                routes[idx] = BatchDeleteRoute::PendingMarker;
                pending_markers += 1;
            }
        }
        if pending_markers != 0 {
            const BATCH_DELETE_MARKER_LOOKUP_CONCURRENCY: usize = 64;
            let lookups = indices
                .iter()
                .copied()
                .filter(|&idx| matches!(routes[idx], BatchDeleteRoute::PendingMarker))
                // Bound stream size hint by the unresolved markers.
                .take(pending_markers)
                .map(|idx| async move {
                    (
                        idx,
                        self.get_pool_idx_no_lock_with_budget(
                            bucket,
                            &objects[idx].object_name,
                            0,
                            opts.bulk_delete_io_budget.clone(),
                        )
                        .await,
                    )
                });
            let lookup_results = futures::stream::iter(lookups)
                .buffer_unordered(BATCH_DELETE_MARKER_LOOKUP_CONCURRENCY)
                .collect::<Vec<_>>()
                .await;
            for (idx, result) in lookup_results {
                routes[idx] = match result {
                    Ok(pool_idx) => BatchDeleteRoute::Marker(pool_idx),
                    Err(err) => {
                        del_errs[idx] = Some(err);
                        BatchDeleteRoute::Inactive
                    }
                };
            }
        }

        let _capacity_fence = if !self.single_pool() && has_markers {
            // Only marker destinations can grow. Other pools participate in
            // exact deletion under the same metadata read fence and must not
            // be treated as publication targets merely because they retire.
            let mut target_pool_indices = indices
                .iter()
                .filter_map(|&idx| match routes[idx] {
                    BatchDeleteRoute::Marker(pool_idx) => Some(pool_idx),
                    _ => None,
                })
                .collect::<Vec<_>>();
            target_pool_indices.sort_unstable();
            target_pool_indices.dedup();
            match self
                .acquire_external_decommission_capacity_fence(&target_pool_indices, DecommissionCapacityAdmission::BatchDelete)
                .await
            {
                Ok(fence) => Some(fence),
                Err(err) => {
                    let (mut deleted, errors, receipts) = return_batch_delete_lock_error_with_accounting(objects, err);
                    for (result, object) in deleted.iter_mut().zip(objects) {
                        result.object_name.clone_from(&object.object_name);
                    }
                    return (deleted, errors, receipts);
                }
            }
        } else {
            None
        };

        // Finish source admission for the entire phase before starting any
        // pool mutation. Each iteration adds at least one previously unchecked
        // pool, including sources that started while earlier reads were in flight.
        let mut sources = Vec::new();
        loop {
            let pending = self.unchecked_delete_sources(&sources).await;
            if pending.is_empty() {
                break;
            }
            for pool_idx in pending {
                sources.push(pool_idx);
                let pool = &self.pools[pool_idx];
                let guarded_generations = pool_generations.get(&pool_idx);
                let checks = indices
                    .iter()
                    .copied()
                    .filter(|&idx| {
                        !matches!(routes[idx], BatchDeleteRoute::Inactive)
                            && matches!(del_errs[idx], None | Some(StorageError::SlowDown))
                            && !guarded_generations.is_some_and(|generations| generations.contains_key(&objects[idx].object_name))
                    })
                    .map(|idx| async move {
                        let object = &objects[idx];
                        let decoded_name = decode_dir_object(&object.object_name);
                        let (versioned, version_suspended) =
                            delete_config_snapshot.versioning_config().delete_state(&decoded_name);
                        let mut item_opts = opts.clone();
                        item_opts.versioned = versioned;
                        item_opts.version_suspended = version_suspended;
                        item_opts.version_id = object.version_id.map(|version| version.to_string());
                        item_opts.http_preconditions = None;
                        let state = store_delete_object_lock_state(bucket, &item_opts);
                        let exact_delete = requires_rebalance_delete_admission(&item_opts);
                        if !exact_delete && state.is_none() {
                            return (idx, Ok(()));
                        }
                        let result = match self
                            .check_skipped_delete_pool(pool, bucket, &object.object_name, &item_opts, state)
                            .await
                        {
                            Ok(true) if exact_delete => Err(StorageError::SlowDown),
                            Ok(_) => Ok(()),
                            Err(err) => Err(err),
                        };
                        (idx, result)
                    });
                let results = futures::stream::iter(checks)
                    .buffer_unordered(crate::object_api::BULK_DELETE_SOURCE_READS)
                    .collect::<Vec<_>>()
                    .await;
                for (idx, result) in results {
                    if let Err(err) = result {
                        let object = &objects[idx];
                        del_objects[idx] = DeletedObject {
                            object_name: object.object_name.clone(),
                            version_id: object.version_id,
                            ..Default::default()
                        };
                        del_errs[idx] = Some(err);
                    }
                }
            }
        }

        let mut futures = Vec::with_capacity(self.pools.len());
        for pool in self.pools.iter() {
            let rebalancing = sources.contains(&pool.pool_idx);
            let guarded_generations = pool_generations.get(&pool.pool_idx);
            if rebalancing && guarded_generations.is_none() {
                continue;
            }

            let (object_indices, pool_objects): (Vec<_>, Vec<_>) = indices
                .iter()
                .map(|&idx| (idx, &objects[idx]))
                .filter(|(idx, object)| {
                    del_errs[*idx].is_none()
                        && routes[*idx].targets(pool.pool_idx)
                        // A newly rebalancing pool still owes every admitted
                        // conditional key its guarded mutation. Ordinary exact
                        // deletes have already proven absence on each source.
                        && (!rebalancing || guarded_generations.is_some_and(|generations| generations.contains_key(&object.object_name)))
                })
                .map(|(idx, object)| (idx, object.clone()))
                .unzip();
            if pool_objects.is_empty() {
                continue;
            }

            let mut pool_opts = (*opts).clone();
            pool_opts.conditional_delete_generations = pool_generations.remove(&pool.pool_idx).map(Arc::new);
            futures.push(async move {
                #[cfg(test)]
                let pool_object_names = pool_objects
                    .iter()
                    .map(|object| object.object_name.clone())
                    .collect::<Vec<_>>();
                let result = pool.delete_objects_with_accounting(bucket, pool_objects, pool_opts).await;
                #[cfg(test)]
                let result = {
                    let mut result = result;
                    let (deleted, errors, _) = &mut result;
                    inject_batch_delete_pool_errors(bucket, pool.pool_idx, &pool_object_names, deleted, errors);
                    result
                };
                (object_indices, result)
            });
        }

        let mut selected: Vec<_> = del_errs
            .iter()
            .map(|error| error.as_ref().map(|_| BatchDeleteOutcome::Failed))
            .collect();
        for (object_indices, (pool_deleted, pool_errors, pool_accounting)) in join_all(futures).await {
            debug_assert_eq!(object_indices.len(), pool_deleted.len());
            debug_assert_eq!(object_indices.len(), pool_errors.len());
            let mut pool_accounting = pool_accounting.into_iter();
            for (idx, (deleted, error)) in object_indices.into_iter().zip(pool_deleted.into_iter().zip(pool_errors)) {
                apply_batch_delete_pool_result(&mut selected[idx], &mut del_objects[idx], &mut del_errs[idx], deleted, error);
                // Accounting follows the last pool that attempted this index.
                accounting[idx] = pool_accounting.next().flatten();
            }
        }

        for &idx in indices {
            if matches!(routes[idx], BatchDeleteRoute::Marker(_)) && selected[idx].is_none() {
                // The marker destination can start rebalancing after routing.
                // No pool accepted this write, so a miss would falsely acknowledge it.
                del_objects[idx] = DeletedObject {
                    object_name: objects[idx].object_name.clone(),
                    version_id: objects[idx].version_id,
                    ..Default::default()
                };
                del_errs[idx] = Some(StorageError::SlowDown);
            }
        }

        (del_objects, del_errs, accounting)
    }

    /// Lightweight local-cache check for whether any pool is currently suspended,
    /// decommissioning, or actively rebalancing. Never acquires distributed locks,
    /// avoiding lock-order inversion across bulk-delete windows.
    async fn has_active_decommission_or_rebalance(&self) -> bool {
        {
            let pool_meta = self.pool_meta.read().await;
            if crate::core::pools::pool_meta_has_active_decommission(&pool_meta)
                || (0..pool_meta.pools.len()).any(|idx| pool_meta.is_suspended(idx))
            {
                return true;
            }
        }
        let rebalance_meta = self.rebalance_meta.read().await;
        rebalance_meta.as_ref().is_some_and(|meta| {
            meta.stopped_at.is_none()
                && meta
                    .pool_stats
                    .iter()
                    .any(|stat| stat.participating && stat.info.status == crate::services::rebalance::RebalStatus::Started)
        })
    }

    async fn should_window_bulk_delete(
        &self,
        bucket: &str,
        objects: &[ObjectToDelete],
        opts: &ObjectOptions,
        config: &DeleteReplicationConfigSnapshot,
    ) -> bool {
        !(objects.len() <= BULK_DELETE_MIN_WINDOW_KEYS
            || opts.no_lock
            || is_meta_bucketname(bucket)
            || objects.iter().any(|object| object.delete_condition.is_some())
            || (!self.single_pool()
                && objects
                    .iter()
                    .any(|object| batch_delete_creates_latest_marker(object, config))
                && self.has_active_decommission_or_rebalance().await))
    }

    async fn handle_delete_objects_with_journal_and_accounting_inner(
        &self,
        bucket: &str,
        objects: Vec<ObjectToDelete>,
        opts: ObjectOptions,
        tier_journal_api: Option<Arc<ECStore>>,
        lifecycle_owner: Option<Arc<BucketIncarnationFenceGuard>>,
    ) -> (Vec<DeletedObject>, Vec<Option<Error>>, Vec<Option<DeleteAccounting>>) {
        // encode object name
        let objects: Vec<ObjectToDelete> = objects
            .into_iter()
            .map(|mut v| {
                v.object_name = encode_dir_object(v.object_name.as_str());
                v
            })
            .collect();

        let mut opts = opts;
        opts.conditional_delete_generations = None;
        opts.tier_delete_journal_api = tier_journal_api;
        // Lock order: lifecycle (owned or borrowed), metadata, then data objects.
        // A borrowed guard must not queue another reader behind a lifecycle writer.
        let mut borrowed_lifecycle_guard = None;
        let _bucket_lifecycle_guard = if let Some(guard) = lifecycle_owner {
            if let Err(error) = self.validate_bucket_incarnation_fence(&guard, bucket) {
                return return_batch_delete_lock_error_with_accounting(&objects, error);
            }
            guard.attach_to_object_options(&mut opts);
            let guard = Arc::new(guard);
            opts.delete_mutation_owner = Some(Arc::new((opts.delete_mutation_owner.take(), Arc::clone(&guard))));
            borrowed_lifecycle_guard = Some(guard);
            None
        } else if is_meta_bucketname(bucket) {
            None
        } else {
            match self.acquire_bucket_lifecycle_read_lock(bucket).await {
                Ok(guard) => Some(Arc::new(guard)),
                Err(err) => return return_batch_delete_lock_error_with_accounting(objects.as_slice(), err),
            }
        };
        if let Some(guard) = _bucket_lifecycle_guard.as_ref() {
            opts.add_bucket_lifecycle_lock_guard(guard);
            opts.delete_mutation_owner = Some(Arc::new((opts.delete_mutation_owner.take(), guard.clone())));
        }
        if opts.delete_replication_config_snapshot.is_none() {
            match ReplicationObjectBridge::delete_request_config_in(&self.ctx, bucket).await {
                Ok(snapshot) => opts.delete_replication_config_snapshot = Some(Arc::new(snapshot)),
                Err(err) => {
                    return return_batch_delete_lock_error_with_accounting(&objects, err);
                }
            }
        }
        if !is_meta_bucketname(bucket)
            && let Err(err) = get_cached_bucket_incarnation_id_in(&self.ctx, bucket).await
        {
            return return_batch_delete_lock_error_with_accounting(objects.as_slice(), err);
        }
        let _object_lock_metadata_guard = if is_meta_bucketname(bucket) {
            None
        } else {
            Some(Arc::new(
                match acquire_bucket_metadata_transaction_read_lock_in(&self.ctx, bucket).await {
                    Ok(guard) => guard,
                    Err(err) => return return_batch_delete_lock_error_with_accounting(objects.as_slice(), err),
                },
            ))
        };
        if let Some(guard) = _object_lock_metadata_guard.as_ref() {
            opts.add_namespace_lock_guard(guard);
        }
        let current_bucket_incarnation_id = if let Some(metadata_guard) = _object_lock_metadata_guard.as_ref() {
            let lifecycle_guard_ref = _bucket_lifecycle_guard.as_deref().or_else(|| {
                borrowed_lifecycle_guard
                    .as_deref()
                    .and_then(|guard| guard.namespace_lock_guard())
            });
            let guard_ref = lifecycle_guard_ref.unwrap_or_else(|| metadata_guard.as_ref());
            let fence = lifecycle_guard_ref
                .and_then(|lifecycle_guard| BucketAuthorityFence::from_guards(bucket, lifecycle_guard, metadata_guard));
            let (state, incarnation_id, config_revision) = match get_delete_config_from_disk_in(
                &self.ctx,
                bucket,
                Some(guard_ref),
                fence.as_ref(),
                opts.lifecycle_expiry_policy.as_ref(),
            )
            .await
            {
                Ok(snapshot) => snapshot,
                Err(err) => return return_batch_delete_lock_error_with_accounting(objects.as_slice(), err),
            };
            opts.object_lock_config_snapshot = Some(Arc::new(ObjectLockConfigSnapshot::for_store_bucket_under_lifecycle_fence(
                self.id,
                bucket,
                incarnation_id,
                config_revision,
                state,
                opts.bucket_lifecycle_lock_fence
                    .clone()
                    .unwrap_or_else(NamespaceLockFence::new),
                Arc::clone(metadata_guard),
            )));
            Some(incarnation_id)
        } else {
            None
        };
        if let (Some(expected), Some(current)) = (opts.expected_bucket_incarnation_id, current_bucket_incarnation_id)
            && expected != current
        {
            return return_batch_delete_lock_error_with_accounting(
                objects.as_slice(),
                StorageError::BucketNotFound(bucket.to_string()),
            );
        }
        if opts.expected_bucket_incarnation_id.is_none() {
            opts.expected_bucket_incarnation_id = current_bucket_incarnation_id;
        }
        #[cfg(any(test, feature = "test-util"))]
        if current_bucket_incarnation_id.is_some() {
            pause_delete_after_object_lock_snapshot(bucket).await;
        }
        // A conditional request preflights all relevant peers before its first mutation.
        // Multi-pool marker creation also admits all selected destinations together while
        // any pool is suspended, decommissioning, or rebalancing; on healthy clusters,
        // each window runs its own capacity fence in the existing lock order.
        // Keep those request-wide decisions and caller-owned lock scopes intact.
        let config = opts
            .delete_replication_config_snapshot
            .as_deref()
            .expect("delete config installed");
        let distributed = self.ctx.is_dist_erasure().await;
        if !self.should_window_bulk_delete(bucket, &objects, &opts, config).await {
            return self.delete_batch_under_bucket_guards(bucket, objects, opts).await;
        }

        if distributed
            && self.single_pool()
            && self.pools[0].disk_set.len() == 1
            && !opts.replication_request
            && !opts.data_movement
            && can_share_delete_source_wave(&objects, config)
        {
            // DeleteSource metadata batching also depends on the window I/O budget.
            opts.bulk_delete_io_budget.get_or_insert_with(Arc::default);
            return self.delete_batch_under_bucket_guards(bucket, objects, opts).await;
        }

        let len = objects.len();
        let mut deleted = vec![DeletedObject::default(); len];
        let mut errors = vec![None; len];
        let mut accounting = vec![None; len];
        // Bucket lifecycle/configuration fences, the recovery work budget and the tier
        // receipt sink are shared by the request. Each window adds its own key guards.
        // An inactive window owns no key locks; refill work only after an active window
        // finishes so distributed batches keep lock hold times bounded.
        let distributed_max_window_keys = BULK_DELETE_DISTRIBUTED_MAX_WINDOW_KEYS
            .saturating_mul(self.pools.len().max(1))
            .min(BULK_DELETE_DISTRIBUTED_MULTI_POOL_MAX_WINDOW_KEYS);
        let windows = delete_lock_windows_with_max_keys(objects, distributed, distributed_max_window_keys);
        if windows.len() > 1 {
            opts.bulk_delete_io_budget = Some(Arc::default());
        }
        use tracing::Instrument as _;
        static NEXT_BATCH: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        let batch_id = tracing::enabled!(target: crate::api::diagnostic::DELETE_TIMING_TARGET, tracing::Level::TRACE)
            .then(|| NEXT_BATCH.fetch_add(1, std::sync::atomic::Ordering::Relaxed));
        let mut windows = futures::stream::iter(windows.into_iter().enumerate())
            .map(|(window_index, window)| {
                let opts = opts.clone();
                async move {
                    let (indices, entries): (Vec<_>, Vec<_>) = window.into_iter().unzip();
                    let span =
                        tracing::trace_span!(target: crate::api::diagnostic::DELETE_TIMING_TARGET, "delete_window", batch_id, window_index);
                    (
                        indices,
                        self.delete_batch_under_bucket_guards(bucket, entries, opts)
                            .instrument(span)
                            .await,
                    )
                }
            })
            .buffer_unordered(if distributed { 2 } else { BULK_DELETE_MAX_WINDOWS });
        while let Some((indices, (results, failures, receipts))) = windows.next().await {
            for (i, ((result, failure), receipt)) in indices.into_iter().zip(results.into_iter().zip(failures).zip(receipts)) {
                deleted[i] = result;
                errors[i] = failure;
                accounting[i] = receipt;
            }
        }
        (deleted, errors, accounting)
    }

    async fn delete_batch_under_bucket_guards(
        &self,
        bucket: &str,
        mut objects: Vec<ObjectToDelete>,
        mut opts: ObjectOptions,
    ) -> (Vec<DeletedObject>, Vec<Option<Error>>, Vec<Option<DeleteAccounting>>) {
        let mut del_objects = vec![DeletedObject::default(); objects.len()];
        let mut del_errs = vec![None; objects.len()];
        let mut accounting = vec![None; objects.len()];
        let (object_lock_guards, object_lock_failures) =
            match self.acquire_delete_objects_write_locks(bucket, &objects, &mut opts).await {
                Ok(result) => result,
                Err(err) => return return_batch_delete_lock_error_with_accounting(objects.as_slice(), err),
            };
        // Lock outcomes are per key: a locked-out key fails alone and the rest
        // of the batch proceeds, matching the set layer's per-key lock errors.
        if !object_lock_failures.is_empty() {
            for (index, object) in objects.iter().enumerate() {
                let identity = rustfs_utils::path::object_name_disk_identity(&object.object_name);
                if let Some(error) = object_lock_failures.get(identity.as_ref()) {
                    del_errs[index] = Some(error.clone());
                }
            }
        }
        let _object_lock_guards = Arc::new(object_lock_guards);
        opts.delete_mutation_owner = Some(Arc::new((opts.delete_mutation_owner.take(), _object_lock_guards.clone())));
        #[cfg(any(test, feature = "test-util"))]
        if !_object_lock_guards.is_empty() {
            notify_delete_namespace_acquired(bucket);
        }

        let requested_conditions = objects
            .iter()
            .map(|object| object.delete_condition.is_some())
            .collect::<Vec<_>>();
        let has_conditions = requested_conditions.iter().any(|condition| *condition);
        let mut pool_generations: HashMap<usize, HashMap<String, CurrentDeleteGeneration>> = HashMap::new();
        let mut conditional_marker_targets = HashMap::new();
        let mut representatives: Vec<usize> = (0..objects.len()).collect();
        let mut admitted_conditions = vec![false; objects.len()];
        if has_conditions {
            let rebalancing = !self.unchecked_delete_sources(&[]).await.is_empty();
            let mut conditional_names = Vec::with_capacity(objects.len());
            for (idx, object) in objects.iter().enumerate() {
                if let Some(condition) = object.delete_condition.as_ref() {
                    if self.ctx.lock_manager().is_disabled() || object.version_id.is_some() || condition.validate().is_err() {
                        del_errs[idx] = Some(StorageError::InvalidArgument(
                            bucket.to_owned(),
                            object.object_name.clone(),
                            "conditional batch delete requires a valid current-object condition and namespace locking".to_owned(),
                        ));
                    } else if rebalancing {
                        del_errs[idx] = Some(StorageError::SlowDown);
                    } else {
                        conditional_names.push(object.object_name.clone());
                    }
                }
            }
            conditional_names.sort_unstable();
            conditional_names.dedup();
            let snapshots = futures::stream::iter(conditional_names.into_iter().map(|object| {
                let opts = &opts;
                async move {
                    let snapshot = self.conditional_delete_snapshot(bucket, &object, opts).await;
                    (object, snapshot)
                }
            }))
            .buffer_unordered(CONDITIONAL_DELETE_SNAPSHOT_CONCURRENCY)
            .collect::<HashMap<_, _>>()
            .await;

            for (idx, object) in objects.iter_mut().enumerate() {
                if object.delete_condition.is_none() || del_errs[idx].is_some() {
                    continue;
                }
                let snapshot = snapshots
                    .get(&object.object_name)
                    .expect("each valid conditional key was included in the bounded snapshot pass");
                let result = match snapshot {
                    Ok(snapshot) => check_batch_delete_condition(object, snapshot, bucket),
                    Err(error) => Err(error.clone()),
                };
                if let Err(error) = result {
                    del_errs[idx] = Some(error);
                    continue;
                }
                let snapshot = snapshot.as_ref().expect("condition admission requires a resolved snapshot");
                if !conditional_marker_targets.contains_key(&object.object_name) {
                    conditional_marker_targets.insert(object.object_name.clone(), snapshot.current_pool_idx);
                }
                for (pool_idx, generation) in &snapshot.pool_generations {
                    let generations = pool_generations.entry(*pool_idx).or_default();
                    if !generations.contains_key(&object.object_name) {
                        generations.insert(object.object_name.clone(), generation.clone());
                    }
                }
                // The condition has been consumed once, against the global
                // current object; disks receive only their local generation.
                admitted_conditions[idx] = true;
                object.delete_condition = None;
            }

            // All relevant peers are checked before marker selection, capacity
            // admission, or any destructive work, even in a mixed batch.
            let mut probe_sets = Vec::new();
            for (pool_idx, generations) in &pool_generations {
                let pool = &self.pools[*pool_idx];
                let mut checked_sets = HashSet::new();
                for object in generations.keys() {
                    let set = pool.get_disks_by_key(object);
                    if checked_sets.insert(set.set_index) {
                        probe_sets.push(set);
                    }
                }
            }
            let preflight = futures::stream::iter(probe_sets.into_iter().map(|set| async move {
                #[cfg(test)]
                await_conditional_capability_set_probe_gate(bucket).await?;
                set.preflight_guarded_delete_versions().await
            }))
            .buffer_unordered(CONDITIONAL_DELETE_CAPABILITY_SET_CONCURRENCY)
            .try_collect::<Vec<_>>()
            .await;
            // Every selected set must succeed before conditional mutation.
            // These probes are read-only: the first error can safely cancel
            // pending work instead of holding namespace locks for its timeout.
            if let Err(error) = preflight {
                for (idx, admitted) in admitted_conditions.iter().enumerate() {
                    if *admitted {
                        del_errs[idx] = Some(error.clone());
                    }
                }
                pool_generations.clear();
                conditional_marker_targets.clear();
            }
        }

        #[cfg(test)]
        inject_conditional_delete_post_admission_mutations(self, bucket).await;

        // Rows with their own generation, replication decision or request-level
        // precondition must complete their own admission against the stored object.
        let can_share_result = |object: &ObjectToDelete| {
            object.expected_identity.is_none()
                && !object.synthetic_version_id
                && object.delete_marker_replication_status.is_none()
                && object.version_purge_status.is_none()
                && object.version_purge_statuses.is_none()
                && object.replicate_decision_str.is_none()
                && !opts.replication_request
                && !opts.data_movement
                && opts.http_preconditions.is_none()
        };

        if !has_conditions {
            let mut unconditional_actions = HashMap::with_capacity(objects.len());
            let mut indices = Vec::with_capacity(objects.len());
            for (idx, object) in objects.iter().enumerate() {
                if del_errs[idx].is_some() {
                    continue;
                }
                if can_share_result(object) {
                    // Coalesce identical ordinary `(object_name, version_id)` rows so
                    // duplicate versionless deletes share one durable marker or bounded
                    // absence check instead of multiplying disk work across duplicates.
                    let representative = *unconditional_actions.entry(batch_delete_action_key(object)).or_insert(idx);
                    if representative != idx {
                        representatives[idx] = representative;
                        continue;
                    }
                }
                indices.push(idx);
            }
            if !indices.is_empty() {
                let (mut phase_deleted, mut phase_errors, mut phase_accounting) = self
                    .run_batch_delete_phase(
                        bucket,
                        &objects,
                        &opts,
                        BatchDeletePhasePlan {
                            indices: &indices,
                            pool_generations,
                            marker_targets: &conditional_marker_targets,
                        },
                    )
                    .await;
                for idx in indices {
                    del_objects[idx] = std::mem::take(&mut phase_deleted[idx]);
                    del_errs[idx] = phase_errors[idx].take();
                    accounting[idx] = phase_accounting[idx].take();
                }
            }
        } else {
            let mut conditional_actions = HashMap::with_capacity(objects.len());
            let mut conditional_indices = Vec::with_capacity(objects.len());
            for (idx, object) in objects.iter().enumerate() {
                if admitted_conditions[idx] && del_errs[idx].is_none() {
                    if !can_share_result(object) {
                        conditional_indices.push(idx);
                        continue;
                    }
                    let representative = *conditional_actions.entry(batch_delete_action_key(object)).or_insert(idx);
                    representatives[idx] = representative;
                    if representative == idx {
                        conditional_indices.push(idx);
                    }
                }
            }
            if !conditional_indices.is_empty() {
                let (mut deleted, mut errors, mut receipts) = self
                    .run_batch_delete_phase(
                        bucket,
                        &objects,
                        &opts,
                        BatchDeletePhasePlan {
                            indices: &conditional_indices,
                            pool_generations,
                            marker_targets: &conditional_marker_targets,
                        },
                    )
                    .await;
                for idx in &conditional_indices {
                    del_objects[*idx] = std::mem::take(&mut deleted[*idx]);
                    del_errs[*idx] = errors[*idx].take();
                    accounting[*idx] = receipts[*idx].take();
                }
            }
            let successful_conditional_actions = conditional_actions
                .into_iter()
                .filter(|(_, idx)| del_errs[*idx].is_none())
                .collect::<HashMap<_, _>>();
            let mut ordinary_actions = HashMap::with_capacity(objects.len());
            let mut ordinary_indices = Vec::with_capacity(objects.len());
            for (idx, object) in objects.iter().enumerate() {
                if requested_conditions[idx] || del_errs[idx].is_some() {
                    continue;
                }
                if !can_share_result(object) {
                    ordinary_indices.push(idx);
                    continue;
                }
                let action = batch_delete_action_key(object);
                if let Some(representative) = successful_conditional_actions.get(&action) {
                    // Only a committed conditional action can satisfy its
                    // unconditional alias. A CAS failure grants no deletion.
                    representatives[idx] = *representative;
                    continue;
                }
                let representative = *ordinary_actions.entry(action).or_insert(idx);
                representatives[idx] = representative;
                if representative == idx {
                    ordinary_indices.push(idx);
                }
            }
            if !ordinary_indices.is_empty() {
                // The guarded phase has finished all rollback/receipt work.
                // These actions receive neither its CAS nor its transaction.
                let (mut deleted, mut errors, mut receipts) = self
                    .run_batch_delete_phase(
                        bucket,
                        &objects,
                        &opts,
                        BatchDeletePhasePlan {
                            indices: &ordinary_indices,
                            pool_generations: HashMap::new(),
                            marker_targets: &HashMap::new(),
                        },
                    )
                    .await;
                for idx in ordinary_indices {
                    del_objects[idx] = std::mem::take(&mut deleted[idx]);
                    del_errs[idx] = errors[idx].take();
                    accounting[idx] = receipts[idx].take();
                }
            }
        }

        for (idx, representative) in representatives.into_iter().enumerate() {
            if representative != idx {
                let mut committed = del_objects[representative].clone();
                if del_errs[representative].is_none()
                    && committed.delete_marker
                    && objects[idx].version_id.is_none()
                    && committed.coalesced_delete_marker_key.is_none()
                {
                    committed.coalesced_delete_marker_key = Some(decode_dir_object(&committed.object_name));
                }
                del_objects[idx] = committed;
                del_errs[idx] = del_errs[representative].clone();
                accounting[idx] = None;
            }
        }
        if has_conditions {
            let mut first_successes = HashMap::with_capacity(objects.len());
            for (idx, object) in objects.iter().enumerate() {
                if del_errs[idx].is_none() && can_share_result(object) {
                    let first = *first_successes.entry(batch_delete_action_key(object)).or_insert(idx);
                    if first != idx && accounting[idx].is_some() {
                        accounting[first] = accounting[idx].take();
                    }
                }
            }
        }

        #[cfg(test)]
        for (idx, object) in objects.iter().enumerate() {
            if del_errs[idx].is_none() && del_objects[idx].delete_marker {
                pause_versioned_delete_marker_after_commit(bucket, &object.object_name).await;
            }
        }

        del_objects.iter_mut().for_each(|v| {
            v.object_name = decode_dir_object(&v.object_name);
        });

        (del_objects, del_errs, accounting)

        // let mut futures = Vec::with_capacity(objects.len());

        // for obj in objects.iter() {
        //     futures.push(async move {
        //         self.internal_get_pool_info_existing_with_opts(
        //             bucket,
        //             &obj.object_name,
        //             &ObjectOptions {
        //                 no_lock: true,
        //                 ..Default::default()
        //             },
        //         )
        //         .await
        //     });
        // }

        // let results = join_all(futures).await;

        // // let mut jhs = Vec::new();
        // // let semaphore = Arc::new(Semaphore::new(num_cpus::get()));
        // // let pools = Arc::new(self.pools.clone());

        // // for obj in objects.iter() {
        // //     let (semaphore, pools, bucket, object_name, opt) = (
        // //         semaphore.clone(),
        // //         pools.clone(),
        // //         bucket.to_string(),
        // //         obj.object_name.to_string(),
        // //         ObjectOptions::default(),
        // //     );

        // //     let jh = tokio::spawn(async move {
        // //         let _permit = semaphore.acquire().await.unwrap();
        // //         self.internal_get_pool_info_existing_with_opts(pools.as_ref(), &bucket, &object_name, &opt)
        // //             .await
        // //     });
        // //     jhs.push(jh);
        // // }
        // // let mut results = Vec::new();
        // // for jh in jhs {
        // //     results.push(jh.await.unwrap());
        // // }

        // // Record the mapping pool_idx -> object index
        // let mut pool_obj_idx_map = HashMap::new();
        // let mut orig_index_map = HashMap::new();

        // for (i, res) in results.into_iter().enumerate() {
        //     match res {
        //         Ok((pinfo, _)) => {
        //             if let Some(obj) = objects.get(i) {
        //                 if pinfo.object_info.delete_marker && obj.version_id.is_none() {
        //                     del_objects[i] = DeletedObject {
        //                         delete_marker: pinfo.object_info.delete_marker,
        //                         delete_marker_version_id: pinfo.object_info.version_id.map(|v| v.to_string()),
        //                         object_name: decode_dir_object(&pinfo.object_info.name),
        //                         delete_marker_mtime: pinfo.object_info.mod_time,
        //                         ..Default::default()
        //                     };
        //                     continue;
        //                 }

        //                 if !pool_obj_idx_map.contains_key(&pinfo.index) {
        //                     pool_obj_idx_map.insert(pinfo.index, vec![obj.clone()]);
        //                 } else if let Some(val) = pool_obj_idx_map.get_mut(&pinfo.index) {
        //                     val.push(obj.clone());
        //                 }

        //                 if !orig_index_map.contains_key(&pinfo.index) {
        //                     orig_index_map.insert(pinfo.index, vec![i]);
        //                 } else if let Some(val) = orig_index_map.get_mut(&pinfo.index) {
        //                     val.push(i);
        //                 }
        //             }
        //         }
        //         Err(e) => {
        //             if !is_err_object_not_found(&e) && is_err_version_not_found(&e) {
        //                 del_errs[i] = Some(e)
        //             }

        //             if let Some(obj) = objects.get(i) {
        //                 del_objects[i] = DeletedObject {
        //                     object_name: decode_dir_object(&obj.object_name),
        //                     version_id: obj.version_id.map(|v| v.to_string()),
        //                     ..Default::default()
        //                 }
        //             }
        //         }
        //     }
        // }

        // if !pool_obj_idx_map.is_empty() {
        //     for (i, sets) in self.pools.iter().enumerate() {
        //         // Retrieve the object index for a pool idx
        //         if let Some(objs) = pool_obj_idx_map.get(&i) {
        //             // Fetch the corresponding object (should never be None)
        //             // let objs: Vec<ObjectToDelete> = obj_idxs.iter().filter_map(|&idx| objects.get(idx).cloned()).collect();

        //             if objs.is_empty() {
        //                 continue;
        //             }

        //             let (pdel_objs, perrs) = sets.delete_objects(bucket, objs.clone(), opts.clone()).await?;

        //             // Insert simultaneously (should never be None)
        //             let org_indexes = orig_index_map.get(&i).unwrap();

        //             // perrs should follow the same order as obj_idxs
        //             for (i, err) in perrs.into_iter().enumerate() {
        //                 let obj_idx = org_indexes[i];

        //                 if err.is_some() {
        //                     del_errs[obj_idx] = err;
        //                 }

        //                 let mut dobj = pdel_objs.get(i).unwrap().clone();
        //                 dobj.object_name = decode_dir_object(&dobj.object_name);

        //                 del_objects[obj_idx] = dobj;
        //             }
        //         }
        //     }
        // }

        // Ok((del_objects, del_errs))
    }

    #[instrument(level = "trace", skip(self))]
    pub(super) async fn handle_add_partial(&self, bucket: &str, object: &str, version_id: &str) -> Result<()> {
        let object = encode_dir_object(object);

        if self.single_pool() {
            let _ = self.pools[0].add_partial(bucket, object.as_str(), version_id).await;
            return Ok(());
        }

        let opts = ObjectOptions {
            version_id: Some(version_id.to_string()),
            ..Default::default()
        };
        let (_, idx) = self
            .get_latest_accessible_object_info_with_idx(bucket, object.as_str(), &writer_pool_lookup_opts(&opts, opts.no_lock))
            .await?;

        let _ = self.pools[idx].add_partial(bucket, object.as_str(), version_id).await;
        Ok(())
    }

    #[instrument(level = "trace", skip(self))]
    pub(super) async fn handle_transition_object(&self, bucket: &str, object: &str, opts: &ObjectOptions) -> Result<()> {
        let object = encode_dir_object(object);
        if self.single_pool() {
            return self.pools[0].transition_object(bucket, &object, opts).await;
        }

        let opts = transition_restore_pool_opts(opts);
        let (_, idx) = self
            .get_latest_accessible_object_info_with_idx(bucket, &object, &opts)
            .await?;

        self.pools[idx].transition_object(bucket, &object, &opts).await
    }

    #[instrument(level = "trace", skip(self))]
    pub(super) async fn handle_restore_transitioned_object(
        self: Arc<Self>,
        bucket: &str,
        object: &str,
        opts: &ObjectOptions,
    ) -> Result<()> {
        let object = encode_dir_object(object);
        let opts = transition_restore_pool_opts(opts);
        let (mut opts, _bucket_lifecycle_guard) = self.guard_multipart_bucket_incarnation(bucket, &opts).await?;
        // Even an unqualified restore copies back to an existing version.
        if !is_meta_bucketname(bucket) {
            let expected_incarnation_id = opts
                .expected_bucket_incarnation_id
                .ok_or_else(|| Error::other("restore is missing its bucket incarnation snapshot"))?;
            let lifecycle_fence = opts
                .bucket_lifecycle_lock_fence
                .as_ref()
                .ok_or_else(|| Error::other("restore is missing its bucket lifecycle fence"))?;
            let snapshot = match opts.object_lock_config_snapshot.as_ref() {
                Some(snapshot) => Arc::clone(snapshot),
                None => {
                    self.object_lock_config_snapshot_under_lifecycle_fence(bucket, lifecycle_fence)
                        .await?
                }
            };
            if !snapshot.is_valid_for_destructive_put(self.id, bucket, expected_incarnation_id) {
                return Err(Error::other("restore Object Lock snapshot does not match the target bucket generation"));
            }
            snapshot.add_lock_fences(&mut opts);
            opts.object_lock_config_snapshot = Some(snapshot);
        }
        // Deliberately NOT holding the object write lock across the tier
        // copy-back (backlog#1304): non-SELECT restore-vs-restore is
        // serialized by the accept path's compare-and-set of the ongoing flag
        // (see acquire_restore_accept_guard), and while ongoing-request="true"
        // the restore header parses with no expiry, so DeleteRestoredAction
        // cannot fire mid-copy-back. Torn-write protection against concurrent
        // readers and writers stays with the inner put_object /
        // complete_multipart_upload commit phases, which take this object's
        // write lock themselves. A delete (user or lifecycle) landing between
        // the tier read and that commit can still be overwritten by the
        // commit — the same window MinIO accepts; a commit-time existence
        // re-check is tracked separately. Holding the lock here instead
        // (#4877) blocked HEAD/get_object_info for the whole copy-back and
        // self-deadlocked on the inner commits.
        let object_name = object.as_str();
        if self.single_pool() {
            return self.pools[0]
                .clone()
                .restore_transitioned_object(bucket, object_name, &opts)
                .await;
        }

        let (_, idx) = self
            .get_latest_accessible_object_info_with_idx(bucket, object_name, &writer_pool_lookup_opts(&opts, opts.no_lock))
            .await?;

        opts.decommission_capacity_admission = Some(Arc::clone(&self));
        self.pools[idx]
            .clone()
            .restore_transitioned_object(bucket, object_name, &opts)
            .await
    }

    #[instrument(level = "trace", skip(self))]
    pub(super) async fn handle_put_object_metadata(
        &self,
        bucket: &str,
        object: &str,
        opts: &ObjectOptions,
    ) -> Result<ObjectInfo> {
        if opts.expected_protection_revision.is_some()
            && (opts.no_lock
                || self.ctx.lock_manager().is_disabled()
                || opts.expected_bucket_incarnation_id.is_none()
                || opts.audited_replica_repair.is_some())
        {
            return Err(Error::PreconditionFailed);
        }
        if let Some(evidence) = &opts.audited_replica_repair {
            if opts.no_lock
                || self.ctx.lock_manager().is_disabled()
                || !evidence.is_usable()
                || evidence.target.bucket != bucket
                || evidence.key != object
                || opts.expected_bucket_incarnation_id != Some(evidence.target.bucket_incarnation_id)
                || opts.version_id.as_deref() != Some(evidence.target.version_id.to_string().as_str())
            {
                return Err(Error::PreconditionFailed);
            }
            evidence
                .verify_payload(self, crate::bucket::replication::replication_audit_repair::ReplicaRepairSite::Target)
                .await?;
        }
        let object = encode_dir_object(object);
        let mut opts = opts.clone();
        opts.metadata_chg = true;
        let bucket_lifecycle_guard = if is_meta_bucketname(bucket) {
            None
        } else {
            let (guard, current_incarnation_id) = self
                .acquire_bucket_incarnation_fence_for_options(bucket, opts.expected_bucket_incarnation_id, Some(&opts))
                .await?;
            opts.expected_bucket_incarnation_id = Some(current_incarnation_id);
            guard.attach_to_object_options(&mut opts);
            if guard.is_lock_lost() {
                return Err(Error::other("bucket lifecycle lock was lost before the metadata update"));
            }
            if opts.audited_replica_repair.is_some() {
                // Lock order: bucket lifecycle, bucket metadata, then exact object.
                let lifecycle_fence = opts.bucket_lifecycle_lock_fence.as_ref().ok_or(Error::PreconditionFailed)?;
                let snapshot = self
                    .object_lock_config_snapshot_under_lifecycle_fence(bucket, lifecycle_fence)
                    .await?;
                if !snapshot.is_valid_for_destructive_put(self.id, bucket, current_incarnation_id) {
                    return Err(Error::PreconditionFailed);
                }
                snapshot.add_lock_fences(&mut opts);
                opts.object_lock_config_snapshot = Some(snapshot);
                opts.suppress_read_repair = true;
            }
            Some(guard)
        };

        let idx = self.metadata_write_pool_idx(bucket, object.as_str(), &opts).await?;

        let pool = self.pools[idx].clone();
        let capacity_object = object.clone();
        let result = self
            .run_external_decommission_capacity_object_mutation(
                idx,
                bucket,
                capacity_object.as_str(),
                capacity_object.as_str(),
                opts,
                |opts| async move { pool.put_object_metadata(bucket, object.as_str(), &opts).await },
            )
            .await;
        drop(bucket_lifecycle_guard);
        result
    }

    #[instrument(level = "trace", skip(self))]
    pub(super) async fn handle_get_object_tags(&self, bucket: &str, object: &str, opts: &ObjectOptions) -> Result<String> {
        let object = encode_dir_object(object);

        if self.single_pool() {
            return self.pools[0].get_object_tags(bucket, object.as_str(), opts).await;
        }

        let (oi, _) = self.get_latest_accessible_object_info_with_idx(bucket, &object, opts).await?;
        Ok((*oi.user_tags).clone())
    }

    #[instrument(level = "debug", skip(self))]
    pub(super) async fn handle_put_object_tags(
        &self,
        bucket: &str,
        object: &str,
        tags: &str,
        opts: &ObjectOptions,
    ) -> Result<ObjectInfo> {
        if (opts.replica_tag_repair.is_some() || opts.expected_tag_revision.is_some())
            && (opts.no_lock || self.ctx.lock_manager().is_disabled())
        {
            return Err(Error::PreconditionFailed);
        }
        let object = encode_dir_object(object);
        let object_name = object.as_str();

        let idx = self.metadata_write_pool_idx(bucket, object_name, opts).await?;

        self.run_external_decommission_capacity_object_mutation(
            idx,
            bucket,
            object_name,
            object_name,
            opts.clone(),
            |opts| async move { self.pools[idx].put_object_tags(bucket, object_name, tags, &opts).await },
        )
        .await
    }

    #[instrument(level = "trace", skip(self))]
    pub(super) async fn handle_delete_object_version(
        &self,
        bucket: &str,
        object: &str,
        fi: &FileInfo,
        force_del_marker: bool,
    ) -> Result<()> {
        check_del_obj_args(bucket, object)?;

        let object = encode_dir_object(object);

        if self.single_pool() {
            return self.pools[0]
                .delete_object_version(bucket, object.as_str(), fi, force_del_marker)
                .await;
        }
        Err(StorageError::NotImplemented)
    }

    #[instrument(level = "trace", skip(self))]
    pub(super) async fn handle_delete_object_tags(&self, bucket: &str, object: &str, opts: &ObjectOptions) -> Result<ObjectInfo> {
        if opts.expected_tag_revision.is_some() && (opts.no_lock || self.ctx.lock_manager().is_disabled()) {
            return Err(Error::PreconditionFailed);
        }
        let object = encode_dir_object(object);
        let object_name = object.as_str();

        let idx = self.metadata_write_pool_idx(bucket, object_name, opts).await?;

        self.run_external_decommission_capacity_object_mutation(
            idx,
            bucket,
            object_name,
            object_name,
            opts.clone(),
            |opts| async move { self.pools[idx].delete_object_tags(bucket, object_name, &opts).await },
        )
        .await
    }

    pub(super) async fn handle_verify_object_integrity(&self, bucket: &str, object: &str, opts: &ObjectOptions) -> Result<()> {
        let get_object_reader = <Self as crate::storage_api_contracts::object::ObjectIO>::get_object_reader(
            self,
            bucket,
            object,
            None,
            HeaderMap::new(),
            opts,
        )
        .await?;
        // Stream to sink to avoid loading entire object into memory during verification
        let mut reader = get_object_reader.stream;
        tokio::io::copy(&mut reader, &mut tokio::io::sink()).await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bucket::lifecycle::core::TRANSITION_COMPLETE;
    use crate::bucket::lifecycle::tier_sweeper::TierDeleteJournalState;
    use crate::bucket::metadata_sys::ObjectLockConfigState;
    use crate::bucket::replication::{
        ReplicationState, ReplicationStatusType, VersionPurgeStatusType, replication_state_to_filemeta, replication_statuses_map,
        version_purge_statuses_map,
    };
    use crate::core::pools::{PoolDecommissionInfo, PoolStatus};
    use crate::core::sets::make_local_two_set_sets_with_ctx;
    use crate::ecstore_validation_blackbox::{RefreshLossLockClient, make_local_set_disks, make_local_set_disks_with_ctx};
    use crate::layout::{
        endpoints::{Endpoints, PoolEndpoints, SetupType},
        format::FormatV3,
    };
    use crate::object_api::{
        GetObjectBodyCacheHook, GetObjectBodyCacheHookLookup, GetObjectBodySource, clear_get_object_body_cache_hook,
        lookup_get_object_body_cache_hook, register_get_object_body_cache_hook,
    };
    use crate::set_disk::same_distributed_lock_domain;
    use crate::set_disk::{SetDisks, disk_call_counters};
    use crate::storage_api_contracts::bucket::{BucketOptions, MakeBucketOptions};
    use crate::storage_api_contracts::lifecycle::TransitionedObject;
    use crate::storage_api_contracts::list::ListOperations as _;
    use bytes::Bytes;
    use std::future::Future as _;
    use std::io::Cursor;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::AsyncReadExt;

    /// Versions of `object` as one pool stores them, newest first: the per-pool
    /// view that the merged `ListObjectVersions` cannot give.
    async fn pool_object_versions(pool: &Arc<Sets>, bucket: &str, object: &str) -> Vec<ObjectInfo> {
        let mut versions = Vec::new();
        for set in &pool.disk_set {
            let (tx, mut rx) = tokio::sync::mpsc::channel(64);
            let walk = set.clone().walk(
                tokio_util::sync::CancellationToken::new(),
                bucket,
                object,
                tx,
                WalkOptions {
                    versions_sort: crate::storage_api_contracts::list::WalkVersionsSortOrder::Descending,
                    ..Default::default()
                },
            );
            let collect = async {
                let mut found = Vec::new();
                while let Some(item) = rx.recv().await {
                    if let Some(err) = item.err {
                        panic!("pool walk of {bucket}/{object} failed: {err:?}");
                    }
                    if let Some(info) = item.item
                        && info.name == object
                    {
                        found.push(info);
                    }
                }
                found
            };
            let (walk_result, found) = tokio::join!(walk, collect);
            walk_result.expect("pool walk should succeed");
            versions.extend(found);
        }
        versions
    }

    #[test]
    fn predecessor_replay_scope_distinguishes_exact_object_from_recursive_prefix() {
        let source = TierDeleteSourceIdentity {
            bucket: "bucket".to_string(),
            object: "directory/child".to_string(),
            version_id: Some("version".to_string()),
            versioned: true,
            version_suspended: false,
            data_dir: Some("data-dir".to_string()),
            etag: Some("etag".to_string()),
            mod_time: Some("mod-time".to_string()),
        };
        let persisted_prefix = encode_dir_object("directory/");

        assert!(tier_delete_source_matches_replay_scope(&source, "bucket", &persisted_prefix, false,));
        assert!(!tier_delete_source_matches_replay_scope(&source, "bucket", &persisted_prefix, true,));
        let mut exact_source = source;
        exact_source.object = "directory/".to_string();
        assert!(tier_delete_source_matches_replay_scope(&exact_source, "bucket", &persisted_prefix, true,));
    }

    struct WaitForLockLossReader {
        inner: Cursor<Vec<u8>>,
        poll_started: Option<tokio::sync::oneshot::Sender<()>>,
        resume: ParkingMutex<std::sync::mpsc::Receiver<()>>,
    }

    impl AsyncRead for WaitForLockLossReader {
        fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
            let poll = Pin::new(&mut self.inner).poll_read(cx, buf);
            if let Some(poll_started) = self.poll_started.take() {
                let _ = poll_started.send(());
                if self.resume.lock().recv_timeout(Duration::from_secs(10)).is_err() {
                    return Poll::Ready(Err(std::io::Error::new(
                        std::io::ErrorKind::TimedOut,
                        "lock-loss signal was not observed during read",
                    )));
                }
            }
            poll
        }
    }

    struct PermanentlyPendingReader {
        poll_started: Option<tokio::sync::oneshot::Sender<()>>,
    }

    impl AsyncRead for PermanentlyPendingReader {
        fn poll_read(mut self: Pin<&mut Self>, _cx: &mut Context<'_>, _buf: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
            if let Some(poll_started) = self.poll_started.take() {
                let _ = poll_started.send(());
            }
            Poll::Pending
        }
    }

    struct CommitLateBodyReader {
        inner: Cursor<Vec<u8>>,
        poll_started: Option<tokio::sync::oneshot::Sender<()>>,
        release: Option<tokio::sync::oneshot::Receiver<()>>,
    }

    impl AsyncRead for CommitLateBodyReader {
        fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
            if let Some(poll_started) = self.poll_started.take() {
                let _ = poll_started.send(());
            }
            if let Some(release) = self.release.as_mut() {
                match Pin::new(release).poll(cx) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(Ok(())) => self.release = None,
                    Poll::Ready(Err(_)) => {
                        return Poll::Ready(Err(std::io::Error::new(
                            std::io::ErrorKind::BrokenPipe,
                            "commit-late body release sender was dropped",
                        )));
                    }
                }
            }
            Pin::new(&mut self.inner).poll_read(cx, buf)
        }
    }

    struct CountingMissHook {
        calls: AtomicUsize,
    }

    async fn refresh_failure_test_guard(
        owner: &'static str,
    ) -> (
        ObjectLockDiagGuard,
        Arc<rustfs_lock::distributed_lock::LockLostSignal>,
        Arc<RefreshLossLockClient>,
    ) {
        let manager = Arc::new(rustfs_lock::GlobalLockManager::Enabled(Arc::new(
            rustfs_lock::FastObjectLockManager::new(),
        )));
        let client = Arc::new(RefreshLossLockClient::with_manager(manager));
        let namespace_lock = rustfs_lock::NamespaceLock::with_clients_and_quorum(
            owner.to_string(),
            vec![Arc::clone(&client) as Arc<dyn rustfs_lock::LockClient>],
            1,
        );
        let request =
            rustfs_lock::LockRequest::new(rustfs_lock::ObjectKey::new("bucket", "object"), rustfs_lock::LockType::Shared, owner)
                .with_ttl(Duration::from_secs(2))
                .with_refresh_interval(Duration::from_millis(20));
        let guard = namespace_lock
            .acquire_guard(&request)
            .await
            .expect("distributed read lock acquisition should succeed")
            .expect("distributed read lock should reach quorum");
        let guard = ObjectLockDiagGuard::new(
            guard,
            false,
            "SelectObjectContent",
            Some("bucket".to_string()),
            Some("object".to_string()),
            Some(owner.to_string()),
            ObjectLockDiagMode::Read,
        );
        let signal = guard
            .lock_lost_signal()
            .expect("a distributed guard should expose a lock-loss signal");
        (guard, signal, client)
    }

    async fn refresh_failure_test_lease(
        owner: &'static str,
    ) -> (
        Arc<SelectObjectSnapshotLease>,
        Arc<rustfs_lock::distributed_lock::LockLostSignal>,
        Arc<RefreshLossLockClient>,
    ) {
        let (guard, signal, client) = refresh_failure_test_guard(owner).await;
        (Arc::new(SelectObjectSnapshotLease::new(vec![guard])), signal, client)
    }

    #[async_trait::async_trait]
    impl GetObjectBodyCacheHook for CountingMissHook {
        async fn lookup(&self, _bucket: &str, _object: &str, _info: &ObjectInfo) -> Option<Bytes> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            None
        }
    }

    struct BodyCacheHookGuard;

    #[test]
    fn select_snapshot_deduplicates_same_distributed_lock_domain() {
        let first: Arc<dyn rustfs_lock::LockClient> = Arc::new(rustfs_lock::LocalClient::new());
        let second: Arc<dyn rustfs_lock::LockClient> = Arc::new(rustfs_lock::LocalClient::new());
        let other: Arc<dyn rustfs_lock::LockClient> = Arc::new(rustfs_lock::LocalClient::new());

        assert!(same_distributed_lock_domain(
            &[Arc::clone(&first), Arc::clone(&second)],
            &[Arc::clone(&second), Arc::clone(&first)]
        ));
        assert!(same_distributed_lock_domain(
            &[Arc::clone(&first), Arc::clone(&first), Arc::clone(&second)],
            &[Arc::clone(&second), Arc::clone(&first)]
        ));
        assert!(!same_distributed_lock_domain(&[first, second], &[other]));
    }

    #[tokio::test]
    async fn publication_commit_locks_dedupe_dist_sets_with_same_clients() {
        let ctx = Arc::new(crate::runtime::instance::InstanceContext::new());
        let (_dirs, original_sets) = make_local_two_set_sets_with_ctx(Arc::clone(&ctx)).await;
        let mut second_set = (*original_sets.disk_set[1]).clone();
        second_set.lockers = original_sets.disk_set[0].lockers.clone();
        let mut sets = (*original_sets).clone();
        sets.disk_set[1] = Arc::new(second_set);
        let sets = Arc::new(sets);
        ctx.update_erasure_type(SetupType::DistErasure).await;

        assert!(
            sets.disk_set[0]
                .lockers
                .iter()
                .zip(&sets.disk_set[1].lockers)
                .all(|(fixed, hashed)| Arc::ptr_eq(fixed, hashed)),
            "the regression requires identical distributed lock clients"
        );
        assert_ne!(sets.disk_set[0].set_index, sets.disk_set[1].set_index);

        let pool_config = sets.endpoints.clone();
        let store = new_prepared_reader_test_store_from_pools(vec![Arc::clone(&sets)], vec![pool_config], ctx);
        let object = (0..1_000)
            .map(|index| format!("decommission-dist-domain-{index}.bin"))
            .find(|candidate| Arc::ptr_eq(&sets.get_disks_by_key(candidate), &sets.disk_set[1]))
            .expect("a key should hash to the second set namespace");
        let publication_guards = store
            .acquire_data_movement_publication_write_locks("bucket", &encode_dir_object(&object), 0, 0, true)
            .await
            .expect("the publication commit lock set should be acquired");
        let target_lock = sets.disk_set[1]
            .new_ns_lock("bucket", &object)
            .await
            .expect("the hashed-set namespace lock should be created");
        let target_err = target_lock
            .get_write_lock(Duration::from_millis(50))
            .await
            .expect_err("the fixed write fence must conflict through the shared clients");
        assert!(matches!(target_err, rustfs_lock::LockError::Timeout { .. }));

        drop(publication_guards);

        let cleanup_object = (0..1_000)
            .map(|index| format!("decommission-dist-cleanup-{index}.bin"))
            .find(|candidate| Arc::ptr_eq(&sets.get_disks_by_key(candidate), &sets.disk_set[1]))
            .expect("a cleanup key should hash to the second set namespace");
        let source_fence = store
            .acquire_decommission_source_cleanup_fence("bucket", &cleanup_object, sets.disk_set[1].as_ref())
            .await
            .expect("the fixed distributed cleanup fence should be acquired");
        assert!(source_fence.source_lock_covered(), "source cleanup must reuse the covering fixed fence");
        let source_lock = sets.disk_set[1]
            .new_ns_lock("bucket", &cleanup_object)
            .await
            .expect("the source-set namespace lock should be created");
        let source_err = source_lock
            .get_read_lock(Duration::from_millis(50))
            .await
            .expect_err("the fixed write fence must conflict through the shared clients");
        assert!(matches!(source_err, rustfs_lock::LockError::Timeout { .. }));
    }

    #[tokio::test]
    async fn physical_absence_proof_blocks_decommission_remote_tuple_publication() {
        let ctx = Arc::new(crate::runtime::instance::InstanceContext::new());
        let (_dirs, sets) = make_local_two_set_sets_with_ctx(Arc::clone(&ctx)).await;
        ctx.update_erasure_type(SetupType::DistErasure).await;
        let pool_config = sets.endpoints.clone();
        let store = new_prepared_reader_test_store_from_pools(vec![Arc::clone(&sets)], vec![pool_config], ctx);
        let bucket = "remote-tuple-publication-fence";
        let object = "transitioned.bin";
        let encoded = encode_dir_object(object);
        let mut proof_opts = ObjectOptions::default();
        let proof = store
            .acquire_all_physical_object_read_locks("tier_delete_journal_recovery", bucket, &encoded, &mut proof_opts)
            .await
            .expect("the all-physical absence proof should acquire every read domain");

        // Keep polling the same distributed-lock request after the bounded
        // observation below.  Dropping a timed-out request can race with the
        // lock service granting it and would turn the test itself into an
        // abandoned-owner scenario.
        let mut publication = Box::pin(store.acquire_data_movement_publication_write_locks(bucket, &encoded, 0, 0, true));
        let blocked = tokio::time::timeout(Duration::from_millis(50), &mut publication).await;
        assert!(
            blocked.is_err(),
            "a decommission publisher must remain blocked while the remote-delete absence proof is held"
        );

        drop(proof);
        publication
            .await
            .expect("the publisher should acquire its write fence after the proof releases");
    }

    #[cfg(feature = "test-util")]
    #[tokio::test]
    async fn restored_transitioned_rebalance_revalidates_source_after_recovery_lock() {
        let ctx = Arc::new(crate::runtime::instance::InstanceContext::new());
        let (_first_dirs, first_set) = make_local_set_disks_with_ctx(4, 2, Arc::clone(&ctx)).await;
        let (_second_dirs, second_set) = make_local_set_disks_with_ctx(4, 2, Arc::clone(&ctx)).await;
        let store = Arc::new(
            new_prepared_reader_test_store_with_ctx(&[Arc::clone(&first_set), Arc::clone(&second_set)], Arc::clone(&ctx)).await,
        );
        let bucket = "restored-transitioned-rebalance-publication";
        let object = "restored.bin";
        for set in [&first_set, &second_set] {
            set.make_bucket(bucket, &MakeBucketOptions::default())
                .await
                .expect("publication-race bucket should be created");
        }

        let tier_name = "RESTORED-REBALANCE";
        crate::services::tier::test_util::register_mock_tier(&store.tier_config_mgr(), tier_name).await;
        let lease = TierConfigMgr::acquire_operation_lease(&store.tier_config_mgr(), tier_name)
            .await
            .expect("mock tier generation should be available");
        let backend_identity = lease.backend_identity();
        drop(lease);

        let mut metadata = HashMap::new();
        for (suffix, value) in [
            (rustfs_utils::http::SUFFIX_TRANSITION_STATUS, TRANSITION_COMPLETE.to_string()),
            (rustfs_utils::http::SUFFIX_TRANSITIONED_OBJECTNAME, "remote/restored.bin".to_string()),
            (rustfs_utils::http::SUFFIX_TRANSITION_TIER, tier_name.to_string()),
            (rustfs_utils::http::SUFFIX_TRANSITIONED_VERSION_ID, "remote-version".to_string()),
            (
                rustfs_utils::http::SUFFIX_TRANSITIONED_VERSION_STATE,
                rustfs_filemeta::TransitionVersionState::Exact.as_str().to_string(),
            ),
            (
                rustfs_utils::http::SUFFIX_TRANSITION_TIER_DESTINATION_ID,
                rustfs_utils::crypto::hex(backend_identity),
            ),
        ] {
            rustfs_utils::http::metadata_compat::insert_str(&mut metadata, suffix, value);
        }
        metadata.insert(
            "x-amz-restore".to_string(),
            "ongoing-request=\"false\", expiry-date=\"2099-01-01T00:00:00Z\"".to_string(),
        );
        let mut body = PutObjReader::from_vec(b"restored local body".to_vec());
        first_set
            .put_object(
                bucket,
                object,
                &mut body,
                &ObjectOptions {
                    user_defined: metadata,
                    no_lock: true,
                    ..Default::default()
                },
            )
            .await
            .expect("restored-transitioned source should be written");
        let source = first_set
            .get_object_info(
                bucket,
                object,
                &ObjectOptions {
                    include_part_checksums: true,
                    no_lock: true,
                    ..Default::default()
                },
            )
            .await
            .expect("restored-transitioned source metadata should be readable");
        assert_eq!(source.transitioned_object.status, TRANSITION_COMPLETE);
        assert!(source.data_dir.is_some(), "fixture must retain restored local data");

        let publisher_first = store
            .acquire_remote_tuple_publication_fence(bucket, 0, &source, false)
            .await
            .expect("rebalance should capture an exact publication capability");
        let encoded = encode_dir_object(object);
        let publisher_guard = publisher_first
            .into_commit_guard(1, bucket, &encoded)
            .await
            .expect("unchanged source should validate at the publication boundary");
        let mut publisher_first_proof_opts = ObjectOptions::default();
        let mut publisher_first_proof = Box::pin(store.acquire_all_physical_object_read_locks(
            "tier_delete_journal_recovery",
            bucket,
            &encoded,
            &mut publisher_first_proof_opts,
        ));
        assert!(
            tokio::time::timeout(Duration::from_millis(50), &mut publisher_first_proof)
                .await
                .is_err(),
            "recovery must wait while a validated publisher owns the commit scope"
        );
        drop(publisher_guard);
        drop(
            publisher_first_proof
                .await
                .expect("recovery proof should acquire after publisher commit scope releases"),
        );

        let publication = store
            .acquire_remote_tuple_publication_fence(bucket, 0, &source, false)
            .await
            .expect("recovery-first race should capture the old source identity");

        // The pre-copy capability itself must not hold a namespace write lock.
        let pre_commit_reader = first_set
            .new_ns_lock(bucket, &encoded)
            .await
            .expect("source read lock should be created")
            .get_read_lock(Duration::from_millis(50))
            .await
            .expect("body staging must not be blocked by an early publication write lock");
        drop(pre_commit_reader);

        first_set
            .delete_object(
                bucket,
                &encoded,
                ObjectOptions {
                    delete_prefix: true,
                    delete_prefix_object: true,
                    data_movement: true,
                    no_lock: true,
                    ..Default::default()
                },
            )
            .await
            .expect("source cleanup should remove the old physical owner");

        let mut proof_opts = ObjectOptions::default();
        let proof = store
            .acquire_all_physical_object_read_locks("tier_delete_journal_recovery", bucket, &encoded, &mut proof_opts)
            .await
            .expect("recovery should hold its all-physical absence proof");
        let mut commit = Box::pin(publication.into_commit_guard(1, bucket, &encoded));
        assert!(
            tokio::time::timeout(Duration::from_millis(50), &mut commit).await.is_err(),
            "publisher must wait while recovery owns the physical absence proof"
        );
        drop(proof);
        let err = match commit.await {
            Ok(_) => panic!("publisher must reject its stale source snapshot after recovery releases"),
            Err(err) => err,
        };
        assert!(matches!(err, Error::DataMovementOverwriteErr(_, _, _)));
        assert!(
            second_set
                .get_object_info(bucket, object, &ObjectOptions::default())
                .await
                .is_err(),
            "stale publication must not create a target owner"
        );
    }

    #[tokio::test]
    async fn data_movement_put_defers_publication_locks_until_body_complete() {
        let ctx = Arc::new(crate::runtime::instance::InstanceContext::new());
        let (_first_dirs, first_set) = make_local_set_disks_with_ctx(4, 2, Arc::clone(&ctx)).await;
        let (_second_dirs, second_set) = make_local_set_disks_with_ctx(4, 2, Arc::clone(&ctx)).await;
        let store =
            Arc::new(new_prepared_reader_test_store_with_ctx(&[Arc::clone(&first_set), Arc::clone(&second_set)], ctx).await);
        let bucket = "commit-late-data-movement-put";
        let object = "slow-body.bin";
        for set in [&first_set, &second_set] {
            set.make_bucket(bucket, &MakeBucketOptions::default())
                .await
                .expect("commit-late PUT bucket should be created");
        }

        let payload = b"data movement body".to_vec();
        let mut source_body = PutObjReader::from_vec(payload.clone());
        first_set
            .put_object(bucket, object, &mut source_body, &ObjectOptions::default())
            .await
            .expect("data-movement source should be written");
        let source = first_set
            .get_object_info(bucket, object, &ObjectOptions::default())
            .await
            .expect("data-movement source should be readable");
        let publication = store
            .acquire_remote_tuple_publication_fence(bucket, 0, &source, true)
            .await
            .expect("decommission should capture its publication capability");

        let payload_len = i64::try_from(payload.len()).expect("test payload length should fit in i64");
        let (poll_started_tx, poll_started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let slow_body = CommitLateBodyReader {
            inner: Cursor::new(payload),
            poll_started: Some(poll_started_tx),
            release: Some(release_rx),
        };
        let target_set = Arc::clone(&store.pools[1]);
        let target_opts = ObjectOptions {
            data_movement: true,
            src_pool_idx: 0,
            http_preconditions: Some(crate::data_movement::data_movement_target_precondition()),
            mod_time: source.mod_time,
            preserve_etag: source.etag.clone(),
            user_defined: source.user_defined.as_ref().clone(),
            ..Default::default()
        };
        let worker = tokio::spawn(async move {
            let hash_reader = rustfs_rio::HashReader::from_stream(slow_body, payload_len, payload_len, None, None, false)
                .expect("slow body should produce a valid hash reader");
            let mut reader = PutObjReader::new(hash_reader);
            target_set
                .put_object_with_old_current_size_for_data_movement(bucket, object, &mut reader, &target_opts, publication)
                .await
        });

        tokio::time::timeout(Duration::from_secs(5), poll_started_rx)
            .await
            .expect("target PUT should start polling its body")
            .expect("target PUT should retain the poll observer");
        let source_head = tokio::time::timeout(
            Duration::from_millis(250),
            first_set.get_object_info(bucket, object, &ObjectOptions::default()),
        )
        .await
        .expect("same-key HEAD must not wait behind body staging")
        .expect("the source must remain readable during body staging");
        assert_eq!(source_head.etag, source.etag);
        let target_head = tokio::time::timeout(
            Duration::from_millis(250),
            second_set.get_object_info(bucket, object, &ObjectOptions::default()),
        )
        .await
        .expect("target HEAD must not wait behind body staging")
        .expect_err("the target must remain unpublished before body EOF");
        assert!(is_err_object_not_found(&target_head) || is_err_version_not_found(&target_head));

        release_tx
            .send(())
            .expect("target PUT should still be waiting on the body gate");
        worker
            .await
            .expect("target PUT task should join")
            .expect("target PUT should commit after body EOF");
        second_set
            .get_object_info(bucket, object, &ObjectOptions::default())
            .await
            .expect("target metadata should be visible after the commit boundary");
    }

    #[test]
    fn materialized_copy_preserves_suspended_destination() {
        let opts = materialized_copy_options(
            &HashMap::new(),
            &ObjectOptions {
                version_suspended: true,
                ..Default::default()
            },
        );
        assert!(opts.version_suspended);
        assert!(!opts.versioned);
    }

    #[test]
    fn materialized_copy_drops_remote_tuple_and_free_version_compatibility_keys() {
        let protected_suffixes = [
            rustfs_utils::http::SUFFIX_INLINE_DATA,
            rustfs_utils::http::SUFFIX_TRANSITION_STATUS,
            rustfs_utils::http::SUFFIX_TRANSITIONED_OBJECTNAME,
            rustfs_utils::http::SUFFIX_TRANSITIONED_VERSION_ID,
            rustfs_utils::http::SUFFIX_TRANSITIONED_VERSION_STATE,
            rustfs_utils::http::SUFFIX_TRANSITION_TIER,
            rustfs_utils::http::SUFFIX_TRANSITION_TIER_DESTINATION_ID,
            rustfs_utils::http::SUFFIX_TRANSITION_TRANSACTION_ID,
            rustfs_utils::http::SUFFIX_FREE_VERSION,
            rustfs_utils::http::SUFFIX_TIER_FV_ID,
            rustfs_utils::http::SUFFIX_TIER_FV_MARKER,
        ];
        let mut source = HashMap::from([("content-type".to_string(), "application/octet-stream".to_string())]);
        for suffix in protected_suffixes {
            rustfs_utils::http::metadata_compat::insert_str(&mut source, suffix, format!("source-{suffix}"));
        }
        // Compatibility readers are case-insensitive, so the scrubber must
        // remove non-canonical casing as well as both canonical prefixes.
        source.insert(
            format!(
                "{}{}",
                rustfs_utils::http::MINIO_INTERNAL_PREFIX.to_ascii_uppercase(),
                rustfs_utils::http::SUFFIX_TRANSITION_STATUS.to_ascii_uppercase()
            ),
            "complete".to_string(),
        );
        source.insert(
            rustfs_utils::http::internal_key_rustfs(rustfs_utils::http::SUFFIX_INLINE_DATA).to_ascii_uppercase(),
            "true".to_string(),
        );

        let copied = materialized_copy_user_defined(&source);

        assert_eq!(copied.get("content-type").map(String::as_str), Some("application/octet-stream"));
        for suffix in protected_suffixes {
            assert!(
                !rustfs_utils::http::metadata_compat::contains_key_str(&copied, suffix),
                "materialized copy retained protected internal suffix {suffix}"
            );
        }
    }

    #[test]
    fn materialized_copy_strips_admin_markers_and_reattaches_only_explicit_admin_publication() {
        let old_body = Uuid::new_v4();
        let old_protection = Uuid::new_v4();
        let restore_attempt = Uuid::new_v4();
        let mut source = HashMap::from([("content-type".to_string(), "text/plain".to_string())]);
        rustfs_utils::http::insert_str(&mut source, crate::disk::local::admin_publication::BODY, old_body.to_string());
        rustfs_utils::http::insert_str(
            &mut source,
            crate::disk::local::admin_publication::PROTECTION,
            old_protection.to_string(),
        );

        let ordinary = materialized_copy_options(&source, &ObjectOptions::default());
        assert_eq!(ordinary.user_defined.get("content-type").map(String::as_str), Some("text/plain"));
        assert!(!rustfs_utils::http::contains_key_str(
            &ordinary.user_defined,
            crate::disk::local::admin_publication::BODY
        ));
        assert!(!rustfs_utils::http::contains_key_str(
            &ordinary.user_defined,
            crate::disk::local::admin_publication::PROTECTION
        ));

        let nil_attempt = materialized_copy_options(
            &source,
            &ObjectOptions {
                admin_publication_id: Some(Uuid::nil()),
                ..Default::default()
            },
        );
        assert!(!rustfs_utils::http::contains_key_str(
            &nil_attempt.user_defined,
            crate::disk::local::admin_publication::BODY
        ));
        assert!(!rustfs_utils::http::contains_key_str(
            &nil_attempt.user_defined,
            crate::disk::local::admin_publication::PROTECTION
        ));

        let missing_incarnation = materialized_copy_options(
            &source,
            &ObjectOptions {
                admin_publication_id: Some(restore_attempt),
                ..Default::default()
            },
        );
        assert!(missing_incarnation.admin_publication_id.is_none());
        assert!(!rustfs_utils::http::contains_key_str(
            &missing_incarnation.user_defined,
            crate::disk::local::admin_publication::BODY
        ));
        assert!(!rustfs_utils::http::contains_key_str(
            &missing_incarnation.user_defined,
            crate::disk::local::admin_publication::PROTECTION
        ));

        let restore = materialized_copy_options(
            &source,
            &ObjectOptions {
                expected_bucket_incarnation_id: Some(Uuid::new_v4()),
                admin_publication_id: Some(restore_attempt),
                ..Default::default()
            },
        );
        assert_eq!(restore.admin_publication_id, Some(restore_attempt));
        assert_eq!(
            rustfs_utils::http::try_get_consistent_str(&restore.user_defined, crate::disk::local::admin_publication::BODY)
                .expect("consistent body marker"),
            Some(restore_attempt.to_string().as_str())
        );
        assert!(!rustfs_utils::http::contains_key_str(
            &restore.user_defined,
            crate::disk::local::admin_publication::PROTECTION
        ));
    }

    #[test]
    fn remote_tuple_publication_target_is_exact_legacy_compatible_and_ordinary_zero_cost() {
        let mut ordinary_metadata = HashMap::new();
        rustfs_utils::http::metadata_compat::insert_str(
            &mut ordinary_metadata,
            rustfs_utils::http::SUFFIX_TRANSITION_TIER_DESTINATION_ID,
            "malformed-but-irrelevant".to_string(),
        );
        let ordinary = ObjectInfo {
            user_defined: Arc::new(ordinary_metadata),
            ..Default::default()
        };
        assert!(
            remote_tuple_publication_target(&ordinary)
                .expect("ordinary objects must not parse or lock tier metadata")
                .is_none()
        );

        let identity = [0xabu8; 32];
        let mut exact_metadata = HashMap::new();
        rustfs_utils::http::metadata_compat::insert_str(
            &mut exact_metadata,
            rustfs_utils::http::SUFFIX_TRANSITION_TIER_DESTINATION_ID,
            rustfs_utils::crypto::hex(identity),
        );
        let transitioned = ObjectInfo {
            transitioned_object: TransitionedObject {
                status: rustfs_filemeta::TRANSITION_COMPLETE.to_string(),
                name: "remote/object".to_string(),
                tier: "WARM".to_string(),
                ..Default::default()
            },
            user_defined: Arc::new(exact_metadata),
            ..Default::default()
        };
        let (tier, recorded_identity) = remote_tuple_publication_target(&transitioned)
            .expect("exact transitioned metadata should parse")
            .expect("transitioned object should require a publication fence");
        assert_eq!(tier, "WARM");
        assert_eq!(recorded_identity, Some(identity));

        let legacy = ObjectInfo {
            user_defined: Arc::new(HashMap::new()),
            ..transitioned.clone()
        };
        assert_eq!(
            remote_tuple_publication_target(&legacy)
                .expect("legacy transitioned metadata should remain compatible")
                .map(|(_, identity)| identity),
            Some(None)
        );

        let mut malformed = transitioned;
        malformed.transitioned_object.tier.clear();
        assert!(remote_tuple_publication_target(&malformed).is_err());
    }

    #[test]
    fn publication_source_match_rejects_new_physical_generation_with_same_logical_identity() {
        let expected = ObjectInfo {
            data_dir: Some(Uuid::new_v4()),
            ..Default::default()
        };
        assert!(remote_tuple_publication_object_source_matches(&expected, &expected));

        let current = ObjectInfo {
            data_dir: Some(Uuid::new_v4()),
            ..expected.clone()
        };
        assert!(
            crate::data_movement::is_equivalent_data_movement_object_identity(&expected, &current, true, true),
            "the logical target-equivalence check deliberately ignores target data-dir allocation"
        );
        assert!(
            !remote_tuple_publication_object_source_matches(&expected, &current),
            "publication revalidation must additionally bind the physical source generation"
        );
    }

    #[test]
    fn exact_delete_capacity_target_requires_matching_namespace_and_object_identity() {
        let source = ObjectInfo {
            bucket: "bucket".to_string(),
            name: "directory/".to_string(),
            version_id: Some(Uuid::from_u128(1)),
            mod_time: Some(OffsetDateTime::UNIX_EPOCH),
            size: 10,
            etag: Some("source-etag".to_string()),
            ..Default::default()
        };
        let target = ObjectInfo {
            name: rustfs_utils::path::encode_dir_object(&source.name),
            ..source.clone()
        };
        assert!(ECStore::is_equivalent_decommission_capacity_target(&source, &target));

        let mismatched_identity = ObjectInfo {
            etag: Some("different-etag".to_string()),
            ..target.clone()
        };
        assert!(!ECStore::is_equivalent_decommission_capacity_target(&source, &mismatched_identity));

        let wrong_bucket = ObjectInfo {
            bucket: "other-bucket".to_string(),
            ..target.clone()
        };
        assert!(!ECStore::is_equivalent_decommission_capacity_target(&source, &wrong_bucket));
        for changed in ["name", "version", "mtime", "metadata"] {
            let mut invalid = target.clone();
            match changed {
                "name" => invalid.name = rustfs_utils::path::encode_dir_object("other-directory/"),
                "version" => invalid.version_id = Some(Uuid::from_u128(2)),
                "mtime" => invalid.mod_time = Some(OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(1)),
                "metadata" => {
                    Arc::make_mut(&mut invalid.user_defined).insert("x-amz-meta-different".to_owned(), "value".to_owned());
                }
                _ => unreachable!(),
            }
            assert!(
                !ECStore::is_equivalent_decommission_capacity_target(&source, &invalid),
                "changed {changed}"
            );
        }
        let ordinary_file = ObjectInfo {
            name: "directory".to_owned(),
            ..source
        };
        assert!(!ECStore::is_equivalent_decommission_capacity_target(&ordinary_file, &target));
    }

    fn publication_part(number: usize) -> ObjectPartInfo {
        ObjectPartInfo {
            number,
            size: 100 + number,
            actual_size: i64::try_from(200 + number).expect("test part size should fit in i64"),
            etag: format!("part-etag-{number}"),
            ..Default::default()
        }
    }

    fn publication_source(parts: Vec<ObjectPartInfo>) -> ObjectInfo {
        ObjectInfo {
            data_dir: Some(Uuid::new_v4()),
            version_id: Some(Uuid::new_v4()),
            size: 4096,
            actual_size: 4096,
            etag: Some("object-etag".to_string()),
            checksum: Some(Bytes::from_static(b"object-checksum")),
            mod_time: Some(time::OffsetDateTime::UNIX_EPOCH),
            parts: Arc::new(parts),
            ..Default::default()
        }
    }

    #[test]
    fn publication_parts_match_is_order_independent_and_bijective() {
        let ordered = vec![publication_part(1), publication_part(2), publication_part(3)];
        let mut reversed = ordered.clone();
        reversed.reverse();

        assert!(remote_tuple_publication_parts_match(&[], &[]));
        assert!(remote_tuple_publication_parts_match(&ordered, &ordered));
        assert!(remote_tuple_publication_parts_match(&ordered, &reversed));
        assert!(!remote_tuple_publication_parts_match(&ordered[..2], &ordered));

        let expected_duplicate = vec![publication_part(1), publication_part(1)];
        let current_unique = vec![publication_part(1), publication_part(2)];
        assert!(
            !remote_tuple_publication_parts_match(&expected_duplicate, &current_unique),
            "two expected entries must not reuse the same current part"
        );
        assert!(!remote_tuple_publication_parts_match(&current_unique, &expected_duplicate));
        assert!(!remote_tuple_publication_parts_match(&expected_duplicate, &expected_duplicate));
    }

    #[test]
    fn publication_parts_match_preserves_exact_part_identity_contract() {
        let expected = vec![publication_part(1)];

        let mut different_number = expected.clone();
        different_number[0].number = 2;
        assert!(!remote_tuple_publication_parts_match(&expected, &different_number));

        let mut different_size = expected.clone();
        different_size[0].size += 1;
        assert!(!remote_tuple_publication_parts_match(&expected, &different_size));

        let mut different_actual_size = expected.clone();
        different_actual_size[0].actual_size += 1;
        assert!(!remote_tuple_publication_parts_match(&expected, &different_actual_size));

        let mut different_etag = expected.clone();
        different_etag[0].etag.push_str("-changed");
        assert!(!remote_tuple_publication_parts_match(&expected, &different_etag));

        let mut ignored_fields = expected.clone();
        ignored_fields[0].index = Some(Bytes::from_static(b"different-index"));
        ignored_fields[0].checksums = Some(HashMap::from([("CRC32C".to_string(), "different".to_string())]));
        ignored_fields[0].mod_time = Some(time::OffsetDateTime::UNIX_EPOCH);
        assert!(
            remote_tuple_publication_parts_match(&expected, &ignored_fields),
            "the publication fence must retain its existing checksum/index/mod-time compatibility contract"
        );

        let zero_actual_size = vec![ObjectPartInfo {
            actual_size: 0,
            ..publication_part(1)
        }];
        assert!(
            !remote_tuple_publication_parts_match(&zero_actual_size, &expected),
            "the publication fence compares raw part actual sizes without the broader comparator's fallback"
        );
    }

    #[test]
    fn publication_source_match_rejects_object_etag_and_identity_mutations() {
        let expected = publication_source(vec![publication_part(1)]);
        assert!(remote_tuple_publication_object_source_matches(&expected, &expected));

        let mut current = expected.clone();
        current.etag = Some("changed-object-etag".to_string());
        assert!(!remote_tuple_publication_object_source_matches(&expected, &current));

        let mut current = expected.clone();
        current.checksum = Some(Bytes::from_static(b"changed-checksum"));
        assert!(!remote_tuple_publication_object_source_matches(&expected, &current));

        let mut current = expected.clone();
        current.actual_size += 1;
        assert!(!remote_tuple_publication_object_source_matches(&expected, &current));

        let mut current = expected.clone();
        current.data_dir = Some(Uuid::new_v4());
        assert!(!remote_tuple_publication_object_source_matches(&expected, &current));

        let mut current = expected.clone();
        current.version_id = Some(Uuid::new_v4());
        assert!(!remote_tuple_publication_object_source_matches(&expected, &current));

        let mut current = expected.clone();
        current.mod_time = current.mod_time.map(|mod_time| mod_time + time::Duration::SECOND);
        assert!(!remote_tuple_publication_object_source_matches(&expected, &current));
    }

    #[test]
    fn publication_source_match_preserves_effective_actual_size_compatibility() {
        let expected = publication_source(vec![publication_part(1)]);
        let current = ObjectInfo {
            actual_size: 0,
            ..expected.clone()
        };

        assert_eq!(
            expected.get_actual_size().expect("expected size should be valid"),
            current.get_actual_size().expect("current size should be valid")
        );
        assert!(remote_tuple_publication_object_source_matches(&expected, &current));
    }

    #[test]
    fn publication_source_match_rejects_duplicate_parts_through_the_full_fence() {
        let expected = publication_source(vec![publication_part(1), publication_part(1)]);
        let current = ObjectInfo {
            parts: Arc::new(vec![publication_part(1), publication_part(2)]),
            ..expected.clone()
        };

        assert!(
            !remote_tuple_publication_object_source_matches(&expected, &current),
            "the full source fence must reject the original non-bijective false-positive"
        );
    }

    #[test]
    fn publication_source_match_handles_10_000_reversed_parts_without_payload_cloning() {
        let parts = Arc::new((1..=10_000).map(publication_part).collect::<Vec<_>>());
        let mut reversed = parts.as_ref().clone();
        reversed.reverse();
        let expected = publication_source(Vec::new());
        let expected = ObjectInfo {
            parts: Arc::clone(&parts),
            ..expected
        };
        let current = ObjectInfo {
            parts: Arc::new(reversed),
            ..expected.clone()
        };
        let expected_parts = Arc::clone(&expected.parts);

        assert!(remote_tuple_publication_object_source_matches(&expected, &current));
        assert!(Arc::ptr_eq(&expected.parts, &expected_parts));
    }

    #[tokio::test]
    async fn publication_commit_guard_rejects_an_etag_only_source_change() {
        let ctx = Arc::new(crate::runtime::instance::InstanceContext::new());
        let (_first_dirs, first_set) = make_local_set_disks_with_ctx(4, 2, Arc::clone(&ctx)).await;
        let (_second_dirs, second_set) = make_local_set_disks_with_ctx(4, 2, Arc::clone(&ctx)).await;
        let store =
            Arc::new(new_prepared_reader_test_store_with_ctx(&[Arc::clone(&first_set), Arc::clone(&second_set)], ctx).await);
        let bucket = "publication-etag-source-change";
        let object = "source.bin";
        for set in [&first_set, &second_set] {
            set.make_bucket(bucket, &MakeBucketOptions::default())
                .await
                .expect("publication ETag test bucket should be created");
        }

        let mut source_body = PutObjReader::from_vec(b"source body".to_vec());
        first_set
            .put_object(bucket, object, &mut source_body, &ObjectOptions::default())
            .await
            .expect("publication source should be written");
        let source = first_set
            .get_object_info(
                bucket,
                object,
                &ObjectOptions {
                    include_part_checksums: true,
                    ..Default::default()
                },
            )
            .await
            .expect("publication source should be readable");
        let publication = store
            .acquire_remote_tuple_publication_fence(bucket, 0, &source, false)
            .await
            .expect("the source snapshot should produce a publication capability");

        let changed = first_set
            .put_object_metadata(
                bucket,
                object,
                &ObjectOptions {
                    eval_metadata: Some(HashMap::from([("etag".to_string(), "changed-etag".to_string())])),
                    ..Default::default()
                },
            )
            .await
            .expect("the source ETag should be updated in place");
        assert_ne!(source.etag, changed.etag);
        let unchanged_except_etag = ObjectInfo {
            etag: source.etag.clone(),
            ..changed.clone()
        };
        assert!(
            remote_tuple_publication_object_source_matches(&source, &unchanged_except_etag),
            "the persisted source update fixture must differ only by object ETag"
        );

        let encoded = encode_dir_object(object);
        let err = match publication.into_commit_guard(1, bucket, &encoded).await {
            Ok(_) => panic!("the publication guard must reject an ETag-only source change"),
            Err(err) => err,
        };
        assert!(matches!(err, Error::DataMovementOverwriteErr(_, _, _)));
        assert!(
            second_set
                .get_object_info(bucket, object, &ObjectOptions::default())
                .await
                .is_err(),
            "a rejected publication must not create a target object"
        );
    }

    #[tokio::test]
    async fn generic_data_movement_put_rejects_transition_ownership_without_capability() {
        let (_dirs, set) = make_local_set_disks(4, 2).await;
        let bucket = "unfenced-transition-publication";
        set.make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("unfenced publication bucket should be created");
        let mut metadata = HashMap::new();
        rustfs_utils::http::metadata_compat::insert_str(
            &mut metadata,
            rustfs_utils::http::SUFFIX_TRANSITION_STATUS,
            TRANSITION_COMPLETE.to_string(),
        );
        let mut body = PutObjReader::from_vec(b"must not publish".to_vec());
        let err = set
            .put_object(
                bucket,
                "unfenced.bin",
                &mut body,
                &ObjectOptions {
                    data_movement: true,
                    user_defined: metadata,
                    ..Default::default()
                },
            )
            .await
            .expect_err("transition ownership must require the typed publication entry point");
        assert!(err.to_string().contains("publication capability"));
    }

    #[test]
    fn select_snapshot_version_matching_normalizes_null_and_uuid_forms() {
        let nil = Uuid::nil();
        for actual in [None, Some(nil)] {
            assert!(select_snapshot_version_matches(actual, "null"));
            assert!(select_snapshot_version_matches(actual, "NULL"));
            assert!(select_snapshot_version_matches(actual, &nil.to_string()));
        }

        let version = Uuid::new_v4();
        assert!(select_snapshot_version_matches(Some(version), &version.to_string().to_uppercase()));
        assert!(!select_snapshot_version_matches(Some(version), "null"));
        assert!(!select_snapshot_version_matches(Some(version), "not-a-version"));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn select_snapshot_reader_rolls_back_bytes_when_lock_is_lost_during_poll() {
        let (lease, signal, client) = refresh_failure_test_lease("select-snapshot-lock-loss").await;

        let (poll_started_tx, poll_started_rx) = tokio::sync::oneshot::channel();
        let (resume_tx, resume_rx) = std::sync::mpsc::channel();
        let release_client = Arc::clone(&client);
        let release_lease = Arc::clone(&lease);
        let release_signal = Arc::clone(&signal);
        let release_task = tokio::spawn(async move {
            poll_started_rx.await.expect("reader poll should start");
            release_client.reject_refreshes();
            release_client
                .wait_for_rejected_refresh(Duration::from_secs(5))
                .await
                .expect("refresh rejection should be observed");
            tokio::time::timeout(Duration::from_secs(5), release_signal.notified())
                .await
                .expect("heartbeat should observe the rejected refresh");
            tokio::time::timeout(Duration::from_secs(5), async {
                while !release_lease.is_lost() {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("snapshot monitor should publish lock loss");
            resume_tx.send(()).expect("reader poll should still be waiting");
        });

        let mut reader = SelectObjectSnapshotReader {
            inner: Box::new(WaitForLockLossReader {
                inner: Cursor::new(b"must-not-escape".to_vec()),
                poll_started: Some(poll_started_tx),
                resume: ParkingMutex::new(resume_rx),
            }),
            lock_loss_wake: SelectObjectSnapshotLockLossWake::new(lease.subscribe_lock_loss()),
            lease,
        };
        let mut output = Vec::new();
        let error = reader
            .read_to_end(&mut output)
            .await
            .expect_err("a read that loses its lease must fail");
        release_task.await.expect("backend release task should not panic");

        assert!(signal.is_lost(), "heartbeat should report the rejected refresh");
        assert!(output.is_empty(), "bytes read during the failed poll must be rolled back");
        assert_eq!(error.kind(), std::io::ErrorKind::Other);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn select_snapshot_reader_checks_guards_before_monitor_runs() {
        let (guard, signal, client) = refresh_failure_test_guard("select-snapshot-eof-fence").await;
        client.reject_refreshes();
        client
            .wait_for_rejected_refresh(Duration::from_secs(5))
            .await
            .expect("refresh rejection should be observed");
        tokio::time::timeout(Duration::from_secs(5), signal.notified())
            .await
            .expect("heartbeat should observe the rejected refresh");

        let lease = Arc::new(SelectObjectSnapshotLease::new(vec![guard]));
        assert!(!lease.is_lost(), "current-thread monitor must not run before the synchronous read");
        let mut reader = SelectObjectSnapshotReader {
            inner: Box::new(Cursor::new(b"old-generation".to_vec())),
            lock_loss_wake: SelectObjectSnapshotLockLossWake::new(lease.subscribe_lock_loss()),
            lease,
        };
        let mut output = Vec::new();

        let error = reader
            .read_to_end(&mut output)
            .await
            .expect_err("EOF fence must reject a lease lost before its monitor is scheduled");

        assert!(output.is_empty(), "bytes from a known-lost snapshot must not escape");
        assert_eq!(error.kind(), std::io::ErrorKind::Other);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn select_snapshot_lock_loss_is_broadcast_to_remaining_pending_readers() {
        let (first_guard, first_signal, first_client) = refresh_failure_test_guard("select-snapshot-pending-first-lock").await;
        let (second_guard, second_signal, second_client) =
            refresh_failure_test_guard("select-snapshot-pending-second-lock").await;
        let lease = Arc::new(SelectObjectSnapshotLease::new(vec![first_guard, second_guard]));
        let dropped_reader = SelectObjectSnapshotReader {
            inner: Box::new(PermanentlyPendingReader { poll_started: None }),
            lock_loss_wake: SelectObjectSnapshotLockLossWake::new(lease.subscribe_lock_loss()),
            lease: Arc::clone(&lease),
        };
        drop(dropped_reader);

        let (first_started_tx, first_started_rx) = tokio::sync::oneshot::channel();
        let (second_started_tx, second_started_rx) = tokio::sync::oneshot::channel();
        let mut first_reader = SelectObjectSnapshotReader {
            inner: Box::new(PermanentlyPendingReader {
                poll_started: Some(first_started_tx),
            }),
            lock_loss_wake: SelectObjectSnapshotLockLossWake::new(lease.subscribe_lock_loss()),
            lease: Arc::clone(&lease),
        };
        let mut second_reader = SelectObjectSnapshotReader {
            inner: Box::new(PermanentlyPendingReader {
                poll_started: Some(second_started_tx),
            }),
            lock_loss_wake: SelectObjectSnapshotLockLossWake::new(lease.subscribe_lock_loss()),
            lease,
        };
        let first_read_task = tokio::spawn(async move {
            let mut byte = [0_u8; 1];
            first_reader.read(&mut byte).await
        });
        let second_read_task = tokio::spawn(async move {
            let mut byte = [0_u8; 1];
            second_reader.read(&mut byte).await
        });

        first_started_rx.await.expect("first inner reader should reach Poll::Pending");
        second_started_rx
            .await
            .expect("second inner reader should reach Poll::Pending");
        second_client.reject_refreshes();
        second_client
            .wait_for_rejected_refresh(Duration::from_secs(5))
            .await
            .expect("refresh rejection should be observed");
        let (first_result, second_result) = tokio::join!(
            tokio::time::timeout(Duration::from_secs(5), first_read_task),
            tokio::time::timeout(Duration::from_secs(5), second_read_task),
        );
        for result in [first_result, second_result] {
            let error = result
                .expect("lock loss should wake every reader whose inner I/O remains pending")
                .expect("reader task should not panic")
                .expect_err("lost snapshot lease must fail every pending read");
            assert_eq!(error.kind(), std::io::ErrorKind::Other);
        }

        assert!(!first_client.refreshes_rejected());
        assert!(!first_signal.is_lost());
        assert!(second_signal.is_lost());
    }

    #[test]
    fn tier_delete_entry_is_prepared_and_prefix_legacy_fails_closed() {
        let identity = [9_u8; 32];
        let mut metadata = HashMap::new();
        rustfs_utils::http::metadata_compat::insert_str(
            &mut metadata,
            rustfs_utils::http::metadata_compat::SUFFIX_TRANSITION_TIER_DESTINATION_ID,
            rustfs_utils::crypto::hex(identity),
        );
        let version_id = Uuid::from_u128(1);
        let data_dir = Uuid::from_u128(2);
        let source = ObjectInfo {
            bucket: "bucket".to_string(),
            name: "object".to_string(),
            version_id: Some(version_id),
            data_dir: Some(data_dir),
            user_defined: Arc::new(metadata),
            transitioned_object: TransitionedObject {
                name: "remote/object".to_string(),
                version_id: "remote-version".to_string(),
                tier: "WARM".to_string(),
                status: TRANSITION_COMPLETE.to_string(),
                ..Default::default()
            },
            transition_version_state: rustfs_filemeta::TransitionVersionState::Exact,
            ..Default::default()
        };
        let entry = build_tier_delete_journal_entry(
            "bucket",
            "object",
            &ObjectOptions {
                version_id: Some(version_id.to_string()),
                versioned: true,
                ..Default::default()
            },
            &source,
        )
        .expect("transition source should produce a journal entry")
        .expect("completed transition should be journaled");

        assert_eq!(entry.state, TierDeleteJournalState::Prepared);
        assert_eq!(entry.backend_identity, Some(identity));
        let data_dir_string = data_dir.to_string();
        assert_eq!(
            entry.source.as_ref().and_then(|source| source.data_dir.as_deref()),
            Some(data_dir_string.as_str())
        );

        let mut unknown = source.clone();
        unknown.transition_version_state = rustfs_filemeta::TransitionVersionState::Unknown;
        assert!(
            build_tier_delete_journal_entry(
                "bucket",
                "object",
                &ObjectOptions {
                    delete_prefix: true,
                    versioned: true,
                    ..Default::default()
                },
                &unknown,
            )
            .expect_err("recursive prefix delete must fail closed for legacy Unknown metadata")
            .to_string()
            .contains("legacy Unknown")
        );

        assert!(
            build_tier_delete_journal_entry(
                "bucket",
                "object",
                &ObjectOptions {
                    delete_prefix: true,
                    delete_prefix_object: true,
                    versioned: true,
                    lifecycle_delete_all: Some(crate::object_api::LifecycleDeleteAllRequest {
                        version_id: Some(version_id),
                        delete_marker: false,
                        action: rustfs_scanner_metrics::metrics::IlmAction::DeleteAllVersionsAction,
                        rule_id: "delete-all".to_string(),
                        phase: crate::object_api::LifecycleDeleteAllPhase::Preflight,
                    }),
                    ..Default::default()
                },
                &unknown,
            )
            .expect("lifecycle exact-object delete-all may use its free-version fallback")
            .is_none()
        );

        let mut identity_less = source;
        identity_less.user_defined = Arc::new(HashMap::new());
        assert!(
            build_tier_delete_journal_entry(
                "bucket",
                "object",
                &ObjectOptions {
                    delete_prefix: true,
                    versioned: true,
                    ..Default::default()
                },
                &identity_less,
            )
            .expect_err("recursive prefix delete must fail closed without destination identity")
            .to_string()
            .contains("requires a stable transitioned source")
        );
    }

    #[test]
    fn tier_delete_walk_only_accepts_explicit_limit_cancellation() {
        let cancelled = Error::OperationCanceled;
        assert!(tier_delete_walk_cancellation_is_expected(true, true, &cancelled));
        assert!(!tier_delete_walk_cancellation_is_expected(false, true, &cancelled));
        assert!(!tier_delete_walk_cancellation_is_expected(true, false, &cancelled));
        assert!(!tier_delete_walk_cancellation_is_expected(true, true, &Error::other("scan failed")));
    }

    #[test]
    fn tier_delete_walk_results_prioritize_real_errors_over_cancellation() {
        let err = combine_tier_delete_walk_results([Err(Error::OperationCanceled), Ok(()), Err(StorageError::FileAccessDenied)])
            .expect_err("a real walk error must not be hidden by earlier cancellation");
        assert_eq!(err, StorageError::FileAccessDenied);

        assert_eq!(
            combine_tier_delete_walk_results([Ok(()), Err(Error::OperationCanceled)])
                .expect_err("cancellation must remain visible when there is no real error"),
            Error::OperationCanceled
        );
    }

    impl Drop for BodyCacheHookGuard {
        fn drop(&mut self) {
            clear_get_object_body_cache_hook();
        }
    }

    #[test]
    fn delete_marker_data_movement_falls_back_when_only_source_pool_has_object() {
        let target = select_data_movement_target_pool(Ok(1), 1, true).unwrap();
        assert_eq!(target, None);
    }

    #[test]
    fn delete_marker_data_movement_falls_back_when_version_does_not_exist_yet() {
        let err = StorageError::ObjectNotFound("bucket".to_string(), "object".to_string());
        let target = select_data_movement_target_pool(Err(err), 1, true).unwrap();
        assert_eq!(target, None);
    }

    #[test]
    fn non_delete_marker_data_movement_keeps_existing_pool() {
        let target = select_data_movement_target_pool(Ok(0), 1, false).unwrap();
        assert_eq!(target, Some(0));
    }

    #[test]
    fn equivalent_data_movement_delete_marker_requires_same_version_and_mod_time() {
        let version_id = Uuid::nil();
        let mod_time = OffsetDateTime::UNIX_EPOCH;
        let source = ObjectInfo {
            version_id: Some(version_id),
            delete_marker: true,
            mod_time: Some(mod_time),
            ..Default::default()
        };
        let target = source.clone();

        assert!(is_equivalent_data_movement_delete_marker(&source, &target));

        let mismatched = ObjectInfo {
            mod_time: Some(mod_time + Duration::from_secs(1)),
            ..target
        };
        assert!(!is_equivalent_data_movement_delete_marker(&source, &mismatched));
    }

    #[test]
    fn equivalent_data_movement_delete_marker_accepts_distinct_local_free_version_ids() {
        let mut source = ObjectInfo {
            version_id: Some(Uuid::from_u128(1)),
            delete_marker: true,
            mod_time: Some(OffsetDateTime::UNIX_EPOCH),
            ..Default::default()
        };
        rustfs_utils::http::insert_str(
            Arc::make_mut(&mut source.user_defined),
            rustfs_utils::http::SUFFIX_TIER_FV_ID,
            Uuid::from_u128(2).to_string(),
        );
        let mut target = source.clone();
        rustfs_utils::http::insert_str(
            Arc::make_mut(&mut target.user_defined),
            rustfs_utils::http::SUFFIX_TIER_FV_ID,
            Uuid::from_u128(3).to_string(),
        );

        assert!(is_equivalent_data_movement_delete_marker(&source, &target));

        Arc::make_mut(&mut target.user_defined).insert(
            format!("{}{}", rustfs_utils::http::MINIO_INTERNAL_PREFIX, rustfs_utils::http::SUFFIX_TIER_FV_ID),
            Uuid::from_u128(4).to_string(),
        );
        assert!(!is_equivalent_data_movement_delete_marker(&source, &target));
    }

    #[test]
    fn equivalent_data_movement_delete_marker_accepts_replication_alias_expansion() {
        let key = format!(
            "{}{}",
            rustfs_utils::http::MINIO_INTERNAL_PREFIX,
            rustfs_utils::http::SUFFIX_REPLICATION_STATUS
        );
        let timestamp_key = format!(
            "{}{}",
            rustfs_utils::http::MINIO_INTERNAL_PREFIX,
            rustfs_utils::http::SUFFIX_REPLICATION_TIMESTAMP
        );
        let source = ObjectInfo {
            version_id: Some(Uuid::from_u128(1)),
            delete_marker: true,
            mod_time: Some(OffsetDateTime::UNIX_EPOCH),
            user_defined: Arc::new(HashMap::from([
                (key.clone(), "arn=COMPLETED;".to_string()),
                (timestamp_key, "1970-01-01T00:00:01Z".to_string()),
            ])),
            ..Default::default()
        };
        let mut target = source.clone();
        rustfs_utils::http::insert_str(
            Arc::make_mut(&mut target.user_defined),
            rustfs_utils::http::SUFFIX_REPLICATION_STATUS,
            "arn=COMPLETED;".to_string(),
        );
        rustfs_utils::http::insert_str(
            Arc::make_mut(&mut target.user_defined),
            rustfs_utils::http::SUFFIX_REPLICATION_TIMESTAMP,
            (OffsetDateTime::UNIX_EPOCH + time::Duration::SECOND).to_string(),
        );
        assert!(is_equivalent_data_movement_delete_marker(&source, &target));

        Arc::make_mut(&mut target.user_defined).insert(key, "arn=FAILED;".to_string());
        assert!(!is_equivalent_data_movement_delete_marker(&source, &target));
    }

    #[test]
    fn equivalent_data_movement_delete_marker_ignores_target_bucket_incarnation_fence() {
        let source = ObjectInfo {
            version_id: Some(Uuid::from_u128(1)),
            delete_marker: true,
            mod_time: Some(OffsetDateTime::UNIX_EPOCH),
            ..Default::default()
        };
        let mut target = source.clone();
        rustfs_utils::http::insert_str(
            Arc::make_mut(&mut target.user_defined),
            rustfs_utils::http::SUFFIX_BUCKET_INCARNATION_ID,
            Uuid::from_u128(2).to_string(),
        );

        assert!(is_equivalent_data_movement_delete_marker(&source, &target));
    }

    #[test]
    fn data_movement_delete_marker_source_requires_persisted_mod_time() {
        let source = ObjectInfo {
            delete_marker: true,
            ..Default::default()
        };
        assert!(!is_expected_data_movement_delete_marker_source(&source, None));

        let source = ObjectInfo {
            mod_time: Some(OffsetDateTime::UNIX_EPOCH),
            ..source
        };
        assert!(is_expected_data_movement_delete_marker_source(&source, Some(OffsetDateTime::UNIX_EPOCH)));
        assert!(!is_expected_data_movement_delete_marker_source(&source, None));
    }

    #[test]
    fn data_movement_delete_marker_uses_current_source_replication_state() {
        let expected_timestamp = OffsetDateTime::UNIX_EPOCH + time::Duration::SECOND;
        let timestamp = expected_timestamp.to_string();
        let mut metadata = HashMap::new();
        rustfs_utils::http::insert_str(
            &mut metadata,
            rustfs_utils::http::SUFFIX_REPLICA_STATUS,
            ReplicationStatusType::Replica.to_string(),
        );
        rustfs_utils::http::insert_str(&mut metadata, rustfs_utils::http::SUFFIX_REPLICA_TIMESTAMP, timestamp.clone());
        rustfs_utils::http::insert_str(&mut metadata, rustfs_utils::http::SUFFIX_REPLICATION_TIMESTAMP, timestamp);
        rustfs_utils::http::insert_str(
            &mut metadata,
            rustfs_utils::http::SUFFIX_REPLICATION_STATUS,
            "arn=COMPLETED;".to_string(),
        );
        rustfs_utils::http::insert_str(
            &mut metadata,
            &format!(
                "{}{}",
                rustfs_utils::http::SUFFIX_REPLICATION_RESET_ARN_PREFIX,
                "arn:minio:replication::TenantA:bucket"
            ),
            "reset-id".to_string(),
        );
        rustfs_utils::http::insert_str(
            &mut metadata,
            &format!(
                "{}{}",
                rustfs_utils::http::SUFFIX_REPLICATION_DELETE_MARKER_VERSION_ARN_PREFIX,
                "arn:minio:replication::TenantA:bucket"
            ),
            "target-version".to_string(),
        );
        let source = ObjectInfo {
            delete_marker: true,
            mod_time: Some(OffsetDateTime::UNIX_EPOCH),
            replication_status_internal: Some("arn=COMPLETED;".to_string()),
            replication_decision: "arn=replicate;".to_string(),
            user_defined: Arc::new(metadata),
            ..Default::default()
        };
        let opts = ObjectOptions {
            mod_time: source.mod_time,
            delete_replication: Some(ReplicationState {
                replication_status_internal: Some("arn=PENDING;".to_string()),
                ..Default::default()
            }),
            ..Default::default()
        };

        let target_opts = current_data_movement_delete_marker_opts(&source, &opts).expect("valid current source state");
        let state = target_opts.delete_replication.as_ref().expect("current replication state");
        assert_eq!(state.replication_status_internal.as_deref(), Some("arn=COMPLETED;"));
        assert_eq!(state.replica_status, crate::bucket::replication::ReplicationStatusType::Replica);
        assert_eq!(state.replica_timestamp, Some(expected_timestamp));
        assert_eq!(state.replication_timestamp, state.replica_timestamp);
        assert_eq!(state.replicate_decision_str, "arn=replicate;");
        assert_eq!(
            state
                .reset_statuses_map
                .get("arn:minio:replication::TenantA:bucket")
                .map(String::as_str),
            Some("reset-id")
        );
        assert_eq!(
            state
                .target_delete_marker_version_ids
                .get("arn:minio:replication::TenantA:bucket")
                .map(String::as_str),
            Some("target-version")
        );
    }

    #[test]
    fn data_movement_delete_marker_rejects_corrupt_target_version_maps() {
        let suffix = format!("{}not-an-arn", rustfs_utils::http::SUFFIX_REPLICATION_DELETE_MARKER_VERSION_ARN_PREFIX);
        let mut malformed = HashMap::new();
        rustfs_utils::http::insert_str(&mut malformed, &suffix, "target-version".to_string());
        let malformed_source = ObjectInfo {
            delete_marker: true,
            mod_time: Some(OffsetDateTime::UNIX_EPOCH),
            user_defined: Arc::new(malformed),
            ..Default::default()
        };
        assert!(current_data_movement_delete_marker_opts(&malformed_source, &ObjectOptions::default()).is_none());

        let mut conflicted = HashMap::new();
        let suffix = format!(
            "{}arn:minio:replication::target:bucket",
            rustfs_utils::http::SUFFIX_REPLICATION_DELETE_MARKER_VERSION_ARN_PREFIX
        );
        rustfs_utils::http::insert_str(&mut conflicted, &suffix, "target-version-a".to_string());
        conflicted.insert(
            format!("{}{suffix}", rustfs_utils::http::MINIO_INTERNAL_PREFIX),
            "target-version-b".to_string(),
        );
        let conflicted_source = ObjectInfo {
            user_defined: Arc::new(conflicted),
            ..malformed_source.clone()
        };
        assert!(current_data_movement_delete_marker_opts(&conflicted_source, &ObjectOptions::default()).is_none());

        let mut over_cap = HashMap::new();
        for index in 0..=1_000 {
            let suffix = format!(
                "{}arn:minio:replication::target:bucket-{index}",
                rustfs_utils::http::SUFFIX_REPLICATION_DELETE_MARKER_VERSION_ARN_PREFIX
            );
            rustfs_utils::http::insert_str(&mut over_cap, &suffix, format!("target-version-{index}"));
        }
        let over_cap_source = ObjectInfo {
            user_defined: Arc::new(over_cap),
            ..malformed_source
        };
        assert!(current_data_movement_delete_marker_opts(&over_cap_source, &ObjectOptions::default()).is_none());
    }

    #[test]
    fn data_movement_delete_marker_normalizes_legacy_missing_replication_timestamps() {
        let mut source_metadata = HashMap::new();
        rustfs_utils::http::insert_str(
            &mut source_metadata,
            rustfs_utils::http::SUFFIX_REPLICA_STATUS,
            ReplicationStatusType::Replica.to_string(),
        );
        rustfs_utils::http::insert_str(
            &mut source_metadata,
            rustfs_utils::http::SUFFIX_REPLICATION_STATUS,
            "arn=COMPLETED;".to_string(),
        );
        let source = ObjectInfo {
            delete_marker: true,
            mod_time: Some(OffsetDateTime::UNIX_EPOCH),
            replication_status_internal: Some("arn=COMPLETED;".to_string()),
            user_defined: Arc::new(source_metadata),
            ..Default::default()
        };

        let target_opts = current_data_movement_delete_marker_opts(&source, &ObjectOptions::default())
            .expect("legacy status-only metadata should remain migratable");
        let state = target_opts
            .delete_replication
            .expect("replication state should be reconstructed");
        assert_eq!(state.replica_timestamp, Some(OffsetDateTime::UNIX_EPOCH));
        assert_eq!(state.replication_timestamp, Some(OffsetDateTime::UNIX_EPOCH));

        let mut target_metadata = (*source.user_defined).clone();
        let epoch = OffsetDateTime::UNIX_EPOCH
            .format(&time::format_description::well_known::Rfc3339)
            .unwrap();
        rustfs_utils::http::insert_str(&mut target_metadata, rustfs_utils::http::SUFFIX_REPLICA_TIMESTAMP, epoch.clone());
        rustfs_utils::http::insert_str(&mut target_metadata, rustfs_utils::http::SUFFIX_REPLICATION_TIMESTAMP, epoch);
        assert!(is_equivalent_data_movement_delete_marker_metadata(&source.user_defined, &target_metadata));
    }

    #[test]
    fn equivalent_data_movement_delete_marker_rejects_metadata_and_replication_mismatch() {
        let version_id = Uuid::nil();
        let mod_time = OffsetDateTime::UNIX_EPOCH;
        let source = ObjectInfo {
            version_id: Some(version_id),
            delete_marker: true,
            mod_time: Some(mod_time),
            user_defined: Arc::new(HashMap::from([("x-amz-meta-source".to_string(), "true".to_string())])),
            replication_status_internal: Some("arn:minio:replication:target=COMPLETED;".to_string()),
            version_purge_status_internal: Some("arn:minio:replication:target=PENDING;".to_string()),
            ..Default::default()
        };

        let mut target = source.clone();
        target.user_defined = Arc::new(HashMap::from([("x-amz-meta-source".to_string(), "false".to_string())]));
        assert!(!is_equivalent_data_movement_delete_marker(&source, &target));

        let mut target = source.clone();
        target.replication_status_internal = Some("arn:minio:replication:target=FAILED;".to_string());
        assert!(!is_equivalent_data_movement_delete_marker(&source, &target));

        let mut target = source.clone();
        target.version_purge_status_internal = Some("arn:minio:replication:target=COMPLETE;".to_string());
        assert!(!is_equivalent_data_movement_delete_marker(&source, &target));
    }

    #[test]
    fn equivalent_data_movement_delete_marker_rejects_live_object() {
        let source = ObjectInfo {
            delete_marker: true,
            ..Default::default()
        };
        let target = ObjectInfo {
            delete_marker: false,
            ..source.clone()
        };

        assert!(!is_equivalent_data_movement_delete_marker(&source, &target));
    }

    #[test]
    fn data_movement_delete_marker_resume_accepts_equivalent_target() {
        let source = ObjectInfo {
            version_id: Some(Uuid::nil()),
            delete_marker: true,
            mod_time: Some(OffsetDateTime::UNIX_EPOCH),
            ..Default::default()
        };

        let should_resume = resolve_data_movement_delete_marker_resume_result(Ok(Some(source.clone())), &source, 0, 1)
            .expect("equivalent delete marker target should be evaluated");

        assert!(should_resume);
    }

    #[test]
    fn data_movement_delete_marker_resume_rejects_source_pool_target() {
        let source = ObjectInfo {
            version_id: Some(Uuid::nil()),
            delete_marker: true,
            mod_time: Some(OffsetDateTime::UNIX_EPOCH),
            ..Default::default()
        };

        let should_resume = resolve_data_movement_delete_marker_resume_result(Ok(Some(source.clone())), &source, 0, 0)
            .expect("source-pool target should be rejected before target lookup");

        assert!(!should_resume);
    }

    #[test]
    fn data_movement_resume_target_prefers_selected_non_source_pool() {
        let target_pool_idx = resolve_data_movement_resume_target_pool(2, Some(3), 1);
        assert_eq!(target_pool_idx, 2);
    }

    #[test]
    fn data_movement_resume_target_uses_resolved_non_source_pool_when_selected_is_source() {
        let target_pool_idx = resolve_data_movement_resume_target_pool(1, Some(3), 1);
        assert_eq!(target_pool_idx, 3);
        assert!(should_check_data_movement_resume_target(1, target_pool_idx));
    }

    #[test]
    fn data_movement_resume_target_keeps_source_when_no_other_pool_is_available() {
        let target_pool_idx = resolve_data_movement_resume_target_pool(1, None, 1);
        assert_eq!(target_pool_idx, 1);
    }

    #[test]
    fn data_movement_delete_marker_resume_propagates_target_lookup_error() {
        let source = ObjectInfo {
            delete_marker: true,
            ..Default::default()
        };
        let result = resolve_data_movement_delete_marker_resume_result(Err(Error::SlowDown), &source, 0, 1);

        assert!(matches!(result, Err(Error::SlowDown)));
    }

    fn tiered_equivalence_source() -> FileInfo {
        let version_id = Uuid::nil();
        let transition_version_id = Uuid::new_v4();
        let mod_time = OffsetDateTime::UNIX_EPOCH;

        FileInfo {
            version_id: Some(version_id),
            size: 1024,
            mod_time: Some(mod_time),
            checksum: Some(Bytes::from_static(b"checksum")),
            transition_status: TRANSITION_COMPLETE.to_string(),
            transitioned_objname: "remote/object".to_string(),
            transition_tier: "WARM".to_string(),
            transition_version_id: Some(transition_version_id),
            replication_state_internal: Some(replication_state_to_filemeta(&ReplicationState {
                replication_status_internal: Some("arn:minio:replication:target=COMPLETED;".to_string()),
                targets: replication_statuses_map("arn:minio:replication:target=COMPLETED;"),
                version_purge_status_internal: Some("arn:minio:replication:target=PENDING;".to_string()),
                purge_targets: version_purge_statuses_map("arn:minio:replication:target=PENDING;"),
                ..Default::default()
            })),
            metadata: HashMap::from([
                ("etag".to_string(), "etag-value".to_string()),
                ("x-amz-meta-key".to_string(), "metadata-value".to_string()),
                (rustfs_utils::http::AMZ_OBJECT_TAGGING.to_string(), "tag=value".to_string()),
                ("expires".to_string(), "1970-01-01T00:33:20Z".to_string()),
            ]),
            ..Default::default()
        }
    }

    fn tiered_equivalence_target(source: &FileInfo) -> ObjectInfo {
        ObjectInfo::from_file_info(source, "bucket", "object", source.version_id.is_some())
    }

    #[test]
    fn equivalent_data_movement_tiered_object_accepts_matching_persisted_metadata() {
        let source = tiered_equivalence_source();
        let target = tiered_equivalence_target(&source);

        assert!(is_equivalent_data_movement_tiered_object(&source, &target));
    }

    #[test]
    fn tiered_data_movement_source_match_rejects_transition_identity_changes() {
        let source = tiered_equivalence_source();
        assert!(tiered_data_movement_source_matches(&source, &source).expect("matching source metadata should parse"));

        let mut changed_remote = source.clone();
        changed_remote.transitioned_objname = "remote/replaced".to_string();
        assert!(!tiered_data_movement_source_matches(&source, &changed_remote).expect("changed remote metadata should parse"));

        let mut changed_backend = source.clone();
        rustfs_utils::http::metadata_compat::insert_str(
            &mut changed_backend.metadata,
            rustfs_utils::http::metadata_compat::SUFFIX_TRANSITION_TIER_DESTINATION_ID,
            rustfs_utils::crypto::hex([9; 32]),
        );
        assert!(!tiered_data_movement_source_matches(&source, &changed_backend).expect("backend metadata should parse"));
    }

    #[test]
    fn equivalent_data_movement_tiered_object_uses_logical_compressed_and_encrypted_sizes() {
        let mut compressed = tiered_equivalence_source();
        compressed.size = 600;
        rustfs_utils::http::insert_str(&mut compressed.metadata, rustfs_utils::http::SUFFIX_COMPRESSION, "S2".to_string());
        rustfs_utils::http::insert_str(&mut compressed.metadata, rustfs_utils::http::SUFFIX_ACTUAL_SIZE, "1024".to_string());
        let compressed_target = tiered_equivalence_target(&compressed);
        assert!(is_equivalent_data_movement_tiered_object(&compressed, &compressed_target));

        let mut encrypted = tiered_equivalence_source();
        encrypted.size = 640;
        encrypted.metadata.insert(
            rustfs_utils::http::object_encryption_keys::INTERNAL_ENCRYPTION_KEY_ID_HEADER.to_string(),
            "key-id".to_string(),
        );
        encrypted.metadata.insert(
            rustfs_utils::http::object_encryption_keys::INTERNAL_ENCRYPTION_ORIGINAL_SIZE_HEADER.to_string(),
            "1024".to_string(),
        );
        let encrypted_target = tiered_equivalence_target(&encrypted);
        assert!(is_equivalent_data_movement_tiered_object(&encrypted, &encrypted_target));
    }

    #[test]
    fn equivalent_data_movement_tiered_object_accepts_transition_alias_expansion() {
        let mut source = tiered_equivalence_source();
        let suffix = rustfs_utils::http::SUFFIX_TRANSITION_TIER;
        source.metadata.insert(
            format!("{}{suffix}", rustfs_utils::http::MINIO_INTERNAL_PREFIX),
            source.transition_tier.clone(),
        );
        let mut target = tiered_equivalence_target(&source);
        Arc::make_mut(&mut target.user_defined)
            .insert(rustfs_utils::http::internal_key_rustfs(suffix), source.transition_tier.clone());

        assert!(is_equivalent_data_movement_tiered_object(&source, &target));
    }

    #[test]
    fn equivalent_data_movement_tiered_object_requires_hydrated_part_checksums() {
        let mut source = tiered_equivalence_source();
        source.parts = vec![rustfs_filemeta::ObjectPartInfo {
            number: 1,
            mod_time: Some(OffsetDateTime::UNIX_EPOCH + time::Duration::SECOND),
            checksums: Some(HashMap::from([("CRC32C".to_string(), "AAAAAA==".to_string())])),
            ..Default::default()
        }];
        rustfs_utils::http::insert_str(
            &mut source.metadata,
            rustfs_utils::http::SUFFIX_PART_CHECKSUMS,
            r#"[[1,[["CRC32C","AAAAAA=="]]]]"#.to_string(),
        );
        let mut target = tiered_equivalence_target(&source);
        Arc::make_mut(&mut target.parts)[0].mod_time = None;
        assert!(is_equivalent_data_movement_tiered_object(&source, &target));

        let mut missing = target;
        Arc::make_mut(&mut missing.parts)[0].checksums = None;
        assert!(!is_equivalent_data_movement_tiered_object(&source, &missing));
    }

    #[test]
    fn equivalent_data_movement_tiered_object_rejects_transition_mismatch() {
        let source = tiered_equivalence_source();
        let mut target = tiered_equivalence_target(&source);
        target.transitioned_object.name = "remote/target".to_string();

        assert!(!is_equivalent_data_movement_tiered_object(&source, &target));
    }

    #[test]
    fn equivalent_data_movement_tiered_object_rejects_transition_version_state_mismatch() {
        let mut source = tiered_equivalence_source();
        source.transition_version_state = rustfs_filemeta::TransitionVersionState::Exact;
        let mut target = tiered_equivalence_target(&source);
        target.transition_version_state = rustfs_filemeta::TransitionVersionState::Unknown;

        assert!(!is_equivalent_data_movement_tiered_object(&source, &target));
    }

    #[test]
    fn equivalent_data_movement_tiered_object_rejects_user_metadata_mismatch() {
        let source = tiered_equivalence_source();
        let mut target = tiered_equivalence_target(&source);
        target.user_defined = Arc::new(HashMap::from([("x-amz-meta-key".to_string(), "target-value".to_string())]));

        assert!(!is_equivalent_data_movement_tiered_object(&source, &target));
    }

    #[test]
    fn equivalent_data_movement_tiered_object_rejects_tag_mismatch() {
        let source = tiered_equivalence_source();
        let mut target = tiered_equivalence_target(&source);
        target.user_tags = Arc::new("tag=target".to_string());

        assert!(!is_equivalent_data_movement_tiered_object(&source, &target));
    }

    #[test]
    fn equivalent_data_movement_tiered_object_rejects_replication_mismatch() {
        let source = tiered_equivalence_source();
        let mut target = tiered_equivalence_target(&source);
        target.replication_status_internal = Some("arn:minio:replication:target=FAILED;".to_string());
        target.replication_status = ReplicationStatusType::Failed;

        assert!(!is_equivalent_data_movement_tiered_object(&source, &target));
    }

    #[test]
    fn equivalent_data_movement_tiered_object_rejects_version_purge_mismatch() {
        let source = tiered_equivalence_source();
        let mut target = tiered_equivalence_target(&source);
        target.version_purge_status_internal = Some("arn:minio:replication:target=COMPLETE;".to_string());
        target.version_purge_status = VersionPurgeStatusType::Complete;

        assert!(!is_equivalent_data_movement_tiered_object(&source, &target));
    }

    #[test]
    fn data_movement_tiered_resume_accepts_equivalent_target() {
        let source = tiered_equivalence_source();
        let target = tiered_equivalence_target(&source);

        let should_resume = resolve_data_movement_tiered_resume_result(Ok(Some(target)), &source, 0, 1)
            .expect("equivalent tiered target should be evaluated");

        assert!(should_resume);
    }

    #[test]
    fn data_movement_tiered_resume_rejects_source_pool_target() {
        let source = tiered_equivalence_source();
        let target = tiered_equivalence_target(&source);

        let should_resume = resolve_data_movement_tiered_resume_result(Ok(Some(target)), &source, 0, 0)
            .expect("source-pool target should be rejected before target lookup");

        assert!(!should_resume);
    }

    #[test]
    fn data_movement_tiered_resume_rejects_missing_target() {
        let source = FileInfo {
            version_id: Some(Uuid::nil()),
            size: 1024,
            ..Default::default()
        };

        let should_resume = resolve_data_movement_tiered_resume_result(Ok(None), &source, 0, 1)
            .expect("missing tiered target should be evaluated");

        assert!(!should_resume);
    }

    #[test]
    fn latest_object_access_delete_marker_error_returns_none_for_live_object() {
        let info = ObjectInfo::default();
        let opts = ObjectOptions::default();

        assert!(latest_object_access_delete_marker_error("bucket", "object", &info, &opts).is_none());
    }

    #[test]
    fn latest_object_access_delete_marker_error_returns_not_found_without_version_id() {
        let info = ObjectInfo {
            delete_marker: true,
            ..Default::default()
        };
        let opts = ObjectOptions::default();

        let err = latest_object_access_delete_marker_error("bucket", "object", &info, &opts)
            .expect("delete marker should stop latest-object reads");

        assert!(crate::error::is_err_object_not_found(&err));
    }

    #[test]
    fn latest_object_access_delete_marker_error_returns_method_not_allowed_for_version_read() {
        let info = ObjectInfo {
            delete_marker: true,
            ..Default::default()
        };
        let opts = ObjectOptions {
            version_id: Some("vid-1".to_string()),
            ..Default::default()
        };

        let err = latest_object_access_delete_marker_error("bucket", "object", &info, &opts)
            .expect("delete marker version reads should be rejected");

        assert!(matches!(err, Error::MethodNotAllowed));
    }

    #[test]
    fn latest_object_access_keeps_the_authoritative_purge_distinct_from_a_marker() {
        let info = ObjectInfo {
            delete_marker: true,
            version_purge_status: VersionPurgeStatusType::Pending,
            ..Default::default()
        };
        for version_id in [None, Some(Uuid::from_u128(7).to_string())] {
            let opts = ObjectOptions {
                version_id,
                ..Default::default()
            };
            let err = latest_object_access_delete_marker_error("bucket", "object", &info, &opts)
                .expect("a pending purge must reject the selected read");
            assert!(
                matches!(err, Error::ObjectVersionPurged { explicit_version } if explicit_version == opts.version_id.is_some())
            );
        }
    }

    #[test]
    fn latest_object_access_delete_marker_error_returns_not_found_for_delete_marker_lookup() {
        let info = ObjectInfo {
            delete_marker: true,
            ..Default::default()
        };
        let opts = ObjectOptions {
            version_id: Some("vid-1".to_string()),
            delete_marker: true,
            ..Default::default()
        };

        let err = latest_object_access_delete_marker_error("bucket", "object", &info, &opts)
            .expect("delete marker lookup should keep not-found semantics");

        assert!(crate::error::is_err_object_not_found(&err));
    }

    #[test]
    fn resolve_latest_object_access_returns_live_object_and_pool_idx() {
        let info = ObjectInfo::default();
        let opts = ObjectOptions::default();

        let (resolved, idx) = resolve_latest_object_access("bucket", "object", info, 7, &opts).unwrap();

        assert_eq!(idx, 7);
        assert!(!resolved.delete_marker);
    }

    #[test]
    fn resolve_latest_object_access_rejects_delete_marker_without_version_id() {
        let info = ObjectInfo {
            delete_marker: true,
            ..Default::default()
        };
        let opts = ObjectOptions::default();

        let err = resolve_latest_object_access("bucket", "object", info, 2, &opts).unwrap_err();

        assert!(crate::error::is_err_object_not_found(&err));
    }

    #[test]
    fn resolve_latest_object_access_rejects_delete_marker_version_read() {
        let info = ObjectInfo {
            delete_marker: true,
            ..Default::default()
        };
        let opts = ObjectOptions {
            version_id: Some("vid-1".to_string()),
            ..Default::default()
        };

        let err = resolve_latest_object_access("bucket", "object", info, 2, &opts).unwrap_err();

        assert!(matches!(err, Error::MethodNotAllowed));
    }

    #[tokio::test]
    async fn latest_versioned_delete_creates_a_new_marker_after_a_current_marker() {
        let ctx = Arc::new(crate::runtime::instance::InstanceContext::new());
        let (_dirs, set_disks) = make_local_set_disks_with_ctx(4, 2, Arc::clone(&ctx)).await;
        let store = Arc::new(new_prepared_reader_test_store_with_ctx(&[set_disks], ctx).await);
        crate::bucket::metadata_sys::init_bucket_metadata_sys(Arc::clone(&store), Vec::new()).await;
        let bucket = "versioned-delete-marker-identity";
        let object = "object.bin";
        let opts = ObjectOptions {
            versioned: true,
            ..Default::default()
        };

        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("bucket should be created");

        let first = store
            .handle_delete_object(bucket, object, opts.clone())
            .await
            .expect("first versioned delete should create a marker");
        let second = store
            .handle_delete_object(bucket, object, opts)
            .await
            .expect("second versioned delete should create a marker");

        assert!(first.delete_marker);
        assert!(second.delete_marker);
        assert_ne!(
            first.version_id, second.version_id,
            "each latest versioned delete must persist a distinct delete marker"
        );

        let versions = store.pools[0]
            .get_disks_by_key(object)
            .load_file_info_versions_exact(bucket, object)
            .await
            .expect("delete-marker metadata should decode")
            .expect("delete-marker metadata should be persisted");
        let marker_ids = versions
            .versions
            .iter()
            .filter(|version| version.deleted)
            .filter_map(|version| version.version_id)
            .collect::<std::collections::HashSet<_>>();
        assert!(marker_ids.contains(&first.version_id.expect("first marker should have a version id")));
        assert!(marker_ids.contains(&second.version_id.expect("second marker should have a version id")));
        assert_eq!(marker_ids.len(), 2, "both delete markers must remain durable versions");
    }

    #[tokio::test]
    async fn repeated_versioned_delete_preserves_quorum_and_legacy_backups() {
        for (batch, offline) in [(false, false), (true, false), (false, true), (true, true)] {
            let ctx = Arc::new(crate::runtime::instance::InstanceContext::new());
            let (dirs, set_disks) = make_local_set_disks_with_ctx(4, 2, Arc::clone(&ctx)).await;
            let store = Arc::new(new_prepared_reader_test_store_with_ctx(&[set_disks], ctx).await);
            crate::bucket::metadata_sys::init_bucket_metadata_sys(Arc::clone(&store), Vec::new()).await;
            let bucket = "repeated-versioned-delete-write-quorum";
            let object = "object.bin";
            let opts = ObjectOptions {
                versioned: true,
                ..Default::default()
            };
            store
                .make_bucket(
                    bucket,
                    &MakeBucketOptions {
                        versioning_enabled: true,
                        ..Default::default()
                    },
                )
                .await
                .expect("create versioned-delete fixture bucket");
            let payload = b"historical payload survives repeated deletes";
            let original = store
                .put_object(bucket, object, &mut PutObjReader::from_vec(payload.to_vec()), &opts)
                .await
                .expect("write historical object version");
            let first = store
                .delete_object_with_tier_delete_journal(bucket, object, opts.clone())
                .await
                .expect("create first delete marker");
            let set = store.pools[0].get_disks_by_key(object);
            let disks = set.disks.read().await.clone();
            let legacy = if offline {
                set.disks.write().await[3] = None;
                None
            } else {
                let transaction = Uuid::new_v4();
                disks[3]
                    .as_ref()
                    .expect("fourth disk")
                    .delete_version(
                        bucket,
                        object,
                        FileInfo {
                            name: object.to_owned(),
                            version_id: original.version_id,
                            ..Default::default()
                        },
                        false,
                        crate::disk::DeleteOptions {
                            old_data_dir: Some(transaction),
                            ..Default::default()
                        },
                    )
                    .await
                    .expect("leave an unrelated legacy backup behind the current marker");
                let path = dirs[3]
                    .path()
                    .join(bucket)
                    .join(object)
                    .join(transaction.to_string())
                    .join("xl.meta.bkp");
                let bytes = tokio::fs::read(&path).await.expect("legacy metadata backup");
                Some((transaction, path, bytes))
            };

            let second_id = if batch {
                let (deleted, errors) = store
                    .delete_objects_with_tier_delete_journal(
                        bucket,
                        vec![ObjectToDelete {
                            object_name: object.to_owned(),
                            ..Default::default()
                        }],
                        opts.clone(),
                    )
                    .await;
                assert_eq!(errors.len(), 1);
                assert!(errors[0].is_none(), "batch DELETE retains write quorum: {errors:?}");
                assert!(deleted[0].delete_marker);
                deleted[0].delete_marker_version_id
            } else {
                let second = store
                    .delete_object_with_tier_delete_journal(bucket, object, opts.clone())
                    .await
                    .expect("repeated DELETE of a current marker must succeed at write quorum");
                assert!(second.delete_marker);
                second.version_id
            };
            assert!(first.delete_marker);
            assert!(second_id.is_some());
            assert_ne!(first.version_id, second_id);

            for disk in disks.iter().take(3).flatten() {
                for id in [
                    first.version_id.expect("first marker identity"),
                    second_id.expect("second marker identity"),
                ] {
                    let marker = disk
                        .read_version(bucket, bucket, object, &id.to_string(), &crate::disk::ReadOptions::default())
                        .await
                        .expect("both marker versions must remain durable on a write quorum");
                    assert!(marker.deleted);
                    assert_eq!(marker.version_id, Some(id));
                }
            }

            if let Some((transaction, path, bytes)) = legacy {
                assert_eq!(tokio::fs::read(path).await.expect("legacy backup retained"), bytes);
                let state = disks[3]
                    .as_ref()
                    .expect("fourth disk")
                    .inspect_delete_transaction(bucket, object, transaction)
                    .await
                    .expect("inspect retained legacy backup");
                assert_eq!(state.state, crate::disk::DeleteRecoveryState::LegacyAmbiguous);
            }

            let mut actual = Vec::new();
            set.get_object_reader(
                bucket,
                object,
                None,
                HeaderMap::new(),
                &ObjectOptions {
                    version_id: original.version_id.map(|id| id.to_string()),
                    ..Default::default()
                },
            )
            .await
            .expect("historical version remains readable at quorum")
            .stream
            .read_to_end(&mut actual)
            .await
            .expect("read historical object payload");
            assert_eq!(actual, payload);
            *set.disks.write().await = disks;
        }
    }

    #[tokio::test]
    async fn versioned_delete_quorum_failure_rolls_back_and_retries_require_quorum() {
        for marker_copies in [0, 2, 4] {
            let ctx = Arc::new(crate::runtime::instance::InstanceContext::new());
            let (_dirs, set_disks) = make_local_set_disks_with_ctx(4, 2, Arc::clone(&ctx)).await;
            let store = Arc::new(new_prepared_reader_test_store_with_ctx(&[set_disks], ctx).await);
            crate::bucket::metadata_sys::init_bucket_metadata_sys(Arc::clone(&store), Vec::new()).await;
            let bucket = "versioned-delete-quorum-retry";
            let object = "object.bin";
            let opts = ObjectOptions {
                versioned: true,
                ..Default::default()
            };
            let put_opts = ObjectOptions {
                no_lock: true,
                versioned: true,
                ..Default::default()
            };
            store
                .make_bucket(bucket, &MakeBucketOptions::default())
                .await
                .expect("bucket should be created");
            let set = store.pools[0].get_disks_by_key(object);
            let payload = vec![0x5a; 4096];
            let mut reader = PutObjReader::from_vec(payload.clone());
            let original = set
                .put_object(bucket, object, &mut reader, &put_opts)
                .await
                .expect("the versioned 4 KiB object should be written");
            let disks = set.disks.read().await.clone();
            // Reproduce both committed markers and residue from a failed older writer.
            let marker = rustfs_filemeta::FileInfo {
                name: object.to_string(),
                version_id: Some(Uuid::new_v4()),
                deleted: true,
                mark_deleted: true,
                mod_time: Some(time::OffsetDateTime::now_utc()),
                ..Default::default()
            };
            for disk in disks.iter().take(marker_copies).flatten() {
                disk.delete_version(bucket, object, marker.clone(), true, crate::disk::DeleteOptions::default())
                    .await
                    .expect("the initial marker should be persisted on the selected disks");
            }
            let mut baseline = Vec::new();
            for disk in disks.iter().flatten() {
                baseline.push(
                    tokio::fs::read(disk.path().join(bucket).join(object).join("xl.meta"))
                        .await
                        .expect("initial metadata should exist"),
                );
            }
            // Keep the health-offline handles in the set instead of exposing empty slots.
            for disk in disks.iter().skip(2).flatten() {
                disk.close().await.expect("stop offline disk health monitoring");
                disk.force_offline_for_test();
            }
            for attempt in 1..=3 {
                set.connect_disks().await;
                let err = store
                    .handle_delete_object(bucket, object, opts.clone())
                    .await
                    .expect_err("every explicit retry must fail with only two of four disks available");
                assert!(
                    matches!(
                        &err,
                        StorageError::InsufficientWriteQuorum(error_bucket, error_object)
                            if error_bucket == bucket && error_object == object
                    ),
                    "expected write quorum failure with {marker_copies} marker copies, attempt {attempt}: {err:?}"
                );
                for (index, disk) in disks.iter().enumerate() {
                    let metadata_path = disk
                        .as_ref()
                        .expect("saved disk should exist")
                        .path()
                        .join(bucket)
                        .join(object);
                    let actual = tokio::fs::read(metadata_path.join("xl.meta"))
                        .await
                        .expect("rollback must preserve readable metadata");
                    assert_eq!(
                        actual, baseline[index],
                        "failed DELETE must restore exact metadata on disk {index}, attempt {attempt}"
                    );
                    let mut entries = tokio::fs::read_dir(&metadata_path)
                        .await
                        .expect("the object directory should remain readable");
                    while let Some(entry) = entries.next_entry().await.expect("directory entries should be readable") {
                        assert!(
                            entry.file_name() != "xl.meta.bkp" && !entry.path().join("xl.meta.bkp").exists(),
                            "rollback must consume staged metadata backups on disk {index}"
                        );
                    }
                }
            }
            for disk in disks.iter().skip(2).flatten() {
                disk.reset_health_for_store_init_retry();
            }
            set.connect_disks().await;
            if marker_copies != 0 {
                continue;
            }
            let committed = store
                .handle_delete_object(bucket, object, opts)
                .await
                .expect("DELETE should succeed after write quorum recovers");
            assert!(committed.delete_marker);
            assert_ne!(committed.version_id, marker.version_id);
            let mut restored = Vec::new();
            set.get_object_reader(
                bucket,
                object,
                None,
                HeaderMap::new(),
                &ObjectOptions {
                    version_id: original.version_id.map(|id| id.to_string()),
                    ..Default::default()
                },
            )
            .await
            .expect("the original version must remain readable")
            .stream
            .read_to_end(&mut restored)
            .await
            .expect("the original version should stream");
            assert_eq!(restored, payload);
        }
    }

    #[test]
    fn latest_versioned_delete_marker_creation_excludes_specialized_deletes() {
        assert!(latest_versioned_delete_creates_distinct_marker(&ObjectOptions {
            versioned: true,
            ..Default::default()
        }));
        assert!(!latest_versioned_delete_creates_distinct_marker(&ObjectOptions {
            versioned: true,
            version_id: Some(Uuid::new_v4().to_string()),
            ..Default::default()
        }));
        assert!(!latest_versioned_delete_creates_distinct_marker(&ObjectOptions {
            versioned: true,
            delete_marker: true,
            ..Default::default()
        }));
        assert!(!latest_versioned_delete_creates_distinct_marker(&ObjectOptions {
            versioned: true,
            data_movement: true,
            ..Default::default()
        }));
        assert!(!latest_versioned_delete_creates_distinct_marker(&ObjectOptions {
            versioned: true,
            replication_request: true,
            ..Default::default()
        }));
        assert!(!latest_versioned_delete_creates_distinct_marker(&ObjectOptions {
            versioned: true,
            version_suspended: true,
            ..Default::default()
        }));
    }

    #[test]
    fn should_create_delete_marker_for_missing_object_allows_latest_versioned_delete() {
        let opts = ObjectOptions {
            versioned: true,
            ..Default::default()
        };

        assert!(should_create_delete_marker_for_missing_object(&opts));
    }

    #[test]
    fn should_create_delete_marker_for_missing_object_rejects_specialized_deletes() {
        let version_delete = ObjectOptions {
            versioned: true,
            version_id: Some("vid-1".to_string()),
            ..Default::default()
        };
        let delete_marker_replication = ObjectOptions {
            versioned: true,
            delete_marker: true,
            ..Default::default()
        };
        let data_movement = ObjectOptions {
            versioned: true,
            data_movement: true,
            ..Default::default()
        };

        assert!(!should_create_delete_marker_for_missing_object(&version_delete));
        assert!(!should_create_delete_marker_for_missing_object(&delete_marker_replication));
        assert!(!should_create_delete_marker_for_missing_object(&data_movement));
    }

    // issue #4189 regression: `del_opts` pins `version_id = Uuid::nil()` on directory
    // keys, so deleting a ghost folder over HTTP fails the lookup with *version*-not-found
    // (not object-not-found). The orphan-purge guard must accept both misses, or the
    // ghost tree survives behind a fake 204 — the exact reported symptom.
    #[test]
    fn should_purge_orphan_dir_on_version_not_found_for_dir_key() {
        assert!(
            should_purge_orphan_dir_on_missing(&StorageError::FileVersionNotFound, "ghost/"),
            "the real HTTP delete path yields version-not-found on dir keys and must reach the purge"
        );
        assert!(
            should_purge_orphan_dir_on_missing(
                &StorageError::VersionNotFound("bucket".into(), "ghost/".into(), Uuid::nil().to_string()),
                "ghost/"
            ),
            "typed VersionNotFound on a dir key must also reach the purge"
        );
    }

    #[test]
    fn should_purge_orphan_dir_on_object_not_found_for_dir_key() {
        assert!(should_purge_orphan_dir_on_missing(&StorageError::FileNotFound, "ghost/"));
        assert!(should_purge_orphan_dir_on_missing(
            &StorageError::ObjectNotFound("bucket".into(), "ghost/".into()),
            "ghost/"
        ));
    }

    #[test]
    fn should_not_purge_orphan_dir_for_regular_key_or_other_errors() {
        // A regular (non-directory) key must never trigger a prefix purge, even on a miss.
        assert!(!should_purge_orphan_dir_on_missing(&StorageError::FileVersionNotFound, "regular.txt"));
        assert!(!should_purge_orphan_dir_on_missing(&StorageError::FileNotFound, "regular.txt"));
        // Non-miss errors (e.g. quorum failures) must not be masked by a purge attempt.
        assert!(!should_purge_orphan_dir_on_missing(&StorageError::ErasureReadQuorum, "ghost/"));
    }

    #[test]
    fn resolve_decommission_target_pool_idx_result_passthrough_ok() {
        let idx = ECStore::resolve_decommission_target_pool_idx_result(Ok(3), "bucket", "object").unwrap();

        assert_eq!(idx, 3);
    }

    #[test]
    fn resolve_decommission_target_pool_idx_result_wraps_error_context() {
        let err = ECStore::resolve_decommission_target_pool_idx_result(Err(Error::other("boom")), "bucket", "object")
            .expect_err("expected contextual error");
        let rendered = err.to_string();

        assert!(rendered.contains("failed to select decommission target pool"), "{rendered}");
        assert!(rendered.contains("bucket"), "{rendered}");
        assert!(rendered.contains("object"), "{rendered}");
        assert!(rendered.contains("boom"), "{rendered}");
    }

    #[test]
    fn resolve_decommission_tiered_object_result_passthrough_ok() {
        ECStore::resolve_decommission_tiered_object_result(Ok(()), "bucket", "object")
            .expect("successful decommission result should pass through");
    }

    #[test]
    fn resolve_decommission_tiered_object_result_wraps_error_context() {
        let err = ECStore::resolve_decommission_tiered_object_result(Err(Error::other("boom")), "bucket", "object")
            .expect_err("expected contextual error");
        let rendered = err.to_string();

        assert!(rendered.contains("failed to decommission tiered object"), "{rendered}");
        assert!(rendered.contains("bucket"), "{rendered}");
        assert!(rendered.contains("object"), "{rendered}");
        assert!(rendered.contains("boom"), "{rendered}");
    }

    #[test]
    fn resolve_decommission_tiered_object_result_preserves_typed_capacity_error() {
        let err = ECStore::resolve_decommission_tiered_object_result(
            Err(Error::DecommissionCapacityBlocked {
                message: "target gate busy".to_string(),
            }),
            "bucket",
            "object",
        )
        .expect_err("expected contextual error");

        assert!(matches!(
            crate::data_movement::data_movement_stage_source(&err),
            Some(Error::DecommissionCapacityBlocked { message }) if message == "target gate busy"
        ));
    }

    #[test]
    fn version_aware_lookup_opts_enables_version_aware_lookup() {
        let opts = ObjectOptions {
            version_id: Some("vid-1".to_string()),
            ..Default::default()
        };

        let lookup_opts = version_aware_lookup_opts(&opts, true);

        assert!(lookup_opts.no_lock);
        assert!(lookup_opts.metadata_chg);
        assert_eq!(lookup_opts.version_id.as_deref(), Some("vid-1"));
    }

    #[test]
    fn version_aware_lookup_opts_keeps_latest_lookup_for_unversioned_requests() {
        let lookup_opts = version_aware_lookup_opts(&ObjectOptions::default(), true);

        assert!(lookup_opts.no_lock);
        assert!(!lookup_opts.metadata_chg);
        assert!(lookup_opts.version_id.is_none());
    }

    #[test]
    fn data_movement_pool_lookup_opts_enables_version_aware_lookup_and_skip_flags() {
        let opts = ObjectOptions {
            version_id: Some("vid-1".to_string()),
            ..Default::default()
        };

        let lookup_opts = data_movement_pool_lookup_opts(&opts, false);

        assert!(!lookup_opts.no_lock);
        assert!(lookup_opts.metadata_chg);
        assert!(lookup_opts.skip_decommissioned);
        assert!(lookup_opts.skip_rebalancing);
        assert_eq!(lookup_opts.version_id.as_deref(), Some("vid-1"));
    }

    #[test]
    fn writer_pool_lookup_opts_skips_rebalance_sources() {
        let lookup_opts = writer_pool_lookup_opts(
            &ObjectOptions {
                version_id: Some("vid-1".to_string()),
                ..Default::default()
            },
            true,
        );

        assert!(lookup_opts.no_lock);
        assert!(lookup_opts.metadata_chg);
        assert!(lookup_opts.skip_decommissioned);
        assert!(lookup_opts.skip_rebalancing);
        assert_eq!(lookup_opts.version_id.as_deref(), Some("vid-1"));
    }

    #[test]
    fn ordinary_delete_lookup_uses_admitted_sources_instead_of_dynamic_rebalance_filters() {
        let lookup_opts = delete_pool_lookup_opts(&ObjectOptions::default(), true);

        assert!(lookup_opts.no_lock);
        assert!(!lookup_opts.skip_decommissioned);
        assert!(!lookup_opts.skip_rebalancing);

        let explicit_version = delete_pool_lookup_opts(
            &ObjectOptions {
                versioned: true,
                version_id: Some(uuid::Uuid::new_v4().to_string()),
                ..Default::default()
            },
            true,
        );
        assert!(!explicit_version.skip_decommissioned);
        assert!(!explicit_version.skip_rebalancing);
        assert!(explicit_version.metadata_chg);
    }

    #[test]
    fn delete_fans_out_for_unversioned_and_explicit_version_mutations() {
        assert!(should_delete_from_all_pools(&ObjectOptions::default(), 1));
        assert!(should_delete_from_all_pools(
            &ObjectOptions {
                versioned: true,
                version_id: Some(uuid::Uuid::new_v4().to_string()),
                ..Default::default()
            },
            2,
        ));
        assert!(!should_delete_from_all_pools(
            &ObjectOptions {
                versioned: true,
                ..Default::default()
            },
            1,
        ));
        assert!(!should_delete_from_all_pools(&ObjectOptions::default(), 0));
    }

    #[test]
    fn batch_delete_identifies_only_latest_versioned_markers() {
        let versioned = DeleteReplicationConfigSnapshot::from_configs_for_test(
            rustfs_gateway_types::persistence::PersistedVersioningConfiguration {
                status: Some("Enabled".to_owned()),
                ..Default::default()
            },
            None,
        );
        let latest = ObjectToDelete {
            object_name: "latest".to_string(),
            ..Default::default()
        };
        assert!(batch_delete_creates_latest_marker(&latest, &versioned));
        assert!(!BatchDeleteRoute::Marker(1).targets(0));
        assert!(BatchDeleteRoute::Marker(1).targets(1));
        assert!(!BatchDeleteRoute::Marker(1).targets(2));
        assert!(!BatchDeleteRoute::Inactive.targets(0));
        assert!(!BatchDeleteRoute::PendingMarker.targets(0));

        let explicit = ObjectToDelete {
            object_name: "explicit".to_string(),
            version_id: Some(uuid::Uuid::new_v4()),
            ..Default::default()
        };
        assert!(!batch_delete_creates_latest_marker(&explicit, &versioned));
        assert!(BatchDeleteRoute::AllPools.targets(0));

        let unversioned = DeleteReplicationConfigSnapshot::default();
        assert!(!batch_delete_creates_latest_marker(&latest, &unversioned));
        assert!(BatchDeleteRoute::AllPools.targets(1));
    }

    fn reduce_test_pool_results(
        mut error: Option<Error>,
        pool_results: impl IntoIterator<Item = (DeletedObject, Option<Error>)>,
    ) -> (DeletedObject, Option<Error>, Option<BatchDeleteOutcome>) {
        let mut selected = error.as_ref().map(|_| BatchDeleteOutcome::Failed);
        let mut deleted = DeletedObject::default();
        for (pool_delete, pool_error) in pool_results {
            apply_batch_delete_pool_result(&mut selected, &mut deleted, &mut error, pool_delete, pool_error);
        }
        (deleted, error, selected)
    }

    #[test]
    fn batch_delete_pool_failures_override_success_in_any_pool_order() {
        let success = DeletedObject {
            object_name: "object".to_string(),
            found: true,
            ..Default::default()
        };
        let source_errors = [
            StorageError::ErasureWriteQuorum,
            StorageError::NamespaceLockQuorumUnavailable {
                mode: "delete_objects_commit",
                bucket: "bucket".to_string(),
                object: "object".to_string(),
                required: 1,
                achieved: 0,
            },
        ];

        for source_error in source_errors {
            for source_first in [true, false] {
                let failed = (DeletedObject::default(), Some(source_error.clone()));
                let succeeded = (success.clone(), None);
                let pool_results = if source_first {
                    [failed, succeeded]
                } else {
                    [succeeded, failed]
                };

                let (_, error, selected) = reduce_test_pool_results(None, pool_results);

                assert!(matches!(selected, Some(BatchDeleteOutcome::Failed)));
                assert_eq!(error, Some(source_error.clone()));
            }
        }
    }

    #[test]
    fn batch_delete_ignores_missing_pool_only_after_another_pool_succeeds() {
        let success = DeletedObject {
            object_name: "object".to_string(),
            found: true,
            ..Default::default()
        };
        let missing_errors = [
            StorageError::ObjectNotFound("bucket".to_string(), "object".to_string()),
            StorageError::VersionNotFound("bucket".to_string(), "object".to_string(), "version".to_string()),
        ];

        for missing_error in missing_errors {
            let missing = (DeletedObject::default(), Some(missing_error.clone()));
            for missing_first in [true, false] {
                let succeeded = (success.clone(), None);
                let pool_results = if missing_first {
                    [missing.clone(), succeeded]
                } else {
                    [succeeded, missing.clone()]
                };
                let (deleted, error, selected) = reduce_test_pool_results(None, pool_results);

                assert!(matches!(selected, Some(BatchDeleteOutcome::Deleted)));
                assert!(deleted.found);
                assert_eq!(deleted.object_name, success.object_name.as_str());
                assert!(error.is_none());
            }

            let (_, error, selected) = reduce_test_pool_results(None, [missing]);
            assert!(matches!(selected, Some(BatchDeleteOutcome::Missing)));
            assert_eq!(error, Some(missing_error));
        }

        let (_, error, selected) = reduce_test_pool_results(None, [(DeletedObject::default(), None)]);
        assert!(matches!(selected, Some(BatchDeleteOutcome::SilentMiss)));
        assert!(error.is_none());
    }

    #[test]
    fn batch_delete_pool_reduction_keeps_the_first_equal_outcome_and_preflight_error() {
        let miss = |name: &str| {
            (
                DeletedObject {
                    object_name: name.to_owned(),
                    ..Default::default()
                },
                Some(StorageError::ObjectNotFound("bucket".to_owned(), name.to_owned())),
            )
        };
        let silent = (DeletedObject::default(), None);
        let (deleted, error, selected) = reduce_test_pool_results(None, [silent, miss("first"), miss("second")]);
        assert!(matches!(selected, Some(BatchDeleteOutcome::Missing)));
        assert_eq!(deleted.object_name, "first");
        assert_eq!(error, miss("first").1);

        let (deleted, error, _) = reduce_test_pool_results(
            Some(StorageError::PreconditionFailed),
            [(miss("pool").0, Some(StorageError::ErasureWriteQuorum))],
        );
        assert!(deleted.object_name.is_empty());
        assert_eq!(error, Some(StorageError::PreconditionFailed));
        assert!(reduce_test_pool_results(None, []).2.is_none());
    }

    #[tokio::test]
    async fn lifecycle_null_version_cas_distinguishes_absent_and_replacement_pools() {
        use crate::bucket::lifecycle::bucket_lifecycle_ops::lifecycle_version_delete_target;
        use rustfs_gateway_types::persistence::PersistedVersioningConfiguration as VersioningConfiguration;

        let ctx = Arc::new(crate::runtime::instance::InstanceContext::new());
        let (_first_dirs, first_set) = make_local_set_disks_with_ctx(4, 2, Arc::clone(&ctx)).await;
        let (_second_dirs, second_set) = make_local_set_disks_with_ctx(4, 2, Arc::clone(&ctx)).await;
        let store = new_prepared_reader_test_store_with_ctx(&[Arc::clone(&first_set), Arc::clone(&second_set)], ctx).await;
        let bucket = RUSTFS_META_BUCKET;
        let suspended_snapshot = Arc::new(DeleteReplicationConfigSnapshot::from_configs_for_test(
            VersioningConfiguration {
                status: Some("Suspended".to_owned()),
                ..Default::default()
            },
            None,
        ));
        let write_opts = ObjectOptions {
            no_lock: true,
            version_suspended: true,
            mod_time: Some(OffsetDateTime::now_utc()),
            ..Default::default()
        };
        let delete_opts = ObjectOptions {
            version_suspended: true,
            delete_replication_config_snapshot: Some(Arc::clone(&suspended_snapshot)),
            ..Default::default()
        };

        let success_object = "lifecycle-null-only-in-first-pool";
        let mut success_reader = PutObjReader::from_vec(b"single-pool null generation".to_vec());
        let success_source = first_set
            .put_object(bucket, success_object, &mut success_reader, &write_opts)
            .await
            .expect("the historical null generation should be written to one pool");
        let success_target = lifecycle_version_delete_target(&success_source)
            .expect("the null generation should produce an exact lifecycle target");

        let (deleted, errors) = store
            .handle_delete_objects(bucket, vec![success_target.clone()], delete_opts.clone())
            .await;
        assert!(
            errors.iter().all(Option::is_none),
            "an absent peer pool must not override success: {errors:?}"
        );
        assert!(deleted[0].found, "the pool containing the exact null generation must report success");

        let (deleted, errors) = store
            .handle_delete_objects(bucket, vec![success_target], delete_opts.clone())
            .await;
        assert!(
            errors.iter().all(Option::is_none),
            "an exact lifecycle delete retry must be idempotent: {errors:?}"
        );
        assert!(!deleted[0].found, "the retried generation should already be absent from every pool");

        let moved_object = "lifecycle-null-moved-between-pools";
        let moved_body = b"same generation across pools";
        let original = first_set
            .put_object(bucket, moved_object, &mut PutObjReader::from_vec(moved_body.to_vec()), &write_opts)
            .await
            .expect("write the original null version");
        let original_revision = original.data_dir.expect("original data directory");
        let mut movement_opts = ObjectOptions {
            data_movement: true,
            ..write_opts.clone()
        };
        rustfs_utils::http::insert_str(
            &mut movement_opts.user_defined,
            crate::object_api::LOGICAL_BODY_REVISION_SUFFIX,
            original_revision.to_string(),
        );
        let observed = second_set
            .put_object(bucket, moved_object, &mut PutObjReader::from_vec(moved_body.to_vec()), &movement_opts)
            .await
            .expect("publish the first migrated copy");
        let queued = lifecycle_version_delete_target(&observed).expect("queue the migrated null version");
        let moved = first_set
            .put_object(bucket, moved_object, &mut PutObjReader::from_vec(moved_body.to_vec()), &movement_opts)
            .await
            .expect("publish the next migrated copy");
        assert_ne!(observed.data_dir, moved.data_dir);
        assert_ne!(observed.data_dir, Some(original_revision));
        assert_ne!(moved.data_dir, Some(original_revision));
        let (deleted, errors) = store.handle_delete_objects(bucket, vec![queued], delete_opts.clone()).await;
        assert!(
            errors.iter().all(Option::is_none),
            "the queued generation should be deleted across pools: {errors:?}"
        );
        assert!(deleted[0].found);
        let null_version = ObjectOptions {
            version_id: Some(Uuid::nil().to_string()),
            ..write_opts.clone()
        };
        for set in [&first_set, &second_set] {
            let missing = set
                .get_object_info(bucket, moved_object, &null_version)
                .await
                .expect_err("neither migrated copy may remain after the exact delete");
            assert!(is_err_object_not_found(&missing) || is_err_version_not_found(&missing));
        }

        let mismatch_object = "lifecycle-null-replaced-in-second-pool";
        let body = b"identical bytes in different generations";
        let mut original_reader = PutObjReader::from_vec(body.to_vec());
        let original = first_set
            .put_object(bucket, mismatch_object, &mut original_reader, &write_opts)
            .await
            .expect("the original null generation should be written to the first pool");
        let stale_target = lifecycle_version_delete_target(&original)
            .expect("the original null generation should produce an exact lifecycle target");
        let mut replacement_reader = PutObjReader::from_vec(body.to_vec());
        let replacement = second_set
            .put_object(bucket, mismatch_object, &mut replacement_reader, &write_opts)
            .await
            .expect("the replacement null generation should be written to the second pool");
        assert_ne!(original.data_dir, replacement.data_dir);
        assert!(original.etag.as_ref().is_some_and(|etag| !etag.is_empty()));
        assert_eq!(original.etag, replacement.etag);
        assert_eq!(original.mod_time, replacement.mod_time);

        let (_deleted, errors) = store.handle_delete_objects(bucket, vec![stale_target], delete_opts).await;
        assert!(
            matches!(errors.as_slice(), [Some(StorageError::PreconditionFailed)]),
            "a different null generation in any pool must fail the aggregate CAS: {errors:?}"
        );
        let retained = second_set
            .get_object_info(bucket, mismatch_object, &null_version)
            .await
            .expect("the replacement null generation must remain after a stale CAS");
        assert_eq!(retained.data_dir, replacement.data_dir);
    }

    #[test]
    fn data_movement_pool_lookup_opts_keeps_no_lock_for_tiered_moves() {
        let lookup_opts = data_movement_pool_lookup_opts(
            &ObjectOptions {
                version_id: Some("vid-1".to_string()),
                ..Default::default()
            },
            true,
        );

        assert!(lookup_opts.no_lock);
        assert!(lookup_opts.metadata_chg);
        assert!(lookup_opts.skip_decommissioned);
        assert!(lookup_opts.skip_rebalancing);
    }

    #[test]
    fn data_movement_pool_lookup_places_null_version_with_the_latest_version() {
        let lookup_opts = data_movement_pool_lookup_opts(
            &ObjectOptions {
                data_movement: true,
                version_id: Some(Uuid::nil().to_string()),
                ..Default::default()
            },
            false,
        );

        assert!(lookup_opts.version_id.is_none());
        assert!(!lookup_opts.metadata_chg);
        assert!(lookup_opts.skip_decommissioned);
        assert!(lookup_opts.skip_rebalancing);
    }

    #[test]
    fn capacity_owned_unversioned_move_uses_data_movement_pool_selection() {
        let mut opts = ObjectOptions {
            data_movement: true,
            ..Default::default()
        };
        assert!(!uses_data_movement_pool_selection(&opts));

        DecommissionCapacityOwner {
            source_pool_index: 1,
            operation_id: Uuid::new_v4(),
            generation: 2,
            owner_nonce: Uuid::new_v4(),
            mutation_id: None,
        }
        .apply_to(&mut opts);

        assert!(uses_data_movement_pool_selection(&opts));
    }

    #[test]
    fn transition_restore_pool_opts_skips_decommissioned_and_preserves_locking() {
        let lookup_opts = transition_restore_pool_opts(&ObjectOptions {
            no_lock: false,
            skip_decommissioned: false,
            ..Default::default()
        });

        assert!(lookup_opts.skip_decommissioned);
        assert!(lookup_opts.skip_rebalancing);
        assert!(!lookup_opts.no_lock);
    }

    #[test]
    fn transition_restore_pool_opts_rejects_ambient_no_lock() {
        let lookup_opts = transition_restore_pool_opts(&ObjectOptions {
            no_lock: true,
            ..Default::default()
        });

        assert!(lookup_opts.skip_decommissioned);
        assert!(lookup_opts.skip_rebalancing);
        assert!(!lookup_opts.no_lock);
    }

    #[test]
    fn delete_objects_lock_names_are_sorted_and_unique() {
        let objects = vec![
            ObjectToDelete {
                object_name: "beta".to_string(),
                ..Default::default()
            },
            ObjectToDelete {
                object_name: "alpha".to_string(),
                ..Default::default()
            },
            ObjectToDelete {
                object_name: "beta".to_string(),
                ..Default::default()
            },
        ];

        assert_eq!(sorted_unique_delete_object_names(&objects), vec!["alpha", "beta"]);
    }

    fn conditional_pool_fixture(etag: &str, timestamp: i64) -> (ObjectInfo, CurrentDeleteGeneration) {
        let mod_time = OffsetDateTime::from_unix_timestamp(timestamp).expect("fixture timestamp");
        let data_dir = Some(Uuid::from_u128(u128::try_from(timestamp).expect("positive fixture timestamp")));
        let info = ObjectInfo {
            etag: Some(etag.to_owned()),
            mod_time: Some(mod_time),
            data_dir,
            ..Default::default()
        };
        let generation = CurrentDeleteGeneration::Present {
            version_id: None,
            data_dir,
            mod_time,
            delete_marker: false,
            etag: etag.to_owned(),
            transition: None,
        };
        (info, generation)
    }

    #[test]
    fn conditional_delete_snapshot_rejects_unknown_pool_even_with_readable_old_copy() {
        let error = resolve_conditional_delete_snapshot(
            "bucket",
            "key",
            vec![
                (0, Ok(conditional_pool_fixture("old", 1))),
                (1, Err(StorageError::ErasureReadQuorum)),
            ],
            &[false, false],
            &ObjectOptions::default(),
        )
        .err()
        .expect("unknown pool must veto admission");
        assert_eq!(error, StorageError::ErasureReadQuorum);
    }

    #[test]
    fn conditional_delete_snapshot_keeps_each_pool_generation_and_explicit_absence() {
        let old = conditional_pool_fixture("old", 1);
        let new = conditional_pool_fixture("new", 2);
        let old_generation = old.1.clone();
        let new_generation = new.1.clone();
        let snapshot = resolve_conditional_delete_snapshot(
            "bucket",
            "key",
            vec![
                (0, Ok(old)),
                (1, Ok(new)),
                (2, Err(StorageError::ObjectNotFound("bucket".to_owned(), "key".to_owned()))),
            ],
            &[true, false, false],
            &ObjectOptions::default(),
        )
        .expect("all pools are known");
        assert_eq!(snapshot.current.etag.as_deref(), Some("new"));
        assert_eq!(snapshot.current_pool_idx, 1);
        assert_eq!(snapshot.pool_generations.get(&0), Some(&old_generation));
        assert_eq!(snapshot.pool_generations.get(&1), Some(&new_generation));
        assert_eq!(snapshot.pool_generations.get(&2), Some(&CurrentDeleteGeneration::Absent));
        let conditions = ["old", "new", "*", "new"];
        let results = conditions.map(|etag| {
            check_batch_delete_condition(
                &ObjectToDelete {
                    object_name: "key".to_owned(),
                    delete_condition: Some(
                        crate::storage_api_contracts::object::DeleteObjectCondition::parse(etag).expect("valid condition"),
                    ),
                    ..Default::default()
                },
                &snapshot,
                "bucket",
            )
        });
        assert_eq!(results[0], Err(StorageError::PreconditionFailed));
        assert!(results[1..].iter().all(Result::is_ok), "duplicate conditions use one current snapshot");
    }

    #[test]
    fn conditional_delete_snapshot_rejects_current_marker_and_missing_object() {
        let (mut marker, generation) = conditional_pool_fixture("marker", 2);
        marker.delete_marker = true;
        for results in [
            vec![(0, Ok((marker, generation)))],
            vec![(0, Err(StorageError::ObjectNotFound("bucket".to_owned(), "key".to_owned())))],
        ] {
            let error = resolve_conditional_delete_snapshot("bucket", "key", results, &[false], &ObjectOptions::default())
                .err()
                .expect("missing live object must fail");
            assert!(is_err_object_not_found(&error));
        }
    }

    async fn new_read_lock_test_store() -> ECStore {
        let format = FormatV3::new(1, 2);
        let endpoints = vec![
            Endpoint::try_from("http://127.0.0.1:9000/data0").expect("first endpoint should parse"),
            Endpoint::try_from("http://127.0.0.1:9001/data1").expect("second endpoint should parse"),
        ];
        let pool_endpoints = PoolEndpoints {
            legacy: false,
            set_count: 1,
            drives_per_set: 2,
            endpoints: Endpoints::from(endpoints),
            cmd_line: "read-lock-metadata-cache-safe-test".to_string(),
            platform: "test".to_string(),
        };
        let endpoint_pools = EndpointServerPools::from(vec![pool_endpoints.clone()]);
        let sets = Sets::new(vec![None, None], &pool_endpoints, &format, 0, 1)
            .await
            .expect("test sets should be created with empty disks");

        ECStore {
            id: Uuid::new_v4(),
            disk_map: HashMap::new(),
            pools: vec![sets],
            peer_sys: S3PeerSys::new(&endpoint_pools),
            pool_meta: RwLock::new(PoolMeta::default()),
            rebalance_meta: RwLock::new(None),
            decommission_cancelers: RwLock::new(Vec::new()),
            start_gate: Mutex::new(()),
            pool_meta_save_gate: crate::core::pools::PoolMetaSaveGate::default(),
            ctx: crate::runtime::instance::bootstrap_ctx(),
            bucket_fence_registry: std::sync::Arc::default(),
            bucket_validation: Default::default(),
        }
    }

    #[tokio::test]
    async fn delete_object_handler_futures_remain_stack_bounded() {
        let store = new_read_lock_test_store().await;
        let unified_future = store.handle_delete_object_with_journal("bucket", "object", ObjectOptions::default(), None);
        let unified_future_size = std::mem::size_of_val(&unified_future);

        assert!(
            unified_future_size <= 4 * 1024,
            "unified delete handler future must remain stack-bounded; measured {unified_future_size} bytes"
        );
        drop(unified_future);

        let batch_future =
            store.handle_delete_objects_with_journal_and_accounting("bucket", Vec::new(), ObjectOptions::default(), None);
        let batch_future_size = std::mem::size_of_val(&batch_future);
        assert!(
            batch_future_size <= 4 * 1024,
            "batch delete handler future must remain stack-bounded; measured {batch_future_size} bytes"
        );
        drop(batch_future);

        let outer_future = store.handle_delete_object("bucket", "object", ObjectOptions::default());
        let outer_future_size = std::mem::size_of_val(&outer_future);
        assert!(
            outer_future_size <= 16 * 1024,
            "outer delete handler future must remain stack-bounded; measured {outer_future_size} bytes"
        );
    }

    async fn new_prepared_reader_test_store(set_disks: &[Arc<SetDisks>]) -> ECStore {
        new_prepared_reader_test_store_with_ctx(set_disks, crate::runtime::instance::bootstrap_ctx()).await
    }

    async fn new_prepared_reader_test_store_with_ctx(
        set_disks: &[Arc<SetDisks>],
        ctx: Arc<crate::runtime::instance::InstanceContext>,
    ) -> ECStore {
        let mut pool_configs = Vec::with_capacity(set_disks.len());
        let mut pools = Vec::with_capacity(set_disks.len());

        for (pool_idx, set_disks) in set_disks.iter().enumerate() {
            let mut endpoints = Endpoints::from(set_disks.set_endpoints.clone());
            for endpoint in endpoints.as_mut() {
                endpoint.set_pool_index(pool_idx);
            }
            let pool_config = PoolEndpoints {
                legacy: false,
                set_count: 1,
                drives_per_set: set_disks.set_drive_count,
                endpoints,
                cmd_line: format!("prepared-reader-test-pool-{pool_idx}"),
                platform: "test".to_string(),
            };
            let disks = set_disks.disks.read().await.clone();
            let pool = Sets::new_with_instance_ctx(
                disks,
                &pool_config,
                &set_disks.format,
                pool_idx,
                set_disks.default_parity_count,
                Arc::clone(&ctx),
            )
            .await
            .expect("prepared-reader test pool should be created from local disks");
            pool_configs.push(pool_config);
            pools.push(pool);
        }

        new_prepared_reader_test_store_from_pools(pools, pool_configs, ctx)
    }

    fn new_prepared_reader_test_store_from_pools(
        pools: Vec<Arc<Sets>>,
        pool_configs: Vec<PoolEndpoints>,
        ctx: Arc<crate::runtime::instance::InstanceContext>,
    ) -> ECStore {
        let endpoint_pools = EndpointServerPools::from(pool_configs);
        ECStore {
            id: Uuid::new_v4(),
            disk_map: HashMap::new(),
            pools,
            peer_sys: S3PeerSys::new_with_instance_ctx(&endpoint_pools, Arc::clone(&ctx)),
            pool_meta: RwLock::new(PoolMeta::default()),
            rebalance_meta: RwLock::new(None),
            decommission_cancelers: RwLock::new(Vec::new()),
            start_gate: Mutex::new(()),
            pool_meta_save_gate: crate::core::pools::PoolMetaSaveGate::default(),
            ctx,
            bucket_fence_registry: std::sync::Arc::default(),
            bucket_validation: Default::default(),
        }
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn borrowed_copy_tail_drained_waits_for_rename_tail() {
        use crate::object_api::{WriteCommitGuard, WriteCompletion};
        use crate::set_disk::{ENV_RUSTFS_PUT_RENAME_EARLY_ACK_ENABLE, rename_fanout_barrier};

        temp_env::async_with_vars([(ENV_RUSTFS_PUT_RENAME_EARLY_ACK_ENABLE, Some("true"))], async {
            let ctx = Arc::new(crate::runtime::instance::InstanceContext::new());
            let (_dirs, original) = make_local_set_disks_with_ctx(4, 2, Arc::clone(&ctx)).await;
            let store = Arc::new(new_prepared_reader_test_store_with_ctx(&[original], ctx).await);
            let bucket = RUSTFS_META_BUCKET;
            let source = "copy-tail-drained-source";
            let target = "copy-tail-drained-target";
            let payload = vec![0x64; 4097];
            let set = store.pools[0].get_disks_by_key(target);
            let mut source_info = set
                .put_object(
                    bucket,
                    source,
                    &mut PutObjReader::from_vec(payload.clone()),
                    &ObjectOptions {
                        write_completion: WriteCompletion::TailDrained,
                        ..Default::default()
                    },
                )
                .await
                .expect("seed copy source");
            source_info.put_object_reader = Some(PutObjReader::from_vec(payload.clone()));

            let barrier = rename_fanout_barrier::arm(target, 0, rename_fanout_barrier::PHASE_RENAME);
            let rename_tasks = rename_fanout_barrier::observe_tasks(target);
            let copy_store = Arc::clone(&store);
            let mut copy = tokio::spawn(async move {
                let lock = copy_store
                    .new_ns_lock(bucket, target)
                    .await
                    .expect("target namespace wrapper");
                let guard = WriteCommitGuard::acquire(&lock, get_lock_acquire_timeout())
                    .await
                    .expect("real Copy target namespace owner");
                let mut options = ObjectOptions {
                    write_completion: WriteCompletion::TailDrained,
                    ..Default::default()
                };
                options.add_write_commit_guard(&guard);
                copy_store
                    .handle_copy_object(bucket, source, bucket, target, &mut source_info, &ObjectOptions::default(), &options)
                    .await
                    .map(|(oi, _)| oi)
            });
            let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
            tokio::time::timeout_at(deadline, barrier.wait_until_paused())
                .await
                .expect("copy reaches the paused rename checkpoint");
            tokio::time::timeout_at(deadline, async {
                loop {
                    if let Ok(info) = set
                        .get_object_info(
                            bucket,
                            target,
                            &ObjectOptions {
                                no_lock: true,
                                ..Default::default()
                            },
                        )
                        .await
                        && info.size == 4097
                        && rename_tasks.running() == 1
                    {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("copy commits a metadata quorum while one rename remains paused");
            assert!(
                tokio::time::timeout(Duration::from_secs(1), &mut copy).await.is_err(),
                "Copy TailDrained must remain pending after metadata quorum"
            );
            barrier.release();
            let result = tokio::time::timeout_at(deadline, copy)
                .await
                .expect("copy drains its rename tail")
                .expect("copy task completes")
                .expect("copy succeeds");
            assert_eq!(result.size, 4097);
            assert_eq!(rename_tasks.running(), 0);
            let mut reader = store
                .get_object_reader(bucket, target, None, HeaderMap::new(), &ObjectOptions::default())
                .await
                .expect("read copied target");
            let mut actual = Vec::new();
            reader
                .stream
                .read_to_end(&mut actual)
                .await
                .expect("read complete copied bytes");
            assert_eq!(actual, payload);
        })
        .await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn object_lock_diagnostics_report_historical_get_blocked_by_put_commit() {
        use crate::diagnostics::object_lock::tests::CapturedLockEvents;
        use crate::object_api::WriteCompletion;
        use crate::set_disk::{PutObjectCommitBarrier, PutObjectCommitPause};
        use tracing::{Instrument, instrument::WithSubscriber};

        let capture = CapturedLockEvents::default();
        temp_env::async_with_vars(
            [
                (rustfs_config::ENV_OBJECT_LOCK_DIAG_ENABLE, Some("true")),
                (rustfs_config::ENV_OBJECT_LOCK_ACQUIRE_TIMEOUT, Some("1")),
            ],
            async {
                let bucket = "historical-get-lock-diagnostics";
                let object = "object.bin";
                let ctx = Arc::new(crate::runtime::instance::InstanceContext::new());
                let (_dirs, original) = make_local_set_disks_with_ctx(4, 2, ctx.clone()).await;
                let store = new_prepared_reader_test_store_with_ctx(&[original], ctx).await;
                let set = store.pools[0].get_disks_by_key(object);
                set.make_bucket(bucket, &MakeBucketOptions::default())
                    .await
                    .expect("create bucket");
                let opts = ObjectOptions {
                    versioned: true,
                    write_completion: WriteCompletion::TailDrained,
                    ..Default::default()
                };
                let mut versions = Vec::new();
                for value in [0x11, 0x22, 0x33] {
                    let info = set
                        .put_object(bucket, object, &mut PutObjReader::from_vec(vec![value; 8193]), &opts)
                        .await
                        .expect("seed version");
                    versions.push((info.version_id.expect("explicit seed version"), value));
                }

                let barrier = PutObjectCommitBarrier::install(bucket, object, PutObjectCommitPause::AfterNamespace);
                let put_set = set.clone();
                let put = tokio::spawn(
                    async move {
                        put_set
                            .put_object(bucket, object, &mut PutObjReader::from_vec(vec![0x44; 8193]), &opts)
                            .await
                    }
                    .instrument(tracing::info_span!("request", request_id = "diagnostic-put"))
                    .with_current_subscriber(),
                );
                barrier.wait_until_paused().await;

                let historical_version = versions[0].0.to_string();
                let result = store
                    .prepare_get_object_reader(
                        bucket,
                        object,
                        None,
                        HeaderMap::new(),
                        &ObjectOptions {
                            version_id: Some(historical_version.clone()),
                            versioned: true,
                            ..Default::default()
                        },
                    )
                    .instrument(tracing::info_span!("request", request_id = "diagnostic-get"))
                    .await;
                assert!(
                    matches!(result, Err(StorageError::Lock(rustfs_lock::LockError::Timeout { .. }))),
                    "a held PUT commit must preserve the typed GET lock timeout"
                );
                let rows = capture.rows();
                let failure = rows
                    .iter()
                    .find(|row| row["fields"]["op"] == "prepare_get_object" && row["fields"]["state"] == "failed")
                    .expect("failed GET acquisition must be observable before error propagation");
                assert_eq!(failure["fields"]["requested_version_id"], historical_version);
                assert_eq!(failure["fields"]["failure"], "timeout");
                assert_eq!(failure["fields"]["timeout_ms"], 1000);
                assert!(failure["fields"]["acquire_ms"].as_u64().expect("wait duration") >= 1000);
                assert!(
                    failure["spans"]
                        .as_array()
                        .expect("request spans")
                        .iter()
                        .any(|span| span["request_id"] == "diagnostic-get")
                );
                let put_acquired = rows
                    .iter()
                    .rev()
                    .find(|row| row["fields"]["op"] == "put_object_commit" && row["fields"]["state"] == "acquired")
                    .expect("PUT lock holder event");
                assert_ne!(put_acquired["fields"]["lock_attempt_id"], failure["fields"]["lock_attempt_id"]);
                assert!(
                    !rows
                        .iter()
                        .any(|row| row["fields"]["lock_attempt_id"] == put_acquired["fields"]["lock_attempt_id"]
                            && row["fields"]["state"] == "guard_dropped"),
                    "a paused commit still owns the lock"
                );

                barrier.release();
                let new_version = put
                    .await
                    .expect("PUT task")
                    .expect("new version commits")
                    .version_id
                    .expect("new version id");
                versions.push((new_version, 0x44));
                for (version_id, value) in versions {
                    let prepared = store
                        .prepare_get_object_reader(
                            bucket,
                            object,
                            None,
                            HeaderMap::new(),
                            &ObjectOptions {
                                version_id: Some(version_id.to_string()),
                                versioned: true,
                                ..Default::default()
                            },
                        )
                        .await
                        .expect("every acknowledged version remains readable");
                    assert_eq!(prepared.object_info().version_id, Some(version_id));
                    let mut reader = prepared.into_reader().await.expect("open historical body");
                    let mut body = Vec::new();
                    reader
                        .stream
                        .read_to_end(&mut body)
                        .await
                        .expect("read complete version body");
                    assert_eq!(body, vec![value; 8193]);
                }
            }
            .with_subscriber(capture.subscriber()),
        )
        .await;
    }

    async fn multipool_version_test_store(bucket: &str) -> (Vec<tempfile::TempDir>, Arc<ECStore>) {
        multipool_delete_test_store(bucket, true).await
    }

    #[tokio::test]
    async fn create_fresh_bucket_after_canceled_decommission() {
        let (_dirs, store) = multipool_version_test_store("canceled-decommission-existing").await;
        let mut canceled = prepared_pool_test_status(1, false);
        canceled.decommission = Some(PoolDecommissionInfo {
            canceled: true,
            ..Default::default()
        });
        *store.pool_meta.write().await = PoolMeta {
            pools: vec![prepared_pool_test_status(0, false), canceled],
            ..Default::default()
        };
        store
            .handle_make_bucket("canceled-decommission-fresh", &MakeBucketOptions::default())
            .await
            .expect("canceled decommission must not block creation of a new bucket");
        assert!(
            store.scanner_data_usage_publication_blocked().await,
            "scanner publication must remain fenced"
        );
    }

    #[tokio::test]
    async fn create_bucket_after_failed_decommission() {
        let (_dirs, store) = multipool_version_test_store("decommission-existing-bucket").await;
        let bucket = "decommission-new-bucket";
        let snapshot_time = std::time::SystemTime::now() - Duration::from_secs(60);
        let mut snapshot = rustfs_data_usage::DataUsageInfo {
            last_update: Some(snapshot_time),
            scanner_cycle: Some(37),
            scanner_epoch: Some(2),
            buckets_count: 1,
            usage_snapshot_complete: true,
            ..Default::default()
        };
        snapshot.buckets_usage.insert(
            bucket.to_string(),
            rustfs_data_usage::BucketUsageInfo {
                size: 42,
                objects_count: 1,
                versions_count: 1,
                ..Default::default()
            },
        );
        snapshot.bucket_sizes.insert(bucket.to_string(), 42);
        snapshot.calculate_totals();
        crate::data_usage::store_data_usage_in_backend(snapshot, store.clone())
            .await
            .expect("store a stale bucket-usage baseline before the failed decommission");
        let (old_snapshot, usage_owner) = store
            .get_latest_accessible_object_info_with_idx(
                RUSTFS_META_BUCKET,
                crate::data_usage::DATA_USAGE_OBJ_NAME_PATH.as_str(),
                &ObjectOptions::default(),
            )
            .await
            .expect("identify the pool holding the old usage baseline");
        let mut pool_statuses = vec![prepared_pool_test_status(0, false), prepared_pool_test_status(1, false)];
        pool_statuses[usage_owner].decommission = Some(PoolDecommissionInfo {
            failed: true,
            ..Default::default()
        });
        *store.pool_meta.write().await = PoolMeta {
            pools: pool_statuses,
            ..Default::default()
        };
        store
            .handle_make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("a failed decommission must not block creation of an unrelated bucket");
        store
            .handle_get_bucket_info(bucket, &BucketOptions::default())
            .await
            .expect("the created bucket must be visible");
        let usage = crate::data_usage::load_data_usage_from_backend(store.clone())
            .await
            .expect("load the cleaned usage baseline");
        assert!(!usage.buckets_usage.contains_key(bucket), "the new bucket must not inherit old usage");
        assert_eq!(usage.scanner_cycle, Some(37), "namespace cleanup must not certify a new scan");
        assert_eq!(usage.scanner_epoch, Some(2), "namespace cleanup must preserve the scanner authority");
        let object = crate::data_usage::DATA_USAGE_OBJ_NAME_PATH.as_str();
        let (_, current_owner) = store
            .get_latest_accessible_object_info_with_idx(RUSTFS_META_BUCKET, object, &ObjectOptions::default())
            .await
            .expect("read the new snapshot authority");
        assert_ne!(current_owner, usage_owner, "cleanup must publish to a writable pool");
        let retained_source = store.pools[usage_owner]
            .get_object_info(RUSTFS_META_BUCKET, object, &ObjectOptions::default())
            .await
            .expect("decommission retains its original source for reconciliation");
        assert_eq!(retained_source.etag, old_snapshot.etag);
        let stale_update = store
            .put_usage_snapshot_for_namespace_cleanup(
                object,
                old_snapshot.etag.as_deref(),
                &mut PutObjReader::from_vec(b"stale snapshot".to_vec()),
                None,
            )
            .await;
        assert!(matches!(stale_update, Err(StorageError::PreconditionFailed)));
        let usage = crate::data_usage::load_data_usage_from_backend(store.clone())
            .await
            .expect("a stale source CAS must not replace the writable target");
        assert!(!usage.buckets_usage.contains_key(bucket));
        assert!(
            store.scanner_data_usage_publication_blocked().await,
            "scanner publication must remain fenced"
        );
    }

    #[tokio::test]
    async fn canceled_create_retains_usage_cleanup_namespace_owner() {
        use crate::set_disk::{PutObjectCommitBarrier, PutObjectCommitPause};

        let (_dirs, store) = multipool_version_test_store("cleanup-cancellation-existing").await;
        let bucket = "cleanup-cancellation-new";
        let mut snapshot = rustfs_data_usage::DataUsageInfo {
            last_update: Some(std::time::SystemTime::now()),
            usage_snapshot_complete: true,
            ..Default::default()
        };
        snapshot.buckets_usage.insert(
            bucket.to_owned(),
            rustfs_data_usage::BucketUsageInfo {
                size: 42,
                objects_count: 1,
                versions_count: 1,
                ..Default::default()
            },
        );
        snapshot.bucket_sizes.insert(bucket.to_owned(), 42);
        snapshot.calculate_totals();
        crate::data_usage::store_data_usage_in_backend(snapshot, store.clone())
            .await
            .expect("seed the stale namespace usage");
        let object = crate::data_usage::DATA_USAGE_OBJ_NAME_PATH.as_str();
        let (_, source) = store
            .get_latest_accessible_object_info_with_idx(RUSTFS_META_BUCKET, object, &ObjectOptions::default())
            .await
            .expect("find the source snapshot");
        let mut pools = vec![prepared_pool_test_status(0, false), prepared_pool_test_status(1, false)];
        pools[source].decommission = Some(PoolDecommissionInfo {
            canceled: true,
            ..Default::default()
        });
        *store.pool_meta.write().await = PoolMeta {
            pools,
            ..Default::default()
        };
        let barrier = PutObjectCommitBarrier::install(RUSTFS_META_BUCKET, object, PutObjectCommitPause::AfterNamespace);
        let create_store = store.clone();
        let create = tokio::spawn(async move { create_store.handle_make_bucket(bucket, &MakeBucketOptions::default()).await });
        tokio::time::timeout(Duration::from_secs(10), barrier.wait_until_paused())
            .await
            .expect("cleanup reaches its physical commit with the namespace held");
        create.abort();
        assert!(create.await.expect_err("the request waiter was canceled").is_cancelled());
        let namespace = store
            .new_ns_lock(bucket, bucket)
            .await
            .expect("open the bucket namespace lock");
        assert!(
            tokio::time::timeout(Duration::from_millis(50), namespace.get_write_lock(Duration::from_secs(1)))
                .await
                .is_err(),
            "cancellation must not release the namespace before its cleanup finishes"
        );
        barrier.release();
        drop(barrier);
        tokio::time::timeout(Duration::from_secs(10), store.handle_make_bucket(bucket, &MakeBucketOptions::default()))
            .await
            .expect("the resumed create must not remain blocked")
            .expect("a new request resumes after the old cleanup releases its namespace");
        let usage = crate::data_usage::load_data_usage_from_backend(store.clone())
            .await
            .expect("read the cleaned baseline");
        assert!(!usage.buckets_usage.contains_key(bucket));
        assert!(store.scanner_data_usage_publication_blocked().await);
    }

    #[tokio::test]
    async fn put_preparation_borrows_regular_names_and_encodes_directory_names() {
        let store = new_read_lock_test_store().await;
        let opts = ObjectOptions {
            versioned: true,
            expected_bucket_incarnation_id: Some(Uuid::new_v4()),
            ..Default::default()
        };
        let object = String::from("nested/object");
        let (prepared, _) = store
            .prepare_put_object("bucket", &object, &opts)
            .await
            .expect("prepare object");
        assert!(matches!(prepared, std::borrow::Cow::Borrowed(name) if name == object));

        let object = "nested/directory/";
        let (prepared, _) = store
            .prepare_put_object("bucket", object, &opts)
            .await
            .expect("prepare directory");
        assert!(matches!(prepared, std::borrow::Cow::Owned(name) if name == encode_dir_object(object)));
    }

    #[tokio::test]
    async fn multipool_unversioned_conditional_put_enforces_if_none_match_and_if_match_across_pools() {
        let bucket = "multipool-cond-put-bucket";
        let (_dirs, store) = multipool_delete_test_store(bucket, false).await;
        let key = "catalog/entry.json";

        // Seed directly onto pool 0 while pool 1 remains writable.
        let mut forged_meta = HashMap::new();
        rustfs_utils::http::insert_str(
            &mut forged_meta,
            crate::object_api::LOGICAL_BODY_REVISION_SUFFIX,
            Uuid::from_u128(0xdead_beef).to_string(),
        );
        let seeded = store.pools[0]
            .put_object(
                bucket,
                key,
                &mut PutObjReader::from_vec(b"v1".to_vec()),
                &ObjectOptions {
                    user_defined: forged_meta,
                    ..Default::default()
                },
            )
            .await
            .expect("seed object on pool 0");
        assert_eq!(
            seeded.logical_body_revision(),
            seeded.data_dir,
            "non-data-movement PUT must strip forged logical body revision header"
        );

        // If-None-Match: * across multi-pool store must fail with PreconditionFailed even when pool 1 is empty.
        let create_err = store
            .put_object(
                bucket,
                key,
                &mut PutObjReader::from_vec(b"duplicate".to_vec()),
                &ObjectOptions {
                    http_preconditions: Some(crate::storage_api_contracts::object::HTTPPreconditions {
                        if_none_match: Some("*".to_string()),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            )
            .await
            .expect_err("If-None-Match: * must reject existing key on another pool");
        assert!(matches!(create_err, StorageError::PreconditionFailed), "got {create_err:?}");

        // If-Match on a missing key across all pools must return ObjectNotFound (404), NOT PreconditionFailed (412).
        let missing_err = store
            .put_object(
                bucket,
                "catalog/missing.json",
                &mut PutObjReader::from_vec(b"v1".to_vec()),
                &ObjectOptions {
                    http_preconditions: Some(crate::storage_api_contracts::object::HTTPPreconditions {
                        if_match: Some("\"00000000000000000000000000000000\"".to_string()),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            )
            .await
            .expect_err("If-Match on missing object must fail");
        assert!(
            crate::error::is_err_object_not_found(&missing_err),
            "expected ObjectNotFound for missing If-Match target, got {missing_err:?}"
        );

        // Quoted If-Match matching the seeded ETag must update cleanly without deadlock.
        let quoted_etag = format!("\"{}\"", seeded.etag.as_deref().expect("seeded etag"));
        let updated = store
            .put_object(
                bucket,
                key,
                &mut PutObjReader::from_vec(b"v2-updated".to_vec()),
                &ObjectOptions {
                    http_preconditions: Some(crate::storage_api_contracts::object::HTTPPreconditions {
                        if_match: Some(quoted_etag),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            )
            .await
            .expect("quoted If-Match must succeed");
        assert_ne!(updated.etag, seeded.etag);
        assert_ne!(updated.logical_body_revision(), seeded.logical_body_revision());
    }

    #[tokio::test]
    async fn multipool_conditional_put_rejects_same_key_guard_from_another_backend() {
        use crate::object_api::WriteCommitGuard;
        use crate::storage_api_contracts::object::HTTPPreconditions;
        let bucket = "borrowed-guard-identity";
        let key = "catalog/entry";
        let (_dirs, store) = multipool_delete_test_store(bucket, false).await;
        let (_other_dirs, other) = multipool_delete_test_store(bucket, false).await;
        let foreign_lock = other.new_ns_lock(bucket, key).await.unwrap();
        let guard = WriteCommitGuard::acquire(&foreign_lock, get_lock_acquire_timeout())
            .await
            .unwrap();
        let mut options = ObjectOptions {
            http_preconditions: Some(HTTPPreconditions {
                if_none_match: Some("*".into()),
                ..Default::default()
            }),
            ..Default::default()
        };
        options.add_write_commit_guard(&guard);
        let result = store
            .put_object(bucket, key, &mut PutObjReader::from_vec(b"unowned".to_vec()), &options)
            .await;
        assert!(matches!(result, Err(StorageError::InvalidArgument(..))));
        assert!(is_err_object_not_found(
            &store
                .get_object_info(bucket, key, &ObjectOptions::default())
                .await
                .unwrap_err()
        ));
    }

    async fn rebalance_source_pool_zero(store: &ECStore) {
        let mut source = crate::services::rebalance::RebalanceStats {
            participating: true,
            ..Default::default()
        };
        source.info.status = crate::services::rebalance::RebalStatus::Started;
        *store.rebalance_meta.write().await = Some(crate::services::rebalance::RebalanceMeta {
            pool_stats: vec![source, Default::default()],
            ..Default::default()
        });
    }

    #[test]
    fn multipool_put_time_stays_within_xl_meta_nanoseconds() {
        let last_time = OffsetDateTime::from_unix_timestamp_nanos(i128::from(i64::MAX)).expect("last xl.meta timestamp");
        let predecessors = |mod_time| PutPredecessors {
            had_live_version: true,
            current: Some(ObjectInfo {
                mod_time: Some(mod_time),
                delete_marker: true,
                ..Default::default()
            }),
            replaced: ReplacedPutVersion::Current,
        };
        assert_eq!(
            predecessors(last_time - time::Duration::nanoseconds(1))
                .commit_time(OffsetDateTime::UNIX_EPOCH)
                .expect("last representable successor"),
            last_time
        );
        assert!(predecessors(last_time).commit_time(OffsetDateTime::UNIX_EPOCH).is_err());
    }

    #[tokio::test]
    async fn single_pool_version_commits_after_clock_rollback_remain_current() {
        use crate::storage_api_contracts::multipart::{CompletePart, MultipartOperations};

        let bucket = "version-commit-order";
        let key = "object";
        let ctx = Arc::new(crate::runtime::instance::InstanceContext::new());
        let (_dirs, set) = make_local_set_disks_with_ctx(4, 2, Arc::clone(&ctx)).await;
        let store = Arc::new(new_prepared_reader_test_store_with_ctx(&[Arc::clone(&set)], ctx).await);
        crate::bucket::metadata_sys::init_bucket_metadata_sys(Arc::clone(&store), Vec::new()).await;
        store
            .handle_make_bucket(
                bucket,
                &MakeBucketOptions {
                    versioning_enabled: true,
                    ..Default::default()
                },
            )
            .await
            .expect("create a versioned bucket");
        let opts = ObjectOptions {
            versioned: true,
            ..Default::default()
        };
        let future = OffsetDateTime::now_utc() + time::Duration::days(1);
        let first = store
            .put_object(
                bucket,
                key,
                &mut PutObjReader::from_vec(vec![1]),
                &ObjectOptions {
                    mod_time: Some(future),
                    ..opts.clone()
                },
            )
            .await
            .expect("seed the previous writer's timestamp");
        assert_eq!(first.mod_time, Some(future));
        let next = store
            .put_object(bucket, key, &mut PutObjReader::from_vec(vec![2]), &opts)
            .await
            .expect("put a new version");
        assert!(next.mod_time > first.mod_time);
        assert_eq!(
            set.get_object_info(bucket, key, &opts)
                .await
                .expect("read the new version")
                .version_id,
            next.version_id
        );

        let marker = store.delete_object(bucket, key, opts.clone()).await.expect("create a marker");
        assert!(marker.delete_marker && marker.mod_time > next.mod_time);
        let upload = store
            .new_multipart_upload(bucket, key, &opts)
            .await
            .expect("start an upload after the marker");
        let part = store
            .put_object_part(bucket, key, &upload.upload_id, 1, &mut PutObjReader::from_vec(vec![3]), &opts)
            .await
            .expect("stage a part");
        let completed = Arc::clone(&store)
            .complete_multipart_upload(
                bucket,
                key,
                &upload.upload_id,
                vec![CompletePart {
                    part_num: 1,
                    etag: part.etag,
                    ..Default::default()
                }],
                &opts,
            )
            .await
            .expect("complete over the marker");
        assert!(completed.mod_time > marker.mod_time);
        assert_eq!(
            set.get_object_info(bucket, key, &opts)
                .await
                .expect("read the completed upload")
                .version_id,
            completed.version_id
        );

        let (deleted, errors) = store
            .delete_objects_with_tier_delete_journal(
                bucket,
                vec![ObjectToDelete {
                    object_name: key.to_owned(),
                    ..Default::default()
                }],
                opts.clone(),
            )
            .await;
        assert_eq!(errors, [None]);
        let latest = set.get_object_info(bucket, key, &opts).await.expect("read the batch marker");
        assert!(latest.delete_marker && latest.mod_time > completed.mod_time);
        assert_eq!(latest.version_id, deleted[0].delete_marker_version_id);
    }

    #[tokio::test]
    async fn multipool_put_replacement_preserves_quota_and_commit_order_after_clock_rollback() {
        use crate::storage_api_contracts::object::HTTPPreconditions;

        let bucket = "multipool-put-quota";
        let (_dirs, store) = multipool_delete_test_store(bucket, false).await;
        let key = "invoice";
        let seeded = store.pools[0]
            .put_object(
                bucket,
                key,
                &mut PutObjReader::from_vec(vec![1; 64]),
                &ObjectOptions {
                    mod_time: Some(OffsetDateTime::now_utc() + time::Duration::days(1)),
                    ..Default::default()
                },
            )
            .await
            .expect("seed a source version ahead of the writer clock");
        rebalance_source_pool_zero(&store).await;
        let mut opts = ObjectOptions {
            http_preconditions: Some(HTTPPreconditions {
                if_match: seeded.etag.clone(),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(opts.set_quota_admission(64, 64));
        let error = store
            .put_object(bucket, key, &mut PutObjReader::from_vec(vec![2; 65]), &opts)
            .await
            .expect_err("a larger object would exceed quota");
        assert!(matches!(error, StorageError::QuotaExceeded { .. }));
        let moved = store
            .put_object(bucket, key, &mut PutObjReader::from_vec(vec![2; 64]), &opts)
            .await
            .expect("a full bucket can replace an equal-sized logical object on another pool");
        assert!(moved.mod_time > seeded.mod_time);
        assert_eq!(moved.put_usage.as_ref().expect("logical usage receipt").replaced_size(), 64);
        opts.http_preconditions = None;
        let latest = store
            .put_object(bucket, key, &mut PutObjReader::from_vec(vec![3; 64]), &opts)
            .await
            .expect("ordinary replacement also follows the current logical timestamp");
        assert!(latest.mod_time > moved.mod_time);
        assert_eq!(
            store.pools[1]
                .get_object_info(bucket, key, &ObjectOptions::default())
                .await
                .expect("target read")
                .etag,
            latest.etag
        );
        assert_eq!(
            store
                .get_object_info(bucket, key, &ObjectOptions::default())
                .await
                .expect("logical read")
                .etag,
            latest.etag
        );
    }

    async fn single_pool_version_test_store(bucket: &str) -> (Vec<tempfile::TempDir>, Arc<ECStore>, ObjectOptions) {
        let ctx = Arc::new(crate::runtime::instance::InstanceContext::new());
        let (dirs, set) = make_local_set_disks_with_ctx(8, 4, Arc::clone(&ctx)).await;
        let store = Arc::new(new_prepared_reader_test_store_with_ctx(&[set], ctx).await);
        crate::bucket::metadata_sys::init_bucket_metadata_sys(Arc::clone(&store), Vec::new()).await;
        store
            .handle_make_bucket(
                bucket,
                &MakeBucketOptions {
                    versioning_enabled: true,
                    ..Default::default()
                },
            )
            .await
            .expect("create a versioned bucket");
        let versioned = ObjectOptions {
            versioned: true,
            write_completion: crate::object_api::WriteCompletion::TailDrained,
            ..Default::default()
        };
        (dirs, store, versioned)
    }

    #[tokio::test]
    async fn guarded_single_delete_rechecks_the_selected_generation_and_preserves_marker_semantics() {
        let bucket = "guarded-single-delete";
        let key = "stable";
        let (_dirs, store, versioned) = single_pool_version_test_store(bucket).await;
        let incarnation = get_cached_bucket_incarnation_id_in(&store.ctx, bucket).await.unwrap();
        let put = || PutObjReader::from_vec(b"identical".to_vec());
        store.put_object(bucket, key, &mut put(), &versioned).await.unwrap();
        let first = store.get_object_info_for_delete(bucket, key, &versioned).await.unwrap();
        let first_id = first.version_id.unwrap();
        let mut guarded = ObjectOptions {
            expected_bucket_incarnation_id: Some(incarnation),
            expected_delete_revision: Some(first.deletion_revision(incarnation).unwrap()),
            ..versioned.clone()
        };
        store.put_object(bucket, key, &mut put(), &versioned).await.unwrap();
        let second = store.get_object_info_for_delete(bucket, key, &versioned).await.unwrap();
        assert_eq!(first.etag, second.etag);
        assert_ne!(first.version_id, second.version_id);
        assert!(matches!(
            store.delete_object(bucket, key, guarded.clone()).await,
            Err(StorageError::PreconditionFailed)
        ));
        assert_eq!(
            store.get_object_info(bucket, key, &versioned).await.unwrap().version_id,
            second.version_id
        );
        // A caller selecting the old version explicitly may still remove it.
        guarded.version_id = Some(first_id.to_string());
        store.delete_object(bucket, key, guarded.clone()).await.unwrap();
        let historical = ObjectOptions {
            version_id: guarded.version_id.clone(),
            ..versioned.clone()
        };
        assert!(store.get_object_info(bucket, key, &historical).await.is_err());
        guarded.expected_delete_revision = Some(second.deletion_revision(incarnation).unwrap());
        guarded.version_id = None;
        let marker = store.delete_object(bucket, key, guarded.clone()).await.unwrap();
        assert!(marker.delete_marker);
        let observed = store.get_object_info_for_delete(bucket, key, &versioned).await.unwrap();
        assert!(observed.delete_marker);
        guarded.version_id = Some(observed.version_id.unwrap().to_string());
        guarded.expected_delete_revision = Some(observed.deletion_revision(incarnation).unwrap());
        store.delete_object(bucket, key, guarded).await.unwrap();
        assert_eq!(
            store.get_object_info(bucket, key, &versioned).await.unwrap().version_id,
            second.version_id
        );
    }

    #[tokio::test]
    async fn single_pool_put_after_a_future_delete_marker_is_the_current_version() {
        use crate::storage_api_contracts::object::HTTPPreconditions;

        let bucket = "single-pool-version-order";
        let key = "doc.bin";
        let (_dirs, store, versioned) = single_pool_version_test_store(bucket).await;
        let initial = store
            .put_object(bucket, key, &mut PutObjReader::from_vec(vec![1; 32768]), &versioned)
            .await
            .expect("write the first version");
        let future = OffsetDateTime::now_utc() + time::Duration::days(1);
        let marker = store
            .delete_object(
                bucket,
                key,
                ObjectOptions {
                    mod_time: Some(future),
                    ..versioned.clone()
                },
            )
            .await
            .expect("simulate a delete from a coordinator whose clock is ahead");
        assert!(marker.delete_marker);
        assert_eq!(marker.mod_time, Some(future));
        let guarded = ObjectOptions {
            http_preconditions: Some(HTTPPreconditions {
                if_none_match: Some("*".into()),
                ..Default::default()
            }),
            ..versioned.clone()
        };
        let mut previous = future;
        for byte in [2, 3] {
            let created = store
                .put_object(bucket, key, &mut PutObjReader::from_vec(vec![byte; 16384]), &versioned)
                .await
                .expect("commit a normal versioned PUT");
            let latest = store
                .get_object_info(bucket, key, &ObjectOptions::default())
                .await
                .expect("the new version must be visible without a version ID");
            assert!(!latest.delete_marker, "a prior delete marker must not hide an acknowledged PUT");
            assert_eq!(latest.version_id, created.version_id);
            assert_eq!(latest.etag, created.etag);
            let mut reader = store
                .get_object_reader(bucket, key, None, HeaderMap::new(), &ObjectOptions::default())
                .await
                .expect("open the latest version");
            let mut bytes = Vec::new();
            reader.stream.read_to_end(&mut bytes).await.expect("read its body");
            assert_eq!(bytes, vec![byte; 16384]);
            drop(reader);
            assert!(created.mod_time.expect("generated commit time") > previous);
            previous = latest.mod_time.expect("latest version timestamp");
        }
        let err = store
            .put_object(bucket, key, &mut PutObjReader::from_vec(vec![4]), &guarded)
            .await
            .expect_err("the current live version must reject If-None-Match:*");
        assert_eq!(err, StorageError::PreconditionFailed);

        let conditional_key = "conditional.bin";
        let marker = store
            .delete_object(
                bucket,
                conditional_key,
                ObjectOptions {
                    mod_time: Some(future),
                    ..versioned.clone()
                },
            )
            .await
            .expect("seed a marker for the conditional PUT");
        assert!(marker.delete_marker);
        let conditional = store
            .put_object(bucket, conditional_key, &mut PutObjReader::from_vec(vec![4]), &guarded)
            .await
            .expect("a delete marker permits If-None-Match:*");
        assert!(conditional.mod_time > marker.mod_time);
        assert_eq!(
            store
                .get_object_info(bucket, conditional_key, &versioned)
                .await
                .expect("read the conditional create")
                .version_id,
            conditional.version_id
        );

        let backdated = future - time::Duration::hours(1);
        let imported = store
            .put_object(
                bucket,
                key,
                &mut PutObjReader::from_vec(vec![5]),
                &ObjectOptions {
                    mod_time: Some(backdated),
                    ..versioned.clone()
                },
            )
            .await
            .expect("import a version with an explicit timestamp");
        assert_eq!(imported.mod_time, Some(backdated));
        assert_eq!(
            store
                .get_object_info(bucket, key, &versioned)
                .await
                .expect("current head")
                .mod_time,
            Some(previous)
        );
        let historical = store
            .get_object_info(
                bucket,
                key,
                &ObjectOptions {
                    version_id: Some(initial.version_id.expect("original version ID").to_string()),
                    ..versioned
                },
            )
            .await
            .expect("the original version must remain addressable");
        assert_eq!(historical.etag, initial.etag);
    }

    #[tokio::test]
    async fn single_pool_suspended_put_makes_null_current_after_a_future_marker() {
        let bucket = "single-pool-suspended-order";
        let key = "suspended.bin";
        let (_dirs, store, versioned) = single_pool_version_test_store(bucket).await;
        let future = OffsetDateTime::now_utc() + time::Duration::days(1);
        let marker = store
            .delete_object(
                bucket,
                key,
                ObjectOptions {
                    mod_time: Some(future),
                    ..versioned.clone()
                },
            )
            .await
            .expect("create a named marker before suspending versioning");
        assert!(marker.delete_marker && marker.version_id.is_some_and(|id| !id.is_nil()));
        store
            .update_bucket_metadata_config(
                bucket,
                crate::bucket::metadata::BUCKET_VERSIONING_CONFIG,
                b"<VersioningConfiguration><Status>Suspended</Status></VersioningConfiguration>".to_vec(),
            )
            .await
            .expect("suspend bucket versioning");
        let suspended = ObjectOptions {
            versioned: false,
            version_suspended: true,
            ..versioned
        };
        let null = store
            .put_object(bucket, key, &mut PutObjReader::from_vec(vec![1]), &suspended)
            .await
            .expect("create the null version");
        let latest = store
            .get_object_info(bucket, key, &ObjectOptions::default())
            .await
            .expect("read the current null version without a version ID");
        assert!(!latest.delete_marker && latest.version_id.is_none_or(|id| id.is_nil()));
        assert_eq!(latest.etag, null.etag);
        assert_eq!(latest.mod_time, null.mod_time);
        assert!(latest.mod_time > Some(future));

        let replaced = store
            .put_object(
                bucket,
                key,
                &mut PutObjReader::from_vec(vec![2]),
                &ObjectOptions {
                    expected_current_version_id: Some(Uuid::nil().to_string()),
                    ..suspended
                },
            )
            .await
            .expect("the existing null version must satisfy the nil UUID precondition");
        assert!(replaced.mod_time > null.mod_time);
    }

    async fn seed_future_version(store: &ECStore, bucket: &str, key: &str, versioned: &ObjectOptions) -> ObjectInfo {
        let future = OffsetDateTime::now_utc() + time::Duration::days(1);
        let seed = store
            .put_object(
                bucket,
                key,
                &mut PutObjReader::from_vec(vec![0]),
                &ObjectOptions {
                    mod_time: Some(future),
                    ..versioned.clone()
                },
            )
            .await
            .expect("seed a current version ahead of the writer clock");
        assert_eq!(seed.mod_time, Some(future));
        seed
    }

    #[tokio::test]
    async fn single_pool_put_checks_expected_current_version_against_the_future_head() {
        let bucket = "single-pool-expected-version";
        let key = "guarded.bin";
        let (_dirs, store, versioned) = single_pool_version_test_store(bucket).await;
        let seed = seed_future_version(&store, bucket, key, &versioned).await;
        let guarded = ObjectOptions {
            expected_current_version_id: Some(seed.version_id.expect("seed version ID").to_string()),
            ..versioned
        };
        let replacement = store
            .put_object(bucket, key, &mut PutObjReader::from_vec(vec![1]), &guarded)
            .await
            .expect("a matching current version admits the new PUT");
        assert_ne!(replacement.version_id, seed.version_id);
        assert!(replacement.mod_time > seed.mod_time);
        let err = store
            .put_object(bucket, key, &mut PutObjReader::from_vec(vec![2]), &guarded)
            .await
            .expect_err("the same expected version is now stale");
        assert_eq!(err, StorageError::PreconditionFailed);
        let latest = store
            .get_object_info(bucket, key, &ObjectOptions::default())
            .await
            .expect("the rejected PUT must leave the matching write current");
        assert_eq!(latest.version_id, replacement.version_id);
    }

    #[tokio::test]
    async fn single_pool_concurrent_puts_follow_a_future_head_in_commit_order() {
        use crate::set_disk::{PutObjectCommitBarrier, PutObjectCommitPause};

        let bucket = "single-pool-concurrent-order";
        let key = "concurrent.bin";
        let (_dirs, store, versioned) = single_pool_version_test_store(bucket).await;
        let seed = seed_future_version(&store, bucket, key, &versioned).await;
        // Hold the first writer inside the commit lock until both contenders are waiting for it.
        let held = PutObjectCommitBarrier::install(bucket, key, PutObjectCommitPause::AfterNamespace);
        let mut writers = tokio::task::JoinSet::new();
        for byte in [1, 2, 3] {
            let waiter = (byte != 1).then(|| PutObjectCommitBarrier::install(bucket, key, PutObjectCommitPause::BeforeNamespace));
            let store = Arc::clone(&store);
            let opts = versioned.clone();
            writers.spawn(async move {
                let created = store
                    .put_object(bucket, key, &mut PutObjReader::from_vec(vec![byte; 4097]), &opts)
                    .await
                    .expect("commit a queued version");
                (byte, created)
            });
            if let Some(waiter) = waiter {
                waiter.wait_until_paused().await;
                waiter.release_and_wait_until_namespace_pending().await;
                assert!(!waiter.namespace_acquired());
            } else {
                held.wait_until_paused().await;
            }
        }
        drop(held);
        let mut committed = tokio::time::timeout(Duration::from_secs(30), writers.join_all())
            .await
            .expect("all queued writers should finish");
        // Completion order can differ from publication order.
        committed.sort_unstable_by_key(|(_, info)| info.mod_time);
        assert_eq!(committed.len(), 3);
        assert_eq!(committed[0].0, 1);
        let mut previous = seed.mod_time;
        for (byte, created) in &committed {
            assert!(created.mod_time > previous, "each writer must advance the clock");
            previous = created.mod_time;
            let opts = ObjectOptions {
                version_id: Some(created.version_id.expect("committed version ID").to_string()),
                ..Default::default()
            };
            let mut reader = store
                .get_object_reader(bucket, key, None, HeaderMap::new(), &opts)
                .await
                .expect("every acknowledged version must remain readable");
            let mut bytes = Vec::new();
            reader.stream.read_to_end(&mut bytes).await.expect("read historical bytes");
            assert_eq!(bytes, vec![*byte; 4097]);
            assert_eq!(reader.object_info.mod_time, created.mod_time);
        }
        let (byte, newest) = committed.last().expect("latest commit");
        let mut reader = store
            .get_object_reader(bucket, key, None, HeaderMap::new(), &ObjectOptions::default())
            .await
            .expect("read the latest commit without a version ID");
        assert_eq!(reader.object_info.version_id, newest.version_id);
        let mut bytes = Vec::new();
        reader.stream.read_to_end(&mut bytes).await.expect("read latest bytes");
        assert_eq!(bytes, vec![*byte; 4097]);
    }

    #[tokio::test]
    async fn multipool_put_after_marker_checks_conditions_and_orders_the_new_version() {
        use crate::storage_api_contracts::object::HTTPPreconditions;

        let bucket = "multipool-cas-marker";
        let key = "deleted";
        let (_dirs, store) = multipool_delete_test_store(bucket, true).await;
        let enabled = ObjectOptions {
            versioned: true,
            ..Default::default()
        };
        let initial = store.pools[0]
            .put_object(bucket, key, &mut PutObjReader::from_vec(vec![1]), &enabled)
            .await
            .expect("seed the source");
        let marker = store
            .delete_object(
                bucket,
                key,
                ObjectOptions {
                    mod_time: Some(OffsetDateTime::now_utc() + time::Duration::days(1)),
                    ..enabled.clone()
                },
            )
            .await
            .expect("create a delete marker ahead of the writer clock");
        assert!(marker.delete_marker);
        rebalance_source_pool_zero(&store).await;
        let mut opts = ObjectOptions {
            http_preconditions: Some(HTTPPreconditions {
                if_match: initial.etag,
                ..Default::default()
            }),
            ..enabled
        };
        let missing = store
            .put_object(bucket, key, &mut PutObjReader::from_vec(vec![2]), &opts)
            .await
            .expect_err("the current delete marker hides the old ETag");
        assert!(is_err_object_not_found(&missing));
        opts.http_preconditions = Some(HTTPPreconditions {
            if_none_match: Some("*".into()),
            ..Default::default()
        });
        opts.preserve_delete_marker = true;
        assert_eq!(
            store
                .put_object(bucket, key, &mut PutObjReader::from_vec(vec![2]), &opts)
                .await
                .expect_err("a guarded internal write must retain the marker"),
            StorageError::PreconditionFailed
        );
        opts.preserve_delete_marker = false;
        let created = store
            .put_object(bucket, key, &mut PutObjReader::from_vec(vec![2]), &opts)
            .await
            .expect("an ordinary create succeeds after a delete marker");
        assert!(created.mod_time > marker.mod_time);
        assert_eq!(
            store
                .get_object_info(bucket, key, &ObjectOptions::default())
                .await
                .expect("read the new current version")
                .etag,
            created.etag
        );
    }

    #[tokio::test]
    async fn multipool_put_checks_object_lock_on_the_null_version_it_replaces() {
        let bucket = "multipool-put-object-lock";
        let key = "locked-null";
        let (_dirs, store) = multipool_delete_test_store(bucket, false).await;
        let original = store.pools[0]
            .put_object(bucket, key, &mut PutObjReader::from_vec(vec![1; 20]), &ObjectOptions::default())
            .await
            .expect("seed a null version");
        store
            .update_bucket_metadata_config(
                bucket,
                crate::bucket::metadata::OBJECT_LOCK_CONFIG,
                b"<ObjectLockConfiguration><ObjectLockEnabled>Enabled</ObjectLockEnabled></ObjectLockConfiguration>".to_vec(),
            )
            .await
            .expect("enable Object Lock");
        let null_opts = ObjectOptions {
            version_id: Some(Uuid::nil().to_string()),
            ..Default::default()
        };
        store.pools[0]
            .get_disks_by_key(key)
            .put_object_metadata(
                bucket,
                key,
                &ObjectOptions {
                    eval_metadata: Some(HashMap::from([(
                        rustfs_filemeta::metadata_keys::OBJECT_LOCK_LEGAL_HOLD.to_string(),
                        "ON".to_owned(),
                    )])),
                    ..null_opts.clone()
                },
            )
            .await
            .expect("retain the historical null version");
        store.pools[0]
            .put_object(
                bucket,
                key,
                &mut PutObjReader::from_vec(vec![2; 10]),
                &ObjectOptions {
                    versioned: true,
                    ..Default::default()
                },
            )
            .await
            .expect("seed a newer UUID version");
        rebalance_source_pool_zero(&store).await;
        let error = store
            .put_object(
                bucket,
                key,
                &mut PutObjReader::from_vec(vec![3; 20]),
                &ObjectOptions {
                    version_suspended: true,
                    ..Default::default()
                },
            )
            .await
            .expect_err("a legal hold follows the null slot to a different target pool");
        assert!(matches!(error, StorageError::PrefixAccessDenied(_, _)));
        assert_eq!(
            store.pools[0]
                .get_object_info(bucket, key, &null_opts)
                .await
                .expect("read the retained null")
                .etag,
            original.etag
        );
    }

    #[tokio::test]
    async fn multipool_put_requires_authoritative_reads_until_source_decommission_completes() {
        let bucket = "multipool-put-retired-source";
        let key = "committed";
        let (dirs, store) = multipool_delete_test_store(bucket, false).await;
        let initial = store.pools[0]
            .put_object(bucket, key, &mut PutObjReader::from_vec(vec![1]), &ObjectOptions::default())
            .await
            .expect("seed the writable pool");
        let active = PoolMeta {
            version: crate::core::pools::POOL_META_VERSION,
            pools: vec![prepared_pool_test_status(0, false), prepared_pool_test_status(1, true)],
            ..Default::default()
        };
        active
            .save_for_startup(store.pools.clone())
            .await
            .expect("persist the active source");
        *store.pool_meta.write().await = active;
        for dir in &dirs[store.pools[0].set_drive_count..] {
            let object_dir = dir.path().join(bucket).join(key);
            tokio::fs::create_dir_all(&object_dir).await.unwrap();
            tokio::fs::write(object_dir.join(crate::disk::STORAGE_FORMAT_FILE), b"corrupt")
                .await
                .unwrap();
        }
        let source_error = store.pools[1]
            .get_object_info(
                bucket,
                key,
                &ObjectOptions {
                    no_lock: true,
                    suppress_read_repair: true,
                    ..Default::default()
                },
            )
            .await
            .expect_err("the source object's metadata is unreadable");
        assert!(!is_err_object_not_found(&source_error) && !is_err_version_not_found(&source_error));
        let pending = store
            .put_object(bucket, key, &mut PutObjReader::from_vec(vec![2]), &ObjectOptions::default())
            .await
            .expect_err("a readable destination cannot authorize overwriting an unreadable active source");
        assert_eq!(pending, source_error);
        assert_eq!(
            store.pools[0]
                .get_object_info(bucket, key, &ObjectOptions::default())
                .await
                .unwrap()
                .etag,
            initial.etag
        );

        assert!(store.pool_meta.write().await.decommission_complete(1));
        store
            .save_current_pool_meta_for_test(&[1])
            .await
            .expect("persist the terminal source state");
        let committed = store
            .put_object(bucket, key, &mut PutObjReader::from_vec(vec![3]), &ObjectOptions::default())
            .await
            .expect("a completed source no longer participates in object reads");
        assert_eq!(
            store.pools[0]
                .get_object_info(bucket, key, &ObjectOptions::default())
                .await
                .expect("read committed data")
                .etag,
            committed.etag
        );

        for disk in store.pools[1]
            .get_disks_by_key(crate::core::pools::POOL_META_NAME)
            .disks
            .read()
            .await
            .iter()
            .flatten()
        {
            disk.close().await.expect("stop disk health monitoring");
            disk.force_offline_for_test();
        }
        let error = store
            .acquire_external_decommission_capacity_fence(&[0], DecommissionCapacityAdmission::Mutation)
            .await
            .expect_err("the configured pool's durable capacity metadata must remain readable");
        assert_eq!(
            error.pool_metadata_failure().map(|failure| failure.kind),
            Some(crate::error::PoolMetadataFailure::ReadUnavailable)
        );
    }

    #[tokio::test]
    async fn multipool_put_suspended_replaces_historical_null_and_enabled_retains_all_versions() {
        use crate::storage_api_contracts::object::HTTPPreconditions;

        let bucket = "multipool-versioned-cas";
        let (_dirs, store) = multipool_delete_test_store(bucket, false).await;
        let key = "history";
        let null = store.pools[0]
            .put_object(bucket, key, &mut PutObjReader::from_vec(vec![1; 20]), &ObjectOptions::default())
            .await
            .expect("seed null before enabling versioning");
        let enabled = ObjectOptions {
            versioned: true,
            ..Default::default()
        };
        store
            .update_bucket_metadata_config(
                bucket,
                crate::bucket::metadata::BUCKET_VERSIONING_CONFIG,
                b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>".to_vec(),
            )
            .await
            .expect("enable versioning");
        let head = store.pools[0]
            .put_object(bucket, key, &mut PutObjReader::from_vec(vec![2; 70]), &enabled)
            .await
            .expect("seed latest named version");
        rebalance_source_pool_zero(&store).await;
        let mut opts = ObjectOptions {
            http_preconditions: Some(HTTPPreconditions {
                if_match: head.etag.clone(),
                ..Default::default()
            }),
            ..enabled
        };
        assert!(opts.set_quota_admission(90, 100));
        let error = store
            .put_object(bucket, key, &mut PutObjReader::from_vec(vec![3; 11]), &opts)
            .await
            .expect_err("enabled versioning gives no replacement credit");
        assert!(matches!(error, StorageError::QuotaExceeded { .. }));
        let named = store
            .put_object(bucket, key, &mut PutObjReader::from_vec(vec![3; 10]), &opts)
            .await
            .expect("If-Match uses the current named version on the source");
        assert_ne!(head.version_id, named.version_id);
        assert_eq!(named.put_usage.as_ref().expect("enabled receipt").replaced_size(), 0);

        store
            .update_bucket_metadata_config(
                bucket,
                crate::bucket::metadata::BUCKET_VERSIONING_CONFIG,
                b"<VersioningConfiguration><Status>Suspended</Status></VersioningConfiguration>".to_vec(),
            )
            .await
            .expect("suspend versioning");
        opts.versioned = false;
        opts.version_suspended = true;
        assert!(opts.set_quota_admission(100, 110));
        opts.http_preconditions.as_mut().expect("If-Match").if_match = null.etag.clone();
        assert_eq!(
            store
                .put_object(bucket, key, &mut PutObjReader::from_vec(vec![4; 30]), &opts)
                .await
                .expect_err("historical null cannot satisfy the current ETag"),
            StorageError::PreconditionFailed
        );
        opts.http_preconditions.as_mut().expect("If-Match").if_match = named.etag.clone();
        let too_large = store
            .put_object(bucket, key, &mut PutObjReader::from_vec(vec![4; 31]), &opts)
            .await
            .expect_err("the historical null credits exactly twenty bytes");
        assert!(matches!(too_large, StorageError::QuotaExceeded { .. }));
        let replaced = store
            .put_object(bucket, key, &mut PutObjReader::from_vec(vec![4; 30]), &opts)
            .await
            .expect("the old null resides on a different pool from the target");
        assert!(replaced.version_id.is_none_or(|id| id.is_nil()));
        assert_eq!(replaced.put_usage.as_ref().expect("suspended receipt").replaced_size(), 20);
        let versions = store
            .clone()
            .inner_list_object_versions(bucket, key, None, None, None, 10)
            .await
            .expect("list merged history");
        assert_eq!(versions.objects.len(), 3);
        for etag in [&head.etag, &named.etag, &replaced.etag] {
            assert!(versions.objects.iter().any(|version| &version.etag == etag));
        }
    }

    #[tokio::test]
    async fn borrowed_catalog_conditional_put_moves_from_rebalancing_pool() {
        use crate::object_api::{WriteCommitGuard, WriteCompletion};
        use crate::storage_api_contracts::object::HTTPPreconditions;

        let (_dirs, store) = multipool_delete_test_store("catalog-cas-fixture", false).await;
        let bucket = RUSTFS_META_BUCKET;
        let key = "catalog/borrowed-cas.json";
        let seeded = store.pools[0]
            .put_object(
                bucket,
                key,
                &mut PutObjReader::from_vec(b"initial".to_vec()),
                &ObjectOptions {
                    write_completion: WriteCompletion::TailDrained,
                    ..Default::default()
                },
            )
            .await
            .expect("seed source pool");
        rebalance_source_pool_zero(&store).await;
        let lock = store.new_ns_lock(bucket, key).await.expect("catalog namespace");
        let guard = WriteCommitGuard::acquire(&lock, get_lock_acquire_timeout())
            .await
            .expect("catalog ownership");
        let mut opts = ObjectOptions {
            http_preconditions: Some(HTTPPreconditions {
                if_none_match: Some("*".into()),
                ..Default::default()
            }),
            write_completion: WriteCompletion::TailDrained,
            ..Default::default()
        };
        opts.add_write_commit_guard(&guard);
        assert_eq!(
            store
                .put_object(bucket, key, &mut PutObjReader::from_vec(b"duplicate".to_vec()), &opts)
                .await
                .unwrap_err(),
            StorageError::PreconditionFailed
        );
        opts.http_preconditions = Some(HTTPPreconditions {
            if_match: seeded.etag.clone(),
            ..Default::default()
        });
        let written = tokio::time::timeout(
            Duration::from_secs(5),
            store.put_object(bucket, key, &mut PutObjReader::from_vec(b"updated".to_vec()), &opts),
        )
        .await
        .expect("borrowed guard must not self-lock")
        .expect("matching source revision allows publication on writable pool");
        let target = store.pools[1]
            .get_object_info(
                bucket,
                key,
                &ObjectOptions {
                    no_lock: true,
                    ..Default::default()
                },
            )
            .await
            .expect("new revision on destination");
        assert_eq!(target.etag, written.etag);
        assert!(target.mod_time > seeded.mod_time);
        assert_eq!(
            store
                .put_object(bucket, key, &mut PutObjReader::from_vec(b"stale".to_vec()), &opts)
                .await
                .unwrap_err(),
            StorageError::PreconditionFailed
        );
    }

    #[tokio::test]
    async fn multipool_streaming_conditional_put_keeps_reads_unblocked_and_serializes_at_commit() {
        use tokio::io::AsyncWriteExt as _;

        let bucket = "multipool-stream-cond-bucket";
        let (_dirs, store) = multipool_delete_test_store(bucket, false).await;
        let key = "catalog/streaming-entry.json";

        let seeded = store
            .put_object(bucket, key, &mut PutObjReader::from_vec(b"v1-seed".to_vec()), &ObjectOptions::default())
            .await
            .expect("seed unversioned object");
        let seeded_etag = seeded.etag.clone().expect("seeded etag");

        // Start a slow client-paced streaming conditional PUT (If-Match: seeded_etag).
        let payload = b"streaming-replacement-payload-32";
        let (mut client_tx, server_rx) = tokio::io::duplex(1);
        let mut streaming_reader = PutObjReader::new(
            rustfs_rio::HashReader::from_stream(server_rx, payload.len() as i64, payload.len() as i64, None, None, false)
                .expect("streaming hash reader"),
        );
        let store_for_put = Arc::clone(&store);
        let expected_etag = seeded_etag.clone();
        let in_flight_put = tokio::spawn(async move {
            store_for_put
                .put_object(
                    bucket,
                    key,
                    &mut streaming_reader,
                    &ObjectOptions {
                        http_preconditions: Some(crate::storage_api_contracts::object::HTTPPreconditions {
                            if_match: Some(expected_etag),
                            ..Default::default()
                        }),
                        ..Default::default()
                    },
                )
                .await
        });

        // Writing 8 bytes into a 1-byte duplex buffer proves SetDisks::put_object has
        // entered body staging while waiting for the remainder of the stream.
        client_tx.write_all(&payload[..8]).await.expect("write initial stream chunk");

        // Concurrent GET acquiring an object read lock MUST NOT block while the
        // conditional PUT body is still streaming (backlog#2074).
        let mut reader = tokio::time::timeout(
            Duration::from_secs(2),
            store.get_object_reader(bucket, key, None, HeaderMap::new(), &ObjectOptions::default()),
        )
        .await
        .expect("concurrent GET must not starve behind in-flight streaming conditional PUT")
        .expect("open concurrent GET reader");
        let mut observed_body = Vec::new();
        reader.stream.read_to_end(&mut observed_body).await.expect("read body");
        assert_eq!(observed_body, b"v1-seed");
        drop(reader);

        // Concurrently overwrite the object before the streaming PUT finishes uploading.
        let winner = store
            .put_object(
                bucket,
                key,
                &mut PutObjReader::from_vec(b"v2-concurrent-winner".to_vec()),
                &ObjectOptions {
                    http_preconditions: Some(crate::storage_api_contracts::object::HTTPPreconditions {
                        if_match: Some(seeded_etag),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            )
            .await
            .expect("concurrent winner If-Match must commit");

        // Complete the slow stream; commit-phase cross-pool CAS must reject the stale ETag.
        client_tx
            .write_all(&payload[8..])
            .await
            .expect("write remaining stream chunk");
        drop(client_tx);
        let stale_err = in_flight_put
            .await
            .expect("streaming PUT task")
            .expect_err("stale streaming If-Match must fail at commit");
        assert!(matches!(stale_err, StorageError::PreconditionFailed), "got {stale_err:?}");

        let final_info = store
            .get_object_info(bucket, key, &ObjectOptions::default())
            .await
            .expect("read final object info");
        assert_eq!(final_info.etag, winner.etag);
    }

    #[tokio::test]
    async fn same_key_metadata_only_copy_preserves_migrated_logical_body_revision_and_strips_forged() {
        let bucket = "copy-logical-rev-bucket";
        let (_dirs, store) = multipool_delete_test_store(bucket, false).await;
        let key = "migrated-manifest.json";
        let original_rev = Uuid::from_u128(0x1234_5678);

        let mut dm_meta = HashMap::new();
        rustfs_utils::http::insert_str(&mut dm_meta, crate::object_api::LOGICAL_BODY_REVISION_SUFFIX, original_rev.to_string());
        let migrated = store.pools[0]
            .put_object(
                bucket,
                key,
                &mut PutObjReader::from_vec(b"manifest-bytes".to_vec()),
                &ObjectOptions {
                    data_movement: true,
                    user_defined: dm_meta,
                    ..Default::default()
                },
            )
            .await
            .expect("seed migrated object");
        assert_eq!(migrated.logical_body_revision(), Some(original_rev));
        assert_ne!(migrated.data_dir, Some(original_rev));

        let mut replace_src = store
            .get_object_info(bucket, key, &ObjectOptions::default())
            .await
            .expect("stat migrated object");
        replace_src.metadata_only = true;
        replace_src.put_object_reader = None;
        let mut new_user_meta = HashMap::from([("x-amz-meta-owner".to_string(), "vectors".to_string())]);
        // Attempt to forge a different logical-body-revision-v1 in replacement user_defined.
        rustfs_utils::http::insert_str(
            &mut new_user_meta,
            crate::object_api::LOGICAL_BODY_REVISION_SUFFIX,
            Uuid::from_u128(0x9999_9999).to_string(),
        );
        replace_src.user_defined = Arc::new(new_user_meta);

        let updated = store
            .copy_object(
                bucket,
                key,
                bucket,
                key,
                &mut replace_src,
                &ObjectOptions::default(),
                &ObjectOptions::default(),
            )
            .await
            .expect("same-key metadata-only CopyObject");
        assert_eq!(
            updated.logical_body_revision(),
            Some(original_rev),
            "unversioned metadata-only CopyObject must preserve migrated logical_body_revision and ignore forged replacement"
        );
        assert_eq!(updated.user_defined.get("x-amz-meta-owner").map(String::as_str), Some("vectors"));

        // Cross-key copy path (put_object with !opts.data_movement inheriting src user_defined)
        // must strip the source's logical-body-revision-v1 so the destination gets a fresh revision.
        let cross_key_dst = store
            .put_object(
                bucket,
                "copied-manifest.json",
                &mut PutObjReader::from_vec(b"manifest-bytes".to_vec()),
                &ObjectOptions {
                    user_defined: (*updated.user_defined).clone(),
                    ..Default::default()
                },
            )
            .await
            .expect("cross-key copy put_object");
        assert_eq!(cross_key_dst.logical_body_revision(), cross_key_dst.data_dir);
        assert_ne!(cross_key_dst.logical_body_revision(), Some(original_rev));
    }

    #[tokio::test]
    async fn usage_cleanup_rejects_an_unreadable_pool() {
        let (_dirs, store) = multipool_version_test_store("cleanup-unreadable-pool").await;
        let snapshot = rustfs_data_usage::DataUsageInfo {
            last_update: Some(std::time::SystemTime::now()),
            usage_snapshot_complete: true,
            ..Default::default()
        };
        crate::data_usage::store_data_usage_in_backend(snapshot, store.clone())
            .await
            .expect("seed the usage baseline");
        let object = crate::data_usage::DATA_USAGE_OBJ_NAME_PATH.as_str();
        let (before, source) = store
            .get_latest_accessible_object_info_with_idx(RUSTFS_META_BUCKET, object, &ObjectOptions::default())
            .await
            .expect("find the baseline owner");
        let unavailable = 1 - source;
        for disk in store.pools[unavailable]
            .get_disks_by_key(object)
            .disks
            .read()
            .await
            .iter()
            .flatten()
        {
            disk.close().await.expect("stop disk health monitoring");
            disk.force_offline_for_test();
        }
        let update = store
            .put_usage_snapshot_for_namespace_cleanup(
                object,
                before.etag.as_deref(),
                &mut PutObjReader::from_vec(b"unproven authority".to_vec()),
                None,
            )
            .await;
        assert!(update.is_err(), "an unreadable pool may hold a newer snapshot");
        let after = store.pools[source]
            .get_object_info(RUSTFS_META_BUCKET, object, &ObjectOptions::default())
            .await
            .expect("the readable baseline remains intact");
        assert_eq!(after.etag, before.etag);
    }

    #[tokio::test]
    async fn usage_cleanup_rejects_namespace_loss_before_physical_commit() {
        use crate::set_disk::{PutObjectCommitBarrier, PutObjectCommitPause};
        use rustfs_lock::{LocalClient, LockRequest, LockType, NamespaceLock, ObjectKey};

        let (_dirs, store) = multipool_version_test_store("cleanup-fence-existing").await;
        let snapshot = rustfs_data_usage::DataUsageInfo {
            last_update: Some(std::time::SystemTime::now()),
            usage_snapshot_complete: true,
            ..Default::default()
        };
        crate::data_usage::store_data_usage_in_backend(snapshot, store.clone())
            .await
            .expect("seed the protected baseline");
        let object = crate::data_usage::DATA_USAGE_OBJ_NAME_PATH.as_str();
        let (before, _) = store
            .get_latest_accessible_object_info_with_idx(RUSTFS_META_BUCKET, object, &ObjectOptions::default())
            .await
            .expect("read the baseline revision");
        let ttl = Duration::from_secs(60);
        let namespace = NamespaceLock::new("usage-cleanup-commit-fence".to_owned(), Arc::new(LocalClient::new()));
        let request = LockRequest::new(ObjectKey::new("cleanup-fence-existing", ""), LockType::Exclusive, "usage-cleanup")
            .with_acquire_timeout(Duration::from_secs(1))
            .with_ttl(ttl)
            .with_refresh_interval(ttl);
        let guard = Arc::new(
            namespace
                .acquire_guard(&request)
                .await
                .expect("acquire the namespace lease")
                .expect("namespace lease is available"),
        );
        let barrier = PutObjectCommitBarrier::install(RUSTFS_META_BUCKET, object, PutObjectCommitPause::AfterNamespace);
        let update_store = store.clone();
        let update_guard = guard.clone();
        let revision = before.etag.clone();
        let update = tokio::spawn(async move {
            let _movement = update_store
                .data_usage_namespace_cleanup_guard()
                .await
                .expect("admit the namespace-only update");
            update_store
                .put_usage_snapshot_for_namespace_cleanup(
                    object,
                    revision.as_deref(),
                    &mut PutObjReader::from_vec(b"must not commit".to_vec()),
                    Some(update_guard.as_ref()),
                )
                .await
        });
        tokio::time::timeout(Duration::from_secs(10), barrier.wait_until_paused())
            .await
            .expect("the update reaches its commit barrier");
        tokio::time::pause();
        tokio::time::advance(ttl + Duration::from_millis(1)).await;
        assert!(guard.is_lock_lost(), "the parent namespace lease has expired");
        tokio::time::resume();
        barrier.release();
        assert!(update.await.expect("the cleanup task completes").is_err());
        let (after, _) = store
            .get_latest_accessible_object_info_with_idx(RUSTFS_META_BUCKET, object, &ObjectOptions::default())
            .await
            .expect("the original baseline remains readable");
        assert_eq!(after.etag, before.etag, "a lost namespace lease must fence the physical write");
    }

    async fn multipool_delete_test_store(bucket: &str, versioned: bool) -> (Vec<tempfile::TempDir>, Arc<ECStore>) {
        let ctx = Arc::new(crate::runtime::instance::InstanceContext::new());
        let (mut dirs, first_set) = make_local_set_disks_with_ctx(4, 2, Arc::clone(&ctx)).await;
        let (second_dirs, second_set) = make_local_set_disks_with_ctx(4, 2, Arc::clone(&ctx)).await;
        dirs.extend(second_dirs);
        let store = Arc::new(new_prepared_reader_test_store_with_ctx(&[first_set, second_set], ctx).await);
        crate::bucket::metadata_sys::init_bucket_metadata_sys(Arc::clone(&store), Vec::new()).await;
        store
            .handle_make_bucket(
                bucket,
                &MakeBucketOptions {
                    versioning_enabled: versioned,
                    ..Default::default()
                },
            )
            .await
            .expect("create the bucket in both pools");
        (dirs, store)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn recursive_delete_commits_only_planned_versions() {
        let bucket = "recursive-delete-plan";
        let key = "reports/item";
        let (_dirs, store) = multipool_delete_test_store(bucket, true).await;
        let mut versions = Vec::new();
        for value in [1, 2] {
            let written = store
                .put_object(
                    bucket,
                    key,
                    &mut PutObjReader::from_vec(vec![value]),
                    &ObjectOptions {
                        versioned: true,
                        ..Default::default()
                    },
                )
                .await
                .expect("write version");
            versions.push(written.version_id.expect("acknowledged version"));
        }
        let snapshot = Arc::new(
            ReplicationObjectBridge::delete_request_config_in(&store.ctx, bucket)
                .await
                .expect("delete snapshot"),
        );
        for plan in [vec![], vec![(key.to_owned(), versions[0])]] {
            let empty = plan.is_empty();
            store
                .delete_object_with_tier_delete_journal(
                    bucket,
                    "reports",
                    ObjectOptions {
                        versioned: true,
                        delete_prefix: true,
                        recursive_delete_targets: Some(plan.into()),
                        delete_replication_config_snapshot: Some(snapshot.clone()),
                        ..Default::default()
                    },
                )
                .await
                .expect("commit selection");
            let entries = store
                .clone()
                .inner_list_object_versions(bucket, key, None, None, None, 10)
                .await
                .expect("list versions");
            let remaining: HashSet<_> = entries.objects.into_iter().filter_map(|entry| entry.version_id).collect();
            assert!(remaining.contains(&versions[1]));
            assert_eq!(remaining.contains(&versions[0]), empty);
        }
    }

    // rustfs#8746: delete-marker replication confirms the source marker by
    // version before sending; a multi-pool source must not reject that read.
    async fn assert_replication_reads_source_delete_marker(pool_count: usize) {
        let bucket = format!("replication-marker-read-{pool_count}");
        let object = "deleted.bin";
        let ctx = Arc::new(crate::runtime::instance::InstanceContext::new());
        let mut dirs = Vec::new();
        let mut sets = Vec::new();
        for _ in 0..pool_count {
            let (set_dirs, set) = make_local_set_disks_with_ctx(4, 2, Arc::clone(&ctx)).await;
            dirs.extend(set_dirs);
            sets.push(set);
        }
        let store = Arc::new(new_prepared_reader_test_store_with_ctx(&sets, ctx).await);
        crate::bucket::metadata_sys::init_bucket_metadata_sys(Arc::clone(&store), Vec::new()).await;
        store
            .handle_make_bucket(
                &bucket,
                &MakeBucketOptions {
                    versioning_enabled: true,
                    ..Default::default()
                },
            )
            .await
            .expect("create the versioned bucket in every pool");
        let versioned = ObjectOptions {
            versioned: true,
            ..Default::default()
        };
        store
            .put_object(&bucket, object, &mut PutObjReader::from_vec(b"replicated payload".to_vec()), &versioned)
            .await
            .expect("write the version the marker will hide");
        let marker = store
            .delete_object_with_tier_delete_journal(&bucket, object, versioned)
            .await
            .expect("an unversioned DELETE creates a delete marker");
        assert!(marker.delete_marker);
        let marker_version_id = marker.version_id.expect("delete marker version id");

        let read = crate::bucket::replication::read_source_delete_marker(store.as_ref(), &bucket, object, marker_version_id)
            .await
            .unwrap_or_else(|err| panic!("{pool_count}-pool source must return its delete marker: {err:?}"));
        assert!(read.delete_marker);
        assert_eq!(read.version_id, Some(marker_version_id));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn replication_reads_source_delete_marker_on_single_pool() {
        assert_replication_reads_source_delete_marker(1).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn replication_reads_source_delete_marker_on_multi_pool() {
        assert_replication_reads_source_delete_marker(2).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn conditional_batch_delete_set_probes_are_bounded_before_mutation() {
        assert_conditional_set_probe_admission(false).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn conditional_batch_delete_set_probe_error_cancels_pending_probes() {
        assert_conditional_set_probe_admission(true).await;
    }

    async fn assert_conditional_set_probe_admission(reject_first: bool) {
        use crate::storage_api_contracts::object::DeleteObjectCondition;
        let bucket = if reject_first {
            "conditional-capability-set-rejected"
        } else {
            "conditional-capability-set-supported"
        };
        let protected = "protected.bin";
        let ordinary = "ordinary.bin";
        let ctx = Arc::new(crate::runtime::instance::InstanceContext::new());
        let mut dirs = Vec::new();
        let mut sets = Vec::new();
        for _ in 0..17 {
            let (set_dirs, set) = make_local_set_disks_with_ctx(4, 2, Arc::clone(&ctx)).await;
            dirs.extend(set_dirs);
            sets.push(set);
        }
        let store = Arc::new(new_prepared_reader_test_store_with_ctx(&sets, ctx).await);
        crate::bucket::metadata_sys::init_bucket_metadata_sys(Arc::clone(&store), Vec::new()).await;
        store
            .handle_make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("create all pool buckets");
        let protected_before = store.pools[0]
            .put_object(
                bucket,
                protected,
                &mut PutObjReader::from_vec(b"protected data".to_vec()),
                &ObjectOptions::default(),
            )
            .await
            .expect("write conditional target");
        let ordinary_before = store.pools[0]
            .put_object(
                bucket,
                ordinary,
                &mut PutObjReader::from_vec(b"ordinary data".to_vec()),
                &ObjectOptions::default(),
            )
            .await
            .expect("write ordinary control");
        let mut gate = ConditionalCapabilitySetProbeGate::install(bucket, reject_first);
        let delete_store = Arc::clone(&store);
        let condition_etag = protected_before.etag.clone().expect("conditional target ETag");
        let delete = tokio::spawn(async move {
            delete_store
                .handle_delete_objects(
                    bucket,
                    vec![
                        ObjectToDelete {
                            object_name: protected.to_owned(),
                            delete_condition: Some(DeleteObjectCondition::MatchEtag(condition_etag)),
                            ..Default::default()
                        },
                        ObjectToDelete {
                            object_name: ordinary.to_owned(),
                            ..Default::default()
                        },
                    ],
                    ObjectOptions::default(),
                )
                .await
        });
        gate.abort_task = Some(delete.abort_handle());
        gate.wait_started(16).await;
        assert_eq!(gate.state.started.load(Ordering::Acquire), 16, "the seventeenth probe must remain queued");
        assert_eq!(gate.state.active.load(Ordering::Acquire), 16);
        let read_options = ObjectOptions {
            no_lock: true,
            metadata_cache_safe: false,
            suppress_read_repair: true,
            ..Default::default()
        };
        for (key, before) in [(protected, &protected_before), (ordinary, &ordinary_before)] {
            let current = store.pools[0]
                .get_object_info(bucket, key, &read_options)
                .await
                .expect("read disk metadata under the retained outer write lock");
            assert_eq!(current.data_dir, before.data_dir, "pending probes cannot mutate {key}");
            assert_eq!(current.etag, before.etag);
        }
        gate.state.release.add_permits(1);
        if !reject_first {
            gate.wait_started(17).await;
            assert!(!delete.is_finished(), "one successful set cannot bypass still-running capability probes");
            for (key, before) in [(protected, &protected_before), (ordinary, &ordinary_before)] {
                let current = store.pools[0]
                    .get_object_info(bucket, key, &read_options)
                    .await
                    .expect("read metadata while the final set remains paused");
                assert_eq!(current.data_dir, before.data_dir, "all sets must approve before mutating {key}");
                assert_eq!(current.etag, before.etag);
            }
            gate.state.release.add_permits(16);
        }
        let (_, errors) = tokio::time::timeout(Duration::from_secs(30), delete)
            .await
            .expect("capability admission must finish without releasing failed peers")
            .expect("delete task joins");
        assert_eq!(gate.state.max_active.load(Ordering::Acquire), 16, "capability fanout must be bounded");
        assert_eq!(
            gate.state.active.load(Ordering::Acquire),
            0,
            "completed or canceled probes must release their activity"
        );
        assert_eq!(
            gate.state.started.load(Ordering::Acquire),
            if reject_first { 16 } else { 17 },
            "a rejected capability must cancel queued set probes"
        );
        if reject_first {
            assert_eq!(errors[0], Some(StorageError::GuardedDeleteUnsupported));
            let after = store
                .get_object_info(bucket, protected, &ObjectOptions::default())
                .await
                .expect("rejected condition preserves data");
            assert_eq!(after.data_dir, protected_before.data_dir);
            assert_eq!(after.etag, protected_before.etag);
        } else {
            assert!(errors[0].is_none(), "all supported sets authorize conditional deletion: {errors:?}");
            assert!(
                store
                    .get_object_info(bucket, protected, &ObjectOptions::default())
                    .await
                    .err()
                    .is_some_and(|error| is_err_object_not_found(&error))
            );
        }
        assert!(
            errors[1].is_none(),
            "ordinary deletion remains independent of capability admission: {errors:?}"
        );
        assert!(
            store
                .get_object_info(bucket, ordinary, &ObjectOptions::default())
                .await
                .err()
                .is_some_and(|error| is_err_object_not_found(&error))
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn conditional_batch_delete_conflict_preserves_unconditional_same_key_actions() {
        use crate::storage_api_contracts::object::DeleteObjectCondition;
        for delete_current in [false, true] {
            let bucket = if delete_current {
                "conditional-conflict-current"
            } else {
                "conditional-conflict-history"
            };
            let object = "phase-conflict.bin";
            let (_dirs, store) = multipool_version_test_store(bucket).await;
            let options = ObjectOptions {
                versioned: true,
                ..Default::default()
            };
            let history = store.pools[1]
                .put_object(bucket, object, &mut PutObjReader::from_vec(b"history".to_vec()), &options)
                .await
                .expect("write unconditional historical target");
            let current = store.pools[1]
                .put_object(bucket, object, &mut PutObjReader::from_vec(b"admitted".to_vec()), &options)
                .await
                .expect("write admitted current generation");
            CONDITIONAL_DELETE_POST_ADMISSION_OVERWRITE
                .get_or_init(|| std::sync::Mutex::new(HashMap::new()))
                .lock()
                .expect("overwrite injection lock")
                .insert(
                    bucket.to_owned(),
                    ConditionalDeletePostAdmissionOverwrite {
                        pool_idx: 1,
                        object: object.to_owned(),
                        payload: b"replacement".to_vec(),
                        versioned: true,
                    },
                );
            let conditional = ObjectToDelete {
                object_name: object.to_owned(),
                delete_condition: Some(DeleteObjectCondition::MatchEtag(current.etag.clone().expect("current ETag"))),
                ..Default::default()
            };
            let (deleted, errors) = store
                .handle_delete_objects(
                    bucket,
                    vec![
                        conditional.clone(),
                        ObjectToDelete {
                            object_name: object.to_owned(),
                            version_id: if delete_current { None } else { history.version_id },
                            ..Default::default()
                        },
                        conditional,
                    ],
                    options,
                )
                .await;
            assert_eq!(errors[0], Some(StorageError::ConditionalDeleteConflict));
            assert_eq!(errors[2], Some(StorageError::ConditionalDeleteConflict));
            assert!(
                errors[1].is_none(),
                "unconditional action must not inherit the current-object CAS: {errors:?}"
            );
            let versions = store
                .clone()
                .inner_list_object_versions(bucket, object, None, None, None, 10)
                .await
                .expect("list independent transaction results");
            if delete_current {
                let marker = deleted[1]
                    .delete_marker_version_id
                    .expect("ordinary current delete creates its own marker");
                assert_eq!(
                    versions.objects.iter().filter(|entry| entry.delete_marker).count(),
                    1,
                    "a rejected guarded transaction cannot leave or roll back the ordinary marker"
                );
                assert!(
                    versions
                        .objects
                        .iter()
                        .any(|entry| entry.delete_marker && entry.version_id == Some(marker))
                );
            } else {
                assert_eq!(deleted[1].version_id, history.version_id);
                assert!(!versions.objects.iter().any(|entry| entry.version_id == history.version_id));
                assert!(versions.objects.iter().all(|entry| !entry.delete_marker));
                let mut reader = store
                    .handle_get_object_reader(bucket, object, None, HeaderMap::new(), &ObjectOptions::default())
                    .await
                    .expect("replacement survives the failed guarded action");
                let mut body = Vec::new();
                reader
                    .stream
                    .read_to_end(&mut body)
                    .await
                    .expect("read surviving replacement");
                assert_eq!(body, b"replacement");
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn conditional_batch_delete_success_reuses_unconditional_current_alias_once() {
        use crate::storage_api_contracts::object::DeleteObjectCondition;
        for versioned in [false, true] {
            let bucket = if versioned {
                "conditional-alias-marker"
            } else {
                "conditional-alias-plain"
            };
            let object = "phase-alias.bin";
            let (_dirs, store) = multipool_delete_test_store(bucket, versioned).await;
            let options = ObjectOptions {
                versioned,
                ..Default::default()
            };
            let current = store.pools[1]
                .put_object(bucket, object, &mut PutObjReader::from_vec(b"one action".to_vec()), &options)
                .await
                .expect("write current alias target");
            let conditional = ObjectToDelete {
                object_name: object.to_owned(),
                delete_condition: Some(DeleteObjectCondition::MatchEtag(current.etag.clone().expect("current ETag"))),
                ..Default::default()
            };
            let (deleted, errors, accounting) = store
                .handle_delete_objects_with_journal_and_accounting(
                    bucket,
                    vec![
                        ObjectToDelete {
                            object_name: object.to_owned(),
                            ..Default::default()
                        },
                        conditional.clone(),
                        conditional,
                    ],
                    options,
                    None,
                )
                .await;
            assert!(errors.iter().all(Option::is_none), "all aliases succeed: {errors:?}");
            if versioned {
                let marker = deleted[0].delete_marker_version_id.expect("one physical marker");
                assert!(deleted.iter().all(|entry| entry.delete_marker_version_id == Some(marker)));
                let versions = store
                    .clone()
                    .inner_list_object_versions(bucket, object, None, None, None, 10)
                    .await
                    .expect("list reused marker");
                assert_eq!(versions.objects.iter().filter(|entry| entry.delete_marker).count(), 1);
            } else {
                assert!(accounting[0].is_some(), "the first successful input owns the physical accounting");
                assert!(accounting[1..].iter().all(Option::is_none));
                assert!(
                    store
                        .get_object_info(bucket, object, &ObjectOptions::default())
                        .await
                        .err()
                        .is_some_and(|error| is_err_object_not_found(&error))
                );
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn conditional_batch_delete_directory_marker_keeps_synthetic_null_delete_distinct() {
        use crate::storage_api_contracts::object::DeleteObjectCondition;
        let bucket = "conditional-directory-targets";
        let object = "dir/";
        let (_dirs, store) = multipool_version_test_store(bucket).await;
        // Directory PUTs use the null data version even in an enabled bucket.
        let current = store
            .put_object(
                bucket,
                object,
                &mut PutObjReader::from_vec(b"directory payload".to_vec()),
                &ObjectOptions::default(),
            )
            .await
            .expect("write the null directory data version");
        let before = store
            .clone()
            .inner_list_object_versions(bucket, object, None, None, None, 10)
            .await
            .expect("list the null data fixture");
        assert_eq!(before.objects.len(), 1);
        assert!(before.objects[0].version_id.is_none_or(|id| id.is_nil()) && !before.objects[0].delete_marker);
        let (deleted, errors) = store
            .handle_delete_objects(
                bucket,
                vec![
                    ObjectToDelete {
                        object_name: object.to_owned(),
                        delete_condition: Some(DeleteObjectCondition::MatchEtag(current.etag.expect("directory ETag"))),
                        ..Default::default()
                    },
                    ObjectToDelete {
                        object_name: object.to_owned(),
                        version_id: Some(Uuid::nil()),
                        synthetic_version_id: true,
                        ..Default::default()
                    },
                ],
                ObjectOptions {
                    versioned: true,
                    ..Default::default()
                },
            )
            .await;
        assert!(errors.iter().all(Option::is_none), "both distinct targets must succeed: {errors:?}");
        let marker = deleted[0]
            .delete_marker_version_id
            .expect("conditional current delete creates a marker");
        assert!(!marker.is_nil());
        assert!(deleted[0].delete_marker);
        assert!(
            !deleted[1].delete_marker,
            "the synthetic request deletes null data, not the created marker"
        );
        assert_eq!(deleted[1].version_id, Some(Uuid::nil()));
        let after = store
            .clone()
            .inner_list_object_versions(bucket, object, None, None, None, 10)
            .await
            .expect("list both action results");
        assert_eq!(after.objects.len(), 1, "one UUID marker remains and null data must be removed");
        assert!(after.objects[0].delete_marker);
        assert_eq!(after.objects[0].version_id, Some(marker));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn rebalance_delete_defers_orphan_directory_purge_until_all_pools_are_writable() {
        let bucket = "rebalance-orphan-directory";
        let (dirs, store) = multipool_delete_test_store(bucket, false).await;
        let orphan = dirs[0].path().join(bucket).join("ghost");
        tokio::fs::create_dir_all(orphan.join("child"))
            .await
            .expect("create the orphan tree on the source");
        let opts = ObjectOptions {
            version_id: Some(Uuid::nil().to_string()),
            ..Default::default()
        };
        rebalance_source_pool_zero(&store).await;
        let missing = store.delete_object(bucket, "missing", ObjectOptions::default()).await;
        assert!(
            matches!(missing, Err(ref err) if is_err_object_not_found(err)),
            "ordinary absence remains idempotent: {missing:?}"
        );
        let error = store
            .delete_object(bucket, "ghost/", opts.clone())
            .await
            .expect_err("a skipped orphan purge must be retryable");
        assert_eq!(error, StorageError::SlowDown);
        assert!(orphan.is_dir());
        *store.rebalance_meta.write().await = None;
        store
            .delete_object(bucket, "ghost/", opts)
            .await
            .expect("retry can now purge every pool");
        assert!(!orphan.exists());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn rebalance_delete_requires_source_absence_quorum_before_target_mutation() {
        let (_dirs, store) = multipool_delete_test_store("rebalance-delete-absence", false).await;
        // Isolate the source metadata quorum from bucket-config reads.
        let bucket = RUSTFS_META_BUCKET;
        let key = "rebalance-absence.bin";
        let opts = ObjectOptions {
            delete_replication_config_snapshot: Some(Arc::new(DeleteReplicationConfigSnapshot::default())),
            ..Default::default()
        };
        let before = store.pools[1]
            .put_object(bucket, key, &mut PutObjReader::from_vec(vec![1; 4097]), &opts)
            .await
            .expect("seed a target-only object");
        rebalance_source_pool_zero(&store).await;
        let source = &store.pools[0].disk_set[0];
        let healthy = source.disks.read().await.clone();
        source.disks.write().await[1..].fill(None);
        let single = store.delete_object(bucket, key, opts.clone()).await;
        let (deleted, errors) = store
            .delete_objects(
                bucket,
                vec![ObjectToDelete {
                    object_name: key.to_owned(),
                    ..Default::default()
                }],
                opts.clone(),
            )
            .await;
        *source.disks.write().await = healthy;
        assert_eq!(
            single.expect_err("one disk cannot establish source absence"),
            StorageError::ErasureWriteQuorum
        );
        assert_eq!(errors, vec![Some(StorageError::ErasureWriteQuorum)]);
        assert!(!deleted[0].found);
        let after = store.pools[1]
            .get_object_info(bucket, key, &opts)
            .await
            .expect("target survives both failures");
        assert_eq!(after.data_dir, before.data_dir);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn batch_delete_returns_slow_down_when_marker_owner_starts_rebalancing_after_routing() {
        let bucket = "rebalance-marker-routing";
        let (_dirs, store) = multipool_version_test_store(bucket).await;
        let opts = ObjectOptions {
            versioned: true,
            ..Default::default()
        };
        let keys = ["source.bin", "control.bin"];
        let mut objects = Vec::new();
        for (pool, key) in store.pools.iter().zip(keys) {
            pool.put_object(bucket, key, &mut PutObjReader::from_vec(b"payload".to_vec()), &opts)
                .await
                .expect("seed one version on each marker owner");
            objects.push(ObjectToDelete {
                object_name: key.to_owned(),
                ..Default::default()
            });
        }

        // Marker routing precedes capacity admission. Hold pool.bin until the batch
        // owns the save gate for reading and is waiting on this namespace writer.
        let lock = store.pools[0]
            .new_ns_lock(RUSTFS_META_BUCKET, crate::core::pools::POOL_META_NAME)
            .await
            .expect("pool metadata namespace");
        let writer = lock
            .get_write_lock(get_lock_acquire_timeout())
            .await
            .expect("block marker dispatch");
        let mut delete = Box::pin(store.handle_delete_objects_with_journal_and_accounting(bucket, objects, opts, None));
        tokio::time::timeout(
            Duration::from_secs(30),
            std::future::poll_fn(|cx| {
                assert!(delete.as_mut().poll(cx).is_pending(), "markers must wait for capacity admission");
                if store.pool_meta_save_gate.try_write().is_err() {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            }),
        )
        .await
        .expect("batch must reach capacity admission");
        rebalance_source_pool_zero(&store).await;
        drop(writer);

        let (deleted, errors, accounting) = delete.await;
        assert_eq!(errors, vec![Some(StorageError::SlowDown), None]);
        assert_eq!(deleted[0].object_name, keys[0]);
        assert!(!deleted[0].delete_marker && accounting[0].is_none());
        assert!(deleted[1].delete_marker && deleted[1].delete_marker_version_id.is_some());
        let original = pool_object_versions(&store.pools[0], bucket, keys[0]).await;
        assert_eq!(original.len(), 1);
        assert!(!original[0].delete_marker);
        assert!(pool_object_versions(&store.pools[1], bucket, keys[0]).await.is_empty());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn conditional_batch_delete_freezes_routes_when_rebalance_starts_after_admission() {
        use crate::storage_api_contracts::object::DeleteObjectCondition;
        for versioned in [false, true] {
            let bucket = if versioned {
                "conditional-route-versioned"
            } else {
                "conditional-route-plain"
            };
            let object = "conditional-routed.bin";
            let ordinary = "ordinary-routed.bin";
            let ctx = Arc::new(crate::runtime::instance::InstanceContext::new());
            let (mut dirs, first_set) = make_local_set_disks_with_ctx(4, 2, Arc::clone(&ctx)).await;
            let (second_dirs, second_set) = make_local_set_disks_with_ctx(4, 2, Arc::clone(&ctx)).await;
            dirs.extend(second_dirs);
            let store = Arc::new(new_prepared_reader_test_store_with_ctx(&[first_set, second_set], ctx).await);
            crate::bucket::metadata_sys::init_bucket_metadata_sys(Arc::clone(&store), Vec::new()).await;
            store
                .handle_make_bucket(
                    bucket,
                    &MakeBucketOptions {
                        versioning_enabled: versioned,
                        ..Default::default()
                    },
                )
                .await
                .expect("create bucket in both pools");
            let options = ObjectOptions {
                versioned,
                ..Default::default()
            };
            store.pools[0]
                .put_object(bucket, object, &mut PutObjReader::from_vec(b"old".to_vec()), &options)
                .await
                .expect("write an older copy to the other pool");
            let current = store.pools[1]
                .put_object(bucket, object, &mut PutObjReader::from_vec(b"current".to_vec()), &options)
                .await
                .expect("write the current copy to the future rebalance pool");
            let ordinary_before = store.pools[1]
                .put_object(bucket, ordinary, &mut PutObjReader::from_vec(b"ordinary".to_vec()), &options)
                .await
                .expect("write the unconditional control key to the same pool");
            CONDITIONAL_DELETE_POST_ADMISSION_REBALANCE
                .get_or_init(|| std::sync::Mutex::new(HashMap::new()))
                .lock()
                .expect("rebalance injection lock")
                .insert(bucket.to_owned(), 1);
            let (deleted, errors) = store
                .handle_delete_objects(
                    bucket,
                    vec![
                        ObjectToDelete {
                            object_name: object.to_owned(),
                            delete_condition: Some(DeleteObjectCondition::MatchEtag(current.etag.clone().expect("current ETag"))),
                            ..Default::default()
                        },
                        ObjectToDelete {
                            object_name: ordinary.to_owned(),
                            version_id: ordinary_before.version_id,
                            ..Default::default()
                        },
                    ],
                    options,
                )
                .await;
            assert!(
                store.is_pool_rebalancing(1).await,
                "rebalance must have started in the admission-to-dispatch window"
            );
            assert!(errors[0].is_none(), "the frozen conditional action must commit: {errors:?}");
            assert_eq!(errors[1], Some(StorageError::SlowDown), "the ordinary key was never admitted");
            *store.rebalance_meta.write().await = None;
            let ordinary_after = store.pools[1]
                .get_object_info(bucket, ordinary, &ObjectOptions::default())
                .await
                .expect("the rejected ordinary key must remain intact on the source");
            assert_eq!(ordinary_after.data_dir, ordinary_before.data_dir);
            if versioned {
                let marker = deleted[0].delete_marker_version_id.expect("conditional marker result");
                for pool in &store.pools {
                    let versions = pool_object_versions(pool, bucket, object).await;
                    assert_eq!(
                        versions
                            .iter()
                            .any(|entry| entry.delete_marker && entry.version_id == Some(marker)),
                        pool.pool_idx == 1,
                        "the marker must stay with the admitted current owner"
                    );
                }
            } else {
                for pool in &store.pools {
                    assert!(
                        pool.get_object_info(bucket, object, &ObjectOptions::default())
                            .await
                            .err()
                            .is_some_and(|error| is_err_object_not_found(&error)),
                        "the current copy and stale copy must both be deleted"
                    );
                }
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn conditional_batch_delete_mixed_duplicates_preserve_historical_actions() {
        use crate::storage_api_contracts::object::DeleteObjectCondition;
        let bucket = "conditional-batch-duplicates";
        let object = "conditional-history.bin";
        let (_dirs, store) = multipool_version_test_store(bucket).await;
        let options = ObjectOptions {
            versioned: true,
            ..Default::default()
        };
        let old = store.pools[0]
            .put_object(bucket, object, &mut PutObjReader::from_vec(b"old".to_vec()), &options)
            .await
            .expect("write older pool-local copy");
        let current = store.pools[1]
            .put_object(bucket, object, &mut PutObjReader::from_vec(b"new".to_vec()), &options)
            .await
            .expect("write current pool-local copy");
        let mut objects = vec![ObjectToDelete {
            object_name: object.to_owned(),
            delete_condition: Some(DeleteObjectCondition::MatchEtag(old.etag.clone().expect("old etag"))),
            ..Default::default()
        }];
        objects.extend((0..997).map(|_| ObjectToDelete {
            object_name: object.to_owned(),
            delete_condition: Some(DeleteObjectCondition::MatchEtag(current.etag.clone().expect("current etag"))),
            ..Default::default()
        }));
        objects.push(ObjectToDelete {
            object_name: object.to_owned(),
            version_id: old.version_id,
            ..Default::default()
        });
        objects.push(ObjectToDelete {
            object_name: "missing".to_owned(),
            delete_condition: Some(DeleteObjectCondition::Exists),
            ..Default::default()
        });
        let calls = disk_call_counters::observe(object);
        let (deleted, errors, accounting) = store
            .handle_delete_objects_with_journal_and_accounting(bucket, objects, options, None)
            .await;
        assert!(
            calls.total(disk_call_counters::KIND_READ_VERSION) <= 64,
            "997 identical conditions must share one metadata snapshot and mutation plan"
        );
        assert_eq!(errors[0], Some(StorageError::PreconditionFailed));
        assert!(
            errors[1..=998].iter().all(Option::is_none),
            "accepted conditions and historical delete: {errors:?}"
        );
        assert!(errors[999].as_ref().is_some_and(is_err_object_not_found));
        let marker_id = deleted[1].delete_marker_version_id.expect("one created marker");
        assert!(
            deleted[1..=997]
                .iter()
                .all(|entry| entry.delete_marker && entry.delete_marker_version_id == Some(marker_id))
        );
        assert!(
            accounting[2..=997].iter().all(Option::is_none),
            "duplicate actions cannot duplicate accounting"
        );
        let versions = store
            .clone()
            .inner_list_object_versions(bucket, object, None, None, None, 10)
            .await
            .expect("list remaining versions");
        assert_eq!(versions.objects.len(), 2, "one marker and the current data version must remain");
        assert!(
            versions
                .objects
                .iter()
                .any(|entry| entry.version_id == current.version_id && !entry.delete_marker)
        );
        assert!(
            versions
                .objects
                .iter()
                .any(|entry| entry.version_id == Some(marker_id) && entry.delete_marker)
        );
        assert!(!versions.objects.iter().any(|entry| entry.version_id == old.version_id));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn batch_delete_rejects_dot_segments_and_keeps_valid_result_positions() {
        let bucket = "batch-delete-key-validation";
        let (_dirs, store) = multipool_version_test_store(bucket).await;
        let options = ObjectOptions {
            versioned: true,
            ..Default::default()
        };
        let victim = store
            .put_object(bucket, "victim/object", &mut PutObjReader::from_vec(b"victim".to_vec()), &options)
            .await
            .expect("write protected-prefix control object");
        store
            .put_object(bucket, "allowed/object", &mut PutObjReader::from_vec(b"allowed".to_vec()), &options)
            .await
            .expect("write valid deletion control object");
        let keys = [
            "allowed/../victim/object",
            "allowed/object",
            "a/./b",
            "../other-bucket/object",
        ];
        let objects = keys
            .iter()
            .map(|key| ObjectToDelete {
                object_name: (*key).to_owned(),
                ..Default::default()
            })
            .collect();
        let (deleted, errors) = store.handle_delete_objects(bucket, objects, options).await;
        assert_eq!(deleted.len(), keys.len());
        assert_eq!(errors.len(), keys.len());
        for index in [0, 2, 3] {
            assert!(
                matches!(&errors[index], Some(StorageError::ObjectNameInvalid(_, _))),
                "invalid key {}: {:?}",
                keys[index],
                errors[index]
            );
            assert!(!deleted[index].delete_marker);
        }
        assert!(errors[1].is_none(), "valid deletion must still succeed: {:?}", errors[1]);
        assert!(deleted[1].delete_marker);
        assert_eq!(deleted[1].object_name, "allowed/object");
        let after = store
            .get_object_info(bucket, "victim/object", &ObjectOptions::default())
            .await
            .expect("the resolved victim path must remain visible");
        assert_eq!(after.version_id, victim.version_id);
        assert_eq!(after.etag, victim.etag);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn retired_marker_converges_after_bucket_recreation_on_sixteen_disks() {
        let bucket = "retired-marker-c11";
        let object = "marker.bin";
        let ctx = Arc::new(crate::runtime::instance::InstanceContext::new());
        let (dirs, original) = make_local_set_disks_with_ctx(16, 4, ctx.clone()).await;
        let store = Arc::new(new_prepared_reader_test_store_with_ctx(&[original], ctx).await);
        crate::bucket::metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let create = MakeBucketOptions {
            versioning_enabled: true,
            ..Default::default()
        };
        store.handle_make_bucket(bucket, &create).await.expect("create old bucket");
        let old_incarnation = store.bucket_incarnation_id_from_disk(bucket).await.expect("old identity");
        let mut historical = Vec::new();
        for value in 1..=3 {
            historical.push(
                store
                    .put_object(
                        bucket,
                        "history.bin",
                        &mut PutObjReader::from_vec(vec![value; 4097]),
                        &ObjectOptions {
                            versioned: true,
                            ..Default::default()
                        },
                    )
                    .await
                    .expect("write old version")
                    .version_id
                    .unwrap(),
            );
        }
        let marker = store
            .delete_object(
                bucket,
                object,
                ObjectOptions {
                    versioned: true,
                    ..Default::default()
                },
            )
            .await
            .expect("create old marker")
            .version_id
            .expect("explicit marker version");
        assert!(
            store
                .handle_delete_bucket(bucket, &crate::storage_api_contracts::bucket::DeleteBucketOptions::default())
                .await
                .is_err()
        );
        assert!(
            !crate::bucket::retirement::is_retired(store.clone(), bucket, old_incarnation)
                .await
                .unwrap(),
            "failed bucket deletion cannot publish retirement"
        );
        let set = &store.pools[0].disk_set[0];
        let before = set.disks.read().await.clone();
        for disk in before.iter().flatten() {
            let info = disk
                .read_version("", bucket, object, &marker.to_string(), &crate::disk::ReadOptions::default())
                .await
                .expect("read original marker");
            assert_eq!(info.delete_marker_incarnation(), Some(old_incarnation));
        }
        // Save each stale member's inline versions before converging the old
        // bucket's delete receipts, then reintroduce them after recreation.
        let mut stale_metadata = Vec::new();
        for disk in before.iter().skip(12).flatten() {
            for version in &historical {
                let info = disk
                    .read_version(
                        "",
                        bucket,
                        "history.bin",
                        &version.to_string(),
                        &crate::disk::ReadOptions {
                            read_data: true,
                            ..Default::default()
                        },
                    )
                    .await
                    .expect("read stale inline data version");
                assert!(info.inline_data() && info.data.is_some(), "fixture payload must be preserved in xl.meta");
            }
            stale_metadata.push((
                disk.read_all(bucket, "history.bin/xl.meta").await.unwrap(),
                disk.read_all(bucket, &format!("{object}/xl.meta")).await.unwrap(),
            ));
        }
        for disk in before.iter().skip(12).flatten() {
            let crate::disk::Disk::Local(local) = disk.as_ref() else {
                panic!("fixture must provide a local disk");
            };
            local.stop_monitoring().await;
            disk.force_offline_for_test();
        }
        for version in historical {
            store
                .delete_object(
                    bucket,
                    "history.bin",
                    ObjectOptions {
                        versioned: true,
                        version_id: Some(version.to_string()),
                        ..Default::default()
                    },
                )
                .await
                .expect("delete exact old data version with four drives offline");
        }
        store
            .delete_object(
                bucket,
                object,
                ObjectOptions {
                    versioned: true,
                    version_id: Some(marker.to_string()),
                    ..Default::default()
                },
            )
            .await
            .expect("delete exact old marker with four drives offline");
        let pending = store
            .handle_delete_bucket(bucket, &crate::storage_api_contracts::bucket::DeleteBucketOptions::default())
            .await
            .expect_err("offline participants require retained delete receipts");
        assert!(matches!(
            pending,
            StorageError::BucketNotEmpty(_) | StorageError::BucketNotEmptyWithDetails { .. }
        ));
        assert!(
            !crate::bucket::retirement::is_retired(store.clone(), bucket, old_incarnation)
                .await
                .unwrap()
        );
        for disk in before.iter().skip(12).flatten() {
            disk.reset_health_for_store_init_retry();
        }
        store
            .recover_delete_transactions_at_incarnation(
                bucket,
                None,
                Some(old_incarnation),
                &rustfs_heal_contracts::heal_channel::HealOpts::default(),
            )
            .await
            .expect("converge old bucket deletes on all participants");
        store
            .handle_delete_bucket(bucket, &crate::storage_api_contracts::bucket::DeleteBucketOptions::default())
            .await
            .expect("delete empty old bucket");
        assert!(
            crate::bucket::retirement::is_retired(store.clone(), bucket, old_incarnation)
                .await
                .expect("durable retirement")
        );
        for disk in before.iter().skip(12).flatten() {
            disk.force_offline_for_test();
        }
        store
            .handle_make_bucket(bucket, &create)
            .await
            .expect("recreate same bucket name");
        let current = store.bucket_incarnation_id_from_disk(bucket).await.expect("new identity");
        assert_ne!(old_incarnation, current);
        let mut new_versions = Vec::new();
        for (key, payload) in [
            (object, b"new generation reused key".as_slice()),
            ("new.bin", b"new generation control".as_slice()),
        ] {
            let info = store
                .put_object(
                    bucket,
                    key,
                    &mut PutObjReader::from_vec(payload.to_vec()),
                    &ObjectOptions {
                        versioned: true,
                        ..Default::default()
                    },
                )
                .await
                .expect("write new generation");
            new_versions.push((key, info.version_id.unwrap(), payload));
        }
        for (slot, (history, marker)) in (12..16).zip(stale_metadata) {
            for (key, bytes) in [("history.bin", history), (object, marker)] {
                let root = dirs[slot].path().join(bucket).join(key);
                tokio::fs::create_dir_all(&root).await.unwrap();
                tokio::fs::write(root.join("xl.meta"), bytes).await.unwrap();
            }
        }
        for disk in before.iter().skip(12).flatten() {
            disk.reset_health_for_store_init_retry();
        }
        let heal = rustfs_heal_contracts::heal_channel::HealOpts {
            remove: true,
            scan_mode: rustfs_heal_contracts::heal_channel::HealScanMode::Deep,
            ..Default::default()
        };
        let observed = store
            .clone()
            .inner_list_object_versions(bucket, "", None, None, None, 100)
            .await
            .expect("list after rejoin");
        assert_eq!(observed.objects.len(), 2, "stale marker must not contaminate listing");
        assert!(observed.objects.iter().all(|info| !info.delete_marker));
        for (key, version, _) in &new_versions {
            let repaired = store
                .heal_object_with_proof(bucket, key, &version.to_string(), &heal)
                .await
                .expect("heal new generation");
            assert!(repaired.error.is_none(), "new version heal: {:?}", repaired.error);
        }
        let no_remove = store
            .heal_object_with_proof(
                bucket,
                object,
                &marker.to_string(),
                &rustfs_heal_contracts::heal_channel::HealOpts { remove: false, ..heal },
            )
            .await
            .expect("inspect marker without removal");
        assert!(no_remove.error.as_ref().is_some_and(Error::is_retired_marker_deferred));
        assert!(no_remove.absence.is_none());
        let dry = store
            .heal_object_with_proof(
                bucket,
                object,
                &marker.to_string(),
                &rustfs_heal_contracts::heal_channel::HealOpts { dry_run: true, ..heal },
            )
            .await
            .expect("dry run");
        assert!(dry.absence.is_none());
        for disk in before.iter().skip(12).flatten() {
            assert!(
                disk.read_version("", bucket, object, &marker.to_string(), &crate::disk::ReadOptions::default())
                    .await
                    .is_ok()
            );
        }
        let original_marker = before[12]
            .as_ref()
            .unwrap()
            .read_version("", bucket, object, &marker.to_string(), &crate::disk::ReadOptions::default())
            .await
            .unwrap();
        for stamp in [None, Some(current), Some(Uuid::new_v4())] {
            for disk in before.iter().skip(12).flatten() {
                let mut changed = original_marker.clone();
                changed.metadata.clear();
                if let Some(stamp) = stamp {
                    changed.set_delete_marker_incarnation(stamp);
                }
                disk.write_metadata("", bucket, object, changed).await.unwrap();
            }
            let unresolved = store
                .heal_object_with_proof(bucket, object, &marker.to_string(), &heal)
                .await
                .unwrap();
            assert!(
                unresolved.error.as_ref().is_some_and(Error::is_retired_marker_deferred),
                "legacy/current/unproven markers must be deferred: {:?}",
                unresolved.error
            );
            assert!(unresolved.absence.is_none());
            for disk in before.iter().skip(12).flatten() {
                assert!(
                    disk.read_version("", bucket, object, &marker.to_string(), &crate::disk::ReadOptions::default())
                        .await
                        .is_ok()
                );
                disk.write_metadata("", bucket, object, original_marker.clone())
                    .await
                    .unwrap();
            }
        }
        let offline = before[15].as_ref().expect("cleanup target must exist");
        offline.force_offline_for_test();
        let incomplete = store
            .heal_object_with_proof(bucket, object, &marker.to_string(), &heal)
            .await
            .unwrap();
        assert!(incomplete.error.as_ref().is_some_and(Error::is_retired_marker_deferred));
        assert!(incomplete.absence.is_none(), "offline targets cannot be omitted from a cleanup receipt");
        offline.reset_health_for_store_init_retry();
        let failure =
            crate::set_disk::DanglingDeleteFailure::install(bucket, object, 15, crate::disk::error::DiskError::FaultyDisk);
        let partial = store
            .heal_object_with_proof(bucket, object, &marker.to_string(), &heal)
            .await
            .unwrap();
        assert!(partial.error.as_ref().is_some_and(Error::is_retired_marker_deferred));
        assert!(
            partial.absence.is_none(),
            "fifteen successful/absent disks cannot hide one remaining marker"
        );
        assert!(
            before[15]
                .as_ref()
                .unwrap()
                .read_version("", bucket, object, &marker.to_string(), &crate::disk::ReadOptions::default())
                .await
                .is_ok()
        );
        drop(failure);
        let cleaned = store
            .heal_object_at_incarnation(bucket, object, &marker.to_string(), current, &heal)
            .await
            .expect("cleanup retired marker");
        assert!(cleaned.error.is_none(), "cleanup error: {:?}", cleaned.error);
        let proof = cleaned.absence.expect("complete cleanup receipt");
        assert!(proof.removed);
        assert_eq!(proof.bucket_incarnation_id, current);
        for disk in before.iter().flatten() {
            assert!(matches!(
                disk.read_version("", bucket, object, &marker.to_string(), &crate::disk::ReadOptions::default())
                    .await,
                Err(crate::disk::error::DiskError::FileVersionNotFound | crate::disk::error::DiskError::FileNotFound)
            ));
        }
        let replay = store
            .heal_object_with_proof(bucket, object, &marker.to_string(), &heal)
            .await
            .expect("idempotent replay");
        assert!(replay.error.is_none());
        assert!(!replay.absence.expect("authoritative absence receipt").removed);
        for (key, version, payload) in new_versions {
            let mut reader = store
                .handle_get_object_reader(
                    bucket,
                    key,
                    None,
                    HeaderMap::new(),
                    &ObjectOptions {
                        version_id: Some(version.to_string()),
                        ..Default::default()
                    },
                )
                .await
                .expect("new generation still readable");
            let mut actual = Vec::new();
            reader.stream.read_to_end(&mut actual).await.expect("read new bytes");
            assert_eq!(actual, payload);
        }
        assert_eq!(dirs.len(), 16);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn current_marker_delete_ack_removes_stale_rejoined_copy() {
        let bucket = "current-marker-stale-rejoin";
        let object = "marker.bin";
        let ctx = Arc::new(crate::runtime::instance::InstanceContext::new());
        let (_dirs, original) = make_local_set_disks_with_ctx(16, 4, ctx.clone()).await;
        let store = Arc::new(new_prepared_reader_test_store_with_ctx(&[original], ctx).await);
        crate::bucket::metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        store
            .handle_make_bucket(
                bucket,
                &MakeBucketOptions {
                    versioning_enabled: true,
                    ..Default::default()
                },
            )
            .await
            .expect("create versioned bucket");
        let mut history = Vec::new();
        for value in 1..=3_u8 {
            let payload = vec![value; 4097];
            let version = store
                .put_object(
                    bucket,
                    object,
                    &mut PutObjReader::from_vec(payload.clone()),
                    &ObjectOptions {
                        versioned: true,
                        ..Default::default()
                    },
                )
                .await
                .expect("write the historical data versions")
                .version_id
                .expect("historical version must have an explicit identity");
            history.push((version, payload));
        }
        let marker = store
            .delete_object(
                bucket,
                object,
                ObjectOptions {
                    versioned: true,
                    ..Default::default()
                },
            )
            .await
            .expect("create current marker")
            .version_id
            .expect("marker has explicit version");
        let current = store
            .bucket_incarnation_id_from_disk(bucket)
            .await
            .expect("bucket incarnation");
        let set = &store.pools[0].disk_set[0];
        let before = set.disks.read().await.clone();
        // Keep the handles attached so reconnect probes inherit the forced
        // outage instead of recreating healthy handles for these local paths.
        for disk in before.iter().skip(12).flatten() {
            disk.close().await.expect("stop stale member health monitoring");
            disk.force_offline_for_test();
        }
        set.connect_disks().await;
        store
            .delete_object(
                bucket,
                object,
                ObjectOptions {
                    versioned: true,
                    version_id: Some(marker.to_string()),
                    ..Default::default()
                },
            )
            .await
            .expect("acknowledged delete should remove the marker from the online quorum");
        for disk in before.iter().take(12).flatten() {
            assert!(matches!(
                disk.read_version("", bucket, object, &marker.to_string(), &crate::disk::ReadOptions::default())
                    .await,
                Err(crate::disk::error::DiskError::FileVersionNotFound | crate::disk::error::DiskError::FileNotFound)
            ));
        }
        for disk in before.iter().skip(12).flatten() {
            assert_eq!(disk.runtime_state(), crate::disk::health_state::RuntimeDriveHealthState::Offline);
            disk.reset_health_for_store_init_retry();
            assert!(
                disk.read_version("", bucket, object, &marker.to_string(), &crate::disk::ReadOptions::default())
                    .await
                    .is_ok(),
                "offline member must retain the stale current marker"
            );
        }
        let healed = store
            .heal_object_at_incarnation(
                bucket,
                object,
                &marker.to_string(),
                current,
                &rustfs_heal_contracts::heal_channel::HealOpts {
                    remove: true,
                    scan_mode: rustfs_heal_contracts::heal_channel::HealScanMode::Deep,
                    ..Default::default()
                },
            )
            .await
            .expect("stale current marker heal should complete");
        assert!(healed.error.is_none(), "stale current marker heal: {:?}", healed.error);
        assert!(healed.absence.as_ref().is_some_and(|proof| proof.removed));
        for disk in before.iter().flatten() {
            assert!(matches!(
                disk.read_version("", bucket, object, &marker.to_string(), &crate::disk::ReadOptions::default())
                    .await,
                Err(crate::disk::error::DiskError::FileVersionNotFound | crate::disk::error::DiskError::FileNotFound)
            ));
        }
        let replay = store
            .heal_object_at_incarnation(
                bucket,
                object,
                &marker.to_string(),
                current,
                &rustfs_heal_contracts::heal_channel::HealOpts {
                    remove: true,
                    scan_mode: rustfs_heal_contracts::heal_channel::HealScanMode::Deep,
                    ..Default::default()
                },
            )
            .await
            .expect("replay the exact removed marker identity");
        assert!(replay.error.is_none(), "exact marker replay: {:?}", replay.error);
        let absence = replay.absence.expect("exact replay must prove authoritative absence");
        assert!(!absence.removed, "replay must not claim another physical repair");
        assert_eq!(absence.bucket_incarnation_id, current);
        assert_eq!(absence.version_id, marker.to_string());
        let listed = store
            .clone()
            .inner_list_object_versions(bucket, "", None, None, None, 100)
            .await
            .expect("list surviving versions after marker cleanup");
        assert_eq!(listed.objects.len(), history.len(), "an absent marker is not enumerable in a new walk");
        assert!(listed.objects.iter().all(|info| !info.delete_marker));
        for (version, expected) in history {
            assert!(listed.objects.iter().any(|info| info.version_id == Some(version)));
            let mut reader = store
                .handle_get_object_reader(
                    bucket,
                    object,
                    None,
                    HeaderMap::new(),
                    &ObjectOptions {
                        version_id: Some(version.to_string()),
                        ..Default::default()
                    },
                )
                .await
                .expect("historical data must remain readable after cleanup and replay");
            let mut actual = Vec::new();
            reader
                .stream
                .read_to_end(&mut actual)
                .await
                .expect("read all historical bytes");
            assert_eq!(actual, expected);
        }
    }

    #[tokio::test]
    async fn multipool_delete_marker_stays_with_existing_versions() {
        let bucket = "multipool-marker-routing";
        let object = "history.bin";
        let (_dirs, store) = multipool_version_test_store(bucket).await;

        let mut expected_versions = Vec::new();
        for value in 1..=3_u8 {
            let written = store.pools[1]
                .put_object(
                    bucket,
                    object,
                    &mut PutObjReader::from_vec(vec![value; 4097]),
                    &ObjectOptions {
                        versioned: true,
                        user_defined: HashMap::from([
                            (rustfs_utils::http::AMZ_OBJECT_TAGGING.to_string(), format!("generation={value}")),
                            ("x-amz-meta-generation".to_string(), value.to_string()),
                        ]),
                        ..Default::default()
                    },
                )
                .await
                .expect("write a historical version deterministically to pool 1");
            expected_versions.push(written.version_id.expect("versioned PUT must acknowledge a UUID"));
        }
        let marker = store
            .delete_object(
                bucket,
                object,
                ObjectOptions {
                    versioned: true,
                    ..Default::default()
                },
            )
            .await
            .expect("delete the current version");
        assert!(marker.delete_marker);
        let marker_id = marker.version_id.expect("DELETE must acknowledge a marker UUID");
        assert!(!expected_versions.contains(&marker_id));

        let local = pool_object_versions(&store.pools[1], bucket, object).await;
        assert_eq!(local.len(), 4, "the marker must be committed beside the three existing versions");
        assert_eq!(local[0].version_id, Some(marker_id));
        assert!(local[0].delete_marker && local[0].is_latest);
        let versions = store
            .clone()
            .inner_list_object_versions(bucket, object, None, None, None, 10)
            .await
            .expect("list all pools");
        assert_eq!(versions.objects.len(), 4);
        assert_eq!(versions.objects.iter().filter(|version| version.is_latest).count(), 1);
        for (index, version_id) in expected_versions.iter().copied().enumerate() {
            assert!(
                versions
                    .objects
                    .iter()
                    .any(|version| version.version_id == Some(version_id) && !version.is_latest)
            );
            let mut reader = store
                .handle_get_object_reader(
                    bucket,
                    object,
                    None,
                    HeaderMap::new(),
                    &ObjectOptions {
                        version_id: Some(version_id.to_string()),
                        ..Default::default()
                    },
                )
                .await
                .expect("historical version should remain readable");
            let mut payload = Vec::new();
            reader
                .stream
                .read_to_end(&mut payload)
                .await
                .expect("read all historical bytes");
            let value = u8::try_from(index + 1).expect("fixture generation fits u8");
            assert_eq!(payload, vec![value; 4097]);
            let listed = versions
                .objects
                .iter()
                .find(|version| version.version_id == Some(version_id))
                .expect("listed historical version");
            assert_eq!(listed.user_tags.as_str(), format!("generation={value}"));
            assert_eq!(listed.user_defined.get("x-amz-meta-generation"), Some(&value.to_string()));
        }

        let repeated = store
            .delete_object(
                bucket,
                object,
                ObjectOptions {
                    versioned: true,
                    ..Default::default()
                },
            )
            .await
            .expect("repeat simple DELETE");
        assert!(repeated.delete_marker);
        assert_ne!(
            repeated.version_id,
            Some(marker_id),
            "each enabled-versioning DELETE creates a new marker"
        );
        store
            .delete_object(
                bucket,
                object,
                ObjectOptions {
                    versioned: true,
                    version_id: repeated.version_id.map(|id| id.to_string()),
                    ..Default::default()
                },
            )
            .await
            .expect("remove the newest marker by identity");
        store
            .delete_object(
                bucket,
                object,
                ObjectOptions {
                    versioned: true,
                    version_id: Some(marker_id.to_string()),
                    ..Default::default()
                },
            )
            .await
            .expect("remove the original marker by identity");
        let current = store
            .get_object_info(bucket, object, &ObjectOptions::default())
            .await
            .expect("previous version becomes current");
        assert_eq!(current.version_id, expected_versions.last().copied());
        assert!(!current.delete_marker);
    }

    #[tokio::test]
    async fn multipool_existing_split_history_lists_and_paginates_without_metadata_writes() {
        for marker_pool in 0..2 {
            let bucket = format!("multipool-split-history-{marker_pool}");
            let object = "history.bin";
            let (dirs, store) = multipool_version_test_store(&bucket).await;
            let mut expected = Vec::new();
            for value in 1..=3_u8 {
                let version = store.pools[1 - marker_pool]
                    .put_object(
                        &bucket,
                        object,
                        &mut PutObjReader::from_vec(vec![value; 4097]),
                        &ObjectOptions {
                            versioned: true,
                            ..Default::default()
                        },
                    )
                    .await
                    .expect("seed history through the owning pool's normal write path");
                expected.push(version.version_id);
            }
            let marker = store.pools[marker_pool]
                .delete_object(
                    &bucket,
                    object,
                    ObjectOptions {
                        versioned: true,
                        ..Default::default()
                    },
                )
                .await
                .expect("reproduce the previously committed split marker with a normal pool DELETE");
            assert!(marker.delete_marker);
            expected.push(marker.version_id);
            expected.reverse();
            let mut before = Vec::new();
            for dir in &dirs {
                before.push(
                    tokio::fs::read(dir.path().join(&bucket).join(object).join("xl.meta"))
                        .await
                        .expect("snapshot persisted version metadata"),
                );
            }
            for max_keys in [1, 2, 4, 10] {
                let mut key_marker = None;
                let mut version_marker = None;
                let mut listed = Vec::new();
                let mut completed = false;
                for _ in 0..6 {
                    let page = store
                        .clone()
                        .inner_list_object_versions(&bucket, object, key_marker.clone(), version_marker.clone(), None, max_keys)
                        .await
                        .expect("read a complete merged version page");
                    listed.extend(page.objects);
                    if !page.is_truncated {
                        completed = true;
                        break;
                    }
                    assert_ne!(
                        (&page.next_marker, &page.next_version_idmarker),
                        (&key_marker, &version_marker),
                        "version cursor must advance"
                    );
                    key_marker = page.next_marker;
                    version_marker = page.next_version_idmarker;
                }
                assert!(completed, "pagination must terminate");
                assert_eq!(listed.iter().map(|version| version.version_id).collect::<Vec<_>>(), expected);
                assert!(listed[0].delete_marker && listed[0].is_latest);
                assert!(listed[1..].iter().all(|version| !version.delete_marker && !version.is_latest));
            }
            let visible = store
                .clone()
                .list_objects_generic(&bucket, "", None, None, 10, false)
                .await
                .expect("list current objects");
            assert!(visible.objects.is_empty(), "the global current marker hides the object");
            for (dir, before) in dirs.iter().zip(before) {
                assert_eq!(
                    tokio::fs::read(dir.path().join(&bucket).join(object).join("xl.meta"))
                        .await
                        .expect("read unchanged metadata"),
                    before
                );
            }
        }
    }

    #[tokio::test]
    async fn multipool_conflicting_version_metadata_fails_the_listing_request() {
        let bucket = "multipool-version-conflict";
        let (_dirs, store) = multipool_version_test_store(bucket).await;
        store.pools[0]
            .put_object(
                bucket,
                "a.bin",
                &mut PutObjReader::from_vec(b"preceding result".to_vec()),
                &ObjectOptions {
                    versioned: true,
                    ..Default::default()
                },
            )
            .await
            .expect("seed an entry before the conflict");
        let version_id = Uuid::new_v4();
        let mod_time = OffsetDateTime::now_utc();
        let mut etags = Vec::new();
        for (pool_idx, value) in [(0, 1), (1, 2)] {
            let written = store.pools[pool_idx]
                .put_object(
                    bucket,
                    "z.bin",
                    &mut PutObjReader::from_vec(vec![value; 4097]),
                    &ObjectOptions {
                        versioned: true,
                        version_id: Some(version_id.to_string()),
                        mod_time: Some(mod_time),
                        ..Default::default()
                    },
                )
                .await
                .expect("persist independent conflicting copies");
            assert_eq!(written.version_id, Some(version_id));
            etags.push(written.etag);
        }
        assert_ne!(etags[0], etags[1], "fixture must contain a semantic conflict");
        let err = store
            .clone()
            .inner_list_object_versions(bucket, "", None, None, None, 10)
            .await
            .expect_err("partial output must not hide the merge error");
        assert_eq!(err, StorageError::FileCorrupt);

        let cancellation = tokio_util::sync::CancellationToken::new();
        let (sender, mut receiver) = tokio::sync::mpsc::channel(1);
        let walk = store
            .clone()
            .walk(cancellation.clone(), bucket, "", sender, WalkOptions::default());
        let drain = async { while receiver.recv().await.is_some() {} };
        let (walk_result, ()) = tokio::time::timeout(Duration::from_secs(5), async { tokio::join!(walk, drain) })
            .await
            .expect("bounded walk output must drain and terminate on a merge error");
        assert_eq!(
            walk_result.expect_err("walk must report the same metadata conflict"),
            StorageError::FileCorrupt
        );
        assert!(!cancellation.is_cancelled(), "worker failure must not cancel the caller's request");
    }

    #[tokio::test]
    async fn multipool_marker_bulk_delete_windows_when_healthy_and_falls_back_under_pool_transition() {
        let bucket = "multipool-marker-windowing";
        let (_dirs, store) = multipool_version_test_store(bucket).await;
        let versioned = DeleteReplicationConfigSnapshot::from_configs_for_test(
            rustfs_gateway_types::persistence::PersistedVersioningConfiguration {
                status: Some("Enabled".to_owned()),
                ..Default::default()
            },
            None,
        );
        let suspended = DeleteReplicationConfigSnapshot::from_configs_for_test(
            rustfs_gateway_types::persistence::PersistedVersioningConfiguration {
                status: Some("Suspended".to_owned()),
                ..Default::default()
            },
            None,
        );
        let objects: Vec<_> = (0..24)
            .map(|i| ObjectToDelete {
                object_name: format!("obj-{i}"),
                ..Default::default()
            })
            .collect();
        let opts = ObjectOptions::default();

        // Healthy multi-pool cluster uses lock windows for both Enabled and Suspended marker deletes.
        assert!(!store.has_active_decommission_or_rebalance().await);
        assert!(store.should_window_bulk_delete(bucket, &objects, &opts, &versioned).await);
        assert!(store.should_window_bulk_delete(bucket, &objects, &opts, &suspended).await);

        // Execute an actual windowed bulk delete on the healthy multi-pool versioned bucket.
        for obj in &objects {
            store
                .put_object(
                    bucket,
                    &obj.object_name,
                    &mut PutObjReader::from_vec(b"payload".to_vec()),
                    &ObjectOptions {
                        versioned: true,
                        ..Default::default()
                    },
                )
                .await
                .expect("seed object");
        }
        let (deleted, errors) = store
            .delete_objects(
                bucket,
                objects.clone(),
                ObjectOptions {
                    versioned: true,
                    ..Default::default()
                },
            )
            .await;
        assert!(errors.iter().all(Option::is_none), "expected clean windowed delete: {errors:?}");
        assert!(deleted.iter().all(|item| item.delete_marker));

        // Suspended/decommissioning pool disables windowing for multi-pool marker creation.
        *store.pool_meta.write().await = PoolMeta {
            pools: vec![prepared_pool_test_status(0, false), prepared_pool_test_status(1, true)],
            ..Default::default()
        };
        assert!(store.has_active_decommission_or_rebalance().await);
        assert!(!store.should_window_bulk_delete(bucket, &objects, &opts, &versioned).await);
        assert!(!store.should_window_bulk_delete(bucket, &objects, &opts, &suspended).await);

        // Reset pool_meta and activate rebalance on pool 1: also disables windowing.
        *store.pool_meta.write().await = PoolMeta::default();
        assert!(!store.has_active_decommission_or_rebalance().await);
        let mut rebalancing = crate::services::rebalance::RebalanceStats {
            participating: true,
            ..Default::default()
        };
        rebalancing.info.status = crate::services::rebalance::RebalStatus::Started;
        *store.rebalance_meta.write().await = Some(crate::services::rebalance::RebalanceMeta {
            id: "rebal-window-test".to_owned(),
            pool_stats: vec![crate::services::rebalance::RebalanceStats::default(), rebalancing],
            ..Default::default()
        });
        assert!(store.has_active_decommission_or_rebalance().await);
        assert!(!store.should_window_bulk_delete(bucket, &objects, &opts, &versioned).await);

        // Stopped rebalance restores windowing.
        if let Some(meta) = store.rebalance_meta.write().await.as_mut() {
            meta.stopped_at = Some(OffsetDateTime::now_utc());
        }
        assert!(!store.has_active_decommission_or_rebalance().await);
        assert!(store.should_window_bulk_delete(bucket, &objects, &opts, &versioned).await);
    }

    #[tokio::test]
    async fn multipool_marker_rejects_unwritable_owner_without_falling_back() {
        let bucket = "multipool-unwritable-owner";
        let object = "history.bin";
        let (_dirs, store) = multipool_version_test_store(bucket).await;
        store.pools[1]
            .put_object(
                bucket,
                object,
                &mut PutObjReader::from_vec(vec![1; 4097]),
                &ObjectOptions {
                    versioned: true,
                    ..Default::default()
                },
            )
            .await
            .expect("seed the nonzero owner");
        *store.pool_meta.write().await = PoolMeta {
            pools: vec![prepared_pool_test_status(0, false), prepared_pool_test_status(1, true)],
            ..Default::default()
        };
        let err = store
            .delete_object(
                bucket,
                object,
                ObjectOptions {
                    versioned: true,
                    ..Default::default()
                },
            )
            .await
            .expect_err("suspended owner must reject marker creation");
        assert_eq!(err, StorageError::SlowDown);
        *store.pool_meta.write().await = PoolMeta::default();

        let mut rebalancing = crate::services::rebalance::RebalanceStats {
            participating: true,
            ..Default::default()
        };
        rebalancing.info.status = crate::services::rebalance::RebalStatus::Started;
        *store.rebalance_meta.write().await = Some(crate::services::rebalance::RebalanceMeta {
            pool_stats: vec![crate::services::rebalance::RebalanceStats::default(), rebalancing],
            ..Default::default()
        });
        let error = store
            .delete_object(
                bucket,
                object,
                ObjectOptions {
                    versioned: true,
                    ..Default::default()
                },
            )
            .await;
        *store.rebalance_meta.write().await = None;
        assert_eq!(
            error.expect_err("rebalance must not hide the owner during marker lookup"),
            StorageError::SlowDown
        );

        // Isolate object quorum from the bucket metadata preflight: disabling
        // a whole pool can otherwise fail before object ownership is looked up.
        let quorum_bucket = RUSTFS_META_BUCKET;
        store.pools[1]
            .put_object(
                quorum_bucket,
                object,
                &mut PutObjReader::from_vec(vec![1; 4097]),
                &ObjectOptions {
                    versioned: true,
                    ..Default::default()
                },
            )
            .await
            .expect("seed the object-quorum fixture");
        for pool in &store.pools {
            pool.put_object(
                quorum_bucket,
                "split.bin",
                &mut PutObjReader::from_vec(vec![2; 4097]),
                &ObjectOptions {
                    versioned: true,
                    ..Default::default()
                },
            )
            .await
            .expect("seed another key with history in both pools");
        }

        let owner = &store.pools[1].disk_set[0];
        let healthy = owner.disks.read().await.clone();
        for disk in owner.disks.write().await.iter_mut().skip(1) {
            *disk = None;
        }
        let error = store
            .delete_object(
                quorum_bucket,
                object,
                ObjectOptions {
                    versioned: true,
                    ..Default::default()
                },
            )
            .await;
        let split_error = store
            .delete_object(
                quorum_bucket,
                "split.bin",
                ObjectOptions {
                    versioned: true,
                    ..Default::default()
                },
            )
            .await;
        *owner.disks.write().await = healthy;
        assert_eq!(
            error.expect_err("subquorum owner must not become a new-pool marker"),
            StorageError::ErasureWriteQuorum
        );
        assert_eq!(
            split_error.expect_err("a readable older pool does not prove the global current version"),
            StorageError::ErasureWriteQuorum
        );
        let split = pool_object_versions(&store.pools[0], quorum_bucket, "split.bin").await;
        assert_eq!(split.len(), 1);
        assert!(!split[0].delete_marker);
        let other = pool_object_versions(&store.pools[0], quorum_bucket, object).await;
        assert!(other.is_empty());
        let history = pool_object_versions(&store.pools[1], quorum_bucket, object).await;
        assert_eq!(history.len(), 1);
        assert!(!history[0].delete_marker);
    }

    #[tokio::test]
    async fn multipool_suspended_and_batch_markers_keep_the_null_slot_on_the_owner() {
        let bucket = "multipool-suspended-markers";
        let object = "history.bin";
        let (_dirs, store) = multipool_version_test_store(bucket).await;
        let original = store.pools[1]
            .put_object(
                bucket,
                object,
                &mut PutObjReader::from_vec(vec![1; 4097]),
                &ObjectOptions {
                    versioned: true,
                    ..Default::default()
                },
            )
            .await
            .expect("seed the UUID history in pool 1");
        store
            .update_bucket_metadata_config(
                bucket,
                crate::bucket::metadata::BUCKET_VERSIONING_CONFIG,
                b"<VersioningConfiguration><Status>Suspended</Status></VersioningConfiguration>".to_vec(),
            )
            .await
            .expect("persist suspended bucket versioning");
        let null = store
            .put_object(
                bucket,
                object,
                &mut PutObjReader::from_vec(vec![2; 4097]),
                &ObjectOptions {
                    version_suspended: true,
                    ..Default::default()
                },
            )
            .await
            .expect("write the null version beside the history");
        assert!(null.version_id.is_none_or(|id| id.is_nil()));
        for _ in 0..2 {
            let marker = store
                .delete_object(
                    bucket,
                    object,
                    ObjectOptions {
                        version_suspended: true,
                        ..Default::default()
                    },
                )
                .await
                .expect("replace the null slot with a marker");
            assert!(marker.delete_marker);
            assert!(marker.version_id.is_none_or(|id| id.is_nil()));
        }
        let (deleted, errors) = store
            .delete_objects(
                bucket,
                vec![ObjectToDelete {
                    object_name: object.to_string(),
                    ..Default::default()
                }],
                ObjectOptions::default(),
            )
            .await;
        assert!(errors.iter().all(Option::is_none), "batch DELETE should succeed: {errors:?}");
        assert_eq!(deleted.len(), 1);
        assert!(deleted[0].delete_marker);
        let versions = pool_object_versions(&store.pools[1], bucket, object).await;
        assert_eq!(versions.len(), 2, "only one null marker and the UUID history remain");
        assert!(versions[0].delete_marker && versions[0].is_latest);
        assert_eq!(versions[1].version_id, original.version_id);
        let other = pool_object_versions(&store.pools[0], bucket, object).await;
        assert!(other.is_empty());
    }

    struct SelectRangeLockBarrier {
        bucket: String,
        object: String,
        reached: tokio::sync::Notify,
        release: tokio::sync::Notify,
    }

    type SelectRangeBarriers = ParkingMutex<HashMap<(String, String), Arc<SelectRangeLockBarrier>>>;

    fn select_range_barriers() -> &'static SelectRangeBarriers {
        static BARRIERS: std::sync::OnceLock<SelectRangeBarriers> = std::sync::OnceLock::new();
        BARRIERS.get_or_init(Default::default)
    }

    struct SelectRangeBarrierGuard(Arc<SelectRangeLockBarrier>);

    impl SelectRangeBarrierGuard {
        fn install(bucket: &str, object: &str) -> Self {
            let barrier = Arc::new(SelectRangeLockBarrier {
                bucket: bucket.to_owned(),
                object: object.to_owned(),
                reached: tokio::sync::Notify::new(),
                release: tokio::sync::Notify::new(),
            });
            select_range_barriers()
                .lock()
                .insert((bucket.to_owned(), object.to_owned()), Arc::clone(&barrier));
            Self(barrier)
        }

        async fn wait(&self) {
            tokio::time::timeout(Duration::from_secs(10), self.0.reached.notified())
                .await
                .expect("range acquired its namespace locks");
        }
    }

    impl Drop for SelectRangeBarrierGuard {
        fn drop(&mut self) {
            select_range_barriers()
                .lock()
                .remove(&(self.0.bucket.clone(), self.0.object.clone()));
            self.0.release.notify_one();
        }
    }

    pub(super) async fn pause_select_range_after_lock(bucket: &str, object: &str) {
        let barrier = select_range_barriers()
            .lock()
            .get(&(bucket.to_owned(), object.to_owned()))
            .cloned();
        if let Some(barrier) = barrier {
            barrier.reached.notify_one();
            barrier.release.notified().await;
        }
    }

    async fn assert_prepared_reader_blocks_writer(store: &ECStore, bucket: &str, object: &str) {
        assert_pool_writer_is_blocked(store, 0, bucket, object).await;
    }

    async fn assert_pool_writer_is_blocked(store: &ECStore, pool_idx: usize, bucket: &str, object: &str) {
        let manager = Arc::clone(store.pools[pool_idx].get_disks_by_key(object).local_lock_manager_for_test());
        let lock = rustfs_lock::NamespaceLock::with_local_manager("prepared-reader-writer".to_string(), manager);
        let err = lock
            .get_write_lock(rustfs_lock::ObjectKey::new(bucket, object), "competing-writer", Duration::from_millis(50))
            .await
            .expect_err("prepared read lock should block the writer");
        assert!(matches!(err, rustfs_lock::LockError::Timeout { .. }));
    }

    async fn acquire_prepared_reader_writer(store: &ECStore, bucket: &str, object: &str) -> rustfs_lock::NamespaceLockGuard {
        acquire_pool_writer(store, 0, bucket, object).await
    }

    async fn acquire_pool_writer(
        store: &ECStore,
        pool_idx: usize,
        bucket: &str,
        object: &str,
    ) -> rustfs_lock::NamespaceLockGuard {
        let manager = Arc::clone(store.pools[pool_idx].get_disks_by_key(object).local_lock_manager_for_test());
        let lock = rustfs_lock::NamespaceLock::with_local_manager("prepared-reader-writer".to_string(), manager);
        lock.get_write_lock(rustfs_lock::ObjectKey::new(bucket, object), "competing-writer", Duration::from_secs(1))
            .await
            .expect("prepared read lock should have been released")
    }

    #[tokio::test]
    #[serial_test::serial(body_cache_hook)]
    async fn prepared_reader_uses_authoritative_hook_miss_once_and_streams_full_body() {
        let (_dirs, set_disks) = make_local_set_disks(4, 2).await;
        let store = new_prepared_reader_test_store(&[set_disks]).await;
        let bucket = "prepared-reader-hook-miss";
        let object = "object.bin";
        let payload = b"prepared-reader-hook-miss-payload-".repeat(40_000);
        let opts = ObjectOptions {
            no_lock: true,
            ..Default::default()
        };

        store.pools[0]
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("bucket should be created");
        let mut put_reader = PutObjReader::from_vec(payload.clone());
        store.pools[0]
            .put_object(bucket, object, &mut put_reader, &opts)
            .await
            .expect("object should be written");

        clear_get_object_body_cache_hook();
        let hook = Arc::new(CountingMissHook {
            calls: AtomicUsize::new(0),
        });
        register_get_object_body_cache_hook(Arc::clone(&hook) as Arc<dyn GetObjectBodyCacheHook>);
        let _hook_guard = BodyCacheHookGuard;

        let prepared = store
            .prepare_get_object_reader(bucket, object, None, HeaderMap::new(), &opts)
            .await
            .expect("prepared reader metadata should resolve");
        assert!(matches!(
            lookup_get_object_body_cache_hook(bucket, object, &None, &opts, prepared.object_info()).await,
            GetObjectBodyCacheHookLookup::Miss
        ));
        assert_eq!(hook.calls.load(Ordering::Relaxed), 1, "the authoritative probe should call the hook once");

        let mut reader = prepared.into_reader().await.expect("prepared body reader should open");
        assert_eq!(reader.body_source, GetObjectBodySource::HookMissed);
        let mut restored = Vec::new();
        reader
            .stream
            .read_to_end(&mut restored)
            .await
            .expect("prepared body should stream");

        assert_eq!(restored, payload);
        assert_eq!(hook.calls.load(Ordering::Relaxed), 1, "reader construction must not probe the hook again");
    }

    #[tokio::test]
    #[serial_test::serial(body_cache_hook)]
    async fn prepared_reader_holds_namespace_lock_until_eof_or_drop() {
        temp_env::async_with_vars([(rustfs_config::ENV_OBJECT_LOCK_OPTIMIZATION_ENABLE, Some("false"))], async {
            let (_dirs, set_disks) = make_local_set_disks(4, 2).await;
            let store = new_prepared_reader_test_store(&[set_disks]).await;
            let bucket = "prepared-reader-lock-lifetime";
            let object = "object.bin";
            let payload = b"prepared-reader-lock-lifetime-payload-".repeat(40_000);
            let put_opts = ObjectOptions {
                no_lock: true,
                ..Default::default()
            };

            store.pools[0]
                .make_bucket(bucket, &MakeBucketOptions::default())
                .await
                .expect("bucket should be created");
            let mut put_reader = PutObjReader::from_vec(payload.clone());
            store.pools[0]
                .put_object(bucket, object, &mut put_reader, &put_opts)
                .await
                .expect("object should be written");

            let prepared = store
                .prepare_get_object_reader(bucket, object, None, HeaderMap::new(), &ObjectOptions::default())
                .await
                .expect("prepared reader metadata should resolve");
            assert!(prepared.read_lock_guard.is_some());
            assert_prepared_reader_blocks_writer(&store, bucket, object).await;

            let mut reader = prepared.into_reader().await.expect("prepared body reader should open");
            assert_prepared_reader_blocks_writer(&store, bucket, object).await;
            let mut restored = Vec::new();
            reader
                .stream
                .read_to_end(&mut restored)
                .await
                .expect("prepared body should stream");
            assert_eq!(restored, payload);
            drop(acquire_prepared_reader_writer(&store, bucket, object).await);

            let prepared = store
                .prepare_get_object_reader(bucket, object, None, HeaderMap::new(), &ObjectOptions::default())
                .await
                .expect("second prepared reader metadata should resolve");
            let reader = prepared.into_reader().await.expect("second prepared body reader should open");
            assert_prepared_reader_blocks_writer(&store, bucket, object).await;
            drop(reader);
            drop(acquire_prepared_reader_writer(&store, bucket, object).await);
        })
        .await;
    }

    #[tokio::test]
    #[serial_test::serial(body_cache_hook)]
    async fn select_snapshot_releases_namespace_locks_independent_of_get_optimization() {
        for optimization in ["true", "false"] {
            temp_env::async_with_vars([(rustfs_config::ENV_OBJECT_LOCK_OPTIMIZATION_ENABLE, Some(optimization))], async {
                let (_dirs, set_disks) = make_local_set_disks(4, 2).await;
                let store = Arc::new(new_prepared_reader_test_store(&[set_disks]).await);
                let bucket = "select-snapshot-lock-lifetime";
                let object = "object.bin";
                let payload = b"select-snapshot-lock-lifetime-payload-".repeat(40_000);
                let put_opts = ObjectOptions {
                    no_lock: true,
                    ..Default::default()
                };

                store.pools[0]
                    .make_bucket(bucket, &MakeBucketOptions::default())
                    .await
                    .expect("bucket should be created");
                let mut put_reader = PutObjReader::from_vec(payload.clone());
                store.pools[0]
                    .put_object(bucket, object, &mut put_reader, &put_opts)
                    .await
                    .expect("object should be written");

                use rustfs_utils::http::headers::{SSEC_ALGORITHM_HEADER, SSEC_KEY_HEADER, SSEC_KEY_MD5_HEADER};
                let mut request_headers = HeaderMap::new();
                request_headers.insert(SSEC_ALGORITHM_HEADER, "AES256".parse().expect("valid SSE-C algorithm header"));
                request_headers.insert(SSEC_KEY_HEADER, "secret-key".parse().expect("valid SSE-C key header"));
                request_headers.insert(SSEC_KEY_MD5_HEADER, "key-md5".parse().expect("valid SSE-C key digest header"));
                request_headers.insert("authorization", "credential".parse().expect("valid authorization header"));
                let snapshot = store
                    .prepare_select_object_snapshot(bucket, object, &request_headers, &ObjectOptions::default())
                    .await
                    .expect("SelectObjectContent snapshot should be prepared");
                assert_eq!(snapshot.headers.len(), 3);
                assert_eq!(snapshot.headers.get(SSEC_ALGORITHM_HEADER), request_headers.get(SSEC_ALGORITHM_HEADER));
                assert_eq!(snapshot.headers.get(SSEC_KEY_HEADER), request_headers.get(SSEC_KEY_HEADER));
                assert_eq!(snapshot.headers.get(SSEC_KEY_MD5_HEADER), request_headers.get(SSEC_KEY_MD5_HEADER));
                assert!(snapshot.headers.get("authorization").is_none());
                assert!(snapshot.headers.values().all(http::HeaderValue::is_sensitive));
                assert!(!format!("{:?}", snapshot.headers).contains("secret-key"));
                assert_eq!(
                    snapshot.logical_size(),
                    u64::try_from(payload.len()).expect("test payload length should fit in u64")
                );
                assert_eq!(
                    snapshot.object_info().size,
                    i64::try_from(payload.len()).expect("test payload length should fit in i64")
                );
                drop(acquire_prepared_reader_writer(&store, bucket, object).await);

                let mut reader = snapshot.open_reader(None).await.expect("snapshot reader should open");
                let mut restored = Vec::new();
                reader
                    .stream
                    .read_to_end(&mut restored)
                    .await
                    .expect("snapshot body should stream");
                assert_eq!(restored, payload);
                drop(reader);
                drop(acquire_prepared_reader_writer(&store, bucket, object).await);

                let mut unread = snapshot.open_reader(None).await.expect("unread SELECT range");
                let mut replacement = PutObjReader::from_vec(vec![b'z'; payload.len()]);
                tokio::time::timeout(
                    Duration::from_secs(10),
                    store.pools[0].put_object(bucket, object, &mut replacement, &ObjectOptions::default()),
                )
                .await
                .expect("unread SELECT cannot block an overwrite")
                .expect("overwrite");
                let mut old_bytes = Vec::new();
                match unread.stream.read_to_end(&mut old_bytes).await {
                    Ok(_) => assert_eq!(old_bytes, payload, "an opened range must never switch generations"),
                    Err(_) => assert!(payload.starts_with(&old_bytes), "failed reads may emit only original bytes"),
                }
                assert!(matches!(
                    snapshot.open_reader(None).await,
                    Err(SelectObjectSnapshotReadError::Consistency(SnapshotConsistencyError::ObjectChanged))
                ));
                assert!(
                    snapshot.ensure_valid().is_err(),
                    "consistency failure prevents successful terminal events"
                );
                drop(snapshot);
                drop(acquire_prepared_reader_writer(&store, bucket, object).await);
            })
            .await;
        }
    }

    #[tokio::test]
    #[serial_test::serial(body_cache_hook)]
    async fn select_snapshot_lazy_multipart_reader_never_switches_to_replacement_parts() {
        use crate::storage_api_contracts::multipart::{CompletePart, MultipartOperations};
        temp_env::async_with_vars(
            [
                ("RUSTFS_GET_CODEC_STREAMING_ENABLE", Some("true")),
                ("RUSTFS_GET_CODEC_STREAMING_BODY_COMPAT_CONFIRMED", Some("true")),
                ("RUSTFS_GET_CODEC_STREAMING_HEADER_COMPAT_CONFIRMED", Some("true")),
                ("RUSTFS_GET_CODEC_STREAMING_ROLLOUT", Some("on")),
                ("RUSTFS_GET_CODEC_STREAMING_MULTIPART_ENABLE", Some("true")),
                ("RUSTFS_GET_CODEC_STREAMING_MIN_SIZE", Some("1")),
                (rustfs_config::ENV_OBJECT_LOCK_OPTIMIZATION_ENABLE, Some("true")),
            ],
            async {
                let (_dirs, set) = make_local_set_disks(4, 2).await;
                let store = Arc::new(new_prepared_reader_test_store(&[Arc::clone(&set)]).await);
                let bucket = "select-lazy-multipart-generation";
                let object = "multipart.bin";
                set.make_bucket(bucket, &MakeBucketOptions::default()).await.expect("bucket");
                let opts = ObjectOptions::default();
                let upload = set.new_multipart_upload(bucket, object, &opts).await.expect("upload");
                let mut expected = Vec::new();
                let mut parts = Vec::new();
                for (number, length, byte) in [(1, 5 * 1024 * 1024, b'a'), (2, 1024, b'b')] {
                    let bytes = vec![byte; length];
                    expected.extend_from_slice(&bytes);
                    let mut body = PutObjReader::from_vec(bytes);
                    let part = set
                        .put_object_part(bucket, object, &upload.upload_id, number, &mut body, &opts)
                        .await
                        .expect("part");
                    parts.push(CompletePart {
                        part_num: number,
                        etag: part.etag,
                        ..Default::default()
                    });
                }
                Arc::clone(&set)
                    .complete_multipart_upload(bucket, object, &upload.upload_id, parts, &opts)
                    .await
                    .expect("complete upload");
                let snapshot = store
                    .prepare_select_object_snapshot(bucket, object, &HeaderMap::new(), &opts)
                    .await
                    .expect("snapshot");
                crate::set_disk::reset_test_get_object_reader_path();
                let mut reader = snapshot.open_reader(None).await.expect("lazy multipart reader");
                assert_eq!(
                    crate::set_disk::test_get_object_reader_path_id(),
                    5,
                    "exercise codec streaming rather than a materialized read"
                );
                let mut first = [0u8; 1];
                reader.stream.read_exact(&mut first).await.expect("first original byte");
                assert_eq!(first, [b'a']);
                let mut replacement = PutObjReader::from_vec(vec![b'z'; expected.len()]);
                tokio::time::timeout(Duration::from_secs(10), set.put_object(bucket, object, &mut replacement, &opts))
                    .await
                    .expect("unread parts cannot block overwrite")
                    .expect("overwrite");
                let mut body = first.to_vec();
                match reader.stream.read_to_end(&mut body).await {
                    Ok(_) => assert_eq!(body, expected, "all successful bytes belong to the original MPU"),
                    Err(_) => assert!(expected.starts_with(&body), "even a failed stream cannot contain replacement bytes"),
                }
                assert!(matches!(
                    snapshot.open_reader(None).await,
                    Err(SelectObjectSnapshotReadError::Consistency(SnapshotConsistencyError::ObjectChanged))
                ));
            },
        )
        .await;
    }

    #[tokio::test]
    async fn select_snapshot_identity_compares_encoded_directory_object_key() {
        let (_dirs, set_disks) = make_local_set_disks(4, 2).await;
        let store = Arc::new(new_prepared_reader_test_store(&[set_disks]).await);
        let bucket = "select-snapshot-directory-identity";
        let source_object = "source.bin";

        store.pools[0]
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("bucket should be created");
        let mut put_reader = PutObjReader::from_vec(b"source".to_vec());
        store.pools[0]
            .put_object(
                bucket,
                source_object,
                &mut put_reader,
                &ObjectOptions {
                    no_lock: true,
                    ..Default::default()
                },
            )
            .await
            .expect("source object should be written");

        let mut snapshot = store
            .prepare_select_object_snapshot(bucket, source_object, &HeaderMap::new(), &ObjectOptions::default())
            .await
            .expect("source object snapshot should be prepared");
        snapshot.object = encode_dir_object("directory/");

        assert!(snapshot.is_for(bucket, "directory/"));
        assert!(!snapshot.is_for(bucket, "different/"));
    }

    #[tokio::test]
    #[serial_test::serial(body_cache_hook)]
    async fn select_snapshot_revalidates_initial_metadata_before_first_reader() {
        let (_dirs, set_disks) = make_local_set_disks(4, 2).await;
        let store = Arc::new(new_prepared_reader_test_store(&[set_disks]).await);
        let bucket = "select-snapshot-initial-metadata";
        let object = "initial-metadata.bin";
        let payload = b"select snapshot initial metadata".repeat(4_000);
        let no_lock_opts = ObjectOptions {
            no_lock: true,
            ..Default::default()
        };

        store.pools[0]
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("bucket should be created");
        let mut put_reader = PutObjReader::from_vec(payload.clone());
        store.pools[0]
            .put_object(bucket, object, &mut put_reader, &no_lock_opts)
            .await
            .expect("object should be written");

        let calls = disk_call_counters::observe(object);
        let snapshot = store
            .prepare_select_object_snapshot(bucket, object, &HeaderMap::new(), &ObjectOptions::default())
            .await
            .expect("snapshot should prepare metadata");
        assert_eq!(
            calls.total(disk_call_counters::KIND_READ_VERSION),
            4,
            "snapshot preparation should fan out metadata once"
        );

        let mut reader = snapshot.open_reader(None).await.expect("first snapshot reader should open");
        assert_eq!(
            calls.total(disk_call_counters::KIND_READ_VERSION),
            8,
            "first reader must revalidate metadata after preparation released its locks"
        );
        let mut restored = Vec::new();
        reader
            .stream
            .read_to_end(&mut restored)
            .await
            .expect("snapshot body should stream");
        assert_eq!(restored, payload);
    }

    #[tokio::test]
    #[serial_test::serial(body_cache_hook)]
    async fn select_snapshot_rejects_identity_change_before_second_reader() {
        let (_dirs, set_disks) = make_local_set_disks(4, 2).await;
        let store = Arc::new(new_prepared_reader_test_store(&[Arc::clone(&set_disks)]).await);
        let bucket = "select-snapshot-identity-change";
        let object = "identity-change.bin";
        let no_lock_opts = ObjectOptions {
            no_lock: true,
            ..Default::default()
        };

        set_disks
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("bucket should be created");
        let mut initial_reader = PutObjReader::from_vec(b"first generation".to_vec());
        set_disks
            .put_object(bucket, object, &mut initial_reader, &no_lock_opts)
            .await
            .expect("initial generation should be written");
        let snapshot = store
            .prepare_select_object_snapshot(bucket, object, &HeaderMap::new(), &ObjectOptions::default())
            .await
            .expect("snapshot should be prepared");
        drop(
            snapshot
                .open_reader(None)
                .await
                .expect("first snapshot reader should consume captured metadata"),
        );

        let mut replacement_reader = PutObjReader::from_vec(b"replacement generation".to_vec());
        set_disks
            .put_object(bucket, object, &mut replacement_reader, &ObjectOptions::default())
            .await
            .expect("normal writer should replace the object while the snapshot is idle");
        let error = match snapshot.open_reader(None).await {
            Ok(_) => panic!("a later reader must reject the replacement generation"),
            Err(error) => error,
        };
        assert!(matches!(
            error,
            SelectObjectSnapshotReadError::Consistency(SnapshotConsistencyError::ObjectChanged)
        ));
    }

    #[tokio::test]
    #[serial_test::serial(body_cache_hook)]
    async fn select_snapshot_rejects_latest_versioned_delete_marker_during_prepare() {
        let ctx = Arc::new(crate::runtime::instance::InstanceContext::new());
        let (_first_dirs, first_set) = make_local_set_disks_with_ctx(4, 2, Arc::clone(&ctx)).await;
        let (_second_dirs, second_set) = make_local_set_disks_with_ctx(4, 2, Arc::clone(&ctx)).await;
        let store =
            Arc::new(new_prepared_reader_test_store_with_ctx(&[Arc::clone(&first_set), Arc::clone(&second_set)], ctx).await);
        let bucket = "select-snapshot-latest-delete-marker";
        let object = "versioned-object.bin";
        let versioned_opts = ObjectOptions {
            no_lock: true,
            versioned: true,
            object_lock_config_snapshot: Some(Arc::new(ObjectLockConfigSnapshot::new(ObjectLockConfigState::ConfirmedAbsent))),
            ..Default::default()
        };

        for set_disks in [&first_set, &second_set] {
            set_disks
                .make_bucket(bucket, &MakeBucketOptions::default())
                .await
                .expect("bucket should be created");
        }
        let mut older_reader = PutObjReader::from_vec(b"older visible generation".to_vec());
        first_set
            .put_object(bucket, object, &mut older_reader, &versioned_opts)
            .await
            .expect("older versioned object should be written");
        let mut put_reader = PutObjReader::from_vec(b"hidden generation".to_vec());
        second_set
            .put_object(bucket, object, &mut put_reader, &versioned_opts)
            .await
            .expect("versioned object should be written");
        let marker = second_set
            .delete_object(bucket, object, versioned_opts.clone())
            .await
            .expect("versioned delete should create a marker");
        assert!(marker.delete_marker);
        assert!(marker.version_id.is_some_and(|version_id| !version_id.is_nil()));

        let error = store
            .prepare_select_object_snapshot(
                bucket,
                object,
                &HeaderMap::new(),
                &ObjectOptions {
                    versioned: true,
                    ..Default::default()
                },
            )
            .await
            .expect_err("latest delete marker should hide the prior object generation");
        assert!(matches!(
            error,
            PrepareSelectObjectSnapshotError::Storage(ref error) if is_err_object_not_found(error)
        ));
    }

    #[tokio::test]
    #[serial_test::serial(storage_class_env)]
    async fn batch_delete_preserves_results_and_accounting_across_sets() {
        let ctx = Arc::new(crate::runtime::instance::InstanceContext::new());
        ctx.update_erasure_type(SetupType::Erasure).await;
        let (_temp_dirs, sets) = make_local_two_set_sets_with_ctx(Arc::clone(&ctx)).await;
        let store = Arc::new(new_prepared_reader_test_store_from_pools(
            vec![Arc::clone(&sets)],
            vec![sets.endpoints.clone()],
            ctx,
        ));
        crate::bucket::metadata_sys::init_bucket_metadata_sys(Arc::clone(&store), Vec::new()).await;
        let bucket = format!("batch-delete-{}", Uuid::new_v4().simple());
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("create bucket on both sets");
        let keys: Vec<_> = [1, 0, 1]
            .into_iter()
            .enumerate()
            .map(|(index, set)| {
                (0..100)
                    .map(|suffix| format!("{index}-{suffix}"))
                    .find(|key| Arc::ptr_eq(&sets.get_disks_by_key(key), &sets.disk_set[set]))
                    .expect("fixture key routed to the selected set")
            })
            .collect();
        for indices in [&[0, 1, 2][..], &[0, 2, 1], &[0, 2], &[1]] {
            for &index in indices {
                let mut data = PutObjReader::from_vec(vec![0; index + 1]);
                sets.put_object(&bucket, &keys[index], &mut data, &ObjectOptions::default())
                    .await
                    .expect("seed an object with a distinct size");
            }
            let batch = indices
                .iter()
                .map(|&index| ObjectToDelete {
                    object_name: keys[index].clone(),
                    ..Default::default()
                })
                .collect();
            let (deleted, errors, accounting) = sets
                .delete_objects_with_accounting(&bucket, batch, ObjectOptions::default())
                .await;

            assert_eq!(errors.len(), indices.len());
            assert!(errors.iter().all(Option::is_none), "{errors:?}");
            assert_eq!(
                deleted.iter().map(|object| object.object_name.as_str()).collect::<Vec<_>>(),
                indices.iter().map(|&index| keys[index].as_str()).collect::<Vec<_>>()
            );
            assert_eq!(
                accounting
                    .into_iter()
                    .map(|receipt| receipt.and_then(|receipt| receipt.size))
                    .collect::<Vec<_>>(),
                indices.iter().map(|&index| u64::try_from(index + 1).ok()).collect::<Vec<_>>()
            );
        }
    }

    #[tokio::test]
    #[serial_test::serial(storage_class_env)]
    async fn select_snapshot_allows_store_delete_for_object_in_nonzero_set() {
        let ctx = Arc::new(crate::runtime::instance::InstanceContext::new());
        let (_dirs, sets) = make_local_two_set_sets_with_ctx(Arc::clone(&ctx)).await;
        ctx.update_erasure_type(SetupType::DistErasure).await;
        assert!(
            sets.disk_set[0]
                .lockers
                .iter()
                .all(|first| sets.disk_set[1].lockers.iter().all(|second| !Arc::ptr_eq(first, second)))
        );
        let pool_config = sets.endpoints.clone();
        let store = Arc::new(new_prepared_reader_test_store_from_pools(vec![Arc::clone(&sets)], vec![pool_config], ctx));
        let bucket = RUSTFS_META_BUCKET;
        let object = (0..1_000)
            .map(|index| format!("nonzero-set-{index}.bin"))
            .find(|candidate| Arc::ptr_eq(&sets.get_disks_by_key(candidate), &sets.disk_set[1]))
            .expect("a key should hash to the second set");
        let mut put_reader = PutObjReader::from_vec(b"stable snapshot body".to_vec());
        sets.put_object(
            bucket,
            &object,
            &mut put_reader,
            &ObjectOptions {
                no_lock: true,
                ..Default::default()
            },
        )
        .await
        .expect("object should be written to the second set");
        assert!(Arc::ptr_eq(&sets.get_disks_by_key(&object), &sets.disk_set[1]));

        let snapshot = store
            .prepare_select_object_snapshot(bucket, &object, &HeaderMap::new(), &ObjectOptions::default())
            .await
            .expect("snapshot should acquire both lock domains");
        let hashed_set_writer = rustfs_lock::NamespaceLock::with_clients_and_quorum(
            "select-nonzero-set-writer".to_string(),
            sets.disk_set[1].lockers.clone(),
            2,
        );
        let writer_guard = hashed_set_writer
            .get_write_lock(
                rustfs_lock::ObjectKey::new(bucket, object.as_str()),
                "competing-hashed-set-writer",
                Duration::from_millis(50),
            )
            .await
            .expect("idle Select must release the nonzero hashed-set read lock");
        drop(writer_guard);
        let barrier = DeleteAfterObjectLockSnapshotBarrier::install(bucket);
        let delete_store = Arc::clone(&store);
        let delete_object = object.clone();
        let delete = tokio::spawn(async move {
            delete_store
                .delete_object(bucket, &delete_object, ObjectOptions::default())
                .await
        });
        barrier.wait_until_paused().await;
        barrier.release();
        let deleted = tokio::time::timeout(Duration::from_secs(10), delete)
            .await
            .expect("DELETE should complete while the snapshot remains alive")
            .expect("DELETE task should not panic")
            .expect("DELETE should complete");
        assert_eq!(deleted.name, object);
        assert!(matches!(
            snapshot.open_reader(None).await,
            Err(SelectObjectSnapshotReadError::Consistency(SnapshotConsistencyError::ObjectChanged))
        ));
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn select_snapshot_fails_closed_when_local_locking_is_disabled() {
        let ctx = Arc::new(crate::runtime::instance::InstanceContext::with_lock_manager_for_test(Arc::new(
            rustfs_lock::GlobalLockManager::Disabled(rustfs_lock::DisabledLockManager::new()),
        )));
        let (_dirs, set_disks) = make_local_set_disks_with_ctx(4, 2, Arc::clone(&ctx)).await;
        let store = Arc::new(new_prepared_reader_test_store_with_ctx(&[set_disks], ctx).await);
        let bucket = "select-snapshot-lock-disabled";
        let object = "object.bin";
        let mut put_reader = PutObjReader::from_vec(b"payload".to_vec());
        let no_lock_opts = ObjectOptions {
            no_lock: true,
            ..Default::default()
        };

        store.pools[0]
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("bucket should be created");
        store.pools[0]
            .put_object(bucket, object, &mut put_reader, &no_lock_opts)
            .await
            .expect("object should be written without namespace locking");

        let error = store
            .prepare_select_object_snapshot(bucket, object, &HeaderMap::new(), &ObjectOptions::default())
            .await
            .expect_err("SelectObjectContent must reject a disabled lock manager");
        assert!(matches!(
            error,
            PrepareSelectObjectSnapshotError::Consistency(SnapshotConsistencyError::LockingDisabled)
        ));
    }

    #[tokio::test]
    #[serial_test::serial(body_cache_hook)]
    async fn prepared_object_info_releases_namespace_lock_immediately() {
        let (_dirs, set_disks) = make_local_set_disks(4, 2).await;
        let store = new_prepared_reader_test_store(&[set_disks]).await;
        let bucket = "prepared-object-info-lock-release";
        let object = "object.bin";
        let payload = b"prepared-object-info-lock-release".to_vec();
        let put_opts = ObjectOptions {
            no_lock: true,
            ..Default::default()
        };

        store.pools[0]
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("bucket should be created");
        let mut put_reader = PutObjReader::from_vec(payload.clone());
        store.pools[0]
            .put_object(bucket, object, &mut put_reader, &put_opts)
            .await
            .expect("object should be written");

        let prepared = store
            .prepare_get_object_reader(bucket, object, None, HeaderMap::new(), &ObjectOptions::default())
            .await
            .expect("prepared reader metadata should resolve");
        assert_prepared_reader_blocks_writer(&store, bucket, object).await;
        assert!(prepared.has_live_read_lock());
        assert_eq!(prepared.into_object_info().size, payload.len() as i64);

        let unlocked = store
            .prepare_get_object_reader(bucket, object, None, HeaderMap::new(), &put_opts)
            .await
            .expect("a caller-managed snapshot has no read guard");
        assert!(!unlocked.has_live_read_lock());

        drop(acquire_prepared_reader_writer(&store, bucket, object).await);
    }

    #[tokio::test]
    #[serial_test::serial(body_cache_hook)]
    async fn prepared_reader_reuses_metadata_across_three_pools() {
        let (_first_dirs, first_set) = make_local_set_disks(4, 2).await;
        let (_second_dirs, second_set) = make_local_set_disks(4, 2).await;
        let (_third_dirs, third_set) = make_local_set_disks(4, 2).await;
        let store = new_prepared_reader_test_store(&[first_set, second_set, third_set]).await;
        let bucket = "prepared-reader-three-pools";
        let object = "object.bin";
        let payload = b"prepared-reader-three-pool-payload-".repeat(40_000);
        let opts = ObjectOptions {
            no_lock: true,
            ..Default::default()
        };

        for pool in &store.pools {
            pool.make_bucket(bucket, &MakeBucketOptions::default())
                .await
                .expect("bucket should be created in each pool");
        }
        let mut put_reader = PutObjReader::from_vec(payload.clone());
        store.pools[2]
            .put_object(bucket, object, &mut put_reader, &opts)
            .await
            .expect("object should be written only to the third pool");

        let calls = disk_call_counters::observe(object);
        let prepared = store
            .prepare_get_object_reader(bucket, object, None, HeaderMap::new(), &opts)
            .await
            .expect("prepared reader should resolve the third-pool object");
        assert_eq!(prepared.object_info().size, payload.len() as i64);
        let metadata_calls = calls.total(disk_call_counters::KIND_READ_VERSION);
        assert_eq!(metadata_calls, 12, "three 4-disk pools must fan out metadata exactly once each");
        let mut reader = prepared.into_reader().await.expect("prepared body reader should open");
        assert_eq!(
            calls.total(disk_call_counters::KIND_READ_VERSION),
            metadata_calls,
            "the selected pool must reuse its prepared metadata"
        );
        let mut restored = Vec::new();
        reader
            .stream
            .read_to_end(&mut restored)
            .await
            .expect("prepared body should stream");
        assert_eq!(restored, payload);
    }

    #[tokio::test]
    #[serial_test::serial(body_cache_hook)]
    async fn select_snapshot_revalidates_metadata_across_three_pools() {
        let (_first_dirs, first_set) = make_local_set_disks(4, 2).await;
        let (_second_dirs, second_set) = make_local_set_disks(4, 2).await;
        let (_third_dirs, third_set) = make_local_set_disks(4, 2).await;
        let store = Arc::new(new_prepared_reader_test_store(&[first_set, second_set, third_set]).await);
        let bucket = "select-snapshot-three-pools";
        let object = "object.bin";
        let payload = b"select-snapshot-three-pool-payload-".repeat(40_000);
        let write_opts = ObjectOptions {
            no_lock: true,
            ..Default::default()
        };

        for pool in &store.pools {
            pool.make_bucket(bucket, &MakeBucketOptions::default())
                .await
                .expect("bucket should be created in each pool");
        }
        let mut put_reader = PutObjReader::from_vec(payload.clone());
        store.pools[2]
            .put_object(bucket, object, &mut put_reader, &write_opts)
            .await
            .expect("object should be written only to the third pool");

        let calls = disk_call_counters::observe(object);
        let snapshot = store
            .prepare_select_object_snapshot(bucket, object, &HeaderMap::new(), &ObjectOptions::default())
            .await
            .expect("SelectObjectContent snapshot should resolve the third-pool object");
        assert_eq!(snapshot.object_info().size, payload.len() as i64);
        let metadata_calls = calls.total(disk_call_counters::KIND_READ_VERSION);
        assert_eq!(metadata_calls, 12, "three 4-disk pools must fan out metadata exactly once each");

        let mut reader = snapshot.open_reader(None).await.expect("snapshot body reader should open");
        assert_eq!(
            calls.total(disk_call_counters::KIND_READ_VERSION),
            metadata_calls * 2,
            "each range must select the authoritative winner across all pools"
        );
        let mut restored = Vec::new();
        reader
            .stream
            .read_to_end(&mut restored)
            .await
            .expect("snapshot body should stream");
        assert_eq!(restored, payload);

        // A later authoritative winner can be in a different pool. Reopening
        // only the initially selected pool would silently keep stale metadata.
        let mut replacement = PutObjReader::from_vec(b"new-pool-winner".to_vec());
        store.pools[0]
            .put_object(bucket, object, &mut replacement, &ObjectOptions::default())
            .await
            .expect("normal overwrite in another pool");
        assert!(matches!(
            snapshot.open_reader(None).await,
            Err(SelectObjectSnapshotReadError::Consistency(SnapshotConsistencyError::ObjectChanged))
        ));
    }

    #[tokio::test]
    #[serial_test::serial(body_cache_hook)]
    async fn legacy_reader_reuses_selected_pool_metadata() {
        let (_first_dirs, first_set) = make_local_set_disks(4, 2).await;
        let (_second_dirs, second_set) = make_local_set_disks(4, 2).await;
        let store = new_prepared_reader_test_store(&[first_set, second_set]).await;
        let bucket = "legacy-reader-second-pool";
        let object = "object.bin";
        let payload = b"legacy-reader-second-pool-payload-".repeat(40_000);
        let opts = ObjectOptions {
            no_lock: true,
            ..Default::default()
        };

        for pool in &store.pools {
            pool.make_bucket(bucket, &MakeBucketOptions::default())
                .await
                .expect("bucket should be created in each pool");
        }
        let mut put_reader = PutObjReader::from_vec(payload.clone());
        store.pools[1]
            .put_object(bucket, object, &mut put_reader, &opts)
            .await
            .expect("object should be written only to the second pool");

        clear_get_object_body_cache_hook();
        let hook = Arc::new(CountingMissHook {
            calls: AtomicUsize::new(0),
        });
        register_get_object_body_cache_hook(Arc::clone(&hook) as Arc<dyn GetObjectBodyCacheHook>);
        let _hook_guard = BodyCacheHookGuard;

        let calls = disk_call_counters::observe(object);
        let mut reader = store
            .handle_get_object_reader(bucket, object, None, HeaderMap::new(), &opts)
            .await
            .expect("legacy reader should resolve the second-pool object");
        assert_eq!(
            hook.calls.load(Ordering::Relaxed),
            1,
            "legacy reader must probe the body cache exactly once"
        );
        assert_eq!(reader.body_source, GetObjectBodySource::HookMissed);
        assert!(
            calls.total(disk_call_counters::KIND_READ_VERSION) <= 8,
            "legacy reader must fan out each 4-disk pool at most once"
        );
        let mut restored = Vec::new();
        reader
            .stream
            .read_to_end(&mut restored)
            .await
            .expect("legacy reader body should stream");
        assert_eq!(restored, payload);
    }

    fn prepared_pool_test_status(id: usize, suspended: bool) -> PoolStatus {
        PoolStatus {
            id,
            cmd_line: format!("prepared-pool-{id}"),
            last_update: OffsetDateTime::now_utc(),
            decommission: suspended.then(|| PoolDecommissionInfo {
                start_time: Some(OffsetDateTime::now_utc()),
                ..Default::default()
            }),
        }
    }

    #[tokio::test]
    #[serial_test::serial(body_cache_hook)]
    async fn prepared_reader_refetches_when_final_pool_state_changes_winner() {
        let (_dirs, set_disks) = make_local_set_disks(4, 2).await;
        let store = Arc::new(new_prepared_reader_test_store(&[Arc::clone(&set_disks), Arc::clone(&set_disks)]).await);
        let bucket = "prepared-reader-pool-state-fallback";
        let object = "object.bin";
        let payload = b"pool-state fallback payload".repeat(8_000);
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
            .expect("shared object should be written");

        let calls = disk_call_counters::observe(object);
        let barrier = crate::store::rebalance::PreparedPoolReadFallbackBarrier::install(object, false);
        let read_store = Arc::clone(&store);
        let read_opts = opts.clone();
        let read = tokio::spawn(async move {
            read_store
                .prepare_get_object_reader(bucket, object, None, HeaderMap::new(), &read_opts)
                .await
        });
        barrier.wait_after_fanout().await;
        *store.pool_meta.write().await = PoolMeta {
            pools: vec![prepared_pool_test_status(0, false), prepared_pool_test_status(1, true)],
            ..Default::default()
        };
        barrier.release_after_fanout();

        let prepared = read
            .await
            .expect("prepared read task should not panic")
            .expect("final active pool should be refetched");
        assert!(Arc::ptr_eq(&prepared.pool, &store.pools[0]));
        assert_eq!(
            calls.total(disk_call_counters::KIND_READ_VERSION),
            12,
            "two initial 4-disk fanouts plus one fallback refetch are required"
        );
        let mut reader = prepared.into_reader().await.expect("fallback body reader should open");
        let mut restored = Vec::new();
        reader
            .stream
            .read_to_end(&mut restored)
            .await
            .expect("fallback body should stream");
        assert_eq!(restored, payload);
    }

    #[tokio::test]
    #[serial_test::serial(body_cache_hook)]
    async fn prepared_reader_fallback_rejects_generation_change_before_refetch() {
        let (_dirs, set_disks) = make_local_set_disks(4, 2).await;
        let store = Arc::new(new_prepared_reader_test_store(&[Arc::clone(&set_disks), Arc::clone(&set_disks)]).await);
        let bucket = "prepared-reader-pool-state-generation-change";
        let object = "object.bin";
        let opts = ObjectOptions {
            no_lock: true,
            ..Default::default()
        };

        set_disks
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("bucket should be created");
        let mut initial_reader = PutObjReader::from_vec(b"initial generation".to_vec());
        set_disks
            .put_object(bucket, object, &mut initial_reader, &opts)
            .await
            .expect("initial object should be written");

        let barrier = crate::store::rebalance::PreparedPoolReadFallbackBarrier::install(object, true);
        let read_store = Arc::clone(&store);
        let read_opts = opts.clone();
        let read = tokio::spawn(async move {
            read_store
                .prepare_get_object_reader(bucket, object, None, HeaderMap::new(), &read_opts)
                .await
        });
        barrier.wait_after_fanout().await;
        *store.pool_meta.write().await = PoolMeta {
            pools: vec![prepared_pool_test_status(0, false), prepared_pool_test_status(1, true)],
            ..Default::default()
        };
        barrier.release_after_fanout();
        barrier.wait_before_refetch().await;

        let mut replacement_reader = PutObjReader::from_vec(b"replacement generation".to_vec());
        set_disks
            .put_object(bucket, object, &mut replacement_reader, &opts)
            .await
            .expect("replacement generation should be written before fallback refetch");
        barrier.release_before_refetch();

        let error = match read.await.expect("prepared read task should not panic") {
            Ok(_) => panic!("changed fallback generation must not be accepted"),
            Err(error) => error,
        };
        assert_eq!(error, Error::ErasureReadQuorum);
    }

    #[tokio::test]
    #[serial_test::serial(body_cache_hook)]
    async fn prepared_reader_rejects_latest_delete_marker_without_refetching_metadata() {
        let ctx = Arc::new(crate::runtime::instance::InstanceContext::new());
        let (_first_dirs, first_set) = make_local_set_disks_with_ctx(4, 2, Arc::clone(&ctx)).await;
        let (_second_dirs, second_set) = make_local_set_disks_with_ctx(4, 2, Arc::clone(&ctx)).await;
        let store = new_prepared_reader_test_store_with_ctx(&[Arc::clone(&first_set), Arc::clone(&second_set)], ctx).await;
        let bucket = "prepared-reader-latest-delete-marker";
        let object = "versioned-object.bin";
        let versioned_opts = ObjectOptions {
            no_lock: true,
            versioned: true,
            object_lock_config_snapshot: Some(Arc::new(ObjectLockConfigSnapshot::new(ObjectLockConfigState::ConfirmedAbsent))),
            ..Default::default()
        };

        for set_disks in [&first_set, &second_set] {
            set_disks
                .make_bucket(bucket, &MakeBucketOptions::default())
                .await
                .expect("bucket should be created");
        }
        let mut older_reader = PutObjReader::from_vec(b"older visible generation".to_vec());
        first_set
            .put_object(bucket, object, &mut older_reader, &versioned_opts)
            .await
            .expect("older object should be written");
        let mut hidden_reader = PutObjReader::from_vec(b"hidden generation".to_vec());
        second_set
            .put_object(bucket, object, &mut hidden_reader, &versioned_opts)
            .await
            .expect("newer object should be written");
        let marker = second_set
            .delete_object(bucket, object, versioned_opts.clone())
            .await
            .expect("delete marker should be committed");
        assert!(marker.delete_marker);

        let calls = disk_call_counters::observe(object);
        let error = match store
            .prepare_get_object_reader(
                bucket,
                object,
                None,
                HeaderMap::new(),
                &ObjectOptions {
                    no_lock: true,
                    versioned: true,
                    ..Default::default()
                },
            )
            .await
        {
            Ok(_) => panic!("latest delete marker should hide the older live object"),
            Err(error) => error,
        };

        assert!(is_err_object_not_found(&error));
        assert!(
            calls.total(disk_call_counters::KIND_READ_VERSION) <= 8,
            "delete-marker resolution must fan out each pool at most once"
        );
    }

    #[tokio::test]
    #[serial_test::serial(body_cache_hook)]
    async fn prepared_reader_explicit_version_reuses_the_matching_pool_metadata() {
        let (_first_dirs, first_set) = make_local_set_disks(4, 2).await;
        let (_second_dirs, second_set) = make_local_set_disks(4, 2).await;
        let store = new_prepared_reader_test_store(&[Arc::clone(&first_set), Arc::clone(&second_set)]).await;
        let bucket = "prepared-reader-explicit-version";
        let object = "versioned-object.bin";
        let payload = b"explicit version from first pool".repeat(8_000);
        let versioned_opts = ObjectOptions {
            no_lock: true,
            versioned: true,
            object_lock_config_snapshot: Some(Arc::new(ObjectLockConfigSnapshot::new(ObjectLockConfigState::ConfirmedAbsent))),
            ..Default::default()
        };

        for set_disks in [&first_set, &second_set] {
            set_disks
                .make_bucket(bucket, &MakeBucketOptions::default())
                .await
                .expect("bucket should be created");
        }
        let mut first_reader = PutObjReader::from_vec(payload.clone());
        let first = first_set
            .put_object(bucket, object, &mut first_reader, &versioned_opts)
            .await
            .expect("requested version should be written to the first pool");
        let mut second_reader = PutObjReader::from_vec(b"different pool version".to_vec());
        second_set
            .put_object(bucket, object, &mut second_reader, &versioned_opts)
            .await
            .expect("a different version should be written to the second pool");

        let requested_version = first
            .version_id
            .expect("versioned PUT should return a version id")
            .to_string();
        let read_opts = ObjectOptions {
            no_lock: true,
            versioned: true,
            version_id: Some(requested_version),
            ..Default::default()
        };
        let calls = disk_call_counters::observe(object);
        let prepared = store
            .prepare_get_object_reader(bucket, object, None, HeaderMap::new(), &read_opts)
            .await
            .expect("explicit version should resolve from the matching pool");
        assert_eq!(prepared.object_info().version_id, first.version_id);
        let metadata_calls = calls.total(disk_call_counters::KIND_READ_VERSION);
        assert!(metadata_calls <= 8, "explicit-version lookup must fan out each pool at most once");

        let mut reader = prepared
            .into_reader()
            .await
            .expect("prepared explicit-version body should open");
        assert_eq!(calls.total(disk_call_counters::KIND_READ_VERSION), metadata_calls);
        let mut restored = Vec::new();
        reader
            .stream
            .read_to_end(&mut restored)
            .await
            .expect("explicit-version body should stream");
        assert_eq!(restored, payload);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn select_snapshot_locks_the_hashed_set_in_every_pool() {
        let (_first_dirs, first_set) = make_local_set_disks(4, 2).await;
        let (_second_dirs, second_set) = make_local_set_disks(4, 2).await;
        let store = Arc::new(new_prepared_reader_test_store(&[first_set, second_set]).await);
        let bucket = "select-snapshot-all-pools";
        let object = "object.bin";
        let payload = b"second-pool-snapshot".to_vec();
        let no_lock_opts = ObjectOptions {
            no_lock: true,
            ..Default::default()
        };

        for pool in &store.pools {
            pool.make_bucket(bucket, &MakeBucketOptions::default())
                .await
                .expect("bucket should be created in each pool");
        }
        let mut put_reader = PutObjReader::from_vec(payload.clone());
        store.pools[1]
            .put_object(bucket, object, &mut put_reader, &no_lock_opts)
            .await
            .expect("object should be written only to the second pool");

        let snapshot = store
            .prepare_select_object_snapshot(bucket, object, &HeaderMap::new(), &ObjectOptions::default())
            .await
            .expect("snapshot should resolve the second-pool object");
        drop(acquire_pool_writer(&store, 0, bucket, object).await);
        drop(acquire_pool_writer(&store, 1, bucket, object).await);
        let snapshot = Arc::new(snapshot);
        let barrier = SelectRangeBarrierGuard::install(bucket, object);
        let opening = tokio::spawn({
            let snapshot = Arc::clone(&snapshot);
            async move { snapshot.open_reader(None).await }
        });
        barrier.wait().await;
        assert_pool_writer_is_blocked(&store, 0, bucket, object).await;
        assert_pool_writer_is_blocked(&store, 1, bucket, object).await;
        drop(barrier);
        let mut reader = opening.await.expect("range task").expect("range opens");
        drop(acquire_pool_writer(&store, 0, bucket, object).await);
        drop(acquire_pool_writer(&store, 1, bucket, object).await);
        let mut restored = Vec::new();
        reader
            .stream
            .read_to_end(&mut restored)
            .await
            .expect("snapshot body should stream");
        assert_eq!(restored, payload);
        drop(reader);
        drop(snapshot);

        drop(acquire_pool_writer(&store, 0, bucket, object).await);
        drop(acquire_pool_writer(&store, 1, bucket, object).await);
    }

    // Phase 5 Slice 2 (backlog#939): the instance context flows down the whole
    // object graph — ECStore, its Sets, and their SetDisks must all carry the
    // same `Arc<InstanceContext>` in a single-instance deployment.
    #[tokio::test]
    async fn instance_context_flows_through_object_graph() {
        let store = new_read_lock_test_store().await;

        let sets = store.pools.first().expect("test store has one pool");
        assert!(
            std::sync::Arc::ptr_eq(&store.ctx, sets.instance_ctx()),
            "Sets must carry the store's instance context"
        );

        let set_disks = sets.disk_set.first().expect("pool has one set");
        assert!(
            std::sync::Arc::ptr_eq(sets.instance_ctx(), set_disks.instance_ctx()),
            "SetDisks must carry the Sets' instance context"
        );
    }

    // Phase 5 Slice 3 (backlog#939): a SetDisks sources its lock manager from
    // its instance context (not an independent process lookup), and in a
    // single-instance build that context aliases the process lock-manager
    // singleton — so the lock namespace is unchanged.
    #[tokio::test]
    async fn set_disks_lock_manager_comes_from_instance_context() {
        let store = new_read_lock_test_store().await;
        let set_disks = store.pools[0].disk_set.first().expect("pool has one set");

        assert!(
            std::sync::Arc::ptr_eq(set_disks.local_lock_manager_for_test(), &set_disks.instance_ctx().lock_manager()),
            "SetDisks lock manager must be sourced from its instance context"
        );
        assert!(
            std::sync::Arc::ptr_eq(set_disks.local_lock_manager_for_test(), &rustfs_lock::get_global_lock_manager()),
            "single-instance lock manager must alias the process singleton"
        );
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn delete_objects_write_locks_cover_each_unique_object() {
        let store = new_read_lock_test_store().await;
        let objects = vec![
            ObjectToDelete {
                object_name: "beta".to_string(),
                ..Default::default()
            },
            ObjectToDelete {
                object_name: "alpha".to_string(),
                ..Default::default()
            },
            ObjectToDelete {
                object_name: "beta".to_string(),
                ..Default::default()
            },
        ];
        let mut opts = ObjectOptions::default();

        let (guards, failures) = store
            .acquire_delete_objects_write_locks("bucket", &objects, &mut opts)
            .await
            .expect("delete object locks should be acquired");

        assert!(failures.is_empty(), "uncontended keys must all lock: {failures:?}");
        assert_eq!(guards.len(), 2, "duplicate object names should share one namespace lock");
        assert!(opts.no_lock, "set layer should not reacquire locks already held by ECStore");
        assert!(
            opts.namespace_lock_fence.is_some(),
            "set layer must receive the outer write-lock loss fence"
        );

        let alpha_lock = store
            .handle_new_ns_lock("bucket", "alpha")
            .await
            .expect("alpha namespace lock should be created");
        let err = alpha_lock
            .get_read_lock(Duration::from_millis(20))
            .await
            .expect_err("batch delete write guard should block alpha readers");
        assert!(matches!(err, rustfs_lock::LockError::Timeout { .. }));

        drop(guards);
        alpha_lock
            .get_read_lock(Duration::from_secs(1))
            .await
            .expect("alpha read lock should be available after dropping batch guards");
    }

    #[tokio::test]
    async fn acquired_read_lock_marks_metadata_cache_safe_for_set_layer() {
        let store = new_read_lock_test_store().await;
        let mut opts = ObjectOptions::default();

        let guard = store
            .acquire_object_read_lock_if_needed("get_object", "bucket", "object", &mut opts)
            .await
            .expect("read lock should be acquired");

        assert!(guard.is_some(), "read lock should be held by the outer store layer");
        assert!(opts.no_lock, "set layer should not reacquire the object lock");
        assert!(
            opts.metadata_cache_safe,
            "metadata cache is safe only because the outer store layer acquired the read lock"
        );
    }

    #[tokio::test]
    async fn prelocked_read_request_does_not_mark_metadata_cache_safe() {
        let store = new_read_lock_test_store().await;
        let mut opts = ObjectOptions {
            no_lock: true,
            ..Default::default()
        };

        let guard = store
            .acquire_object_read_lock_if_needed("get_object", "bucket", "object", &mut opts)
            .await
            .expect("prelocked read should not acquire another lock");

        assert!(guard.is_none(), "prelocked caller should keep lock ownership outside ECStore");
        assert!(
            !opts.metadata_cache_safe,
            "generic no_lock callers must stay ineligible for metadata cache unless explicitly marked safe"
        );
    }

    // NOTE: #4877's `restore_transitioned_object_waits_for_existing_reader`
    // was removed with the whole-copy-back write lock it asserted
    // (backlog#1304): restore entry no longer serializes on the object lock.
    // The replacement semantics — non-blocking reads during the copy-back and
    // fast rejection of a concurrent restore — are covered end-to-end by
    // `restore_object_usecase_reports_ongoing_conflict`
    // (rustfs/src/app/lifecycle_transition_api_test.rs), while the SetDisks
    // transition matrix covers the final local commit. Restore-vs-reader data
    // protection lives in the inner put_object/complete_multipart_upload locks.
    #[tokio::test]
    #[serial_test::serial]
    async fn restore_accept_guard_serializes_concurrent_accepts() {
        // backlog#1304: the accept guard is the compare-and-set boundary for
        // the restore ongoing flag — a second accept of the same object must
        // wait behind (here: time out on) the first.
        let store = Arc::new(new_read_lock_test_store().await);
        let _first = store
            .acquire_restore_accept_guard("bucket", "object")
            .await
            .expect("first accept guard should be acquired");

        let err = temp_env::async_with_vars([(rustfs_config::ENV_OBJECT_LOCK_ACQUIRE_TIMEOUT, Some("1"))], async {
            match store.acquire_restore_accept_guard("bucket", "object").await {
                Ok(_) => panic!("second accept guard must wait behind the first"),
                Err(err) => err,
            }
        })
        .await;

        assert!(matches!(err, StorageError::Lock(rustfs_lock::LockError::Timeout { .. })));
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn restore_worker_guard_proves_generation_liveness_until_drop() {
        let store = Arc::new(new_read_lock_test_store().await);
        let operation_id = Uuid::from_u128(1);

        let first = store
            .acquire_restore_worker_guard(operation_id)
            .await
            .expect("first worker must own its newly generated lock");
        assert!(
            store
                .try_acquire_restore_worker_guard(operation_id)
                .await
                .expect("a contended liveness probe should remain typed")
                .is_none(),
            "the same generation must remain live while its worker guard is held"
        );

        drop(first);
        assert!(
            store
                .try_acquire_restore_worker_guard(operation_id)
                .await
                .expect("post-drop liveness probe should not fail")
                .is_some(),
            "dropping the worker guard must make the orphan generation recoverable"
        );
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn reader_lock_is_held_when_optimization_is_disabled() {
        temp_env::async_with_vars([(rustfs_config::ENV_OBJECT_LOCK_OPTIMIZATION_ENABLE, Some("false"))], async {
            let manager = Arc::new(rustfs_lock::GlobalLockManager::new());
            let lock = rustfs_lock::NamespaceLock::with_local_manager("test".to_string(), manager);
            let key = rustfs_lock::ObjectKey::new("bucket", "object");
            let read_guard = lock
                .get_read_lock(key.clone(), "reader", Duration::from_secs(1))
                .await
                .expect("read lock should be acquired");
            let read_guard = ObjectLockDiagGuard::new(
                read_guard,
                true,
                "test_get_object",
                Some("bucket".to_string()),
                Some("object".to_string()),
                Some("reader".to_string()),
                ObjectLockDiagMode::Read,
            );
            let reader = GetObjectReader {
                stream: Box::new(Cursor::new(Vec::<u8>::new())),
                object_info: ObjectInfo::default(),
                buffered_body: None,
                body_source: Default::default(),
            };

            let reader = ECStore::attach_read_lock_guard(reader, Some(read_guard));

            lock.get_write_lock(key.clone(), "writer", Duration::from_millis(20))
                .await
                .expect_err("reader should hold the read lock");
            drop(reader);
            lock.get_write_lock(key, "writer", Duration::from_secs(1))
                .await
                .expect("dropping the reader should release the read lock");
        })
        .await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn reader_lock_is_not_held_for_stream_when_optimization_is_enabled() {
        temp_env::async_with_vars([(rustfs_config::ENV_OBJECT_LOCK_OPTIMIZATION_ENABLE, Some("true"))], async {
            let manager = Arc::new(rustfs_lock::GlobalLockManager::new());
            let lock = rustfs_lock::NamespaceLock::with_local_manager("test".to_string(), manager);
            let key = rustfs_lock::ObjectKey::new("bucket", "object");
            let read_guard = lock
                .get_read_lock(key.clone(), "reader", Duration::from_secs(1))
                .await
                .expect("read lock should be acquired");
            let read_guard = ObjectLockDiagGuard::new(
                read_guard,
                true,
                "test_get_object",
                Some("bucket".to_string()),
                Some("object".to_string()),
                Some("reader".to_string()),
                ObjectLockDiagMode::Read,
            );
            let reader = GetObjectReader {
                stream: Box::new(Cursor::new(vec![1, 2, 3])),
                object_info: ObjectInfo::default(),
                buffered_body: None,
                body_source: Default::default(),
            };

            let reader = ECStore::attach_read_lock_guard(reader, Some(read_guard));

            lock.get_write_lock(key, "writer", Duration::from_secs(1))
                .await
                .expect("lock optimization should release the read lock before returning the stream");
            drop(reader);
        })
        .await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn reader_lock_is_not_held_for_buffered_body_when_optimization_is_enabled() {
        temp_env::async_with_vars([(rustfs_config::ENV_OBJECT_LOCK_OPTIMIZATION_ENABLE, Some("true"))], async {
            let manager = Arc::new(rustfs_lock::GlobalLockManager::new());
            let lock = rustfs_lock::NamespaceLock::with_local_manager("test".to_string(), manager);
            let key = rustfs_lock::ObjectKey::new("bucket", "object");
            let read_guard = lock
                .get_read_lock(key.clone(), "reader", Duration::from_secs(1))
                .await
                .expect("read lock should be acquired");
            let read_guard = ObjectLockDiagGuard::new(
                read_guard,
                true,
                "test_get_object",
                Some("bucket".to_string()),
                Some("object".to_string()),
                Some("reader".to_string()),
                ObjectLockDiagMode::Read,
            );
            let reader = GetObjectReader {
                stream: Box::new(Cursor::new(vec![1, 2, 3])),
                object_info: ObjectInfo::default(),
                buffered_body: Some(Bytes::from_static(b"123")),
                body_source: Default::default(),
            };

            let reader = ECStore::attach_read_lock_guard(reader, Some(read_guard));

            lock.get_write_lock(key, "writer", Duration::from_secs(1))
                .await
                .expect("buffered reader should release the read lock immediately");
            drop(reader);
        })
        .await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn reader_lock_is_released_after_stream_eof() {
        temp_env::async_with_vars([(rustfs_config::ENV_OBJECT_LOCK_OPTIMIZATION_ENABLE, Some("false"))], async {
            let manager = Arc::new(rustfs_lock::GlobalLockManager::new());
            let lock = rustfs_lock::NamespaceLock::with_local_manager("test".to_string(), manager);
            let key = rustfs_lock::ObjectKey::new("bucket", "object");
            let read_guard = lock
                .get_read_lock(key.clone(), "reader", Duration::from_secs(1))
                .await
                .expect("read lock should be acquired");
            let read_guard = ObjectLockDiagGuard::new(
                read_guard,
                true,
                "test_get_object",
                Some("bucket".to_string()),
                Some("object".to_string()),
                Some("reader".to_string()),
                ObjectLockDiagMode::Read,
            );
            let reader = GetObjectReader {
                stream: Box::new(Cursor::new(vec![1, 2, 3])),
                object_info: ObjectInfo::default(),
                buffered_body: None,
                body_source: Default::default(),
            };

            let mut reader = ECStore::attach_read_lock_guard(reader, Some(read_guard));
            let mut output = Vec::new();
            reader.stream.read_to_end(&mut output).await.expect("reader should reach EOF");
            assert_eq!(output, vec![1, 2, 3]);

            lock.get_write_lock(key, "writer", Duration::from_secs(1))
                .await
                .expect("EOF should release the read lock before the reader is dropped");
            drop(reader);
        })
        .await;
    }

    async fn store_with_lock_domains(topology: &str) -> (Vec<tempfile::TempDir>, Arc<ECStore>) {
        let ctx = Arc::new(crate::runtime::instance::InstanceContext::new());
        let clients: Vec<Arc<dyn rustfs_lock::LockClient>> = (0..4)
            .map(|_| {
                Arc::new(rustfs_lock::LocalClient::with_manager(Arc::new(rustfs_lock::GlobalLockManager::Enabled(
                    Arc::new(rustfs_lock::FastObjectLockManager::new()),
                )))) as Arc<dyn rustfs_lock::LockClient>
            })
            .collect();
        let domains = match topology {
            "disjoint" => vec![vec![clients[0].clone()], vec![clients[1].clone()]],
            "identical" => vec![clients[..3].to_vec(), clients[..3].to_vec()],
            "overlapping" => vec![clients[..3].to_vec(), clients[1..].to_vec()],
            "rebalance" => vec![vec![clients[0].clone()], vec![clients[1].clone()], vec![clients[2].clone()]],
            _ => panic!("unknown lock topology"),
        };
        let mut dirs = Vec::new();
        let mut sets = Vec::with_capacity(domains.len());
        for _ in &domains {
            let (set_dirs, set) = make_local_set_disks_with_ctx(4, 2, Arc::clone(&ctx)).await;
            dirs.extend(set_dirs);
            sets.push(set);
        }
        let mut store = new_prepared_reader_test_store_with_ctx(&sets, Arc::clone(&ctx)).await;
        for (pool, lockers) in store.pools.iter_mut().zip(domains) {
            let mut set = (*pool.disk_set[0]).clone();
            set.lockers = lockers;
            Arc::make_mut(pool).disk_set[0] = Arc::new(set);
        }
        let store = Arc::new(store);
        crate::bucket::metadata_sys::init_bucket_metadata_sys(Arc::clone(&store), Vec::new()).await;
        (dirs, store)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn rebalance_publication_excludes_deletes_in_a_disjoint_fixed_domain() {
        use crate::services::rebalance::{RebalStatus, RebalanceMeta, RebalanceStats};
        use crate::set_disk::{PutObjectCommitBarrier, PutObjectCommitPause};

        let (_dirs, store) = store_with_lock_domains("rebalance").await;
        let bucket = "rebalance-fixed-domain";
        let key = "migrating.bin";
        store
            .handle_make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("create the three-pool bucket");
        store.pools[1]
            .put_object(bucket, key, &mut PutObjReader::from_vec(vec![1; 4097]), &ObjectOptions::default())
            .await
            .expect("seed pool one");
        let reader = store.pools[1]
            .get_object_reader(
                bucket,
                key,
                None,
                HeaderMap::new(),
                &ObjectOptions {
                    no_lock: true,
                    raw_data_movement_read: true,
                    ..Default::default()
                },
            )
            .await
            .expect("open the rebalance source");
        store.ctx.update_erasure_type(SetupType::DistErasure).await;
        // Only pool two can receive the copy. The fixed delete domain in
        // pool zero shares no voters with either participating physical set.
        let mut source = RebalanceStats {
            participating: true,
            ..Default::default()
        };
        source.info.status = RebalStatus::Started;
        *store.rebalance_meta.write().await = Some(RebalanceMeta {
            pool_stats: vec![source.clone(), source, Default::default()],
            ..Default::default()
        });
        let paused = PutObjectCommitBarrier::install(bucket, key, PutObjectCommitPause::AfterNamespace);
        let mut migration = Box::pin(crate::data_movement::migrate_object(
            Arc::clone(&store),
            1,
            bucket.to_owned(),
            reader,
            None,
            "test_rebalance_fixed_domain",
        ));
        tokio::select! {
            () = paused.wait_until_paused() => {}
            result = &mut migration => panic!("migration finished before namespace admission: {result:?}"),
        }
        let fixed = store
            .new_ns_lock(bucket, key)
            .await
            .expect("create the delete namespace probe");
        let result = fixed.get_write_lock(Duration::from_millis(100)).await;
        assert!(
            matches!(result, Err(rustfs_lock::LockError::Timeout { .. })),
            "rebalance must exclude both delete routes"
        );
        paused.release();
        tokio::time::timeout(Duration::from_secs(10), migration)
            .await
            .expect("finish after releasing the barrier")
            .expect("publish the copy");
        store.pools[2]
            .get_object_info(bucket, key, &ObjectOptions::default())
            .await
            .expect("target must be visible before the delete domain is released");
    }

    #[tokio::test]
    async fn rebalance_publication_extends_the_fixed_guard_over_shared_pool_voters() {
        let (_dirs, store) = store_with_lock_domains("overlapping").await;
        store.ctx.update_erasure_type(SetupType::DistErasure).await;
        let guards = tokio::time::timeout(
            Duration::from_secs(2),
            store.acquire_data_movement_publication_write_locks("rebalance-overlap", "payload", 1, 0, true),
        )
        .await
        .expect("publication must not wait on its own fixed-domain voters")
        .expect("extend to the overlapping source domain");
        assert_eq!(guards.len(), 2);
    }

    #[tokio::test]
    async fn multipool_put_and_singleton_bulk_delete_wait_for_the_same_first_vote() {
        let ctx = Arc::new(crate::runtime::instance::InstanceContext::new());
        let (_dirs, set) = make_local_set_disks_with_ctx(4, 2, Arc::clone(&ctx)).await;
        let mut store = new_prepared_reader_test_store_with_ctx(&[Arc::clone(&set), set], ctx).await;
        store.ctx.update_erasure_type(SetupType::DistErasure).await;
        let voters = [
            Arc::new(rustfs_lock::FastObjectLockManager::new()),
            Arc::new(rustfs_lock::FastObjectLockManager::new()),
        ];
        let pool = Arc::make_mut(&mut store.pools[0]);
        Arc::make_mut(&mut pool.disk_set[0]).lockers = voters
            .iter()
            .map(|voter| {
                let manager = rustfs_lock::GlobalLockManager::Enabled(Arc::clone(voter));
                Arc::new(rustfs_lock::LocalClient::with_manager(Arc::new(manager))) as Arc<dyn rustfs_lock::LockClient>
            })
            .collect();
        let bucket = "hotkey-delete";
        let object = "target/0000";
        let key = rustfs_lock::ObjectKey::new(bucket, object);
        let entries = vec![
            ObjectToDelete {
                object_name: object.to_owned(),
                ..Default::default()
            };
            16
        ];
        let mut opts = ObjectOptions::default();

        // With two mandatory voters, neither contender may hold the second vote while the first is busy.
        let anchor = voters[0]
            .acquire_write_lock(key.clone(), "holder")
            .await
            .expect("hold first vote");
        tokio::time::pause();
        let mut put = Box::pin(store.acquire_object_write_lock("put_object_commit", bucket, object));
        let mut delete = Box::pin(store.acquire_delete_objects_write_locks(bucket, &entries, &mut opts));
        tokio::select! {
            _ = &mut put => panic!("PUT finished without both votes"),
            _ = &mut delete => panic!("DELETE finished without both votes"),
            _ = tokio::time::sleep(Duration::from_millis(200)) => {}
        }
        assert_eq!(voters[1].get_metrics().shard_metrics.total_acquisitions(), 0);
        drop(anchor);
        tokio::time::resume();
        let ((), ()) = tokio::join!(async { drop(put.await.expect("PUT should reach quorum")) }, async {
            let (guards, failures) = delete.await.expect("DELETE should reach quorum");
            assert!(failures.is_empty());
            assert_eq!(guards.len(), 1);
        });
        assert_eq!(voters[1].get_metrics().shard_metrics.total_acquisitions(), 2);
    }

    #[tokio::test]
    async fn tier_predecessor_replay_extends_the_fixed_guard_over_shared_pool_voters() {
        let (_dirs, store) = store_with_lock_domains("overlapping").await;
        store.ctx.update_erasure_type(SetupType::DistErasure).await;
        let bucket = "tier-replay";
        let object = "directory/entry";
        let mut opts = ObjectOptions::default();
        let _fixed = store
            .acquire_object_write_lock_if_needed("delete_object", bucket, object, &mut opts)
            .await
            .unwrap();
        let remaining = tokio::time::timeout(
            Duration::from_secs(2),
            store.acquire_remaining_physical_object_write_locks("tier_delete_dispatch_predecessor_replay", bucket, object, &opts),
        )
        .await
        .expect("replay should reuse the fixed object's grants")
        .unwrap();
        assert_eq!(remaining.len(), 1);
    }

    #[tokio::test]
    async fn overlapping_pool_voters_accept_put_borrowed_condition_and_multipart_completion() {
        use crate::object_api::WriteCommitGuard;
        use crate::storage_api_contracts::{
            multipart::{CompletePart, MultipartOperations},
            object::HTTPPreconditions,
        };
        let (_dirs, store) = store_with_lock_domains("overlapping").await;
        let bucket = "overlapping-write-owners";
        let key = "catalog.json";
        store.handle_make_bucket(bucket, &MakeBucketOptions::default()).await.unwrap();
        store.pools[1]
            .put_object(bucket, key, &mut PutObjReader::from_vec(b"seed".to_vec()), &ObjectOptions::default())
            .await
            .unwrap();
        store.ctx.update_erasure_type(SetupType::DistErasure).await;
        let opts = ObjectOptions::default();
        tokio::time::timeout(Duration::from_secs(10), async {
            let original = store
                .put_object(bucket, key, &mut PutObjReader::from_vec(b"ordinary".to_vec()), &opts)
                .await
                .unwrap();
            {
                let fixed = store.new_ns_lock(bucket, key).await.unwrap();
                let guard = WriteCommitGuard::acquire(&fixed, get_lock_acquire_timeout()).await.unwrap();
                let mut conditional = ObjectOptions {
                    http_preconditions: Some(HTTPPreconditions {
                        if_match: original.etag,
                        ..Default::default()
                    }),
                    ..Default::default()
                };
                conditional.add_write_commit_guard(&guard);
                store
                    .put_object(bucket, key, &mut PutObjReader::from_vec(b"borrowed".to_vec()), &conditional)
                    .await
                    .unwrap();
            }
            let upload = store.new_multipart_upload(bucket, key, &opts).await.unwrap();
            let part = store
                .put_object_part(
                    bucket,
                    key,
                    &upload.upload_id,
                    1,
                    &mut PutObjReader::from_vec(b"multipart".to_vec()),
                    &opts,
                )
                .await
                .unwrap();
            let completed = store
                .clone()
                .complete_multipart_upload(
                    bucket,
                    key,
                    &upload.upload_id,
                    vec![CompletePart {
                        part_num: part.part_num,
                        etag: part.etag,
                        ..Default::default()
                    }],
                    &opts,
                )
                .await
                .unwrap();
            let current = store.get_object_info(bucket, key, &opts).await.unwrap();
            assert_eq!(current.etag, completed.etag);
        })
        .await
        .expect("overlapping quorums must not wait on their own grants");
    }

    async fn assert_delete_excludes_recovery_across_pool_lock_domains(topology: &str, batch: bool) {
        let (_dirs, store) = store_with_lock_domains(topology).await;
        let ctx = &store.ctx;
        let bucket = "delete-nonzero-pool-lock";
        let object = "object.bin";
        store
            .handle_make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("create the bucket in both pools");
        if batch {
            // Latest-marker routing sends this batch only to the nonzero pool,
            // so the cleanup barrier observes its prepared journal directly.
            store
                .update_bucket_metadata_config(
                    bucket,
                    crate::bucket::metadata::BUCKET_VERSIONING_CONFIG,
                    b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>".to_vec(),
                )
                .await
                .expect("enable versioning for the routed batch");
        }
        let target = store.pools[1].get_disks_by_key(object);
        let source = target
            .put_object(
                bucket,
                object,
                &mut PutObjReader::from_vec(b"delete lock regression".to_vec()),
                &ObjectOptions {
                    versioned: batch,
                    ..Default::default()
                },
            )
            .await
            .expect("seed an object only in the nonzero pool");
        ctx.update_erasure_type(SetupType::DistErasure).await;

        let object_barrier = (!batch).then(|| crate::set_disk::DeleteObjectCommitBarrier::install(bucket, object));
        let batch_barrier = batch.then(|| crate::set_disk::DeleteCleanupBarrier::install(bucket));
        let delete_store = Arc::clone(&store);
        let delete = tokio::spawn(async move {
            if batch {
                let (_, errors) = delete_store
                    .delete_objects(
                        bucket,
                        vec![ObjectToDelete {
                            object_name: object.to_owned(),
                            ..Default::default()
                        }],
                        ObjectOptions::default(),
                    )
                    .await;
                match errors.into_iter().flatten().next() {
                    Some(error) => Err(error),
                    None => Ok(()),
                }
            } else {
                delete_store
                    .delete_object(bucket, object, ObjectOptions::default())
                    .await
                    .map(|_| ())
            }
        });
        if let Some(barrier) = &object_barrier {
            barrier.wait_until_paused().await;
        }
        if let Some(barrier) = &batch_barrier {
            barrier.wait_until_paused().await;
        }
        let recovery_store = Arc::clone(&store);
        let mut recovery = tokio::spawn(async move {
            recovery_store
                .recover_delete_transactions_at_incarnation(
                    bucket,
                    Some(object),
                    None,
                    &HealOpts {
                        pool: Some(1),
                        set: Some(0),
                        ..Default::default()
                    },
                )
                .await
        });
        let early_recovery = tokio::time::timeout(Duration::from_millis(100), &mut recovery).await;
        let recovery_was_blocked = early_recovery.is_err();
        if let Some(barrier) = &object_barrier {
            barrier.release();
        }
        if let Some(barrier) = &batch_barrier {
            barrier.release();
        }
        tokio::time::timeout(Duration::from_secs(10), delete)
            .await
            .expect("the delete should finish after releasing its commit barrier")
            .expect("the delete task should join")
            .expect("the delete should succeed");
        let recovered = match early_recovery {
            Ok(result) => result,
            Err(_) => tokio::time::timeout(Duration::from_secs(10), recovery)
                .await
                .expect("recovery should finish after the frontend delete"),
        };
        recovered
            .expect("the recovery task should join")
            .expect("recovery should succeed");
        assert!(
            recovery_was_blocked,
            "recovery must not inspect an in-flight frontend delete with {topology} pool lock clients"
        );
        if batch {
            let marker = target
                .get_object_info(bucket, object, &ObjectOptions::default())
                .await
                .expect("the versioned batch must publish a current delete marker");
            assert!(marker.delete_marker && marker.is_latest);
            assert_eq!(marker.num_versions, 2, "the source version must remain beside the new marker");
            assert_ne!(marker.version_id, source.version_id);
            let mut reader = target
                .get_object_reader(
                    bucket,
                    object,
                    None,
                    HeaderMap::new(),
                    &ObjectOptions {
                        version_id: Some(source.version_id.expect("versioned source identity").to_string()),
                        ..Default::default()
                    },
                )
                .await
                .expect("the original source version must remain readable");
            let mut body = Vec::new();
            reader
                .stream
                .read_to_end(&mut body)
                .await
                .expect("read the retained source version");
            assert_eq!(body, b"delete lock regression");
        } else {
            let error = target
                .get_object_info(bucket, object, &ObjectOptions::default())
                .await
                .expect_err("the deleted object must be absent");
            assert!(is_err_object_not_found(&error));
        }
    }

    #[tokio::test]
    #[serial_test::serial]
    #[serial_test::serial(storage_class_env)]
    async fn batch_delete_excludes_recovery_on_nonzero_pool() {
        assert_delete_excludes_recovery_across_pool_lock_domains("disjoint", true).await;
    }

    #[tokio::test]
    #[serial_test::serial]
    #[serial_test::serial(storage_class_env)]
    async fn delete_excludes_recovery_with_disjoint_pool_lock_clients() {
        assert_delete_excludes_recovery_across_pool_lock_domains("disjoint", false).await;
    }

    #[tokio::test]
    #[serial_test::serial]
    #[serial_test::serial(storage_class_env)]
    async fn delete_excludes_recovery_with_identical_pool_lock_clients() {
        assert_delete_excludes_recovery_across_pool_lock_domains("identical", false).await;
    }

    #[tokio::test]
    #[serial_test::serial]
    #[serial_test::serial(storage_class_env)]
    async fn delete_excludes_recovery_with_overlapping_pool_lock_clients() {
        assert_delete_excludes_recovery_across_pool_lock_domains("overlapping", false).await;
    }
}

#[cfg(test)]
mod missing_key_delete_quorum_tests {
    use super::*;
    use crate::bucket::metadata_sys::{init_bucket_metadata_sys, test_support::isolated_store_over_temp_disks};
    use crate::storage_api_contracts::bucket::{BucketOperations, BucketOptions, MakeBucketOptions};

    async fn degraded_store(bucket: &str) -> (Vec<tempfile::TempDir>, Arc<ECStore>) {
        let (dirs, store) = isolated_store_over_temp_disks().await;
        init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("create authoritative never-versioned bucket");
        store.pools[0].disk_set[0].disks.write().await[0] = None;
        let info = store
            .get_bucket_info(bucket, &BucketOptions::default())
            .await
            .expect("existing bucket must remain readable at quorum");
        assert_eq!(info.name, bucket);
        let lookup = store
            .get_object_info_for_delete(bucket, "never-existed", &ObjectOptions::default())
            .await;
        assert!(
            lookup.as_ref().is_err_and(is_err_object_not_found),
            "remaining disks must establish absence through production lookup: {lookup:?}"
        );
        (dirs, store)
    }

    #[tokio::test]
    async fn single_delete_missing_key_preserves_quorum_noop() {
        let (_dirs, store) = degraded_store("missing-key-quorum-single").await;
        let result = store
            .delete_object_with_tier_delete_journal("missing-key-quorum-single", "never-existed", ObjectOptions::default())
            .await;
        assert!(
            result.as_ref().is_err_and(is_err_object_not_found),
            "single missing-key delete must preserve its idempotent not-found outcome at quorum: {result:?}"
        );
    }

    #[tokio::test]
    async fn batch_delete_missing_key_preserves_quorum_noop() {
        let (_dirs, store) = degraded_store("missing-key-quorum-batch").await;
        let (_, errors, _) = store
            .delete_objects_with_tier_delete_journal_and_accounting(
                "missing-key-quorum-batch",
                vec![ObjectToDelete {
                    object_name: "never-existed".to_owned(),
                    ..Default::default()
                }],
                ObjectOptions::default(),
            )
            .await;
        assert_eq!(errors.len(), 1, "batch DELETE must return one result per key");
        assert!(
            errors.iter().all(Option::is_none),
            "batch missing-key delete must preserve its idempotent success at quorum: {errors:?}"
        );
    }

    #[cfg(not(windows))]
    #[tokio::test]
    async fn batch_delete_timeout_retains_physical_key_guard() {
        use crate::disk::os::prepared_publication_test_hooks as hooks;
        use crate::disk::{DiskAPI, ReadOptions};
        use crate::storage_api_contracts::object::ObjectIO;
        temp_env::async_with_vars([("RUSTFS_DELETE_RECOVERY_TIMEOUT_SECS", Some("30"))], async {
            let (_dirs, store) = isolated_store_over_temp_disks().await;
            init_bucket_metadata_sys(store.clone(), Vec::new()).await;
            let bucket = "review-batch-late-owner";
            let key = "object";
            store
                .make_bucket(bucket, &MakeBucketOptions::default())
                .await
                .expect("fixture bucket");
            let mut reader = PutObjReader::from_vec(vec![0x51; 1024 * 1024]);
            store
                .put_object(
                    bucket,
                    key,
                    &mut reader,
                    &ObjectOptions {
                        write_completion: crate::object_api::WriteCompletion::TailDrained,
                        ..Default::default()
                    },
                )
                .await
                .expect("seed real external object");
            let mut completed_reader = PutObjReader::from_vec(b"earlier window".to_vec());
            store
                .put_object(
                    bucket,
                    "completed-0",
                    &mut completed_reader,
                    &ObjectOptions {
                        write_completion: crate::object_api::WriteCompletion::TailDrained,
                        ..Default::default()
                    },
                )
                .await
                .expect("seed the key whose progress is checked");
            let disks = store.pools[0].disk_set[0].disk_inventory().await;
            let disk = disks[0].as_ref().expect("online drive");
            let info = disk
                .read_version("", bucket, key, "", &ReadOptions::default())
                .await
                .expect("seed metadata");
            assert!(!info.inline_data());
            let crate::disk::Disk::Local(local) = disk.as_ref() else {
                panic!("local disk");
            };
            let part = local
                .get_disk()
                .get_object_path_for_io(bucket, key)
                .expect("leased key")
                .join(info.data_dir.expect("external data directory").to_string())
                .join("part.1");
            let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
            let (release, release_rx) = std::sync::mpsc::channel::<()>();
            let hook = hooks::install_at(hooks::Stage::Remove, &part, move || {
                let _ = entered_tx.send(());
                let _ = release_rx.recv();
            });
            let mut entries = (0..BULK_DELETE_MIN_WINDOW_KEYS)
                .map(|i| ObjectToDelete {
                    object_name: format!("completed-{i}"),
                    ..Default::default()
                })
                .collect::<Vec<_>>();
            entries.push(ObjectToDelete {
                object_name: key.to_owned(),
                ..Default::default()
            });
            let deleting = store.clone();
            let delete = tokio::spawn(async move {
                deleting
                    .delete_objects_with_tier_delete_journal_and_accounting(bucket, entries, ObjectOptions::default())
                    .await
            });
            tokio::time::timeout(Duration::from_secs(10), entered_rx)
                .await
                .expect("physical cleanup entry")
                .expect("entry hook");
            assert!(part.exists(), "payload unlink has not run");
            // The other window has a real acknowledged key. Wait until its delete is
            // visible, then prove a writer can acquire it before the blocked batch returns.
            tokio::time::timeout(Duration::from_secs(15), async {
                loop {
                    match store.get_object_info(bucket, "completed-0", &ObjectOptions::default()).await {
                        Ok(_) => tokio::time::sleep(Duration::from_millis(10)).await,
                        Err(err) if is_err_object_not_found(&err) => break,
                        Err(err) => panic!("read completed key: {err}"),
                    }
                }
            })
            .await
            .expect("completed window must release its key while the other window is paused");
            let completed = store
                .handle_new_ns_lock(bucket, "completed-0")
                .await
                .expect("completed key lock");
            let completed_guard = completed.get_write_lock(Duration::from_secs(1)).await;
            let completed_available = completed_guard.is_ok();
            drop(completed_guard);
            assert!(!delete.is_finished(), "the unrelated disk operation must still be pending");
            // The remove hook proves the production settlement timer is armed.
            // Let sibling disks finish their real I/O before advancing this test's clock.
            tokio::time::timeout(Duration::from_secs(10), async {
                while disks[1..]
                    .iter()
                    .flatten()
                    .any(|disk| disk.metrics_snapshot().expect("local disk metrics").total_waiting > 0)
                {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .expect("sibling disks must drain");
            let timeouts = local.metrics_snapshot().total_errors_timeout;
            tokio::time::pause();
            tokio::time::advance(Duration::from_secs(30)).await;
            tokio::time::resume();
            let (_, errors, _) = tokio::time::timeout(Duration::from_secs(40), delete)
                .await
                .expect("real settlement timeout must return")
                .expect("delete task");
            assert_eq!(
                local.metrics_snapshot().total_errors_timeout,
                timeouts + 1,
                "the blocked drive must time out"
            );
            assert!(errors.iter().all(Option::is_none), "certified batch response: {errors:?}");
            assert!(
                store.ctx.namespace_commits_pending(),
                "background physical operation must retain its owner"
            );
            let ns = store.handle_new_ns_lock(bucket, key).await.expect("same production key lock");
            let probe = ns.get_write_lock(Duration::from_millis(300)).await;
            let acquired_while_pending = probe.is_ok();
            drop(probe);
            drop(release);
            drop(hook);
            assert!(completed_available, "a settled window retained its key guards for unrelated physical I/O");
            assert!(
                !acquired_while_pending,
                "batch released the exact-key guard while physical cleanup was still paused after its real recovery timeout"
            );
            let _released = ns
                .get_write_lock(Duration::from_secs(10))
                .await
                .expect("physical cleanup must eventually release the exact-key guard");
        })
        .await;
    }

    #[cfg(not(windows))]
    #[tokio::test]
    async fn guarded_exact_delete_cancellation_retains_actual_lifecycle_and_dispatch_owners() {
        use crate::disk::os::prepared_publication_test_hooks as hooks;
        use crate::disk::{DiskAPI, ReadOptions};
        let (_dirs, store) = isolated_store_over_temp_disks().await;
        init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let bucket = "guarded-delete-cancel-owner";
        let key = "object";
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("fixture bucket");
        let mut reader = PutObjReader::from_vec(vec![0x56; 1024 * 1024]);
        let info = store
            .put_object(
                bucket,
                key,
                &mut reader,
                &ObjectOptions {
                    write_completion: crate::object_api::WriteCompletion::TailDrained,
                    ..Default::default()
                },
            )
            .await
            .expect("external body");
        let incarnation = get_cached_bucket_incarnation_id_in(&store.ctx, bucket)
            .await
            .expect("incarnation");
        let lifecycle = Arc::new(
            store
                .acquire_bucket_incarnation_fence(bucket, incarnation)
                .await
                .expect("lifecycle guard"),
        );
        let dispatch_lock = store
            .handle_new_ns_lock(bucket, "job-dispatch")
            .await
            .expect("dispatch namespace");
        let dispatch = Arc::new(
            dispatch_lock
                .get_read_lock(Duration::from_secs(10))
                .await
                .expect("dispatch owner"),
        );
        let owner = Arc::new((lifecycle.clone(), dispatch.clone()));
        let observed_owner = Arc::downgrade(&owner);
        let mut options = ObjectOptions {
            expected_bucket_incarnation_id: Some(incarnation),
            delete_mutation_owner: Some(owner),
            ..Default::default()
        };
        options.add_namespace_lock_guard(&dispatch);
        drop(dispatch);
        let disks = store.pools[0].disk_set[0].disk_inventory().await;
        let disk = disks[0].as_ref().expect("online disk");
        let native = disk
            .read_version("", bucket, key, "", &ReadOptions::default())
            .await
            .expect("physical metadata");
        assert!(!native.inline_data(), "pause must target a real external payload");
        let crate::disk::Disk::Local(local) = disk.as_ref() else { panic!("local disk fixture") };
        let part = local
            .get_disk()
            .get_object_path_for_io(bucket, key)
            .expect("exact object path")
            .join(native.data_dir.expect("data directory").to_string())
            .join("part.1");
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release, release_rx) = std::sync::mpsc::channel::<()>();
        let hook = hooks::install_at(hooks::Stage::Remove, &part, move || {
            let _ = entered_tx.send(());
            let _ = release_rx.recv();
        });
        let deleting = store.clone();
        let delete = tokio::spawn(async move {
            deleting
                .delete_objects_with_tier_delete_journal_and_accounting_under_bucket_fence(
                    bucket,
                    vec![
                        ObjectToDelete {
                            object_name: key.to_owned(),
                            ..Default::default()
                        }
                        .with_expected_identity(info.data_dir, info.mod_time, false),
                    ],
                    options,
                    lifecycle,
                )
                .await
        });
        tokio::time::timeout(Duration::from_secs(10), entered_rx)
            .await
            .expect("native cleanup reached")
            .expect("pause observed");
        delete.abort();
        assert!(delete.await.expect_err("cancelled outer waiter").is_cancelled());
        assert!(observed_owner.upgrade().is_some(), "physical tail must retain actual supplied owners");
        let dispatch_result = dispatch_lock.get_write_lock(Duration::from_millis(100)).await;
        assert!(dispatch_result.is_err(), "dispatch writer remains excluded after cancellation");
        let lifecycle_lock = store
            .handle_new_ns_lock(bucket, crate::storage_api_contracts::bucket::BUCKET_LIFECYCLE_LOCK_OBJECT)
            .await
            .expect("lifecycle namespace");
        let lifecycle_result = lifecycle_lock.get_write_lock(Duration::from_millis(100)).await;
        assert!(lifecycle_result.is_err(), "lifecycle writer remains excluded after cancellation");
        drop(release);
        drop(hook);
        let _dispatch = dispatch_lock
            .get_write_lock(Duration::from_secs(10))
            .await
            .expect("native tail releases dispatch owner");
        let _lifecycle = lifecycle_lock
            .get_write_lock(Duration::from_secs(10))
            .await
            .expect("native tail releases lifecycle owner");
        assert!(observed_owner.upgrade().is_none(), "complete owner drains with physical work");
    }
}

/// The bulk-delete lock rounds are batched and per key: one `lock_batch` wave
/// per lock layer replaces one quorum round-trip per key, a locked-out key
/// fails alone, and the rest of the batch proceeds (rustfs/backlog#3146).
#[cfg(test)]
mod batch_delete_lock_tests {
    use super::*;
    use crate::bucket::metadata_sys::{init_bucket_metadata_sys, test_support::isolated_store_over_temp_disks};
    use crate::storage_api_contracts::bucket::{BucketOperations, MakeBucketOptions};

    async fn seeded_store(bucket: &str) -> (Vec<tempfile::TempDir>, Arc<ECStore>) {
        let (dirs, store) = isolated_store_over_temp_disks().await;
        init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("fixture bucket");
        for key in ["a-object", "b-object"] {
            let mut reader = PutObjReader::from_vec(vec![0x53; 4096]);
            store
                .put_object(
                    bucket,
                    key,
                    &mut reader,
                    &ObjectOptions {
                        write_completion: crate::object_api::WriteCompletion::TailDrained,
                        ..Default::default()
                    },
                )
                .await
                .expect("seed object");
        }
        (dirs, store)
    }

    fn two_key_batch() -> Vec<ObjectToDelete> {
        ["b-object", "a-object"]
            .into_iter()
            .map(|object_name| ObjectToDelete {
                object_name: object_name.to_owned(),
                ..Default::default()
            })
            .collect()
    }

    #[test]
    fn distributed_bulk_delete_shares_one_source_wave_only_for_independent_plain_keys() {
        let plain = DeleteReplicationConfigSnapshot::default();
        let mut objects: Vec<_> = (0..=crate::object_api::BULK_DELETE_SOURCE_READS)
            .map(|i| ObjectToDelete {
                object_name: format!("group/key-{i}"),
                ..Default::default()
            })
            .collect();
        assert!(!can_share_delete_source_wave(&objects, &plain));
        assert!(can_share_delete_source_wave(
            &objects[..crate::object_api::BULK_DELETE_SOURCE_READS],
            &plain
        ));
        objects.truncate(10);
        assert!(can_share_delete_source_wave(&objects, &plain));
        for status in ["Enabled", "Suspended"] {
            let config = DeleteReplicationConfigSnapshot::from_configs_for_test(
                rustfs_gateway_types::persistence::PersistedVersioningConfiguration {
                    status: Some(status.to_owned()),
                    ..Default::default()
                },
                None,
            );
            assert!(!can_share_delete_source_wave(&objects, &config));
        }
        objects[9].version_id = Some(Uuid::new_v4());
        assert!(!can_share_delete_source_wave(&objects, &plain));
        objects[9].version_id = None;
        for name in ["group/key-0", "group/key-0/child", "group//key", "group/dir__XLDIR__"] {
            objects[9].object_name = name.to_owned();
            assert!(!can_share_delete_source_wave(&objects, &plain), "{name}");
        }
    }

    #[test]
    fn full_size_bulk_delete_caps_distributed_windows_and_preserves_order() {
        let objects_128 = (0..128)
            .map(|i| ObjectToDelete {
                object_name: format!("key-{i}"),
                ..Default::default()
            })
            .collect();
        let windows_128 = delete_lock_windows(objects_128, true);
        assert_eq!(windows_128.len(), BULK_DELETE_MAX_WINDOWS);
        assert!(
            windows_128
                .iter()
                .all(|window| window.len() == BULK_DELETE_DISTRIBUTED_MAX_WINDOW_KEYS)
        );

        let objects = (0..1000)
            .map(|i| ObjectToDelete {
                object_name: format!("key-{i}"),
                ..Default::default()
            })
            .collect();
        let windows = delete_lock_windows(objects, true);
        assert_eq!(windows.len(), 1000_usize.div_ceil(BULK_DELETE_DISTRIBUTED_MAX_WINDOW_KEYS));
        assert!(
            windows
                .iter()
                .all(|window| !window.is_empty() && window.len() <= BULK_DELETE_DISTRIBUTED_MAX_WINDOW_KEYS)
        );
        for (i, (index, object)) in windows.into_iter().flatten().enumerate() {
            assert_eq!(index, i);
            assert_eq!(object.object_name, format!("key-{i}"));
        }
    }

    #[test]
    fn multi_pool_distributed_bulk_delete_scales_window_cap_and_preserves_order() {
        let max_keys = BULK_DELETE_DISTRIBUTED_MULTI_POOL_MAX_WINDOW_KEYS;
        let objects = (0..1000)
            .map(|i| ObjectToDelete {
                object_name: format!("key-{i}"),
                ..Default::default()
            })
            .collect();
        let windows = delete_lock_windows_with_max_keys(objects, true, max_keys);
        assert_eq!(windows.len(), 1000_usize.div_ceil(max_keys));
        assert_eq!(windows.len(), 11);
        assert!(windows.iter().all(|window| !window.is_empty() && window.len() <= max_keys));
        for (i, (index, object)) in windows.into_iter().flatten().enumerate() {
            assert_eq!(index, i);
            assert_eq!(object.object_name, format!("key-{i}"));
        }

        let mut repeated_objects: Vec<_> = (0..985)
            .map(|i| ObjectToDelete {
                object_name: format!("key-{i}"),
                ..Default::default()
            })
            .collect();
        for _ in 0..15 {
            repeated_objects.push(repeated_objects[800].clone());
        }
        let repeated_windows = delete_lock_windows_with_max_keys(repeated_objects, true, max_keys);
        assert_eq!(repeated_windows.len(), 1 + 984_usize.div_ceil(max_keys));
        assert_eq!(repeated_windows[0].len(), 16);
        assert!(repeated_windows[0].iter().all(|(_, object)| object.object_name == "key-800"));
        assert!(
            repeated_windows[1..]
                .iter()
                .all(|window| !window.is_empty() && window.len() <= max_keys)
        );
        assert_eq!(repeated_windows.iter().map(Vec::len).sum::<usize>(), 1000);
    }

    #[test]
    fn distributed_repeated_key_can_complete_independently_of_unrelated_keys() {
        let mut objects: Vec<_> = (0..985)
            .map(|i| ObjectToDelete {
                object_name: format!("key-{i}"),
                ..Default::default()
            })
            .collect();
        for _ in 0..15 {
            objects.push(objects[800].clone());
        }
        let windows = delete_lock_windows(objects, true);
        assert_eq!(windows.len(), 1 + 984_usize.div_ceil(BULK_DELETE_DISTRIBUTED_MAX_WINDOW_KEYS));
        // Repeated keys are scheduled first (window 0) so hot locks release immediately.
        let repeated = &windows[0];
        assert_eq!(repeated.len(), 16);
        assert!(repeated.iter().all(|(_, object)| object.object_name == "key-800"));
        assert!(
            windows[1..]
                .iter()
                .all(|window| !window.is_empty() && window.len() <= BULK_DELETE_DISTRIBUTED_MAX_WINDOW_KEYS)
        );
        assert_eq!(windows.iter().map(Vec::len).sum::<usize>(), 1000);
    }

    #[test]
    fn distributed_mixed_many_repeated_keys_caps_both_classes_per_window() {
        let mut objects = Vec::new();
        for i in 0..150 {
            objects.push(ObjectToDelete {
                object_name: format!("hot-{i}"),
                ..Default::default()
            });
            objects.push(ObjectToDelete {
                object_name: format!("hot-{i}"),
                ..Default::default()
            });
        }
        for i in 0..50 {
            objects.push(ObjectToDelete {
                object_name: format!("single-{i}"),
                ..Default::default()
            });
        }
        let windows = delete_lock_windows(objects, true);
        let expected_repeated_windows = 150_usize.div_ceil(BULK_DELETE_DISTRIBUTED_MAX_WINDOW_KEYS);
        let expected_single_windows = 50_usize.div_ceil(BULK_DELETE_DISTRIBUTED_MAX_WINDOW_KEYS);
        assert_eq!(windows.len(), expected_repeated_windows + expected_single_windows);
        for window in &windows[..expected_repeated_windows] {
            let unique_keys: HashSet<&str> = window.iter().map(|(_, obj)| obj.object_name.as_str()).collect();
            assert!(!unique_keys.is_empty() && unique_keys.len() <= BULK_DELETE_DISTRIBUTED_MAX_WINDOW_KEYS);
            assert!(unique_keys.iter().all(|name| name.starts_with("hot-")));
        }
        for window in &windows[expected_repeated_windows..] {
            assert!(!window.is_empty() && window.len() <= BULK_DELETE_DISTRIBUTED_MAX_WINDOW_KEYS);
            assert!(window.iter().all(|(_, obj)| obj.object_name.starts_with("single-")));
        }
    }

    #[test]
    fn full_size_local_bulk_delete_covers_each_key_in_small_ordered_windows() {
        let objects = (0..1000)
            .map(|i| ObjectToDelete {
                object_name: format!("key-{i}"),
                ..Default::default()
            })
            .collect();
        let windows = delete_lock_windows(objects, false);
        assert_eq!(windows.len(), 1000_usize.div_ceil(BULK_DELETE_MIN_WINDOW_KEYS));
        assert!(windows.iter().all(|window| window.len() <= BULK_DELETE_MIN_WINDOW_KEYS));
        for (i, (index, object)) in windows.into_iter().flatten().enumerate() {
            assert_eq!(index, i);
            assert_eq!(object.object_name, format!("key-{i}"));
        }
    }

    #[test]
    fn bulk_delete_keeps_cross_window_path_overlaps_in_one_batch() {
        let mut overlapping = vec![
            ("parent", "parent/child"),
            ("parent/child", "parent"),
            ("name/child", "name//child"),
            ("name/child", "name/./child"),
            ("child", "name/../child"),
        ];
        if cfg!(any(windows, target_os = "macos")) {
            overlapping.extend([
                ("Parent", "parent/child"),
                ("Name", "name"),
                ("a", "unknown/é"),
                ("a", "special~1"),
            ]);
        }
        if cfg!(target_os = "macos") {
            overlapping.push(("a", r"literal\name"));
        }
        for (first, last) in overlapping {
            let objects: Vec<_> = std::iter::once(first.to_owned())
                .chain((0..BULK_DELETE_MIN_WINDOW_KEYS).map(|i| format!("separate/{i}")))
                .chain([last.to_owned(), first.to_owned()])
                .map(|object_name| ObjectToDelete {
                    object_name,
                    ..Default::default()
                })
                .collect();
            for distributed in [false, true] {
                let windows = delete_lock_windows(objects.clone(), distributed);
                assert_eq!(windows.len(), 1, "{first:?} and {last:?}");
                assert!(windows[0].iter().enumerate().all(|(index, (original, object))| {
                    index == *original && object.object_name == objects[index].object_name
                }));
            }
        }
    }

    #[test]
    fn bulk_delete_path_safety_accounts_for_case_and_special_names() {
        for names in [
            ["Object", "object"],
            ["PARENT", "parent/child"],
            ["object", "NUL"],
            ["object", "name."],
            ["object", "longna~1"],
            ["object", "café"],
        ] {
            assert!(!delete_paths_are_independent(names.into_iter(), true), "{names:?}");
        }
        assert!(delete_paths_are_independent(["Object", "object"].into_iter(), false));
        assert!(delete_paths_are_independent(["prefix/first.txt", "PREFIX/second"].into_iter(), true));
    }

    #[test]
    fn bulk_delete_can_split_unrelated_encoded_directory_objects() {
        let mut objects: Vec<_> = (0..BULK_DELETE_MIN_WINDOW_KEYS)
            .map(|i| ObjectToDelete {
                object_name: format!("prefix/item-{i}.txt"),
                ..Default::default()
            })
            .collect();
        objects.push(ObjectToDelete {
            object_name: encode_dir_object("prefix/"),
            ..Default::default()
        });
        for distributed in [false, true] {
            let windows = delete_lock_windows(objects.clone(), distributed);
            assert_eq!(windows.len(), 2);
            assert_eq!(windows[1][0].1.object_name, encode_dir_object("prefix/"));
        }
    }

    #[test]
    fn lock_windows_keep_nonadjacent_versions_and_result_indices_together() {
        let width = BULK_DELETE_MIN_WINDOW_KEYS;
        for distributed in [false, true] {
            let mut objects = (0..=width)
                .map(|i| ObjectToDelete {
                    object_name: format!("key/{i}"),
                    ..Default::default()
                })
                .collect::<Vec<_>>();
            let version = Uuid::new_v4();
            objects.push(ObjectToDelete {
                object_name: "key/0".to_owned(),
                version_id: Some(version),
                ..Default::default()
            });
            if !cfg!(target_os = "macos") {
                objects.push(ObjectToDelete {
                    object_name: r"key\0".to_owned(),
                    ..Default::default()
                });
            }
            let count = objects.len();
            let windows = delete_lock_windows(objects, distributed);
            assert!(windows.len() > 1);
            let window = windows
                .iter()
                .find(|window| window.iter().any(|(index, _)| *index == 0))
                .unwrap();
            assert!(
                window
                    .iter()
                    .any(|(index, object)| *index == width + 1 && object.version_id == Some(version))
            );
            let alias_in_same_window = window.iter().any(|(index, _)| *index == width + 2);
            assert_eq!(alias_in_same_window, cfg!(windows));
            let mut indices: Vec<_> = windows.into_iter().flatten().map(|(index, _)| index).collect();
            indices.sort_unstable();
            assert_eq!(indices, (0..count).collect::<Vec<_>>());
        }
    }

    #[tokio::test]
    async fn guarded_exact_delete_rejects_changed_body_and_missing_identity() {
        let bucket = "guarded-delete-identity";
        let (_dirs, store) = seeded_store(bucket).await;
        let incarnation = get_cached_bucket_incarnation_id_in(&store.ctx, bucket)
            .await
            .expect("bucket incarnation");
        let guard = Arc::new(
            store
                .acquire_bucket_incarnation_fence(bucket, incarnation)
                .await
                .expect("lifecycle fence"),
        );
        for expected in [None, Some(Uuid::new_v4())] {
            let target = ObjectToDelete {
                object_name: "a-object".to_owned(),
                ..Default::default()
            }
            .with_expected_identity(expected, None, false);
            let (_, errors, receipts) = store
                .delete_objects_with_tier_delete_journal_and_accounting_under_bucket_fence(
                    bucket,
                    vec![target],
                    ObjectOptions {
                        expected_bucket_incarnation_id: Some(incarnation),
                        ..Default::default()
                    },
                    guard.clone(),
                )
                .await;
            assert!(errors[0].is_some(), "missing or changed body identity must refuse deletion");
            assert!(receipts[0].is_none(), "refused delete cannot release accounting");
            store
                .get_object_info_for_delete(bucket, "a-object", &ObjectOptions::default())
                .await
                .expect("replacement remains readable");
        }
    }

    #[tokio::test]
    async fn batch_delete_keeps_each_duplicate_generation_guard_and_receipt() {
        let bucket = "duplicate-guarded-generation";
        let (_dirs, store) = seeded_store(bucket).await;
        let incarnation = get_cached_bucket_incarnation_id_in(&store.ctx, bucket)
            .await
            .expect("bucket incarnation");
        let guard = Arc::new(
            store
                .acquire_bucket_incarnation_fence(bucket, incarnation)
                .await
                .expect("current bucket guard"),
        );
        for (key, valid_first) in [("a-object", true), ("b-object", false)] {
            let current = store
                .get_object_info_for_delete(bucket, key, &ObjectOptions::default())
                .await
                .expect("source generation");
            let valid = ObjectToDelete {
                object_name: key.to_owned(),
                ..Default::default()
            }
            .with_expected_identity(current.data_dir, current.mod_time, false);
            let stale = valid
                .clone()
                .with_expected_identity(Some(Uuid::new_v4()), current.mod_time, false);
            let rows = if valid_first { vec![valid, stale] } else { vec![stale, valid] };
            let (_, errors, receipts) = store
                .delete_objects_with_tier_delete_journal_and_accounting_under_bucket_fence(
                    bucket,
                    rows,
                    ObjectOptions {
                        expected_bucket_incarnation_id: Some(incarnation),
                        ..Default::default()
                    },
                    Arc::clone(&guard),
                )
                .await;
            let valid_index = usize::from(!valid_first);
            assert!(errors[valid_index].is_none(), "matching generation: {errors:?}");
            assert!(
                receipts[valid_index]
                    .as_ref()
                    .is_some_and(|receipt| receipt.removed_current_object)
            );
            assert_eq!(errors[1 - valid_index], Some(StorageError::PreconditionFailed));
            assert!(receipts[1 - valid_index].is_none());
        }
    }

    #[tokio::test]
    async fn guarded_exact_delete_rejects_foreign_owner_and_changed_timestamp() {
        let bucket = "guarded-delete-foreign-owner";
        let (_dirs, store) = seeded_store(bucket).await;
        let (_other_dirs, other) = seeded_store("guarded-delete-other-store").await;
        let incarnation = get_cached_bucket_incarnation_id_in(&store.ctx, bucket)
            .await
            .expect("bucket incarnation");
        let other_incarnation = get_cached_bucket_incarnation_id_in(&other.ctx, "guarded-delete-other-store")
            .await
            .expect("other incarnation");
        let foreign = Arc::new(
            other
                .acquire_bucket_incarnation_fence("guarded-delete-other-store", other_incarnation)
                .await
                .expect("foreign guard"),
        );
        let info = store
            .get_object_info_for_delete(bucket, "a-object", &ObjectOptions::default())
            .await
            .expect("exact object");
        let target = ObjectToDelete {
            object_name: "a-object".to_owned(),
            ..Default::default()
        }
        .with_expected_identity(info.data_dir, info.mod_time, false);
        let options = ObjectOptions {
            expected_bucket_incarnation_id: Some(incarnation),
            ..Default::default()
        };
        let (_, errors, receipts) = store
            .delete_objects_with_tier_delete_journal_and_accounting_under_bucket_fence(
                bucket,
                vec![target.clone()],
                options.clone(),
                foreign,
            )
            .await;
        assert!(
            matches!(errors[0], Some(StorageError::PreconditionFailed)),
            "a real foreign guard grants no access"
        );
        assert!(receipts[0].is_none());
        let guard = Arc::new(
            store
                .acquire_bucket_incarnation_fence(bucket, incarnation)
                .await
                .expect("current guard"),
        );
        let changed_time =
            target.with_expected_identity(info.data_dir, info.mod_time.map(|time| time + time::Duration::nanoseconds(1)), false);
        let (_, errors, receipts) = store
            .delete_objects_with_tier_delete_journal_and_accounting_under_bucket_fence(bucket, vec![changed_time], options, guard)
            .await;
        assert!(
            matches!(errors[0], Some(StorageError::PreconditionFailed)),
            "timestamp is part of exact identity"
        );
        assert!(receipts[0].is_none());
        let remaining = store
            .get_object_info_for_delete(bucket, "a-object", &ObjectOptions::default())
            .await
            .expect("original body remains");
        assert_eq!((remaining.data_dir, remaining.mod_time), (info.data_dir, info.mod_time));
    }

    #[tokio::test]
    async fn guarded_exact_delete_borrows_lifecycle_with_queued_writer() {
        let bucket = "guarded-delete-order";
        let (_dirs, store) = seeded_store(bucket).await;
        let incarnation = get_cached_bucket_incarnation_id_in(&store.ctx, bucket)
            .await
            .expect("bucket incarnation");
        let guard = Arc::new(
            store
                .acquire_bucket_incarnation_fence(bucket, incarnation)
                .await
                .expect("lifecycle fence"),
        );
        let info = store
            .get_object_info_for_delete(bucket, "a-object", &ObjectOptions::default())
            .await
            .expect("exact metadata");
        let target = ObjectToDelete {
            object_name: "a-object".to_owned(),
            ..Default::default()
        }
        .with_expected_identity(info.data_dir, info.mod_time, false);
        let writer = store.acquire_bucket_lifecycle_write_lock(bucket);
        tokio::pin!(writer);
        assert!(
            futures::poll!(&mut writer).is_pending(),
            "writer must queue behind actual lifecycle owner"
        );
        let (_, errors, receipts) = tokio::time::timeout(
            Duration::from_secs(10),
            store.delete_objects_with_tier_delete_journal_and_accounting_under_bucket_fence(
                bucket,
                vec![target],
                ObjectOptions {
                    expected_bucket_incarnation_id: Some(incarnation),
                    ..Default::default()
                },
                guard.clone(),
            ),
        )
        .await
        .expect("borrowed guard must not reacquire behind writer");
        assert!(errors[0].is_none(), "exact deletion outcome: {errors:?}");
        assert!(receipts[0].is_some(), "committed body has accounting receipt");
        assert!(futures::poll!(&mut writer).is_pending(), "caller still owns lifecycle guard");
        drop(guard);
        tokio::time::timeout(Duration::from_secs(10), &mut writer)
            .await
            .expect("writer resumes after owner release")
            .expect("lifecycle writer");
    }

    #[tokio::test]
    async fn uncontended_batch_deletes_every_key() {
        let (_dirs, store) = seeded_store("lock-batch-success").await;

        let (deleted, errors, _) = store
            .delete_objects_with_tier_delete_journal_and_accounting(
                "lock-batch-success",
                two_key_batch(),
                ObjectOptions::default(),
            )
            .await;
        assert!(errors.iter().all(Option::is_none), "batch outcome: {errors:?}");
        assert_eq!(deleted.len(), 2);
    }

    #[tokio::test]
    async fn contended_key_fails_alone_and_the_rest_of_the_batch_proceeds() {
        let (_dirs, store) = seeded_store("lock-batch-partial").await;

        // Hold one key's write lock: the batched round must fail that key
        // alone (per-key outcome) while the other key still deletes.
        let held = store
            .acquire_object_write_lock("delete_objects", "lock-batch-partial", "a-object")
            .await
            .expect("hold contended key");
        let (deleted, errors, _) = tokio::time::timeout(
            Duration::from_secs(30),
            store.delete_objects_with_tier_delete_journal_and_accounting(
                "lock-batch-partial",
                two_key_batch(),
                ObjectOptions::default(),
            ),
        )
        .await
        .expect("per-key lock outcomes must not block the whole batch");

        assert!(errors[1].is_some(), "contended a-object must fail alone: {errors:?}");
        assert!(errors[0].is_none(), "b-object must proceed: {errors:?}");
        assert!(deleted[1].object_name.is_empty(), "failed key must not report success");
        assert_eq!(deleted[0].object_name, "b-object");
        drop(held);
    }

    #[tokio::test]
    async fn windows_bulk_delete_acquires_each_physical_lock_once_and_reports_alias_errors() {
        let bucket = "lock-batch-physical-identity";
        let (_dirs, store) = seeded_store(bucket).await;
        let entries = ["alias/key", "b-object", r"alias\key"].map(|name| ObjectToDelete {
            object_name: name.to_owned(),
            ..Default::default()
        });

        let mut opts = ObjectOptions::default();
        let (guards, failures) = store
            .acquire_delete_objects_write_locks(bucket, &entries, &mut opts)
            .await
            .expect("acquire real namespace locks");
        assert!(failures.is_empty(), "uncontended aliases must share an acquisition: {failures:?}");
        assert_eq!(guards.len(), if cfg!(windows) { 2 } else { 3 });
        drop(guards);

        let held = store
            .acquire_object_write_lock("delete_objects", bucket, "alias/key")
            .await
            .expect("hold the physical namespace lock");
        let (deleted, errors, _) = tokio::time::timeout(
            Duration::from_secs(30),
            store.delete_objects_with_tier_delete_journal_and_accounting(bucket, entries.to_vec(), ObjectOptions::default()),
        )
        .await
        .expect("return per-entry outcomes while the physical lock is held");

        assert!(matches!(errors[0], Some(StorageError::Lock(_))), "{errors:?}");
        assert!(errors[1].is_none(), "independent key must delete: {errors:?}");
        assert_eq!(deleted[1].object_name, "b-object");
        if cfg!(windows) {
            assert!(matches!(errors[2], Some(StorageError::Lock(_))), "{errors:?}");
            assert!(deleted[2].object_name.is_empty(), "the contended alias must not report success");
        } else {
            assert!(errors[2].is_none(), "the backslash is a literal key byte: {errors:?}");
        }
        drop(held);
    }

    #[tokio::test]
    async fn overlapping_batches_reach_per_key_order_without_deadlock() {
        let (_dirs, store) = seeded_store("lock-batch-overlap").await;

        let first = store.clone();
        let second = store.clone();
        let run = |store: Arc<ECStore>| {
            tokio::spawn(async move {
                store
                    .delete_objects_with_tier_delete_journal_and_accounting(
                        "lock-batch-overlap",
                        two_key_batch(),
                        ObjectOptions::default(),
                    )
                    .await
            })
        };
        let first = run(first);
        let second = run(second);

        // Whatever mix of per-key lock outcomes the overlap produces, both
        // batches must finish within their acquisition and mutation budgets.
        for batch in [first, second] {
            let (_, errors, _) = tokio::time::timeout(Duration::from_secs(30), batch)
                .await
                .expect("overlapping batches must not deadlock")
                .expect("delete task");
            for error in errors.iter().flatten() {
                let message = error.to_string();
                assert!(
                    message.contains("lock") || message.contains("Lock") || message.contains("namespace"),
                    "overlap may only surface lock outcomes: {message}"
                );
            }
        }
    }
}

#[cfg(test)]
mod copy_object_suspended_version_tests {
    use super::*;
    use crate::bucket::metadata_sys::{init_bucket_metadata_sys, test_support::isolated_store_over_temp_disks};
    use crate::storage_api_contracts::bucket::{BucketOperations, MakeBucketOptions};
    use crate::storage_api_contracts::object::{ObjectIO, ObjectOperations};
    use rustfs_utils::http::headers::AMZ_OBJECT_TAGGING;
    use tokio::io::AsyncReadExt;

    async fn read_object_bytes(store: &ECStore, bucket: &str, key: &str, opts: &ObjectOptions) -> Vec<u8> {
        let mut reader = store
            .get_object_reader(bucket, key, None, HeaderMap::new(), opts)
            .await
            .expect("object reader should open");
        let mut bytes = Vec::new();
        reader
            .stream
            .read_to_end(&mut bytes)
            .await
            .expect("object payload should be readable");
        bytes
    }

    #[tokio::test]
    async fn copy_object_suspended_metadata_only_preserves_uuid_version_and_creates_null() {
        let (_dirs, store) = isolated_store_over_temp_disks().await;
        init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let bucket = "copy-suspended-guard";
        let key = "victim.txt";
        let payload = b"preserved version payload".to_vec();
        let original_mod_time = OffsetDateTime::now_utc() - time::Duration::seconds(300);

        store
            .make_bucket(
                bucket,
                &MakeBucketOptions {
                    versioning_enabled: true,
                    ..Default::default()
                },
            )
            .await
            .expect("create versioned fixture bucket");

        let seeded = store
            .put_object(
                bucket,
                key,
                &mut PutObjReader::from_vec(payload.clone()),
                &ObjectOptions {
                    versioned: true,
                    mod_time: Some(original_mod_time),
                    user_defined: HashMap::from([
                        ("content-type".to_owned(), "text/plain".to_owned()),
                        ("x-amz-meta-author".to_owned(), "alice".to_owned()),
                        (AMZ_OBJECT_TAGGING.to_owned(), "class=secret".to_owned()),
                    ]),
                    write_completion: crate::object_api::WriteCompletion::TailDrained,
                    ..Default::default()
                },
            )
            .await
            .expect("seed enabled-era UUID version");
        let preserved_vid = seeded.version_id.expect("seeded object must carry a UUID version");
        assert!(!preserved_vid.is_nil(), "seeded version must be non-nil");

        // Defense-in-depth: even if a caller erroneously sets `metadata_only = true` on a
        // non-versioned self-copy whose resolved source version is a preserved UUID, the store
        // layer must fall through to put_object and create a `null` version instead.
        let mut src_info = seeded.clone();
        src_info.metadata_only = true;
        src_info.user_defined = Arc::new(HashMap::from([
            ("content-type".to_owned(), "text/html".to_owned()),
            ("x-amz-meta-author".to_owned(), "mallory".to_owned()),
            (AMZ_OBJECT_TAGGING.to_owned(), "class=public".to_owned()),
        ]));
        src_info.user_tags = Arc::new("class=public".to_owned());
        src_info.put_object_reader = Some(PutObjReader::from_vec(payload.clone()));

        let src_opts = ObjectOptions {
            version_suspended: true,
            ..Default::default()
        };
        let dst_opts = ObjectOptions {
            versioned: false,
            version_suspended: true,
            write_completion: crate::object_api::WriteCompletion::TailDrained,
            ..Default::default()
        };

        let copied = store
            .copy_object(bucket, key, bucket, key, &mut src_info, &src_opts, &dst_opts)
            .await
            .expect("store-layer self-copy on suspended bucket should create null version");

        assert!(
            copied.version_id.is_none_or(|v| v.is_nil()),
            "self-copy over a preserved UUID in a non-versioned destination must create the null version, got {:?}",
            copied.version_id
        );
        assert_ne!(copied.data_dir, seeded.data_dir, "new null version must allocate a fresh data_dir");
        assert_eq!(copied.content_type.as_deref(), Some("text/html"));
        assert_eq!(copied.user_defined.get("x-amz-meta-author").map(String::as_str), Some("mallory"));
        assert_eq!(copied.user_tags.as_str(), "class=public");
        assert!(
            copied.mod_time > Some(original_mod_time),
            "new null version must have a newer LastModified"
        );

        let versions = Arc::clone(&store)
            .inner_list_object_versions(bucket, key, None, None, None, 10)
            .await
            .expect("list versions after suspended self-copy");
        assert_eq!(versions.objects.len(), 2, "must list both null and preserved UUID versions");
        assert!(
            versions
                .objects
                .iter()
                .any(|o| o.is_latest && o.version_id.is_none_or(|v| v.is_nil())),
            "latest version must be null: {:?}",
            versions
                .objects
                .iter()
                .map(|o| (o.version_id, o.is_latest))
                .collect::<Vec<_>>()
        );
        assert!(
            versions
                .objects
                .iter()
                .any(|o| !o.is_latest && o.version_id == Some(preserved_vid)),
            "preserved UUID version must remain non-latest: {:?}",
            versions
                .objects
                .iter()
                .map(|o| (o.version_id, o.is_latest))
                .collect::<Vec<_>>()
        );

        let preserved = store
            .get_object_info(
                bucket,
                key,
                &ObjectOptions {
                    version_id: Some(preserved_vid.to_string()),
                    version_suspended: true,
                    ..Default::default()
                },
            )
            .await
            .expect("preserved UUID version must stay readable");
        assert_eq!(preserved.content_type.as_deref(), Some("text/plain"));
        assert_eq!(preserved.user_defined.get("x-amz-meta-author").map(String::as_str), Some("alice"));
        assert_eq!(preserved.user_tags.as_str(), "class=secret");
        assert_eq!(preserved.mod_time, Some(original_mod_time));
        assert_eq!(preserved.data_dir, seeded.data_dir);
        assert_eq!(preserved.etag, seeded.etag);
        assert_eq!(
            read_object_bytes(
                &store,
                bucket,
                key,
                &ObjectOptions {
                    version_id: Some(preserved_vid.to_string()),
                    version_suspended: true,
                    ..Default::default()
                },
            )
            .await,
            payload
        );
        assert_eq!(read_object_bytes(&store, bucket, key, &ObjectOptions::default()).await, payload);

        // Once the current version is already `null`, an in-place metadata-only self-copy
        // updates that `null` version in place (keeping its data_dir) while still leaving
        // the preserved UUID version untouched.
        let null_data_dir = copied.data_dir;
        let mut null_src_info = copied;
        null_src_info.metadata_only = true;
        null_src_info.user_defined = Arc::new(HashMap::from([
            ("content-type".to_owned(), "application/json".to_owned()),
            ("x-amz-meta-author".to_owned(), "updated-null".to_owned()),
        ]));
        null_src_info.user_tags = Arc::new(String::new());
        null_src_info.put_object_reader = None;

        let updated_null = store
            .copy_object(bucket, key, bucket, key, &mut null_src_info, &src_opts, &dst_opts)
            .await
            .expect("metadata-only self-copy on an existing null version should update in place");
        assert!(updated_null.version_id.is_none_or(|v| v.is_nil()));
        assert_eq!(updated_null.data_dir, null_data_dir, "null-version self-copy stays zero-copy");
        assert_eq!(updated_null.content_type.as_deref(), Some("application/json"));
        assert_eq!(
            updated_null.user_defined.get("x-amz-meta-author").map(String::as_str),
            Some("updated-null")
        );

        let preserved_after = store
            .get_object_info(
                bucket,
                key,
                &ObjectOptions {
                    version_id: Some(preserved_vid.to_string()),
                    version_suspended: true,
                    ..Default::default()
                },
            )
            .await
            .expect("preserved UUID version must stay intact after null-version update");
        assert_eq!(preserved_after.content_type.as_deref(), Some("text/plain"));
        assert_eq!(preserved_after.user_defined.get("x-amz-meta-author").map(String::as_str), Some("alice"));
        assert_eq!(preserved_after.mod_time, Some(original_mod_time));
    }

    #[tokio::test]
    async fn copy_object_suspended_metadata_only_without_reader_fails_closed_for_uuid_version() {
        let (_dirs, store) = isolated_store_over_temp_disks().await;
        init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let bucket = "copy-suspended-fail-closed";
        let key = "victim.txt";
        let original_mod_time = OffsetDateTime::now_utc() - time::Duration::seconds(300);

        store
            .make_bucket(
                bucket,
                &MakeBucketOptions {
                    versioning_enabled: true,
                    ..Default::default()
                },
            )
            .await
            .expect("create versioned fixture bucket");

        let seeded = store
            .put_object(
                bucket,
                key,
                &mut PutObjReader::from_vec(b"immutable version".to_vec()),
                &ObjectOptions {
                    versioned: true,
                    mod_time: Some(original_mod_time),
                    user_defined: HashMap::from([("x-amz-meta-author".to_owned(), "alice".to_owned())]),
                    write_completion: crate::object_api::WriteCompletion::TailDrained,
                    ..Default::default()
                },
            )
            .await
            .expect("seed enabled-era UUID version");
        let preserved_vid = seeded.version_id.expect("seeded object must carry a UUID version");

        let mut src_info = seeded.clone();
        src_info.metadata_only = true;
        src_info.user_defined = Arc::new(HashMap::from([("x-amz-meta-author".to_owned(), "mallory".to_owned())]));
        src_info.put_object_reader = None;

        let err = store
            .copy_object(
                bucket,
                key,
                bucket,
                key,
                &mut src_info,
                &ObjectOptions {
                    version_suspended: true,
                    ..Default::default()
                },
                &ObjectOptions {
                    versioned: false,
                    version_suspended: true,
                    ..Default::default()
                },
            )
            .await
            .expect_err("metadata-only self-copy without a reader must refuse to mutate a preserved UUID version");
        assert!(
            matches!(err, StorageError::InvalidArgument(_, _, ref msg) if msg.contains("put_object_reader")),
            "expected missing reader error, got {err:?}"
        );

        let preserved = store
            .get_object_info(
                bucket,
                key,
                &ObjectOptions {
                    version_id: Some(preserved_vid.to_string()),
                    version_suspended: true,
                    ..Default::default()
                },
            )
            .await
            .expect("preserved UUID version must remain untouched");
        assert_eq!(preserved.user_defined.get("x-amz-meta-author").map(String::as_str), Some("alice"));
        assert_eq!(preserved.mod_time, Some(original_mod_time));
    }

    #[tokio::test]
    async fn copy_object_unversioned_and_explicit_same_version_keep_in_place_metadata_only() {
        let (_dirs, store) = isolated_store_over_temp_disks().await;
        init_bucket_metadata_sys(store.clone(), Vec::new()).await;

        // 1. Never-versioned bucket: metadata_only self-copy stays zero-copy in place.
        let unversioned_bucket = "copy-unversioned-in-place";
        let key = "object.txt";
        store
            .make_bucket(unversioned_bucket, &MakeBucketOptions::default())
            .await
            .expect("create unversioned bucket");
        let unversioned_seeded = store
            .put_object(
                unversioned_bucket,
                key,
                &mut PutObjReader::from_vec(b"unversioned payload".to_vec()),
                &ObjectOptions {
                    user_defined: HashMap::from([("x-amz-meta-stage".to_owned(), "initial".to_owned())]),
                    write_completion: crate::object_api::WriteCompletion::TailDrained,
                    ..Default::default()
                },
            )
            .await
            .expect("seed unversioned object");

        let mut unversioned_src = unversioned_seeded.clone();
        unversioned_src.metadata_only = true;
        unversioned_src.user_defined = Arc::new(HashMap::from([("x-amz-meta-stage".to_owned(), "updated".to_owned())]));
        unversioned_src.put_object_reader = None;

        let unversioned_copied = store
            .copy_object(
                unversioned_bucket,
                key,
                unversioned_bucket,
                key,
                &mut unversioned_src,
                &ObjectOptions::default(),
                &ObjectOptions::default(),
            )
            .await
            .expect("unversioned metadata-only self-copy should succeed in place");
        assert_eq!(unversioned_copied.data_dir, unversioned_seeded.data_dir);
        assert_eq!(
            unversioned_copied.user_defined.get("x-amz-meta-stage").map(String::as_str),
            Some("updated")
        );

        // 2. Explicit same-version update (as used by RestoreObject): unaffected by the guard.
        let versioned_bucket = "copy-explicit-version-in-place";
        store
            .make_bucket(
                versioned_bucket,
                &MakeBucketOptions {
                    versioning_enabled: true,
                    ..Default::default()
                },
            )
            .await
            .expect("create versioned bucket");
        let versioned_seeded = store
            .put_object(
                versioned_bucket,
                key,
                &mut PutObjReader::from_vec(b"explicit version payload".to_vec()),
                &ObjectOptions {
                    versioned: true,
                    user_defined: HashMap::from([("x-amz-meta-stage".to_owned(), "initial".to_owned())]),
                    write_completion: crate::object_api::WriteCompletion::TailDrained,
                    ..Default::default()
                },
            )
            .await
            .expect("seed versioned object");
        let vid = versioned_seeded.version_id.expect("versioned object must have UUID");

        let mut explicit_src = versioned_seeded.clone();
        explicit_src.metadata_only = true;
        explicit_src.user_defined = Arc::new(HashMap::from([
            ("x-amz-meta-stage".to_owned(), "restored".to_owned()),
            (rustfs_utils::http::headers::AMZ_RESTORE.to_owned(), "ongoing-request=\"true\"".to_owned()),
        ]));
        explicit_src.put_object_reader = None;
        let same_version_opts = ObjectOptions {
            version_id: Some(vid.to_string()),
            mod_time: versioned_seeded.mod_time,
            ..Default::default()
        };

        let explicit_copied = store
            .copy_object(
                versioned_bucket,
                key,
                versioned_bucket,
                key,
                &mut explicit_src,
                &ObjectOptions {
                    version_id: Some(vid.to_string()),
                    ..Default::default()
                },
                &same_version_opts,
            )
            .await
            .expect("explicit same-version metadata-only copy must stay unaffected");
        assert_eq!(explicit_copied.version_id, Some(vid));
        assert_eq!(explicit_copied.data_dir, versioned_seeded.data_dir);
        assert_eq!(explicit_copied.user_defined.get("x-amz-meta-stage").map(String::as_str), Some("restored"));
        let versions = Arc::clone(&store)
            .inner_list_object_versions(versioned_bucket, key, None, None, None, 10)
            .await
            .expect("list versions after explicit same-version update");
        assert_eq!(versions.objects.len(), 1, "explicit same-version update must not create a second version");
    }
}
