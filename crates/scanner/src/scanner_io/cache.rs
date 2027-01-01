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
use super::*;
/// scanner cache locks and the cache snapshot persist/publish path.
use crate::data_usage_define::{DataUsageCacheBaselineRevisions, clone_cache_value};
use crate::{ScannerConfigObjectDelete, ScannerObjectIO};
use rustfs_scanner_metrics::usage_candidate::{
    ScannerUsageCandidateKind as CandidateKind, ScannerUsageCandidateOutcome as CandidateOutcome,
};

pub(crate) fn log_saved_partial_bucket_cache(cache: &DataUsageCache, cache_name: &str) {
    debug!(
        target: "rustfs::scanner::io",
        event = EVENT_SCANNER_CACHE_PERSIST_STATE,
        component = LOG_COMPONENT_SCANNER,
        subsystem = LOG_SUBSYSTEM_IO,
        state = "partial_saved_not_published",
        bucket = %cache.info.name,
        pool = cache.info.source.map(|source| source.pool_index),
        set = cache.info.source.map(|source| source.set_index),
        cycle = cache.info.next_cycle,
        leader_epoch = cache.info.leader_epoch,
        cache_name,
        resume_position = cache.has_scan_position(),
        "Scanner partial bucket cache saved without publishing usage aggregate"
    );
}

pub(crate) fn scanner_cache_lock_resource(cache_name: &str, source: DataUsageCacheSource) -> String {
    let lock_name = format!("{SCANNER_CACHE_LOCK_SUFFIX}.pool-{}.set-{}", source.pool_index, source.set_index);
    path_join_buf(&[crate::BUCKET_META_PREFIX, cache_name, &lock_name])
}

pub(crate) fn scanner_cache_lock_timeout() -> Duration {
    Duration::from_secs(rustfs_utils::get_env_u64("RUSTFS_LOCK_ACQUIRE_TIMEOUT", 5))
}

#[derive(Debug)]
pub(crate) enum ScannerCheckpointPersistResult {
    Saved,
    FenceChanged,
    Skipped,
    RetryBucket(StorageError),
}

pub(crate) struct ScannerCheckpointPersistContext<'a> {
    pub(crate) ctx: &'a CancellationToken,
    pub(crate) expected_publication_epoch: u64,
    pub(crate) cycle: u64,
    pub(crate) leader_epoch: u64,
}

/// Persist one bounded checkpoint and refresh its CAS revisions.
///
/// Local and remote workers share the same publication/leader fencing and
/// revision-refresh contract. Cycle/leader state belongs to the global store,
/// while cache revisions and publication admission belong to the set store.
/// Only their lock/cancellation handling remains
/// at the caller because those guards have different concrete types.
pub(crate) async fn persist_scanner_checkpoint<S, F>(
    store: Arc<S>,
    fence_store: Arc<F>,
    context: ScannerCheckpointPersistContext<'_>,
    cache_name: &str,
    checkpoint: &Arc<DataUsageCache>,
    revisions: &mut DataUsageCacheRevisions,
) -> ScannerCheckpointPersistResult
where
    S: ScannerObjectIO + ScannerConfigObjectDelete,
    F: ScannerObjectIO,
{
    // The fault test drives the worker's RetryBucket arm through a real checkpoint
    // arrival: the select's checkpoint branch reaches this call, and the caller
    // answers the disposition exactly as a CAS conflict would.
    #[cfg(test)]
    if let Some((bucket, _)) = cache_name.split_once('/')
        && super::tests::checkpoint_retry::take(bucket)
    {
        return ScannerCheckpointPersistResult::RetryBucket(StorageError::PreconditionFailed);
    }
    if crate::remote_scanner::validate_remote_scanner_request_fence_with_store(
        context.cycle,
        context.leader_epoch,
        fence_store.clone(),
    )
    .await
    .is_err()
    {
        return ScannerCheckpointPersistResult::FenceChanged;
    }
    if scanner_publication_admission_for_epoch(store.clone(), context.expected_publication_epoch)
        .await
        .is_none()
    {
        return ScannerCheckpointPersistResult::FenceChanged;
    }

    let checkpoint_save = checkpoint
        .save_checkpoint_for_epoch(
            store.clone(),
            cache_name,
            revisions,
            context.expected_publication_epoch,
            context.ctx.clone(),
        )
        .await;
    let next_revisions = match checkpoint_save {
        Ok(revisions) => revisions,
        // The bucket was deleted under this walk, whose end rejects its result.
        Err(StorageError::BucketNotFound(_)) => return ScannerCheckpointPersistResult::Skipped,
        Err(error) => {
            record_checkpoint_save_failure(cache_name, checkpoint, &error);
            return if matches!(error, StorageError::PreconditionFailed) {
                ScannerCheckpointPersistResult::RetryBucket(error)
            } else {
                ScannerCheckpointPersistResult::Skipped
            };
        }
    };

    if crate::remote_scanner::validate_remote_scanner_request_fence_with_store(context.cycle, context.leader_epoch, fence_store)
        .await
        .is_err()
        || scanner_publication_admission_for_epoch(store.clone(), context.expected_publication_epoch)
            .await
            .is_none()
    {
        return ScannerCheckpointPersistResult::FenceChanged;
    }

    let Some(mut next_revisions) = next_revisions else {
        // The previous token was consumed. A fresh lookup could observe
        // another writer's checkpoint and give its revision to this walk.
        let error = StorageError::other("scanner checkpoint commit did not confirm a primary revision");
        record_checkpoint_save_failure(cache_name, checkpoint, &error);
        return ScannerCheckpointPersistResult::RetryBucket(error);
    };
    crate::storage_api::ecstore_with_background_disk_io(
        context.ctx.clone(),
        next_revisions.refresh_unknown_backup(store, cache_name),
    )
    .await;
    *revisions = next_revisions;
    if let Some(source) = checkpoint.info.source {
        let saved =
            checkpoint
                .info
                .scan_checkpoint
                .as_ref()
                .map(|cursor| rustfs_scanner_metrics::metrics::ScannerCheckpointReport {
                    version: cursor.version,
                    resume_after: cursor.resume_after.clone(),
                    reason: cursor.reason.as_str().to_string(),
                    last_event: "saved".to_string(),
                });
        global_metrics().record_scanner_checkpoint_saved(source.pool_index, source.set_index, &checkpoint.info.name, saved);
    }
    ScannerCheckpointPersistResult::Saved
}

fn record_checkpoint_save_failure(cache_name: &str, checkpoint: &DataUsageCache, error: &StorageError) {
    global_metrics().record_scanner_checkpoint_save_failed();
    error!(
        target: "rustfs::scanner::io",
        event = EVENT_SCANNER_CACHE_PERSIST_STATE,
        component = LOG_COMPONENT_SCANNER,
        subsystem = LOG_SUBSYSTEM_IO,
        state = "periodic_checkpoint_save_failed",
        bucket = %checkpoint.info.name,
        cache_name = %cache_name,
        error = %error,
        "Scanner periodic checkpoint save failed"
    );
}

#[derive(Debug)]
pub(crate) struct ScannerCacheLockGuards {
    scoped: Option<NamespaceLockGuard>,
}

impl ScannerCacheLockGuards {
    pub(crate) fn is_lock_lost(&self) -> bool {
        self.scoped.as_ref().is_none_or(NamespaceLockGuard::is_lock_lost)
    }

    /// Suspend the same traversal while yielding its cache lease. Lock order on
    /// resumption is physical/node admission -> cache lease -> revision reads.
    pub(crate) async fn resume_node_operation(
        &mut self,
        store: Arc<SetDisks>,
        cache_name: &str,
        source: DataUsageCacheSource,
        revisions: &DataUsageCacheRevisions,
        request: crate::workload_admission::ScannerNodeRequest,
    ) -> Result<()> {
        if self.is_lock_lost() {
            return Err(Error::other("scanner cache lock was lost before node admission"));
        }
        if request.respond.is_closed() {
            return Ok(());
        }
        let crate::workload_admission::ScannerNodeRequest {
            owner,
            physical,
            respond,
            cancel,
        } = request;
        drop(self.scoped.take());
        let resume = async {
            use crate::workload_admission::ScannerNodePermit;
            let permit = match physical {
                Some(plan) => plan
                    .acquire(&owner)
                    .await
                    .map(|permit| ScannerNodePermit::Physical { permit, plan })
                    .ok_or(crate::ScannerError::ResourceDeferred),
                None => Ok(ScannerNodePermit::Node(owner.acquire().await)),
            };
            *self = acquire_scanner_cache_locks(store.as_ref(), cache_name, source)
                .await
                .map_err(Error::other)?;
            let revisions_match = crate::storage_api::ecstore_with_background_disk_io(
                cancel.clone(),
                revisions.matches_current_for_resume(store, cache_name),
            )
            .await?;
            if self.is_lock_lost() || !revisions_match {
                return Err(Error::other("scanner cache changed while waiting for node admission"));
            }
            // If the walk was dropped, send returns ownership and drops the
            // permit without recording completed work.
            let _ = respond.send(permit);
            Ok(())
        };
        tokio::select! {
            biased;
            _ = cancel.cancelled() => Err(Error::other("scanner node admission cancelled")),
            result = resume => result,
        }
    }
}

#[derive(Debug)]
pub(crate) enum ScannerCacheLockError {
    Create { resource: String, source: Error },
    Acquire { resource: String, source: LockError },
}

impl ScannerCacheLockError {
    pub(crate) fn state(&self) -> &'static str {
        match self {
            Self::Create { .. } => "lock_create_failed",
            Self::Acquire { .. } => "lock_acquire_failed",
        }
    }

    pub(crate) fn is_contention(&self) -> bool {
        matches!(
            self,
            Self::Acquire {
                source: LockError::Timeout { .. } | LockError::AlreadyLocked { .. },
                ..
            }
        )
    }
}

impl std::fmt::Display for ScannerCacheLockError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Create { resource, source } => write!(formatter, "create scanner cache lock {resource}: {source}"),
            Self::Acquire { resource, source } => write!(formatter, "acquire scanner cache lock {resource}: {source}"),
        }
    }
}

impl std::error::Error for ScannerCacheLockError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Create { source, .. } => Some(source),
            Self::Acquire { source, .. } => Some(source),
        }
    }
}

pub(crate) async fn acquire_scanner_cache_locks(
    store: &SetDisks,
    cache_name: &str,
    source: DataUsageCacheSource,
) -> std::result::Result<ScannerCacheLockGuards, ScannerCacheLockError> {
    let timeout = scanner_cache_lock_timeout();
    let scoped_resource = scanner_cache_lock_resource(cache_name, source);
    let scoped_lock = store
        .new_ns_lock(RUSTFS_META_BUCKET, &scoped_resource)
        .await
        .map_err(|source| ScannerCacheLockError::Create {
            resource: scoped_resource.clone(),
            source,
        })?;
    let scoped = scoped_lock
        .get_write_lock_quiet(timeout)
        .await
        .map_err(|source| ScannerCacheLockError::Acquire {
            resource: scoped_resource,
            source,
        })?;

    Ok(ScannerCacheLockGuards { scoped: Some(scoped) })
}

pub(super) async fn await_scanner_disk_shutdown<F>(scan: Pin<&mut F>)
where
    F: Future,
{
    let _ = tokio::time::timeout(SCANNER_CACHE_LOCK_LOSS_SHUTDOWN_TIMEOUT, scan).await;
}

pub(crate) fn current_cache_root_entry_with_generation(
    cache: &DataUsageCache,
    name: &str,
    source: DataUsageCacheSource,
    next_cycle: u64,
    leader_epoch: u64,
    scan_plan_digest: DataUsageScanPlanDigest,
    tier_registry_generation: Option<u64>,
) -> std::result::Result<Option<DataUsageEntryInfo>, ScannerError> {
    let metadata_is_current = cache.info.name == name
        && cache.info.source == Some(source)
        && cache.info.snapshot_complete
        && cache.info.scan_progress.is_none()
        && cache.info.scan_checkpoint.is_none()
        && cache.info.scan_resume_after.is_none()
        && cache.info.scan_coverage_receipt.is_none()
        && cache.info.scan_plan_digest == Some(scan_plan_digest)
        && cache.info.last_update.is_some()
        && cache.info.next_cycle == next_cycle
        && cache.info.leader_epoch == leader_epoch
        && cache.info.cache_key_format == DATA_USAGE_CACHE_KEY_FORMAT
        && tier_registry_generation.is_none_or(|generation| cache.info.tier_registry_generation == Some(generation));
    if !metadata_is_current {
        return Ok(None);
    }

    cache_root_entry_info(cache).map(Some)
}

pub(crate) enum DataUsageCacheScanState {
    Current(Box<DataUsageEntryInfo>),
    Prepared {
        outcome: DataUsageCachePrepareOutcome,
        invalid_current: Option<ScannerError>,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ScannerPublicationFloor {
    Bootstrap,
    Published(u64),
}

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct DataUsageCacheReuseOptions {
    pub(crate) require_source: bool,
    pub(crate) tier_registry_generation: Option<u64>,
    pub(crate) checkpoint_identity: Option<crate::DataUsageScanIdentity>,
    /// The coverage plan a sweep is started and resumed under
    /// (`scanner_activity_coverage_digest`); `None` resumes under the reuse
    /// plan itself for requests from older remote coordinators.
    pub(crate) checkpoint_plan_digest: Option<DataUsageScanPlanDigest>,
    /// The last authoritative aggregate's cycle. Later completed bucket
    /// sweeps are still checkpoints of an unpublished aggregate.
    pub(crate) completed_checkpoint_cycle_floor: Option<ScannerPublicationFloor>,
    /// Populated from cached `BucketMetadataSys` only when `cache.info.snapshot_complete`
    /// so unpublished completion cannot short-circuit buckets with active lifecycle
    /// or hourly-lifecycle rules (including `hourly_lifecycle`, which is `#[serde(skip)]`).
    pub(crate) has_active_lifecycle: bool,
}

pub(crate) async fn bucket_has_active_lifecycle(store: Option<&ECStore>, bucket: &str) -> bool {
    let (standard, hourly) = if let Some(store) = store
        && let Ok(sys) = store.instance_bucket_metadata_sys().await
    {
        sys.get_expiration_lifecycle_configs(bucket).await.unwrap_or((None, None))
    } else {
        crate::storage_api::ecstore_get_expiration_lifecycle_configs(bucket)
            .await
            .unwrap_or((None, None))
    };
    standard.as_ref().is_some_and(|config| config.has_active_rules(""))
        || hourly.as_ref().is_some_and(|config| config.has_active_rules(""))
}

pub(crate) async fn bucket_has_active_maintenance(store: Option<&ECStore>, bucket: &str) -> (bool, bool) {
    if let Some(store) = store
        && let Ok(sys) = store.instance_bucket_metadata_sys().await
    {
        let (standard, hourly) = sys.get_expiration_lifecycle_configs(bucket).await.unwrap_or((None, None));
        let has_lifecycle = standard.as_ref().is_some_and(|config| config.has_active_rules(""))
            || hourly.as_ref().is_some_and(|config| config.has_active_rules(""));
        let has_replication = sys
            .get_replication_config(bucket)
            .await
            .ok()
            .is_some_and(|(config, _)| config.has_active_rules("", true));
        return (has_lifecycle, has_replication);
    }
    let (standard, hourly) = crate::storage_api::ecstore_get_expiration_lifecycle_configs(bucket)
        .await
        .unwrap_or((None, None));
    let has_lifecycle = standard.as_ref().is_some_and(|config| config.has_active_rules(""))
        || hourly.as_ref().is_some_and(|config| config.has_active_rules(""));
    let has_replication = crate::storage_api::ecstore_get_replication_config(bucket)
        .await
        .ok()
        .is_some_and(|(config, _)| config.has_active_rules("", true));
    (has_lifecycle, has_replication)
}

pub(crate) fn completed_checkpoint_cycle_floor(
    data: Option<&[u8]>,
    expected_sources: &HashSet<DataUsageCacheSource>,
    next_cycle: u64,
    leader_epoch: u64,
) -> Option<ScannerPublicationFloor> {
    let mut usage: DataUsageInfo = serde_json::from_slice(data?).ok()?;
    if usage.scanner_epoch.is_some_and(|epoch| epoch > leader_epoch) {
        return None;
    }
    if crate::scanner::data_usage_info_is_bootstrap_pending(&usage) {
        return Some(ScannerPublicationFloor::Bootstrap);
    }
    let cycle = usage.scanner_cycle.filter(|cycle| *cycle < next_cycle)?;
    let fenced_epoch = usage.scanner_epoch?;
    if usage.usage_snapshot_set_states.is_empty() {
        return (!expected_sources.is_empty()
            && usage.is_complete_bucket_usage_snapshot()
            && !usage.usage_snapshot_partial
            && !usage.usage_snapshot_observational
            && usage.usage_snapshot_converged.is_some()
            && usage.buckets_count == 0
            && usage.buckets_usage.is_empty()
            && usage.bucket_sizes.is_empty()
            && usage.objects_total_count == 0
            && usage.objects_total_size == 0
            && usage.versions_total_count == 0
            && usage.delete_markers_total_count == 0)
            .then_some(ScannerPublicationFloor::Published(cycle));
    }
    let baseline_sources = usage
        .usage_snapshot_set_states
        .iter()
        .map(|state| {
            Some(DataUsageCacheSource::new(
                usize::try_from(state.pool_index).ok()?,
                usize::try_from(state.set_index).ok()?,
            ))
        })
        .collect::<Option<HashSet<_>>>()?;
    // Hot pool expansion appends higher-numbered pools without adding or
    // removing sets inside existing pools; reject baselines missing any set
    // from `0..=max_baseline_pool`.
    let max_baseline_pool = baseline_sources.iter().map(|source| source.pool_index).max()?;
    if !baseline_sources.is_subset(expected_sources)
        || expected_sources
            .iter()
            .any(|source| source.pool_index <= max_baseline_pool && !baseline_sources.contains(source))
    {
        return None;
    }
    let first_state = usage.usage_snapshot_set_states.first()?;
    let set_epoch = first_state.scanner_epoch?;
    if set_epoch > fenced_epoch {
        return None;
    }
    let plan = DataUsageScanPlanDigest(first_state.scan_plan_digest?);
    // Leader handoffs fence `usage.scanner_epoch` without rewriting each set
    // state's original publication epoch; validate all set states against their
    // consistent publication epoch while still bounding it by `fenced_epoch`.
    usage.scanner_epoch = Some(set_epoch);
    complete_scanner_cache_snapshot_plan_digest(
        &usage,
        ScannerCacheBaselineProof {
            authoritative_data: None,
            observed_candidate_data: None,
            expected_sources: &baseline_sources,
            leader_epoch: set_epoch,
            want_cycle: cycle,
            scan_plan_digest: plan,
        },
        None,
    )?;
    Some(ScannerPublicationFloor::Published(cycle))
}

#[cfg(test)]
pub(crate) fn current_cache_root_or_prepare(
    cache: &mut DataUsageCache,
    name: &str,
    source: DataUsageCacheSource,
    next_cycle: u64,
    leader_epoch: u64,
    scan_plan_digest: DataUsageScanPlanDigest,
    require_source: bool,
) -> DataUsageCacheScanState {
    current_cache_root_or_prepare_with_generation(
        cache,
        name,
        source,
        next_cycle,
        leader_epoch,
        scan_plan_digest,
        DataUsageCacheReuseOptions {
            require_source,
            tier_registry_generation: None,
            checkpoint_identity: None,
            checkpoint_plan_digest: None,
            completed_checkpoint_cycle_floor: None,
            has_active_lifecycle: false,
        },
    )
}

pub(crate) fn current_cache_root_or_prepare_with_generation(
    cache: &mut DataUsageCache,
    name: &str,
    source: DataUsageCacheSource,
    next_cycle: u64,
    leader_epoch: u64,
    scan_plan_digest: DataUsageScanPlanDigest,
    options: DataUsageCacheReuseOptions,
) -> DataUsageCacheScanState {
    let checkpoint_plan_digest = options.checkpoint_plan_digest.unwrap_or(scan_plan_digest);
    // A new leader must not discard finished progress while other buckets
    // still need budget. Adopt only completed, unpublished coverage; after
    // the aggregate is published the cycle floor forces the usual refresh.
    // Keep the saved cycle unchanged so reuse cannot extend this authority.
    // The reuse plan still binds every process incarnation: a restart may
    // lose unflushed dirty hints and must invalidate completed coverage.
    let unpublished_completion = options.completed_checkpoint_cycle_floor.is_some_and(|floor| {
        let unpublished = match floor {
            ScannerPublicationFloor::Bootstrap => true,
            ScannerPublicationFloor::Published(cycle) => cache.info.next_cycle > cycle,
        };
        unpublished && cache.info.next_cycle <= next_cycle && cache.info.leader_epoch < leader_epoch
    }) && options.checkpoint_identity.is_some_and(|identity| {
        identity.is_valid()
            && cache.info.scan_identity == Some(identity)
            && cache.info.tier_registry_generation == Some(identity.tier_registry_generation)
            && options.tier_registry_generation == Some(identity.tier_registry_generation)
    }) && name != DATA_USAGE_ROOT
        && cache.info.name == name
        && cache.info.source == Some(source)
        && cache.info.cache_key_format == DATA_USAGE_CACHE_KEY_FORMAT
        && cache.info.snapshot_complete
        && cache.info.last_update.is_some()
        && cache.info.scan_progress.is_none()
        && !cache.has_scan_position()
        && cache.info.scan_plan_digest == Some(scan_plan_digest)
        && options.checkpoint_plan_digest.is_some()
        && cache.info.scan_coverage_digest == Some(checkpoint_plan_digest)
        && !cache
            .info
            .replication
            .as_ref()
            .is_some_and(|config| config.has_active_rules("", true))
        && !options.has_active_lifecycle
        && !cache
            .info
            .lifecycle
            .as_ref()
            .is_some_and(|config| config.has_active_rules(""))
        && !cache
            .info
            .hourly_lifecycle
            .as_ref()
            .is_some_and(|config| config.has_active_rules(""));
    if unpublished_completion && let Ok(root) = cache_root_entry_info(cache) {
        return DataUsageCacheScanState::Current(Box::new(root));
    }
    if cache.info.next_cycle <= next_cycle
        && cache.info.leader_epoch <= leader_epoch
        && cache.info.scan_identity != options.checkpoint_identity
    {
        cache.info.scan_plan_digest = None;
    }
    if options.tier_registry_generation.is_some_and(|generation| {
        cache.info.next_cycle <= next_cycle
            && cache.info.leader_epoch <= leader_epoch
            && cache.info.tier_registry_generation != Some(generation)
    }) {
        // Make prepare_for_scan take its reset path so an entry classified by
        // an older registry cannot be reused under the new cycle generation.
        cache.info.scan_plan_digest = None;
    }
    if cache.info.name == name
        && cache.info.next_cycle <= next_cycle
        && cache.info.leader_epoch <= leader_epoch
        && cache.info.snapshot_complete
        && cache
            .info
            .replication
            .as_ref()
            .is_some_and(|config| config.has_active_rules("", true))
    {
        // Replication writebacks leave namespace generations unchanged. A
        // completed cache must start a fresh coverage sweep, even on retry.
        cache.info.scan_progress = Some(crate::DataUsageScanProgress {
            started_plan: checkpoint_plan_digest,
            requested_plan: checkpoint_plan_digest,
        });
        cache.info.scan_plan_digest = None;
    }
    match current_cache_root_entry_with_generation(
        cache,
        name,
        source,
        next_cycle,
        leader_epoch,
        scan_plan_digest,
        options.tier_registry_generation,
    ) {
        Ok(Some(root)) => DataUsageCacheScanState::Current(Box::new(root)),
        current => DataUsageCacheScanState::Prepared {
            invalid_current: current.err(),
            outcome: match options.checkpoint_identity.filter(crate::DataUsageScanIdentity::is_valid) {
                Some(identity) => cache.prepare_bucket_checkpoint_with_coverage(
                    name,
                    next_cycle,
                    leader_epoch,
                    source,
                    scan_plan_digest,
                    checkpoint_plan_digest,
                    identity,
                ),
                None => cache.prepare_for_scan(name, next_cycle, leader_epoch, source, scan_plan_digest, options.require_source),
            },
        },
    }
}

#[cfg(test)]
pub(super) fn cache_snapshot_is_current(
    cache: &DataUsageCache,
    name: &str,
    source: DataUsageCacheSource,
    next_cycle: u64,
    leader_epoch: u64,
    scan_plan_digest: DataUsageScanPlanDigest,
) -> bool {
    matches!(
        current_cache_root_entry_with_generation(cache, name, source, next_cycle, leader_epoch, scan_plan_digest, None),
        Ok(Some(_))
    )
}

/// A set cache that stands in for buckets whose walk stopped early is not
/// the execution a full walk of the same cycle produces. Bind the carried
/// bucket names so neither snapshot is adopted in place of the other by the
/// same-execution reuse in `persist_and_publish_cache_snapshot`.
pub(super) fn scanner_carried_execution_digest(
    execution_digest: DataUsageScanPlanDigest,
    carried_buckets: &[String],
) -> DataUsageScanPlanDigest {
    if carried_buckets.is_empty() {
        return execution_digest;
    }
    let mut carried = carried_buckets.to_vec();
    carried.sort_unstable();
    let mut hasher = Sha256::new();
    hasher.update(b"scanner-carried-execution-v1");
    hasher.update(execution_digest.0);
    hasher.update(u64::try_from(carried.len()).unwrap_or(u64::MAX).to_be_bytes());
    for bucket in carried {
        hasher.update(u64::try_from(bucket.len()).unwrap_or(u64::MAX).to_be_bytes());
        hasher.update(bucket.as_bytes());
    }
    DataUsageScanPlanDigest(hasher.finalize().into())
}

/// Replication statistics are observational and may change within one
/// namespace execution. Bind them without relaxing same-execution reuse.
pub(super) fn scanner_replication_execution_digest(
    execution_digest: DataUsageScanPlanDigest,
    cache: &DataUsageCache,
) -> DataUsageScanPlanDigest {
    let mut entries = cache
        .cache
        .iter()
        .filter_map(|(key, entry)| {
            entry
                .replication_stats
                .as_ref()
                .filter(|stats| stats.replica_size != 0 || stats.replica_count != 0 || !stats.targets.is_empty())
                .map(|stats| (key, stats))
        })
        .collect::<Vec<_>>();
    if entries.is_empty() {
        return execution_digest;
    }
    entries.sort_unstable_by(|left, right| left.0.cmp(right.0));
    let mut hasher = Sha256::new();
    hasher.update(b"scanner-replication-execution-v1");
    hasher.update(execution_digest.0);
    for (key, stats) in entries {
        hasher.update(u64::try_from(key.len()).unwrap_or(u64::MAX).to_be_bytes());
        hasher.update(key.as_bytes());
        hasher.update(stats.replica_size.to_be_bytes());
        hasher.update(stats.replica_count.to_be_bytes());
        let mut targets = stats.targets.iter().collect::<Vec<_>>();
        targets.sort_unstable_by(|left, right| left.0.cmp(right.0));
        hasher.update(u64::try_from(targets.len()).unwrap_or(u64::MAX).to_be_bytes());
        for (arn, target) in targets {
            hasher.update(u64::try_from(arn.len()).unwrap_or(u64::MAX).to_be_bytes());
            hasher.update(arn.as_bytes());
            let rustfs_data_usage::ReplicationTargetUsage {
                pending_size,
                replicated_size,
                failed_size,
                failed_count,
                pending_count,
                missed_threshold_size,
                after_threshold_size,
                missed_threshold_count,
                after_threshold_count,
                replicated_count,
            } = target;
            for value in [
                pending_size,
                replicated_size,
                failed_size,
                failed_count,
                pending_count,
                missed_threshold_size,
                after_threshold_size,
                missed_threshold_count,
                after_threshold_count,
                replicated_count,
            ] {
                hasher.update(value.to_be_bytes());
            }
        }
    }
    DataUsageScanPlanDigest(hasher.finalize().into())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct ScannerSnapshotIdentity {
    pub(super) cycle: u64,
    pub(super) leader_epoch: u64,
    pub(super) plan_digest: DataUsageScanPlanDigest,
    pub(super) coverage_digest: DataUsageScanPlanDigest,
    pub(super) tier_registry_generation: Option<u64>,
}

pub(super) struct ScannerSnapshotScope<'a> {
    pub(super) sources: &'a HashSet<DataUsageCacheSource>,
    pub(super) buckets: &'a [String],
    pub(super) identity: ScannerSnapshotIdentity,
}

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub(super) enum ScannerSnapshotValidationError {
    #[error("scanner snapshot does not cover the expected complete sets")]
    IncompleteSets,
    #[error("scanner snapshot does not match the requested generation")]
    GenerationMismatch,
    #[error("scanner snapshot bucket inventory is invalid")]
    InvalidInventory,
    #[error("scanner snapshot root is incomplete or corrupt")]
    InvalidRoot,
}

struct ValidatedScannerSnapshot<'a> {
    results: &'a [DataUsageCache],
    last_update: SystemTime,
}

impl<'a> ValidatedScannerSnapshot<'a> {
    fn validate(
        results: &'a [DataUsageCache],
        scope: &ScannerSnapshotScope<'_>,
    ) -> std::result::Result<Self, ScannerSnapshotValidationError> {
        if !scanner_results_form_complete_snapshot(results, scope.sources) {
            return Err(ScannerSnapshotValidationError::IncompleteSets);
        }
        let bucket_keys = scope
            .buckets
            .iter()
            .map(|bucket| crate::hash_path(bucket).key())
            .collect::<HashSet<_>>();
        if bucket_keys.len() != scope.buckets.len()
            || scope
                .buckets
                .iter()
                .any(|bucket| bucket.is_empty() || bucket == DATA_USAGE_ROOT)
        {
            return Err(ScannerSnapshotValidationError::InvalidInventory);
        }
        for result in results {
            if result.info.next_cycle != scope.identity.cycle
                || result.info.leader_epoch != scope.identity.leader_epoch
                || result.info.scan_plan_digest != Some(scope.identity.plan_digest)
                || result.info.scan_coverage_digest != Some(scope.identity.coverage_digest)
                || result.info.tier_registry_generation != scope.identity.tier_registry_generation
            {
                return Err(ScannerSnapshotValidationError::GenerationMismatch);
            }
            if result.info.name != DATA_USAGE_ROOT
                || result.info.cache_key_format != DATA_USAGE_CACHE_KEY_FORMAT
                || !result.has_complete_root_inventory(&bucket_keys)
            {
                return Err(ScannerSnapshotValidationError::InvalidRoot);
            }
        }
        let last_update = results
            .iter()
            .filter_map(|result| result.info.last_update)
            .max()
            .ok_or(ScannerSnapshotValidationError::IncompleteSets)?;
        Ok(Self { results, last_update })
    }
}

#[derive(Clone, Debug)]
pub(crate) struct ScannerPublicationExpectation {
    candidate: Arc<([u8; 32], DataUsageScanPlanDigest)>,
}

impl ScannerPublicationExpectation {
    pub(crate) fn matches_encoded_candidate(&self, digest: &[u8; 32]) -> bool {
        &self.candidate.0 == digest
    }

    pub(crate) fn same_candidate(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.candidate, &other.candidate) && self.candidate.1 == other.candidate.1
    }

    #[cfg(feature = "e2e-test-hooks")]
    pub(crate) fn e2e_digests(&self) -> (String, String) {
        (crate::e2e_barrier::hex(&self.candidate.0), crate::e2e_barrier::hex(&self.candidate.1.0))
    }

    #[cfg(test)]
    pub(crate) fn for_tests(candidate_digest: [u8; 32], coverage_digest: DataUsageScanPlanDigest) -> Self {
        Self {
            candidate: Arc::new((candidate_digest, coverage_digest)),
        }
    }
}

pub(super) struct ValidatedUsageCandidate {
    data: DataUsageInfo,
    #[cfg(test)]
    last_update: SystemTime,
    coverage_digest: DataUsageScanPlanDigest,
}

pub(super) fn empty_namespace_usage_candidate(
    all_buckets: &[BucketInfo],
    sources: &HashSet<DataUsageCacheSource>,
    buckets_by_source: &HashMap<DataUsageCacheSource, Vec<BucketInfo>>,
    identity: ScannerSnapshotIdentity,
) -> Option<ValidatedUsageCandidate> {
    let candidate: std::result::Result<ValidatedUsageCandidate, CandidateOutcome> = (|| {
        if !all_buckets.is_empty()
            || sources.is_empty()
            || sources.len() != buckets_by_source.len()
            || sources
                .iter()
                .any(|source| buckets_by_source.get(source).is_none_or(|buckets| !buckets.is_empty()))
        {
            return Err(CandidateOutcome::EmptyNamespaceGuard);
        }
        let last_update = SystemTime::now();
        Ok(ValidatedUsageCandidate {
            data: DataUsageInfo {
                last_update: Some(last_update),
                scanner_cycle: Some(identity.cycle),
                scanner_epoch: Some(identity.leader_epoch),
                usage_snapshot_complete: true,
                usage_snapshot_scan_coverage: Some(rustfs_data_usage::DataUsageScanCoverage {
                    measured_at: last_update,
                    bucket_count: 0,
                    set_count: u64::try_from(sources.len()).map_err(|_| CandidateOutcome::CountOverflow)?,
                }),
                ..Default::default()
            },
            #[cfg(test)]
            last_update,
            coverage_digest: identity.coverage_digest,
        })
    })();
    global_metrics().record_usage_candidate(
        CandidateKind::Completed,
        match &candidate {
            Ok(_) => CandidateOutcome::Accepted,
            Err(outcome) => *outcome,
        },
    );
    candidate.ok()
}

impl ValidatedUsageCandidate {
    pub(super) fn needs_completed_history(&self, pending: &ScannerCyclePendingBuckets) -> bool {
        !pending.is_empty()
            || self
                .data
                .buckets_usage
                .values()
                .any(|usage| usage.usage_value_state == Some(rustfs_data_usage::BucketUsageValueState::Carried))
    }

    pub(super) fn retain_completed_certifications(
        &mut self,
        baseline: &DataUsageInfo,
        pending: &ScannerCyclePendingBuckets,
    ) -> bool {
        self.data.usage_snapshot_noninitial_buckets = baseline.usage_snapshot_noninitial_buckets.clone();
        self.data.usage_snapshot_rebuild_generation = baseline.usage_snapshot_rebuild_generation.clone();
        let retained = self
            .data
            .buckets_usage
            .iter()
            .filter(|(bucket, usage)| {
                pending.contains(*bucket) || usage.usage_value_state == Some(rustfs_data_usage::BucketUsageValueState::Carried)
            })
            .map(|(bucket, _)| bucket.clone())
            .collect::<Vec<_>>();
        for bucket in retained {
            let Some(current) = self.data.buckets_usage.get(&bucket) else { continue };
            let previous = baseline.buckets_usage.get(&bucket).filter(|previous| {
                previous.bucket_incarnation.is_some()
                    && previous.bucket_incarnation == current.bucket_incarnation
                    && previous.usage_certification.is_some()
                    && matches!(
                        previous.usage_value_state,
                        Some(
                            rustfs_data_usage::BucketUsageValueState::Certified
                                | rustfs_data_usage::BucketUsageValueState::Carried
                        )
                    )
            });
            if let Some(previous) = previous {
                let mut previous = previous.clone();
                previous.mark_carried();
                self.data.buckets_usage.insert(bucket, previous);
            } else if pending.contains(&bucket) {
                self.data.buckets_usage.remove(&bucket);
            } else {
                return false;
            }
        }
        self.data.bucket_sizes = self
            .data
            .buckets_usage
            .iter()
            .map(|(name, usage)| (name.clone(), usage.size))
            .collect();
        self.data.buckets_count = u64::try_from(self.data.buckets_usage.len()).unwrap_or(u64::MAX);
        self.data.replication_info.clear();
        self.data.tier_stats = None;
        self.data.unknown_tier_stats = None;
        self.data.checked_calculate_totals()
    }

    pub(super) fn retain_carried_certifications(&mut self, baseline: &DataUsageInfo) {
        for (bucket, usage) in &mut self.data.buckets_usage {
            if usage.usage_value_state != Some(rustfs_data_usage::BucketUsageValueState::Carried) {
                continue;
            }
            let Some(previous) = baseline.buckets_usage.get(bucket) else { continue };
            let mut left = usage.clone();
            let mut right = previous.clone();
            left.usage_value_state = None;
            left.usage_certification = None;
            right.usage_value_state = None;
            right.usage_certification = None;
            if left == right {
                usage.usage_certification = previous.usage_certification;
            }
        }
    }

    pub(super) fn prepare(
        mut self,
        status: ScannerCycleStatus,
        pending_buckets: &ScannerCyclePendingBuckets,
    ) -> (DataUsageInfo, Option<ScannerPublicationExpectation>) {
        let certified_at = SystemTime::now();
        if status == ScannerCycleStatus::Complete {
            self.data.usage_snapshot_initial_view_version = Some(1);
        }
        for (bucket, usage) in &mut self.data.buckets_usage {
            if usage.usage_value_state == Some(rustfs_data_usage::BucketUsageValueState::Certified) {
                if status == ScannerCycleStatus::Complete && !pending_buckets.contains(bucket) {
                    usage.certify(rustfs_data_usage::BucketUsageCertification {
                        epoch: self.data.scanner_epoch.unwrap_or_default(),
                        cycle: self.data.scanner_cycle.unwrap_or_default(),
                        certified_at,
                    });
                } else {
                    usage.mark_observed();
                }
            }
        }
        if status == ScannerCycleStatus::Complete {
            self.data
                .usage_snapshot_bucket_observations
                .retain(|bucket, _| pending_buckets.contains(bucket));
        }
        apply_scanner_cycle_publication_marks(&mut self.data, status, pending_buckets);
        let expectation = if status == ScannerCycleStatus::Complete {
            struct DigestWriter(Sha256);
            impl std::io::Write for DigestWriter {
                fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                    self.0.update(bytes);
                    Ok(bytes.len())
                }
                fn flush(&mut self) -> std::io::Result<()> {
                    Ok(())
                }
            }
            let mut writer = DigestWriter(Sha256::new());
            serde_json::to_writer(&mut writer, &self.data)
                .ok()
                .map(|()| ScannerPublicationExpectation {
                    candidate: Arc::new((writer.0.finalize().into(), self.coverage_digest)),
                })
        } else {
            None
        };
        (self.data, expectation)
    }
}

#[cfg(test)]
pub(super) fn completed_data_usage_info(
    results: &[DataUsageCache],
    scope: &ScannerSnapshotScope<'_>,
    tier_registry_names: &[String],
    bucket_plan_complete: bool,
    cancelled: bool,
) -> Option<(DataUsageInfo, SystemTime)> {
    completed_usage_candidate(results, scope, tier_registry_names, bucket_plan_complete, cancelled)
        .ok()
        .map(|candidate| (candidate.data, candidate.last_update))
}

/// Certify an incarnation only when every contributing set reports the same non-nil identity.
fn certified_bucket_incarnation(results: &[DataUsageCache], bucket: &str) -> Option<uuid::Uuid> {
    let mut identities = results
        .iter()
        .map(|result| result.info.scan_bucket_incarnations.get(bucket).copied());
    let first = identities.next().flatten().filter(|id| !id.is_nil())?;
    identities.all(|id| id == Some(first)).then_some(first)
}

pub(super) fn completed_usage_candidate(
    results: &[DataUsageCache],
    scope: &ScannerSnapshotScope<'_>,
    tier_registry_names: &[String],
    bucket_plan_complete: bool,
    cancelled: bool,
) -> std::result::Result<ValidatedUsageCandidate, CandidateOutcome> {
    let candidate: std::result::Result<ValidatedUsageCandidate, CandidateOutcome> = (|| {
        if !bucket_plan_complete {
            return Err(CandidateOutcome::InventoryIncomplete);
        }
        let completed_set_count = results.iter().filter(|result| result.info.last_update.is_some()).count();
        if !should_publish_completed_snapshot(completed_set_count, results.len(), cancelled) {
            return Err(CandidateOutcome::PublishGate);
        }
        let validated = ValidatedScannerSnapshot::validate(results, scope).map_err(|reason| match reason {
            ScannerSnapshotValidationError::IncompleteSets => CandidateOutcome::IncompleteSets,
            ScannerSnapshotValidationError::GenerationMismatch => CandidateOutcome::GenerationMismatch,
            ScannerSnapshotValidationError::InvalidInventory => CandidateOutcome::InvalidInventory,
            ScannerSnapshotValidationError::InvalidRoot => CandidateOutcome::InvalidRoot,
        })?;
        let results = validated.results;
        let all_buckets = scope.buckets;
        let registry_generation = scope.identity.tier_registry_generation;

        let mut total = DataUsageEntry::default();
        let mut bucket_entries = HashMap::with_capacity(all_buckets.len());
        for bucket in all_buckets {
            let mut merged = DataUsageEntry::default();
            for result in results {
                let entry = result.checked_flatten(bucket).ok_or(CandidateOutcome::Flatten)?;
                if !merged.checked_merge(&entry) {
                    return Err(CandidateOutcome::Merge);
                }
            }
            if !total.checked_merge(&merged) {
                return Err(CandidateOutcome::Merge);
            }
            if !tier_accounting_proof_is_publishable(&merged, registry_generation, tier_registry_names) {
                return Err(CandidateOutcome::TierProof);
            }
            bucket_entries.insert(bucket.clone(), merged);
        }

        if !tier_accounting_proof_is_publishable(&total, registry_generation, tier_registry_names) {
            return Err(CandidateOutcome::TierProof);
        }

        let merged_last_update = validated.last_update;
        let buckets_usage = bucket_entries
            .into_iter()
            .map(|(bucket, entry)| {
                let mut usage = checked_bucket_usage_info(entry).ok_or(CandidateOutcome::UsageCounters)?;
                usage.bucket_incarnation = certified_bucket_incarnation(results, &bucket).map(|id| id.to_string());
                let origins = results
                    .iter()
                    .map(|result| result.info.scan_bucket_value_origins.get(&bucket))
                    .collect::<Vec<_>>();
                usage.usage_value_state = if usage.bucket_incarnation.is_some()
                    && !origins.is_empty()
                    && origins.iter().all(|origin| {
                        origin.is_some_and(|origin| {
                            !origin.carried && origin.epoch == scope.identity.leader_epoch && origin.cycle == scope.identity.cycle
                        })
                    }) {
                    Some(rustfs_data_usage::BucketUsageValueState::Certified)
                } else if usage.bucket_incarnation.is_some()
                    && !origins.is_empty()
                    && origins.iter().all(|origin| origin.is_some_and(|origin| origin.carried))
                {
                    Some(rustfs_data_usage::BucketUsageValueState::Carried)
                } else {
                    None
                };
                Ok((bucket, usage))
            })
            .collect::<std::result::Result<HashMap<_, _>, CandidateOutcome>>()?;
        let bucket_sizes = buckets_usage
            .iter()
            .map(|(bucket, usage)| (bucket.clone(), usage.size))
            .collect();
        let mut usage_snapshot_set_states = results
            .iter()
            .map(|result| {
                let source = result.info.source.ok_or(CandidateOutcome::MissingSource)?;
                Ok(DataUsageSnapshotSetState {
                    pool_index: u64::try_from(source.pool_index).map_err(|_| CandidateOutcome::CountOverflow)?,
                    set_index: u64::try_from(source.set_index).map_err(|_| CandidateOutcome::CountOverflow)?,
                    scanner_cycle: Some(result.info.next_cycle),
                    scanner_epoch: Some(result.info.leader_epoch),
                    scan_plan_digest: Some(result.info.scan_plan_digest.ok_or(CandidateOutcome::SetState)?.0),
                    complete: true,
                    tombstone: false,
                    observation_only: false,
                    segment_invalidation_proof: clone_cache_value(&result.info.segment_invalidation_proof),
                })
            })
            .collect::<std::result::Result<Vec<_>, CandidateOutcome>>()?;
        usage_snapshot_set_states.sort_by_key(|state| (state.pool_index, state.set_index));
        let buckets_count = u64::try_from(all_buckets.len()).map_err(|_| CandidateOutcome::CountOverflow)?;
        let mut data_usage_info = DataUsageInfo {
            last_update: Some(merged_last_update),
            scanner_cycle: Some(scope.identity.cycle),
            scanner_epoch: Some(scope.identity.leader_epoch),
            objects_total_count: u64::try_from(total.objects).map_err(|_| CandidateOutcome::CountOverflow)?,
            versions_total_count: u64::try_from(total.versions).map_err(|_| CandidateOutcome::CountOverflow)?,
            delete_markers_total_count: u64::try_from(total.delete_markers).map_err(|_| CandidateOutcome::CountOverflow)?,
            objects_total_size: u64::try_from(total.size).map_err(|_| CandidateOutcome::CountOverflow)?,
            tier_stats: total.all_tier_stats.filter(|tiers| !tiers.is_empty()),
            unknown_tier_stats: total.unknown_tier_stats.filter(|stats| !stats.is_empty()),
            buckets_count,
            usage_snapshot_scan_coverage: Some(rustfs_data_usage::DataUsageScanCoverage {
                measured_at: merged_last_update,
                bucket_count: buckets_count,
                set_count: u64::try_from(usage_snapshot_set_states.len()).map_err(|_| CandidateOutcome::CountOverflow)?,
            }),
            bucket_sizes,
            buckets_usage,
            usage_snapshot_complete: true,
            usage_snapshot_set_states,
            ..Default::default()
        };
        attach_bucket_observations(&mut data_usage_info, results, scope.sources, all_buckets, tier_registry_names, true);
        Ok(ValidatedUsageCandidate {
            data: data_usage_info,
            #[cfg(test)]
            last_update: merged_last_update,
            coverage_digest: scope.identity.coverage_digest,
        })
    })();
    global_metrics().record_usage_candidate(
        CandidateKind::Completed,
        match &candidate {
            Ok(_) => CandidateOutcome::Accepted,
            Err(outcome) => *outcome,
        },
    );
    candidate
}

/// Complete bucket rows may be published while another bucket is unfinished.
/// This is a separate object: it cannot certify a whole namespace or clear an
/// unfinished bucket's dirty responsibility.
pub(super) struct CertifiedBucketPublicationScope {
    pub(super) sources: Vec<rustfs_data_usage::CertifiedBucketsSource>,
    pub(super) movement_generation: u64,
}

pub(super) fn certified_buckets_candidate(
    results: &[DataUsageCache],
    scope: &ScannerSnapshotScope<'_>,
    completions: &ScannerBucketCompletions,
    uncertified: &HashSet<String>,
    baseline: &DataUsageInfo,
    publication: CertifiedBucketPublicationScope,
    tier_names: &[String],
) -> Option<DataUsageInfo> {
    let CertifiedBucketPublicationScope {
        sources,
        movement_generation,
    } = publication;
    if results.len() != scope.sources.len()
        || sources.len() != scope.sources.len()
        || sources.iter().any(|source| {
            usize::try_from(source.pool_index)
                .ok()
                .zip(usize::try_from(source.set_index).ok())
                .is_none_or(|(pool, set)| !scope.sources.contains(&DataUsageCacheSource::new(pool, set)))
        })
    {
        return None;
    }
    let mut seen = HashSet::new();
    for result in results {
        let source = result.info.source?;
        if !scope.sources.contains(&source)
            || !seen.insert(source)
            || result.info.name != DATA_USAGE_ROOT
            || result.info.cache_key_format != DATA_USAGE_CACHE_KEY_FORMAT
            || result.info.next_cycle != scope.identity.cycle
            || result.info.leader_epoch != scope.identity.leader_epoch
            || result.info.scan_plan_digest != Some(scope.identity.plan_digest)
            || result.info.scan_coverage_digest != Some(scope.identity.coverage_digest)
            || result.info.tier_registry_generation != scope.identity.tier_registry_generation
        {
            return None;
        }
    }
    let updated_at = SystemTime::now();
    let mut bucket_incarnations = HashMap::new();
    let mut buckets_usage = HashMap::new();
    for bucket in scope.buckets {
        let Some(incarnation) = certified_bucket_incarnation(results, bucket) else { continue };
        bucket_incarnations.insert(bucket.clone(), incarnation.to_string());
        if uncertified.contains(bucket)
            || peer_certification::bucket_completed_in_all_sources(bucket, scope.sources, completions) != Some(incarnation)
        {
            continue;
        }
        let mut merged = DataUsageEntry::default();
        for result in results {
            let entry = result.checked_flatten(bucket)?;
            if entry.failed_objects != 0 || !merged.checked_merge(&entry) {
                return None;
            }
        }
        if !tier_accounting_proof_is_publishable(&merged, scope.identity.tier_registry_generation, tier_names) {
            return None;
        }
        let mut usage = checked_bucket_usage_info(merged)?;
        usage.bucket_incarnation = Some(incarnation.to_string());
        usage.certify(rustfs_data_usage::BucketUsageCertification {
            epoch: scope.identity.leader_epoch,
            cycle: scope.identity.cycle,
            certified_at: updated_at,
        });
        buckets_usage.insert(bucket.clone(), usage);
    }
    if buckets_usage.is_empty() {
        return None;
    }
    // Compatible previously complete values stay available with their original
    // certificate. They do not acquire this cycle's fresh completion.
    for (bucket, usage) in &baseline.buckets_usage {
        if usage.usage_certification.is_some() && usage.bucket_incarnation.as_ref() == bucket_incarnations.get(bucket) {
            buckets_usage.entry(bucket.clone()).or_insert_with(|| usage.clone());
        }
    }
    let mut data = DataUsageInfo {
        last_update: Some(updated_at),
        scanner_epoch: Some(scope.identity.leader_epoch),
        scanner_cycle: Some(scope.identity.cycle),
        buckets_count: u64::try_from(buckets_usage.len()).ok()?,
        buckets_usage,
        usage_snapshot_partial: true,
        usage_snapshot_converged: Some(false),
        usage_snapshot_authoritative_baseline: Some(baseline.snapshot_identity()),
        usage_snapshot_certified_buckets: Some(rustfs_data_usage::CertifiedBucketsScope {
            version: 1,
            baseline: baseline.snapshot_identity(),
            baseline_initial_bootstrap: baseline.usage_snapshot_initial_bootstrap,
            baseline_bootstrap_pending: baseline.usage_snapshot_bootstrap_pending,
            movement_generation,
            sources,
            bucket_incarnations,
            baseline_rebuild_generation: baseline.usage_snapshot_rebuild_generation.clone(),
        }),
        ..Default::default()
    };
    (data.checked_calculate_totals() && data.is_certified_buckets_snapshot()).then_some(data)
}

fn tier_accounting_proof_is_publishable(
    entry: &DataUsageEntry,
    registry_generation: Option<u64>,
    tier_registry_names: &[String],
) -> bool {
    let has_scalar_usage = entry.size > 0
        || entry.objects > 0
        || entry.versions > 0
        || entry.delete_markers > 0
        || entry.failed_objects > 0
        || !entry.obj_sizes.is_empty()
        || !entry.obj_versions.is_empty()
        || entry.replication_stats.as_ref().is_some_and(|stats| !stats.is_empty());
    let has_tier_accounted_data = entry
        .all_tier_stats
        .as_ref()
        .is_some_and(|stats| stats.tiers.values().any(|tier| !tier.is_empty()))
        || entry.unknown_tier_stats.as_ref().is_some_and(|stats| {
            stats.counter_overflowed
                || stats.unknown_bytes > 0
                || stats.unknown_physical_bytes > 0
                || stats.unknown_objects > 0
                || stats.unknown_versions > 0
        });

    let Some(proof) = entry.tier_accounting_proof else {
        return !has_scalar_usage && !has_tier_accounted_data;
    };
    if proof.overflowed
        || entry
            .unknown_tier_stats
            .as_ref()
            .is_some_and(|stats| stats.counter_overflowed)
        || u64::try_from(entry.size).ok() != Some(proof.logical_total)
    {
        return false;
    }
    let unknown_logical = entry.unknown_tier_stats.as_ref().map_or(0, |stats| stats.unknown_bytes);
    let unknown_physical = entry
        .unknown_tier_stats
        .as_ref()
        .map_or(0, |stats| stats.unknown_physical_bytes);
    if proof
        .logical_known
        .checked_add(unknown_logical)
        .is_none_or(|total| total != proof.logical_total)
        || proof
            .physical_known
            .checked_add(unknown_physical)
            .is_none_or(|total| total != proof.physical_total)
    {
        return false;
    }
    if registry_generation.is_some()
        && entry.all_tier_stats.as_ref().is_some_and(|stats| {
            stats.tiers.keys().any(|tier| {
                tier != crate::UNKNOWN_TIER
                    && tier != crate::storageclass::STANDARD
                    && tier != crate::storageclass::RRS
                    && !tier_registry_names.iter().any(|allowed| allowed == tier)
            })
        })
    {
        return false;
    }

    if !has_tier_accounted_data {
        return true;
    }

    let Some(tiers) = entry.all_tier_stats.as_ref() else {
        return false;
    };
    let map_unknown_physical = tiers.tiers.get(crate::UNKNOWN_TIER).map_or(0, |stats| stats.total_size);
    let companion_unknown_physical = entry
        .unknown_tier_stats
        .as_ref()
        .map_or(0, |stats| stats.unknown_physical_bytes);
    if map_unknown_physical != companion_unknown_physical {
        return false;
    }

    // A no-configuration scan intentionally stores only UNKNOWN_TIER after
    // the first unknown object; STANDARD/RRS remain absent to preserve the
    // historical empty-map shape. In that shape the scalar proof is the sole
    // source of known physical bytes. Configured registries seed at least one
    // non-UNKNOWN key, whose map total must match the proof.
    let has_known_tier_map = tiers.tiers.keys().any(|tier| tier.as_str() != crate::UNKNOWN_TIER);
    if !has_known_tier_map {
        return true;
    }
    let Some(known_tier_physical_total) = tiers
        .tiers
        .iter()
        .filter(|(tier, _)| tier.as_str() != crate::UNKNOWN_TIER)
        .map(|(_, stats)| stats)
        .try_fold(0_u64, |total, stats| total.checked_add(stats.total_size))
    else {
        return false;
    };
    proof.physical_known == known_tier_physical_total
}

/// A finished bucket can contribute to the admin view while another bucket
/// keeps its set incomplete. Set seeds and carried values have no fresh receipt.
fn fresh_incomplete_bucket_at(cache: &DataUsageCache, bucket: &str) -> Option<SystemTime> {
    let origin = cache.info.scan_bucket_value_origins.get(bucket)?;
    if cache.info.snapshot_complete
        || cache.info.tier_registry_generation.is_none()
        || origin.carried
        || (origin.epoch, origin.cycle) != (cache.info.leader_epoch, cache.info.next_cycle)
        || cache.info.scan_bucket_incarnations.get(bucket).is_none_or(uuid::Uuid::is_nil)
    {
        return None;
    }
    let entry = cache.find(bucket)?;
    // The set collector installs a flattened entry only after the worker
    // validated the entire bucket scope. An unfinished tree is not a receipt.
    (entry.children.is_empty() && entry.failed_objects == 0).then_some(origin.completed_at)
}

/// Project full-source observations into an additive field. No companion
/// enters the canonical counters, cold-cache proof, or dirty ACK eligibility.
fn attach_bucket_observations(
    data: &mut DataUsageInfo,
    results: &[DataUsageCache],
    expected_sources: &HashSet<DataUsageCacheSource>,
    buckets: &[String],
    tier_names: &[String],
    include_fresh: bool,
) {
    let mut sources = expected_sources.iter().copied().collect::<Vec<_>>();
    sources.sort_unstable_by_key(|source| (source.pool_index, source.set_index));
    for bucket in buckets {
        let mut merged = DataUsageEntry::default();
        let mut provenance = Vec::with_capacity(sources.len());
        let mut incarnation = None;
        let mut saw_observation = false;
        let mut valid = !sources.is_empty();
        for source in &sources {
            let Some(result) = results.iter().find(|result| result.info.source == Some(*source)) else {
                valid = false;
                break;
            };
            let Some(state) = data.usage_snapshot_set_states.iter().find(|state| {
                usize::try_from(state.pool_index).ok() == Some(source.pool_index)
                    && usize::try_from(state.set_index).ok() == Some(source.set_index)
            }) else {
                valid = false;
                break;
            };
            let Some(plan) = state.scan_plan_digest else {
                valid = false;
                break;
            };
            let contribution = result.info.scan_bucket_observations.get(bucket).filter(|observation| {
                observation.matches(*source, observation.identity)
                    && observation.identity.tier_registry_generation == result.info.tier_registry_generation.unwrap_or_default()
                    && observation.completed_epoch <= result.info.leader_epoch
                    && observation.completed_cycle <= result.info.next_cycle
                    && result.info.scan_bucket_incarnations.get(bucket) == Some(&observation.identity.bucket_incarnation)
            });
            let (entry, id, epoch, cycle, completed_at, started, requested) = if let Some(observation) = contribution {
                saw_observation = true;
                (
                    observation.entry.clone(),
                    observation.identity.bucket_incarnation,
                    observation.completed_epoch,
                    observation.completed_cycle,
                    observation.completed_at,
                    observation.started_plan.0,
                    observation.requested_plan.0,
                )
            } else {
                let (Some(entry), Some(id), Some(origin)) = (
                    result.checked_flatten(bucket),
                    result.info.scan_bucket_incarnations.get(bucket),
                    result.info.scan_bucket_value_origins.get(bucket),
                ) else {
                    valid = false;
                    break;
                };
                let fresh = state.scanner_epoch == data.scanner_epoch
                    && state.scanner_cycle == data.scanner_cycle
                    && Some(result.info.leader_epoch) == state.scanner_epoch
                    && Some(result.info.next_cycle) == state.scanner_cycle
                    && result.info.scan_plan_digest == Some(DataUsageScanPlanDigest(plan))
                    && fresh_incomplete_bucket_at(result, bucket).is_some();
                if !result.info.snapshot_complete && !result.info.lkg_snapshot_complete && !fresh {
                    valid = false;
                    break;
                }
                saw_observation |= fresh;
                (entry, *id, origin.epoch, origin.cycle, origin.completed_at, plan, plan)
            };
            if id.is_nil()
                || incarnation.is_some_and(|previous| previous != id)
                || !tier_accounting_proof_is_publishable(&entry, result.info.tier_registry_generation, tier_names)
                || !merged.checked_merge(&entry)
            {
                valid = false;
                break;
            }
            incarnation = Some(id);
            let (Ok(pool_index), Ok(set_index)) = (u64::try_from(source.pool_index), u64::try_from(source.set_index)) else {
                valid = false;
                break;
            };
            provenance.push(rustfs_data_usage::DataUsageBucketObservationSource {
                pool_index,
                set_index,
                bucket_incarnation: id.to_string(),
                scanner_epoch: epoch,
                scanner_cycle: cycle,
                scan_plan_digest: plan,
                started_plan: started,
                requested_plan: requested,
                completed_at,
            });
        }
        if !valid || (!saw_observation && !include_fresh) {
            continue;
        }
        let (Some(mut usage), Some(incarnation), Some(completed_at)) = (
            checked_bucket_usage_info(merged),
            incarnation,
            provenance.iter().map(|source| source.completed_at).min(),
        ) else {
            continue;
        };
        usage.bucket_incarnation = Some(incarnation.to_string());
        usage.mark_observed();
        let observation = rustfs_data_usage::DataUsageBucketObservation {
            local_walk_started_at: None,
            version: rustfs_data_usage::DATA_USAGE_BUCKET_OBSERVATION_VERSION,
            usage,
            snapshot_identity: data.snapshot_identity(),
            completed_at,
            sources: provenance,
        };
        if observation.matches_snapshot(data, &incarnation.to_string()) {
            data.usage_snapshot_bucket_observations.insert(bucket.clone(), observation);
        }
    }
}

/// Build a non-authoritative view from the set snapshots that completed this
/// cycle plus compatible per-set last-known-good caches.  The caller must
/// persist this result only on the observational object; a missing set is
/// intentionally represented by an incomplete state and is never treated as
/// an empty set.
pub(super) fn observational_data_usage_info(
    results: &[DataUsageCache],
    expected_sources: &HashSet<DataUsageCacheSource>,
    all_buckets: &[String],
    tier_registry_names: &[String],
    expected_plan_digest: DataUsageScanPlanDigest,
    scanner_cycle: u64,
    leader_epoch: u64,
) -> Option<(DataUsageInfo, SystemTime)> {
    let candidate: std::result::Result<(DataUsageInfo, SystemTime), CandidateOutcome> = (|| {
        let mut by_source = HashMap::with_capacity(results.len());
        for result in results {
            let source = result.info.source.ok_or(CandidateOutcome::MissingSource)?;
            if !expected_sources.contains(&source) || by_source.insert(source, result).is_some() {
                return Err(CandidateOutcome::SourceMembership);
            }
        }

        let mut usable = Vec::new();
        let mut observed_last_update = None;
        let mut observed_generation = None;
        let mut set_states = Vec::with_capacity(expected_sources.len());
        let mut sources = expected_sources.iter().copied().collect::<Vec<_>>();
        sources.sort_by_key(|source| (source.pool_index, source.set_index));
        for source in sources {
            let result = by_source.get(&source).copied();
            let current = result.filter(|result| {
                result.info.snapshot_complete
                    && result.info.next_cycle == scanner_cycle
                    && result.info.leader_epoch == leader_epoch
                    && result.info.scan_plan_digest == Some(expected_plan_digest)
            });
            let lkg = result.filter(|result| {
                !result.info.snapshot_complete
                    && result.info.lkg_snapshot_complete
                    && result.info.lkg_scan_plan_digest == Some(expected_plan_digest)
                    && result.info.lkg_leader_epoch.is_some_and(|epoch| {
                        epoch < leader_epoch
                            || (epoch == leader_epoch && result.info.lkg_next_cycle.is_some_and(|cycle| cycle <= scanner_cycle))
                    })
            });
            let observation_source = result
                .filter(|result| {
                    result.info.next_cycle == scanner_cycle
                        && result.info.leader_epoch == leader_epoch
                        && result.info.scan_plan_digest == Some(expected_plan_digest)
                })
                .and_then(|result| {
                    let latest = all_buckets
                        .iter()
                        .filter_map(|bucket| {
                            let mixed = result.info.scan_bucket_observations.get(bucket).filter(|observation| {
                                observation.matches(source, observation.identity)
                                    && result.info.scan_bucket_incarnations.get(bucket)
                                        == Some(&observation.identity.bucket_incarnation)
                                    && Some(observation.identity.tier_registry_generation) == result.info.tier_registry_generation
                                    && (observation.completed_epoch, observation.completed_cycle) <= (leader_epoch, scanner_cycle)
                            });
                            mixed
                                .map(|observation| observation.completed_at)
                                .or_else(|| fresh_incomplete_bucket_at(result, bucket))
                        })
                        .max()?;
                    Some((result, latest))
                });
            if let Some((observed, latest)) = observation_source {
                if observed_generation.is_some_and(|generation| Some(generation) != observed.info.tier_registry_generation) {
                    return Err(CandidateOutcome::TierGeneration);
                }
                observed_generation = observed.info.tier_registry_generation;
                observed_last_update = Some(observed_last_update.map_or(latest, |previous: SystemTime| previous.max(latest)));
            }
            let observation_source = observation_source.map(|(result, _)| result);
            let current_snapshot = current.is_some();
            let selected = current.or(lkg);
            if let Some(selected) = selected {
                let (cycle, epoch, digest, last_update, complete, segment_invalidation_proof) = if current_snapshot {
                    (
                        Some(selected.info.next_cycle),
                        Some(selected.info.leader_epoch),
                        selected.info.scan_plan_digest.map(|digest| digest.0),
                        selected.info.last_update,
                        true,
                        clone_cache_value(&selected.info.segment_invalidation_proof),
                    )
                } else {
                    (
                        selected.info.lkg_next_cycle,
                        selected.info.lkg_leader_epoch,
                        selected.info.lkg_scan_plan_digest.map(|digest| digest.0),
                        selected.info.lkg_last_update,
                        false,
                        None,
                    )
                };
                let (cycle, epoch, digest) = if let Some(observed) = observation_source {
                    (
                        Some(observed.info.next_cycle),
                        Some(observed.info.leader_epoch),
                        Some(expected_plan_digest.0),
                    )
                } else {
                    (cycle, epoch, digest)
                };
                set_states.push(DataUsageSnapshotSetState {
                    pool_index: u64::try_from(source.pool_index).map_err(|_| CandidateOutcome::CountOverflow)?,
                    set_index: u64::try_from(source.set_index).map_err(|_| CandidateOutcome::CountOverflow)?,
                    scanner_cycle: cycle,
                    scanner_epoch: epoch,
                    scan_plan_digest: digest,
                    complete,
                    tombstone: false,
                    observation_only: false,
                    segment_invalidation_proof,
                });
                usable.push((selected, last_update));
            } else {
                set_states.push(DataUsageSnapshotSetState {
                    pool_index: u64::try_from(source.pool_index).map_err(|_| CandidateOutcome::CountOverflow)?,
                    set_index: u64::try_from(source.set_index).map_err(|_| CandidateOutcome::CountOverflow)?,
                    scanner_cycle: observation_source.map(|result| result.info.next_cycle),
                    scanner_epoch: observation_source.map(|result| result.info.leader_epoch),
                    scan_plan_digest: Some(expected_plan_digest.0),
                    complete: false,
                    tombstone: false,
                    observation_only: observation_source.is_some(),
                    segment_invalidation_proof: None,
                });
            }
        }
        if usable.is_empty() && observed_last_update.is_none() {
            return Err(CandidateOutcome::NoUsableSnapshots);
        }
        let has_canonical_sources = !usable.is_empty();
        let registry_generation = usable
            .first()
            .map(|(result, _)| result.info.tier_registry_generation)
            .unwrap_or(observed_generation);
        if observed_generation.is_some() && registry_generation != observed_generation {
            return Err(CandidateOutcome::TierGeneration);
        }
        if usable.iter().any(|(result, _)| match registry_generation {
            Some(generation) => result.info.tier_registry_generation != Some(generation),
            None => result.info.tier_registry_generation.is_some(),
        }) {
            return Err(CandidateOutcome::TierGeneration);
        }

        let mut total = DataUsageEntry::default();
        let mut bucket_entries = HashMap::with_capacity(all_buckets.len());
        let mut merged_last_update = observed_last_update;
        for (result, last_update) in usable {
            if let Some(update) = last_update {
                merged_last_update = Some(merged_last_update.map_or(update, |current: SystemTime| current.max(update)));
            }
            for bucket in all_buckets {
                let Some(entry) = result.checked_flatten(bucket) else {
                    continue;
                };
                let bucket_entry = bucket_entries.entry(bucket.clone()).or_insert_with(DataUsageEntry::default);
                if !bucket_entry.checked_merge(&entry) {
                    return Err(CandidateOutcome::Merge);
                }
                if !total.checked_merge(&entry) {
                    return Err(CandidateOutcome::Merge);
                }
            }
        }
        if bucket_entries
            .values()
            .any(|entry| !tier_accounting_proof_is_publishable(entry, registry_generation, tier_registry_names))
        {
            return Err(CandidateOutcome::TierProof);
        }
        if has_canonical_sources && !tier_accounting_proof_is_publishable(&total, registry_generation, tier_registry_names) {
            return Err(CandidateOutcome::TierProof);
        }
        let merged_last_update = merged_last_update.ok_or(CandidateOutcome::MissingLastUpdate)?;
        let buckets_usage = bucket_entries
            .into_iter()
            .map(|(bucket, entry)| Ok((bucket, checked_bucket_usage_info(entry).ok_or(CandidateOutcome::UsageCounters)?)))
            .collect::<std::result::Result<HashMap<_, _>, CandidateOutcome>>()?;
        let mut data = DataUsageInfo {
            last_update: Some(merged_last_update),
            scanner_cycle: Some(scanner_cycle),
            scanner_epoch: Some(leader_epoch),
            objects_total_count: u64::try_from(total.objects).map_err(|_| CandidateOutcome::CountOverflow)?,
            versions_total_count: u64::try_from(total.versions).map_err(|_| CandidateOutcome::CountOverflow)?,
            delete_markers_total_count: u64::try_from(total.delete_markers).map_err(|_| CandidateOutcome::CountOverflow)?,
            objects_total_size: u64::try_from(total.size).map_err(|_| CandidateOutcome::CountOverflow)?,
            tier_stats: total.all_tier_stats.filter(|tiers| !tiers.is_empty()),
            unknown_tier_stats: total.unknown_tier_stats.filter(|stats| !stats.is_empty()),
            buckets_count: u64::try_from(buckets_usage.len()).map_err(|_| CandidateOutcome::CountOverflow)?,
            bucket_sizes: buckets_usage
                .iter()
                .map(|(bucket, usage)| (bucket.clone(), usage.size))
                .collect(),
            buckets_usage,
            usage_snapshot_complete: false,
            usage_snapshot_partial: true,
            usage_snapshot_converged: Some(false),
            usage_snapshot_observational: true,
            usage_snapshot_set_states: set_states,
            ..Default::default()
        };
        attach_bucket_observations(&mut data, results, expected_sources, all_buckets, tier_registry_names, false);
        if !has_canonical_sources && data.usage_snapshot_bucket_observations.is_empty() {
            return Err(CandidateOutcome::NoUsableSnapshots);
        }
        Ok((data, merged_last_update))
    })();
    global_metrics().record_usage_candidate(
        CandidateKind::Observational,
        match &candidate {
            Ok(_) => CandidateOutcome::Accepted,
            Err(outcome) => *outcome,
        },
    );
    candidate.ok()
}

pub(super) async fn send_cache_root_entry_info(
    bucket_result_tx: &mpsc::Sender<DataUsageEntryInfo>,
    cache: &DataUsageCache,
    pending_maintenance_work: &AtomicBool,
) -> std::result::Result<(), ScannerError> {
    let root = cache_root_entry_info(cache)?;
    send_cache_root_entry(bucket_result_tx, root, cache, pending_maintenance_work).await
}

pub(super) async fn send_cache_root_entry(
    bucket_result_tx: &mpsc::Sender<DataUsageEntryInfo>,
    root: DataUsageEntryInfo,
    cache: &DataUsageCache,
    pending_maintenance_work: &AtomicBool,
) -> std::result::Result<(), ScannerError> {
    record_bucket_pending_maintenance_work(cache, pending_maintenance_work);
    bucket_result_tx
        .send(root)
        .await
        .map_err(|err| ScannerError::Other(format!("scanner cache root channel closed: {err}")))
}

fn log_missing_set_snapshot_metadata(store: &SetDisks, info: &DataUsageCacheInfo, reason: &'static str) {
    warn!(
        target: "rustfs::scanner::io",
        event = EVENT_SCANNER_CACHE_PERSIST_STATE,
        component = LOG_COMPONENT_SCANNER,
        subsystem = LOG_SUBSYSTEM_IO,
        state = "snapshot_metadata_missing",
        reason,
        store_pool = store.pool_index,
        store_set = store.set_index,
        snapshot_source_pool = info.source.map(|source| source.pool_index),
        snapshot_source_set = info.source.map(|source| source.set_index),
        snapshot_cycle = info.next_cycle,
        snapshot_leader_epoch = info.leader_epoch,
        "Scanner set snapshot is missing required metadata"
    );
}

/// Saves a set's service order over its unchanged cache, which an incomplete
/// cycle otherwise never writes. Under the set cache lock and its revisions the
/// save cannot replace newer coverage; a failed save costs fairness only.
pub(super) async fn persist_scanner_service_ledger(
    store: Arc<SetDisks>,
    source: DataUsageCacheSource,
    mut ledger: DataUsageBucketServiceLedger,
    cycle: u64,
    leader_epoch: u64,
    expected_publication_epoch: u64,
) -> bool {
    let log_skipped = |state: &str, error: &dyn std::fmt::Display| {
        warn!(
            target: "rustfs::scanner::io",
            event = EVENT_SCANNER_CACHE_PERSIST_STATE,
            component = LOG_COMPONENT_SCANNER,
            subsystem = LOG_SUBSYSTEM_IO,
            state,
            pool = source.pool_index,
            set = source.set_index,
            cycle,
            leader_epoch,
            cache_name = DATA_USAGE_CACHE_NAME,
            error = %error,
            "Scanner kept the previous bucket service order"
        );
    };
    let guard = match acquire_scanner_cache_locks(store.as_ref(), DATA_USAGE_CACHE_NAME, source).await {
        Ok(guard) => guard,
        Err(error) => {
            log_skipped(error.state(), &error);
            return false;
        }
    };
    let mut persisted = DataUsageCache::default();
    let revisions = match persisted.load_with_revisions(store.clone(), DATA_USAGE_CACHE_NAME).await {
        Ok(revisions) => revisions,
        Err(error) => {
            log_skipped("service_order_load_failed", &error);
            return false;
        }
    };
    if persisted.info.next_cycle > cycle
        || persisted.info.leader_epoch > leader_epoch
        || persisted
            .info
            .scan_bucket_service
            .as_ref()
            .is_some_and(|saved| saved.leader_epoch > leader_epoch)
    {
        log_skipped("service_order_stale", &"a newer scanner owns the set cache");
        return false;
    }
    if guard.is_lock_lost() {
        log_skipped("service_order_lock_lost", &"set cache lock was lost");
        return false;
    }
    if persisted.info.name.is_empty() {
        // First incomplete cycle of a set: the order is its only content.
        persisted.info.name = DATA_USAGE_ROOT.to_string();
        persisted.info.source = Some(source);
        persisted.info.leader_epoch = leader_epoch;
        persisted.info.cache_key_format = DATA_USAGE_CACHE_KEY_FORMAT;
    }
    ledger.leader_epoch = leader_epoch;
    persisted.info.scan_bucket_service = Some(ledger);
    match Arc::new(persisted)
        .save_checkpoint_for_epoch(
            store,
            DATA_USAGE_CACHE_NAME,
            &revisions,
            expected_publication_epoch,
            CancellationToken::new(),
        )
        .await
    {
        Ok(_) => true,
        Err(error) => {
            log_skipped("service_order_save_failed", &error);
            false
        }
    }
}

pub(super) async fn persist_and_publish_cache_snapshot(
    store: Arc<SetDisks>,
    updates: &mpsc::Sender<DataUsageCache>,
    mut cache_snapshot: DataUsageCache,
    initial_revisions: Option<&DataUsageCacheBaselineRevisions>,
    cache_cycle_floor: &AtomicU64,
    expected_publication_epoch: u64,
) -> Option<SystemTime> {
    let snapshot_cycle = cache_snapshot.info.next_cycle;
    let snapshot_leader_epoch = cache_snapshot.info.leader_epoch;
    let Some(source) = cache_snapshot.info.source else {
        log_missing_set_snapshot_metadata(&store, &cache_snapshot.info, "source");
        return None;
    };
    let Some(coverage_digest) = cache_snapshot.info.scan_coverage_digest else {
        log_missing_set_snapshot_metadata(&store, &cache_snapshot.info, "coverage_digest");
        return None;
    };
    let Some(execution_digest) = cache_snapshot.info.scan_execution_digest else {
        log_missing_set_snapshot_metadata(&store, &cache_snapshot.info, "execution_digest");
        return None;
    };
    let guard = match acquire_scanner_cache_locks(store.as_ref(), DATA_USAGE_CACHE_NAME, source).await {
        Ok(guard) => guard,
        Err(err) => {
            error!(
                target: "rustfs::scanner::io",
                event = EVENT_SCANNER_CACHE_PERSIST_STATE,
                component = LOG_COMPONENT_SCANNER,
                subsystem = LOG_SUBSYSTEM_IO,
                state = err.state(),
                store_pool = store.pool_index,
                store_set = store.set_index,
                snapshot_source_pool = source.pool_index,
                snapshot_source_set = source.set_index,
                snapshot_cycle,
                snapshot_leader_epoch,
                cache_name = DATA_USAGE_CACHE_NAME,
                error = %err,
                "Scanner cache snapshot lock acquisition failed"
            );
            return None;
        }
    };

    let mut persisted = DataUsageCache::default();
    let current_baseline = match persisted
        .load_with_baseline_revisions(store.clone(), DATA_USAGE_CACHE_NAME)
        .await
    {
        Ok(revisions) => revisions,
        Err(err) => {
            error!(
                target: "rustfs::scanner::io",
                event = EVENT_SCANNER_CACHE_PERSIST_STATE,
                component = LOG_COMPONENT_SCANNER,
                subsystem = LOG_SUBSYSTEM_IO,
                state = "load_or_revision_lookup_failed",
                store_pool = store.pool_index,
                store_set = store.set_index,
                snapshot_source_pool = source.pool_index,
                snapshot_source_set = source.set_index,
                snapshot_cycle,
                snapshot_leader_epoch,
                cache_name = DATA_USAGE_CACHE_NAME,
                error = %err,
                "Scanner cache snapshot load or revision lookup failed"
            );
            return None;
        }
    };
    let revisions = current_baseline.revisions();
    let Some(scan_plan_digest) = cache_snapshot.info.scan_plan_digest else {
        log_missing_set_snapshot_metadata(&store, &cache_snapshot.info, "plan_digest");
        return None;
    };
    if persisted.info.next_cycle > cache_snapshot.info.next_cycle {
        cache_cycle_floor.fetch_max(persisted.info.next_cycle, Ordering::AcqRel);
        warn!(
            target: "rustfs::scanner::io",
            event = EVENT_SCANNER_CACHE_PERSIST_STATE,
            component = LOG_COMPONENT_SCANNER,
            subsystem = LOG_SUBSYSTEM_IO,
            state = "stale_cycle_rejected",
            store_pool = store.pool_index,
            store_set = store.set_index,
            snapshot_source_pool = source.pool_index,
            snapshot_source_set = source.set_index,
            snapshot_cycle,
            snapshot_leader_epoch,
            cache_name = DATA_USAGE_CACHE_NAME,
            requested_cycle = cache_snapshot.info.next_cycle,
            persisted_cycle = persisted.info.next_cycle,
            "Scanner rejected a set cache cycle regression"
        );
        return None;
    }
    if persisted.info.leader_epoch > cache_snapshot.info.leader_epoch {
        error!(
            target: "rustfs::scanner::io",
            event = EVENT_SCANNER_CACHE_PERSIST_STATE,
            component = LOG_COMPONENT_SCANNER,
            subsystem = LOG_SUBSYSTEM_IO,
            state = "stale_leader_rejected",
            store_pool = store.pool_index,
            store_set = store.set_index,
            snapshot_source_pool = source.pool_index,
            snapshot_source_set = source.set_index,
            snapshot_cycle,
            snapshot_leader_epoch,
            cache_name = DATA_USAGE_CACHE_NAME,
            requested_epoch = cache_snapshot.info.leader_epoch,
            persisted_epoch = persisted.info.leader_epoch,
            "Scanner rejected a set cache snapshot from an older leader epoch"
        );
        return None;
    }
    if persisted.info.scan_coverage_digest == Some(coverage_digest)
        && persisted.info.scan_execution_digest == Some(execution_digest)
        && persisted.info.scan_bucket_incarnations == cache_snapshot.info.scan_bucket_incarnations
        && matches!(
            current_cache_root_entry_with_generation(
                &persisted,
                DATA_USAGE_ROOT,
                source,
                cache_snapshot.info.next_cycle,
                cache_snapshot.info.leader_epoch,
                scan_plan_digest,
                cache_snapshot.info.tier_registry_generation,
            ),
            Ok(Some(_))
        )
    {
        cache_snapshot = persisted;
    } else {
        // Another execution must not advance the baseline. A backup catching
        // up to the same decoded primary changes no baseline content.
        if !initial_revisions.is_some_and(|initial| current_baseline.permits_unchanged_baseline_since(initial)) {
            warn!(
                target: "rustfs::scanner::io",
                event = EVENT_SCANNER_CACHE_PERSIST_STATE,
                component = LOG_COMPONENT_SCANNER,
                subsystem = LOG_SUBSYSTEM_IO,
                state = "scan_baseline_revision_changed",
                store_pool = store.pool_index,
                store_set = store.set_index,
                snapshot_source_pool = source.pool_index,
                snapshot_source_set = source.set_index,
                snapshot_cycle,
                snapshot_leader_epoch,
                cache_name = DATA_USAGE_CACHE_NAME,
                "Scanner skipped set snapshot without an unchanged baseline revision"
            );
            return None;
        }
        if guard.is_lock_lost() {
            error!(
                target: "rustfs::scanner::io",
                event = EVENT_SCANNER_CACHE_PERSIST_STATE,
                component = LOG_COMPONENT_SCANNER,
                subsystem = LOG_SUBSYSTEM_IO,
                state = "lock_lost",
                store_pool = store.pool_index,
                store_set = store.set_index,
                snapshot_source_pool = source.pool_index,
                snapshot_source_set = source.set_index,
                snapshot_cycle,
                snapshot_leader_epoch,
                cache_name = DATA_USAGE_CACHE_NAME,
                "Scanner cache snapshot save skipped after lock loss"
            );
            return None;
        }

        let done_save = Metrics::time(Metric::SaveUsage);
        let snapshot = Arc::new(cache_snapshot);
        if let Err(e) = snapshot
            .save_checkpoint_for_epoch(
                store.clone(),
                DATA_USAGE_CACHE_NAME,
                revisions,
                expected_publication_epoch,
                CancellationToken::new(),
            )
            .await
        {
            error!(
                target: "rustfs::scanner::io",
                event = EVENT_SCANNER_CACHE_PERSIST_STATE,
                component = LOG_COMPONENT_SCANNER,
                subsystem = LOG_SUBSYSTEM_IO,
                state = "save_failed",
                store_pool = store.pool_index,
                store_set = store.set_index,
                snapshot_source_pool = source.pool_index,
                snapshot_source_set = source.set_index,
                snapshot_cycle,
                snapshot_leader_epoch,
                cache_name = DATA_USAGE_CACHE_NAME,
                error = %e,
                "Scanner cache snapshot persistence failed"
            );
            done_save();
            return None;
        }
        done_save();
        cache_snapshot = Arc::unwrap_or_clone(snapshot);
    }
    if guard.is_lock_lost() {
        error!(
            target: "rustfs::scanner::io",
            event = EVENT_SCANNER_CACHE_PERSIST_STATE,
            component = LOG_COMPONENT_SCANNER,
            subsystem = LOG_SUBSYSTEM_IO,
            state = "lock_lost_after_save",
            store_pool = store.pool_index,
            store_set = store.set_index,
            snapshot_source_pool = source.pool_index,
            snapshot_source_set = source.set_index,
            snapshot_cycle,
            snapshot_leader_epoch,
            cache_name = DATA_USAGE_CACHE_NAME,
            "Scanner cache snapshot publish skipped after lock loss"
        );
        return None;
    }
    // The persisted-root fast path performs no PUT, so it also needs the
    // cycle token re-admission before forwarding the root to the aggregate.
    // This final check covers both the fast path and a successful save.
    if scanner_publication_admission_for_epoch(store.clone(), expected_publication_epoch)
        .await
        .is_none()
    {
        error!(
            target: "rustfs::scanner::io",
            event = EVENT_SCANNER_CACHE_PERSIST_STATE,
            component = LOG_COMPONENT_SCANNER,
            subsystem = LOG_SUBSYSTEM_IO,
            state = "publication_epoch_changed_before_publish",
            store_pool = store.pool_index,
            store_set = store.set_index,
            snapshot_source_pool = source.pool_index,
            snapshot_source_set = source.set_index,
            snapshot_cycle,
            snapshot_leader_epoch,
            cache_name = DATA_USAGE_CACHE_NAME,
            "Scanner cache root publish skipped after movement epoch change"
        );
        return None;
    }
    drop(guard);
    let last_update = cache_snapshot.info.last_update;

    if let Err(e) = updates.send(cache_snapshot).await {
        error!(
            target: "rustfs::scanner::io",
            event = EVENT_SCANNER_CACHE_PERSIST_STATE,
            component = LOG_COMPONENT_SCANNER,
            subsystem = LOG_SUBSYSTEM_IO,
            state = "publish_failed",
            store_pool = store.pool_index,
            store_set = store.set_index,
            snapshot_source_pool = source.pool_index,
            snapshot_source_set = source.set_index,
            snapshot_cycle,
            snapshot_leader_epoch,
            cache_name = DATA_USAGE_CACHE_NAME,
            error = %e,
            "Scanner cache snapshot publish failed"
        );
    }

    last_update
}

pub(super) async fn send_data_usage_update(updates: &mpsc::Sender<DataUsageInfo>, data_usage_info: DataUsageInfo) -> Result<()> {
    match updates.try_send(data_usage_info) {
        Ok(()) => Ok(()),
        Err(mpsc::error::TrySendError::Closed(_)) => {
            error!(
                target: "rustfs::scanner::io",
                event = EVENT_SCANNER_DATA_USAGE_STREAM,
                component = LOG_COMPONENT_SCANNER,
                subsystem = LOG_SUBSYSTEM_IO,
                state = "send_failed",
                "Scanner data usage publish failed because the receiver is closed"
            );
            Err(StorageError::other("scanner data usage receiver closed before update delivery"))
        }
        Err(mpsc::error::TrySendError::Full(_)) => {
            error!(
                target: "rustfs::scanner::io",
                event = EVENT_SCANNER_DATA_USAGE_STREAM,
                component = LOG_COMPONENT_SCANNER,
                subsystem = LOG_SUBSYSTEM_IO,
                state = "send_would_block",
                "Scanner data usage publish rejected because an update is already queued"
            );
            Err(StorageError::other("scanner data usage update already queued"))
        }
    }
}

#[cfg(test)]
mod certification_history_tests {
    use super::*;

    #[test]
    fn completed_snapshot_pending_bucket_keeps_old_counters_and_certificate_before_sealing() {
        let id = uuid::Uuid::from_u128(1).to_string();
        let old_time = SystemTime::UNIX_EPOCH + Duration::from_secs(10);
        let mut old = BucketUsageInfo {
            objects_count: 10,
            size: 100,
            bucket_incarnation: Some(id.clone()),
            ..Default::default()
        };
        old.certify(rustfs_data_usage::BucketUsageCertification {
            epoch: 1,
            cycle: 1,
            certified_at: old_time,
        });
        let baseline = DataUsageInfo {
            buckets_usage: HashMap::from([("bucket".into(), old.clone())]),
            usage_snapshot_noninitial_buckets: HashMap::from([("bucket".into(), id.clone())]),
            ..Default::default()
        };
        let mut current = BucketUsageInfo {
            objects_count: 20,
            size: 200,
            bucket_incarnation: Some(id),
            ..Default::default()
        };
        current.usage_value_state = Some(rustfs_data_usage::BucketUsageValueState::Certified);
        let mut candidate = ValidatedUsageCandidate {
            data: DataUsageInfo {
                last_update: Some(old_time + Duration::from_secs(10)),
                scanner_epoch: Some(1),
                scanner_cycle: Some(2),
                buckets_usage: HashMap::from([("bucket".into(), current)]),
                ..Default::default()
            },
            last_update: old_time,
            coverage_digest: DataUsageScanPlanDigest([1; 32]),
        };
        let pending = ScannerCyclePendingBuckets::from(["bucket".into()]);
        assert!(candidate.retain_completed_certifications(&baseline, &pending));
        let (data, expectation) = candidate.prepare(ScannerCycleStatus::Complete, &pending);
        assert_eq!((data.objects_total_count, data.objects_total_size), (10, 100));
        assert_eq!(data.buckets_usage["bucket"].usage_certification, old.usage_certification);
        assert_eq!(data.usage_snapshot_noninitial_buckets, baseline.usage_snapshot_noninitial_buckets);
        let digest: [u8; 32] = Sha256::digest(serde_json::to_vec(&data).expect("sealed candidate encoding")).into();
        assert!(
            expectation
                .expect("complete candidate expectation")
                .matches_encoded_candidate(&digest)
        );
    }

    #[test]
    fn completed_snapshot_pending_new_bucket_without_history_stays_unmeasured() {
        let time = SystemTime::UNIX_EPOCH;
        let mut candidate = ValidatedUsageCandidate {
            data: DataUsageInfo {
                last_update: Some(time),
                scanner_epoch: Some(1),
                scanner_cycle: Some(2),
                buckets_usage: HashMap::from([(
                    "new".into(),
                    BucketUsageInfo {
                        objects_count: 20,
                        bucket_incarnation: Some(uuid::Uuid::from_u128(1).to_string()),
                        ..Default::default()
                    },
                )]),
                ..Default::default()
            },
            last_update: time,
            coverage_digest: DataUsageScanPlanDigest([1; 32]),
        };
        let pending = ScannerCyclePendingBuckets::from(["new".into()]);
        assert!(candidate.retain_completed_certifications(&DataUsageInfo::default(), &pending));
        let (data, _) = candidate.prepare(ScannerCycleStatus::Complete, &pending);
        assert!(data.buckets_usage.is_empty());
        assert_eq!(data.usage_snapshot_pending_buckets, ["new"]);
    }

    #[test]
    fn completed_snapshot_promotes_the_latest_complete_history_for_nonpending_carried_rows() {
        let time = SystemTime::UNIX_EPOCH + Duration::from_secs(10);
        let id = uuid::Uuid::from_u128(1).to_string();
        let mut prior = BucketUsageInfo {
            objects_count: 15,
            size: 150,
            bucket_incarnation: Some(id.clone()),
            ..Default::default()
        };
        prior.certify(rustfs_data_usage::BucketUsageCertification {
            epoch: 1,
            cycle: 2,
            certified_at: time,
        });
        let baseline = DataUsageInfo {
            buckets_usage: HashMap::from([("carried".into(), prior.clone())]),
            ..Default::default()
        };
        let mut carried = BucketUsageInfo {
            objects_count: 10,
            size: 100,
            bucket_incarnation: Some(id),
            ..Default::default()
        };
        carried.mark_carried();
        let mut fresh = BucketUsageInfo {
            objects_count: 3,
            size: 30,
            bucket_incarnation: Some(uuid::Uuid::from_u128(2).to_string()),
            ..Default::default()
        };
        fresh.usage_value_state = Some(rustfs_data_usage::BucketUsageValueState::Certified);
        let mut candidate = ValidatedUsageCandidate {
            data: DataUsageInfo {
                last_update: Some(time),
                scanner_epoch: Some(1),
                scanner_cycle: Some(3),
                buckets_usage: HashMap::from([("carried".into(), carried), ("fresh".into(), fresh)]),
                ..Default::default()
            },
            last_update: time,
            coverage_digest: DataUsageScanPlanDigest([1; 32]),
        };
        let pending = ScannerCyclePendingBuckets::new();
        assert!(candidate.needs_completed_history(&pending));
        assert!(candidate.retain_completed_certifications(&baseline, &pending));
        let (data, _) = candidate.prepare(ScannerCycleStatus::Complete, &pending);
        assert_eq!(data.objects_total_count, 18);
        assert_eq!(data.buckets_usage["carried"].usage_certification, prior.usage_certification);
        assert_eq!(data.buckets_usage["carried"].objects_count, 15);
        assert_eq!(
            data.buckets_usage["fresh"]
                .usage_certification
                .expect("fresh certificate")
                .cycle,
            3
        );
    }
}
