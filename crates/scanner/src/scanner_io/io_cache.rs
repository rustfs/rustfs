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
/// ScannerIOCache implementation for SetDisks: bucket ordering, worker fan-out, merge, and publish.
use crate::data_usage_define::clone_cache_value;
use rustfs_scanner_metrics::scan_observation::{ScannerBucketReuseKind, ScannerScanObservation};

mod walker_slots;
use walker_slots::AvailableWalkers;

/// Bound the bucket reloads caused by a periodic checkpoint CAS conflict or an
/// unconfirmed revision so a persistent conflict cannot spin on one bucket.
pub(super) const MAX_CHECKPOINT_RELOAD_ATTEMPTS: u32 = 3;

pub(super) use crate::workload_admission::pace_scanner_cache_save_for_foreground;

/// Returns `true` when `observation` was produced by THIS turn's complete EOF walk
/// in the current `(leader_epoch, want_cycle)` and downgraded only due to live
/// concurrent mutations. Requiring `recorded_this_turn` ensures a same-cycle Turn-2
/// failure cannot be excused by a stale Turn-1 observation (`rustfs/rustfs#10641`).
pub(super) fn current_cycle_observation_excuses_failure_debt(
    observation: Option<&crate::data_usage_define::DataUsageBucketObservation>,
    recorded_this_turn: bool,
    leader_epoch: u64,
    want_cycle: u64,
) -> bool {
    recorded_this_turn && observation.is_some_and(|obs| obs.completed_epoch == leader_epoch && obs.completed_cycle == want_cycle)
}

pub(super) async fn collect_completed_bucket_results(
    ctx: CancellationToken,
    mut cache: DataUsageCache,
    mut results: mpsc::Receiver<DataUsageEntryInfo>,
) -> (DataUsageCache, HashSet<String>) {
    let mut cancelled = false;
    let mut completed = HashSet::new();
    let mut received_roots = 0usize;
    let mut duplicate_applied_roots = 0usize;
    let mut rejected_roots = 0usize;
    loop {
        tokio::select! {
            _ = ctx.cancelled(), if !cancelled => cancelled = true,
            result = results.recv() => {
                let Some(result) = result else {
                    debug!(
                        target: "rustfs::scanner::io",
                        event = EVENT_SCANNER_SET_STATE,
                        component = LOG_COMPONENT_SCANNER,
                        subsystem = LOG_SUBSYSTEM_IO,
                        state = "bucket_root_collector_drained",
                        collector_cache_pool = cache.info.source.map(|source| source.pool_index),
                        collector_cache_set = cache.info.source.map(|source| source.set_index),
                        collector_cache_cycle = cache.info.next_cycle,
                        collector_cache_leader_epoch = cache.info.leader_epoch,
                        received_roots,
                        distinct_applied_roots = completed.len(),
                        duplicate_applied_roots,
                        rejected_roots,
                        cancellation_observed = cancelled,
                        cancelled_at_drain = ctx.is_cancelled(),
                        "Scanner bucket root collector drained"
                    );
                    return (cache, completed);
                };
                received_roots = received_roots.saturating_add(1);
                if let Some(bucket) = apply_bucket_result_to_cache(&mut cache, result, SystemTime::now()) {
                    if !completed.insert(bucket) {
                        duplicate_applied_roots = duplicate_applied_roots.saturating_add(1);
                    }
                } else {
                    rejected_roots = rejected_roots.saturating_add(1);
                }
            }
        }
    }
}

/// Stand in for every bucket of this set whose walk stopped early with the
/// bucket's last certified value from the previous complete set cache.
///
/// Usage is a sum: a certified bucket's value plus an uncertified bucket's
/// last certified value is a valid snapshot (see
/// `docs/architecture/scanner-per-bucket-convergence.md`), so a walk that
/// stops early no longer makes the whole set, and with it the whole cycle,
/// incomplete. The cycle reports the bucket pending and walks it again. A
/// bucket that never certified on this set, failed, was not found, or
/// changed incarnation is not covered and keeps the set incomplete. The
/// stand-in is the previous certified value, never this walk's running
/// total.
async fn carry_partial_bucket_values(
    cache: &mut DataUsageCache,
    old_cache: &DataUsageCache,
    old_cache_certified: bool,
    buckets: &[BucketInfo],
    completed_buckets: &HashSet<String>,
    bucket_failures: &ScannerBucketFailureState,
    current_bucket_incarnations: Option<&HashMap<String, uuid::Uuid>>,
) -> Vec<String> {
    if !old_cache_certified {
        return Vec::new();
    }
    let Some(current_bucket_incarnations) = current_bucket_incarnations else {
        return Vec::new();
    };
    // Snapshot each set in turn; the workers of other sets take these locks
    // one at a time and must never wait behind a finalising set.
    let partial = bucket_failures.partial.lock().await.clone();
    let failed = bucket_failures.hard.lock().await.clone();
    let namespace_not_found = bucket_failures.namespace_not_found.lock().await.clone();
    let mut carried = Vec::new();
    for bucket in buckets {
        let name = bucket.name.as_str();
        if completed_buckets.contains(name)
            || !partial.contains(name)
            || failed.contains(name)
            || namespace_not_found.contains(name)
        {
            continue;
        }
        let current_incarnation = current_bucket_incarnations
            .get(name)
            .filter(|incarnation| !incarnation.is_nil());
        let certified_incarnation = old_cache
            .info
            .scan_bucket_incarnations
            .get(name)
            .filter(|incarnation| !incarnation.is_nil());
        if current_incarnation.is_none() || certified_incarnation != current_incarnation {
            continue;
        }
        let Some(certified) = old_cache.checked_flatten(name) else {
            continue;
        };
        cache.replace(name, DATA_USAGE_ROOT, certified);
        if let Some(mut origin) = old_cache.info.scan_bucket_value_origins.get(name).cloned() {
            origin.carried = true;
            cache.info.scan_bucket_value_origins.insert(name.to_owned(), origin);
        }
        carried.push(bucket.name.clone());
    }
    carried
}

#[derive(Clone, Copy)]
pub(super) struct ScannerSetCacheGeneration {
    pub(super) want_cycle: u64,
    pub(super) leader_epoch: u64,
    pub(super) tier_registry_generation: u64,
    pub(super) source: DataUsageCacheSource,
    pub(super) scan_plan_digest: DataUsageScanPlanDigest,
}

pub(super) struct PreparedScopedSetScan {
    pub(super) buckets: Vec<BucketInfo>,
    pub(super) cache: DataUsageCache,
    pub(super) cold_bucket_reuse_proof: Option<ScopedColdBucketReuseProof>,
    cold_bucket_reuse_count: u64,
    cold_bucket_reuse_elapsed: Duration,
}

impl PreparedScopedSetScan {
    pub(super) fn record_cold_bucket_reuse(&self, observation: &ScannerScanObservation) {
        observation.record_bucket_reuse(
            ScannerBucketReuseKind::ScopedColdBucket,
            self.cold_bucket_reuse_count,
            self.cold_bucket_reuse_elapsed,
        );
    }
}

/// Counts only roots delivered to the collector; cancellation or channel failure is not reuse.
pub(super) async fn send_current_cache_root_entry(
    bucket_result_tx: &mpsc::Sender<DataUsageEntryInfo>,
    root: DataUsageEntryInfo,
    cache: &DataUsageCache,
    pending_maintenance_work: &AtomicBool,
    observation: &ScannerScanObservation,
) -> std::result::Result<(), ScannerError> {
    let started = Instant::now();
    send_cache_root_entry(bucket_result_tx, root, cache, pending_maintenance_work).await?;
    observation.record_bucket_reuse(ScannerBucketReuseKind::CurrentRoot, 1, started.elapsed());
    Ok(())
}

pub(super) struct ScopedColdBucketReuseProof {
    pub(super) baseline_scan_plan_digest: DataUsageScanPlanDigest,
    pub(super) source: DataUsageCacheSource,
    pub(super) bucket_incarnations: HashMap<String, uuid::Uuid>,
}

impl ScopedColdBucketReuseProof {
    fn authorizes(&self, source: DataUsageCacheSource, baseline_scan_plan_digest: DataUsageScanPlanDigest) -> bool {
        self.source == source
            && self.baseline_scan_plan_digest == baseline_scan_plan_digest
            && !self.bucket_incarnations.is_empty()
    }
}

pub(super) fn prepare_scoped_set_scan(
    old_cache: &DataUsageCache,
    set_buckets: &[BucketInfo],
    all_buckets: &[BucketInfo],
    scope: &ScannerBucketScanScope,
    generation: ScannerSetCacheGeneration,
    current_bucket_incarnations: Option<&HashMap<String, uuid::Uuid>>,
) -> Option<PreparedScopedSetScan> {
    let (Some(selected_buckets), Some(baseline_scan_plan_digest)) = (&scope.selected_buckets, scope.baseline_scan_plan_digest)
    else {
        return None;
    };
    if selected_buckets.is_empty()
        || !old_cache.info.snapshot_complete
        || old_cache.info.last_update.is_none()
        || old_cache.info.name != DATA_USAGE_ROOT
        || old_cache.info.next_cycle > generation.want_cycle
        || old_cache.info.leader_epoch != generation.leader_epoch
        || old_cache.info.tier_registry_generation != Some(generation.tier_registry_generation)
        || old_cache.info.source != Some(generation.source)
        || old_cache.info.scan_plan_digest != Some(baseline_scan_plan_digest)
        || old_cache.info.cache_key_format != DATA_USAGE_CACHE_KEY_FORMAT
        || !old_cache.has_complete_root_inventory(&old_cache.find(DATA_USAGE_ROOT)?.children)
    {
        return None;
    }
    let unselected_bucket_incarnations =
        unselected_bucket_incarnation_bindings(old_cache, all_buckets, selected_buckets, current_bucket_incarnations)?;
    let cold_bucket_reuse_proof = (!unselected_bucket_incarnations.is_empty()).then_some(ScopedColdBucketReuseProof {
        baseline_scan_plan_digest,
        source: generation.source,
        bucket_incarnations: unselected_bucket_incarnations,
    });

    let mut cache = DataUsageCache {
        info: DataUsageCacheInfo {
            name: DATA_USAGE_ROOT.to_string(),
            next_cycle: generation.want_cycle,
            leader_epoch: generation.leader_epoch,
            tier_registry_generation: Some(generation.tier_registry_generation),
            source: Some(generation.source),
            snapshot_complete: false,
            scan_plan_digest: Some(generation.scan_plan_digest),
            cache_key_format: DATA_USAGE_CACHE_KEY_FORMAT,
            lkg_snapshot_complete: true,
            lkg_next_cycle: Some(old_cache.info.next_cycle),
            lkg_last_update: old_cache.info.last_update,
            lkg_leader_epoch: Some(old_cache.info.leader_epoch),
            lkg_scan_plan_digest: old_cache.info.scan_plan_digest,
            scan_bucket_incarnations: clone_cache_value(&old_cache.info.scan_bucket_incarnations),
            scan_bucket_observations: clone_cache_value(&old_cache.info.scan_bucket_observations),
            scan_bucket_value_origins: old_cache
                .info
                .scan_bucket_value_origins
                .iter()
                .map(|(bucket, origin)| {
                    let mut origin = origin.clone();
                    origin.carried = true;
                    (bucket.clone(), origin)
                })
                .collect(),
            ..Default::default()
        },
        cache: HashMap::new(),
    };
    cache.replace(DATA_USAGE_ROOT, "", DataUsageEntry::default());
    let mut current_bucket_names = HashSet::with_capacity(all_buckets.len());
    let mut cold_bucket_reuse_count = 0u64;
    let mut cold_bucket_reuse_elapsed = Duration::ZERO;
    for bucket in all_buckets {
        if !current_bucket_names.insert(bucket.name.as_str()) {
            return None;
        }
        if selected_buckets.contains(&bucket.name) {
            cache.info.scan_bucket_value_origins.remove(&bucket.name);
            cache.replace(&bucket.name, DATA_USAGE_ROOT, DataUsageEntry::default());
        } else {
            let started = Instant::now();
            cache.copy_with_children(
                old_cache,
                &rustfs_data_usage::hash_path(&bucket.name),
                &Some(rustfs_data_usage::hash_path(DATA_USAGE_ROOT)),
            );
            cold_bucket_reuse_count = cold_bucket_reuse_count.saturating_add(1);
            cold_bucket_reuse_elapsed = cold_bucket_reuse_elapsed.saturating_add(started.elapsed());
        }
    }

    Some(PreparedScopedSetScan {
        buckets: set_buckets
            .iter()
            .filter(|bucket| selected_buckets.contains(&bucket.name))
            .cloned()
            .collect(),
        cache,
        cold_bucket_reuse_proof,
        cold_bucket_reuse_count,
        cold_bucket_reuse_elapsed,
    })
}

fn unselected_bucket_incarnation_bindings(
    old_cache: &DataUsageCache,
    all_buckets: &[BucketInfo],
    selected_buckets: &HashSet<String>,
    current_bucket_incarnations: Option<&HashMap<String, uuid::Uuid>>,
) -> Option<HashMap<String, uuid::Uuid>> {
    let mut unselected_buckets = all_buckets
        .iter()
        .filter(|bucket| !selected_buckets.contains(&bucket.name))
        .peekable();
    let Some(current_bucket_incarnations) = current_bucket_incarnations else {
        return unselected_buckets.peek().is_none().then(HashMap::new);
    };
    let mut bound_incarnations = HashMap::new();
    for bucket in unselected_buckets {
        let current = current_bucket_incarnations
            .get(&bucket.name)
            .filter(|incarnation| !incarnation.is_nil())?;
        if old_cache.find(&bucket.name).is_none()
            || old_cache
                .info
                .scan_bucket_incarnations
                .get(&bucket.name)
                .filter(|cached| !cached.is_nil())
                != Some(current)
        {
            return None;
        }
        bound_incarnations.insert(bucket.name.clone(), *current);
    }
    Some(bound_incarnations)
}

struct ScannerBucketIncarnationSnapshot {
    current: Option<HashMap<String, uuid::Uuid>>,
    retired: HashSet<String>,
}

async fn scanner_current_bucket_incarnations(
    set: &SetDisks,
    all_buckets: &[BucketInfo],
    expected: &HashMap<String, uuid::Uuid>,
) -> ScannerBucketIncarnationSnapshot {
    let mut incarnations = HashMap::with_capacity(all_buckets.len());
    let mut retired = HashSet::new();
    let mut seen = HashSet::with_capacity(all_buckets.len());
    for bucket in all_buckets {
        if !seen.insert(bucket.name.as_str()) {
            return ScannerBucketIncarnationSnapshot { current: None, retired };
        }
        let incarnation = match set.bucket_incarnation_id_from_disk(&bucket.name).await {
            Ok(incarnation) => incarnation,
            Err(_) => {
                if scanner_bucket_generation_is_retired(set, &bucket.name, expected.get(&bucket.name).copied()).await {
                    retired.insert(bucket.name.clone());
                    continue;
                }
                return ScannerBucketIncarnationSnapshot { current: None, retired };
            }
        };
        if incarnation.is_nil() {
            return ScannerBucketIncarnationSnapshot { current: None, retired };
        }
        incarnations.insert(bucket.name.clone(), incarnation);
    }
    ScannerBucketIncarnationSnapshot {
        current: Some(incarnations),
        retired,
    }
}

fn discard_source_turn_bucket_value(previous: &mut ScannerSourceTurnContinuation, bucket: &str) {
    let hash = rustfs_data_usage::hash_path(bucket);
    previous.cache.delete_recursive(&hash);
    if let Some(root) = previous.cache.cache.get_mut(DATA_USAGE_ROOT) {
        root.children.remove(&hash.0);
    }
    previous.cache.info.scan_bucket_incarnations.remove(bucket);
    previous.cache.info.scan_bucket_value_origins.remove(bucket);
    previous.cache.info.scan_bucket_observations.remove(bucket);
    previous.cache.info.snapshot_complete = false;
    previous.completed_buckets.remove(bucket);
}

pub(super) fn source_turn_bucket_observations(
    old_cache: &DataUsageCache,
    continuation: Option<&ScannerSourceTurnContinuation>,
    source: DataUsageCacheSource,
    publication_epoch: u64,
    tier_generation: u64,
    incarnations: Option<&HashMap<String, uuid::Uuid>>,
) -> HashMap<String, crate::DataUsageBucketObservation> {
    // A later turn can stop before visiting an earlier completed mixed sweep.
    // Its same-cycle continuation, including removals, supersedes the cache
    // loaded before that source's first turn.
    continuation
        .map(|previous| &previous.cache)
        .unwrap_or(old_cache)
        .info
        .scan_bucket_observations
        .iter()
        .filter(|(bucket, observation)| {
            observation.source == source
                && observation.identity.is_valid()
                && observation.identity.publication_epoch == publication_epoch
                && observation.identity.tier_registry_generation == tier_generation
                && incarnations.and_then(|ids| ids.get(*bucket)) == Some(&observation.identity.bucket_incarnation)
        })
        .map(|(bucket, observation)| (bucket.clone(), observation.clone()))
        .collect()
}

#[async_trait::async_trait]
impl ScannerIOCache for SetDisks {
    #[tracing::instrument(level = "trace", skip(self, budget, request, updates))]
    async fn nsscanner_cache_turn(
        self: Arc<Self>,
        ctx: CancellationToken,
        budget: Arc<ScannerCycleBudget>,
        request: ScannerSourceTurnRequest,
        updates: mpsc::Sender<DataUsageCache>,
        want_cycle: u64,
        scan_mode: HealScanMode,
    ) -> Result<ScannerSourceTurnReceipt> {
        let ScannerSourceTurnRequest {
            scan_plan,
            mut continuation,
        } = request;
        let ScannerBucketScanPlan {
            owner_ctx,
            usage_watch_store,
            mut buckets,
            all_buckets,
            scope,
            digest: scan_plan_digest,
            bucket_coverage_digest,
            checkpoint_coverage_digest,
            checkpoint_maintenance_coverage_digest,
            checkpoint_coverage_tracks_all_producers,
            local_activity_dirty_usage_generation,
            completed_checkpoint_cycle_floor,
            requires_full_scan,
            service_cohort,
            execution_digest,
            leader_epoch,
            tier_registry_generation,
            publication_epoch,
            dirty_usage_buckets,
            bucket_failures,
            bucket_completions,
            pending_maintenance_work,
            cache_cycle_floor,
            cold_zero_walk_reuse_observed,
            segment_invalidation_proof,
        } = scan_plan;
        // An earlier turn's receipt cannot explain a subsequent failure to save or report this set.
        bucket_failures.registry_replan.lock().await.gaps_accounted = false;
        let structural_scan_plan_digest = scan_plan_digest;
        let scan_plan_digest = scanner_bucket_work_digest(scan_plan_digest, scan_mode, requires_full_scan);
        let bucket_work_digest = scanner_bucket_work_digest(bucket_coverage_digest, scan_mode, requires_full_scan);
        let usage_watch_cohort = service_cohort.as_ref().map(|cohort| {
            cohort
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .usage_watches
                .clone()
        });
        let pool_label = self.pool_index.to_string();
        let set_label = self.set_index.to_string();

        let source = DataUsageCacheSource::new(self.pool_index, self.set_index);
        let expected_publication_epoch = match publication_epoch {
            Some(epoch) => epoch,
            None => scanner_publication_epoch(self.clone())
                .await
                .ok_or_else(|| StorageError::other("scanner cache publication is blocked by data movement"))?,
        };
        let mut old_cache = DataUsageCache::default();
        let initial_revisions = match old_cache
            .load_with_baseline_revisions(self.clone(), DATA_USAGE_CACHE_NAME)
            .await
        {
            Ok(revisions) => Some(revisions),
            Err(e) => {
                warn!(
                    target: "rustfs::scanner::io",
                    event = EVENT_SCANNER_CACHE_PERSIST_STATE,
                    component = LOG_COMPONENT_SCANNER,
                    subsystem = LOG_SUBSYSTEM_IO,
                    pool = self.pool_index,
                    set = self.set_index,
                    cache_name = DATA_USAGE_CACHE_NAME,
                    state = "old_cache_load_failed",
                    error = %e,
                    "Scanner old data usage cache load failed; rebuilding from bucket caches"
                );
                None
            }
        };
        // Captured before `prepare_for_scan` clears the mark: only a complete
        // snapshot may stand in for a bucket whose walk stops early.
        let old_cache_certified = old_cache.info.snapshot_complete && old_cache.info.last_update.is_some();
        // Snapshot each bucket's last completed cycle before `prepare_for_scan`
        // clears `scan_bucket_value_origins`. Mixing this completed-cycle salt
        // into walker selection rotates fresh full sweeps across disks while an
        // interrupted/checkpointed sweep keeps its prior completed cycle (and
        // stable disk endpoint) across turns and leader failovers.
        let bucket_rotation_cycles: Arc<HashMap<String, u64>> = Arc::new(
            old_cache
                .info
                .scan_bucket_value_origins
                .iter()
                .filter(|(_, origin)| origin.cycle > 0)
                .map(|(bucket, origin)| (bucket.clone(), origin.cycle))
                .collect(),
        );
        let expected_incarnations = continuation
            .as_ref()
            .map_or(&old_cache.info.scan_bucket_incarnations, |previous| {
                &previous.cache.info.scan_bucket_incarnations
            });
        let ScannerBucketIncarnationSnapshot {
            current: current_bucket_incarnations,
            retired: retired_buckets,
        } = scanner_current_bucket_incarnations(self.as_ref(), &all_buckets, expected_incarnations).await;
        if let Some(previous) = &mut continuation {
            let info = &previous.cache.info;
            let identities_match = info.source == Some(source)
                && info.next_cycle == want_cycle
                && info.leader_epoch == leader_epoch
                && info.scan_plan_digest == Some(scan_plan_digest)
                && info.tier_registry_generation == Some(tier_registry_generation);
            if !identities_match {
                return Err(StorageError::other("scanner source-turn continuation identity changed"));
            }
            let mut invalidated = Vec::new();
            for bucket in &previous.completed_buckets {
                let expected = info.scan_bucket_incarnations.get(bucket).copied();
                let current = current_bucket_incarnations
                    .as_ref()
                    .and_then(|values| values.get(bucket))
                    .copied();
                if current.is_some() && current == expected {
                    continue;
                }
                if scanner_bucket_generation_is_retired(self.as_ref(), bucket, expected).await {
                    invalidated.push(bucket.clone());
                } else {
                    return Err(StorageError::other(format!(
                        "scanner source-turn bucket identity unavailable or changed: {bucket}"
                    )));
                }
            }
            // Incomplete carried entries are not completion authority either.
            // Quarantine their old values before binding the new namespace view.
            for (bucket, expected) in &info.scan_bucket_incarnations {
                if !previous.completed_buckets.contains(bucket)
                    && current_bucket_incarnations.as_ref().and_then(|values| values.get(bucket)) != Some(expected)
                {
                    invalidated.push(bucket.clone());
                }
            }
            let invalidated_buckets = invalidated.len();
            for bucket in invalidated {
                discard_source_turn_bucket_value(previous, &bucket);
            }
            previous.cache.info.scan_bucket_incarnations = clone_cache_value(&current_bucket_incarnations).unwrap_or_default();
            if invalidated_buckets != 0 {
                debug!(
                    target: "rustfs::scanner::io",
                    event = EVENT_SCANNER_SET_STATE,
                    component = LOG_COMPONENT_SCANNER,
                    subsystem = LOG_SUBSYSTEM_IO,
                    state = "source_turn_bucket_values_invalidated",
                    pool = self.pool_index,
                    set = self.set_index,
                    cycle = want_cycle,
                    invalidated_buckets,
                    "Scanner source turn discarded obsolete bucket values without acknowledging pending work"
                );
            }
        }
        let persisted_bucket_service = continuation
            .as_ref()
            .and_then(|previous| previous.cache.info.scan_bucket_service.clone())
            .or_else(|| {
                old_cache
                    .info
                    .scan_bucket_service
                    .take()
                    .filter(|_| old_cache.info.source == Some(source))
            });
        let bucket_observations = Arc::new(Mutex::new(source_turn_bucket_observations(
            &old_cache,
            continuation.as_ref(),
            source,
            expected_publication_epoch,
            tier_registry_generation,
            current_bucket_incarnations.as_ref(),
        )));
        let service_round = Arc::new(ScannerBucketServiceRound::new(DataUsageBucketServiceLedger::restore(
            clone_cache_value(&persisted_bucket_service),
            expected_publication_epoch,
            all_buckets.iter().map(|bucket| bucket.name.as_str()),
            current_bucket_incarnations.as_ref(),
        )));
        let scoped_scan = prepare_scoped_set_scan(
            &old_cache,
            &buckets,
            &all_buckets,
            &scope,
            ScannerSetCacheGeneration {
                want_cycle,
                leader_epoch,
                tier_registry_generation,
                source,
                scan_plan_digest,
            },
            current_bucket_incarnations.as_ref(),
        );
        let cold_zero_walk_reuse_candidate = scoped_scan.as_ref().is_some_and(|prepared| {
            old_cache.info.next_cycle < want_cycle
                && scope.baseline_scan_plan_digest.is_some_and(|baseline_scan_plan_digest| {
                    prepared
                        .cold_bucket_reuse_proof
                        .as_ref()
                        .is_some_and(|proof| proof.authorizes(source, baseline_scan_plan_digest))
                })
        });
        let mut scoped_cache = scoped_scan.map(|mut prepared| {
            // The copies are completed work even if this turn later fails publication.
            prepared.record_cold_bucket_reuse(global_metrics().scan_observation());
            buckets = prepared.buckets;
            prepared.cache.info.scan_coverage_digest = Some(bucket_coverage_digest);
            prepared.cache
        });
        if buckets.is_empty() {
            let now = SystemTime::now();
            let completed_segment_invalidation_proof =
                scanner_completed_set_segment_invalidation_proof(&segment_invalidation_proof, cold_zero_walk_reuse_candidate);
            let mut cache = match scoped_cache.take() {
                Some(cache) => cache,
                None => {
                    let mut cache = DataUsageCache {
                        info: DataUsageCacheInfo {
                            name: DATA_USAGE_ROOT.to_string(),
                            next_cycle: want_cycle,
                            leader_epoch,
                            tier_registry_generation: Some(tier_registry_generation),
                            source: Some(source),
                            scan_plan_digest: Some(scan_plan_digest),
                            scan_coverage_digest: Some(bucket_coverage_digest),
                            cache_key_format: DATA_USAGE_CACHE_KEY_FORMAT,
                            segment_invalidation_proof: clone_cache_value(&completed_segment_invalidation_proof),
                            scan_bucket_incarnations: clone_cache_value(&current_bucket_incarnations).unwrap_or_default(),
                            ..Default::default()
                        },
                        cache: HashMap::new(),
                    };
                    cache.replace(DATA_USAGE_ROOT, "", DataUsageEntry::default());
                    for bucket in all_buckets.iter() {
                        cache.replace(&bucket.name, DATA_USAGE_ROOT, DataUsageEntry::default());
                    }
                    cache
                }
            };
            cache.info.last_update = Some(now);
            cache.info.snapshot_complete = true;
            cache.info.scan_bucket_service = persisted_bucket_service;
            let replication_execution = super::cache::scanner_replication_execution_digest(execution_digest, &cache);
            cache.info.scan_execution_digest = Some(replication_execution);
            cache.info.segment_invalidation_proof = completed_segment_invalidation_proof;
            cache.info.lkg_snapshot_complete = false;
            cache.info.lkg_next_cycle = None;
            cache.info.lkg_last_update = None;
            cache.info.lkg_leader_epoch = None;
            cache.info.lkg_scan_plan_digest = None;
            if cold_zero_walk_reuse_candidate {
                cold_zero_walk_reuse_observed.store(true, Ordering::Release);
            }
            if cache.find(DATA_USAGE_ROOT).is_none() {
                cache.replace(DATA_USAGE_ROOT, "", DataUsageEntry::default());
            }
            reset_disk_bucket_scan_gauges(&pool_label, &set_label);
            return pace_scanner_cache_save_for_foreground(
                &owner_ctx,
                persist_and_publish_cache_snapshot(
                    self,
                    &updates,
                    cache,
                    initial_revisions.as_ref(),
                    cache_cycle_floor.as_ref(),
                    expected_publication_epoch,
                ),
            )
            .await
            .map(|_| ScannerSourceTurnReceipt::default())
            .ok_or_else(|| StorageError::other("failed to persist empty scanner set scope"));
        }

        let single_drive = self.set_drive_count == 1;
        // A single-drive set has no alternate scan source. A heal marker
        // still disables scanner heals, but must not exclude its only usage walk.
        let (disks, infos, healing_count) = self.get_online_disks_with_healing_and_info(single_drive).await;
        let healing = healing_count != 0;
        // A verified blank replacement may already occupy its slot so the formatter can claim it.
        // Directory readability or the configured slot UUID does not make it a scan source.
        let disks: Vec<_> = disks
            .into_iter()
            .zip(infos)
            .filter_map(|(disk, info)| info.id.is_some_and(|id| !id.is_nil()).then_some(disk))
            .collect();
        #[cfg(test)]
        let disks = super::tests::usage_remote_drain::walker_disks(&self, &buckets, disks);
        if disks.is_empty() {
            debug!(
                target: "rustfs::scanner::io",
                event = EVENT_SCANNER_SET_STATE,
                component = LOG_COMPONENT_SCANNER,
                subsystem = LOG_SUBSYSTEM_IO,
                pool = self.pool_index,
                set = self.set_index,
                state = "no_online_disks",
                "Scanner set state found no online disks"
            );
            reset_disk_bucket_scan_gauges(&pool_label, &set_label);
            let lkg = old_cache.info.snapshot_complete.then(|| clone_cache_value(&old_cache));
            let mut incomplete_scope = clone_cache_value(&lkg).unwrap_or_default();
            incomplete_scope.info.name = DATA_USAGE_ROOT.to_string();
            incomplete_scope.info.next_cycle = want_cycle;
            incomplete_scope.info.last_update = None;
            incomplete_scope.info.leader_epoch = leader_epoch;
            incomplete_scope.info.source = Some(source);
            incomplete_scope.info.snapshot_complete = false;
            incomplete_scope.info.scan_plan_digest = Some(scan_plan_digest);
            incomplete_scope.info.cache_key_format = DATA_USAGE_CACHE_KEY_FORMAT;
            if let Some(lkg) = lkg {
                incomplete_scope.info.lkg_snapshot_complete = true;
                incomplete_scope.info.lkg_next_cycle = Some(lkg.info.next_cycle);
                incomplete_scope.info.lkg_last_update = lkg.info.last_update;
                incomplete_scope.info.lkg_leader_epoch = Some(lkg.info.leader_epoch);
                incomplete_scope.info.lkg_scan_plan_digest = lkg.info.scan_plan_digest;
            }
            let _ = updates.send(incomplete_scope).await;
            return Ok(ScannerSourceTurnReceipt::default());
        }
        // Preserve the original set topology across capability filtering. During
        // rolling upgrades, an old remote peer must not make a distributed set
        // look local and allow an unscoped legacy cache to be adopted.
        let require_cache_source = self.set_endpoints.iter().any(|endpoint| !endpoint.is_local);
        let source_budget = budget.remaining_config();
        let remote_budget_supported = remote_namespace_scanner_supports_budget(&source_budget);
        let mut coordinator_disks = Vec::new();
        let mut remote_candidates = Vec::new();
        for disk in disks {
            if disk.is_local() || !remote_budget_supported {
                coordinator_disks.push(disk);
            } else {
                remote_candidates.push(disk);
            }
        }
        let remote_groups = group_remote_disks_by_peer(remote_candidates, |disk| disk.host_name());
        let capability_results = join_all(remote_groups.into_iter().map(|disks| async move {
            let capabilities = match disks.first() {
                Some(disk) => disk.ns_scanner_progress_capability().await,
                None => Ok(None),
            };
            (disks, capabilities)
        }))
        .await;
        let mut remote_disks = Vec::new();
        let mut unsupported_remote_disks = 0_usize;
        for (disks, capabilities) in capability_results {
            match capabilities {
                Ok(Some(capabilities)) => {
                    remote_disks.extend(disks.into_iter().map(|disk| (disk, capabilities)));
                }
                Ok(None) => {
                    let disk_count = disks.len();
                    let peer = disks.first().map(|disk| disk.host_name()).unwrap_or_default();
                    debug!(
                        target: "rustfs::scanner::io",
                        event = EVENT_SCANNER_SET_STATE,
                        component = LOG_COMPONENT_SCANNER,
                        subsystem = LOG_SUBSYSTEM_IO,
                        pool = self.pool_index,
                        set = self.set_index,
                        peer = %peer,
                        disk_count,
                        state = "remote_scanner_unsupported",
                        "Scanner found a peer without remote namespace scanner support"
                    );
                    unsupported_remote_disks = unsupported_remote_disks.saturating_add(disk_count);
                    coordinator_disks.extend(disks);
                }
                Err(err) => {
                    let peer = disks.first().map(|disk| disk.host_name()).unwrap_or_default();
                    let disk_count = disks.len();
                    debug!(
                        target: "rustfs::scanner::io",
                        event = EVENT_SCANNER_SET_STATE,
                        component = LOG_COMPONENT_SCANNER,
                        subsystem = LOG_SUBSYSTEM_IO,
                        pool = self.pool_index,
                        set = self.set_index,
                        peer = %peer,
                        disk_count,
                        state = "remote_scanner_probe_failed",
                        error = %err,
                        "Scanner skipped a peer whose remote namespace scanner capability could not be confirmed"
                    );
                }
            }
        }
        let remote_disk_count = remote_disks.len();
        let workers = namespace_scanner_workers(coordinator_disks, remote_disks, &source_budget);
        if workers.is_empty() {
            debug!(
                target: "rustfs::scanner::io",
                event = EVENT_SCANNER_SET_STATE,
                component = LOG_COMPONENT_SCANNER,
                subsystem = LOG_SUBSYSTEM_IO,
                pool = self.pool_index,
                set = self.set_index,
                state = "no_compatible_disks",
                "Scanner set state found no usable namespace scanner disks"
            );
            reset_disk_bucket_scan_gauges(&pool_label, &set_label);
            let lkg = old_cache.info.snapshot_complete.then(|| clone_cache_value(&old_cache));
            let mut incomplete_scope = clone_cache_value(&lkg).unwrap_or_default();
            incomplete_scope.info.name = DATA_USAGE_ROOT.to_string();
            incomplete_scope.info.next_cycle = want_cycle;
            incomplete_scope.info.last_update = None;
            incomplete_scope.info.leader_epoch = leader_epoch;
            incomplete_scope.info.source = Some(source);
            incomplete_scope.info.snapshot_complete = false;
            incomplete_scope.info.scan_plan_digest = Some(scan_plan_digest);
            incomplete_scope.info.cache_key_format = DATA_USAGE_CACHE_KEY_FORMAT;
            if let Some(lkg) = lkg {
                incomplete_scope.info.lkg_snapshot_complete = true;
                incomplete_scope.info.lkg_next_cycle = Some(lkg.info.next_cycle);
                incomplete_scope.info.lkg_last_update = lkg.info.last_update;
                incomplete_scope.info.lkg_leader_epoch = Some(lkg.info.leader_epoch);
                incomplete_scope.info.lkg_scan_plan_digest = lkg.info.scan_plan_digest;
            }
            let _ = updates.send(incomplete_scope).await;
            return Ok(ScannerSourceTurnReceipt::default());
        }
        // Coordinator workers need the full inventory only for cross-drive
        // healing. Remote workers own their disk inventory on the peer.
        let heal_disk_inventory = if !single_drive
            && !healing
            && workers
                .iter()
                .any(|(_, mode)| *mode == NamespaceScannerWorkerMode::Coordinator)
        {
            Some(Arc::new(scanner_set_disk_inventory(self.as_ref()).await))
        } else {
            None
        };
        if unsupported_remote_disks > 0 {
            debug!(
                target: "rustfs::scanner::io",
                event = EVENT_SCANNER_SET_STATE,
                component = LOG_COMPONENT_SCANNER,
                subsystem = LOG_SUBSYSTEM_IO,
                pool = self.pool_index,
                set = self.set_index,
                v4_disks = remote_disk_count,
                unsupported_remote_disks,
                state = "unsupported_remote_disks_using_coordinator",
                "Scanner set assigned remote disks without namespace scanner support to coordinator-driven workers"
            );
        }
        let online_disks = workers.len();
        let walkers_per_disk = crate::runtime_config::scanner_walkers_per_disk_configured();
        let walkers = namespace_scanner_walkers(workers, walkers_per_disk, |disk| disk.is_local());
        let dispatch_limit = scanner_max_concurrent_disk_scans(walkers.len());
        let configured_disk_scans = crate::runtime_config::scanner_max_concurrent_disk_scans_configured();
        let serial_progress_accounting = budget.requires_serial_progress_accounting();
        let disk_scan_limit = scanner_budgeted_concurrency_limit(dispatch_limit, serial_progress_accounting);
        record_disk_scan_concurrency_limit(&pool_label, &set_label, disk_scan_limit);
        tracing::info!(
            target: "rustfs::scanner::io",
            event = EVENT_SCANNER_SET_STATE,
            component = LOG_COMPONENT_SCANNER,
            subsystem = LOG_SUBSYSTEM_IO,
            state = "disk_concurrency_budget",
            reason = if serial_progress_accounting {
                "count_budget"
            } else if configured_disk_scans != 0 && configured_disk_scans < walkers.len() {
                "configured_cap"
            } else {
                "available_walkers"
            },
            pool = self.pool_index,
            set = self.set_index,
            online_disks,
            walkers_per_disk,
            walkers = walkers.len(),
            dispatch_limit,
            concurrency_limit = disk_scan_limit,
            "Scanner disk concurrency budget resolved"
        );
        let disk_scan_semaphore = Arc::new(Semaphore::new(disk_scan_limit));
        let queued_disk_bucket_scans = Arc::new(AtomicUsize::new(buckets.len()));
        let active_disk_bucket_scans = Arc::new(AtomicUsize::new(0));
        record_disk_bucket_scans_queued(buckets.len(), &pool_label, &set_label);
        record_disk_bucket_scans_active(0, &pool_label, &set_label);
        let _reset_disk_bucket_scan_gauges = DiskBucketScanGaugeReset::new(pool_label.clone(), set_label.clone());

        let mut cache = if let Some(cache) = scoped_cache.take() {
            cache
        } else {
            // Fence a stale set aggregate before copying entries into per-bucket work caches.
            if old_cache.info.next_cycle <= want_cycle
                && old_cache.info.leader_epoch <= leader_epoch
                && old_cache.info.tier_registry_generation != Some(tier_registry_generation)
            {
                old_cache.info.scan_plan_digest = None;
            }
            let old_lkg = old_cache.info.snapshot_complete.then_some({
                (
                    old_cache.info.next_cycle,
                    old_cache.info.last_update,
                    old_cache.info.leader_epoch,
                    old_cache.info.scan_plan_digest,
                )
            });
            // A complete set cache written under the same structural plan with
            // another work flag (a full or Deep sweep against a scoped one)
            // describes the same namespace. Let `prepare_for_scan` keep its
            // entries as seeds, so a bucket whose walk stops early in this
            // cycle can publish its last certified value
            // (`carry_partial_bucket_values`); the cycle-level baseline proof
            // accepts the same variants. The LKG identity above keeps the
            // digest the cache was written under.
            if old_cache_certified
                && old_cache.info.scan_plan_digest != Some(scan_plan_digest)
                && old_cache
                    .info
                    .scan_plan_digest
                    .is_some_and(|digest| scanner_plan_digest_is_work_variant(structural_scan_plan_digest, digest))
            {
                old_cache.info.scan_plan_digest = Some(scan_plan_digest);
            }
            let prepare_outcome = match old_cache.prepare_for_scan(
                DATA_USAGE_ROOT,
                want_cycle,
                leader_epoch,
                source,
                scan_plan_digest,
                require_cache_source,
            ) {
                DataUsageCachePrepareOutcome::RejectedNewerCycle => {
                    cache_cycle_floor.fetch_max(old_cache.info.next_cycle, Ordering::AcqRel);
                    warn!(
                        target: "rustfs::scanner::io",
                        event = EVENT_SCANNER_CACHE_PERSIST_STATE,
                        component = LOG_COMPONENT_SCANNER,
                        subsystem = LOG_SUBSYSTEM_IO,
                        pool = self.pool_index,
                        set = self.set_index,
                        cache_name = DATA_USAGE_CACHE_NAME,
                        requested_cycle = want_cycle,
                        cached_cycle = old_cache.info.next_cycle,
                        state = "stale_cycle_rejected",
                        "Scanner rejected a set cache cycle regression"
                    );
                    return Ok(ScannerSourceTurnReceipt::default());
                }
                DataUsageCachePrepareOutcome::RejectedNewerLeader => {
                    warn!(
                        target: "rustfs::scanner::io",
                        event = EVENT_SCANNER_CACHE_PERSIST_STATE,
                        component = LOG_COMPONENT_SCANNER,
                        subsystem = LOG_SUBSYSTEM_IO,
                        pool = self.pool_index,
                        set = self.set_index,
                        cache_name = DATA_USAGE_CACHE_NAME,
                        requested_epoch = leader_epoch,
                        cached_epoch = old_cache.info.leader_epoch,
                        state = "stale_leader_rejected",
                        "Scanner rejected work from an older leader epoch"
                    );
                    return Ok(ScannerSourceTurnReceipt::default());
                }
                outcome => outcome,
            };
            if matches!(prepare_outcome, DataUsageCachePrepareOutcome::Reused)
                && let Some((cycle, last_update, epoch, digest)) = old_lkg
            {
                old_cache.info.lkg_snapshot_complete = true;
                old_cache.info.lkg_next_cycle = Some(cycle);
                old_cache.info.lkg_last_update = last_update;
                old_cache.info.lkg_leader_epoch = Some(epoch);
                old_cache.info.lkg_scan_plan_digest = digest;
            }

            let mut cache = DataUsageCache {
                info: DataUsageCacheInfo {
                    name: DATA_USAGE_ROOT.to_string(),
                    next_cycle: want_cycle,
                    leader_epoch,
                    tier_registry_generation: Some(tier_registry_generation),
                    source: Some(source),
                    snapshot_complete: false,
                    scan_plan_digest: Some(scan_plan_digest),
                    scan_coverage_digest: Some(bucket_coverage_digest),
                    cache_key_format: DATA_USAGE_CACHE_KEY_FORMAT,
                    lkg_snapshot_complete: old_cache.info.lkg_snapshot_complete,
                    lkg_next_cycle: old_cache.info.lkg_next_cycle,
                    lkg_last_update: old_cache.info.lkg_last_update,
                    lkg_leader_epoch: old_cache.info.lkg_leader_epoch,
                    lkg_scan_plan_digest: old_cache.info.lkg_scan_plan_digest,
                    segment_invalidation_proof: None,
                    scan_bucket_incarnations: clone_cache_value(&current_bucket_incarnations).unwrap_or_default(),
                    ..Default::default()
                },
                cache: HashMap::new(),
            };
            cache.replace(DATA_USAGE_ROOT, "", DataUsageEntry::default());
            for bucket in all_buckets.iter() {
                cache.replace(&bucket.name, DATA_USAGE_ROOT, DataUsageEntry::default());
            }
            cache
        };

        let previous_completed = if let Some(previous) = continuation {
            cache = previous.cache;
            previous.completed_buckets
        } else {
            HashSet::new()
        };
        let (bucket_tx, bucket_rx) = mpsc::channel::<BucketInfo>(buckets.len());

        let mut permutes = buckets.clone();
        permutes.shuffle(&mut rand::rng());
        let mut scan_order = bucket_usage_scan_order(&permutes, &old_cache, &dirty_usage_buckets);
        if let Some(cohort) = &service_cohort {
            cohort
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .order_buckets(source, &mut scan_order);
        }
        // Durable age outranks both orders above; they only break its ties,
        // so a restart cannot hand the budget back to the same first buckets.
        service_round.order_buckets(&mut scan_order);
        scan_order.retain(|bucket| !previous_completed.contains(&bucket.name));
        let turn_bucket_count = scan_order.len();
        queued_disk_bucket_scans.store(turn_bucket_count, Ordering::Release);
        record_disk_bucket_scans_queued(turn_bucket_count, &pool_label, &set_label);

        for bucket in scan_order.iter() {
            if !retired_buckets.contains(&bucket.name)
                && current_bucket_incarnations
                    .as_ref()
                    .and_then(|values| values.get(&bucket.name))
                    == old_cache.info.scan_bucket_incarnations.get(&bucket.name)
                && let Some(c) = old_cache.find(&bucket.name)
            {
                cache.replace(&bucket.name, DATA_USAGE_ROOT, clone_cache_value(c));
            }

            if let Err(e) = bucket_tx.send(bucket.clone()).await {
                record_failed_dirty_bucket(&bucket_failures.hard, &bucket.name).await;
                error!(
                    target: "rustfs::scanner::io",
                    event = EVENT_SCANNER_SET_STATE,
                    component = LOG_COMPONENT_SCANNER,
                    subsystem = LOG_SUBSYSTEM_IO,
                    bucket = %bucket.name,
                    state = "send_bucket_failed",
                    error = %e,
                    "Scanner bucket dispatch failed"
                );
            }
        }

        let (bucket_result_tx, bucket_result_rx) = mpsc::channel::<DataUsageEntryInfo>(walkers.len());
        let collect_bucket_results_fut =
            AbortOnDropHandle::new(tokio::spawn(collect_completed_bucket_results(owner_ctx.clone(), cache, bucket_result_rx)));

        let mut futs = Vec::new();

        let bucket_rx_mutex: Arc<Mutex<mpsc::Receiver<BucketInfo>>> = Arc::new(Mutex::new(bucket_rx));
        let remaining_bucket_work = Arc::new(AtomicUsize::new(turn_bucket_count));
        let bucket_work_complete = CancellationToken::new();
        if turn_bucket_count == 0 {
            bucket_work_complete.cancel();
        }
        let local_recovery_attempts = Arc::new(Mutex::new(HashSet::<String>::new()));
        let checkpoint_reload_attempts = Arc::new(Mutex::new(HashMap::<String, u32>::new()));
        let walker_count = walkers.len();
        let available_walkers = Arc::new(AvailableWalkers::new(walkers, |disk| {
            crate::storage_api::owner::EcstoreDiskAPI::endpoint(disk.as_ref()).to_string()
        }));
        for _ in 0..walker_count {
            let available_walkers = available_walkers.clone();
            let bucket_rotation_cycles_clone = bucket_rotation_cycles.clone();
            let service_cohort_clone = service_cohort.clone();
            let usage_watch_cohort_clone = usage_watch_cohort.clone();
            let usage_watch_store_clone = usage_watch_store.clone();
            let usage_watch_completions_clone = bucket_failures.usage_watch_completions.clone();
            let service_round_clone = service_round.clone();
            let bucket_rx_mutex_clone = bucket_rx_mutex.clone();
            let bucket_tx_clone = bucket_tx.clone();
            let remaining_bucket_work_clone = remaining_bucket_work.clone();
            let bucket_work_complete_clone = bucket_work_complete.clone();
            let ctx_clone = ctx.clone();
            let owner_ctx_clone = owner_ctx.clone();
            let budget_clone = budget.clone();
            let store_clone_clone = self.clone();
            let bucket_result_tx_clone = bucket_result_tx.clone();
            let bucket_observations_clone = bucket_observations.clone();
            let local_recovery_attempts_clone = local_recovery_attempts.clone();
            let checkpoint_reload_attempts_clone = checkpoint_reload_attempts.clone();
            let disk_scan_semaphore_clone = disk_scan_semaphore.clone();
            let queued_disk_bucket_scans_clone = queued_disk_bucket_scans.clone();
            let active_disk_bucket_scans_clone = active_disk_bucket_scans.clone();
            let pool_label_clone = pool_label.clone();
            let set_label_clone = set_label.clone();
            let registry_replan = bucket_failures.registry_replan.clone();
            let failed_dirty_buckets_clone = bucket_failures.hard.clone();
            let partial_dirty_buckets_clone = bucket_failures.partial.clone();
            let pending_maintenance_work_clone = pending_maintenance_work.clone();
            let dirty_usage_buckets_clone = dirty_usage_buckets.clone();
            let scope_clone = scope.clone();
            let cache_cycle_floor_clone = cache_cycle_floor.clone();
            let expected_publication_epoch_clone = expected_publication_epoch;
            let worker_retired_buckets = retired_buckets.clone();
            #[cfg(feature = "e2e-test-hooks")]
            let worker_incarnations = current_bucket_incarnations.clone();
            let heal_disk_inventory = heal_disk_inventory.clone();
            #[cfg(test)]
            let worker_index = futs.len();
            futs.push(AbortOnDropHandle::new(tokio::spawn(async move {
                #[cfg(test)]
                super::tests::observe_coordinator_bucket_worker_started(worker_index).await;
                // Returning at the top of the loop keeps the retiring disk unavailable
                // on every break, cancellation, or panic, including after requeue.
                let mut previous_walker = None;
                loop {
                    if let Some(slot) = previous_walker.take() {
                        available_walkers.release(slot);
                    }
                    // Do not prefetch a FIFO member into an independently
                    // scheduled permit waiter: that can reorder admissions.
                    let permit_wait_start = Instant::now();
                    let Some(_permit) =
                        wait_for_bucket_scan_permit(&disk_scan_semaphore_clone, &ctx_clone, &bucket_work_complete_clone).await
                    else {
                        break;
                    };
                    if ctx_clone.is_cancelled() || budget_clone.budget_elapsed() {
                        break;
                    }
                    let permit_wait_elapsed = permit_wait_start.elapsed();
                    let (bucket, slot) = tokio::select! {
                        _ = bucket_work_complete_clone.cancelled() => break,
                        _ = ctx_clone.cancelled() => break,
                        selected = async {
                            let mut receiver = bucket_rx_mutex_clone.lock().await;
                            let bucket = receiver.recv().await?;
                            // Select while still owning FIFO admission, so the oldest bucket
                            // gets its preferred disk before later waiters can borrow it.
                            let parked = crate::scanner_folder::parked_bucket_disks(&bucket.name);
                            let rotation_cycle = bucket_rotation_cycles_clone.get(&bucket.name).copied();
                            let slot = available_walkers.take_for_bucket_for_cycle(&bucket.name, rotation_cycle, |disk| {
                                parked.iter().any(|owner| owner.ptr_eq(&Arc::downgrade(disk)))
                            });
                            Some((bucket, slot))
                        } => match selected {
                            Some(pair) => pair,
                            None => break,
                        }
                    };
                    let mut work_guard =
                        BucketWorkGuard::new(remaining_bucket_work_clone.clone(), bucket_work_complete_clone.clone());
                    let Some(slot) = slot else {
                        // Each live queue consumer owns at most one walker. On retirement a
                        // consumer and its last walker leave together.
                        record_failed_dirty_bucket(&failed_dirty_buckets_clone, &bucket.name).await;
                        break;
                    };
                    let slot = previous_walker.insert(slot);
                    let disk = slot.walker.disk.clone();
                    let local_admission = &slot.walker.local_admission;
                    let (remote_capabilities, current_heal_inventory) = match slot.walker.mode {
                        NamespaceScannerWorkerMode::RemoteV4(capabilities) => (Some(capabilities), None),
                        NamespaceScannerWorkerMode::Coordinator => (None, heal_disk_inventory.as_deref()),
                    };
                    // Prefix hints are process-local. Never hand one to a
                    // remote or legacy-coordinator disk path.
                    let prefix_scan_scope = disk.is_local().then(|| scope_clone.prefix_scope_for(&bucket.name)).flatten();

                    metrics::histogram!(
                        METRIC_SCANNER_DISK_SCAN_WAIT_SECONDS,
                        "pool" => pool_label_clone.clone(),
                        "set" => set_label_clone.clone()
                    )
                    .record(permit_wait_elapsed.as_secs_f64());
                    decrement_disk_bucket_scans_queued(&queued_disk_bucket_scans_clone, &pool_label_clone, &set_label_clone);
                    let _active_guard = DiskBucketScanActiveGuard::new(
                        active_disk_bucket_scans_clone.clone(),
                        pool_label_clone.clone(),
                        set_label_clone.clone(),
                    );
                    let assigned_disk = &disk;
                    let disk = if assigned_disk.is_local() {
                        match current_local_scanner_disk(&store_clone_clone, assigned_disk, &ctx_clone, &budget_clone).await {
                            Some(current) => current,
                            None => {
                                drop(_active_guard);
                                drop(_permit);
                                let retry_available = {
                                    local_recovery_attempts_clone.lock().await.insert(bucket.name.clone())
                                };
                                if retry_available
                                    && wait_for_local_scanner_recovery(
                                        &store_clone_clone, assigned_disk, &ctx_clone, &budget_clone,
                                    ).await.is_some()
                                    && requeue_bucket_work(&bucket_tx_clone, &bucket, &mut work_guard).await
                                {
                                    increment_disk_bucket_scans_queued(
                                        &queued_disk_bucket_scans_clone, &pool_label_clone, &set_label_clone,
                                    );
                                } else {
                                    record_partial_dirty_bucket(&partial_dirty_buckets_clone, &bucket.name).await;
                                }
                                continue;
                            }
                        }
                    } else {
                        assigned_disk.clone()
                    };
                    if ctx_clone.is_cancelled() || budget_clone.budget_elapsed() {
                        break;
                    }
                    if let Some(cohort) = &service_cohort_clone {
                        cohort
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner())
                            .record_admitted(source, &bucket.name);
                    }
                    let (bucket_budget, scan_ctx) = budget_clone.for_bucket(&ctx_clone);
                    work_guard.claim_service(
                        service_round_clone.clone(),
                        &bucket.name,
                        ctx_clone.clone(),
                        bucket_budget.clone(),
                    );

                    debug!(
                        target: "rustfs::scanner::io",
                        event = EVENT_SCANNER_DISK_BUCKET_STATE,
                        component = LOG_COMPONENT_SCANNER,
                        subsystem = LOG_SUBSYSTEM_IO,
                        bucket = %bucket.name,
                        state = "scan_started",
                        "Scanner disk bucket scan started"
                    );

                    if worker_retired_buckets.contains(&bucket.name) {
                        // Keep cycle responsibility pending until a new namespace
                        // plan excludes the retired name; never publish a zero ACK.
                        record_partial_dirty_bucket(&partial_dirty_buckets_clone, &bucket.name).await;
                        continue;
                    }

                    let cache_name = path_join_buf(&[&bucket.name, DATA_USAGE_CACHE_NAME]);
                    // Lack of an authoritative legacy identity disables the new
                    // checkpoint protocol; the existing full rebuild remains available.
                    let checkpoint_identity = match scanner_bucket_checkpoint_identity(
                        &store_clone_clone,
                        &bucket.name,
                        expected_publication_epoch_clone,
                        tier_registry_generation,
                        scan_mode,
                    )
                    .await
                    {
                        Ok(identity) => identity,
                        Err(error) => {
                            record_failed_dirty_bucket(&failed_dirty_buckets_clone, &bucket.name).await;
                            warn!(
                                target: "rustfs::scanner::io",
                                event = EVENT_SCANNER_DISK_BUCKET_STATE,
                                component = LOG_COMPONENT_SCANNER,
                                subsystem = LOG_SUBSYSTEM_IO,
                                state = "checkpoint_identity_unavailable",
                                stage = "admission",
                                bucket = %bucket.name,
                                pool = source.pool_index,
                                set = source.set_index,
                                cycle = want_cycle,
                                leader_epoch,
                                error = %error,
                                "Scanner retained the bucket checkpoint after an identity lookup failure"
                            );
                            continue;
                        }
                    };
                    let bucket_dirty_generation = dirty_usage_buckets_clone.get(&bucket.name).copied();
                    let reuse_dirty_generation = distributed_bucket_reuse_dirty_generation(
                        bucket_dirty_generation,
                        checkpoint_coverage_tracks_all_producers,
                        local_activity_dirty_usage_generation,
                    );
                    let watch_store = usage_watch_store_clone.clone().filter(|store| {
                        store.pools.get(source.pool_index)
                            .and_then(|pool| pool.disk_set.get(source.set_index))
                            .is_some_and(|set| Arc::ptr_eq(set, &store_clone_clone))
                    });
                    let bucket_usage_watch = if (disk.is_local()
                        || remote_capabilities.is_some_and(|capabilities| capabilities.supports_usage_watch))
                        && let (Some(cohort), Some(store), Some(identity)) =
                            (&usage_watch_cohort_clone, &watch_store, checkpoint_identity)
                    {
                        admit_scanner_usage_watch(cohort, store, &owner_ctx_clone, &bucket.name, identity.bucket_incarnation).await
                    } else {
                        None
                    };
                    let (bucket_has_active_lifecycle, bucket_has_active_replication) =
                        bucket_has_active_maintenance(watch_store.as_deref(), &bucket.name).await;
                    let base_checkpoint_coverage_digest = if (bucket_has_active_lifecycle || bucket_has_active_replication)
                        && let Some(maint_digest) = checkpoint_maintenance_coverage_digest
                    {
                        match bucket_usage_watch.as_ref() {
                            Some(proof) => {
                                let mut hash = Sha256::new();
                                hash.update(b"scanner-usage-watch-maintenance-coverage-v1");
                                hash.update(proof.structure.0);
                                hash.update(maint_digest.0);
                                DataUsageScanPlanDigest(hash.finalize().into())
                            }
                            None => maint_digest,
                        }
                    } else {
                        bucket_usage_watch.as_ref().map_or(checkpoint_coverage_digest, |proof| proof.structure)
                    };
                    let checkpoint_work_digest = scanner_bucket_checkpoint_work_digest(
                        base_checkpoint_coverage_digest,
                        scan_mode,
                        prefix_scan_scope.as_ref(),
                    );
                    let reuse_work_digest = bucket_usage_watch.as_ref().map_or(bucket_work_digest, |proof| {
                        let mut hash = Sha256::new();
                        hash.update(b"scanner-usage-watch-reuse-v1");
                        hash.update(bucket_work_digest.0);
                        hash.update(proof.digest().0);
                        DataUsageScanPlanDigest(hash.finalize().into())
                    });
                    // The reuse plan a complete cache is current under, and the
                    // coverage plan a sweep is started and resumed under.
                    let bucket_plans = ScannerBucketPlanDigests::from_work_plans(
                        reuse_work_digest,
                        scanner_single_bucket_coverage_digest(&bucket, source, checkpoint_identity, checkpoint_work_digest),
                        reuse_dirty_generation,
                        checkpoint_coverage_tracks_all_producers || bucket_usage_watch.is_some(),
                    );
                    let bucket_scan_plan_digest = bucket_plans.reuse;
                    let bucket_checkpoint_plan_digest = bucket_plans.coverage;
                    debug!(
                        target: "rustfs::scanner::io",
                        event = EVENT_SCANNER_DISK_BUCKET_STATE,
                        component = LOG_COMPONENT_SCANNER,
                        subsystem = LOG_SUBSYSTEM_IO,
                        state = "bucket_checkpoint_plan",
                        bucket = %bucket.name,
                        cycle = want_cycle,
                        leader_epoch,
                        coverage = ?bucket_checkpoint_plan_digest,
                        requires_full_scan,
                        watch_available = bucket_usage_watch.is_some(),
                        "Scanner planned bucket checkpoint coverage"
                    );

                    if let Some(capabilities) = remote_capabilities {
                        let request_sequence = slot.remote_session_sequence;
                        let Some(next_sequence) = request_sequence.checked_add(1) else {
                            record_failed_dirty_bucket(&failed_dirty_buckets_clone, &bucket.name).await;
                            error!(
                                target: "rustfs::scanner::io",
                                event = EVENT_SCANNER_DISK_BUCKET_STATE,
                                component = LOG_COMPONENT_SCANNER,
                                subsystem = LOG_SUBSYSTEM_IO,
                                bucket = %bucket.name,
                                state = "remote_session_sequence_exhausted",
                                "Remote scanner session sequence exhausted"
                            );
                            break;
                        };
                        slot.remote_session_sequence = next_sequence;
                        let remote_scan = crate::remote_scanner::scan_remote_bucket(
                            &disk,
                            if capabilities.supports_durable_progress || capabilities.supports_complete_observation || capabilities.supports_usage_watch {
                                owner_ctx_clone.clone()
                            } else {
                                scan_ctx.clone()
                            },
                            bucket_budget.clone(),
                            crate::remote_scanner::RemoteScannerScanSpec {
                                bucket: &bucket.name,
                                next_cycle: want_cycle,
                                leader_epoch,
                                server_epoch: capabilities.server_epoch,
                                session_id: slot.remote_session_id,
                                session_sequence: request_sequence,
                                plans: bucket_plans,
                                supports_tier_registry_preflight: capabilities.supports_tier_registry_preflight,
                                supports_durable_progress: capabilities.supports_durable_progress,
                                supports_complete_observation: capabilities.supports_complete_observation,
                                usage_watch: bucket_usage_watch.as_ref(),
                                checkpoint_identity,
                                tier_registry_generation,
                                skip_healing: healing,
                                scan_mode,
                            },
                        );
                        #[cfg(feature = "e2e-test-hooks")]
                        let remote_scan = crate::e2e_barrier::worker_observation::with_incarnation(
                            worker_incarnations.as_ref().and_then(|values| values.get(&bucket.name)).copied(),
                            remote_scan,
                        );
                        let remote_outcome = remote_scan.await;
                        if owner_ctx_clone.is_cancelled() {
                            break;
                        }
                        match remote_outcome {
                            Ok(crate::remote_scanner::RemoteScannerOutcome::TierRegistryMismatch { expected, actual }) => {
                                registry_replan.lock().await.mismatched_buckets.insert(bucket.name.clone());
                                debug!(
                                    target: "rustfs::scanner::io",
                                    event = EVENT_SCANNER_DISK_BUCKET_STATE,
                                    component = LOG_COMPONENT_SCANNER,
                                    subsystem = LOG_SUBSYSTEM_IO,
                                    state = "tier_registry_changed",
                                    cycle = want_cycle,
                                    leader_epoch,
                                    bucket = %bucket.name,
                                    expected_tier_registry_generation = expected,
                                    worker_tier_registry_generation = actual,
                                    "Scanner worker observed a different tier registry"
                                );
                            }
                            Ok(crate::remote_scanner::RemoteScannerOutcome::Complete {
                                usage,
                                pending_maintenance_work,
                            }) => {
                                bucket_budget.record_durable_turn_progress();
                                record_completed_usage_watch(&usage_watch_completions_clone, source, &bucket.name, bucket_usage_watch.as_ref()).await;
                                if pending_maintenance_work {
                                    pending_maintenance_work_clone.store(true, Ordering::Release);
                                }
                                if let Err(e) = bucket_result_tx_clone.send(*usage).await {
                                    record_failed_dirty_bucket(&failed_dirty_buckets_clone, &bucket.name).await;
                                    error!(
                                        target: "rustfs::scanner::io",
                                        event = EVENT_SCANNER_DATA_USAGE_STREAM,
                                        component = LOG_COMPONENT_SCANNER,
                                        subsystem = LOG_SUBSYSTEM_IO,
                                        bucket = %bucket.name,
                                        state = "send_remote_root_failed",
                                        error = %e,
                                        "Remote scanner root entry publish failed"
                                    );
                                }
                            }
                            Ok(crate::remote_scanner::RemoteScannerOutcome::DurableProgress {
                                advanced,
                                resource_deferred,
                                observation,
                            }) => {
                                if resource_deferred {
                                    work_guard.mark_service_interrupted();
                                }
                                if let Some(observation) = observation {
                                    // Remote workers emit `observation` in `DurableProgress` only when
                                    // this exact turn recorded a fresh completed observation.
                                    if current_cycle_observation_excuses_failure_debt(
                                        Some(&observation),
                                        true,
                                        leader_epoch,
                                        want_cycle,
                                    ) {
                                        work_guard.mark_service_interrupted();
                                    }
                                    record_completed_usage_watch(&usage_watch_completions_clone, source, &bucket.name, bucket_usage_watch.as_ref()).await;
                                    bucket_observations_clone.lock().await.insert(bucket.name.clone(), *observation);
                                }
                                if advanced {
                                    bucket_budget.record_durable_turn_progress();
                                }
                                if advanced
                                    && bucket_budget.quantum_exhausted()
                                    && requeue_bucket_work(&bucket_tx_clone, &bucket, &mut work_guard).await
                                {
                                    increment_disk_bucket_scans_queued(
                                        &queued_disk_bucket_scans_clone,
                                        &pool_label_clone,
                                        &set_label_clone,
                                    );
                                } else {
                                    record_partial_dirty_bucket(&partial_dirty_buckets_clone, &bucket.name).await;
                                }
                            }
                            Ok(crate::remote_scanner::RemoteScannerOutcome::Partial) => {
                                // A remote count budget stops on entries it does
                                // not report back, so the partial proves no failure.
                                if bucket_budget.max_objects().is_some() || bucket_budget.max_directories().is_some() {
                                    work_guard.mark_service_interrupted();
                                }
                                record_partial_dirty_bucket(&partial_dirty_buckets_clone, &bucket.name).await;
                                debug!(
                                    target: "rustfs::scanner::io",
                                    event = EVENT_SCANNER_DISK_BUCKET_STATE,
                                    component = LOG_COMPONENT_SCANNER,
                                    subsystem = LOG_SUBSYSTEM_IO,
                                    state = "remote_scan_partial",
                                    bucket = %bucket.name,
                                    pool = source.pool_index,
                                    set = source.set_index,
                                    cycle = want_cycle,
                                    disk = %disk.path().display(),
                                    "Remote scanner bucket returned partial coverage"
                                );
                            }
                            Ok(crate::remote_scanner::RemoteScannerOutcome::NamespaceNotFound) => {
                                if scanner_bucket_generation_is_retired(
                                    &store_clone_clone,
                                    &bucket.name,
                                    checkpoint_identity.map(|identity| identity.bucket_incarnation),
                                ).await {
                                    record_partial_dirty_bucket(&partial_dirty_buckets_clone, &bucket.name).await;
                                    continue;
                                }
                                if requeue_bucket_work(&bucket_tx_clone, &bucket, &mut work_guard).await {
                                    increment_disk_bucket_scans_queued(
                                        &queued_disk_bucket_scans_clone,
                                        &pool_label_clone,
                                        &set_label_clone,
                                    );
                                } else {
                                    record_failed_dirty_bucket(&failed_dirty_buckets_clone, &bucket.name).await;
                                }
                                debug!(
                                    target: "rustfs::scanner::io",
                                    event = EVENT_SCANNER_DISK_BUCKET_STATE,
                                    component = LOG_COMPONENT_SCANNER,
                                    subsystem = LOG_SUBSYSTEM_IO,
                                    bucket = %bucket.name,
                                    state = "remote_namespace_missing_requeued",
                                    "Remote scanner requeued a bucket missing from this disk"
                                );
                                break;
                            }
                            Ok(crate::remote_scanner::RemoteScannerOutcome::CycleAhead(required_cycle)) => {
                                cache_cycle_floor_clone.fetch_max(required_cycle, Ordering::AcqRel);
                                record_failed_dirty_bucket(&failed_dirty_buckets_clone, &bucket.name).await;
                                warn!(
                                    target: "rustfs::scanner::io",
                                    event = EVENT_SCANNER_CACHE_PERSIST_STATE,
                                    component = LOG_COMPONENT_SCANNER,
                                    subsystem = LOG_SUBSYSTEM_IO,
                                    bucket = %bucket.name,
                                    requested_cycle = want_cycle,
                                    cached_cycle = required_cycle,
                                    state = "remote_stale_cycle_rejected",
                                    "Remote scanner rejected a bucket cache cycle regression"
                                );
                            }
                            Err(e) => {
                                if e.retry_bucket_work() {
                                    if requeue_bucket_work(&bucket_tx_clone, &bucket, &mut work_guard).await {
                                        increment_disk_bucket_scans_queued(
                                            &queued_disk_bucket_scans_clone,
                                            &pool_label_clone,
                                            &set_label_clone,
                                        );
                                    } else {
                                        record_failed_dirty_bucket(&failed_dirty_buckets_clone, &bucket.name).await;
                                    }
                                    debug!(
                                        target: "rustfs::scanner::io",
                                        event = EVENT_SCANNER_DISK_BUCKET_STATE,
                                        component = LOG_COMPONENT_SCANNER,
                                        subsystem = LOG_SUBSYSTEM_IO,
                                        state = "remote_zero_progress_requeued",
                                        bucket = %bucket.name,
                                        error = %e,
                                        "Remote scanner requeued bucket work"
                                    );
                                    break;
                                }
                                record_failed_dirty_bucket(&failed_dirty_buckets_clone, &bucket.name).await;
                                if ctx_clone.is_cancelled() {
                                    debug!(
                                        target: "rustfs::scanner::io",
                                        event = EVENT_SCANNER_DISK_BUCKET_STATE,
                                        component = LOG_COMPONENT_SCANNER,
                                        subsystem = LOG_SUBSYSTEM_IO,
                                        bucket = %bucket.name,
                                        state = "remote_cancelled",
                                        error = %e,
                                        "Remote scanner bucket scan cancelled"
                                    );
                                } else {
                                    error!(
                                        target: "rustfs::scanner::io",
                                        event = EVENT_SCANNER_DISK_BUCKET_STATE,
                                        component = LOG_COMPONENT_SCANNER,
                                        subsystem = LOG_SUBSYSTEM_IO,
                                        bucket = %bucket.name,
                                        state = "remote_scan_failed",
                                        error = %e,
                                        "Remote scanner bucket scan failed"
                                    );
                                }
                                if e.retire_worker() {
                                    break;
                                }
                            }
                        }
                        continue;
                    }

                    let _local_admission = if let Some(share) = local_admission {
                        match share.acquire(&disk) {
                            Ok(admission) => Some(admission),
                            Err(e) => {
                                if requeue_bucket_work(&bucket_tx_clone, &bucket, &mut work_guard).await {
                                    increment_disk_bucket_scans_queued(
                                        &queued_disk_bucket_scans_clone,
                                        &pool_label_clone,
                                        &set_label_clone,
                                    );
                                } else {
                                    record_failed_dirty_bucket(&failed_dirty_buckets_clone, &bucket.name).await;
                                }
                                debug!(
                                    target: "rustfs::scanner::io",
                                    event = EVENT_SCANNER_DISK_BUCKET_STATE,
                                    component = LOG_COMPONENT_SCANNER,
                                    subsystem = LOG_SUBSYSTEM_IO,
                                    bucket = %bucket.name,
                                    state = "local_disk_busy",
                                    error = %e,
                                    "Scanner local disk is already serving namespace scanner work"
                                );
                                break;
                            }
                        }
                    } else {
                        None
                    };
                    #[cfg(test)]
                    super::tests::observe_coordinator_bucket_scan_admitted(worker_index, &bucket.name).await;
                    #[cfg(test)]
                    if super::tests::coordinator_bucket_scan_fails(&bucket.name) {
                        record_failed_dirty_bucket(&failed_dirty_buckets_clone, &bucket.name).await;
                        continue;
                    }

                    // Lock order: scanner leader fence -> set-scoped per-bucket cache lock ->
                    // cache object read/write.
                    let mut cache_guard = match acquire_scanner_cache_locks(store_clone_clone.as_ref(), &cache_name, source).await {
                        Ok(guard) => guard,
                        Err(e) => {
                            if e.is_contention() {
                                if requeue_bucket_work(&bucket_tx_clone, &bucket, &mut work_guard).await {
                                    increment_disk_bucket_scans_queued(
                                        &queued_disk_bucket_scans_clone,
                                        &pool_label_clone,
                                        &set_label_clone,
                                    );
                                } else {
                                    record_failed_dirty_bucket(&failed_dirty_buckets_clone, &bucket.name).await;
                                }
                                debug!(
                                    target: "rustfs::scanner::io",
                                    event = EVENT_SCANNER_CACHE_PERSIST_STATE,
                                    component = LOG_COMPONENT_SCANNER,
                                    subsystem = LOG_SUBSYSTEM_IO,
                                    bucket = %bucket.name,
                                    cache_name = %cache_name,
                                    state = "lock_contention_requeued",
                                    error = %e,
                                    "Scanner bucket cache lock contention requeued bucket work"
                                );
                                break;
                            }

                            record_failed_dirty_bucket(&failed_dirty_buckets_clone, &bucket.name).await;
                            error!(
                                target: "rustfs::scanner::io",
                                event = EVENT_SCANNER_CACHE_PERSIST_STATE,
                                component = LOG_COMPONENT_SCANNER,
                                subsystem = LOG_SUBSYSTEM_IO,
                                bucket = %bucket.name,
                                cache_name = %cache_name,
                                state = e.state(),
                                error = %e,
                                "Scanner bucket cache lock acquisition failed"
                            );
                            continue;
                        }
                    };

                    let mut cache = DataUsageCache::default();
                    let mut revisions = match Box::pin(cache.load_for_scan(store_clone_clone.clone(), &cache_name, &scan_ctx, &bucket_budget)).await {
                        Ok(Some(revisions)) => revisions,
                        Ok(None) => {
                            work_guard.mark_service_interrupted();
                            record_partial_dirty_bucket(&partial_dirty_buckets_clone, &bucket.name).await;
                            continue;
                        }
                        Err(e) => {
                            record_failed_dirty_bucket(&failed_dirty_buckets_clone, &bucket.name).await;
                            error!(
                                target: "rustfs::scanner::io",
                                event = EVENT_SCANNER_CACHE_PERSIST_STATE,
                                component = LOG_COMPONENT_SCANNER,
                                subsystem = LOG_SUBSYSTEM_IO,
                                bucket = %bucket.name,
                                cache_name = %cache_name,
                                state = "load_or_revision_lookup_failed",
                                error = %e,
                                "Scanner bucket cache load or revision lookup failed"
                            );
                            continue;
                        }
                    };
                    let has_active_lifecycle = cache.info.snapshot_complete && bucket_has_active_lifecycle;
                    let scan_state = current_cache_root_or_prepare_with_generation(
                        &mut cache,
                        &bucket.name,
                        source,
                        want_cycle,
                        leader_epoch,
                        bucket_scan_plan_digest,
                        DataUsageCacheReuseOptions {
                            require_source: require_cache_source,
                            tier_registry_generation: Some(tier_registry_generation),
                            checkpoint_identity,
                            checkpoint_plan_digest: Some(bucket_checkpoint_plan_digest),
                            completed_checkpoint_cycle_floor,
                            has_active_lifecycle,
                        },
                    );
                    let outcome = match scan_state {
                        DataUsageCacheScanState::Current(root) => {
                            if let Some(proof) = &bucket_usage_watch
                                && !match &watch_store { Some(store) => proof.verify_with_store(store).await, None => false }
                            {
                                record_partial_dirty_bucket(&partial_dirty_buckets_clone, &bucket.name).await;
                                continue;
                            }
                            if cache_guard.is_lock_lost() {
                                record_failed_dirty_bucket(&failed_dirty_buckets_clone, &bucket.name).await;
                                error!(
                                    target: "rustfs::scanner::io",
                                    event = EVENT_SCANNER_CACHE_PERSIST_STATE,
                                    component = LOG_COMPONENT_SCANNER,
                                    subsystem = LOG_SUBSYSTEM_IO,
                                    bucket = %bucket.name,
                                    cache_name = %cache_name,
                                    state = "lock_lost_before_reuse",
                                    "Current scanner bucket cache root publish skipped after lock loss"
                                );
                                continue;
                            }
                            if scanner_publication_admission_for_epoch(store_clone_clone.clone(), expected_publication_epoch)
                                .await
                                .is_none()
                            {
                                record_failed_dirty_bucket(&failed_dirty_buckets_clone, &bucket.name).await;
                                error!(
                                    target: "rustfs::scanner::io",
                                    event = EVENT_SCANNER_CACHE_PERSIST_STATE,
                                    component = LOG_COMPONENT_SCANNER,
                                    subsystem = LOG_SUBSYSTEM_IO,
                                    bucket = %bucket.name,
                                    cache_name = %cache_name,
                                    state = "publication_epoch_changed_before_reuse",
                                    "Current scanner bucket cache root publish skipped after movement epoch change"
                                );
                                continue;
                            }
                            if check_local_scanner_handle(&disk).is_err() {
                                record_partial_dirty_bucket(&partial_dirty_buckets_clone, &bucket.name).await;
                                break;
                            }
                            record_completed_usage_watch(&usage_watch_completions_clone, source, &bucket.name, bucket_usage_watch.as_ref()).await;
                            if let Err(e) =
                                send_current_cache_root_entry(
                                    &bucket_result_tx_clone,
                                    *root,
                                    &cache,
                                    &pending_maintenance_work_clone,
                                    global_metrics().scan_observation(),
                                )
                                .await
                            {
                                record_failed_dirty_bucket(&failed_dirty_buckets_clone, &bucket.name).await;
                                error!(
                                    target: "rustfs::scanner::io",
                                    event = EVENT_SCANNER_DATA_USAGE_STREAM,
                                    component = LOG_COMPONENT_SCANNER,
                                    subsystem = LOG_SUBSYSTEM_IO,
                                    bucket = %bucket.name,
                                    state = "send_current_root_failed",
                                    error = %e,
                                    "Current scanner bucket cache root entry publish failed"
                                );
                            }
                            continue;
                        }
                        DataUsageCacheScanState::Prepared {
                            outcome,
                            invalid_current,
                        } => {
                            if let Some(e) = invalid_current {
                                warn!(
                                    target: "rustfs::scanner::io",
                                    event = EVENT_SCANNER_CACHE_PERSIST_STATE,
                                    component = LOG_COMPONENT_SCANNER,
                                    subsystem = LOG_SUBSYSTEM_IO,
                                    bucket = %bucket.name,
                                    cache_name = %cache_name,
                                    state = "current_cache_invalid",
                                    error = %e,
                                    "Current scanner bucket cache is invalid; rebuilding"
                                );
                            }
                            outcome
                        }
                    };

                    match outcome {
                        DataUsageCachePrepareOutcome::RejectedNewerCycle => {
                            cache_cycle_floor_clone.fetch_max(cache.info.next_cycle, Ordering::AcqRel);
                            record_failed_dirty_bucket(&failed_dirty_buckets_clone, &bucket.name).await;
                            error!(
                                target: "rustfs::scanner::io",
                                event = EVENT_SCANNER_CACHE_PERSIST_STATE,
                                component = LOG_COMPONENT_SCANNER,
                                subsystem = LOG_SUBSYSTEM_IO,
                                bucket = %bucket.name,
                                cache_name = %cache_name,
                                requested_cycle = want_cycle,
                                cached_cycle = cache.info.next_cycle,
                                state = "stale_cycle_rejected",
                                "Scanner rejected a bucket cache cycle regression"
                            );
                            continue;
                        }
                        DataUsageCachePrepareOutcome::RejectedNewerLeader => {
                            record_failed_dirty_bucket(&failed_dirty_buckets_clone, &bucket.name).await;
                            error!(
                                target: "rustfs::scanner::io",
                                event = EVENT_SCANNER_CACHE_PERSIST_STATE,
                                component = LOG_COMPONENT_SCANNER,
                                subsystem = LOG_SUBSYSTEM_IO,
                                bucket = %bucket.name,
                                cache_name = %cache_name,
                                requested_epoch = leader_epoch,
                                cached_epoch = cache.info.leader_epoch,
                                state = "stale_leader_rejected",
                                "Scanner rejected bucket work from an older leader epoch"
                            );
                            continue;
                        }
                        DataUsageCachePrepareOutcome::Reused | DataUsageCachePrepareOutcome::Reset => {}
                    }
                    cache.info.skip_healing = healing;
                    // Preserve the starting usage-watch proof on a resumed sweep so a later
                    // watch installed after a mutation or peer restart cannot mask the
                    // original proof checked at EOF certification.
                    if !cache.has_scan_position() {
                        bind_usage_watch_to_checkpoint(&mut cache, bucket_usage_watch.as_ref(), bucket_checkpoint_plan_digest);
                    }

                    debug!(
                        target: "rustfs::scanner::io",
                        event = EVENT_SCANNER_DISK_BUCKET_STATE,
                        component = LOG_COMPONENT_SCANNER,
                        subsystem = LOG_SUBSYSTEM_IO,
                        bucket = %bucket.name,
                        cache_name = ?cache.info.name,
                        state = "cache_ready",
                        "Scanner disk bucket cache ready"
                    );

                    let (checkpoint_tx, mut checkpoint_rx) = mpsc::channel::<DataUsageCache>(1);
                    let (node_tx, mut node_rx) = crate::workload_admission::scanner_node_request_channel();

                    let resumed_watch_sweep = cache.has_scan_position();
                    let scan_position_before = cache.durable_scan_progress();
                    let local_stop = Arc::new(ScannerLocalStop::default());
                    #[cfg(test)]
                    super::tests::local_drive_recovery::before_attempt(&bucket.name, &disk).await;
                    let current_set_disks = if disk.is_local() && current_heal_inventory.is_some() {
                        scanner_set_disk_inventory(&store_clone_clone).await
                    } else {
                        current_heal_inventory.cloned().unwrap_or_default()
                    };
                    #[cfg(feature = "e2e-test-hooks")]
                    {
                        let disk_uuid = if crate::e2e_barrier::worker_observation::enabled() {
                            crate::storage_api::owner::EcstoreDiskAPI::get_disk_id(disk.as_ref()).await.ok().flatten()
                        } else { None };
                        let location = disk.get_disk_location();
                        let _ = crate::e2e_barrier::checkpoint("bucket_walk", serde_json::json!({
                            "epoch": leader_epoch, "cycle": want_cycle,
                            "pool": source.pool_index, "set": source.set_index,
                            "bucket": bucket.name, "drive": disk.path().display().to_string(),
                            "worker_kind": "local", "worker_path": disk.path().display().to_string(),
                            "worker_endpoint": crate::storage_api::owner::EcstoreDiskAPI::endpoint(disk.as_ref()).grid_host(),
                            "disk_uuid": disk_uuid,
                            "disk_index": location.disk_idx,
                            "bucket_incarnation": worker_incarnations.as_ref().and_then(|values| values.get(&bucket.name)),
                        })).await;
                    }
                    let scan = crate::workload_admission::with_scanner_node_requests(node_tx, disk.clone().nsscanner_disk(
                        scan_ctx.clone(),
                        bucket_budget.clone(),
                        current_set_disks,
                        cache,
                        None,
                        ScannerDiskScanOptions {
                            scan_mode,
                            prefix_scan_scope,
                            checkpoint_tx: Some(checkpoint_tx),
                            local_stop: Some(local_stop.clone()),
                            set_drive_count: Some(store_clone_clone.set_drive_count),
                        },
                    ));
                    tokio::pin!(scan);
                    let mut lock_watch = tokio::time::interval(SCANNER_CACHE_LOCK_POLL_INTERVAL);
                    lock_watch.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                    let mut checkpoint_channel_closed = false;
                    let mut checkpoint_retry = None;
                    let scan_result = loop {
                        tokio::select! {
                            result = &mut scan => break result,
                            request = async {
                                match node_rx.as_mut() {
                                    Some(receiver) => receiver.recv().await,
                                    None => std::future::pending().await,
                                }
                            } => {
                                let Some(request) = request else {
                                    node_rx = None;
                                    continue;
                                };
                                if let Err(error) = cache_guard.resume_node_operation(
                                    store_clone_clone.clone(), &cache_name, source, &revisions, request,
                                ).await {
                                    scan_ctx.cancel();
                                    await_scanner_disk_shutdown(scan.as_mut()).await;
                                    break Err(error);
                                }
                            }
                            _ = lock_watch.tick() => {
                                if cache_guard.is_lock_lost() {
                                    scan_ctx.cancel();
                                    await_scanner_disk_shutdown(scan.as_mut()).await;
                                    break Err(Error::other("scanner bucket cache lock was lost during bucket scan"));
                                }
                                if disk.is_local() && let Some(reason) = local_scanner_stop_reason(&store_clone_clone, &disk).await {
                                    local_stop.stop(reason, &scan_ctx);
                                }
                            }
                            checkpoint = checkpoint_rx.recv(), if !checkpoint_channel_closed => {
                                let Some(checkpoint) = checkpoint else {
                                    checkpoint_channel_closed = true;
                                    continue;
                                };
                                if let Err(error) = check_local_scanner_handle(&disk) {
                                    scan_ctx.cancel();
                                    await_scanner_disk_shutdown(scan.as_mut()).await;
                                    break Err(error);
                                }
                                if cache_guard.is_lock_lost() {
                                    scan_ctx.cancel();
                                    await_scanner_disk_shutdown(scan.as_mut()).await;
                                    break Err(Error::other("scanner bucket cache lock was lost before checkpoint save"));
                                }
                                if owner_ctx_clone.is_cancelled() {
                                    scan_ctx.cancel();
                                    await_scanner_disk_shutdown(scan.as_mut()).await;
                                    break Err(Error::other("scanner leader fence changed before checkpoint save"));
                                }
                                let Some(fence_store) = crate::resolve_scanner_object_store_handle() else {
                                    scan_ctx.cancel();
                                    await_scanner_disk_shutdown(scan.as_mut()).await;
                                    break Err(Error::other("scanner global cycle fence store is unavailable before checkpoint save"));
                                };
                                match persist_scanner_checkpoint(
                                    store_clone_clone.clone(),
                                    fence_store,
                                    ScannerCheckpointPersistContext {
                                        ctx: &owner_ctx_clone,
                                        expected_publication_epoch: expected_publication_epoch_clone,
                                        cycle: want_cycle,
                                        leader_epoch,
                                    },
                                    cache_name.as_str(),
                                    &Arc::new(checkpoint),
                                    &mut revisions,
                                )
                                .await
                                {
                                    ScannerCheckpointPersistResult::Saved | ScannerCheckpointPersistResult::Skipped => {
                                        if cache_guard.is_lock_lost() || owner_ctx_clone.is_cancelled() {
                                            scan_ctx.cancel();
                                            await_scanner_disk_shutdown(scan.as_mut()).await;
                                            break Err(Error::other("scanner bucket cache fence changed after checkpoint save"));
                                        }
                                    }
                                    ScannerCheckpointPersistResult::FenceChanged => {
                                        scan_ctx.cancel();
                                        await_scanner_disk_shutdown(scan.as_mut()).await;
                                        break Err(Error::other("scanner bucket cache fence changed during checkpoint save"));
                                    }
                                    ScannerCheckpointPersistResult::RetryBucket(error) => {
                                        checkpoint_retry = Some(error.to_string());
                                        scan_ctx.cancel();
                                        await_scanner_disk_shutdown(scan.as_mut()).await;
                                        break Err(error);
                                    }
                                }
                            }
                        }
                    };
                    let local_handle = check_local_scanner_handle(&disk);
                    let local_handle_ready = local_handle.is_ok();
                    let scan_result = local_handle.and(scan_result);
                    if let Err(error) = &scan_result && is_scanner_source_unavailable(error) {
                        // Discard the interrupted result. A replacement can resume
                        // from the last durable checkpoint after the cache lease is released.
                        if disk.is_local() {
                            drop(cache_guard);
                            drop(_local_admission);
                            drop(_active_guard);
                            drop(_permit);
                            let retry_available = local_recovery_attempts_clone.lock().await.insert(bucket.name.clone());
                            if retry_available
                                && wait_for_local_scanner_recovery(
                                    &store_clone_clone, &disk, &ctx_clone, &budget_clone,
                                ).await.is_some()
                                && requeue_bucket_work(&bucket_tx_clone, &bucket, &mut work_guard).await
                            {
                                increment_disk_bucket_scans_queued(
                                    &queued_disk_bucket_scans_clone, &pool_label_clone, &set_label_clone,
                                );
                            } else {
                                record_partial_dirty_bucket(&partial_dirty_buckets_clone, &bucket.name).await;
                            }
                            continue;
                        }
                        record_partial_dirty_bucket(&partial_dirty_buckets_clone, &bucket.name).await;
                        warn!(
                            target: "rustfs::scanner::io",
                            event = EVENT_SCANNER_DISK_BUCKET_STATE,
                            component = LOG_COMPONENT_SCANNER,
                            subsystem = LOG_SUBSYSTEM_IO,
                            state = "scan_source_unavailable",
                            bucket = %bucket.name,
                            disk = %disk.path().display(),
                            error = %error,
                            "Scanner retired disk worker with bucket coverage pending"
                        );
                        break;
                    }
                    if let Some(message) = checkpoint_retry.filter(|_| local_handle_ready) {
                        drop(cache_guard);
                        drop(_local_admission);
                        drop(_active_guard);
                        drop(_permit);
                        let attempt = {
                            let mut attempts = checkpoint_reload_attempts_clone.lock().await;
                            let attempt = attempts.entry(bucket.name.clone()).or_insert(0);
                            *attempt += 1;
                            *attempt
                        };
                        if attempt <= MAX_CHECKPOINT_RELOAD_ATTEMPTS
                            && requeue_bucket_work(&bucket_tx_clone, &bucket, &mut work_guard).await
                        {
                            increment_disk_bucket_scans_queued(
                                &queued_disk_bucket_scans_clone, &pool_label_clone, &set_label_clone,
                            );
                            debug!(
                                target: "rustfs::scanner::io",
                                event = EVENT_SCANNER_DISK_BUCKET_STATE,
                                component = LOG_COMPONENT_SCANNER,
                                subsystem = LOG_SUBSYSTEM_IO,
                                state = "checkpoint_retry_requeued",
                                bucket = %bucket.name,
                                pool = source.pool_index,
                                set = source.set_index,
                                cycle = want_cycle,
                                attempt,
                                max_attempts = MAX_CHECKPOINT_RELOAD_ATTEMPTS,
                                error = %message,
                                "Scanner requeued a bucket after a checkpoint persist retry"
                            );
                        } else {
                            checkpoint_reload_attempts_clone.lock().await.remove(&bucket.name);
                            record_failed_dirty_bucket(&failed_dirty_buckets_clone, &bucket.name).await;
                            warn!(
                                target: "rustfs::scanner::io",
                                event = EVENT_SCANNER_DISK_BUCKET_STATE,
                                component = LOG_COMPONENT_SCANNER,
                                subsystem = LOG_SUBSYSTEM_IO,
                                state = "checkpoint_retry_exhausted",
                                bucket = %bucket.name,
                                pool = source.pool_index,
                                set = source.set_index,
                                cycle = want_cycle,
                                attempt,
                                max_attempts = MAX_CHECKPOINT_RELOAD_ATTEMPTS,
                                error = %message,
                                "Scanner exhausted checkpoint reload attempts for a bucket"
                            );
                        }
                        continue;
                    }
                    checkpoint_reload_attempts_clone.lock().await.remove(&bucket.name);
                    if let Some(expected) = checkpoint_identity {
                        let current_identity = match scanner_bucket_checkpoint_identity(
                            &store_clone_clone,
                            &bucket.name,
                            expected_publication_epoch_clone,
                            tier_registry_generation,
                            scan_mode,
                        )
                        .await
                        {
                            Ok(identity) => identity,
                            Err(error) => {
                                record_failed_dirty_bucket(&failed_dirty_buckets_clone, &bucket.name).await;
                                warn!(
                                    target: "rustfs::scanner::io",
                                    event = EVENT_SCANNER_DISK_BUCKET_STATE,
                                    component = LOG_COMPONENT_SCANNER,
                                    subsystem = LOG_SUBSYSTEM_IO,
                                    state = "checkpoint_identity_unavailable",
                                    stage = "post_scan",
                                    bucket = %bucket.name,
                                    pool = source.pool_index,
                                    set = source.set_index,
                                    cycle = want_cycle,
                                    leader_epoch,
                                    error = %error,
                                    "Scanner could not verify the bucket identity before persistence"
                                );
                                continue;
                            }
                        };
                        if current_identity != Some(expected) {
                            record_failed_dirty_bucket(&failed_dirty_buckets_clone, &bucket.name).await;
                            warn!(
                                target: "rustfs::scanner::io",
                                event = EVENT_SCANNER_DISK_BUCKET_STATE,
                                component = LOG_COMPONENT_SCANNER,
                                subsystem = LOG_SUBSYSTEM_IO,
                                state = "checkpoint_identity_changed",
                                stage = "post_scan",
                                bucket = %bucket.name,
                                pool = source.pool_index,
                                set = source.set_index,
                                cycle = want_cycle,
                                leader_epoch,
                                "Scanner rejected the bucket result after an identity change"
                            );
                            continue;
                        }
                    }
                    if disk.is_local() && let Some(reason) = local_scanner_stop_reason(&store_clone_clone, &disk).await {
                        local_stop.stop(reason, &scan_ctx);
                    }
                    let scan_outcome = match scan_result {
                        Ok(scan_outcome) => scan_outcome,
                        Err(e) if bucket_budget.quantum_exhausted() || bucket_budget.source_turn_exhausted() => {
                            record_partial_dirty_bucket(&partial_dirty_buckets_clone, &bucket.name).await;
                            debug!(
                                target: "rustfs::scanner::io",
                                event = EVENT_SCANNER_DISK_BUCKET_STATE,
                                component = LOG_COMPONENT_SCANNER,
                                subsystem = LOG_SUBSYSTEM_IO,
                                bucket = %bucket.name,
                                state = "quantum_exhausted_without_progress",
                                error = %e,
                                "Scanner bucket quantum ended before durable progress"
                            );
                            continue;
                        }
                        Err(e) => {
                            record_failed_dirty_bucket(&failed_dirty_buckets_clone, &bucket.name).await;
                            if ctx_clone.is_cancelled() {
                                debug!(
                                    target: "rustfs::scanner::io",
                                    event = EVENT_SCANNER_DISK_BUCKET_STATE,
                                    component = LOG_COMPONENT_SCANNER,
                                    subsystem = LOG_SUBSYSTEM_IO,
                                    bucket = %bucket.name,
                                    state = "cancelled",
                                    error = %e,
                                    "Scanner disk bucket scan cancelled"
                                );
                            } else {
                                error!(
                                    target: "rustfs::scanner::io",
                                    event = EVENT_SCANNER_DISK_BUCKET_STATE,
                                    component = LOG_COMPONENT_SCANNER,
                                    subsystem = LOG_SUBSYSTEM_IO,
                                    bucket = %bucket.name,
                                    state = "scan_failed",
                                    error = %e,
                                    "Scanner disk bucket scan failed"
                                );
                            }

                            continue;
                        }
                    };

                    let scan_outcome = match scan_outcome {
                        ScannerDiskScanOutcome::Complete(mut cache) | ScannerDiskScanOutcome::Partial(mut cache)
                            if local_stop.reason().is_some() => {
                            retain_interrupted_local_cache(&mut cache);
                            ScannerDiskScanOutcome::Partial(cache)
                        }
                        other => other,
                    };

                    let (cache, partial) = match scan_outcome {
                        ScannerDiskScanOutcome::Complete(mut completed_cache) => {
                            let watch_invalidated = resumed_watch_sweep
                                && match (completed_cache.info.scan_usage_watch.as_ref(), bucket_usage_watch.as_ref()) {
                                    (Some(proof), _) => !match &watch_store {
                                        Some(store) => proof.verify_with_store(store).await,
                                        None => false,
                                    },
                                    (None, Some(_)) => true,
                                    (None, None) => false,
                                };
                            if watch_invalidated {
                                invalidate_completed_usage_watch_cache(&mut completed_cache, bucket_checkpoint_plan_digest);
                                (completed_cache, true)
                            } else {
                                // The sweep finished under its coverage plan; the
                                // complete cache is current under the reuse plan,
                                // while its coverage plan remains available until
                                // the coordinated aggregate is published.
                                if completed_cache.info.snapshot_complete {
                                    completed_cache.info.scan_plan_digest = Some(bucket_scan_plan_digest);
                                    completed_cache.info.scan_coverage_digest = Some(bucket_checkpoint_plan_digest);
                                }
                                (completed_cache, false)
                            }
                        }
                        ScannerDiskScanOutcome::Partial(partial_cache) => {
                            if partial_cache.info.scan_resource_deferred {
                                work_guard.mark_service_interrupted();
                            }
                            (partial_cache, true)
                        }
                        ScannerDiskScanOutcome::NamespaceNotFound(_) => {
                            if scanner_bucket_generation_is_retired(
                                &store_clone_clone,
                                &bucket.name,
                                checkpoint_identity.map(|identity| identity.bucket_incarnation),
                            ).await {
                                record_partial_dirty_bucket(&partial_dirty_buckets_clone, &bucket.name).await;
                                continue;
                            }
                            if requeue_bucket_work(&bucket_tx_clone, &bucket, &mut work_guard).await {
                                increment_disk_bucket_scans_queued(
                                    &queued_disk_bucket_scans_clone,
                                    &pool_label_clone,
                                    &set_label_clone,
                                );
                            } else {
                                record_failed_dirty_bucket(&failed_dirty_buckets_clone, &bucket.name).await;
                            }
                            debug!(
                                target: "rustfs::scanner::io",
                                event = EVENT_SCANNER_DISK_BUCKET_STATE,
                                component = LOG_COMPONENT_SCANNER,
                                subsystem = LOG_SUBSYSTEM_IO,
                                bucket = %bucket.name,
                                state = "local_namespace_missing_requeued",
                                "Scanner requeued a bucket missing from this local disk"
                            );
                            break;
                        }
                    };
                    if check_local_scanner_handle(&disk).is_err() {
                        record_partial_dirty_bucket(&partial_dirty_buckets_clone, &bucket.name).await;
                        break;
                    }
                    let cache = Arc::new(cache);
                    if partial {
                        let done_save = Metrics::time(Metric::SaveUsage);
                        let shutdown_checkpoint_save = owner_ctx_clone.is_cancelled()
                            && !cache_guard.is_lock_lost()
                            && cache.has_scan_position()
                            && (!resumed_watch_sweep || cache.durable_scan_progress().advanced_from(&scan_position_before));
                        let partial_saved = if cache_guard.is_lock_lost()
                            || (owner_ctx_clone.is_cancelled() && !shutdown_checkpoint_save)
                        {
                            false
                        } else {
                            let save_fut = pace_scanner_cache_save_for_foreground(
                                &owner_ctx_clone,
                                cache.save_final_checkpoint_for_epoch(
                                    store_clone_clone.clone(),
                                    cache_name.as_str(),
                                    &revisions,
                                    expected_publication_epoch_clone,
                                    CancellationToken::new(),
                                ),
                            );
                            let save_result = if shutdown_checkpoint_save {
                                match tokio::time::timeout_at(bucket_budget.shutdown_deadline(), save_fut).await {
                                    Ok(result) => result,
                                    Err(_) => Err(StorageError::other(
                                        "scanner partial bucket cache save timed out during shutdown",
                                    )),
                                }
                            } else {
                                save_fut.await
                            };
                            match save_result {
                                Ok(_) => true,
                                Err(e) => {
                                    if rejected_save_bucket_is_gone(
                                        &store_clone_clone,
                                        &bucket.name,
                                        &cache,
                                        checkpoint_identity.map(|identity| identity.bucket_incarnation),
                                        &e,
                                    ).await {
                                        done_save();
                                        record_partial_dirty_bucket(&partial_dirty_buckets_clone, &bucket.name).await;
                                        continue;
                                    }
                                    error!(
                                        target: "rustfs::scanner::io",
                                        event = EVENT_SCANNER_CACHE_PERSIST_STATE,
                                        component = LOG_COMPONENT_SCANNER,
                                        subsystem = LOG_SUBSYSTEM_IO,
                                        bucket = %bucket.name,
                                        cache_name = %cache_name,
                                        state = "partial_save_failed",
                                        error = %e,
                                        "Scanner partial bucket cache save failed"
                                    );
                                    false
                                }
                            }
                        };
                        done_save();
                        if check_local_scanner_handle(&disk).is_err() {
                            record_partial_dirty_bucket(&partial_dirty_buckets_clone, &bucket.name).await;
                            break;
                        }
                        let partial_progress_proven = partial_saved
                            && !cache_guard.is_lock_lost()
                            && !owner_ctx_clone.is_cancelled()
                            && scanner_publication_admission_for_epoch(store_clone_clone.clone(), expected_publication_epoch_clone)
                                .await.is_some()
                            && match checkpoint_identity {
                                Some(expected) => scanner_bucket_checkpoint_identity(
                                    &store_clone_clone, &bucket.name, expected_publication_epoch_clone,
                                    tier_registry_generation, scan_mode,
                                ).await.is_ok_and(|current| current == Some(expected)),
                                None => false,
                            };
                        if !partial_saved {
                            record_failed_dirty_bucket(&failed_dirty_buckets_clone, &bucket.name).await;
                        }
                        if partial_saved {
                            log_saved_partial_bucket_cache(&cache, &cache_name);
                            if let Some(observation) = cache.completed_bucket_observation() {
                                if current_cycle_observation_excuses_failure_debt(
                                    Some(observation),
                                    cache.info.scan_observation_recorded_this_turn,
                                    leader_epoch,
                                    want_cycle,
                                ) {
                                    work_guard.mark_service_interrupted();
                                }
                                if cache.info.scan_observation_recorded_this_turn {
                                    record_completed_usage_watch(
                                        &usage_watch_completions_clone,
                                        source,
                                        &bucket.name,
                                        cache.info.scan_usage_watch.as_ref().or(bucket_usage_watch.as_ref()),
                                    )
                                    .await;
                                }
                                bucket_observations_clone.lock().await.insert(bucket.name.clone(), observation.clone());
                            }
                        }
                        let advanced = partial_progress_proven && cache.durable_scan_progress().advanced_from(&scan_position_before);
                        if advanced {
                            bucket_budget.record_durable_turn_progress();
                        }
                        if local_stop.reason().is_some() {
                            // Recovery is independent of durable forward progress, but
                            // cannot retry an unsaved result or renew its own cache lease.
                            drop(cache_guard);
                            drop(_local_admission);
                            drop(_active_guard);
                            drop(_permit);
                            let retry_available = {
                                local_recovery_attempts_clone.lock().await.insert(bucket.name.clone())
                            };
                            if partial_progress_proven
                                && retry_available
                                && wait_for_local_scanner_recovery(
                                    &store_clone_clone, &disk, &ctx_clone, &budget_clone,
                                ).await.is_some()
                                && requeue_bucket_work(&bucket_tx_clone, &bucket, &mut work_guard).await
                            {
                                increment_disk_bucket_scans_queued(
                                    &queued_disk_bucket_scans_clone, &pool_label_clone, &set_label_clone,
                                );
                            } else {
                                record_partial_dirty_bucket(&partial_dirty_buckets_clone, &bucket.name).await;
                            }
                            continue;
                        }
                        // Only saved forward motion earns another turn in this
                        // cycle; otherwise the bucket waits for the next one.
                        if advanced
                            && bucket_budget.quantum_exhausted()
                            && requeue_bucket_work(&bucket_tx_clone, &bucket, &mut work_guard).await
                        {
                            increment_disk_bucket_scans_queued(
                                &queued_disk_bucket_scans_clone,
                                &pool_label_clone,
                                &set_label_clone,
                            );
                            continue;
                        }
                        record_partial_dirty_bucket(&partial_dirty_buckets_clone, &bucket.name).await;

                        continue;
                    }
                    debug!(
                        target: "rustfs::scanner::io",
                        event = EVENT_SCANNER_DISK_BUCKET_STATE,
                        component = LOG_COMPONENT_SCANNER,
                        subsystem = LOG_SUBSYSTEM_IO,
                        bucket = %bucket.name,
                        cache_name = %cache.info.name,
                        state = "scan_completed",
                        "Scanner disk bucket scan completed"
                    );

                    if owner_ctx_clone.is_cancelled() {
                        break;
                    }

                    if cache_guard.is_lock_lost() {
                        record_failed_dirty_bucket(&failed_dirty_buckets_clone, &bucket.name).await;
                        error!(
                            target: "rustfs::scanner::io",
                            event = EVENT_SCANNER_CACHE_PERSIST_STATE,
                            component = LOG_COMPONENT_SCANNER,
                            subsystem = LOG_SUBSYSTEM_IO,
                            bucket = %bucket.name,
                            cache_name = %cache_name,
                            state = "lock_lost",
                            "Scanner bucket cache save skipped after lock loss"
                        );
                        continue;
                    }

                    let done_save = Metrics::time(Metric::SaveUsage);
                    if let Err(e) = pace_scanner_cache_save_for_foreground(
                        &owner_ctx_clone,
                        cache.save_final_checkpoint_for_epoch(
                            store_clone_clone.clone(),
                            &cache_name,
                            &revisions,
                            expected_publication_epoch_clone,
                            CancellationToken::new(),
                        ),
                    )
                    .await
                    {
                        let gone = rejected_save_bucket_is_gone(
                            &store_clone_clone,
                            &bucket.name,
                            &cache,
                            checkpoint_identity.map(|identity| identity.bucket_incarnation),
                            &e,
                        ).await;
                        if !bucket_deletion_rejected_save(&e, gone) {
                            done_save();
                            if gone {
                                record_partial_dirty_bucket(&partial_dirty_buckets_clone, &bucket.name).await;
                                continue;
                            }
                            record_failed_dirty_bucket(&failed_dirty_buckets_clone, &bucket.name).await;
                            error!(
                                target: "rustfs::scanner::io",
                                event = EVENT_SCANNER_CACHE_PERSIST_STATE,
                                component = LOG_COMPONENT_SCANNER,
                                subsystem = LOG_SUBSYSTEM_IO,
                                bucket = %bucket.name,
                                cache_name = %cache_name,
                                state = "save_failed",
                                error = %e,
                                "Scanner bucket cache save failed"
                            );
                            continue;
                        }
                    }
                    done_save();

                    if cache_guard.is_lock_lost() {
                        record_failed_dirty_bucket(&failed_dirty_buckets_clone, &bucket.name).await;
                        error!(
                            target: "rustfs::scanner::io",
                            event = EVENT_SCANNER_CACHE_PERSIST_STATE,
                            component = LOG_COMPONENT_SCANNER,
                            subsystem = LOG_SUBSYSTEM_IO,
                            bucket = %bucket.name,
                            cache_name = %cache_name,
                            state = "lock_lost_after_save",
                            "Scanner bucket cache root publish skipped after lock loss"
                        );
                        continue;
                    }

                    if scanner_publication_admission_for_epoch(store_clone_clone.clone(), expected_publication_epoch_clone)
                        .await
                        .is_none()
                    {
                        record_failed_dirty_bucket(&failed_dirty_buckets_clone, &bucket.name).await;
                        error!(
                            target: "rustfs::scanner::io",
                            event = EVENT_SCANNER_CACHE_PERSIST_STATE,
                            component = LOG_COMPONENT_SCANNER,
                            subsystem = LOG_SUBSYSTEM_IO,
                            bucket = %bucket.name,
                            cache_name = %cache_name,
                            state = "publication_epoch_changed_after_save",
                            "Scanner bucket cache root publish skipped after movement epoch change"
                        );
                        continue;
                    }

                    if owner_ctx_clone.is_cancelled() {
                        break;
                    }

                    if check_local_scanner_handle(&disk).is_err() {
                        record_partial_dirty_bucket(&partial_dirty_buckets_clone, &bucket.name).await;
                        break;
                    }
                    bucket_budget.record_durable_turn_progress();
                    record_completed_usage_watch(&usage_watch_completions_clone, source, &bucket.name, bucket_usage_watch.as_ref()).await;
                    debug!(
                        target: "rustfs::scanner::io",
                        event = EVENT_SCANNER_DATA_USAGE_STREAM,
                        component = LOG_COMPONENT_SCANNER,
                        subsystem = LOG_SUBSYSTEM_IO,
                        bucket = %bucket.name,
                        cache_name = %cache.info.name,
                        state = "send_root_entry",
                        "Scanner root entry publish started"
                    );

                    if let Err(e) =
                        send_cache_root_entry_info(&bucket_result_tx_clone, &cache, &pending_maintenance_work_clone).await
                    {
                        record_failed_dirty_bucket(&failed_dirty_buckets_clone, &bucket.name).await;
                        error!(
                            target: "rustfs::scanner::io",
                            event = EVENT_SCANNER_DATA_USAGE_STREAM,
                            component = LOG_COMPONENT_SCANNER,
                            subsystem = LOG_SUBSYSTEM_IO,
                            bucket = %bucket.name,
                            state = "send_root_failed",
                            error = %e,
                            "Scanner root entry publish failed"
                        );
                    }
                }
            })));
        }
        drop(bucket_tx);
        drop(bucket_result_tx);

        let mut first_join_err = None;
        for join_result in join_all(futs).await {
            if let Err(err) = join_result {
                error!(
                    target: "rustfs::scanner::io",
                    event = EVENT_SCANNER_DISK_BUCKET_STATE,
                    component = LOG_COMPONENT_SCANNER,
                    subsystem = LOG_SUBSYSTEM_IO,
                    pool = self.pool_index,
                    set = self.set_index,
                    state = "disk_bucket_task_join_failed",
                    error = %err,
                    "Scanner disk bucket task join failed"
                );
                record_set_scan_failure(&mut first_join_err, scanner_task_join_error("scanner disk bucket", err));
            }
        }
        let source_turn_ended = budget.source_turn_exhausted();
        let unprocessed_buckets = mark_unprocessed_bucket_work_failed(
            bucket_rx_mutex.as_ref(),
            &remaining_bucket_work,
            &bucket_work_complete,
            if source_turn_ended {
                &bucket_failures.partial
            } else {
                &bucket_failures.hard
            },
        )
        .await;
        if unprocessed_buckets > 0 && !source_turn_ended {
            warn!(
                target: "rustfs::scanner::io",
                event = EVENT_SCANNER_SET_STATE,
                component = LOG_COMPONENT_SCANNER,
                subsystem = LOG_SUBSYSTEM_IO,
                pool = self.pool_index,
                set = self.set_index,
                unprocessed_buckets,
                state = "workers_exhausted",
                "Scanner marked queued bucket work failed after all disk workers exited"
            );
        }
        record_disk_scan_concurrency_limit(&pool_label, &set_label, 0);
        record_disk_bucket_scans_queued(0, &pool_label, &set_label);
        record_disk_bucket_scans_active(0, &pool_label, &set_label);

        let (mut cache, mut completed_buckets) = collect_bucket_results_fut
            .await
            .map_err(|err| scanner_task_join_error("scanner bucket result collector", err))?;
        completed_buckets.extend(previous_completed);
        {
            // These sets belong to this physical source. Completing its later
            // turn cannot erase a different source's pending responsibility.
            let mut partial = bucket_failures.partial.lock().await;
            partial.retain(|bucket| !completed_buckets.contains(bucket));
        }
        {
            let mut carried = bucket_failures.partial_carried.lock().await;
            carried.retain(|bucket| !completed_buckets.contains(bucket));
        }
        cache.info.scan_bucket_observations = bucket_observations.lock().await.clone();
        for bucket in &completed_buckets {
            cache.info.scan_bucket_observations.remove(bucket);
        }

        if let Some(err) = first_join_err {
            return Err(err);
        }
        // A new turn under this same frozen registry cannot certify the missing root.
        let registry_changed = !bucket_failures.registry_replan.lock().await.mismatched_buckets.is_empty();
        let service_ledger = {
            let failed = bucket_failures.hard.lock().await;
            let partial = bucket_failures.partial.lock().await;
            service_round.settle(&completed_buckets, &failed, &partial)
        };
        if let Some(ledger) = &service_ledger {
            record_bucket_failure_debt(source, want_cycle, ledger);
        }
        let will_continue = !registry_changed
            && source_turn_ended
            && budget.can_requeue_source_turn()
            && !owner_ctx.is_cancelled()
            && completed_buckets.len() < buckets.len();

        // Record only actual worker completions, before adding carried values.
        // The root's cold entries cannot certify a newly observed peer tuple.
        if let Some(completions) = bucket_completions {
            let completed_incarnations = completed_buckets
                .iter()
                .filter_map(|bucket| {
                    current_bucket_incarnations
                        .as_ref()?
                        .get(bucket)
                        .filter(|incarnation| !incarnation.is_nil())
                        .map(|incarnation| (bucket.clone(), *incarnation))
                })
                .collect();
            completions.lock().await.insert(source, completed_incarnations);
        }

        if will_continue {
            let completed_count = completed_buckets.len();
            cache.info.scan_bucket_service = service_ledger.or(persisted_bucket_service);
            let continuation = Some(ScannerSourceTurnContinuation {
                cache,
                completed_buckets,
            });
            debug!(
                target: "rustfs::scanner::io",
                event = EVENT_SCANNER_DISK_BUCKET_STATE,
                component = LOG_COMPONENT_SCANNER,
                subsystem = LOG_SUBSYSTEM_IO,
                state = "set_source_turn_continuing",
                pool = source.pool_index,
                set = source.set_index,
                cycle = want_cycle,
                completed_buckets = completed_count,
                total_buckets = buckets.len(),
                "Scanner source turn yielded with continuation; deferring set snapshot publish"
            );
            return Ok(ScannerSourceTurnReceipt { continuation });
        }

        let carried_buckets = carry_partial_bucket_values(
            &mut cache,
            &old_cache,
            old_cache_certified,
            &buckets,
            &completed_buckets,
            &bucket_failures,
            current_bucket_incarnations.as_ref(),
        )
        .await;
        if !carried_buckets.is_empty() {
            debug!(
                target: "rustfs::scanner::io",
                event = EVENT_SCANNER_SET_STATE,
                component = LOG_COMPONENT_SCANNER,
                subsystem = LOG_SUBSYSTEM_IO,
                state = "partial_buckets_carried",
                pool = source.pool_index,
                set = source.set_index,
                cycle = want_cycle,
                carried_buckets = carried_buckets.len(),
                first_carried_bucket = carried_buckets.iter().min(),
                "Scanner set published the last certified value for buckets whose walk stopped early"
            );
            bucket_failures
                .partial_carried
                .lock()
                .await
                .extend(carried_buckets.iter().cloned());
        }
        let completed_count = completed_buckets.len();
        let covered_count = completed_count.saturating_add(carried_buckets.len());
        let coverage_complete =
            !registry_changed && should_publish_completed_snapshot(covered_count, buckets.len(), owner_ctx.is_cancelled());
        if coverage_complete {
            // A carried bucket was not walked to its end, so this set cannot
            // prove the producer window that prefix-level reuse would need.
            let completed_segment_invalidation_proof = if carried_buckets.is_empty() {
                scanner_completed_set_segment_invalidation_proof(&segment_invalidation_proof, cold_zero_walk_reuse_candidate)
            } else {
                None
            };
            cache.info.next_cycle = want_cycle;
            cache.info.last_update.get_or_insert_with(SystemTime::now);
            cache.info.snapshot_complete = true;
            let carried_execution = super::cache::scanner_carried_execution_digest(execution_digest, &carried_buckets);
            let replication_execution = super::cache::scanner_replication_execution_digest(carried_execution, &cache);
            cache.info.scan_execution_digest = Some(replication_execution);
            cache.info.segment_invalidation_proof = completed_segment_invalidation_proof;
            cache.info.lkg_snapshot_complete = false;
            cache.info.lkg_next_cycle = None;
            cache.info.lkg_last_update = None;
            cache.info.lkg_leader_epoch = None;
            cache.info.lkg_scan_plan_digest = None;
            if cold_zero_walk_reuse_candidate {
                cold_zero_walk_reuse_observed.store(true, Ordering::Release);
            }
            cache.info.scan_bucket_service = service_ledger.or(persisted_bucket_service);
            let _ = pace_scanner_cache_save_for_foreground(
                &owner_ctx,
                persist_and_publish_cache_snapshot(
                    self.clone(),
                    &updates,
                    cache,
                    initial_revisions.as_ref(),
                    cache_cycle_floor.as_ref(),
                    expected_publication_epoch,
                ),
            )
            .await;
        } else {
            let mut incomplete_scope = cache;
            incomplete_scope.info.name = DATA_USAGE_ROOT.to_string();
            incomplete_scope.info.next_cycle = want_cycle;
            incomplete_scope.info.last_update = None;
            incomplete_scope.info.leader_epoch = leader_epoch;
            incomplete_scope.info.tier_registry_generation = Some(tier_registry_generation);
            incomplete_scope.info.source = Some(source);
            incomplete_scope.info.snapshot_complete = false;
            incomplete_scope.info.segment_invalidation_proof = None;
            incomplete_scope.info.scan_plan_digest = Some(scan_plan_digest);
            incomplete_scope.info.cache_key_format = DATA_USAGE_CACHE_KEY_FORMAT;
            if let Err(e) = updates.send(incomplete_scope).await {
                error!(
                    target: "rustfs::scanner::io",
                    event = EVENT_SCANNER_CACHE_PERSIST_STATE,
                    component = LOG_COMPONENT_SCANNER,
                    subsystem = LOG_SUBSYSTEM_IO,
                    pool = self.pool_index,
                    set = self.set_index,
                    state = "incomplete_scope_publish_failed",
                    error = %e,
                    "Scanner incomplete set scope publish failed"
                );
            } else {
                let partial = bucket_failures.partial.lock().await;
                let mut replan = bucket_failures.registry_replan.lock().await;
                replan.gaps_accounted = buckets.iter().all(|bucket| {
                    completed_buckets.contains(&bucket.name)
                        || partial.contains(&bucket.name)
                        || replan.mismatched_buckets.contains(&bucket.name)
                });
            }
            debug!(
                target: "rustfs::scanner::io",
                event = EVENT_SCANNER_CACHE_PERSIST_STATE,
                component = LOG_COMPONENT_SCANNER,
                subsystem = LOG_SUBSYSTEM_IO,
                state = "set_cache_publish_skipped",
                pool = source.pool_index,
                set = source.set_index,
                cycle = want_cycle,
                leader_epoch,
                completed_buckets = completed_count,
                carried_buckets = carried_buckets.len(),
                total_buckets = buckets.len(),
                first_incomplete_bucket = buckets
                    .iter()
                    .map(|bucket| bucket.name.as_str())
                    .filter(|bucket| !completed_buckets.contains(*bucket) && !carried_buckets.iter().any(|carried| carried == bucket))
                    .min(),
                unprocessed_buckets,
                budget_elapsed = budget.budget_elapsed(),
                cancelled = ctx.is_cancelled(),
                "Scanner set cache publish skipped because cycle did not complete cleanly"
            );
            // Publish the scope first: a contended cache lock must not delay it.
            // A stopped owner leaves the set cache untouched; only a budget stop
            // or a finished incomplete cycle hands its order to the next one.
            if let Some(ledger) = service_ledger.filter(|_| !ctx.is_cancelled() || budget.budget_elapsed()) {
                persist_scanner_service_ledger(
                    self.clone(),
                    source,
                    ledger,
                    want_cycle,
                    leader_epoch,
                    expected_publication_epoch,
                )
                .await;
            }
        }

        debug!(
            target: "rustfs::scanner::io",
            event = EVENT_SCANNER_DISK_BUCKET_STATE,
            component = LOG_COMPONENT_SCANNER,
            subsystem = LOG_SUBSYSTEM_IO,
            state = "set_scan_completed",
            pool = source.pool_index,
            set = source.set_index,
            cycle = want_cycle,
            completed_buckets = completed_count,
            total_buckets = buckets.len(),
            coverage_complete,
            "Scanner set workers finished"
        );

        Ok(ScannerSourceTurnReceipt { continuation: None })
    }
}
