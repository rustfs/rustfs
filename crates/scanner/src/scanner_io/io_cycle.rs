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
/// ScannerIO/ScannerIOCycle implementations for ECStore: bucket planning and per-set fan-out.
use super::*;
use futures::{StreamExt, stream::FuturesUnordered};
use std::collections::VecDeque;

async fn begin_cycle_site_replication_audit(buckets: &[BucketInfo], ctx: &CancellationToken) -> bool {
    if crate::resolve_scanner_object_store_handle().is_none() || buckets.is_empty() || ctx.is_cancelled() {
        return false;
    }

    global_metrics().record_scanner_source_checked(rustfs_scanner_metrics::metrics::ScannerWorkSource::SiteReplication, 1);
    for bucket in buckets {
        if ctx.is_cancelled() {
            return false;
        }
        if let Ok((cfg, _)) =
            crate::storage_api::ecstore_with_background_disk_io(ctx.clone(), get_replication_config(&bucket.name)).await
        {
            let repl = ReplicationConfig::new(Some(cfg), None);
            if repl.has_site_replication_targets() {
                break;
            }
        }
    }
    !ctx.is_cancelled()
}

#[derive(Clone, Copy)]
struct CollectorSlotSample<'a> {
    index: usize,
    expected: DataUsageCacheSource,
    observed: bool,
    snapshot: &'a DataUsageCache,
}

#[derive(Default)]
struct CollectorSlotSummary<'a> {
    observed: usize,
    unobserved: usize,
    incomplete: usize,
    missing_last_update: usize,
    missing_source: usize,
    source_mismatch: usize,
    cycle_mismatch: usize,
    epoch_mismatch: usize,
    missing_plan: usize,
    plan_mismatch: usize,
    anomalous: usize,
    sample: Option<CollectorSlotSample<'a>>,
    source_difference_sample: Option<CollectorSlotSample<'a>>,
}

impl CollectorSlotSummary<'_> {
    /// Select one observed blocker. A source emitted in a different slot is valid when the set of sources matches.
    fn partial_stage(
        &self,
        bucket_plan_complete: bool,
        bucket_scan_status: ScannerBucketScanStatus,
        dirty_usage_status: DirtyUsageSnapshotStatus,
        scan_scope_matches: bool,
        candidate_rejection: Option<rustfs_scanner_metrics::usage_candidate::ScannerUsageCandidateOutcome>,
    ) -> &'static str {
        if !bucket_plan_complete {
            "inventory_incomplete"
        } else if self.unobserved > 0 {
            "source_result_missing"
        } else if bucket_scan_status == ScannerBucketScanStatus::Failed {
            "bucket_worker_failed"
        } else if bucket_scan_status == ScannerBucketScanStatus::NamespaceNotFound {
            "bucket_namespace_not_found"
        } else if bucket_scan_status == ScannerBucketScanStatus::Partial {
            "bucket_walk_incomplete"
        } else if dirty_usage_status == DirtyUsageSnapshotStatus::Unverified {
            "dirty_generation_unverified"
        } else if self.missing_source > 0 {
            "missing_source"
        } else if self.cycle_mismatch > 0 {
            "source_cycle_mismatch"
        } else if self.epoch_mismatch > 0 {
            "source_epoch_mismatch"
        } else if self.missing_plan > 0 || self.plan_mismatch > 0 {
            "source_plan_mismatch"
        } else if !scan_scope_matches {
            "source_membership"
        } else if self.incomplete > 0 {
            "source_snapshot_incomplete"
        } else if self.missing_last_update > 0 {
            "missing_last_update"
        } else {
            candidate_rejection.map_or("root_coverage_incomplete", |outcome| outcome.as_label())
        }
    }
}

fn summarize_collector_slots<'a>(
    slots: impl IntoIterator<Item = (usize, DataUsageCacheSource, bool, &'a DataUsageCache)>,
    cycle: u64,
    leader_epoch: u64,
    plan: DataUsageScanPlanDigest,
) -> CollectorSlotSummary<'a> {
    let mut summary = CollectorSlotSummary::default();
    for (index, expected, observed, snapshot) in slots {
        let mut anomalous = !observed;
        if observed {
            summary.observed += 1;
            let info = &snapshot.info;
            let incomplete = !info.snapshot_complete;
            let missing_last_update = info.last_update.is_none();
            let missing_source = info.source.is_none();
            let source_mismatch = info.source.is_some_and(|source| source != expected);
            let cycle_mismatch = info.next_cycle != cycle;
            let epoch_mismatch = info.leader_epoch != leader_epoch;
            let missing_plan = info.scan_plan_digest.is_none();
            let plan_mismatch = info.scan_plan_digest.is_some_and(|actual| actual != plan);
            summary.incomplete += usize::from(incomplete);
            summary.missing_last_update += usize::from(missing_last_update);
            summary.missing_source += usize::from(missing_source);
            summary.source_mismatch += usize::from(source_mismatch);
            summary.cycle_mismatch += usize::from(cycle_mismatch);
            summary.epoch_mismatch += usize::from(epoch_mismatch);
            summary.missing_plan += usize::from(missing_plan);
            summary.plan_mismatch += usize::from(plan_mismatch);
            if source_mismatch {
                let sample_key = (expected.pool_index, expected.set_index, index);
                if summary
                    .source_difference_sample
                    .is_none_or(|sample| sample_key < (sample.expected.pool_index, sample.expected.set_index, sample.index))
                {
                    summary.source_difference_sample = Some(CollectorSlotSample {
                        index,
                        expected,
                        observed,
                        snapshot,
                    });
                }
            }
            anomalous = incomplete
                || missing_last_update
                || missing_source
                || cycle_mismatch
                || epoch_mismatch
                || missing_plan
                || plan_mismatch;
        } else {
            summary.unobserved += 1;
        }
        if anomalous {
            summary.anomalous += 1;
            let sample_key = (expected.pool_index, expected.set_index, index);
            if summary
                .sample
                .is_none_or(|sample| sample_key < (sample.expected.pool_index, sample.expected.set_index, sample.index))
            {
                summary.sample = Some(CollectorSlotSample {
                    index,
                    expected,
                    observed,
                    snapshot,
                });
            }
        }
    }
    summary
}

#[async_trait::async_trait]
impl ScannerIO for ECStore {
    async fn nsscanner(
        &self,
        ctx: CancellationToken,
        budget: Arc<ScannerCycleBudget>,
        updates: mpsc::Sender<DataUsageInfo>,
        want_cycle: u64,
        scan_mode: HealScanMode,
    ) -> Result<()> {
        // This public path can prove delivery to the receiver, but not that
        // the receiver persisted the update. Keep dirty usage pending unless
        // the main scanner confirms durability through nsscanner_with_status.
        let leader_epoch = crate::scanner::current_scanner_leader_epoch()
            .await
            .map_err(|err| StorageError::other(format!("failed to resolve scanner leader epoch: {err}")))?;
        ScannerIOCycle::nsscanner_with_status(self, ctx, budget, updates, want_cycle, leader_epoch, scan_mode).await?;
        Ok(())
    }
}

#[async_trait::async_trait]
impl ScannerIOCycle for ECStore {
    #[tracing::instrument(level = "trace", skip(self, budget, updates))]
    async fn nsscanner_with_status(
        &self,
        ctx: CancellationToken,
        budget: Arc<ScannerCycleBudget>,
        updates: mpsc::Sender<DataUsageInfo>,
        want_cycle: u64,
        leader_epoch: u64,
        scan_mode: HealScanMode,
    ) -> Result<ScannerCycleResult> {
        nsscanner_with_storage_status(self, ctx, budget, updates, want_cycle, leader_epoch, scan_mode).await
    }
}

pub(crate) async fn nsscanner_with_storage_status<S>(
    store: &S,
    ctx: CancellationToken,
    budget: Arc<ScannerCycleBudget>,
    updates: mpsc::Sender<DataUsageInfo>,
    want_cycle: u64,
    leader_epoch: u64,
    scan_mode: HealScanMode,
) -> Result<ScannerCycleResult>
where
    S: ScannerStorage,
{
    let request = ScannerCycleRequest {
        owner_ctx: ctx.clone(),
        ctx,
        budget,
        updates,
        want_cycle,
        leader_epoch,
        scan_mode,
        scan_scope: ScannerBucketScanScope::default(),
        persisted_usage_baseline: None,
        completed_bucket_baseline: Ok(None),
        observed_usage_candidate: None,
        requires_full_scan: true,
        service_cohort: None,
        #[cfg(test)]
        resolved_scope_observer: None,
        #[cfg(test)]
        post_walk_hook: None,
        #[cfg(test)]
        post_walk_gate: None,
        #[cfg(test)]
        peer_observations: None,
    };
    nsscanner_with_storage_status_scoped(store, request).await
}

pub(crate) struct ScannerCycleRequest {
    /// Control ownership survives a walk budget stop; external cancellation still wins.
    pub(crate) owner_ctx: CancellationToken,
    pub(crate) ctx: CancellationToken,
    pub(crate) budget: Arc<ScannerCycleBudget>,
    pub(crate) updates: mpsc::Sender<DataUsageInfo>,
    pub(crate) want_cycle: u64,
    pub(crate) leader_epoch: u64,
    pub(crate) scan_mode: HealScanMode,
    pub(crate) scan_scope: ScannerBucketScanScope,
    pub(crate) persisted_usage_baseline: Option<Bytes>,
    /// A failed sidecar read must not be mistaken for absence of complete history.
    pub(crate) completed_bucket_baseline: std::result::Result<Option<Bytes>, ()>,
    pub(crate) observed_usage_candidate: Option<Bytes>,
    /// Scheduled maintenance must visit clean buckets even with a valid dirty scope.
    pub(crate) requires_full_scan: bool,
    pub(crate) service_cohort: Option<Arc<StdMutex<ScannerServiceCohort>>>,
    #[cfg(test)]
    pub(crate) resolved_scope_observer: Option<tokio::sync::oneshot::Sender<ScannerBucketScanScope>>,
    /// Holds the post-walk guardrail probe until the test releases it, so a
    /// write issued after `resolved_scope_observer` fired is ordered before
    /// certification regardless of how fast the walk finishes.
    #[cfg(test)]
    pub(crate) post_walk_hook: Option<Box<dyn FnOnce() + Send>>,
    #[cfg(test)]
    pub(crate) post_walk_gate: Option<tokio::sync::oneshot::Receiver<()>>,
    #[cfg(test)]
    pub(crate) peer_observations: Option<ScannerCyclePeerObservations>,
}

fn current_source_layouts<S: ScannerStorage>(
    store: &S,
    expected: &HashSet<DataUsageCacheSource>,
) -> Option<Vec<rustfs_data_usage::CertifiedBucketsSource>> {
    let mut layouts = Vec::new();
    for set in store.all_set_disks() {
        if !expected.contains(&DataUsageCacheSource::new(set.pool_index, set.set_index)) {
            return None;
        }
        let disks = set.format.erasure.sets.get(set.set_index)?;
        if set.format.id.is_nil() || disks.is_empty() || disks.iter().any(uuid::Uuid::is_nil) {
            return None;
        }
        let mut digest = Sha256::new();
        digest.update(set.format.id.as_bytes());
        for disk in disks {
            digest.update(disk.as_bytes());
        }
        layouts.push(rustfs_data_usage::CertifiedBucketsSource {
            pool_index: u64::try_from(set.pool_index).ok()?,
            set_index: u64::try_from(set.set_index).ok()?,
            layout: digest.finalize().into(),
        });
    }
    layouts.sort_by_key(|source| (source.pool_index, source.set_index));
    (layouts.len() == expected.len()).then_some(layouts)
}

fn completed_bucket_history(
    primary: Option<&Bytes>,
    sidecar: std::result::Result<Option<Bytes>, ()>,
    movement: Option<u64>,
    layouts: Option<&[rustfs_data_usage::CertifiedBucketsSource]>,
) -> Result<DataUsageInfo> {
    let mut history = match primary {
        Some(bytes) => {
            serde_json::from_slice::<DataUsageInfo>(bytes).map_err(|_| Error::other("invalid completed usage baseline"))?
        }
        None => DataUsageInfo::default(),
    };
    if !history.is_completed_usage_baseline() {
        // An observed or malformed primary cannot donate old certificates to a
        // newly authoritative root. Keep the private marker only for a valid bootstrap.
        if !history.has_usage_bootstrap_marker_shape() {
            history = DataUsageInfo::default();
        }
    } else if let Some(measured_at) = history.last_update {
        let certification = rustfs_data_usage::BucketUsageCertification {
            epoch: history.scanner_epoch.unwrap_or_default(),
            cycle: history.scanner_cycle.unwrap_or_default(),
            certified_at: measured_at,
        };
        // A validated legacy complete root already supplies measurement
        // provenance. Adoption retains that root's time, never this scan's time.
        for usage in history.buckets_usage.values_mut() {
            if usage.usage_certification.is_none()
                && usage.usage_value_state.is_none()
                && usage
                    .bucket_incarnation
                    .as_deref()
                    .is_some_and(|id| uuid::Uuid::parse_str(id).is_ok_and(|id| !id.is_nil()))
            {
                usage.certify(certification);
            }
        }
    }
    let bytes = sidecar.map_err(|()| Error::other("completed bucket history is unavailable"))?;
    if let Some(bytes) = bytes {
        let sidecar: DataUsageInfo =
            serde_json::from_slice(&bytes).map_err(|_| Error::other("invalid completed bucket history"))?;
        if !sidecar.is_certified_buckets_snapshot() {
            return Err(Error::other("unsupported completed bucket history"));
        }
        if sidecar.certified_buckets_match_baseline(&history) {
            let scope = sidecar
                .usage_snapshot_certified_buckets
                .as_ref()
                .ok_or_else(|| Error::other("missing bucket history scope"))?;
            let movement = movement.ok_or_else(|| Error::other("bucket history movement is unavailable"))?;
            let layouts = layouts.ok_or_else(|| Error::other("bucket history layout is unavailable"))?;
            if scope.movement_generation == movement && scope.sources == layouts {
                for (bucket, usage) in sidecar.buckets_usage {
                    let replace = history.buckets_usage.get(&bucket).is_none_or(|previous| {
                        match (usage.usage_certification, previous.usage_certification) {
                            (Some(next), Some(old)) => {
                                (next.epoch, next.cycle, next.certified_at) > (old.epoch, old.cycle, old.certified_at)
                            }
                            (Some(_), None) => true,
                            _ => false,
                        }
                    });
                    if replace {
                        history.buckets_usage.insert(bucket, usage);
                    }
                }
            }
        }
    }
    Ok(history)
}

#[cfg(test)]
#[derive(Clone)]
pub(crate) struct ScannerCyclePeerObservations {
    pub(crate) activity: Arc<dyn Fn() -> crate::scanner::ScannerActivitySnapshot + Send + Sync>,
    pub(crate) dirty_usage: Arc<dyn Fn() -> Vec<(String, EcstoreScannerPeerDirtyUsageSnapshot)> + Send + Sync>,
    pub(crate) scoped_ack_capable: bool,
}

pub(super) async fn probe_scanner_cycle_activity<S>(
    store: &S,
    distributed: bool,
    #[cfg(test)] peer_observations: Option<&ScannerCyclePeerObservations>,
) -> std::result::Result<crate::scanner::ScannerActivitySnapshot, String>
where
    S: ScannerStorage,
{
    #[cfg(test)]
    if let Some(peers) = peer_observations {
        let mut snapshot = crate::scanner::probe_scanner_activity(store, false).await?;
        for (host, activity) in (peers.activity)() {
            if snapshot.insert(host, activity).is_some() {
                return Err("duplicate test peer activity".to_string());
            }
        }
        return Ok(snapshot);
    }
    crate::scanner::probe_scanner_activity(store, distributed).await
}

async fn observe_remote_dirty_usage_window<S>(
    store: &S,
    before: &crate::scanner::ScannerActivitySnapshot,
    _stage: &str,
    _epoch: u64,
    _cycle: u64,
    #[cfg(test)] peer_observations: Option<&ScannerCyclePeerObservations>,
) -> (
    Option<ScannerRemoteDirtyUsageWindow>,
    std::result::Result<crate::scanner::ScannerActivitySnapshot, String>,
)
where
    S: ScannerStorage,
{
    #[cfg(feature = "e2e-test-hooks")]
    let _ =
        crate::e2e_barrier::checkpoint(&format!("before_{_stage}"), serde_json::json!({"epoch": _epoch, "cycle": _cycle})).await;
    #[cfg(test)]
    let snapshots = if let Some(peers) = peer_observations {
        Ok((peers.dirty_usage)())
    } else if let Some(notification) = store.scanner_notification_system() {
        notification
            .scanner_dirty_usage_snapshots()
            .await
            .map_err(|error| error.to_string())
    } else {
        Err("scanner peer snapshot service is unavailable".to_string())
    };
    #[cfg(not(test))]
    let snapshots = if let Some(notification) = store.scanner_notification_system() {
        notification
            .scanner_dirty_usage_snapshots()
            .await
            .map_err(|error| error.to_string())
    } else {
        Err("scanner peer snapshot service is unavailable".to_string())
    };
    let after = probe_scanner_cycle_activity(
        store,
        true,
        #[cfg(test)]
        peer_observations,
    )
    .await;
    let window = match (snapshots, &after) {
        (Ok(snapshots), Ok(after)) => ScannerRemoteDirtyUsageWindow::verify(before.clone(), snapshots, after.clone()),
        _ => None,
    };
    #[cfg(feature = "e2e-test-hooks")]
    let _ = crate::e2e_barrier::checkpoint(
        _stage,
        window.as_ref().map_or_else(
            || serde_json::json!({"epoch": _epoch, "cycle": _cycle, "verified": false}),
            |window| window.observation(_epoch, _cycle),
        ),
    )
    .await;
    (window, after)
}

async fn remote_dirty_usage_window_supports_scoped_ack<S>(
    store: &S,
    window: &ScannerRemoteDirtyUsageWindow,
    #[cfg(test)] peer_observations: Option<&ScannerCyclePeerObservations>,
) -> bool
where
    S: ScannerStorage,
{
    let acknowledgements = window.acknowledgements();
    if scanner_scoped_dirty_usage_ack_exceeds_cost_threshold(&acknowledgements) {
        return false;
    }
    // Empty peers remain in the proof; they need no empty capability request.
    if acknowledgements.is_empty() {
        return true;
    }
    #[cfg(test)]
    if let Some(peers) = peer_observations {
        return peers.scoped_ack_capable;
    }
    let Some(notification) = store.scanner_notification_system() else {
        return false;
    };
    matches!(
        notification
            .scanner_scoped_dirty_usage_capabilities(acknowledgements.into_iter().map(Into::into).collect(),)
            .await,
        Ok(true)
    )
}

pub(super) struct ScannerBucketScopeResolution<'a> {
    pub(super) requested_scope: ScannerBucketScanScope,
    pub(super) remote_window: Option<&'a ScannerRemoteDirtyUsageWindow>,
    pub(super) baseline_proof: ScannerCacheBaselineProof<'a>,
    pub(super) activity_before: &'a crate::scanner::ScannerActivitySnapshot,
    pub(super) dirty_usage_snapshot: &'a DirtyUsageSnapshot,
    pub(super) all_buckets: &'a [BucketInfo],
    pub(super) requires_full_scan: bool,
    #[cfg(test)]
    pub(super) test_peer_snapshots: Option<Vec<(String, crate::storage_api::EcstoreScannerPeerDirtyUsageSnapshot)>>,
    #[cfg(test)]
    pub(super) test_scoped_dirty_usage_capability: Option<bool>,
}

async fn resolve_scanner_bucket_scan_scope<S>(
    store: &S,
    distributed: bool,
    resolution: ScannerBucketScopeResolution<'_>,
) -> ScannerBucketScopeResolutionResult
where
    S: ScannerStorage,
{
    let default_result = |scope: ScannerBucketScanScope| ScannerBucketScopeResolutionResult {
        segment_reuse_activation_preflight: None,
        scope,
        remote_dirty_usage_acknowledgements: Vec::new(),
        distributed_segment_invalidation_evidence: None,
    };
    if resolution.requires_full_scan {
        return default_result(ScannerBucketScanScope::default());
    }
    if !resolution.requested_scope.is_default()
        || !resolution.dirty_usage_snapshot.covers_listed_pending
        || resolution.dirty_usage_snapshot.generation == u64::MAX
        || resolution.dirty_usage_snapshot.buckets.len() > crate::SCANNER_DIRTY_USAGE_SNAPSHOT_MAX_ENTRIES
    {
        return default_result(resolution.requested_scope);
    }

    let dirty_buckets = resolution
        .dirty_usage_snapshot
        .buckets
        .keys()
        .cloned()
        .collect::<HashSet<_>>();
    if distributed {
        if let Some(window) = resolution.remote_window {
            if let Some(strict_remote_usage) = window.strict_remote_usage() {
                // Only the original quiet window can supply segment reuse evidence.
                return resolve_remote_dirty_usage_scope(
                    resolution.requested_scope,
                    resolution.dirty_usage_snapshot,
                    strict_remote_usage,
                    resolution.all_buckets,
                    resolution.baseline_proof,
                );
            }
            let mut dirty_buckets = dirty_buckets;
            dirty_buckets.extend(window.dirty_buckets());
            return default_result(scoped_scan_scope_from_dirty_buckets(
                resolution.requested_scope,
                dirty_buckets,
                None,
                true,
                false,
                resolution.all_buckets,
                resolution.baseline_proof,
            ));
        }
        let notification_system = store.scanner_notification_system();
        #[cfg(test)]
        let peer_snapshots = if let Some(peer_snapshots) = resolution.test_peer_snapshots.clone() {
            peer_snapshots
        } else {
            let Some(notification_system) = notification_system.as_ref() else {
                return default_result(resolution.requested_scope);
            };
            let Ok(peer_snapshots) = notification_system.scanner_dirty_usage_snapshots().await else {
                return default_result(resolution.requested_scope);
            };
            peer_snapshots
        };
        #[cfg(not(test))]
        let peer_snapshots = {
            let Some(notification_system) = notification_system.as_ref() else {
                return default_result(resolution.requested_scope);
            };
            let Ok(peer_snapshots) = notification_system.scanner_dirty_usage_snapshots().await else {
                return default_result(resolution.requested_scope);
            };
            peer_snapshots
        };
        let mut expected_peers = HashMap::new();
        for (host, lease_instance_id, _) in crate::scanner::scanner_activity_publication_lease_targets(resolution.activity_before)
        {
            let Some((activity_instance_id, generation, pending)) =
                crate::scanner::scanner_activity_dirty_usage_state_for_host(resolution.activity_before, &host)
            else {
                return default_result(resolution.requested_scope);
            };
            if activity_instance_id != lease_instance_id || expected_peers.contains_key(&host) {
                return default_result(resolution.requested_scope);
            }
            expected_peers.insert(
                host,
                ScannerPeerDirtyUsageExpectation {
                    instance_id: activity_instance_id.to_string(),
                    generation,
                    pending,
                },
            );
        }
        let Some(remote_dirty_usage) = verified_remote_dirty_usage(&expected_peers, peer_snapshots) else {
            return default_result(resolution.requested_scope);
        };
        let remote_resolution = resolve_remote_dirty_usage_scope(
            resolution.requested_scope,
            resolution.dirty_usage_snapshot,
            remote_dirty_usage,
            resolution.all_buckets,
            resolution.baseline_proof,
        );
        if !remote_resolution.remote_dirty_usage_acknowledgements.is_empty() {
            #[cfg(test)]
            let capability_supported = if let Some(capability_supported) = resolution.test_scoped_dirty_usage_capability {
                capability_supported
            } else {
                let Some(notification_system) = notification_system.as_ref() else {
                    return default_result(ScannerBucketScanScope::default());
                };
                let capability_acknowledgements = remote_resolution
                    .remote_dirty_usage_acknowledgements
                    .clone()
                    .into_iter()
                    .map(Into::into)
                    .collect::<Vec<crate::storage_api::EcstoreScannerDirtyUsageAcknowledgement>>();
                matches!(
                    notification_system
                        .scanner_scoped_dirty_usage_capabilities(capability_acknowledgements)
                        .await,
                    Ok(true)
                )
            };
            #[cfg(not(test))]
            let capability_supported = {
                let Some(notification_system) = notification_system.as_ref() else {
                    return default_result(ScannerBucketScanScope::default());
                };
                let capability_acknowledgements = remote_resolution
                    .remote_dirty_usage_acknowledgements
                    .clone()
                    .into_iter()
                    .map(Into::into)
                    .collect::<Vec<crate::storage_api::EcstoreScannerDirtyUsageAcknowledgement>>();
                matches!(
                    notification_system
                        .scanner_scoped_dirty_usage_capabilities(capability_acknowledgements)
                        .await,
                    Ok(true)
                )
            };
            if !capability_supported {
                return default_result(ScannerBucketScanScope::default());
            }
        }
        return remote_resolution;
    }

    let segment_reuse_activation_preflight = scanner_segment_reuse_activation_preflight_for_baseline(
        resolution.dirty_usage_snapshot,
        distributed,
        resolution.baseline_proof,
    );
    let scope = scoped_scan_scope_from_dirty_buckets(
        resolution.requested_scope,
        dirty_buckets,
        (!distributed).then_some(resolution.dirty_usage_snapshot.scopes.as_ref()),
        true,
        segment_reuse_activation_preflight.scanner_segment_reuse_activated,
        resolution.all_buckets,
        resolution.baseline_proof,
    );
    ScannerBucketScopeResolutionResult {
        segment_reuse_activation_preflight: Some(segment_reuse_activation_preflight),
        ..default_result(scope)
    }
}

/// Runs once between the bucket listing and the dirty-usage snapshot, the
/// window in which a write lands after the listing cutoff.
#[cfg(test)]
type BucketListingWindowHook = Box<dyn FnOnce() + Send>;

#[cfg(test)]
static BUCKET_LISTING_WINDOW_HOOK: StdMutex<Option<BucketListingWindowHook>> = StdMutex::new(None);

#[cfg(test)]
pub(super) fn set_bucket_listing_window_hook_for_tests(hook: impl FnOnce() + Send + 'static) {
    *BUCKET_LISTING_WINDOW_HOOK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(Box::new(hook));
}

#[cfg(test)]
fn run_bucket_listing_window_hook_for_tests() {
    let hook = BUCKET_LISTING_WINDOW_HOOK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .take();
    if let Some(hook) = hook {
        hook();
    }
}

#[cfg(test)]
pub(super) async fn resolve_scanner_bucket_scan_scope_for_tests<S>(
    store: &S,
    distributed: bool,
    resolution: ScannerBucketScopeResolution<'_>,
) -> ScannerBucketScopeResolutionResult
where
    S: ScannerStorage,
{
    resolve_scanner_bucket_scan_scope(store, distributed, resolution).await
}

// A peer can be absent during the first inventory and available a moment
// later. Establish a complete inventory before paying for a full walk. A
// persistently degraded set still gets its original, non-certifying work.
async fn settle_bucket_listing<F, Fut>(
    initial: crate::storage_api::ScannerBucketListing,
    ctx: &CancellationToken,
    remaining: Option<Duration>,
    mut read: F,
) -> crate::storage_api::ScannerBucketListing
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Option<crate::storage_api::ScannerBucketListing>>,
{
    if initial.topology_complete {
        return initial;
    }
    // The storage monitor attaches missing startup drives after five seconds,
    // then reconnects every fifteen seconds. Leave most of a short cycle
    // available for the healthy buckets even if a drive stays offline.
    let max_wait = Duration::from_secs(24);
    let wait = remaining.map_or(max_wait, |left| max_wait.min(left / 4));
    let probe = async {
        for delay in [1, 5, 15] {
            tokio::time::sleep(Duration::from_secs(delay)).await;
            if let Some(listing) = read().await
                && listing.topology_complete
            {
                return Some(listing);
            }
        }
        None
    };
    tokio::select! {
        biased;
        _ = ctx.cancelled() => initial,
        result = tokio::time::timeout(wait, probe) => result.ok().flatten().unwrap_or(initial),
    }
}

const MAX_DIVERGENT_BUCKET_HEALS_PER_CYCLE: usize = 8;
const DIVERGENT_BUCKET_HEAL_TIMEOUT: Duration = Duration::from_secs(10);

// A degraded bucket deletion or creation can leave a minority bucket directory
// on < write_quorum drives even when every drive is online and healthy. That
// persistent divergence marks `topology_complete = false` on every cycle and
// blocks scanner certification indefinitely unless healed. Invoke a bounded,
// fail-closed `heal_bucket` pass only after `settle_bucket_listing` confirms
// the divergence is persistent, then re-read the inventory once.
async fn heal_divergent_scanner_buckets<H, HFut, R, RFut>(
    initial: crate::storage_api::ScannerBucketListing,
    want_cycle: u64,
    ctx: &CancellationToken,
    mut heal: H,
    mut relist: R,
) -> crate::storage_api::ScannerBucketListing
where
    H: FnMut(String) -> HFut,
    HFut: std::future::Future<Output = crate::storage_api::EcstoreResultType<bool>>,
    R: FnMut() -> RFut,
    RFut: std::future::Future<Output = Option<crate::storage_api::ScannerBucketListing>>,
{
    if initial.topology_complete || initial.divergent_buckets.is_empty() || ctx.is_cancelled() {
        return initial;
    }

    let total = initial.divergent_buckets.len();
    let window = total.min(MAX_DIVERGENT_BUCKET_HEALS_PER_CYCLE);
    let start = usize::try_from(want_cycle)
        .unwrap_or(0)
        .wrapping_mul(MAX_DIVERGENT_BUCKET_HEALS_PER_CYCLE)
        % total;

    warn!(
        target: "rustfs::scanner::io",
        event = EVENT_SCANNER_SET_STATE,
        component = LOG_COMPONENT_SCANNER,
        subsystem = LOG_SUBSYSTEM_IO,
        state = "divergent_bucket_inventory_heal",
        divergent_count = total,
        window_start = start,
        window_len = window,
        divergent_buckets = ?initial.divergent_buckets,
        "Scanner detected persistent minority divergent bucket volumes; running bounded bucket heal"
    );

    let mut healed_any = false;
    for bucket in initial.divergent_buckets.iter().cycle().skip(start).take(window) {
        if ctx.is_cancelled() {
            break;
        }
        let outcome = tokio::select! {
            biased;
            _ = ctx.cancelled() => break,
            res = tokio::time::timeout(DIVERGENT_BUCKET_HEAL_TIMEOUT, heal(bucket.clone())) => res,
        };
        match outcome {
            Ok(Ok(true)) => {
                healed_any = true;
                tracing::info!(
                    target: "rustfs::scanner::io",
                    event = EVENT_SCANNER_SET_STATE,
                    component = LOG_COMPONENT_SCANNER,
                    subsystem = LOG_SUBSYSTEM_IO,
                    state = "divergent_bucket_healed",
                    bucket = %bucket,
                    "Scanner completed bounded heal for divergent bucket volume"
                );
            }
            Ok(Ok(false)) => {
                debug!(
                    target: "rustfs::scanner::io",
                    event = EVENT_SCANNER_SET_STATE,
                    component = LOG_COMPONENT_SCANNER,
                    subsystem = LOG_SUBSYSTEM_IO,
                    state = "divergent_bucket_heal_unchanged",
                    bucket = %bucket,
                    "Scanner bounded heal made no drive-state change for divergent bucket volume"
                );
            }
            Ok(Err(err)) => {
                warn!(
                    target: "rustfs::scanner::io",
                    event = EVENT_SCANNER_SET_STATE,
                    component = LOG_COMPONENT_SCANNER,
                    subsystem = LOG_SUBSYSTEM_IO,
                    state = "divergent_bucket_heal_failed",
                    bucket = %bucket,
                    error = %err,
                    "Scanner bounded heal for divergent bucket volume failed"
                );
            }
            Err(_) => {
                warn!(
                    target: "rustfs::scanner::io",
                    event = EVENT_SCANNER_SET_STATE,
                    component = LOG_COMPONENT_SCANNER,
                    subsystem = LOG_SUBSYSTEM_IO,
                    state = "divergent_bucket_heal_timed_out",
                    bucket = %bucket,
                    timeout_secs = DIVERGENT_BUCKET_HEAL_TIMEOUT.as_secs(),
                    "Scanner bounded heal for divergent bucket volume timed out"
                );
            }
        }
    }

    if healed_any && !ctx.is_cancelled() {
        let refreshed = tokio::select! {
            biased;
            _ = ctx.cancelled() => None,
            res = relist() => res,
        };
        // Accept an incomplete relist only if it still observes the non-empty
        // divergence set shrinking; an offline drive during relist can return
        // `topology_complete = false` with an empty `divergent_buckets` vec.
        if let Some(refreshed) = refreshed
            && (refreshed.topology_complete
                || (!refreshed.divergent_buckets.is_empty()
                    && refreshed.divergent_buckets.len() < initial.divergent_buckets.len()))
        {
            return refreshed;
        }
    }
    initial
}

fn degraded_post_walk_activity_status(publication_blocked: bool) -> (ScannerCycleActivityStatus, Vec<(String, String, u64)>) {
    let status = if publication_blocked {
        ScannerCycleActivityStatus::Changed
    } else {
        ScannerCycleActivityStatus::Unverified
    };
    (status, Vec::new())
}

pub(crate) async fn nsscanner_with_storage_status_scoped<S>(store: &S, request: ScannerCycleRequest) -> Result<ScannerCycleResult>
where
    S: ScannerStorage,
{
    nsscanner_with_storage_authority(store, request, false).await
}

pub(crate) async fn nsscanner_checkpoint_only<S>(
    store: &S,
    ctx: CancellationToken,
    budget: Arc<ScannerCycleBudget>,
    want_cycle: u64,
    leader_epoch: u64,
    scan_mode: HealScanMode,
) -> Result<ScannerCycleResult>
where
    S: ScannerStorage,
{
    let (updates, _receiver) = mpsc::channel(1);
    nsscanner_with_storage_authority(
        store,
        ScannerCycleRequest {
            owner_ctx: ctx,
            ctx: budget.token(),
            budget,
            updates,
            want_cycle,
            leader_epoch,
            scan_mode,
            scan_scope: ScannerBucketScanScope::default(),
            persisted_usage_baseline: None,
            completed_bucket_baseline: Err(()),
            observed_usage_candidate: None,
            requires_full_scan: true,
            service_cohort: None,
            #[cfg(test)]
            resolved_scope_observer: None,
            #[cfg(test)]
            post_walk_hook: None,
            #[cfg(test)]
            post_walk_gate: None,
            #[cfg(test)]
            peer_observations: None,
        },
        true,
    )
    .await
}

async fn nsscanner_with_storage_authority<S>(
    store: &S,
    request: ScannerCycleRequest,
    checkpoint_only: bool,
) -> Result<ScannerCycleResult>
where
    S: ScannerStorage,
{
    let walk_started_at = SystemTime::now();
    let ScannerCycleRequest {
        owner_ctx,
        ctx,
        budget,
        updates,
        want_cycle,
        leader_epoch,
        scan_mode,
        scan_scope,
        persisted_usage_baseline,
        completed_bucket_baseline,
        observed_usage_candidate,
        requires_full_scan,
        service_cohort,
        #[cfg(test)]
        resolved_scope_observer,
        #[cfg(test)]
        post_walk_hook,
        #[cfg(test)]
        post_walk_gate,
        #[cfg(test)]
        peer_observations,
    } = request;
    #[cfg(feature = "e2e-test-hooks")]
    let requested_scope = e2e_scope_observation(&scan_scope);
    let child_token = ctx.child_token();
    let _tier_cycle_guard = begin_tier_registry_cycle(want_cycle, leader_epoch);

    // Check the local pool metadata before listing buckets. A failed or
    // canceled decommission remains suspended after its worker exits, so
    // starting a scan in that state could build a snapshot that cannot be
    // routed to the authoritative metadata object.
    if store.scanner_data_movement_pause_status().await.paused {
        debug!(
            target: "rustfs::scanner::io",
            event = EVENT_SCANNER_SET_STATE,
            component = LOG_COMPONENT_SCANNER,
            subsystem = LOG_SUBSYSTEM_IO,
            state = "cycle_data_usage_route_blocked",
            "Scanner cycle deferred while data usage metadata remains hidden by data movement"
        );
        return Ok(ScannerCycleResult::new(
            ScannerCycleStatus::Deferred(ScannerCycleDeferReason::DataMovement),
            None,
        ));
    }

    // Capture one storage-owned movement epoch for the entire cycle.  Set
    // workers must not each observe a fresh epoch: a movement transition
    // between sets would otherwise allow a mixed-generation aggregate.
    let publication_epoch = match store.scanner_data_usage_publication_admission().await {
        Some(admission) => Some(admission.epoch()),
        None => {
            return Ok(ScannerCycleResult::new(
                ScannerCycleStatus::Deferred(ScannerCycleDeferReason::DataMovement),
                None,
            ));
        }
    };

    let distributed = store.setup_is_dist_erasure().await;
    let local_node = if distributed {
        store
            .scanner_local_node_name()
            .filter(|name| !name.is_empty())
            .ok_or_else(|| Error::other("scanner local member identity is unavailable"))?
    } else {
        crate::scanner::LOCAL_SCANNER_ACTIVITY_NODE.to_string()
    };
    #[cfg(test)]
    let distributed = distributed || peer_observations.is_some();
    let (activity_before, baseline_activity_verified) = match scanner_activity_preflight(
        probe_scanner_cycle_activity(
            store,
            distributed && !checkpoint_only,
            #[cfg(test)]
            peer_observations.as_ref(),
        )
        .await,
    ) {
        ScannerActivityPreflight::Ready(snapshot) => (Arc::new(snapshot), true),
        ScannerActivityPreflight::ActivityBaselineUnavailable(err) => {
            if store.scanner_data_usage_publication_blocked().await {
                debug!(
                    target: "rustfs::scanner::io",
                    event = EVENT_SCANNER_SET_STATE,
                    component = LOG_COMPONENT_SCANNER,
                    subsystem = LOG_SUBSYSTEM_IO,
                    state = "cycle_data_movement_active",
                    stage = "baseline_probe",
                    "Scanner cycle deferred while rebalance or decommission data movement is active"
                );
                return Ok(ScannerCycleResult::new(
                    ScannerCycleStatus::Deferred(ScannerCycleDeferReason::DataMovement),
                    None,
                ));
            }
            match crate::scanner::probe_scanner_activity(store, false).await {
                Ok(local_snapshot) => {
                    if !crate::scanner::scanner_activity_allows_usage_publication(&local_snapshot) {
                        debug!(
                            target: "rustfs::scanner::io",
                            event = EVENT_SCANNER_SET_STATE,
                            component = LOG_COMPONENT_SCANNER,
                            subsystem = LOG_SUBSYSTEM_IO,
                            state = "cycle_data_movement_active",
                            stage = "baseline_probe",
                            "Scanner cycle deferred while rebalance or decommission data movement is active"
                        );
                        return Ok(ScannerCycleResult::new(
                            ScannerCycleStatus::Deferred(ScannerCycleDeferReason::DataMovement),
                            None,
                        ));
                    }
                    warn!(
                        target: "rustfs::scanner::io",
                        event = EVENT_SCANNER_SET_STATE,
                        component = LOG_COMPONENT_SCANNER,
                        subsystem = LOG_SUBSYSTEM_IO,
                        state = "cycle_activity_baseline_failed",
                        stage = "baseline_probe",
                        mode = "observational_checkpoint_only",
                        error = %err,
                        "Scanner cycle continuing in observational checkpoint-only mode because cluster activity could not be baselined"
                    );
                    (Arc::new(local_snapshot), false)
                }
                Err(local_err) => {
                    warn!(
                        target: "rustfs::scanner::io",
                        event = EVENT_SCANNER_SET_STATE,
                        component = LOG_COMPONENT_SCANNER,
                        subsystem = LOG_SUBSYSTEM_IO,
                        state = "cycle_activity_baseline_failed",
                        stage = "baseline_probe",
                        error = %local_err,
                        "Scanner cycle skipped because cluster activity could not be baselined"
                    );
                    return Ok(ScannerCycleResult::new(
                        ScannerCycleStatus::Deferred(ScannerCycleDeferReason::ActivityBaselineUnavailable),
                        None,
                    ));
                }
            }
        }
        ScannerActivityPreflight::DataMovement => {
            debug!(
                target: "rustfs::scanner::io",
                event = EVENT_SCANNER_SET_STATE,
                component = LOG_COMPONENT_SCANNER,
                subsystem = LOG_SUBSYSTEM_IO,
                state = "cycle_data_movement_active",
                "Scanner cycle deferred while rebalance or decommission data movement is active"
            );
            return Ok(ScannerCycleResult::new(
                ScannerCycleStatus::Deferred(ScannerCycleDeferReason::DataMovement),
                None,
            ));
        }
    };
    let activity_verified = baseline_activity_verified && !checkpoint_only;
    let dirty_usage_cutoff = dirty_usage_listing_cutoff();
    let listing_options = BucketOptions::default();
    let bucket_listing = store.list_bucket_for_scanner(&listing_options).await?;
    let bucket_listing = if activity_verified && (distributed || !bucket_listing.divergent_buckets.is_empty()) {
        settle_bucket_listing(bucket_listing, &child_token, budget.remaining_config().max_duration, || async {
            store.list_bucket_for_scanner(&listing_options).await.ok()
        })
        .await
    } else {
        bucket_listing
    };
    let bucket_listing = if !bucket_listing.topology_complete && !bucket_listing.divergent_buckets.is_empty() && activity_verified
    {
        heal_divergent_scanner_buckets(
            bucket_listing,
            want_cycle,
            &child_token,
            |bucket| async move { store.heal_divergent_bucket_for_scanner(&bucket).await },
            || async { store.list_bucket_for_scanner(&listing_options).await.ok() },
        )
        .await
    } else {
        bucket_listing
    };
    #[cfg(test)]
    run_bucket_listing_window_hook_for_tests();
    let listing_topology_complete = bucket_listing.topology_complete;
    let listing_divergent_buckets = bucket_listing.divergent_buckets;
    let mut bucket_plan_complete = listing_topology_complete;
    let all_buckets = Arc::new(bucket_listing.buckets);
    let set_disks = store.all_set_disks();
    let expected_sources = Arc::new(
        set_disks
            .iter()
            .map(|set| DataUsageCacheSource::new(set.pool_index, set.set_index))
            .collect::<HashSet<_>>(),
    );
    let mut buckets_by_source = HashMap::with_capacity(bucket_listing.set_buckets.len());
    for scope in bucket_listing.set_buckets {
        let source = DataUsageCacheSource::new(scope.pool_index, scope.set_index);
        if buckets_by_source.insert(source, scope.buckets).is_some() {
            bucket_plan_complete = false;
        }
    }
    bucket_plan_complete &= buckets_by_source.keys().copied().collect::<HashSet<_>>() == *expected_sources;
    bucket_plan_complete &= scanner_bucket_inventory_is_complete(&all_buckets, &buckets_by_source);
    if bucket_plan_complete && let Some(cohort) = &service_cohort {
        cohort
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .refresh(&buckets_by_source);
    }
    let full_scan_required = requires_full_scan || scan_mode == HealScanMode::Deep;
    let scope_eligible = activity_verified && !full_scan_required && scan_scope.is_default();
    let mut remote_start = if distributed && scope_eligible && !all_buckets.is_empty() {
        observe_remote_dirty_usage_window(
            store,
            &activity_before,
            "start_snapshot",
            leader_epoch,
            want_cycle,
            #[cfg(test)]
            peer_observations.as_ref(),
        )
        .await
        .0
    } else {
        None
    };
    if let Some(window) = remote_start.as_ref()
        && !remote_dirty_usage_window_supports_scoped_ack(
            store,
            window,
            #[cfg(test)]
            peer_observations.as_ref(),
        )
        .await
    {
        remote_start = None;
    }
    // Work and Current-cache identities include writes admitted by the start
    // window. Its earlier edge remains in the producer proof, not the cache key.
    let activity_before = remote_start
        .as_ref()
        .map_or(activity_before, ScannerRemoteDirtyUsageWindow::activity_for_walk);
    // A cursor may be adopted across authority changes. Root and prefix
    // coverage from an unverified walk must be revalidated before publication.
    let coverage_digest = |digest: [u8; 32]| {
        if activity_verified {
            return digest;
        }
        let mut hasher = Sha256::new();
        hasher.update(b"scanner-unverified-coverage-v1");
        hasher.update(digest);
        hasher.finalize().into()
    };
    let structural_scan_plan_digest = scanner_bucket_plan_digest(
        &all_buckets,
        coverage_digest(crate::scanner::scanner_activity_structural_digest(&activity_before, &local_node)),
    );
    let scan_plan_digest = scanner_bucket_work_digest(structural_scan_plan_digest, scan_mode, requires_full_scan);
    let activity_digest = crate::scanner::scanner_activity_snapshot_digest(&activity_before);
    let bucket_coverage_digest = scanner_bucket_plan_digest(
        &all_buckets,
        coverage_digest(crate::scanner::scanner_activity_bucket_reuse_digest(&activity_before, &local_node)),
    );
    // A bucket checkpoint must survive unrelated inventory changes.
    let checkpoint_coverage_digest = DataUsageScanPlanDigest(coverage_digest(crate::scanner::scanner_activity_coverage_digest(
        &activity_before,
        &local_node,
    )));
    let checkpoint_maintenance_coverage_digest = Some(DataUsageScanPlanDigest(coverage_digest(
        crate::scanner::scanner_activity_coverage_digest_with_maintenance(&activity_before, &local_node, true),
    )));
    let completed_checkpoint_cycle_floor =
        completed_checkpoint_cycle_floor(persisted_usage_baseline.as_deref(), &expected_sources, want_cycle, leader_epoch);
    let execution_digest = scanner_bucket_work_digest(
        scanner_bucket_plan_digest(&all_buckets, coverage_digest(activity_digest)),
        scan_mode,
        requires_full_scan,
    );
    let dirty_usage_snapshot = Arc::new(snapshot_dirty_usage_buckets_after_listing(&all_buckets, dirty_usage_cutoff));
    let baseline_proof = ScannerCacheBaselineProof {
        authoritative_data: persisted_usage_baseline.as_ref(),
        observed_candidate_data: observed_usage_candidate.as_ref(),
        expected_sources: &expected_sources,
        leader_epoch,
        want_cycle,
        scan_plan_digest: structural_scan_plan_digest,
    };
    let scope_resolution = resolve_scanner_bucket_scan_scope(
        store,
        distributed,
        ScannerBucketScopeResolution {
            requested_scope: scan_scope,
            remote_window: remote_start.as_ref(),
            baseline_proof,
            activity_before: &activity_before,
            dirty_usage_snapshot: &dirty_usage_snapshot,
            all_buckets: &all_buckets,
            requires_full_scan: full_scan_required || !activity_verified,
            #[cfg(test)]
            test_peer_snapshots: peer_observations.as_ref().map(|peers| (peers.dirty_usage)()),
            #[cfg(test)]
            test_scoped_dirty_usage_capability: peer_observations.as_ref().map(|peers| peers.scoped_ack_capable),
        },
    )
    .await;
    if let Some(preflight) = scope_resolution.segment_reuse_activation_preflight {
        preflight.record_observation(ScannerPrefixReuseStage::ScopeResolution);
    }
    let remote_dirty_usage_acknowledgements = scope_resolution.remote_dirty_usage_acknowledgements;
    let distributed_segment_invalidation_evidence = scope_resolution.distributed_segment_invalidation_evidence;
    let scan_scope = scope_resolution.scope;
    let scope_fallback = scanner_scope_fallback_reason(
        scope_eligible,
        &scan_scope,
        &dirty_usage_snapshot,
        &all_buckets,
        baseline_proof,
        distributed,
    );
    if let Some(fallback) = scope_fallback {
        let reason = fallback.reason;
        global_metrics().record_scanner_scope_fallback(reason.as_str());
        if let Some(failure) = fallback.baseline_rejection {
            global_metrics()
                .scan_observation()
                .record_baseline_rejection(failure.authoritative, failure.observed);
        }
        tracing::info!(
            target: "rustfs::scanner::io",
            event = EVENT_SCANNER_SET_STATE,
            component = LOG_COMPONENT_SCANNER,
            subsystem = LOG_SUBSYSTEM_IO,
            state = "scoped_scan_fallback",
            reason = reason.as_str(),
            cycle = want_cycle,
            dirty_buckets = dirty_usage_snapshot.buckets.len(),
            bucket_count = all_buckets.len(),
            "Scanner cycle walks every bucket because its dirty-bucket scope was not admitted"
        );
    }
    let scope_fallback = scope_fallback.map(|fallback| fallback.reason);
    let segment_invalidation_proof = dirty_usage_producer_evidence(&dirty_usage_snapshot).segment_invalidation_proof();
    #[cfg(test)]
    if let Some(observer) = resolved_scope_observer {
        let _ = observer.send(scan_scope.clone());
    }
    let cache_cycle_floor = Arc::new(AtomicU64::new(want_cycle));
    let tier_registry = runtime_tier_registry_for_cycle(want_cycle, leader_epoch).await;
    let tier_registry_generation = tier_registry.generation;

    if all_buckets.is_empty() {
        reset_set_scan_gauges();
        if !bucket_plan_complete {
            return Ok(ScannerCycleResult::new(ScannerCycleStatus::Incomplete, None)
                .with_partial_stage(Some("inventory_incomplete"))
                .with_publication_epoch(publication_epoch));
        }
        let publication_blocked = store.scanner_data_usage_publication_blocked().await;
        if !activity_verified {
            return Ok(unverified_activity_cycle(publication_blocked).with_publication_epoch(publication_epoch));
        }
        let activity_after = probe_scanner_cycle_activity(
            store,
            distributed,
            #[cfg(test)]
            peer_observations.as_ref(),
        )
        .await;
        let (activity_status, remote_publication_lease_targets) =
            scanner_cycle_activity_status(&activity_before, activity_after, publication_blocked, None, false);
        let dirty_usage_status = dirty_usage_snapshot_status(&dirty_usage_snapshot);
        let status = classify_nsscanner_cycle(
            true,
            owner_ctx.is_cancelled(),
            ScannerBucketScanStatus::Complete,
            dirty_usage_status,
            activity_status,
        );
        let pending_buckets = if status == ScannerCycleStatus::Complete {
            pending_dirty_usage_buckets(&dirty_usage_snapshot.buckets)
        } else {
            ScannerCyclePendingBuckets::new()
        };
        let Some(candidate) = empty_namespace_usage_candidate(
            &all_buckets,
            &expected_sources,
            &buckets_by_source,
            ScannerSnapshotIdentity {
                cycle: want_cycle,
                leader_epoch,
                plan_digest: scan_plan_digest,
                coverage_digest: bucket_coverage_digest,
                tier_registry_generation: Some(tier_registry_generation),
            },
        ) else {
            return Ok(ScannerCycleResult::new(ScannerCycleStatus::Incomplete, None)
                .with_partial_stage(Some("empty_namespace_guard"))
                .with_publication_epoch(publication_epoch));
        };
        let (empty_usage, publication_expectation) = candidate.prepare(status, &pending_buckets);
        let usage_update_emitted = if should_publish_observational_snapshot(status) {
            publish_observational_snapshot(&updates, empty_usage).await?
        } else {
            publish_usage_snapshot(&updates, status, &pending_buckets, empty_usage).await?
        };
        if !usage_update_emitted {
            let partial_stage =
                (dirty_usage_status == DirtyUsageSnapshotStatus::Unverified).then_some("dirty_generation_unverified");
            return Ok(ScannerCycleResult::new(status, None)
                .with_partial_stage(partial_stage)
                .with_publication_epoch(publication_epoch));
        }
        if status == ScannerCycleStatus::Complete {
            complete_tier_registry_cycle(want_cycle, leader_epoch);
        }
        let dirty_usage_clear = (status == ScannerCycleStatus::Complete).then(|| dirty_usage_snapshot.buckets.as_ref().clone());
        let remote_dirty_usage_acknowledgements = if status == ScannerCycleStatus::Complete && pending_buckets.is_empty() {
            crate::scanner::scanner_dirty_usage_acknowledgements(&activity_before)
        } else {
            Vec::new()
        };
        let segment_reuse_activation_preflight = scanner_segment_reuse_activation_preflight_for_cycle(
            &dirty_usage_snapshot,
            dirty_usage_producer_evidence(&dirty_usage_snapshot),
            distributed,
            None,
            false,
        );
        segment_reuse_activation_preflight.record_observation(ScannerPrefixReuseStage::CycleCompletion);
        return Ok(ScannerCycleResult::new(status, dirty_usage_clear)
            .with_publication_epoch(publication_epoch)
            .with_activity_digest(activity_digest)
            .with_activity_baseline(activity_before)
            .with_pending_dirty_usage_buckets(pending_buckets.len())
            .with_usage_update_emitted(usage_update_emitted)
            .with_remote_publication_lease_targets(remote_publication_lease_targets)
            .with_remote_dirty_usage_acknowledgements(remote_dirty_usage_acknowledgements)
            .with_segment_reuse_activation_preflight(segment_reuse_activation_preflight)
            .with_scope_fallback(scope_fallback)
            .with_publication_expectation(publication_expectation));
    }

    let total_results = expected_sources.len();
    if total_results == 0 {
        warn!(
            target: "rustfs::scanner::io",
            event = EVENT_SCANNER_SET_STATE,
            component = LOG_COMPONENT_SCANNER,
            subsystem = LOG_SUBSYSTEM_IO,
            bucket_count = all_buckets.len(),
            state = "no_disk_sets",
            "Scanner set state update detected missing disk sets"
        );
        reset_set_scan_gauges();
        return Ok(ScannerCycleResult::new(ScannerCycleStatus::Incomplete, None)
            .with_partial_stage(Some("source_inventory_empty"))
            .with_publication_epoch(publication_epoch));
    }

    let dispatch_limit = scanner_max_concurrent_set_scans(total_results);
    let serial_progress_accounting = budget.requires_serial_progress_accounting();
    let set_scan_limit = scanner_budgeted_concurrency_limit(dispatch_limit, serial_progress_accounting);
    let site_repl_audited = begin_cycle_site_replication_audit(&all_buckets, &child_token).await;
    let bucket_failures = ScannerBucketFailureState::default();
    let usage_watch_store = if !activity_verified
        || rustfs_utils::get_env_bool(rustfs_config::ENV_SCANNER_READ_ONLY_HANDOFF, false)
            && crate::scanner::scanner_activity_allows_read_only_handoff(&activity_before)
    {
        None
    } else {
        store.scanner_usage_watch_store_handle().await
    };
    // A later turn may complete one source's partial bucket; another source's
    // unresolved bucket must still veto complete coverage.
    let source_failures: Vec<ScannerBucketFailureState> = (0..total_results)
        .map(|_| ScannerBucketFailureState {
            usage_watch_completions: bucket_failures.usage_watch_completions.clone(),
            ..Default::default()
        })
        .collect();
    // Local ACKs need the same per-source completion evidence as remote ACKs.
    // Cold/LKG copies and mixed observations never enter this map.
    let bucket_completions = Some(Arc::new(Mutex::new(ScannerBucketCompletions::new())));
    let pending_maintenance_work = Arc::new(AtomicBool::new(false));
    let cold_zero_walk_reuse_observed = Arc::new(AtomicBool::new(false));
    record_set_scan_concurrency_limit(set_scan_limit);
    tracing::info!(
        target: "rustfs::scanner::io",
        event = EVENT_SCANNER_SET_STATE,
        component = LOG_COMPONENT_SCANNER,
        subsystem = LOG_SUBSYSTEM_IO,
        state = "concurrency_budget",
        reason = if serial_progress_accounting { "count_budget" } else { "configured_or_available_work" },
        total_sets = total_results,
        dispatch_limit,
        concurrency_limit = set_scan_limit,
        "Scanner set concurrency budget resolved"
    );
    let set_scan_semaphore = Arc::new(Semaphore::new(set_scan_limit));
    let queued_set_scans = Arc::new(AtomicUsize::new(total_results));
    let active_set_scans = Arc::new(AtomicUsize::new(0));
    record_set_scans_queued(total_results);
    record_set_scans_active(0);

    let results = vec![DataUsageCache::default(); total_results];
    let observed_slots = vec![false; total_results];
    let results_mutex = Arc::new(Mutex::new((results, observed_slots)));
    let first_err_mutex: Arc<Mutex<Option<Error>>> = Arc::new(Mutex::new(None));
    let mut source_turns = FuturesUnordered::new();
    let mut continuations: Vec<Option<ScannerSourceTurnContinuation>> = (0..total_results).map(|_| None).collect();

    let set_order = service_cohort.as_ref().map_or_else(
        || (0..set_disks.len()).collect::<Vec<_>>(),
        |cohort| {
            cohort
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .order_set_indices(&set_disks)
        },
    );
    let mut pending_sources = VecDeque::from(set_order);
    loop {
        while source_turns.len() < set_scan_limit
            && !pending_sources.is_empty()
            && !child_token.is_cancelled()
            && !budget.budget_elapsed()
        {
            let Some(results_index) = pending_sources.pop_front() else {
                break;
            };
            let set = &set_disks[results_index];
            // Acquire in dispatch order, not in independently scheduled tasks.
            // Completed source turns release this same permit before returning to
            // the FIFO tail. The queue never increases the configured concurrency.
            let permit_wait_start = Instant::now();
            let permit = tokio::select! {
                biased;
                _ = child_token.cancelled() => break,
                permit = set_scan_semaphore.clone().acquire_owned() => match permit {
                    Ok(permit) => permit,
                    Err(_) => break,
                },
            };
            if child_token.is_cancelled() || budget.budget_elapsed() {
                break;
            }
            let results_index_clone = results_index;
            // Clone the Arc to move it into the spawned task
            let set_clone: Arc<SetDisks> = Arc::clone(set);
            let source = DataUsageCacheSource::new(set.pool_index, set.set_index);
            let set_buckets = buckets_by_source.get(&source).cloned().unwrap_or_default();
            let pool_label = set.pool_index.to_string();
            let set_label = set.set_index.to_string();

            let child_token_clone = child_token.clone();
            #[cfg(test)]
            budget.record_source_turn_admission(results_index);
            let (budget_clone, source_token) = budget.for_source(&child_token);
            let continuation = continuations[results_index].take();
            let want_cycle_clone = want_cycle;
            let scan_mode_clone = scan_mode;
            let results_mutex_clone = results_mutex.clone();
            let first_err_mutex_clone = first_err_mutex.clone();
            let queued_set_scans_clone = queued_set_scans.clone();
            let active_set_scans_clone = active_set_scans.clone();

            let (tx, mut rx) = mpsc::channel::<DataUsageCache>(1);
            let failed_scope_tx = tx.clone();
            #[cfg(test)]
            let collector_sender = tx.downgrade();

            // Spawn task to receive and store results
            let receiver_fut = tokio::spawn(async move {
                while let Some(result) = rx.recv().await {
                    #[cfg(test)]
                    super::tests::usage_candidate_seal::observe_collector(&result, &collector_sender).await;
                    let mut results = results_mutex_clone.lock().await;
                    results.0[results_index_clone] = result;
                    results.1[results_index_clone] = true;
                }
            });
            let receiver_fut = AbortOnDropHandle::new(receiver_fut);

            let scan_plan = ScannerBucketScanPlan {
                owner_ctx: owner_ctx.clone(),
                usage_watch_store: usage_watch_store.clone(),
                buckets: set_buckets,
                all_buckets: Arc::clone(&all_buckets),
                scope: scan_scope.clone(),
                digest: structural_scan_plan_digest,
                bucket_coverage_digest,
                checkpoint_coverage_digest,
                checkpoint_maintenance_coverage_digest,
                checkpoint_coverage_tracks_all_producers: activity_verified
                    && local_node != crate::scanner::LOCAL_SCANNER_ACTIVITY_NODE,
                local_activity_dirty_usage_generation: crate::scanner::scanner_activity_local_dirty_usage_generation(
                    &activity_before,
                ),
                completed_checkpoint_cycle_floor,
                requires_full_scan,
                service_cohort: service_cohort.clone(),
                execution_digest,
                leader_epoch,
                tier_registry_generation,
                publication_epoch,
                dirty_usage_buckets: dirty_usage_snapshot.buckets.clone(),
                bucket_failures: source_failures[results_index].clone(),
                bucket_completions: bucket_completions.clone(),
                pending_maintenance_work: pending_maintenance_work.clone(),
                cache_cycle_floor: cache_cycle_floor.clone(),
                cold_zero_walk_reuse_observed: cold_zero_walk_reuse_observed.clone(),
                segment_invalidation_proof: segment_invalidation_proof.clone(),
            };
            // Spawn task to run the scanner
            let scanner_fut = tokio::spawn(async move {
                let _permit = permit;
                if child_token_clone.is_cancelled() || budget_clone.budget_elapsed() {
                    return (results_index, None);
                }
                metrics::histogram!(
                    METRIC_SCANNER_SET_SCAN_WAIT_SECONDS,
                    "pool" => pool_label.clone(),
                    "set" => set_label.clone()
                )
                .record(permit_wait_start.elapsed().as_secs_f64());
                let queued_count = decrement_atomic_usize(&queued_set_scans_clone);
                record_set_scans_queued(queued_count);
                let _active_guard = SetScanActiveGuard::new(active_set_scans_clone);

                let result = {
                    let scan = set_clone.nsscanner_cache_turn(
                        source_token.clone(),
                        budget_clone.clone(),
                        ScannerSourceTurnRequest { scan_plan, continuation },
                        tx,
                        want_cycle_clone,
                        scan_mode_clone,
                    );
                    tokio::pin!(scan);
                    tokio::select! {
                      result = &mut scan => result,
                      _ = source_token.cancelled() => {
                          let deadline = budget_clone.shutdown_deadline();
                          tokio::time::timeout_at(deadline, &mut scan).await
                              .unwrap_or_else(|_| Err(StorageError::other("scanner source turn exceeded its bounded drain")))
                      }
                    }
                };
                let continuation = match result {
                    Ok(receipt) => receipt.continuation,
                    Err(e) => {
                        if child_token_clone.is_cancelled() {
                            debug!(
                                pool = %pool_label,
                                set = %set_label,
                                error = %e,
                                "Scanner set scan stopped after cancellation"
                            );
                            return (results_index, None);
                        }

                        counter!(
                            "rustfs_scanner_set_failure_total",
                            "pool" => pool_label.clone(),
                            "set" => set_label.clone(),
                            "stage" => "nsscanner_cache".to_string()
                        )
                        .increment(1);
                        error!(
                            target: "rustfs::scanner::io",
                            event = EVENT_SCANNER_SET_STATE,
                            component = LOG_COMPONENT_SCANNER,
                            subsystem = LOG_SUBSYSTEM_IO,
                            pool = %pool_label,
                            set = %set_label,
                            error = %e,
                            state = "set_scan_failed",
                            "Scanner set scan failed; continuing cycle"
                        );
                        let _ = failed_scope_tx
                            .send(DataUsageCache {
                                info: DataUsageCacheInfo {
                                    name: DATA_USAGE_ROOT.to_string(),
                                    next_cycle: want_cycle_clone,
                                    leader_epoch,
                                    source: Some(source),
                                    snapshot_complete: false,
                                    scan_plan_digest: Some(scan_plan_digest),
                                    cache_key_format: DATA_USAGE_CACHE_KEY_FORMAT,
                                    ..Default::default()
                                },
                                cache: HashMap::new(),
                            })
                            .await;
                        let mut first_err = first_err_mutex_clone.lock().await;
                        record_set_scan_failure(&mut first_err, e);
                        None
                    }
                };
                drop(failed_scope_tx);
                if let Err(err) = receiver_fut.await {
                    let mut first_err = first_err_mutex_clone.lock().await;
                    record_set_scan_failure(&mut first_err, scanner_task_join_error("scanner set receiver", err));
                    return (results_index, None);
                }
                (results_index, continuation)
            });
            source_turns.push(AbortOnDropHandle::new(scanner_fut));
        }

        let Some(join_result) = source_turns.next().await else {
            break;
        };
        match join_result {
            Ok((index, Some(continuation))) if !child_token.is_cancelled() && !budget.budget_elapsed() => {
                continuations[index] = Some(continuation);
                pending_sources.push_back(index);
                let queued = queued_set_scans.fetch_add(1, Ordering::AcqRel).saturating_add(1);
                record_set_scans_queued(queued);
            }
            Ok(_) => {}
            Err(err) => {
                error!(
                    target: "rustfs::scanner::io",
                    event = EVENT_SCANNER_SET_STATE,
                    component = LOG_COMPONENT_SCANNER,
                    subsystem = LOG_SUBSYSTEM_IO,
                    state = "set_task_join_failed",
                    error = %err,
                    "Scanner set task join failed"
                );
                let mut first_err = first_err_mutex.lock().await;
                record_set_scan_failure(&mut first_err, scanner_task_join_error("scanner set", err));
            }
        }
    }
    for failure in &source_failures {
        for (aggregate, source) in [
            (&bucket_failures.hard, &failure.hard),
            (&bucket_failures.partial, &failure.partial),
            (&bucket_failures.partial_carried, &failure.partial_carried),
            (&bucket_failures.namespace_not_found, &failure.namespace_not_found),
        ] {
            let pending = source.lock().await.clone();
            aggregate.lock().await.extend(pending);
        }
    }
    record_set_scan_concurrency_limit(0);
    record_set_scans_queued(0);
    record_set_scans_active(0);
    #[cfg(test)]
    if let Some(hook) = post_walk_hook {
        hook();
    }
    #[cfg(test)]
    if let Some(gate) = post_walk_gate {
        let _ = gate.await;
    }

    let first_err = first_err_mutex.lock().await.take();
    let has_set_failure = first_err.is_some();
    if site_repl_audited && !child_token.is_cancelled() && !has_set_failure {
        global_metrics().record_scanner_source_executed(rustfs_scanner_metrics::metrics::ScannerWorkSource::SiteReplication, 1);
    }
    // Every collector has joined; transfer the caches without duplicating their trees.
    let (results, observed_slots) = std::mem::take(&mut *results_mutex.lock().await);
    let completed_all_sets = bucket_plan_complete && scanner_results_form_complete_snapshot(&results, &expected_sources);
    let result = finalize_nsscanner_result(&results, first_err);
    let failed_buckets = bucket_failures.hard.lock().await.clone();
    let partial_buckets = bucket_failures.partial.lock().await.clone();
    let carried_partial_buckets = bucket_failures.partial_carried.lock().await.clone();
    let namespace_not_found_buckets = bucket_failures.namespace_not_found.lock().await.clone();
    let scan_scope_matches = scanner_results_match_scan_scope(&results, &expected_sources);
    let has_uncarried_partial = partial_buckets.iter().any(|bucket| !carried_partial_buckets.contains(bucket));
    let bucket_scan_status = scanner_bucket_scan_status(
        !failed_buckets.is_empty(),
        scan_scope_matches && has_uncarried_partial,
        scan_scope_matches && !namespace_not_found_buckets.is_empty(),
        scan_scope_matches && !partial_buckets.is_empty(),
    );
    let cold_zero_walk_oracle = scanner_cycle_cold_zero_walk_oracle(
        &scan_scope,
        &all_buckets,
        completed_all_sets,
        scan_scope_matches,
        bucket_scan_status,
        cold_zero_walk_reuse_observed.load(Ordering::Acquire),
    );
    let segment_reuse_activation_preflight = scanner_segment_reuse_activation_preflight_for_cycle(
        &dirty_usage_snapshot,
        scanner_durable_segment_invalidation_evidence(&dirty_usage_snapshot, &results, &expected_sources),
        distributed,
        distributed_segment_invalidation_evidence,
        cold_zero_walk_oracle,
    );
    segment_reuse_activation_preflight.record_observation(ScannerPrefixReuseStage::CycleCompletion);
    let pending_maintenance_work = pending_maintenance_work_for_cycle(&pending_maintenance_work, &results);
    let observed_cycle_floor = cache_cycle_floor.load(Ordering::Acquire);
    let required_cycle_floor = (observed_cycle_floor > want_cycle).then_some(observed_cycle_floor);
    let budget_elapsed = budget.budget_elapsed();
    // A mixed-plan tail can save its checkpoint without producing a root
    // candidate. Do not infer progress from an arbitrary missing update, or
    // let a successful set hide another set's worker/persistence failure.
    let partial_bucket_progress = !owner_ctx.is_cancelled()
        && scanner_partial_progress_is_usable(
            bucket_plan_complete,
            scan_scope_matches,
            bucket_scan_status,
            has_set_failure,
            !namespace_not_found_buckets.is_empty(),
        );
    let dirty_usage_status = dirty_usage_snapshot_status(&dirty_usage_snapshot);
    // Check the movement barrier before sampling either edge. The two RPC
    // windows are single observations; publication never waits for silence.
    let publication_blocked = store.scanner_data_usage_publication_blocked().await;
    // A degraded walk can report a complete observation, but a mixed or
    // partial checkpoint still needs a fresh sweep before reporting usage.
    if checkpoint_only
        || (!baseline_activity_verified && (!completed_all_sets || bucket_scan_status != ScannerBucketScanStatus::Complete))
    {
        result?;
        return Ok(unverified_activity_cycle(publication_blocked)
            .with_publication_epoch(publication_epoch)
            .with_partial_bucket_progress(partial_bucket_progress)
            .with_failed_dirty_usage(has_set_failure || !failed_buckets.is_empty())
            .with_pending_maintenance_work(pending_maintenance_work)
            .with_required_cycle_floor(required_cycle_floor));
    }
    let remote_certification_attempted = remote_start.is_some();
    let (remote_certification, activity_status, remote_publication_lease_targets) = if !baseline_activity_verified {
        let (activity_status, remote_publication_lease_targets) = degraded_post_walk_activity_status(publication_blocked);
        (None, activity_status, remote_publication_lease_targets)
    } else {
        let post_activity_before = probe_scanner_cycle_activity(
            store,
            distributed,
            #[cfg(test)]
            peer_observations.as_ref(),
        )
        .await;
        let (remote_certification, post_activity) = match (remote_start, post_activity_before) {
            (Some(start), Ok(before)) => {
                let (post_walk, after) = observe_remote_dirty_usage_window(
                    store,
                    &before,
                    "post_walk_snapshot",
                    leader_epoch,
                    want_cycle,
                    #[cfg(test)]
                    peer_observations.as_ref(),
                )
                .await;
                (
                    post_walk.and_then(|post_walk| ScannerRemoteDirtyUsageCertification::new(start, post_walk)),
                    after,
                )
            }
            (_, after) => (None, after),
        };
        let (activity_status, remote_publication_lease_targets) = scanner_cycle_activity_status(
            &activity_before,
            post_activity,
            publication_blocked,
            remote_certification.as_ref(),
            remote_certification_attempted,
        );
        (remote_certification, activity_status, remote_publication_lease_targets)
    };
    let mut registry_changed = false;
    let mut coverage_accounted = true;
    for (source, cache) in source_failures.iter().zip(&results) {
        let replan = source.registry_replan.lock().await;
        registry_changed |= !replan.mismatched_buckets.is_empty();
        coverage_accounted &= replan.gaps_accounted || (cache.info.snapshot_complete && cache.info.last_update.is_some());
    }
    if registry_changed {
        result?;
        let status = classify_tier_registry_change(
            bucket_plan_complete
                && scan_scope_matches
                && coverage_accounted
                && !has_set_failure
                && namespace_not_found_buckets.is_empty(),
            owner_ctx.is_cancelled(),
            bucket_scan_status,
            dirty_usage_status,
            activity_status,
        );
        // Return before preparing any usage candidate, ACK or watch retirement.
        // The superseded path advances only the fenced cursor and paces retries.
        return Ok(ScannerCycleResult::new(status, None)
            .with_partial_stage(Some("tier_registry_changed"))
            .with_publication_epoch(publication_epoch)
            .with_remote_publication_lease_targets(remote_publication_lease_targets)
            .with_failed_dirty_usage(has_set_failure || !failed_buckets.is_empty())
            .with_pending_maintenance_work(true)
            .with_required_cycle_floor(required_cycle_floor));
    }
    let all_bucket_names = all_buckets.iter().map(|bucket| bucket.name.clone()).collect::<Vec<_>>();
    let completed_candidate = completed_usage_candidate(
        &results,
        &ScannerSnapshotScope {
            sources: &expected_sources,
            buckets: &all_bucket_names,
            identity: ScannerSnapshotIdentity {
                cycle: want_cycle,
                leader_epoch,
                plan_digest: scan_plan_digest,
                coverage_digest: bucket_coverage_digest,
                tier_registry_generation: Some(tier_registry_generation),
            },
        },
        &tier_registry.names,
        bucket_plan_complete,
        owner_ctx.is_cancelled(),
    );
    let candidate_rejection = completed_candidate.as_ref().err().copied();
    let mut completed_usage = completed_candidate.ok();
    if let (Some(candidate), Some(baseline)) = (
        completed_usage.as_mut(),
        persisted_usage_baseline
            .as_ref()
            .and_then(|bytes| serde_json::from_slice::<DataUsageInfo>(bytes).ok()),
    ) {
        candidate.retain_carried_certifications(&baseline);
    }
    let observational_usage = completed_usage
        .is_none()
        .then(|| {
            observational_data_usage_info(
                &results,
                &expected_sources,
                &all_bucket_names,
                &tier_registry.names,
                scan_plan_digest,
                want_cycle,
                leader_epoch,
            )
        })
        .flatten();
    let structurally_complete_snapshot = result.is_ok() && completed_all_sets && completed_usage.is_some();
    let cycle_status = classify_nsscanner_cycle(
        structurally_complete_snapshot,
        owner_ctx.is_cancelled(),
        bucket_scan_status,
        dirty_usage_status,
        activity_status,
    );
    let partial_stage = if cycle_status == ScannerCycleStatus::Incomplete
        && result.is_ok()
        && !budget_elapsed
        && !owner_ctx.is_cancelled()
    {
        let slots =
            set_disks
                .iter()
                .zip(&results)
                .zip(&observed_slots)
                .enumerate()
                .map(|(index, ((set, snapshot), observed))| {
                    (index, DataUsageCacheSource::new(set.pool_index, set.set_index), *observed, snapshot)
                });
        let summary = summarize_collector_slots(slots, want_cycle, leader_epoch, scan_plan_digest);
        let mut stage = summary.partial_stage(
            bucket_plan_complete,
            bucket_scan_status,
            dirty_usage_status,
            scan_scope_matches,
            candidate_rejection,
        );
        // A fully traversed mixed-plan observation needs another certification sweep. Only
        // attribute the stop to that fence when every uncarried bucket has fresh source evidence.
        if stage == "bucket_walk_incomplete"
            && let Some((snapshot, _)) = &observational_usage
            && partial_buckets.difference(&carried_partial_buckets).all(|bucket| {
                snapshot
                    .usage_snapshot_bucket_observations
                    .get(bucket)
                    .is_some_and(|observation| {
                        observation
                            .sources
                            .iter()
                            .all(|source| source.scanner_epoch == leader_epoch && source.scanner_cycle == want_cycle)
                            && observation
                                .sources
                                .iter()
                                .any(|source| source.started_plan != source.requested_plan)
                    })
            })
        {
            stage = "mixed_plan_recertification_pending";
        }
        let sample = summary.sample;
        let source_difference = summary.source_difference_sample;
        let sample_snapshot = sample.filter(|sample| sample.observed).map(|sample| sample.snapshot);
        warn!(
            target: "rustfs::scanner::io",
            event = EVENT_SCANNER_SET_STATE,
            component = LOG_COMPONENT_SCANNER,
            subsystem = LOG_SUBSYSTEM_IO,
            state = "incomplete_cycle_collector_summary",
            partial_stage = stage,
            cycle = want_cycle,
            leader_epoch,
            configured_sets = set_disks.len(),
            expected_sources = expected_sources.len(),
            collector_slots = results.len(),
            bucket_plan_complete,
            listing_topology_complete,
            listing_divergent_buckets = ?listing_divergent_buckets,
            scan_scope_matches,
            completed_candidate_present = completed_usage.is_some(),
            structurally_complete_snapshot,
            bucket_scan_status = ?bucket_scan_status,
            dirty_usage_status = ?dirty_usage_status,
            activity_status = ?activity_status,
            has_set_failure,
            observed_slots = summary.observed,
            unobserved_slots = summary.unobserved,
            observed_incomplete_slots = summary.incomplete,
            observed_missing_last_update_slots = summary.missing_last_update,
            observed_missing_source_slots = summary.missing_source,
            observed_slot_source_differs = summary.source_mismatch,
            slot_source_difference_omitted = summary.source_mismatch.saturating_sub(usize::from(source_difference.is_some())),
            slot_source_difference_index = source_difference.map(|sample| sample.index),
            slot_source_difference_expected_pool = source_difference.map(|sample| sample.expected.pool_index),
            slot_source_difference_expected_set = source_difference.map(|sample| sample.expected.set_index),
            slot_source_difference_snapshot_pool = source_difference.and_then(|sample| sample.snapshot.info.source.map(|source| source.pool_index)),
            slot_source_difference_snapshot_set = source_difference.and_then(|sample| sample.snapshot.info.source.map(|source| source.set_index)),
            observed_cycle_mismatch_slots = summary.cycle_mismatch,
            observed_epoch_mismatch_slots = summary.epoch_mismatch,
            observed_missing_plan_slots = summary.missing_plan,
            observed_plan_mismatch_slots = summary.plan_mismatch,
            anomalous_slots = summary.anomalous,
            sample_omitted_slots = summary.anomalous.saturating_sub(usize::from(sample.is_some())),
            sample_slot = sample.map(|sample| sample.index),
            sample_expected_pool = sample.map(|sample| sample.expected.pool_index),
            sample_expected_set = sample.map(|sample| sample.expected.set_index),
            sample_observed = sample.map(|sample| sample.observed),
            sample_snapshot_source_pool = sample_snapshot.and_then(|snapshot| snapshot.info.source.map(|source| source.pool_index)),
            sample_snapshot_source_set = sample_snapshot.and_then(|snapshot| snapshot.info.source.map(|source| source.set_index)),
            sample_snapshot_complete = sample_snapshot.map(|snapshot| snapshot.info.snapshot_complete),
            sample_snapshot_has_last_update = sample_snapshot.map(|snapshot| snapshot.info.last_update.is_some()),
            sample_snapshot_cycle = sample_snapshot.map(|snapshot| snapshot.info.next_cycle),
            sample_snapshot_leader_epoch = sample_snapshot.map(|snapshot| snapshot.info.leader_epoch),
            sample_snapshot_has_plan = sample_snapshot.map(|snapshot| snapshot.info.scan_plan_digest.is_some()),
            sample_snapshot_plan_matches = sample_snapshot.and_then(|snapshot| snapshot.info.scan_plan_digest.map(|plan| plan == scan_plan_digest)),
            "Scanner recorded collector observations for an incomplete cycle"
        );
        Some(stage)
    } else {
        None
    };
    // Certification is per bucket: the pending set is read after the
    // guardrail verdict so a bucket written during the walk is reported in
    // the same publication that certifies the others. A bucket whose walk
    // stopped early is pending for the same reason: the publication carries
    // its last certified value, not this walk's (a `Complete` cycle has only
    // carried partial buckets, see `classify_nsscanner_cycle`).
    let mut uncertified_buckets = failed_buckets.union(&partial_buckets).cloned().collect::<HashSet<_>>();
    let local_pending_buckets = pending_dirty_usage_buckets(&dirty_usage_snapshot.buckets);
    uncertified_buckets.extend(local_pending_buckets.iter().cloned());
    let completions = match bucket_completions {
        Some(completions) => completions.lock().await.clone(),
        None => ScannerBucketCompletions::new(),
    };
    let watch_completions = bucket_failures.usage_watch_completions.lock().await.clone();
    let mut usage_watch_proofs = BTreeMap::<String, ScannerUsageWatchProof>::new();
    let mut invalid_watch_buckets = HashSet::new();
    for (source, buckets) in &watch_completions {
        for (bucket, proof) in buckets {
            if !completions
                .get(source)
                .is_some_and(|completed| completed.contains_key(bucket))
            {
                continue;
            }
            if let Some(previous) = usage_watch_proofs.insert(bucket.clone(), proof.clone())
                && previous.digest() != proof.digest()
            {
                invalid_watch_buckets.insert(bucket.clone());
            }
        }
    }
    if activity_status == ScannerCycleActivityStatus::Unchanged {
        for (bucket, proof) in &usage_watch_proofs {
            let valid = store.scanner_verify_usage_watches(std::slice::from_ref(proof)).await;
            if !valid {
                invalid_watch_buckets.insert(bucket.clone());
            }
        }
    }
    uncertified_buckets.extend(invalid_watch_buckets.iter().cloned());
    let mut ended_sweeps = completions.clone();
    for result in &results {
        let Some(source) = result.info.source else {
            continue;
        };
        for (bucket, observation) in &result.info.scan_bucket_observations {
            if observation.completed_epoch == leader_epoch && observation.completed_cycle == want_cycle {
                ended_sweeps
                    .entry(source)
                    .or_default()
                    .insert(bucket.clone(), observation.identity.bucket_incarnation);
            }
        }
    }
    let completed_buckets = all_bucket_names
        .iter()
        .filter(|bucket| peer_certification::bucket_completed_in_all_sources(bucket, &expected_sources, &ended_sweeps).is_some())
        .cloned()
        .collect::<HashSet<_>>();
    let usage_watch_retirements = watch_completions
        .values()
        .flat_map(|buckets| buckets.iter())
        .filter(|(bucket, _)| completed_buckets.contains(*bucket))
        .map(|(_, proof)| (proof.digest().0, proof.clone()))
        .collect::<BTreeMap<_, _>>()
        .into_values()
        .collect();
    let coverage_pending_buckets = all_bucket_names
        .iter()
        .filter(|bucket| {
            dirty_usage_snapshot.buckets.contains_key(bucket.as_str())
                && peer_certification::bucket_completed_in_all_sources(bucket, &expected_sources, &completions).is_none()
        })
        .cloned()
        .collect::<ScannerCyclePendingBuckets>();
    uncertified_buckets.extend(coverage_pending_buckets.iter().cloned());
    let (certified_acknowledgements, remote_pending_buckets) = remote_certification.as_ref().map_or_else(
        || (Vec::new(), ScannerCyclePendingBuckets::new()),
        |proof| proof.classify_buckets(&expected_sources, &completions, &uncertified_buckets),
    );
    let scoped_remote_dirty_usage_pending = !remote_pending_buckets.is_empty();
    uncertified_buckets.extend(remote_pending_buckets.iter().cloned());
    let pending_buckets = if cycle_status == ScannerCycleStatus::Complete {
        let mut pending = local_pending_buckets;
        pending.extend(partial_buckets.iter().cloned());
        pending.extend(coverage_pending_buckets);
        pending.extend(remote_pending_buckets);
        pending.extend(invalid_watch_buckets);
        pending
    } else {
        ScannerCyclePendingBuckets::new()
    };
    usage_watch_proofs.retain(|bucket, _| !uncertified_buckets.contains(bucket));
    let certified_buckets_update = if completed_usage.is_none()
        && cycle_status != ScannerCycleStatus::Complete
        && activity_status == ScannerCycleActivityStatus::Unchanged
        && (!distributed || remote_certification.is_some())
        && !owner_ctx.is_cancelled()
    {
        let baseline = persisted_usage_baseline
            .as_ref()
            .and_then(|bytes| serde_json::from_slice::<DataUsageInfo>(bytes).ok());
        let movement = store.scanner_data_usage_movement_generation().await;
        let layouts = current_source_layouts(store, &expected_sources).unwrap_or_default();
        if let (Some(baseline), Some(movement)) = (baseline, movement) {
            let scope = ScannerSnapshotScope {
                sources: &expected_sources,
                buckets: &all_bucket_names,
                identity: ScannerSnapshotIdentity {
                    cycle: want_cycle,
                    leader_epoch,
                    plan_digest: scan_plan_digest,
                    coverage_digest: bucket_coverage_digest,
                    tier_registry_generation: Some(tier_registry_generation),
                },
            };
            certified_buckets_candidate(
                &results,
                &scope,
                &completions,
                &uncertified_buckets,
                &baseline,
                cache::CertifiedBucketPublicationScope {
                    sources: layouts,
                    movement_generation: movement,
                },
                &tier_registry.names,
            )
        } else {
            None
        }
    } else {
        None
    };
    let has_certified_bucket_update = certified_buckets_update.is_some();
    if cycle_status != ScannerCycleStatus::Complete && !has_certified_bucket_update {
        usage_watch_proofs.clear();
    }
    // A verified empty scoped ACK cannot become a whole-generation ACK. Old
    // peers need every bucket freshly completed and no pending responsibility.
    let legacy_ack_allowed = pending_buckets.is_empty()
        && all_bucket_names
            .iter()
            .all(|bucket| peer_certification::bucket_completed_in_all_sources(bucket, &expected_sources, &completions).is_some());
    let legacy_remote_dirty_usage_pending = remote_certification.is_none()
        && (cycle_status != ScannerCycleStatus::Complete || remote_certification_attempted || !legacy_ack_allowed)
        && (!remote_dirty_usage_acknowledgements.is_empty()
            || !crate::scanner::scanner_dirty_usage_acknowledgements(&activity_before).is_empty());
    let remote_dirty_usage_pending = scoped_remote_dirty_usage_pending || legacy_remote_dirty_usage_pending;
    let remote_dirty_usage_acknowledgements = if cycle_status != ScannerCycleStatus::Complete {
        Vec::new()
    } else if remote_certification.is_some() {
        certified_acknowledgements
    } else if remote_certification_attempted || !legacy_ack_allowed {
        Vec::new()
    } else if !remote_dirty_usage_acknowledgements.is_empty() {
        remote_dirty_usage_acknowledgements
    } else if scan_scope.is_default() {
        crate::scanner::scanner_dirty_usage_acknowledgements(&activity_before)
    } else {
        Vec::new()
    };
    let mut publication_expectation = None;
    let usage_update_emitted = if let Some(mut candidate) = completed_usage {
        if cycle_status == ScannerCycleStatus::Complete && candidate.needs_completed_history(&pending_buckets) {
            let layouts = current_source_layouts(store, &expected_sources);
            let movement = store.scanner_data_usage_movement_generation().await;
            let history = completed_bucket_history(
                persisted_usage_baseline.as_ref(),
                completed_bucket_baseline,
                movement,
                layouts.as_deref(),
            )?;
            if !candidate.retain_completed_certifications(&history, &pending_buckets) {
                return Err(Error::other("completed usage history totals overflow"));
            }
        }
        let (data_usage_info, expectation) = candidate.prepare(cycle_status, &pending_buckets);
        publication_expectation = expectation;
        #[cfg(feature = "e2e-test-hooks")]
        {
            let digests = publication_expectation
                .as_ref()
                .map(ScannerPublicationExpectation::e2e_digests);
            let scanned_buckets = completions
                .values()
                .flat_map(|buckets| buckets.keys().cloned())
                .collect::<BTreeSet<_>>();
            let mut set_coverage = completions.iter().collect::<Vec<_>>();
            set_coverage.sort_by_key(|(source, _)| (source.pool_index, source.set_index));
            let _ = crate::e2e_barrier::checkpoint(
                "cycle_candidate",
                serde_json::json!({
                    "epoch": leader_epoch,
                    "cycle": want_cycle,
                    "scan_mode": if scan_mode == HealScanMode::Deep { "deep" } else { "normal" },
                    "requested_scope": requested_scope,
                    "selected_scope": e2e_scope_observation(&scan_scope),
                    "scanned_buckets": scanned_buckets,
                    "pending_buckets": data_usage_info.usage_snapshot_pending_buckets,
                    "converged": data_usage_info.usage_snapshot_converged,
                    "status": match cycle_status {
                        ScannerCycleStatus::Complete => "complete",
                        ScannerCycleStatus::Incomplete => "incomplete",
                        ScannerCycleStatus::Superseded => "superseded",
                        ScannerCycleStatus::Deferred(_) => "deferred",
                    },
                    "candidate_sha256": digests.as_ref().map(|digests| &digests.0),
                    "coverage_sha256": digests.as_ref().map(|digests| &digests.1),
                    "peer_certification": remote_certification.is_some(),
                    "certified_peers": remote_certification.as_ref().map(|proof| {
                        proof.post_walk.peers.iter().map(|(host, peer)| serde_json::json!({
                            "host": host, "owner_id": peer.owner_id, "instance_id": peer.instance_id,
                        })).collect::<Vec<_>>()
                    }).unwrap_or_default(),
                    "set_coverage": set_coverage.into_iter().map(|(source, buckets)| serde_json::json!({
                        "pool": source.pool_index,
                        "set": source.set_index,
                        "buckets": buckets.keys().cloned().collect::<BTreeSet<_>>(),
                        "bucket_incarnations": buckets,
                    })).collect::<Vec<_>>(),
                    "acks": crate::e2e_barrier::acknowledgement_observations(&remote_dirty_usage_acknowledgements),
                }),
            )
            .await;
        }
        if should_publish_observational_snapshot(cycle_status) {
            super::io_cache::pace_scanner_cache_save_for_foreground(
                &child_token,
                publish_observational_snapshot(&updates, data_usage_info),
            )
            .await?
        } else {
            super::io_cache::pace_scanner_cache_save_for_foreground(
                &child_token,
                publish_usage_snapshot(&updates, cycle_status, &pending_buckets, data_usage_info),
            )
            .await?
        }
    } else if let Some(certified_update) = certified_buckets_update {
        let trailing_observation = if !owner_ctx.is_cancelled()
            && updates.max_capacity() >= 2
            && let Some((mut observed_info, _)) = observational_usage
        {
            observed_info
                .usage_snapshot_bucket_observations
                .retain(|bucket, _| !certified_update.buckets_usage.contains_key(bucket));
            if observed_info.usage_snapshot_bucket_observations.is_empty() {
                None
            } else {
                // Keep the mixed-cycle companion display-only: certified bucket
                // rows live in the certified sidecar, and stripping partial-set
                // `buckets_usage` prevents subset sums from backfilling quota
                // baselines or overriding authoritative totals.
                observed_info.buckets_usage.clear();
                observed_info.bucket_sizes.clear();
                observed_info.buckets_count = 0;
                observed_info.objects_total_count = 0;
                observed_info.versions_total_count = 0;
                observed_info.delete_markers_total_count = 0;
                observed_info.objects_total_size = 0;
                observed_info.tier_stats = None;
                observed_info.unknown_tier_stats = None;
                for state in &mut observed_info.usage_snapshot_set_states {
                    if !state.tombstone && state.scanner_cycle.is_some() {
                        state.complete = false;
                        state.observation_only = true;
                    } else {
                        state.observation_only = false;
                    }
                }
                if !distributed
                    && result.is_ok()
                    && bucket_plan_complete
                    && scan_scope_matches
                    && !publication_blocked
                    && dirty_usage_status == DirtyUsageSnapshotStatus::Current
                    && activity_status == ScannerCycleActivityStatus::Unchanged
                {
                    for (bucket, observation) in &mut observed_info.usage_snapshot_bucket_observations {
                        if !uncertified_buckets.contains(bucket)
                            && observation.completed_at >= walk_started_at
                            && observation.sources.iter().all(|source| {
                                (source.scanner_epoch, source.scanner_cycle) == (leader_epoch, want_cycle)
                                    && source.started_plan == source.requested_plan
                            })
                            && peer_certification::bucket_completed_in_all_sources(bucket, &expected_sources, &completions)
                                .is_some()
                        {
                            observation.local_walk_started_at = Some(walk_started_at);
                        }
                    }
                }
                Some(observed_info)
            }
        } else {
            None
        };
        // Persist certified bucket updates first so a slow or lease-bounded
        // display-only observation never starves authoritative bucket history.
        super::io_cache::pace_scanner_cache_save_for_foreground(&child_token, send_data_usage_update(&updates, certified_update))
            .await?;
        if !owner_ctx.is_cancelled()
            && let Some(observed_info) = trailing_observation
            && let Err(err) = super::io_cache::pace_scanner_cache_save_for_foreground(
                &child_token,
                publish_observational_snapshot(&updates, observed_info),
            )
            .await
        {
            debug!(
                target: "rustfs::scanner",
                event = super::EVENT_SCANNER_SET_STATE,
                component = LOG_COMPONENT_SCANNER,
                subsystem = LOG_SUBSYSTEM_IO,
                state = "trailing_observation_skipped",
                error = %err,
                "Skipping best-effort mixed-cycle observational snapshot after certified update was queued"
            );
        }
        true
    } else if !owner_ctx.is_cancelled()
        && let Some((mut data_usage_info, _)) = observational_usage
    {
        // One process owns the request-side usage overlay and its clock in this mode.
        // Its pre-walk writes may yield to a new, unshaded bucket observation. Any
        // later write still wins. This carries no quota or dirty-ACK authority.
        if !distributed
            && result.is_ok()
            && bucket_plan_complete
            && scan_scope_matches
            && !publication_blocked
            && dirty_usage_status == DirtyUsageSnapshotStatus::Current
            && activity_status == ScannerCycleActivityStatus::Unchanged
        {
            for (bucket, observation) in &mut data_usage_info.usage_snapshot_bucket_observations {
                if !uncertified_buckets.contains(bucket)
                    && observation.completed_at >= walk_started_at
                    && observation.sources.iter().all(|source| {
                        (source.scanner_epoch, source.scanner_cycle) == (leader_epoch, want_cycle)
                            && source.started_plan == source.requested_plan
                    })
                    && peer_certification::bucket_completed_in_all_sources(bucket, &expected_sources, &completions).is_some()
                {
                    observation.local_walk_started_at = Some(walk_started_at);
                }
            }
        }
        super::io_cache::pace_scanner_cache_save_for_foreground(
            &child_token,
            publish_observational_snapshot(&updates, data_usage_info),
        )
        .await?
    } else {
        false
    };
    // A walk that stopped early certifies nothing: the bucket keeps its
    // dirty generation like a failed one and is walked again next cycle.
    let dirty_usage_clear = should_clear_dirty_usage_snapshot(
        result.is_ok(),
        structurally_complete_snapshot,
        activity_status == ScannerCycleActivityStatus::Unchanged,
        &dirty_usage_snapshot.buckets,
        &uncertified_buckets,
    );
    result?;
    if cycle_status == ScannerCycleStatus::Complete {
        complete_tier_registry_cycle(want_cycle, leader_epoch);
    }
    Ok(ScannerCycleResult::new(cycle_status, dirty_usage_clear)
        .with_partial_stage(partial_stage)
        .with_usage_watch_proofs(usage_watch_proofs.into_values().collect())
        .with_usage_watch_retirements(usage_watch_retirements)
        .with_publication_epoch(publication_epoch)
        .with_activity_digest(activity_digest)
        .with_activity_baseline(activity_before)
        .with_pending_dirty_usage_buckets(pending_buckets.len())
        .with_usage_update_emitted(usage_update_emitted)
        .with_certified_bucket_update(has_certified_bucket_update)
        .with_partial_bucket_progress(partial_bucket_progress)
        .with_remote_publication_lease_targets(remote_publication_lease_targets)
        .with_remote_dirty_usage_acknowledgements(remote_dirty_usage_acknowledgements)
        .with_remote_dirty_usage_certification(remote_certification)
        .with_remote_dirty_usage_pending(remote_dirty_usage_pending)
        .with_distributed_segment_invalidation_evidence(distributed_segment_invalidation_evidence)
        .with_segment_reuse_activation_preflight(segment_reuse_activation_preflight)
        .with_failed_dirty_usage(!failed_buckets.is_empty())
        .with_pending_maintenance_work(pending_maintenance_work)
        .with_required_cycle_floor(required_cycle_floor)
        .with_scope_fallback(scope_fallback)
        .with_publication_expectation(publication_expectation))
}

#[cfg(feature = "e2e-test-hooks")]
fn e2e_scope_observation(scope: &ScannerBucketScanScope) -> serde_json::Value {
    match &scope.selected_buckets {
        Some(buckets) => serde_json::json!({"kind": "buckets", "buckets": buckets.iter().collect::<BTreeSet<_>>()}),
        None => serde_json::json!({"kind": "all"}),
    }
}

fn classify_tier_registry_change(
    coverage_accounted: bool,
    cancelled: bool,
    bucket_status: ScannerBucketScanStatus,
    dirty_status: DirtyUsageSnapshotStatus,
    activity_status: ScannerCycleActivityStatus,
) -> ScannerCycleStatus {
    // A reported partial walk is unfinished work for the next registry. A
    // hard failure or unexplained missing root cannot authorize a cursor advance.
    if activity_status == ScannerCycleActivityStatus::Unverified {
        return ScannerCycleStatus::Deferred(ScannerCycleDeferReason::ActivityBaselineUnavailable);
    }
    if coverage_accounted
        && !cancelled
        && dirty_status != DirtyUsageSnapshotStatus::Unverified
        && matches!(
            bucket_status,
            ScannerBucketScanStatus::Complete | ScannerBucketScanStatus::Partial | ScannerBucketScanStatus::PartialCarried
        )
    {
        ScannerCycleStatus::Superseded
    } else {
        ScannerCycleStatus::Incomplete
    }
}

fn unverified_activity_cycle(publication_blocked: bool) -> ScannerCycleResult {
    let reason = if publication_blocked {
        ScannerCycleDeferReason::DataMovement
    } else {
        ScannerCycleDeferReason::ActivityBaselineUnavailable
    };
    ScannerCycleResult::new(ScannerCycleStatus::Deferred(reason), None)
}

#[cfg(test)]
mod collector_summary_tests {
    use super::*;

    const PLAN: DataUsageScanPlanDigest = DataUsageScanPlanDigest([4; 32]);

    #[tokio::test]
    #[serial_test::serial]
    async fn scanner_checkpoint_resumes_without_peer_activity_or_usage_publication() {
        use crate::data_usage_define::{DATA_USAGE_BLOOM_NAME_PATH, DATA_USAGE_CACHE_NAME};
        use crate::storage_api::scan::{BucketOperations as _, MakeBucketOptions, ObjectIO as _};
        use crate::{ScannerObjectOptions, ScannerPutObjReader};

        const BUCKET: &str = "degraded-bucket";
        let (_dir, store) = super::super::tests::setup_local_scanner_store(1, 1).await;
        clear_dirty_usage_buckets_for_tests();
        store
            .make_bucket(BUCKET, &MakeBucketOptions::default())
            .await
            .expect("create bucket");
        for key in ["prefix-1/object", "prefix-2/object", "prefix-3/object"] {
            let mut object = ScannerPutObjReader::from_vec(vec![7; 32]);
            store
                .put_object(BUCKET, key, &mut object, &ScannerObjectOptions::default())
                .await
                .expect("put object");
        }
        super::super::tests::wait_for_namespace_commit_tails(&store).await;
        record_dirty_usage_bucket(BUCKET);

        let persist_fence = |epoch| {
            crate::save_config(
                store.clone(),
                &DATA_USAGE_BLOOM_NAME_PATH,
                crate::scanner::encode_scanner_cycle_fence_for_test(1, epoch),
            )
        };
        let request =
            |owner_ctx, budget: Arc<ScannerCycleBudget>, updates, leader_epoch, peer_observations| ScannerCycleRequest {
                owner_ctx,
                ctx: budget.token(),
                budget,
                updates,
                want_cycle: 1,
                leader_epoch,
                scan_mode: HealScanMode::Normal,
                scan_scope: ScannerBucketScanScope::default(),
                persisted_usage_baseline: None,
                completed_bucket_baseline: Ok(None),
                observed_usage_candidate: None,
                requires_full_scan: true,
                service_cohort: None,
                resolved_scope_observer: None,
                post_walk_hook: None,
                post_walk_gate: None,
                peer_observations,
            };
        persist_fence(4).await.expect("persist incumbent fence");
        let owner = CancellationToken::new();
        let budget = ScannerCycleBudget::new_with_progress_tracking(
            &owner,
            ScannerCycleBudgetConfig {
                max_objects: Some(1),
                ..Default::default()
            },
        );
        budget.use_production_drain_grace_for_tests();
        let (updates, _receiver) = mpsc::channel(1);
        nsscanner_with_storage_status_scoped(store.as_ref(), request(owner, budget, updates, 4, None))
            .await
            .expect("incumbent must leave a checkpoint");
        let mut cache = DataUsageCache::default();
        cache
            .load(store.pools[0].disk_set[0].clone(), &format!("{BUCKET}/{DATA_USAGE_CACHE_NAME}"))
            .await
            .expect("read the durable checkpoint");
        assert!(cache.has_scan_position());
        assert_eq!(cache.info.leader_epoch, 4);

        persist_fence(5).await.expect("persist successor fence");
        let before = global_metrics().report().await;
        let owner = CancellationToken::new();
        let budget = ScannerCycleBudget::new(&owner, ScannerCycleBudgetConfig::default());
        let (updates, mut receiver) = mpsc::channel(1);
        let peers = ScannerCyclePeerObservations {
            activity: Arc::new(|| {
                BTreeMap::from([(
                    crate::scanner::LOCAL_SCANNER_ACTIVITY_NODE.to_owned(),
                    crate::scanner::scanner_node_activity_for_tests("unverified-peer", 1, 1, false),
                )])
            }),
            dirty_usage: Arc::new(Vec::new),
            scoped_ack_capable: true,
        };
        let result = nsscanner_with_storage_status_scoped(store.as_ref(), request(owner, budget, updates, 5, Some(peers)))
            .await
            .expect("checkpoint-only cycle");

        let after = global_metrics().report().await;
        assert!(after.versions_scanned > before.versions_scanned);
        assert!(after.scan_checkpoint_used > before.scan_checkpoint_used);
        assert_eq!(
            result.status,
            ScannerCycleStatus::Deferred(ScannerCycleDeferReason::ActivityBaselineUnavailable)
        );
        assert!(!result.has_usage_update());
        assert!(receiver.try_recv().is_err());
        assert!(result.remote_publication_lease_targets().is_empty());
        assert!(result.usage_watch_proofs().is_empty());
        assert!(!result.has_dirty_usage_to_acknowledge());
        assert!(result.clear_verified_usage().is_empty());
        assert!(dirty_usage_buckets_pending());

        let owner = CancellationToken::new();
        let budget = ScannerCycleBudget::new(&owner, ScannerCycleBudgetConfig::default());
        let forced = nsscanner_checkpoint_only(store.as_ref(), owner, budget, 1, 5, HealScanMode::Normal)
            .await
            .expect("checkpoint-only work without the usage floor");
        assert!(!forced.has_usage_update());
        assert!(!forced.has_dirty_usage_to_acknowledge());
        assert!(dirty_usage_buckets_pending());
        clear_dirty_usage_buckets_for_tests();
    }

    fn complete(source: DataUsageCacheSource) -> DataUsageCache {
        DataUsageCache {
            info: DataUsageCacheInfo {
                source: Some(source),
                next_cycle: 7,
                leader_epoch: 11,
                scan_plan_digest: Some(PLAN),
                last_update: Some(SystemTime::now()),
                snapshot_complete: true,
                ..Default::default()
            },
            ..Default::default()
        }
    }

    #[test]
    fn collector_distinguishes_an_unobserved_slot_from_an_observed_default() {
        let default = DataUsageCache::default();
        let first = DataUsageCacheSource::new(0, 0);
        let second = DataUsageCacheSource::new(0, 1);
        let summary = summarize_collector_slots([(0, first, true, &default), (1, second, false, &default)], 7, 11, PLAN);

        assert_eq!((summary.observed, summary.unobserved), (1, 1));
        assert_eq!((summary.incomplete, summary.missing_source), (1, 1));
        assert_eq!(summary.anomalous, 2);
        let sample = summary.sample.expect("a sample should be selected");
        assert_eq!(sample.expected, first);
        assert!(sample.observed, "an observed default is not an unobserved slot");
        assert!(sample.snapshot.info.source.is_none());
    }

    #[test]
    fn collector_reports_source_positions_without_inventing_a_slot_failure() {
        let first = DataUsageCacheSource::new(0, 0);
        let second = DataUsageCacheSource::new(0, 1);
        let first_cache = complete(first);
        let second_cache = complete(second);
        let expected_sources = HashSet::from([first, second]);

        let swapped = [second_cache, first_cache.clone()];
        assert!(scanner_results_match_scan_scope(&swapped, &expected_sources));
        let summary = summarize_collector_slots([(0, first, true, &swapped[0]), (1, second, true, &swapped[1])], 7, 11, PLAN);
        assert_eq!(summary.source_mismatch, 2);
        assert!(summary.sample.is_none(), "different positions alone do not identify a failed slot");
        let difference = summary.source_difference_sample.expect("one bounded position difference");
        assert_eq!(difference.expected, first);
        assert_eq!(difference.snapshot.info.source, Some(second));

        let duplicate = [first_cache.clone(), first_cache];
        assert!(!scanner_results_match_scan_scope(&duplicate, &expected_sources));
        let summary = summarize_collector_slots([(0, first, true, &duplicate[0]), (1, second, true, &duplicate[1])], 7, 11, PLAN);
        assert_eq!(summary.source_mismatch, 1);
        assert!(summary.sample.is_none(), "a duplicate source does not identify which slot caused it");
        let difference = summary.source_difference_sample.expect("one bounded position difference");
        assert_eq!(difference.expected, second);
        assert_eq!(difference.snapshot.info.source, Some(first));
    }

    #[test]
    fn collector_counts_generation_and_plan_differences_without_assigning_a_cause() {
        let first = DataUsageCacheSource::new(0, 0);
        let second = DataUsageCacheSource::new(0, 1);
        let mut older = complete(first);
        older.info.next_cycle = 6;
        older.info.leader_epoch = 10;
        older.info.scan_plan_digest = Some(DataUsageScanPlanDigest([9; 32]));
        let mut missing_plan = complete(second);
        missing_plan.info.scan_plan_digest = None;

        let slots = [(1, second, true, &missing_plan), (0, first, true, &older)];
        let summary = summarize_collector_slots(slots, 7, 11, PLAN);
        assert_eq!((summary.cycle_mismatch, summary.epoch_mismatch), (1, 1));
        assert_eq!((summary.plan_mismatch, summary.missing_plan), (1, 1));
        assert_eq!(summary.anomalous, 2);
        let sample = summary.sample.expect("one deterministic sample");
        assert_eq!(sample.expected, first);
        assert_eq!(sample.snapshot.info.next_cycle, 6);
        assert_eq!(sample.snapshot.info.leader_epoch, 10);
        assert_eq!(sample.snapshot.info.scan_plan_digest, Some(DataUsageScanPlanDigest([9; 32])));

        let missing = summarize_collector_slots([(1, second, true, &missing_plan)], 7, 11, PLAN);
        assert!(
            missing
                .sample
                .expect("missing plan sample")
                .snapshot
                .info
                .scan_plan_digest
                .is_none()
        );
    }

    #[test]
    fn collector_sample_is_bounded_and_complete_slots_do_not_explain_other_incomplete_states() {
        let first = DataUsageCacheSource::new(0, 0);
        let second = DataUsageCacheSource::new(0, 1);
        let first_cache = complete(first);
        let second_cache = complete(second);
        let complete_slots = [(0, first, true, &first_cache), (1, second, true, &second_cache)];

        for (sets_complete, bucket_status, dirty_status) in [
            (false, ScannerBucketScanStatus::PartialCarried, DirtyUsageSnapshotStatus::Current),
            (true, ScannerBucketScanStatus::Partial, DirtyUsageSnapshotStatus::Current),
            (true, ScannerBucketScanStatus::Complete, DirtyUsageSnapshotStatus::Unverified),
        ] {
            assert_eq!(
                classify_nsscanner_cycle(
                    sets_complete,
                    false,
                    bucket_status,
                    dirty_status,
                    ScannerCycleActivityStatus::Unchanged,
                ),
                ScannerCycleStatus::Incomplete
            );
            let summary = summarize_collector_slots(complete_slots, 7, 11, PLAN);
            assert_eq!(summary.anomalous, 0);
            assert!(summary.sample.is_none(), "complete slot observations do not explain another gate");
        }

        let default = DataUsageCache::default();
        let slots = (0..12)
            .rev()
            .map(|index| (index, DataUsageCacheSource::new(0, index), false, &default));
        let summary = summarize_collector_slots(slots, 7, 11, PLAN);
        assert_eq!(summary.unobserved, 12);
        assert_eq!(summary.anomalous, 12);
        assert_eq!(summary.sample.expect("one bounded sample").expected, first);
    }

    #[test]
    fn tier_registry_replan_accepts_accounted_partial_work_and_preserves_failures() {
        let dirty = DirtyUsageSnapshotStatus::Current;
        let activity = ScannerCycleActivityStatus::Unchanged;
        for bucket in [
            ScannerBucketScanStatus::Complete,
            ScannerBucketScanStatus::Partial,
            ScannerBucketScanStatus::PartialCarried,
        ] {
            assert_eq!(
                classify_tier_registry_change(true, false, bucket, dirty, activity),
                ScannerCycleStatus::Superseded
            );
        }
        for (accounted, cancelled, bucket, dirty) in [
            (false, false, ScannerBucketScanStatus::Partial, dirty),
            (true, true, ScannerBucketScanStatus::Complete, dirty),
            (true, false, ScannerBucketScanStatus::Failed, dirty),
            (true, false, ScannerBucketScanStatus::NamespaceNotFound, dirty),
            (true, false, ScannerBucketScanStatus::Complete, DirtyUsageSnapshotStatus::Unverified),
        ] {
            assert_eq!(
                classify_tier_registry_change(accounted, cancelled, bucket, dirty, activity),
                ScannerCycleStatus::Incomplete
            );
        }
        assert_eq!(
            classify_tier_registry_change(
                true,
                false,
                ScannerBucketScanStatus::Partial,
                dirty,
                ScannerCycleActivityStatus::Unverified
            ),
            ScannerCycleStatus::Deferred(ScannerCycleDeferReason::ActivityBaselineUnavailable),
        );
    }

    #[test]
    fn degraded_post_walk_activity_status_preserves_data_movement_veto_and_drops_leases() {
        assert_eq!(
            degraded_post_walk_activity_status(false),
            (ScannerCycleActivityStatus::Unverified, Vec::new())
        );
        assert_eq!(
            degraded_post_walk_activity_status(true),
            (ScannerCycleActivityStatus::Changed, Vec::new())
        );
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn degraded_baseline_runs_observational_walk_without_authoritative_publication_or_acks() {
        use crate::storage_api::scan::{BucketOperations as _, MakeBucketOptions, ObjectIO as _};
        use crate::{ScannerObjectOptions, ScannerPutObjReader};

        let (_dir, store) = super::super::tests::setup_local_scanner_store(1, 1).await;
        clear_dirty_usage_buckets_for_tests();
        store
            .make_bucket("degraded-bucket", &MakeBucketOptions::default())
            .await
            .expect("create bucket");
        let mut reader = ScannerPutObjReader::from_vec(vec![7; 32]);
        store
            .put_object("degraded-bucket", "obj-1", &mut reader, &ScannerObjectOptions::default())
            .await
            .expect("put object");
        super::super::tests::wait_for_namespace_commit_tails(&store).await;
        record_dirty_usage_bucket("degraded-bucket");

        let owner = CancellationToken::new();
        let budget = ScannerCycleBudget::new(&owner, ScannerCycleBudgetConfig::default());
        let (updates, mut receiver) = mpsc::channel(1);
        let peer_observations = ScannerCyclePeerObservations {
            activity: Arc::new(|| {
                BTreeMap::from([(
                    crate::scanner::LOCAL_SCANNER_ACTIVITY_NODE.to_string(),
                    crate::scanner::scanner_node_activity_for_tests("peer-offline", 1, 1, false),
                )])
            }),
            dirty_usage: Arc::new(Vec::new),
            scoped_ack_capable: true,
        };
        let result = nsscanner_with_storage_status_scoped(
            store.as_ref(),
            ScannerCycleRequest {
                owner_ctx: owner,
                ctx: budget.token(),
                budget,
                updates,
                want_cycle: 1,
                leader_epoch: 5,
                scan_mode: HealScanMode::Normal,
                scan_scope: ScannerBucketScanScope::default(),
                persisted_usage_baseline: None,
                completed_bucket_baseline: Ok(None),
                observed_usage_candidate: None,
                requires_full_scan: false,
                service_cohort: None,
                resolved_scope_observer: None,
                post_walk_hook: None,
                post_walk_gate: None,
                peer_observations: Some(peer_observations),
            },
        )
        .await
        .expect("degraded cycle should succeed");

        assert_eq!(
            result.status,
            ScannerCycleStatus::Deferred(ScannerCycleDeferReason::ActivityBaselineUnavailable)
        );
        assert!(result.has_usage_update(), "degraded walk must emit an observational snapshot");
        assert!(result.remote_publication_lease_targets().is_empty());
        assert!(result.usage_watch_proofs().is_empty());
        assert!(!result.has_dirty_usage_to_acknowledge());
        assert!(result.clear_verified_usage().is_empty());
        assert!(dirty_usage_buckets_pending(), "degraded walk must not clear dirty usage");

        let observed = receiver.recv().await.expect("observational update should be emitted");
        assert!(observed.usage_snapshot_observational);
        assert!(!observed.usage_snapshot_complete);
        assert!(observed.usage_snapshot_partial);
        assert_eq!(observed.usage_snapshot_converged, Some(false));
        assert_eq!(observed.objects_total_count, 1);
        assert_eq!(observed.objects_total_size, 32);
        clear_dirty_usage_buckets_for_tests();
    }
}

#[cfg(test)]
mod inventory_settle_tests {
    use super::*;
    use crate::storage_api::ScannerBucketListing;

    fn listing(name: &str, topology_complete: bool) -> ScannerBucketListing {
        ScannerBucketListing {
            buckets: vec![BucketInfo {
                name: name.into(),
                ..Default::default()
            }],
            set_buckets: Vec::new(),
            topology_complete,
            divergent_buckets: Vec::new(),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn heal_divergent_scanner_buckets_heals_bounded_and_refreshes_complete_listing() {
        let token = CancellationToken::new();
        let healthy = listing("healthy", true);
        let unchanged = heal_divergent_scanner_buckets(
            healthy,
            1,
            &token,
            |_| async { panic!("healthy listing must never invoke bucket heal") },
            || async { panic!("healthy listing must never re-list") },
        )
        .await;
        assert!(unchanged.topology_complete);

        let mut initial = listing("live", false);
        initial.divergent_buckets = (0..12).map(|idx| format!("remnant-{idx}")).collect();
        let mut healed = Vec::new();
        let mut relists = 0usize;
        let recovered = heal_divergent_scanner_buckets(
            initial,
            0,
            &token,
            |bucket| {
                healed.push(bucket);
                std::future::ready(Ok(true))
            },
            || {
                relists += 1;
                std::future::ready(Some(listing("live", true)))
            },
        )
        .await;
        assert!(recovered.topology_complete);
        assert_eq!(healed.len(), MAX_DIVERGENT_BUCKET_HEALS_PER_CYCLE);
        assert_eq!(relists, 1);

        // Unchanged heals (e.g. VolumeNotEmpty preserving a non-empty bucket) must not relist,
        // and advancing `want_cycle` must rotate past the first 8 remnants so later buckets never starve.
        let mut rotated_initial = listing("live", false);
        rotated_initial.divergent_buckets = (0..12).map(|idx| format!("remnant-{idx:02}")).collect();
        let mut cycle0_healed = Vec::new();
        let mut cycle0_relists = 0usize;
        let unchanged_cycle0 = heal_divergent_scanner_buckets(
            rotated_initial.clone(),
            0,
            &token,
            |bucket| {
                cycle0_healed.push(bucket);
                std::future::ready(Ok(false))
            },
            || {
                cycle0_relists += 1;
                std::future::ready(Some(listing("live", true)))
            },
        )
        .await;
        assert!(!unchanged_cycle0.topology_complete);
        assert_eq!(cycle0_relists, 0, "no-op VolumeNotEmpty heals must skip relist");
        assert_eq!(cycle0_healed.first().map(String::as_str), Some("remnant-00"));

        let mut cycle1_healed = Vec::new();
        let _ = heal_divergent_scanner_buckets(
            rotated_initial,
            1,
            &token,
            |bucket| {
                cycle1_healed.push(bucket);
                std::future::ready(Ok(false))
            },
            || std::future::ready(None),
        )
        .await;
        assert!(
            cycle1_healed.iter().any(|b| b == "remnant-08") && cycle1_healed.iter().any(|b| b == "remnant-11"),
            "next cycle must rotate past the first 8 remnants so later healable buckets are not starved: {cycle1_healed:?}"
        );

        // An incomplete relist whose `divergent_buckets` dropped to empty (e.g., an offline drive
        // interrupted relist) must be rejected instead of masking the known divergence.
        let mut offline_relist_initial = listing("live", false);
        offline_relist_initial.divergent_buckets = vec!["remnant-a".to_string(), "remnant-b".to_string()];
        let kept_after_offline_relist = heal_divergent_scanner_buckets(
            offline_relist_initial,
            0,
            &token,
            |_| std::future::ready(Ok(true)),
            || std::future::ready(Some(listing("live", false))),
        )
        .await;
        assert!(!kept_after_offline_relist.topology_complete);
        assert_eq!(
            kept_after_offline_relist.divergent_buckets,
            vec!["remnant-a".to_string(), "remnant-b".to_string()],
            "degraded relist with empty divergent_buckets must not overwrite known divergent inventory"
        );

        let mut failed_initial = listing("live", false);
        failed_initial.divergent_buckets = vec!["remnant-err".to_string()];
        let mut relist_called = false;
        let kept = heal_divergent_scanner_buckets(
            failed_initial,
            0,
            &token,
            |_| std::future::ready(Err(crate::storage_api::EcstoreErrorType::other("heal refused"))),
            || {
                relist_called = true;
                std::future::ready(Some(listing("live", true)))
            },
        )
        .await;
        assert!(!kept.topology_complete);
        assert!(!relist_called);

        let cancelled = CancellationToken::new();
        cancelled.cancel();
        let mut cancelled_initial = listing("live", false);
        cancelled_initial.divergent_buckets = vec!["remnant-cancel".to_string()];
        let kept_cancelled = heal_divergent_scanner_buckets(
            cancelled_initial,
            0,
            &cancelled,
            |_| async { panic!("cancelled token must not invoke heal") },
            || async { panic!("cancelled token must not re-list") },
        )
        .await;
        assert!(!kept_cancelled.topology_complete);
    }

    #[tokio::test(start_paused = true)]
    async fn startup_inventory_replaces_a_transient_partial_only_with_a_complete_read() {
        let token = CancellationToken::new();
        let mut probes = 0;
        let start = tokio::time::Instant::now();
        let full = settle_bucket_listing(listing("old", false), &token, None, || {
            probes += 1;
            std::future::ready(Some(listing("new", probes == 2)))
        })
        .await;
        assert!(full.topology_complete);
        assert_eq!(full.buckets[0].name, "new");
        assert_eq!(probes, 2);
        assert!(start.elapsed() >= Duration::from_secs(5));
        let baseline = tokio::time::Instant::now();
        let partial =
            settle_bucket_listing(listing("available", false), &token, Some(Duration::from_secs(8)), std::future::pending).await;
        assert!(!partial.topology_complete);
        assert_eq!(partial.buckets[0].name, "available");
        assert_eq!(baseline.elapsed(), Duration::from_secs(2));
        token.cancel();
        let initial =
            settle_bucket_listing(listing("known", false), &token, None, || async { panic!("cancelled probe executed") }).await;
        assert_eq!(initial.buckets[0].name, "known");
        let full = settle_bucket_listing(listing("healthy", true), &CancellationToken::new(), None, || async {
            panic!("complete inventory was probed twice")
        })
        .await;
        assert!(full.topology_complete);
    }
}
