// Copyright 2026 RustFS Team
// Licensed under the Apache License, Version 2.0.

use super::*;
use rustfs_data_usage::BucketScanProgress;
use sha2::{Digest, Sha256};

/// Display-only result from a completed traversal of all source sets.
#[derive(Debug, serde::Serialize)]
pub struct ObservedBucketUsage {
    pub objects: u64,
    pub size: u64,
    pub completed_at: SystemTime,
    /// Number of expected logical sources in the verified traversal.
    #[serde(skip)]
    pub sources: u64,
    /// Newest `(scanner_epoch, scanner_cycle)` among the contributing sources.
    #[serde(skip)]
    pub newest_source: (u64, u64),
}

impl ObservedBucketUsage {
    /// Oldest contributing source completion time in Unix milliseconds, when representable and non-zero.
    pub fn completed_at_millis(&self) -> Option<u64> {
        let completed_at = u64::try_from(self.completed_at.duration_since(SystemTime::UNIX_EPOCH).ok()?.as_millis()).ok()?;
        (completed_at > 0 && self.sources > 0).then_some(completed_at)
    }

    /// Show the verified observation as completed scan progress without replacing totals.
    pub fn scan_progress(&self) -> Option<BucketScanProgress> {
        let updated_at = self.completed_at_millis()?;
        Some(BucketScanProgress {
            stage: rustfs_data_usage::BucketScanStage::Completed,
            updated_at,
            objects: Some(self.objects),
            size: Some(self.size),
            sources_observed: self.sources,
            sources_total: self.sources,
            partial: false,
            converged: true,
            scanner_epoch: 0,
            scanner_cycle: 0,
            active_scanner_cycle_max: None,
            blocker: None,
        })
    }
}

/// Response-only view of persisted usage. Estimates are separate from certified totals.
#[derive(Debug, serde::Serialize)]
pub struct AdminUsageSnapshot {
    #[serde(flatten)]
    pub usage: DataUsageInfo,
    pub snapshot_view: bool,
    #[serde(skip_serializing_if = "HashMap::is_empty")]
    pub observed_buckets: HashMap<String, ObservedBucketUsage>,
    pub initial_scan_progress: HashMap<String, BucketScanProgress>,
    pub unmeasured_buckets: Vec<String>,
}

impl AdminUsageSnapshot {
    /// Select completed measurements for an authorized page whose live bucket
    /// identities were obtained in one read of the serving metadata index.
    /// Unlike a progress view, this does not probe individual buckets or objects.
    ///
    /// # Errors
    /// Fails when the persisted snapshot cannot be read or validated.
    pub async fn load_for_page(
        store: Arc<ECStore>,
        incarnations: &HashMap<String, String>,
    ) -> Result<HashMap<String, BucketUsageInfo>, Error> {
        if incarnations.is_empty() {
            return Ok(HashMap::new());
        }
        let (raw, source) = load_data_usage_snapshot(store.clone()).await?;
        let certified =
            if source.is_authoritative() && (raw.is_completed_usage_baseline() || raw.has_usage_bootstrap_marker_shape()) {
                load_certified_buckets(store, &raw).await?
            } else {
                None
            };
        let names = incarnations.keys().cloned().collect::<Vec<_>>();
        Ok(project_completed_bucket_usage(raw, source, certified, incarnations, &names)?.buckets_usage)
    }
}

pub(super) fn initial_progress_allowed(previous: Option<&BucketUsageInfo>, incarnation: uuid::Uuid) -> bool {
    if incarnation.is_nil() {
        return false;
    }
    match previous {
        None => true,
        Some(previous) => previous
            .bucket_incarnation
            .as_deref()
            .and_then(|value| uuid::Uuid::parse_str(value).ok())
            .filter(|previous| !previous.is_nil())
            .is_some_and(|previous| previous != incarnation),
    }
}

fn initial_snapshot_available(raw: &DataUsageInfo, source: UsageSnapshotSource) -> bool {
    source == UsageSnapshotSource::Primary
        && raw.usage_snapshot_initial_view_version == Some(1)
        && if raw.usage_snapshot_bootstrap_pending {
            raw.usage_snapshot_initial_bootstrap && raw.has_usage_bootstrap_marker_shape()
        } else {
            raw.is_completed_usage_baseline()
        }
}

/// Read complete persisted values before considering initial progress.
///
/// The caller supplies only authorized bucket names. Primary/backup failures
/// propagate; a filtered or unreadable historical value is not a first scan.
/// Progress reads are bounded and optional, and never trigger object listing.
///
/// # Errors
/// Returns the persisted snapshot's read or decode error when neither copy
/// supplies a usable baseline.
pub async fn load_admin_usage_snapshot(store: Arc<ECStore>, buckets: &[String]) -> Result<AdminUsageSnapshot, Error> {
    let (raw, source) = tokio::time::timeout(ADMIN_USAGE_REFRESH_TIMEOUT, load_data_usage_snapshot(store.clone()))
        .await
        .map_err(|_| Error::Timeout)??;
    let healthy = source.is_authoritative() && (raw.is_completed_usage_baseline() || raw.has_usage_bootstrap_marker_shape());
    let baseline = raw.snapshot_identity();
    let certified = if healthy {
        load_certified_buckets(store.clone(), &raw).await
    } else {
        Ok(None)
    };
    let history_available = certified.is_ok();
    let certified = certified.ok().flatten();
    let measured_names = buckets
        .iter()
        .filter(|bucket| {
            raw.buckets_usage.contains_key(*bucket)
                || raw.usage_snapshot_bucket_observations.contains_key(*bucket)
                || certified
                    .as_ref()
                    .is_some_and(|info| info.buckets_usage.contains_key(*bucket))
        })
        .cloned()
        .collect();
    let mut incarnations = current_admin_bucket_incarnations(
        store.clone(),
        measured_names,
        tokio::time::Instant::now() + ADMIN_USAGE_INCARNATION_TIMEOUT,
    )
    .await;
    // Check initial eligibility on unfiltered durable history. A timed-out or
    // unauthorized identity must never turn an existing row into a first scan.
    let mut initial_scan_progress = if history_available && initial_snapshot_available(&raw, source) {
        scan_progress::load_initial_bucket_scan_progress(store.clone(), buckets, &raw, &incarnations).await
    } else {
        HashMap::new()
    };
    let mut observed_buckets = HashMap::new();
    if healthy {
        collect_observed_buckets(&raw, &incarnations, None, &mut observed_buckets);
    }
    let bootstrap_fence_raw = raw.has_usage_bootstrap_marker_shape().then(|| raw.clone());
    let usage = project_completed_bucket_usage(raw, source, certified, &incarnations, buckets)?;
    initial_scan_progress.retain(|bucket, _| !usage.buckets_usage.contains_key(bucket));
    let mut unmeasured_buckets = buckets
        .iter()
        .filter(|bucket| !usage.buckets_usage.contains_key(*bucket))
        .cloned()
        .collect::<Vec<_>>();
    unmeasured_buckets.sort();
    unmeasured_buckets.dedup();
    let certifications = usage
        .buckets_usage
        .iter()
        .filter_map(|(bucket, row)| row.usage_certification.map(|certificate| (bucket.clone(), certificate)))
        .collect::<HashMap<_, _>>();
    let deadline = tokio::time::Instant::now() + ADMIN_USAGE_INCARNATION_TIMEOUT;
    if healthy
        && !buckets.is_empty()
        && let Ok(Ok(Some(companion))) = tokio::time::timeout_at(deadline, load_observed_data_usage_snapshot(store.clone())).await
    {
        let observed_against = if companion.usage_snapshot_authoritative_baseline == Some(baseline) {
            Some(baseline)
        } else if bootstrap_fence_raw
            .as_ref()
            .is_some_and(|raw| super::has_observations_from_same_bootstrap(&companion, raw))
        {
            companion.usage_snapshot_authoritative_baseline
        } else {
            None
        };
        if let Some(observed_against) = observed_against {
            let missing = unmeasured_buckets
                .iter()
                .filter(|name| {
                    !incarnations.contains_key(*name) && companion.usage_snapshot_bucket_observations.contains_key(*name)
                })
                .cloned()
                .collect();
            incarnations.extend(current_admin_bucket_incarnations(store, missing, deadline).await);
            collect_observed_buckets(&companion, &incarnations, Some(observed_against), &mut observed_buckets);
        }
    }
    observed_buckets.retain(|bucket, observed| {
        certifications
            .get(bucket)
            .is_none_or(|certificate| observed.newest_source > (certificate.epoch, certificate.cycle))
    });
    Ok(AdminUsageSnapshot {
        usage,
        snapshot_view: true,
        observed_buckets,
        initial_scan_progress,
        unmeasured_buckets,
    })
}

fn collect_observed_buckets(
    snapshot: &DataUsageInfo,
    incarnations: &HashMap<String, String>,
    observed_against: Option<rustfs_data_usage::DataUsageSnapshotIdentity>,
    rows: &mut HashMap<String, ObservedBucketUsage>,
) {
    for (bucket, observation) in snapshot.verified_bucket_observations(incarnations, observed_against) {
        let newest_source = observation
            .sources
            .iter()
            .map(|source| (source.scanner_epoch, source.scanner_cycle))
            .max()
            .unwrap_or_default();
        if rows
            .get(bucket)
            .is_none_or(|previous| (newest_source, observation.completed_at) > (previous.newest_source, previous.completed_at))
        {
            rows.insert(
                bucket.clone(),
                ObservedBucketUsage {
                    objects: observation.usage.objects_count,
                    size: observation.usage.size,
                    completed_at: observation.completed_at,
                    sources: u64::try_from(observation.sources.len()).unwrap_or(u64::MAX),
                    newest_source,
                },
            );
        }
    }
}

/// Only a canonical complete root can vouch for a legacy row without an
/// explicit certificate. A sidecar can vouch for a bucket independently of
/// namespace completeness. Neither path admits observations or a memory overlay.
fn project_completed_bucket_usage(
    mut usage: DataUsageInfo,
    source: UsageSnapshotSource,
    certified: Option<DataUsageInfo>,
    incarnations: &HashMap<String, String>,
    buckets: &[String],
) -> Result<DataUsageInfo, Error> {
    use rustfs_data_usage::BucketUsageValueState::{Carried, Certified};
    let complete_root = source.is_authoritative() && usage.is_completed_usage_baseline();
    if !complete_root && !(source.is_authoritative() && usage.has_usage_bootstrap_marker_shape()) {
        return Ok(DataUsageInfo::default());
    }
    let allowed: HashSet<_> = buckets.iter().map(String::as_str).collect();
    let original_count = usage.buckets_usage.len();
    usage.buckets_usage.retain(|bucket, value| {
        incarnations
            .get(bucket)
            .is_some_and(|id| value.bucket_incarnation.as_ref() == Some(id))
            && complete_root
            && match value.usage_value_state {
                Some(Certified | Carried) => value.usage_certification.is_some(),
                None => true,
                _ => false,
            }
    });
    let mut changed = usage.buckets_usage.len() != original_count;
    if let Some(certified) = certified {
        for (bucket, value) in certified.buckets_usage {
            if !incarnations
                .get(&bucket)
                .is_some_and(|id| value.bucket_incarnation.as_ref() == Some(id))
            {
                continue;
            }
            let Some(next) = value.usage_certification else { continue };
            let previous = usage.buckets_usage.get(&bucket).and_then(|value| value.usage_certification);
            if previous.is_none_or(|old| (next.epoch, next.cycle, next.certified_at) > (old.epoch, old.cycle, old.certified_at)) {
                usage.buckets_usage.insert(bucket, value);
                changed = true;
            }
        }
    }
    // Observations and legacy size-only maps cannot prove complete values for
    // the current incarnation. Never pass this derived view to quota admission.
    let pending_count = usage.usage_snapshot_pending_buckets.len();
    usage
        .usage_snapshot_pending_buckets
        .retain(|bucket| allowed.contains(bucket.as_str()));
    usage.usage_snapshot_pending_bucket_count =
        u64::try_from(usage.usage_snapshot_pending_buckets.len()).map_err(Error::other)?;
    changed |= pending_count != usage.usage_snapshot_pending_buckets.len()
        || usage
            .bucket_sizes
            .keys()
            .any(|bucket| !usage.buckets_usage.contains_key(bucket))
        || usage
            .usage_snapshot_bucket_observations
            .keys()
            .any(|bucket| !allowed.contains(bucket.as_str()));
    usage
        .usage_snapshot_noninitial_buckets
        .retain(|bucket, _| allowed.contains(bucket.as_str()));
    usage.usage_snapshot_bucket_observations.clear();
    refresh_completed_snapshot_totals(&mut usage, changed)?;
    Ok(usage)
}

/// Build the admin-only bootstrap view from a sidecar whose persisted
/// lineage and physical sources were verified by `load_certified_buckets`.
/// The report still checks live bucket incarnations on each request.
pub(super) fn project_bootstrap_completed_buckets(
    baseline: DataUsageInfo,
    source: UsageSnapshotSource,
    certified: DataUsageInfo,
) -> Result<DataUsageInfo, Error> {
    let scope = certified
        .usage_snapshot_certified_buckets
        .as_ref()
        .ok_or_else(|| Error::other("missing completed-bucket scope"))?;
    let names = certified.buckets_usage.keys().cloned().collect::<Vec<_>>();
    let incarnations = scope.bucket_incarnations.clone();
    project_completed_bucket_usage(baseline, source, Some(certified), &incarnations, &names)
}

fn refresh_completed_snapshot_totals(usage: &mut DataUsageInfo, changed: bool) -> Result<(), Error> {
    if !usage.checked_calculate_totals() {
        return Err(Error::other("completed snapshot totals overflow"));
    }
    usage.buckets_count = u64::try_from(usage.buckets_usage.len()).map_err(Error::other)?;
    usage.bucket_sizes = usage
        .buckets_usage
        .iter()
        .map(|(name, bucket)| (name.clone(), bucket.size))
        .collect();
    if !changed {
        return Ok(());
    }
    usage.usage_snapshot_complete = false;
    usage.usage_snapshot_partial = true;
    usage.usage_snapshot_admin_projection = true;
    usage.usage_snapshot_converged = Some(false);
    usage.replication_info.clear();
    usage.tier_stats = None;
    usage.unknown_tier_stats = None;
    Ok(())
}

pub(super) async fn load_certified_buckets(
    store: Arc<ECStore>,
    baseline: &DataUsageInfo,
) -> Result<Option<DataUsageInfo>, Error> {
    let path = format!("buckets/{}", rustfs_data_usage::DATA_USAGE_CERTIFIED_BUCKETS_OBJECT_NAME);
    let bytes = match read_config_preserve_empty(store.clone(), &path).await {
        Ok(bytes) => bytes,
        Err(Error::ConfigNotFound) => return Ok(None),
        Err(error) => return Err(error),
    };
    let info: DataUsageInfo = serde_json::from_slice(&bytes).map_err(|_| Error::other("invalid completed-bucket snapshot"))?;
    if !info.is_certified_buckets_snapshot() {
        return Err(Error::other("unsupported completed-bucket snapshot"));
    }
    if !info.certified_buckets_match_baseline(baseline) {
        return Ok(None);
    }
    let scope = info
        .usage_snapshot_certified_buckets
        .as_ref()
        .ok_or_else(|| Error::other("missing completed-bucket scope"))?;
    let movement = store.scanner_durable_data_movement_generation().await;
    if movement != Some(scope.movement_generation) {
        return Ok(None);
    }
    let mut sources = Vec::new();
    for set in store.all_set_disks() {
        let Some(disks) = set.format.erasure.sets.get(set.set_index) else { return Ok(None) };
        if set.format.id.is_nil() || disks.is_empty() || disks.iter().any(uuid::Uuid::is_nil) {
            return Ok(None);
        }
        let mut digest = Sha256::new();
        digest.update(set.format.id.as_bytes());
        for disk in disks {
            digest.update(disk.as_bytes());
        }
        sources.push(rustfs_data_usage::CertifiedBucketsSource {
            pool_index: u64::try_from(set.pool_index).map_err(Error::other)?,
            set_index: u64::try_from(set.set_index).map_err(Error::other)?,
            layout: digest.finalize().into(),
        });
    }
    sources.sort_by_key(|source| (source.pool_index, source.set_index));
    if sources != scope.sources || store.scanner_durable_data_movement_generation().await != movement {
        return Ok(None);
    }
    Ok(Some(info))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bootstrap_admin_projection_displays_only_certified_current_buckets() {
        let now = SystemTime::UNIX_EPOCH + Duration::from_secs(10);
        let incarnation = uuid::Uuid::from_u128(1).to_string();
        let baseline = DataUsageInfo {
            last_update: Some(now),
            scanner_epoch: Some(1),
            usage_snapshot_initial_bootstrap: true,
            usage_snapshot_bootstrap_pending: true,
            usage_snapshot_converged: Some(false),
            ..Default::default()
        };
        let mut measured = BucketUsageInfo {
            bucket_incarnation: Some(incarnation.clone()),
            size: 2525,
            objects_count: 257,
            ..Default::default()
        };
        measured.certify(rustfs_data_usage::BucketUsageCertification {
            epoch: 1,
            cycle: 1,
            certified_at: now,
        });
        let current = HashMap::from([("healthy".into(), incarnation)]);
        let certified = DataUsageInfo {
            buckets_usage: HashMap::from([("healthy".into(), measured)]),
            usage_snapshot_certified_buckets: Some(rustfs_data_usage::CertifiedBucketsScope {
                version: 1,
                baseline: baseline.snapshot_identity(),
                baseline_initial_bootstrap: true,
                baseline_bootstrap_pending: true,
                baseline_rebuild_generation: None,
                movement_generation: 0,
                sources: vec![],
                bucket_incarnations: current.clone(),
            }),
            ..Default::default()
        };
        assert!(baseline.has_usage_bootstrap_marker_shape());
        let mut view = project_bootstrap_completed_buckets(baseline, UsageSnapshotSource::Primary, certified).unwrap();
        assert_eq!(view.retain_current_bucket_usage_for_admin(&current), 0);
        assert_eq!(view.buckets_usage["healthy"].objects_count, 257);
        assert_eq!(view.objects_total_size, 2525);
        assert!(!view.bucket_sizes.contains_key("unknown"));
        assert!(view.usage_snapshot_admin_projection);
        assert!(!view.is_complete_bucket_usage_snapshot());
        let replaced = HashMap::from([("healthy".into(), uuid::Uuid::from_u128(2).to_string())]);
        assert_eq!(view.retain_current_bucket_usage_for_admin(&replaced), 1);
        assert!(view.bucket_sizes.is_empty());
    }

    #[test]
    fn completed_bucket_snapshot_projection_recalculates_all_totals_without_refreshing_time() {
        let measured_at = SystemTime::UNIX_EPOCH + Duration::from_secs(10);
        let mut usage = DataUsageInfo {
            last_update: Some(measured_at),
            usage_snapshot_complete: true,
            buckets_usage: HashMap::from([
                (
                    "old".into(),
                    BucketUsageInfo {
                        objects_count: 2,
                        size: 20,
                        versions_count: 4,
                        delete_markers_count: 1,
                        ..Default::default()
                    },
                ),
                (
                    "small".into(),
                    BucketUsageInfo {
                        objects_count: 3,
                        size: 30,
                        versions_count: 5,
                        delete_markers_count: 2,
                        ..Default::default()
                    },
                ),
            ]),
            ..Default::default()
        };
        refresh_completed_snapshot_totals(&mut usage, true).expect("valid complete buckets");
        assert_eq!(
            (
                usage.buckets_count,
                usage.objects_total_count,
                usage.objects_total_size,
                usage.versions_total_count,
                usage.delete_markers_total_count
            ),
            (2, 5, 50, 9, 3)
        );
        assert_eq!(usage.bucket_sizes, HashMap::from([("old".into(), 20), ("small".into(), 30)]));
        assert_eq!(usage.last_update, Some(measured_at));
        assert!(!usage.usage_snapshot_complete);
        assert!(usage.usage_snapshot_admin_projection);
    }

    #[test]
    fn certified_row_requires_a_healthy_persisted_namespace_baseline() {
        let time = SystemTime::UNIX_EPOCH;
        let id = uuid::Uuid::from_u128(1).to_string();
        let mut row = BucketUsageInfo {
            bucket_incarnation: Some(id.clone()),
            size: 100,
            ..Default::default()
        };
        row.certify(rustfs_data_usage::BucketUsageCertification {
            epoch: 0,
            cycle: 0,
            certified_at: time,
        });
        let raw = DataUsageInfo {
            last_update: Some(time),
            usage_snapshot_initial_view_version: Some(1),
            usage_snapshot_complete: true,
            buckets_usage: HashMap::from([("measured".into(), row)]),
            buckets_count: 1,
            objects_total_size: 100,
            ..Default::default()
        };
        let current = HashMap::from([("measured".into(), id)]);
        for source in [UsageSnapshotSource::Primary, UsageSnapshotSource::Backup] {
            assert_eq!(
                project_completed_bucket_usage(raw.clone(), source, None, &current, &["measured".into()])
                    .unwrap()
                    .objects_total_size,
                100
            );
        }
        for invalid in [
            DataUsageInfo {
                usage_snapshot_complete: false,
                ..raw.clone()
            },
            DataUsageInfo {
                usage_snapshot_partial: true,
                ..raw.clone()
            },
            DataUsageInfo {
                usage_snapshot_observational: true,
                ..raw.clone()
            },
            DataUsageInfo {
                usage_snapshot_admin_projection: true,
                ..raw.clone()
            },
            DataUsageInfo {
                usage_snapshot_bootstrap_pending: true,
                usage_snapshot_initial_bootstrap: true,
                ..raw.clone()
            },
        ] {
            assert!(!initial_snapshot_available(&invalid, UsageSnapshotSource::Primary));
            let view =
                project_completed_bucket_usage(invalid, UsageSnapshotSource::Primary, None, &current, &["measured".into()])
                    .unwrap();
            assert!(view.buckets_usage.is_empty());
            assert_eq!(view.objects_total_size, 0);
        }
        let legacy =
            project_completed_bucket_usage(raw, UsageSnapshotSource::LegacyPrimary, None, &current, &["measured".into()])
                .unwrap();
        assert!(legacy.buckets_usage.is_empty());
    }

    #[test]
    fn completed_bucket_snapshot_projection_rejects_counter_overflow() {
        let mut usage = DataUsageInfo {
            buckets_usage: HashMap::from([
                (
                    "old".into(),
                    BucketUsageInfo {
                        objects_count: u64::MAX,
                        ..Default::default()
                    },
                ),
                (
                    "small".into(),
                    BucketUsageInfo {
                        objects_count: 1,
                        ..Default::default()
                    },
                ),
            ]),
            ..Default::default()
        };
        assert!(refresh_completed_snapshot_totals(&mut usage, true).is_err());
    }

    #[test]
    fn backup_and_recovery_cannot_turn_missing_history_into_first_statistics() {
        let mut raw = DataUsageInfo {
            usage_snapshot_bootstrap_pending: true,
            usage_snapshot_converged: Some(false),
            last_update: Some(SystemTime::UNIX_EPOCH),
            ..Default::default()
        };
        assert!(!initial_snapshot_available(&raw, UsageSnapshotSource::Primary));
        raw.usage_snapshot_initial_bootstrap = true;
        raw.usage_snapshot_initial_view_version = Some(1);
        assert!(initial_snapshot_available(&raw, UsageSnapshotSource::Primary));
        for source in [
            UsageSnapshotSource::Backup,
            UsageSnapshotSource::LegacyPrimary,
            UsageSnapshotSource::LegacyBackup,
            UsageSnapshotSource::Missing,
        ] {
            assert!(!initial_snapshot_available(&raw, source));
        }
        assert!(!initial_snapshot_available(&DataUsageInfo::default(), UsageSnapshotSource::Primary));
    }

    #[test]
    fn initial_progress_requires_absence_in_the_unfiltered_current_incarnation() {
        let incarnation = uuid::Uuid::from_u128(1);
        assert!(initial_progress_allowed(None, incarnation));
        let mut previous = BucketUsageInfo {
            bucket_incarnation: Some(incarnation.to_string()),
            ..Default::default()
        };
        assert!(!initial_progress_allowed(Some(&previous), incarnation));
        // Filtering this value, a new reader, or a leader handoff cannot make
        // the same persisted bucket a first scan again.
        previous.bucket_incarnation = None;
        assert!(!initial_progress_allowed(Some(&previous), incarnation));
        previous.bucket_incarnation = Some("invalid".into());
        assert!(!initial_progress_allowed(Some(&previous), incarnation));
        previous.bucket_incarnation = Some(uuid::Uuid::nil().to_string());
        assert!(!initial_progress_allowed(Some(&previous), incarnation));
        previous.bucket_incarnation = Some(uuid::Uuid::from_u128(2).to_string());
        assert!(initial_progress_allowed(Some(&previous), incarnation));
        assert!(!initial_progress_allowed(None, uuid::Uuid::nil()));
    }
}
