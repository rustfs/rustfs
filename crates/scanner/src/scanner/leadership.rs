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
/// Leader-lock claiming, usage-epoch fencing, and lock-loss handling.
use super::*;
use crate::data_usage_define::usage_floor_primary_read_error_allows_backup;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ScannerLeadershipClaimReconcile {
    Durable,
    Changed,
    Unchanged,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ScannerCycleResetPolicy {
    None,
    ResetAll,
    ResetCoveragePreservingNext,
}

impl ScannerCycleResetPolicy {
    fn apply(self, cycle_info: &mut CurrentCycle, attempted_next: u64) {
        match self {
            Self::None => {}
            Self::ResetAll => *cycle_info = CurrentCycle::default(),
            Self::ResetCoveragePreservingNext => {
                let next = cycle_info.next.max(attempted_next);
                *cycle_info = CurrentCycle {
                    next,
                    ..Default::default()
                };
            }
        }
    }
}

pub(super) async fn reconcile_scanner_leadership_claim(
    storeapi: Arc<impl ScannerObjectIO>,
    attempted: &[u8],
    previous_revision: &DataUsageCacheRevision,
    claimed_epoch: u64,
    cycle_info: &mut CurrentCycle,
    revision: &mut DataUsageCacheRevision,
    persisted_epoch: &mut u64,
) -> Result<ScannerLeadershipClaimReconcile, ScannerError> {
    let (persisted, persisted_revision) = read_config_with_revision(storeapi, DATA_USAGE_BLOOM_NAME_PATH.as_str())
        .await
        .map_err(|err| ScannerError::Other(format!("failed to reconcile scanner leadership claim: {err}")))?;
    let revision_changed = &persisted_revision != previous_revision;
    *revision = persisted_revision;

    let Some(persisted) = persisted else {
        *cycle_info = CurrentCycle::default();
        return Ok(if revision_changed {
            ScannerLeadershipClaimReconcile::Changed
        } else {
            ScannerLeadershipClaimReconcile::Unchanged
        });
    };
    if persisted == attempted {
        *persisted_epoch = claimed_epoch;
        return Ok(ScannerLeadershipClaimReconcile::Durable);
    }

    let (current, epoch) = decode_scanner_cycle_state(&persisted)
        .map_err(|err| ScannerError::Other(format!("scanner leadership conflict winner is invalid: {err}")))?;
    *cycle_info = current;
    *persisted_epoch = (*persisted_epoch).max(epoch);
    Ok(if revision_changed {
        ScannerLeadershipClaimReconcile::Changed
    } else {
        ScannerLeadershipClaimReconcile::Unchanged
    })
}

pub(super) fn decode_usage_snapshot_for_epoch_fence(
    data: &[u8],
    path: &str,
    allow_bootstrap_pending: bool,
) -> Result<DataUsageInfo, ScannerError> {
    let usage: DataUsageInfo = serde_json::from_slice(data)
        .map_err(|err| ScannerError::Other(format!("failed to decode scanner usage epoch fence from {path}: {err}")))?;
    if !data_usage_info_has_persisted_baseline_identity(&usage)
        && !(allow_bootstrap_pending && path == DATA_USAGE_OBJ_NAME_PATH.as_str() && data_usage_info_is_bootstrap_pending(&usage))
    {
        return Err(ScannerError::Other(format!(
            "scanner usage epoch fence from {path} has no persisted baseline identity"
        )));
    }
    Ok(usage)
}

pub(super) async fn usage_snapshot_for_epoch_fence(
    storeapi: Arc<impl ScannerObjectIO>,
    primary: Option<&[u8]>,
    allow_bootstrap_pending: bool,
) -> Result<Option<DataUsageInfo>, ScannerError> {
    // A partially written v2 primary is not itself a baseline, but a durable
    // companion may still provide one after an interrupted upgrade. Keep the
    // primary epoch as a fence while checking those companions; malformed
    // bytes and bootstrap markers retain their fail-closed behavior.
    let mut invalid_primary_epoch = None;
    if let Some(primary) = primary {
        let usage: DataUsageInfo = serde_json::from_slice(primary).map_err(|err| {
            ScannerError::Other(format!(
                "failed to decode scanner usage epoch fence from {}: {err}",
                DATA_USAGE_OBJ_NAME_PATH.as_str()
            ))
        })?;
        if data_usage_info_has_persisted_baseline_identity(&usage)
            || (allow_bootstrap_pending && data_usage_info_is_bootstrap_pending(&usage))
        {
            return Ok(Some(usage));
        }
        if data_usage_info_is_bootstrap_pending(&usage) {
            return Err(ScannerError::Other(format!(
                "scanner usage epoch fence from {} has no persisted baseline identity",
                DATA_USAGE_OBJ_NAME_PATH.as_str()
            )));
        }
        invalid_primary_epoch = usage.scanner_epoch;
    }

    let backup_path = format!("{}.bkp", DATA_USAGE_OBJ_NAME_PATH.as_str());
    let (backup, _) = read_config_with_revision(storeapi.clone(), &backup_path)
        .await
        .map_err(|err| ScannerError::Other(format!("failed to read scanner usage epoch fence backup: {err}")))?;
    if let Some(backup) = backup.as_deref() {
        let usage = decode_usage_snapshot_for_epoch_fence(backup, &backup_path, false)?;
        if invalid_primary_epoch.is_none_or(|epoch| usage.scanner_epoch.unwrap_or_default() >= epoch) {
            return Ok(Some(usage));
        }
    }

    let legacy_primary_path = LEGACY_DATA_USAGE_OBJ_NAME_PATH.as_str().to_string();
    let legacy_backup_path = format!("{}.bkp", LEGACY_DATA_USAGE_OBJ_NAME_PATH.as_str());
    let mut legacy_primary_read_error = None;
    for path in [&legacy_primary_path, &legacy_backup_path] {
        let legacy = match read_config_with_revision(storeapi.clone(), path).await {
            Ok((legacy, _)) => legacy,
            Err(err) if path == &legacy_primary_path && usage_floor_primary_read_error_allows_backup(&err) => {
                legacy_primary_read_error = Some(format!("failed to read legacy scanner usage epoch fence from {path}: {err}"));
                continue;
            }
            Err(err) => {
                return Err(ScannerError::Other(format!(
                    "failed to read legacy scanner usage epoch fence from {path}: {err}"
                )));
            }
        };
        if let Some(legacy) = legacy.as_deref() {
            let usage = decode_usage_snapshot_for_epoch_fence(legacy, path, false)?;
            if invalid_primary_epoch.is_none_or(|epoch| usage.scanner_epoch.unwrap_or_default() >= epoch) {
                return Ok(Some(usage));
            }
        }
    }
    if let Some(legacy_primary_read_error) = legacy_primary_read_error {
        return Err(ScannerError::Other(format!(
            "{legacy_primary_read_error}; no valid legacy scanner usage epoch fence backup was available at {legacy_backup_path}"
        )));
    }
    // A missing usage snapshot is an uninitialized state, not an empty
    // snapshot. Leadership fencing may proceed without creating a plausible
    // default; the first authoritative scanner publication will create it.
    Ok(None)
}

pub(super) async fn initialize_usage_baseline_bootstrap(
    storeapi: Arc<impl ScannerObjectIO + ScannerConfigObjectDelete>,
) -> Result<(), ScannerError> {
    let Some(expected_epoch) = scanner_publication_epoch(storeapi.clone()).await else {
        return Err(ScannerError::Other(
            "scanner usage baseline bootstrap is blocked by data movement".to_string(),
        ));
    };
    publish_scanner_usage_bootstrap_primary(
        storeapi,
        &DataUsageCacheRevision::Missing,
        expected_epoch,
        None,
        ScannerUsageBootstrapPublishContext::Initial,
        || true,
    )
    .await
}

async fn cleanup_stale_pre_fence_observed_usage_snapshot(
    storeapi: Arc<impl ScannerObjectIO + ScannerConfigObjectDelete>,
    fenced_authoritative: &DataUsageInfo,
    claimed_epoch: u64,
    read_epoch: u64,
    owns_fence: &impl Fn() -> bool,
) {
    let Ok((Some(observed_data), revision)) =
        read_config_with_revision(storeapi.clone(), DATA_USAGE_OBSERVED_OBJ_NAME_PATH.as_str()).await
    else {
        return;
    };
    let Ok(observed) = serde_json::from_slice::<DataUsageInfo>(&observed_data) else {
        return;
    };
    if observed.scanner_epoch.is_some_and(|epoch| epoch >= claimed_epoch)
        || rustfs_data_usage::observed_has_fenced_baseline_bucket_observations(&observed, fenced_authoritative)
    {
        return;
    }
    let Some(_publication_admission) = scanner_publication_admission_for_epoch(storeapi.clone(), read_epoch).await else {
        return;
    };
    if !owns_fence() {
        return;
    }
    if let Err(err) = delete_config_with_publication_admission_for_epoch(
        storeapi,
        RUSTFS_META_BUCKET,
        DATA_USAGE_OBSERVED_OBJ_NAME_PATH.as_str(),
        ScannerObjectOptions {
            // Exact metadata object: prefix-delete mode bypasses HTTP preconditions in ECStore.
            delete_prefix: false,
            http_preconditions: Some(revision.preconditions()),
            ..Default::default()
        },
        read_epoch,
    )
    .await
        && !matches!(
            err,
            EcstoreError::FileNotFound
                | EcstoreError::ConfigNotFound
                | EcstoreError::ObjectNotFound(_, _)
                | EcstoreError::PreconditionFailed
        )
    {
        debug!(
            target: "rustfs::scanner",
            event = EVENT_SCANNER_PERSIST_STATE,
            component = LOG_COMPONENT_SCANNER,
            subsystem = LOG_SUBSYSTEM_RUNTIME,
            path = %DATA_USAGE_OBSERVED_OBJ_NAME_PATH.as_str(),
            claimed_epoch,
            state = "pre_fence_observed_cleanup_skipped",
            error = %err,
            "Scanner skipped removing pre-fence observational usage snapshot during epoch fencing"
        );
    }
}

async fn finalize_fenced_scanner_usage_epoch(
    storeapi: Arc<impl ScannerObjectIO + ScannerConfigObjectDelete>,
    fenced_authoritative: &DataUsageInfo,
    claimed_epoch: u64,
    read_epoch: u64,
    owns_fence: &impl Fn() -> bool,
) {
    cleanup_stale_pre_fence_observed_usage_snapshot(storeapi, fenced_authoritative, claimed_epoch, read_epoch, owns_fence).await;
    invalidate_data_usage_snapshot_cache().await;
}

fn rewrap_fenced_usage_observations(usage: &mut DataUsageInfo, claimed_epoch: u64) {
    // A validated pre-marker legacy baseline needs an explicit complete
    // identity before acquiring an epoch. Otherwise the v2 reader would
    // reject the fenced value on its next startup.
    if !usage.usage_snapshot_bootstrap_pending {
        usage.usage_snapshot_complete = true;
    }
    let valid_observations: std::collections::HashSet<String> = usage
        .usage_snapshot_bucket_observations
        .iter()
        .filter_map(|(bucket, observation)| {
            let incarnation = observation.usage.bucket_incarnation.as_deref()?;
            observation.matches_snapshot(usage, incarnation).then(|| bucket.clone())
        })
        .collect();
    usage.scanner_epoch = Some(claimed_epoch);
    let fenced_identity = usage.snapshot_identity();
    usage
        .usage_snapshot_bucket_observations
        .retain(|bucket, _| valid_observations.contains(bucket));
    for observation in usage.usage_snapshot_bucket_observations.values_mut() {
        observation.snapshot_identity = fenced_identity;
        observation.local_walk_started_at = None;
    }
}

pub(super) async fn fence_scanner_usage_epoch_with_expected_epoch(
    ctx: &CancellationToken,
    storeapi: Arc<impl ScannerObjectIO + ScannerConfigObjectDelete>,
    claimed_epoch: u64,
    expected_publication_epoch: Option<u64>,
    allow_bootstrap_pending: bool,
    owns_fence: impl Fn() -> bool,
) -> Result<(), ScannerError> {
    for retry in 0..=SCANNER_PERSIST_CAS_RETRIES {
        if ctx.is_cancelled() || !owns_fence() {
            return Err(ScannerError::Other("scanner leadership was cancelled before usage fencing".to_string()));
        }

        let Some(read_epoch) = scanner_publication_epoch(storeapi.clone()).await else {
            return Err(ScannerError::Other(
                "scanner usage epoch fence publication is blocked by data movement".to_string(),
            ));
        };
        if expected_publication_epoch.is_some_and(|expected| expected != read_epoch) {
            if retry < SCANNER_PERSIST_CAS_RETRIES {
                continue;
            }
            return Err(ScannerError::Other(
                "scanner usage epoch fence changed while recovery reset was in progress".to_string(),
            ));
        }
        let (primary, revision) = read_config_with_revision(storeapi.clone(), DATA_USAGE_OBJ_NAME_PATH.as_str())
            .await
            .map_err(|err| ScannerError::Other(format!("failed to read scanner usage epoch fence: {err}")))?;
        let Some(mut usage) =
            usage_snapshot_for_epoch_fence(storeapi.clone(), primary.as_deref(), allow_bootstrap_pending).await?
        else {
            let Some(_publication_admission) = scanner_publication_admission_for_epoch(storeapi.clone(), read_epoch).await else {
                if retry < SCANNER_PERSIST_CAS_RETRIES {
                    continue;
                }
                return Err(ScannerError::Other(
                    "scanner usage epoch fence changed while confirming a missing usage baseline".to_string(),
                ));
            };
            return Err(ScannerError::Other("authoritative scanner usage baseline is missing".to_string()));
        };
        match usage.scanner_epoch {
            Some(epoch) if epoch > claimed_epoch => {
                return Err(ScannerError::Other(format!(
                    "scanner usage epoch fence lost to newer leader: claimed={claimed_epoch}, persisted={epoch}"
                )));
            }
            Some(epoch) if epoch == claimed_epoch => {
                finalize_fenced_scanner_usage_epoch(storeapi, &usage, claimed_epoch, read_epoch, &owns_fence).await;
                return Ok(());
            }
            Some(_) | None => {}
        }
        rewrap_fenced_usage_observations(&mut usage, claimed_epoch);
        let data = serde_json::to_vec(&usage)
            .map_err(|err| ScannerError::Other(format!("failed to encode scanner usage epoch fence: {err}")))?;

        let save_result = {
            let Some(_publication_admission) = scanner_publication_admission_for_epoch(storeapi.clone(), read_epoch).await else {
                if retry < SCANNER_PERSIST_CAS_RETRIES {
                    continue;
                }
                return Err(ScannerError::Other(
                    "scanner usage epoch fence changed while preparing its conditional write".to_string(),
                ));
            };
            if ctx.is_cancelled() || !owns_fence() {
                return Err(ScannerError::Other("scanner leadership was lost before usage fencing".to_string()));
            }
            save_config_with_preconditions(storeapi.clone(), DATA_USAGE_OBJ_NAME_PATH.as_str(), data, revision.preconditions())
                .await
        };
        if save_result
            .as_ref()
            .ok()
            .and_then(|object_info| object_info.etag.as_deref())
            .is_some_and(|etag| !etag.is_empty())
        {
            finalize_fenced_scanner_usage_epoch(storeapi, &usage, claimed_epoch, read_epoch, &owns_fence).await;
            return Ok(());
        }

        let (persisted, persisted_revision) = read_config_with_revision(storeapi.clone(), DATA_USAGE_OBJ_NAME_PATH.as_str())
            .await
            .map_err(|err| ScannerError::Other(format!("failed to reconcile scanner usage epoch fence: {err}")))?;
        if let Some(persisted) = persisted {
            let persisted =
                decode_usage_snapshot_for_epoch_fence(&persisted, DATA_USAGE_OBJ_NAME_PATH.as_str(), allow_bootstrap_pending)?;
            match persisted.scanner_epoch {
                Some(epoch) if epoch == claimed_epoch => {
                    finalize_fenced_scanner_usage_epoch(storeapi, &persisted, claimed_epoch, read_epoch, &owns_fence).await;
                    return Ok(());
                }
                Some(epoch) if epoch > claimed_epoch => {
                    return Err(ScannerError::Other(format!(
                        "scanner usage epoch fence lost to newer leader: claimed={claimed_epoch}, persisted={epoch}"
                    )));
                }
                Some(_) | None => {}
            }
        }

        let precondition_failed = matches!(save_result, Err(EcstoreError::PreconditionFailed));
        if retry < SCANNER_PERSIST_CAS_RETRIES && (precondition_failed || persisted_revision != revision) {
            continue;
        }
        return Err(ScannerError::Other(match save_result {
            Ok(_) => "scanner usage epoch fence returned no ETag and could not be confirmed".to_string(),
            Err(err) => format!("scanner usage epoch fence save failed: {err}"),
        }));
    }

    Err(ScannerError::Other("scanner usage epoch fence retries exhausted".to_string()))
}

pub(super) async fn complete_scanner_leadership_claim(
    ctx: &CancellationToken,
    storeapi: Arc<impl ScannerObjectIO + ScannerConfigObjectDelete>,
    claimed_epoch: u64,
    expected_publication_epoch: Option<u64>,
    allow_bootstrap_pending: bool,
) -> bool {
    if let Err(err) = fence_scanner_usage_epoch_with_expected_epoch(
        ctx,
        storeapi,
        claimed_epoch,
        expected_publication_epoch,
        allow_bootstrap_pending,
        || true,
    )
    .await
    {
        error!(
            target: "rustfs::scanner",
            event = EVENT_SCANNER_PERSIST_STATE,
            component = LOG_COMPONENT_SCANNER,
            subsystem = LOG_SUBSYSTEM_RUNTIME,
            path = %DATA_USAGE_OBJ_NAME_PATH.as_str(),
            state = "usage_epoch_fence_failed",
            claimed_epoch,
            error = %err,
            "Scanner leadership usage epoch fencing failed"
        );
        return false;
    }
    !ctx.is_cancelled()
}

pub(super) async fn claim_scanner_leadership(
    ctx: &CancellationToken,
    storeapi: Arc<impl ScannerObjectIO + ScannerConfigObjectDelete>,
    cycle_info: &mut CurrentCycle,
    revision: &mut DataUsageCacheRevision,
    persisted_epoch: &mut u64,
    allow_bootstrap_pending: bool,
    cycle_reset_policy: ScannerCycleResetPolicy,
) -> bool {
    for retry in 0..=SCANNER_PERSIST_CAS_RETRIES {
        if ctx.is_cancelled() {
            return false;
        }
        let Some(claimed_epoch) = persisted_epoch.checked_add(1).filter(|epoch| *epoch < u64::MAX) else {
            error!(
                target: "rustfs::scanner",
                event = EVENT_SCANNER_PERSIST_STATE,
                component = LOG_COMPONENT_SCANNER,
                subsystem = LOG_SUBSYSTEM_RUNTIME,
                path = %&*DATA_USAGE_BLOOM_NAME_PATH,
                state = "leader_epoch_exhausted",
                "Scanner leadership epoch is exhausted"
            );
            return false;
        };
        let attempted_next = cycle_info.next;
        let data = match encode_scanner_cycle_state(cycle_info, claimed_epoch) {
            Ok(data) => data,
            Err(err) => {
                error!(
                    target: "rustfs::scanner",
                    event = EVENT_SCANNER_PERSIST_STATE,
                    component = LOG_COMPONENT_SCANNER,
                    subsystem = LOG_SUBSYSTEM_RUNTIME,
                    path = %&*DATA_USAGE_BLOOM_NAME_PATH,
                    state = "leader_claim_encode_failed",
                    error = %err,
                    "Scanner leadership claim encoding failed"
                );
                return false;
            }
        };
        let previous_revision = revision.clone();

        let Some(read_epoch) = scanner_publication_epoch(storeapi.clone()).await else {
            return false;
        };
        let (usage_primary, _) = match read_config_with_revision(storeapi.clone(), DATA_USAGE_OBJ_NAME_PATH.as_str()).await {
            Ok(result) => result,
            Err(err) => {
                error!(
                    target: "rustfs::scanner",
                    event = EVENT_SCANNER_PERSIST_STATE,
                    component = LOG_COMPONENT_SCANNER,
                    subsystem = LOG_SUBSYSTEM_RUNTIME,
                    path = %DATA_USAGE_OBJ_NAME_PATH.as_str(),
                    state = "leader_usage_baseline_read_failed",
                    error = %err,
                    "Scanner leadership claim deferred because the usage baseline could not be read"
                );
                return false;
            }
        };
        match usage_snapshot_for_epoch_fence(storeapi.clone(), usage_primary.as_deref(), allow_bootstrap_pending).await {
            Ok(Some(_)) => {}
            Ok(None) => {
                warn!(
                    target: "rustfs::scanner",
                    event = EVENT_SCANNER_PERSIST_STATE,
                    component = LOG_COMPONENT_SCANNER,
                    subsystem = LOG_SUBSYSTEM_RUNTIME,
                    path = %DATA_USAGE_OBJ_NAME_PATH.as_str(),
                    state = "leader_usage_baseline_missing",
                    "Scanner leadership claim deferred until a usage baseline is published"
                );
                return false;
            }
            Err(err) => {
                error!(
                    target: "rustfs::scanner",
                    event = EVENT_SCANNER_PERSIST_STATE,
                    component = LOG_COMPONENT_SCANNER,
                    subsystem = LOG_SUBSYSTEM_RUNTIME,
                    path = %DATA_USAGE_OBJ_NAME_PATH.as_str(),
                    state = "leader_usage_baseline_invalid",
                    error = %err,
                    "Scanner leadership claim deferred because the usage baseline is invalid"
                );
                return false;
            }
        }
        let save_result = {
            let Some(_publication_admission) = scanner_publication_admission_for_epoch(storeapi.clone(), read_epoch).await else {
                if retry < SCANNER_PERSIST_CAS_RETRIES {
                    continue;
                }
                return false;
            };
            save_config_with_preconditions(storeapi.clone(), &DATA_USAGE_BLOOM_NAME_PATH, data.clone(), revision.preconditions())
                .await
        };
        match save_result {
            Ok(object_info) => {
                if let Some(etag) = object_info.etag.filter(|etag| !etag.is_empty()) {
                    *revision = DataUsageCacheRevision::Etag(etag);
                    *persisted_epoch = claimed_epoch;
                    return complete_scanner_leadership_claim(
                        ctx,
                        storeapi,
                        claimed_epoch,
                        Some(read_epoch),
                        allow_bootstrap_pending,
                    )
                    .await;
                }

                match reconcile_scanner_leadership_claim(
                    storeapi.clone(),
                    &data,
                    &previous_revision,
                    claimed_epoch,
                    cycle_info,
                    revision,
                    persisted_epoch,
                )
                .await
                {
                    Ok(ScannerLeadershipClaimReconcile::Durable) => {
                        return complete_scanner_leadership_claim(
                            ctx,
                            storeapi,
                            claimed_epoch,
                            Some(read_epoch),
                            allow_bootstrap_pending,
                        )
                        .await;
                    }
                    Ok(ScannerLeadershipClaimReconcile::Changed) if retry < SCANNER_PERSIST_CAS_RETRIES => {
                        cycle_reset_policy.apply(cycle_info, attempted_next);
                        continue;
                    }
                    Ok(ScannerLeadershipClaimReconcile::Changed | ScannerLeadershipClaimReconcile::Unchanged) => {
                        error!(
                            target: "rustfs::scanner",
                            event = EVENT_SCANNER_PERSIST_STATE,
                            component = LOG_COMPONENT_SCANNER,
                            subsystem = LOG_SUBSYSTEM_RUNTIME,
                            path = %&*DATA_USAGE_BLOOM_NAME_PATH,
                            state = "leader_claim_missing_revision",
                            "Scanner leadership claim returned no ETag and could not be confirmed"
                        );
                        return false;
                    }
                    Err(err) => {
                        error!(
                            target: "rustfs::scanner",
                            event = EVENT_SCANNER_PERSIST_STATE,
                            component = LOG_COMPONENT_SCANNER,
                            subsystem = LOG_SUBSYSTEM_RUNTIME,
                            path = %&*DATA_USAGE_BLOOM_NAME_PATH,
                            state = "leader_claim_reconcile_failed",
                            error = %err,
                            "Scanner leadership claim read-back failed"
                        );
                        return false;
                    }
                }
            }
            Err(err) => {
                let precondition_failed = matches!(err, EcstoreError::PreconditionFailed);
                match reconcile_scanner_leadership_claim(
                    storeapi.clone(),
                    &data,
                    &previous_revision,
                    claimed_epoch,
                    cycle_info,
                    revision,
                    persisted_epoch,
                )
                .await
                {
                    Ok(ScannerLeadershipClaimReconcile::Durable) => {
                        return complete_scanner_leadership_claim(
                            ctx,
                            storeapi,
                            claimed_epoch,
                            Some(read_epoch),
                            allow_bootstrap_pending,
                        )
                        .await;
                    }
                    Ok(ScannerLeadershipClaimReconcile::Changed)
                        if retry < SCANNER_PERSIST_CAS_RETRIES && !ctx.is_cancelled() =>
                    {
                        cycle_reset_policy.apply(cycle_info, attempted_next);
                        continue;
                    }
                    Ok(ScannerLeadershipClaimReconcile::Unchanged)
                        if precondition_failed && retry < SCANNER_PERSIST_CAS_RETRIES && !ctx.is_cancelled() =>
                    {
                        cycle_reset_policy.apply(cycle_info, attempted_next);
                        continue;
                    }
                    Ok(ScannerLeadershipClaimReconcile::Changed | ScannerLeadershipClaimReconcile::Unchanged) => {
                        error!(
                            target: "rustfs::scanner",
                            event = EVENT_SCANNER_PERSIST_STATE,
                            component = LOG_COMPONENT_SCANNER,
                            subsystem = LOG_SUBSYSTEM_RUNTIME,
                            path = %&*DATA_USAGE_BLOOM_NAME_PATH,
                            state = if precondition_failed {
                                "leader_claim_conflicts_exhausted"
                            } else {
                                "leader_claim_failed"
                            },
                            error = %err,
                            "Scanner leadership claim failed"
                        );
                        return false;
                    }
                    Err(reconcile_err) => {
                        error!(
                            target: "rustfs::scanner",
                            event = EVENT_SCANNER_PERSIST_STATE,
                            component = LOG_COMPONENT_SCANNER,
                            subsystem = LOG_SUBSYSTEM_RUNTIME,
                            path = %&*DATA_USAGE_BLOOM_NAME_PATH,
                            state = "leader_claim_reload_failed",
                            error = %reconcile_err,
                            save_error = %err,
                            "Scanner leadership claim reconciliation failed"
                        );
                        return false;
                    }
                }
            }
        }
    }

    false
}

pub(super) async fn record_scanner_leader_lock_lost(message: &'static str) {
    reset_scanner_cycle_schedule();
    record_scanner_leader_lock_state("lost");
    global_metrics()
        .record_scanner_leader_liveness("lost", false, "leader lock refresh quorum lost")
        .await;
    warn!(
        target: "rustfs::scanner",
        event = EVENT_SCANNER_LOCK_STATE,
        component = LOG_COMPONENT_SCANNER,
        subsystem = LOG_SUBSYSTEM_RUNTIME,
        lock_name = "leader.lock",
        state = "lost",
        reason = message,
        "Scanner leader lock lost"
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustfs_data_usage::{
        BucketUsageCertification, BucketUsageInfo, DATA_USAGE_BUCKET_OBSERVATION_VERSION, DataUsageBucketObservation,
        DataUsageBucketObservationSource, DataUsageSnapshotSetState,
    };
    use std::collections::HashMap;
    use std::time::{Duration, SystemTime};

    #[test]
    fn epoch_fence_rewraps_valid_bucket_observations_and_clears_local_walk_window() {
        let completed_at = SystemTime::UNIX_EPOCH + Duration::from_secs(120);
        let walk_started_at = SystemTime::UNIX_EPOCH + Duration::from_secs(100);
        let plan = [5_u8; 32];
        let hot_id = "11111111-1111-4111-8111-111111111111".to_string();
        let bad_id = "22222222-2222-4222-8222-222222222222".to_string();
        let mut cold = BucketUsageInfo {
            objects_count: 1,
            size: 10,
            ..Default::default()
        };
        cold.certify(BucketUsageCertification {
            epoch: 3,
            cycle: 7,
            certified_at: completed_at,
        });
        let mut root = DataUsageInfo {
            last_update: Some(completed_at),
            scanner_epoch: Some(3),
            scanner_cycle: Some(7),
            usage_snapshot_complete: true,
            usage_snapshot_converged: Some(false),
            usage_snapshot_pending_buckets: vec!["hot".into(), "stale".into()],
            usage_snapshot_pending_bucket_count: 2,
            buckets_count: 1,
            buckets_usage: HashMap::from([("cold".into(), cold)]),
            bucket_sizes: HashMap::from([("cold".into(), 10)]),
            usage_snapshot_set_states: vec![DataUsageSnapshotSetState {
                pool_index: 0,
                set_index: 0,
                scanner_epoch: Some(3),
                scanner_cycle: Some(7),
                scan_plan_digest: Some(plan),
                complete: true,
                ..Default::default()
            }],
            ..Default::default()
        };
        let mut hot_usage = BucketUsageInfo {
            bucket_incarnation: Some(hot_id.clone()),
            objects_count: 42,
            size: 4200,
            ..Default::default()
        };
        hot_usage.mark_observed();
        let valid_obs = DataUsageBucketObservation {
            version: DATA_USAGE_BUCKET_OBSERVATION_VERSION,
            usage: hot_usage,
            snapshot_identity: root.snapshot_identity(),
            completed_at,
            local_walk_started_at: Some(walk_started_at),
            sources: vec![DataUsageBucketObservationSource {
                pool_index: 0,
                set_index: 0,
                bucket_incarnation: hot_id.clone(),
                scanner_epoch: 3,
                scanner_cycle: 7,
                scan_plan_digest: plan,
                started_plan: plan,
                requested_plan: plan,
                completed_at,
            }],
        };
        let mut stale_obs = valid_obs.clone();
        stale_obs.usage.bucket_incarnation = Some(bad_id);
        stale_obs.snapshot_identity.scanner_epoch = Some(2);
        root.usage_snapshot_bucket_observations.insert("hot".into(), valid_obs);
        root.usage_snapshot_bucket_observations.insert("stale".into(), stale_obs);

        rewrap_fenced_usage_observations(&mut root, 4);

        assert_eq!(root.scanner_epoch, Some(4));
        assert!(!root.usage_snapshot_bucket_observations.contains_key("stale"));
        let rewrapped = &root.usage_snapshot_bucket_observations["hot"];
        assert_eq!(rewrapped.snapshot_identity, root.snapshot_identity());
        assert_eq!(rewrapped.local_walk_started_at, None);
        assert!(rewrapped.matches_snapshot(&root, &hot_id));
    }
}
