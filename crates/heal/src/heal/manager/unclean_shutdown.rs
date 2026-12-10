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
/// Unclean-shutdown recovery: durable replacement-intent discovery and healing-marker rewrite.
use super::*;
use crate::heal::DiskStore;
use crate::heal::resume::{
    ReplacementRecoveryBlock, abandoned_targets_are_owned_by_another_generation, replacement_generation_reserves_targets,
};
use std::collections::BTreeMap;

pub(super) fn durable_replacement_reserves_targets(state: &ResumeState) -> bool {
    replacement_generation_reserves_targets(state)
}

pub(super) fn durable_replacement_recovery_is_due(state: &ResumeState, task_id: &str) -> bool {
    state.replacement_generation.as_deref() == Some(task_id)
        && !state.replacement_targets.is_empty()
        && ((!state.completed
            && matches!(
                state.replacement_phase,
                ReplacementPhase::Intent
                    | ReplacementPhase::OwnershipPending
                    | ReplacementPhase::HandoffPending
                    | ReplacementPhase::Rebuilding
            )
            && state.retry_count < state.max_retries)
            || (state.completed
                && matches!(state.replacement_phase, ReplacementPhase::Verified | ReplacementPhase::CleanupPending)))
}

pub(super) fn durable_replacement_recovery_is_waiting_for_grace(state: &ResumeState, task_id: &str, now: u64) -> bool {
    !state.completed
        && durable_replacement_recovery_is_due(state, task_id)
        && state.dangling_delete_retry_not_before.is_some_and(|deadline| deadline > now)
}

pub(super) fn replacement_discovery_error_is_expected_for_deferred_endpoint(
    error: &Error,
    endpoint: &str,
    deferred_replacement_endpoints: &HashSet<String>,
) -> bool {
    matches!(error, Error::Disk(DiskError::UnformattedDisk)) && deferred_replacement_endpoints.contains(endpoint)
}

pub(super) fn replacement_targets_belong_to_local_node(
    replacement_targets: &[String],
    local_endpoints: &HashSet<String>,
) -> bool {
    !replacement_targets.is_empty() && replacement_targets.iter().all(|target| local_endpoints.contains(target))
}

/// Node-local registry of blocked replacement generations, shared by startup
/// discovery and the periodic scanner. Entries are keyed by generation, carry
/// the reason and observation times, and are re-evaluated on every discovery
/// pass; a block never widens to the generation's set.
#[derive(Clone, Default)]
pub(super) struct ReplacementRecoveryBlocks {
    entries: Arc<std::sync::Mutex<BTreeMap<String, ReplacementRecoveryBlock>>>,
}

impl ReplacementRecoveryBlocks {
    fn entries(&self) -> std::sync::MutexGuard<'_, BTreeMap<String, ReplacementRecoveryBlock>> {
        self.entries.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Record or refresh a block. The first observation time is kept; the
    /// reason and reservation flag follow the latest pass.
    pub(super) fn block(&self, task_id: &str, set_disk_id: &str, reason: impl Into<String>, reserves_targets: bool) {
        let now = SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        let reason = reason.into();
        let mut entries = self.entries();
        match entries.get_mut(task_id) {
            Some(entry) => {
                entry.set_disk_id = set_disk_id.to_string();
                entry.reason = reason;
                entry.reserves_targets = reserves_targets;
                entry.last_observed = now;
            }
            None => {
                entries.insert(
                    task_id.to_string(),
                    ReplacementRecoveryBlock {
                        task_id: task_id.to_string(),
                        set_disk_id: set_disk_id.to_string(),
                        reason,
                        reserves_targets,
                        blocked_since: now,
                        last_observed: now,
                    },
                );
            }
        }
    }

    /// Clear a block after the generation merged and resolved cleanly.
    pub(super) fn unblock(&self, task_id: &str) -> bool {
        self.entries().remove(task_id).is_some()
    }

    #[cfg(test)]
    pub(super) fn is_blocked(&self, task_id: &str) -> bool {
        self.entries().contains_key(task_id)
    }

    /// Fresh admission for a set waits while one of its blocked generations
    /// still reserves target slots; a retired or released block does not.
    pub(super) fn set_has_reserving_block(&self, set_disk_id: &str) -> bool {
        self.entries()
            .values()
            .any(|entry| entry.set_disk_id == set_disk_id && entry.reserves_targets)
    }

    pub(super) fn snapshot(&self) -> Vec<ReplacementRecoveryBlock> {
        self.entries().values().cloned().collect()
    }
}

/// Whether a durable generation still reserves its target slots against this
/// node's disks. An orphaned `Abandoned` record releases them once every slot's
/// healing marker names another generation of the same set.
pub(super) async fn replacement_reserves_targets_on(state: &ResumeState, disks: &[DiskStore]) -> bool {
    durable_replacement_reserves_targets(state) && !abandoned_targets_are_owned_by_another_generation(state, disks).await
}

impl HealManager {
    /// Detect whether the previous run ended without a clean shutdown and, if so,
    /// enqueue a full erasure-set heal for every local set. Also (re)writes the
    /// marker for the current run; [`super::super::clear_unclean_shutdown_markers`]
    /// removes it again during graceful shutdown. Best-effort: failures only log.
    pub(super) async fn process_unclean_shutdown(&self, work: &HealWork) {
        let mut unclean = false;
        let mut set_disk_ids = HashSet::new();
        let mut local_set_disks = HashMap::<String, Vec<(String, uuid::Uuid)>>::new();
        let mut replacement_reservations = HashMap::<String, Vec<(DiskStore, String)>>::new();
        let mut replacement_intents = HashMap::<String, (String, Vec<String>, Vec<String>, String)>::new();
        let mut replacement_recovery_candidates = HashMap::<String, ReplacementRecoveryCandidate>::new();
        let mut conflicted_replacement_tasks = HashSet::new();
        // Sets whose records could not be inventoried in this pass. The skip is
        // pass-local: the next discovery pass reads them again.
        let mut conflicted_replacement_sets = HashSet::new();
        let blocks = self.replacement_recovery_blocks.clone();

        {
            let local_disks = {
                let local_disk_map = local_disk_map_read().await;
                local_disk_map.values().flatten().cloned().collect::<Vec<_>>()
            };
            let local_endpoints = local_disks
                .iter()
                .map(|disk| disk.endpoint().to_string())
                .collect::<HashSet<_>>();
            let mut recovery_disks = Vec::new();
            for disk in &local_disks {
                let endpoint = disk.endpoint();
                if let Some(previous) = super::super::shutdown_marker::previous_shutdown_was_unclean(&endpoint.to_string()) {
                    unclean |= previous;
                } else {
                    match disk
                        .read_all(super::super::RUSTFS_META_BUCKET, super::super::UNCLEAN_SHUTDOWN_MARKER_PATH)
                        .await
                    {
                        Ok(_) => unclean = true,
                        Err(DiskError::FileNotFound) | Err(DiskError::VolumeNotFound) => {}
                        Err(err) => {
                            debug!(
                                target: "rustfs::heal::manager",
                                event = EVENT_HEAL_UNCLEAN_SHUTDOWN,
                                component = LOG_COMPONENT_HEAL,
                                subsystem = LOG_SUBSYSTEM_MANAGER,
                                endpoint = %endpoint,
                                error = ?err,
                                "Unclean-shutdown marker check failed"
                            );
                        }
                    }
                }

                let marker = SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|d| d.as_secs().to_string())
                    .unwrap_or_default();
                if let Err(err) = disk
                    .write_all(
                        super::super::RUSTFS_META_BUCKET,
                        super::super::UNCLEAN_SHUTDOWN_MARKER_PATH,
                        marker.into(),
                    )
                    .await
                {
                    warn!(
                        target: "rustfs::heal::manager",
                        event = EVENT_HEAL_UNCLEAN_SHUTDOWN,
                        component = LOG_COMPONENT_HEAL,
                        subsystem = LOG_SUBSYSTEM_MANAGER,
                        endpoint = %endpoint,
                        error = ?err,
                        "Unclean-shutdown marker write failed"
                    );
                }

                let disk_set_disk_id = crate::heal::utils::format_set_disk_id_from_i32(endpoint.pool_idx, endpoint.set_idx);
                if let Some(set_disk_id) = &disk_set_disk_id {
                    set_disk_ids.insert(set_disk_id.clone());
                }

                let Ok(Some(disk_id)) = disk.get_disk_id().await else {
                    continue;
                };
                if disk_id.is_nil() {
                    continue;
                }
                if let Some(set_disk_id) = &disk_set_disk_id {
                    local_set_disks
                        .entry(set_disk_id.clone())
                        .or_default()
                        .push((endpoint.to_string(), disk_id));
                }
                recovery_disks.push(disk.clone());

                // Legacy flat records are inspected only while starting. The
                // periodic scanner lists the dedicated replacement directory.
                let migration = match ResumeUtils::migrate_approved_legacy_replacements(disk, self.storage.as_ref()).await {
                    Ok(()) => ResumeUtils::migrate_legacy_replacement_records(disk).await,
                    Err(error) => Err(error),
                };
                if let Err(error) = migration {
                    if let Some(set_disk_id) = &disk_set_disk_id {
                        conflicted_replacement_sets.insert(set_disk_id.clone());
                    }
                    warn!(
                        target: "rustfs::heal::manager",
                        event = EVENT_HEAL_UNCLEAN_SHUTDOWN,
                        component = LOG_COMPONENT_HEAL,
                        subsystem = LOG_SUBSYSTEM_MANAGER,
                        endpoint = %endpoint,
                        error = %error,
                        "Legacy replacement recovery migration failed"
                    );
                }
            }

            for set_disk_id in &set_disk_ids {
                match self.storage.replacement_intent_disks(set_disk_id, None).await {
                    Ok(disks) => recovery_disks.extend(disks),
                    Err(error) => {
                        conflicted_replacement_sets.insert(set_disk_id.clone());
                        warn!(
                            target: "rustfs::heal::manager",
                            event = EVENT_HEAL_UNCLEAN_SHUTDOWN,
                            component = LOG_COMPONENT_HEAL,
                            subsystem = LOG_SUBSYSTEM_MANAGER,
                            set_disk_id,
                            error = %error,
                            "Replacement recovery disk discovery failed"
                        );
                    }
                }
            }
            recovery_disks.sort_by_key(|disk| disk.endpoint().to_string());
            recovery_disks.dedup_by(|left, right| left.endpoint().to_string() == right.endpoint().to_string());

            for disk in &recovery_disks {
                let endpoint = disk.endpoint();
                let disk_set_disk_id = crate::heal::utils::format_set_disk_id_from_i32(endpoint.pool_idx, endpoint.set_idx);
                let replacement_task_ids = match ResumeUtils::get_replacement_intent_tasks(disk).await {
                    Ok(task_ids) => task_ids,
                    Err(error) => {
                        if let Some(set_disk_id) = &disk_set_disk_id {
                            conflicted_replacement_sets.insert(set_disk_id.clone());
                        }
                        warn!(
                            target: "rustfs::heal::manager",
                            event = EVENT_HEAL_UNCLEAN_SHUTDOWN,
                            component = LOG_COMPONENT_HEAL,
                            subsystem = LOG_SUBSYSTEM_MANAGER,
                            endpoint = %endpoint,
                            error = %error,
                            "Replacement recovery discovery failed"
                        );
                        continue;
                    }
                };
                for task_id in replacement_task_ids {
                    let manager = match ResumeManager::load_replacement_intent(disk.clone(), &task_id).await {
                        Ok(manager) => manager,
                        Err(error) => {
                            conflicted_replacement_tasks.insert(task_id.clone());
                            blocks.block(
                                &task_id,
                                disk_set_disk_id.as_deref().unwrap_or_default(),
                                format!("durable intent could not be loaded: {error}"),
                                true,
                            );
                            warn!(
                                target: "rustfs::heal::manager",
                                event = EVENT_HEAL_UNCLEAN_SHUTDOWN,
                                component = LOG_COMPONENT_HEAL,
                                subsystem = LOG_SUBSYSTEM_MANAGER,
                                endpoint = %endpoint,
                                task_id,
                                error = %error,
                                "Replacement recovery intent load failed"
                            );
                            continue;
                        }
                    };
                    let state = manager.get_state().await;
                    let reserves_targets = replacement_reserves_targets_on(&state, &local_disks).await;
                    if disk_set_disk_id
                        .as_deref()
                        .is_some_and(|disk_set| disk_set != state.set_disk_id)
                    {
                        let disk_set = disk_set_disk_id.as_deref().unwrap_or_default();
                        conflicted_replacement_tasks.insert(task_id.clone());
                        blocks.block(
                            &task_id,
                            &state.set_disk_id,
                            format!("durable intent binds to {} but was found on a disk of {disk_set}", state.set_disk_id),
                            reserves_targets,
                        );
                        warn!(
                            target: "rustfs::heal::manager",
                            event = EVENT_HEAL_UNCLEAN_SHUTDOWN,
                            component = LOG_COMPONENT_HEAL,
                            subsystem = LOG_SUBSYSTEM_MANAGER,
                            endpoint = %endpoint,
                            task_id,
                            state_set_disk_id = %state.set_disk_id,
                            observed_set_disk_id = disk_set,
                            "Replacement recovery intent set binding is ambiguous"
                        );
                        continue;
                    }
                    if reserves_targets {
                        replacement_reservations
                            .entry(state.set_disk_id.clone())
                            .or_default()
                            .push((disk.clone(), task_id.clone()));
                    }
                    if !replacement_targets_belong_to_local_node(&state.replacement_targets, &local_endpoints) {
                        continue;
                    }
                    let active_replacement = !state.completed
                        && matches!(
                            state.replacement_phase,
                            ReplacementPhase::Intent
                                | ReplacementPhase::OwnershipPending
                                | ReplacementPhase::HandoffPending
                                | ReplacementPhase::Rebuilding
                        )
                        && (state.retry_count < state.max_retries || replacement_retry_is_exhausted_active(&state));
                    let verified_replacement = state.completed
                        && matches!(state.replacement_phase, ReplacementPhase::Verified | ReplacementPhase::CleanupPending);
                    if !active_replacement && !verified_replacement {
                        if reserves_targets {
                            // Exhausted or orphaned: the record keeps its
                            // slots reserved until an operator repairs it, but
                            // only this generation is held back.
                            blocks.block(
                                &task_id,
                                &state.set_disk_id,
                                state
                                    .error_message
                                    .clone()
                                    .unwrap_or_else(|| "durable generation reserves its targets but cannot run".to_string()),
                                true,
                            );
                        }
                        continue;
                    }
                    if state.replacement_generation.as_deref() == Some(task_id.as_str()) && !state.replacement_targets.is_empty()
                    {
                        if conflicted_replacement_tasks.contains(&task_id) {
                            continue;
                        }
                        let mut selected = replacement_recovery_candidates.remove(&task_id);
                        let candidate =
                            match ReplacementRecoveryCandidate::new(state.clone(), endpoint.to_string(), endpoint.is_local) {
                                Ok(candidate) => candidate,
                                Err(error) => {
                                    conflicted_replacement_tasks.insert(task_id.clone());
                                    blocks.block(&task_id, &state.set_disk_id, error.to_string(), reserves_targets);
                                    warn!(
                                        target: "rustfs::heal::manager",
                                        event = EVENT_HEAL_UNCLEAN_SHUTDOWN,
                                        component = LOG_COMPONENT_HEAL,
                                        subsystem = LOG_SUBSYSTEM_MANAGER,
                                        endpoint = %endpoint,
                                        task_id,
                                        error = %error,
                                        "Replacement recovery generation binding is ambiguous"
                                    );
                                    continue;
                                }
                            };
                        if let Err(error) = merge_replacement_recovery_candidate(&mut selected, candidate) {
                            conflicted_replacement_tasks.insert(task_id.clone());
                            blocks.block(&task_id, &state.set_disk_id, error.to_string(), reserves_targets);
                            warn!(
                                target: "rustfs::heal::manager",
                                event = EVENT_HEAL_UNCLEAN_SHUTDOWN,
                                component = LOG_COMPONENT_HEAL,
                                subsystem = LOG_SUBSYSTEM_MANAGER,
                                endpoint = %endpoint,
                                task_id,
                                error = %error,
                                "Replacement recovery generation merge failed"
                            );
                        } else if let Some(selected) = selected {
                            replacement_recovery_candidates.insert(task_id, selected);
                        }
                    }
                }
            }

            // Replay only the canonical durable copy.  Replica locations are
            // observations of one generation and must never each advance it.
            for (task_id, candidate) in replacement_recovery_candidates {
                // Every copy merged cleanly: an earlier block for this
                // generation no longer applies. Later failures re-block it.
                blocks.unblock(&task_id);
                let candidate_set = candidate.state.set_disk_id.clone();
                let reserves_targets = replacement_reserves_targets_on(&candidate.state, &local_disks).await;
                let Some(anchor_disk) = recovery_disks
                    .iter()
                    .find(|disk| disk.endpoint().to_string() == candidate.anchor)
                    .cloned()
                else {
                    blocks.block(&task_id, &candidate_set, "durable anchor is unavailable", reserves_targets);
                    continue;
                };
                let manager = match ResumeManager::load_replacement_intent(anchor_disk, &task_id).await {
                    Ok(manager) => manager,
                    Err(error) => {
                        blocks.block(&task_id, &candidate_set, error.to_string(), reserves_targets);
                        warn!(
                            target: "rustfs::heal::manager",
                            event = EVENT_HEAL_UNCLEAN_SHUTDOWN,
                            component = LOG_COMPONENT_HEAL,
                            subsystem = LOG_SUBSYSTEM_MANAGER,
                            task_id,
                            error = %error,
                            "Canonical replacement recovery intent load failed"
                        );
                        continue;
                    }
                };
                let state = manager.get_state().await;
                let now = SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_secs();
                if durable_replacement_recovery_is_waiting_for_grace(&state, &task_id, now) {
                    // Discovery already reserved this set. Keep the original
                    // generation and its markers until the storage deadline.
                    continue;
                }
                if replacement_retry_is_exhausted_active(&state) {
                    match manager.rearm_replacement_recovery_if_needed(self.storage.as_ref()).await {
                        // Resolution below reloads the re-armed state.
                        Ok(true) => {}
                        Ok(false) => {
                            // A ready target with an exhausted all-skip pass
                            // is terminal for this generation; preserve its
                            // reservation and do not enqueue a fresh task.
                            blocks.block(
                                &task_id,
                                &candidate_set,
                                state
                                    .error_message
                                    .clone()
                                    .unwrap_or_else(|| "replacement retry budget exhausted".to_string()),
                                reserves_targets,
                            );
                            continue;
                        }
                        Err(error) => {
                            blocks.block(&task_id, &candidate_set, error.to_string(), reserves_targets);
                            warn!(
                                target: "rustfs::heal::manager",
                                event = EVENT_HEAL_UNCLEAN_SHUTDOWN,
                                component = LOG_COMPONENT_HEAL,
                                subsystem = LOG_SUBSYSTEM_MANAGER,
                                task_id,
                                error = %error,
                                "Replacement recovery readiness probe failed"
                            );
                            continue;
                        }
                    }
                }
                let state = match manager.resolve_replacement_recovery(self.storage.as_ref()).await {
                    Ok(state) => state,
                    Err(Error::ReplacementTargetNotReady(_)) => continue,
                    Err(error) => {
                        blocks.block(&task_id, &candidate_set, error.to_string(), reserves_targets);
                        warn!(
                            target: "rustfs::heal::manager",
                            event = EVENT_HEAL_UNCLEAN_SHUTDOWN,
                            component = LOG_COMPONENT_HEAL,
                            subsystem = LOG_SUBSYSTEM_MANAGER,
                            task_id,
                            error = %error,
                            "Canonical replacement recovery resolution failed"
                        );
                        continue;
                    }
                };
                blocks.unblock(&state.task_id);
                let resolved = (state.set_disk_id, state.replacement_targets, state.replacement_buckets, candidate.anchor);
                match replacement_intents.entry(state.task_id.clone()) {
                    std::collections::hash_map::Entry::Vacant(entry) => {
                        entry.insert(resolved);
                    }
                    std::collections::hash_map::Entry::Occupied(entry) => {
                        let existing = entry.get();
                        if existing.0 != resolved.0 || existing.1 != resolved.1 || existing.2 != resolved.2 {
                            blocks.block(
                                &state.task_id,
                                &resolved.0,
                                "durable copies resolve to different set, targets, or bucket plans",
                                true,
                            );
                            entry.remove();
                        }
                    }
                }
            }
        }

        let mut recovery_by_set = HashMap::<String, Vec<(String, Vec<String>, Vec<String>, String)>>::new();
        for (task_id, (set_disk_id, heal_endpoints, buckets, resume_endpoint)) in replacement_intents {
            recovery_by_set
                .entry(set_disk_id)
                .or_default()
                .push((task_id, heal_endpoints, buckets, resume_endpoint));
        }

        for (set_disk_id, mut recoveries) in recovery_by_set {
            let Ok((pool_index, set_index)) = crate::heal::utils::parse_set_disk_id(&set_disk_id) else {
                continue;
            };
            if conflicted_replacement_sets.contains(&set_disk_id) {
                debug!(
                    target: "rustfs::heal::manager",
                    event = EVENT_HEAL_UNCLEAN_SHUTDOWN,
                    component = LOG_COMPONENT_HEAL,
                    subsystem = LOG_SUBSYSTEM_MANAGER,
                    set_disk_id,
                    recovery_count = recoveries.len(),
                    "Replacement recovery deferred because durable recovery inventory is incomplete"
                );
                continue;
            }
            if recoveries.len() != 1 {
                // Two active generations resolved for one set. Neither may
                // run until an operator reconciles them; each is blocked on
                // its own so other sets keep recovering.
                for (task_id, _, _, _) in &recoveries {
                    blocks.block(task_id, &set_disk_id, "multiple active generations resolved for the same set", true);
                }
                debug!(
                    target: "rustfs::heal::manager",
                    event = EVENT_HEAL_UNCLEAN_SHUTDOWN,
                    component = LOG_COMPONENT_HEAL,
                    subsystem = LOG_SUBSYSTEM_MANAGER,
                    set_disk_id,
                    recovery_count = recoveries.len(),
                    "Replacement recovery deferred because multiple durable generations exist"
                );
                continue;
            }
            let Some((task_id, heal_endpoints, buckets, recovery_anchor)) = recoveries.pop() else {
                continue;
            };
            let mut req = HealRequest::new(
                HealType::ErasureSet {
                    buckets,
                    set_disk_id: set_disk_id.clone(),
                },
                HealOptions {
                    pool_index: Some(pool_index),
                    set_index: Some(set_index),
                    timeout: None,
                    ..HealOptions::default()
                },
                HealPriority::Low,
            );
            req.id = task_id;
            req.source = HealRequestSource::AutoHeal;
            req.heal_endpoints = heal_endpoints;
            let request_id = req.id.clone();
            self.replacement_recovery_anchors
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .insert(request_id.clone(), recovery_anchor);
            match self.submit_heal_request(req).await {
                Ok(HealAdmissionResult::Accepted) => {}
                Ok(_) => {
                    self.replacement_recovery_anchors
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner())
                        .remove(&request_id);
                }
                Err(err) => {
                    self.replacement_recovery_anchors
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner())
                        .remove(&request_id);
                    warn!(
                        target: "rustfs::heal::manager",
                        event = EVENT_HEAL_UNCLEAN_SHUTDOWN,
                        component = LOG_COMPONENT_HEAL,
                        subsystem = LOG_SUBSYSTEM_MANAGER,
                        set_disk_id,
                        error = %err,
                        "Replacement recovery enqueue failed"
                    );
                }
            }
        }

        set_disk_ids.retain(|set_disk_id| {
            !replacement_reservations.contains_key(set_disk_id)
                && !conflicted_replacement_sets.contains(set_disk_id)
                && !blocks.set_has_reserving_block(set_disk_id)
        });
        // An incomplete startup inventory cannot establish which replacement
        // generation owns this set. Reinspect it on the next startup.
        local_set_disks.retain(|set_disk_id, _| !conflicted_replacement_sets.contains(set_disk_id));
        if unclean && !set_disk_ids.is_empty() {
            self.enqueue_unclean_set_heals(set_disk_ids).await;
        }
        // Missing shards survive a clean shutdown. Inspect formatted local
        // slots on either kind of startup, without queuing another scan.
        self.start_unclean_pool_metadata_recovery(work, local_set_disks, replacement_reservations);
    }

    async fn enqueue_unclean_set_heals(&self, set_disk_ids: HashSet<String>) {
        info!(
            target: "rustfs::heal::manager",
            event = EVENT_HEAL_UNCLEAN_SHUTDOWN,
            component = LOG_COMPONENT_HEAL,
            subsystem = LOG_SUBSYSTEM_MANAGER,
            set_count = set_disk_ids.len(),
            "Unclean shutdown detected; scheduling erasure-set heal for local sets"
        );

        let buckets = match self.storage.list_buckets().await {
            Ok(buckets) => buckets.iter().map(|b| b.name.clone()).collect::<Vec<String>>(),
            Err(err) => {
                error!(
                    target: "rustfs::heal::manager",
                    event = EVENT_HEAL_UNCLEAN_SHUTDOWN,
                    component = LOG_COMPONENT_HEAL,
                    subsystem = LOG_SUBSYSTEM_MANAGER,
                    error = %err,
                    "Unclean-shutdown heal skipped: bucket listing failed"
                );
                return;
            }
        };

        for set_disk_id in set_disk_ids {
            if self.replacement_recovery_blocks.set_has_reserving_block(&set_disk_id) {
                continue;
            }
            let mut req = HealRequest::new(
                HealType::ErasureSet {
                    buckets: buckets.clone(),
                    set_disk_id: set_disk_id.clone(),
                },
                HealOptions {
                    timeout: None,
                    ..HealOptions::default()
                },
                HealPriority::Low,
            );
            req.source = HealRequestSource::AutoHeal;
            if let Err(err) = self.submit_heal_request(req).await {
                warn!(
                    target: "rustfs::heal::manager",
                    event = EVENT_HEAL_UNCLEAN_SHUTDOWN,
                    component = LOG_COMPONENT_HEAL,
                    subsystem = LOG_SUBSYSTEM_MANAGER,
                    set_disk_id,
                    error = %err,
                    "Unclean-shutdown heal enqueue failed"
                );
            }
        }
    }

    fn start_unclean_pool_metadata_recovery(
        &self,
        work: &HealWork,
        local_set_disks: HashMap<String, Vec<(String, Uuid)>>,
        mut replacement_reservations: HashMap<String, Vec<(DiskStore, String)>>,
    ) {
        if local_set_disks.is_empty() {
            return;
        }
        let mut pending: BTreeMap<_, _> = local_set_disks.into_iter().collect();
        let storage = self.storage.clone();
        let active = self.active_heals.clone();
        let queue = self.heal_queue.clone();
        let retrying = self.retrying_heals.clone();
        let queued_pool_metadata = self.queued_pool_metadata.clone();
        let blocks = self.replacement_recovery_blocks.clone();
        let config = self.config.clone();
        let notify = self.notify.clone();
        let cancelled = self.cancel_token.clone();
        let large_cluster = storage.total_cluster_drives() >= 256;
        work.spawn(move |_| async move {
            let base_interval = config.read().await.heal_interval;
            let effective = if large_cluster {
                base_interval.max(Duration::from_secs(30))
            } else {
                base_interval
            };
            if large_cluster {
                let jitter_ms = uuid::Uuid::new_v4().as_u64_pair().0 % 30_000;
                tokio::select! {
                    _ = cancelled.cancelled() => return,
                    _ = tokio::time::sleep(Duration::from_secs(15) + Duration::from_millis(jitter_ms)) => {}
                }
            }
            let mut ticker = interval(effective);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            while !pending.is_empty() {
                tokio::select! {
                    _ = cancelled.cancelled() => return,
                    _ = ticker.tick() => {}
                }
                let mut settled = Vec::new();
                for (set_id, disks) in &pending {
                    if blocks.set_has_reserving_block(set_id) {
                        continue;
                    }
                    if let Some(owners) = replacement_reservations.get(set_id) {
                        let reserved = tokio::select! {
                            _ = cancelled.cancelled() => return,
                            result = replacement_intent_still_present(owners) => result,
                        };
                        if !matches!(reserved, Ok(false)) {
                            continue;
                        }
                        replacement_reservations.remove(set_id);
                    }
                    let Ok((pool, set)) = crate::heal::utils::parse_set_disk_id(set_id) else {
                        settled.push(set_id.clone());
                        continue;
                    };
                    let probe = tokio::select! {
                        _ = cancelled.cancelled() => return,
                        probe = storage.unclean_pool_metadata_needs_repair(pool, set, disks) => probe,
                    };
                    match probe {
                        Ok(false) => settled.push(set_id.clone()),
                        Ok(true) => {
                            let config = config.read().await;
                            // Match manager admission's active -> queue -> retrying lock order.
                            let active = active.lock().await;
                            let mut queue = queue.lock().await;
                            let retrying = retrying.lock().await;
                            if cancelled.is_cancelled() {
                                return;
                            }
                            if !blocks.set_has_reserving_block(set_id)
                                && let Some(task_id) =
                                    enqueue_unclean_pool_metadata(&config, &active, &mut queue, &retrying, set_id, (pool, set))
                            {
                                let mut disks = disks.clone();
                                disks.sort_unstable();
                                queued_pool_metadata.lock().insert(task_id, disks);
                                // The scheduler now owns this attempt and its retry budget.
                                settled.push(set_id.clone());
                                notify.notify_one();
                            }
                        }
                        Err(Error::Storage(crate::heal::StorageError::PreconditionFailed)) => {
                            debug!(
                                target: "rustfs::heal::manager",
                                event = EVENT_HEAL_UNCLEAN_SHUTDOWN,
                                component = LOG_COMPONENT_HEAL,
                                subsystem = LOG_SUBSYSTEM_MANAGER,
                                state = "deferred_stale_identity",
                                set_disk_id = set_id,
                                "Pool metadata recovery deferred until the next startup"
                            );
                            settled.push(set_id.clone());
                        }
                        Err(_) => continue,
                    }
                }
                for set_id in settled {
                    pending.remove(&set_id);
                }
            }
        });
    }
}

/// Startup already verified the intent and its locations. An unreadable
/// directory cannot prove release, and listing never mutates replacement state.
async fn replacement_intent_still_present(owners: &[(DiskStore, String)]) -> Result<bool> {
    for (disk, task_id) in owners {
        if ResumeUtils::get_replacement_intent_tasks(disk).await?.contains(task_id) {
            return Ok(true);
        }
    }
    Ok(false)
}

/// A queued/active/retrying owner and a full queue both defer the initial
/// admission. Once admitted, the scheduler owns the attempt and its retries.
fn enqueue_unclean_pool_metadata(
    config: &HealConfig,
    active: &HashMap<String, Arc<HealTask>>,
    queue: &mut PriorityHealQueue,
    retrying: &HashMap<String, RetryingHeal>,
    set_id: &str,
    scope: (usize, usize),
) -> Option<String> {
    if active
        .values()
        .any(|task| heal_request_set_key_for_task(task).as_deref() == Some(set_id))
        || queue
            .requests()
            .chain(retrying.values().map(|entry| &entry.request))
            .any(|request| heal_request_set_key(request).as_deref() == Some(set_id))
    {
        return None;
    }

    let mut request = HealRequest::new(
        HealType::ErasureSet {
            buckets: Vec::new(),
            set_disk_id: set_id.to_owned(),
        },
        HealOptions {
            pool_index: Some(scope.0),
            set_index: Some(scope.1),
            ..HealOptions::default()
        },
        HealPriority::Low,
    );
    request.source = HealRequestSource::AutoHeal;
    let task_id = request.id.clone();
    (HealManager::admit_request_to_queue(queue, request, config, "unclean_pool_metadata", false).result
        == HealAdmissionResult::Accepted)
        .then_some(task_id)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unclean_pool_metadata_waits_for_same_set_admin_and_queue_space() {
        let config = HealConfig {
            queue_size: 1,
            ..HealConfig::default()
        };
        let set_id = "pool_0_set_1";
        let mut queue = PriorityHealQueue::new();
        let mut retrying = HashMap::new();
        let admit = |queue: &mut PriorityHealQueue, retrying: &HashMap<String, RetryingHeal>| {
            enqueue_unclean_pool_metadata(&config, &HashMap::new(), queue, retrying, set_id, (0, 1))
        };
        let mut audit = HealRequest::new(
            HealType::ErasureSet {
                buckets: vec!["user-bucket".to_string()],
                set_disk_id: set_id.to_string(),
            },
            HealOptions::default(),
            HealPriority::Normal,
        );
        audit.source = HealRequestSource::Admin;
        assert_eq!(queue.push(audit.clone()), QueuePushOutcome::Accepted);
        assert!(admit(&mut queue, &retrying).is_none());
        assert_eq!(queue.pop().expect("queued audit retained").id, audit.id);

        retrying.insert(
            audit.id.clone(),
            RetryingHeal {
                request: audit,
                error: "temporary storage delay".to_string(),
                cancel_token: CancellationToken::new(),
            },
        );
        assert!(admit(&mut queue, &retrying).is_none());
        assert!(queue.is_empty());

        let other = HealRequest::new(
            HealType::ErasureSet {
                buckets: vec!["other-bucket".to_string()],
                set_disk_id: "pool_0_set_2".to_string(),
            },
            HealOptions::default(),
            HealPriority::Normal,
        );
        retrying.clear();
        let other_id = other.id.clone();
        assert_eq!(queue.push(other), QueuePushOutcome::Accepted);
        assert!(admit(&mut queue, &retrying).is_none());
        assert_eq!(queue.pop().expect("other set retained when queue full").id, other_id);

        let repair_id = admit(&mut queue, &retrying).expect("admitted after audit and queue released");
        assert!(admit(&mut queue, &retrying).is_none());
        let repair = queue.pop().expect("one metadata-only repair after audit released the set");
        assert_eq!(repair.id, repair_id);
        assert_eq!(repair.source, HealRequestSource::AutoHeal);
        assert!(repair.heal_endpoints.is_empty());
        assert!(
            matches!(repair.heal_type, HealType::ErasureSet { buckets, set_disk_id } if buckets.is_empty() && set_disk_id == set_id)
        );
        assert!(queue.is_empty());
    }

    #[test]
    fn replacement_replay_requires_every_target_to_be_local() {
        let local = HashSet::from(["http://node-b:9000/disk".to_string()]);

        assert!(replacement_targets_belong_to_local_node(&["http://node-b:9000/disk".to_string()], &local));
        assert!(!replacement_targets_belong_to_local_node(&[], &local));
        assert!(!replacement_targets_belong_to_local_node(
            &["http://node-a:9000/disk".to_string()],
            &local
        ));
        assert!(!replacement_targets_belong_to_local_node(
            &["http://node-b:9000/disk".to_string(), "http://node-c:9000/disk".to_string(),],
            &local
        ));
    }
}
