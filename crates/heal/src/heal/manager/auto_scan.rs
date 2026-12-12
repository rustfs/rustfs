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
/// The automatic disk scanner: replacement discovery and unformatted-disk enqueue.
use super::*;
use crate::heal::DiskStore;
use std::collections::BTreeMap;

pub(super) fn extend_replacement_recovery_disks(
    inventory: &mut BTreeMap<String, DiskStore>,
    disks: impl IntoIterator<Item = DiskStore>,
) {
    for disk in disks {
        // Preserve the local snapshot when later inventory repeats its endpoint.
        inventory.entry(disk.endpoint().to_string()).or_insert(disk);
    }
}

impl HealManager {
    /// Start background task to auto scan local disks and enqueue erasure set heal requests
    pub(super) async fn start_auto_disk_scanner(&self) -> Result<()> {
        let config = self.config.clone();
        let heal_queue = self.heal_queue.clone();
        let active_heals = self.active_heals.clone();
        let task_aliases = self.task_aliases.clone();
        let displaced_terminals = self.displaced_terminals.clone();
        let mrf_repair_notice_targets = self.mrf_repair_notice_targets.clone();
        let storage = self.storage.clone();
        let admission = storage.background_node_admission();
        let replacement_recovery_anchors = self.replacement_recovery_anchors.clone();
        let blocks = self.replacement_recovery_blocks.clone();
        let cancel_token = self.cancel_token.clone();
        let notify = self.notify.clone();
        let runtime = self.runtime.clone();
        let mut duration = {
            let config = config.read().await;
            config.heal_interval
        };
        if duration < Duration::from_secs(10) {
            duration = Duration::from_secs(10);
        }
        let total_drives = storage.total_cluster_drives();
        let large_cluster = total_drives >= 256;
        if large_cluster {
            duration = duration.max(Duration::from_secs(60));
        }
        info!(
            target: "rustfs::heal::manager",
            event = EVENT_HEAL_AUTO_SCAN_STATE,
            component = LOG_COMPONENT_HEAL,
            subsystem = LOG_SUBSYSTEM_DISK_SCANNER,
            state = "started",
            interval = ?duration,
            "Heal auto disk scanner started"
        );

        self.workers.spawn_fixed(1, move |_parent| async move {
            if large_cluster {
                // Defer and stagger the first large-cluster auto-scan pass so
                // hundreds of nodes do not flood remote disks with replacement-intent
                // RPCs simultaneously during cold boot.
                let jitter_ms = (uuid::Uuid::new_v4().as_u128() as u64) % (duration.as_millis() as u64);
                let initial_delay = Duration::from_secs(30) + Duration::from_millis(jitter_ms);
                tokio::select! {
                    _ = cancel_token.cancelled() => return,
                    _ = runtime.sleep(initial_delay) => {}
                }
            }
            let mut interval = runtime.interval(duration);

            loop {
                let mut candidate_count = 0usize;
                let mut skipped_duplicate_count = 0usize;
                let mut skipped_invalid_count = 0usize;
                let mut enqueued_count = 0usize;
                let mut not_enqueued_count = 0usize;
                let mut dropped_count = 0usize;
                let mut full_count = 0usize;
                tokio::select! {
                    _ = cancel_token.cancelled() => {
                        info!(
                            target: "rustfs::heal::manager",
                            event = EVENT_HEAL_AUTO_SCAN_STATE,
                            component = LOG_COMPONENT_HEAL,
                            subsystem = LOG_SUBSYSTEM_DISK_SCANNER,
                            state = "shutdown",
                            "Heal auto disk scanner stopped"
                        );
                        break;
                    }
                    _ = interval.tick() => {
                        // Build list of endpoints that need healing
                        let mut endpoints = HashMap::<String, Vec<Endpoint>>::new();
                        let mut durable_recoveries = HashMap::<String, (String, Vec<Endpoint>, Vec<String>, String)>::new();
                        let mut durable_recovery_candidates = HashMap::<String, ReplacementRecoveryCandidate>::new();
                        let mut conflicted_recovery_tasks = HashSet::<String>::new();
                        let mut conflicted_recovery_sets = HashSet::<String>::new();
                        let mut deferred_recovery_sets = HashSet::<String>::new();
                        // This tick lacks local evidence for these sets/endpoints;
                        // later inventory must not turn the deferral into absence.
                        let mut metadata_deferred_sets = HashSet::<String>::new();
                        let mut metadata_deferred_endpoints = HashSet::<String>::new();
                        let mut deferred_replacement_endpoints = HashSet::<String>::new();
                        let local_disks = {
                            let local_disk_map = local_disk_map_read().await;
                            local_disk_map.values().flatten().cloned().collect::<Vec<_>>()
                        };
                        let mut local_endpoints = HashMap::with_capacity(local_disks.len());
                        for disk in &local_disks {
                            let endpoint = disk.endpoint();
                            local_endpoints.entry(endpoint.to_string()).or_insert(endpoint);
                        }
                        // Formatting removes a target from blank-disk discovery, but its
                        // unfinished intent may still live on a remote survivor.
                        let recovery_sets = local_disks
                            .iter()
                            .filter_map(|disk| {
                                let endpoint = disk.endpoint();
                                crate::heal::utils::format_set_disk_id_from_i32(endpoint.pool_idx, endpoint.set_idx)
                            })
                            .collect::<HashSet<_>>();
                        for disk in &local_disks {
                            let endpoint = disk.endpoint();
                            let runtime_state = disk.runtime_state();
                            let set_disk_id =
                                crate::heal::utils::format_set_disk_id_from_i32(endpoint.pool_idx, endpoint.set_idx);
                            // A blocked generation that still reserves this
                            // set's slots defers fresh admission for the set;
                            // discovery below keeps re-evaluating that record.
                            if set_disk_id
                                .as_ref()
                                .is_some_and(|set_disk_id| blocks.set_has_reserving_block(set_disk_id))
                            {
                                skipped_invalid_count += 1;
                                debug!(
                                    target: "rustfs::heal::manager",
                                    event = EVENT_HEAL_AUTO_SCAN_DISK,
                                    component = LOG_COMPONENT_HEAL,
                                    subsystem = LOG_SUBSYSTEM_DISK_SCANNER,
                                    endpoint = %endpoint,
                                    set_disk_id = set_disk_id.as_deref().unwrap_or_default(),
                                    disk_state = "replacement_recovery_blocked",
                                    "Heal auto-scan replacement deferred because a durable generation is blocked"
                                );
                                continue;
                            }

                            // Preserve backend format results separately from admission deferral.
                            let probe = run_local_metadata(
                                disk, admission.as_ref(), &cancel_token, disk.get_disk_id(),
                            ).await;
                            // Native capability projection can defer after the outer plan was acquired.
                            let resource_deferred = admission.is_some()
                                && matches!(&probe, Ok(Err(DiskError::Io(error))) if error.kind() == std::io::ErrorKind::WouldBlock);
                            let disk_id = match probe {
                                Ok(result) if !resource_deferred => result,
                                _ => {
                                    if cancel_token.is_cancelled() {
                                        return;
                                    }
                                    metadata_deferred_endpoints.insert(endpoint.to_string());
                                    if let Some(set) = &set_disk_id {
                                        metadata_deferred_sets.insert(set.clone());
                                        deferred_recovery_sets.insert(set.clone());
                                    }
                                    skipped_invalid_count += 1;
                                    continue;
                                }
                            };
                            if admission.is_some() && cancel_token.is_cancelled() {
                                return;
                            }
                            match disk_id {
                                Err(DiskError::UnformattedDisk) => {
                                    if !super::super::replacement_readiness::auto_replacement_target_ready(disk, &local_disks)
                                        .await
                                        && !super::super::replacement_readiness::directory_backed_replacement_fallback_enabled()
                                    {
                                        deferred_replacement_endpoints.insert(endpoint.to_string());
                                        skipped_invalid_count += 1;
                                        debug!(
                                            target: "rustfs::heal::manager",
                                            event = EVENT_HEAL_AUTO_SCAN_DISK,
                                            component = LOG_COMPONENT_HEAL,
                                            subsystem = LOG_SUBSYSTEM_DISK_SCANNER,
                                            endpoint = %endpoint,
                                            disk_state = "replacement_path_unavailable",
                                            "Heal auto-scan replacement deferred"
                                        );
                                        continue;
                                    }
                                    let Some(set_disk_id) = set_disk_id else {
                                        skipped_invalid_count += 1;
                                        continue;
                                    };
                                    candidate_count += 1;
                                    debug!(
                                        target: "rustfs::heal::manager",
                                        event = EVENT_HEAL_AUTO_SCAN_DISK,
                                        component = LOG_COMPONENT_HEAL,
                                        subsystem = LOG_SUBSYSTEM_DISK_SCANNER,
                                        endpoint = %endpoint,
                                        disk_state = "unformatted",
                                        "Heal auto-scan candidate detected"
                                    );
                                    endpoints.entry(set_disk_id).or_default().push(endpoint);
                                }
                                Err(e) => {
                                    warn!(
                                        target: "rustfs::heal::manager",
                                        event = EVENT_HEAL_AUTO_SCAN_DISK,
                                        component = LOG_COMPONENT_HEAL,
                                        subsystem = LOG_SUBSYSTEM_DISK_SCANNER,
                                        endpoint = %endpoint,
                                        disk_state = "check_failed",
                                        error = ?e,
                                        "Heal auto-scan disk inspection failed"
                                    );
                                }
                                Ok(_) => {
                                    if runtime_state.as_str() == "returning" && let Some(set_disk_id) = set_disk_id {
                                        candidate_count += 1;
                                        debug!(
                                            target: "rustfs::heal::manager",
                                            event = EVENT_HEAL_AUTO_SCAN_DISK,
                                            component = LOG_COMPONENT_HEAL,
                                            subsystem = LOG_SUBSYSTEM_DISK_SCANNER,
                                            endpoint = %endpoint,
                                            set_disk_id,
                                            disk_state = "returning",
                                            "Heal auto-scan returning disk candidate detected"
                                        );
                                        endpoints.entry(set_disk_id).or_default().push(endpoint);
                                    }
                                }
                            }
                        }

                        let mut recovery_disks = BTreeMap::new();
                        extend_replacement_recovery_disks(&mut recovery_disks, local_disks.iter().cloned());
                        for set_disk_id in &recovery_sets {
                            if metadata_deferred_sets.contains(set_disk_id) {
                                continue;
                            }
                            match storage.replacement_intent_disks(set_disk_id, Some(&cancel_token)).await {
                                Ok(disks) => extend_replacement_recovery_disks(&mut recovery_disks, disks),
                                Err(Error::TransientSkip { .. }) => {
                                    if cancel_token.is_cancelled() {
                                        return;
                                    }
                                    metadata_deferred_sets.insert(set_disk_id.clone());
                                    deferred_recovery_sets.insert(set_disk_id.clone());
                                }
                                Err(error) => {
                                    conflicted_recovery_sets.insert(set_disk_id.clone());
                                    warn!(
                                        target: "rustfs::heal::manager",
                                        event = EVENT_HEAL_AUTO_SCAN_ENQUEUE,
                                        component = LOG_COMPONENT_HEAL,
                                        subsystem = LOG_SUBSYSTEM_DISK_SCANNER,
                                        set_disk_id,
                                        error = %error,
                                        "Replacement recovery disk discovery failed"
                                    );
                                }
                            }
                        }
                        // Once formatting succeeds a replacement is no longer
                        // discoverable as UnformattedDisk. Re-admit exactly one
                        // incomplete durable generation per set within its
                        // persisted retry budget, or re-admit its
                        // verified terminal cleanup. Multiple generations are a
                        // durable conflict: leave every marker/state intact and
                        // require reconciliation rather than choosing one.
                        for (anchor, disk) in &recovery_disks {
                            let endpoint = disk.endpoint();
                            let disk_set_disk_id =
                                crate::heal::utils::format_set_disk_id_from_i32(endpoint.pool_idx, endpoint.set_idx);
                            if metadata_deferred_endpoints.contains(anchor)
                                || disk_set_disk_id.as_ref().is_some_and(|set| metadata_deferred_sets.contains(set))
                            {
                                continue;
                            }
                            let replacement_task_ids = match ResumeUtils::get_replacement_intent_tasks(disk).await {
                                Ok(task_ids) => task_ids,
                                Err(error) => {
                                    let endpoint_string = endpoint.to_string();
                                    if replacement_discovery_error_is_expected_for_deferred_endpoint(
                                        &error,
                                        &endpoint_string,
                                        &deferred_replacement_endpoints,
                                    ) {
                                        debug!(
                                            target: "rustfs::heal::manager",
                                            event = EVENT_HEAL_AUTO_SCAN_ENQUEUE,
                                            component = LOG_COMPONENT_HEAL,
                                            subsystem = LOG_SUBSYSTEM_DISK_SCANNER,
                                            endpoint = %endpoint,
                                            disk_state = "replacement_path_unavailable",
                                            result = "recovery_records_unavailable",
                                            "Replacement recovery discovery skipped for deferred replacement"
                                        );
                                        continue;
                                    }
                                    if let Some(set_disk_id) = &disk_set_disk_id {
                                        conflicted_recovery_sets.insert(set_disk_id.clone());
                                    }
                                    warn!(
                                        target: "rustfs::heal::manager",
                                        event = EVENT_HEAL_AUTO_SCAN_ENQUEUE,
                                        component = LOG_COMPONENT_HEAL,
                                        subsystem = LOG_SUBSYSTEM_DISK_SCANNER,
                                        endpoint = %endpoint,
                                        error = %error,
                                        "Replacement recovery discovery failed"
                                    );
                                    continue;
                                }
                            };
                            for task_id in replacement_task_ids {
                                let resume_manager = match ResumeManager::load_replacement_intent(disk.clone(), &task_id).await {
                                    Ok(resume_manager) => resume_manager,
                                    Err(error) => {
                                        conflicted_recovery_tasks.insert(task_id.clone());
                                        blocks.block(
                                            &task_id,
                                            disk_set_disk_id.as_deref().unwrap_or_default(),
                                            format!("durable intent could not be loaded: {error}"),
                                            true,
                                        );
                                        warn!(
                                            target: "rustfs::heal::manager",
                                            event = EVENT_HEAL_AUTO_SCAN_ENQUEUE,
                                            component = LOG_COMPONENT_HEAL,
                                            subsystem = LOG_SUBSYSTEM_DISK_SCANNER,
                                            endpoint = %endpoint,
                                            task_id,
                                            error = %error,
                                            "Replacement recovery intent load failed"
                                        );
                                        continue;
                                    }
                                };
                                let state = resume_manager.get_state().await;
                                let reserves_targets = replacement_reserves_targets_on(&state, &local_disks).await;
                                if disk_set_disk_id.as_deref().is_some_and(|disk_set| disk_set != state.set_disk_id) {
                                    let disk_set = disk_set_disk_id.as_deref().unwrap_or_default();
                                    conflicted_recovery_tasks.insert(task_id.clone());
                                    blocks.block(
                                        &task_id,
                                        &state.set_disk_id,
                                        format!(
                                            "durable intent binds to {} but was found on a disk of {disk_set}",
                                            state.set_disk_id
                                        ),
                                        reserves_targets,
                                    );
                                    warn!(
                                        target: "rustfs::heal::manager",
                                        event = EVENT_HEAL_AUTO_SCAN_ENQUEUE,
                                        component = LOG_COMPONENT_HEAL,
                                        subsystem = LOG_SUBSYSTEM_DISK_SCANNER,
                                        endpoint = %endpoint,
                                        task_id,
                                        state_set_disk_id = %state.set_disk_id,
                                        observed_set_disk_id = disk_set,
                                        "Replacement recovery intent set binding is ambiguous"
                                    );
                                    continue;
                                }
                                // A remote survivor may own the durable intent, but only the
                                // node mounting every replacement target may advance or replay it.
                                if state.replacement_targets.iter().any(|target| {
                                    !local_endpoints.contains_key(target)
                                }) {
                                    deferred_recovery_sets.insert(state.set_disk_id.clone());
                                    continue;
                                }
                                if conflicted_recovery_tasks.contains(&task_id) {
                                    continue;
                                }
                                let mut selected = durable_recovery_candidates.remove(&task_id);
                                let candidate_set = state.set_disk_id.clone();
                                let candidate = match ReplacementRecoveryCandidate::new(
                                    state,
                                    anchor.clone(),
                                    endpoint.is_local,
                                ) {
                                    Ok(candidate) => candidate,
                                    Err(error) => {
                                        conflicted_recovery_tasks.insert(task_id.clone());
                                        blocks.block(&task_id, &candidate_set, error.to_string(), reserves_targets);
                                        warn!(
                                            target: "rustfs::heal::manager",
                                            event = EVENT_HEAL_AUTO_SCAN_ENQUEUE,
                                            component = LOG_COMPONENT_HEAL,
                                            subsystem = LOG_SUBSYSTEM_DISK_SCANNER,
                                            endpoint = %endpoint,
                                            task_id,
                                            error = %error,
                                            "Replacement recovery generation binding is ambiguous"
                                        );
                                        continue;
                                    }
                                };
                                if let Err(error) = merge_replacement_recovery_candidate(&mut selected, candidate) {
                                    conflicted_recovery_tasks.insert(task_id.clone());
                                    blocks.block(&task_id, &candidate_set, error.to_string(), reserves_targets);
                                    warn!(
                                        target: "rustfs::heal::manager",
                                        event = EVENT_HEAL_AUTO_SCAN_ENQUEUE,
                                        component = LOG_COMPONENT_HEAL,
                                        subsystem = LOG_SUBSYSTEM_DISK_SCANNER,
                                        endpoint = %endpoint,
                                        task_id,
                                        error = %error,
                                        "Replacement recovery generation merge failed"
                                    );
                                } else if let Some(selected) = selected {
                                    durable_recovery_candidates.insert(task_id, selected);
                                }
                            }
                        }

                        // Resolve only the canonical copy.  Resolving every
                        // replica independently can advance separate revisions
                        // and recreates the duplicate-generation race this scan
                        // is meant to recover from.
                        for (task_id, candidate) in durable_recovery_candidates {
                            // Discovery can observe a remote survivor before it
                            // confirms that every replacement target is mounted
                            // locally.  Do not resolve (and therefore mutate)
                            // that generation in the same pass; the next scan
                            // must make the readiness decision again.
                            if deferred_recovery_sets.contains(&candidate.state.set_disk_id)
                                || conflicted_recovery_sets.contains(&candidate.state.set_disk_id)
                            {
                                continue;
                            }
                            // Every copy merged cleanly: an earlier block for
                            // this generation no longer applies. Later
                            // failures re-block it.
                            blocks.unblock(&task_id);
                            let candidate_set = candidate.state.set_disk_id.clone();
                            let reserves_targets = replacement_reserves_targets_on(&candidate.state, &local_disks).await;
                            let Some(anchor_disk) = recovery_disks.get(&candidate.anchor).cloned() else {
                                deferred_recovery_sets.insert(candidate.state.set_disk_id.clone());
                                continue;
                            };
                            let resume_manager = match ResumeManager::load_replacement_intent(anchor_disk, &task_id).await {
                                Ok(resume_manager) => resume_manager,
                                Err(error) => {
                                    blocks.block(&task_id, &candidate_set, error.to_string(), reserves_targets);
                                    warn!(
                                        target: "rustfs::heal::manager",
                                        event = EVENT_HEAL_AUTO_SCAN_ENQUEUE,
                                        component = LOG_COMPONENT_HEAL,
                                        subsystem = LOG_SUBSYSTEM_DISK_SCANNER,
                                        task_id,
                                        error = %error,
                                        "Canonical replacement recovery intent load failed"
                                    );
                                    continue;
                                }
                            };
                            let mut state = resume_manager.get_state().await;
                            let now = SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default().as_secs();
                            if durable_replacement_recovery_is_waiting_for_grace(&state, &task_id, now) {
                                // Waiting retains generation ownership without
                                // blocking its set as a recovery conflict.
                                deferred_recovery_sets.insert(state.set_disk_id.clone());
                                continue;
                            }
                            if replacement_retry_is_exhausted_active(&state) {
                                match resume_manager
                                    .rearm_replacement_recovery_if_needed(storage.as_ref())
                                    .await
                                {
                                    Ok(true) => state = resume_manager.get_state().await,
                                    Ok(false) => {
                                        // A ready generation without the
                                        // compatibility transient-skip marker
                                        // remains bounded; do not turn it into
                                        // a fresh retry.
                                        if reserves_targets {
                                            blocks.block(
                                                &task_id,
                                                &candidate_set,
                                                state
                                                    .error_message
                                                    .clone()
                                                    .unwrap_or_else(|| "replacement retry budget exhausted".to_string()),
                                                true,
                                            );
                                        }
                                        continue;
                                    }
                                    Err(error) => {
                                        blocks.block(&task_id, &candidate_set, error.to_string(), reserves_targets);
                                        warn!(
                                            target: "rustfs::heal::manager",
                                            event = EVENT_HEAL_AUTO_SCAN_ENQUEUE,
                                            component = LOG_COMPONENT_HEAL,
                                            subsystem = LOG_SUBSYSTEM_DISK_SCANNER,
                                            task_id,
                                            error = %error,
                                            "Replacement recovery readiness probe failed"
                                        );
                                        continue;
                                    }
                                }
                            }
                            if !durable_replacement_recovery_is_due(&state, &task_id) {
                                if reserves_targets {
                                    blocks.block(
                                        &task_id,
                                        &candidate_set,
                                        state
                                            .error_message
                                            .clone()
                                            .unwrap_or_else(|| "durable generation reserves its targets but cannot run".to_string()),
                                        true,
                                    );
                                }
                                continue;
                            }
                            let state = match resume_manager.resolve_replacement_recovery(storage.as_ref()).await {
                                Ok(state) => state,
                                Err(Error::ReplacementTargetNotReady(_)) => {
                                    deferred_recovery_sets.insert(state.set_disk_id.clone());
                                    continue;
                                }
                                Err(error) => {
                                    blocks.block(&task_id, &candidate_set, error.to_string(), reserves_targets);
                                    warn!(
                                        target: "rustfs::heal::manager",
                                        event = EVENT_HEAL_AUTO_SCAN_ENQUEUE,
                                        component = LOG_COMPONENT_HEAL,
                                        subsystem = LOG_SUBSYSTEM_DISK_SCANNER,
                                        task_id,
                                        error = %error,
                                        "Canonical replacement recovery resolution failed"
                                    );
                                    continue;
                                }
                            };
                            let targets = state
                                .replacement_targets
                                .iter()
                                .filter_map(|target| local_endpoints.get(target).cloned())
                                .collect::<Vec<_>>();
                            if targets.len() != state.replacement_targets.len() {
                                deferred_recovery_sets.insert(state.set_disk_id);
                                continue;
                            }
                            // A pending handoff may resolve the predecessor to
                            // its durable successor.  Queue the resolved owner,
                            // not the stale filename that initiated replay.
                            let resolved_task_id = state.task_id.clone();
                            blocks.unblock(&resolved_task_id);
                            let Some(first_target) = targets.first() else {
                                blocks.block(&resolved_task_id, &candidate_set, "resolved generation has no local target", true);
                                continue;
                            };
                            let Some(set_disk_id) = crate::heal::utils::format_set_disk_id_from_i32(
                                first_target.pool_idx,
                                first_target.set_idx,
                            ) else {
                                blocks.block(&resolved_task_id, &candidate_set, "resolved target has no erasure-set slot", true);
                                continue;
                            };
                            if state.set_disk_id != set_disk_id
                                || targets.iter().any(|target| {
                                    crate::heal::utils::format_set_disk_id_from_i32(target.pool_idx, target.set_idx)
                                        .as_deref()
                                        != Some(set_disk_id.as_str())
                                })
                            {
                                blocks.block(
                                    &resolved_task_id,
                                    &candidate_set,
                                    "resolved targets belong to a different erasure set than the generation",
                                    true,
                                );
                                continue;
                            }
                            let resume_endpoint = candidate.anchor;
                            match durable_recoveries.get(&set_disk_id) {
                                Some((existing_task_id, existing_targets, existing_buckets, _))
                                    if existing_task_id != &resolved_task_id
                                        || existing_targets != &targets
                                        || existing_buckets != &state.replacement_buckets => {
                                    // Two active generations resolved for one
                                    // set: block each on its own and leave the
                                    // set alone for this pass.
                                    let reason = "multiple active generations resolved for the same set";
                                    blocks.block(existing_task_id, &set_disk_id, reason, true);
                                    blocks.block(&resolved_task_id, &set_disk_id, reason, true);
                                    conflicted_recovery_sets.insert(set_disk_id);
                                }
                                Some(_) => {}
                                None => {
                                    durable_recoveries.insert(
                                        set_disk_id,
                                        (resolved_task_id, targets, state.replacement_buckets, resume_endpoint),
                                    );
                                }
                            }
                        }

                        for set_disk_id in &deferred_recovery_sets {
                            durable_recoveries.remove(set_disk_id);
                            endpoints.remove(set_disk_id);
                        }
                        for set_disk_id in &conflicted_recovery_sets {
                            durable_recoveries.remove(set_disk_id);
                            endpoints.remove(set_disk_id);
                            warn!(
                                target: "rustfs::heal::manager",
                                event = EVENT_HEAL_AUTO_SCAN_ENQUEUE,
                                component = LOG_COMPONENT_HEAL,
                                subsystem = LOG_SUBSYSTEM_DISK_SCANNER,
                                set_disk_id,
                                result = "durable_generation_conflict",
                                "Replacement recovery deferred because multiple durable generations exist"
                            );
                        }

                        for (set_disk_id, (_, targets, _, _)) in &durable_recoveries {
                            // The durable owner must finish its exact target scope before
                            // newly discovered replacements can start another generation.
                            endpoints.insert(set_disk_id.clone(), targets.clone());
                        }
                        for set_disk_id in &conflicted_recovery_sets {
                            durable_recoveries.remove(set_disk_id);
                            endpoints.remove(set_disk_id);
                        }

                        for target_endpoints in endpoints.values_mut() {
                            target_endpoints.sort_by_key(ToString::to_string);
                            target_endpoints.dedup_by(|left, right| left.to_string() == right.to_string());
                        }

                        if endpoints.is_empty() {
                            debug!(
                                target: "rustfs::heal::manager",
                                event = EVENT_HEAL_AUTO_SCAN_STATE,
                                component = LOG_COMPONENT_HEAL,
                                subsystem = LOG_SUBSYSTEM_DISK_SCANNER,
                                state = "idle",
                                "Heal auto disk scanner idle"
                            );
                            continue;
                        }

                        // Admit one set task with every ready replacement target. Queue deduplication is
                        // set-scoped, so admitting endpoints independently would silently drop later targets.
                        for (set_disk_id, endpoints) in endpoints {
                            // A resolved durable generation replays within its
                            // own target scope and is not held back by another
                            // blocked generation of the set. Only fresh
                            // admission waits for a blocked reservation.
                            if !durable_recoveries.contains_key(&set_disk_id) && blocks.set_has_reserving_block(&set_disk_id) {
                                skipped_invalid_count += 1;
                                debug!(
                                    target: "rustfs::heal::manager",
                                    event = EVENT_HEAL_AUTO_SCAN_ENQUEUE,
                                    component = LOG_COMPONENT_HEAL,
                                    subsystem = LOG_SUBSYSTEM_DISK_SCANNER,
                                    set_disk_id,
                                    result = "replacement_recovery_blocked",
                                    "Heal auto-scan replacement admission deferred because a durable generation is blocked"
                                );
                                continue;
                            }
                            // skip if already queued or healing
                            // Use consistent lock order: queue first, then active_heals to avoid deadlock
                            let mut skip = false;
                            {
                                let queue = heal_queue.lock().await;
                                if queue.contains_erasure_set(&set_disk_id) {
                                    skip = true;
                                }
                            }
                            if !skip {
                                let active = active_heals.lock().await;
                                if active.values().any(|task| {
                                    matches!(
                                        &task.heal_type,
                                        crate::heal::task::HealType::ErasureSet { set_disk_id: active_id, .. }
                                        if active_id == &set_disk_id
                                    )
                                }) {
                                    skip = true;
                                }
                            }

                            if skip {
                                skipped_duplicate_count += 1;
                                debug!(
                                    target: "rustfs::heal::manager",
                                    event = EVENT_HEAL_AUTO_SCAN_ENQUEUE,
                                    component = LOG_COMPONENT_HEAL,
                                    subsystem = LOG_SUBSYSTEM_DISK_SCANNER,
                                    endpoint_count = endpoints.len(),
                                    set_disk_id,
                                    result = "skipped_duplicate",
                                    "Heal auto-scan duplicate skipped"
                                );
                                continue;
                            }

                            // enqueue erasure set heal request for all ready replacements in this set
                            let recovery = durable_recoveries.remove(&set_disk_id);
                            let mut req = HealRequest::new(
                                HealType::ErasureSet {
                                    buckets: recovery
                                        .as_ref()
                                        .map(|(_, _, buckets, _)| buckets.clone())
                                        .unwrap_or_default(),
                                    set_disk_id: set_disk_id.clone(),
                                },
                                HealOptions {
                                    pool_index: endpoints
                                        .first()
                                        .and_then(|endpoint| usize::try_from(endpoint.pool_idx).ok()),
                                    set_index: endpoints
                                        .first()
                                        .and_then(|endpoint| usize::try_from(endpoint.set_idx).ok()),
                                    timeout: None,
                                    ..HealOptions::default()
                                },
                                HealPriority::Low,
                            );
                            let recovery_anchor = recovery.as_ref().map(|(_, _, _, anchor)| anchor.clone());
                            let recovered_replacement = recovery.is_some();
                            if let Some((task_id, _, _, _)) = recovery {
                                req.id = task_id;
                            }
                            req.source = HealRequestSource::AutoHeal;
                            req.heal_endpoints = endpoints.iter().map(ToString::to_string).collect();
                            let request_id = req.id.clone();
                            let endpoint_count = req.heal_endpoints.len();
                            let config = config.read().await;
                            let mut queue = heal_queue.lock().await;
                            let admission_decision =
                                Self::admit_request_to_queue(&mut queue, req, &config, "auto_scan", recovered_replacement);
                            let admission = admission_decision.result;
                            let should_notify =
                                matches!(admission, HealAdmissionResult::Accepted) && config.event_driven_scheduler_enable;
                            let displaced_terminal = admission_decision.displaced_request.as_ref().map(|request| {
                                record_displaced_terminal_at(&displaced_terminals, request, runtime.now_system())
                            });
                            if matches!(admission, HealAdmissionResult::Accepted)
                                && let Some(anchor) = recovery_anchor
                            {
                                replacement_recovery_anchors
                                    .lock()
                                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                                    .insert(request_id, anchor);
                            }
                            drop(queue);
                            drop(config);
                            if let (Some(displaced_task_id), Some(displaced_terminal)) =
                                (admission_decision.displaced_task_id().map(ToOwned::to_owned), displaced_terminal)
                            {
                                remove_displaced_task_aliases_at(
                                    &task_aliases,
                                    &displaced_terminals,
                                    &displaced_task_id,
                                    &displaced_terminal,
                                    runtime.now_system(),
                                )
                                .await;
                                if let Some(targets) = lock_mrf_repair_notice_targets(&mrf_repair_notice_targets).remove(&displaced_task_id) {
                                    for target in targets {
                                        rustfs_common::mrf_channel::release_mrf_identity(
                                            target.kind,
                                            &target.bucket,
                                            &target.object,
                                            target.version_id,
                                            target.scope,
                                            target.lease,
                                        );
                                    }
                                }
                            }
                            if matches!(admission, HealAdmissionResult::Accepted) {
                                if should_notify {
                                    notify.notify_one();
                                }
                                enqueued_count += 1;
                                debug!(
                                    target: "rustfs::heal::manager",
                                    event = EVENT_HEAL_AUTO_SCAN_ENQUEUE,
                                    component = LOG_COMPONENT_HEAL,
                                    subsystem = LOG_SUBSYSTEM_DISK_SCANNER,
                                    endpoint_count,
                                    set_disk_id,
                                    bucket_count = 0,
                                    result = "enqueued",
                                    "Heal auto-scan task enqueued"
                                );
                            } else {
                                if matches!(admission, HealAdmissionResult::Merged) {
                                    skipped_duplicate_count += 1;
                                } else {
                                    not_enqueued_count += 1;
                                }
                                if matches!(admission, HealAdmissionResult::Full) {
                                    full_count += 1;
                                }
                                if matches!(admission, HealAdmissionResult::Dropped(_)) {
                                    dropped_count += 1;
                                }
                                debug!(
                                    target: "rustfs::heal::manager",
                                    event = EVENT_HEAL_AUTO_SCAN_ENQUEUE,
                                    component = LOG_COMPONENT_HEAL,
                                    subsystem = LOG_SUBSYSTEM_DISK_SCANNER,
                                    endpoint_count,
                                    set_disk_id,
                                    bucket_count = 0,
                                    admission = admission.result_label(),
                                    reason = admission.reason_label(),
                                    result = "not_enqueued",
                                    "Heal auto-scan task not enqueued"
                                );
                            }
                        }
                        info!(
                            target: "rustfs::heal::manager",
                            event = EVENT_HEAL_AUTO_SCAN_STATE,
                            component = LOG_COMPONENT_HEAL,
                            subsystem = LOG_SUBSYSTEM_DISK_SCANNER,
                            state = "cycle_completed",
                            candidate_count,
                            enqueued_count,
                            not_enqueued_count,
                            dropped_count,
                            full_count,
                            skipped_duplicate_count,
                            skipped_invalid_count,
                            "Heal auto-scan cycle completed"
                        );
                    }
                }
            }
        })?;
        Ok(())
    }
}
