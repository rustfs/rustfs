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
/// erasure-set heal: drives the ErasureSetHealer across the set's buckets
use super::*;
use crate::heal::DiskStore;

pub(super) async fn load_verified_replacement_resume(disk: &DiskStore, task_id: &str) -> Result<ResumeManager> {
    let resume_manager = ResumeManager::load_replacement_intent(disk.clone(), task_id).await?;
    resume_manager.ensure_replacement_completion_proof().await?;
    Ok(resume_manager)
}

impl HealTask {
    #[cfg(test)]
    pub(super) async fn heal_erasure_set(&self, buckets: Vec<String>, set_disk_id: String) -> Result<()> {
        self.heal_erasure_set_owned(buckets, set_disk_id, None).await
    }

    pub(super) async fn heal_erasure_set_owned(
        &self,
        buckets: Vec<String>,
        set_disk_id: String,
        parent: Option<&super::super::manager::HealWork>,
    ) -> Result<()> {
        if !self.unclean_pool_metadata_disks.is_empty() {
            let (pool, set) = crate::heal::utils::parse_set_disk_id(&set_disk_id)?;
            if self.source != HealRequestSource::AutoHeal
                || !buckets.is_empty()
                || !self.heal_endpoints.is_empty()
                || self.options.pool_index != Some(pool)
                || self.options.set_index != Some(set)
                || !self.options.recreate_missing
                || self.options.dry_run
                || self.options.no_lock
            {
                return Err(Error::Storage(crate::heal::StorageError::PreconditionFailed));
            }
            self.check_control_flags().await?;
            self.await_with_control(self.storage.repair_unclean_pool_metadata(
                pool,
                set,
                self.unclean_pool_metadata_disks.clone(),
            ))
            .await?;
            return self.check_control_flags().await;
        }
        debug!(
            target: "rustfs::heal::task",
            event = EVENT_HEAL_ERASURE_SET_STAGE,
            component = LOG_COMPONENT_HEAL,
            subsystem = LOG_SUBSYSTEM_TASK,
            task_id = %self.id,
            set_disk_id,
            bucket_count = buckets.len(),
            stage = "start",
            "Heal erasure set started"
        );

        // update progress
        {
            let mut progress = self.progress.write().await;
            progress.set_current_object(Some(format!("erasure_set: {} ({} buckets)", set_disk_id, buckets.len())));
            progress.update_stage(0, 4);
        }

        let mut heal_opts = HealOpts {
            recursive: self.options.recursive,
            dry_run: self.options.dry_run,
            remove: self.options.remove_corrupted,
            recreate: self.options.recreate_missing,
            scan_mode: self.options.scan_mode,
            update_parity: self.options.update_parity,
            no_lock: self.options.no_lock,
            read_repair: false,
            pool: self.options.pool_index,
            set: self.options.set_index,
        };
        let admin_resume_disk = if self.source == HealRequestSource::Admin {
            let (pool, set) = crate::heal::utils::parse_set_disk_id(&set_disk_id)?;
            if heal_opts.pool.is_some_and(|expected| expected != pool) || heal_opts.set.is_some_and(|expected| expected != set) {
                return Err(Error::InvalidHealType {
                    heal_type: "Conflicting administrator erasure-set selectors".to_string(),
                });
            }
            heal_opts.pool = Some(pool);
            heal_opts.set = Some(set);
            let owner = match &self.admin_recovery {
                Some(recovery) => self.await_with_control(recovery.resume_disk(&self.id)).await?,
                None => None,
            };
            let disk = match owner {
                Some(disk) => disk,
                None => {
                    self.await_with_control(self.storage.get_disk_for_resume(&set_disk_id))
                        .await?
                }
            };
            // Restore acknowledged work before any fallible format or listing
            // prepass can produce a terminal result for this token.
            if CheckpointManager::has_checkpoint(&disk, &self.id).await {
                let snapshot = CheckpointManager::load_from_disk(disk.clone(), &self.id)
                    .await?
                    .get_checkpoint()
                    .await;
                if let Some(admin) = snapshot.admin {
                    admin.validate_scope(&set_disk_id, &heal_opts)?;
                    self.restore_outcome(admin.outcome).await;
                }
            }
            Some(disk)
        } else {
            None
        };

        let mut is_auto_replacement = matches!(self.source, HealRequestSource::AutoHeal) && !self.heal_endpoints.is_empty();
        if is_auto_replacement
            && crate::heal::replacement_readiness::directory_backed_replacement_fallback_enabled()
            && self
                .await_with_control(self.storage.replacement_target_identities(&self.heal_endpoints))
                .await
                .is_err()
        {
            // Directory-backed endpoints cannot pass replacement admission; the
            // operator opted out of disk checks, so heal the set the way the
            // pre-admission `heal_disk` path did instead of deferring forever.
            warn!(
                target: "rustfs::heal::task",
                event = EVENT_HEAL_ERASURE_SET_STAGE,
                component = LOG_COMPONENT_HEAL,
                subsystem = LOG_SUBSYSTEM_TASK,
                task_id = %self.id,
                set_disk_id,
                stage = "replacement_admission",
                result = "directory_backed_fallback",
                target_count = self.heal_endpoints.len(),
                "Heal erasure set falls back to set-wide format heal for a replacement target that is not an independently mounted disk"
            );
            is_auto_replacement = false;
        }
        let replacement_targets = if is_auto_replacement {
            self.heal_endpoints.clone()
        } else {
            Vec::new()
        };
        let replacement_resume_disk = if is_auto_replacement {
            let mut requested_targets = self.heal_endpoints.clone();
            requested_targets.sort_unstable();
            requested_targets.dedup();
            let selection = self
                .await_with_control(
                    self.storage
                        .get_replacement_resume_disk(&set_disk_id, &self.id, &self.heal_endpoints),
                )
                .await?;
            let disk = match selection {
                crate::heal::storage::ReplacementResumeDisk::Existing(disk) => {
                    if let Some(anchor) = &self.replacement_resume_endpoint
                        && disk.endpoint().to_string() != *anchor
                    {
                        return Err(Error::TaskExecutionFailed {
                            message: format!("Replacement resume anchor changed for automatic heal {set_disk_id}"),
                        });
                    }
                    Some(disk)
                }
                crate::heal::storage::ReplacementResumeDisk::Fresh => {
                    if self.replacement_resume_endpoint.is_some() {
                        return Err(Error::TaskExecutionFailed {
                            message: format!("Replacement resume anchor is unavailable for automatic heal {set_disk_id}"),
                        });
                    }
                    None
                }
            };
            if let Some(disk) = disk.as_ref()
                && ResumeManager::has_replacement_intent(disk, &self.id).await
            {
                let resume_manager = ResumeManager::load_replacement_intent(disk.clone(), &self.id).await?;
                let state = resume_manager.get_state().await;
                if state.completed
                    && matches!(state.replacement_phase, ReplacementPhase::CleanupPending)
                    && state.set_disk_id == set_disk_id
                    && state.replacement_targets == requested_targets
                    && state.replacement_generation.as_deref() == Some(self.id.as_str())
                {
                    resume_manager.ensure_replacement_completion_proof().await?;
                    if CheckpointManager::has_checkpoint(disk, &self.id).await {
                        CheckpointManager::load_from_disk(disk.clone(), &self.id)
                            .await?
                            .cleanup()
                            .await?;
                    }
                    resume_manager.cleanup().await?;
                    return Ok(());
                }
            }
            disk
        } else {
            None
        };

        let replacement_execution = if is_auto_replacement {
            let execution = self.storage.replacement_execution(&self.heal_endpoints).await?;
            *self.replacement_execution.write().await = Some(execution.clone());
            Some(execution)
        } else {
            None
        };
        let replacement_resume_disk = if is_auto_replacement {
            Some(match replacement_resume_disk {
                Some(disk) => disk,
                None => {
                    self.await_with_control(self.storage.get_disk_for_resume_excluding(&set_disk_id, &self.heal_endpoints))
                        .await?
                }
            })
        } else {
            None
        };

        let mut buckets = if buckets.is_empty() && self.source != HealRequestSource::Admin {
            debug!(
                target: "rustfs::heal::task",
                event = EVENT_HEAL_ERASURE_SET_STAGE,
                component = LOG_COMPONENT_HEAL,
                subsystem = LOG_SUBSYSTEM_TASK,
                task_id = %self.id,
                set_disk_id,
                stage = "list_buckets",
                "Heal erasure set bucket list resolved"
            );
            let bucket_infos = self.await_with_control(self.storage.list_buckets()).await?;
            bucket_infos.into_iter().map(|info| info.name).collect()
        } else {
            buckets
        };

        // Persist automatic replacement intent on a surviving disk before the
        // first target format write. A task retry keeps this id; a newly
        // admitted blank replacement gets a fresh id and cannot reuse cursor
        // progress from an older disk at the same endpoint.
        let replacement_resume = if let Some(execution) = &replacement_execution {
            self.check_control_flags().await?;
            // Bind durable intent to the mounts whose execution leases we hold.
            let identities = execution.identities().to_vec();
            let disk = replacement_resume_disk.clone().ok_or_else(|| Error::TaskExecutionFailed {
                message: format!("Replacement resume disk is missing for automatic heal {set_disk_id}"),
            })?;
            let manager = ResumeManager::new_replacement_intent(
                disk.clone(),
                self.id.clone(),
                set_disk_id.clone(),
                buckets.clone(),
                self.heal_endpoints.clone(),
                identities.clone(),
            )
            .await?;
            *self.replacement_resume_disk.write().await = Some(disk.clone());
            let state = manager.get_state().await;
            self.replacement_start_retry_count.store(state.retry_count, Ordering::Release);
            buckets = if state.completed {
                state.replacement_buckets
            } else {
                self.await_with_control(manager.prepare_replacement_bucket_pass(self.storage.as_ref()))
                    .await?
            };
            Some((disk, manager, identities))
        } else {
            None
        };

        self.apply_erasure_set_usage_baseline(&buckets).await?;

        let healing_marker = format!("{set_disk_id}:{}", self.id);
        if let Some((disk, resume_manager, _)) = replacement_resume.as_ref() {
            let state = resume_manager.get_state().await;
            if state.completed && matches!(state.replacement_phase, ReplacementPhase::Verified) {
                resume_manager.ensure_replacement_completion_proof().await?;
                super::super::clear_healing_markers_after_verified(&self.heal_endpoints, &healing_marker).await?;
                resume_manager.mark_replacement_cleanup_pending().await?;
                if CheckpointManager::has_checkpoint(disk, &self.id).await {
                    CheckpointManager::load_from_disk(disk.clone(), &self.id)
                        .await?
                        .cleanup()
                        .await?;
                }
                resume_manager.cleanup().await?;
                return Ok(());
            }
        }

        // Step 1: Perform disk format heal using ecstore
        debug!(
            target: "rustfs::heal::task",
            event = EVENT_HEAL_ERASURE_SET_STAGE,
            component = LOG_COMPONENT_HEAL,
            subsystem = LOG_SUBSYSTEM_TASK,
            task_id = %self.id,
            set_disk_id,
            stage = "heal_format",
            "Heal erasure set stage entered"
        );
        if is_auto_replacement {
            let Some((_, _, expected_identities)) = replacement_resume.as_ref() else {
                return Err(Error::TaskExecutionFailed {
                    message: format!("Replacement intent is missing for automatic heal {set_disk_id}"),
                });
            };
            self.verify_replacement_identity_fence(expected_identities, &set_disk_id, "format")
                .await?;
        }
        let format_result = if is_auto_replacement {
            let pool_index = self.options.pool_index.ok_or_else(|| Error::TaskExecutionFailed {
                message: format!("Missing pool scope for automatic replacement heal {set_disk_id}"),
            })?;
            let set_index = self.options.set_index.ok_or_else(|| Error::TaskExecutionFailed {
                message: format!("Missing set scope for automatic replacement heal {set_disk_id}"),
            })?;
            self.await_with_control(self.storage.heal_replacement_format(
                self.options.dry_run,
                pool_index,
                set_index,
                &self.heal_endpoints,
            ))
            .await
        } else {
            self.await_with_control(self.storage.heal_format(self.options.dry_run)).await
        };

        match format_result {
            Ok((result, error)) => {
                if let Some(e) = error {
                    if Self::is_no_heal_required_error(&e) {
                        debug!(
                            target: "rustfs::heal::task",
                            event = EVENT_HEAL_ERASURE_SET_RESULT,
                            component = LOG_COMPONENT_HEAL,
                            subsystem = LOG_SUBSYSTEM_TASK,
                            task_id = %self.id,
                            set_disk_id,
                            result = "format_noop",
                            "Heal erasure set format repair skipped because no format heal was required"
                        );
                    } else {
                        let error = e;
                        if error.is_recoverable_heal() {
                            return Err(error);
                        }
                        error!(
                            target: "rustfs::heal::task",
                            event = EVENT_HEAL_ERASURE_SET_RESULT,
                            component = LOG_COMPONENT_HEAL,
                            subsystem = LOG_SUBSYSTEM_TASK,
                            task_id = %self.id,
                            set_disk_id,
                            result = "format_failed",
                            error = %error,
                            "Heal erasure set failed"
                        );
                        {
                            let mut progress = self.progress.write().await;
                            progress.update_stage(4, 4);
                        }
                        return Err(Error::TaskExecutionFailed {
                            message: format!("Failed to heal disk format for {set_disk_id}: {error}"),
                        });
                    }
                } else {
                    debug!(
                        target: "rustfs::heal::task",
                        event = EVENT_HEAL_ERASURE_SET_RESULT,
                        component = LOG_COMPONENT_HEAL,
                        subsystem = LOG_SUBSYSTEM_TASK,
                        task_id = %self.id,
                        set_disk_id,
                        drives_healed = result.drives_healed(),
                    drives_total = result.drives_reported(),
                        result = "format_ok",
                        "Heal erasure set format repaired"
                    );
                }
                if !self.options.dry_run && !target_outcomes_complete(&result, &self.heal_endpoints) {
                    return Err(Error::TaskExecutionFailed {
                        message: format!("Failed to verify formatted replacement targets for {set_disk_id}"),
                    });
                }
                if let Some((_, _, expected_identities)) = &replacement_resume {
                    let identities = self
                        .await_with_control(self.storage.replacement_target_identities(&self.heal_endpoints))
                        .await?;
                    if !replacement_target_identities_match(expected_identities, &identities) {
                        return Err(Error::TaskExecutionFailed {
                            message: format!("Replacement target changed after format for automatic heal {set_disk_id}"),
                        });
                    }
                }
            }
            Err(Error::TaskCancelled) => return Err(Error::TaskCancelled),
            Err(Error::TaskTimeout) => return Err(Error::TaskTimeout),
            Err(e) => {
                if e.is_recoverable_heal() {
                    return Err(e);
                }
                error!(
                    target: "rustfs::heal::task",
                    event = EVENT_HEAL_ERASURE_SET_RESULT,
                    component = LOG_COMPONENT_HEAL,
                    subsystem = LOG_SUBSYSTEM_TASK,
                    task_id = %self.id,
                    set_disk_id,
                    result = "format_failed",
                    error = %e,
                    "Heal erasure set failed"
                );
                {
                    let mut progress = self.progress.write().await;
                    progress.update_stage(4, 4);
                }
                return Err(Error::TaskExecutionFailed {
                    message: format!("Failed to heal disk format for {set_disk_id}: {e}"),
                });
            }
        }

        {
            let mut progress = self.progress.write().await;
            progress.update_stage(1, 4);
        }

        // The rebuilt disks are formatted now: mark them as healing so
        // DiskInfo.healing reflects the rebuild until it completes.
        if let (Some(execution), Some((_, manager, _))) = (&replacement_execution, &replacement_resume) {
            manager.acquire_replacement_markers(execution).await?;
        } else {
            super::super::set_healing_markers(&self.heal_endpoints, &healing_marker).await?;
        }
        if let Some((_, replacement_resume, expected_identities)) = &replacement_resume {
            self.verify_replacement_identity_fence(expected_identities, &set_disk_id, "marker acquisition")
                .await?;
            replacement_resume
                .mark_replacement_rebuilding(expected_identities.clone())
                .await?;
            self.replacement_running.store(true, Ordering::Release);
        }

        // Step 2: Get disk for resume functionality
        debug!(
            target: "rustfs::heal::task",
            event = EVENT_HEAL_ERASURE_SET_STAGE,
            component = LOG_COMPONENT_HEAL,
            subsystem = LOG_SUBSYSTEM_TASK,
            task_id = %self.id,
            set_disk_id,
            stage = "resolve_resume_disk",
            "Heal erasure set stage entered"
        );
        let replacement_target_identities = replacement_resume.as_ref().map(|(_, _, identities)| identities.clone());
        let disk = match replacement_resume.as_ref() {
            Some((disk, _, _)) => disk.clone(),
            None => match admin_resume_disk {
                Some(disk) => disk,
                None => {
                    self.await_with_control(self.storage.get_disk_for_resume(&set_disk_id))
                        .await?
                }
            },
        };

        {
            let mut progress = self.progress.write().await;
            progress.update_stage(2, 4);
        }

        // Step 3: Heal bucket structure
        // Non-replacement AutoHeal runs (crash recovery and directory-backed fallback)
        // operate on a bucket-name snapshot taken earlier. Fence each bucket's repair
        // by its live incarnation so a concurrently deleted bucket is never recreated.
        let auto_bucket_fence = self.source == HealRequestSource::AutoHeal && replacement_resume.is_none();
        let bucket_heal_opts = HealOpts {
            recursive: false,
            dry_run: self.options.dry_run,
            remove: false,
            recreate: self.options.recreate_missing && !auto_bucket_fence,
            scan_mode: self.options.scan_mode,
            update_parity: self.options.update_parity,
            no_lock: self.options.no_lock,
            read_repair: false,
            pool: self.options.pool_index,
            set: self.options.set_index,
        };

        let mut unresolved_delete_recovery = false;
        for bucket in buckets.iter().filter(|_| self.source != HealRequestSource::Admin) {
            // Check control flags before starting each bucket heal
            self.check_control_flags().await?;
            if let Some(expected_identities) = replacement_target_identities.as_ref() {
                self.verify_replacement_identity_fence(expected_identities, &set_disk_id, "bucket prepass")
                    .await?;
            }
            let expected = if let Some((_, manager, _)) = replacement_resume.as_ref() {
                Some(manager.replacement_bucket_incarnation(bucket).await?)
            } else if auto_bucket_fence {
                let Some(incarnation) = self.await_with_control(self.storage.bucket_incarnation_id(bucket)).await? else {
                    continue;
                };
                Some(incarnation)
            } else {
                None
            };
            let heal_result = self
                .await_with_control(async {
                    match expected {
                        Some(id) => self.storage.heal_bucket_at_incarnation(bucket, id, &bucket_heal_opts).await,
                        None => self.storage.heal_bucket(bucket, &bucket_heal_opts).await,
                    }
                })
                .await;
            match heal_result {
                Ok(result) => {
                    self.record_result_item(result).await;
                }
                Err(Error::StaleBucketIncarnation { .. }) if auto_bucket_fence => continue,
                Err(err) => {
                    // Cancellation and timeout keep their classification; only
                    // a storage failure may be reclassified as a namespace change.
                    if let Some((_, manager, _)) = replacement_resume.as_ref()
                        && !matches!(err, Error::TaskCancelled | Error::TaskTimeout)
                    {
                        manager.verify_replacement_bucket_pass(self.storage.as_ref()).await?;
                    }
                    warn!(
                        target: "rustfs::heal::task",
                        event = EVENT_HEAL_ERASURE_SET_RESULT,
                        component = LOG_COMPONENT_HEAL,
                        subsystem = LOG_SUBSYSTEM_TASK,
                        task_id = %self.id,
                        set_disk_id,
                        bucket,
                        result = "bucket_failed",
                        error = %err,
                        "Heal erasure set bucket prepass failed"
                    );
                    return Err(err);
                }
            }
            // Adopt delete proofs only after their publication bucket exists.
            match self
                .await_with_control(
                    self.storage
                        .recover_delete_transactions(bucket, None, expected, &bucket_heal_opts),
                )
                .await
            {
                Ok(Some(result)) => {
                    unresolved_delete_recovery |= result.delete_recovery.is_some_and(|status| status.has_unresolved());
                    self.record_result_item(result).await;
                }
                Ok(None) => {}
                Err(Error::StaleBucketIncarnation { .. }) if auto_bucket_fence => continue,
                Err(err) => return Err(err),
            }
        }

        // Create erasure set healer with resume support
        debug!(
            target: "rustfs::heal::task",
            event = EVENT_HEAL_ERASURE_SET_STAGE,
            component = LOG_COMPONENT_HEAL,
            subsystem = LOG_SUBSYSTEM_TASK,
            task_id = %self.id,
            set_disk_id,
            stage = "build_resumable_healer",
            "Heal erasure set stage entered"
        );
        let erasure_healer = ErasureSetHealer::new(
            self.storage.clone(),
            self.progress.clone(),
            self.cancel_token.clone(),
            disk,
            heal_opts,
            self.source,
        )
        .with_unresolved_delete_recovery(unresolved_delete_recovery)
        .with_replacement_targets(replacement_targets, is_auto_replacement.then(|| self.id.clone()))
        .with_pool_metadata_targets(if self.options.recreate_missing && !self.options.dry_run {
            self.heal_endpoints.clone()
        } else {
            Vec::new()
        })
        .with_replacement_identity_fence(replacement_target_identities.clone())
        .with_replacement_execution(replacement_execution)
        .with_work_parent(parent.cloned())
        .with_mainline_pacer(self.mainline_pacer.clone())
        .with_runtime(self.runtime.clone())
        .with_admin_task((self.source == HealRequestSource::Admin).then(|| self.clone()));

        {
            let mut progress = self.progress.write().await;
            progress.update_stage(3, 4);
        }

        // Step 4: Execute erasure set heal with resume
        debug!(
            target: "rustfs::heal::task",
            event = EVENT_HEAL_ERASURE_SET_STAGE,
            component = LOG_COMPONENT_HEAL,
            subsystem = LOG_SUBSYSTEM_TASK,
            task_id = %self.id,
            set_disk_id,
            stage = "execute_resumable_heal",
            "Heal erasure set stage entered"
        );
        let result = self
            .await_with_control(erasure_healer.heal_erasure_set(&buckets, &set_disk_id))
            .await;

        let result = if result.is_ok() && self.source == HealRequestSource::Admin {
            let progress = self.get_progress().await;
            let failed = progress.objects_failed.saturating_add(progress.skipped_objects);
            if failed > 0 {
                let outcome = self.get_outcome().await;
                let first = outcome.objects.iter().find(|item| {
                    matches!(
                        item.disposition,
                        HealObjectDisposition::Failed(_) | HealObjectDisposition::Deferred { .. }
                    )
                });
                Err(self
                    .record_batch_failure(BatchHealFailure {
                        scope: set_disk_id.clone(),
                        failed,
                        retryable: 0,
                        permanent: failed,
                        first_object: first
                            .map(|item| format!("{}/{}", item.identity.bucket, item.identity.object))
                            .unwrap_or_else(|| "outside retained outcome window".to_string()),
                        first_error: first
                            .and_then(|item| item.detail.clone())
                            .unwrap_or_else(|| "Object repair attempts were exhausted".to_string()),
                    })
                    .await)
            } else {
                result
            }
        } else {
            result
        };

        // Keep the markers on failure: the resume state also persists, and the
        // next run of this set heal re-marks and eventually clears them.
        let result = match result {
            Ok(()) => {
                if let Some(expected_identities) = replacement_target_identities.as_ref() {
                    self.verify_replacement_identity_fence(expected_identities, &set_disk_id, "marker completion")
                        .await?;
                }
                let verified_replacement_resume = if let Some((disk, _, _)) = replacement_resume.as_ref() {
                    Some((disk.clone(), load_verified_replacement_resume(disk, &self.id).await?))
                } else {
                    None
                };
                super::super::clear_healing_markers_after_verified(&self.heal_endpoints, &healing_marker).await?;
                if let Some((disk, resume_manager)) = verified_replacement_resume {
                    resume_manager.mark_replacement_cleanup_pending().await?;
                    if CheckpointManager::has_checkpoint(&disk, &self.id).await {
                        CheckpointManager::load_from_disk(disk, &self.id).await?.cleanup().await?;
                    }
                    resume_manager.cleanup().await?;
                }
                Ok(())
            }
            Err(err) => Err(err),
        };

        {
            self.progress.write().await.update_stage(4, 4);
        }

        match result {
            Ok(_) => {
                debug!(
                    target: "rustfs::heal::task",
                    event = EVENT_HEAL_ERASURE_SET_RESULT,
                    component = LOG_COMPONENT_HEAL,
                    subsystem = LOG_SUBSYSTEM_TASK,
                    task_id = %self.id,
                    set_disk_id,
                    bucket_count = buckets.len(),
                    result = "ok",
                    "Heal erasure set repaired"
                );
                Ok(())
            }
            Err(Error::TaskCancelled) => Err(Error::TaskCancelled),
            Err(Error::TaskTimeout) => Err(Error::TaskTimeout),
            Err(error @ Error::StaleBucketIncarnation { .. }) => Err(error),
            Err(e) if e.is_recoverable_heal() => Err(e),
            Err(e) => {
                error!(
                    target: "rustfs::heal::task",
                    event = EVENT_HEAL_ERASURE_SET_RESULT,
                    component = LOG_COMPONENT_HEAL,
                    subsystem = LOG_SUBSYSTEM_TASK,
                    task_id = %self.id,
                    set_disk_id,
                    result = "failed",
                    error = %e,
                    "Heal erasure set failed"
                );
                Err(Error::TaskExecutionFailed {
                    message: format!("Failed to heal erasure set {set_disk_id}: {e}"),
                })
            }
        }
    }
}
