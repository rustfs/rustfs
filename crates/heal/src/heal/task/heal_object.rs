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
/// object-level heal: metadata dir canonicalization and the storage-decided absent verdict
use super::*;

impl HealTask {
    pub(super) async fn heal_delete_marker_purge(
        &self,
        bucket: &str,
        object: &str,
        version_id: &str,
        purge: &rustfs_common::mrf_channel::MrfDeleteMarkerPurge,
    ) -> Result<()> {
        self.check_control_flags().await?;
        let heal_opts = HealOpts {
            recursive: false,
            dry_run: self.options.dry_run,
            remove: true,
            recreate: false,
            scan_mode: HealScanMode::Deep,
            update_parity: false,
            no_lock: self.options.no_lock,
            read_repair: false,
            pool: self.options.pool_index,
            set: self.options.set_index,
        };
        let mut expected =
            self.outcome_identity(bucket, object, Some(version_id), self.options.pool_index, self.options.set_index);
        expected.bucket_incarnation_id = Some(purge.bucket_incarnation_id);
        let storage_result = self
            .await_with_control(
                self.storage
                    .purge_delete_marker(bucket, object, version_id, purge, &heal_opts),
            )
            .await?;
        if let Some(error) = storage_result.error {
            return Err(error);
        }
        if !self.record_verified_storage_receipt(&expected, storage_result.receipt).await {
            return Err(Error::TaskExecutionFailed {
                message: format!("delete-marker purge returned no exact storage proof for {bucket}/{object}/{version_id}"),
            });
        }
        self.progress.write().await.update_object_progress(1, 1, 0, 0, 0);
        Ok(())
    }

    // specific heal implementation method
    #[tracing::instrument(level = "trace", skip(self), fields(bucket = %bucket, object = %object, version_id = ?version_id))]
    #[hotpath::measure]
    pub(super) async fn heal_object(&self, bucket: &str, object: &str, version_id: Option<&str>) -> Result<()> {
        debug!(
            target: "rustfs::heal::task",
            event = EVENT_HEAL_OBJECT_STAGE,
            component = LOG_COMPONENT_HEAL,
            subsystem = LOG_SUBSYSTEM_OBJECT,
            task_id = %self.id,
            bucket,
            object,
            version_id = ?version_id,
            stage = "start",
            "Heal object started"
        );

        // update progress
        {
            let mut progress = self.progress.write().await;
            progress.set_current_object(Some(format!("{bucket}/{object}")));
            progress.update_stage(0, 4);
        }

        // Step 1: Check if object exists and get metadata
        debug!(
            target: "rustfs::heal::task",
            event = EVENT_HEAL_OBJECT_STAGE,
            component = LOG_COMPONENT_HEAL,
            subsystem = LOG_SUBSYSTEM_OBJECT,
            task_id = %self.id,
            bucket,
            object,
            stage = "check_existence",
            "Heal object stage entered"
        );
        self.check_control_flags().await?;
        if self.source == HealRequestSource::Mrf {
            // Durable partial writes always use the incarnation-fenced storage
            // path, including for present objects. A normal heal can inspect a
            // recreated bucket after the replay anchor was captured.
            return self.heal_mrf_partial_write_object(bucket, object, version_id).await;
        }
        let heal_opts = HealOpts {
            recursive: self.options.recursive,
            dry_run: self.options.dry_run,
            remove: self.options.remove_corrupted,
            recreate: self.options.recreate_missing,
            scan_mode: self.options.scan_mode,
            update_parity: self.options.update_parity,
            no_lock: self.options.no_lock,
            read_repair: self.source == HealRequestSource::ReadRepair,
            pool: self.options.pool_index,
            set: self.options.set_index,
        };
        let repair_incarnation = if self.source == HealRequestSource::Admin && !heal_opts.dry_run {
            if let Some(incarnation) = self.single_object_incarnation.get() {
                *incarnation
            } else {
                let incarnation = self.bucket_incarnation_for_repair(bucket).await?;
                *self.single_object_incarnation.get_or_init(|| incarnation)
            }
        } else {
            self.bucket_incarnation_id
        };
        let mut recovery_handled = false;
        if matches!(self.source, HealRequestSource::Admin | HealRequestSource::Internal) {
            let recovery_opts = HealOpts {
                remove: heal_opts.remove && version_id.is_none_or(str::is_empty),
                ..heal_opts
            };
            if let Some(result) = self
                .await_with_control(self.storage.recover_delete_transactions(
                    bucket,
                    Some(object),
                    repair_incarnation,
                    &recovery_opts,
                ))
                .await?
            {
                recovery_handled = true;
                self.record_result_item(result).await;
                if self.options.dry_run {
                    return Ok(());
                }
            }
        }
        let mut object_exists = match self.await_with_control(self.storage.object_exists(bucket, object)).await {
            Ok(exists) => exists,
            Err(err @ Error::TransientSkip { .. }) => {
                return self.skip_due_to_transient_object_exists(bucket, object, &err).await;
            }
            Err(Error::Storage(StorageError::FileCorrupt))
                if heal_opts.remove
                    && !heal_opts.dry_run
                    && matches!(self.source, HealRequestSource::Admin | HealRequestSource::Internal) =>
            {
                debug!(
                    target: "rustfs::heal::task",
                    event = EVENT_HEAL_OBJECT_STAGE,
                    component = LOG_COMPONENT_HEAL,
                    subsystem = LOG_SUBSYSTEM_OBJECT,
                    task_id = %self.id,
                    bucket,
                    object,
                    stage = "corrupt_existence_deferred",
                    "Heal object existence check hit corrupt metadata; deferring to storage heal"
                );
                true
            }
            Err(err) => return Err(err),
        };

        let canonicalized_object = if !object_exists {
            match self.canonicalize_scanner_missing_object_dir(bucket, object).await {
                Ok(canonicalized_object) => canonicalized_object,
                Err(err @ Error::TransientSkip { .. }) => {
                    return self.skip_due_to_transient_object_exists(bucket, object, &err).await;
                }
                Err(err) => return Err(err),
            }
        } else {
            None
        };
        let object = if let Some(canonicalized_object) = canonicalized_object.as_deref() {
            object_exists = true;
            {
                let mut progress = self.progress.write().await;
                progress.set_current_object(Some(format!("{bucket}/{canonicalized_object}")));
            }
            canonicalized_object
        } else {
            object
        };

        if !object_exists && !recovery_handled {
            // Background loops (scanner/MRF/autoheal/read-repair) routinely
            // race object deletion, so a missing target is per-object noise
            // for them; only foreground admin/internal requests keep the warn.
            let background_source = !matches!(self.source, HealRequestSource::Admin | HealRequestSource::Internal);
            demote_to_debug_when!(background_source, warn, target: "rustfs::heal::task", {
                event = EVENT_HEAL_OBJECT_MISSING,
                component = LOG_COMPONENT_HEAL,
                subsystem = LOG_SUBSYSTEM_OBJECT,
                task_id = %self.id,
                bucket,
                object,
                source = self.source.as_str(),
                recreate_missing = self.options.recreate_missing,
                "Heal target object is missing"
            });
            // The unlocked existence check is only a hint. The locked storage
            // heal below reads every disk; its object-level not-found is the
            // absence verdict for every source and every `recreate_missing`
            // value. A recreate from parity happens only on the durable MRF
            // path above, which carries the write anchor.
            debug!(
                target: "rustfs::heal::task",
                event = EVENT_HEAL_OBJECT_STAGE,
                component = LOG_COMPONENT_HEAL,
                subsystem = LOG_SUBSYSTEM_OBJECT,
                task_id = %self.id,
                bucket,
                object,
                stage = "missing_probe",
                "Heal missing object will be checked by storage layer"
            );
        }

        {
            let mut progress = self.progress.write().await;
            progress.update_stage(1, 3);
        }

        // Step 2: directly call ecstore to perform heal
        debug!(
            target: "rustfs::heal::task",
            event = EVENT_HEAL_OBJECT_STAGE,
            component = LOG_COMPONENT_HEAL,
            subsystem = LOG_SUBSYSTEM_OBJECT,
            task_id = %self.id,
            bucket,
            object,
            stage = "heal_with_ecstore",
            dry_run = self.options.dry_run,
            remove_corrupted = self.options.remove_corrupted,
            update_parity = self.options.update_parity,
            "Heal object stage entered"
        );
        let mut expected_identity =
            self.outcome_identity(bucket, object, version_id, self.options.pool_index, self.options.set_index);
        expected_identity.bucket_incarnation_id = if self.options.dry_run {
            None
        } else if let Some(expected) = repair_incarnation {
            Some(expected)
        } else {
            self.outcome_bucket_incarnation_id(bucket, false).await?
        };
        if matches!(self.heal_type, HealType::Object { .. }) {
            expected_identity.bucket_incarnation_id = *self
                .single_object_incarnation
                .get_or_init(|| expected_identity.bucket_incarnation_id);
        }

        let heal_fut = async {
            if !self.options.dry_run
                && !self.options.no_lock
                && let Some(expected) = expected_identity.bucket_incarnation_id.filter(|id| !id.is_nil())
            {
                self.storage
                    .heal_object_at_incarnation(bucket, object, version_id, expected, &heal_opts)
                    .await
            } else {
                self.storage
                    .heal_object_with_receipt(bucket, object, version_id, &heal_opts)
                    .await
            }
        };
        let heal_result = if self.source == HealRequestSource::ReadRepair {
            let result = heal_fut.await;
            if self.cancel_token.is_cancelled() {
                Err(Error::TaskCancelled)
            } else {
                result
            }
        } else {
            self.await_with_control(heal_fut).await
        };

        match heal_result {
            Ok(storage_result) => {
                if let Some(resolved_version_id) = storage_result.item.resolved_version_id {
                    let resolved_version = Uuid::from_bytes(resolved_version_id);
                    if !resolved_version.is_nil() {
                        expected_identity.version_id = Some(resolved_version.to_string());
                    }
                }
                let result = storage_result.item;
                let error = storage_result.error;
                if let Some(e) = error {
                    self.outcome.write().await.read_quorum_failure_scope = result.read_quorum_failure_scope;
                    if self.skip_retired_marker_error(&e).await || self.skip_dangling_delete_grace_error(bucket, object, &e).await
                    {
                        return Ok(());
                    }

                    if self.skip_data_usage_cache_heal_error(bucket, object, &e).await {
                        return Ok(());
                    }

                    if e.is_object_absent() {
                        return self.complete_absent_object(bucket, object, &e).await;
                    }

                    demote_to_debug_when!(
                        !self.should_log_failure(&e),
                        error, target: "rustfs::heal::task", {
                        event = EVENT_HEAL_OBJECT_RESULT,
                        component = LOG_COMPONENT_HEAL,
                        subsystem = LOG_SUBSYSTEM_OBJECT,
                        result = "failed",
                        task_id = %self.id,
                        bucket,
                        object,
                        error = %e,
                        "Heal object operation failed"
                    });

                    {
                        let mut progress = self.progress.write().await;
                        progress.update_stage(3, 3);
                    }

                    if Self::should_return_typed_heal_error(&e) {
                        return Err(e);
                    }

                    return Err(Error::TaskExecutionFailed {
                        message: format!("Failed to heal object {bucket}/{object}: {e}"),
                    });
                }

                // Step 3: Verify heal result
                debug!(
                    target: "rustfs::heal::task",
                    event = EVENT_HEAL_OBJECT_STAGE,
                    component = LOG_COMPONENT_HEAL,
                    subsystem = LOG_SUBSYSTEM_OBJECT,
                    task_id = %self.id,
                    bucket,
                    object,
                    stage = "verify_result",
                    "Heal object stage entered"
                );
                let object_size = result.object_size as u64;
                let ok_drive_state = DriveState::Ok.to_string();
                if self.source == HealRequestSource::Admin
                    && !self.options.dry_run
                    && !result.after.drives.is_empty()
                    && result.after.drives.iter().any(|drive| drive.state != ok_drive_state)
                {
                    return Err(Error::TaskExecutionFailed {
                        message: format!(
                            "Heal left one or more drives unhealthy for {bucket}/{object}; retry after the missing drives are restored"
                        ),
                    });
                }
                debug!(
                    target: "rustfs::heal::task",
                    event = EVENT_HEAL_OBJECT_RESULT,
                    component = LOG_COMPONENT_HEAL,
                    subsystem = LOG_SUBSYSTEM_OBJECT,
                    task_id = %self.id,
                    bucket,
                    object,
                    object_size = object_size,
                    drives_healed = result.drives_healed(),
                    drives_total = result.drives_reported(),
                    result = "ok",
                    "Heal object repaired"
                );

                {
                    let mut progress = self.progress.write().await;
                    progress.update_object_progress(1, 1, 0, 0, object_size);
                }
                if storage_result.corrupt_index_discarded {
                    expected_identity.version_id = None;
                }
                if !self
                    .record_verified_storage_receipt(&expected_identity, storage_result.receipt)
                    .await
                    && !self.options.dry_run
                {
                    self.outcome.write().await.record(HealObjectOutcome {
                        deep_check_observed: false,
                        quorum_selected_data_dir: None,
                        identity: expected_identity,
                        disposition: HealObjectDisposition::Unknown,
                        detail: (!result.detail.is_empty()).then(|| result.detail.clone()),
                    });
                }
                self.record_result_item(result).await;
                Ok(())
            }
            Err(Error::TaskCancelled) => Err(Error::TaskCancelled),
            Err(Error::TaskTimeout) => Err(Error::TaskTimeout),
            Err(e) => {
                if self.skip_retired_marker_error(&e).await || self.skip_dangling_delete_grace_error(bucket, object, &e).await {
                    return Ok(());
                }

                if self.skip_data_usage_cache_heal_error(bucket, object, &e).await {
                    return Ok(());
                }

                if e.is_object_absent() {
                    return self.complete_absent_object(bucket, object, &e).await;
                }

                demote_to_debug_when!(
                    !self.should_log_failure(&e),
                    error, target: "rustfs::heal::task", {
                    event = EVENT_HEAL_OBJECT_RESULT,
                    component = LOG_COMPONENT_HEAL,
                    subsystem = LOG_SUBSYSTEM_OBJECT,
                    result = "failed",
                    task_id = %self.id,
                    bucket,
                    object,
                    error = %e,
                    "Heal object operation failed"
                });

                {
                    let mut progress = self.progress.write().await;
                    progress.update_stage(3, 3);
                }

                if Self::should_return_typed_heal_error(&e) {
                    Err(e)
                } else {
                    Err(Error::TaskExecutionFailed {
                        message: format!("Failed to heal object {bucket}/{object}: {e}"),
                    })
                }
            }
        }
    }

    async fn canonicalize_scanner_missing_object_dir(&self, bucket: &str, object: &str) -> Result<Option<String>> {
        if self.source != HealRequestSource::Scanner {
            return Ok(None);
        }

        let Some(candidate) = object.strip_suffix(SLASH_SEPARATOR) else {
            return Ok(None);
        };
        if candidate.is_empty() {
            return Ok(None);
        }

        match self.await_with_control(self.storage.object_exists(bucket, candidate)).await {
            Ok(true) => {
                debug!(
                    target: "rustfs::heal::task",
                    event = EVENT_HEAL_OBJECT_STAGE,
                    component = LOG_COMPONENT_HEAL,
                    subsystem = LOG_SUBSYSTEM_OBJECT,
                    task_id = %self.id,
                    bucket,
                    object = %candidate,
                    canonicalized_from = %object,
                    stage = "canonicalize_scanner_object_dir",
                    result = "canonicalized",
                    "Heal scanner object-dir candidate canonicalized"
                );
                Ok(Some(candidate.to_string()))
            }
            Ok(false) => Ok(None),
            Err(err) => Err(err),
        }
    }

    /// The locked storage read found no replica: there is nothing to repair
    /// and the heal completes for every source. No absence proof is recorded;
    /// only storage's incarnation-fenced receipt can carry one.
    async fn complete_absent_object(&self, bucket: &str, object: &str, err: &Error) -> Result<()> {
        self.mark_object_absent();
        debug!(
            target: "rustfs::heal::task",
            event = EVENT_HEAL_OBJECT_RESULT,
            component = LOG_COMPONENT_HEAL,
            subsystem = LOG_SUBSYSTEM_OBJECT,
            task_id = %self.id,
            bucket,
            object,
            source = self.source.as_str(),
            result = "treated_as_deleted",
            error = %err,
            "Heal missing object treated as deleted"
        );
        let mut progress = self.progress.write().await;
        progress.update_object_progress(1, 0, 0, 1, 0);
        progress.update_stage(3, 3);
        Ok(())
    }

    /// Durable MRF partial writes may complete only with an incarnation-fenced storage proof.
    async fn heal_mrf_partial_write_object(&self, bucket: &str, object: &str, version_id: Option<&str>) -> Result<()> {
        let heal_opts = HealOpts {
            recursive: false,
            dry_run: self.options.dry_run,
            remove: false,
            recreate: true,
            scan_mode: HealScanMode::Deep,
            update_parity: true,
            no_lock: self.options.no_lock,
            read_repair: false,
            pool: self.options.pool_index,
            set: self.options.set_index,
        };
        let mut expected = self.outcome_identity(bucket, object, version_id, self.options.pool_index, self.options.set_index);
        let current_bucket_incarnation_id = self
            .outcome_bucket_incarnation_id(bucket, self.options.dry_run)
            .await?
            .ok_or_else(|| Error::TaskExecutionFailed {
                message: format!("Missing bucket incarnation for durable MRF repair {bucket}/{object}"),
            })?;
        let bucket_incarnation_id = self
            .expected_mrf_bucket_incarnation_id
            .ok_or_else(|| Error::TaskExecutionFailed {
                message: format!("Missing source bucket incarnation for durable MRF repair {bucket}/{object}"),
            })?;
        if current_bucket_incarnation_id != bucket_incarnation_id {
            return Err(Error::StaleBucketIncarnation {
                bucket: bucket.to_owned(),
                expected: Some(bucket_incarnation_id),
            });
        }
        expected.bucket_incarnation_id = Some(bucket_incarnation_id);

        let storage_result = self
            .await_with_control(self.storage.heal_mrf_object_at_incarnation(
                bucket,
                object,
                version_id,
                bucket_incarnation_id,
                &heal_opts,
            ))
            .await?;
        if let Some(error) = storage_result.error {
            if error.is_dangling_delete_grace() {
                // Preserve the existing MRF grace retry ownership.
                return Err(Error::TaskExecutionFailed {
                    message: format!("Failed to recreate missing object {bucket}/{object}: {error}"),
                });
            }
            self.outcome.write().await.read_quorum_failure_scope = storage_result.item.read_quorum_failure_scope;
            return Err(error);
        }

        let object_size = storage_result.item.object_size as u64;
        let authoritatively_absent = matches!(
            storage_result.receipt.as_ref().map(|receipt| &receipt.disposition),
            Some(HealObjectDisposition::AuthoritativelyAbsent)
        );
        let receipt_missing = storage_result.receipt.is_none();
        if !self.record_verified_storage_receipt(&expected, storage_result.receipt).await {
            let item = &storage_result.item;
            // A legacy heal can restore redundancy without verifying the original
            // content. Only the complete report for the selected version can park it.
            let proof_rejection = if !receipt_missing {
                Some("storage receipt did not verify the requested identity and disposition")
            } else if !item.legacy_identity_unverified {
                Some("storage returned no verified receipt or legacy identity observation")
            } else if !item
                .resolved_version_id
                .is_some_and(|resolved| match version_id.filter(|version| !version.is_empty()) {
                    Some(requested) => Uuid::parse_str(requested).is_ok_and(|version| version.as_bytes() == &resolved),
                    None => resolved == [0; 16],
                })
            {
                Some("selected version does not match")
            } else if item.drives_reported() != Some(item.disk_count) || item.before.drives.len() != item.disk_count {
                Some("drive report is incomplete")
            } else {
                item.before.drives.iter().zip(&item.after.drives).find_map(|(before, after)| {
                    if before.endpoint != after.endpoint {
                        Some("drive report endpoints changed")
                    } else if after.state != DriveState::Ok.to_str() {
                        Some("a reported drive is not healthy")
                    } else {
                        None
                    }
                })
            };
            if proof_rejection.is_none() {
                self.outcome.write().await.record(HealObjectOutcome {
                    deep_check_observed: false,
                    quorum_selected_data_dir: None,
                    identity: expected,
                    disposition: HealObjectDisposition::Unknown,
                    detail: Some(storage_result.item.detail.clone()),
                });
            }
            self.record_result_item(storage_result.item).await;
            let target = format!("{bucket}/{object}");
            return Err(match proof_rejection {
                Some(reason) => Error::MrfStorageProofUnavailable { target, reason },
                None => Error::LegacyMrfUnverified { target },
            });
        }

        {
            let mut progress = self.progress.write().await;
            if authoritatively_absent {
                progress.update_object_progress(1, 0, 0, 1, 0);
            } else {
                progress.update_object_progress(1, 1, 0, 0, object_size);
            }
        }
        self.record_result_item(storage_result.item).await;
        Ok(())
    }
}
