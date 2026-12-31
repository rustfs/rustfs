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
//! Metadata and erasure-decode repair for a single object version.

use super::*;

#[derive(Clone, Copy)]
pub(super) enum ObjectRepair<'a> {
    Metadata,
    EcDecode(Option<&'a str>),
}

impl HealTask {
    pub(super) async fn heal_single_version(&self, bucket: &str, object: &str, repair: ObjectRepair<'_>) -> Result<()> {
        let (name, stage_event, result_event) = match repair {
            ObjectRepair::Metadata => ("metadata", EVENT_HEAL_METADATA_STAGE, EVENT_HEAL_METADATA_RESULT),
            ObjectRepair::EcDecode(_) => ("EC decode", EVENT_HEAL_EC_DECODE_STAGE, EVENT_HEAL_EC_DECODE_RESULT),
        };
        let (progress_name, version_id) = match repair {
            ObjectRepair::Metadata => {
                debug!(
                    target: "rustfs::heal::task",
                    event = EVENT_HEAL_METADATA_STAGE,
                    component = LOG_COMPONENT_HEAL,
                    subsystem = LOG_SUBSYSTEM_TASK,
                    stage = "start",
                    task_id = %self.id,
                    bucket,
                    object,
                    "Heal metadata started"
                );
                ("metadata", None)
            }
            ObjectRepair::EcDecode(version_id) => {
                debug!(
                    target: "rustfs::heal::task",
                    event = EVENT_HEAL_EC_DECODE_STAGE,
                    component = LOG_COMPONENT_HEAL,
                    subsystem = LOG_SUBSYSTEM_TASK,
                    stage = "start",
                    task_id = %self.id,
                    bucket,
                    object,
                    version_id = ?version_id,
                    "Heal EC decode started"
                );
                ("ec_decode", version_id)
            }
        };
        {
            let mut progress = self.progress.write().await;
            progress.set_current_object(Some(format!("{progress_name}: {bucket}/{object}")));
            progress.update_stage(0, 3);
        }

        debug!(
            target: "rustfs::heal::task",
            event = stage_event,
            component = LOG_COMPONENT_HEAL,
            subsystem = LOG_SUBSYSTEM_TASK,
            stage = "check_existence",
            task_id = %self.id,
            bucket,
            object,
            "Heal {name} stage entered"
        );
        self.check_control_flags().await?;
        let object_exists = match self.await_with_control(self.storage.object_exists(bucket, object)).await {
            Ok(exists) => exists,
            Err(err @ Error::TransientSkip { .. }) => {
                return self.skip_due_to_transient_object_exists(bucket, object, &err).await;
            }
            Err(err) => return Err(err),
        };
        if !object_exists {
            warn!(
                target: "rustfs::heal::task",
                event = result_event,
                component = LOG_COMPONENT_HEAL,
                subsystem = LOG_SUBSYSTEM_TASK,
                result = "missing",
                task_id = %self.id,
                bucket,
                object,
                "Heal {name} failed because object is missing"
            );
            return Err(Error::TaskExecutionFailed {
                message: format!("Object not found: {bucket}/{object}"),
            });
        }

        self.progress.write().await.update_stage(1, 3);
        debug!(
            target: "rustfs::heal::task",
            event = stage_event,
            component = LOG_COMPONENT_HEAL,
            subsystem = LOG_SUBSYSTEM_TASK,
            stage = "heal_with_ecstore",
            task_id = %self.id,
            bucket,
            object,
            "Heal {name} stage entered"
        );

        // An unversioned EC decode still has to rebuild data and update parity.
        let decode = matches!(repair, ObjectRepair::EcDecode(_));
        let heal_opts = HealOpts {
            recursive: false,
            dry_run: self.options.dry_run,
            remove: false,
            recreate: decode,
            scan_mode: HealScanMode::Deep,
            update_parity: decode,
            no_lock: self.options.no_lock,
            read_repair: false,
            pool: self.options.pool_index,
            set: self.options.set_index,
        };
        let heal_result = self
            .await_with_control(self.storage.heal_object(bucket, object, version_id, &heal_opts))
            .await;
        let result = match heal_result {
            Ok((item, None)) => item,
            // Only outer control failures bypass the terminal progress update.
            Err(e @ (Error::TaskCancelled | Error::TaskTimeout)) => return Err(e),
            Ok((_, Some(e))) | Err(e) => {
                demote_to_debug_when!(!self.should_log_failure(&e), error, target: "rustfs::heal::task", {
                    event = result_event,
                    component = LOG_COMPONENT_HEAL,
                    subsystem = LOG_SUBSYSTEM_TASK,
                    result = "failed",
                    task_id = %self.id,
                    bucket,
                    object,
                    error = %e,
                    "Heal {name} failed"
                });
                self.progress.write().await.update_stage(3, 3);
                if matches!(&e, Error::Storage(crate::heal::StorageError::DeleteRecoveryLegacyAmbiguous)) {
                    return Err(e);
                }
                return Err(Error::TaskExecutionFailed {
                    message: format!("Failed to heal {name} {bucket}/{object}: {e}"),
                });
            }
        };

        match repair {
            ObjectRepair::Metadata => {
                debug!(
                    target: "rustfs::heal::task",
                    event = EVENT_HEAL_METADATA_RESULT,
                    component = LOG_COMPONENT_HEAL,
                    subsystem = LOG_SUBSYSTEM_TASK,
                    result = "ok",
                    task_id = %self.id,
                    bucket,
                    object,
                    drives_healed = result.drives_healed(),
                    drives_total = result.drives_reported(),
                    "Heal metadata repaired"
                );
                self.progress.write().await.update_stage(3, 3);
            }
            ObjectRepair::EcDecode(_) => {
                let object_size = result.object_size as u64;
                debug!(
                    target: "rustfs::heal::task",
                    event = EVENT_HEAL_EC_DECODE_RESULT,
                    component = LOG_COMPONENT_HEAL,
                    subsystem = LOG_SUBSYSTEM_TASK,
                    result = "ok",
                    task_id = %self.id,
                    bucket,
                    object,
                    object_size,
                    drives_healed = result.drives_healed(),
                    drives_total = result.drives_reported(),
                    "Heal EC decode repaired"
                );
                self.progress.write().await.update_object_progress(1, 1, 0, 0, object_size);
            }
        }
        self.record_result_item(result).await;
        Ok(())
    }
}
