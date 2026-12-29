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
/// bucket/cluster/prefix heal: the recursive bucket-objects sweep and the erasure-set usage baseline
use super::*;
use crate::heal::progress::{add_bytes, increment_counter, stable_generation};
use crate::heal::storage::HealListItem;
use crate::heal::utils::format_set_disk_id;

const MAX_DEFERRED_OBJECTS: usize = 256;
const MAX_DEFERRED_BYTES: usize = 256 * 1024;
const MAX_DEFERRED_FORWARD_PAGES: u64 = 2;
const MAX_DEFERRED_AGE: Duration = Duration::from_secs(30);
const MAX_RATE_LIMITED_OBJECTS: usize = 3;

struct DeferredObject {
    name: String,
    version_id: Option<String>,
    attempt: u32,
    page: u64,
    first_failure: Option<HealInstant>,
    due: HealInstant,
    rate_limited: bool,
}

impl DeferredObject {
    #[cfg(test)]
    fn new(item: HealListItem, page: u64) -> Self {
        Self::new_at(item, page, HealRuntime::default().now_instant())
    }

    fn new_at(item: HealListItem, page: u64, now: HealInstant) -> Self {
        Self {
            name: item.name,
            version_id: item.version_id,
            attempt: 0,
            page,
            first_failure: None,
            due: now,
            rate_limited: false,
        }
    }

    fn payload_bytes(&self) -> usize {
        self.name
            .capacity()
            .saturating_add(self.version_id.as_ref().map_or(0, String::capacity))
    }

    #[cfg(test)]
    fn expired(&self) -> bool {
        self.expired_at(HealRuntime::default().now_instant())
    }

    fn expired_at(&self, now: HealInstant) -> bool {
        self.first_failure
            .is_some_and(|first| now.saturating_duration_since(first) >= MAX_DEFERRED_AGE)
    }

    #[cfg(test)]
    fn defer(&mut self, delay: Duration) {
        self.defer_at(delay, HealRuntime::default().now_instant());
    }

    fn defer_at(&mut self, delay: Duration, now: HealInstant) {
        let first = *self.first_failure.get_or_insert(now);
        self.attempt += 1;
        self.due = (now + delay).min(first + MAX_DEFERRED_AGE);
    }
}

// Only failed identities are retained. The current listing page remains owned
// by the caller; capacity pressure stops fetching, never discards that page.
struct DeferredWindow {
    objects: VecDeque<DeferredObject>,
    bytes: usize,
}

impl Default for DeferredWindow {
    fn default() -> Self {
        Self {
            objects: VecDeque::new(),
            // Charge every possible slot up front, including spare capacity.
            bytes: MAX_DEFERRED_OBJECTS * size_of::<DeferredObject>(),
        }
    }
}

impl DeferredWindow {
    fn push(&mut self, item: DeferredObject) -> std::result::Result<(), DeferredObject> {
        let bytes = item.payload_bytes();
        if self.objects.len() >= MAX_DEFERRED_OBJECTS || bytes > MAX_DEFERRED_BYTES.saturating_sub(self.bytes) {
            return Err(item);
        }
        self.bytes += bytes;
        self.objects.push_back(item);
        Ok(())
    }

    #[cfg(test)]
    fn pop_due(&mut self) -> Option<DeferredObject> {
        self.pop_due_at(HealRuntime::default().now_instant())
    }

    fn pop_due_at(&mut self, now: HealInstant) -> Option<DeferredObject> {
        let index = self.objects.iter().position(|item| item.due <= now)?;
        let item = self.objects.remove(index)?;
        self.bytes -= item.payload_bytes();
        Some(item)
    }

    fn next_due(&self) -> Option<HealInstant> {
        self.objects.iter().map(|item| item.due).min()
    }

    fn can_admit_object(&self) -> bool {
        // Probe past an isolated SlowDown, but do not start an entire page's
        // retry age while several objects already report rate pressure.
        self.objects.iter().filter(|item| item.rate_limited).count() < MAX_RATE_LIMITED_OBJECTS
    }

    fn can_advance(&self, page: u64) -> bool {
        self.can_admit_object()
            && self.objects.len() < MAX_DEFERRED_OBJECTS
            && self.bytes < MAX_DEFERRED_BYTES
            && self
                .objects
                .iter()
                .all(|item| page.saturating_sub(item.page) < MAX_DEFERRED_FORWARD_PAGES)
    }
}

#[cfg(test)]
#[path = "tests/deferred_retry_window.rs"]
mod deferred_retry_window;

fn unavailable_recreate_error(result: &HealResultItem, opts: &HealOpts) -> Option<Error> {
    if opts.dry_run || !opts.recreate {
        return None;
    }

    let mut offline = false;
    for drive in &result.after.drives {
        if drive.state == DriveState::Faulty.to_str() {
            return Some(Error::Disk(DiskError::FaultyDisk));
        }
        offline |= drive.state == DriveState::Offline.to_str();
    }

    offline.then_some(Error::Disk(DiskError::DiskNotFound))
}

impl HealTask {
    async fn recover_bucket_delete_transactions(&self, bucket: &str, opts: &HealOpts) -> Result<bool> {
        if let Some(result) = self
            .await_with_control(
                self.storage
                    .recover_delete_transactions(bucket, None, self.bucket_incarnation_id, opts),
            )
            .await?
        {
            let unresolved = result.delete_recovery.is_some_and(|status| status.has_unresolved());
            self.record_result_item(result).await;
            return Ok(unresolved);
        }
        Ok(false)
    }

    pub(super) async fn heal_bucket(&self, bucket: &str) -> Result<()> {
        self.pace_mainline().await?;
        if self.source == HealRequestSource::Admin && matches!(self.heal_type, HealType::Bucket { .. }) {
            self.await_with_control(self.storage.validate_bucket_incarnation(bucket, self.bucket_incarnation_id))
                .await?;
        }
        debug!(
            target: "rustfs::heal::task",
            event = EVENT_HEAL_BUCKET_STAGE,
            component = LOG_COMPONENT_HEAL,
            subsystem = LOG_SUBSYSTEM_TASK,
            task_id = %self.id,
            bucket,
            stage = "start",
            recursive = self.options.recursive,
            "Heal bucket started"
        );

        // update progress
        {
            let mut progress = self.progress.write().await;
            progress.set_current_object(Some(format!("bucket: {bucket}")));
            progress.update_stage(0, 3);
        }

        // Step 1: Check if bucket exists
        debug!(
            target: "rustfs::heal::task",
            event = EVENT_HEAL_BUCKET_STAGE,
            component = LOG_COMPONENT_HEAL,
            subsystem = LOG_SUBSYSTEM_TASK,
            task_id = %self.id,
            bucket,
            stage = "check_existence",
            "Heal bucket stage entered"
        );
        self.check_control_flags().await?;
        // Bound administrator repair validates existence and generation under the
        // lifecycle fence. Ordinary read quorum can reject recoverable directory loss.
        let bound_admin_repair = self.source == HealRequestSource::Admin && self.bucket_incarnation_id.is_some();
        if !bound_admin_repair && self.await_with_control(self.storage.get_bucket_info(bucket)).await?.is_none() {
            warn!(
                target: "rustfs::heal::task",
                event = EVENT_HEAL_BUCKET_RESULT,
                component = LOG_COMPONENT_HEAL,
                subsystem = LOG_SUBSYSTEM_TASK,
                task_id = %self.id,
                bucket,
                result = "missing",
                "Heal bucket failed because the bucket does not exist"
            );
            return Err(Error::TaskExecutionFailed {
                message: format!("Bucket not found: {bucket}"),
            });
        }

        {
            let mut progress = self.progress.write().await;
            progress.update_stage(1, 3);
        }

        // Step 2: Perform bucket heal using ecstore
        debug!(
            target: "rustfs::heal::task",
            event = EVENT_HEAL_BUCKET_STAGE,
            component = LOG_COMPONENT_HEAL,
            subsystem = LOG_SUBSYSTEM_TASK,
            task_id = %self.id,
            bucket,
            stage = "heal_with_ecstore",
            dry_run = self.options.dry_run,
            "Heal bucket stage entered"
        );
        let heal_opts = HealOpts {
            recursive: self.options.recursive,
            dry_run: self.options.dry_run,
            remove: if self.options.recursive {
                false
            } else {
                self.options.remove_corrupted
            },
            recreate: self.options.recreate_missing,
            scan_mode: self.options.scan_mode,
            update_parity: self.options.update_parity,
            no_lock: self.options.no_lock,
            read_repair: false,
            pool: self.options.pool_index,
            set: self.options.set_index,
        };

        let recovery_opts = HealOpts {
            remove: self.source == HealRequestSource::Admin && self.options.remove_corrupted,
            ..heal_opts
        };
        // Removal must settle survivor journals before deleting an empty
        // replica's publication directory; repair must establish it first.
        if heal_opts.remove && self.recover_bucket_delete_transactions(bucket, &recovery_opts).await? {
            return Err(Error::transient_skip("Delete recovery must resolve before bucket removal"));
        }
        let heal_result = match self.bucket_incarnation_id {
            Some(expected) => {
                self.await_with_control(self.storage.heal_bucket_at_incarnation(bucket, expected, &heal_opts))
                    .await
            }
            None => self.await_with_control(self.storage.heal_bucket(bucket, &heal_opts)).await,
        };

        match heal_result {
            Ok(result) => {
                debug!(
                    target: "rustfs::heal::task",
                    event = EVENT_HEAL_BUCKET_RESULT,
                    component = LOG_COMPONENT_HEAL,
                    subsystem = LOG_SUBSYSTEM_TASK,
                    task_id = %self.id,
                    bucket,
                    drives_healed = result.drives_healed(),
                    drives_total = result.drives_reported(),
                    recursive = self.options.recursive,
                    result = "ok",
                    "Heal bucket completed"
                );
                self.record_result_item(result).await;

                let unresolved_delete_recovery =
                    !heal_opts.remove && self.recover_bucket_delete_transactions(bucket, &recovery_opts).await?;

                if self.options.recursive {
                    self.heal_bucket_objects(bucket, "", self.bucket_incarnation_id).await?;
                }
                if unresolved_delete_recovery {
                    return Err(Error::transient_skip("Delete recovery remains unresolved after ordinary bucket heal"));
                }

                if !self.options.recursive {
                    let mut progress = self.progress.write().await;
                    progress.update_stage(3, 3);
                }
                Ok(())
            }
            Err(Error::TaskCancelled) => Err(Error::TaskCancelled),
            Err(Error::TaskTimeout) => Err(Error::TaskTimeout),
            Err(error @ Error::StaleBucketIncarnation { .. }) => Err(error),
            Err(e) => {
                error!(
                    target: "rustfs::heal::task",
                    event = EVENT_HEAL_BUCKET_RESULT,
                    component = LOG_COMPONENT_HEAL,
                    subsystem = LOG_SUBSYSTEM_TASK,
                    task_id = %self.id,
                    bucket,
                    result = "failed",
                    error = %e,
                    "Heal bucket failed"
                );
                {
                    let mut progress = self.progress.write().await;
                    progress.update_stage(3, 3);
                }
                // Keep storage/quorum identity for the cluster retry classifier.
                // The structured log above already carries the bucket context.
                Err(e)
            }
        }
    }

    pub(super) async fn heal_cluster(&self) -> Result<()> {
        debug!(
            target: "rustfs::heal::task",
            event = EVENT_HEAL_BUCKET_STAGE,
            component = LOG_COMPONENT_HEAL,
            subsystem = LOG_SUBSYSTEM_TASK,
            task_id = %self.id,
            stage = "cluster_recursive",
            "Heal cluster started"
        );

        let mut cluster_scope = if self.source == HealRequestSource::Admin && !self.options.dry_run {
            let saved = if let Some(recovery) = &self.admin_recovery {
                recovery.cluster_scope(self).await?
            } else {
                None
            };
            let scope = if let Some(scope) = saved {
                scope
            } else {
                let mut buckets = std::collections::BTreeMap::new();
                for bucket in self
                    .await_with_control(self.storage.list_buckets_for_admin_heal(None))
                    .await?
                {
                    let incarnation = self
                        .await_with_control(self.storage.admit_bucket_heal(&bucket.name, !self.options.no_lock))
                        .await?;
                    buckets.insert(bucket.name, incarnation);
                }
                let scope = super::super::manager::root_recovery::AdminClusterScope {
                    buckets,
                    next_bucket_index: 0,
                    outcome: self.get_outcome().await,
                    progress: self.progress.read().await.clone(),
                };
                if let Some(recovery) = &self.admin_recovery {
                    recovery.checkpoint_cluster_scope(self, &scope).await?;
                }
                scope
            };
            // Validate the frozen generations on every replay, including completed buckets.
            for (bucket, incarnation) in &scope.buckets {
                self.await_with_control(self.storage.validate_bucket_incarnation(bucket, Some(*incarnation)))
                    .await?;
            }
            self.restore_outcome(scope.outcome.clone()).await;
            *self.progress.write().await = scope.progress.clone();
            Some(scope)
        } else {
            None
        };
        let buckets = if let Some(scope) = &cluster_scope {
            scope
                .buckets
                .iter()
                .map(|(name, incarnation)| (name.clone(), Some(*incarnation)))
                .collect::<Vec<_>>()
        } else {
            let listed = if self.source == HealRequestSource::Admin {
                self.await_with_control(self.storage.list_buckets_for_admin_heal(None))
                    .await?
            } else {
                self.await_with_control(self.storage.list_buckets()).await?
            };
            listed.into_iter().map(|bucket| (bucket.name, None)).collect()
        };
        let mut failed = 0_u64;
        let mut retryable = 0_u64;
        let mut permanent = 0_u64;
        let mut first_object = None;
        let mut first_error = None;
        let start = cluster_scope.as_ref().map_or(0, |scope| scope.next_bucket_index);
        let mut checkpointed = start;
        for (index, (bucket, incarnation)) in buckets.into_iter().enumerate().skip(start) {
            self.check_control_flags().await?;
            let mut bucket_task = self.clone();
            bucket_task.bucket_incarnation_id = incarnation;
            let mut retry_attempt = 0_u32;
            loop {
                match bucket_task.heal_bucket(&bucket).await {
                    Ok(()) => break,
                    Err(Error::TaskCancelled) => return Err(Error::TaskCancelled),
                    Err(Error::TaskTimeout) => return Err(Error::TaskTimeout),
                    Err(err) => {
                        if let Some(failure) = self.take_batch_failure().await {
                            failed = failed.saturating_add(failure.failed);
                            retryable = retryable.saturating_add(failure.retryable);
                            permanent = permanent.saturating_add(failure.permanent);
                            first_object.get_or_insert(failure.first_object);
                            first_error.get_or_insert(failure.first_error);
                            break;
                        }
                        if err.is_recoverable_heal() && retry_attempt < MAX_BUCKET_OBJECT_HEAL_RETRIES {
                            retry_attempt = retry_attempt.saturating_add(1);
                            self.await_with_control(async {
                                self.runtime
                                    .sleep(Self::bucket_object_retry_delay(&self.id, retry_attempt))
                                    .await;
                                Ok(())
                            })
                            .await?;
                            continue;
                        }
                        failed = failed.saturating_add(1);
                        self.outcome.write().await.mark_untraversable();
                        if err.is_recoverable_heal() {
                            retryable = retryable.saturating_add(1);
                        } else {
                            permanent = permanent.saturating_add(1);
                        }
                        first_object.get_or_insert(bucket.clone());
                        first_error.get_or_insert_with(|| err.to_string());
                        break;
                    }
                }
            }
            // Retain only the successful contiguous prefix. A later retry replays
            // any work after a failure without inheriting its transient counters.
            if failed == 0
                && let Some(scope) = &mut cluster_scope
            {
                scope.next_bucket_index = index.saturating_add(1);
                scope.outcome = self.get_outcome().await;
                scope.progress = self.progress.read().await.clone();
                if (scope.next_bucket_index.saturating_sub(checkpointed) >= scope.checkpoint_interval()
                    || scope.next_bucket_index == scope.buckets.len())
                    && let Some(recovery) = &self.admin_recovery
                {
                    recovery.checkpoint_cluster_scope(self, scope).await?;
                    checkpointed = scope.next_bucket_index;
                }
            }
        }

        if failed > 0 {
            if let Some(scope) = &cluster_scope
                && scope.next_bucket_index > checkpointed
                && let Some(recovery) = &self.admin_recovery
            {
                recovery.checkpoint_cluster_scope(self, scope).await?;
            }
            let failure = BatchHealFailure {
                scope: "cluster".to_string(),
                failed,
                retryable,
                permanent,
                first_object: first_object.unwrap_or_default(),
                first_error: first_error.unwrap_or_default(),
            };
            return Err(self.record_batch_failure(failure).await);
        }

        if self.options.recreate_missing && !self.options.dry_run {
            self.heal_cluster_pool_metadata().await?;
        }

        Ok(())
    }

    async fn heal_cluster_pool_metadata(&self) -> Result<()> {
        let heal_opts = HealOpts {
            recursive: false,
            dry_run: self.options.dry_run,
            remove: false,
            recreate: self.options.recreate_missing,
            scan_mode: self.options.scan_mode,
            update_parity: self.options.update_parity,
            no_lock: self.options.no_lock,
            read_repair: false,
            pool: self.options.pool_index,
            set: self.options.set_index,
        };

        let heal_result = self
            .await_with_control(self.storage.heal_object(RUSTFS_META_BUCKET, POOL_META_NAME, None, &heal_opts))
            .await;
        match heal_result {
            Ok((result, None)) => {
                debug!(
                    target: "rustfs::heal::task",
                    event = EVENT_HEAL_BUCKET_RESULT,
                    component = LOG_COMPONENT_HEAL,
                    subsystem = LOG_SUBSYSTEM_TASK,
                    task_id = %self.id,
                    bucket = RUSTFS_META_BUCKET,
                    object = POOL_META_NAME,
                    drives_healed = result.drives_healed(),
                    drives_total = result.drives_reported(),
                    result = "pool_metadata_ok",
                    "Heal cluster pool metadata repaired"
                );
                self.record_result_item(result).await;
                Ok(())
            }
            Ok((result, Some(err))) => {
                self.record_result_item(result).await;
                warn!(
                    target: "rustfs::heal::task",
                    event = EVENT_HEAL_BUCKET_RESULT,
                    component = LOG_COMPONENT_HEAL,
                    subsystem = LOG_SUBSYSTEM_TASK,
                    task_id = %self.id,
                    bucket = RUSTFS_META_BUCKET,
                    object = POOL_META_NAME,
                    result = "pool_metadata_failed",
                    error = %err,
                    "Heal cluster pool metadata failed"
                );
                Err(err)
            }
            Err(Error::TaskCancelled) => Err(Error::TaskCancelled),
            Err(Error::TaskTimeout) => Err(Error::TaskTimeout),
            Err(err) => {
                warn!(
                    target: "rustfs::heal::task",
                    event = EVENT_HEAL_BUCKET_RESULT,
                    component = LOG_COMPONENT_HEAL,
                    subsystem = LOG_SUBSYSTEM_TASK,
                    task_id = %self.id,
                    bucket = RUSTFS_META_BUCKET,
                    object = POOL_META_NAME,
                    result = "pool_metadata_failed",
                    error = %err,
                    "Heal cluster pool metadata failed"
                );
                Err(err)
            }
        }
    }

    pub(super) async fn heal_prefix(&self, bucket: &str, prefix: &str) -> Result<()> {
        debug!(
            target: "rustfs::heal::task",
            event = EVENT_HEAL_BUCKET_STAGE,
            component = LOG_COMPONENT_HEAL,
            subsystem = LOG_SUBSYSTEM_TASK,
            task_id = %self.id,
            bucket,
            prefix,
            stage = "prefix_recursive",
            "Heal prefix started"
        );

        let opts = HealOpts {
            dry_run: self.options.dry_run,
            remove: self.source == HealRequestSource::Admin && self.options.remove_corrupted,
            no_lock: self.options.no_lock,
            pool: self.options.pool_index,
            set: self.options.set_index,
            ..Default::default()
        };
        let bucket_incarnation = self.bucket_incarnation_for_repair(bucket).await?;
        let mut unresolved_delete_recovery = false;
        if let Some(result) = self
            .await_with_control(
                self.storage
                    .recover_delete_prefix_transactions(bucket, prefix, bucket_incarnation, &opts),
            )
            .await?
        {
            unresolved_delete_recovery = result.delete_recovery.is_some_and(|status| status.has_unresolved());
            self.record_result_item(result).await;
        }

        self.heal_bucket_objects(bucket, prefix, bucket_incarnation).await?;
        if unresolved_delete_recovery {
            return Err(Error::transient_skip("Delete recovery remains unresolved after ordinary prefix heal"));
        }
        Ok(())
    }

    #[hotpath::measure]
    async fn heal_bucket_objects(&self, bucket: &str, prefix: &str, traversal_incarnation_id: Option<Uuid>) -> Result<()> {
        let previous_progress = self.get_progress().await;
        let mut scanned = 0u64;
        let mut healed = 0u64;
        let mut failed = 0u64;
        let mut skipped = 0u64;
        let mut retryable_failed = 0u64;
        let mut permanent_failed = 0u64;
        let mut bytes = 0u64;
        let mut first_failed_object = None;
        let mut first_error = None;
        let mut failure_samples_logged = 0_u64;

        let heal_opts = HealOpts {
            recursive: false,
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

        let erasure_set_scopes = self
            .await_with_control(self.storage.heal_erasure_set_scopes(&heal_opts))
            .await?;
        let listing_scopes = match erasure_set_scopes {
            None => vec![(None, heal_opts)],
            Some(erasure_set_scopes) => erasure_set_scopes
                .into_iter()
                .map(|(pool_idx, set_idx)| {
                    let mut scoped_opts = heal_opts;
                    scoped_opts.pool = Some(pool_idx);
                    scoped_opts.set = Some(set_idx);
                    (Some(format_set_disk_id(pool_idx, set_idx)), scoped_opts)
                })
                .collect(),
        };

        for (set_disk_id, heal_opts) in listing_scopes {
            let emit_corrupt_entries = heal_opts.remove
                && !heal_opts.dry_run
                && matches!(self.source, HealRequestSource::Admin | HealRequestSource::Internal);
            let discard_only_inline_retry = emit_corrupt_entries && self.storage.heal_erasure_set_is_single_drive(&heal_opts);
            let bucket_incarnation_id = match traversal_incarnation_id {
                Some(expected) => {
                    self.await_with_control(self.storage.validate_bucket_incarnation(bucket, Some(expected)))
                        .await?;
                    Some(expected)
                }
                None => self.outcome_bucket_incarnation_id(bucket, heal_opts.dry_run).await?,
            };
            let mut continuation_token: Option<String> = None;
            let mut deferred = DeferredWindow::default();
            let mut inline_retry: Option<DeferredObject> = None;
            let mut page_number = 0_u64;
            let mut aborted_progress_unknown = false;
            let mut pending = Vec::<HealListItem>::new().into_iter();
            let mut listing_finished = false;
            let mut listing_attempt = 0;
            let mut listing_due = self.runtime.now_instant();
            let scope_result: Result<()> = async {
                loop {
                    self.check_control_flags().await?;
                    if listing_finished && pending.as_slice().is_empty() && deferred.objects.is_empty() && inline_retry.is_none()
                    {
                        break;
                    }
                    self.pace_mainline().await?;
                    // Listing and object retries share this safe boundary. A
                    // failed listing never hides an already-due object retry.
                    let now = self.runtime.now_instant();
                    let item = deferred.pop_due_at(now).or_else(|| {
                        if inline_retry.as_ref().is_some_and(|item| item.due <= now) {
                            inline_retry.take()
                        } else if inline_retry.is_none() && deferred.can_admit_object() {
                            pending.next().map(|item| DeferredObject::new_at(item, page_number, now))
                        } else {
                            None
                        }
                    });
                    let Some(mut item) = item else {
                        let can_list = !listing_finished
                            && pending.as_slice().is_empty()
                            && inline_retry.is_none()
                            && deferred.can_advance(page_number);
                        if can_list && listing_due <= self.runtime.now_instant() {
                            let page = if let Some(set_disk_id) = set_disk_id.as_deref() {
                                self.await_with_control(self.storage.list_versions_for_heal_page_disk_walk(
                                    set_disk_id,
                                    bucket,
                                    prefix,
                                    continuation_token.as_deref(),
                                    false,
                                    emit_corrupt_entries,
                                ))
                                .await
                            } else {
                                self.await_with_control(self.storage.list_objects_for_heal_page(
                                    bucket,
                                    prefix,
                                    continuation_token.as_deref(),
                                    false,
                                ))
                                .await
                            };
                            match page {
                                Ok((objects, next_token, is_truncated)) => {
                                    page_number = page_number.saturating_add(1);
                                    continuation_token = next_heal_listing_token(bucket, prefix, next_token, is_truncated)?;
                                    listing_finished = continuation_token.is_none();
                                    listing_attempt = 0;
                                    listing_due = self.runtime.now_instant();
                                    pending = objects.into_iter();
                                }
                                Err(error @ (Error::TaskCancelled | Error::TaskTimeout)) => return Err(error),
                                Err(error) => {
                                    self.outcome.write().await.attempt_failed();
                                    if error.is_recoverable_heal() && listing_attempt < MAX_BUCKET_OBJECT_HEAL_RETRIES {
                                        listing_attempt += 1;
                                        listing_due = self.runtime.now_instant()
                                            + Self::bucket_object_retry_delay(&self.id, listing_attempt);
                                        continue;
                                    }
                                    self.outcome.write().await.mark_untraversable();
                                    return Err(Error::HealListingFailed {
                                        bucket: bucket.to_string(),
                                        source: Box::new(error),
                                    });
                                }
                            }
                            continue;
                        } else {
                            let due = deferred
                                .next_due()
                                .into_iter()
                                .chain(inline_retry.as_ref().map(|item| item.due))
                                .chain(can_list.then_some(listing_due))
                                .min();
                            if let Some(due) = due {
                                self.await_with_control(async {
                                    self.runtime.sleep_until(due).await;
                                    Ok(())
                                })
                                .await?;
                            }
                        }
                        continue;
                    };
                    let retry_attempt = item.attempt;
                    let mut telemetry_unknown = false;
                    let object = item.name.as_str();
                    let mut identity =
                        self.outcome_identity(bucket, object, item.version_id.as_deref(), heal_opts.pool, heal_opts.set);
                    identity.bucket_incarnation_id = bucket_incarnation_id;
                    let mut disposition = if heal_opts.dry_run {
                        HealObjectDisposition::DryRunObserved
                    } else {
                        HealObjectDisposition::Unknown
                    };
                    let mut recorded_authoritative_outcome = false;
                    let mut detail = None;
                    {
                        let mut progress = self.progress.write().await;
                        progress.set_current_object(Some(format!("{bucket}/{object}")));
                    }

                    let mut terminal_outcome = true;
                    let age_exhausted = item.expired_at(self.runtime.now_instant());
                    let error = if age_exhausted {
                        Some(Error::other("heal object retry age exhausted"))
                    } else {
                        let heal_attempt = self
                            .await_with_control(async {
                                match traversal_incarnation_id {
                                    Some(expected) => {
                                        self.storage
                                            .heal_object_at_incarnation(
                                                bucket,
                                                object,
                                                item.version_id.as_deref(),
                                                expected,
                                                &heal_opts,
                                            )
                                            .await
                                    }
                                    None => {
                                        self.storage
                                            .heal_object_with_receipt(bucket, object, item.version_id.as_deref(), &heal_opts)
                                            .await
                                    }
                                }
                            })
                            .await;
                        let corrupt_attempt = match &heal_attempt {
                            Err(Error::Storage(StorageError::FileCorrupt)) => true,
                            Ok(storage_result) => {
                                matches!(storage_result.error.as_ref(), Some(Error::Storage(StorageError::FileCorrupt)))
                            }
                            _ => false,
                        };
                        let heal_attempt = if discard_only_inline_retry && item.version_id.is_some() && corrupt_attempt {
                            // The listing keeps only the metadata block, so a damaged inline payload is
                            // first observed here. Retry only the whole-index discard path so a healthy
                            // sibling or decodable latest version can never be mutated by this recovery.
                            let retry = self
                                .await_with_control(async {
                                    match bucket_incarnation_id {
                                        Some(expected) => {
                                            self.storage
                                                .discard_corrupt_single_drive_index_at_incarnation(
                                                    bucket, object, expected, &heal_opts,
                                                )
                                                .await
                                        }
                                        None => {
                                            self.storage
                                                .discard_corrupt_single_drive_index_with_receipt(bucket, object, &heal_opts)
                                                .await
                                        }
                                    }
                                })
                                .await;
                            match retry {
                                Ok(Some(result)) if result.error.is_none() && result.corrupt_index_discarded => {
                                    identity.version_id = None;
                                    Ok(result)
                                }
                                Ok(Some(result)) => match result.error {
                                    Some(err) => Err(err),
                                    None => heal_attempt,
                                },
                                Err(err @ (Error::StaleBucketIncarnation { .. } | Error::TaskCancelled | Error::TaskTimeout)) => {
                                    Err(err)
                                }
                                Err(err) if err.is_recoverable_object_heal() => Err(err),
                                Ok(None) | Err(_) => heal_attempt,
                            }
                        } else {
                            heal_attempt
                        };
                        match heal_attempt {
                            Ok(storage_result) if storage_result.error.is_none() => {
                                match unavailable_recreate_error(&storage_result.item, &heal_opts) {
                                    Some(error) => Some(error),
                                    None => {
                                        if storage_result.corrupt_index_discarded {
                                            identity.version_id = None;
                                        }
                                        #[cfg(test)]
                                        super::pause_storage_receipt(&self.id).await;
                                        recorded_authoritative_outcome =
                                            self.record_verified_storage_receipt(&identity, storage_result.receipt).await;
                                        if !recorded_authoritative_outcome && self.cancel_token.is_cancelled() {
                                            Some(Error::TaskCancelled)
                                        } else {
                                            telemetry_unknown |= !increment_counter(&mut healed);
                                            telemetry_unknown |= !add_bytes(
                                                &mut bytes,
                                                u64::try_from(storage_result.item.object_size).unwrap_or(u64::MAX),
                                            );
                                            if !recorded_authoritative_outcome
                                                && !heal_opts.dry_run
                                                && !storage_result.item.detail.is_empty()
                                            {
                                                detail = Some(storage_result.item.detail.clone());
                                            }
                                            self.record_result_item(storage_result.item).await;
                                            None
                                        }
                                    }
                                }
                            }
                            Ok(storage_result)
                                if storage_result
                                    .error
                                    .as_ref()
                                    .is_some_and(|err| is_missing_object_dir_heal_result(object, err)) =>
                            {
                                telemetry_unknown |= !increment_counter(&mut healed);
                                debug!(
                                    target: "rustfs::heal::task",
                                    event = EVENT_HEAL_BUCKET_RESULT,
                                    component = LOG_COMPONENT_HEAL,
                                    subsystem = LOG_SUBSYSTEM_TASK,
                                    task_id = %self.id,
                                    bucket,
                                    object,
                                    result = "object_dir_not_found_skipped",
                                    "Heal bucket object-dir candidate skipped after not-found result"
                                );
                                None
                            }
                            Ok(storage_result) => storage_result.error,
                            Err(err) => Some(err),
                        }
                    };

                    if let Some(err) = error {
                        match err {
                            Error::StaleBucketIncarnation { .. } => return Err(err),
                            Error::TaskCancelled | Error::TaskTimeout => {
                                let disposition = if matches!(err, Error::TaskCancelled) {
                                    HealObjectDisposition::Cancelled
                                } else {
                                    HealObjectDisposition::Deferred {
                                        reason: HealDeferredReason::Deadline,
                                        retry_not_before: None,
                                    }
                                };
                                self.outcome.write().await.record(HealObjectOutcome {
                                    deep_check_observed: false,
                                    quorum_selected_data_dir: None,
                                    identity,
                                    disposition,
                                    detail: None,
                                });
                                aborted_progress_unknown |= !increment_counter(&mut scanned);
                                aborted_progress_unknown |= !increment_counter(&mut skipped);
                                return Err(err);
                            }
                            _ if !age_exhausted => self.outcome.write().await.attempt_failed(),
                            _ => {}
                        }
                        detail = Some(err.to_string());
                        if matches!(&err, Error::Storage(source) if source.is_retired_marker_deferred()) {
                            disposition = HealObjectDisposition::Deferred {
                                reason: HealDeferredReason::RetiredMarkerProof,
                                retry_not_before: None,
                            };
                            telemetry_unknown |= !increment_counter(&mut skipped);
                        } else if Self::is_dangling_delete_grace_error(&err) {
                            disposition = HealObjectDisposition::Deferred {
                                reason: HealDeferredReason::DanglingDeleteGrace,
                                retry_not_before: err.dangling_delete_retry_not_before(),
                            };
                            telemetry_unknown |= !increment_counter(&mut skipped);
                            warn!(
                                target: "rustfs::heal::task",
                                event = EVENT_HEAL_BUCKET_RESULT,
                                component = LOG_COMPONENT_HEAL,
                                subsystem = LOG_SUBSYSTEM_TASK,
                                task_id = %self.id,
                                bucket,
                                object,
                                result = "dangling_delete_grace_skip",
                                error = %err,
                                "Heal bucket object dangling cleanup deferred by grace window"
                            );
                        } else if Self::should_skip_data_usage_cache_heal_error(bucket, object, &err) {
                            disposition = HealObjectDisposition::Deferred {
                                reason: HealDeferredReason::TransientUsageCache,
                                retry_not_before: None,
                            };
                            telemetry_unknown |= !increment_counter(&mut skipped);
                            warn!(
                                target: "rustfs::heal::task",
                                event = EVENT_HEAL_BUCKET_RESULT,
                                component = LOG_COMPONENT_HEAL,
                                subsystem = LOG_SUBSYSTEM_TASK,
                                task_id = %self.id,
                                bucket,
                                object,
                                result = "transient_skip",
                                error = %err,
                                "Heal bucket object repair skipped due to transient metadata error"
                            );
                        } else if !age_exhausted
                            && err.is_recoverable_object_heal()
                            && retry_attempt < MAX_BUCKET_OBJECT_HEAL_RETRIES
                        {
                            terminal_outcome = false;
                            debug!(
                                target: "rustfs::heal::task",
                                event = EVENT_HEAL_BUCKET_RESULT,
                                component = LOG_COMPONENT_HEAL,
                                subsystem = LOG_SUBSYSTEM_TASK,
                                task_id = %self.id,
                                bucket,
                                object,
                                retry_attempt = retry_attempt.saturating_add(1),
                                error = %err,
                                result = "object_retry_scheduled",
                                "Heal bucket object retry scheduled"
                            );
                            item.defer_at(
                                Self::bucket_object_retry_delay(&self.id, retry_attempt + 1),
                                self.runtime.now_instant(),
                            );
                            item.rate_limited |= err.is_slow_down();
                            if let Err(item) = deferred.push(item) {
                                inline_retry = Some(item);
                            }
                        } else {
                            disposition = HealObjectDisposition::Failed(if age_exhausted || err.is_recoverable_object_heal() {
                                HealFailureClass::RetryExhausted
                            } else {
                                HealFailureClass::Permanent
                            });
                            telemetry_unknown |= !increment_counter(&mut failed);
                            if age_exhausted || err.is_recoverable_object_heal() {
                                retryable_failed = retryable_failed.saturating_add(1);
                            } else {
                                permanent_failed = permanent_failed.saturating_add(1);
                            }
                            first_failed_object.get_or_insert_with(|| object.to_string());
                            first_error.get_or_insert_with(|| err.to_string());
                            if take_failure_log_sample(&mut failure_samples_logged) {
                                warn!(
                                    target: "rustfs::heal::task",
                                    event = EVENT_HEAL_BUCKET_RESULT,
                                    component = LOG_COMPONENT_HEAL,
                                    subsystem = LOG_SUBSYSTEM_TASK,
                                    task_id = %self.id,
                                    bucket,
                                    object,
                                    retry_attempt,
                                    error = %err,
                                    result = "object_failed",
                                    "Heal bucket object repair failed"
                                );
                            }
                        }
                    }

                    if terminal_outcome {
                        telemetry_unknown |= !increment_counter(&mut scanned);
                    }

                    if !terminal_outcome {
                        continue;
                    }

                    if !recorded_authoritative_outcome {
                        self.outcome.write().await.record(HealObjectOutcome {
                            deep_check_observed: false,
                            quorum_selected_data_dir: None,
                            identity,
                            disposition,
                            detail,
                        });
                    }

                    let mut progress = self.progress.write().await;
                    progress.update_object_progress(
                        previous_progress.objects_scanned.saturating_add(scanned),
                        previous_progress.objects_healed.saturating_add(healed),
                        previous_progress.objects_failed.saturating_add(failed),
                        previous_progress.skipped_objects.saturating_add(skipped),
                        previous_progress.bytes_processed.saturating_add(bytes),
                    );
                    if telemetry_unknown {
                        progress.mark_unknown();
                    }
                }
                Ok(())
            }
            .await;
            if let Err(error) = scope_result {
                let disposition = match error {
                    Error::TaskCancelled => HealObjectDisposition::Cancelled,
                    Error::TaskTimeout => HealObjectDisposition::Deferred {
                        reason: HealDeferredReason::Deadline,
                        retry_not_before: None,
                    },
                    _ => HealObjectDisposition::Unknown,
                };
                // Only attempted identities have terminal outcomes. Unstarted
                // page tails remain unprocessed under the task's partial coverage.
                // No detached sleepers survive abort.
                for item in deferred.objects.into_iter().chain(inline_retry) {
                    self.outcome.write().await.record(HealObjectOutcome {
                        deep_check_observed: false,
                        quorum_selected_data_dir: None,
                        identity: self.outcome_identity(
                            bucket,
                            &item.name,
                            item.version_id.as_deref(),
                            heal_opts.pool,
                            heal_opts.set,
                        ),
                        disposition: disposition.clone(),
                        detail: None,
                    });
                    aborted_progress_unknown |= !increment_counter(&mut scanned);
                    aborted_progress_unknown |= !increment_counter(&mut skipped);
                }
                let mut progress = self.progress.write().await;
                progress.update_object_progress(
                    previous_progress.objects_scanned.saturating_add(scanned),
                    previous_progress.objects_healed.saturating_add(healed),
                    previous_progress.objects_failed.saturating_add(failed),
                    previous_progress.skipped_objects.saturating_add(skipped),
                    previous_progress.bytes_processed.saturating_add(bytes),
                );
                if aborted_progress_unknown {
                    progress.mark_unknown();
                }
                return Err(error);
            }
        }

        if failed > 0 {
            let failure = BatchHealFailure {
                scope: format!("bucket:{bucket}"),
                failed,
                retryable: retryable_failed,
                permanent: permanent_failed,
                first_object: first_failed_object.unwrap_or_default(),
                first_error: first_error.unwrap_or_default(),
            };
            return Err(self.record_batch_failure(failure).await);
        }

        debug!(
            target: "rustfs::heal::task",
            event = EVENT_HEAL_BUCKET_RESULT,
            component = LOG_COMPONENT_HEAL,
            subsystem = LOG_SUBSYSTEM_TASK,
            task_id = %self.id,
            bucket,
            prefix,
            scanned,
            healed,
            failed,
            bytes_processed = bytes,
            result = "recursive_ok",
            "Heal bucket recursive pass completed"
        );
        Ok(())
    }

    pub(super) async fn apply_erasure_set_usage_baseline(&self, buckets: &[String]) -> Result<()> {
        if matches!(self.options.scan_mode, HealScanMode::Deep) || matches!(self.source, HealRequestSource::AutoHeal) {
            return Ok(());
        }
        let baseline = match self
            .await_with_control(self.storage.erasure_set_usage_baseline(buckets))
            .await
        {
            Ok(Some(baseline)) => baseline,
            Ok(None) => return Ok(()),
            Err(err @ Error::TaskCancelled) | Err(err @ Error::TaskTimeout) => return Err(err),
            Err(_) => return Ok(()),
        };

        let HealBucketUsageBaseline {
            objects_count,
            bytes,
            generation,
        } = baseline;
        let generation = generation.map(|snapshot_generation| stable_generation(&[&snapshot_generation.to_be_bytes()]));
        let mut progress = self.progress.write().await;
        if let Some(generation) = generation {
            progress.set_total_baseline_with_generation(objects_count, bytes, generation);
        } else {
            progress.set_total_baseline(objects_count, bytes);
        }
        Ok(())
    }
}
