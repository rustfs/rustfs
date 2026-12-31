// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Bounded, read-only discovery of exact Catalog resources and maintenance inputs.

use super::*;
use crate::app::storage_api::managed::BucketHandle;
use crate::table_catalog::*;
use std::num::{NonZeroU16, NonZeroUsize};

pub(super) struct MaintenanceSource {
    pub(super) app: Arc<AppContext>,
    pub(super) backend: super::super::Backend,
    pub(super) identity: VectorMaintenanceExecutionIdentityV1,
    pub(super) policy: VectorMaintenancePolicyV1,
    pub(super) gc_scan: parking_lot::Mutex<Option<Arc<GcContinuation>>>,
}

pub(super) struct GcContinuation {
    pub(super) resource: VectorMaintenanceResourceV1,
    pub(super) kind: VectorMaintenanceKind,
    pub(super) head: VectorMaintenanceHeadV1,
    pub(super) next_key: String,
    pub(super) _memory: Arc<VectorMaintenanceMemoryReservation>,
}

#[async_trait::async_trait]
impl VectorMaintenanceSource for MaintenanceSource {
    fn on_bucket_retired(&self, bucket: &BucketHandle) {
        if let Ok(binding) = VectorBucketBindingV1::from_handle(bucket) {
            self.gc_scan.lock().take_if(|scan| scan.resource.bucket() == &binding);
        }
    }

    fn text_build_checkpoint(&self, head: &VectorMaintenanceHeadV1) -> TableCatalogStoreResult<Option<(uuid::Uuid, u64)>> {
        let descriptor = CatalogFormatDescriptor::try_from(&head.binding().descriptor)?;
        LanceManifestAdapter::<super::super::Backend>::text_build_checkpoint(&descriptor)
            .map_err(|error| TableCatalogStoreError::Invalid(error.to_string()))
    }

    async fn check_admission(&self, expected: &VectorMaintenanceExecutionIdentityV1) -> TableCatalogStoreResult<()> {
        if expected != &self.identity {
            return Err(TableCatalogStoreError::Conflict(
                "maintenance identity differs from the admitted worker".into(),
            ));
        }
        let (current, _) = resolve_identity(&self.app, expected.account())
            .await
            .map_err(authorization_error)?;
        if current.user_generation() != expected.user_generation() {
            return Err(authorization_error(ApiError::access_denied()));
        }
        Ok(())
    }

    async fn authorize_preparation(
        &self,
        expected: &VectorMaintenanceExecutionIdentityV1,
        resource: &VectorMaintenanceResourceV1,
    ) -> TableCatalogStoreResult<()> {
        self.authorize_actions(
            expected,
            resource,
            &[S3VectorsAction::GetVectorsAction, S3VectorsAction::PutVectorsAction],
        )
        .await
    }

    async fn next_targets(
        &self,
        previous: Option<&VectorMaintenanceDiscoveryCursor>,
        limit: NonZeroUsize,
        budget: &VectorMaintenanceDiscoveryBudget,
    ) -> TableCatalogStoreResult<VectorMaintenanceTargetPage> {
        self.scan_targets(previous, limit, budget).await
    }

    async fn next_resource_target(
        &self,
        resource: &VectorMaintenanceResourceV1,
        gc_stage: VectorMaintenanceResourceGcStage,
        budget: &VectorMaintenanceDiscoveryBudget,
    ) -> TableCatalogStoreResult<Option<(VectorMaintenanceTarget, VectorMaintenanceResourceGcStage)>> {
        self.discover_single_resource(resource, gc_stage, budget).await
    }
}

impl MaintenanceSource {
    async fn scan_targets(
        &self,
        previous: Option<&VectorMaintenanceDiscoveryCursor>,
        limit: NonZeroUsize,
        budget: &VectorMaintenanceDiscoveryBudget,
    ) -> TableCatalogStoreResult<VectorMaintenanceTargetPage> {
        let mut cursor = previous.cloned().unwrap_or_default();
        // The scheduler replaces this reservation after measuring the returned cursor.
        cursor.memory_owner = None;
        let mut buckets_exhausted = previous.is_some() && cursor.bucket_cursor.is_none();
        let mut targets = Vec::new();
        let mut failures = Vec::new();
        let mut emitted_resources = Vec::new();
        while targets.len() + failures.len() < limit.get()
            && !budget.stopped()
            && (targets.is_empty() || budget.remaining_calls() > targets.len().saturating_mul(2))
        {
            if cursor.active_buckets.is_empty() {
                if buckets_exhausted {
                    break;
                }
                if !budget.text_build_only()
                    && !targets.is_empty()
                    && budget.remaining_calls() <= targets.len().saturating_mul(3).saturating_add(18)
                {
                    break;
                }
                let count = NonZeroU16::new(
                    u16::try_from(limit.get().min(8))
                        .map_err(|_| TableCatalogStoreError::Invalid("invalid discovery limit".into()))?,
                )
                .ok_or_else(|| TableCatalogStoreError::Invalid("empty discovery limit".into()))?;
                let (buckets, next) =
                    list_vector_maintenance_buckets(&self.backend, cursor.bucket_cursor.as_ref(), count, budget)
                        .await?
                        .into_parts();
                cursor.bucket_cursor = next;
                buckets_exhausted = cursor.bucket_cursor.is_none();
                cursor
                    .active_buckets
                    .extend(buckets.into_iter().map(|bucket| VectorMaintenanceActiveBucketCursor {
                        bucket,
                        resources: None,
                        jobs: None,
                        retirements: None,
                        current_resource: None,
                        resource_stage: VectorMaintenanceResourceStage::ExistingJobs,
                        has_succeeded_intent_recovery: false,
                    }));
                if cursor.active_buckets.is_empty() {
                    continue;
                }
                cursor.next_bucket = 0;
            }
            let Some(index) = (0..cursor.active_buckets.len())
                .map(|offset| (cursor.next_bucket + offset) % cursor.active_buckets.len())
                .find(|index| {
                    cursor.active_buckets[*index]
                        .current_resource
                        .as_ref()
                        .is_none_or(|resource| !emitted_resources.contains(resource.resource()))
                })
            else {
                break;
            };
            let step_reserve = if budget.text_build_only() {
                0
            } else if cursor.active_buckets[index].current_resource.is_none() {
                10
            } else {
                match cursor.active_buckets[index].resource_stage {
                    VectorMaintenanceResourceStage::ExistingJobs => 6,
                    VectorMaintenanceResourceStage::Ann | VectorMaintenanceResourceStage::Compaction => 4,
                    _ if !targets.is_empty() => 7,
                    _ => 0,
                }
            };
            let reserved = targets.len().saturating_mul(3).saturating_add(step_reserve);
            if reserved > 0 && budget.remaining_calls() <= reserved {
                break;
            }
            let active = &mut cursor.active_buckets[index];
            if !budget.try_start_call() {
                break;
            }
            let result = match Catalog::for_vector_scope(self.backend.clone(), active.bucket.clone()).await {
                Ok(catalog) => self.advance_resource(&catalog, active, budget).await,
                Err(error) => Err(error),
            };
            match result {
                Ok(Advance::Target(target)) => {
                    let target = *target;
                    let resource = match &target {
                        VectorMaintenanceTarget::NewJob(spec) => spec.resource(),
                        VectorMaintenanceTarget::TextBuild { resource, .. }
                        | VectorMaintenanceTarget::ExistingJob { resource, .. }
                        | VectorMaintenanceTarget::Preparation { resource, .. }
                        | VectorMaintenanceTarget::PrepareRecovery { resource, .. }
                        | VectorMaintenanceTarget::InspectRetirementRecovery { resource, .. }
                        | VectorMaintenanceTarget::PrepareGc { resource, .. } => resource,
                    };
                    emitted_resources.push(resource.identity()?);
                    targets.push(target);
                }
                Ok(Advance::Continue) => {}
                Ok(Advance::BucketComplete) => {
                    cursor.active_buckets.remove(index);
                }
                Err(error) => {
                    match Catalog::confirm_retired_vector_bucket(&self.backend, &active.bucket, error).await {
                        Ok(()) => self.on_bucket_retired(&active.bucket),
                        Err(error) => failures.push(VectorMaintenanceDiscoveryFailure {
                            bucket: active.bucket.clone(),
                            category: if matches!(error, TableCatalogStoreError::Invalid(_)) {
                                VectorMaintenanceFailureCode::CorruptRecord
                            } else {
                                VectorMaintenanceFailureCode::StorageUnavailable
                            },
                        }),
                    }
                    cursor.active_buckets.remove(index);
                }
            }
            cursor.next_bucket = if cursor.active_buckets.is_empty() {
                0
            } else {
                (index + 1) % cursor.active_buckets.len()
            };
        }
        if !budget.text_build_only()
            && targets.len() + failures.len() < limit.get()
            && let Some(scan) = self.gc_scan.lock().clone()
        {
            let scan_identity = scan.resource.identity()?;
            if !emitted_resources.contains(&scan_identity) {
                emitted_resources.push(scan_identity);
                targets.push(VectorMaintenanceTarget::PrepareGc {
                    resource: scan.resource.clone(),
                    kind: scan.kind,
                    expected_head: Box::new(scan.head.clone()),
                });
            }
        }
        let next_cursor = (!cursor.active_buckets.is_empty() || !buckets_exhausted).then_some(cursor);
        Ok(VectorMaintenanceTargetPage {
            targets,
            failures,
            next_cursor,
        })
    }
}

enum Advance {
    Target(Box<VectorMaintenanceTarget>),
    Continue,
    BucketComplete,
}

impl MaintenanceSource {
    /// Concurrent discovery passes may complete in a different order from admission.
    pub(super) fn replace_gc_continuation(&self, previous: Option<&Arc<GcContinuation>>, next: Option<Arc<GcContinuation>>) {
        let mut current = self.gc_scan.lock();
        let matches = match (current.as_ref(), previous) {
            (Some(current), Some(previous)) => Arc::ptr_eq(current, previous),
            (None, None) => true,
            _ => false,
        };
        if matches {
            *current = next;
        }
    }

    pub(super) fn authorize_actions<'a>(
        &'a self,
        expected: &'a VectorMaintenanceExecutionIdentityV1,
        resource: &'a VectorMaintenanceResourceV1,
        actions: &'a [S3VectorsAction],
    ) -> BoxFuture<'a, TableCatalogStoreResult<()>> {
        async move { self.authorized_resource(expected, resource, actions).await.map(|_| ()) }.boxed()
    }

    pub(super) fn authorized_resource<'a>(
        &'a self,
        expected: &'a VectorMaintenanceExecutionIdentityV1,
        resource: &'a VectorMaintenanceResourceV1,
        actions: &'a [S3VectorsAction],
    ) -> BoxFuture<'a, TableCatalogStoreResult<VectorMaintenanceAuthorizationSnapshot>> {
        async move {
            self.check_admission(expected).await?;
            let identity = resource.identity()?;
            let bucket = resource.bucket().to_handle()?;
            let namespace =
                Namespace::parse(resource.namespace()).map_err(|error| TableCatalogStoreError::Invalid(error.to_string()))?;
            let name = CatalogName::parse(resource.name()).map_err(|error| TableCatalogStoreError::Invalid(error.to_string()))?;
            let (snapshot, lifecycle) =
                Catalog::read_vector_maintenance_authorization_for_worker(&self.backend, &bucket, &identity, &namespace, &name)
                    .await?;
            self.authorize_snapshot(expected, &snapshot, lifecycle.bucket_lifecycle_guard()?, actions)
                .await?;
            Ok(snapshot)
        }
        .boxed()
    }

    #[cfg(test)]
    pub(super) async fn authorize_actions_with_operation_guard(
        &self,
        catalog: &Catalog,
        guard: &VectorCatalogOperationGuard,
        actions: &[S3VectorsAction],
    ) -> TableCatalogStoreResult<()> {
        self.check_admission(&self.identity).await?;
        guard.check_held()?;
        let snapshot = catalog
            .read_vector_maintenance_authorization_with_operation_guard(guard)
            .await?;
        let lifecycle = guard.lifecycle_guard()?;
        self.authorize_snapshot(&self.identity, &snapshot, &lifecycle, actions)
            .await?;
        guard.check_held()
    }

    pub(super) fn authorize_actions_with_guard<'a>(
        &'a self,
        catalog: &'a Catalog,
        guard: &'a VectorMaintenanceDispatchGuard,
        actions: &'a [S3VectorsAction],
    ) -> BoxFuture<'a, TableCatalogStoreResult<()>> {
        async move {
            self.check_admission(&self.identity).await?;
            guard.check_held()?;
            if guard.lease().execution_identity() != &self.identity {
                return Err(authorization_error(ApiError::access_denied()));
            }
            let snapshot = catalog.read_vector_maintenance_authorization_with_guard(guard).await?;
            self.authorize_snapshot(&self.identity, &snapshot, &guard.lifecycle_owner(), actions)
                .await?;
            guard.check_held()
        }
        .boxed()
    }

    fn authorize_snapshot<'a>(
        &'a self,
        expected: &'a VectorMaintenanceExecutionIdentityV1,
        snapshot: &'a VectorMaintenanceAuthorizationSnapshot,
        lifecycle: &'a crate::app::storage_api::managed::BucketIncarnationFenceGuard,
        actions: &'a [S3VectorsAction],
    ) -> BoxFuture<'a, TableCatalogStoreResult<()>> {
        async move {
            let bucket = snapshot
                .resource()
                .resource()
                .vector_bucket()
                .ok_or_else(|| TableCatalogStoreError::Invalid("maintenance requires a Vector bucket".into()))?;
            let name = snapshot.resource().name();
            let buckets = DefaultBucketUsecase::with_context(Some(self.app.clone()));
            let metadata = buckets
                .read_managed_bucket_metadata(bucket, lifecycle)
                .await
                .map_err(|error| authorization_error(ApiError::other(error)))?;
            let facts = authorization_facts(bucket, &metadata).map_err(|error| authorization_error(ApiError::other(error)))?;
            let (current, credential) = resolve_identity(&self.app, expected.account())
                .await
                .map_err(authorization_error)?;
            if current.user_generation() != expected.user_generation() {
                return Err(authorization_error(ApiError::access_denied()));
            }
            if is_system_maintenance_identity(&current) {
                return Ok(());
            }
            let mut conditions = identity_conditions(&self.app, &credential).map_err(authorization_error)?;
            conditions.insert("RequestedRegion".into(), vec![bucket.region().into()]);
            for (key, value) in facts.tags {
                conditions.insert(format!("VectorBucketTag/{key}"), vec![value]);
            }
            for (key, value) in &snapshot.definition().tags {
                conditions.insert(format!("ResourceTag/{key}"), vec![value.clone()]);
            }
            for action in actions.iter().copied() {
                let args = Args {
                    account: &credential.access_key,
                    groups: &credential.groups,
                    action: Action::S3VectorsAction(action),
                    bucket: bucket.public_name().as_str(),
                    object: name.as_str(),
                    conditions: &conditions,
                    is_owner: false,
                    claims: credential.claims_or_empty(),
                    deny_only: false,
                };
                if !self
                    .app
                    .iam()
                    .handle()
                    .is_allowed_with_resource_policy(&args, facts.policy.as_ref())
                    .await
                    .map_err(|error| authorization_error(ApiError::from(error)))?
                {
                    return Err(authorization_error(ApiError::access_denied()));
                }
            }
            Ok(())
        }
        .boxed()
    }

    fn classify_existing_job(
        &self,
        observed: &VectorMaintenanceResourceSnapshot,
        resource: VectorMaintenanceResourceV1,
        job: &VectorMaintenanceJobSnapshot,
        include_optimizations: bool,
    ) -> TableCatalogStoreResult<Option<VectorMaintenanceTarget>> {
        let same_identity = job.job().execution_identity() == &self.identity;
        let expired = if let Some(lease) = job.job().lease() {
            let expires = OffsetDateTime::parse(lease.expires_at(), &Rfc3339)
                .map_err(|error| TableCatalogStoreError::Invalid(error.to_string()))?;
            expires <= OffsetDateTime::now_utc()
        } else {
            false
        };
        let is_retirement_job = (*job.job().kind() == VectorMaintenanceKind::DeleteRecovery
            && job
                .job()
                .input()
                .source()
                .as_ref()
                .is_some_and(|source| *source.kind() == VectorMaintenanceSourceKind::RetirementAuthorization))
            || matches!(job.job().kind(), VectorMaintenanceKind::HistoryGc | VectorMaintenanceKind::OrphanGc);
        if same_identity
            && is_retirement_job
            && (matches!(
                job.job().state(),
                VectorMaintenanceJobState::RecoveryRequired | VectorMaintenanceJobState::ManualReview
            ) || (*job.job().state() == VectorMaintenanceJobState::Running && expired))
        {
            Ok(Some(VectorMaintenanceTarget::InspectRetirementRecovery {
                resource,
                job_id: *job.job().job_id(),
                expected_revision: *job.job().revision(),
            }))
        } else if same_identity && *job.job().kind() == VectorMaintenanceKind::TextBuild {
            Ok((observed.head() != job.job().input().base_head().as_ref()
                && (*job.job().state() == VectorMaintenanceJobState::RecoveryRequired
                    || (*job.job().state() == VectorMaintenanceJobState::Running && expired)))
                .then_some(VectorMaintenanceTarget::ExistingJob {
                    resource,
                    job_id: *job.job().job_id(),
                }))
        } else if matches!(job.job().kind(), VectorMaintenanceKind::AnnBuild | VectorMaintenanceKind::Compaction)
            && (*job.job().state() == VectorMaintenanceJobState::RecoveryRequired
                || (*job.job().state() == VectorMaintenanceJobState::Running && expired))
        {
            Ok(Some(VectorMaintenanceTarget::PrepareRecovery {
                resource,
                kind: VectorMaintenanceKind::CommitRecovery,
                expected_source: VectorMaintenanceSourceV1::try_new(
                    VectorMaintenanceSourceKind::MaintenanceJob,
                    job.observed_object().into(),
                )?,
            }))
        } else if same_identity
            && job.job().is_catalog_only_recovery()
            && (*job.job().state() == VectorMaintenanceJobState::RecoveryRequired
                || (*job.job().state() == VectorMaintenanceJobState::Running && expired))
            && job.job().attempt() < job.job().policy().max_attempts()
        {
            Ok(Some(VectorMaintenanceTarget::ExistingJob {
                resource,
                job_id: *job.job().job_id(),
            }))
        } else if same_identity
            && matches!(
                job.job().state(),
                VectorMaintenanceJobState::Queued
                    | VectorMaintenanceJobState::Running
                    | VectorMaintenanceJobState::RetryScheduled
            )
        {
            let require_exact_base_head = !matches!(
                job.job().kind(),
                VectorMaintenanceKind::DeleteRecovery | VectorMaintenanceKind::HistoryGc | VectorMaintenanceKind::OrphanGc
            );
            let head_superseded = require_exact_base_head
                && job
                    .job()
                    .input()
                    .base_head()
                    .as_ref()
                    .is_some_and(|expected| observed.head() != Some(expected));
            let superseded_unstarted =
                *job.job().state() == VectorMaintenanceJobState::Queued && *job.job().attempt() == 0 && head_superseded;
            let superseded_retry = *job.job().state() == VectorMaintenanceJobState::RetryScheduled && head_superseded;
            let optimization_deferred = !superseded_retry
                && job.job().kind().is_performance_optimization()
                && (!include_optimizations
                    || observed
                        .head()
                        .map(|head| self.text_build_checkpoint(head))
                        .transpose()?
                        .flatten()
                        .is_some());
            if superseded_unstarted || optimization_deferred {
                Ok(None)
            } else {
                Ok(Some(VectorMaintenanceTarget::ExistingJob {
                    resource,
                    job_id: *job.job().job_id(),
                }))
            }
        } else {
            Ok(None)
        }
    }

    async fn resource_has_any_objects(
        &self,
        identity: &CatalogResourceIdentity,
        budget: &VectorMaintenanceDiscoveryBudget,
    ) -> TableCatalogStoreResult<Option<bool>> {
        let one = NonZeroUsize::new(1).ok_or_else(|| TableCatalogStoreError::Invalid("invalid discovery limit".into()))?;
        if !budget.try_start_call() {
            return Ok(None);
        }
        let prefix = format!(".rustfs-table/{}/", identity.table_id().as_str());
        let page = self
            .backend
            .list_catalog_objects_page(identity.storage_bucket_id(), &prefix, None, one)
            .await?;
        Ok(Some(!page.objects.is_empty()))
    }

    pub(super) async fn active_resource_has_aged_objects(
        &self,
        observed: &VectorMaintenanceResourceSnapshot,
        budget: &VectorMaintenanceDiscoveryBudget,
    ) -> TableCatalogStoreResult<Option<bool>> {
        let identity = observed.resource();
        if self
            .gc_scan
            .lock()
            .as_ref()
            .is_some_and(|scan| scan.resource.identity().ok().as_ref() == Some(identity))
        {
            return Ok(Some(true));
        }
        let now = OffsetDateTime::now_utc();
        let dataset_cutoff = now - time::Duration::seconds(TABLE_METADATA_CLEANUP_SAFETY_WINDOW_SECONDS);
        let session_cutoff = now - time::Duration::seconds(VECTOR_QUERY_RESULTS_RETENTION_SECONDS);
        let live_manifest_key = observed.head().map(|head| head.binding().metadata.object_key.as_str());
        let page_limit =
            NonZeroUsize::new(128).ok_or_else(|| TableCatalogStoreError::Invalid("invalid discovery limit".into()))?;
        let prefix = format!(".rustfs-table/{}/", identity.table_id().as_str());
        let query_results_prefix = format!("{prefix}query-results/");
        let mut after: Option<String> = None;
        for _ in 0..4 {
            if !budget.try_start_call() {
                return Ok(None);
            }
            let page = self
                .backend
                .list_catalog_objects_page(identity.storage_bucket_id(), &prefix, after.as_deref(), page_limit)
                .await?;
            for candidate in &page.objects {
                if live_manifest_key == Some(candidate.key.as_str()) {
                    continue;
                }
                if vector_retirement_object_prefix(identity, &candidate.key).is_err() {
                    continue;
                }
                let cutoff = if candidate.key.starts_with(&query_results_prefix) {
                    session_cutoff
                } else {
                    dataset_cutoff
                };
                if candidate.mod_time.is_none_or(|mod_time| mod_time <= cutoff) {
                    return Ok(Some(true));
                }
            }
            if !page.is_truncated {
                return Ok(Some(false));
            }
            after = page.objects.last().map(|candidate| candidate.key.clone());
            if after.is_none() {
                return Ok(Some(false));
            }
        }
        Ok(Some(true))
    }

    async fn classify_preparation(
        &self,
        observed: &VectorMaintenanceResourceSnapshot,
        resource: VectorMaintenanceResourceV1,
        budget: &VectorMaintenanceDiscoveryBudget,
    ) -> TableCatalogStoreResult<Option<Option<VectorMaintenanceTarget>>> {
        let kind = match observed.state() {
            VectorMaintenanceResourceState::Active => match observed.head().filter(|head| *head.entry_version() == 3) {
                Some(head) if self.text_build_checkpoint(head)?.is_none() => {
                    let should_enroll = if budget.include_optimizations() {
                        true
                    } else {
                        let Some(has_aged) = self.active_resource_has_aged_objects(observed, budget).await? else {
                            return Ok(None);
                        };
                        has_aged
                    };
                    should_enroll.then_some(VectorMaintenancePreparationKind::Current)
                }
                _ => None,
            },
            VectorMaintenanceResourceState::Deleted | VectorMaintenanceResourceState::Deleting
                if observed.maintenance().is_none() =>
            {
                Some(VectorMaintenancePreparationKind::Deleted)
            }
            _ => None,
        };
        Ok(Some(kind.map(|kind| VectorMaintenanceTarget::Preparation {
            resource,
            kind,
            expected: observed.observed_object().into(),
        })))
    }

    async fn discover_single_resource(
        &self,
        resource: &VectorMaintenanceResourceV1,
        gc_stage: VectorMaintenanceResourceGcStage,
        budget: &VectorMaintenanceDiscoveryBudget,
    ) -> TableCatalogStoreResult<Option<(VectorMaintenanceTarget, VectorMaintenanceResourceGcStage)>> {
        if gc_stage == VectorMaintenanceResourceGcStage::Done || !budget.try_start_call() {
            return Ok(None);
        }
        let identity = resource.identity()?;
        let namespace =
            Namespace::parse(resource.namespace()).map_err(|error| TableCatalogStoreError::Invalid(error.to_string()))?;
        let name = CatalogName::parse(resource.name()).map_err(|error| TableCatalogStoreError::Invalid(error.to_string()))?;
        let catalog = Catalog::for_vector_scope(self.backend.clone(), resource.bucket().to_handle()?).await?;
        if !budget.try_start_call() {
            return Ok(None);
        }
        let observed = match catalog.read_vector_maintenance_resource(&identity, &namespace, &name).await {
            Ok(observed) => observed,
            Err(TableCatalogStoreError::NotFound(_)) => return Ok(None),
            Err(error) => return Err(error),
        };
        let page_size = NonZeroU16::new(32).ok_or_else(|| TableCatalogStoreError::Invalid("invalid discovery size".into()))?;
        let mut job_cursor = None;
        let mut has_succeeded_create_recovery = false;
        let mut has_succeeded_delete_intent_recovery = false;
        let mut executable_job = None;
        let mut retirement_recovery_inspection = None;
        let mut commit_recovery_prep = None;
        let mut deferred_gc_inspection = None;
        loop {
            let (jobs, next) = catalog
                .list_vector_maintenance_jobs(&identity, job_cursor.as_ref(), page_size, budget)
                .await?
                .into_parts();
            for job in jobs {
                if *job.job().state() == VectorMaintenanceJobState::Succeeded {
                    match job.job().kind() {
                        VectorMaintenanceKind::CreateRecovery => has_succeeded_create_recovery = true,
                        VectorMaintenanceKind::DeleteRecovery
                            if job
                                .job()
                                .input()
                                .source()
                                .as_ref()
                                .is_some_and(|source| *source.kind() == VectorMaintenanceSourceKind::DeleteIntent) =>
                        {
                            has_succeeded_delete_intent_recovery = true;
                        }
                        _ => {}
                    }
                }
                let Some(target) =
                    self.classify_existing_job(&observed, resource.clone(), &job, budget.include_optimizations())?
                else {
                    continue;
                };
                match &target {
                    VectorMaintenanceTarget::ExistingJob { .. } => {
                        if executable_job.is_none() {
                            executable_job = Some(target);
                        }
                    }
                    VectorMaintenanceTarget::InspectRetirementRecovery { .. }
                        if matches!(job.job().kind(), VectorMaintenanceKind::HistoryGc | VectorMaintenanceKind::OrphanGc) =>
                    {
                        let can_transition = *job.job().state() != VectorMaintenanceJobState::ManualReview
                            && (job.job().attempt() < job.job().policy().max_attempts()
                                || observed.maintenance().is_some_and(|binding| *binding.retirement_count() > 0));
                        if can_transition && deferred_gc_inspection.is_none() {
                            deferred_gc_inspection = Some(target);
                        }
                    }
                    VectorMaintenanceTarget::InspectRetirementRecovery { .. } => {
                        if retirement_recovery_inspection.is_none() {
                            retirement_recovery_inspection = Some(target);
                        }
                    }
                    VectorMaintenanceTarget::PrepareRecovery { .. } if commit_recovery_prep.is_none() => {
                        commit_recovery_prep = Some(target);
                    }
                    _ => {}
                }
            }
            if executable_job.is_some() || next.is_none() || budget.stopped() {
                break;
            }
            job_cursor = next;
        }
        if let Some(target) = executable_job.or(retirement_recovery_inspection).or(commit_recovery_prep) {
            return Ok(Some((target, gc_stage)));
        }
        let Some(preparation) = self.classify_preparation(&observed, resource.clone(), budget).await? else {
            return Ok(None);
        };
        if let Some(target) = preparation {
            return Ok(Some((target, gc_stage)));
        }
        let recovery_kind = match observed.state() {
            VectorMaintenanceResourceState::Pending if !has_succeeded_create_recovery => {
                Some((VectorMaintenanceKind::CreateRecovery, VectorMaintenanceSourceKind::CreateIntent))
            }
            VectorMaintenanceResourceState::Deleting => {
                Some((VectorMaintenanceKind::DeleteRecovery, VectorMaintenanceSourceKind::DeleteIntent))
            }
            VectorMaintenanceResourceState::Deleted if !has_succeeded_delete_intent_recovery => {
                Some((VectorMaintenanceKind::DeleteRecovery, VectorMaintenanceSourceKind::DeleteIntent))
            }
            _ => None,
        };
        if let (Some((kind, source_kind)), Some(reference)) = (recovery_kind, observed.source_intent()) {
            return Ok(Some((
                VectorMaintenanceTarget::PrepareRecovery {
                    resource: resource.clone(),
                    kind,
                    expected_source: VectorMaintenanceSourceV1::try_new(source_kind, reference.into())?,
                },
                gc_stage,
            )));
        }
        if observed.maintenance().is_some() {
            let mut retirement_cursor = None;
            loop {
                let (authorities, next) = catalog
                    .list_vector_retirement_authorities(
                        observed.resource(),
                        observed.namespace(),
                        observed.name(),
                        retirement_cursor.as_ref(),
                        page_size,
                        budget,
                    )
                    .await?
                    .into_parts();
                if let Some(authority) = authorities.into_iter().find(|authority| {
                    authority.execution_identity() == &self.identity
                        && *authority.state() != Some(VectorRetirementProgressState::Completed)
                }) {
                    return Ok(Some((
                        VectorMaintenanceTarget::PrepareRecovery {
                            resource: resource.clone(),
                            kind: VectorMaintenanceKind::DeleteRecovery,
                            expected_source: VectorMaintenanceSourceV1::try_new(
                                VectorMaintenanceSourceKind::RetirementAuthorization,
                                authority.authorization_ref().into(),
                            )?,
                        },
                        gc_stage,
                    )));
                }
                if next.is_none() || budget.stopped() {
                    break;
                }
                retirement_cursor = next;
            }
        }
        if let Some(target) = deferred_gc_inspection {
            return Ok(Some((target, gc_stage)));
        }
        let Some(head) = observed.head().filter(|_| observed.maintenance().is_some()) else {
            return Ok(None);
        };
        let has_gc_continuation = |kind: VectorMaintenanceKind| {
            self.gc_scan
                .lock()
                .as_ref()
                .is_some_and(|scan| &scan.resource == resource && scan.kind == kind)
        };
        let next = match gc_stage {
            VectorMaintenanceResourceGcStage::History => {
                Some((VectorMaintenanceKind::HistoryGc, VectorMaintenanceResourceGcStage::HistoryPrepared))
            }
            VectorMaintenanceResourceGcStage::HistoryPrepared => {
                if has_gc_continuation(VectorMaintenanceKind::HistoryGc) {
                    Some((VectorMaintenanceKind::HistoryGc, VectorMaintenanceResourceGcStage::HistoryPrepared))
                } else {
                    Some((VectorMaintenanceKind::OrphanGc, VectorMaintenanceResourceGcStage::OrphanPrepared))
                }
            }
            VectorMaintenanceResourceGcStage::Orphan => {
                Some((VectorMaintenanceKind::OrphanGc, VectorMaintenanceResourceGcStage::OrphanPrepared))
            }
            VectorMaintenanceResourceGcStage::OrphanPrepared => has_gc_continuation(VectorMaintenanceKind::OrphanGc)
                .then_some((VectorMaintenanceKind::OrphanGc, VectorMaintenanceResourceGcStage::OrphanPrepared)),
            VectorMaintenanceResourceGcStage::Done => None,
        };
        Ok(next.map(|(kind, next_stage)| {
            (
                VectorMaintenanceTarget::PrepareGc {
                    resource: resource.clone(),
                    kind,
                    expected_head: Box::new(head.clone()),
                },
                next_stage,
            )
        }))
    }

    fn advance_resource<'a>(
        &'a self,
        catalog: &'a Catalog,
        active: &'a mut VectorMaintenanceActiveBucketCursor,
        budget: &'a VectorMaintenanceDiscoveryBudget,
    ) -> BoxFuture<'a, TableCatalogStoreResult<Advance>> {
        async move {
            let one = NonZeroU16::new(1).ok_or_else(|| TableCatalogStoreError::Invalid("invalid discovery size".into()))?;
            if active.current_resource.is_none()
                && active.resources.is_none()
                && active.resource_stage == VectorMaintenanceResourceStage::OrphanGc
            {
                return Ok(Advance::BucketComplete);
            }
            if active.current_resource.is_none() {
                let (mut resources, next) = catalog
                    .list_vector_maintenance_resources(&active.bucket, active.resources.as_ref(), one, budget)
                    .await?
                    .into_parts();
                active.resources = next;
                let Some(resource) = resources.pop() else {
                    return Ok(if active.resources.is_some() {
                        Advance::Continue
                    } else {
                        Advance::BucketComplete
                    });
                };
                active.current_resource = Some(resource);
                active.resource_stage = VectorMaintenanceResourceStage::ExistingJobs;
                active.has_succeeded_intent_recovery = false;
            }
            if budget.text_build_only() {
                // Metadata builds only need active Catalog entries. Their committed
                // descriptors are the durable queue, including after a restart.
                let observed = active
                    .current_resource
                    .take()
                    .ok_or_else(|| TableCatalogStoreError::Invalid("missing text build resource".into()))?;
                active.resource_stage = VectorMaintenanceResourceStage::OrphanGc;
                let Some(head) = observed.head().filter(|head| *head.state() == TableCatalogEntryState::Active) else {
                    return Ok(Advance::Continue);
                };
                let Some(checkpoint) = self.text_build_checkpoint(head)? else {
                    return Ok(Advance::Continue);
                };
                let resource = VectorMaintenanceResourceV1::try_new(observed.resource(), observed.namespace(), observed.name())?;
                return Ok(Advance::Target(Box::new(VectorMaintenanceTarget::TextBuild { resource, checkpoint })));
            }
            if active.resource_stage == VectorMaintenanceResourceStage::Recovery
                && let Some(previous) = active.current_resource.as_ref()
                && previous.state() == VectorMaintenanceResourceState::Deleted
                && previous.maintenance().is_none()
            {
                // Enrollment replaces the delete intent while this cursor retains its earlier snapshot.
                // Reserve two lock acquisitions, one identity check, and at most three bounded reads.
                if !(0..6).all(|_| budget.try_start_call()) {
                    return Ok(Advance::Continue);
                }
                active.current_resource = Some(
                    catalog
                        .read_vector_maintenance_resource(previous.resource(), previous.namespace(), previous.name())
                        .await?,
                );
            }
            let observed = active
                .current_resource
                .as_ref()
                .ok_or_else(|| TableCatalogStoreError::Invalid("missing discovery resource".into()))?;
            let resource = VectorMaintenanceResourceV1::try_new(observed.resource(), observed.namespace(), observed.name())?;
            use VectorMaintenanceResourceStage as Stage;
            let target =
                match active.resource_stage {
                    Stage::ExistingJobs => {
                        let (jobs, next) = catalog
                            .list_vector_maintenance_jobs(observed.resource(), active.jobs.as_ref(), one, budget)
                            .await?
                            .into_parts();
                        active.jobs = next;
                        if active.jobs.is_none() {
                            active.resource_stage = Stage::Preparation;
                        }
                        match jobs.into_iter().next() {
                            Some(job) => {
                                if job.job().execution_identity() == &self.identity
                                    && *job.job().state() == VectorMaintenanceJobState::Succeeded
                                    && (*job.job().kind() == VectorMaintenanceKind::CreateRecovery
                                        || (*job.job().kind() == VectorMaintenanceKind::DeleteRecovery
                                            && job.job().input().source().as_ref().is_some_and(|source| {
                                                *source.kind() == VectorMaintenanceSourceKind::DeleteIntent
                                            })))
                                {
                                    active.has_succeeded_intent_recovery = true;
                                }
                                self.classify_existing_job(observed, resource, &job, budget.include_optimizations())?
                            }
                            None => None,
                        }
                    }
                    Stage::Preparation => {
                        let Some(target) = self.classify_preparation(observed, resource, budget).await? else {
                            return Ok(Advance::Continue);
                        };
                        active.resource_stage = Stage::Recovery;
                        target
                    }
                    Stage::Recovery => {
                        active.resource_stage = Stage::Retirements;
                        let kind = match observed.state() {
                            VectorMaintenanceResourceState::Pending if !active.has_succeeded_intent_recovery => {
                                Some((VectorMaintenanceKind::CreateRecovery, VectorMaintenanceSourceKind::CreateIntent))
                            }
                            VectorMaintenanceResourceState::Deleting => {
                                Some((VectorMaintenanceKind::DeleteRecovery, VectorMaintenanceSourceKind::DeleteIntent))
                            }
                            VectorMaintenanceResourceState::Deleted if !active.has_succeeded_intent_recovery => {
                                Some((VectorMaintenanceKind::DeleteRecovery, VectorMaintenanceSourceKind::DeleteIntent))
                            }
                            _ => None,
                        };
                        match (kind, observed.source_intent()) {
                            (Some((kind, source_kind)), Some(reference)) => Some(VectorMaintenanceTarget::PrepareRecovery {
                                resource,
                                kind,
                                expected_source: VectorMaintenanceSourceV1::try_new(source_kind, reference.into())?,
                            }),
                            _ => None,
                        }
                    }
                    Stage::Retirements => {
                        if observed.maintenance().is_none() {
                            active.resource_stage = if budget.include_optimizations() {
                                Stage::Ann
                            } else {
                                Stage::Gc
                            };
                            None
                        } else {
                            let (authorities, next) = catalog
                                .list_vector_retirement_authorities(
                                    observed.resource(),
                                    observed.namespace(),
                                    observed.name(),
                                    active.retirements.as_ref(),
                                    one,
                                    budget,
                                )
                                .await?
                                .into_parts();
                            active.retirements = next;
                            if active.retirements.is_none() {
                                active.resource_stage = if budget.include_optimizations() {
                                    Stage::Ann
                                } else {
                                    Stage::Gc
                                };
                            }
                            authorities
                                .into_iter()
                                .find(|authority| {
                                    authority.execution_identity() == &self.identity
                                        && *authority.state() != Some(VectorRetirementProgressState::Completed)
                                })
                                .map(|authority| {
                                    Ok(VectorMaintenanceTarget::PrepareRecovery {
                                        resource,
                                        kind: VectorMaintenanceKind::DeleteRecovery,
                                        expected_source: VectorMaintenanceSourceV1::try_new(
                                            VectorMaintenanceSourceKind::RetirementAuthorization,
                                            authority.authorization_ref().into(),
                                        )?,
                                    })
                                })
                                .transpose()?
                        }
                    }
                    Stage::Ann | Stage::Compaction => {
                        if !budget.include_optimizations() {
                            active.resource_stage = Stage::Gc;
                            None
                        } else {
                            let kind = if active.resource_stage == Stage::Ann {
                                VectorMaintenanceKind::AnnBuild
                            } else {
                                VectorMaintenanceKind::Compaction
                            };
                            active.resource_stage = if active.resource_stage == Stage::Ann {
                                Stage::Compaction
                            } else {
                                Stage::Gc
                            };
                            match observed
                                .head()
                                .filter(|head| *head.entry_version() == 4 && *head.state() == TableCatalogEntryState::Active)
                            {
                                Some(head) if self.text_build_checkpoint(head)?.is_some() => None,
                                Some(head) => {
                                    Some(VectorMaintenanceTarget::NewJob(Box::new(VectorMaintenanceSemanticSpec::try_new(
                                        resource,
                                        kind,
                                        VectorMaintenanceOrigin::Periodic,
                                        VectorMaintenanceInputV1::try_new(Some(head.clone()), None, None)?,
                                        self.identity.clone(),
                                        None,
                                        self.policy.clone(),
                                    )?)))
                                }
                                None => None,
                            }
                        }
                    }
                    Stage::Gc | Stage::OrphanGc => {
                        let kind = if active.resource_stage == Stage::Gc {
                            VectorMaintenanceKind::HistoryGc
                        } else {
                            VectorMaintenanceKind::OrphanGc
                        };
                        let allow_gc = if observed.maintenance().is_none() {
                            false
                        } else if observed.state() != VectorMaintenanceResourceState::Active {
                            let Some(has_objects) = self.resource_has_any_objects(observed.resource(), budget).await? else {
                                return Ok(Advance::Continue);
                            };
                            has_objects
                        } else if budget.include_optimizations() {
                            true
                        } else {
                            let Some(has_aged) = self.active_resource_has_aged_objects(observed, budget).await? else {
                                return Ok(Advance::Continue);
                            };
                            has_aged
                        };
                        let target = observed
                            .head()
                            .filter(|_| allow_gc && observed.maintenance().is_some())
                            .map(|head| VectorMaintenanceTarget::PrepareGc {
                                resource,
                                kind,
                                expected_head: Box::new(head.clone()),
                            });
                        if active.resource_stage == Stage::Gc {
                            active.resource_stage = Stage::OrphanGc;
                        } else {
                            active.current_resource = None;
                            active.jobs = None;
                            active.retirements = None;
                            active.has_succeeded_intent_recovery = false;
                            if target.is_none() && active.resources.is_none() {
                                return Ok(Advance::BucketComplete);
                            }
                        }
                        target
                    }
                };
            Ok(target
                .map(|target| Advance::Target(Box::new(target)))
                .unwrap_or(Advance::Continue))
        }
        .boxed()
    }
}

fn authorization_error(source: ApiError) -> TableCatalogStoreError {
    TableCatalogStoreError::Io {
        classification: CatalogIoErrorKind::Denied,
        context: "authorize Vector maintenance preparation",
        source: Box::new(source),
    }
}
