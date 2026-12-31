// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Exact Catalog input preparation performed before a persistent job is admitted.

use super::*;
use crate::app::object::ManagedMaintenancePreparationPurpose;
use crate::table_catalog::*;
use futures::{FutureExt as _, future::BoxFuture};
use std::collections::BTreeMap;
use std::num::{NonZeroU16, NonZeroUsize};

impl MaintenanceExecutor {
    pub(super) fn prepare_action(
        &self,
        catalog: Arc<Catalog>,
        action: VectorMaintenancePreparationAction,
        control: VectorMaintenanceControl,
    ) -> BoxFuture<'_, Result<(), VectorMaintenanceExecutionError>> {
        async move {
            control.check_admission()?;
            match action {
                VectorMaintenancePreparationAction::InspectRetirementRecovery {
                    resource,
                    job_id,
                    expected_revision,
                } => {
                    self.inspect_retirement_recovery(catalog, resource, job_id, expected_revision, control)
                        .await
                }
                VectorMaintenancePreparationAction::EnrollCurrent { expected, commit_id } => {
                    let guard = catalog.begin_vector_maintenance_enrollment(&expected).await?;
                    let (bound, adapter) = self
                        .preparation_adapter(
                            catalog,
                            guard.clone(),
                            uuid::Uuid::new_v4(),
                            ManagedMaintenancePreparationPurpose::Enroll,
                            control,
                        )
                        .await?;
                    bound
                        .enroll_vector_maintenance_with_guard(&expected, commit_id, &guard)
                        .await?;
                    drop(adapter);
                    Ok(())
                }
                VectorMaintenancePreparationAction::EnrollDeleted {
                    resource,
                    expected_intent,
                    update_id,
                } => {
                    catalog
                        .enroll_deleted_vector_maintenance(&resource, &expected_intent, update_id)
                        .await?;
                    Ok(())
                }
                VectorMaintenancePreparationAction::PrepareRecovery {
                    resource,
                    kind,
                    expected_source,
                } => {
                    let action = match kind {
                        VectorMaintenanceKind::CreateRecovery => S3VectorsAction::CreateIndexAction,
                        VectorMaintenanceKind::DeleteRecovery => S3VectorsAction::DeleteVectorsAction,
                        VectorMaintenanceKind::CommitRecovery => S3VectorsAction::PutVectorsAction,
                        _ => return Err(TableCatalogStoreError::Invalid("invalid recovery preparation kind".into()).into()),
                    };
                    self.source
                        .authorize_actions(&self.source.identity, &resource, &[action])
                        .await?;
                    let identity = resource.identity()?;
                    let snapshot = catalog
                        .read_vector_maintenance_resource(
                            &identity,
                            &Namespace::parse(resource.namespace()).map_err(maintenance_execution_error)?,
                            &CatalogName::parse(resource.name()).map_err(maintenance_execution_error)?,
                        )
                        .await?;
                    let expected = CatalogMetadataRef::try_from(expected_source.reference())?;
                    let create_intent = kind == VectorMaintenanceKind::CreateRecovery
                        && *expected_source.kind() == VectorMaintenanceSourceKind::CreateIntent;
                    let deleted_intent = kind == VectorMaintenanceKind::DeleteRecovery
                        && *expected_source.kind() == VectorMaintenanceSourceKind::DeleteIntent
                        && snapshot.state() == VectorMaintenanceResourceState::Deleted;
                    let source = if create_intent {
                        Self::copy_pending_create_source(catalog.as_ref(), &snapshot, &expected).await?
                    } else if deleted_intent {
                        let guard = catalog.begin_vector_maintenance_resource_operation(&snapshot).await?;
                        if snapshot.source_intent() != Some(&expected) {
                            return Err(TableCatalogStoreError::Conflict(
                                "delete recovery source changed before preparation".into(),
                            )
                            .into());
                        }
                        let source = catalog
                            .copy_vector_maintenance_source_with_operation_guard(&guard, &expected)
                            .await?;
                        guard.check_held()?;
                        source
                    } else {
                        catalog.copy_vector_maintenance_source(&identity, &expected).await?
                    };
                    if create_intent || deleted_intent {
                        let check_budget = VectorMaintenanceDiscoveryBudget::new(
                            control.stop_new_work.clone(),
                            control
                                .admission_deadline
                                .min(tokio::time::Instant::now() + std::time::Duration::from_secs(30)),
                            NonZeroUsize::new(64)
                                .ok_or_else(|| TableCatalogStoreError::Invalid("invalid discovery budget".into()))?,
                        );
                        let page_size = NonZeroU16::new(32)
                            .ok_or_else(|| TableCatalogStoreError::Invalid("invalid discovery limit".into()))?;
                        let mut cursor = None;
                        loop {
                            let (jobs, next) = catalog
                                .list_vector_maintenance_jobs(&identity, cursor.as_ref(), page_size, &check_budget)
                                .await?
                                .into_parts();
                            if jobs.iter().any(|existing| {
                                existing.job().execution_identity() == &self.source.identity
                                    && *existing.job().kind() == kind
                                    && existing
                                        .job()
                                        .input()
                                        .source()
                                        .as_ref()
                                        .is_some_and(|s| s.kind() == expected_source.kind())
                                    && matches!(
                                        existing.job().state(),
                                        VectorMaintenanceJobState::Succeeded
                                            | VectorMaintenanceJobState::Queued
                                            | VectorMaintenanceJobState::Running
                                            | VectorMaintenanceJobState::RetryScheduled
                                            | VectorMaintenanceJobState::RecoveryRequired
                                    )
                            }) {
                                return Ok(());
                            }
                            if next.is_none() || check_budget.stopped() {
                                break;
                            }
                            cursor = next;
                        }
                    }
                    let input = VectorMaintenanceInputV1::try_new(
                        snapshot.head().cloned(),
                        Some(VectorMaintenanceSourceV1::try_new(*expected_source.kind(), (&source).into())?),
                        None,
                    )?;
                    self.create_job(&catalog, resource, kind, VectorMaintenanceOrigin::Recovery, input)
                        .await
                }
                VectorMaintenancePreparationAction::PrepareGc {
                    resource,
                    kind,
                    expected_head,
                } => self.prepare_gc(catalog, resource, kind, *expected_head, control).await,
            }
        }
        .boxed()
    }

    pub(super) async fn copy_pending_create_source<B: TableCatalogObjectBackend>(
        catalog: &ObjectTableCatalogStore<B>,
        snapshot: &VectorMaintenanceResourceSnapshot,
        expected: &CatalogMetadataRef,
    ) -> TableCatalogStoreResult<CatalogMetadataRef> {
        let matches = |current: &VectorMaintenanceResourceSnapshot| {
            current.state() == VectorMaintenanceResourceState::Pending && current.source_intent() == Some(expected)
        };
        let changed = || TableCatalogStoreError::Conflict("create recovery source changed before preparation".into());
        if !matches(snapshot) {
            return Err(changed());
        }
        match catalog.copy_vector_maintenance_source(snapshot.resource(), expected).await {
            // The exact read is bounded by the discovered length. A concurrent
            // publication can grow the intent before the copy reads it.
            Err(error @ (TableCatalogStoreError::Invalid(_) | TableCatalogStoreError::NotFound(_))) => {
                match catalog
                    .read_vector_maintenance_resource(snapshot.resource(), snapshot.namespace(), snapshot.name())
                    .await
                {
                    Ok(current) if matches(&current) => Err(error),
                    Ok(_) | Err(TableCatalogStoreError::NotFound(_)) => Err(changed()),
                    Err(recheck) => Err(recheck),
                }
            }
            result => result,
        }
    }

    fn create_job<'a>(
        &'a self,
        catalog: &'a Catalog,
        resource: VectorMaintenanceResourceV1,
        kind: VectorMaintenanceKind,
        origin: VectorMaintenanceOrigin,
        input: VectorMaintenanceInputV1,
    ) -> BoxFuture<'a, Result<(), VectorMaintenanceExecutionError>> {
        async move {
            let semantic = VectorMaintenanceSemanticSpec::try_new(
                resource,
                kind,
                origin,
                input,
                self.source.identity.clone(),
                None,
                self.source.policy.clone(),
            )?;
            catalog
                .create_vector_maintenance_job(VectorMaintenanceJobSpec::from_semantic(semantic)?)
                .await?;
            Ok(())
        }
        .boxed()
    }

    fn prepare_gc(
        &self,
        catalog: Arc<Catalog>,
        resource: VectorMaintenanceResourceV1,
        kind: VectorMaintenanceKind,
        expected_head: VectorMaintenanceHeadV1,
        control: VectorMaintenanceControl,
    ) -> BoxFuture<'_, Result<(), VectorMaintenanceExecutionError>> {
        async move {
            if !matches!(kind, VectorMaintenanceKind::HistoryGc | VectorMaintenanceKind::OrphanGc) {
                return Err(TableCatalogStoreError::Invalid("invalid retirement preparation kind".into()).into());
            }
            let current_scan = self.source.gc_scan.lock().clone();
            let continuation = current_scan
                .as_ref()
                .filter(|scan| scan.resource == resource && scan.kind == kind)
                .cloned();
            self.source
                .authorize_actions(
                    &self.source.identity,
                    &resource,
                    &[S3VectorsAction::GetVectorsAction, S3VectorsAction::DeleteVectorsAction],
                )
                .await?;
            let identity = resource.identity()?;
            let snapshot = catalog
                .read_vector_maintenance_resource(
                    &identity,
                    &Namespace::parse(resource.namespace()).map_err(maintenance_execution_error)?,
                    &CatalogName::parse(resource.name()).map_err(maintenance_execution_error)?,
                )
                .await?;
            if snapshot.head() != Some(&expected_head) {
                return Err(TableCatalogStoreError::Conflict("GC input changed before preparation".into()).into());
            }
            let guard = catalog.begin_vector_maintenance_resource_operation(&snapshot).await?;
            let (bound, adapter) = self
                .preparation_adapter(
                    catalog.clone(),
                    guard.clone(),
                    uuid::Uuid::new_v4(),
                    ManagedMaintenancePreparationPurpose::GarbageCollectionPlanning,
                    control.clone(),
                )
                .await?;
            // Account for both exact references and map keys while constructing the bounded proof.
            let _proof_memory = control.reserve_memory(64 * 1024 * 1024)?;
            let reclaimed_failed_commits = bound.reclaim_expired_failed_vector_commit_logs_with_guard(&guard).await?;
            let bucket_committed_for_retirement = if snapshot.state() == VectorMaintenanceResourceState::Deleted
                && let Some(vector_bucket) = identity.vector_bucket()
            {
                crate::table_catalog::is_committed_pending_vector_bucket_retirement(&self.source.backend, vector_bucket).await?
            } else {
                false
            };

            let retention =
                if snapshot.state() == VectorMaintenanceResourceState::Active && kind == VectorMaintenanceKind::HistoryGc {
                    VectorHistoryRetentionV1::default_active_sliding_window()
                } else {
                    VectorHistoryRetentionV1::All
                };
            let budget = VectorMaintenanceDiscoveryBudget::new(
                control.stop_new_work.clone(),
                control
                    .admission_deadline
                    .min(tokio::time::Instant::now() + std::time::Duration::from_secs(30)),
                NonZeroUsize::new(64).ok_or_else(|| TableCatalogStoreError::Invalid("invalid discovery budget".into()))?,
            );
            let start_after = continuation
                .as_ref()
                .filter(|scan| scan.head == expected_head)
                .map(|scan| scan.next_key.as_str());
            let page = bound
                .list_vector_maintenance_object_candidates(
                    &guard,
                    start_after,
                    NonZeroU16::new(32).ok_or_else(|| TableCatalogStoreError::Invalid("invalid discovery limit".into()))?,
                    &budget,
                )
                .await?;
            // Building the full reference graph holds the bucket lifecycle read lock.
            // Only do that work if at least one object can pass the retention check.
            let has_candidate =
                page.has_retirement_candidate(&retention, OffsetDateTime::now_utc(), bucket_committed_for_retirement)?;
            let (mut objects, next_key) = page.into_parts();
            let finish_empty_page = |resource, expected_head, next_key| {
                self.save_gc_continuation(
                    current_scan.as_ref(),
                    continuation.as_ref(),
                    resource,
                    kind,
                    expected_head,
                    next_key,
                    &control,
                )?;
                if reclaimed_failed_commits > 0 && bucket_committed_for_retirement {
                    self.app.vector_bucket_directory_runtime().notify_bucket_retirement();
                }
                Ok(())
            };
            if !has_candidate {
                guard.check_held()?;
                if !objects.is_empty() {
                    control.check_admission()?;
                }
                return finish_empty_page(resource, expected_head, next_key);
            }
            let (history, expired_manifests) = bound
                .read_vector_gc_history_with_guard(&guard, &mut objects, &retention)
                .await?;
            if objects.is_empty() {
                return finish_empty_page(resource, expected_head, next_key);
            }
            let mut history_refs = BTreeMap::new();
            let mut protected_map = BTreeMap::new();
            let mut unresolved_refs = BTreeMap::new();
            let retained_evidence = if snapshot.state() == VectorMaintenanceResourceState::Deleted {
                bound.read_vector_deleted_retirement_evidence_with_guard(&guard).await?
            } else {
                None
            };
            if let Some(evidence) = retained_evidence {
                if evidence.retention() != &VectorHistoryRetentionV1::All {
                    return Err(TableCatalogStoreError::Conflict("retirement retention policy changed".into()).into());
                }
                // Earlier authorized batches may have removed these immutable files. The Catalog
                // revalidates their complete persisted proof against the same deletion transaction.
                for reference in evidence.history_refs() {
                    let reference = CatalogMetadataRef::try_from(reference)?;
                    history_refs.insert(reference.object_key().as_str().to_owned(), reference);
                }
                for reference in evidence.unresolved_refs() {
                    let reference = CatalogMetadataRef::try_from(reference)?;
                    unresolved_refs.insert(reference.object_key().as_str().to_owned(), reference);
                }
            } else {
                let candidates = bound.read_vector_maintenance_candidate_roots_with_guard(&guard).await?;
                if snapshot.state() == VectorMaintenanceResourceState::Active && kind == VectorMaintenanceKind::HistoryGc {
                    // Retire manifest roots first. OrphanGc can reclaim their files only after
                    // the catalog no longer exposes those roots and no other live snapshot needs them.
                    for version in &history {
                        let reference = version.metadata();
                        let key = reference.object_key().as_str();
                        if expired_manifests.contains(key) {
                            history_refs.insert(key.to_owned(), reference.clone());
                        } else {
                            protected_map.insert(key.to_owned(), reference.clone());
                        }
                    }
                } else if !history.is_empty() {
                    let references = adapter
                        .collect_history_references(history)
                        .await
                        .map_err(maintenance_execution_error)?;
                    let destination = if snapshot.state() == VectorMaintenanceResourceState::Active {
                        &mut protected_map
                    } else {
                        &mut history_refs
                    };
                    for reference in references {
                        destination.insert(reference.object_key().as_str().to_owned(), reference);
                    }
                }

                for version in &candidates {
                    for reference in adapter
                        .collect_candidate_references(version.metadata(), version.format_descriptor())
                        .await
                        .map_err(maintenance_execution_error)?
                    {
                        unresolved_refs.insert(reference.object_key().as_str().to_owned(), reference);
                    }
                }
            }
            let protected_refs = if snapshot.state() == VectorMaintenanceResourceState::Active {
                protected_map.values().map(CatalogMetadataRefRecordV1::from).collect()
            } else {
                Vec::new()
            };
            let mut targets = Vec::new();
            for (key, metadata) in objects {
                control.check_admission()?;
                if unresolved_refs.contains_key(key.as_str())
                    || (snapshot.state() == VectorMaintenanceResourceState::Active && protected_map.contains_key(key.as_str()))
                {
                    continue;
                }
                if kind == VectorMaintenanceKind::HistoryGc && !history_refs.contains_key(key.as_str()) {
                    continue;
                }
                if kind == VectorMaintenanceKind::OrphanGc && history_refs.contains_key(key.as_str()) {
                    continue;
                }
                if metadata.mod_time.is_none() || metadata.body_revision.is_none() {
                    continue;
                }
                let target = VectorRetirementTargetV1::from_object_metadata(&identity, key, &metadata)?;
                if crate::table_catalog::vector_retirement_target_is_old_enough_for_bucket(
                    &target,
                    retention.clone(),
                    OffsetDateTime::now_utc(),
                    bucket_committed_for_retirement,
                )? {
                    targets.push(target);
                }
            }
            if targets.is_empty() {
                return finish_empty_page(resource, expected_head, next_key);
            }
            let source = match snapshot.source_intent() {
                Some(reference) => Some(
                    bound
                        .copy_vector_maintenance_source_with_operation_guard(&guard, reference)
                        .await?,
                ),
                None => None,
            };
            let evidence = VectorRetirementEvidenceV1::try_new(
                resource.clone(),
                expected_head.clone(),
                source.as_ref().map(Into::into),
                history_refs.values().map(Into::into).collect(),
                protected_refs,
                unresolved_refs.values().map(Into::into).collect(),
                retention,
            )?;
            let prepared = bound.prepare_vector_retirement(&guard, evidence, targets).await?;
            let plan = prepared.plan_ref().clone();
            drop(prepared);
            drop(adapter);
            drop(guard);
            drop(bound);
            self.create_job(
                &catalog,
                resource.clone(),
                kind,
                VectorMaintenanceOrigin::Periodic,
                VectorMaintenanceInputV1::try_new(Some(expected_head.clone()), None, Some((&plan).into()))?,
            )
            .await?;
            self.save_gc_continuation(
                current_scan.as_ref(),
                continuation.as_ref(),
                resource,
                kind,
                expected_head,
                next_key,
                &control,
            )
        }
        .boxed()
    }

    #[allow(clippy::too_many_arguments)]
    fn save_gc_continuation(
        &self,
        observed_scan: Option<&Arc<source::GcContinuation>>,
        matching_previous: Option<&Arc<source::GcContinuation>>,
        resource: VectorMaintenanceResourceV1,
        kind: VectorMaintenanceKind,
        head: VectorMaintenanceHeadV1,
        next_key: Option<String>,
        control: &VectorMaintenanceControl,
    ) -> Result<(), VectorMaintenanceExecutionError> {
        let next = match next_key {
            Some(next_key) => {
                let size = serde_json::to_vec(&(&resource, kind, &head, &next_key))
                    .map_err(maintenance_execution_error)?
                    .len();
                let bytes = u64::try_from(
                    size.saturating_mul(2)
                        .saturating_add(std::mem::size_of::<source::GcContinuation>()),
                )
                .map_err(maintenance_execution_error)?;
                Some(Arc::new(source::GcContinuation {
                    resource,
                    kind,
                    head,
                    next_key,
                    _memory: control.reserve_memory(bytes)?,
                }))
            }
            None => None,
        };
        if matching_previous.is_some() {
            self.source.replace_gc_continuation(matching_previous, next);
        } else if next.is_some() {
            self.source.replace_gc_continuation(observed_scan, next);
        }
        Ok(())
    }
}
