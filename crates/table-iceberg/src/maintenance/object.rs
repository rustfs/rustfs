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

use crate::store::TableCommitLockPublication;
use crate::store::object::{
    TABLE_REGISTRATION_READ_CONCURRENCY, ensure_table_maintenance_publication_held, table_maintenance_mutation_fence,
    validate_namespace_entry_object, validate_table_bucket_entry_object, validate_table_entry_object,
    validate_table_maintenance_report_owner,
};
use crate::*;
use futures::future::BoxFuture;

pub trait IcebergTableMaintenanceExt<B: TableCatalogObjectBackend> {
    /// Drains one bounded batch with caller-supplied authorization and limits.
    ///
    /// # Errors
    /// Propagates catalog storage and validation errors.
    fn drain_table_metadata_cleanup_backlog_batch_with_budget_and_authorizer<'a>(
        &'a self,
        table_bucket: &'a str,
        namespace: &'a str,
        table: &'a str,
        budget: PostCommitMetadataCleanupBudget,
        authorizer: &'a dyn PostCommitMetadataCleanupAuthorizer,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableMetadataCleanupBacklogDrainResult>>;

    /// Drains one bounded batch using the supplied clock to determine retry eligibility.
    ///
    /// # Errors
    /// Propagates catalog storage and validation errors.
    fn drain_table_metadata_cleanup_backlog_batch_with_budget_and_authorizer_at<'a>(
        &'a self,
        table_bucket: &'a str,
        namespace: &'a str,
        table: &'a str,
        budget: PostCommitMetadataCleanupBudget,
        authorizer: &'a dyn PostCommitMetadataCleanupAuthorizer,
        now: OffsetDateTime,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableMetadataCleanupBacklogDrainResult>>;

    /// Drains one bounded batch using maintenance authority. Unchecked handoffs
    /// require deletion to be enabled and the worker to be unpaused.
    ///
    /// # Errors
    /// Propagates catalog storage and validation errors.
    fn drain_table_metadata_cleanup_backlog_batch<'a>(
        &'a self,
        table_bucket: &'a str,
        namespace: &'a str,
        table: &'a str,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableMetadataCleanupBacklogDrainResult>>;

    /// Reads the durable metadata cleanup record for a table.
    ///
    /// # Errors
    /// Propagates catalog storage and validation errors.
    fn get_table_metadata_cleanup_backlog<'a>(
        &'a self,
        table_bucket: &'a str,
        namespace: &'a str,
        table: &'a str,
    ) -> BoxFuture<'a, TableCatalogStoreResult<Option<TableMetadataCleanupBacklog>>>;

    fn plan_table_snapshot_expiration<'a>(
        &'a self,
        table_bucket: &'a str,
        namespace: &'a str,
        table: &'a str,
        config: TableSnapshotExpirationConfig,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableSnapshotExpirationReport>>;

    fn plan_table_snapshot_expiration_with_backend<'a, P>(
        &'a self,
        metadata_backend: &'a P,
        table_bucket: &'a str,
        namespace: &'a str,
        table: &'a str,
        config: TableSnapshotExpirationConfig,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableSnapshotExpirationReport>>
    where
        P: TableCatalogObjectBackend;

    fn plan_table_snapshot_expiration_for_entry_with_backend<'a, P>(
        &'a self,
        metadata_backend: &'a P,
        entry: &'a TableEntry,
        config: TableSnapshotExpirationConfig,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableSnapshotExpirationReport>>
    where
        P: TableCatalogObjectBackend;

    fn plan_table_compaction<'a>(
        &'a self,
        table_bucket: &'a str,
        namespace: &'a str,
        table: &'a str,
        config: TableCompactionPlanningConfig,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableCompactionPlanningReport>>;

    fn plan_table_compaction_for_entry<'a>(
        &'a self,
        entry: &'a TableEntry,
        config: TableCompactionPlanningConfig,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableCompactionPlanningReport>>;

    fn export_table_catalog_entry<'a>(
        &'a self,
        table_bucket: &'a str,
        namespace: &'a str,
        table: &'a str,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableCatalogExport>>;

    fn table_catalog_export_with_recovery<'a>(
        &'a self,
        table_bucket: &'a str,
        namespace: &'a str,
        table: &'a str,
    ) -> BoxFuture<'a, TableCatalogStoreResult<(TableCatalogExport, TableCommitRecoveryReport)>>;

    fn diagnose_table_catalog<'a>(
        &'a self,
        table_bucket: &'a str,
        namespace: &'a str,
        table: &'a str,
        retain_recent_metadata_files: usize,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableCatalogDiagnosticsReport>>;

    fn ensure_exclusive_maintenance_roots<'a>(
        &'a self,
        entry: &'a TableEntry,
        locked_table_entry: Option<&'a str>,
    ) -> BoxFuture<'a, TableCatalogStoreResult<()>>;

    fn plan_table_metadata_maintenance<'a>(
        &'a self,
        table_bucket: &'a str,
        namespace: &'a str,
        table: &'a str,
        retain_recent_metadata_files: usize,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableMetadataMaintenanceReport>>;

    fn ensure_exclusive_metadata_cleanup_scope<'a>(
        &'a self,
        entry: &'a TableEntry,
        publication_fenced: bool,
    ) -> BoxFuture<'a, TableCatalogStoreResult<()>>;

    fn plan_table_metadata_maintenance_for_entry<'a>(
        &'a self,
        entry: &'a TableEntry,
        retain_recent_metadata_files: usize,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableMetadataMaintenanceReport>>;

    #[cfg(test)]
    fn delete_table_metadata_maintenance_candidates<'a>(
        &'a self,
        table_bucket: &'a str,
        namespace: &'a str,
        table: &'a str,
        retain_recent_metadata_files: usize,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableMetadataMaintenanceReport>>;

    #[cfg(test)]
    fn run_table_metadata_maintenance<'a>(
        &'a self,
        table_bucket: &'a str,
        namespace: &'a str,
        table: &'a str,
        delete: bool,
        worker_id: Option<String>,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableMetadataMaintenanceReport>>;

    fn run_table_metadata_maintenance_with_retention<'a>(
        &'a self,
        table_bucket: &'a str,
        namespace: &'a str,
        table: &'a str,
        delete: bool,
        worker_id: Option<String>,
        retain_recent_metadata_files: usize,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableMetadataMaintenanceReport>>;

    fn run_table_metadata_maintenance_with_config<'a>(
        &'a self,
        table_bucket: &'a str,
        namespace: &'a str,
        table: &'a str,
        delete: bool,
        worker_id: Option<String>,
        effective: TableMaintenanceEffectiveConfig,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableMetadataMaintenanceReport>>;

    fn finish_table_metadata_maintenance_run<'a>(
        &'a self,
        table_bucket: &'a str,
        namespace: &'a str,
        table: &'a str,
        publication: &'a TableCommitLockPublication<'a, B>,
        effective: &'a TableMaintenanceEffectiveConfig,
        report: TableMetadataMaintenanceReport,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableMetadataMaintenanceReport>>;

    fn finish_table_metadata_maintenance_run_for_entry_with_optional_publication<'a>(
        &'a self,
        entry: &'a TableEntry,
        delete: bool,
        effective: &'a TableMaintenanceEffectiveConfig,
        report: TableMetadataMaintenanceReport,
        publication: Option<&'a (dyn TableCommitPublication + Sync)>,
        preserve_candidates: bool,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableMetadataMaintenanceReport>>;

    #[cfg(any(test, feature = "test-support"))]
    fn delete_table_metadata_maintenance_report<'a>(
        &'a self,
        table_bucket: &'a str,
        namespace: &'a str,
        table: &'a str,
        report: TableMetadataMaintenanceReport,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableMetadataMaintenanceReport>>;

    fn delete_table_metadata_maintenance_report_with_bucket_permit<'a>(
        &'a self,
        table_bucket: &'a str,
        namespace: &'a str,
        table: &'a str,
        report: TableMetadataMaintenanceReport,
        publication: &'a TableCommitLockPublication<'a, B>,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableMetadataMaintenanceReport>>;

    fn delete_table_metadata_maintenance_report_for_entry_with_publication<'a>(
        &'a self,
        entry: &'a TableEntry,
        report: TableMetadataMaintenanceReport,
        publication: Option<&'a (dyn TableCommitPublication + Sync)>,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableMetadataMaintenanceReport>>;

    fn run_table_maintenance_scheduler_once<'a>(
        &'a self,
        table_bucket: &'a str,
        namespace: &'a str,
        table: &'a str,
        scheduler_id: String,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableMaintenanceSchedulerRunResult>>;

    fn run_table_maintenance_scheduler_once_at<'a>(
        &'a self,
        table_bucket: &'a str,
        namespace: &'a str,
        table: &'a str,
        scheduler_id: String,
        now: OffsetDateTime,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableMaintenanceSchedulerRunResult>>;

    fn run_table_maintenance_scheduler_once_with_guard_at<'a>(
        &'a self,
        table_bucket: &'a str,
        namespace: &'a str,
        table: &'a str,
        scheduler_id: String,
        now: OffsetDateTime,
        periodic_guard: Option<&'a PeriodicTableMaintenanceQueueGuard<'a>>,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableMaintenanceSchedulerRunResult>>;

    fn run_table_metadata_maintenance_worker_once_conditionally<'a>(
        &'a self,
        table_bucket: &'a str,
        namespace: &'a str,
        table: &'a str,
        worker_id: String,
        condition: &'a TableMaintenanceWorkerCondition,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableMetadataMaintenanceReport>>;

    fn run_table_metadata_maintenance_worker_once_conditionally_with_clock<'a>(
        &'a self,
        table_bucket: &'a str,
        namespace: &'a str,
        table: &'a str,
        worker_id: String,
        condition: &'a TableMaintenanceWorkerCondition,
        clock: impl FnOnce() -> OffsetDateTime + Send + 'a,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableMetadataMaintenanceReport>>;

    fn run_conditional_table_maintenance_worker_for_entry<'a>(
        &'a self,
        entry: &'a TableEntry,
        worker_id: String,
        condition: &'a TableMaintenanceWorkerCondition,
        clock: impl FnOnce() -> OffsetDateTime + Send + 'a,
        publication: &'a (dyn TableCommitPublication + Sync),
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableMetadataMaintenanceReport>>;

    fn run_table_metadata_maintenance_worker_once<'a>(
        &'a self,
        table_bucket: &'a str,
        namespace: &'a str,
        table: &'a str,
        worker_id: String,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableMetadataMaintenanceReport>>;

    fn run_table_metadata_maintenance_worker_once_at<'a>(
        &'a self,
        table_bucket: &'a str,
        namespace: &'a str,
        table: &'a str,
        worker_id: String,
        now: OffsetDateTime,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableMetadataMaintenanceReport>>;
}

impl<B: TableCatalogObjectBackend> IcebergTableMaintenanceExt<B> for ObjectTableCatalogStore<B> {
    fn drain_table_metadata_cleanup_backlog_batch_with_budget_and_authorizer<'a>(
        &'a self,
        table_bucket: &'a str,
        namespace: &'a str,
        table: &'a str,
        budget: PostCommitMetadataCleanupBudget,
        authorizer: &'a dyn PostCommitMetadataCleanupAuthorizer,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableMetadataCleanupBacklogDrainResult>> {
        Box::pin(super::post_commit_cleanup::drain_backlog(
            self,
            table_bucket,
            namespace,
            table,
            budget,
            authorizer,
        ))
    }

    fn drain_table_metadata_cleanup_backlog_batch_with_budget_and_authorizer_at<'a>(
        &'a self,
        table_bucket: &'a str,
        namespace: &'a str,
        table: &'a str,
        budget: PostCommitMetadataCleanupBudget,
        authorizer: &'a dyn PostCommitMetadataCleanupAuthorizer,
        now: OffsetDateTime,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableMetadataCleanupBacklogDrainResult>> {
        Box::pin(super::post_commit_cleanup::drain_backlog_at(
            self,
            table_bucket,
            namespace,
            table,
            budget,
            authorizer,
            now,
        ))
    }

    fn drain_table_metadata_cleanup_backlog_batch<'a>(
        &'a self,
        table_bucket: &'a str,
        namespace: &'a str,
        table: &'a str,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableMetadataCleanupBacklogDrainResult>> {
        self.drain_table_metadata_cleanup_backlog_batch_with_budget_and_authorizer(
            table_bucket,
            namespace,
            table,
            PostCommitMetadataCleanupBudget::MAINTENANCE,
            &PreauthorizedMetadataCleanupAuthorizer,
        )
    }

    fn get_table_metadata_cleanup_backlog<'a>(
        &'a self,
        table_bucket: &'a str,
        namespace: &'a str,
        table: &'a str,
    ) -> BoxFuture<'a, TableCatalogStoreResult<Option<TableMetadataCleanupBacklog>>> {
        Box::pin(super::post_commit_cleanup::get_backlog(self, table_bucket, namespace, table))
    }

    fn plan_table_snapshot_expiration<'a>(
        &'a self,
        table_bucket: &'a str,
        namespace: &'a str,
        table: &'a str,
        config: TableSnapshotExpirationConfig,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableSnapshotExpirationReport>> {
        self.plan_table_snapshot_expiration_with_backend(&self.backend, table_bucket, namespace, table, config)
    }

    fn plan_table_snapshot_expiration_with_backend<'a, P>(
        &'a self,
        metadata_backend: &'a P,
        table_bucket: &'a str,
        namespace: &'a str,
        table: &'a str,
        config: TableSnapshotExpirationConfig,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableSnapshotExpirationReport>>
    where
        P: TableCatalogObjectBackend,
    {
        Box::pin(async move {
            self.with_table_maintenance_read(table_bucket, async move {
                validate_table_snapshot_expiration_config(&config)?;
                let namespace = parse_namespace_for_store(namespace)?;
                let table = parse_table_for_store(table)?;
                let Some((entry, _)) = self.read_table_with_etag(table_bucket, &namespace, &table).await? else {
                    return Err(TableCatalogStoreError::NotFound(format!(
                        "table {}/{}/{}",
                        table_bucket,
                        namespace.public_name(),
                        table.as_str()
                    )));
                };
                if !is_valid_table_metadata_location(&namespace, &table, &entry.metadata_location) {
                    return Err(TableCatalogStoreError::Invalid(
                        "current metadata location must be inside the table metadata directory".to_string(),
                    ));
                }

                self.plan_table_snapshot_expiration_for_entry_with_backend(metadata_backend, &entry, config)
                    .await
            })
            .await
        })
    }

    fn plan_table_snapshot_expiration_for_entry_with_backend<'a, P>(
        &'a self,
        metadata_backend: &'a P,
        entry: &'a TableEntry,
        config: TableSnapshotExpirationConfig,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableSnapshotExpirationReport>>
    where
        P: TableCatalogObjectBackend,
    {
        Box::pin(async move {
            validate_table_snapshot_expiration_config(&config)?;
            let namespace = parse_namespace_for_store(&entry.namespace)?;
            let table = parse_table_for_store(&entry.table)?;
            if !is_valid_table_metadata_location_for_entry(entry, &entry.metadata_location) {
                return Err(TableCatalogStoreError::Invalid(
                    "current metadata location must be inside the table metadata directory".to_string(),
                ));
            }

            let Some(current_metadata) =
                read_table_metadata_value(metadata_backend, &entry.table_bucket, &entry.metadata_location).await?
            else {
                return Err(TableCatalogStoreError::NotFound(format!(
                    "current metadata object {}",
                    entry.metadata_location
                )));
            };

            Ok(table_snapshot_expiration_report(
                &entry.table_bucket,
                &namespace,
                &table,
                entry,
                &current_metadata,
                config,
                OffsetDateTime::now_utc(),
            ))
        })
    }

    fn plan_table_compaction<'a>(
        &'a self,
        table_bucket: &'a str,
        namespace: &'a str,
        table: &'a str,
        config: TableCompactionPlanningConfig,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableCompactionPlanningReport>> {
        Box::pin(async move {
            self.with_table_maintenance_read(table_bucket, async move {
                validate_table_compaction_planning_config(&config)?;
                let namespace = parse_namespace_for_store(namespace)?;
                let table = parse_table_for_store(table)?;
                let Some((entry, _)) = self.read_table_with_etag(table_bucket, &namespace, &table).await? else {
                    return Err(TableCatalogStoreError::NotFound(format!(
                        "table {}/{}/{}",
                        table_bucket,
                        namespace.public_name(),
                        table.as_str()
                    )));
                };
                if !is_valid_table_metadata_location(&namespace, &table, &entry.metadata_location) {
                    return Err(TableCatalogStoreError::Invalid(
                        "current metadata location must be inside the table metadata directory".to_string(),
                    ));
                }

                self.plan_table_compaction_for_entry(&entry, config).await
            })
            .await
        })
    }

    fn plan_table_compaction_for_entry<'a>(
        &'a self,
        entry: &'a TableEntry,
        config: TableCompactionPlanningConfig,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableCompactionPlanningReport>> {
        Box::pin(async move {
            validate_table_compaction_planning_config(&config)?;
            let namespace = parse_namespace_for_store(&entry.namespace)?;
            let table = parse_table_for_store(&entry.table)?;
            if !is_valid_table_metadata_location_for_entry(entry, &entry.metadata_location) {
                return Err(TableCatalogStoreError::Invalid(
                    "current metadata location must be inside the table metadata directory".to_string(),
                ));
            }

            let Some(current_metadata) =
                read_table_metadata_value(&self.backend, &entry.table_bucket, &entry.metadata_location).await?
            else {
                return Err(TableCatalogStoreError::NotFound(format!(
                    "current metadata object {}",
                    entry.metadata_location
                )));
            };

            table_compaction_planning_report(
                &self.backend,
                &entry.table_bucket,
                &namespace,
                &table,
                entry,
                &current_metadata,
                config,
            )
            .await
        })
    }

    fn export_table_catalog_entry<'a>(
        &'a self,
        table_bucket: &'a str,
        namespace: &'a str,
        table: &'a str,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableCatalogExport>> {
        Box::pin(async move {
            self.with_catalog_restore_read(table_bucket, async move {
                self.table_catalog_export_with_recovery(table_bucket, namespace, table)
                    .await
                    .map(|(catalog, _)| catalog)
            })
            .await
        })
    }

    fn table_catalog_export_with_recovery<'a>(
        &'a self,
        table_bucket: &'a str,
        namespace: &'a str,
        table: &'a str,
    ) -> BoxFuture<'a, TableCatalogStoreResult<(TableCatalogExport, TableCommitRecoveryReport)>> {
        Box::pin(async move {
            let namespace = parse_namespace_for_store(namespace)?;
            let table = parse_table_for_store(table)?;

            let table_bucket_path = self.paths.table_bucket_entry_path(table_bucket);
            let Some((table_bucket_entry, _)) = self
                .read_entry::<TableBucketEntry>(self.catalog_bucket(), &table_bucket_path)
                .await?
            else {
                return Err(TableCatalogStoreError::NotFound(format!("table bucket {table_bucket}")));
            };
            validate_table_bucket_entry_object(&self.paths, &table_bucket_path, &table_bucket_entry)?;
            let namespace_path = self.paths.namespace_entry_path(table_bucket, &namespace);
            let Some((namespace_entry, _)) = self
                .read_entry::<NamespaceEntry>(self.catalog_bucket(), &namespace_path)
                .await?
            else {
                return Err(TableCatalogStoreError::NotFound(format!(
                    "namespace {}/{}",
                    table_bucket,
                    namespace.public_name()
                )));
            };
            validate_namespace_entry_object(&self.paths, &namespace_path, &namespace_entry)?;
            let Some((table_entry, _)) = self.read_table_with_etag(table_bucket, &namespace, &table).await? else {
                return Err(TableCatalogStoreError::NotFound(format!(
                    "table {}/{}/{}",
                    table_bucket,
                    namespace.public_name(),
                    table.as_str()
                )));
            };
            let commit_recovery = self.table_commit_recovery_report_for_entry(&table_entry, 0).await?;
            let backing_manifest =
                table_catalog_backing_manifest(&self.paths, &namespace, &table, &table_entry, &commit_recovery);

            Ok((
                TableCatalogExport {
                    table_bucket: table_bucket_entry,
                    namespace: namespace_entry,
                    table: table_entry,
                    backing_manifest,
                },
                commit_recovery,
            ))
        })
    }

    fn diagnose_table_catalog<'a>(
        &'a self,
        table_bucket: &'a str,
        namespace: &'a str,
        table: &'a str,
        retain_recent_metadata_files: usize,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableCatalogDiagnosticsReport>> {
        Box::pin(async move {
            self.with_catalog_restore_read(table_bucket, async move {
                let (catalog, commit_recovery) = self
                    .table_catalog_export_with_recovery(table_bucket, namespace, table)
                    .await?;
                diagnose_table_catalog_from_export(&self.backend, catalog, commit_recovery, retain_recent_metadata_files).await
            })
            .await
        })
    }

    fn ensure_exclusive_maintenance_roots<'a>(
        &'a self,
        entry: &'a TableEntry,
        locked_table_entry: Option<&'a str>,
    ) -> BoxFuture<'a, TableCatalogStoreResult<()>> {
        Box::pin(async move {
            let roots = maintenance_cleanup_roots(entry)?;
            for other in self
                .list_all_table_entries_with_limit(
                    &entry.table_bucket,
                    None,
                    locked_table_entry,
                    TABLE_REGISTRATION_READ_CONCURRENCY,
                )
                .await?
            {
                if other.state == TableCatalogEntryState::Deleted
                    || (other.namespace == entry.namespace && other.table == entry.table && other.table_id == entry.table_id)
                {
                    continue;
                }
                let other_roots = maintenance_cleanup_roots(&other)?;
                if roots.iter().any(|root| {
                    other_roots
                        .iter()
                        .any(|other_root| warehouse_object_prefixes_overlap(root, other_root))
                }) {
                    return Err(TableCatalogStoreError::Conflict(
                        "table maintenance requires exclusive metadata and warehouse roots".to_string(),
                    ));
                }
            }
            Ok(())
        })
    }

    fn plan_table_metadata_maintenance<'a>(
        &'a self,
        table_bucket: &'a str,
        namespace: &'a str,
        table: &'a str,
        retain_recent_metadata_files: usize,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableMetadataMaintenanceReport>> {
        Box::pin(async move {
            self.with_table_maintenance_read(table_bucket, async move {
                let namespace = parse_namespace_for_store(namespace)?;
                let table = parse_table_for_store(table)?;
                let Some((entry, _)) = self.read_table_with_etag(table_bucket, &namespace, &table).await? else {
                    return Err(TableCatalogStoreError::NotFound(format!(
                        "table {}/{}/{}",
                        table_bucket,
                        namespace.public_name(),
                        table.as_str()
                    )));
                };
                self.plan_table_metadata_maintenance_for_entry(&entry, retain_recent_metadata_files)
                    .await
            })
            .await
        })
    }

    fn ensure_exclusive_metadata_cleanup_scope<'a>(
        &'a self,
        entry: &'a TableEntry,
        publication_fenced: bool,
    ) -> BoxFuture<'a, TableCatalogStoreResult<()>> {
        Box::pin(async move {
            let roots = maintenance_cleanup_roots(entry)?;
            let owners = if publication_fenced {
                // Cleanup already holds the bucket publication permit. Every table
                // entry mutation needs its write side, so these entries are stable.
                // Acquiring other entry locks while holding this table's write lock
                // would deadlock two concurrent cleanups in opposite scan order.
                let objects = self
                    .list_table_entry_objects_for_data_plane_scan(
                        &entry.table_bucket,
                        TABLE_DATA_PLANE_INDEX_MISS_SCAN_MAX_CATALOG_OBJECTS,
                    )
                    .await?;
                let mut owners = Vec::with_capacity(objects.len());
                for object in objects {
                    let Some((owner, _)) = self.read_entry_unlocked::<TableEntry>(self.catalog_bucket(), &object).await? else {
                        return Err(TableCatalogStoreError::Conflict(
                            "metadata ownership entry disappeared during the publication-fenced scan".to_string(),
                        ));
                    };
                    validate_table_entry_object(&self.paths, &object, &owner)?;
                    owners.push(owner);
                }
                owners
            } else {
                self.list_all_table_entries_with_limit(
                    &entry.table_bucket,
                    Some(TABLE_DATA_PLANE_INDEX_MISS_SCAN_MAX_CATALOG_OBJECTS),
                    None,
                    1,
                )
                .await?
            };
            for owner in owners {
                if owner.state == TableCatalogEntryState::Deleted
                    || (owner.namespace == entry.namespace && owner.table == entry.table && owner.table_id == entry.table_id)
                {
                    continue;
                }
                let other_roots = maintenance_cleanup_roots(&owner)?;
                if roots.iter().any(|root| {
                    other_roots
                        .iter()
                        .any(|other_root| warehouse_object_prefixes_overlap(root, other_root))
                }) {
                    return Err(TableCatalogStoreError::Conflict(
                        "table maintenance requires exclusive metadata and warehouse roots".to_string(),
                    ));
                }
            }
            Ok(())
        })
    }

    fn plan_table_metadata_maintenance_for_entry<'a>(
        &'a self,
        entry: &'a TableEntry,
        retain_recent_metadata_files: usize,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableMetadataMaintenanceReport>> {
        Box::pin(async move {
            let table_bucket = &entry.table_bucket;
            let namespace = parse_namespace_for_store(&entry.namespace)?;
            let table = parse_table_for_store(&entry.table)?;
            let is_valid_location = |location: &str| is_valid_table_metadata_location_for_entry(entry, location);
            if !is_valid_location(&entry.metadata_location) {
                return Err(TableCatalogStoreError::Invalid(
                    "current metadata location must be inside the table metadata directory".to_string(),
                ));
            }

            self.ensure_exclusive_metadata_cleanup_scope(entry, false).await?;
            let current_object =
                table_catalog_object_key_from_location(table_bucket, &entry.metadata_location).ok_or_else(|| {
                    TableCatalogStoreError::Invalid("current metadata location is not a same-bucket object".to_string())
                })?;
            let Some(current_metadata) = read_table_metadata_value(&self.backend, table_bucket, &current_object).await? else {
                return Err(TableCatalogStoreError::NotFound(format!(
                    "current metadata object {}",
                    entry.metadata_location
                )));
            };

            let mut retained = BTreeSet::new();
            let mut maintenance_reasons = BTreeMap::<String, BTreeSet<TableMetadataMaintenanceReason>>::new();
            for metadata_location in metadata_log_locations_matching(&current_metadata, table_bucket, is_valid_location) {
                retained.insert(metadata_location.clone());
                insert_metadata_maintenance_reason(
                    &mut maintenance_reasons,
                    metadata_location,
                    TableMetadataMaintenanceReason::MetadataLog,
                );
            }
            retained.insert(current_object.clone());
            insert_metadata_maintenance_reason(
                &mut maintenance_reasons,
                current_object.clone(),
                TableMetadataMaintenanceReason::CurrentMetadata,
            );

            let mut metadata_locations = Vec::new();
            let metadata_dir = table_metadata_dir_path_for_entry(entry)?;
            let metadata_prefix = format!("{metadata_dir}/");
            for object in self.backend.list_objects(table_bucket, &metadata_prefix).await? {
                if is_valid_location(&object) {
                    metadata_locations.push(object);
                }
            }
            metadata_locations.sort();
            metadata_locations.dedup();
            let planned_metadata_file_count = metadata_locations.len();

            for metadata_location in metadata_locations.iter().rev().take(retain_recent_metadata_files) {
                retained.insert(metadata_location.clone());
                if metadata_location != &current_object {
                    insert_metadata_maintenance_reason(
                        &mut maintenance_reasons,
                        metadata_location.clone(),
                        TableMetadataMaintenanceReason::RecentMetadata,
                    );
                }
            }
            let protected_refs = metadata_locations_for_protected_snapshot_refs_matching(
                &self.backend,
                table_bucket,
                &current_metadata,
                &metadata_locations,
                is_valid_location,
            )
            .await?;
            for metadata_location in protected_refs {
                retained.insert(metadata_location.clone());
                insert_metadata_maintenance_reason(
                    &mut maintenance_reasons,
                    metadata_location,
                    TableMetadataMaintenanceReason::ProtectedSnapshotRef,
                );
            }

            let cleanup_candidate_locations = metadata_locations
                .iter()
                .filter(|metadata_location| !retained.contains(metadata_location.as_str()))
                .cloned()
                .collect::<Vec<_>>();

            let now = OffsetDateTime::now_utc();
            let mut deletable_metadata_locations = Vec::new();
            for metadata_location in &cleanup_candidate_locations {
                insert_metadata_maintenance_reason(
                    &mut maintenance_reasons,
                    metadata_location.clone(),
                    TableMetadataMaintenanceReason::NoCurrentReachability,
                );
                let Some(candidate_object) = self.backend.object_metadata(table_bucket, metadata_location).await? else {
                    insert_metadata_maintenance_reason(
                        &mut maintenance_reasons,
                        metadata_location.clone(),
                        TableMetadataMaintenanceReason::SafetyWindowPending,
                    );
                    continue;
                };
                if metadata_candidate_is_past_safety_window(candidate_object.mod_time, now) {
                    deletable_metadata_locations.push(metadata_location.clone());
                    insert_metadata_maintenance_reason(
                        &mut maintenance_reasons,
                        metadata_location.clone(),
                        TableMetadataMaintenanceReason::SafetyWindowSatisfied,
                    );
                } else {
                    insert_metadata_maintenance_reason(
                        &mut maintenance_reasons,
                        metadata_location.clone(),
                        TableMetadataMaintenanceReason::SafetyWindowPending,
                    );
                }
            }
            let warehouse_object_prefix = table_warehouse_object_prefix(entry).ok();
            let current_metadata_location = entry.metadata_location.clone();
            let retained_metadata_locations = retained.into_iter().collect::<Vec<_>>();
            let object_reports = metadata_maintenance_object_reports(maintenance_reasons);
            let referenced_object_reports = metadata_maintenance_referenced_object_reports_for_entry(
                &self.backend,
                entry,
                warehouse_object_prefix.as_deref(),
                &current_metadata,
                &retained_metadata_locations,
            )
            .await?;
            let reachability_graph =
                metadata_maintenance_reachability_graph_report(planned_metadata_file_count, &referenced_object_reports);
            let (
                planned_object_file_count,
                cleanup_object_candidate_locations,
                deletable_object_locations,
                object_cleanup_reports,
            ) = metadata_maintenance_object_cleanup_reports_for_entry(
                &self.backend,
                entry,
                warehouse_object_prefix.as_deref(),
                &referenced_object_reports,
                now,
            )
            .await?;

            let mut report = table_maintenance_report_with_recommended_actions(TableMetadataMaintenanceReport {
                job: TableMetadataMaintenanceJob {
                    job_id: Uuid::new_v4().to_string(),
                    table_bucket: table_bucket.to_string(),
                    namespace: namespace.public_name(),
                    table: table.as_str().to_string(),
                    table_id: entry.table_id.clone(),
                    operation: TableMetadataMaintenanceOperation::DryRun,
                    status: TableMetadataMaintenanceJobStatus::Successful,
                    failure_reason: None,
                    recommended_actions: Vec::new(),
                    config_source: TableMaintenanceConfigSource::Default,
                    scheduler_id: None,
                    scheduler_lease_id: String::new(),
                    scheduled_at: None,
                    worker_id: None,
                    lease_id: String::new(),
                    attempt: 0,
                    max_retry_attempts: 0,
                    next_retry_after: None,
                    quarantine_enabled: false,
                    quarantine_retention_seconds: 0,
                    heartbeat_at: None,
                    started_at: None,
                    finished_at: None,
                    current_metadata_location: current_metadata_location.clone(),
                    current_generation: entry.generation,
                    retain_recent_metadata_files,
                    safety_window_seconds: TABLE_METADATA_CLEANUP_SAFETY_WINDOW_SECONDS,
                    cleanup_watermark_unix_seconds: (now - Duration::seconds(TABLE_METADATA_CLEANUP_SAFETY_WINDOW_SECONDS))
                        .unix_timestamp(),
                    planned_metadata_file_count,
                    retained_metadata_file_count: retained_metadata_locations.len(),
                    cleanup_candidate_count: cleanup_candidate_locations.len(),
                    deletable_metadata_file_count: deletable_metadata_locations.len(),
                    deleted_metadata_file_count: 0,
                    planned_object_file_count,
                    cleanup_candidate_object_count: cleanup_object_candidate_locations.len(),
                    deletable_object_count: deletable_object_locations.len(),
                    deleted_object_count: 0,
                    quarantined_object_count: 0,
                },
                current_metadata_location,
                retained_metadata_locations,
                cleanup_candidate_locations,
                deletable_metadata_locations,
                cleanup_object_candidate_locations,
                deletable_object_locations,
                object_reports,
                object_cleanup_reports,
                referenced_object_reports,
                reachability_graph,
                snapshot_expiration: None,
                compaction: None,
                audit_events: Vec::new(),
            });
            push_table_maintenance_audit_event(
                &mut report,
                now,
                TableMaintenanceAuditActor::Scheduler,
                TableMaintenanceAuditAction::Planned,
                None,
                None,
                None,
            );
            Ok(report)
        })
    }

    #[cfg(test)]
    fn delete_table_metadata_maintenance_candidates<'a>(
        &'a self,
        table_bucket: &'a str,
        namespace: &'a str,
        table: &'a str,
        retain_recent_metadata_files: usize,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableMetadataMaintenanceReport>> {
        Box::pin(async move {
            let report = self
                .plan_table_metadata_maintenance(table_bucket, namespace, table, retain_recent_metadata_files)
                .await?;
            self.delete_table_metadata_maintenance_report(table_bucket, namespace, table, report)
                .await
        })
    }

    #[cfg(test)]
    fn run_table_metadata_maintenance<'a>(
        &'a self,
        table_bucket: &'a str,
        namespace: &'a str,
        table: &'a str,
        delete: bool,
        worker_id: Option<String>,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableMetadataMaintenanceReport>> {
        Box::pin(async move {
            let effective = self
                .get_effective_table_maintenance_config(table_bucket, namespace, table)
                .await?;
            self.run_table_metadata_maintenance_with_config(table_bucket, namespace, table, delete, worker_id, effective)
                .await
        })
    }

    fn run_table_metadata_maintenance_with_retention<'a>(
        &'a self,
        table_bucket: &'a str,
        namespace: &'a str,
        table: &'a str,
        delete: bool,
        worker_id: Option<String>,
        retain_recent_metadata_files: usize,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableMetadataMaintenanceReport>> {
        Box::pin(async move {
            let mut effective = self
                .get_effective_table_maintenance_config(table_bucket, namespace, table)
                .await?;
            effective.config.retain_recent_metadata_files = retain_recent_metadata_files;
            self.run_table_metadata_maintenance_with_config(table_bucket, namespace, table, delete, worker_id, effective)
                .await
        })
    }

    fn run_table_metadata_maintenance_with_config<'a>(
        &'a self,
        table_bucket: &'a str,
        namespace: &'a str,
        table: &'a str,
        delete: bool,
        worker_id: Option<String>,
        effective: TableMaintenanceEffectiveConfig,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableMetadataMaintenanceReport>> {
        Box::pin(async move {
            let publication = self.metadata_maintenance_publication(table_bucket).await?;
            let _completion = TableCommitPublicationCompletion::new(&publication);
            let mut report = self
                .plan_table_metadata_maintenance(table_bucket, namespace, table, effective.config.retain_recent_metadata_files)
                .await?;

            let started_at_time = OffsetDateTime::now_utc();
            let started_at = maintenance_timestamp(started_at_time);
            report.job.operation = if delete {
                TableMetadataMaintenanceOperation::Delete
            } else {
                TableMetadataMaintenanceOperation::DryRun
            };
            report.job.status = TableMetadataMaintenanceJobStatus::Running;
            report.job.failure_reason = None;
            report.job.config_source = effective.source;
            report.job.worker_id = worker_id;
            report.job.lease_id = Uuid::new_v4().to_string();
            report.job.attempt = 1;
            report.job.max_retry_attempts = effective.config.max_retry_attempts;
            report.job.next_retry_after = None;
            report.job.quarantine_enabled = effective.config.quarantine_enabled;
            report.job.quarantine_retention_seconds = effective.config.quarantine_retention_seconds;
            report.job.heartbeat_at = Some(started_at.clone());
            report.job.started_at = Some(started_at);
            report.job.finished_at = None;
            refresh_table_maintenance_report_recommended_actions(&mut report);
            push_table_maintenance_audit_event(
                &mut report,
                started_at_time,
                TableMaintenanceAuditActor::Worker,
                TableMaintenanceAuditAction::WorkerStarted,
                None,
                Some(TableMetadataMaintenanceJobStatus::Successful),
                Some(0),
            );
            self.put_table_metadata_maintenance_report_unfenced(&report).await?;

            self.finish_table_metadata_maintenance_run(table_bucket, namespace, table, &publication, &effective, report)
                .await
        })
    }

    fn finish_table_metadata_maintenance_run<'a>(
        &'a self,
        table_bucket: &'a str,
        namespace: &'a str,
        table: &'a str,
        publication: &'a TableCommitLockPublication<'a, B>,
        effective: &'a TableMaintenanceEffectiveConfig,
        report: TableMetadataMaintenanceReport,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableMetadataMaintenanceReport>> {
        Box::pin(async move {
            let mut report = report;
            let delete = report.job.operation == TableMetadataMaintenanceOperation::Delete;
            if delete && !effective.config.delete_enabled {
                let finished_at = OffsetDateTime::now_utc();
                let before_status = Some(report.job.status.clone());
                let before_quarantined_object_count = Some(report.job.quarantined_object_count);
                report.job.status = TableMetadataMaintenanceJobStatus::Failed;
                report.job.failure_reason = Some(TABLE_MAINTENANCE_DELETE_DISABLED_REASON.to_string());
                apply_maintenance_retry_after(&mut report.job, &effective.config, finished_at);
                report.job.finished_at = Some(maintenance_timestamp(finished_at));
                refresh_table_maintenance_report_recommended_actions(&mut report);
                push_table_maintenance_audit_event(
                    &mut report,
                    finished_at,
                    TableMaintenanceAuditActor::Worker,
                    TableMaintenanceAuditAction::WorkerFailed,
                    Some(TABLE_MAINTENANCE_DELETE_DISABLED_REASON.to_string()),
                    before_status,
                    before_quarantined_object_count,
                );
                self.put_table_metadata_maintenance_report_unfenced(&report).await?;
                return Ok(report);
            }

            if delete {
                let running_report = report.clone();
                let mut deleted = match self
                    .delete_table_metadata_maintenance_report_with_bucket_permit(
                        table_bucket,
                        namespace,
                        table,
                        report,
                        publication,
                    )
                    .await
                {
                    Ok(report) => report,
                    Err(err) => {
                        let finished_at = OffsetDateTime::now_utc();
                        let mut failed = running_report;
                        let before_status = Some(failed.job.status.clone());
                        let before_quarantined_object_count = Some(failed.job.quarantined_object_count);
                        let reason = err.to_string();
                        failed.job.status = TableMetadataMaintenanceJobStatus::Failed;
                        failed.job.failure_reason = Some(reason.clone());
                        apply_maintenance_retry_after(&mut failed.job, &effective.config, finished_at);
                        failed.job.finished_at = Some(maintenance_timestamp(finished_at));
                        refresh_table_maintenance_report_recommended_actions(&mut failed);
                        push_table_maintenance_audit_event(
                            &mut failed,
                            finished_at,
                            TableMaintenanceAuditActor::Worker,
                            TableMaintenanceAuditAction::WorkerFailed,
                            Some(reason),
                            before_status,
                            before_quarantined_object_count,
                        );
                        self.put_table_metadata_maintenance_report_unfenced(&failed).await?;
                        return Err(err);
                    }
                };
                let finished_at = OffsetDateTime::now_utc();
                let before_status = Some(TableMetadataMaintenanceJobStatus::Running);
                let before_quarantined_object_count = Some(0);
                deleted.job.finished_at = Some(maintenance_timestamp(finished_at));
                refresh_table_maintenance_report_recommended_actions(&mut deleted);
                push_table_maintenance_audit_event(
                    &mut deleted,
                    finished_at,
                    TableMaintenanceAuditActor::Worker,
                    TableMaintenanceAuditAction::WorkerSucceeded,
                    None,
                    before_status,
                    before_quarantined_object_count,
                );
                self.put_table_metadata_maintenance_report_unfenced(&deleted).await?;
                return Ok(deleted);
            }

            let finished_at = OffsetDateTime::now_utc();
            let before_status = Some(report.job.status.clone());
            let before_quarantined_object_count = Some(report.job.quarantined_object_count);
            report.job.status = TableMetadataMaintenanceJobStatus::Successful;
            report.job.finished_at = Some(maintenance_timestamp(finished_at));
            refresh_table_maintenance_report_recommended_actions(&mut report);
            push_table_maintenance_audit_event(
                &mut report,
                finished_at,
                TableMaintenanceAuditActor::Worker,
                TableMaintenanceAuditAction::WorkerSucceeded,
                None,
                before_status,
                before_quarantined_object_count,
            );
            self.put_table_metadata_maintenance_report_unfenced(&report).await?;
            Ok(report)
        })
    }

    fn finish_table_metadata_maintenance_run_for_entry_with_optional_publication<'a>(
        &'a self,
        entry: &'a TableEntry,
        delete: bool,
        effective: &'a TableMaintenanceEffectiveConfig,
        report: TableMetadataMaintenanceReport,
        publication: Option<&'a (dyn TableCommitPublication + Sync)>,
        preserve_candidates: bool,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableMetadataMaintenanceReport>> {
        Box::pin(async move {
            let mut report = report;
            if delete && !effective.config.delete_enabled {
                let finished_at = OffsetDateTime::now_utc();
                let before_status = Some(report.job.status.clone());
                let before_quarantined_object_count = Some(report.job.quarantined_object_count);
                report.job.status = TableMetadataMaintenanceJobStatus::Failed;
                report.job.failure_reason = Some(TABLE_MAINTENANCE_DELETE_DISABLED_REASON.to_string());
                apply_maintenance_retry_after(&mut report.job, &effective.config, finished_at);
                report.job.finished_at = Some(maintenance_timestamp(finished_at));
                refresh_table_maintenance_report_recommended_actions(&mut report);
                push_table_maintenance_audit_event(
                    &mut report,
                    finished_at,
                    TableMaintenanceAuditActor::Worker,
                    TableMaintenanceAuditAction::WorkerFailed,
                    Some(TABLE_MAINTENANCE_DELETE_DISABLED_REASON.to_string()),
                    before_status,
                    before_quarantined_object_count,
                );
                self.put_table_metadata_maintenance_report_for_entry_with_publication(&report, entry, publication)
                    .await?;
                return Ok(report);
            }

            if delete {
                let running_report = report.clone();
                let mut deleted = match self
                    .delete_table_metadata_maintenance_report_for_entry_with_publication(entry, report, publication)
                    .await
                {
                    Ok(report) => report,
                    Err(err) => {
                        let finished_at = OffsetDateTime::now_utc();
                        let mut failed = running_report;
                        let before_status = Some(failed.job.status.clone());
                        let before_quarantined_object_count = Some(failed.job.quarantined_object_count);
                        let reason = err.to_string();
                        failed.job.status = TableMetadataMaintenanceJobStatus::Failed;
                        failed.job.failure_reason = Some(reason.clone());
                        apply_maintenance_retry_after(&mut failed.job, &effective.config, finished_at);
                        failed.job.finished_at = Some(maintenance_timestamp(finished_at));
                        refresh_table_maintenance_report_recommended_actions(&mut failed);
                        push_table_maintenance_audit_event(
                            &mut failed,
                            finished_at,
                            TableMaintenanceAuditActor::Worker,
                            TableMaintenanceAuditAction::WorkerFailed,
                            Some(reason),
                            before_status,
                            before_quarantined_object_count,
                        );
                        self.put_table_metadata_maintenance_report_for_entry_with_publication(&failed, entry, publication)
                            .await?;
                        return Err(err);
                    }
                };
                if preserve_candidates {
                    deleted.cleanup_candidate_locations = running_report.cleanup_candidate_locations;
                    deleted.deletable_metadata_locations = running_report.deletable_metadata_locations;
                    deleted.cleanup_object_candidate_locations = running_report.cleanup_object_candidate_locations;
                    deleted.deletable_object_locations = running_report.deletable_object_locations;
                }
                let finished_at = OffsetDateTime::now_utc();
                let before_status = Some(TableMetadataMaintenanceJobStatus::Running);
                let before_quarantined_object_count = Some(0);
                deleted.job.finished_at = Some(maintenance_timestamp(finished_at));
                refresh_table_maintenance_report_recommended_actions(&mut deleted);
                push_table_maintenance_audit_event(
                    &mut deleted,
                    finished_at,
                    TableMaintenanceAuditActor::Worker,
                    TableMaintenanceAuditAction::WorkerSucceeded,
                    None,
                    before_status,
                    before_quarantined_object_count,
                );
                self.put_table_metadata_maintenance_report_for_entry_with_publication(&deleted, entry, publication)
                    .await?;
                return Ok(deleted);
            }

            let finished_at = OffsetDateTime::now_utc();
            let before_status = Some(report.job.status.clone());
            let before_quarantined_object_count = Some(report.job.quarantined_object_count);
            report.job.status = TableMetadataMaintenanceJobStatus::Successful;
            report.job.finished_at = Some(maintenance_timestamp(finished_at));
            refresh_table_maintenance_report_recommended_actions(&mut report);
            push_table_maintenance_audit_event(
                &mut report,
                finished_at,
                TableMaintenanceAuditActor::Worker,
                TableMaintenanceAuditAction::WorkerSucceeded,
                None,
                before_status,
                before_quarantined_object_count,
            );
            self.put_table_metadata_maintenance_report_for_entry_with_publication(&report, entry, publication)
                .await?;
            Ok(report)
        })
    }

    #[cfg(any(test, feature = "test-support"))]
    fn delete_table_metadata_maintenance_report<'a>(
        &'a self,
        table_bucket: &'a str,
        namespace: &'a str,
        table: &'a str,
        report: TableMetadataMaintenanceReport,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableMetadataMaintenanceReport>> {
        Box::pin(async move {
            let publication = self.metadata_maintenance_publication(table_bucket).await?;
            let _completion = TableCommitPublicationCompletion::new(&publication);
            self.delete_table_metadata_maintenance_report_with_bucket_permit(table_bucket, namespace, table, report, &publication)
                .await
        })
    }

    fn delete_table_metadata_maintenance_report_with_bucket_permit<'a>(
        &'a self,
        table_bucket: &'a str,
        namespace: &'a str,
        table: &'a str,
        report: TableMetadataMaintenanceReport,
        publication: &'a TableCommitLockPublication<'a, B>,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableMetadataMaintenanceReport>> {
        Box::pin(async move {
            let namespace = parse_namespace_for_store(namespace)?;
            let table = parse_table_for_store(table)?;
            self.ensure_no_active_table_rename(table_bucket).await?;
            let table_path = self.paths.table_entry_path(table_bucket, &namespace, &table);
            let guard = self.backend.acquire_write_lock(self.catalog_bucket(), &table_path).await?;
            publication.attach_catalog_write_guard(guard)?;
            publication
                .prepare(table_bucket, &namespace.public_name(), table.as_str())
                .await?;
            let Some((entry, _)) = self.read_table_with_etag_unlocked(table_bucket, &namespace, &table).await? else {
                return Err(TableCatalogStoreError::NotFound(format!(
                    "table {}/{}/{}",
                    table_bucket,
                    namespace.public_name(),
                    table.as_str()
                )));
            };
            self.delete_table_metadata_maintenance_report_for_entry_with_publication(&entry, report, Some(publication))
                .await
        })
    }

    fn delete_table_metadata_maintenance_report_for_entry_with_publication<'a>(
        &'a self,
        entry: &'a TableEntry,
        report: TableMetadataMaintenanceReport,
        publication: Option<&'a (dyn TableCommitPublication + Sync)>,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableMetadataMaintenanceReport>> {
        Box::pin(async move {
            let mutation_fence = table_maintenance_mutation_fence(publication, entry)?;
            let table_bucket = &entry.table_bucket;
            let namespace = parse_namespace_for_store(&entry.namespace)?;
            let table = parse_table_for_store(&entry.table)?;
            validate_table_maintenance_report_owner(&report, table_bucket, &namespace, &table, &entry.table_id)?;
            let is_valid_location = |location: &str| {
                if publication.is_some() {
                    is_valid_table_metadata_location_for_entry(entry, location)
                } else {
                    is_valid_table_metadata_location(&namespace, &table, location)
                }
            };
            if !is_valid_location(&report.current_metadata_location) {
                return Err(TableCatalogStoreError::Invalid(
                    "maintenance report current metadata location must be inside the table metadata directory".to_string(),
                ));
            }

            if entry.metadata_location != report.current_metadata_location {
                return Err(TableCatalogStoreError::Conflict(
                    "current metadata location changed before maintenance delete".to_string(),
                ));
            }
            let warehouse_object_prefix = table_warehouse_object_prefix(entry).ok();

            self.ensure_exclusive_metadata_cleanup_scope(entry, true).await?;
            let current_object =
                table_catalog_object_key_from_location(table_bucket, &entry.metadata_location).ok_or_else(|| {
                    TableCatalogStoreError::Invalid("current metadata location is not a same-bucket object".to_string())
                })?;
            let Some(current_metadata) = read_table_metadata_value(&self.backend, table_bucket, &current_object).await? else {
                return Err(TableCatalogStoreError::NotFound(format!(
                    "current metadata object {}",
                    entry.metadata_location
                )));
            };

            let mut protected = if publication.is_some() {
                table_metadata_direct_retained_locations(entry, &current_metadata)
            } else {
                metadata_log_locations_matching(&current_metadata, table_bucket, is_valid_location)
            };
            protected.insert(current_object);
            protected.extend(report.retained_metadata_locations.iter().cloned());
            protected.extend(
                metadata_locations_for_protected_snapshot_refs_matching(
                    &self.backend,
                    table_bucket,
                    &current_metadata,
                    &report.cleanup_candidate_locations,
                    is_valid_location,
                )
                .await?,
            );

            let cleanup_candidate_count = report.cleanup_candidate_locations.len();
            let planned_deletable_locations = report.deletable_metadata_locations.iter().cloned().collect::<BTreeSet<_>>();
            let mut cleanup_candidate_locations = BTreeSet::new();
            let mut delete_etags = BTreeMap::new();
            let now = OffsetDateTime::now_utc();
            for metadata_location in &report.cleanup_candidate_locations {
                if !is_valid_location(metadata_location) {
                    return Err(TableCatalogStoreError::Invalid(format!(
                        "cleanup candidate {metadata_location} must be inside the table metadata directory"
                    )));
                }
                if protected.contains(metadata_location.as_str()) {
                    return Err(TableCatalogStoreError::Conflict(format!(
                        "cleanup candidate {metadata_location} is retained by current metadata"
                    )));
                }
                let Some(candidate_object) = self.backend.object_metadata(table_bucket, metadata_location).await? else {
                    continue;
                };
                if !planned_deletable_locations.contains(metadata_location.as_str()) {
                    continue;
                }
                if !metadata_candidate_is_past_safety_window(candidate_object.mod_time, now) {
                    continue;
                }
                if mutation_fence.is_some() {
                    if candidate_object
                        .mod_time
                        .is_none_or(|modified| modified.unix_timestamp() > report.job.cleanup_watermark_unix_seconds)
                    {
                        continue;
                    }
                    let etag = candidate_object.etag.ok_or_else(|| {
                        TableCatalogStoreError::Conflict(format!(
                            "maintenance candidate has no conditional-delete ETag: {metadata_location}"
                        ))
                    })?;
                    delete_etags.insert(metadata_location.clone(), etag);
                }
                cleanup_candidate_locations.insert(metadata_location.clone());
            }

            let cleanup_candidate_locations = cleanup_candidate_locations.into_iter().collect::<Vec<_>>();
            let deleted_locations = cleanup_candidate_locations.iter().cloned().collect::<BTreeSet<_>>();
            for metadata_location in &cleanup_candidate_locations {
                ensure_table_maintenance_publication_held(publication, entry, "before metadata deletion")?;
                if let Some(fence) = &mutation_fence {
                    self.backend
                        .delete_object_if_match_fenced(table_bucket, metadata_location, &delete_etags[metadata_location], fence)
                        .await?;
                } else {
                    self.backend.delete_object(table_bucket, metadata_location).await?;
                }
                ensure_table_maintenance_publication_held(publication, entry, "after metadata deletion")?;
            }

            let referenced_object_reports = if publication.is_some() {
                metadata_maintenance_referenced_object_reports_for_entry(
                    &self.backend,
                    entry,
                    warehouse_object_prefix.as_deref(),
                    &current_metadata,
                    &report.retained_metadata_locations,
                )
                .await?
            } else {
                metadata_maintenance_referenced_object_reports(
                    &self.backend,
                    table_bucket,
                    &namespace,
                    &table,
                    warehouse_object_prefix.as_deref(),
                    &current_metadata,
                    &report.retained_metadata_locations,
                )
                .await?
            };
            let referenced_object_locations = if referenced_object_reports
                .iter()
                .any(|report| report.state == TableMetadataMaintenanceObjectState::ManualReviewRequired)
            {
                BTreeSet::new()
            } else {
                referenced_object_reports
                    .iter()
                    .filter_map(|report| table_catalog_object_key_from_location(table_bucket, &report.object_location))
                    .collect::<BTreeSet<_>>()
            };
            let planned_deletable_object_locations = report.deletable_object_locations.iter().cloned().collect::<BTreeSet<_>>();
            let mut cleanup_object_candidate_locations = BTreeSet::new();
            if !referenced_object_reports
                .iter()
                .any(|report| report.state == TableMetadataMaintenanceObjectState::ManualReviewRequired)
            {
                for object_location in &report.cleanup_object_candidate_locations {
                    let object_kind = if publication.is_some() {
                        table_maintenance_object_kind_for_entry(entry, warehouse_object_prefix.as_deref(), object_location)
                    } else {
                        table_maintenance_object_kind(&namespace, &table, warehouse_object_prefix.as_deref(), object_location)
                    };
                    if object_kind.is_none() {
                        return Err(TableCatalogStoreError::Invalid(format!(
                            "cleanup object candidate {object_location} must be inside table metadata, data, or delete directories"
                        )));
                    }
                    if referenced_object_locations.contains(object_location.as_str()) {
                        return Err(TableCatalogStoreError::Conflict(format!(
                            "cleanup object candidate {object_location} is retained by current metadata"
                        )));
                    }
                    let Some(candidate_object) = self.backend.object_metadata(table_bucket, object_location).await? else {
                        continue;
                    };
                    if !planned_deletable_object_locations.contains(object_location.as_str()) {
                        continue;
                    }
                    if !metadata_candidate_is_past_safety_window(candidate_object.mod_time, now) {
                        continue;
                    }
                    if mutation_fence.is_some() {
                        if candidate_object
                            .mod_time
                            .is_none_or(|modified| modified.unix_timestamp() > report.job.cleanup_watermark_unix_seconds)
                        {
                            continue;
                        }
                        let etag = candidate_object.etag.ok_or_else(|| {
                            TableCatalogStoreError::Conflict(format!(
                                "maintenance candidate has no conditional-delete ETag: {object_location}"
                            ))
                        })?;
                        delete_etags.insert(object_location.clone(), etag);
                    }
                    cleanup_object_candidate_locations.insert(object_location.clone());
                }
            }

            let cleanup_object_candidate_locations = cleanup_object_candidate_locations.into_iter().collect::<Vec<_>>();
            let deleted_object_locations = cleanup_object_candidate_locations.iter().cloned().collect::<BTreeSet<_>>();
            for object_location in &cleanup_object_candidate_locations {
                ensure_table_maintenance_publication_held(publication, entry, "before object deletion")?;
                if let Some(fence) = &mutation_fence {
                    self.backend
                        .delete_object_if_match_fenced(table_bucket, object_location, &delete_etags[object_location], fence)
                        .await?;
                } else {
                    self.backend.delete_object(table_bucket, object_location).await?;
                }
                ensure_table_maintenance_publication_held(publication, entry, "after object deletion")?;
            }

            let retained_metadata_locations = protected.into_iter().collect::<Vec<_>>();
            let mut job = report.job;
            job.operation = TableMetadataMaintenanceOperation::Delete;
            job.status = TableMetadataMaintenanceJobStatus::Successful;
            job.failure_reason = None;
            job.retained_metadata_file_count = retained_metadata_locations.len();
            job.cleanup_candidate_count = cleanup_candidate_count;
            job.deletable_metadata_file_count = planned_deletable_locations.len();
            job.deleted_metadata_file_count = cleanup_candidate_locations.len();
            job.cleanup_candidate_object_count = report.cleanup_object_candidate_locations.len();
            job.deletable_object_count = planned_deletable_object_locations.len();
            job.deleted_object_count = cleanup_object_candidate_locations.len();
            let mut object_reports = report.object_reports;
            mark_deleted_metadata_object_reports(&mut object_reports, &deleted_locations);
            let mut object_cleanup_reports = report.object_cleanup_reports;
            mark_deleted_object_cleanup_reports(&mut object_cleanup_reports, &deleted_object_locations);

            Ok(table_maintenance_report_with_recommended_actions(TableMetadataMaintenanceReport {
                job,
                current_metadata_location: entry.metadata_location.clone(),
                retained_metadata_locations,
                cleanup_candidate_locations: cleanup_candidate_locations.clone(),
                deletable_metadata_locations: cleanup_candidate_locations,
                cleanup_object_candidate_locations: cleanup_object_candidate_locations.clone(),
                deletable_object_locations: cleanup_object_candidate_locations,
                object_reports,
                object_cleanup_reports,
                referenced_object_reports,
                reachability_graph: report.reachability_graph,
                snapshot_expiration: report.snapshot_expiration,
                compaction: report.compaction,
                audit_events: report.audit_events,
            }))
        })
    }

    fn run_table_maintenance_scheduler_once<'a>(
        &'a self,
        table_bucket: &'a str,
        namespace: &'a str,
        table: &'a str,
        scheduler_id: String,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableMaintenanceSchedulerRunResult>> {
        Box::pin(async move {
            self.run_table_maintenance_scheduler_once_at(table_bucket, namespace, table, scheduler_id, OffsetDateTime::now_utc())
                .await
        })
    }

    fn run_table_maintenance_scheduler_once_at<'a>(
        &'a self,
        table_bucket: &'a str,
        namespace: &'a str,
        table: &'a str,
        scheduler_id: String,
        now: OffsetDateTime,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableMaintenanceSchedulerRunResult>> {
        Box::pin(async move {
            self.run_table_maintenance_scheduler_once_with_guard_at(table_bucket, namespace, table, scheduler_id, now, None)
                .await
        })
    }

    fn run_table_maintenance_scheduler_once_with_guard_at<'a>(
        &'a self,
        table_bucket: &'a str,
        namespace: &'a str,
        table: &'a str,
        scheduler_id: String,
        now: OffsetDateTime,
        periodic_guard: Option<&'a PeriodicTableMaintenanceQueueGuard<'a>>,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableMaintenanceSchedulerRunResult>> {
        Box::pin(async move {
            let namespace = parse_namespace_for_store(namespace)?;
            let table = parse_table_for_store(table)?;
            let _migration_guard = self.acquire_object_backed_catalog_write_permit(table_bucket).await?;
            let _publication_guard = self.acquire_table_maintenance_publication_permit(table_bucket).await?;
            let table_path = self.paths.table_entry_path(table_bucket, &namespace, &table);
            let namespace_name = namespace.public_name();
            let table_name = table.as_str().to_string();

            let preflight = {
                let _guard = self.backend.acquire_write_lock(self.catalog_bucket(), &table_path).await?;
                let Some((entry, _)) = self.read_table_with_etag_unlocked(table_bucket, &namespace, &table).await? else {
                    return Err(TableCatalogStoreError::NotFound(format!(
                        "table {}/{}/{}",
                        table_bucket, namespace_name, table_name
                    )));
                };
                let effective = self
                    .get_effective_table_maintenance_config_for_entry_unlocked(table_bucket, &namespace, &table, &entry)
                    .await?;
                if let Some(periodic_guard) = periodic_guard {
                    self.validate_periodic_table_maintenance_queue_guard(
                        TableMaintenancePreflightContext {
                            table_bucket,
                            namespace: &namespace,
                            table: &table,
                            entry: &entry,
                        },
                        &effective,
                        periodic_guard,
                    )
                    .await?;
                }
                self.table_metadata_maintenance_scheduler_preflight(
                    TableMaintenancePreflightContext {
                        table_bucket,
                        namespace: &namespace,
                        table: &table,
                        entry: &entry,
                    },
                    &scheduler_id,
                    now,
                    effective,
                )
                .await?
            };
            let effective = match preflight {
                TableMaintenanceSchedulerPreflight::Ready(effective) => effective,
                TableMaintenanceSchedulerPreflight::Complete(report) => {
                    let scheduler = self
                        .get_table_maintenance_scheduler_report_at(table_bucket, &namespace_name, &table_name, now)
                        .await?;
                    return Ok(TableMaintenanceSchedulerRunResult {
                        report: *report,
                        scheduler,
                    });
                }
            };

            let mut report = self
                .plan_table_metadata_maintenance(
                    table_bucket,
                    &namespace_name,
                    &table_name,
                    effective.config.retain_recent_metadata_files,
                )
                .await?;

            let report = {
                let _guard = self.backend.acquire_write_lock(self.catalog_bucket(), &table_path).await?;
                let Some((entry, _)) = self.read_table_with_etag_unlocked(table_bucket, &namespace, &table).await? else {
                    return Err(TableCatalogStoreError::NotFound(format!(
                        "table {}/{}/{}",
                        table_bucket, namespace_name, table_name
                    )));
                };
                let effective = self
                    .get_effective_table_maintenance_config_for_entry_unlocked(table_bucket, &namespace, &table, &entry)
                    .await?;
                if let Some(periodic_guard) = periodic_guard {
                    self.validate_periodic_table_maintenance_queue_guard(
                        TableMaintenancePreflightContext {
                            table_bucket,
                            namespace: &namespace,
                            table: &table,
                            entry: &entry,
                        },
                        &effective,
                        periodic_guard,
                    )
                    .await?;
                }
                match self
                    .table_metadata_maintenance_scheduler_preflight(
                        TableMaintenancePreflightContext {
                            table_bucket,
                            namespace: &namespace,
                            table: &table,
                            entry: &entry,
                        },
                        &scheduler_id,
                        now,
                        effective,
                    )
                    .await?
                {
                    TableMaintenanceSchedulerPreflight::Ready(effective) => {
                        if report.job.retain_recent_metadata_files != effective.config.retain_recent_metadata_files {
                            return Err(TableCatalogStoreError::Conflict(
                                "maintenance config changed before scheduler claim".to_string(),
                            ));
                        }
                        if entry.metadata_location != report.current_metadata_location {
                            return Err(TableCatalogStoreError::Conflict(
                                "current metadata location changed before maintenance scheduler claim".to_string(),
                            ));
                        }

                        let before_status = Some(report.job.status.clone());
                        let before_quarantined_object_count = Some(report.job.quarantined_object_count);
                        let scheduled_at = maintenance_timestamp(now);
                        report.job.operation = if effective.config.delete_enabled {
                            TableMetadataMaintenanceOperation::Delete
                        } else {
                            TableMetadataMaintenanceOperation::DryRun
                        };
                        report.job.status = TableMetadataMaintenanceJobStatus::Queued;
                        report.job.failure_reason = None;
                        report.job.config_source = effective.source;
                        report.job.scheduler_id = Some(scheduler_id);
                        report.job.scheduler_lease_id = Uuid::new_v4().to_string();
                        report.job.scheduled_at = Some(scheduled_at);
                        report.job.worker_id = None;
                        report.job.lease_id = String::new();
                        report.job.attempt = 0;
                        report.job.max_retry_attempts = effective.config.max_retry_attempts;
                        report.job.next_retry_after = None;
                        report.job.quarantine_enabled = effective.config.quarantine_enabled;
                        report.job.quarantine_retention_seconds = effective.config.quarantine_retention_seconds;
                        report.job.heartbeat_at = None;
                        report.job.started_at = None;
                        report.job.finished_at = None;
                        refresh_table_maintenance_report_recommended_actions(&mut report);
                        push_table_maintenance_audit_event(
                            &mut report,
                            now,
                            TableMaintenanceAuditActor::Scheduler,
                            TableMaintenanceAuditAction::SchedulerQueued,
                            None,
                            before_status,
                            before_quarantined_object_count,
                        );
                        self.put_table_metadata_maintenance_report_for_entry(&report, &entry).await?;
                        report
                    }
                    TableMaintenanceSchedulerPreflight::Complete(report) => *report,
                }
            };

            let scheduler = self
                .get_table_maintenance_scheduler_report_at(table_bucket, &namespace_name, &table_name, now)
                .await?;
            Ok(TableMaintenanceSchedulerRunResult { report, scheduler })
        })
    }

    fn run_table_metadata_maintenance_worker_once_conditionally<'a>(
        &'a self,
        table_bucket: &'a str,
        namespace: &'a str,
        table: &'a str,
        worker_id: String,
        condition: &'a TableMaintenanceWorkerCondition,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableMetadataMaintenanceReport>> {
        Box::pin(async move {
            self.run_table_metadata_maintenance_worker_once_conditionally_with_clock(
                table_bucket,
                namespace,
                table,
                worker_id,
                condition,
                OffsetDateTime::now_utc,
            )
            .await
        })
    }

    fn run_table_metadata_maintenance_worker_once_conditionally_with_clock<'a>(
        &'a self,
        table_bucket: &'a str,
        namespace: &'a str,
        table: &'a str,
        worker_id: String,
        condition: &'a TableMaintenanceWorkerCondition,
        clock: impl FnOnce() -> OffsetDateTime + Send + 'a,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableMetadataMaintenanceReport>> {
        Box::pin(async move {
            validate_table_maintenance_worker_condition(&worker_id, condition)?;
            let namespace = parse_namespace_for_store(namespace)?;
            let table = parse_table_for_store(table)?;
            let publication = TableCommitLockPublication::new(&self.backend, &self.paths);
            publication
                .attach_catalog_migration_read_guard(self.acquire_object_backed_catalog_write_permit(table_bucket).await?)?;
            publication.begin_table_bucket(table_bucket).await?;
            let _publication_completion = TableCommitPublicationCompletion::new(&publication);
            self.ensure_no_active_table_rename(table_bucket).await?;
            let table_path = self.paths.table_entry_path(table_bucket, &namespace, &table);
            let guard = self.backend.acquire_write_lock(self.catalog_bucket(), &table_path).await?;
            publication.attach_catalog_write_guard(guard)?;
            publication
                .prepare(table_bucket, &namespace.public_name(), table.as_str())
                .await?;
            let Some((entry, _)) = self.read_table_with_etag_unlocked(table_bucket, &namespace, &table).await? else {
                return Err(TableCatalogStoreError::NotFound(format!(
                    "table {}/{}/{}",
                    table_bucket,
                    namespace.public_name(),
                    table.as_str()
                )));
            };
            self.ensure_exclusive_maintenance_roots(&entry, Some(&table_path)).await?;
            self.run_conditional_table_maintenance_worker_for_entry(&entry, worker_id, condition, clock, &publication)
                .await
        })
    }

    fn run_conditional_table_maintenance_worker_for_entry<'a>(
        &'a self,
        entry: &'a TableEntry,
        worker_id: String,
        condition: &'a TableMaintenanceWorkerCondition,
        clock: impl FnOnce() -> OffsetDateTime + Send + 'a,
        publication: &'a (dyn TableCommitPublication + Sync),
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableMetadataMaintenanceReport>> {
        Box::pin(async move {
            validate_table_maintenance_worker_condition(&worker_id, condition)?;
            ensure_table_maintenance_publication_held(Some(publication), entry, "before conditional worker claim")?;
            if entry.state != TableCatalogEntryState::Active {
                return Err(TableCatalogStoreError::Conflict(
                    "conditional maintenance requires an active table".to_string(),
                ));
            }
            let namespace = parse_namespace_for_store(&entry.namespace)?;
            let table = parse_table_for_store(&entry.table)?;
            let effective = self
                .get_effective_table_maintenance_config_for_entry_unlocked(&entry.table_bucket, &namespace, &table, entry)
                .await?;
            let mut reports = Vec::with_capacity(3);
            for job_id in [
                condition.expected_job_id.as_str(),
                MAINTENANCE_JOB_ALIAS_LATEST,
                MAINTENANCE_JOB_ALIAS_CURRENT,
            ] {
                let report = self.get_table_metadata_maintenance_report_for_entry_unlocked(
                    &entry.table_bucket, &namespace, &table, &entry.table_id, job_id,
                ).await?.ok_or_else(|| TableCatalogStoreError::Conflict(
                    "conditional maintenance requires fully published named, latest, and current reports; inspect the persisted job".to_string(),
                ))?;
                reports.push(report);
            }
            let mut report = reports.remove(0);
            // Lock acquisition and report reads can outlast the queued job's lease.
            // Sample the claim time only after those waits have completed.
            let now = clock();
            let replay = validate_conditional_table_maintenance_claim(&report, entry, &effective, &worker_id, condition, now)?;
            if reports.iter().any(|alias| alias != &report) {
                // A complete terminal receipt can finish publishing aliases after a
                // lost response. Never resume a partial Running claim or rerun deletes.
                if !replay
                    || !matches!(
                        report.job.status,
                        TableMetadataMaintenanceJobStatus::Successful | TableMetadataMaintenanceJobStatus::Failed
                    )
                    || reports
                        .iter()
                        .any(|alias| alias != &report && !maintenance_terminal_report_continues_running(&report, alias))
                {
                    return Err(TableCatalogStoreError::Conflict(
                        "maintenance report publication is incomplete; inspect the named job and recover before another claim"
                            .to_string(),
                    ));
                }
                self.put_table_metadata_maintenance_report_for_entry_with_publication(&report, entry, Some(publication))
                    .await?;
                return Ok(report);
            }
            if replay {
                return Ok(report);
            }

            // Backoff delays follow the validated current policy; its attempt limit
            // must never replace the budget persisted when this job was scheduled.
            let mut retry_effective = effective;
            retry_effective.config.max_retry_attempts = report.job.max_retry_attempts;
            validate_table_maintenance_config(&retry_effective.config)?;
            let before_status = Some(report.job.status.clone());
            let before_quarantined_object_count = Some(report.job.quarantined_object_count);
            let started_at = maintenance_timestamp(now);
            report.job.attempt =
                report.job.attempt.checked_add(1).ok_or_else(|| {
                    TableCatalogStoreError::Invalid("maintenance attempt exceeds its supported range".to_string())
                })?;
            report.job.status = TableMetadataMaintenanceJobStatus::Running;
            report.job.failure_reason = None;
            report.job.worker_id = Some(worker_id);
            report.job.lease_id = Uuid::new_v4().to_string();
            report.job.next_retry_after = None;
            report.job.heartbeat_at = Some(started_at.clone());
            report.job.started_at = Some(started_at);
            report.job.finished_at = None;
            refresh_table_maintenance_report_recommended_actions(&mut report);
            push_table_maintenance_audit_event(
                &mut report,
                now,
                TableMaintenanceAuditActor::Worker,
                TableMaintenanceAuditAction::WorkerStarted,
                None,
                before_status,
                before_quarantined_object_count,
            );
            self.put_table_metadata_maintenance_report_for_entry_with_publication(&report, entry, Some(publication))
                .await?;

            let delete = matches!(report.job.operation, TableMetadataMaintenanceOperation::Delete);
            self.finish_table_metadata_maintenance_run_for_entry_with_optional_publication(
                entry,
                delete,
                &retry_effective,
                report,
                Some(publication),
                true,
            )
            .await
        })
    }

    fn run_table_metadata_maintenance_worker_once<'a>(
        &'a self,
        table_bucket: &'a str,
        namespace: &'a str,
        table: &'a str,
        worker_id: String,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableMetadataMaintenanceReport>> {
        Box::pin(async move {
            self.run_table_metadata_maintenance_worker_once_at(
                table_bucket,
                namespace,
                table,
                worker_id,
                OffsetDateTime::now_utc(),
            )
            .await
        })
    }

    fn run_table_metadata_maintenance_worker_once_at<'a>(
        &'a self,
        table_bucket: &'a str,
        namespace: &'a str,
        table: &'a str,
        worker_id: String,
        now: OffsetDateTime,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableMetadataMaintenanceReport>> {
        Box::pin(async move {
            let namespace = parse_namespace_for_store(namespace)?;
            let table = parse_table_for_store(table)?;
            let publication = self.metadata_maintenance_publication(table_bucket).await?;
            let completion = TableCommitPublicationCompletion::new(&publication);
            let table_path = self.paths.table_entry_path(table_bucket, &namespace, &table);
            let namespace_name = namespace.public_name();
            let table_name = table.as_str().to_string();

            let (effective, queued) = {
                let _guard = self.backend.acquire_write_lock(self.catalog_bucket(), &table_path).await?;
                let Some((entry, _)) = self.read_table_with_etag_unlocked(table_bucket, &namespace, &table).await? else {
                    return Err(TableCatalogStoreError::NotFound(format!(
                        "table {}/{}/{}",
                        table_bucket, namespace_name, table_name
                    )));
                };
                let effective = self
                    .get_effective_table_maintenance_config_for_entry_unlocked(table_bucket, &namespace, &table, &entry)
                    .await?;
                match self
                    .table_metadata_maintenance_worker_preflight(
                        TableMaintenancePreflightContext {
                            table_bucket,
                            namespace: &namespace,
                            table: &table,
                            entry: &entry,
                        },
                        &worker_id,
                        now,
                        effective,
                    )
                    .await?
                {
                    TableMaintenanceWorkerPreflight::Ready { effective, queued } => (effective, queued),
                    TableMaintenanceWorkerPreflight::Complete(report) => return Ok(*report),
                }
            };

            let mut report = if let Some(queued) = queued {
                *queued
            } else {
                self.plan_table_metadata_maintenance(
                    table_bucket,
                    &namespace_name,
                    &table_name,
                    effective.config.retain_recent_metadata_files,
                )
                .await?
            };

            let (report, effective) = {
                let _guard = self.backend.acquire_write_lock(self.catalog_bucket(), &table_path).await?;
                let Some((entry, _)) = self.read_table_with_etag_unlocked(table_bucket, &namespace, &table).await? else {
                    return Err(TableCatalogStoreError::NotFound(format!(
                        "table {}/{}/{}",
                        table_bucket, namespace_name, table_name
                    )));
                };
                let effective = self
                    .get_effective_table_maintenance_config_for_entry_unlocked(table_bucket, &namespace, &table, &entry)
                    .await?;
                let (effective, queued) = match self
                    .table_metadata_maintenance_worker_preflight(
                        TableMaintenancePreflightContext {
                            table_bucket,
                            namespace: &namespace,
                            table: &table,
                            entry: &entry,
                        },
                        &worker_id,
                        now,
                        effective,
                    )
                    .await?
                {
                    TableMaintenanceWorkerPreflight::Ready { effective, queued } => (effective, queued),
                    TableMaintenanceWorkerPreflight::Complete(report) => return Ok(*report),
                };
                if let Some(queued) = queued {
                    if queued.job.job_id != report.job.job_id {
                        return Err(TableCatalogStoreError::Conflict(
                            "queued maintenance job changed before worker claim".to_string(),
                        ));
                    }
                    report = *queued;
                }

                if report.job.retain_recent_metadata_files != effective.config.retain_recent_metadata_files {
                    return Err(TableCatalogStoreError::Conflict(
                        "maintenance config changed before worker claim".to_string(),
                    ));
                }
                if entry.metadata_location != report.current_metadata_location {
                    return Err(TableCatalogStoreError::Conflict(
                        "current metadata location changed before maintenance worker claim".to_string(),
                    ));
                }

                let was_queued_claim = matches!(report.job.status, TableMetadataMaintenanceJobStatus::Queued);
                let before_status = Some(report.job.status.clone());
                let before_quarantined_object_count = Some(report.job.quarantined_object_count);
                let started_at = maintenance_timestamp(now);
                if !was_queued_claim {
                    report.job.operation = if effective.config.delete_enabled {
                        TableMetadataMaintenanceOperation::Delete
                    } else {
                        TableMetadataMaintenanceOperation::DryRun
                    };
                }
                report.job.status = TableMetadataMaintenanceJobStatus::Running;
                report.job.failure_reason = None;
                report.job.config_source = effective.source;
                report.job.worker_id = Some(worker_id);
                report.job.lease_id = Uuid::new_v4().to_string();
                report.job.attempt = 1;
                report.job.max_retry_attempts = effective.config.max_retry_attempts;
                report.job.next_retry_after = None;
                report.job.quarantine_enabled = effective.config.quarantine_enabled;
                report.job.quarantine_retention_seconds = effective.config.quarantine_retention_seconds;
                report.job.heartbeat_at = Some(started_at.clone());
                report.job.started_at = Some(started_at);
                report.job.finished_at = None;
                refresh_table_maintenance_report_recommended_actions(&mut report);
                push_table_maintenance_audit_event(
                    &mut report,
                    now,
                    TableMaintenanceAuditActor::Worker,
                    TableMaintenanceAuditAction::WorkerStarted,
                    None,
                    before_status,
                    before_quarantined_object_count,
                );
                self.put_table_metadata_maintenance_report_for_entry(&report, &entry).await?;

                (report, effective)
            };

            let report = self
                .finish_table_metadata_maintenance_run(
                    table_bucket,
                    &namespace_name,
                    &table_name,
                    &publication,
                    &effective,
                    report,
                )
                .await?;
            drop(completion);
            drop(publication);
            if effective.config.background_enabled
                && !effective.config.worker_paused
                && effective.config.delete_enabled
                && self
                    .drain_table_metadata_cleanup_backlog_batch(table_bucket, &namespace_name, &table_name)
                    .await
                    .is_err()
            {
                super::post_commit_cleanup::warn_metadata_cleanup(table_bucket, None, "backlog_drain_failed");
            }
            Ok(report)
        })
    }
}

pub trait IcebergConfiguredTableMaintenanceExt<B: TableCatalogObjectBackend> {
    /// Drains one bounded batch with caller-supplied authorization and limits.
    ///
    /// # Errors
    /// Propagates catalog storage and validation errors.
    fn drain_table_metadata_cleanup_backlog_batch_with_budget_and_authorizer<'a>(
        &'a self,
        table_bucket: &'a str,
        namespace: &'a str,
        table: &'a str,
        budget: PostCommitMetadataCleanupBudget,
        authorizer: &'a dyn PostCommitMetadataCleanupAuthorizer,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableMetadataCleanupBacklogDrainResult>>;

    /// Drains one bounded batch using the supplied clock to determine retry eligibility.
    ///
    /// # Errors
    /// Propagates catalog storage and validation errors.
    fn drain_table_metadata_cleanup_backlog_batch_with_budget_and_authorizer_at<'a>(
        &'a self,
        table_bucket: &'a str,
        namespace: &'a str,
        table: &'a str,
        budget: PostCommitMetadataCleanupBudget,
        authorizer: &'a dyn PostCommitMetadataCleanupAuthorizer,
        now: OffsetDateTime,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableMetadataCleanupBacklogDrainResult>>;

    /// Drains one bounded batch of previously authorized cleanup work.
    ///
    /// # Errors
    /// Propagates catalog storage and validation errors.
    fn drain_table_metadata_cleanup_backlog_batch<'a>(
        &'a self,
        table_bucket: &'a str,
        namespace: &'a str,
        table: &'a str,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableMetadataCleanupBacklogDrainResult>>;

    /// Reads the durable metadata cleanup record for a table.
    ///
    /// # Errors
    /// Propagates catalog storage and validation errors.
    fn get_table_metadata_cleanup_backlog<'a>(
        &'a self,
        table_bucket: &'a str,
        namespace: &'a str,
        table: &'a str,
    ) -> BoxFuture<'a, TableCatalogStoreResult<Option<TableMetadataCleanupBacklog>>>;

    fn run_table_maintenance_scheduler_once<'a>(
        &'a self,
        table_bucket: &'a str,
        namespace: &'a str,
        table: &'a str,
        scheduler_id: String,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableMaintenanceSchedulerRunResult>>;

    fn queue_periodic_table_maintenance<'a>(
        &'a self,
        entry: &'a TableEntry,
        scheduler_id: String,
        expected_job: Option<&'a TableMaintenanceSchedulerJobSummary>,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableMaintenanceSchedulerRunResult>>;

    fn run_table_metadata_maintenance_worker_once<'a>(
        &'a self,
        table_bucket: &'a str,
        namespace: &'a str,
        table: &'a str,
        worker_id: String,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableMetadataMaintenanceReport>>;

    fn run_table_metadata_maintenance_worker_once_conditionally<'a>(
        &'a self,
        table_bucket: &'a str,
        namespace: &'a str,
        table: &'a str,
        worker_id: String,
        condition: &'a TableMaintenanceWorkerCondition,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableMetadataMaintenanceReport>>;

    fn export_table_catalog_entry<'a>(
        &'a self,
        table_bucket: &'a str,
        namespace: &'a str,
        table: &'a str,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableCatalogExport>>;

    fn diagnose_table_catalog<'a>(
        &'a self,
        table_bucket: &'a str,
        namespace: &'a str,
        table: &'a str,
        retain_recent_metadata_files: usize,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableCatalogDiagnosticsReport>>;
}

impl<B: TableCatalogObjectBackend> IcebergConfiguredTableMaintenanceExt<B> for ConfiguredTableCatalogStore<B> {
    fn drain_table_metadata_cleanup_backlog_batch_with_budget_and_authorizer<'a>(
        &'a self,
        table_bucket: &'a str,
        namespace: &'a str,
        table: &'a str,
        budget: PostCommitMetadataCleanupBudget,
        authorizer: &'a dyn PostCommitMetadataCleanupAuthorizer,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableMetadataCleanupBacklogDrainResult>> {
        match self {
            Self::ObjectBacked(store) => store.drain_table_metadata_cleanup_backlog_batch_with_budget_and_authorizer(
                table_bucket,
                namespace,
                table,
                budget,
                authorizer,
            ),
        }
    }

    fn drain_table_metadata_cleanup_backlog_batch_with_budget_and_authorizer_at<'a>(
        &'a self,
        table_bucket: &'a str,
        namespace: &'a str,
        table: &'a str,
        budget: PostCommitMetadataCleanupBudget,
        authorizer: &'a dyn PostCommitMetadataCleanupAuthorizer,
        now: OffsetDateTime,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableMetadataCleanupBacklogDrainResult>> {
        match self {
            Self::ObjectBacked(store) => store.drain_table_metadata_cleanup_backlog_batch_with_budget_and_authorizer_at(
                table_bucket,
                namespace,
                table,
                budget,
                authorizer,
                now,
            ),
        }
    }

    fn drain_table_metadata_cleanup_backlog_batch<'a>(
        &'a self,
        table_bucket: &'a str,
        namespace: &'a str,
        table: &'a str,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableMetadataCleanupBacklogDrainResult>> {
        match self {
            Self::ObjectBacked(store) => store.drain_table_metadata_cleanup_backlog_batch(table_bucket, namespace, table),
        }
    }

    fn get_table_metadata_cleanup_backlog<'a>(
        &'a self,
        table_bucket: &'a str,
        namespace: &'a str,
        table: &'a str,
    ) -> BoxFuture<'a, TableCatalogStoreResult<Option<TableMetadataCleanupBacklog>>> {
        match self {
            Self::ObjectBacked(store) => store.get_table_metadata_cleanup_backlog(table_bucket, namespace, table),
        }
    }

    fn run_table_maintenance_scheduler_once<'a>(
        &'a self,
        table_bucket: &'a str,
        namespace: &'a str,
        table: &'a str,
        scheduler_id: String,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableMaintenanceSchedulerRunResult>> {
        match self {
            Self::ObjectBacked(store) => store.run_table_maintenance_scheduler_once(table_bucket, namespace, table, scheduler_id),
        }
    }

    fn queue_periodic_table_maintenance<'a>(
        &'a self,
        entry: &'a TableEntry,
        scheduler_id: String,
        expected_job: Option<&'a TableMaintenanceSchedulerJobSummary>,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableMaintenanceSchedulerRunResult>> {
        Box::pin(async move {
            let guard = PeriodicTableMaintenanceQueueGuard {
                table_id: &entry.table_id,
                current_job: expected_job,
            };
            match self {
                Self::ObjectBacked(store) => {
                    store
                        .run_table_maintenance_scheduler_once_with_guard_at(
                            &entry.table_bucket,
                            &entry.namespace,
                            &entry.table,
                            scheduler_id,
                            OffsetDateTime::now_utc(),
                            Some(&guard),
                        )
                        .await
                }
            }
        })
    }

    fn run_table_metadata_maintenance_worker_once<'a>(
        &'a self,
        table_bucket: &'a str,
        namespace: &'a str,
        table: &'a str,
        worker_id: String,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableMetadataMaintenanceReport>> {
        match self {
            Self::ObjectBacked(store) => {
                store.run_table_metadata_maintenance_worker_once(table_bucket, namespace, table, worker_id)
            }
        }
    }

    fn run_table_metadata_maintenance_worker_once_conditionally<'a>(
        &'a self,
        table_bucket: &'a str,
        namespace: &'a str,
        table: &'a str,
        worker_id: String,
        condition: &'a TableMaintenanceWorkerCondition,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableMetadataMaintenanceReport>> {
        match self {
            Self::ObjectBacked(store) => store.run_table_metadata_maintenance_worker_once_conditionally(
                table_bucket,
                namespace,
                table,
                worker_id,
                condition,
            ),
        }
    }

    fn export_table_catalog_entry<'a>(
        &'a self,
        table_bucket: &'a str,
        namespace: &'a str,
        table: &'a str,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableCatalogExport>> {
        Box::pin(async move {
            match self {
                Self::ObjectBacked(store) => store.export_table_catalog_entry(table_bucket, namespace, table).await,
            }
        })
    }

    fn diagnose_table_catalog<'a>(
        &'a self,
        table_bucket: &'a str,
        namespace: &'a str,
        table: &'a str,
        retain_recent_metadata_files: usize,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableCatalogDiagnosticsReport>> {
        Box::pin(async move {
            match self {
                Self::ObjectBacked(store) => {
                    store
                        .diagnose_table_catalog(table_bucket, namespace, table, retain_recent_metadata_files)
                        .await
                }
            }
        })
    }
}
