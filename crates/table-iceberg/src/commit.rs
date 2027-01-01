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

use super::*;
use crate::store::TableCommitLockPublication;
use futures::future::BoxFuture;

type IcebergGraphPublicationRef<'a> = (&'a ValidatedIcebergSnapshotGraph, &'a (dyn IcebergGraphPublication + Sync));

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TableCommitRequest {
    pub table_bucket: String,
    pub namespace: String,
    pub table: String,
    pub commit_id: String,
    pub idempotency_key: Option<String>,
    pub operation: String,
    pub expected_version_token: String,
    pub expected_metadata_location: String,
    pub new_metadata_location: String,
    #[serde(default)]
    pub requirements: Vec<serde_json::Value>,
    pub writer: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_fingerprint: Option<String>,
}

impl TableCommitRequest {
    /// Bind internal maintenance to its complete request. Unlike a legacy
    /// client retry, it needs no historical metadata to identify that request.
    pub fn with_maintenance_fingerprint(mut self, enabled: bool) -> TableCatalogStoreResult<Self> {
        if enabled {
            self.request_fingerprint = Some(canonical_json_sha256(&serde_json::json!({
                "version": 1,
                "maintenance": &self,
            }))?);
        }
        Ok(self)
    }
}

pub fn commit_log_matches_request(commit_log: &CommitLogEntry, request: &TableCommitRequest, table_id: &str) -> bool {
    commit_log.version == TABLE_CATALOG_ENTRY_VERSION
        && commit_log.commit_id == request.commit_id
        && commit_log.idempotency_key == request.idempotency_key
        && commit_log.table_id == table_id
        && commit_log.operation == request.operation
        && commit_log.expected_version_token == request.expected_version_token
        && commit_log.previous_metadata_location == request.expected_metadata_location
        && commit_log.new_metadata_location == request.new_metadata_location
        && optional_request_fingerprints_compatible(
            commit_log.request_fingerprint.as_deref(),
            request.request_fingerprint.as_deref(),
        )
        && commit_log.requirements == request.requirements
        && commit_log.writer == request.writer
}

pub fn table_catalog_recovery_summary(
    metadata_status: &TableMetadataPointerStatus,
    commit_recovery: &TableCommitRecoveryReport,
) -> (TableCatalogRecoveryStatus, Vec<TableCatalogRecoveryAction>) {
    let mut actions = Vec::new();
    let metadata_status = match metadata_status {
        TableMetadataPointerStatus::Valid => None,
        TableMetadataPointerStatus::MissingObject => {
            actions.push(TableCatalogRecoveryAction::RestoreCurrentMetadataObject);
            Some(TableCatalogRecoveryStatus::ReadOnlyRecommended)
        }
        TableMetadataPointerStatus::InvalidJson => {
            actions.push(TableCatalogRecoveryAction::FixCurrentMetadataJson);
            Some(TableCatalogRecoveryStatus::ReadOnlyRecommended)
        }
        TableMetadataPointerStatus::InvalidLocation => {
            actions.push(TableCatalogRecoveryAction::MoveCurrentMetadataInsideTable);
            Some(TableCatalogRecoveryStatus::ReadOnlyRecommended)
        }
    };

    if commit_recovery.manual_review_count > 0 {
        actions.push(TableCatalogRecoveryAction::ReviewCommitLog);
        return (metadata_status.unwrap_or(TableCatalogRecoveryStatus::ManualReviewRequired), actions);
    }
    if commit_recovery.finalization_required_count > 0 || commit_recovery.idempotency_repair_required_count > 0 {
        actions.push(TableCatalogRecoveryAction::RunCommitRecovery);
        return (metadata_status.unwrap_or(TableCatalogRecoveryStatus::Recoverable), actions);
    }
    if commit_recovery.staged_before_table_update_count > 0 {
        actions.push(TableCatalogRecoveryAction::RetryCommit);
        return (metadata_status.unwrap_or(TableCatalogRecoveryStatus::Recoverable), actions);
    }

    (metadata_status.unwrap_or(TableCatalogRecoveryStatus::Healthy), actions)
}

/// Returns metadata-log object keys that must be revalidated before publishing `candidate`.
///
/// When `base` is provided, inherited entries already present in the base metadata log and the
/// base metadata object itself are skipped so mixed or imported histories remain writable without
/// re-reading untouched files. When `base` is `None`, all direct metadata-log entries are
/// returned for full backup-reference validation.
pub fn metadata_history_locations_to_revalidate(
    candidate: &serde_json::Value,
    target: &TableEntry,
    base: Option<(&serde_json::Value, &TableEntry, &str)>,
    new_metadata_location: &str,
) -> TableCatalogStoreResult<BTreeSet<String>> {
    let Some((base_meta, current, expected_metadata_location)) = base else {
        let mut locations = backup_reference_metadata_log_locations(candidate, target)?;
        locations.remove(new_metadata_location);
        return Ok(locations);
    };
    let base_raw_files: BTreeSet<&str> = base_meta
        .get("metadata-log")
        .and_then(serde_json::Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|entry| entry.get("metadata-file").and_then(serde_json::Value::as_str))
        .collect();
    let base_keys: BTreeSet<String> = if current.table_bucket == target.table_bucket {
        base_raw_files
            .iter()
            .filter_map(|location| table_catalog_object_key_from_location(&current.table_bucket, location))
            .collect()
    } else {
        BTreeSet::new()
    };
    let Some(metadata_log) = candidate.get("metadata-log") else {
        return Ok(BTreeSet::new());
    };
    let entries = metadata_log
        .as_array()
        .ok_or_else(|| TableCatalogStoreError::Invalid("table metadata-log must be an array for a catalog backup".to_string()))?;
    let mut introduced = BTreeSet::new();
    for log_entry in entries {
        let location = log_entry
            .get("metadata-file")
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| {
                TableCatalogStoreError::Invalid("catalog backup metadata-log entry requires a metadata-file".to_string())
            })?;
        if base_raw_files.contains(location) {
            continue;
        }
        let key = table_catalog_object_key_from_location(&target.table_bucket, location).ok_or_else(|| {
            TableCatalogStoreError::Invalid("catalog backup metadata history is outside its table bucket".to_string())
        })?;
        if base_keys.contains(&key) {
            continue;
        }
        if !is_valid_table_metadata_location_for_entry(target, &key) {
            return Err(TableCatalogStoreError::Invalid(
                "catalog backup metadata history is outside its metadata directory".to_string(),
            ));
        }
        if key != new_metadata_location && key != expected_metadata_location {
            introduced.insert(key);
        }
    }
    Ok(introduced)
}

/// Validate the exact base, candidate, and graph evidence under publication protection.
fn metadata_history_conflict(err: TableCatalogStoreError) -> TableCatalogStoreError {
    match err {
        TableCatalogStoreError::Invalid(message) => TableCatalogStoreError::Conflict(message),
        err => err,
    }
}

fn prepare_iceberg_commit<'a, B: TableCatalogObjectBackend>(
    backend: &'a B,
    reader: &'a dyn CatalogObjectReader,
    graph: Option<IcebergGraphPublicationRef<'a>>,
    current: &'a TableEntry,
    bucket_incarnation: Uuid,
    request: TableCommitRequest,
) -> BoxFuture<'a, TableCatalogStoreResult<PreparedCatalogCommit>> {
    Box::pin(async move {
        if current.version != TABLE_CATALOG_ENTRY_VERSION
            || current.vector_head_binding.is_some()
            || !current.format.eq_ignore_ascii_case("iceberg")
            || request.table_bucket != current.table_bucket
            || request.namespace != current.namespace
            || request.table != current.table
        {
            return Err(TableCatalogStoreError::Invalid(
                "Iceberg preparation requires the matching Table entry".to_string(),
            ));
        }
        if !is_valid_table_metadata_location_for_entry(current, &request.new_metadata_location)
            || (!request.expected_metadata_location.is_empty()
                && !is_valid_table_metadata_location_for_entry(current, &request.expected_metadata_location))
        {
            return Err(TableCatalogStoreError::Invalid(
                "metadata location must be inside the table metadata directory".to_string(),
            ));
        }
        let candidate_object = reader
            .read_object_limited(&request.table_bucket, &request.new_metadata_location, TABLE_METADATA_JSON_MAX_SIZE)
            .await?
            .ok_or_else(|| TableCatalogStoreError::NotFound(format!("new metadata object {}", request.new_metadata_location)))?;
        let base_object = if request.expected_metadata_location.is_empty() {
            None
        } else {
            Some(
                reader
                    .read_object_limited(&request.table_bucket, &request.expected_metadata_location, TABLE_METADATA_JSON_MAX_SIZE)
                    .await?
                    .ok_or_else(|| {
                        TableCatalogStoreError::NotFound(format!("base metadata object {}", request.expected_metadata_location))
                    })?,
            )
        };
        let candidate_ref =
            CatalogMetadataRef::from_read(CatalogObjectKey::try_new(request.new_metadata_location.clone())?, &candidate_object)?;
        let base_ref = base_object
            .as_ref()
            .map(|object| {
                CatalogMetadataRef::from_read(CatalogObjectKey::try_new(request.expected_metadata_location.clone())?, object)
            })
            .transpose()?;
        let parse_request = request.clone();
        let (base, candidate, state) = tokio::task::spawn_blocking(move || {
            validate_commit_metadata_digest(&parse_request, &candidate_object)?;
            let candidate = decode_table_metadata_json(&parse_request.new_metadata_location, &candidate_object.data)?;
            validate_supported_table_metadata(&candidate).map_err(|err| {
                if parse_request.operation == "rollback" {
                    metadata_history_conflict(err)
                } else {
                    err
                }
            })?;
            let state = table_metadata_commit_state(
                &parse_request.table_bucket,
                &parse_request.new_metadata_location,
                &candidate_object,
            )?;
            let base = base_object
                .map(|object| decode_table_metadata_json(&parse_request.expected_metadata_location, &object.data))
                .transpose()?;
            Ok::<_, TableCatalogStoreError>((base, candidate, state))
        })
        .await
        .map_err(|err| TableCatalogStoreError::Internal(format!("Iceberg preparation parser task failed: {err}")))??;
        let client_requirements = request
            .requirements
            .iter()
            .filter(|requirement| {
                requirement.get("type").and_then(serde_json::Value::as_str) != Some(TABLE_METADATA_DIGEST_REQUIREMENT_TYPE)
            })
            .cloned()
            .collect::<Vec<_>>();
        if let Some(base) = &base {
            validate_supported_table_metadata(base)?;
            validate_table_commit_requirements(base, &client_requirements)?;
            validate_table_metadata_transition(base, &candidate)?;
            if table_metadata_uuid(base)? != table_metadata_uuid(&candidate)? {
                return Err(TableCatalogStoreError::Conflict("table uuid changed across metadata commit".to_string()));
            }
        } else if !client_requirements.is_empty() {
            return Err(TableCatalogStoreError::Invalid("commit requirements need base metadata".to_string()));
        }
        if table_metadata_uuid(&candidate)? != current.table_uuid {
            return Err(TableCatalogStoreError::Conflict(
                "metadata table uuid does not match catalog identity".to_string(),
            ));
        }
        let mut target = current.clone();
        if let Some(warehouse) = &state.warehouse_location {
            target.warehouse_location.clone_from(warehouse);
        }
        if let Some(version) = state.format_version {
            target.format_version = version;
        }
        // Inherited history and the already-read base need no additional prepared reader observations.
        for history_object in metadata_history_locations_to_revalidate(
            &candidate,
            &target,
            base.as_ref()
                .map(|base_meta| (base_meta, current, request.expected_metadata_location.as_str())),
            &request.new_metadata_location,
        )
        .map_err(metadata_history_conflict)?
        {
            let historical = reader
                .read_object_limited(&request.table_bucket, &history_object, TABLE_METADATA_JSON_MAX_SIZE)
                .await
                .or_else(|err| match err {
                    TableCatalogStoreError::NotFound(_) => Ok(None),
                    err => Err(metadata_history_conflict(err)),
                })?
                .ok_or_else(|| {
                    TableCatalogStoreError::Conflict(format!(
                        "target required metadata history object is missing: {history_object}"
                    ))
                })?;
            let historical = decode_table_metadata_json(&history_object, &historical.data).map_err(metadata_history_conflict)?;
            validate_backup_reference_table_metadata(&target, &history_object, &historical, false)
                .map_err(metadata_history_conflict)?;
        }
        if let Some((graph, publication)) = graph {
            graph.validate_for_commit(&target, base.as_ref(), &candidate, publication)?;
        } else {
            validate_table_snapshot_changes(
                &TableSnapshotGraphValidationContext::with_reader(backend, &current.table_bucket, &target, reader),
                base.as_ref(),
                &candidate,
            )
            .await?;
        }
        let descriptor = iceberg_format_descriptor(candidate_ref.clone(), &candidate, &request.requirements)?;
        let base_descriptor = base_ref
            .as_ref()
            .zip(base.as_ref())
            .map(|(reference, metadata)| iceberg_format_descriptor(reference.clone(), metadata, &request.requirements))
            .transpose()?;
        let mut expected = current.clone();
        expected.version_token.clone_from(&request.expected_version_token);
        expected.metadata_location.clone_from(&request.expected_metadata_location);
        let parts = CatalogCommitParts {
            resource_identity: CatalogResourceIdentity::try_table(
                current.table_bucket.clone(),
                bucket_incarnation,
                rustfs_storage_api::bucket::ManagedTableId::try_new(current.table_id.clone())
                    .map_err(|err| TableCatalogStoreError::Invalid(err.to_string()))?,
            )?,
            namespace: parse_namespace_for_store(&request.namespace)?,
            name: CatalogName::from(&parse_table_for_store(&request.table)?),
            expected_head: CatalogExpectedHead::from_entry(&expected, base_ref, base_descriptor)?,
            commit_id: CatalogCommitId::try_new(request.commit_id)?,
            operation: request.operation,
            idempotency_key: request.idempotency_key,
            writer: request.writer,
        };
        PreparedCatalogCommit::try_from_validated_parts(
            parts,
            candidate_ref,
            descriptor,
            CatalogEntryUpdates::try_new(state.warehouse_location, state.format_version)?,
            serde_json::to_vec(&request.requirements).map_err(|err| {
                TableCatalogStoreError::Invalid(format!("failed to encode Iceberg compatibility requirements: {err}"))
            })?,
        )?
        .with_request_fingerprint(request.request_fingerprint)
    })
}

fn iceberg_format_descriptor(
    reference: CatalogMetadataRef,
    metadata: &serde_json::Value,
    requirements: &[serde_json::Value],
) -> TableCatalogStoreResult<CatalogFormatDescriptor> {
    let version = table_metadata_format_version(metadata)?;
    let payload = serde_json::to_vec(&serde_json::json!({
        "canonical_json_sha256": canonical_json_sha256(metadata)?,
        "requirements": requirements,
        "table_uuid": table_metadata_uuid(metadata)?,
        "format_version": version,
    }))
    .map_err(|err| TableCatalogStoreError::Invalid(format!("failed to encode Iceberg descriptor: {err}")))?;
    CatalogFormatDescriptor::try_new(1, CatalogFormat::Iceberg, version, reference, payload)
}

#[async_trait::async_trait]
pub trait IcebergCatalogCommit: Send + Sync {
    #[cfg(any(test, feature = "test-support"))]
    async fn commit_table(&self, request: TableCommitRequest) -> TableCatalogStoreResult<TableCommitResult>;
    async fn commit_table_with_publication(
        &self,
        request: TableCommitRequest,
        publication: &(dyn TableCommitPublication + Sync),
    ) -> TableCatalogStoreResult<TableCommitResult>;
    async fn commit_table_with_validated_graph(
        &self,
        request: TableCommitRequest,
        graph: ValidatedIcebergSnapshotGraph,
        publication: &(dyn IcebergGraphPublication + Sync),
    ) -> TableCatalogStoreResult<TableCommitResult>;

    /// Attempts bounded inline best-effort deletion of eligible dropped metadata.
    /// Remaining candidates can be reclaimed by periodic table metadata maintenance.
    ///
    /// # Errors
    /// Returns storage or publication errors for the cleanup only. The commit is already published.
    async fn cleanup_dropped_metadata_after_commit(
        &self,
        _entry: &TableEntry,
        _dropped: Vec<String>,
        _authorizer: &dyn PostCommitMetadataCleanupAuthorizer,
    ) -> TableCatalogStoreResult<PostCommitMetadataCleanupOutcome> {
        Ok(PostCommitMetadataCleanupOutcome::default())
    }

    async fn replace_view(&self, request: ViewCommitRequest) -> TableCatalogStoreResult<ViewCommitResult>;

    async fn replace_view_with_publication(
        &self,
        request: ViewCommitRequest,
        table_bucket_fence_required: bool,
        publication: &(dyn TableCommitPublication + Sync),
    ) -> TableCatalogStoreResult<ViewCommitResult> {
        if table_bucket_fence_required {
            publication.begin_table_bucket(&request.table_bucket).await?;
            if !publication.holds_table_bucket(&request.table_bucket) {
                return Err(TableCatalogStoreError::Internal(
                    "view replacement requires a table-bucket publication fence".to_string(),
                ));
            }
        }
        publication
            .prepare(&request.table_bucket, &request.namespace, &request.view)
            .await?;
        if !publication.holds_table(&request.table_bucket, &request.namespace, &request.view) {
            return Err(TableCatalogStoreError::Internal(
                "view replacement requires a view publication fence".to_string(),
            ));
        }
        let _publication_completion = TableCommitPublicationCompletion::new(publication);
        self.replace_view(request).await
    }
}

struct IcebergCommitPreparation<'a, B> {
    backend: &'a B,
    request: TableCommitRequest,
    graph: Option<(&'a ValidatedIcebergSnapshotGraph, &'a (dyn IcebergGraphPublication + Sync))>,
}

#[async_trait::async_trait]
impl<B: TableCatalogObjectBackend> CatalogCommitPreparation for IcebergCommitPreparation<'_, B> {
    async fn prepare(
        &self,
        current: &TableEntry,
        reader: &dyn CatalogObjectReader,
    ) -> TableCatalogStoreResult<PreparedCatalogCommit> {
        let incarnation = self.backend.read_table_bucket_incarnation(&self.request.table_bucket).await?;
        prepare_iceberg_commit(self.backend, reader, self.graph, current, incarnation, self.request.clone()).await
    }
}

#[async_trait::async_trait]
impl<B: TableCatalogObjectBackend> IcebergCatalogCommit for ObjectTableCatalogStore<B> {
    #[cfg(any(test, feature = "test-support"))]
    async fn commit_table(&self, request: TableCommitRequest) -> TableCatalogStoreResult<TableCommitResult> {
        let publication = crate::store::TableCommitLockPublication::new(&self.backend, &self.paths);
        self.commit_table_with_publication(request, &publication).await
    }
    async fn commit_table_with_publication(
        &self,
        request: TableCommitRequest,
        publication: &(dyn TableCommitPublication + Sync),
    ) -> TableCatalogStoreResult<TableCommitResult> {
        commit_iceberg_with_graph(self, request, publication, None).await
    }

    async fn commit_table_with_validated_graph(
        &self,
        request: TableCommitRequest,
        graph: ValidatedIcebergSnapshotGraph,
        publication: &(dyn IcebergGraphPublication + Sync),
    ) -> TableCatalogStoreResult<TableCommitResult> {
        commit_iceberg_with_graph(self, request, publication, Some((&graph, publication))).await
    }

    async fn cleanup_dropped_metadata_after_commit(
        &self,
        entry: &TableEntry,
        dropped: Vec<String>,
        authorizer: &dyn PostCommitMetadataCleanupAuthorizer,
    ) -> TableCatalogStoreResult<PostCommitMetadataCleanupOutcome> {
        crate::maintenance::post_commit_cleanup::cleanup_dropped_metadata(self, entry, dropped, authorizer).await
    }

    async fn replace_view(&self, request: ViewCommitRequest) -> TableCatalogStoreResult<ViewCommitResult> {
        let publication = TableCommitLockPublication::new(&self.backend, &self.paths);
        self.replace_view_with_publication(request, true, &publication).await
    }

    async fn replace_view_with_publication(
        &self,
        request: ViewCommitRequest,
        table_bucket_fence_required: bool,
        publication: &(dyn TableCommitPublication + Sync),
    ) -> TableCatalogStoreResult<ViewCommitResult> {
        let namespace = parse_namespace_for_store(&request.namespace)?;
        let view = parse_table_for_store(&request.view)?;
        let _migration_guard = if table_bucket_fence_required {
            self.begin_table_bucket_with_migration_permit(&request.table_bucket, publication)
                .await?
        } else {
            match publication.catalog_migration_read_permit_status() {
                Some(true) => {
                    self.ensure_object_backed_catalog_write_permit_after_lock(&request.table_bucket)
                        .await?;
                    None
                }
                Some(false) => {
                    return Err(TableCatalogStoreError::Conflict(
                        "table-bucket catalog migration read permit was lost".to_string(),
                    ));
                }
                None => Some(self.acquire_object_backed_catalog_write_permit(&request.table_bucket).await?),
            }
        };
        if table_bucket_fence_required && !publication.holds_table_bucket(&request.table_bucket) {
            return Err(TableCatalogStoreError::Internal(
                "view replacement requires a table-bucket publication fence".to_string(),
            ));
        }
        if publication.holds_table_bucket(&request.table_bucket) {
            self.recover_active_table_rename(&request.table_bucket, publication).await?;
        } else {
            self.ensure_no_active_table_rename(&request.table_bucket).await?;
        }
        let namespace_path = self.paths.namespace_entry_path(&request.table_bucket, &namespace);
        let _namespace_guard = self
            .backend
            .acquire_write_lock(self.catalog_bucket(), &namespace_path)
            .await?;
        let view_path = self.paths.view_entry_path(&request.table_bucket, &namespace, &view);
        let _guard = self.backend.acquire_write_lock(self.catalog_bucket(), &view_path).await?;
        // Preserve catalog -> publication -> object lock order across rolling upgrades.
        publication
            .prepare(&request.table_bucket, &request.namespace, &request.view)
            .await?;
        if !publication.holds_table(&request.table_bucket, &request.namespace, &request.view) {
            return Err(TableCatalogStoreError::Internal(
                "view replacement requires a table publication fence".to_string(),
            ));
        }
        let _publication_completion = TableCommitPublicationCompletion::new(publication);
        let Some((current, current_etag)) = self
            .read_view_with_etag_unlocked(&request.table_bucket, &namespace, &view)
            .await?
        else {
            return Err(TableCatalogStoreError::NotFound(format!(
                "view {}/{}/{}",
                request.table_bucket, request.namespace, request.view
            )));
        };
        if current.state != TableCatalogEntryState::Active {
            return Err(TableCatalogStoreError::NotFound(format!(
                "view {}/{}/{}",
                request.table_bucket, request.namespace, request.view
            )));
        }
        if current.version_token != request.expected_version_token {
            return Err(TableCatalogStoreError::Conflict(
                "current view version token does not match expected token".to_string(),
            ));
        }
        if current.metadata_location != request.expected_metadata_location {
            return Err(TableCatalogStoreError::Conflict(
                "current view metadata location does not match expected location".to_string(),
            ));
        }
        if !is_valid_view_metadata_location(&namespace, &view, &request.new_metadata_location) {
            return Err(TableCatalogStoreError::Invalid(
                "new metadata location must be inside the view metadata directory".to_string(),
            ));
        }
        let Some(new_metadata_object) = self
            .backend
            .read_object_limited(&request.table_bucket, &request.new_metadata_location, TABLE_METADATA_JSON_MAX_SIZE)
            .await?
        else {
            return Err(TableCatalogStoreError::NotFound(format!(
                "new view metadata object {}",
                request.new_metadata_location
            )));
        };
        let table_bucket = request.table_bucket.clone();
        let metadata_location = request.new_metadata_location.clone();
        let next_warehouse_location = tokio::task::spawn_blocking(move || {
            view_metadata_warehouse_location(&table_bucket, &metadata_location, &new_metadata_object)
        })
        .await
        .map_err(|err| TableCatalogStoreError::Internal(format!("view metadata parser task failed: {err}")))??;
        let warehouse_relocation = next_warehouse_location
            .as_deref()
            .is_some_and(|location| location != current.warehouse_location);
        if warehouse_relocation && !publication.holds_table_bucket(&request.table_bucket) {
            return Err(TableCatalogStoreError::Internal(
                "view warehouse relocation requires a table-bucket publication fence".to_string(),
            ));
        }

        let mut next = current;
        next.metadata_location = request.new_metadata_location;
        if let Some(warehouse_location) = next_warehouse_location {
            next.warehouse_location = warehouse_location;
        }
        next.version_token = format!("token-{}", Uuid::new_v4());
        next.generation = next.generation.saturating_add(1);
        if !publication.holds_table(&request.table_bucket, &request.namespace, &request.view)
            || ((table_bucket_fence_required || warehouse_relocation) && !publication.holds_table_bucket(&request.table_bucket))
        {
            return Err(TableCatalogStoreError::Internal(
                "view replacement publication fence was lost before catalog update".to_string(),
            ));
        }
        let write_result = self
            .write_entry_unlocked_with_lock_guard(
                self.catalog_bucket(),
                &view_path,
                &next,
                TableCatalogPutPrecondition::IfMatch(current_etag),
                &_guard,
            )
            .await;
        if let Err(err) = write_result {
            match self
                .read_view_with_etag_unlocked(&request.table_bucket, &namespace, &view)
                .await
            {
                Ok(Some((persisted, _))) if persisted == next => {}
                Ok(_) => return Err(err),
                Err(read_err) => {
                    tracing::warn!(
                        table_bucket = %request.table_bucket,
                        namespace = %request.namespace,
                        view = %request.view,
                        error = %read_err,
                        "failed to verify view state after an ambiguous catalog update"
                    );
                    return Err(err);
                }
            }
        }
        Ok(ViewCommitResult { view: next })
    }
}

fn commit_iceberg_with_graph<'a, B: TableCatalogObjectBackend>(
    store: &'a ObjectTableCatalogStore<B>,
    request: TableCommitRequest,
    publication: &'a (dyn TableCommitPublication + Sync),
    graph: Option<IcebergGraphPublicationRef<'a>>,
) -> BoxFuture<'a, TableCatalogStoreResult<TableCommitResult>> {
    Box::pin(async move {
        let compatibility =
            CatalogJsonArray::from_canonical_bytes(&serde_json::to_vec(&request.requirements).map_err(|err| {
                TableCatalogStoreError::Invalid(format!("failed to encode Iceberg compatibility requirements: {err}"))
            })?)?;
        let fields = CatalogCommitFields {
            table_bucket: request.table_bucket.clone(),
            namespace: request.namespace.clone(),
            table: request.table.clone(),
            commit_id: request.commit_id.clone(),
            idempotency_key: request.idempotency_key.clone(),
            operation: request.operation.clone(),
            expected_version_token: request.expected_version_token.clone(),
            expected_metadata_location: request.expected_metadata_location.clone(),
            new_metadata_location: request.new_metadata_location.clone(),
            writer: request.writer.clone(),
            request_fingerprint: request.request_fingerprint.clone(),
        };
        let preparation = IcebergCommitPreparation {
            backend: &store.backend,
            request,
            graph,
        };
        store
            .commit_catalog_with_preparation(
                CatalogCommitInput::Pending {
                    fields: Box::new(fields),
                    compatibility,
                    preparation: &preparation,
                },
                publication,
            )
            .await
    })
}

#[async_trait::async_trait]
impl<B: TableCatalogObjectBackend> IcebergCatalogCommit for ConfiguredTableCatalogStore<B> {
    #[cfg(any(test, feature = "test-support"))]
    async fn commit_table(&self, request: TableCommitRequest) -> TableCatalogStoreResult<TableCommitResult> {
        match self {
            Self::ObjectBacked(store) => store.commit_table(request).await,
        }
    }
    async fn commit_table_with_publication(
        &self,
        request: TableCommitRequest,
        publication: &(dyn TableCommitPublication + Sync),
    ) -> TableCatalogStoreResult<TableCommitResult> {
        match self {
            Self::ObjectBacked(store) => store.commit_table_with_publication(request, publication).await,
        }
    }
    async fn commit_table_with_validated_graph(
        &self,
        request: TableCommitRequest,
        graph: ValidatedIcebergSnapshotGraph,
        publication: &(dyn IcebergGraphPublication + Sync),
    ) -> TableCatalogStoreResult<TableCommitResult> {
        match self {
            Self::ObjectBacked(store) => store.commit_table_with_validated_graph(request, graph, publication).await,
        }
    }
    async fn cleanup_dropped_metadata_after_commit(
        &self,
        entry: &TableEntry,
        dropped: Vec<String>,
        authorizer: &dyn PostCommitMetadataCleanupAuthorizer,
    ) -> TableCatalogStoreResult<PostCommitMetadataCleanupOutcome> {
        match self {
            Self::ObjectBacked(store) => store.cleanup_dropped_metadata_after_commit(entry, dropped, authorizer).await,
        }
    }

    async fn replace_view(&self, request: ViewCommitRequest) -> TableCatalogStoreResult<ViewCommitResult> {
        match self {
            Self::ObjectBacked(store) => store.replace_view(request).await,
        }
    }

    async fn replace_view_with_publication(
        &self,
        request: ViewCommitRequest,
        table_bucket_fence_required: bool,
        publication: &(dyn TableCommitPublication + Sync),
    ) -> TableCatalogStoreResult<ViewCommitResult> {
        match self {
            Self::ObjectBacked(store) => {
                store
                    .replace_view_with_publication(request, table_bucket_fence_required, publication)
                    .await
            }
        }
    }
}

#[cfg(any(test, feature = "test-support"))]
pub trait IcebergPreparedCommitExt {
    fn legacy_request(&self) -> TableCatalogStoreResult<TableCommitRequest>;
}

#[cfg(any(test, feature = "test-support"))]
impl IcebergPreparedCommitExt for PreparedCatalogCommit {
    fn legacy_request(&self) -> TableCatalogStoreResult<TableCommitRequest> {
        let fields = CatalogCommitFields::from_prepared(self);
        Ok(TableCommitRequest {
            request_fingerprint: fields.request_fingerprint,
            table_bucket: fields.table_bucket,
            namespace: fields.namespace,
            table: fields.table,
            commit_id: fields.commit_id,
            idempotency_key: fields.idempotency_key,
            operation: fields.operation,
            expected_version_token: fields.expected_version_token,
            expected_metadata_location: fields.expected_metadata_location,
            new_metadata_location: fields.new_metadata_location,
            requirements: CatalogJsonArray::from_canonical_bytes(self.legacy_requirements())?.into_values(),
            writer: fields.writer,
        })
    }
}
