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

use crate::*;
use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use futures::future::BoxFuture;

mod delete_manifests;
pub(crate) use delete_manifests::*;

#[derive(Debug)]
struct TableSnapshotExpirationDraft {
    snapshot_id: Option<i64>,
    sequence_number: Option<i64>,
    timestamp_ms: Option<i64>,
    manifest_list: Option<String>,
    reasons: BTreeSet<TableSnapshotExpirationReason>,
}

pub fn table_snapshot_expiration_report(
    table_bucket: &str,
    namespace: &Namespace,
    table: &IdentifierSegment,
    entry: &TableEntry,
    current_metadata: &serde_json::Value,
    config: TableSnapshotExpirationConfig,
    now: OffsetDateTime,
) -> TableSnapshotExpirationReport {
    let current_snapshot_id = current_metadata
        .get("current-snapshot-id")
        .and_then(serde_json::Value::as_i64);
    let expiration_watermark_ms = unix_timestamp_millis(now).saturating_sub(config.max_snapshot_age_ms);
    let (protected_ref_snapshot_ids, user_defined_ref_snapshot_ids, ref_retention_conflict_snapshot_ids) =
        snapshot_expiration_ref_state(current_metadata, current_snapshot_id);
    let table_retention_property_conflict = snapshot_expiration_table_property_conflicts(current_metadata, &config);

    let mut drafts = snapshot_expiration_drafts(current_metadata, current_snapshot_id);
    mark_recent_snapshots_to_keep(&mut drafts, config.min_snapshots_to_keep);

    let mut snapshot_reports = Vec::with_capacity(drafts.len());
    for mut draft in drafts {
        if let Some(snapshot_id) = draft.snapshot_id {
            if protected_ref_snapshot_ids.contains(&snapshot_id) {
                draft.reasons.insert(TableSnapshotExpirationReason::ProtectedSnapshotRef);
            }
            if user_defined_ref_snapshot_ids.contains(&snapshot_id) {
                draft.reasons.insert(TableSnapshotExpirationReason::UserDefinedSnapshotRef);
            }
            if ref_retention_conflict_snapshot_ids.contains(&snapshot_id) {
                draft
                    .reasons
                    .insert(TableSnapshotExpirationReason::SnapshotRefRetentionConflict);
            }
        }
        if table_retention_property_conflict {
            draft
                .reasons
                .insert(TableSnapshotExpirationReason::TableRetentionPropertyConflict);
        }

        let state = if snapshot_expiration_requires_manual_review(&draft.reasons) {
            TableSnapshotExpirationSnapshotState::ManualReviewRequired
        } else if snapshot_expiration_is_retained(&draft.reasons) {
            TableSnapshotExpirationSnapshotState::Retained
        } else if let Some(timestamp_ms) = draft.timestamp_ms {
            if timestamp_ms <= expiration_watermark_ms {
                draft.reasons.insert(TableSnapshotExpirationReason::SnapshotAgeExpired);
                TableSnapshotExpirationSnapshotState::ExpirationCandidate
            } else {
                draft
                    .reasons
                    .insert(TableSnapshotExpirationReason::SnapshotAgeWithinRetention);
                TableSnapshotExpirationSnapshotState::Retained
            }
        } else {
            draft.reasons.insert(TableSnapshotExpirationReason::MissingSnapshotTimestamp);
            TableSnapshotExpirationSnapshotState::ManualReviewRequired
        };

        snapshot_reports.push(TableSnapshotExpirationSnapshotReport {
            snapshot_id: draft.snapshot_id,
            sequence_number: draft.sequence_number,
            timestamp_ms: draft.timestamp_ms,
            manifest_list: draft.manifest_list,
            state,
            reasons: draft.reasons.into_iter().collect(),
        });
    }

    let retained_snapshot_count = snapshot_reports
        .iter()
        .filter(|snapshot| snapshot.state == TableSnapshotExpirationSnapshotState::Retained)
        .count();
    let expiration_candidate_count = snapshot_reports
        .iter()
        .filter(|snapshot| snapshot.state == TableSnapshotExpirationSnapshotState::ExpirationCandidate)
        .count();
    let manual_review_count = snapshot_reports
        .iter()
        .filter(|snapshot| snapshot.state == TableSnapshotExpirationSnapshotState::ManualReviewRequired)
        .count();

    TableSnapshotExpirationReport {
        table_bucket: table_bucket.to_string(),
        namespace: namespace.public_name(),
        table: table.as_str().to_string(),
        table_id: entry.table_id.clone(),
        current_metadata_location: entry.metadata_location.clone(),
        current_snapshot_id,
        config,
        expiration_watermark_ms,
        retained_snapshot_count,
        expiration_candidate_count,
        manual_review_count,
        expired_snapshot_ids: Vec::new(),
        committed_metadata_location: None,
        snapshot_reports,
    }
}

#[derive(Debug, Clone)]
struct TableCompactionDataFileCandidate {
    location: String,
    size_bytes: u64,
    rewrite_prefix: String,
    sort_order_id: Option<i32>,
}

#[derive(Default)]
struct CompactionManifestPlanning {
    candidates: Vec<TableCompactionDataFileCandidate>,
    delete_inventory: Option<CompactionDeleteInventory>,
    row_level_planning: TableRowLevelMaintenancePlanningReport,
}

#[cfg_attr(test, derive(Debug))]
pub struct CompactedParquetFile {
    pub data: Vec<u8>,
    pub record_count: u64,
}

#[derive(Debug, Clone)]
pub struct CompactedDataFile {
    pub object_key: String,
    pub file_path: String,
    pub file_size_bytes: u64,
    pub record_count: u64,
    pub partition_spec_id: i32,
    pub partition: Vec<(String, apache_avro::types::Value)>,
    pub sort_order_id: Option<i32>,
    pub status: i32,
    pub snapshot_id: i64,
    pub sequence_number: i64,
    pub file_sequence_number: i64,
}

pub struct CompactionManifestListSummary<'a> {
    pub manifest_path: &'a str,
    pub manifest_length: u64,
    pub partition_spec_id: i32,
    pub snapshot_id: i64,
    pub sequence_number: i64,
    pub added_files_count: usize,
    pub existing_files_count: usize,
    pub added_rows_count: u64,
    pub existing_rows_count: u64,
}

pub fn table_compaction_planning_report<'a, B>(
    backend: &'a B,
    table_bucket: &'a str,
    namespace: &'a Namespace,
    table: &'a IdentifierSegment,
    entry: &'a TableEntry,
    current_metadata: &'a serde_json::Value,
    config: TableCompactionPlanningConfig,
) -> BoxFuture<'a, TableCatalogStoreResult<TableCompactionPlanningReport>>
where
    B: TableCatalogObjectBackend,
{
    Box::pin(async move {
        prepare_table_compaction(backend, table_bucket, namespace, table, entry, current_metadata, config)
            .await
            .map(|(report, _, _)| report)
    })
}

pub(crate) type CompactionDeleteScope = BTreeMap<usize, BTreeSet<String>>;

type PreparedTableCompaction = (
    TableCompactionPlanningReport,
    Option<CompactionDeleteInventory>,
    Vec<CompactionDeleteScope>,
);

pub(crate) fn prepare_table_compaction<'a, B>(
    backend: &'a B,
    table_bucket: &'a str,
    namespace: &'a Namespace,
    table: &'a IdentifierSegment,
    entry: &'a TableEntry,
    current_metadata: &'a serde_json::Value,
    config: TableCompactionPlanningConfig,
) -> BoxFuture<'a, TableCatalogStoreResult<PreparedTableCompaction>>
where
    B: TableCatalogObjectBackend,
{
    Box::pin(async move {
        let current_snapshot_id = current_metadata
            .get("current-snapshot-id")
            .and_then(serde_json::Value::as_i64);
        let warehouse_object_prefix = table_warehouse_object_prefix(entry).ok();
        let mut delete_inventory = None;
        let mut delete_scopes = Vec::new();
        let mut snapshot_reports = Vec::new();
        let mut candidates = Vec::new();
        let mut rewrite_groups = Vec::new();
        let mut row_level_planning = TableRowLevelMaintenancePlanningReport::default();

        if let Some(current_snapshot_id) = current_snapshot_id {
            let current_snapshot = current_metadata
                .get("snapshots")
                .and_then(serde_json::Value::as_array)
                .into_iter()
                .flatten()
                .find(|snapshot| {
                    snapshot
                        .get("snapshot-id")
                        .and_then(serde_json::Value::as_i64)
                        .is_some_and(|snapshot_id| snapshot_id == current_snapshot_id)
                });
            match current_snapshot {
                Some(snapshot) => {
                    let manifest_list = snapshot
                        .get("manifest-list")
                        .and_then(serde_json::Value::as_str)
                        .map(ToString::to_string);
                    match manifest_list.as_deref() {
                        Some(manifest_list) => {
                            let planning = match compaction_data_file_candidates(
                                backend,
                                entry,
                                warehouse_object_prefix.as_deref(),
                                manifest_list,
                                current_metadata,
                                &config,
                            )
                            .await?
                            {
                                Some(planning) => planning,
                                None => {
                                    snapshot_reports.push(TableCompactionSnapshotReport {
                                        snapshot_id: Some(current_snapshot_id),
                                        manifest_list: Some(manifest_list.to_string()),
                                        status: TableCompactionPlanningStatus::ManualReviewRequired,
                                        reasons: vec![
                                            TableCompactionPlanningReason::ManifestList,
                                            TableCompactionPlanningReason::ManifestAvroReaderUnavailable,
                                        ],
                                    });
                                    CompactionManifestPlanning::default()
                                }
                            };
                            row_level_planning = planning.row_level_planning;
                            delete_inventory = planning.delete_inventory;
                            candidates = planning.candidates;
                            if row_level_planning.status == TableRowLevelMaintenancePlanningStatus::ManualReviewRequired
                                && delete_inventory.is_none()
                                && snapshot_reports.is_empty()
                            {
                                snapshot_reports.push(TableCompactionSnapshotReport {
                                    snapshot_id: Some(current_snapshot_id),
                                    manifest_list: Some(manifest_list.to_string()),
                                    status: TableCompactionPlanningStatus::ManualReviewRequired,
                                    reasons: compaction_row_level_planning_reasons(&row_level_planning),
                                });
                            } else if !candidates.is_empty() && snapshot_reports.is_empty() {
                                (rewrite_groups, delete_scopes) =
                                    compaction_rewrite_groups(&candidates, &config, delete_inventory.as_ref())?;
                                let (status, reasons) = if rewrite_groups.is_empty() {
                                    (
                                        TableCompactionPlanningStatus::NoCandidates,
                                        vec![
                                            TableCompactionPlanningReason::ManifestList,
                                            TableCompactionPlanningReason::ManifestFile,
                                        ],
                                    )
                                } else {
                                    (
                                        TableCompactionPlanningStatus::RewriteCandidates,
                                        vec![
                                            TableCompactionPlanningReason::ManifestList,
                                            TableCompactionPlanningReason::ManifestFile,
                                            TableCompactionPlanningReason::SmallDataFile,
                                            TableCompactionPlanningReason::RewriteGroup,
                                        ],
                                    )
                                };
                                snapshot_reports.push(TableCompactionSnapshotReport {
                                    snapshot_id: Some(current_snapshot_id),
                                    manifest_list: Some(manifest_list.to_string()),
                                    status,
                                    reasons,
                                });
                            }
                        }
                        None => snapshot_reports.push(TableCompactionSnapshotReport {
                            snapshot_id: Some(current_snapshot_id),
                            manifest_list: None,
                            status: TableCompactionPlanningStatus::ManualReviewRequired,
                            reasons: vec![TableCompactionPlanningReason::MissingManifestList],
                        }),
                    }
                }
                None => snapshot_reports.push(TableCompactionSnapshotReport {
                    snapshot_id: Some(current_snapshot_id),
                    manifest_list: None,
                    status: TableCompactionPlanningStatus::ManualReviewRequired,
                    reasons: vec![TableCompactionPlanningReason::MissingCurrentSnapshot],
                }),
            }
        }

        let manual_review_count = snapshot_reports
            .iter()
            .filter(|snapshot| snapshot.status == TableCompactionPlanningStatus::ManualReviewRequired)
            .count();
        let status = if manual_review_count > 0 {
            TableCompactionPlanningStatus::ManualReviewRequired
        } else if rewrite_groups.is_empty() {
            TableCompactionPlanningStatus::NoCandidates
        } else {
            TableCompactionPlanningStatus::RewriteCandidates
        };

        Ok((
            TableCompactionPlanningReport {
                table_bucket: table_bucket.to_string(),
                namespace: namespace.public_name(),
                table: table.as_str().to_string(),
                table_id: entry.table_id.clone(),
                current_metadata_location: entry.metadata_location.clone(),
                current_snapshot_id,
                config,
                status,
                candidate_file_count: candidates.len(),
                rewrite_group_count: rewrite_groups.len(),
                manual_review_count,
                committed_metadata_location: None,
                row_level_planning,
                rewrite_groups,
                snapshot_reports,
            },
            delete_inventory,
            delete_scopes,
        ))
    })
}

fn compaction_data_file_candidates<'a, B>(
    backend: &'a B,
    entry: &'a TableEntry,
    warehouse_object_prefix: Option<&'a str>,
    manifest_list: &'a str,
    current_metadata: &'a serde_json::Value,
    config: &'a TableCompactionPlanningConfig,
) -> BoxFuture<'a, TableCatalogStoreResult<Option<CompactionManifestPlanning>>>
where
    B: TableCatalogObjectBackend,
{
    Box::pin(async move {
        let Ok(list_bytes) = read_compaction_manifest_list(backend, entry, warehouse_object_prefix, manifest_list).await else {
            return Ok(None);
        };
        let (list_bytes, manifest_list, has_deletes) = tokio::task::spawn_blocking(move || {
            let (parsed, has_deletes) = decode_compaction_manifest_list(&list_bytes)?;
            Ok::<_, TableCatalogStoreError>((list_bytes, parsed, has_deletes))
        })
        .await
        .map_err(|e| TableCatalogStoreError::Internal(format!("compaction manifest-list parser: {e}")))??;
        if has_deletes {
            let inventory = compaction_delete_inventory(backend, entry, current_metadata, list_bytes, &manifest_list).await?;
            return plan_delete_inventory(entry, warehouse_object_prefix, inventory, config).map(Some);
        }
        Ok(
            ordinary_compaction_candidates(backend, entry, warehouse_object_prefix, manifest_list, config)
                .await
                .ok(),
        )
    })
}

fn decode_compaction_manifest_list(bytes: &[u8]) -> TableCatalogStoreResult<(DecodedManifestList, bool)> {
    let parsed = decode_manifest_list_avro(bytes)?;
    let has_deletes = parsed.references.iter().any(|descriptor| descriptor.content == Some(1));
    if parsed
        .references
        .iter()
        .any(|descriptor| descriptor.format_version == 2 && !matches!(descriptor.content, Some(0 | 1)))
    {
        return Err(TableCatalogStoreError::Invalid("invalid v2 manifest list content".into()));
    }
    // A renamed or mistyped content field cannot classify a standard
    // manifest list as an ordinary data-only list.
    if has_deletes || has_v2_manifest_list_markers(bytes)? {
        validate_v2_layout(bytes, None)?;
    }
    Ok((parsed, has_deletes))
}

fn has_v2_manifest_list_markers(bytes: &[u8]) -> TableCatalogStoreResult<bool> {
    let reader = apache_avro::Reader::new(bytes)
        .map_err(|err| TableCatalogStoreError::Invalid(format!("invalid compaction manifest list header: {err}")))?;
    let header_v2 = reader.user_metadata().get("format-version").map(Vec::as_slice) == Some(b"2");
    let field_ids_v2 = matches!(reader.writer_schema(), apache_avro::Schema::Record(record) if record.fields.iter().any(|field|
        matches!(field.custom_attributes.get("field-id").and_then(serde_json::Value::as_i64), Some(515..=517))
    ));
    Ok(header_v2 || field_ids_v2)
}

async fn read_compaction_manifest_list<B: TableCatalogObjectBackend>(
    backend: &B,
    entry: &TableEntry,
    warehouse_object_prefix: Option<&str>,
    manifest_list: &str,
) -> TableCatalogStoreResult<Vec<u8>> {
    let table_bucket = &entry.table_bucket;
    let Some(manifest_list_key) = table_catalog_object_key_from_location(table_bucket, manifest_list) else {
        return Err(TableCatalogStoreError::Invalid(
            "compaction manifest list must be inside the table bucket".to_string(),
        ));
    };
    if table_maintenance_object_kind_for_entry(entry, warehouse_object_prefix, &manifest_list_key)
        != Some(TableMetadataMaintenanceObjectKind::ManifestList)
    {
        return Err(TableCatalogStoreError::Invalid(
            "compaction manifest list must be inside the table metadata directory".to_string(),
        ));
    }
    backend
        .read_object_limited(table_bucket, &manifest_list_key, TABLE_MANIFEST_AVRO_MAX_SIZE)
        .await?
        .map(|object| object.data)
        .ok_or_else(|| TableCatalogStoreError::NotFound(format!("compaction manifest list {manifest_list_key}")))
}

async fn ordinary_compaction_candidates<B: TableCatalogObjectBackend>(
    backend: &B,
    entry: &TableEntry,
    warehouse_object_prefix: Option<&str>,
    manifest_list: DecodedManifestList,
    config: &TableCompactionPlanningConfig,
) -> TableCatalogStoreResult<CompactionManifestPlanning> {
    let table_bucket = &entry.table_bucket;
    let mut planning = CompactionManifestPlanning::default();
    for manifest in manifest_list.references {
        let manifest_location = manifest.manifest_path;
        let Some(manifest_key) = table_catalog_object_key_from_location(table_bucket, &manifest_location) else {
            return Err(TableCatalogStoreError::Invalid(
                "compaction manifest must be inside the table bucket".to_string(),
            ));
        };
        if table_maintenance_object_kind_for_entry(entry, warehouse_object_prefix, &manifest_key)
            != Some(TableMetadataMaintenanceObjectKind::ManifestFile)
        {
            return Err(TableCatalogStoreError::Invalid(
                "compaction manifest must be inside the table metadata directory".to_string(),
            ));
        }
        let Some(manifest_object) = backend
            .read_object_limited(table_bucket, &manifest_key, TABLE_MANIFEST_AVRO_MAX_SIZE)
            .await?
        else {
            return Err(TableCatalogStoreError::NotFound(format!("compaction manifest {manifest_key}")));
        };
        for reference in decode_manifest_avro_async(manifest_object.data).await?.references {
            if reference.object_kind != TableMetadataMaintenanceObjectKind::DataFile {
                record_compaction_row_level_delete_file(
                    backend,
                    entry,
                    warehouse_object_prefix,
                    &mut planning.row_level_planning,
                    &reference,
                )
                .await?;
                continue;
            }
            validate_compaction_manifest_entry_status(reference.entry_status)?;
            let Some(data_key) = table_catalog_object_key_from_location(table_bucket, &reference.location) else {
                return Err(TableCatalogStoreError::Invalid(
                    "compaction data file must be inside the table bucket".to_string(),
                ));
            };
            if table_maintenance_object_kind_for_entry(entry, warehouse_object_prefix, &data_key)
                != Some(TableMetadataMaintenanceObjectKind::DataFile)
            {
                return Err(TableCatalogStoreError::Invalid(
                    "compaction data file must be inside the table data directory".to_string(),
                ));
            }
            let Some(data_metadata) = backend.object_metadata(table_bucket, &data_key).await? else {
                return Err(TableCatalogStoreError::NotFound(format!("compaction data file {data_key}")));
            };
            let size_bytes = data_metadata.size;
            if size_bytes <= config.small_file_threshold_bytes {
                planning.candidates.push(TableCompactionDataFileCandidate {
                    rewrite_prefix: compaction_data_file_rewrite_prefix_for_entry(entry, warehouse_object_prefix, &data_key)
                        .unwrap_or_else(|| data_key.clone()),
                    location: data_key,
                    size_bytes,
                    sort_order_id: reference.sort_order_id,
                });
            }
        }
    }
    Ok(planning)
}

fn plan_delete_inventory(
    entry: &TableEntry,
    warehouse_object_prefix: Option<&str>,
    inventory: CompactionDeleteInventory,
    config: &TableCompactionPlanningConfig,
) -> TableCatalogStoreResult<CompactionManifestPlanning> {
    let mut planning = CompactionManifestPlanning::default();
    let report = &mut planning.row_level_planning;
    // The existing report type describes the manual maintenance step. Parquet validation
    // still runs at execution time, even when manifest metadata permits a rewrite plan.
    for file in &inventory.delete_files {
        report.status = TableRowLevelMaintenancePlanningStatus::ManualReviewRequired;
        let content = row_level_delete_file_content(file.content)
            .ok_or_else(|| TableCatalogStoreError::Invalid("unexpected data file in delete inventory".into()))?;
        match content {
            TableRowLevelDeleteFileContent::PositionDelete => {
                report.position_delete_file_count += 1;
                push_row_level_planning_reason(report, TableRowLevelMaintenancePlanningReason::PositionDeleteFile);
            }
            TableRowLevelDeleteFileContent::EqualityDelete => {
                report.equality_delete_file_count += 1;
                push_row_level_planning_reason(report, TableRowLevelMaintenancePlanningReason::EqualityDeleteFile);
            }
        }
        report.delete_file_count += 1;
        report.manual_review_count += 1;
        report.delete_files.push(TableRowLevelDeleteFilePlanningReport {
            file_location: file.object_key.clone(),
            content,
            object_exists: true,
            record_count: Some(file.record_count),
            file_size_bytes: Some(file.file_size_bytes),
            sequence_number: Some(file.sequence_number),
            file_sequence_number: Some(file.file_sequence_number),
        });
    }
    for file in &inventory.data_files {
        if file.file_size_bytes <= config.small_file_threshold_bytes && file.sort_order_id.unwrap_or(0) == 0 {
            let prefix = compaction_data_file_rewrite_prefix_for_entry(entry, warehouse_object_prefix, &file.object_key)
                .ok_or_else(|| TableCatalogStoreError::Invalid("unknown compaction output prefix".into()))?;
            planning.candidates.push(TableCompactionDataFileCandidate {
                location: file.object_key.clone(),
                size_bytes: file.file_size_bytes,
                rewrite_prefix: format!("{}/{:?}/{prefix}", file.partition_spec_id, file.partition),
                sort_order_id: file.sort_order_id,
            });
        }
    }
    planning.delete_inventory = Some(inventory);
    Ok(planning)
}

fn record_compaction_row_level_delete_file<'a, B>(
    backend: &'a B,
    entry: &'a TableEntry,
    warehouse_object_prefix: Option<&'a str>,
    planning: &'a mut TableRowLevelMaintenancePlanningReport,
    reference: &'a ManifestDataFileReference,
) -> BoxFuture<'a, TableCatalogStoreResult<()>>
where
    B: TableCatalogObjectBackend,
{
    Box::pin(async move {
        let table_bucket = &entry.table_bucket;
        let Some(content) = row_level_delete_file_content(reference.content) else {
            return Ok(());
        };
        let Some(delete_key) = table_catalog_object_key_from_location(table_bucket, &reference.location) else {
            return Err(TableCatalogStoreError::Invalid(
                "compaction delete file must be inside the table bucket".to_string(),
            ));
        };
        if !matches!(
            table_maintenance_object_kind_for_entry(entry, warehouse_object_prefix, &delete_key),
            Some(TableMetadataMaintenanceObjectKind::DeleteFile | TableMetadataMaintenanceObjectKind::DataFile)
        ) {
            return Err(TableCatalogStoreError::Invalid(
                "compaction delete file must be inside the table data or delete directory".to_string(),
            ));
        }

        let object_exists = backend.object_metadata(table_bucket, &delete_key).await?.is_some();
        planning.status = TableRowLevelMaintenancePlanningStatus::ManualReviewRequired;
        planning.delete_file_count = planning.delete_file_count.saturating_add(1);
        planning.manual_review_count = planning.manual_review_count.saturating_add(1);
        push_row_level_planning_reason(planning, TableRowLevelMaintenancePlanningReason::DeleteFileRewriteUnsupported);
        match content {
            TableRowLevelDeleteFileContent::PositionDelete => {
                planning.position_delete_file_count = planning.position_delete_file_count.saturating_add(1);
                push_row_level_planning_reason(planning, TableRowLevelMaintenancePlanningReason::PositionDeleteFile);
            }
            TableRowLevelDeleteFileContent::EqualityDelete => {
                planning.equality_delete_file_count = planning.equality_delete_file_count.saturating_add(1);
                push_row_level_planning_reason(planning, TableRowLevelMaintenancePlanningReason::EqualityDeleteFile);
            }
        }
        if !object_exists {
            push_row_level_planning_reason(planning, TableRowLevelMaintenancePlanningReason::MissingDeleteFile);
        }
        planning.delete_files.push(TableRowLevelDeleteFilePlanningReport {
            file_location: delete_key,
            content,
            object_exists,
            record_count: reference.record_count,
            file_size_bytes: reference.file_size_bytes,
            sequence_number: reference.sequence_number,
            file_sequence_number: reference.file_sequence_number,
        });
        Ok(())
    })
}

fn row_level_delete_file_content(content: ManifestDataFileContent) -> Option<TableRowLevelDeleteFileContent> {
    match content {
        ManifestDataFileContent::Data => None,
        ManifestDataFileContent::PositionDelete => Some(TableRowLevelDeleteFileContent::PositionDelete),
        ManifestDataFileContent::EqualityDelete => Some(TableRowLevelDeleteFileContent::EqualityDelete),
    }
}

fn push_row_level_planning_reason(
    planning: &mut TableRowLevelMaintenancePlanningReport,
    reason: TableRowLevelMaintenancePlanningReason,
) {
    if !planning.reasons.contains(&reason) {
        planning.reasons.push(reason);
    }
}

fn compaction_row_level_planning_reasons(
    planning: &TableRowLevelMaintenancePlanningReport,
) -> Vec<TableCompactionPlanningReason> {
    let mut reasons = vec![
        TableCompactionPlanningReason::ManifestList,
        TableCompactionPlanningReason::ManifestFile,
        TableCompactionPlanningReason::DeleteFile,
        TableCompactionPlanningReason::RowLevelRewriteUnsupported,
    ];
    if planning.position_delete_file_count > 0 {
        reasons.push(TableCompactionPlanningReason::PositionDeleteFile);
    }
    if planning.equality_delete_file_count > 0 {
        reasons.push(TableCompactionPlanningReason::EqualityDeleteFile);
    }
    reasons
}

pub fn compaction_current_data_files<'a, B>(
    backend: &'a B,
    table_bucket: &'a str,
    namespace: &'a Namespace,
    table: &'a IdentifierSegment,
    entry: &'a TableEntry,
    current_metadata: &'a serde_json::Value,
    admission: &'a Arc<tokio::sync::OwnedSemaphorePermit>,
) -> BoxFuture<'a, TableCatalogStoreResult<Vec<CompactedDataFile>>>
where
    B: TableCatalogObjectBackend,
{
    Box::pin(async move {
        let current_snapshot_id = current_metadata
            .get("current-snapshot-id")
            .and_then(serde_json::Value::as_i64)
            .ok_or_else(|| TableCatalogStoreError::Invalid("compaction requires current snapshot metadata".to_string()))?;
        let current_snapshot = current_metadata
            .get("snapshots")
            .and_then(serde_json::Value::as_array)
            .into_iter()
            .flatten()
            .find(|snapshot| {
                snapshot
                    .get("snapshot-id")
                    .and_then(serde_json::Value::as_i64)
                    .is_some_and(|snapshot_id| snapshot_id == current_snapshot_id)
            })
            .ok_or_else(|| TableCatalogStoreError::Invalid("compaction requires current snapshot entry".to_string()))?;
        let manifest_list = current_snapshot
            .get("manifest-list")
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| TableCatalogStoreError::Invalid("compaction requires current snapshot manifest list".to_string()))?;

        let warehouse_object_prefix = table_warehouse_object_prefix(entry).ok();
        let Some(manifest_list_key) = table_catalog_object_key_from_location(table_bucket, manifest_list) else {
            return Err(TableCatalogStoreError::Invalid(
                "compaction manifest list must be inside the table bucket".to_string(),
            ));
        };
        if table_maintenance_object_kind(namespace, table, warehouse_object_prefix.as_deref(), &manifest_list_key)
            != Some(TableMetadataMaintenanceObjectKind::ManifestList)
        {
            return Err(TableCatalogStoreError::Invalid(
                "compaction manifest list must be inside the table metadata directory".to_string(),
            ));
        }
        let Some(manifest_list_object) = backend
            .read_object_limited(table_bucket, &manifest_list_key, TABLE_MANIFEST_AVRO_MAX_SIZE)
            .await?
        else {
            return Err(TableCatalogStoreError::NotFound(format!("compaction manifest list {manifest_list_key}")));
        };

        let mut data_files = Vec::new();
        for manifest_reference in decode_manifest_list_avro_async(manifest_list_object.data).await?.references {
            let Some(manifest_key) = table_catalog_object_key_from_location(table_bucket, &manifest_reference.manifest_path)
            else {
                return Err(TableCatalogStoreError::Invalid(
                    "compaction manifest must be inside the table bucket".to_string(),
                ));
            };
            if table_maintenance_object_kind(namespace, table, warehouse_object_prefix.as_deref(), &manifest_key)
                != Some(TableMetadataMaintenanceObjectKind::ManifestFile)
            {
                return Err(TableCatalogStoreError::Invalid(
                    "compaction manifest must be inside the table metadata directory".to_string(),
                ));
            }
            let Some(manifest_object) = backend
                .read_object_limited(table_bucket, &manifest_key, TABLE_MANIFEST_AVRO_MAX_SIZE)
                .await?
            else {
                return Err(TableCatalogStoreError::NotFound(format!("compaction manifest {manifest_key}")));
            };
            for reference in decode_manifest_avro_async(manifest_object.data).await?.references {
                if reference.object_kind != TableMetadataMaintenanceObjectKind::DataFile {
                    return Err(TableCatalogStoreError::Invalid(
                        "compaction currently does not support delete files".to_string(),
                    ));
                }
                validate_compaction_manifest_entry_status(reference.entry_status)?;
                let Some(data_key) = table_catalog_object_key_from_location(table_bucket, &reference.location) else {
                    return Err(TableCatalogStoreError::Invalid(
                        "compaction data file must be inside the table bucket".to_string(),
                    ));
                };
                if table_maintenance_object_kind(namespace, table, warehouse_object_prefix.as_deref(), &data_key)
                    != Some(TableMetadataMaintenanceObjectKind::DataFile)
                {
                    return Err(TableCatalogStoreError::Invalid(
                        "compaction data file must be inside the table data directory".to_string(),
                    ));
                }
                let Some(data_metadata) = backend.object_metadata(table_bucket, &data_key).await? else {
                    return Err(TableCatalogStoreError::NotFound(format!("compaction data file {data_key}")));
                };
                let snapshot_id = reference
                    .snapshot_id
                    .or(manifest_reference.added_snapshot_id)
                    .ok_or_else(|| {
                        TableCatalogStoreError::Invalid("compaction manifest data file missing snapshot id".to_string())
                    })?;
                let sequence_number = reference
                    .sequence_number
                    .or(manifest_reference.sequence_number)
                    .ok_or_else(|| {
                        TableCatalogStoreError::Invalid("compaction manifest data file missing sequence number".to_string())
                    })?;
                let file_sequence_number = reference
                    .file_sequence_number
                    .or(manifest_reference.sequence_number)
                    .ok_or_else(|| {
                        TableCatalogStoreError::Invalid("compaction manifest data file missing file sequence number".to_string())
                    })?;
                data_files.push(CompactedDataFile {
                    object_key: data_key.clone(),
                    file_path: reference.location,
                    file_size_bytes: reference.file_size_bytes.unwrap_or(data_metadata.size),
                    record_count: match reference.record_count {
                        Some(record_count) => record_count,
                        None => {
                            let object = backend
                                .read_object_limited(table_bucket, &data_key, TABLE_COMPACTION_MAX_STORED_BYTES)
                                .await?
                                .ok_or_else(|| TableCatalogStoreError::NotFound(format!("compaction data file {data_key}")))?;
                            let admission = Arc::clone(admission);
                            tokio::task::spawn_blocking(move || {
                                let _admission = admission;
                                parquet_record_count(object.data)
                            })
                            .await
                            .map_err(|_| TableCatalogStoreError::Internal("compaction footer worker failed".to_owned()))??
                        }
                    },
                    partition_spec_id: manifest_reference.partition_spec_id.unwrap_or(0),
                    partition: reference.partition,
                    sort_order_id: reference.sort_order_id,
                    status: 0,
                    snapshot_id,
                    sequence_number,
                    file_sequence_number,
                });
            }
        }

        Ok(data_files)
    })
}

#[derive(Default)]
struct PendingRewriteGroup<'a> {
    locations: Vec<&'a str>,
    bytes: u64,
    delete_paths: BTreeMap<usize, Vec<&'a str>>,
}

impl PendingRewriteGroup<'_> {
    fn finish(
        self,
        groups: &mut Vec<TableCompactionRewriteGroup>,
        scopes: &mut Vec<CompactionDeleteScope>,
        sort_order_id: Option<i32>,
        min_input_files: usize,
        remaining_uri_bytes: &mut usize,
    ) -> TableCatalogStoreResult<()> {
        if self.locations.len() < min_input_files {
            return Ok(());
        }
        let mut scope = BTreeMap::new();
        for (index, paths) in self.delete_paths {
            let mut owned = BTreeSet::new();
            for path in paths {
                *remaining_uri_bytes = remaining_uri_bytes.checked_sub(path.len()).ok_or_else(|| {
                    TableCatalogStoreError::Invalid("compaction delete scope exceeds the file URI byte limit".into())
                })?;
                owned.insert(path.to_owned());
            }
            scope.insert(index, owned);
        }
        scopes.push(scope);
        groups.push(TableCompactionRewriteGroup {
            group_id: format!("{:04}", groups.len() + 1),
            sort_order_id,
            input_file_count: self.locations.len(),
            input_file_locations: self.locations.into_iter().map(str::to_owned).collect(),
            input_bytes: self.bytes,
            output_file_location: None,
            output_bytes: None,
        });
        Ok(())
    }
}

fn compaction_rewrite_groups(
    candidates: &[TableCompactionDataFileCandidate],
    config: &TableCompactionPlanningConfig,
    inventory: Option<&CompactionDeleteInventory>,
) -> TableCatalogStoreResult<(Vec<TableCompactionRewriteGroup>, Vec<CompactionDeleteScope>)> {
    let mut groups = Vec::new();
    let mut scopes = Vec::new();
    let mut candidates_by_prefix = BTreeMap::<(&str, Option<i32>), Vec<&TableCompactionDataFileCandidate>>::new();
    for candidate in candidates {
        candidates_by_prefix
            .entry((candidate.rewrite_prefix.as_str(), candidate.sort_order_id))
            .or_default()
            .push(candidate);
    }
    let data_by_key: BTreeMap<_, _> = inventory
        .into_iter()
        .flat_map(|i| &i.data_files)
        .map(|data| (data.object_key.as_str(), data))
        .collect();
    let deletes = inventory.map_or(&[][..], |i| i.delete_files.as_slice());
    let mut remaining_checks = 65_536_usize;
    let mut remaining_uri_bytes = 8 * 1024 * 1024_usize;
    let limit = compaction_rewrite_group_byte_limit(config);
    for ((_, sort_order_id), prefix_candidates) in candidates_by_prefix {
        if prefix_candidates.len() < config.min_input_files {
            continue;
        }
        let mut pending = PendingRewriteGroup::default();
        for candidate in prefix_candidates {
            if candidate.size_bytes > limit {
                continue;
            }
            let mut applicable = Vec::new();
            let mut standalone = candidate.size_bytes;
            let mut extra = candidate.size_bytes;
            if !deletes.is_empty() {
                remaining_checks = remaining_checks.checked_sub(deletes.len()).ok_or_else(|| {
                    TableCatalogStoreError::Invalid("compaction delete scope exceeds the comparison limit".into())
                })?;
                let data = data_by_key
                    .get(candidate.location.as_str())
                    .ok_or_else(|| TableCatalogStoreError::Invalid("compaction input is absent from the base snapshot".into()))?;
                for (index, delete) in deletes.iter().enumerate() {
                    if delete.applies_to(data) {
                        applicable.push((index, data.file_path.as_str()));
                        standalone = standalone.saturating_add(delete.file_size_bytes);
                        if !pending.delete_paths.contains_key(&index) {
                            extra = extra.saturating_add(delete.file_size_bytes);
                        }
                    }
                }
            }
            if standalone > limit {
                continue;
            }
            if pending.bytes.saturating_add(extra) > limit {
                std::mem::take(&mut pending).finish(
                    &mut groups,
                    &mut scopes,
                    sort_order_id,
                    config.min_input_files,
                    &mut remaining_uri_bytes,
                )?;
                extra = standalone;
            }
            pending.bytes += extra;
            pending.locations.push(&candidate.location);
            for (index, path) in applicable {
                pending.delete_paths.entry(index).or_default().push(path);
            }
        }
        pending.finish(&mut groups, &mut scopes, sort_order_id, config.min_input_files, &mut remaining_uri_bytes)?;
    }
    Ok((groups, scopes))
}

/// The commit path holds one rewrite group's stored inputs in memory, so a
/// group is never packed past that ceiling even when the configured
/// `max-rewrite-bytes-per-job` is larger.
fn compaction_rewrite_group_byte_limit(config: &TableCompactionPlanningConfig) -> u64 {
    config
        .max_rewrite_bytes_per_job
        .min(u64::try_from(TABLE_COMPACTION_MAX_STORED_BYTES).unwrap_or(u64::MAX))
}

pub fn compaction_data_file_rewrite_prefix(
    namespace: &Namespace,
    table: &IdentifierSegment,
    warehouse_object_prefix: Option<&str>,
    location: &str,
) -> Option<String> {
    let warehouse_data_prefix = warehouse_object_prefix
        .map(|prefix| format!("{prefix}{DATA_DIR}"))
        .unwrap_or_else(|| default_table_data_dir_path(namespace, table));
    let default_data_prefix = format!("{}/", default_table_data_dir_path(namespace, table));
    if let Some(relative_path) = location.strip_prefix(&default_data_prefix) {
        return Some(compaction_data_file_output_prefix(&warehouse_data_prefix, relative_path));
    }
    if let Some(warehouse_object_prefix) = warehouse_object_prefix {
        let warehouse_input_prefix = format!("{warehouse_object_prefix}{DATA_DIR}/");
        if let Some(relative_path) = location.strip_prefix(&warehouse_input_prefix) {
            return Some(compaction_data_file_output_prefix(&warehouse_data_prefix, relative_path));
        }
    }
    None
}

pub(crate) fn compaction_data_file_rewrite_prefix_for_entry(
    entry: &TableEntry,
    warehouse_object_prefix: Option<&str>,
    location: &str,
) -> Option<String> {
    let metadata_dir = table_metadata_dir_path_for_entry(entry).ok()?;
    let table_root = metadata_dir.strip_suffix(&format!("/{METADATA_DIR}"))?;
    let entry_data_prefix = format!("{table_root}/{DATA_DIR}/");
    let warehouse_data_prefix = warehouse_object_prefix
        .map(|prefix| format!("{prefix}{DATA_DIR}"))
        .unwrap_or_else(|| format!("{table_root}/{DATA_DIR}"));
    if let Some(relative_path) = location.strip_prefix(&entry_data_prefix) {
        return Some(compaction_data_file_output_prefix(&warehouse_data_prefix, relative_path));
    }
    if let Some(warehouse_object_prefix) = warehouse_object_prefix {
        let warehouse_input_prefix = format!("{warehouse_object_prefix}{DATA_DIR}/");
        if let Some(relative_path) = location.strip_prefix(&warehouse_input_prefix) {
            return Some(compaction_data_file_output_prefix(&warehouse_data_prefix, relative_path));
        }
    }
    None
}

fn compaction_data_file_output_prefix(output_data_prefix: &str, relative_path: &str) -> String {
    relative_path
        .rsplit_once('/')
        .map(|(partition_path, _)| format!("{output_data_prefix}/{partition_path}"))
        .unwrap_or_else(|| output_data_prefix.to_string())
}

pub fn compaction_rewrite_group_partition(
    data_files_by_key: &BTreeMap<&str, &CompactedDataFile>,
    rewrite_group: &TableCompactionRewriteGroup,
) -> TableCatalogStoreResult<(i32, Vec<(String, apache_avro::types::Value)>)> {
    let mut partition_spec_id = None;
    let mut partition: Option<Vec<(String, apache_avro::types::Value)>> = None;
    for input in &rewrite_group.input_file_locations {
        let Some(data_file) = data_files_by_key.get(input.as_str()) else {
            return Err(TableCatalogStoreError::Invalid(
                "compaction rewrite input is missing from current manifest".to_string(),
            ));
        };
        match (partition_spec_id, partition.as_ref()) {
            (None, None) => {
                partition_spec_id = Some(data_file.partition_spec_id);
                partition = Some(data_file.partition.clone());
            }
            (Some(expected_spec_id), Some(expected_partition))
                if expected_spec_id == data_file.partition_spec_id
                    && partition_matches(expected_partition, &data_file.partition) => {}
            _ => {
                return Err(TableCatalogStoreError::Invalid(
                    "compaction rewrite group must contain a single partition tuple".to_string(),
                ));
            }
        }
    }
    Ok((partition_spec_id.unwrap_or(0), partition.unwrap_or_default()))
}

pub fn compaction_rewrite_group_sort_order(
    data_files_by_key: &BTreeMap<&str, &CompactedDataFile>,
    rewrite_group: &TableCompactionRewriteGroup,
) -> TableCatalogStoreResult<Option<i32>> {
    let mut sort_order_id = None;
    let mut initialized = false;
    for input in &rewrite_group.input_file_locations {
        let Some(data_file) = data_files_by_key.get(input.as_str()) else {
            return Err(TableCatalogStoreError::Invalid(
                "compaction rewrite input is missing from current manifest".to_string(),
            ));
        };
        if !initialized {
            sort_order_id = data_file.sort_order_id;
            initialized = true;
        } else if sort_order_id != data_file.sort_order_id {
            return Err(TableCatalogStoreError::Invalid(
                "compaction rewrite group must contain a single sort order".to_string(),
            ));
        }
    }
    if rewrite_group.sort_order_id != sort_order_id {
        return Err(TableCatalogStoreError::Invalid(
            "compaction rewrite group sort order changed after planning".to_string(),
        ));
    }
    Ok(sort_order_id)
}

pub fn compaction_manifest_partition_spec_id(data_files: &[CompactedDataFile]) -> TableCatalogStoreResult<i32> {
    let Some(first) = data_files.first() else {
        return Ok(0);
    };
    let partition_spec_id = first.partition_spec_id;
    if data_files
        .iter()
        .any(|data_file| data_file.partition_spec_id != partition_spec_id)
    {
        return Err(TableCatalogStoreError::Invalid(
            "compaction manifest cannot mix partition spec ids".to_string(),
        ));
    }
    Ok(partition_spec_id)
}

fn validate_compaction_manifest_entry_status(entry_status: Option<i32>) -> TableCatalogStoreResult<()> {
    match entry_status {
        Some(0 | 1) => Ok(()),
        Some(2) => Err(TableCatalogStoreError::Invalid(
            "compaction currently does not support deleted manifest entries".to_string(),
        )),
        Some(_) => Err(TableCatalogStoreError::Invalid(
            "compaction manifest entry status is unsupported".to_string(),
        )),
        None => Err(TableCatalogStoreError::Invalid("compaction manifest entry missing status".to_string())),
    }
}

fn parquet_record_count(data: Vec<u8>) -> TableCatalogStoreResult<u64> {
    let builder = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(data))
        .map_err(|err| TableCatalogStoreError::Invalid(format!("failed to read compaction parquet metadata: {err}")))?;
    u64::try_from(builder.metadata().file_metadata().num_rows())
        .map_err(|_| TableCatalogStoreError::Invalid("compaction parquet record count must not be negative".to_string()))
}

pub fn compacted_manifest_list_avro_bytes(summary: CompactionManifestListSummary<'_>) -> TableCatalogStoreResult<Vec<u8>> {
    let schema = apache_avro::Schema::parse_str(
        r#"
        {
          "type": "record",
          "name": "manifest_file",
          "fields": [
            {"name": "manifest_path", "type": "string"},
            {"name": "manifest_length", "type": "long"},
            {"name": "partition_spec_id", "type": "int"},
            {"name": "content", "type": "int"},
            {"name": "sequence_number", "type": "long"},
            {"name": "min_sequence_number", "type": "long"},
            {"name": "added_snapshot_id", "type": "long"},
            {"name": "added_files_count", "type": "int"},
            {"name": "existing_files_count", "type": "int"},
            {"name": "deleted_files_count", "type": "int"},
            {"name": "added_rows_count", "type": "long"},
            {"name": "existing_rows_count", "type": "long"},
            {"name": "deleted_rows_count", "type": "long"},
            {"name": "partitions", "type": ["null", {"type": "array", "items": {"type": "record", "name": "field_summary", "fields": [
              {"name": "contains_null", "type": "boolean"},
              {"name": "lower_bound", "type": ["null", "bytes"], "default": null},
              {"name": "upper_bound", "type": ["null", "bytes"], "default": null}
            ]}}], "default": null}
          ]
        }
        "#,
    )
    .map_err(|err| TableCatalogStoreError::Internal(format!("failed to build compaction manifest list schema: {err}")))?;
    let mut writer = apache_avro::Writer::new(&schema, Vec::new()).map_err(|err| {
        TableCatalogStoreError::Internal(format!("failed to initialize compaction manifest list writer: {err}"))
    })?;
    writer
        .append_value(apache_avro::types::Value::Record(vec![
            (
                "manifest_path".to_string(),
                apache_avro::types::Value::String(summary.manifest_path.to_string()),
            ),
            (
                "manifest_length".to_string(),
                apache_avro::types::Value::Long(i64::try_from(summary.manifest_length).unwrap_or(i64::MAX)),
            ),
            ("partition_spec_id".to_string(), apache_avro::types::Value::Int(summary.partition_spec_id)),
            ("content".to_string(), apache_avro::types::Value::Int(0)),
            ("sequence_number".to_string(), apache_avro::types::Value::Long(summary.sequence_number)),
            (
                "min_sequence_number".to_string(),
                apache_avro::types::Value::Long(summary.sequence_number),
            ),
            ("added_snapshot_id".to_string(), apache_avro::types::Value::Long(summary.snapshot_id)),
            (
                "added_files_count".to_string(),
                apache_avro::types::Value::Int(i32::try_from(summary.added_files_count).unwrap_or(i32::MAX)),
            ),
            (
                "existing_files_count".to_string(),
                apache_avro::types::Value::Int(i32::try_from(summary.existing_files_count).unwrap_or(i32::MAX)),
            ),
            ("deleted_files_count".to_string(), apache_avro::types::Value::Int(0)),
            (
                "added_rows_count".to_string(),
                apache_avro::types::Value::Long(i64::try_from(summary.added_rows_count).unwrap_or(i64::MAX)),
            ),
            (
                "existing_rows_count".to_string(),
                apache_avro::types::Value::Long(i64::try_from(summary.existing_rows_count).unwrap_or(i64::MAX)),
            ),
            ("deleted_rows_count".to_string(), apache_avro::types::Value::Long(0)),
            (
                "partitions".to_string(),
                apache_avro::types::Value::Union(0, Box::new(apache_avro::types::Value::Null)),
            ),
        ]))
        .map_err(|err| TableCatalogStoreError::Internal(format!("failed to write compaction manifest list: {err}")))?;
    writer
        .into_inner()
        .map_err(|err| TableCatalogStoreError::Internal(format!("failed to flush compaction manifest list: {err}")))
}

fn compacted_manifest_avro_schema(data_files: &[CompactedDataFile]) -> TableCatalogStoreResult<apache_avro::Schema> {
    let partition_fields = compaction_partition_schema_fields(data_files)?;
    let partition_schema_fields = partition_fields
        .into_iter()
        .map(|(name, field_type)| {
            serde_json::json!({
                "name": name,
                "type": field_type
            })
        })
        .collect::<Vec<_>>();
    let schema = serde_json::json!({
        "type": "record",
        "name": "manifest_entry",
        "fields": [
            {"name": "status", "type": "int"},
            {"name": "snapshot_id", "type": "long"},
            {"name": "sequence_number", "type": "long"},
            {"name": "file_sequence_number", "type": "long"},
            {
                "name": "data_file",
                "type": {
                    "type": "record",
                    "name": "data_file",
                    "fields": [
                        {"name": "content", "type": "int"},
                        {"name": "file_path", "type": "string"},
                        {"name": "file_format", "type": "string"},
                        {
                            "name": "partition",
                            "type": {
                                "type": "record",
                                "name": "partition",
                                "fields": partition_schema_fields
                            }
                        },
                        {"name": "record_count", "type": "long"},
                        {"name": "file_size_in_bytes", "type": "long"},
                        {"name": "column_sizes", "type": ["null", {"type": "map", "values": "long"}], "default": null},
                        {"name": "value_counts", "type": ["null", {"type": "map", "values": "long"}], "default": null},
                        {"name": "null_value_counts", "type": ["null", {"type": "map", "values": "long"}], "default": null},
                        {"name": "nan_value_counts", "type": ["null", {"type": "map", "values": "long"}], "default": null},
                        {"name": "lower_bounds", "type": ["null", {"type": "map", "values": "bytes"}], "default": null},
                        {"name": "upper_bounds", "type": ["null", {"type": "map", "values": "bytes"}], "default": null},
                        {"name": "key_metadata", "type": ["null", "bytes"], "default": null},
                        {"name": "split_offsets", "type": ["null", {"type": "array", "items": "long"}], "default": null},
                        {"name": "equality_ids", "type": ["null", {"type": "array", "items": "int"}], "default": null},
                        {"name": "sort_order_id", "type": ["null", "int"], "default": null}
                    ]
                }
            }
        ]
    });
    apache_avro::Schema::parse_str(&schema.to_string())
        .map_err(|err| TableCatalogStoreError::Internal(format!("failed to build compaction manifest schema: {err}")))
}

fn compaction_partition_schema_fields(
    data_files: &[CompactedDataFile],
) -> TableCatalogStoreResult<Vec<(String, serde_json::Value)>> {
    let Some(first) = data_files.first() else {
        return Ok(Vec::new());
    };
    let mut expected = Vec::with_capacity(first.partition.len());
    for (field_name, field_value) in &first.partition {
        let Some(field_type) = compaction_partition_field_schema(field_value) else {
            return Err(TableCatalogStoreError::Invalid(
                "compaction partition value type is unsupported".to_string(),
            ));
        };
        expected.push((field_name.clone(), field_type));
    }

    for data_file in data_files.iter().skip(1) {
        if data_file.partition.len() != expected.len() {
            return Err(TableCatalogStoreError::Invalid(
                "compaction manifest partition schemas must match".to_string(),
            ));
        }
        for ((expected_name, expected_type), (field_name, field_value)) in expected.iter().zip(&data_file.partition) {
            let Some(field_type) = compaction_partition_field_schema(field_value) else {
                return Err(TableCatalogStoreError::Invalid(
                    "compaction partition value type is unsupported".to_string(),
                ));
            };
            if expected_name != field_name || expected_type != &field_type {
                return Err(TableCatalogStoreError::Invalid(
                    "compaction manifest partition schemas must match".to_string(),
                ));
            }
        }
    }
    Ok(expected)
}

fn compaction_partition_field_schema(value: &apache_avro::types::Value) -> Option<serde_json::Value> {
    match avro_non_union_value(value) {
        apache_avro::types::Value::Boolean(_) => Some(serde_json::json!("boolean")),
        apache_avro::types::Value::Int(_) => Some(serde_json::json!("int")),
        apache_avro::types::Value::Long(_) => Some(serde_json::json!("long")),
        apache_avro::types::Value::Float(_) => Some(serde_json::json!("float")),
        apache_avro::types::Value::Double(_) => Some(serde_json::json!("double")),
        apache_avro::types::Value::Bytes(_) => Some(serde_json::json!("bytes")),
        apache_avro::types::Value::String(_) => Some(serde_json::json!("string")),
        apache_avro::types::Value::Date(_) => Some(serde_json::json!({"type": "int", "logicalType": "date"})),
        apache_avro::types::Value::TimeMillis(_) => Some(serde_json::json!({"type": "int", "logicalType": "time-millis"})),
        apache_avro::types::Value::TimeMicros(_) => Some(serde_json::json!({"type": "long", "logicalType": "time-micros"})),
        apache_avro::types::Value::TimestampMillis(_) => {
            Some(serde_json::json!({"type": "long", "logicalType": "timestamp-millis"}))
        }
        apache_avro::types::Value::TimestampMicros(_) => {
            Some(serde_json::json!({"type": "long", "logicalType": "timestamp-micros"}))
        }
        apache_avro::types::Value::LocalTimestampMillis(_) => {
            Some(serde_json::json!({"type": "long", "logicalType": "local-timestamp-millis"}))
        }
        apache_avro::types::Value::LocalTimestampMicros(_) => {
            Some(serde_json::json!({"type": "long", "logicalType": "local-timestamp-micros"}))
        }
        apache_avro::types::Value::Uuid(_) => Some(serde_json::json!({"type": "string", "logicalType": "uuid"})),
        _ => None,
    }
}

pub fn compacted_manifest_avro_bytes(data_files: &[CompactedDataFile]) -> TableCatalogStoreResult<Vec<u8>> {
    let schema = compacted_manifest_avro_schema(data_files)?;
    let mut writer = apache_avro::Writer::new(&schema, Vec::new())
        .map_err(|err| TableCatalogStoreError::Internal(format!("failed to initialize compaction manifest writer: {err}")))?;
    for data_file in data_files {
        let sort_order_id = match data_file.sort_order_id {
            Some(sort_order_id) => apache_avro::types::Value::Union(1, Box::new(apache_avro::types::Value::Int(sort_order_id))),
            None => apache_avro::types::Value::Union(0, Box::new(apache_avro::types::Value::Null)),
        };
        writer
            .append_value(apache_avro::types::Value::Record(vec![
                ("status".to_string(), apache_avro::types::Value::Int(data_file.status)),
                ("snapshot_id".to_string(), apache_avro::types::Value::Long(data_file.snapshot_id)),
                ("sequence_number".to_string(), apache_avro::types::Value::Long(data_file.sequence_number)),
                (
                    "file_sequence_number".to_string(),
                    apache_avro::types::Value::Long(data_file.file_sequence_number),
                ),
                (
                    "data_file".to_string(),
                    apache_avro::types::Value::Record(vec![
                        ("content".to_string(), apache_avro::types::Value::Int(0)),
                        ("file_path".to_string(), apache_avro::types::Value::String(data_file.file_path.clone())),
                        ("file_format".to_string(), apache_avro::types::Value::String("PARQUET".to_string())),
                        ("partition".to_string(), apache_avro::types::Value::Record(data_file.partition.clone())),
                        (
                            "record_count".to_string(),
                            apache_avro::types::Value::Long(i64::try_from(data_file.record_count).unwrap_or(i64::MAX)),
                        ),
                        (
                            "file_size_in_bytes".to_string(),
                            apache_avro::types::Value::Long(i64::try_from(data_file.file_size_bytes).unwrap_or(i64::MAX)),
                        ),
                        (
                            "column_sizes".to_string(),
                            apache_avro::types::Value::Union(0, Box::new(apache_avro::types::Value::Null)),
                        ),
                        (
                            "value_counts".to_string(),
                            apache_avro::types::Value::Union(0, Box::new(apache_avro::types::Value::Null)),
                        ),
                        (
                            "null_value_counts".to_string(),
                            apache_avro::types::Value::Union(0, Box::new(apache_avro::types::Value::Null)),
                        ),
                        (
                            "nan_value_counts".to_string(),
                            apache_avro::types::Value::Union(0, Box::new(apache_avro::types::Value::Null)),
                        ),
                        (
                            "lower_bounds".to_string(),
                            apache_avro::types::Value::Union(0, Box::new(apache_avro::types::Value::Null)),
                        ),
                        (
                            "upper_bounds".to_string(),
                            apache_avro::types::Value::Union(0, Box::new(apache_avro::types::Value::Null)),
                        ),
                        (
                            "key_metadata".to_string(),
                            apache_avro::types::Value::Union(0, Box::new(apache_avro::types::Value::Null)),
                        ),
                        (
                            "split_offsets".to_string(),
                            apache_avro::types::Value::Union(0, Box::new(apache_avro::types::Value::Null)),
                        ),
                        (
                            "equality_ids".to_string(),
                            apache_avro::types::Value::Union(0, Box::new(apache_avro::types::Value::Null)),
                        ),
                        ("sort_order_id".to_string(), sort_order_id),
                    ]),
                ),
            ]))
            .map_err(|err| TableCatalogStoreError::Internal(format!("failed to write compaction manifest: {err}")))?;
    }
    writer
        .into_inner()
        .map_err(|err| TableCatalogStoreError::Internal(format!("failed to flush compaction manifest: {err}")))
}

pub fn compaction_snapshot_id(current_metadata: &serde_json::Value, entry: &TableEntry, now: OffsetDateTime) -> i64 {
    let generation = i64::try_from(entry.generation).unwrap_or(i64::MAX);
    let mut snapshot_id = unix_timestamp_millis(now).saturating_mul(1000).saturating_add(generation);
    let existing_snapshot_ids = current_metadata
        .get("snapshots")
        .and_then(serde_json::Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|snapshot| snapshot.get("snapshot-id").and_then(serde_json::Value::as_i64))
        .collect::<BTreeSet<_>>();
    while existing_snapshot_ids.contains(&snapshot_id) {
        snapshot_id = snapshot_id.saturating_add(1);
    }
    snapshot_id
}

pub fn next_compaction_sequence_number(current_metadata: &serde_json::Value) -> i64 {
    current_metadata
        .get("last-sequence-number")
        .and_then(serde_json::Value::as_i64)
        .unwrap_or(0)
        .saturating_add(1)
}

/// Builds compaction metadata, applying previous-version retention when the fleet supports it.
///
/// # Errors
/// Returns an error if the source metadata cannot describe the compaction or serialization fails.
pub fn compaction_metadata_json(
    current_metadata: &serde_json::Value,
    entry: &TableEntry,
    snapshot_id: i64,
    sequence_number: i64,
    manifest_list: &str,
    previous_metadata_location: &str,
    now: OffsetDateTime,
) -> TableCatalogStoreResult<Vec<u8>> {
    let metadata = compaction_metadata_value(
        current_metadata,
        entry,
        (snapshot_id, sequence_number),
        manifest_list,
        previous_metadata_location,
        now,
        table_catalog_metadata_log_retention_fleet_confirmed(),
    )?;
    encode_compaction_metadata(&metadata)
}

pub(crate) fn encode_compaction_metadata(metadata: &serde_json::Value) -> TableCatalogStoreResult<Vec<u8>> {
    serde_json::to_vec(metadata)
        .map_err(|err| TableCatalogStoreError::Internal(format!("failed to serialize compaction metadata: {err}")))
}

pub(crate) fn compaction_metadata_value(
    current_metadata: &serde_json::Value,
    entry: &TableEntry,
    (snapshot_id, sequence_number): (i64, i64),
    manifest_list: &str,
    previous_metadata_location: &str,
    now: OffsetDateTime,
    trim_metadata_log: bool,
) -> TableCatalogStoreResult<serde_json::Value> {
    let mut metadata = current_metadata.clone();
    let previous_updated_ms = current_metadata.get("last-updated-ms").and_then(serde_json::Value::as_i64);
    let now_ms = unix_timestamp_millis(now).max(previous_updated_ms.unwrap_or(0));
    let Some(metadata_object) = metadata.as_object_mut() else {
        return Err(TableCatalogStoreError::Invalid(
            "compaction metadata source must be a JSON object".to_string(),
        ));
    };
    metadata_object.insert("last-sequence-number".to_string(), serde_json::json!(sequence_number));
    metadata_object.insert("last-updated-ms".to_string(), serde_json::json!(now_ms));
    metadata_object.insert("current-snapshot-id".to_string(), serde_json::json!(snapshot_id));

    let snapshots = metadata_object
        .entry("snapshots".to_string())
        .or_insert_with(|| serde_json::json!([]));
    let Some(snapshots) = snapshots.as_array_mut() else {
        return Err(TableCatalogStoreError::Invalid(
            "compaction metadata snapshots must be an array".to_string(),
        ));
    };
    let mut snapshot = serde_json::json!({
        "snapshot-id": snapshot_id,
        "sequence-number": sequence_number,
        "timestamp-ms": now_ms,
        "manifest-list": manifest_list,
        "summary": {
            "operation": "replace",
            "rustfs.maintenance": "compaction"
        }
    });
    if let Some(parent) = current_metadata
        .get("current-snapshot-id")
        .and_then(serde_json::Value::as_i64)
        .filter(|id| *id != -1)
    {
        snapshot["parent-snapshot-id"] = serde_json::json!(parent);
    }
    if let Some(schema_id) = current_metadata.get("current-schema-id") {
        snapshot["schema-id"] = schema_id.clone();
    }
    snapshots.push(snapshot);

    let snapshot_log = metadata_object
        .entry("snapshot-log".to_string())
        .or_insert_with(|| serde_json::json!([]));
    let Some(snapshot_log) = snapshot_log.as_array_mut() else {
        return Err(TableCatalogStoreError::Invalid(
            "compaction metadata snapshot log must be an array".to_string(),
        ));
    };
    snapshot_log.push(serde_json::json!({
        "timestamp-ms": now_ms,
        "snapshot-id": snapshot_id
    }));

    let metadata_log = metadata_object
        .entry("metadata-log".to_string())
        .or_insert_with(|| serde_json::json!([]));
    let Some(metadata_log) = metadata_log.as_array_mut() else {
        return Err(TableCatalogStoreError::Invalid("compaction metadata log must be an array".to_string()));
    };
    metadata_log.push(serde_json::json!({
        "timestamp-ms": previous_updated_ms.unwrap_or(now_ms),
        "metadata-file": previous_metadata_location
    }));

    let refs = metadata_object
        .entry("refs".to_string())
        .or_insert_with(|| serde_json::json!({}));
    let Some(refs) = refs.as_object_mut() else {
        return Err(TableCatalogStoreError::Invalid("compaction metadata refs must be an object".to_string()));
    };
    let main = refs
        .entry(ICEBERG_MAIN_REF)
        .or_insert_with(|| serde_json::json!({ "type": "branch" }));
    let main = main
        .as_object_mut()
        .filter(|reference| reference.get("type").and_then(serde_json::Value::as_str) == Some("branch"))
        .ok_or_else(|| TableCatalogStoreError::Invalid("compaction requires main to be a branch".to_string()))?;
    main.insert("snapshot-id".to_string(), serde_json::json!(snapshot_id));
    metadata_object
        .entry("location".to_string())
        .or_insert_with(|| serde_json::json!(entry.warehouse_location));

    if trim_metadata_log {
        crate::trim_metadata_log(&mut metadata)?;
    }
    Ok(metadata)
}

fn snapshot_expiration_drafts(
    current_metadata: &serde_json::Value,
    current_snapshot_id: Option<i64>,
) -> Vec<TableSnapshotExpirationDraft> {
    let Some(snapshots) = current_metadata.get("snapshots").and_then(serde_json::Value::as_array) else {
        return Vec::new();
    };

    snapshots
        .iter()
        .map(|snapshot| {
            let snapshot_id = snapshot.get("snapshot-id").and_then(serde_json::Value::as_i64);
            let timestamp_ms = snapshot.get("timestamp-ms").and_then(serde_json::Value::as_i64);
            let mut reasons = BTreeSet::new();
            if snapshot_id.is_none() {
                reasons.insert(TableSnapshotExpirationReason::MissingSnapshotId);
            }
            if timestamp_ms.is_none() {
                reasons.insert(TableSnapshotExpirationReason::MissingSnapshotTimestamp);
            }
            if snapshot_id.is_some() && snapshot_id == current_snapshot_id {
                reasons.insert(TableSnapshotExpirationReason::CurrentSnapshot);
            }

            TableSnapshotExpirationDraft {
                snapshot_id,
                sequence_number: snapshot.get("sequence-number").and_then(serde_json::Value::as_i64),
                timestamp_ms,
                manifest_list: snapshot
                    .get("manifest-list")
                    .and_then(serde_json::Value::as_str)
                    .map(ToString::to_string),
                reasons,
            }
        })
        .collect()
}

fn mark_recent_snapshots_to_keep(drafts: &mut [TableSnapshotExpirationDraft], min_snapshots_to_keep: usize) {
    let mut snapshots_by_time = drafts
        .iter()
        .enumerate()
        .filter_map(|(index, draft)| Some((draft.timestamp_ms?, index)))
        .collect::<Vec<_>>();
    snapshots_by_time.sort_by(|(left_timestamp, left_index), (right_timestamp, right_index)| {
        right_timestamp.cmp(left_timestamp).then_with(|| left_index.cmp(right_index))
    });

    for (_, index) in snapshots_by_time.into_iter().take(min_snapshots_to_keep) {
        drafts[index]
            .reasons
            .insert(TableSnapshotExpirationReason::MinSnapshotsToKeep);
    }
}

fn snapshot_expiration_ref_state(
    current_metadata: &serde_json::Value,
    current_snapshot_id: Option<i64>,
) -> (BTreeSet<i64>, BTreeSet<i64>, BTreeSet<i64>) {
    let mut protected_ref_snapshot_ids = BTreeSet::new();
    let mut user_defined_ref_snapshot_ids = BTreeSet::new();
    let mut ref_retention_conflict_snapshot_ids = BTreeSet::new();
    let Some(refs) = current_metadata.get("refs").and_then(serde_json::Value::as_object) else {
        return (
            protected_ref_snapshot_ids,
            user_defined_ref_snapshot_ids,
            ref_retention_conflict_snapshot_ids,
        );
    };

    for (name, reference) in refs {
        let Some(snapshot_id) = reference.get("snapshot-id").and_then(serde_json::Value::as_i64) else {
            continue;
        };
        if name != ICEBERG_MAIN_REF || Some(snapshot_id) != current_snapshot_id {
            protected_ref_snapshot_ids.insert(snapshot_id);
        }
        if name != ICEBERG_MAIN_REF {
            user_defined_ref_snapshot_ids.insert(snapshot_id);
        }
        if snapshot_ref_has_retention_policy(reference) {
            ref_retention_conflict_snapshot_ids.insert(snapshot_id);
        }
    }

    (
        protected_ref_snapshot_ids,
        user_defined_ref_snapshot_ids,
        ref_retention_conflict_snapshot_ids,
    )
}

fn snapshot_ref_has_retention_policy(reference: &serde_json::Value) -> bool {
    reference.get(ICEBERG_REF_MIN_SNAPSHOTS_TO_KEEP_FIELD).is_some()
        || reference.get(ICEBERG_REF_MAX_SNAPSHOT_AGE_MS_FIELD).is_some()
        || reference.get(ICEBERG_REF_MAX_REF_AGE_MS_FIELD).is_some()
}

fn snapshot_expiration_table_property_conflicts(
    current_metadata: &serde_json::Value,
    config: &TableSnapshotExpirationConfig,
) -> bool {
    let Some(properties) = current_metadata.get("properties").and_then(serde_json::Value::as_object) else {
        return false;
    };

    if properties.contains_key(ICEBERG_MAX_REF_AGE_MS_PROPERTY) {
        return true;
    }
    if retention_property_conflicts_usize(properties, ICEBERG_MIN_SNAPSHOTS_TO_KEEP_PROPERTY, config.min_snapshots_to_keep) {
        return true;
    }
    retention_property_conflicts_i64(properties, ICEBERG_MAX_SNAPSHOT_AGE_MS_PROPERTY, config.max_snapshot_age_ms)
}

fn retention_property_conflicts_usize(
    properties: &serde_json::Map<String, serde_json::Value>,
    key: &str,
    expected: usize,
) -> bool {
    let Some(value) = properties.get(key) else {
        return false;
    };
    serde_json_i64(value).and_then(|value| usize::try_from(value).ok()) != Some(expected)
}

fn retention_property_conflicts_i64(properties: &serde_json::Map<String, serde_json::Value>, key: &str, expected: i64) -> bool {
    let Some(value) = properties.get(key) else {
        return false;
    };
    serde_json_i64(value) != Some(expected)
}

fn serde_json_i64(value: &serde_json::Value) -> Option<i64> {
    value.as_i64().or_else(|| value.as_str()?.parse::<i64>().ok())
}

fn snapshot_expiration_requires_manual_review(reasons: &BTreeSet<TableSnapshotExpirationReason>) -> bool {
    reasons.contains(&TableSnapshotExpirationReason::MissingSnapshotId)
        || reasons.contains(&TableSnapshotExpirationReason::MissingSnapshotTimestamp)
        || reasons.contains(&TableSnapshotExpirationReason::UserDefinedSnapshotRef)
        || reasons.contains(&TableSnapshotExpirationReason::SnapshotRefRetentionConflict)
        || reasons.contains(&TableSnapshotExpirationReason::TableRetentionPropertyConflict)
}

fn snapshot_expiration_is_retained(reasons: &BTreeSet<TableSnapshotExpirationReason>) -> bool {
    reasons.contains(&TableSnapshotExpirationReason::CurrentSnapshot)
        || reasons.contains(&TableSnapshotExpirationReason::MinSnapshotsToKeep)
        || reasons.contains(&TableSnapshotExpirationReason::ProtectedSnapshotRef)
}

fn unix_timestamp_millis(now: OffsetDateTime) -> i64 {
    now.unix_timestamp()
        .saturating_mul(1000)
        .saturating_add(i64::from(now.millisecond()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn candidate(index: usize, size_bytes: u64) -> TableCompactionDataFileCandidate {
        TableCompactionDataFileCandidate {
            location: format!("s3://warehouse/ns/t/data/part-{index:04}.parquet"),
            size_bytes,
            rewrite_prefix: "ns/t/data".to_string(),
            sort_order_id: None,
        }
    }

    #[test]
    fn compaction_rewrite_groups_never_exceed_the_stored_input_ceiling() {
        let config = TableCompactionPlanningConfig {
            target_file_size_bytes: 512 * 1024 * 1024,
            small_file_threshold_bytes: 64 * 1024 * 1024,
            min_input_files: 2,
            max_rewrite_bytes_per_job: 1024 * 1024 * 1024,
        };
        // 20 x 64 MiB = 1.25 GiB of candidates: a 1 GiB job limit alone would
        // pack 16 files (1 GiB) into the first group, twice the stored ceiling.
        let candidates = (0..20).map(|index| candidate(index, 64 * 1024 * 1024)).collect::<Vec<_>>();

        let (groups, _) = compaction_rewrite_groups(&candidates, &config, None).expect("ordinary data file groups");

        let ceiling = u64::try_from(TABLE_COMPACTION_MAX_STORED_BYTES).expect("ceiling fits in u64");
        assert!(groups.len() > 1, "candidates above the ceiling must split into several groups");
        for group in &groups {
            assert!(
                group.input_bytes <= ceiling,
                "group {} packs {} bytes above the {ceiling} byte ceiling",
                group.group_id,
                group.input_bytes
            );
            let input_file_count = u64::try_from(group.input_file_count).expect("file count fits in u64");
            assert_eq!(group.input_bytes, 64 * 1024 * 1024 * input_file_count);
        }
        assert_eq!(groups.iter().map(|group| group.input_file_count).sum::<usize>(), 20);
        assert_eq!(groups[0].input_file_count, 8);
    }

    #[test]
    fn compaction_rewrite_groups_honor_a_job_limit_below_the_ceiling() {
        let config = TableCompactionPlanningConfig {
            target_file_size_bytes: 64 * 1024,
            small_file_threshold_bytes: 16 * 1024,
            min_input_files: 2,
            max_rewrite_bytes_per_job: 128 * 1024,
        };
        let candidates = (0..5).map(|index| candidate(index, 48 * 1024)).collect::<Vec<_>>();

        let (groups, _) = compaction_rewrite_groups(&candidates, &config, None).expect("ordinary data file groups");

        assert_eq!(
            groups.iter().map(|group| group.input_file_count).collect::<Vec<_>>(),
            vec![2, 2],
            "a configured limit below the ceiling still packs by that limit; the odd file is below min-input-files"
        );
    }
}
