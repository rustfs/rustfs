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

use crate::table_catalog::identifier::is_valid_table_metadata_file_name;
use crate::table_catalog::*;
use futures::future::BoxFuture;

type TableMetadataCleanupReportTuple = (usize, Vec<String>, Vec<String>, Vec<TableMetadataMaintenanceObjectCleanupReport>);

pub(crate) fn insert_metadata_maintenance_reason(
    reasons_by_location: &mut BTreeMap<String, BTreeSet<TableMetadataMaintenanceReason>>,
    metadata_location: String,
    reason: TableMetadataMaintenanceReason,
) {
    reasons_by_location.entry(metadata_location).or_default().insert(reason);
}

pub(crate) fn metadata_maintenance_object_reports(
    reasons_by_location: BTreeMap<String, BTreeSet<TableMetadataMaintenanceReason>>,
) -> Vec<TableMetadataMaintenanceObjectReport> {
    reasons_by_location
        .into_iter()
        .map(|(metadata_location, reasons)| {
            let reasons = reasons.into_iter().collect::<Vec<_>>();
            let state = if reasons.contains(&TableMetadataMaintenanceReason::SafetyWindowSatisfied) {
                TableMetadataMaintenanceObjectState::Deletable
            } else if reasons.contains(&TableMetadataMaintenanceReason::SafetyWindowPending) {
                TableMetadataMaintenanceObjectState::PendingSafetyWindow
            } else {
                TableMetadataMaintenanceObjectState::Retained
            };
            TableMetadataMaintenanceObjectReport {
                metadata_location,
                state,
                reasons,
            }
        })
        .collect()
}

#[derive(Debug, Clone)]
struct TableMetadataMaintenanceReferencedObjectAccumulator {
    object_kind: TableMetadataMaintenanceObjectKind,
    state: TableMetadataMaintenanceObjectState,
    reasons: BTreeSet<TableMetadataMaintenanceReason>,
}

fn insert_referenced_object_report(
    reports: &mut BTreeMap<String, TableMetadataMaintenanceReferencedObjectAccumulator>,
    object_location: String,
    object_kind: TableMetadataMaintenanceObjectKind,
    state: TableMetadataMaintenanceObjectState,
    reason: TableMetadataMaintenanceReason,
) {
    let report = reports
        .entry(object_location)
        .or_insert_with(|| TableMetadataMaintenanceReferencedObjectAccumulator {
            object_kind,
            state: TableMetadataMaintenanceObjectState::Retained,
            reasons: BTreeSet::new(),
        });
    if state == TableMetadataMaintenanceObjectState::ManualReviewRequired {
        report.state = TableMetadataMaintenanceObjectState::ManualReviewRequired;
    }
    report.reasons.insert(reason);
}

pub(crate) fn maintenance_cleanup_roots(entry: &TableEntry) -> TableCatalogStoreResult<Vec<String>> {
    let metadata_dir = table_metadata_dir_path_for_entry(entry)?;
    let table_root = metadata_dir
        .strip_suffix(&format!("/{METADATA_DIR}"))
        .ok_or_else(|| TableCatalogStoreError::Invalid("maintenance metadata directory has no table root".to_string()))?;
    let warehouse = table_warehouse_object_prefix(entry)?;
    Ok(vec![
        format!("{metadata_dir}/"),
        format!("{table_root}/{DATA_DIR}/"),
        format!("{table_root}/{DELETE_DIR}/"),
        format!("{warehouse}{METADATA_DIR}/"),
        format!("{warehouse}{DATA_DIR}/"),
        format!("{warehouse}{DELETE_DIR}/"),
    ])
}

#[derive(Clone, Copy)]
enum TableMaintenanceObjectScope<'a> {
    Logical {
        namespace: &'a Namespace,
        table: &'a IdentifierSegment,
    },
    Entry(&'a TableEntry),
}

impl TableMaintenanceObjectScope<'_> {
    fn object_kind(
        self,
        warehouse_object_prefix: Option<&str>,
        object_location: &str,
    ) -> Option<TableMetadataMaintenanceObjectKind> {
        match self {
            Self::Logical { namespace, table } => {
                table_maintenance_object_kind(namespace, table, warehouse_object_prefix, object_location)
            }
            Self::Entry(entry) => table_maintenance_object_kind_for_entry(entry, warehouse_object_prefix, object_location),
        }
    }

    fn object_directories(self) -> TableCatalogStoreResult<(String, String, String)> {
        match self {
            Self::Logical { namespace, table } => Ok((
                default_table_metadata_dir_path(namespace, table),
                default_table_data_dir_path(namespace, table),
                default_table_delete_dir_path(namespace, table),
            )),
            Self::Entry(entry) => {
                let metadata_dir = table_metadata_dir_path_for_entry(entry)?;
                let table_root = metadata_dir.strip_suffix(&format!("/{METADATA_DIR}")).ok_or_else(|| {
                    TableCatalogStoreError::Invalid(
                        "current metadata location must be inside a table metadata directory".to_string(),
                    )
                })?;
                let data_dir = format!("{table_root}/{DATA_DIR}");
                let delete_dir = format!("{table_root}/{DELETE_DIR}");
                Ok((metadata_dir, data_dir, delete_dir))
            }
        }
    }
}

pub(crate) fn metadata_maintenance_referenced_object_reports<'a, B>(
    backend: &'a B,
    table_bucket: &'a str,
    namespace: &'a Namespace,
    table: &'a IdentifierSegment,
    warehouse_object_prefix: Option<&'a str>,
    current_metadata: &'a serde_json::Value,
    retained_metadata_locations: &'a [String],
) -> BoxFuture<'a, TableCatalogStoreResult<Vec<TableMetadataMaintenanceReferencedObjectReport>>>
where
    B: TableCatalogObjectBackend,
{
    metadata_maintenance_referenced_object_reports_in_scope(
        backend,
        table_bucket,
        TableMaintenanceObjectScope::Logical { namespace, table },
        warehouse_object_prefix,
        current_metadata,
        retained_metadata_locations,
    )
}

pub(crate) fn metadata_maintenance_referenced_object_reports_for_entry<'a, B>(
    backend: &'a B,
    entry: &'a TableEntry,
    warehouse_object_prefix: Option<&'a str>,
    current_metadata: &'a serde_json::Value,
    retained_metadata_locations: &'a [String],
) -> BoxFuture<'a, TableCatalogStoreResult<Vec<TableMetadataMaintenanceReferencedObjectReport>>>
where
    B: TableCatalogObjectBackend,
{
    Box::pin(async move {
        table_metadata_dir_path_for_entry(entry)?;
        metadata_maintenance_referenced_object_reports_in_scope(
            backend,
            &entry.table_bucket,
            TableMaintenanceObjectScope::Entry(entry),
            warehouse_object_prefix,
            current_metadata,
            retained_metadata_locations,
        )
        .await
    })
}

fn metadata_maintenance_referenced_object_reports_in_scope<'a, B>(
    backend: &'a B,
    table_bucket: &'a str,
    scope: TableMaintenanceObjectScope<'a>,
    warehouse_object_prefix: Option<&'a str>,
    current_metadata: &'a serde_json::Value,
    retained_metadata_locations: &'a [String],
) -> BoxFuture<'a, TableCatalogStoreResult<Vec<TableMetadataMaintenanceReferencedObjectReport>>>
where
    B: TableCatalogObjectBackend,
{
    Box::pin(async move {
        let mut reports = BTreeMap::<String, TableMetadataMaintenanceReferencedObjectAccumulator>::new();
        metadata_maintenance_referenced_object_reports_for_metadata(
            backend,
            table_bucket,
            scope,
            warehouse_object_prefix,
            current_metadata,
            &mut reports,
        )
        .await?;

        for metadata_location in retained_metadata_locations {
            let metadata = match read_table_metadata_value(backend, table_bucket, metadata_location).await {
                Ok(Some(metadata)) => metadata,
                Ok(None) | Err(TableCatalogStoreError::Invalid(_)) => {
                    insert_referenced_object_report(
                        &mut reports,
                        metadata_location.clone(),
                        TableMetadataMaintenanceObjectKind::MetadataFile,
                        TableMetadataMaintenanceObjectState::ManualReviewRequired,
                        TableMetadataMaintenanceReason::UnreadableMetadata,
                    );
                    continue;
                }
                Err(err) => return Err(err),
            };
            metadata_maintenance_referenced_object_reports_for_metadata(
                backend,
                table_bucket,
                scope,
                warehouse_object_prefix,
                &metadata,
                &mut reports,
            )
            .await?;
        }

        Ok(reports
            .into_iter()
            .map(|(object_location, report)| TableMetadataMaintenanceReferencedObjectReport {
                object_location,
                object_kind: report.object_kind,
                state: report.state,
                reasons: report.reasons.into_iter().collect(),
            })
            .collect())
    })
}

fn metadata_maintenance_referenced_object_reports_for_metadata<'a, B>(
    backend: &'a B,
    table_bucket: &'a str,
    scope: TableMaintenanceObjectScope<'a>,
    warehouse_object_prefix: Option<&'a str>,
    metadata: &'a serde_json::Value,
    reports: &'a mut BTreeMap<String, TableMetadataMaintenanceReferencedObjectAccumulator>,
) -> BoxFuture<'a, TableCatalogStoreResult<()>>
where
    B: TableCatalogObjectBackend,
{
    Box::pin(async move {
        let Some(snapshots) = metadata.get("snapshots").and_then(serde_json::Value::as_array) else {
            return Ok(());
        };

        for snapshot in snapshots {
            if let Some(manifest_list_location) = snapshot.get("manifest-list").and_then(serde_json::Value::as_str) {
                metadata_maintenance_referenced_manifest_list(
                    backend,
                    table_bucket,
                    scope,
                    warehouse_object_prefix,
                    manifest_list_location,
                    reports,
                )
                .await?;
                continue;
            }

            let Some(manifests) = snapshot.get("manifests").and_then(serde_json::Value::as_array) else {
                continue;
            };
            for manifest in manifests {
                let Some(manifest_location) = manifest.as_str() else {
                    insert_referenced_object_report(
                        reports,
                        "snapshots[].manifests".to_string(),
                        TableMetadataMaintenanceObjectKind::ManifestFile,
                        TableMetadataMaintenanceObjectState::ManualReviewRequired,
                        TableMetadataMaintenanceReason::UnsupportedManifestAvro,
                    );
                    continue;
                };
                metadata_maintenance_referenced_manifest_file(
                    backend,
                    table_bucket,
                    scope,
                    warehouse_object_prefix,
                    manifest_location,
                    reports,
                )
                .await?;
            }
        }

        Ok(())
    })
}

fn metadata_maintenance_referenced_manifest_list<'a, B>(
    backend: &'a B,
    table_bucket: &'a str,
    scope: TableMaintenanceObjectScope<'a>,
    warehouse_object_prefix: Option<&'a str>,
    manifest_list_location: &'a str,
    reports: &'a mut BTreeMap<String, TableMetadataMaintenanceReferencedObjectAccumulator>,
) -> BoxFuture<'a, TableCatalogStoreResult<()>>
where
    B: TableCatalogObjectBackend,
{
    Box::pin(async move {
        let Some(manifest_list_key) = table_catalog_object_key_from_location(table_bucket, manifest_list_location) else {
            insert_referenced_object_report(
                reports,
                manifest_list_location.to_string(),
                TableMetadataMaintenanceObjectKind::ManifestList,
                TableMetadataMaintenanceObjectState::ManualReviewRequired,
                TableMetadataMaintenanceReason::UnsupportedManifestAvro,
            );
            return Ok(());
        };
        if !scope
            .object_kind(warehouse_object_prefix, &manifest_list_key)
            .is_some_and(|kind| {
                table_maintenance_object_kind_matches_reference(&kind, &TableMetadataMaintenanceObjectKind::ManifestList)
            })
        {
            insert_referenced_object_report(
                reports,
                manifest_list_key,
                TableMetadataMaintenanceObjectKind::ManifestList,
                TableMetadataMaintenanceObjectState::ManualReviewRequired,
                TableMetadataMaintenanceReason::UnsupportedManifestAvro,
            );
            return Ok(());
        }
        insert_referenced_object_report(
            reports,
            manifest_list_key.clone(),
            TableMetadataMaintenanceObjectKind::ManifestList,
            TableMetadataMaintenanceObjectState::Retained,
            TableMetadataMaintenanceReason::ManifestList,
        );

        let manifest_list_object = match backend
            .read_object_limited(table_bucket, &manifest_list_key, TABLE_MANIFEST_AVRO_MAX_SIZE)
            .await
        {
            Ok(Some(manifest_list_object)) => manifest_list_object,
            Ok(None) | Err(TableCatalogStoreError::Invalid(_)) => {
                mark_referenced_object_manual_review(
                    reports,
                    &manifest_list_key,
                    TableMetadataMaintenanceReason::UnsupportedManifestAvro,
                );
                return Ok(());
            }
            Err(err) => return Err(err),
        };
        let manifest_paths = match decode_manifest_list_avro_async(manifest_list_object.data).await {
            Ok(decoded) => decoded
                .references
                .into_iter()
                .map(|reference| reference.manifest_path)
                .collect::<Vec<_>>(),
            Err(TableCatalogStoreError::Invalid(_)) => {
                mark_referenced_object_manual_review(
                    reports,
                    &manifest_list_key,
                    TableMetadataMaintenanceReason::UnsupportedManifestAvro,
                );
                return Ok(());
            }
            Err(err) => return Err(err),
        };
        for manifest_location in manifest_paths {
            metadata_maintenance_referenced_manifest_file(
                backend,
                table_bucket,
                scope,
                warehouse_object_prefix,
                &manifest_location,
                reports,
            )
            .await?;
        }

        Ok(())
    })
}

fn metadata_maintenance_referenced_manifest_file<'a, B>(
    backend: &'a B,
    table_bucket: &'a str,
    scope: TableMaintenanceObjectScope<'a>,
    warehouse_object_prefix: Option<&'a str>,
    manifest_location: &'a str,
    reports: &'a mut BTreeMap<String, TableMetadataMaintenanceReferencedObjectAccumulator>,
) -> BoxFuture<'a, TableCatalogStoreResult<()>>
where
    B: TableCatalogObjectBackend,
{
    Box::pin(async move {
        let Some(manifest_key) = table_catalog_object_key_from_location(table_bucket, manifest_location) else {
            insert_referenced_object_report(
                reports,
                manifest_location.to_string(),
                TableMetadataMaintenanceObjectKind::ManifestFile,
                TableMetadataMaintenanceObjectState::ManualReviewRequired,
                TableMetadataMaintenanceReason::UnsupportedManifestAvro,
            );
            return Ok(());
        };
        if !scope.object_kind(warehouse_object_prefix, &manifest_key).is_some_and(|kind| {
            table_maintenance_object_kind_matches_reference(&kind, &TableMetadataMaintenanceObjectKind::ManifestFile)
        }) {
            insert_referenced_object_report(
                reports,
                manifest_key,
                TableMetadataMaintenanceObjectKind::ManifestFile,
                TableMetadataMaintenanceObjectState::ManualReviewRequired,
                TableMetadataMaintenanceReason::UnsupportedManifestAvro,
            );
            return Ok(());
        }
        insert_referenced_object_report(
            reports,
            manifest_key.clone(),
            TableMetadataMaintenanceObjectKind::ManifestFile,
            TableMetadataMaintenanceObjectState::Retained,
            TableMetadataMaintenanceReason::ManifestFile,
        );

        let manifest_object = match backend
            .read_object_limited(table_bucket, &manifest_key, TABLE_MANIFEST_AVRO_MAX_SIZE)
            .await
        {
            Ok(Some(manifest_object)) => manifest_object,
            Ok(None) | Err(TableCatalogStoreError::Invalid(_)) => {
                mark_referenced_object_manual_review(
                    reports,
                    &manifest_key,
                    TableMetadataMaintenanceReason::UnsupportedManifestAvro,
                );
                return Ok(());
            }
            Err(err) => return Err(err),
        };
        let file_references = match decode_manifest_avro_async(manifest_object.data).await {
            Ok(decoded) => decoded
                .references
                .into_iter()
                .map(|reference| (reference.location, reference.object_kind))
                .collect::<Vec<_>>(),
            Err(TableCatalogStoreError::Invalid(_)) => {
                mark_referenced_object_manual_review(
                    reports,
                    &manifest_key,
                    TableMetadataMaintenanceReason::UnsupportedManifestAvro,
                );
                return Ok(());
            }
            Err(err) => return Err(err),
        };
        for (file_location, object_kind) in file_references {
            let Some(file_key) = table_catalog_object_key_from_location(table_bucket, &file_location) else {
                insert_referenced_object_report(
                    reports,
                    file_location,
                    object_kind,
                    TableMetadataMaintenanceObjectState::ManualReviewRequired,
                    TableMetadataMaintenanceReason::UnsupportedManifestAvro,
                );
                continue;
            };
            if !scope
                .object_kind(warehouse_object_prefix, &file_key)
                .is_some_and(|kind| table_maintenance_object_kind_matches_reference(&kind, &object_kind))
            {
                insert_referenced_object_report(
                    reports,
                    file_key,
                    object_kind,
                    TableMetadataMaintenanceObjectState::ManualReviewRequired,
                    TableMetadataMaintenanceReason::UnsupportedManifestAvro,
                );
                continue;
            }
            insert_referenced_object_report(
                reports,
                file_key,
                object_kind.clone(),
                TableMetadataMaintenanceObjectState::Retained,
                table_metadata_maintenance_reason_for_object_kind(&object_kind),
            );
        }

        Ok(())
    })
}

fn mark_referenced_object_manual_review(
    reports: &mut BTreeMap<String, TableMetadataMaintenanceReferencedObjectAccumulator>,
    object_location: &str,
    reason: TableMetadataMaintenanceReason,
) {
    if let Some(report) = reports.get_mut(object_location) {
        report.state = TableMetadataMaintenanceObjectState::ManualReviewRequired;
        report.reasons.insert(reason);
    }
}

pub(crate) fn table_maintenance_object_kind(
    namespace: &Namespace,
    table: &IdentifierSegment,
    warehouse_object_prefix: Option<&str>,
    object_location: &str,
) -> Option<TableMetadataMaintenanceObjectKind> {
    let metadata_prefix = format!("{}/", default_table_metadata_dir_path(namespace, table));
    if let Some(kind) = table_maintenance_metadata_object_kind(&metadata_prefix, object_location) {
        return Some(kind);
    }

    let data_prefix = format!("{}/", default_table_data_dir_path(namespace, table));
    if object_location
        .strip_prefix(&data_prefix)
        .is_some_and(is_valid_table_maintenance_nested_object)
    {
        return Some(TableMetadataMaintenanceObjectKind::DataFile);
    }

    let delete_prefix = format!("{}/", default_table_delete_dir_path(namespace, table));
    if object_location
        .strip_prefix(&delete_prefix)
        .is_some_and(is_valid_table_maintenance_nested_object)
    {
        return Some(TableMetadataMaintenanceObjectKind::DeleteFile);
    }

    if let Some(warehouse_object_prefix) = warehouse_object_prefix {
        let metadata_prefix = format!("{warehouse_object_prefix}{METADATA_DIR}/");
        if let Some(kind) = table_maintenance_metadata_object_kind(&metadata_prefix, object_location) {
            return Some(kind);
        }

        let data_prefix = format!("{warehouse_object_prefix}{DATA_DIR}/");
        if object_location
            .strip_prefix(&data_prefix)
            .is_some_and(is_valid_table_maintenance_nested_object)
        {
            return Some(TableMetadataMaintenanceObjectKind::DataFile);
        }

        let delete_prefix = format!("{warehouse_object_prefix}{DELETE_DIR}/");
        if object_location
            .strip_prefix(&delete_prefix)
            .is_some_and(is_valid_table_maintenance_nested_object)
        {
            return Some(TableMetadataMaintenanceObjectKind::DeleteFile);
        }
    }

    None
}

pub(crate) fn table_maintenance_object_kind_for_entry(
    entry: &TableEntry,
    warehouse_object_prefix: Option<&str>,
    object_location: &str,
) -> Option<TableMetadataMaintenanceObjectKind> {
    let metadata_dir = table_metadata_dir_path_for_entry(entry).ok()?;
    let metadata_prefix = format!("{metadata_dir}/");
    if let Some(kind) = table_maintenance_metadata_object_kind(&metadata_prefix, object_location) {
        return Some(kind);
    }

    let table_root = metadata_dir.strip_suffix(&format!("/{METADATA_DIR}"))?;
    let data_prefix = format!("{table_root}/{DATA_DIR}/");
    if object_location
        .strip_prefix(&data_prefix)
        .is_some_and(is_valid_table_maintenance_nested_object)
    {
        return Some(TableMetadataMaintenanceObjectKind::DataFile);
    }
    let delete_prefix = format!("{table_root}/{DELETE_DIR}/");
    if object_location
        .strip_prefix(&delete_prefix)
        .is_some_and(is_valid_table_maintenance_nested_object)
    {
        return Some(TableMetadataMaintenanceObjectKind::DeleteFile);
    }

    if let Some(warehouse_object_prefix) = warehouse_object_prefix {
        let metadata_prefix = format!("{warehouse_object_prefix}{METADATA_DIR}/");
        if let Some(kind) = table_maintenance_metadata_object_kind(&metadata_prefix, object_location) {
            return Some(kind);
        }
        let data_prefix = format!("{warehouse_object_prefix}{DATA_DIR}/");
        if object_location
            .strip_prefix(&data_prefix)
            .is_some_and(is_valid_table_maintenance_nested_object)
        {
            return Some(TableMetadataMaintenanceObjectKind::DataFile);
        }
        let delete_prefix = format!("{warehouse_object_prefix}{DELETE_DIR}/");
        if object_location
            .strip_prefix(&delete_prefix)
            .is_some_and(is_valid_table_maintenance_nested_object)
        {
            return Some(TableMetadataMaintenanceObjectKind::DeleteFile);
        }
    }

    None
}

pub(crate) fn table_maintenance_object_kind_matches_reference(
    actual: &TableMetadataMaintenanceObjectKind,
    referenced: &TableMetadataMaintenanceObjectKind,
) -> bool {
    match referenced {
        TableMetadataMaintenanceObjectKind::ManifestList | TableMetadataMaintenanceObjectKind::ManifestFile => matches!(
            actual,
            TableMetadataMaintenanceObjectKind::ManifestList | TableMetadataMaintenanceObjectKind::ManifestFile
        ),
        TableMetadataMaintenanceObjectKind::DeleteFile => matches!(
            actual,
            TableMetadataMaintenanceObjectKind::DataFile | TableMetadataMaintenanceObjectKind::DeleteFile
        ),
        _ => actual == referenced,
    }
}

fn table_maintenance_metadata_object_kind(
    metadata_prefix: &str,
    object_location: &str,
) -> Option<TableMetadataMaintenanceObjectKind> {
    let file_name = object_location.strip_prefix(metadata_prefix)?;
    if file_name.is_empty()
        || file_name.contains('/')
        || file_name.contains('\\')
        || file_name.contains("..")
        || file_name.bytes().any(|byte| byte.is_ascii_control())
        || !file_name.ends_with(".avro")
    {
        return None;
    }
    if file_name.starts_with("snap-") {
        return Some(TableMetadataMaintenanceObjectKind::ManifestList);
    }
    Some(TableMetadataMaintenanceObjectKind::ManifestFile)
}

fn is_valid_table_maintenance_nested_object(suffix: &str) -> bool {
    !suffix.is_empty()
        && !suffix.starts_with('/')
        && !suffix.contains("..")
        && !suffix.contains('\\')
        && !suffix.bytes().any(|byte| byte.is_ascii_control())
}

fn table_metadata_maintenance_reason_for_object_kind(
    object_kind: &TableMetadataMaintenanceObjectKind,
) -> TableMetadataMaintenanceReason {
    match object_kind {
        TableMetadataMaintenanceObjectKind::MetadataFile => TableMetadataMaintenanceReason::CurrentMetadata,
        TableMetadataMaintenanceObjectKind::ManifestList => TableMetadataMaintenanceReason::ManifestList,
        TableMetadataMaintenanceObjectKind::ManifestFile => TableMetadataMaintenanceReason::ManifestFile,
        TableMetadataMaintenanceObjectKind::DataFile => TableMetadataMaintenanceReason::DataFile,
        TableMetadataMaintenanceObjectKind::DeleteFile => TableMetadataMaintenanceReason::DeleteFile,
    }
}

pub(crate) fn metadata_maintenance_reachability_graph_report(
    metadata_file_count: usize,
    referenced_object_reports: &[TableMetadataMaintenanceReferencedObjectReport],
) -> TableMaintenanceReachabilityGraphReport {
    let manifest_list_count = referenced_object_reports
        .iter()
        .filter(|report| report.object_kind == TableMetadataMaintenanceObjectKind::ManifestList)
        .count();
    let manifest_file_count = referenced_object_reports
        .iter()
        .filter(|report| report.object_kind == TableMetadataMaintenanceObjectKind::ManifestFile)
        .count();
    let data_file_count = referenced_object_reports
        .iter()
        .filter(|report| report.object_kind == TableMetadataMaintenanceObjectKind::DataFile)
        .count();
    let delete_file_count = referenced_object_reports
        .iter()
        .filter(|report| report.object_kind == TableMetadataMaintenanceObjectKind::DeleteFile)
        .count();
    let manual_review_count = referenced_object_reports
        .iter()
        .filter(|report| report.state == TableMetadataMaintenanceObjectState::ManualReviewRequired)
        .count();
    let mut reasons = BTreeSet::from([TableMaintenanceReachabilityGraphReason::MetadataJsonParsed]);
    if manifest_list_count > 0 {
        reasons.insert(TableMaintenanceReachabilityGraphReason::ManifestListAvroReferenced);
    }
    if referenced_object_reports.iter().any(|report| {
        report
            .reasons
            .contains(&TableMetadataMaintenanceReason::UnsupportedManifestAvro)
    }) {
        reasons.insert(TableMaintenanceReachabilityGraphReason::ManifestAvroReaderUnavailable);
    }

    TableMaintenanceReachabilityGraphReport {
        status: if manual_review_count == 0 {
            TableMaintenanceReachabilityGraphStatus::Complete
        } else {
            TableMaintenanceReachabilityGraphStatus::ManualReviewRequired
        },
        metadata_file_count,
        manifest_list_count,
        manifest_file_count,
        data_file_count,
        delete_file_count,
        manual_review_count,
        reasons: reasons.into_iter().collect(),
    }
}

pub(crate) fn metadata_maintenance_object_cleanup_reports_for_entry<'a, B>(
    backend: &'a B,
    entry: &'a TableEntry,
    warehouse_object_prefix: Option<&'a str>,
    referenced_object_reports: &'a [TableMetadataMaintenanceReferencedObjectReport],
    now: OffsetDateTime,
) -> BoxFuture<'a, TableCatalogStoreResult<TableMetadataCleanupReportTuple>>
where
    B: TableCatalogObjectBackend,
{
    metadata_maintenance_object_cleanup_reports_in_scope(
        backend,
        &entry.table_bucket,
        TableMaintenanceObjectScope::Entry(entry),
        warehouse_object_prefix,
        referenced_object_reports,
        now,
    )
}

fn metadata_maintenance_object_cleanup_reports_in_scope<'a, B>(
    backend: &'a B,
    table_bucket: &'a str,
    scope: TableMaintenanceObjectScope<'a>,
    warehouse_object_prefix: Option<&'a str>,
    referenced_object_reports: &'a [TableMetadataMaintenanceReferencedObjectReport],
    now: OffsetDateTime,
) -> BoxFuture<'a, TableCatalogStoreResult<TableMetadataCleanupReportTuple>>
where
    B: TableCatalogObjectBackend,
{
    Box::pin(async move {
        let scanned_objects = table_maintenance_cleanup_objects(backend, table_bucket, scope, warehouse_object_prefix).await?;
        if referenced_object_reports
            .iter()
            .any(|report| report.state == TableMetadataMaintenanceObjectState::ManualReviewRequired)
        {
            return Ok((scanned_objects.len(), Vec::new(), Vec::new(), Vec::new()));
        }

        let referenced_locations = referenced_object_reports
            .iter()
            .filter_map(|report| table_catalog_object_key_from_location(table_bucket, &report.object_location))
            .collect::<BTreeSet<_>>();
        let mut cleanup_candidate_locations = Vec::new();
        let mut deletable_object_locations = Vec::new();
        let mut cleanup_reports = Vec::new();

        for (object_location, object_kind) in scanned_objects {
            if referenced_locations.contains(&object_location) {
                continue;
            }
            let mut reasons = BTreeSet::from([
                table_metadata_maintenance_reason_for_object_kind(&object_kind),
                TableMetadataMaintenanceReason::NoCurrentReachability,
            ]);
            let state = match backend.object_metadata(table_bucket, &object_location).await? {
                Some(object) if metadata_candidate_is_past_safety_window(object.mod_time, now) => {
                    reasons.insert(TableMetadataMaintenanceReason::SafetyWindowSatisfied);
                    cleanup_candidate_locations.push(object_location.clone());
                    deletable_object_locations.push(object_location.clone());
                    TableMetadataMaintenanceObjectState::Deletable
                }
                _ => {
                    reasons.insert(TableMetadataMaintenanceReason::SafetyWindowPending);
                    cleanup_candidate_locations.push(object_location.clone());
                    TableMetadataMaintenanceObjectState::PendingSafetyWindow
                }
            };
            cleanup_reports.push(TableMetadataMaintenanceObjectCleanupReport {
                object_location,
                object_kind,
                state,
                reasons: reasons.into_iter().collect(),
            });
        }

        Ok((
            referenced_locations.len() + cleanup_reports.len(),
            cleanup_candidate_locations,
            deletable_object_locations,
            cleanup_reports,
        ))
    })
}

fn table_maintenance_cleanup_objects<'a, B>(
    backend: &'a B,
    table_bucket: &'a str,
    scope: TableMaintenanceObjectScope<'a>,
    warehouse_object_prefix: Option<&'a str>,
) -> BoxFuture<'a, TableCatalogStoreResult<BTreeMap<String, TableMetadataMaintenanceObjectKind>>>
where
    B: TableCatalogObjectBackend,
{
    Box::pin(async move {
        let mut objects = BTreeMap::new();
        let (metadata_dir, data_dir, delete_dir) = scope.object_directories()?;
        let mut metadata_prefixes = vec![format!("{metadata_dir}/")];
        let mut data_prefixes = vec![format!("{data_dir}/")];
        let mut delete_prefixes = vec![format!("{delete_dir}/")];
        if let Some(warehouse_object_prefix) = warehouse_object_prefix {
            metadata_prefixes.push(format!("{warehouse_object_prefix}{METADATA_DIR}/"));
            data_prefixes.push(format!("{warehouse_object_prefix}{DATA_DIR}/"));
            delete_prefixes.push(format!("{warehouse_object_prefix}{DELETE_DIR}/"));
        }
        metadata_prefixes.sort();
        metadata_prefixes.dedup();
        data_prefixes.sort();
        data_prefixes.dedup();
        delete_prefixes.sort();
        delete_prefixes.dedup();

        for metadata_prefix in metadata_prefixes {
            for object in backend.list_objects(table_bucket, &metadata_prefix).await? {
                if let Some(kind) = scope.object_kind(warehouse_object_prefix, &object)
                    && matches!(
                        kind,
                        TableMetadataMaintenanceObjectKind::ManifestList | TableMetadataMaintenanceObjectKind::ManifestFile
                    )
                {
                    objects.insert(object, kind);
                }
            }
        }

        for data_prefix in data_prefixes {
            for object in backend.list_objects(table_bucket, &data_prefix).await? {
                if scope.object_kind(warehouse_object_prefix, &object) == Some(TableMetadataMaintenanceObjectKind::DataFile) {
                    objects.insert(object, TableMetadataMaintenanceObjectKind::DataFile);
                }
            }
        }

        for delete_prefix in delete_prefixes {
            for object in backend.list_objects(table_bucket, &delete_prefix).await? {
                if scope.object_kind(warehouse_object_prefix, &object) == Some(TableMetadataMaintenanceObjectKind::DeleteFile) {
                    objects.insert(object, TableMetadataMaintenanceObjectKind::DeleteFile);
                }
            }
        }

        Ok(objects)
    })
}

pub(crate) fn mark_deleted_metadata_object_reports(
    object_reports: &mut [TableMetadataMaintenanceObjectReport],
    deleted_locations: &BTreeSet<String>,
) {
    for object_report in object_reports {
        if !deleted_locations.contains(&object_report.metadata_location) {
            continue;
        }
        object_report.state = TableMetadataMaintenanceObjectState::Deleted;
        if !object_report
            .reasons
            .contains(&TableMetadataMaintenanceReason::DeletedByMaintenance)
        {
            object_report
                .reasons
                .push(TableMetadataMaintenanceReason::DeletedByMaintenance);
        }
    }
}

pub(crate) fn mark_deleted_object_cleanup_reports(
    object_reports: &mut [TableMetadataMaintenanceObjectCleanupReport],
    deleted_locations: &BTreeSet<String>,
) {
    for object_report in object_reports {
        if !deleted_locations.contains(&object_report.object_location) {
            continue;
        }
        object_report.state = TableMetadataMaintenanceObjectState::Deleted;
        if !object_report
            .reasons
            .contains(&TableMetadataMaintenanceReason::DeletedByMaintenance)
        {
            object_report
                .reasons
                .push(TableMetadataMaintenanceReason::DeletedByMaintenance);
        }
    }
}

pub(crate) fn diagnose_table_catalog_from_export<'a, B>(
    backend: &'a B,
    catalog: TableCatalogExport,
    commit_recovery: TableCommitRecoveryReport,
    retain_recent_metadata_files: usize,
) -> BoxFuture<'a, TableCatalogStoreResult<TableCatalogDiagnosticsReport>>
where
    B: TableCatalogObjectBackend,
{
    Box::pin(async move {
        let current_metadata_location =
            table_catalog_object_key_from_location(&catalog.table.table_bucket, &catalog.table.metadata_location);
        let backing_manifest = catalog.backing_manifest.clone();
        let metadata_prefix = table_metadata_dir_path_for_entry(&catalog.table)
            .ok()
            .map(|directory| format!("{directory}/"));
        let is_valid_location = |location: &str| {
            metadata_prefix.as_ref().is_some_and(|prefix| {
                location
                    .strip_prefix(prefix.as_str())
                    .is_some_and(is_valid_table_metadata_file_name)
            })
        };
        let mut retained = BTreeSet::new();
        let mut current_metadata_for_refs = None;
        let current_metadata_status =
            if let Some(current_metadata_location) = current_metadata_location.filter(|location| is_valid_location(location)) {
                retained.insert(current_metadata_location.clone());
                match read_table_metadata_value(backend, &catalog.table_bucket.table_bucket, &current_metadata_location).await {
                    Ok(Some(current_metadata)) => {
                        retained.extend(metadata_log_locations_matching(
                            &current_metadata,
                            &catalog.table_bucket.table_bucket,
                            is_valid_location,
                        ));
                        current_metadata_for_refs = Some(current_metadata);
                        TableMetadataPointerStatus::Valid
                    }
                    Ok(None) => TableMetadataPointerStatus::MissingObject,
                    Err(TableCatalogStoreError::Invalid(_)) => TableMetadataPointerStatus::InvalidJson,
                    Err(err) => return Err(err),
                }
            } else {
                TableMetadataPointerStatus::InvalidLocation
            };

        let mut metadata_locations = Vec::new();
        // A renamed or registered table can keep a metadata directory unrelated to its current name.
        // If the pointer is invalid, no directory can safely be treated as owned by this table.
        if let Some(metadata_prefix) = metadata_prefix.as_ref() {
            for object in backend
                .list_objects(&catalog.table_bucket.table_bucket, metadata_prefix)
                .await?
            {
                if is_valid_location(&object) {
                    metadata_locations.push(object);
                }
            }
        }
        metadata_locations.sort();
        metadata_locations.dedup();

        for metadata_location in metadata_locations.iter().rev().take(retain_recent_metadata_files) {
            retained.insert(metadata_location.clone());
        }
        if let Some(current_metadata) = current_metadata_for_refs.as_ref() {
            retained.extend(
                metadata_locations_for_protected_snapshot_refs_matching(
                    backend,
                    &catalog.table_bucket.table_bucket,
                    current_metadata,
                    &metadata_locations,
                    is_valid_location,
                )
                .await?,
            );
        }

        let orphan_metadata_candidate_locations = metadata_locations
            .into_iter()
            .filter(|metadata_location| !retained.contains(metadata_location))
            .collect();
        let (recovery_status, recommended_actions) = table_catalog_recovery_summary(&current_metadata_status, &commit_recovery);

        Ok(TableCatalogDiagnosticsReport {
            catalog,
            current_metadata_status,
            recovery_status,
            recommended_actions,
            commit_recovery,
            backing_manifest,
            orphan_metadata_candidate_locations,
        })
    })
}
