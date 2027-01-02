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

use crate::identifier::{default_table_root_prefix, is_valid_table_metadata_file_name};
use crate::*;
use futures::future::BoxFuture;
use std::borrow::Cow;

type TableMetadataCleanupReportTuple = (usize, Vec<String>, Vec<String>, Vec<TableMetadataMaintenanceObjectCleanupReport>);

pub fn insert_metadata_maintenance_reason(
    reasons_by_location: &mut BTreeMap<String, BTreeSet<TableMetadataMaintenanceReason>>,
    metadata_location: String,
    reason: TableMetadataMaintenanceReason,
) {
    reasons_by_location.entry(metadata_location).or_default().insert(reason);
}

pub fn metadata_maintenance_object_reports(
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

const MAINTENANCE_DIRS: [&str; 3] = [METADATA_DIR, DATA_DIR, DELETE_DIR];

fn table_prefix_from_metadata_dir(metadata_dir: &str) -> Option<&str> {
    metadata_dir.strip_suffix(METADATA_DIR).filter(|prefix| prefix.ends_with('/'))
}

pub fn maintenance_cleanup_roots(entry: &TableEntry) -> TableCatalogStoreResult<Vec<String>> {
    let metadata_dir = table_metadata_dir_path_for_entry(entry)?;
    let table_prefix = table_prefix_from_metadata_dir(&metadata_dir)
        .ok_or_else(|| invalid("maintenance metadata directory has no table root"))?;
    let warehouse = table_warehouse_object_prefix(entry)?;
    Ok([table_prefix, &warehouse]
        .into_iter()
        .flat_map(|prefix| MAINTENANCE_DIRS.map(|directory| format!("{prefix}{directory}/")))
        .collect())
}

struct TableMaintenanceObjectScope<'a> {
    table_prefix: String,
    warehouse_prefix: Option<&'a str>,
}

impl<'a> TableMaintenanceObjectScope<'a> {
    fn logical(namespace: &Namespace, table: &IdentifierSegment, warehouse_prefix: Option<&'a str>) -> Self {
        Self {
            table_prefix: format!("{}{}/", default_table_root_prefix(namespace), table.as_str()),
            warehouse_prefix,
        }
    }

    fn for_entry(entry: &TableEntry, warehouse_prefix: Option<&'a str>) -> TableCatalogStoreResult<Self> {
        let metadata_dir = table_metadata_dir_path_for_entry(entry)?;
        let prefix = table_prefix_from_metadata_dir(&metadata_dir)
            .ok_or_else(|| invalid("current metadata location must be inside a table metadata directory"))?;
        Ok(Self {
            table_prefix: prefix.to_owned(),
            warehouse_prefix,
        })
    }

    fn prefixes(&self) -> impl Iterator<Item = &str> {
        std::iter::once(self.table_prefix.as_str()).chain(self.warehouse_prefix)
    }

    // A warehouse prefix may overlap the table. Keep the first valid match and
    // its directory so a listing cannot reclassify an object under another root.
    fn classify<'b>(&self, location: &'b str) -> Option<(&'b str, TableMetadataMaintenanceObjectKind)> {
        self.prefixes().find_map(|prefix| {
            let (directory, suffix) = location.strip_prefix(prefix)?.split_once('/')?;
            let kind = match directory {
                METADATA_DIR => table_maintenance_metadata_object_kind(suffix)?,
                DATA_DIR if is_valid_table_maintenance_nested_object(suffix) => TableMetadataMaintenanceObjectKind::DataFile,
                DELETE_DIR if is_valid_table_maintenance_nested_object(suffix) => TableMetadataMaintenanceObjectKind::DeleteFile,
                _ => return None,
            };
            Some((directory, kind))
        })
    }
}

pub fn metadata_maintenance_referenced_object_reports<'a, B>(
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
    Box::pin(async move {
        let scope = TableMaintenanceObjectScope::logical(namespace, table, warehouse_object_prefix);
        metadata_maintenance_referenced_object_reports_in_scope(
            backend,
            table_bucket,
            &scope,
            current_metadata,
            retained_metadata_locations,
        )
        .await
    })
}

pub fn metadata_maintenance_referenced_object_reports_for_entry<'a, B>(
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
        let scope = TableMaintenanceObjectScope::for_entry(entry, warehouse_object_prefix)?;
        metadata_maintenance_referenced_object_reports_in_scope(
            backend,
            &entry.table_bucket,
            &scope,
            current_metadata,
            retained_metadata_locations,
        )
        .await
    })
}

async fn metadata_maintenance_referenced_object_reports_in_scope<B: TableCatalogObjectBackend>(
    backend: &B,
    table_bucket: &str,
    scope: &TableMaintenanceObjectScope<'_>,
    current_metadata: &serde_json::Value,
    retained_metadata_locations: &[String],
) -> TableCatalogStoreResult<Vec<TableMetadataMaintenanceReferencedObjectReport>> {
    let mut scan = ReferenceScan {
        backend,
        table_bucket,
        scope,
        reports: BTreeMap::new(),
    };
    scan.visit_metadata(current_metadata).await?;
    for location in retained_metadata_locations {
        match read_table_metadata_value(backend, table_bucket, location).await {
            Ok(Some(metadata)) => scan.visit_metadata(&metadata).await?,
            Ok(None) | Err(TableCatalogStoreError::Invalid(_)) => {
                scan.require_review(
                    location.clone(),
                    TableMetadataMaintenanceObjectKind::MetadataFile,
                    TableMetadataMaintenanceReason::UnreadableMetadata,
                );
            }
            Err(err) => return Err(err),
        }
    }

    Ok(scan
        .reports
        .into_iter()
        .map(|(object_location, report)| TableMetadataMaintenanceReferencedObjectReport {
            object_location,
            object_kind: report.object_kind,
            state: report.state,
            reasons: report.reasons.into_iter().collect(),
        })
        .collect())
}

struct ReferenceScan<'a, B> {
    backend: &'a B,
    table_bucket: &'a str,
    scope: &'a TableMaintenanceObjectScope<'a>,
    reports: BTreeMap<String, TableMetadataMaintenanceReferencedObjectAccumulator>,
}

impl<B: TableCatalogObjectBackend> ReferenceScan<'_, B> {
    fn entry(
        &mut self,
        location: String,
        object_kind: TableMetadataMaintenanceObjectKind,
    ) -> &mut TableMetadataMaintenanceReferencedObjectAccumulator {
        self.reports
            .entry(location)
            .or_insert_with(|| TableMetadataMaintenanceReferencedObjectAccumulator {
                object_kind,
                state: TableMetadataMaintenanceObjectState::Retained,
                reasons: BTreeSet::new(),
            })
    }

    fn retain(&mut self, key: String, kind: TableMetadataMaintenanceObjectKind) {
        let reason = table_metadata_maintenance_reason_for_object_kind(&kind);
        self.entry(key, kind).reasons.insert(reason);
    }

    fn require_review(
        &mut self,
        location: String,
        kind: TableMetadataMaintenanceObjectKind,
        reason: TableMetadataMaintenanceReason,
    ) {
        let report = self.entry(location, kind);
        report.state = TableMetadataMaintenanceObjectState::ManualReviewRequired;
        report.reasons.insert(reason);
    }

    // Invalid locations keep their original spelling. Once parsed, even an
    // out-of-scope object is reported under its bucket-relative key.
    fn resolve(&mut self, location: Cow<'_, str>, kind: &TableMetadataMaintenanceObjectKind) -> Option<String> {
        let key = table_catalog_object_key_from_location(self.table_bucket, &location);
        if key
            .as_deref()
            .and_then(|key| self.scope.classify(key))
            .is_some_and(|(_, actual)| table_maintenance_object_kind_matches_reference(&actual, kind))
        {
            return key;
        }
        self.require_review(
            key.unwrap_or_else(|| location.into_owned()),
            kind.clone(),
            TableMetadataMaintenanceReason::UnsupportedManifestAvro,
        );
        None
    }

    async fn read_avro<T>(
        &mut self,
        location: &str,
        kind: TableMetadataMaintenanceObjectKind,
        decode: impl FnOnce(Vec<u8>) -> BoxFuture<'static, TableCatalogStoreResult<T>>,
    ) -> TableCatalogStoreResult<Option<T>> {
        let Some(key) = self.resolve(location.into(), &kind) else {
            return Ok(None);
        };
        // A missing or unreadable manifest still contributes its retention reason.
        self.retain(key.clone(), kind.clone());
        let decoded = match self
            .backend
            .read_object_limited(self.table_bucket, &key, TABLE_MANIFEST_AVRO_MAX_SIZE)
            .await
        {
            Ok(Some(object)) => decode(object.data).await.map(Some),
            Ok(None) => Ok(None),
            Err(err) => Err(err),
        };
        match decoded {
            Ok(None) | Err(TableCatalogStoreError::Invalid(_)) => {
                self.require_review(key, kind, TableMetadataMaintenanceReason::UnsupportedManifestAvro);
                Ok(None)
            }
            result => result,
        }
    }

    async fn visit_metadata(&mut self, metadata: &serde_json::Value) -> TableCatalogStoreResult<()> {
        let Some(snapshots) = metadata.get("snapshots").and_then(serde_json::Value::as_array) else {
            return Ok(());
        };
        for snapshot in snapshots {
            if let Some(location) = snapshot.get("manifest-list").and_then(serde_json::Value::as_str) {
                let Some(list) = self
                    .read_avro(
                        location,
                        TableMetadataMaintenanceObjectKind::ManifestList,
                        decode_manifest_list_avro_async,
                    )
                    .await?
                else {
                    continue;
                };
                let paths = list
                    .references
                    .into_iter()
                    .map(|reference| reference.manifest_path)
                    .collect::<Vec<_>>();
                for path in paths {
                    self.visit_manifest(&path).await?;
                }
                continue;
            }

            let Some(manifests) = snapshot.get("manifests").and_then(serde_json::Value::as_array) else {
                continue;
            };
            for manifest in manifests {
                if let Some(location) = manifest.as_str() {
                    self.visit_manifest(location).await?;
                } else {
                    self.require_review(
                        "snapshots[].manifests".to_string(),
                        TableMetadataMaintenanceObjectKind::ManifestFile,
                        TableMetadataMaintenanceReason::UnsupportedManifestAvro,
                    );
                }
            }
        }
        Ok(())
    }

    async fn visit_manifest(&mut self, location: &str) -> TableCatalogStoreResult<()> {
        let Some(manifest) = self
            .read_avro(location, TableMetadataMaintenanceObjectKind::ManifestFile, decode_manifest_avro_async)
            .await?
        else {
            return Ok(());
        };
        // Release decoded partition values and file metadata before the report map grows.
        let references = manifest
            .references
            .into_iter()
            .map(|reference| (reference.location, reference.object_kind))
            .collect::<Vec<_>>();
        for (location, kind) in references {
            if let Some(key) = self.resolve(location.into(), &kind) {
                self.retain(key, kind);
            }
        }
        Ok(())
    }
}

pub fn table_maintenance_object_kind(
    namespace: &Namespace,
    table: &IdentifierSegment,
    warehouse_object_prefix: Option<&str>,
    object_location: &str,
) -> Option<TableMetadataMaintenanceObjectKind> {
    TableMaintenanceObjectScope::logical(namespace, table, warehouse_object_prefix)
        .classify(object_location)
        .map(|(_, kind)| kind)
}

pub fn table_maintenance_object_kind_for_entry(
    entry: &TableEntry,
    warehouse_object_prefix: Option<&str>,
    object_location: &str,
) -> Option<TableMetadataMaintenanceObjectKind> {
    TableMaintenanceObjectScope::for_entry(entry, warehouse_object_prefix)
        .ok()?
        .classify(object_location)
        .map(|(_, kind)| kind)
}

pub fn table_maintenance_object_kind_matches_reference(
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

fn table_maintenance_metadata_object_kind(file_name: &str) -> Option<TableMetadataMaintenanceObjectKind> {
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

pub fn metadata_maintenance_reachability_graph_report(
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

pub fn metadata_maintenance_object_cleanup_reports_for_entry<'a, B>(
    backend: &'a B,
    entry: &'a TableEntry,
    warehouse_object_prefix: Option<&'a str>,
    referenced_object_reports: &'a [TableMetadataMaintenanceReferencedObjectReport],
    now: OffsetDateTime,
) -> BoxFuture<'a, TableCatalogStoreResult<TableMetadataCleanupReportTuple>>
where
    B: TableCatalogObjectBackend,
{
    Box::pin(async move {
        let table_bucket = entry.table_bucket.as_str();
        let scope = TableMaintenanceObjectScope::for_entry(entry, warehouse_object_prefix)?;
        let scanned_objects = table_maintenance_cleanup_objects(backend, table_bucket, &scope).await?;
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
    scope: &'a TableMaintenanceObjectScope<'a>,
) -> BoxFuture<'a, TableCatalogStoreResult<BTreeMap<String, TableMetadataMaintenanceObjectKind>>>
where
    B: TableCatalogObjectBackend,
{
    Box::pin(async move {
        let mut objects = BTreeMap::new();
        for directory in MAINTENANCE_DIRS {
            let mut prefixes = scope
                .prefixes()
                .map(|prefix| format!("{prefix}{directory}/"))
                .collect::<Vec<_>>();
            prefixes.sort();
            prefixes.dedup();
            for prefix in prefixes {
                for object in backend.list_objects(table_bucket, &prefix).await? {
                    if let Some((matched, kind)) = scope.classify(&object)
                        && matched == directory
                    {
                        objects.insert(object, kind);
                    }
                }
            }
        }
        Ok(objects)
    })
}

pub fn mark_deleted_metadata_object_reports(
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

pub fn mark_deleted_object_cleanup_reports(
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

pub fn diagnose_table_catalog_from_export<'a, B>(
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
