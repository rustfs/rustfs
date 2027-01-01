// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Stateless wire DTOs and operational constants for RustFS catalog admin & maintenance routes
//! mounted alongside Apache Iceberg REST under `/iceberg/v1` and `/_iceberg/v1`.

use crate::iceberg_rest::{IcebergProtocolError, RestLoadTableResponse, parse_boolean_query};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

pub const CATALOG_BACKUP_IMPORT_BODY_MAX_SIZE: usize = 64 * 1024 * 1024;
pub const CATALOG_BACKUP_PREPARE_BODY_MAX_SIZE: usize = 24 * 1024 * 1024;
pub const CATALOG_BACKUP_PREPARE_OBJECT_MAX_SIZE: usize = 16 * 1024 * 1024;
pub const CATALOG_BACKUP_PREPARE_BASE64_MAX_SIZE: usize = CATALOG_BACKUP_PREPARE_OBJECT_MAX_SIZE.div_ceil(3) * 4;

pub const DEFAULT_TABLE_MAINTENANCE_SCHEDULER_ID: &str = "rustfs-maintenance-scheduler";
pub const DEFAULT_TABLE_MAINTENANCE_WORKER_ID: &str = "rustfs-maintenance-worker";

pub const EXTERNAL_CATALOG_BRIDGE_STATUS_UNCONFIGURED: &str = "bridge-unconfigured";
pub const EXTERNAL_CATALOG_BRIDGE_STATUS_CONFIGURED: &str = "bridge-configured";
pub const EXTERNAL_CATALOG_BRIDGE_SYNC_STATUS: &str = "synced";
pub const EXTERNAL_CATALOG_BRIDGE_SUPPORTED_STATUS: &str = "operator-sync-supported";
pub const EXTERNAL_CATALOG_BRIDGE_SUPPORTED_REASON: &str =
    "operator-supplied metadata pointer sync is supported; online vendor SDK synchronization is not claimed";
pub const EXTERNAL_CATALOG_POLICY_MODE_RUSTFS: &str = "rustfs-authoritative";
pub const EXTERNAL_CATALOG_CREDENTIAL_MODE_RUSTFS: &str = "rustfs-table-credentials";
pub const EXTERNAL_CATALOG_SYNC_MODE_MANUAL: &str = "manual";
pub const EXTERNAL_CATALOG_ROLLBACK_RETAIN_CURRENT: &str = "retain-current-pointer";
pub const EXTERNAL_CATALOG_SYNC_OPERATION: &str = "external-catalog-sync";
pub const EXTERNAL_CATALOG_SYNC_WRITER: &str = "rustfs-external-catalog-bridge";
pub const EXTERNAL_CATALOG_ACTION_REGISTERED: &str = "registered";
pub const EXTERNAL_CATALOG_ACTION_COMMITTED: &str = "committed";
pub const EXTERNAL_CATALOG_BRIDGE_CAPABILITIES: &[&str] = &["polaris", "glue", "dlf", "hive-metastore"];

pub fn parse_cleanup_requested_query(uri: &http::Uri) -> Result<bool, IcebergProtocolError> {
    parse_boolean_query(uri, "cleanup")
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct TableBucketResponse {
    #[serde(rename = "disable-supported")]
    pub disable_supported: bool,
    #[serde(rename = "table-bucket")]
    pub table_bucket: String,
    pub enabled: bool,
    #[serde(rename = "catalog-type")]
    pub catalog_type: String,
    pub warehouse: String,
    #[serde(rename = "warehouse-location")]
    pub warehouse_location: String,
    #[serde(rename = "catalog-uri")]
    pub catalog_uri: String,
    #[serde(rename = "compat-catalog-uri")]
    pub compat_catalog_uri: String,
    #[serde(rename = "credential-vending")]
    pub credential_vending: &'static str,
    #[serde(rename = "credential-scope")]
    pub credential_scope: &'static str,
    #[serde(rename = "credential-scope-prefix")]
    pub credential_scope_prefix: String,
    #[serde(rename = "catalog-entry-present")]
    pub catalog_entry_present: bool,
    /// The marker protects the bucket, but its catalog stays unusable until every node has
    /// finished the writes it admitted before the marker.
    #[serde(rename = "enablement-pending")]
    pub enablement_pending: bool,
    pub properties: BTreeMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PutTableRefRequest {
    #[serde(rename = "snapshot-id")]
    pub snapshot_id: i64,
    #[serde(rename = "type")]
    pub ref_type: String,
    #[serde(default, rename = "expected-snapshot-id")]
    pub expected_snapshot_id: Option<serde_json::Value>,
    #[serde(default, rename = "min-snapshots-to-keep")]
    pub min_snapshots_to_keep: Option<i64>,
    #[serde(default, rename = "max-snapshot-age-ms")]
    pub max_snapshot_age_ms: Option<i64>,
    #[serde(default, rename = "max-ref-age-ms")]
    pub max_ref_age_ms: Option<i64>,
    #[serde(default, rename = "commit-id")]
    pub commit_id: Option<String>,
    #[serde(default, rename = "idempotency-key")]
    pub idempotency_key: Option<String>,
    #[serde(default)]
    pub writer: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeleteTableRefRequest {
    #[serde(default, rename = "expected-snapshot-id")]
    pub expected_snapshot_id: Option<serde_json::Value>,
    #[serde(default)]
    pub force: bool,
    #[serde(default, rename = "commit-id")]
    pub commit_id: Option<String>,
    #[serde(default, rename = "idempotency-key")]
    pub idempotency_key: Option<String>,
    #[serde(default)]
    pub writer: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub struct TableRefsResponse {
    pub table_bucket: String,
    pub namespace: String,
    pub table: String,
    pub current_metadata_location: String,
    pub current_snapshot_id: Option<i64>,
    pub protected_ref_count: usize,
    pub user_defined_ref_count: usize,
    pub refs: BTreeMap<String, serde_json::Value>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TableMaintenanceSchedulerRunRequest {
    #[serde(default, rename = "scheduler-id")]
    pub scheduler_id: Option<String>,
}

impl TableMaintenanceSchedulerRunRequest {
    pub fn scheduler_id(&self) -> &str {
        self.scheduler_id.as_deref().unwrap_or(DEFAULT_TABLE_MAINTENANCE_SCHEDULER_ID)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TableMaintenanceWorkerRunRequest {
    #[serde(default, rename = "worker-id")]
    pub worker_id: Option<String>,
    #[serde(
        default,
        rename = "expected-job-id",
        deserialize_with = "deserialize_present_worker_condition_field"
    )]
    pub expected_job_id: Option<String>,
    #[serde(
        default,
        rename = "expected-attempt",
        deserialize_with = "deserialize_present_worker_condition_field"
    )]
    pub expected_attempt: Option<u16>,
}

// Explicit null must not turn a conditional request into an unconditional run.
fn deserialize_present_worker_condition_field<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    T::deserialize(deserializer).map(Some)
}

impl TableMaintenanceWorkerRunRequest {
    pub fn worker_id(&self) -> &str {
        self.worker_id.as_deref().unwrap_or(DEFAULT_TABLE_MAINTENANCE_WORKER_ID)
    }

    pub fn raw_condition(&self) -> Result<Option<(String, u16)>, &'static str> {
        match (&self.expected_job_id, self.expected_attempt) {
            (None, None) => Ok(None),
            (Some(job_id), Some(attempt)) => {
                if job_id.trim().is_empty() || self.worker_id().trim().is_empty() {
                    return Err("conditional maintenance requires non-empty job and worker ids");
                }
                Ok(Some((job_id.clone(), attempt)))
            }
            _ => Err("expected-job-id and expected-attempt must be supplied together"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TableMaintenanceHeartbeatRequest {
    #[serde(rename = "lease-id")]
    pub lease_id: String,
    #[serde(rename = "worker-id")]
    pub worker_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UpdateTableMetadataLocationRequest {
    #[serde(rename = "metadata-location", alias = "metadataLocation")]
    pub metadata_location: String,
    #[serde(rename = "version-token", alias = "versionToken")]
    pub version_token: String,
    #[serde(default, rename = "commit-id", alias = "commitId")]
    pub commit_id: Option<String>,
    #[serde(default, rename = "idempotency-key", alias = "idempotencyKey")]
    pub idempotency_key: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct TableMetadataLocationResponse {
    #[serde(rename = "metadata-location")]
    pub metadata_location: String,
    #[serde(rename = "version-token")]
    pub version_token: String,
    pub generation: u64,
    #[serde(rename = "warehouse-location")]
    pub warehouse_location: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CatalogImportRequest {
    #[serde(rename = "metadata-location", alias = "metadataLocation")]
    pub metadata_location: String,
    #[serde(default)]
    pub properties: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CatalogBackupRequest {
    #[serde(default, rename = "expected-snapshot-etag")]
    pub expected_snapshot_etag: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CatalogBackupExportRequest {
    #[serde(rename = "backup-id")]
    pub backup_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CatalogBackupObjectPrepareRequest {
    #[serde(rename = "backup-id")]
    pub backup_id: String,
    pub object: String,
    #[serde(rename = "data-base64")]
    pub data_base64: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CatalogRestoreRequest {
    #[serde(rename = "backup-id")]
    pub backup_id: String,
    #[serde(default, rename = "restore-id")]
    pub restore_id: Option<String>,
    #[serde(default, rename = "expected-snapshot-etag")]
    pub expected_snapshot_etag: Option<String>,
    #[serde(default, rename = "allow-replace")]
    pub allow_replace: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExternalCatalogBridgeRequest {
    pub catalog: String,
    #[serde(default, rename = "external-catalog-id", alias = "externalCatalogId")]
    pub external_catalog_id: Option<String>,
    #[serde(rename = "external-namespace", alias = "externalNamespace")]
    pub external_namespace: String,
    #[serde(rename = "external-table", alias = "externalTable")]
    pub external_table: String,
    #[serde(default, rename = "external-table-uuid", alias = "externalTableUuid")]
    pub external_table_uuid: Option<String>,
    #[serde(default, rename = "metadata-location", alias = "metadataLocation")]
    pub metadata_location: Option<String>,
    #[serde(default, rename = "external-version-token", alias = "externalVersionToken")]
    pub external_version_token: Option<String>,
    #[serde(default, rename = "policy-mode", alias = "policyMode")]
    pub policy_mode: Option<String>,
    #[serde(default, rename = "credential-mode", alias = "credentialMode")]
    pub credential_mode: Option<String>,
    #[serde(default, rename = "sync-mode", alias = "syncMode")]
    pub sync_mode: Option<String>,
    #[serde(default)]
    pub properties: BTreeMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExternalCatalogBridgeSyncRequest {
    pub catalog: String,
    #[serde(default, rename = "external-catalog-id", alias = "externalCatalogId")]
    pub external_catalog_id: Option<String>,
    #[serde(rename = "external-namespace", alias = "externalNamespace")]
    pub external_namespace: String,
    #[serde(rename = "external-table", alias = "externalTable")]
    pub external_table: String,
    #[serde(default, rename = "external-table-uuid", alias = "externalTableUuid")]
    pub external_table_uuid: Option<String>,
    #[serde(rename = "metadata-location", alias = "metadataLocation")]
    pub metadata_location: String,
    #[serde(default, rename = "external-version-token", alias = "externalVersionToken")]
    pub external_version_token: Option<String>,
    #[serde(default, rename = "expected-version-token", alias = "expectedVersionToken")]
    pub expected_version_token: Option<String>,
    #[serde(default, rename = "expected-metadata-location", alias = "expectedMetadataLocation")]
    pub expected_metadata_location: Option<String>,
    #[serde(default, rename = "commit-id", alias = "commitId")]
    pub commit_id: Option<String>,
    #[serde(default, rename = "idempotency-key", alias = "idempotencyKey")]
    pub idempotency_key: Option<String>,
    #[serde(default, rename = "policy-mode", alias = "policyMode")]
    pub policy_mode: Option<String>,
    #[serde(default, rename = "credential-mode", alias = "credentialMode")]
    pub credential_mode: Option<String>,
    #[serde(default, rename = "rollback-strategy", alias = "rollbackStrategy")]
    pub rollback_strategy: Option<String>,
    #[serde(default)]
    pub properties: BTreeMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RollbackTableRequest {
    #[serde(rename = "metadata-location", alias = "metadataLocation")]
    pub metadata_location: String,
    #[serde(rename = "version-token", alias = "versionToken")]
    pub version_token: String,
    #[serde(default, rename = "commit-id", alias = "commitId")]
    pub commit_id: Option<String>,
    #[serde(default, rename = "idempotency-key", alias = "idempotencyKey")]
    pub idempotency_key: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub struct ExternalCatalogBridgeResponse {
    pub table_bucket: String,
    pub namespace: String,
    pub table: String,
    pub status: String,
    pub supported_import: String,
    #[serde(default)]
    pub capabilities: Vec<ExternalCatalogBridgeCapability>,
    #[serde(default)]
    pub unsupported_bridges: Vec<ExternalCatalogBridgeCapability>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bridge: Option<ExternalCatalogBridgeStateResponse>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub struct ExternalCatalogBridgeCapability {
    pub catalog: String,
    pub status: String,
    pub reason: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub struct ExternalCatalogBridgeStateResponse {
    pub catalog: String,
    pub external_catalog_id: Option<String>,
    pub external_namespace: String,
    pub external_table: String,
    pub external_table_uuid: Option<String>,
    pub metadata_location: Option<String>,
    pub external_version_token: Option<String>,
    pub policy_mode: String,
    pub credential_mode: String,
    pub sync_mode: String,
    pub rollback_strategy: String,
    pub last_sync_status: Option<String>,
    pub last_synced_metadata_location: Option<String>,
    pub properties: BTreeMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub struct ExternalCatalogBridgeSyncResponse {
    pub action: String,
    pub table: RestLoadTableResponse,
    pub bridge: ExternalCatalogBridgeResponse,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn worker_run_request_rejects_explicit_null_and_half_conditions() {
        assert!(serde_json::from_str::<TableMaintenanceWorkerRunRequest>(r#"{"expected-job-id":null}"#).is_err());
        let half: TableMaintenanceWorkerRunRequest =
            serde_json::from_str(r#"{"expected-job-id":"job-1"}"#).expect("deserializes");
        assert!(half.raw_condition().is_err());
        let valid: TableMaintenanceWorkerRunRequest =
            serde_json::from_str(r#"{"expected-job-id":"job-1","expected-attempt":2}"#).expect("deserializes");
        assert_eq!(valid.raw_condition().expect("valid"), Some(("job-1".to_owned(), 2)));
    }

    #[test]
    fn catalog_backup_export_request_is_strict() {
        let request: CatalogBackupExportRequest = serde_json::from_str(r#"{"backup-id":"backup-a"}"#).expect("export request");
        assert_eq!(request.backup_id, "backup-a");
        for body in [
            r#"{}"#,
            r#"{"backup-id":false}"#,
            r#"{"backupId":"backup-a"}"#,
            r#"{"backup-id":"backup-a","extra":1}"#,
        ] {
            assert!(serde_json::from_str::<CatalogBackupExportRequest>(body).is_err(), "{body}");
        }
    }
}
