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

use crate::admin::operation::{AdminRequest, AdminResponse};
use crate::admin::runtime_sources;
use crate::admin::runtime_sources::default_admin_usecase;
use crate::admin::storage_api::access::{ReqInfo, authorize_owned_internal_object_request};
use crate::admin::storage_api::bucket::metadata::table_catalog_path_hash;
use crate::admin::storage_api::runtime::ECStore;
use crate::admin::utils::owned_empty_response;
use crate::admin::{
    auth::{AdminResourceScope, check_admin_key_valid_with_context, validate_admin_action_with_bucket_object_for_iam},
    router::{AdminOperation, S3Router},
};
use crate::app::RequestEnvelope;
use crate::auth::get_session_token;
use crate::error::ApiError;
use crate::server::{TABLE_CATALOG_COMPAT_PREFIX, TABLE_CATALOG_PREFIX};
use crate::table_catalog::{
    CatalogBodyRevision, CatalogContentSha256, DEFAULT_WAREHOUSE_ID, IcebergConfiguredCatalogBackupExt,
    IcebergConfiguredTableMaintenanceExt, IcebergGraphObjectIdentity, IcebergGraphObjectObservation, IcebergGraphObserverId,
    IcebergGraphPublication, IcebergGraphReadSet, IcebergTableCleanupExt, IcebergTableCompactionExt, IcebergTableMaintenanceExt,
    TableCatalogStore,
};
use bytes::Bytes;
use futures::{StreamExt, TryStreamExt, future::BoxFuture, stream};
use http::header::CONTENT_TYPE;
use http::{HeaderMap, HeaderValue, StatusCode};
use hyper::Method;
use matchit::Params;
use metrics::{counter, histogram};
use percent_encoding::percent_decode_str;
use rustfs_config::MAX_ADMIN_REQUEST_BODY_SIZE;
use rustfs_iam::sys::SESSION_POLICY_NAME;
use rustfs_policy::{
    auth::get_new_credentials_with_metadata,
    policy::{
        Policy,
        action::{Action, AdminAction, S3Action},
    },
};
use rustfs_s3_types::{Body, S3Error, S3ErrorCode, S3Result, s3_error};
use rustfs_utils::crypto::{base64_decode_url_safe_no_pad, base64_encode_url_safe_no_pad, hex_sha256};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::{Duration as StdDuration, Instant};
use time::{Duration, OffsetDateTime};
use uuid::Uuid;

mod config;
pub(crate) mod control_plane;
mod credentials;
mod maintenance;
mod namespace;
mod refs;
mod routes;
mod table;
mod view;

pub use config::*;
pub use credentials::*;
pub use maintenance::*;
pub use namespace::*;
pub use refs::*;
pub use routes::register_table_catalog_route;
pub use table::*;
pub use view::*;

const JSON_CONTENT_TYPE: &str = "application/json";
const ENV_TABLE_CATALOG_CREDENTIAL_VENDING: &str = "RUSTFS_TABLE_CATALOG_CREDENTIAL_VENDING";
const ENV_TABLE_CATALOG_CREDENTIAL_TTL_SECONDS: &str = "RUSTFS_TABLE_CATALOG_CREDENTIAL_TTL_SECONDS";
const ICEBERG_ACCESS_DELEGATION_HEADER: &str = "x-iceberg-access-delegation";
const ICEBERG_VENDED_CREDENTIALS_DELEGATION: &[u8] = b"vended-credentials";
const DEFAULT_TABLE_CATALOG_CREDENTIAL_TTL_SECONDS: i64 = 15 * 60;
const MIN_TABLE_CATALOG_CREDENTIAL_TTL_SECONDS: i64 = 60;
const MAX_TABLE_CATALOG_CREDENTIAL_TTL_SECONDS: i64 = 60 * 60;
const TABLE_CATALOG_REQUEST_BODY_TIMEOUT: StdDuration = StdDuration::from_secs(30);
const CATALOG_BACKUP_IMPORT_BODY_MAX_SIZE: usize = 64 * 1024 * 1024;
const CATALOG_BACKUP_PREPARE_BODY_MAX_SIZE: usize = 24 * 1024 * 1024;
const CATALOG_BACKUP_PREPARE_OBJECT_MAX_SIZE: usize = 16 * 1024 * 1024;
const CATALOG_BACKUP_PREPARE_BASE64_MAX_SIZE: usize = CATALOG_BACKUP_PREPARE_OBJECT_MAX_SIZE.div_ceil(3) * 4;
const TABLE_CATALOG_COMMIT_REQUIREMENT_MAX_COUNT: usize = 1_024;
const TABLE_CATALOG_COMMIT_UPDATE_MAX_COUNT: usize = 1_024;
const NAMESPACE_REQUEST_BODY_MAX_SIZE: usize = MAX_ADMIN_REQUEST_BODY_SIZE;
const NAMESPACE_REQUEST_BODY_TIMEOUT: StdDuration = StdDuration::from_secs(10);
const RENAME_TABLE_BODY_MAX_SIZE: usize = 16 * 1024;
const RENAME_TABLE_BODY_TIMEOUT: StdDuration = StdDuration::from_secs(10);
const WAREHOUSE_PROPERTY: &str = "warehouse";
const PREFIX_PROPERTY: &str = "prefix";

fn table_catalog_internal_error(message: &'static str) -> S3Error {
    S3Error::with_message(S3ErrorCode::InternalError, message)
}
const NAMESPACE_SEPARATOR_PROPERTY: &str = "namespace-separator";
const ICEBERG_ERROR_ALREADY_EXISTS: &str = "AlreadyExistsException";
const ICEBERG_ERROR_BAD_REQUEST: &str = "BadRequestException";
const ICEBERG_ERROR_COMMIT_FAILED: &str = "CommitFailedException";
const ICEBERG_ERROR_NAMESPACE_NOT_EMPTY: &str = "NamespaceNotEmptyException";
const ICEBERG_ERROR_NO_SUCH_NAMESPACE: &str = "NoSuchNamespaceException";
const ICEBERG_ERROR_NO_SUCH_RESOURCE: &str = "NoSuchResourceException";
const ICEBERG_ERROR_NO_SUCH_TABLE: &str = "NoSuchTableException";
const ICEBERG_ERROR_NO_SUCH_VIEW: &str = "NoSuchViewException";
const ICEBERG_ERROR_REST: &str = "RESTException";
const ICEBERG_ERROR_UNPROCESSABLE_ENTITY: &str = "UnprocessableEntityException";
const ICEBERG_ERROR_UNSUPPORTED_OPERATION: &str = "UnsupportedOperationException";
const ICEBERG_VIEW_FORMAT_VERSION: i64 = 1;
const REST_PAGE_TOKEN_VERSION: u8 = 1;
const REST_PAGE_TOKEN_MAX_LENGTH: usize = 16 * 1024;
const REST_DEFAULT_PAGE_SIZE: usize = 1000;
const REST_MAX_PAGE_SIZE: usize = 1000;
const REST_PAGE_TOKEN_QUERY_PARAMETER: &str = "pageToken";
const REST_PAGE_SIZE_QUERY_PARAMETER: &str = "pageSize";
const REST_NAMESPACE_SEPARATOR: char = '\u{1f}';
const REST_NAMESPACE_SEPARATOR_URL_ENCODED: &str = "%1F";
const CATALOG_ENDPOINT_PREFIX_CONFIG_KEY: &str = "rustfs.catalog-endpoint-prefix";
const CATALOG_COMPAT_ENDPOINT_PREFIX_CONFIG_KEY: &str = "rustfs.catalog-compat-endpoint-prefix";
const CATALOG_BACKING_CONFIG_KEY: &str = "rustfs.catalog-backing";
const CREDENTIAL_VENDING_CONFIG_KEY: &str = "rustfs.credential-vending";
const CREDENTIAL_VENDING_REASON_CONFIG_KEY: &str = "rustfs.credential-vending-reason";
const CREDENTIAL_SCOPE_CONFIG_KEY: &str = "rustfs.credential-scope";
const CREDENTIAL_SCOPE_PREFIX_CONFIG_KEY: &str = "rustfs.credential-scope-prefix";
const CREDENTIAL_MODE_CONFIG_KEY: &str = "rustfs.credential-mode";
const CREDENTIAL_EXPIRATION_CONFIG_KEY: &str = "rustfs.credential-expiration-unix-seconds";
const CREDENTIAL_VENDING_UNSUPPORTED: &str = "unsupported";
const CREDENTIAL_VENDING_SUPPORTED: &str = "supported";
const CREDENTIAL_VENDING_UNSUPPORTED_REASON: &str = "temporary-credentials-not-implemented";
const CREDENTIAL_VENDING_DISABLED_REASON: &str = "credential-vending-disabled";
const CREDENTIAL_VENDING_NOT_AUTHORIZED_REASON: &str = "credential-vending-not-authorized";
const CREDENTIAL_SCOPE_WAREHOUSE_PREFIX: &str = "warehouse-prefix";
const CREDENTIAL_SCOPE_TABLE_PREFIX: &str = "table-prefix";
const CREDENTIAL_MODE_CLIENT_PROVIDED: &str = "client-provided-s3-credentials-required";
const CREDENTIAL_MODE_CATALOG_VENDED: &str = "catalog-vended-temporary-credentials";
const S3_ACCESS_KEY_ID_CONFIG_KEY: &str = "s3.access-key-id";
const S3_SECRET_ACCESS_KEY_CONFIG_KEY: &str = "s3.secret-access-key";
const S3_SESSION_TOKEN_CONFIG_KEY: &str = "s3.session-token";
const TABLE_CATALOG_NAMESPACE_RESOURCE_ROOT: &str = "namespaces";
const TABLE_CATALOG_TABLE_RESOURCE_ROOT: &str = "tables";
const TABLE_CATALOG_VIEW_RESOURCE_ROOT: &str = "views";
const TABLE_CATALOG_ADMIN_OPERATION_SLOW_LOG_THRESHOLD: StdDuration = StdDuration::from_secs(2);
const DEFAULT_TABLE_MAINTENANCE_SCHEDULER_ID: &str = "rustfs-maintenance-scheduler";
const DEFAULT_TABLE_MAINTENANCE_WORKER_ID: &str = "rustfs-maintenance-worker";
const EXTERNAL_CATALOG_BRIDGE_STATUS_UNCONFIGURED: &str = "bridge-unconfigured";
const EXTERNAL_CATALOG_BRIDGE_STATUS_CONFIGURED: &str = "bridge-configured";
const EXTERNAL_CATALOG_BRIDGE_SYNC_STATUS: &str = "synced";
const EXTERNAL_CATALOG_BRIDGE_SUPPORTED_STATUS: &str = "operator-sync-supported";
const EXTERNAL_CATALOG_BRIDGE_SUPPORTED_REASON: &str =
    "operator-supplied metadata pointer sync is supported; online vendor SDK synchronization is not claimed";
const EXTERNAL_CATALOG_POLICY_MODE_RUSTFS: &str = "rustfs-authoritative";
const EXTERNAL_CATALOG_CREDENTIAL_MODE_RUSTFS: &str = "rustfs-table-credentials";
const EXTERNAL_CATALOG_SYNC_MODE_MANUAL: &str = "manual";
const EXTERNAL_CATALOG_ROLLBACK_RETAIN_CURRENT: &str = "retain-current-pointer";
const EXTERNAL_CATALOG_SYNC_OPERATION: &str = "external-catalog-sync";
const EXTERNAL_CATALOG_SYNC_WRITER: &str = "rustfs-external-catalog-bridge";
const EXTERNAL_CATALOG_ACTION_REGISTERED: &str = "registered";
const EXTERNAL_CATALOG_ACTION_COMMITTED: &str = "committed";
const EXTERNAL_CATALOG_BRIDGE_CAPABILITIES: &[&str] = &["polaris", "glue", "dlf", "hive-metastore"];
const TABLE_CATALOG_ENDPOINTS: &[&str] = &[
    "GET /v1/{prefix}/namespaces",
    "POST /v1/{prefix}/namespaces",
    "GET /v1/{prefix}/namespaces/{namespace}",
    "HEAD /v1/{prefix}/namespaces/{namespace}",
    "DELETE /v1/{prefix}/namespaces/{namespace}",
    "POST /v1/{prefix}/namespaces/{namespace}/properties",
    "GET /v1/{prefix}/namespaces/{namespace}/tables",
    "POST /v1/{prefix}/namespaces/{namespace}/tables",
    "POST /v1/{prefix}/namespaces/{namespace}/register",
    "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}",
    "HEAD /v1/{prefix}/namespaces/{namespace}/tables/{table}",
    "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}/credentials",
    "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}",
    "DELETE /v1/{prefix}/namespaces/{namespace}/tables/{table}",
    "POST /v1/{prefix}/tables/rename",
    "GET /v1/{prefix}/namespaces/{namespace}/views",
    "POST /v1/{prefix}/namespaces/{namespace}/views",
    "GET /v1/{prefix}/namespaces/{namespace}/views/{view}",
    "HEAD /v1/{prefix}/namespaces/{namespace}/views/{view}",
    "POST /v1/{prefix}/namespaces/{namespace}/views/{view}",
    "DELETE /v1/{prefix}/namespaces/{namespace}/views/{view}",
];
static GET_CONFIG_HANDLER: GetCatalogConfigHandler = GetCatalogConfigHandler {};
static ENABLE_TABLE_BUCKET_HANDLER: EnableTableBucketHandler = EnableTableBucketHandler {};
static DISABLE_TABLE_BUCKET_HANDLER: DisableTableBucketHandler = DisableTableBucketHandler {};
static GET_TABLE_BUCKET_HANDLER: GetTableBucketHandler = GetTableBucketHandler {};
static CREATE_TABLE_CATALOG_BACKUP_HANDLER: CreateTableCatalogBackupHandler = CreateTableCatalogBackupHandler {};
static EXPORT_TABLE_CATALOG_BACKUP_HANDLER: ExportTableCatalogBackupHandler = ExportTableCatalogBackupHandler {};
static IMPORT_TABLE_CATALOG_BACKUP_HANDLER: ImportTableCatalogBackupHandler = ImportTableCatalogBackupHandler {};
static PREPARE_TABLE_CATALOG_BACKUP_OBJECT_HANDLER: PrepareTableCatalogBackupObjectHandler =
    PrepareTableCatalogBackupObjectHandler {};
static RESTORE_TABLE_CATALOG_BACKUP_HANDLER: RestoreTableCatalogBackupHandler = RestoreTableCatalogBackupHandler {};
static BACKFILL_TABLE_WAREHOUSE_INDEX_HANDLER: BackfillTableWarehouseIndexHandler = BackfillTableWarehouseIndexHandler {};
static LIST_NAMESPACES_HANDLER: RestListNamespacesHandler = RestListNamespacesHandler {};
static CREATE_NAMESPACE_HANDLER: RestCreateNamespaceHandler = RestCreateNamespaceHandler {};
static GET_NAMESPACE_HANDLER: RestGetNamespaceHandler = RestGetNamespaceHandler {};
static NAMESPACE_EXISTS_HANDLER: RestNamespaceExistsHandler = RestNamespaceExistsHandler {};
static UPDATE_NAMESPACE_PROPERTIES_HANDLER: RestUpdateNamespacePropertiesHandler = RestUpdateNamespacePropertiesHandler {};
static DROP_NAMESPACE_HANDLER: RestDropNamespaceHandler = RestDropNamespaceHandler {};
static LIST_TABLES_HANDLER: RestListTablesHandler = RestListTablesHandler {};
static CREATE_TABLE_HANDLER: RestCreateTableHandler = RestCreateTableHandler {};
static REGISTER_TABLE_HANDLER: RestRegisterTableHandler = RestRegisterTableHandler {};
static LIST_VIEWS_HANDLER: RestListViewsHandler = RestListViewsHandler {};
static CREATE_VIEW_HANDLER: RestCreateViewHandler = RestCreateViewHandler {};
static LOAD_TABLE_HANDLER: RestLoadTableHandler = RestLoadTableHandler {};
static TABLE_EXISTS_HANDLER: RestTableExistsHandler = RestTableExistsHandler {};
static LOAD_CREDENTIALS_HANDLER: RestLoadCredentialsHandler = RestLoadCredentialsHandler {};
static COMMIT_TABLE_HANDLER: RestCommitTableHandler = RestCommitTableHandler {};
static DROP_TABLE_HANDLER: RestDropTableHandler = RestDropTableHandler {};
static RENAME_TABLE_HANDLER: RestRenameTableHandler = RestRenameTableHandler {};
static LOAD_VIEW_HANDLER: RestLoadViewHandler = RestLoadViewHandler {};
static VIEW_EXISTS_HANDLER: RestViewExistsHandler = RestViewExistsHandler {};
static REPLACE_VIEW_HANDLER: RestReplaceViewHandler = RestReplaceViewHandler {};
static DROP_VIEW_HANDLER: RestDropViewHandler = RestDropViewHandler {};
static LIST_TABLE_REFS_HANDLER: ListTableRefsHandler = ListTableRefsHandler {};
static PUT_TABLE_REF_HANDLER: PutTableRefHandler = PutTableRefHandler {};
static DELETE_TABLE_REF_HANDLER: DeleteTableRefHandler = DeleteTableRefHandler {};
static GET_TABLE_METADATA_LOCATION_HANDLER: GetTableMetadataLocationHandler = GetTableMetadataLocationHandler {};
static UPDATE_TABLE_METADATA_LOCATION_HANDLER: UpdateTableMetadataLocationHandler = UpdateTableMetadataLocationHandler {};
static TABLE_METADATA_MAINTENANCE_HANDLER: RestTableMetadataMaintenanceHandler = RestTableMetadataMaintenanceHandler {};
static GET_TABLE_MAINTENANCE_CONFIG_HANDLER: GetTableMaintenanceConfigHandler = GetTableMaintenanceConfigHandler {};
static PUT_TABLE_MAINTENANCE_CONFIG_HANDLER: PutTableMaintenanceConfigHandler = PutTableMaintenanceConfigHandler {};
static GET_TABLE_MAINTENANCE_JOB_HANDLER: GetTableMaintenanceJobHandler = GetTableMaintenanceJobHandler {};
static GET_TABLE_MAINTENANCE_SCHEDULER_HANDLER: GetTableMaintenanceSchedulerHandler = GetTableMaintenanceSchedulerHandler {};
static RUN_TABLE_MAINTENANCE_SCHEDULER_HANDLER: RunTableMaintenanceSchedulerHandler = RunTableMaintenanceSchedulerHandler {};
static RUN_TABLE_MAINTENANCE_WORKER_HANDLER: RunTableMaintenanceWorkerHandler = RunTableMaintenanceWorkerHandler {};
static HEARTBEAT_TABLE_MAINTENANCE_JOB_HANDLER: HeartbeatTableMaintenanceJobHandler = HeartbeatTableMaintenanceJobHandler {};
static TABLE_MAINTENANCE_QUARANTINE_HANDLER: TableMaintenanceQuarantineHandler = TableMaintenanceQuarantineHandler {};
static EXPORT_TABLE_CATALOG_HANDLER: ExportTableCatalogHandler = ExportTableCatalogHandler {};
static IMPORT_TABLE_CATALOG_HANDLER: ImportTableCatalogHandler = ImportTableCatalogHandler {};
static EXTERNAL_CATALOG_BRIDGE_HANDLER: ExternalCatalogBridgeHandler = ExternalCatalogBridgeHandler {};
static PUT_EXTERNAL_CATALOG_BRIDGE_HANDLER: PutExternalCatalogBridgeHandler = PutExternalCatalogBridgeHandler {};
static SYNC_EXTERNAL_CATALOG_BRIDGE_HANDLER: SyncExternalCatalogBridgeHandler = SyncExternalCatalogBridgeHandler {};
static GET_TABLE_CATALOG_DIAGNOSTICS_HANDLER: GetTableCatalogDiagnosticsHandler = GetTableCatalogDiagnosticsHandler {};
static RECOVER_TABLE_CATALOG_HANDLER: RecoverTableCatalogHandler = RecoverTableCatalogHandler {};
static ROLLBACK_TABLE_CATALOG_HANDLER: RollbackTableCatalogHandler = RollbackTableCatalogHandler {};

#[derive(Debug, Serialize)]
struct CatalogConfigResponse {
    defaults: BTreeMap<String, String>,
    overrides: BTreeMap<String, String>,
    endpoints: Vec<&'static str>,
    #[serde(rename = "idempotency-key-lifetime")]
    idempotency_key_lifetime: &'static str,
    admin_discovery: CatalogAdminDiscovery,
}

#[derive(Debug, Serialize)]
struct CatalogAdminDiscovery {
    #[serde(rename = "runtimeCapabilities")]
    runtime_capabilities: &'static str,
    #[serde(rename = "clusterSnapshot")]
    cluster_snapshot: &'static str,
    #[serde(rename = "extensionsCatalog")]
    extensions_catalog: &'static str,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateNamespaceRequest {
    namespace: Vec<String>,
    #[serde(default)]
    properties: BTreeMap<String, String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct UpdateNamespacePropertiesRequest {
    #[serde(default)]
    removals: Vec<String>,
    #[serde(default)]
    updates: BTreeMap<String, String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RegisterTableRequest {
    name: String,
    #[serde(rename = "metadata-location")]
    metadata_location: String,
    #[serde(default)]
    overwrite: bool,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateTableRequest {
    name: String,
    #[serde(default)]
    location: Option<String>,
    schema: serde_json::Value,
    #[serde(default, rename = "partition-spec")]
    partition_spec: Option<serde_json::Value>,
    #[serde(default, rename = "write-order")]
    write_order: Option<serde_json::Value>,
    #[serde(default, rename = "stage-create")]
    stage_create: bool,
    #[serde(default)]
    properties: BTreeMap<String, String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateViewRequest {
    name: String,
    #[serde(default)]
    location: Option<String>,
    schema: serde_json::Value,
    #[serde(rename = "view-version")]
    view_version: serde_json::Value,
    #[serde(default)]
    properties: BTreeMap<String, String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RestCommitTableRequest {
    #[serde(default, rename = "identifier")]
    identifier: Option<RestTableIdentifier>,
    #[serde(default, rename = "commit-id")]
    commit_id: Option<String>,
    #[serde(default, rename = "idempotency-key")]
    idempotency_key: Option<String>,
    #[serde(default)]
    operation: Option<String>,
    #[serde(default, rename = "expected-version-token")]
    expected_version_token: Option<String>,
    #[serde(default, rename = "expected-metadata-location")]
    expected_metadata_location: Option<String>,
    #[serde(default, rename = "new-metadata-location")]
    new_metadata_location: Option<String>,
    #[serde(default)]
    requirements: Vec<serde_json::Value>,
    #[serde(default)]
    updates: Vec<serde_json::Value>,
    #[serde(default)]
    writer: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RestCommitViewRequest {
    #[serde(default, rename = "identifier")]
    identifier: Option<RestTableIdentifier>,
    #[serde(default, rename = "commit-id")]
    _commit_id: Option<String>,
    #[serde(default, rename = "expected-version-token")]
    expected_version_token: Option<String>,
    #[serde(default, rename = "expected-metadata-location")]
    expected_metadata_location: Option<String>,
    #[serde(default, rename = "new-metadata-location")]
    new_metadata_location: Option<String>,
    #[serde(default)]
    requirements: Vec<serde_json::Value>,
    #[serde(default)]
    updates: Vec<serde_json::Value>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct PutTableRefRequest {
    #[serde(rename = "snapshot-id")]
    snapshot_id: i64,
    #[serde(rename = "type")]
    ref_type: String,
    #[serde(default, rename = "expected-snapshot-id")]
    expected_snapshot_id: Option<serde_json::Value>,
    #[serde(default, rename = "min-snapshots-to-keep")]
    min_snapshots_to_keep: Option<i64>,
    #[serde(default, rename = "max-snapshot-age-ms")]
    max_snapshot_age_ms: Option<i64>,
    #[serde(default, rename = "max-ref-age-ms")]
    max_ref_age_ms: Option<i64>,
    #[serde(default, rename = "commit-id")]
    commit_id: Option<String>,
    #[serde(default, rename = "idempotency-key")]
    idempotency_key: Option<String>,
    #[serde(default)]
    writer: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct DeleteTableRefRequest {
    #[serde(default, rename = "expected-snapshot-id")]
    expected_snapshot_id: Option<serde_json::Value>,
    #[serde(default)]
    force: bool,
    #[serde(default, rename = "commit-id")]
    commit_id: Option<String>,
    #[serde(default, rename = "idempotency-key")]
    idempotency_key: Option<String>,
    #[serde(default)]
    writer: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct TableMetadataMaintenanceRequest {
    #[serde(default, rename = "retain-recent-metadata-files")]
    retain_recent_metadata_files: usize,
    #[serde(default)]
    delete: bool,
    #[serde(default, rename = "snapshot-expiration")]
    snapshot_expiration: Option<crate::table_catalog::TableSnapshotExpirationConfig>,
    #[serde(default, rename = "commit-snapshot-expiration")]
    commit_snapshot_expiration: bool,
    #[serde(default)]
    compaction: Option<crate::table_catalog::TableCompactionPlanningConfig>,
    #[serde(default, rename = "commit-compaction")]
    commit_compaction: bool,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct TableMaintenanceSchedulerRunRequest {
    #[serde(default, rename = "scheduler-id")]
    scheduler_id: Option<String>,
}

impl TableMaintenanceSchedulerRunRequest {
    fn scheduler_id(&self) -> &str {
        self.scheduler_id.as_deref().unwrap_or(DEFAULT_TABLE_MAINTENANCE_SCHEDULER_ID)
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct TableMaintenanceWorkerRunRequest {
    #[serde(default, rename = "worker-id")]
    worker_id: Option<String>,
    #[serde(
        default,
        rename = "expected-job-id",
        deserialize_with = "deserialize_present_worker_condition_field"
    )]
    expected_job_id: Option<String>,
    #[serde(
        default,
        rename = "expected-attempt",
        deserialize_with = "deserialize_present_worker_condition_field"
    )]
    expected_attempt: Option<u16>,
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
    fn worker_id(&self) -> &str {
        self.worker_id.as_deref().unwrap_or(DEFAULT_TABLE_MAINTENANCE_WORKER_ID)
    }

    fn condition(&self) -> S3Result<Option<crate::table_catalog::TableMaintenanceWorkerCondition>> {
        match (&self.expected_job_id, self.expected_attempt) {
            (None, None) => Ok(None),
            (Some(job_id), Some(attempt)) => {
                if job_id.trim().is_empty() || self.worker_id().trim().is_empty() {
                    return Err(s3_error!(InvalidRequest, "conditional maintenance requires non-empty job and worker ids"));
                }
                Ok(Some(crate::table_catalog::TableMaintenanceWorkerCondition {
                    expected_job_id: job_id.clone(),
                    expected_attempt: attempt,
                }))
            }
            _ => Err(s3_error!(
                InvalidRequest,
                "expected-job-id and expected-attempt must be supplied together"
            )),
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct TableMaintenanceHeartbeatRequest {
    #[serde(rename = "lease-id")]
    lease_id: String,
    #[serde(rename = "worker-id")]
    worker_id: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct UpdateTableMetadataLocationRequest {
    #[serde(rename = "metadata-location", alias = "metadataLocation")]
    metadata_location: String,
    #[serde(rename = "version-token", alias = "versionToken")]
    version_token: String,
    #[serde(default, rename = "commit-id", alias = "commitId")]
    commit_id: Option<String>,
    #[serde(default, rename = "idempotency-key", alias = "idempotencyKey")]
    idempotency_key: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct CatalogImportRequest {
    #[serde(rename = "metadata-location", alias = "metadataLocation")]
    metadata_location: String,
    #[serde(default)]
    properties: BTreeMap<String, String>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct CatalogBackupRequest {
    #[serde(default, rename = "expected-snapshot-etag")]
    expected_snapshot_etag: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct CatalogBackupExportRequest {
    #[serde(rename = "backup-id")]
    backup_id: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct CatalogBackupObjectPrepareRequest {
    #[serde(rename = "backup-id")]
    backup_id: String,
    object: String,
    #[serde(rename = "data-base64")]
    data_base64: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct CatalogRestoreRequest {
    #[serde(rename = "backup-id")]
    backup_id: String,
    #[serde(default, rename = "restore-id")]
    restore_id: Option<String>,
    #[serde(default, rename = "expected-snapshot-etag")]
    expected_snapshot_etag: Option<String>,
    #[serde(default, rename = "allow-replace")]
    allow_replace: bool,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ExternalCatalogBridgeRequest {
    catalog: String,
    #[serde(default, rename = "external-catalog-id", alias = "externalCatalogId")]
    external_catalog_id: Option<String>,
    #[serde(rename = "external-namespace", alias = "externalNamespace")]
    external_namespace: String,
    #[serde(rename = "external-table", alias = "externalTable")]
    external_table: String,
    #[serde(default, rename = "external-table-uuid", alias = "externalTableUuid")]
    external_table_uuid: Option<String>,
    #[serde(default, rename = "metadata-location", alias = "metadataLocation")]
    metadata_location: Option<String>,
    #[serde(default, rename = "external-version-token", alias = "externalVersionToken")]
    external_version_token: Option<String>,
    #[serde(default, rename = "policy-mode", alias = "policyMode")]
    policy_mode: Option<String>,
    #[serde(default, rename = "credential-mode", alias = "credentialMode")]
    credential_mode: Option<String>,
    #[serde(default, rename = "sync-mode", alias = "syncMode")]
    sync_mode: Option<String>,
    #[serde(default)]
    properties: BTreeMap<String, String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ExternalCatalogBridgeSyncRequest {
    catalog: String,
    #[serde(default, rename = "external-catalog-id", alias = "externalCatalogId")]
    external_catalog_id: Option<String>,
    #[serde(rename = "external-namespace", alias = "externalNamespace")]
    external_namespace: String,
    #[serde(rename = "external-table", alias = "externalTable")]
    external_table: String,
    #[serde(default, rename = "external-table-uuid", alias = "externalTableUuid")]
    external_table_uuid: Option<String>,
    #[serde(rename = "metadata-location", alias = "metadataLocation")]
    metadata_location: String,
    #[serde(default, rename = "external-version-token", alias = "externalVersionToken")]
    external_version_token: Option<String>,
    #[serde(default, rename = "expected-version-token", alias = "expectedVersionToken")]
    expected_version_token: Option<String>,
    #[serde(default, rename = "expected-metadata-location", alias = "expectedMetadataLocation")]
    expected_metadata_location: Option<String>,
    #[serde(default, rename = "commit-id", alias = "commitId")]
    commit_id: Option<String>,
    #[serde(default, rename = "idempotency-key", alias = "idempotencyKey")]
    idempotency_key: Option<String>,
    #[serde(default, rename = "policy-mode", alias = "policyMode")]
    policy_mode: Option<String>,
    #[serde(default, rename = "credential-mode", alias = "credentialMode")]
    credential_mode: Option<String>,
    #[serde(default, rename = "rollback-strategy", alias = "rollbackStrategy")]
    rollback_strategy: Option<String>,
    #[serde(default)]
    properties: BTreeMap<String, String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RollbackTableRequest {
    #[serde(rename = "metadata-location", alias = "metadataLocation")]
    metadata_location: String,
    #[serde(rename = "version-token", alias = "versionToken")]
    version_token: String,
    #[serde(default, rename = "commit-id", alias = "commitId")]
    commit_id: Option<String>,
    #[serde(default, rename = "idempotency-key", alias = "idempotencyKey")]
    idempotency_key: Option<String>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "kebab-case")]
struct TableRefsResponse {
    table_bucket: String,
    namespace: String,
    table: String,
    current_metadata_location: String,
    current_snapshot_id: Option<i64>,
    protected_ref_count: usize,
    user_defined_ref_count: usize,
    refs: BTreeMap<String, serde_json::Value>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "kebab-case")]
struct ExternalCatalogBridgeResponse {
    table_bucket: String,
    namespace: String,
    table: String,
    status: String,
    supported_import: String,
    #[serde(default)]
    capabilities: Vec<ExternalCatalogBridgeCapability>,
    #[serde(default)]
    unsupported_bridges: Vec<ExternalCatalogBridgeCapability>,
    #[serde(skip_serializing_if = "Option::is_none")]
    bridge: Option<ExternalCatalogBridgeStateResponse>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "kebab-case")]
struct ExternalCatalogBridgeCapability {
    catalog: String,
    status: String,
    reason: String,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "kebab-case")]
struct ExternalCatalogBridgeStateResponse {
    catalog: String,
    external_catalog_id: Option<String>,
    external_namespace: String,
    external_table: String,
    external_table_uuid: Option<String>,
    metadata_location: Option<String>,
    external_version_token: Option<String>,
    policy_mode: String,
    credential_mode: String,
    sync_mode: String,
    rollback_strategy: String,
    last_sync_status: Option<String>,
    last_synced_metadata_location: Option<String>,
    properties: BTreeMap<String, String>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "kebab-case")]
struct ExternalCatalogBridgeSyncResponse {
    action: String,
    table: RestLoadTableResponse,
    bridge: ExternalCatalogBridgeResponse,
}

#[derive(Debug, Serialize)]
struct TableBucketResponse {
    #[serde(rename = "disable-supported")]
    disable_supported: bool,
    #[serde(rename = "table-bucket")]
    table_bucket: String,
    enabled: bool,
    #[serde(rename = "catalog-type")]
    catalog_type: String,
    warehouse: String,
    #[serde(rename = "warehouse-location")]
    warehouse_location: String,
    #[serde(rename = "catalog-uri")]
    catalog_uri: String,
    #[serde(rename = "compat-catalog-uri")]
    compat_catalog_uri: String,
    #[serde(rename = "credential-vending")]
    credential_vending: &'static str,
    #[serde(rename = "credential-scope")]
    credential_scope: &'static str,
    #[serde(rename = "credential-scope-prefix")]
    credential_scope_prefix: String,
    #[serde(rename = "catalog-entry-present")]
    catalog_entry_present: bool,
    properties: BTreeMap<String, String>,
}

#[derive(Debug, Serialize)]
struct RestNamespaceResponse {
    namespace: Vec<String>,
    properties: BTreeMap<String, String>,
}

#[derive(Debug, Serialize)]
struct RestListNamespacesResponse {
    namespaces: Vec<Vec<String>>,
    #[serde(rename = "next-page-token")]
    next_page_token: Option<String>,
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RestTableIdentifier {
    namespace: Vec<String>,
    name: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RenameTableRequest {
    source: RestTableIdentifier,
    destination: RestTableIdentifier,
}

#[derive(Debug, Serialize)]
struct RestListTablesResponse {
    identifiers: Vec<RestTableIdentifier>,
    #[serde(rename = "next-page-token")]
    next_page_token: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RestPageToken {
    version: u8,
    context: String,
    cursor: String,
}

#[derive(Debug)]
enum RestPagination {
    Unpaginated,
    Paginated {
        cursor: Option<String>,
        limit: NonZeroUsize,
        context: String,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RestTableSnapshotSelection {
    All,
    Refs,
}

impl RestPagination {
    fn page_request(&self) -> Option<(Option<&str>, NonZeroUsize)> {
        match self {
            Self::Unpaginated => None,
            Self::Paginated { cursor, limit, .. } => Some((cursor.as_deref(), *limit)),
        }
    }

    fn next_page_token(&self, cursor: Option<String>) -> S3Result<Option<String>> {
        match (self, cursor) {
            (Self::Unpaginated, _) | (_, None) => Ok(None),
            (Self::Paginated { context, .. }, Some(cursor)) => encode_rest_page_token(&cursor, context).map(Some),
        }
    }
}

#[derive(Clone, Copy)]
struct RestPageContext<'a> {
    resource: &'static str,
    warehouse: &'a str,
    namespace: Option<&'a str>,
}

#[derive(Debug, Serialize)]
struct RestListViewsResponse {
    identifiers: Vec<RestTableIdentifier>,
    #[serde(rename = "next-page-token")]
    next_page_token: Option<String>,
}

#[derive(Debug, Serialize)]
struct RestLoadViewResponse {
    #[serde(rename = "metadata-location")]
    metadata_location: String,
    metadata: serde_json::Value,
    config: BTreeMap<String, String>,
}

#[derive(Serialize)]
struct RestStorageCredential {
    prefix: String,
    config: BTreeMap<String, String>,
}

impl std::fmt::Debug for RestStorageCredential {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("RestStorageCredential")
            .field("prefix", &self.prefix)
            .field("config", &"[REDACTED]")
            .finish()
    }
}

#[derive(Debug, Clone)]
struct TableCredentialScope {
    warehouse_scope_prefix: String,
    warehouse_object_prefix: String,
    metadata_scope_prefix: String,
    metadata_object: String,
}

#[derive(Debug, Clone)]
struct TableCredentialIssueRequest<'a> {
    entry: &'a crate::table_catalog::TableEntry,
    principal: Option<&'a rustfs_credentials::Credentials>,
    scope_prefix: String,
    object_prefix: String,
    metadata_object: String,
}

#[derive(Clone)]
struct IssuedTableCredentials {
    access_key_id: String,
    secret_access_key: String,
    session_token: String,
    expiration: OffsetDateTime,
}

impl std::fmt::Debug for IssuedTableCredentials {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("IssuedTableCredentials")
            .field("access_key_id", &"[REDACTED]")
            .field("secret_access_key", &"[REDACTED]")
            .field("session_token", &"[REDACTED]")
            .field("expiration", &self.expiration)
            .finish()
    }
}

#[async_trait::async_trait]
trait TableCredentialIssuer: Sync {
    fn enabled(&self) -> bool {
        true
    }

    async fn issue_table_credentials(&self, request: TableCredentialIssueRequest<'_>)
    -> S3Result<Option<IssuedTableCredentials>>;
}

#[cfg(test)]
struct DisabledTableCredentialIssuer;

#[cfg(test)]
#[async_trait::async_trait]
impl TableCredentialIssuer for DisabledTableCredentialIssuer {
    fn enabled(&self) -> bool {
        false
    }

    async fn issue_table_credentials(
        &self,
        _request: TableCredentialIssueRequest<'_>,
    ) -> S3Result<Option<IssuedTableCredentials>> {
        Ok(None)
    }
}

struct IamTableCredentialIssuer {
    enabled: bool,
    ttl_seconds: i64,
    iam_store: Arc<rustfs_iam::sys::IamSys<rustfs_iam::store::object::ObjectStore>>,
    token_signing_key: Option<String>,
}

impl IamTableCredentialIssuer {
    fn from_request(req: &AdminRequest) -> S3Result<Self> {
        let context = runtime_sources::app_context_from_envelope(req.envelope())
            .ok_or_else(|| table_catalog_internal_error("request application context is not initialized"))?;
        let iam = context.iam();
        if !iam.is_ready() {
            return Err(table_catalog_internal_error("iam not init"));
        }
        let token_signing_key = context.action_credentials().get().map(|credentials| credentials.secret_key);
        Ok(Self {
            enabled: table_credential_vending_enabled(),
            ttl_seconds: table_credential_ttl_seconds(),
            iam_store: iam.handle(),
            token_signing_key,
        })
    }
}

#[async_trait::async_trait]
impl TableCredentialIssuer for IamTableCredentialIssuer {
    fn enabled(&self) -> bool {
        self.enabled
    }

    async fn issue_table_credentials(
        &self,
        request: TableCredentialIssueRequest<'_>,
    ) -> S3Result<Option<IssuedTableCredentials>> {
        if !self.enabled {
            return Ok(None);
        }

        let Some(principal) = request.principal else {
            return Err(s3_error!(InvalidRequest, "authentication required for table credentials"));
        };
        if principal.is_temp() || principal.is_service_account() {
            return Err(s3_error!(
                AccessDenied,
                "table credential vending does not allow chained temporary credentials"
            ));
        }

        let policy = table_credential_session_policy(request.entry, &request.object_prefix, &request.metadata_object)?;
        let policy_buf = serde_json::to_vec(&policy)
            .map_err(|err| s3_error!(InternalError, "failed to serialize table credential session policy: {}", err))?;
        let expiration = OffsetDateTime::now_utc().saturating_add(Duration::seconds(self.ttl_seconds));
        let mut claims: HashMap<String, serde_json::Value> = principal.claims.clone().unwrap_or_default();
        claims.insert(
            "exp".to_string(),
            serde_json::Value::Number(serde_json::Number::from(expiration.unix_timestamp())),
        );
        claims.insert("parent".to_string(), serde_json::Value::String(principal.access_key.clone()));
        claims.insert(
            SESSION_POLICY_NAME.to_string(),
            serde_json::Value::String(base64_simd::URL_SAFE_NO_PAD.encode_to_string(&policy_buf)),
        );
        claims.insert(
            "rustfs:table-bucket".to_string(),
            serde_json::Value::String(request.entry.table_bucket.clone()),
        );
        claims.insert("rustfs:table-id".to_string(), serde_json::Value::String(request.entry.table_id.clone()));
        claims.insert(
            "rustfs:credential-scope-prefix".to_string(),
            serde_json::Value::String(request.scope_prefix.clone()),
        );

        let secret = self
            .token_signing_key
            .as_deref()
            .ok_or_else(|| table_catalog_internal_error("token signing key not initialized"))?;
        let mut credential = get_new_credentials_with_metadata(&claims, secret)
            .map_err(|err| s3_error!(InternalError, "failed to generate table credentials: {}", err))?;
        bind_table_credential_parent(&mut credential, principal);

        self.iam_store
            .set_temp_user_from_parent(&credential, principal)
            .await
            .map_err(|_| s3_error!(InternalError, "failed to store table credentials"))?;

        Ok(Some(IssuedTableCredentials {
            access_key_id: credential.access_key,
            secret_access_key: credential.secret_key,
            session_token: credential.session_token,
            expiration,
        }))
    }
}

fn bind_table_credential_parent(credential: &mut rustfs_credentials::Credentials, principal: &rustfs_credentials::Credentials) {
    credential.parent_user = principal.access_key.clone();
}

#[derive(Debug, Serialize)]
struct RestLoadTableResponse {
    #[serde(rename = "metadata-location")]
    metadata_location: String,
    metadata: serde_json::Value,
    config: BTreeMap<String, String>,
    #[serde(rename = "storage-credentials")]
    storage_credentials: Vec<RestStorageCredential>,
}

#[derive(Debug, Serialize)]
struct RestCreateTableResponse {
    #[serde(rename = "metadata-location")]
    metadata_location: Option<String>,
    metadata: serde_json::Value,
    config: BTreeMap<String, String>,
    #[serde(rename = "storage-credentials")]
    storage_credentials: Vec<RestStorageCredential>,
}

#[derive(Debug, Serialize)]
struct RestLoadCredentialsResponse {
    config: BTreeMap<String, String>,
    #[serde(rename = "storage-credentials")]
    storage_credentials: Vec<RestStorageCredential>,
}

#[derive(Debug, Serialize)]
struct RestCommitTableResponse {
    #[serde(rename = "metadata-location")]
    metadata_location: String,
    metadata: serde_json::Value,
    #[serde(rename = "version-token")]
    version_token: String,
    generation: u64,
    #[serde(rename = "commit-id")]
    commit_id: String,
}

#[derive(Debug, Serialize)]
struct TableMetadataLocationResponse {
    #[serde(rename = "metadata-location")]
    metadata_location: String,
    #[serde(rename = "version-token")]
    version_token: String,
    generation: u64,
    #[serde(rename = "warehouse-location")]
    warehouse_location: String,
}

fn catalog_config_response(warehouse: Option<&str>) -> S3Result<CatalogConfigResponse> {
    let usecase = default_admin_usecase();
    let backing_mode = crate::table_catalog::TableCatalogBackingMode::from_env().map_err(catalog_store_error)?;
    let mut overrides =
        BTreeMap::from([(NAMESPACE_SEPARATOR_PROPERTY.to_string(), REST_NAMESPACE_SEPARATOR_URL_ENCODED.to_string())]);
    if backing_mode != crate::table_catalog::TableCatalogBackingMode::ObjectBacked {
        overrides.insert(CATALOG_BACKING_CONFIG_KEY.to_string(), backing_mode.as_str().to_string());
    }
    let mut defaults = BTreeMap::from([
        (WAREHOUSE_PROPERTY.to_string(), DEFAULT_WAREHOUSE_ID.to_string()),
        (CATALOG_ENDPOINT_PREFIX_CONFIG_KEY.to_string(), TABLE_CATALOG_PREFIX.to_string()),
        (
            CATALOG_COMPAT_ENDPOINT_PREFIX_CONFIG_KEY.to_string(),
            TABLE_CATALOG_COMPAT_PREFIX.to_string(),
        ),
        (
            CATALOG_BACKING_CONFIG_KEY.to_string(),
            crate::table_catalog::TABLE_CATALOG_BACKING_OBJECT.to_string(),
        ),
    ]);
    if let Some(warehouse) = warehouse {
        defaults.insert(PREFIX_PROPERTY.to_string(), warehouse.to_string());
    }
    let endpoints = TABLE_CATALOG_ENDPOINTS.to_vec();
    Ok(CatalogConfigResponse {
        defaults,
        overrides,
        endpoints,
        idempotency_key_lifetime: crate::table_catalog::ICEBERG_REST_IDEMPOTENCY_KEY_LIFETIME_ISO8601,
        admin_discovery: CatalogAdminDiscovery {
            runtime_capabilities: usecase.runtime_capabilities_route(),
            cluster_snapshot: usecase.cluster_snapshot_route(),
            extensions_catalog: usecase.extensions_catalog_route(),
        },
    })
}

fn build_json_response<T: Serialize>(status: StatusCode, body: &T) -> S3Result<AdminResponse> {
    let data = serde_json::to_vec(body).map_err(|e| s3_error!(InternalError, "failed to serialize response: {}", e))?;
    let mut headers = HeaderMap::new();
    headers.insert(CONTENT_TYPE, HeaderValue::from_static(JSON_CONTENT_TYPE));
    Ok(AdminResponse::with_headers(status, Body::from(data), headers))
}

fn build_sensitive_json_response<T: Serialize>(status: StatusCode, body: &T) -> S3Result<AdminResponse> {
    let (status, mut headers, body) = build_json_response(status, body)?.into_parts();
    headers.insert(http::header::CACHE_CONTROL, HeaderValue::from_static("no-store, private"));
    headers.insert(http::header::PRAGMA, HeaderValue::from_static("no-cache"));
    headers.insert(http::header::EXPIRES, HeaderValue::from_static("0"));
    Ok(AdminResponse::with_headers(status, body, headers))
}

fn duration_millis_u64(duration: StdDuration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

fn table_catalog_admin_operation_result_label<T, E>(result: &Result<T, E>) -> &'static str {
    if result.is_ok() { "success" } else { "failure" }
}

fn record_table_catalog_admin_operation_result<T, E>(
    operation: &str,
    warehouse: &str,
    namespace: &str,
    table: &str,
    started: Instant,
    result: &Result<T, E>,
) {
    let elapsed = started.elapsed();
    let result_label = table_catalog_admin_operation_result_label(result);
    counter!(
        "rustfs_table_catalog_admin_operations_total",
        "operation" => operation.to_string(),
        "result" => result_label.to_string()
    )
    .increment(1);
    histogram!(
        "rustfs_table_catalog_admin_operation_duration_seconds",
        "operation" => operation.to_string(),
        "result" => result_label.to_string()
    )
    .record(elapsed.as_secs_f64());

    if result.is_err() {
        tracing::warn!(
            operation,
            warehouse,
            namespace,
            table,
            result = result_label,
            duration_ms = duration_millis_u64(elapsed),
            "table catalog admin operation failed"
        );
    } else if elapsed >= TABLE_CATALOG_ADMIN_OPERATION_SLOW_LOG_THRESHOLD {
        tracing::warn!(
            operation,
            warehouse,
            namespace,
            table,
            duration_ms = duration_millis_u64(elapsed),
            "slow table catalog admin operation"
        );
    }
}

fn exists_status(exists: bool) -> StatusCode {
    if exists {
        StatusCode::NO_CONTENT
    } else {
        StatusCode::NOT_FOUND
    }
}

fn authorize_table_catalog_request(req: &AdminRequest, action: AdminAction) -> BoxFuture<'_, S3Result<()>> {
    Box::pin(async move {
        let principal = table_catalog_request_principal(req).await?;
        validate_admin_action_with_bucket_object_for_iam(
            principal.iam_store,
            req.headers(),
            &principal.credentials,
            principal.owner,
            Action::AdminAction(action),
            req.envelope(),
            AdminResourceScope::bucket(""),
        )
        .await
    })
}

#[derive(Debug, Clone)]
struct TableCatalogResource<'a> {
    warehouse: &'a str,
    namespace: Option<String>,
    table: Option<String>,
    view: Option<String>,
}

impl<'a> TableCatalogResource<'a> {
    fn warehouse(warehouse: &'a str) -> Self {
        Self {
            warehouse,
            namespace: None,
            table: None,
            view: None,
        }
    }

    fn namespace(warehouse: &'a str, namespace: &crate::table_catalog::Namespace) -> Self {
        Self {
            warehouse,
            namespace: Some(namespace.storage_id()),
            table: None,
            view: None,
        }
    }

    fn table(warehouse: &'a str, namespace: &crate::table_catalog::Namespace, table: &str) -> Self {
        Self {
            warehouse,
            namespace: Some(namespace.storage_id()),
            table: Some(table.to_string()),
            view: None,
        }
    }

    fn view(warehouse: &'a str, namespace: &crate::table_catalog::Namespace, view: &str) -> Self {
        Self {
            warehouse,
            namespace: Some(namespace.storage_id()),
            table: None,
            view: Some(view.to_string()),
        }
    }

    fn object_path(&self) -> Option<String> {
        match (&self.namespace, &self.table, &self.view) {
            (Some(namespace), Some(table), None) => Some(format!(
                "{TABLE_CATALOG_NAMESPACE_RESOURCE_ROOT}/{namespace}/{TABLE_CATALOG_TABLE_RESOURCE_ROOT}/{table}"
            )),
            (Some(namespace), None, Some(view)) => Some(format!(
                "{TABLE_CATALOG_NAMESPACE_RESOURCE_ROOT}/{namespace}/{TABLE_CATALOG_VIEW_RESOURCE_ROOT}/{view}"
            )),
            (Some(namespace), None, None) => Some(format!("{TABLE_CATALOG_NAMESPACE_RESOURCE_ROOT}/{namespace}")),
            _ => None,
        }
    }
}

fn authorize_table_catalog_resource_request<'a>(
    req: &'a AdminRequest,
    resource: &'a TableCatalogResource<'a>,
    action: AdminAction,
) -> BoxFuture<'a, S3Result<TableCatalogRequestPrincipal>> {
    Box::pin(async move {
        let principal = table_catalog_request_principal(req).await?;

        authorize_table_catalog_resource_for_principal(req, &principal, resource, action).await?;
        Ok(principal)
    })
}

fn authorize_table_catalog_resource_for_principal<'a>(
    req: &'a AdminRequest,
    principal: &'a TableCatalogRequestPrincipal,
    resource: &'a TableCatalogResource<'a>,
    action: AdminAction,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        let object_path = resource.object_path();
        authorize_table_catalog_object_for_principal(
            req,
            principal,
            resource.warehouse,
            object_path.as_deref().unwrap_or(""),
            action,
        )
        .await
    })
}

fn authorize_table_warehouse_location_request<'a>(
    req: &'a AdminRequest,
    bucket: &'a str,
    location: &'a str,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        let principal = table_catalog_request_principal(req).await?;
        authorize_table_warehouse_location_for_principal(req, &principal, bucket, location).await
    })
}

fn authorize_table_warehouse_location_for_principal<'a>(
    req: &'a AdminRequest,
    principal: &'a TableCatalogRequestPrincipal,
    bucket: &'a str,
    location: &'a str,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        let prefix =
            crate::table_catalog::table_warehouse_object_prefix_from_location(bucket, location).map_err(catalog_store_error)?;
        authorize_table_catalog_object_for_principal(
            req,
            principal,
            bucket,
            prefix.trim_end_matches('/'),
            AdminAction::ClaimTableLocationAction,
        )
        .await
    })
}

fn authorize_table_catalog_object_for_principal<'a>(
    req: &'a AdminRequest,
    principal: &'a TableCatalogRequestPrincipal,
    bucket: &'a str,
    object: &'a str,
    action: AdminAction,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        validate_admin_action_with_bucket_object_for_iam(
            principal.iam_store.clone(),
            req.headers(),
            &principal.credentials,
            principal.owner,
            Action::AdminAction(action),
            req.envelope(),
            AdminResourceScope::bucket_object(bucket, object),
        )
        .await
    })
}

struct TableCatalogRequestPrincipal {
    credentials: rustfs_credentials::Credentials,
    owner: bool,
    iam_store: Arc<rustfs_iam::sys::IamSys<rustfs_iam::store::object::ObjectStore>>,
}

impl TableCatalogRequestPrincipal {
    pub(super) fn idempotency_principal_scope(&self) -> String {
        let mut sorted_groups = self
            .credentials
            .groups
            .as_deref()
            .unwrap_or(&[])
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>();
        sorted_groups.sort_unstable();
        sorted_groups.dedup();
        let claims_value = self.credentials.claims.as_ref().map(|claims| {
            let map = claims
                .iter()
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect::<serde_json::Map<String, serde_json::Value>>();
            serde_json::Value::Object(map)
        });
        crate::table_catalog::compute_rest_idempotency_principal_scope(
            self.owner,
            &self.credentials.access_key,
            &self.credentials.parent_user,
            &sorted_groups,
            claims_value.as_ref(),
        )
    }
}

fn install_table_catalog_s3_request_info(req: &mut AdminRequest, principal: &TableCatalogRequestPrincipal) -> S3Result<()> {
    if req.req_info().is_none() {
        let _ = req.install_req_info(ReqInfo {
            region: req
                .region()
                .map(str::parse)
                .transpose()
                .map_err(|_| table_catalog_internal_error("invalid table catalog request region"))?,
            ..Default::default()
        });
    }
    let req_info = req
        .req_info_mut()
        .ok_or_else(|| s3_error!(InternalError, "failed to install table catalog authorization context"))?;
    req_info.cred = Some(principal.credentials.clone());
    req_info.is_owner = principal.owner;
    Ok(())
}

fn authorize_table_catalog_s3_actions<'a>(
    req: &'a mut AdminRequest,
    bucket: &'a str,
    object: &'a str,
    actions: &'a [S3Action],
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        let original = {
            let req_info = req
                .req_info_mut()
                .ok_or_else(|| s3_error!(AccessDenied, "authentication required"))?;
            (
                req_info.bucket.replace(bucket.to_string()),
                req_info.object.replace(object.to_string()),
                req_info.version_id.take(),
            )
        };

        let mut result = Ok(());
        for action in actions {
            if let Err(err) = authorize_owned_internal_object_request(req.envelope_mut(), Action::S3Action(*action)).await {
                result = Err(err);
                break;
            }
        }
        if let Some(req_info) = req.req_info_mut() {
            (req_info.bucket, req_info.object, req_info.version_id) = original;
        }
        result
    })
}

fn table_catalog_request_principal(req: &AdminRequest) -> BoxFuture<'_, S3Result<TableCatalogRequestPrincipal>> {
    Box::pin(async move {
        let Some(input_cred) = req.credentials() else {
            return Err(s3_error!(InvalidRequest, "authentication required"));
        };
        let context = runtime_sources::app_context_from_envelope(req.envelope())
            .ok_or_else(|| table_catalog_internal_error("request application context is not initialized"))?;
        let (credentials, owner) = check_admin_key_valid_with_context(
            get_session_token(req.uri(), req.headers()).unwrap_or_default(),
            input_cred.access_key(),
            Some(context.as_ref()),
        )
        .await?;
        // Storage credentials are a data-plane delegation, never a catalog identity.
        if ["rustfs:table-bucket", "rustfs:table-id", "rustfs:credential-scope-prefix"]
            .iter()
            .any(|claim| credentials.claims_or_empty().contains_key(*claim))
        {
            return Err(S3Error::with_message(
                S3ErrorCode::AccessDenied,
                "table-scoped storage credentials cannot access the catalog control plane",
            ));
        }
        let iam = context.iam();
        if !iam.is_ready() {
            return Err(table_catalog_internal_error("iam not init"));
        }
        Ok(TableCatalogRequestPrincipal {
            credentials,
            owner,
            iam_store: iam.handle(),
        })
    })
}

#[derive(Clone)]
enum TableCommitObjectAuthorization {
    Request(Arc<tokio::sync::Mutex<AdminRequest>>),
    Preauthorized,
    #[cfg(test)]
    Test {
        authorized_objects: Arc<tokio::sync::Mutex<Vec<(String, S3Action)>>>,
        denied_object: Option<String>,
    },
}

#[derive(Default, PartialEq, Eq)]
enum TableCommitPublicationPhase {
    #[default]
    Discovering,
    Preparing,
    Prepared,
    Complete,
}

// Legacy objects without a write-unique body identity retain SHA validation,
// with a total byte budget independent of the manifest graph's larger limit.
const TABLE_COMMIT_LEGACY_REVALIDATION_MAX_BYTES: usize = 2 * MAX_ADMIN_REQUEST_BODY_SIZE;

type TableCommitGuardLease = Arc<parking_lot::Mutex<crate::table_catalog::TableCatalogLockGuard>>;

#[derive(Default)]
struct TableCommitPublicationState {
    phase: TableCommitPublicationPhase,
    bucket_fence: Option<String>,
    table_fence: Option<(String, String, String)>,
    catalog_migration_read_permit: bool,
    observed_objects: BTreeMap<(String, String), Arc<IcebergGraphObjectObservation>>,
    legacy_revalidation_bytes: usize,
    guards: Vec<TableCommitGuardLease>,
    object_guards: BTreeMap<(String, String), TableCommitGuardLease>,
}

struct TableCommitReadLease {
    observation: Arc<IcebergGraphObjectObservation>,
    guards: Vec<TableCommitGuardLease>,
    object_guard: Option<TableCommitGuardLease>,
    table_fence: (String, String, String),
}

#[derive(Clone)]
pub(crate) struct TableCommitObjectBackend<B> {
    backend: B,
    authorization: TableCommitObjectAuthorization,
    authorization_error: Arc<tokio::sync::Mutex<Option<S3Error>>>,
    publication: Arc<parking_lot::Mutex<TableCommitPublicationState>>,
    publication_fence_fleet_confirmed: bool,
    graph_observer: IcebergGraphObserverId,
    preparation: Arc<crate::table_catalog::TablePublicationPreparation>,
}

impl<B> TableCommitObjectBackend<B>
where
    B: crate::table_catalog::TableCatalogObjectBackend,
{
    fn new(backend: B, authorization: TableCommitObjectAuthorization, publication_fence_fleet_confirmed: bool) -> Self {
        Self {
            backend,
            authorization,
            authorization_error: Arc::new(tokio::sync::Mutex::new(None)),
            publication: Arc::new(parking_lot::Mutex::new(TableCommitPublicationState::default())),
            publication_fence_fleet_confirmed,
            graph_observer: IcebergGraphObserverId::new(),
            preparation: Arc::new(crate::table_catalog::TablePublicationPreparation::default()),
        }
    }

    fn for_request(backend: B, req: AdminRequest) -> Self {
        Self::new(
            backend,
            TableCommitObjectAuthorization::Request(Arc::new(tokio::sync::Mutex::new(req))),
            rustfs_utils::get_env_bool(crate::table_catalog::ENV_TABLE_CATALOG_PUBLICATION_FENCE_FLEET_CONFIRMED, false),
        )
    }

    fn preauthorized(backend: B) -> Self {
        Self::new(
            backend,
            TableCommitObjectAuthorization::Preauthorized,
            rustfs_utils::get_env_bool(crate::table_catalog::ENV_TABLE_CATALOG_PUBLICATION_FENCE_FLEET_CONFIRMED, false),
        )
    }

    #[cfg(test)]
    fn trusted(backend: B) -> Self {
        Self::new(backend, TableCommitObjectAuthorization::Preauthorized, true)
    }

    #[cfg(test)]
    fn rolling_upgrade(backend: B) -> Self {
        Self::new(backend, TableCommitObjectAuthorization::Preauthorized, false)
    }

    #[cfg(test)]
    fn test(
        backend: B,
        authorized_objects: Arc<tokio::sync::Mutex<Vec<(String, S3Action)>>>,
        denied_object: Option<String>,
    ) -> Self {
        Self::new(
            backend,
            TableCommitObjectAuthorization::Test {
                authorized_objects,
                denied_object,
            },
            true,
        )
    }

    fn prepare_put_observation<'a>(
        &'a self,
        bucket: &'a str,
        object: &'a str,
        data: &'a [u8],
    ) -> BoxFuture<'a, crate::table_catalog::TableCatalogStoreResult<IcebergGraphObjectObservation>> {
        Box::pin(async move { self.prepare_put_observation_with(bucket, object, data, true).await })
    }

    /// `begins_mutation` is false for a write that precedes the catalog
    /// transaction (see `put_object_before_publication`): it is still fenced
    /// and authorized, but it leaves the preparation deadline armed.
    fn prepare_put_observation_with<'a>(
        &'a self,
        bucket: &'a str,
        object: &'a str,
        data: &'a [u8],
        begins_mutation: bool,
    ) -> BoxFuture<'a, crate::table_catalog::TableCatalogStoreResult<IcebergGraphObjectObservation>> {
        Box::pin(async move {
            let fence = {
                let publication = self.publication.lock();
                publication.bucket_fence.as_ref().map(|_| {
                    crate::table_catalog::TableCatalogObjectMutationFence::from_signals(
                        publication
                            .guards
                            .iter()
                            .chain(publication.object_guards.values())
                            .map(|guard| guard.lock().lock_lost_signal()),
                    )
                })
            };
            let authorize = self.authorize(bucket, object, S3Action::PutObjectAction);
            if fence.is_some() {
                self.preparation.read(self, authorize).await?;
            } else {
                authorize.await?;
            }
            self.ensure_observation_allowed(bucket, object)?;
            let observation = IcebergGraphObjectObservation::try_new(
                bucket.to_owned(),
                object.to_owned(),
                None,
                data.len(),
                IcebergGraphObjectIdentity::ContentSha256(CatalogContentSha256::digest(data)),
                Some(data.len()),
            )?;
            if let Some(fence) = fence {
                // An unfenced candidate write precedes the publication transaction. Only a PUT
                // under the bucket fence commits this preparation to finishing its durable tail.
                fence.ensure_held()?;
                if begins_mutation {
                    self.preparation.begin_mutation()?;
                } else {
                    self.preparation.check_deadline()?;
                }
            }
            Ok(observation)
        })
    }

    fn authorize<'a>(
        &'a self,
        bucket: &'a str,
        object: &'a str,
        action: S3Action,
    ) -> BoxFuture<'a, crate::table_catalog::TableCatalogStoreResult<()>> {
        Box::pin(async move {
            let result = match &self.authorization {
                TableCommitObjectAuthorization::Request(req) => {
                    let mut req = req.lock().await;
                    authorize_table_catalog_s3_actions(&mut req, bucket, object, &[action]).await
                }
                TableCommitObjectAuthorization::Preauthorized => Ok(()),
                #[cfg(test)]
                TableCommitObjectAuthorization::Test {
                    authorized_objects,
                    denied_object,
                } => {
                    authorized_objects.lock().await.push((object.to_string(), action));
                    if denied_object
                        .as_deref()
                        .is_some_and(|denied| denied == "*" || denied == object)
                    {
                        Err(s3_error!(AccessDenied, "test object authorization denied"))
                    } else {
                        Ok(())
                    }
                }
            };
            self.record_authorization_result(result).await
        })
    }

    fn record_authorization_result(
        &self,
        result: S3Result<()>,
    ) -> BoxFuture<'_, crate::table_catalog::TableCatalogStoreResult<()>> {
        Box::pin(async move {
            if let Err(err) = result {
                let mut authorization_error = self.authorization_error.lock().await;
                if authorization_error.is_none() {
                    *authorization_error = Some(err);
                }
                return Err(crate::table_catalog::TableCatalogStoreError::Internal(
                    "table commit object authorization failed".to_string(),
                ));
            }
            Ok(())
        })
    }

    fn ensure_observation_allowed(&self, bucket: &str, object: &str) -> crate::table_catalog::TableCatalogStoreResult<()> {
        let publication = self.publication.lock();
        match publication.phase {
            TableCommitPublicationPhase::Discovering | TableCommitPublicationPhase::Complete => Ok(()),
            TableCommitPublicationPhase::Preparing => Err(crate::table_catalog::TableCatalogStoreError::Internal(
                "table commit publication preparation is already in progress".to_string(),
            )),
            TableCommitPublicationPhase::Prepared => Err(crate::table_catalog::TableCatalogStoreError::Internal(format!(
                "table commit accessed an object after publication preparation: {bucket}/{object}"
            ))),
        }
    }

    fn record_observation(
        &self,
        bucket: &str,
        object: &str,
        observation: IcebergGraphObjectObservation,
        enforce_legacy_budget: bool,
    ) -> crate::table_catalog::TableCatalogStoreResult<()> {
        let key = (bucket.to_owned(), object.to_owned());
        let mut publication = self.publication.lock();
        match publication.phase {
            TableCommitPublicationPhase::Complete => return Ok(()),
            TableCommitPublicationPhase::Discovering => {}
            _ => {
                return Err(crate::table_catalog::TableCatalogStoreError::Conflict(
                    "catalog object observation completed after publication preparation began".to_owned(),
                ));
            }
        }
        let previous = publication.observed_objects.get(&key);
        let merged = match previous {
            Some(previous) => previous.merge(&observation)?,
            None => observation,
        };
        let previous_bytes = previous.map_or(0, |item| {
            if item.body_revision().is_none() {
                item.content_size()
            } else {
                0
            }
        });
        let legacy_bytes = publication.legacy_revalidation_bytes - previous_bytes;
        let legacy_bytes = legacy_bytes.checked_add(if merged.body_revision().is_none() {
            merged.content_size()
        } else {
            0
        });
        let Some(legacy_bytes) =
            legacy_bytes.filter(|bytes| !enforce_legacy_budget || *bytes <= TABLE_COMMIT_LEGACY_REVALIDATION_MAX_BYTES)
        else {
            return Err(crate::table_catalog::TableCatalogStoreError::Unavailable(
                "legacy catalog objects exceed the publication validation budget; rewrite the referenced objects and retry"
                    .to_owned(),
            ));
        };
        publication.legacy_revalidation_bytes = legacy_bytes;
        publication.observed_objects.insert(key, Arc::new(merged));
        Ok(())
    }

    fn observed_content(
        bucket: &str,
        key: &str,
        object: Option<&crate::table_catalog::TableCatalogObject>,
        max_size: Option<usize>,
    ) -> crate::table_catalog::TableCatalogStoreResult<IcebergGraphObjectObservation> {
        let identity = match object {
            None => IcebergGraphObjectIdentity::Missing,
            Some(object) => IcebergGraphObjectIdentity::ContentSha256(CatalogContentSha256::digest(&object.data)),
        };
        IcebergGraphObjectObservation::try_new(
            bucket.to_owned(),
            key.to_owned(),
            object
                .and_then(|object| object.body_revision)
                .filter(|id| !id.is_nil())
                .map(CatalogBodyRevision::try_new)
                .transpose()?,
            object.map_or(0, |object| object.data.len()),
            identity,
            max_size,
        )
    }

    fn observed_metadata(
        bucket: &str,
        object: &str,
        metadata: Option<crate::table_catalog::TableCatalogObjectMetadata>,
    ) -> crate::table_catalog::TableCatalogStoreResult<IcebergGraphObjectObservation> {
        let identity = match metadata {
            None => IcebergGraphObjectIdentity::Missing,
            Some(metadata) if metadata.etag.is_some() || metadata.mod_time.is_some() => IcebergGraphObjectIdentity::Metadata {
                body_revision: metadata
                    .body_revision
                    .filter(|id| !id.is_nil())
                    .map(CatalogBodyRevision::try_new)
                    .transpose()?,
                etag: metadata.etag,
                mod_time: metadata.mod_time,
                size: metadata.size,
            },
            Some(_) => {
                return Err(crate::table_catalog::TableCatalogStoreError::Internal(format!(
                    "catalog object {bucket}/{object} does not expose a stable fingerprint"
                )));
            }
        };
        IcebergGraphObjectObservation::try_new(bucket.to_owned(), object.to_owned(), None, 0, identity, None)
    }

    fn begin_bucket_publication<'a>(
        &'a self,
        table_bucket: &'a str,
    ) -> BoxFuture<'a, crate::table_catalog::TableCatalogStoreResult<()>> {
        Box::pin(async move {
            self.preparation
                .read(self, self.begin_bucket_publication_inner(table_bucket))
                .await
        })
    }

    fn begin_bucket_publication_inner<'a>(
        &'a self,
        table_bucket: &'a str,
    ) -> BoxFuture<'a, crate::table_catalog::TableCatalogStoreResult<()>> {
        Box::pin(async move {
            {
                let mut publication = self.publication.lock();
                if publication.phase != TableCommitPublicationPhase::Discovering {
                    return Err(crate::table_catalog::TableCatalogStoreError::Internal(
                        "table-bucket commit publication must begin before publication preparation".to_string(),
                    ));
                }
                if publication.bucket_fence.as_deref() == Some(table_bucket) {
                    return Ok(());
                }
                if publication.bucket_fence.is_some() {
                    return Err(crate::table_catalog::TableCatalogStoreError::Internal(
                        "table commit publication cannot span table buckets".to_string(),
                    ));
                }
                publication.bucket_fence = Some(table_bucket.to_string());
            }
            let migration_guards = match self.backend.acquire_catalog_migration_read_guards(table_bucket).await {
                Ok(guards) => guards,
                Err(err) => {
                    self.publication.lock().bucket_fence = None;
                    return Err(err);
                }
            };
            let publication_lock = crate::table_catalog::default_table_bucket_publication_lock_path();
            let guard = match self.backend.acquire_write_lock(table_bucket, &publication_lock).await {
                Ok(guard) => guard,
                Err(err) => {
                    let mut publication = self.publication.lock();
                    publication.bucket_fence = None;
                    publication.catalog_migration_read_permit = false;
                    return Err(err);
                }
            };
            let mut publication = self.publication.lock();
            publication.catalog_migration_read_permit = !migration_guards.is_empty();
            publication.guards.extend(
                migration_guards
                    .into_iter()
                    .map(|guard| Arc::new(parking_lot::Mutex::new(guard))),
            );
            publication.guards.push(Arc::new(parking_lot::Mutex::new(guard)));
            Ok(())
        })
    }

    fn prepare_publication<'a>(
        &'a self,
        table_bucket: &'a str,
        namespace: &'a str,
        table: &'a str,
    ) -> BoxFuture<'a, crate::table_catalog::TableCatalogStoreResult<()>> {
        Box::pin(async move {
            self.preparation
                .read(self, self.prepare_publication_inner(table_bucket, namespace, table))
                .await
        })
    }

    fn prepare_publication_inner<'a>(
        &'a self,
        table_bucket: &'a str,
        namespace: &'a str,
        table: &'a str,
    ) -> BoxFuture<'a, crate::table_catalog::TableCatalogStoreResult<()>> {
        Box::pin(async move {
            let namespace = crate::table_catalog::Namespace::parse(namespace)
                .map_err(|err| crate::table_catalog::TableCatalogStoreError::Invalid(format!("invalid namespace: {err}")))?;
            let table = crate::table_catalog::IdentifierSegment::parse(table.to_string())
                .map_err(|err| crate::table_catalog::TableCatalogStoreError::Invalid(format!("invalid table: {err}")))?;
            let table_fence = (table_bucket.to_string(), namespace.public_name(), table.as_str().to_string());
            let publication_lock = crate::table_catalog::default_table_publication_lock_path(&namespace, &table);
            let expected = {
                let mut publication = self.publication.lock();
                if publication.legacy_revalidation_bytes > TABLE_COMMIT_LEGACY_REVALIDATION_MAX_BYTES {
                    return Err(crate::table_catalog::TableCatalogStoreError::Unavailable(
                        "legacy catalog objects exceed the publication validation budget; rewrite the referenced objects and retry"
                            .to_string(),
                    ));
                }
                match publication.phase {
                    TableCommitPublicationPhase::Prepared if publication.table_fence.as_ref() == Some(&table_fence) => {
                        return Ok(());
                    }
                    TableCommitPublicationPhase::Prepared => {
                        return Err(crate::table_catalog::TableCatalogStoreError::Internal(
                            "table commit publication cannot span tables".to_string(),
                        ));
                    }
                    TableCommitPublicationPhase::Discovering => {
                        publication.phase = TableCommitPublicationPhase::Preparing;
                        publication.observed_objects.clone()
                    }
                    TableCommitPublicationPhase::Preparing => {
                        return Err(crate::table_catalog::TableCatalogStoreError::Internal(
                            "table commit publication preparation is already in progress".to_string(),
                        ));
                    }
                    TableCommitPublicationPhase::Complete => {
                        return Err(crate::table_catalog::TableCatalogStoreError::Internal(
                            "table commit publication has already completed".to_string(),
                        ));
                    }
                }
            };

            let prepared = async {
                // RUSTFS_COMPAT_TODO(table-publication-fence-v1): Retain exact live-file guards for old nodes. Remove after the minimum supported release uses table and bucket publication fences.
                let retain_legacy_object_guards = !self.publication_fence_fleet_confirmed;
                let mut guards = Vec::with_capacity(1);
                let mut object_guards = BTreeMap::new();
                guards.push(Arc::new(parking_lot::Mutex::new(
                    self.backend.acquire_write_lock(table_bucket, &publication_lock).await?,
                )));
                for ((bucket, object), expected_object) in &expected {
                    if retain_legacy_object_guards
                        || matches!(expected_object.identity(), IcebergGraphObjectIdentity::ContentSha256(_))
                    {
                        object_guards.insert(
                            (bucket.clone(), object.clone()),
                            Arc::new(parking_lot::Mutex::new(self.backend.acquire_read_lock(bucket, object).await?)),
                        );
                    }
                }
                for ((bucket, object), expected_object) in &expected {
                    if !matches!(expected_object.identity(), IcebergGraphObjectIdentity::ContentSha256(_)) {
                        continue;
                    }
                    if let Some(revision) = expected_object.body_revision() {
                        let actual = self.backend.object_metadata_unlocked(bucket, object).await?;
                        if actual.and_then(|metadata| metadata.body_revision) != Some(revision.as_uuid()) {
                            return Err(crate::table_catalog::TableCatalogStoreError::Conflict(format!(
                                "table commit object changed before catalog publication: {bucket}/{object}"
                            )));
                        }
                        continue;
                    }
                    let max_size = expected_object
                        .max_size()
                        .map_or(expected_object.content_size(), |limit| limit.min(expected_object.content_size()));
                    let actual_object = self.backend.read_object_unlocked_limited(bucket, object, max_size).await?;
                    let actual = Self::observed_content(bucket, object, actual_object.as_ref(), expected_object.max_size())?;
                    if actual.identity() != expected_object.identity() {
                        return Err(crate::table_catalog::TableCatalogStoreError::Conflict(format!(
                            "table commit object changed before catalog publication: {bucket}/{object}"
                        )));
                    }
                }
                stream::iter(expected.into_iter().filter_map(|((bucket, object), expected_object)| {
                    match expected_object.identity().clone() {
                        expected_identity @ (IcebergGraphObjectIdentity::Metadata { .. }
                        | IcebergGraphObjectIdentity::Missing) => Some((bucket, object, expected_identity)),
                        IcebergGraphObjectIdentity::ContentSha256(_) => None,
                    }
                }))
                .map(|(bucket, object, expected_identity)| async move {
                    let metadata = if retain_legacy_object_guards {
                        self.backend.object_metadata_unlocked(&bucket, &object).await?
                    } else {
                        self.backend.object_metadata(&bucket, &object).await?
                    };
                    let actual = Self::observed_metadata(&bucket, &object, metadata)?;
                    if actual.identity() != &expected_identity {
                        return Err(crate::table_catalog::TableCatalogStoreError::Conflict(format!(
                            "table commit object changed before catalog publication: {bucket}/{object}"
                        )));
                    }
                    Ok(())
                })
                .buffer_unordered(crate::table_catalog::TABLE_COMMIT_OBJECT_VALIDATION_CONCURRENCY)
                .try_for_each(|()| async { Ok::<(), crate::table_catalog::TableCatalogStoreError>(()) })
                .await?;
                Ok((guards, object_guards))
            }
            .await;

            let mut publication = self.publication.lock();
            match prepared {
                Ok((guards, object_guards)) if publication.phase == TableCommitPublicationPhase::Preparing => {
                    publication.guards.extend(guards);
                    publication.object_guards = object_guards;
                    publication.table_fence = Some(table_fence);
                    publication.phase = TableCommitPublicationPhase::Prepared;
                    Ok(())
                }
                Ok(_) => Err(crate::table_catalog::TableCatalogStoreError::Internal(
                    "table commit publication state changed during preparation".to_string(),
                )),
                Err(err) => {
                    if publication.phase == TableCommitPublicationPhase::Preparing {
                        publication.phase = TableCommitPublicationPhase::Discovering;
                    }
                    Err(err)
                }
            }
        })
    }

    fn check_prepared_state(
        publication: &TableCommitPublicationState,
    ) -> crate::table_catalog::TableCatalogStoreResult<&(String, String, String)> {
        let Some(table_fence) = publication.table_fence.as_ref().filter(|fence| {
            publication.phase == TableCommitPublicationPhase::Prepared
                && publication.bucket_fence.as_deref() == Some(fence.0.as_str())
        }) else {
            return Err(crate::table_catalog::TableCatalogStoreError::Conflict(
                "catalog object reader requires the prepared bucket and table publication".to_owned(),
            ));
        };
        if publication
            .guards
            .iter()
            .chain(publication.object_guards.values())
            .any(|guard| guard.lock().is_lock_lost())
        {
            return Err(crate::table_catalog::TableCatalogStoreError::Unavailable(
                "catalog publication lock was lost".to_owned(),
            ));
        }
        Ok(table_fence)
    }

    fn prepared_read_lease(
        &self,
        bucket: &str,
        object: &str,
    ) -> crate::table_catalog::TableCatalogStoreResult<TableCommitReadLease> {
        let publication = self.publication.lock();
        let table_fence = Self::check_prepared_state(&publication)?;
        if table_fence.0 != bucket {
            return Err(crate::table_catalog::TableCatalogStoreError::Conflict(
                "catalog reader bucket does not match publication".to_owned(),
            ));
        }
        let key = (bucket.to_owned(), object.to_owned());
        let observation = publication
            .observed_objects
            .get(&key)
            .ok_or_else(|| {
                crate::table_catalog::TableCatalogStoreError::Conflict(format!(
                    "catalog reader object was not observed: {bucket}/{object}"
                ))
            })?
            .clone();
        Ok(TableCommitReadLease {
            observation,
            guards: publication.guards.clone(),
            object_guard: publication.object_guards.get(&key).cloned(),
            table_fence: table_fence.clone(),
        })
    }

    fn check_read_lease(&self, lease: &TableCommitReadLease) -> crate::table_catalog::TableCatalogStoreResult<()> {
        let publication = self.publication.lock();
        let fence = Self::check_prepared_state(&publication)?;
        if fence != &lease.table_fence
            || lease
                .guards
                .iter()
                .chain(lease.object_guard.iter())
                .any(|guard| guard.lock().is_lock_lost())
        {
            return Err(crate::table_catalog::TableCatalogStoreError::Unavailable(
                "catalog reader publication guard changed".to_owned(),
            ));
        }
        let (bucket, object) = lease.observation.location();
        let frozen = publication
            .observed_objects
            .get(&(bucket.to_owned(), object.to_owned()))
            .ok_or_else(|| {
                crate::table_catalog::TableCatalogStoreError::Conflict(
                    "catalog reader observation is no longer available".to_owned(),
                )
            })?;
        frozen.validate_supports(&lease.observation)
    }

    fn validate_read_metadata(
        lease: &TableCommitReadLease,
        actual: Option<&crate::table_catalog::TableCatalogObjectMetadata>,
    ) -> crate::table_catalog::TableCatalogStoreResult<()> {
        let expected = &lease.observation;
        let (bucket, object) = expected.location();
        let matches = match (expected.identity(), actual) {
            (IcebergGraphObjectIdentity::Missing, None) => true,
            (IcebergGraphObjectIdentity::Metadata { .. }, metadata) => {
                Self::observed_metadata(bucket, object, metadata.cloned())?.identity() == expected.identity()
            }
            (IcebergGraphObjectIdentity::ContentSha256(_), Some(metadata)) => {
                lease.object_guard.is_some()
                    && metadata.size
                        == u64::try_from(expected.content_size()).map_err(|_| {
                            crate::table_catalog::TableCatalogStoreError::Invalid(
                                "catalog object size cannot be represented".to_owned(),
                            )
                        })?
                    && expected
                        .body_revision()
                        .is_none_or(|revision| metadata.body_revision == Some(revision.as_uuid()))
            }
            _ => false,
        };
        if !matches {
            return Err(crate::table_catalog::TableCatalogStoreError::Conflict(format!(
                "catalog object changed after publication preparation: {bucket}/{object}"
            )));
        }
        Ok(())
    }

    fn complete_publication(&self) {
        let mut publication = self.publication.lock();
        publication.guards.clear();
        publication.object_guards.clear();
        publication.observed_objects.clear();
        publication.bucket_fence = None;
        publication.table_fence = None;
        publication.catalog_migration_read_permit = false;
        publication.phase = TableCommitPublicationPhase::Complete;
    }

    fn finish<'a, T: Send + 'a>(&'a self, result: S3Result<T>) -> BoxFuture<'a, S3Result<T>> {
        Box::pin(async move {
            match self.authorization_error.lock().await.take() {
                Some(err) => Err(err),
                None => result,
            }
        })
    }
}

impl<B: crate::table_catalog::TableCatalogObjectBackend> IcebergGraphPublication for TableCommitObjectBackend<B> {
    fn capture_graph_read_set(&self) -> crate::table_catalog::TableCatalogStoreResult<IcebergGraphReadSet> {
        let publication = self.publication.lock();
        if publication.phase != TableCommitPublicationPhase::Discovering {
            return Err(crate::table_catalog::TableCatalogStoreError::Conflict(
                "graph observations can only be captured during discovery".to_owned(),
            ));
        }
        IcebergGraphReadSet::try_new(self.graph_observer.clone(), publication.observed_objects.values().cloned().collect())
    }

    fn validate_prepared_graph_read_set(&self, reads: &IcebergGraphReadSet) -> crate::table_catalog::TableCatalogStoreResult<()> {
        let publication = self.publication.lock();
        Self::check_prepared_state(&publication)?;
        if !self.graph_observer.same_observer(reads.observer()) {
            return Err(crate::table_catalog::TableCatalogStoreError::Conflict(
                "graph proof belongs to another publication observer".to_owned(),
            ));
        }
        for captured in reads.objects() {
            let (bucket, object) = captured.location();
            let frozen = publication
                .observed_objects
                .get(&(bucket.to_owned(), object.to_owned()))
                .ok_or_else(|| {
                    crate::table_catalog::TableCatalogStoreError::Conflict(
                        "graph proof observation is missing from publication".to_owned(),
                    )
                })?;
            frozen.validate_supports(captured)?;
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl<B: crate::table_catalog::TableCatalogObjectBackend> crate::table_catalog::CatalogObjectReader
    for TableCommitObjectBackend<B>
{
    async fn read_object_limited(
        &self,
        bucket: &str,
        object: &str,
        max_size: usize,
    ) -> crate::table_catalog::TableCatalogStoreResult<Option<crate::table_catalog::TableCatalogObject>> {
        let lease = self.prepared_read_lease(bucket, object)?;
        let max_size = lease.observation.max_size().map_or(max_size, |limit| limit.min(max_size));
        let result = if lease.object_guard.is_some() {
            self.backend.read_object_unlocked_limited(bucket, object, max_size).await
        } else {
            self.backend.read_object_limited(bucket, object, max_size).await
        };
        self.check_read_lease(&lease)?;
        let result = result?;
        match lease.observation.identity() {
            IcebergGraphObjectIdentity::ContentSha256(_) | IcebergGraphObjectIdentity::Missing => {
                let observed = Self::observed_content(bucket, object, result.as_ref(), Some(max_size))?;
                if observed.identity() != lease.observation.identity()
                    || lease
                        .observation
                        .body_revision()
                        .is_some_and(|revision| observed.body_revision() != Some(revision))
                {
                    return Err(crate::table_catalog::TableCatalogStoreError::Conflict(format!(
                        "catalog object content changed after publication preparation: {bucket}/{object}"
                    )));
                }
            }
            IcebergGraphObjectIdentity::Metadata { .. } => {
                let metadata = result.as_ref().map(|item| crate::table_catalog::TableCatalogObjectMetadata {
                    body_revision: item.body_revision,
                    etag: item.etag.clone(),
                    mod_time: item.mod_time,
                    size: item.data.len() as u64,
                });
                Self::validate_read_metadata(&lease, metadata.as_ref())?;
            }
        }
        Ok(result)
    }

    async fn object_metadata(
        &self,
        bucket: &str,
        object: &str,
    ) -> crate::table_catalog::TableCatalogStoreResult<Option<crate::table_catalog::TableCatalogObjectMetadata>> {
        let lease = self.prepared_read_lease(bucket, object)?;
        let result = if lease.object_guard.is_some() {
            self.backend.object_metadata_unlocked(bucket, object).await
        } else {
            self.backend.object_metadata(bucket, object).await
        };
        self.check_read_lease(&lease)?;
        let result = result?;
        Self::validate_read_metadata(&lease, result.as_ref())?;
        Ok(result)
    }

    async fn object_exists(&self, bucket: &str, object: &str) -> crate::table_catalog::TableCatalogStoreResult<bool> {
        Ok(crate::table_catalog::CatalogObjectReader::object_metadata(self, bucket, object)
            .await?
            .is_some())
    }
}

#[async_trait::async_trait]
impl<B> crate::table_catalog::TableCatalogObjectBackend for TableCommitObjectBackend<B>
where
    B: crate::table_catalog::TableCatalogObjectBackend,
{
    async fn read_table_bucket_incarnation(&self, bucket: &str) -> crate::table_catalog::TableCatalogStoreResult<Uuid> {
        self.backend.read_table_bucket_incarnation(bucket).await
    }

    async fn revalidate_bucket_handle(
        &self,
        expected: &crate::admin::storage_api::managed::BucketHandle,
    ) -> crate::table_catalog::TableCatalogStoreResult<()> {
        self.backend.revalidate_bucket_handle(expected).await
    }

    async fn acquire_bucket_lifecycle_read(
        &self,
        expected: &crate::admin::storage_api::managed::BucketHandle,
    ) -> crate::table_catalog::TableCatalogStoreResult<crate::table_catalog::TableCatalogLockGuard> {
        self.backend.acquire_bucket_lifecycle_read(expected).await
    }

    async fn read_object(
        &self,
        bucket: &str,
        object: &str,
    ) -> crate::table_catalog::TableCatalogStoreResult<Option<crate::table_catalog::TableCatalogObject>> {
        self.authorize(bucket, object, S3Action::GetObjectAction).await?;
        self.ensure_observation_allowed(bucket, object)?;
        let result = self.backend.read_object(bucket, object).await?;
        self.record_observation(bucket, object, Self::observed_content(bucket, object, result.as_ref(), None)?, true)?;
        Ok(result)
    }

    async fn read_object_limited(
        &self,
        bucket: &str,
        object: &str,
        max_size: usize,
    ) -> crate::table_catalog::TableCatalogStoreResult<Option<crate::table_catalog::TableCatalogObject>> {
        self.authorize(bucket, object, S3Action::GetObjectAction).await?;
        self.ensure_observation_allowed(bucket, object)?;
        let result = self.backend.read_object_limited(bucket, object, max_size).await?;
        self.record_observation(
            bucket,
            object,
            Self::observed_content(bucket, object, result.as_ref(), Some(max_size))?,
            true,
        )?;
        Ok(result)
    }

    async fn read_object_unlocked(
        &self,
        bucket: &str,
        object: &str,
    ) -> crate::table_catalog::TableCatalogStoreResult<Option<crate::table_catalog::TableCatalogObject>> {
        self.read_object(bucket, object).await
    }

    async fn read_object_unlocked_limited(
        &self,
        bucket: &str,
        object: &str,
        max_size: usize,
    ) -> crate::table_catalog::TableCatalogStoreResult<Option<crate::table_catalog::TableCatalogObject>> {
        self.read_object_limited(bucket, object, max_size).await
    }

    async fn object_exists(&self, bucket: &str, object: &str) -> crate::table_catalog::TableCatalogStoreResult<bool> {
        self.authorize(bucket, object, S3Action::GetObjectAction).await?;
        self.ensure_observation_allowed(bucket, object)?;
        let metadata = self.backend.object_metadata(bucket, object).await?;
        let observation = Self::observed_metadata(bucket, object, metadata)?;
        let exists = observation.identity() != &IcebergGraphObjectIdentity::Missing;
        self.record_observation(bucket, object, observation, true)?;
        Ok(exists)
    }

    async fn object_exists_unlocked(&self, bucket: &str, object: &str) -> crate::table_catalog::TableCatalogStoreResult<bool> {
        self.object_exists(bucket, object).await
    }

    async fn put_object(
        &self,
        bucket: &str,
        object: &str,
        data: Vec<u8>,
        precondition: crate::table_catalog::TableCatalogPutPrecondition,
    ) -> crate::table_catalog::TableCatalogStoreResult<()> {
        let observation = self.prepare_put_observation(bucket, object, &data).await?;
        self.backend.put_object(bucket, object, data, precondition).await?;
        // The existing generated-metadata readback binds the written bytes to
        // their revision. Until then, keep the original SHA expectation and
        // enforce the fallback budget before publication preparation.
        self.record_observation(bucket, object, observation, false)
    }

    async fn put_object_before_publication(
        &self,
        bucket: &str,
        object: &str,
        data: Vec<u8>,
        precondition: crate::table_catalog::TableCatalogPutPrecondition,
    ) -> crate::table_catalog::TableCatalogStoreResult<()> {
        let observation = self.prepare_put_observation_with(bucket, object, &data, false).await?;
        self.backend.put_object(bucket, object, data, precondition).await?;
        self.record_observation(bucket, object, observation, false)
    }

    async fn put_object_unlocked(
        &self,
        bucket: &str,
        object: &str,
        data: Vec<u8>,
        precondition: crate::table_catalog::TableCatalogPutPrecondition,
        write_guards: Vec<crate::admin::storage_api::object::WriteCommitGuard>,
    ) -> crate::table_catalog::TableCatalogStoreResult<()> {
        let observation = self.prepare_put_observation(bucket, object, &data).await?;
        self.backend
            .put_object_unlocked(bucket, object, data, precondition, write_guards)
            .await?;
        self.record_observation(bucket, object, observation, false)
    }

    async fn delete_object(&self, bucket: &str, object: &str) -> crate::table_catalog::TableCatalogStoreResult<()> {
        self.authorize(bucket, object, S3Action::DeleteObjectAction).await?;
        self.ensure_observation_allowed(bucket, object)?;
        self.backend.delete_object(bucket, object).await
    }

    async fn delete_object_if_match(
        &self,
        bucket: &str,
        object: &str,
        expected_etag: &str,
    ) -> crate::table_catalog::TableCatalogStoreResult<()> {
        self.authorize(bucket, object, S3Action::DeleteObjectAction).await?;
        self.ensure_observation_allowed(bucket, object)?;
        self.backend.delete_object_if_match(bucket, object, expected_etag).await
    }

    async fn delete_object_unlocked(&self, bucket: &str, object: &str) -> crate::table_catalog::TableCatalogStoreResult<()> {
        self.delete_object(bucket, object).await
    }

    async fn list_objects(&self, _bucket: &str, _prefix: &str) -> crate::table_catalog::TableCatalogStoreResult<Vec<String>> {
        Err(crate::table_catalog::TableCatalogStoreError::Unsupported(
            "table commit validation does not list object prefixes".to_string(),
        ))
    }

    async fn acquire_read_lock(
        &self,
        bucket: &str,
        object: &str,
    ) -> crate::table_catalog::TableCatalogStoreResult<crate::table_catalog::TableCatalogLockGuard> {
        self.backend.acquire_read_lock(bucket, object).await
    }

    async fn acquire_write_lock(
        &self,
        bucket: &str,
        object: &str,
    ) -> crate::table_catalog::TableCatalogStoreResult<crate::table_catalog::TableCatalogLockGuard> {
        self.backend.acquire_write_lock(bucket, object).await
    }

    fn prepared_catalog_object_reader(
        &self,
    ) -> crate::table_catalog::TableCatalogStoreResult<&dyn crate::table_catalog::CatalogObjectReader> {
        Self::check_prepared_state(&self.publication.lock())?;
        Ok(self)
    }

    fn table_publication_preparation_budget(&self) -> Arc<crate::table_catalog::TablePublicationPreparation> {
        self.preparation.clone()
    }

    async fn begin_table_bucket_commit_publication(
        &self,
        table_bucket: &str,
    ) -> crate::table_catalog::TableCatalogStoreResult<()> {
        self.begin_bucket_publication(table_bucket).await
    }

    async fn authorize_table_warehouse_location(
        &self,
        table_bucket: &str,
        location: &str,
    ) -> crate::table_catalog::TableCatalogStoreResult<()> {
        let result = match &self.authorization {
            TableCommitObjectAuthorization::Request(req) => {
                let req = req.lock().await;
                authorize_table_warehouse_location_request(&req, table_bucket, location).await
            }
            TableCommitObjectAuthorization::Preauthorized => Ok(()),
            #[cfg(test)]
            TableCommitObjectAuthorization::Test { .. } => {
                return self.backend.authorize_table_warehouse_location(table_bucket, location).await;
            }
        };
        self.record_authorization_result(result).await
    }

    fn table_bucket_commit_publication_is_held(&self, table_bucket: &str) -> bool {
        let publication = self.publication.lock();
        publication.bucket_fence.as_deref() == Some(table_bucket)
            && publication
                .guards
                .iter()
                .chain(publication.object_guards.values())
                .all(|guard| !guard.lock().is_lock_lost())
    }

    async fn prepare_table_commit_publication(
        &self,
        table_bucket: &str,
        namespace: &str,
        table: &str,
    ) -> crate::table_catalog::TableCatalogStoreResult<()> {
        self.prepare_publication(table_bucket, namespace, table).await
    }

    fn table_commit_publication_is_held(&self, table_bucket: &str, namespace: &str, table: &str) -> bool {
        let publication = self.publication.lock();
        publication
            .table_fence
            .as_ref()
            .is_some_and(|held| held.0 == table_bucket && held.1 == namespace && held.2 == table)
            && publication
                .guards
                .iter()
                .chain(publication.object_guards.values())
                .all(|guard| !guard.lock().is_lock_lost())
    }

    fn catalog_migration_read_permit_status(&self) -> Option<bool> {
        let publication = self.publication.lock();
        publication.catalog_migration_read_permit.then(|| {
            publication
                .guards
                .iter()
                .chain(publication.object_guards.values())
                .all(|guard| !guard.lock().is_lock_lost())
        })
    }

    fn table_commit_object_mutation_fence(&self) -> Option<crate::table_catalog::TableCatalogObjectMutationFence> {
        let publication = self.publication.lock();
        Some(crate::table_catalog::TableCatalogObjectMutationFence::from_signals(
            publication
                .guards
                .iter()
                .chain(publication.object_guards.values())
                .map(|guard| guard.lock().lock_lost_signal()),
        ))
    }

    fn complete_table_commit_publication(&self) {
        self.complete_publication();
    }
}

fn read_limited_body(
    mut input: Body,
    max_size: usize,
    timeout: StdDuration,
    operation: Option<&str>,
) -> BoxFuture<'_, S3Result<Bytes>> {
    Box::pin(async move {
        tokio::time::timeout(timeout, input.store_all_limited(max_size))
            .await
            .map_err(|_| {
                operation.map_or_else(
                    || S3Error::from(ApiError::invalid_request("timed out reading request body")),
                    |operation| S3Error::from(ApiError::invalid_request(format!("timed out reading {operation} request body"))),
                )
            })?
            .map_err(|err| {
                if err.is::<rustfs_s3_types::BodyTooLarge>() {
                    S3Error::from(ApiError::invalid_request("failed to read request body: length limit exceeded"))
                } else {
                    S3Error::from(ApiError::invalid_request(format!("failed to read request body: {err}")))
                }
            })
    })
}

fn read_json_body<T: DeserializeOwned + 'static>(input: Body) -> BoxFuture<'static, S3Result<T>> {
    Box::pin(async move { read_json_body_with_value(input).await.map(|(parsed, _)| parsed) })
}

fn read_json_body_with_value<T: DeserializeOwned + 'static>(input: Body) -> BoxFuture<'static, S3Result<(T, serde_json::Value)>> {
    Box::pin(async move {
        let body = read_limited_body(input, MAX_ADMIN_REQUEST_BODY_SIZE, TABLE_CATALOG_REQUEST_BODY_TIMEOUT, None).await?;
        if body.is_empty() {
            return Err(S3Error::from(ApiError::invalid_request("request body is required")));
        }
        let value = serde_json::from_slice::<serde_json::Value>(&body)
            .map_err(|err| S3Error::from(ApiError::invalid_request(format!("invalid JSON: {err}"))))?;
        let parsed = serde_json::from_value::<T>(value.clone())
            .map_err(|err| S3Error::from(ApiError::invalid_request(format!("invalid JSON: {err}"))))?;
        Ok((parsed, value))
    })
}

fn validate_rest_commit_request_shape(
    value: &serde_json::Value,
    require_requirements: bool,
    require_updates: bool,
) -> S3Result<()> {
    let object = value
        .as_object()
        .ok_or_else(|| S3Error::from(ApiError::invalid_request("commit request must be a JSON object")))?;
    if object.get("new-metadata-location").is_some_and(serde_json::Value::is_string) {
        for field in ["requirements", "updates"] {
            if object
                .get(field)
                .and_then(serde_json::Value::as_array)
                .is_some_and(|values| !values.is_empty())
            {
                return Err(S3Error::from(ApiError::invalid_request(format!(
                    "legacy metadata pointer commit must not include standard {field}"
                ))));
            }
        }
        return Ok(());
    }
    if require_requirements && !object.contains_key("requirements") {
        return Err(S3Error::from(ApiError::invalid_request("commit request requires requirements")));
    }
    if require_updates && !object.contains_key("updates") {
        return Err(S3Error::from(ApiError::invalid_request("commit request requires updates")));
    }
    Ok(())
}

#[cfg(test)]
fn read_rest_commit_table_request(input: Body) -> BoxFuture<'static, S3Result<RestCommitTableRequest>> {
    Box::pin(async move {
        read_rest_commit_table_request_with_value(input)
            .await
            .map(|(parsed, _)| parsed)
    })
}

fn read_rest_commit_table_request_with_value(
    input: Body,
) -> BoxFuture<'static, S3Result<(RestCommitTableRequest, serde_json::Value)>> {
    Box::pin(async move {
        let value = read_json_body::<serde_json::Value>(input).await?;
        validate_rest_commit_request_shape(&value, true, true)?;
        let parsed = serde_json::from_value(value.clone())
            .map_err(|err| S3Error::from(ApiError::invalid_request(format!("invalid JSON: {err}"))))?;
        Ok((parsed, value))
    })
}

#[cfg(test)]
fn read_rest_commit_view_request(input: Body) -> BoxFuture<'static, S3Result<RestCommitViewRequest>> {
    Box::pin(async move {
        read_rest_commit_view_request_with_value(input)
            .await
            .map(|(parsed, _)| parsed)
    })
}

fn read_rest_commit_view_request_with_value(
    input: Body,
) -> BoxFuture<'static, S3Result<(RestCommitViewRequest, serde_json::Value)>> {
    Box::pin(async move {
        let value = read_json_body::<serde_json::Value>(input).await?;
        validate_rest_commit_request_shape(&value, false, true)?;
        let parsed = serde_json::from_value(value.clone())
            .map_err(|err| S3Error::from(ApiError::invalid_request(format!("invalid JSON: {err}"))))?;
        Ok((parsed, value))
    })
}

fn read_bounded_json_body<'a, T: DeserializeOwned + 'a>(
    headers: &'a HeaderMap,
    input: Body,
    max_size: usize,
    timeout: StdDuration,
    operation: &'a str,
) -> BoxFuture<'a, S3Result<T>> {
    Box::pin(async move {
        if let Some(content_length) = headers.get(http::header::CONTENT_LENGTH) {
            let content_length = content_length
                .to_str()
                .map_err(|_| S3Error::from(ApiError::invalid_request("Content-Length must be valid ASCII")))?
                .parse::<usize>()
                .map_err(|_| S3Error::from(ApiError::invalid_request("Content-Length must be a non-negative integer")))?;
            if content_length > max_size {
                return Err(S3Error::from(ApiError::invalid_request(format!("{operation} request body is too large"))));
            }
        }
        let body = read_limited_body(input, max_size, timeout, Some(operation)).await?;
        if body.is_empty() {
            return Err(S3Error::from(ApiError::invalid_request("request body is required")));
        }
        serde_json::from_slice(&body).map_err(|err| S3Error::from(ApiError::invalid_request(format!("invalid JSON: {err}"))))
    })
}

fn read_json_body_or_default<T>(input: Body) -> BoxFuture<'static, S3Result<T>>
where
    T: Default + DeserializeOwned + 'static,
{
    Box::pin(async move { read_json_body_or_default_with_value(input).await.map(|(parsed, _)| parsed) })
}

fn read_json_body_or_default_with_value<T>(input: Body) -> BoxFuture<'static, S3Result<(T, Option<serde_json::Value>)>>
where
    T: Default + DeserializeOwned + 'static,
{
    Box::pin(async move {
        let body = read_limited_body(input, MAX_ADMIN_REQUEST_BODY_SIZE, TABLE_CATALOG_REQUEST_BODY_TIMEOUT, None).await?;
        if body.is_empty() {
            return Ok((T::default(), None));
        }
        let value = serde_json::from_slice::<serde_json::Value>(&body)
            .map_err(|err| S3Error::from(ApiError::invalid_request(format!("invalid JSON: {err}"))))?;
        let parsed = serde_json::from_value::<T>(value.clone())
            .map_err(|err| S3Error::from(ApiError::invalid_request(format!("invalid JSON: {err}"))))?;
        Ok((parsed, Some(value)))
    })
}

const ICEBERG_IDEMPOTENCY_KEY_HEADER: &str = "idempotency-key";

pub(super) fn extract_rest_idempotency_key(headers: &HeaderMap) -> S3Result<Option<String>> {
    let mut values = headers.get_all(ICEBERG_IDEMPOTENCY_KEY_HEADER).iter();
    let Some(first) = values.next() else {
        return Ok(None);
    };
    if values.next().is_some() {
        return Err(iceberg_rest_error(
            ICEBERG_ERROR_BAD_REQUEST,
            StatusCode::BAD_REQUEST,
            "Idempotency-Key header must not be specified multiple times",
        ));
    }
    let raw = first.to_str().map_err(|_| {
        iceberg_rest_error(
            ICEBERG_ERROR_BAD_REQUEST,
            StatusCode::BAD_REQUEST,
            "Idempotency-Key header must be valid ASCII",
        )
    })?;
    crate::table_catalog::parse_iceberg_rest_idempotency_key(raw)
        .map(Some)
        .map_err(catalog_store_error)
}

pub(super) fn reconcile_header_and_body_idempotency_key(
    header_key: Option<&str>,
    body_key: &mut Option<String>,
    raw_body: Option<&mut serde_json::Value>,
) -> S3Result<()> {
    let Some(header_key) = header_key else {
        return Ok(());
    };
    if let Some(existing_body_key) = body_key.as_deref()
        && !existing_body_key.eq_ignore_ascii_case(header_key)
    {
        return Err(iceberg_rest_error(
            ICEBERG_ERROR_BAD_REQUEST,
            StatusCode::BAD_REQUEST,
            "Idempotency-Key header does not match request body idempotency-key",
        ));
    }
    *body_key = Some(header_key.to_string());
    if let Some(serde_json::Value::Object(object)) = raw_body {
        object.remove("idempotency-key");
        object.remove("idempotencyKey");
    }
    Ok(())
}

pub(super) struct RestMutationRequestDescriptor {
    pub operation_label: &'static str,
    pub idempotency_key: Option<String>,
    pub warehouse: String,
    pub principal_scope: String,
    pub method: &'static str,
    pub canonical_operation_path: String,
    pub canonical_query: String,
    pub body_for_fingerprint: Option<serde_json::Value>,
    pub supervise_without_idempotency: bool,
}

pub(super) enum RestMutationResponsePayload {
    Json(serde_json::Value),
    EmptyNoContent,
}

fn payload_contains_sensitive_storage_credentials(body: &serde_json::Value) -> bool {
    body.get("storage-credentials")
        .and_then(serde_json::Value::as_array)
        .is_some_and(|items| !items.is_empty())
}

impl RestMutationResponsePayload {
    pub(super) fn from_serializable<T: Serialize>(value: &T) -> S3Result<Self> {
        let json =
            serde_json::to_value(value).map_err(|err| s3_error!(InternalError, "failed to serialize response: {}", err))?;
        Ok(Self::Json(json))
    }

    fn into_admin_response(self) -> S3Result<AdminResponse> {
        match self {
            Self::Json(body) if payload_contains_sensitive_storage_credentials(&body) => {
                build_sensitive_json_response(StatusCode::OK, &body)
            }
            Self::Json(body) => build_json_response(StatusCode::OK, &body),
            Self::EmptyNoContent => Ok(owned_empty_response(StatusCode::NO_CONTENT)),
        }
    }
}

fn rest_rejection_to_s3_error(rejection: crate::table_catalog::RestMutationRejectionKind, message: String) -> S3Error {
    use crate::table_catalog::RestMutationRejectionKind;
    let (error_type, status) = match rejection {
        RestMutationRejectionKind::BadRequest => (ICEBERG_ERROR_BAD_REQUEST, StatusCode::BAD_REQUEST),
        RestMutationRejectionKind::NoSuchResource => (ICEBERG_ERROR_NO_SUCH_RESOURCE, StatusCode::NOT_FOUND),
        RestMutationRejectionKind::NoSuchNamespace => (ICEBERG_ERROR_NO_SUCH_NAMESPACE, StatusCode::NOT_FOUND),
        RestMutationRejectionKind::NoSuchTable => (ICEBERG_ERROR_NO_SUCH_TABLE, StatusCode::NOT_FOUND),
        RestMutationRejectionKind::NoSuchView => (ICEBERG_ERROR_NO_SUCH_VIEW, StatusCode::NOT_FOUND),
        RestMutationRejectionKind::AlreadyExists => (ICEBERG_ERROR_ALREADY_EXISTS, StatusCode::CONFLICT),
        RestMutationRejectionKind::NamespaceNotEmpty => (ICEBERG_ERROR_NAMESPACE_NOT_EMPTY, StatusCode::CONFLICT),
        RestMutationRejectionKind::CommitFailed => (ICEBERG_ERROR_COMMIT_FAILED, StatusCode::CONFLICT),
        RestMutationRejectionKind::UnsupportedOperation => (ICEBERG_ERROR_UNSUPPORTED_OPERATION, StatusCode::NOT_ACCEPTABLE),
        RestMutationRejectionKind::UnprocessableEntity => (ICEBERG_ERROR_UNPROCESSABLE_ENTITY, StatusCode::UNPROCESSABLE_ENTITY),
    };
    iceberg_rest_error(error_type, status, message)
}

fn classify_rest_idempotency_rejection(err: &S3Error) -> Option<(crate::table_catalog::RestMutationRejectionKind, String)> {
    use crate::table_catalog::RestMutationRejectionKind;
    let status = err.status_code().unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    if status.is_server_error()
        || matches!(
            status,
            StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN | StatusCode::REQUEST_TIMEOUT | StatusCode::TOO_MANY_REQUESTS
        )
    {
        return None;
    }
    let rejection = match err.code() {
        S3ErrorCode::Custom(code) => match code.as_ref() {
            ICEBERG_ERROR_BAD_REQUEST => RestMutationRejectionKind::BadRequest,
            ICEBERG_ERROR_NO_SUCH_RESOURCE => RestMutationRejectionKind::NoSuchResource,
            ICEBERG_ERROR_NO_SUCH_NAMESPACE => RestMutationRejectionKind::NoSuchNamespace,
            ICEBERG_ERROR_NO_SUCH_TABLE => RestMutationRejectionKind::NoSuchTable,
            ICEBERG_ERROR_NO_SUCH_VIEW => RestMutationRejectionKind::NoSuchView,
            ICEBERG_ERROR_ALREADY_EXISTS => RestMutationRejectionKind::AlreadyExists,
            ICEBERG_ERROR_NAMESPACE_NOT_EMPTY => RestMutationRejectionKind::NamespaceNotEmpty,
            ICEBERG_ERROR_COMMIT_FAILED => RestMutationRejectionKind::CommitFailed,
            ICEBERG_ERROR_UNSUPPORTED_OPERATION => RestMutationRejectionKind::UnsupportedOperation,
            ICEBERG_ERROR_UNPROCESSABLE_ENTITY => RestMutationRejectionKind::UnprocessableEntity,
            _ => return None,
        },
        S3ErrorCode::InvalidRequest | S3ErrorCode::InvalidArgument => RestMutationRejectionKind::BadRequest,
        S3ErrorCode::PreconditionFailed => RestMutationRejectionKind::CommitFailed,
        _ => match status {
            StatusCode::BAD_REQUEST => RestMutationRejectionKind::BadRequest,
            StatusCode::NOT_ACCEPTABLE => RestMutationRejectionKind::UnsupportedOperation,
            StatusCode::UNPROCESSABLE_ENTITY => RestMutationRejectionKind::UnprocessableEntity,
            _ => return None,
        },
    };
    let message = err.message().unwrap_or("catalog mutation failed").to_string();
    Some((rejection, message))
}

pub(super) async fn execute_rest_catalog_mutation<S, F, Fut>(
    store: S,
    descriptor: RestMutationRequestDescriptor,
    mutate: F,
) -> S3Result<AdminResponse>
where
    S: crate::table_catalog::TableCatalogStore + Clone + Send + Sync + 'static,
    F: FnOnce(S) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = S3Result<RestMutationResponsePayload>> + Send + 'static,
{
    let Some(idempotency_key) = descriptor.idempotency_key else {
        let payload = if descriptor.supervise_without_idempotency {
            crate::admin::handlers::supervise_admin_mutation(descriptor.operation_label, async move { mutate(store).await })
                .await?
        } else {
            mutate(store).await?
        };
        return payload.into_admin_response();
    };

    let request_fingerprint = crate::table_catalog::compute_rest_idempotency_fingerprint(
        &descriptor.warehouse,
        &descriptor.principal_scope,
        descriptor.method,
        &descriptor.canonical_operation_path,
        &descriptor.canonical_query,
        descriptor.body_for_fingerprint.as_ref(),
    );

    let payload = crate::admin::handlers::supervise_admin_mutation(descriptor.operation_label, async move {
        let now = OffsetDateTime::now_utc();
        let lease = store
            .acquire_rest_idempotency_lease(
                &descriptor.warehouse,
                &descriptor.principal_scope,
                &idempotency_key,
                now.unix_timestamp(),
            )
            .await
            .map_err(catalog_store_error)?;
        if let Some(existing) = lease.active_receipt() {
            if existing.request_fingerprint != request_fingerprint {
                return Err(iceberg_rest_error(
                    ICEBERG_ERROR_UNPROCESSABLE_ENTITY,
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "Idempotency-Key has already been used for a different request",
                ));
            }
            return match existing.outcome.clone() {
                crate::table_catalog::RestMutationReceiptOutcome::Payload { body } => Ok(RestMutationResponsePayload::Json(body)),
                crate::table_catalog::RestMutationReceiptOutcome::Completed => Ok(RestMutationResponsePayload::EmptyNoContent),
                crate::table_catalog::RestMutationReceiptOutcome::Rejected { rejection, message } => {
                    Err(rest_rejection_to_s3_error(rejection, message))
                }
            };
        }

        let result = mutate(store.clone()).await;
        let outcome = match &result {
            Ok(RestMutationResponsePayload::Json(body)) if payload_contains_sensitive_storage_credentials(body) => None,
            Ok(RestMutationResponsePayload::Json(body)) => {
                Some(crate::table_catalog::RestMutationReceiptOutcome::Payload { body: body.clone() })
            }
            Ok(RestMutationResponsePayload::EmptyNoContent) => Some(crate::table_catalog::RestMutationReceiptOutcome::Completed),
            Err(err) => classify_rest_idempotency_rejection(err)
                .map(|(rejection, message)| crate::table_catalog::RestMutationReceiptOutcome::Rejected { rejection, message }),
        };
        if let Some(outcome) = outcome {
            let receipt = crate::table_catalog::RestMutationIdempotencyReceipt::new_at(
                descriptor.warehouse,
                descriptor.principal_scope,
                idempotency_key,
                request_fingerprint,
                OffsetDateTime::now_utc(),
                outcome,
            )
            .map_err(catalog_store_error)?;
            if let Err(err) = store.finalize_rest_idempotency_receipt(lease, receipt).await {
                tracing::warn!(
                    operation = descriptor.operation_label,
                    error = %err,
                    "failed to persist Iceberg REST idempotency receipt"
                );
            }
        }
        result
    })
    .await?;
    payload.into_admin_response()
}

fn warehouse_from_params(params: &Params<'_, '_>) -> S3Result<String> {
    let warehouse = params.get("warehouse").unwrap_or("");
    if warehouse.is_empty() {
        return Err(S3Error::from(ApiError::invalid_request("warehouse is required")));
    }
    crate::admin::storage_api::bucket::utils::check_valid_bucket_name_strict(warehouse)
        .map_err(|_| s3_error!(InvalidArgument, "invalid warehouse bucket name"))?;
    Ok(warehouse.to_string())
}

fn warehouse_from_config_query(uri: &http::Uri) -> S3Result<Option<String>> {
    let Some(query) = uri.query() else {
        return Ok(None);
    };
    let mut warehouse = None;
    for (key, value) in url::form_urlencoded::parse(query.as_bytes()) {
        if key != WAREHOUSE_PROPERTY {
            continue;
        }
        if warehouse.is_some() {
            return Err(s3_error!(InvalidRequest, "warehouse query parameter must not be repeated"));
        }
        if value.is_empty() {
            return Err(s3_error!(InvalidRequest, "warehouse query parameter must not be empty"));
        }
        warehouse = Some(value.into_owned());
    }
    if let Some(name) = warehouse.as_deref() {
        crate::admin::storage_api::bucket::utils::check_valid_bucket_name_strict(name)
            .map_err(|_| s3_error!(InvalidArgument, "invalid warehouse bucket name"))?;
    }
    Ok(warehouse)
}

fn rest_purge_requested_from_query(uri: &http::Uri) -> S3Result<bool> {
    table_catalog_boolean_query(uri, "purgeRequested")
}

fn table_bucket_cleanup_requested_from_query(uri: &http::Uri) -> S3Result<bool> {
    table_catalog_boolean_query(uri, "cleanup")
}

fn table_catalog_boolean_query(uri: &http::Uri, parameter: &str) -> S3Result<bool> {
    let mut requested = None;
    if let Some(query) = uri.query() {
        for (key, value) in url::form_urlencoded::parse(query.as_bytes()) {
            if key != parameter {
                continue;
            }
            if requested.is_some() {
                return Err(iceberg_rest_error(
                    ICEBERG_ERROR_BAD_REQUEST,
                    StatusCode::BAD_REQUEST,
                    format!("{parameter} query parameter must not be repeated"),
                ));
            }
            let value = if value.eq_ignore_ascii_case("true") {
                true
            } else if value.eq_ignore_ascii_case("false") {
                false
            } else {
                return Err(iceberg_rest_error(
                    ICEBERG_ERROR_BAD_REQUEST,
                    StatusCode::BAD_REQUEST,
                    format!("{parameter} query parameter must be true or false"),
                ));
            };
            requested = Some(value);
        }
    }
    Ok(requested.unwrap_or(false))
}

fn rest_table_snapshot_selection_from_query(uri: &http::Uri) -> S3Result<RestTableSnapshotSelection> {
    let mut selection = None;
    if let Some(query) = uri.query() {
        for (key, value) in url::form_urlencoded::parse(query.as_bytes()) {
            if key != "snapshots" {
                continue;
            }
            if selection.is_some() {
                return Err(iceberg_rest_error(
                    ICEBERG_ERROR_BAD_REQUEST,
                    StatusCode::BAD_REQUEST,
                    "snapshots query parameter must not be repeated",
                ));
            }
            selection = Some(match value.as_ref() {
                "all" => RestTableSnapshotSelection::All,
                "refs" => RestTableSnapshotSelection::Refs,
                _ => {
                    return Err(iceberg_rest_error(
                        ICEBERG_ERROR_BAD_REQUEST,
                        StatusCode::BAD_REQUEST,
                        "snapshots query parameter must be all or refs",
                    ));
                }
            });
        }
    }
    Ok(selection.unwrap_or(RestTableSnapshotSelection::All))
}

fn apply_rest_table_snapshot_selection(metadata: &mut serde_json::Value, selection: RestTableSnapshotSelection) {
    if selection == RestTableSnapshotSelection::All {
        return;
    }
    let mut referenced_snapshot_ids = metadata
        .get("refs")
        .and_then(serde_json::Value::as_object)
        .into_iter()
        .flat_map(|refs| refs.values())
        .filter_map(|reference| reference.get("snapshot-id").and_then(serde_json::Value::as_i64))
        .collect::<BTreeSet<_>>();
    if let Some(current_snapshot_id) = metadata
        .get("current-snapshot-id")
        .and_then(serde_json::Value::as_i64)
        .filter(|snapshot_id| *snapshot_id != -1)
    {
        referenced_snapshot_ids.insert(current_snapshot_id);
    }
    if let Some(snapshots) = metadata.get_mut("snapshots").and_then(serde_json::Value::as_array_mut) {
        snapshots.retain(|snapshot| {
            snapshot
                .get("snapshot-id")
                .and_then(serde_json::Value::as_i64)
                .is_some_and(|snapshot_id| referenced_snapshot_ids.contains(&snapshot_id))
        });
    }
}

fn rest_pagination_from_query(uri: &http::Uri, context: RestPageContext<'_>) -> S3Result<RestPagination> {
    let mut page_token = None;
    let mut page_token_seen = false;
    let mut page_size = None;

    if let Some(query) = uri.query() {
        for (key, value) in url::form_urlencoded::parse(query.as_bytes()) {
            match key.as_ref() {
                REST_PAGE_TOKEN_QUERY_PARAMETER => {
                    if page_token_seen {
                        return Err(iceberg_rest_error(
                            ICEBERG_ERROR_BAD_REQUEST,
                            StatusCode::BAD_REQUEST,
                            "pageToken query parameter must not be repeated",
                        ));
                    }
                    page_token_seen = true;
                    page_token = Some(value.into_owned());
                }
                REST_PAGE_SIZE_QUERY_PARAMETER => {
                    if page_size.is_some() {
                        return Err(iceberg_rest_error(
                            ICEBERG_ERROR_BAD_REQUEST,
                            StatusCode::BAD_REQUEST,
                            "pageSize query parameter must not be repeated",
                        ));
                    }
                    let value = value.parse::<usize>().map_err(|_| {
                        iceberg_rest_error(
                            ICEBERG_ERROR_BAD_REQUEST,
                            StatusCode::BAD_REQUEST,
                            "pageSize query parameter must be a positive integer",
                        )
                    })?;
                    if value == 0 {
                        return Err(iceberg_rest_error(
                            ICEBERG_ERROR_BAD_REQUEST,
                            StatusCode::BAD_REQUEST,
                            "pageSize query parameter must be greater than zero",
                        ));
                    }
                    page_size = Some(value.min(REST_MAX_PAGE_SIZE));
                }
                _ => {}
            }
        }
    }

    if !page_token_seen && page_size.is_none() {
        return Ok(RestPagination::Unpaginated);
    }

    let context = rest_page_context_fingerprint(context);
    let cursor = match page_token.as_deref() {
        None | Some("") => None,
        Some(encoded) => Some(decode_rest_page_token(encoded, &context)?),
    };
    let limit = NonZeroUsize::new(page_size.unwrap_or(REST_DEFAULT_PAGE_SIZE)).ok_or_else(|| {
        iceberg_rest_error(
            ICEBERG_ERROR_REST,
            StatusCode::INTERNAL_SERVER_ERROR,
            "REST page size must be greater than zero",
        )
    })?;
    Ok(RestPagination::Paginated { cursor, limit, context })
}

fn rest_page_context_fingerprint(context: RestPageContext<'_>) -> String {
    let mut data =
        Vec::with_capacity(context.resource.len() + context.warehouse.len() + context.namespace.map_or(0, str::len) + 2);
    data.extend_from_slice(context.resource.as_bytes());
    data.push(0);
    data.extend_from_slice(context.warehouse.as_bytes());
    data.push(0);
    if let Some(namespace) = context.namespace {
        data.extend_from_slice(namespace.as_bytes());
    }
    hex_sha256(&data, str::to_string)
}

fn decode_rest_page_token(encoded: &str, expected_context: &str) -> S3Result<String> {
    if encoded.len() > REST_PAGE_TOKEN_MAX_LENGTH {
        return Err(iceberg_rest_error(
            ICEBERG_ERROR_BAD_REQUEST,
            StatusCode::BAD_REQUEST,
            "pageToken query parameter is too large",
        ));
    }
    let data = base64_decode_url_safe_no_pad(encoded.as_bytes()).map_err(|_| {
        iceberg_rest_error(
            ICEBERG_ERROR_BAD_REQUEST,
            StatusCode::BAD_REQUEST,
            "pageToken query parameter is malformed",
        )
    })?;
    let token = serde_json::from_slice::<RestPageToken>(&data).map_err(|_| {
        iceberg_rest_error(
            ICEBERG_ERROR_BAD_REQUEST,
            StatusCode::BAD_REQUEST,
            "pageToken query parameter is malformed",
        )
    })?;
    if token.version != REST_PAGE_TOKEN_VERSION || token.context != expected_context || token.cursor.is_empty() {
        return Err(iceberg_rest_error(
            ICEBERG_ERROR_BAD_REQUEST,
            StatusCode::BAD_REQUEST,
            "pageToken query parameter does not match this list operation",
        ));
    }
    Ok(token.cursor)
}

fn encode_rest_page_token(cursor: &str, context: &str) -> S3Result<String> {
    let token = RestPageToken {
        version: REST_PAGE_TOKEN_VERSION,
        context: context.to_string(),
        cursor: cursor.to_string(),
    };
    let data = serde_json::to_vec(&token).map_err(|err| {
        iceberg_rest_error(
            ICEBERG_ERROR_REST,
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("failed to serialize REST page token: {err}"),
        )
    })?;
    let encoded = base64_encode_url_safe_no_pad(&data);
    if encoded.len() > REST_PAGE_TOKEN_MAX_LENGTH {
        return Err(iceberg_rest_error(
            ICEBERG_ERROR_REST,
            StatusCode::INTERNAL_SERVER_ERROR,
            "REST page token exceeds the supported size",
        ));
    }
    Ok(encoded)
}

fn namespace_from_params(params: &Params<'_, '_>) -> S3Result<crate::table_catalog::Namespace> {
    let namespace = params.get("namespace").unwrap_or("");
    namespace_from_path_value(namespace)
}

fn namespace_from_path_value(value: &str) -> S3Result<crate::table_catalog::Namespace> {
    let legacy_dotted = value.contains('.')
        && !value.contains(REST_NAMESPACE_SEPARATOR)
        && !value.contains(REST_NAMESPACE_SEPARATOR_URL_ENCODED)
        && !value.contains("%1f");
    // RUSTFS_COMPAT_TODO(table-catalog-dotted-namespace): Remove after the minimum supported release
    // advertises %1F; until then, keep dotted paths for clients using the legacy namespace contract.
    let segments = if legacy_dotted {
        value
            .split('.')
            .map(|segment| {
                percent_decode_str(segment)
                    .decode_utf8()
                    .map(|decoded| decoded.into_owned())
                    .map_err(|_| s3_error!(InvalidRequest, "namespace path must be valid UTF-8"))
            })
            .collect::<S3Result<Vec<_>>>()?
    } else {
        let decoded = percent_decode_str(value)
            .decode_utf8()
            .map_err(|_| s3_error!(InvalidRequest, "namespace path must be valid UTF-8"))?;
        decoded.split(REST_NAMESPACE_SEPARATOR).map(str::to_string).collect()
    };
    crate::table_catalog::Namespace::from_segments(segments)
        .map_err(|err| s3_error!(InvalidRequest, "invalid namespace: {}", err))
}

fn rest_namespace_parent_from_query(uri: &http::Uri) -> S3Result<Option<crate::table_catalog::Namespace>> {
    let mut parent = None;
    let mut parent_seen = false;
    if let Some(query) = uri.query() {
        for (key, value) in url::form_urlencoded::parse(query.as_bytes()) {
            if key != "parent" {
                continue;
            }
            if parent_seen {
                return Err(iceberg_rest_error(
                    ICEBERG_ERROR_BAD_REQUEST,
                    StatusCode::BAD_REQUEST,
                    "parent query parameter must not be repeated",
                ));
            }
            parent_seen = true;
            if !value.is_empty() {
                parent = Some(
                    crate::table_catalog::Namespace::from_segments(
                        value.split(REST_NAMESPACE_SEPARATOR).map(str::to_string).collect(),
                    )
                    .map_err(|err| {
                        iceberg_rest_error(
                            ICEBERG_ERROR_BAD_REQUEST,
                            StatusCode::BAD_REQUEST,
                            format!("invalid parent namespace: {err}"),
                        )
                    })?,
                );
            }
        }
    }
    Ok(parent)
}

fn table_name_from_params(params: &Params<'_, '_>) -> S3Result<String> {
    let table = params.get("table").unwrap_or("");
    crate::table_catalog::IdentifierSegment::parse(table.to_string())
        .map_err(|err| s3_error!(InvalidRequest, "invalid table name: {}", err))?;
    Ok(table.to_string())
}

fn view_name_from_params(params: &Params<'_, '_>) -> S3Result<String> {
    let view = params.get("view").unwrap_or("");
    crate::table_catalog::IdentifierSegment::parse(view.to_string())
        .map_err(|err| s3_error!(InvalidRequest, "invalid view name: {}", err))?;
    Ok(view.to_string())
}

fn ref_name_from_params(params: &Params<'_, '_>) -> S3Result<String> {
    let ref_name = params.get("ref").unwrap_or("");
    crate::table_catalog::IdentifierSegment::parse(ref_name.to_string())
        .map_err(|err| s3_error!(InvalidRequest, "invalid ref name: {}", err))?;
    Ok(ref_name.to_string())
}

fn job_id_from_params(params: &Params<'_, '_>) -> S3Result<String> {
    let job = params.get("job").unwrap_or("");
    if job.is_empty() {
        return Err(s3_error!(InvalidRequest, "maintenance job id is required"));
    }
    Ok(job.to_string())
}

type EcStoreObjectTableCatalogStore =
    crate::table_catalog::ObjectTableCatalogStore<crate::table_catalog::EcStoreTableCatalogObjectBackend<ECStore>>;

fn table_catalog_store_from_backend(
    backend: crate::table_catalog::EcStoreTableCatalogObjectBackend<ECStore>,
) -> S3Result<crate::table_catalog::EcStoreTableCatalogStore<ECStore>> {
    crate::table_catalog::ConfiguredTableCatalogStore::from_env(backend).map_err(catalog_store_error)
}

// Request-scoped catalog state for handlers on the owned admin request
// boundary; each helper resolves the injected server slot or the ambient
// process context.
fn table_catalog_backend_from_envelope(
    envelope: &RequestEnvelope,
) -> S3Result<crate::table_catalog::EcStoreTableCatalogObjectBackend<ECStore>> {
    let context = runtime_sources::app_context_from_envelope(envelope)
        .ok_or_else(|| table_catalog_internal_error("request application context is not initialized"))?;
    Ok(crate::table_catalog::EcStoreTableCatalogObjectBackend::new_with_registration_cache(
        context.object_store(),
        context.table_catalog_registration_cache(),
    ))
}

fn table_catalog_store_from_envelope(
    envelope: &RequestEnvelope,
) -> S3Result<crate::table_catalog::EcStoreTableCatalogStore<ECStore>> {
    table_catalog_store_from_backend(table_catalog_backend_from_envelope(envelope)?)
}

fn table_catalog_object_store_from_envelope(envelope: &RequestEnvelope) -> S3Result<EcStoreObjectTableCatalogStore> {
    crate::table_catalog::TableCatalogBackingMode::from_env().map_err(catalog_store_error)?;
    Ok(crate::table_catalog::ObjectTableCatalogStore::new(table_catalog_backend_from_envelope(
        envelope,
    )?))
}

fn table_bucket_enabled_from_envelope<'a>(envelope: &'a RequestEnvelope, bucket: &'a str) -> BoxFuture<'a, S3Result<bool>> {
    Box::pin(async move {
        let store = runtime_sources::object_store_from_envelope(envelope)
            .ok_or_else(|| table_catalog_internal_error("request object store is not initialized"))?;
        store
            .table_bucket_enabled(bucket)
            .await
            .map_err(|err| s3_error!(InvalidRequest, "failed to load table bucket metadata for {bucket}: {}", err))
    })
}

fn ensure_table_bucket_enabled_from_envelope<'a>(envelope: &'a RequestEnvelope, bucket: &'a str) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        if table_bucket_enabled_from_envelope(envelope, bucket).await? {
            return Ok(());
        }
        Err(s3_error!(InvalidRequest, "bucket {bucket} is not table-enabled"))
    })
}

fn table_bucket_entry_from_metadata_marker(bucket: &str) -> crate::table_catalog::TableBucketEntry {
    crate::table_catalog::TableBucketEntry {
        vector_bucket_binding: None,
        version: crate::table_catalog::TABLE_CATALOG_ENTRY_VERSION,
        table_bucket: bucket.to_string(),
        catalog_type: crate::table_catalog::TABLE_BUCKET_CATALOG_TYPE.to_string(),
        warehouse_root: format!("s3://{bucket}/"),
        state: crate::table_catalog::TableCatalogEntryState::Active,
        properties: BTreeMap::new(),
        active_rename_id: None,
        created_at: None,
        updated_at: None,
    }
}

fn enable_table_bucket_marker<'a>(store: &'a ECStore, bucket: &'a str) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        let marker = crate::table_catalog::table_bucket_marker_json()
            .map_err(|err| s3_error!(InternalError, "failed to serialize table bucket marker: {}", err))?;
        store
            .update_bucket_metadata_config(bucket, crate::table_catalog::TABLE_BUCKET_MARKER_CONFIG, marker)
            .await
            .map(|_| ())
            .map_err(|err| s3_error!(InvalidRequest, "failed to enable table bucket {bucket}: {}", err))
    })
}

fn ensure_table_bucket_entry<'a, S>(store: &'a S, bucket: &'a str, table_bucket_enabled: bool) -> BoxFuture<'a, S3Result<()>>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
{
    Box::pin(async move {
        if !table_bucket_enabled {
            return Err(s3_error!(InvalidRequest, "bucket {bucket} is not table-enabled"));
        }
        if let Some(entry) = store.get_table_bucket(bucket).await.map_err(catalog_store_error)? {
            return if entry.state == crate::table_catalog::TableCatalogEntryState::Active {
                Ok(())
            } else {
                Err(catalog_store_error(crate::table_catalog::TableCatalogStoreError::NotFound(format!(
                    "table bucket {bucket}"
                ))))
            };
        }
        store
            .ensure_table_bucket(table_bucket_entry_from_metadata_marker(bucket))
            .await
            .map_err(catalog_store_error)
    })
}

/// A create's initial metadata file sits under a root no table owns until its
/// entry is published, and its name embeds this request's fresh table id, so
/// nothing else can reference it. When registration fails before any catalog
/// write may have begun, remove it; the publication fence is already released,
/// and a failure here (or a crash before this point) leaves a small orphan.
fn remove_unpublished_initial_metadata<'a>(
    metadata_backend: &'a impl crate::table_catalog::TableCatalogObjectBackend,
    bucket: &'a str,
    metadata_location: &'a str,
) -> BoxFuture<'a, ()> {
    Box::pin(async move {
        if crate::table_catalog::TableCommitPublication::preparation_budget(metadata_backend).mutation_started() {
            return;
        }
        let _ = metadata_backend.delete_object(bucket, metadata_location).await;
    })
}

/// Recheck the bucket registered before the publication lock. A missing entry
/// here can indicate retirement while queued; do not recreate it under the fence.
fn require_table_bucket_for_publication<'a, S>(
    store: &'a S,
    bucket: &'a str,
    publication: &'a (dyn crate::table_catalog::TableCommitPublication + Sync),
) -> BoxFuture<'a, S3Result<()>>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
{
    Box::pin(async move {
        let entry = publication
            .preparation_budget()
            .read(publication, store.get_table_bucket(bucket))
            .await
            .map_err(catalog_store_error)?;
        if entry.is_some_and(|entry| entry.state == crate::table_catalog::TableCatalogEntryState::Active) {
            return Ok(());
        }
        Err(catalog_store_error(crate::table_catalog::TableCatalogStoreError::NotFound(format!(
            "table bucket {bucket}"
        ))))
    })
}

fn table_bucket_response<'a, S>(store: &'a S, bucket: &'a str, enabled: bool) -> BoxFuture<'a, S3Result<TableBucketResponse>>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
{
    Box::pin(async move {
        let entry = store.get_table_bucket(bucket).await.map_err(catalog_store_error)?;
        let (catalog_type, warehouse_location, properties, catalog_entry_present) = match entry {
            Some(entry) => (entry.catalog_type, entry.warehouse_root, entry.properties, true),
            None => (
                crate::table_catalog::TABLE_BUCKET_CATALOG_TYPE.to_string(),
                format!("s3://{bucket}/"),
                BTreeMap::new(),
                false,
            ),
        };

        Ok(TableBucketResponse {
            disable_supported: true,
            table_bucket: bucket.to_string(),
            enabled,
            catalog_type,
            warehouse: bucket.to_string(),
            warehouse_location: warehouse_location.clone(),
            catalog_uri: format!("{TABLE_CATALOG_PREFIX}/{bucket}"),
            compat_catalog_uri: format!("{TABLE_CATALOG_COMPAT_PREFIX}/{bucket}"),
            credential_vending: CREDENTIAL_VENDING_UNSUPPORTED,
            credential_scope: CREDENTIAL_SCOPE_WAREHOUSE_PREFIX,
            credential_scope_prefix: warehouse_location,
            catalog_entry_present,
            properties,
        })
    })
}

fn enable_table_bucket_response<'a, S>(
    store: &'a S,
    publication: &'a impl crate::table_catalog::TableCatalogObjectBackend,
    object_store: &'a ECStore,
    bucket: &'a str,
) -> BoxFuture<'a, S3Result<TableBucketResponse>>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
{
    Box::pin(async move {
        crate::table_catalog::TableCommitPublication::begin_table_bucket(publication, bucket)
            .await
            .map_err(catalog_store_error)?;
        if !crate::table_catalog::TableCommitPublication::holds_table_bucket(publication, bucket) {
            return Err(s3_error!(InternalError, "table bucket enablement requires a publication fence"));
        }
        let _publication_completion = crate::table_catalog::TableCommitPublicationCompletion::new(publication);
        enable_table_bucket_marker(object_store, bucket).await?;
        if let Some(mut entry) = store.get_table_bucket(bucket).await.map_err(catalog_store_error)?
            && entry.state == crate::table_catalog::TableCatalogEntryState::Deleted
        {
            entry.state = crate::table_catalog::TableCatalogEntryState::Active;
            store.put_table_bucket(entry).await.map_err(catalog_store_error)?;
        }
        ensure_table_bucket_entry(store, bucket, true).await?;
        table_bucket_response(store, bucket, true).await
    })
}

fn cleanup_empty_table_bucket_response<'a, B>(
    store: &'a crate::table_catalog::ConfiguredTableCatalogStore<B>,
    publication: &'a TableCommitObjectBackend<B>,
    object_store: &'a ECStore,
    bucket: &'a str,
) -> BoxFuture<'a, S3Result<TableBucketResponse>>
where
    B: crate::table_catalog::TableCatalogObjectBackend,
{
    Box::pin(async move {
        if !publication.publication_fence_fleet_confirmed {
            return Err(catalog_store_error(crate::table_catalog::TableCatalogStoreError::Conflict(
                "empty table bucket cleanup requires publication fences on every cluster node".to_string(),
            )));
        }
        crate::table_catalog::TableCommitPublication::begin_table_bucket(publication, bucket)
            .await
            .map_err(catalog_store_error)?;
        let _publication_completion = crate::table_catalog::TableCommitPublicationCompletion::new(publication);
        let incarnation = object_store
            .bucket_incarnation_id_from_disk(bucket)
            .await
            .map_err(|err| ApiError::other(format!("failed to read table bucket identity: {err}")))?;
        let prepared = store
            .prepare_empty_table_bucket_cleanup(table_bucket_entry_from_metadata_marker(bucket), publication)
            .await
            .map_err(catalog_store_error);
        let mut cleanup = publication.finish(prepared).await?;
        for object in cleanup.metadata_objects() {
            if let Err(err) = publication.authorize(bucket, object, S3Action::DeleteObjectAction).await {
                return publication.finish(Err(catalog_store_error(err))).await;
            }
        }
        store
            .execute_empty_table_bucket_cleanup(&mut cleanup, incarnation)
            .await
            .map_err(catalog_store_error)?;
        let fence = cleanup.mutation_fence();
        object_store
            .update_bucket_metadata_config_for_incarnation_validated(
                bucket,
                crate::table_catalog::TABLE_BUCKET_MARKER_CONFIG,
                Vec::new(),
                incarnation,
                || {
                    fence
                        .ensure_held()
                        .map_err(|err| crate::admin::storage_api::error::StorageError::other(err.to_string()))
                },
            )
            .await
            .map_err(|err| ApiError::other(format!("failed to disable table bucket: {err}")))?;
        drop(cleanup);
        table_bucket_response(store, bucket, false).await
    })
}

pub(super) fn best_effort_purge_rest_idempotency_receipts<'a, S>(store: &'a S, table_bucket: &'a str) -> BoxFuture<'a, ()>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
{
    Box::pin(async move {
        if let Err(err) = store.purge_rest_idempotency_receipts(table_bucket).await {
            tracing::warn!(
                table_bucket = %table_bucket,
                error = %err,
                "failed to purge REST idempotency receipts after table bucket retirement"
            );
        }
    })
}

fn disable_table_bucket_response<'a, S, B>(
    store: &'a S,
    publication: &'a TableCommitObjectBackend<B>,
    object_store: &'a ECStore,
    bucket: &'a str,
) -> BoxFuture<'a, S3Result<TableBucketResponse>>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
    B: crate::table_catalog::TableCatalogObjectBackend,
{
    disable_table_bucket_entry(store, publication, object_store, bucket, true)
}

/// Keeps the table-bucket publication fence alive after the catalog entry is
/// retired, so a delete cannot race an enable or a new publication between
/// retirement and the physical bucket removal.
pub(crate) struct TableBucketDeleteFence<'a> {
    _completion: crate::table_catalog::TableCommitPublicationCompletion<'a>,
}

/// Begin the publication fence a table-bucket delete holds until the bucket is
/// physically gone.
pub(crate) async fn begin_table_bucket_delete_fence<'a, B>(
    publication: &'a TableCommitObjectBackend<B>,
    bucket: &str,
) -> S3Result<TableBucketDeleteFence<'a>>
where
    B: crate::table_catalog::TableCatalogObjectBackend,
{
    crate::table_catalog::TableCommitPublication::begin_table_bucket(publication, bucket)
        .await
        .map_err(catalog_store_error)?;
    let completion = crate::table_catalog::TableCommitPublicationCompletion::new(publication);
    if !crate::table_catalog::TableCommitPublication::holds_table_bucket(publication, bucket) {
        return Err(ApiError::other("table bucket disablement requires a publication fence").into());
    }
    Ok(TableBucketDeleteFence { _completion: completion })
}

/// Retire the catalog entry for a table-bucket delete without clearing the
/// marker: the marker keeps table data-plane authorization active until the
/// physical delete removes it together with the bucket. The caller must hold
/// the fence from [`begin_table_bucket_delete_fence`] across the delete.
pub(crate) fn retire_table_bucket_entry_for_delete<'a, S, B>(
    store: &'a S,
    publication: &'a TableCommitObjectBackend<B>,
    object_store: &'a ECStore,
    bucket: &'a str,
) -> BoxFuture<'a, S3Result<()>>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
    B: crate::table_catalog::TableCatalogObjectBackend,
{
    retire_table_bucket_entry_locked(store, publication, object_store, bucket, false)
}

fn disable_table_bucket_entry<'a, S, B>(
    store: &'a S,
    publication: &'a TableCommitObjectBackend<B>,
    object_store: &'a ECStore,
    bucket: &'a str,
    clear_marker: bool,
) -> BoxFuture<'a, S3Result<TableBucketResponse>>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
    B: crate::table_catalog::TableCatalogObjectBackend,
{
    Box::pin(async move {
        let _delete_fence = begin_table_bucket_delete_fence(publication, bucket).await?;
        retire_table_bucket_entry_locked(store, publication, object_store, bucket, clear_marker).await?;
        table_bucket_response(store, bucket, false).await
    })
}

/// Retire the catalog entry while the caller holds the publication fence.
fn retire_table_bucket_entry_locked<'a, S, B>(
    store: &'a S,
    publication: &'a TableCommitObjectBackend<B>,
    object_store: &'a ECStore,
    bucket: &'a str,
    clear_marker: bool,
) -> BoxFuture<'a, S3Result<()>>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
    B: crate::table_catalog::TableCatalogObjectBackend,
{
    Box::pin(async move {
        if !crate::table_catalog::TableCommitPublication::holds_table_bucket(publication, bucket) {
            return Err(ApiError::other("table bucket disablement requires a publication fence").into());
        }
        // Staged metadata can exist without a registered table. Keep its protection
        // until it has been explicitly cleaned up by the catalog operator.
        let reserved = publication
            .backend
            .list_objects_page(
                bucket,
                &format!("{}/", crate::table_catalog::TABLE_RESERVED_PREFIX),
                None,
                NonZeroUsize::MIN,
            )
            .await
            .map_err(catalog_store_error)?;
        if !reserved.objects.is_empty() || reserved.is_truncated {
            return Err(catalog_store_error(crate::table_catalog::TableCatalogStoreError::Conflict(
                "table bucket contains reserved metadata; catalog disablement requires an empty catalog".to_string(),
            )));
        }
        store
            .retire_empty_table_bucket(table_bucket_entry_from_metadata_marker(bucket))
            .await
            .map_err(catalog_store_error)?;
        if !crate::table_catalog::TableCommitPublication::holds_table_bucket(publication, bucket) {
            return Err(ApiError {
                message: "table bucket publication fence was lost".to_string(),
                ..ApiError::service_unavailable()
            }
            .into());
        }
        // Persist the inactive entry before clearing the marker. A failed metadata
        // update leaves S3 protections enabled and can be retried without deleting data.
        // A delete keeps the marker until the bucket is physically gone.
        if clear_marker {
            object_store
                .update_bucket_metadata_config_validated(
                    bucket,
                    crate::table_catalog::TABLE_BUCKET_MARKER_CONFIG,
                    Vec::new(),
                    || {
                        if crate::table_catalog::TableCommitPublication::holds_table_bucket(publication, bucket) {
                            Ok(())
                        } else {
                            Err(crate::admin::storage_api::error::StorageError::other(
                                "table bucket publication fence was lost",
                            ))
                        }
                    },
                )
                .await
                .map_err(|err| ApiError::other(format!("failed to disable table bucket: {err}")))?;
        }
        Ok(())
    })
}

fn namespace_segments(namespace: &crate::table_catalog::Namespace) -> Vec<String> {
    namespace
        .segments()
        .iter()
        .map(|segment| segment.as_str().to_string())
        .collect()
}

fn validate_rest_commit_identifier(
    identifier: Option<&RestTableIdentifier>,
    namespace: &crate::table_catalog::Namespace,
    name: &str,
) -> S3Result<()> {
    if let Some(identifier) = identifier
        && (identifier.namespace != namespace_segments(namespace) || identifier.name != name)
    {
        return Err(iceberg_rest_error(
            ICEBERG_ERROR_BAD_REQUEST,
            StatusCode::BAD_REQUEST,
            "request identifier must match the resource URL",
        ));
    }
    Ok(())
}

fn namespace_from_segments(segments: &[String]) -> S3Result<crate::table_catalog::Namespace> {
    crate::table_catalog::Namespace::from_segments(segments.to_vec())
        .map_err(|err| s3_error!(InvalidRequest, "invalid namespace: {}", err))
}

fn namespace_response_from_entry(entry: crate::table_catalog::NamespaceEntry) -> S3Result<RestNamespaceResponse> {
    let namespace = crate::table_catalog::Namespace::parse(&entry.namespace)
        .map_err(|err| s3_error!(InternalError, "persisted namespace entry is invalid: {}", err))?;
    Ok(RestNamespaceResponse {
        namespace: namespace_segments(&namespace),
        properties: entry.properties,
    })
}

fn list_tables_response_from_entries(
    entries: Vec<crate::table_catalog::TableEntry>,
    next_page_token: Option<String>,
) -> S3Result<RestListTablesResponse> {
    let identifiers = entries
        .into_iter()
        .map(|entry| {
            let namespace = crate::table_catalog::Namespace::parse(&entry.namespace)
                .map_err(|err| s3_error!(InternalError, "persisted table entry namespace is invalid: {}", err))?;
            Ok(RestTableIdentifier {
                namespace: namespace_segments(&namespace),
                name: entry.table,
            })
        })
        .collect::<S3Result<Vec<_>>>()?;
    Ok(RestListTablesResponse {
        identifiers,
        next_page_token,
    })
}

fn list_views_response_from_entries(
    entries: Vec<crate::table_catalog::ViewEntry>,
    next_page_token: Option<String>,
) -> S3Result<RestListViewsResponse> {
    let identifiers = entries
        .into_iter()
        .map(|entry| {
            let namespace = crate::table_catalog::Namespace::parse(&entry.namespace)
                .map_err(|err| s3_error!(InternalError, "persisted view entry namespace is invalid: {}", err))?;
            Ok(RestTableIdentifier {
                namespace: namespace_segments(&namespace),
                name: entry.view,
            })
        })
        .collect::<S3Result<Vec<_>>>()?;
    Ok(RestListViewsResponse {
        identifiers,
        next_page_token,
    })
}

fn table_credential_vending_enabled() -> bool {
    std::env::var(ENV_TABLE_CATALOG_CREDENTIAL_VENDING)
        .ok()
        .map(|value| matches!(value.to_ascii_lowercase().as_str(), "1" | "true" | "on" | "enabled"))
        .unwrap_or(false)
}

fn table_credential_ttl_seconds() -> i64 {
    std::env::var(ENV_TABLE_CATALOG_CREDENTIAL_TTL_SECONDS)
        .ok()
        .and_then(|value| value.parse::<i64>().ok())
        .map(|seconds| seconds.clamp(MIN_TABLE_CATALOG_CREDENTIAL_TTL_SECONDS, MAX_TABLE_CATALOG_CREDENTIAL_TTL_SECONDS))
        .unwrap_or(DEFAULT_TABLE_CATALOG_CREDENTIAL_TTL_SECONDS)
}

fn table_credential_scope(
    entry: &crate::table_catalog::TableEntry,
    metadata: &serde_json::Value,
) -> S3Result<TableCredentialScope> {
    let location = entry
        .warehouse_location
        .strip_prefix("s3://")
        .ok_or_else(|| s3_error!(InvalidRequest, "table warehouse location must be an s3 URI"))?;
    let (bucket, object_prefix) = location
        .split_once('/')
        .ok_or_else(|| s3_error!(InvalidRequest, "table warehouse location must include an object prefix"))?;
    if bucket != entry.table_bucket {
        return Err(s3_error!(InvalidRequest, "table warehouse location must be inside the table bucket"));
    }
    let object_prefix = normalize_table_credential_object_prefix(object_prefix)?;
    validate_persisted_table_metadata_location(entry, &entry.metadata_location)?;
    // Rename preserves the metadata pointer; ownership follows its UUID and warehouse, not its old path identifier.
    validate_persisted_table_metadata(entry, metadata, true)?;
    let metadata_object =
        crate::table_catalog::table_catalog_object_key_from_location(&entry.table_bucket, &entry.metadata_location)
            .ok_or_else(|| persisted_metadata_error("table"))?;
    crate::table_catalog::Namespace::parse(&entry.namespace).map_err(|_| persisted_metadata_error("table"))?;
    crate::table_catalog::IdentifierSegment::parse(entry.table.clone()).map_err(|_| persisted_metadata_error("table"))?;
    let metadata_scope_prefix = table_metadata_location_for_client(&entry.table_bucket, &entry.metadata_location);
    Ok(TableCredentialScope {
        warehouse_scope_prefix: format!("s3://{bucket}/{object_prefix}"),
        warehouse_object_prefix: object_prefix,
        metadata_scope_prefix,
        metadata_object,
    })
}

fn normalize_table_credential_object_prefix(object_prefix: &str) -> S3Result<String> {
    let object_prefix = object_prefix.strip_suffix('/').unwrap_or(object_prefix);
    if object_prefix.is_empty() {
        return Err(s3_error!(InvalidRequest, "table credential scope prefix is empty"));
    }
    if crate::table_catalog::is_reserved_table_object_key(object_prefix) {
        return Err(S3Error::from(ApiError::invalid_request(
            "table credential scope overlaps the reserved table catalog prefix",
        )));
    }
    if object_prefix.contains('\\') {
        return Err(s3_error!(
            InvalidRequest,
            "table credential scope prefix contains an invalid path separator"
        ));
    }
    if object_prefix
        .split('/')
        .any(|segment| segment.is_empty() || segment == "." || segment == "..")
    {
        return Err(s3_error!(
            InvalidRequest,
            "table credential scope prefix contains an invalid path segment"
        ));
    }

    let mut normalized = object_prefix.to_string();
    normalized.push('/');
    Ok(normalized)
}

fn table_credential_catalog_resource(entry: &crate::table_catalog::TableEntry) -> S3Result<String> {
    let namespace = crate::table_catalog::Namespace::parse(&entry.namespace)
        .map_err(|err| s3_error!(InvalidRequest, "invalid table credential namespace: {}", err))?;
    let table = crate::table_catalog::IdentifierSegment::parse(&entry.table)
        .map_err(|err| s3_error!(InvalidRequest, "invalid table credential table name: {}", err))?;
    Ok(format!("namespaces/{}/tables/{}", namespace.storage_id(), table.as_str()))
}

fn table_credential_session_policy(
    entry: &crate::table_catalog::TableEntry,
    object_prefix: &str,
    metadata_object: &str,
) -> S3Result<Policy> {
    let bucket = &entry.table_bucket;
    let object_prefix = normalize_table_credential_object_prefix(object_prefix)?;
    validate_persisted_table_metadata_location(entry, metadata_object)?;
    let metadata_object = crate::table_catalog::table_catalog_object_key_from_location(bucket, metadata_object)
        .ok_or_else(|| persisted_metadata_error("table"))?;
    let catalog_resource = table_credential_catalog_resource(entry)?;
    let policy = serde_json::json!({
        "Version": "2012-10-17",
        "Statement": [
            {
                "Effect": "Allow",
                "Action": [
                    "s3:GetObject",
                    "s3:PutObject",
                    "s3:DeleteObject",
                    "s3:AbortMultipartUpload",
                    "s3:ListMultipartUploadParts"
                ],
                "Resource": [
                    format!("arn:aws:s3:::{bucket}/{object_prefix}*")
                ]
            },
            {
                "Effect": "Allow",
                "Action": [
                    "s3:GetObject"
                ],
                "Resource": [
                    format!("arn:aws:s3:::{bucket}/{metadata_object}")
                ]
            },
            {
                "Effect": "Allow",
                "Action": [
                    "s3:GetBucketLocation"
                ],
                "Resource": [
                    format!("arn:aws:s3:::{bucket}")
                ]
            },
            {
                "Effect": "Allow",
                "Action": [
                    "admin:GetTableMetadata",
                    "admin:SetTableMetadata"
                ],
                "Resource": [
                    format!("arn:aws:s3:::{bucket}/{catalog_resource}")
                ]
            }
        ]
    });
    let data = serde_json::to_vec(&policy)
        .map_err(|err| s3_error!(InternalError, "failed to serialize table credential policy: {}", err))?;
    Policy::parse_config(&data).map_err(|err| s3_error!(InvalidRequest, "invalid table credential policy: {}", err))
}

fn storage_credential_config(scope_prefix: &str, issued: &IssuedTableCredentials) -> BTreeMap<String, String> {
    let mut config = BTreeMap::new();
    config.insert(S3_ACCESS_KEY_ID_CONFIG_KEY.to_string(), issued.access_key_id.clone());
    config.insert(S3_SECRET_ACCESS_KEY_CONFIG_KEY.to_string(), issued.secret_access_key.clone());
    config.insert(S3_SESSION_TOKEN_CONFIG_KEY.to_string(), issued.session_token.clone());
    config.insert(CREDENTIAL_VENDING_CONFIG_KEY.to_string(), CREDENTIAL_VENDING_SUPPORTED.to_string());
    config.insert(CREDENTIAL_MODE_CONFIG_KEY.to_string(), CREDENTIAL_MODE_CATALOG_VENDED.to_string());
    config.insert(CREDENTIAL_SCOPE_CONFIG_KEY.to_string(), CREDENTIAL_SCOPE_TABLE_PREFIX.to_string());
    config.insert(CREDENTIAL_SCOPE_PREFIX_CONFIG_KEY.to_string(), scope_prefix.to_string());
    config.insert(
        CREDENTIAL_EXPIRATION_CONFIG_KEY.to_string(),
        issued.expiration.unix_timestamp().to_string(),
    );
    config
}

fn storage_credentials_from_issued(scope: TableCredentialScope, issued: IssuedTableCredentials) -> Vec<RestStorageCredential> {
    let warehouse_config = storage_credential_config(&scope.warehouse_scope_prefix, &issued);
    let metadata_config = storage_credential_config(&scope.metadata_scope_prefix, &issued);
    vec![
        RestStorageCredential {
            prefix: scope.warehouse_scope_prefix,
            config: warehouse_config,
        },
        RestStorageCredential {
            prefix: scope.metadata_scope_prefix,
            config: metadata_config,
        },
    ]
}

fn requests_vended_credentials(headers: &HeaderMap) -> bool {
    headers
        .get_all(ICEBERG_ACCESS_DELEGATION_HEADER)
        .iter()
        .flat_map(|value| value.as_bytes().split(|byte| *byte == b','))
        .map(|token| token.trim_ascii())
        .any(|token| token == ICEBERG_VENDED_CREDENTIALS_DELEGATION)
}

fn table_metadata_location_for_client(table_bucket: &str, metadata_location: &str) -> String {
    if crate::table_catalog::is_reserved_table_object_key(metadata_location) {
        format!("s3://{table_bucket}/{metadata_location}")
    } else {
        metadata_location.to_string()
    }
}

fn table_metadata_location_for_catalog(table_bucket: &str, metadata_location: &str) -> S3Result<String> {
    crate::table_catalog::table_catalog_object_key_from_location(table_bucket, metadata_location)
        .ok_or_else(|| s3_error!(InvalidRequest, "metadata location must be inside the table bucket"))
}

fn table_metadata_for_client(table_bucket: &str, mut metadata: serde_json::Value) -> serde_json::Value {
    if let Some(metadata_log) = metadata.get_mut("metadata-log").and_then(serde_json::Value::as_array_mut) {
        for entry in metadata_log {
            let Some(metadata_file) = entry.get_mut("metadata-file") else {
                continue;
            };
            let Some(metadata_location) = metadata_file.as_str() else {
                continue;
            };
            if crate::table_catalog::is_reserved_table_object_key(metadata_location) {
                *metadata_file = serde_json::Value::String(table_metadata_location_for_client(table_bucket, metadata_location));
            }
        }
    }

    metadata
}

fn load_table_response_from_entry(entry: crate::table_catalog::TableEntry, metadata: serde_json::Value) -> RestLoadTableResponse {
    let mut config = BTreeMap::new();
    let warehouse_location = entry.warehouse_location.clone();
    let metadata_location = table_metadata_location_for_client(&entry.table_bucket, &entry.metadata_location);
    let metadata = table_metadata_for_client(&entry.table_bucket, metadata);
    config.insert("warehouse-location".to_string(), warehouse_location.clone());
    config.insert(CREDENTIAL_VENDING_CONFIG_KEY.to_string(), CREDENTIAL_VENDING_UNSUPPORTED.to_string());
    config.insert(
        CREDENTIAL_VENDING_REASON_CONFIG_KEY.to_string(),
        CREDENTIAL_VENDING_UNSUPPORTED_REASON.to_string(),
    );
    config.insert(CREDENTIAL_SCOPE_CONFIG_KEY.to_string(), CREDENTIAL_SCOPE_TABLE_PREFIX.to_string());
    config.insert(CREDENTIAL_SCOPE_PREFIX_CONFIG_KEY.to_string(), warehouse_location);
    config.insert(CREDENTIAL_MODE_CONFIG_KEY.to_string(), CREDENTIAL_MODE_CLIENT_PROVIDED.to_string());

    RestLoadTableResponse {
        metadata_location,
        metadata,
        config,
        storage_credentials: Vec::new(),
    }
}

fn create_table_response_from_entry(
    entry: crate::table_catalog::TableEntry,
    metadata: serde_json::Value,
    staged: bool,
) -> RestCreateTableResponse {
    let RestLoadTableResponse {
        metadata_location,
        metadata,
        config,
        storage_credentials,
    } = load_table_response_from_entry(entry, metadata);
    RestCreateTableResponse {
        metadata_location: (!staged).then_some(metadata_location),
        metadata,
        config,
        storage_credentials,
    }
}

fn load_view_response_from_entry(entry: crate::table_catalog::ViewEntry, metadata: serde_json::Value) -> RestLoadViewResponse {
    let mut config = BTreeMap::new();
    let warehouse_location = entry.warehouse_location.clone();
    let metadata_location = table_metadata_location_for_client(&entry.table_bucket, &entry.metadata_location);
    let metadata = table_metadata_for_client(&entry.table_bucket, metadata);
    config.insert("warehouse-location".to_string(), warehouse_location.clone());
    config.insert(CREDENTIAL_SCOPE_CONFIG_KEY.to_string(), CREDENTIAL_SCOPE_TABLE_PREFIX.to_string());
    config.insert(CREDENTIAL_SCOPE_PREFIX_CONFIG_KEY.to_string(), warehouse_location);
    config.insert(CREDENTIAL_MODE_CONFIG_KEY.to_string(), CREDENTIAL_MODE_CLIENT_PROVIDED.to_string());

    RestLoadViewResponse {
        metadata_location,
        metadata,
        config,
    }
}

fn load_credentials_response_config(vending: &str, mode: &str, reason: Option<&str>) -> BTreeMap<String, String> {
    let mut config = BTreeMap::new();
    config.insert(CREDENTIAL_VENDING_CONFIG_KEY.to_string(), vending.to_string());
    config.insert(CREDENTIAL_MODE_CONFIG_KEY.to_string(), mode.to_string());
    if let Some(reason) = reason {
        config.insert(CREDENTIAL_VENDING_REASON_CONFIG_KEY.to_string(), reason.to_string());
    }
    config
}

fn client_provided_credentials_response(reason: &str) -> RestLoadCredentialsResponse {
    RestLoadCredentialsResponse {
        config: load_credentials_response_config(CREDENTIAL_VENDING_UNSUPPORTED, CREDENTIAL_MODE_CLIENT_PROVIDED, Some(reason)),
        storage_credentials: Vec::new(),
    }
}

fn add_table_credential_scope_config(config: &mut BTreeMap<String, String>, scope_prefix: &str) {
    config.insert(CREDENTIAL_SCOPE_CONFIG_KEY.to_string(), CREDENTIAL_SCOPE_TABLE_PREFIX.to_string());
    config.insert(CREDENTIAL_SCOPE_PREFIX_CONFIG_KEY.to_string(), scope_prefix.to_string());
}

fn load_credentials_response_from_entry<'a>(
    entry: &'a crate::table_catalog::TableEntry,
    metadata: &'a serde_json::Value,
    issuer: &'a dyn TableCredentialIssuer,
    principal: Option<&'a rustfs_credentials::Credentials>,
) -> BoxFuture<'a, S3Result<RestLoadCredentialsResponse>> {
    Box::pin(async move {
        if !issuer.enabled() {
            return Ok(client_provided_credentials_response(CREDENTIAL_VENDING_DISABLED_REASON));
        }
        let scope = table_credential_scope(entry, metadata)?;
        let request = TableCredentialIssueRequest {
            entry,
            principal,
            scope_prefix: scope.warehouse_scope_prefix.clone(),
            object_prefix: scope.warehouse_object_prefix.clone(),
            metadata_object: scope.metadata_object.clone(),
        };
        let scope_prefix = scope.warehouse_scope_prefix.clone();
        let storage_credentials = match issuer.issue_table_credentials(request).await? {
            Some(issued) => storage_credentials_from_issued(scope, issued),
            None => {
                let mut config = load_credentials_response_config(
                    CREDENTIAL_VENDING_UNSUPPORTED,
                    CREDENTIAL_MODE_CLIENT_PROVIDED,
                    Some(CREDENTIAL_VENDING_UNSUPPORTED_REASON),
                );
                add_table_credential_scope_config(&mut config, &scope_prefix);
                return Ok(RestLoadCredentialsResponse {
                    config,
                    storage_credentials: Vec::new(),
                });
            }
        };
        let mut config = load_credentials_response_config(CREDENTIAL_VENDING_SUPPORTED, CREDENTIAL_MODE_CATALOG_VENDED, None);
        add_table_credential_scope_config(&mut config, &scope_prefix);
        Ok(RestLoadCredentialsResponse {
            config,
            storage_credentials,
        })
    })
}

fn apply_credentials_to_load_table_response(
    mut response: RestLoadTableResponse,
    credential_response: RestLoadCredentialsResponse,
) -> RestLoadTableResponse {
    response.config.remove(CREDENTIAL_VENDING_CONFIG_KEY);
    response.config.remove(CREDENTIAL_VENDING_REASON_CONFIG_KEY);
    response.config.remove(CREDENTIAL_MODE_CONFIG_KEY);
    response.config.extend(credential_response.config);
    response.storage_credentials = credential_response.storage_credentials;
    response
}

fn enrich_load_table_response_with_credentials<'a>(
    response: RestLoadTableResponse,
    entry: &'a crate::table_catalog::TableEntry,
    issuer: &'a dyn TableCredentialIssuer,
    principal: Option<&'a rustfs_credentials::Credentials>,
) -> BoxFuture<'a, S3Result<RestLoadTableResponse>> {
    Box::pin(async move {
        let credential_response = load_credentials_response_from_entry(entry, &response.metadata, issuer, principal).await?;
        Ok(apply_credentials_to_load_table_response(response, credential_response))
    })
}

fn commit_table_response_from_result(
    result: crate::table_catalog::TableCommitResult,
    metadata: serde_json::Value,
) -> RestCommitTableResponse {
    let metadata_location = table_metadata_location_for_client(&result.table.table_bucket, &result.table.metadata_location);
    let metadata = table_metadata_for_client(&result.table.table_bucket, metadata);
    RestCommitTableResponse {
        metadata_location,
        metadata,
        version_token: result.table.version_token,
        generation: result.table.generation,
        commit_id: result.commit_log.commit_id,
    }
}

fn table_metadata_location_response_from_entry(entry: crate::table_catalog::TableEntry) -> TableMetadataLocationResponse {
    let metadata_location = table_metadata_location_for_client(&entry.table_bucket, &entry.metadata_location);
    TableMetadataLocationResponse {
        metadata_location,
        version_token: entry.version_token,
        generation: entry.generation,
        warehouse_location: entry.warehouse_location,
    }
}

fn table_commit_request_from_rest_request(
    bucket: &str,
    namespace: &crate::table_catalog::Namespace,
    table: &str,
    request: RestCommitTableRequest,
) -> S3Result<crate::table_catalog::TableCommitRequest> {
    let expected_metadata_location = request
        .expected_metadata_location
        .ok_or_else(|| s3_error!(InvalidRequest, "legacy commit requires expected-metadata-location"))?;
    let new_metadata_location = request
        .new_metadata_location
        .ok_or_else(|| s3_error!(InvalidRequest, "legacy commit requires new-metadata-location"))?;
    Ok(crate::table_catalog::TableCommitRequest {
        table_bucket: bucket.to_string(),
        namespace: namespace.public_name(),
        table: table.to_string(),
        commit_id: request
            .commit_id
            .or_else(|| request.idempotency_key.clone())
            .unwrap_or_else(|| Uuid::new_v4().to_string()),
        idempotency_key: request.idempotency_key,
        operation: request.operation.unwrap_or_else(|| "commit".to_string()),
        expected_version_token: request
            .expected_version_token
            .ok_or_else(|| s3_error!(InvalidRequest, "legacy commit requires expected-version-token"))?,
        expected_metadata_location: table_metadata_location_for_catalog(bucket, &expected_metadata_location)?,
        new_metadata_location: table_metadata_location_for_catalog(bucket, &new_metadata_location)?,
        requirements: request.requirements,
        writer: request.writer,
    })
}

fn validate_table_location_in_bucket(bucket: &str, location: &str) -> S3Result<()> {
    crate::table_catalog::validate_table_warehouse_location(bucket, location).map_err(catalog_store_error)
}

fn validate_view_location_in_bucket(bucket: &str, location: &str) -> S3Result<()> {
    crate::table_catalog::validate_view_warehouse_location(bucket, location).map_err(catalog_store_error)
}

fn metadata_table_uuid(metadata: &serde_json::Value) -> S3Result<&str> {
    crate::table_catalog::table_metadata_uuid(metadata).map_err(catalog_store_error)
}

fn metadata_format_version(metadata: &serde_json::Value) -> S3Result<u16> {
    crate::table_catalog::table_metadata_format_version(metadata).map_err(catalog_store_error)
}

fn metadata_table_location(metadata: &serde_json::Value) -> S3Result<&str> {
    crate::table_catalog::table_metadata_location(metadata).map_err(catalog_store_error)
}

fn validate_metadata_table_location_in_bucket(bucket: &str, metadata: &serde_json::Value) -> S3Result<()> {
    let location = metadata_table_location(metadata)?;
    validate_table_location_in_bucket(bucket, location)
}

fn table_warehouse_location_changes(
    current: &crate::table_catalog::TableEntry,
    target_metadata: &serde_json::Value,
) -> S3Result<bool> {
    Ok(current.warehouse_location != metadata_table_location(target_metadata)?)
}

fn metadata_digest_requirement(metadata: &serde_json::Value) -> S3Result<serde_json::Value> {
    let sha256 = crate::table_catalog::canonical_json_sha256(metadata).map_err(catalog_store_error)?;
    Ok(serde_json::json!({
        "type": crate::table_catalog::TABLE_METADATA_DIGEST_REQUIREMENT_TYPE,
        "sha256": sha256
    }))
}

fn validate_metadata_view_location_in_bucket(bucket: &str, metadata: &serde_json::Value) -> S3Result<()> {
    let location = metadata_table_location(metadata)?;
    validate_view_location_in_bucket(bucket, location)
}

fn validate_persisted_table_metadata(
    entry: &crate::table_catalog::TableEntry,
    metadata: &serde_json::Value,
    require_current_warehouse: bool,
) -> S3Result<()> {
    crate::table_catalog::validate_supported_table_metadata(metadata).map_err(|_| persisted_metadata_error("table"))?;
    validate_metadata_table_location_in_bucket(&entry.table_bucket, metadata).map_err(|_| persisted_metadata_error("table"))?;
    let metadata_uuid = metadata_table_uuid(metadata).map_err(|_| persisted_metadata_error("table"))?;
    let metadata_location = metadata_table_location(metadata).map_err(|_| persisted_metadata_error("table"))?;
    let format_version = metadata_format_version(metadata).map_err(|_| persisted_metadata_error("table"))?;
    if metadata_uuid != entry.table_uuid
        || (require_current_warehouse && format_version < entry.format_version)
        || (require_current_warehouse && metadata_location != entry.warehouse_location)
    {
        return Err(persisted_metadata_error("table"));
    }
    Ok(())
}

fn validate_persisted_table_metadata_location(entry: &crate::table_catalog::TableEntry, metadata_location: &str) -> S3Result<()> {
    if !crate::table_catalog::is_valid_table_metadata_location_for_entry(entry, metadata_location) {
        return Err(persisted_metadata_error("table"));
    }
    Ok(())
}

fn validate_persisted_view_metadata(entry: &crate::table_catalog::ViewEntry, metadata: &serde_json::Value) -> S3Result<()> {
    validate_persisted_view_metadata_identity(entry, metadata)?;
    crate::table_catalog::validate_supported_view_metadata(metadata).map_err(|_| persisted_metadata_error("view"))
}

fn validate_persisted_view_metadata_identity(
    entry: &crate::table_catalog::ViewEntry,
    metadata: &serde_json::Value,
) -> S3Result<()> {
    validate_metadata_view_location_in_bucket(&entry.table_bucket, metadata).map_err(|_| persisted_metadata_error("view"))?;
    let metadata_uuid = metadata_view_uuid(metadata).map_err(|_| persisted_metadata_error("view"))?;
    let metadata_location = metadata_table_location(metadata).map_err(|_| persisted_metadata_error("view"))?;
    let format_version = metadata_format_version(metadata).map_err(|_| persisted_metadata_error("view"))?;
    if metadata_uuid != entry.view_uuid || metadata_location != entry.warehouse_location || format_version != entry.format_version
    {
        return Err(persisted_metadata_error("view"));
    }
    Ok(())
}

fn validate_metadata_matches_current_metadata(
    current_metadata: &serde_json::Value,
    target_metadata: &serde_json::Value,
) -> S3Result<()> {
    crate::table_catalog::validate_supported_table_metadata(target_metadata).map_err(catalog_store_error)?;
    validate_metadata_identity_matches_current_metadata(current_metadata, target_metadata)?;
    crate::table_catalog::validate_table_metadata_transition(current_metadata, target_metadata).map_err(catalog_store_error)
}

fn validate_metadata_identity_matches_current_metadata(
    current_metadata: &serde_json::Value,
    target_metadata: &serde_json::Value,
) -> S3Result<()> {
    let expected_table_uuid = metadata_table_uuid(current_metadata)?;
    let expected_format_version = metadata_format_version(current_metadata)?;
    let target_table_uuid = metadata_table_uuid(target_metadata)?;
    let target_format_version = metadata_format_version(target_metadata)?;
    if target_table_uuid != expected_table_uuid {
        return Err(s3_error!(
            InvalidRequest,
            "table metadata table-uuid does not match current table metadata"
        ));
    }
    if target_format_version < expected_format_version {
        return Err(S3Error::from(ApiError::invalid_request(
            "table metadata format-version cannot be downgraded",
        )));
    }
    Ok(())
}

fn metadata_view_uuid(metadata: &serde_json::Value) -> S3Result<&str> {
    metadata
        .get("view-uuid")
        .and_then(serde_json::Value::as_str)
        .filter(|uuid| !uuid.is_empty())
        .ok_or_else(|| s3_error!(InvalidRequest, "view metadata is missing view-uuid"))
}

fn validate_metadata_matches_current_view_metadata(
    current_metadata: &serde_json::Value,
    target_metadata: &serde_json::Value,
) -> S3Result<()> {
    let expected_view_uuid = metadata_view_uuid(current_metadata)?;
    metadata_format_version(current_metadata)?;
    let target_view_uuid = metadata_view_uuid(target_metadata)?;
    metadata_format_version(target_metadata)?;
    if target_view_uuid != expected_view_uuid {
        return Err(s3_error!(InvalidRequest, "view metadata view-uuid does not match current view metadata"));
    }
    Ok(())
}

fn adopt_registered_metadata_identity(
    entry: &mut crate::table_catalog::TableEntry,
    metadata: &serde_json::Value,
) -> S3Result<()> {
    crate::table_catalog::validate_supported_table_metadata(metadata).map_err(catalog_store_error)?;
    entry.table_uuid = metadata_table_uuid(metadata)?.to_string();
    entry.format_version = metadata_format_version(metadata)?;
    entry.warehouse_location = metadata_table_location(metadata)?.to_string();
    Ok(())
}

fn table_entry_from_register_request(
    bucket: &str,
    namespace: &crate::table_catalog::Namespace,
    request: RegisterTableRequest,
) -> S3Result<crate::table_catalog::TableEntry> {
    if request.overwrite {
        return Err(iceberg_rest_error(
            ICEBERG_ERROR_UNSUPPORTED_OPERATION,
            StatusCode::NOT_ACCEPTABLE,
            "register table overwrite is not supported",
        ));
    }
    let table = crate::table_catalog::IdentifierSegment::parse(request.name)
        .map_err(|err| s3_error!(InvalidRequest, "invalid table name: {}", err))?;
    let metadata_location = table_metadata_location_for_catalog(bucket, &request.metadata_location)?;
    if !crate::table_catalog::is_valid_table_metadata_location(namespace, &table, &metadata_location) {
        return Err(s3_error!(InvalidRequest, "metadata location must be inside the table metadata directory"));
    }

    let table_id = Uuid::new_v4().to_string();
    Ok(crate::table_catalog::TableEntry {
        vector_head_binding: None,
        vector_index_definition: None,
        vector_maintenance_binding: None,
        version: crate::table_catalog::TABLE_CATALOG_ENTRY_VERSION,
        table_bucket: bucket.to_string(),
        namespace: namespace.public_name(),
        table: table.as_str().to_string(),
        table_id: table_id.clone(),
        table_uuid: Uuid::new_v4().to_string(),
        format: "ICEBERG".to_string(),
        format_version: 2,
        warehouse_location: format!("s3://{bucket}/tables/{table_id}"),
        metadata_location,
        version_token: format!("token-{}", Uuid::new_v4()),
        generation: 1,
        state: crate::table_catalog::TableCatalogEntryState::Active,
        properties: BTreeMap::new(),
        created_at: None,
        updated_at: None,
    })
}

fn table_entry_from_import_request(
    bucket: &str,
    namespace: &crate::table_catalog::Namespace,
    table: &str,
    request: CatalogImportRequest,
) -> S3Result<crate::table_catalog::TableEntry> {
    let table = crate::table_catalog::IdentifierSegment::parse(table.to_string())
        .map_err(|err| s3_error!(InvalidRequest, "invalid table name: {}", err))?;
    let metadata_location = table_metadata_location_for_catalog(bucket, &request.metadata_location)?;
    if !crate::table_catalog::is_valid_table_metadata_location(namespace, &table, &metadata_location) {
        return Err(s3_error!(InvalidRequest, "metadata location must be inside the table metadata directory"));
    }

    let table_id = Uuid::new_v4().to_string();
    Ok(crate::table_catalog::TableEntry {
        vector_head_binding: None,
        vector_index_definition: None,
        vector_maintenance_binding: None,
        version: crate::table_catalog::TABLE_CATALOG_ENTRY_VERSION,
        table_bucket: bucket.to_string(),
        namespace: namespace.public_name(),
        table: table.as_str().to_string(),
        table_id: table_id.clone(),
        table_uuid: Uuid::new_v4().to_string(),
        format: "ICEBERG".to_string(),
        format_version: 2,
        warehouse_location: format!("s3://{bucket}/tables/{table_id}"),
        metadata_location,
        version_token: format!("token-{}", Uuid::new_v4()),
        generation: 1,
        state: crate::table_catalog::TableCatalogEntryState::Active,
        properties: request.properties,
        created_at: None,
        updated_at: None,
    })
}

fn table_entry_from_create_table_request(
    bucket: &str,
    namespace: &crate::table_catalog::Namespace,
    request: CreateTableRequest,
) -> S3Result<(crate::table_catalog::TableEntry, serde_json::Value)> {
    let CreateTableRequest {
        name,
        location,
        mut schema,
        mut partition_spec,
        mut write_order,
        stage_create: _,
        mut properties,
    } = request;

    let table = crate::table_catalog::IdentifierSegment::parse(name)
        .map_err(|err| s3_error!(InvalidRequest, "invalid table name: {}", err))?;
    let table_id = Uuid::new_v4().to_string();
    let table_uuid = Uuid::new_v4().to_string();
    let format_version = match properties.remove("format-version") {
        Some(version) => version
            .parse::<u16>()
            .map_err(|_| s3_error!(InvalidRequest, "format-version property must be an integer"))?,
        None => 2,
    };
    if !(1..=2).contains(&format_version) {
        return Err(iceberg_rest_error(
            ICEBERG_ERROR_UNSUPPORTED_OPERATION,
            StatusCode::NOT_ACCEPTABLE,
            format!("unsupported Iceberg table format-version: {format_version}"),
        ));
    }
    let warehouse_location = location.unwrap_or_else(|| format!("s3://{bucket}/tables/{table_id}"));
    validate_table_location_in_bucket(bucket, &warehouse_location)?;
    let metadata_location =
        crate::table_catalog::default_table_metadata_file_path(namespace, &table, &next_metadata_file_name(1, &table_id));

    crate::table_catalog::assign_fresh_create_schema_ids(&mut schema, partition_spec.as_mut(), write_order.as_mut())
        .map_err(catalog_store_error)?;

    let entry = crate::table_catalog::TableEntry {
        vector_head_binding: None,
        vector_index_definition: None,
        vector_maintenance_binding: None,
        version: crate::table_catalog::TABLE_CATALOG_ENTRY_VERSION,
        table_bucket: bucket.to_string(),
        namespace: namespace.public_name(),
        table: table.as_str().to_string(),
        table_id,
        table_uuid,
        format: "ICEBERG".to_string(),
        format_version,
        warehouse_location,
        metadata_location,
        version_token: format!("token-{}", Uuid::new_v4()),
        generation: 1,
        state: crate::table_catalog::TableCatalogEntryState::Active,
        properties,
        created_at: None,
        updated_at: None,
    };
    let metadata = initial_table_metadata_json(&entry, schema, partition_spec, write_order, entry.properties.clone())?;
    Ok((entry, metadata))
}

fn view_entry_from_create_view_request(
    bucket: &str,
    namespace: &crate::table_catalog::Namespace,
    request: CreateViewRequest,
) -> S3Result<(crate::table_catalog::ViewEntry, serde_json::Value)> {
    let view = crate::table_catalog::IdentifierSegment::parse(request.name)
        .map_err(|err| s3_error!(InvalidRequest, "invalid view name: {}", err))?;
    let view_id = Uuid::new_v4().to_string();
    let view_uuid = Uuid::new_v4().to_string();
    let warehouse_location = request.location.unwrap_or_else(|| format!("s3://{bucket}/views/{view_id}"));
    validate_view_location_in_bucket(bucket, &warehouse_location)?;
    let metadata_location =
        crate::table_catalog::default_view_metadata_file_path(namespace, &view, &next_metadata_file_name(1, &view_id));

    let entry = crate::table_catalog::ViewEntry {
        version: crate::table_catalog::TABLE_CATALOG_ENTRY_VERSION,
        table_bucket: bucket.to_string(),
        namespace: namespace.public_name(),
        view: view.as_str().to_string(),
        view_id,
        view_uuid,
        format: "ICEBERG_VIEW".to_string(),
        format_version: 1,
        warehouse_location,
        metadata_location,
        version_token: format!("token-{}", Uuid::new_v4()),
        generation: 1,
        state: crate::table_catalog::TableCatalogEntryState::Active,
        properties: request.properties,
        created_at: None,
        updated_at: None,
    };
    let metadata = initial_view_metadata_json(&entry, request.schema, request.view_version, entry.properties.clone())?;
    Ok((entry, metadata))
}

fn initial_table_metadata_json(
    entry: &crate::table_catalog::TableEntry,
    mut schema: serde_json::Value,
    partition_spec: Option<serde_json::Value>,
    write_order: Option<serde_json::Value>,
    properties: BTreeMap<String, String>,
) -> S3Result<serde_json::Value> {
    let schema_object = schema
        .as_object_mut()
        .ok_or_else(|| s3_error!(InvalidRequest, "schema must be a JSON object"))?;
    schema_object.insert("schema-id".to_string(), serde_json::Value::from(0));
    let last_column_id = max_field_id(&schema);

    let mut spec = partition_spec.unwrap_or_else(|| {
        serde_json::json!({
            "spec-id": 0,
            "fields": []
        })
    });
    let spec_object = spec
        .as_object_mut()
        .ok_or_else(|| s3_error!(InvalidRequest, "partition-spec must be a JSON object"))?;
    spec_object.insert("spec-id".to_string(), serde_json::Value::from(0));
    spec_object
        .entry("fields".to_string())
        .or_insert_with(|| serde_json::Value::Array(Vec::new()));
    let last_partition_id = assign_partition_field_ids(&mut spec, 999, &BTreeMap::new())?;

    let mut sort_order = write_order.unwrap_or_else(|| {
        serde_json::json!({
            "order-id": 0,
            "fields": []
        })
    });
    let sort_order_object = sort_order
        .as_object_mut()
        .ok_or_else(|| s3_error!(InvalidRequest, "write-order must be a JSON object"))?;
    let sort_order_fields = sort_order_object
        .entry("fields".to_string())
        .or_insert_with(|| serde_json::Value::Array(Vec::new()));
    let sort_order_id = if sort_order_fields
        .as_array()
        .ok_or_else(|| S3Error::from(ApiError::invalid_request("write-order fields must be an array")))?
        .is_empty()
    {
        0
    } else {
        1
    };
    sort_order_object.insert("order-id".to_string(), serde_json::Value::from(sort_order_id));
    let mut metadata = serde_json::json!({
        "format-version": entry.format_version,
        "table-uuid": entry.table_uuid,
        "location": entry.warehouse_location,
        "last-updated-ms": current_time_millis(),
        "last-column-id": last_column_id,
        "schemas": [schema],
        "current-schema-id": 0,
        "partition-specs": [spec],
        "default-spec-id": 0,
        "last-partition-id": last_partition_id,
        "sort-orders": [sort_order],
        "default-sort-order-id": sort_order_id,
        "properties": properties,
        "snapshots": [],
        "snapshot-log": [],
        "metadata-log": [],
        "refs": {}
    });
    if entry.format_version == 2 {
        metadata_object_mut(&mut metadata)?.insert("last-sequence-number".to_string(), serde_json::Value::from(0));
    }
    crate::table_catalog::synchronize_table_metadata_version_fields(&mut metadata).map_err(catalog_store_error)?;
    crate::table_catalog::validate_supported_table_metadata(&metadata).map_err(catalog_store_error)?;
    Ok(metadata)
}

fn initial_view_metadata_json(
    entry: &crate::table_catalog::ViewEntry,
    mut schema: serde_json::Value,
    mut view_version: serde_json::Value,
    properties: BTreeMap<String, String>,
) -> S3Result<serde_json::Value> {
    let schema_object = schema
        .as_object_mut()
        .ok_or_else(|| s3_error!(InvalidRequest, "schema must be a JSON object"))?;
    schema_object.insert("schema-id".to_string(), serde_json::Value::from(0));

    let view_version_object = view_version
        .as_object_mut()
        .ok_or_else(|| s3_error!(InvalidRequest, "view-version must be a JSON object"))?;
    view_version_object.insert("schema-id".to_string(), serde_json::Value::from(0));
    let version_id = view_version_object
        .get("version-id")
        .and_then(serde_json::Value::as_i64)
        .ok_or_else(|| s3_error!(InvalidRequest, "view-version version-id must be an integer"))?;
    let timestamp_ms = view_version_object
        .get("timestamp-ms")
        .and_then(serde_json::Value::as_i64)
        .ok_or_else(|| S3Error::from(ApiError::invalid_request("view-version timestamp-ms must be an integer")))?;

    let metadata = serde_json::json!({
        "format-version": entry.format_version,
        "view-uuid": entry.view_uuid,
        "location": entry.warehouse_location,
        "current-version-id": version_id,
        "schemas": [schema],
        "versions": [view_version],
        "version-log": [{
            "timestamp-ms": timestamp_ms,
            "version-id": version_id
        }],
        "properties": properties
    });
    validate_supported_view_metadata(&metadata)?;
    Ok(metadata)
}

fn current_time_millis() -> i64 {
    let now = OffsetDateTime::now_utc();
    now.unix_timestamp()
        .saturating_mul(1000)
        .saturating_add(i64::from(now.millisecond()))
}

fn max_field_id(value: &serde_json::Value) -> i64 {
    let mut max_id = 0;
    collect_max_field_id(value, &mut max_id);
    max_id
}

fn collect_max_field_id(value: &serde_json::Value, max_id: &mut i64) {
    match value {
        serde_json::Value::Object(object) => {
            for field in ["id", "element-id", "key-id", "value-id"] {
                if let Some(id) = object.get(field).and_then(serde_json::Value::as_i64) {
                    *max_id = (*max_id).max(id);
                }
            }
            for child in object.values() {
                collect_max_field_id(child, max_id);
            }
        }
        serde_json::Value::Array(values) => {
            for child in values {
                collect_max_field_id(child, max_id);
            }
        }
        _ => {}
    }
}

fn standard_commit_ids(commit_id: Option<String>) -> (String, String) {
    match commit_id {
        Some(commit_id) => match Uuid::parse_str(&commit_id) {
            Ok(uuid) => {
                let commit_id = uuid.to_string();
                (commit_id.clone(), commit_id)
            }
            Err(_) => {
                let metadata_file_token = table_catalog_path_hash(&commit_id);
                (commit_id, metadata_file_token)
            }
        },
        None => {
            let commit_id = Uuid::new_v4().to_string();
            (commit_id.clone(), commit_id)
        }
    }
}

fn next_metadata_file_name(generation: u64, metadata_file_token: &str) -> String {
    format!("{generation:05}-{metadata_file_token}.metadata.json")
}

fn table_scoped_metadata_file_name(generation: u64, table_id: &str, metadata_file_token: &str) -> String {
    let scoped_token = table_catalog_path_hash(&format!("table-metadata:{}:{table_id}{metadata_file_token}", table_id.len()));
    format!("{generation:05}-table-{scoped_token}.metadata.json")
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum GeneratedMetadataComparison {
    MatchingCommit,
    DifferentTable,
}

fn generated_metadata_error(err: crate::table_catalog::TableCatalogStoreError) -> S3Error {
    match err {
        err @ crate::table_catalog::TableCatalogStoreError::Conflict(_) => catalog_store_error(err),
        _ => iceberg_rest_error(
            ICEBERG_ERROR_REST,
            StatusCode::INTERNAL_SERVER_ERROR,
            "existing generated metadata is invalid",
        ),
    }
}

fn compare_generated_metadata_with_standard_commit(
    metadata: &serde_json::Value,
    expected_metadata: &serde_json::Value,
    updates: &[serde_json::Value],
    previous_metadata_location: &str,
) -> S3Result<GeneratedMetadataComparison> {
    let table_uuid = crate::table_catalog::table_metadata_uuid(metadata).map_err(generated_metadata_error)?;
    if metadata_table_uuid(expected_metadata)? != table_uuid {
        crate::table_catalog::validate_supported_table_metadata(metadata).map_err(generated_metadata_error)?;
        return Ok(GeneratedMetadataComparison::DifferentTable);
    }
    let timestamp_ms = metadata
        .get("last-updated-ms")
        .and_then(serde_json::Value::as_i64)
        .ok_or_else(|| {
            iceberg_rest_error(
                ICEBERG_ERROR_REST,
                StatusCode::INTERNAL_SERVER_ERROR,
                "existing generated metadata is invalid",
            )
        })?;
    let rebuilt_metadata =
        apply_table_commit_updates_at(expected_metadata.clone(), updates, previous_metadata_location, timestamp_ms)?;
    if &rebuilt_metadata == metadata {
        return Ok(GeneratedMetadataComparison::MatchingCommit);
    }
    crate::table_catalog::validate_supported_table_metadata(metadata).map_err(generated_metadata_error)?;
    Err(iceberg_rest_error(
        ICEBERG_ERROR_COMMIT_FAILED,
        StatusCode::CONFLICT,
        "generated metadata location already contains a different commit",
    ))
}

fn validate_table_commit_requirements(metadata: &serde_json::Value, requirements: &[serde_json::Value]) -> S3Result<()> {
    crate::table_catalog::validate_table_commit_requirements(metadata, requirements).map_err(|error| match error {
        crate::table_catalog::TableCatalogStoreError::Invalid(message) => s3_error!(InvalidRequest, "{message}"),
        crate::table_catalog::TableCatalogStoreError::Conflict(message) => commit_requirement_failed(message),
        other => catalog_store_error(other),
    })
}

fn request_has_assert_create_requirement(request: &RestCommitTableRequest) -> bool {
    request
        .requirements
        .iter()
        .any(|requirement| requirement.get("type").and_then(serde_json::Value::as_str) == Some("assert-create"))
}

fn validate_create_table_commit_requirements(requirements: &[serde_json::Value]) -> S3Result<()> {
    if requirements.is_empty()
        || requirements
            .iter()
            .any(|requirement| requirement.get("type").and_then(serde_json::Value::as_str) != Some("assert-create"))
    {
        return Err(S3Error::from(ApiError::invalid_request(
            "create table commit requires only assert-create requirements",
        )));
    }
    Ok(())
}

fn apply_table_commit_updates(
    metadata: serde_json::Value,
    updates: &[serde_json::Value],
    previous_metadata_location: &str,
) -> S3Result<serde_json::Value> {
    apply_table_commit_updates_at(metadata, updates, previous_metadata_location, current_time_millis())
}

fn apply_table_commit_updates_at(
    metadata: serde_json::Value,
    updates: &[serde_json::Value],
    previous_metadata_location: &str,
    commit_timestamp_ms: i64,
) -> S3Result<serde_json::Value> {
    apply_table_updates_at(
        metadata,
        updates,
        TableMetadataUpdateMode::Existing {
            previous_metadata_location,
        },
        commit_timestamp_ms,
    )
}

fn apply_table_create_updates_at(updates: &[serde_json::Value], commit_timestamp_ms: i64) -> S3Result<serde_json::Value> {
    let format_version = updates
        .iter()
        .find(|update| update.get("action").and_then(serde_json::Value::as_str) == Some("upgrade-format-version"))
        .and_then(|update| update.get("format-version"))
        .and_then(serde_json::Value::as_i64)
        .unwrap_or(2);
    let mut metadata = serde_json::json!({
        "format-version": format_version,
        "last-updated-ms": commit_timestamp_ms,
        "last-column-id": 0,
        "schemas": [],
        "current-schema-id": -1,
        "partition-specs": [],
        "default-spec-id": -1,
        "last-partition-id": 999,
        "sort-orders": [],
        "default-sort-order-id": -1,
        "properties": {},
        "current-snapshot-id": -1,
        "snapshots": [],
        "snapshot-log": [],
        "metadata-log": [],
        "refs": {}
    });
    if format_version == 2 {
        metadata_object_mut(&mut metadata)?.insert("last-sequence-number".to_string(), serde_json::Value::from(0));
    }
    apply_table_updates_at(metadata, updates, TableMetadataUpdateMode::Create, commit_timestamp_ms)
}

#[derive(Debug, Clone, Copy)]
enum TableMetadataUpdateMode<'a> {
    Create,
    Existing { previous_metadata_location: &'a str },
}

impl TableMetadataUpdateMode<'_> {
    fn initial_catalog_id(self, array_key: &str) -> Option<i64> {
        match (self, array_key) {
            (Self::Create, "schemas" | "partition-specs") => Some(0),
            (Self::Create, "sort-orders") => Some(1),
            (Self::Create, _) | (Self::Existing { .. }, _) => None,
        }
    }
}

fn apply_table_updates_at(
    mut metadata: serde_json::Value,
    updates: &[serde_json::Value],
    mode: TableMetadataUpdateMode<'_>,
    commit_timestamp_ms: i64,
) -> S3Result<serde_json::Value> {
    if !metadata.is_object() {
        return Err(s3_error!(InvalidRequest, "current table metadata must be a JSON object"));
    }
    if matches!(mode, TableMetadataUpdateMode::Existing { .. }) && metadata.get("format-version").is_some() {
        crate::table_catalog::synchronize_table_metadata_version_fields(&mut metadata).map_err(catalog_store_error)?;
    }
    let mut next_schema_id = next_catalog_id_for_updates(
        &metadata,
        updates,
        "add-schema",
        "schemas",
        "schema-id",
        mode.initial_catalog_id("schemas"),
    )?;
    let mut next_spec_id = next_catalog_id_for_updates(
        &metadata,
        updates,
        "add-spec",
        "partition-specs",
        "spec-id",
        mode.initial_catalog_id("partition-specs"),
    )?;
    let mut next_sort_order_id = next_catalog_id_for_updates(
        &metadata,
        updates,
        "add-sort-order",
        "sort-orders",
        "order-id",
        mode.initial_catalog_id("sort-orders"),
    )?;
    let mut last_added_schema_id = None;
    let mut last_added_spec_id = None;
    let mut last_added_sort_order_id = None;
    let mut snapshot_roots = if updates.iter().any(|update| update["action"] == "set-snapshot-ref") {
        SnapshotCommitRoots::new(&metadata)
    } else {
        SnapshotCommitRoots::default()
    };

    for update in updates {
        let action = update
            .get("action")
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| s3_error!(InvalidRequest, "table update action is required"))?;
        match action {
            "assign-uuid" => apply_assign_uuid_update(&mut metadata, update, "table-uuid", "table")?,
            "upgrade-format-version" => apply_upgrade_format_version_update(&mut metadata, update)?,
            "add-schema" => {
                let candidate_schema = update
                    .get("schema")
                    .ok_or_else(|| s3_error!(InvalidRequest, "add-schema requires schema"))?;
                if !candidate_schema.is_object() {
                    return Err(s3_error!(InvalidRequest, "add-schema schema must be a JSON object"));
                }
                let existing_schema_id = metadata
                    .get("schemas")
                    .and_then(serde_json::Value::as_array)
                    .and_then(|schemas| crate::table_catalog::find_equivalent_table_schema_id(schemas, candidate_schema));
                let schema_id = if let Some(existing_id) = existing_schema_id {
                    apply_reuse_table_schema_update(&mut metadata, candidate_schema)?;
                    existing_id
                } else {
                    let assigned_id = take_catalog_assigned_id(&mut next_schema_id, "schema-id")?;
                    apply_add_table_schema_update(&mut metadata, update, assigned_id)?;
                    assigned_id
                };
                last_added_schema_id = Some(schema_id);
            }
            "set-current-schema" => {
                apply_set_current_schema_update(&mut metadata, update, last_added_schema_id)?;
            }
            "add-spec" => {
                let spec_id = take_catalog_assigned_id(&mut next_spec_id, "spec-id")?;
                let create_fallback_schema_id = matches!(mode, TableMetadataUpdateMode::Create)
                    .then_some(last_added_schema_id)
                    .flatten();
                apply_add_spec_update(&mut metadata, update, spec_id, create_fallback_schema_id)?;
                last_added_spec_id = Some(spec_id);
            }
            "set-default-spec" => {
                apply_set_default_spec_update(&mut metadata, update, last_added_spec_id)?;
            }
            "add-sort-order" => {
                let sort_order_id = take_catalog_assigned_id(&mut next_sort_order_id, "sort order-id")?;
                let create_fallback_schema_id = matches!(mode, TableMetadataUpdateMode::Create)
                    .then_some(last_added_schema_id)
                    .flatten();
                last_added_sort_order_id = Some(apply_add_sort_order_update(
                    &mut metadata,
                    update,
                    sort_order_id,
                    create_fallback_schema_id,
                )?);
            }
            "set-default-sort-order" => {
                apply_set_default_sort_order_update(&mut metadata, update, last_added_sort_order_id)?;
            }
            "add-snapshot" => {
                let id = apply_add_snapshot_update(&mut metadata, update)?;
                snapshot_roots.add(id, &update["snapshot"]);
            }
            "set-snapshot-ref" => {
                apply_set_snapshot_ref_update(&mut metadata, update, &mut snapshot_roots, commit_timestamp_ms)?;
            }
            "remove-snapshots" => apply_remove_snapshots_update(&mut metadata, update)?,
            "remove-snapshot-ref" => apply_remove_snapshot_ref_update(&mut metadata, update, &mut snapshot_roots)?,
            "set-location" => apply_set_location_update(&mut metadata, update)?,
            "set-properties" => apply_set_properties_update(&mut metadata, update)?,
            "remove-properties" => apply_remove_properties_update(&mut metadata, update)?,
            "set-statistics" => apply_set_snapshot_file_update(
                &mut metadata,
                update,
                "statistics",
                "statistics",
                crate::table_catalog::IcebergStatisticsFileKind::Table,
            )?,
            "remove-statistics" => apply_remove_snapshot_file_update(&mut metadata, update, "statistics")?,
            "set-partition-statistics" => {
                apply_set_snapshot_file_update(
                    &mut metadata,
                    update,
                    "partition-statistics",
                    "partition-statistics",
                    crate::table_catalog::IcebergStatisticsFileKind::Partition,
                )?;
            }
            "remove-partition-statistics" => {
                apply_remove_snapshot_file_update(&mut metadata, update, "partition-statistics")?;
            }
            "remove-partition-specs" => {
                apply_remove_metadata_ids_update(&mut metadata, update, "partition-specs", "spec-id", "spec-ids")?;
            }
            "remove-schemas" => {
                apply_remove_metadata_ids_update(&mut metadata, update, "schemas", "schema-id", "schema-ids")?;
            }
            "add-encryption-key" | "remove-encryption-key" => {
                return Err(iceberg_rest_error(
                    ICEBERG_ERROR_UNSUPPORTED_OPERATION,
                    StatusCode::NOT_ACCEPTABLE,
                    "table encryption keys require Iceberg format-version 3",
                ));
            }
            _ => return Err(S3Error::from(ApiError::invalid_request(format!("unsupported table update: {action}")))),
        }
    }

    snapshot_roots.validate_publication(&metadata)?;
    prune_intermediate_snapshot_log_entries(&mut metadata, &snapshot_roots.added)?;

    if metadata.get("format-version").is_some() {
        crate::table_catalog::synchronize_table_metadata_version_fields(&mut metadata).map_err(catalog_store_error)?;
    }
    if let TableMetadataUpdateMode::Existing {
        previous_metadata_location,
    } = mode
    {
        append_previous_metadata_log(&mut metadata, previous_metadata_location)?;
    }
    metadata_object_mut(&mut metadata)?.insert("last-updated-ms".to_string(), serde_json::Value::from(commit_timestamp_ms));
    if matches!(mode, TableMetadataUpdateMode::Create) {
        crate::table_catalog::validate_supported_table_metadata(&metadata).map_err(catalog_store_error)?;
    }
    Ok(metadata)
}

fn prune_intermediate_snapshot_log_entries(metadata: &mut serde_json::Value, added: &BTreeSet<i64>) -> S3Result<()> {
    if added.is_empty() {
        return Ok(());
    }
    let current_snapshot_id = metadata.get("current-snapshot-id").and_then(serde_json::Value::as_i64);
    let snapshot_log = ensure_array_field(metadata, "snapshot-log")?;
    for entry in snapshot_log.iter() {
        entry
            .get("snapshot-id")
            .and_then(serde_json::Value::as_i64)
            .ok_or_else(|| S3Error::from(ApiError::invalid_request("snapshot-log snapshot-id must be an integer")))?;
    }
    snapshot_log.retain(|entry| {
        entry
            .get("snapshot-id")
            .and_then(serde_json::Value::as_i64)
            .is_none_or(|snapshot_id| !added.contains(&snapshot_id) || Some(snapshot_id) == current_snapshot_id)
    });
    Ok(())
}

fn validate_view_commit_requirements(metadata: &serde_json::Value, requirements: &[serde_json::Value]) -> S3Result<()> {
    for requirement in requirements {
        let requirement_type = requirement
            .get("type")
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| s3_error!(InvalidRequest, "commit requirement type is required"))?;
        match requirement_type {
            "assert-view-uuid" => {
                let expected = requirement
                    .get("uuid")
                    .and_then(serde_json::Value::as_str)
                    .ok_or_else(|| s3_error!(InvalidRequest, "assert-view-uuid requires uuid"))?;
                let actual = metadata
                    .get("view-uuid")
                    .and_then(serde_json::Value::as_str)
                    .ok_or_else(|| s3_error!(InvalidRequest, "current view metadata is missing view-uuid"))?;
                if actual != expected {
                    return Err(commit_requirement_failed("commit requirement failed: view uuid changed"));
                }
            }
            _ => {
                return Err(S3Error::from(ApiError::invalid_request(format!(
                    "unsupported view commit requirement: {requirement_type}"
                ))));
            }
        }
    }
    Ok(())
}

fn validate_supported_view_metadata(metadata: &serde_json::Value) -> S3Result<()> {
    crate::table_catalog::validate_supported_view_metadata(metadata).map_err(catalog_store_error)
}

fn apply_view_commit_updates_at(
    mut metadata: serde_json::Value,
    updates: &[serde_json::Value],
    commit_timestamp_ms: i64,
) -> S3Result<serde_json::Value> {
    if !metadata.is_object() {
        return Err(s3_error!(InvalidRequest, "current view metadata must be a JSON object"));
    }
    let mut next_schema_id = next_catalog_id_for_updates(&metadata, updates, "add-schema", "schemas", "schema-id", None)?;
    let mut last_added_schema_id = None;
    let mut last_added_view_version_id = None;
    let mut added_view_version_timestamps = BTreeMap::new();

    for update in updates {
        let action = update
            .get("action")
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| s3_error!(InvalidRequest, "view update action is required"))?;
        match action {
            "assign-uuid" => apply_assign_uuid_update(&mut metadata, update, "view-uuid", "view")?,
            "upgrade-format-version" => apply_upgrade_view_format_version_update(update)?,
            "add-schema" => {
                let schema_id = take_catalog_assigned_id(&mut next_schema_id, "schema-id")?;
                apply_add_view_schema_update(&mut metadata, update, schema_id)?;
                last_added_schema_id = Some(schema_id);
            }
            "add-view-version" => {
                let (version_id, timestamp_ms) = apply_add_view_version_update(&mut metadata, update, last_added_schema_id)?;
                last_added_view_version_id = Some(version_id);
                added_view_version_timestamps.insert(version_id, timestamp_ms);
            }
            "set-current-view-version" => {
                apply_set_current_view_version_update(
                    &mut metadata,
                    update,
                    last_added_view_version_id,
                    &added_view_version_timestamps,
                    commit_timestamp_ms,
                )?;
            }
            "set-location" => apply_set_location_update(&mut metadata, update)?,
            "set-properties" => apply_set_properties_update(&mut metadata, update)?,
            "remove-properties" => apply_remove_properties_update(&mut metadata, update)?,
            _ => return Err(S3Error::from(ApiError::invalid_request(format!("unsupported view update: {action}")))),
        }
    }

    validate_supported_view_metadata(&metadata)?;
    Ok(metadata)
}

fn apply_set_snapshot_file_update(
    metadata: &mut serde_json::Value,
    update: &serde_json::Value,
    metadata_field: &str,
    update_field: &str,
    kind: crate::table_catalog::IcebergStatisticsFileKind,
) -> S3Result<()> {
    let value = update
        .get(update_field)
        .cloned()
        .ok_or_else(|| S3Error::from(ApiError::invalid_request(format!("{update_field} is required"))))?;
    let snapshot_id =
        crate::table_catalog::validate_iceberg_statistics_file(&value, update_field, kind).map_err(catalog_store_error)?;
    if let Some(deprecated_snapshot_id) = update.get("snapshot-id") {
        let deprecated_snapshot_id = deprecated_snapshot_id.as_i64().ok_or_else(|| {
            iceberg_rest_error(ICEBERG_ERROR_BAD_REQUEST, StatusCode::BAD_REQUEST, "snapshot-id must be an integer")
        })?;
        if deprecated_snapshot_id != snapshot_id {
            return Err(iceberg_rest_error(
                ICEBERG_ERROR_BAD_REQUEST,
                StatusCode::BAD_REQUEST,
                format!("{update_field}.snapshot-id does not match snapshot-id"),
            ));
        }
    }
    let values = ensure_array_field(metadata, metadata_field)?;
    values.retain(|value| value.get("snapshot-id").and_then(serde_json::Value::as_i64) != Some(snapshot_id));
    values.push(value);
    Ok(())
}

fn apply_remove_snapshot_file_update(
    metadata: &mut serde_json::Value,
    update: &serde_json::Value,
    metadata_field: &str,
) -> S3Result<()> {
    let snapshot_id = update
        .get("snapshot-id")
        .and_then(serde_json::Value::as_i64)
        .ok_or_else(|| S3Error::from(ApiError::invalid_request("remove update requires snapshot-id")))?;
    if let Some(values) = metadata.get_mut(metadata_field).and_then(serde_json::Value::as_array_mut) {
        values.retain(|value| value.get("snapshot-id").and_then(serde_json::Value::as_i64) != Some(snapshot_id));
    }
    Ok(())
}

fn apply_remove_metadata_ids_update(
    metadata: &mut serde_json::Value,
    update: &serde_json::Value,
    metadata_field: &str,
    id_field: &str,
    update_field: &str,
) -> S3Result<()> {
    let ids = update
        .get(update_field)
        .and_then(serde_json::Value::as_array)
        .ok_or_else(|| S3Error::from(ApiError::invalid_request(format!("{update_field} must be an array"))))?
        .iter()
        .map(|value| {
            value
                .as_i64()
                .ok_or_else(|| S3Error::from(ApiError::invalid_request(format!("{update_field} must contain integers"))))
        })
        .collect::<S3Result<BTreeSet<_>>>()?;
    if let Some(values) = metadata.get_mut(metadata_field).and_then(serde_json::Value::as_array_mut) {
        values.retain(|value| {
            value
                .get(id_field)
                .and_then(serde_json::Value::as_i64)
                .is_none_or(|id| !ids.contains(&id))
        });
    }
    Ok(())
}

fn apply_assign_uuid_update(
    metadata: &mut serde_json::Value,
    update: &serde_json::Value,
    uuid_field: &str,
    entity: &str,
) -> S3Result<()> {
    let uuid = update
        .get("uuid")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| s3_error!(InvalidRequest, "assign-uuid requires uuid"))?;
    let object = metadata_object_mut(metadata)?;
    if let Some(existing) = object.get(uuid_field).and_then(serde_json::Value::as_str)
        && existing != uuid
    {
        return Err(commit_requirement_failed(format!("cannot reassign {entity} uuid")));
    }
    object.insert(uuid_field.to_string(), serde_json::Value::String(uuid.to_string()));
    Ok(())
}

fn apply_add_view_version_update(
    metadata: &mut serde_json::Value,
    update: &serde_json::Value,
    last_added_schema_id: Option<i64>,
) -> S3Result<(i64, i64)> {
    let mut view_version = update
        .get("view-version")
        .cloned()
        .ok_or_else(|| s3_error!(InvalidRequest, "add-view-version requires view-version"))?;
    if !view_version.is_object() {
        return Err(s3_error!(InvalidRequest, "view-version must be a JSON object"));
    }
    let version_id = view_version
        .get("version-id")
        .and_then(serde_json::Value::as_i64)
        .ok_or_else(|| s3_error!(InvalidRequest, "view-version version-id must be an integer"))?;
    if view_version.get("schema-id").and_then(serde_json::Value::as_i64) == Some(-1) {
        let schema_id = resolve_last_added_update_id(-1, last_added_schema_id, "add-view-version", "add-schema")?;
        view_version
            .as_object_mut()
            .ok_or_else(|| s3_error!(InvalidRequest, "view-version must be a JSON object"))?
            .insert("schema-id".to_string(), serde_json::Value::from(schema_id));
    }
    let timestamp_ms = view_version
        .get("timestamp-ms")
        .and_then(serde_json::Value::as_i64)
        .ok_or_else(|| s3_error!(InvalidRequest, "view-version timestamp-ms must be an integer"))?;
    ensure_array_field(metadata, "versions")?.push(view_version);
    Ok((version_id, timestamp_ms))
}

fn apply_set_current_view_version_update(
    metadata: &mut serde_json::Value,
    update: &serde_json::Value,
    last_added_view_version_id: Option<i64>,
    added_view_version_timestamps: &BTreeMap<i64, i64>,
    commit_timestamp_ms: i64,
) -> S3Result<()> {
    let requested_id = update
        .get("view-version-id")
        .and_then(serde_json::Value::as_i64)
        .ok_or_else(|| s3_error!(InvalidRequest, "set-current-view-version requires view-version-id"))?;
    let version_id =
        resolve_last_added_update_id(requested_id, last_added_view_version_id, "set-current-view-version", "add-view-version")?;
    if metadata.get("current-version-id").and_then(serde_json::Value::as_i64) == Some(version_id) {
        return Ok(());
    }
    let history_timestamp_ms = added_view_version_timestamps
        .get(&version_id)
        .copied()
        .unwrap_or(commit_timestamp_ms);
    metadata_object_mut(metadata)?.insert("current-version-id".to_string(), serde_json::Value::from(version_id));
    ensure_array_field(metadata, "version-log")?.push(serde_json::json!({
        "timestamp-ms": history_timestamp_ms,
        "version-id": version_id
    }));
    Ok(())
}

fn apply_upgrade_format_version_update(metadata: &mut serde_json::Value, update: &serde_json::Value) -> S3Result<()> {
    let version = update
        .get("format-version")
        .and_then(serde_json::Value::as_i64)
        .ok_or_else(|| s3_error!(InvalidRequest, "upgrade-format-version requires format-version"))?;
    let current = metadata
        .get("format-version")
        .and_then(serde_json::Value::as_i64)
        .ok_or_else(|| s3_error!(InvalidRequest, "current table metadata is missing format-version"))?;
    if !(1..=2).contains(&version) {
        return Err(iceberg_rest_error(
            ICEBERG_ERROR_UNSUPPORTED_OPERATION,
            StatusCode::NOT_ACCEPTABLE,
            format!("unsupported Iceberg table format-version: {version}"),
        ));
    }
    if version < current {
        return Err(s3_error!(InvalidRequest, "format-version cannot be downgraded"));
    }
    if current == 1
        && version == 2
        && let Some(snapshots) = metadata.get_mut("snapshots").and_then(serde_json::Value::as_array_mut)
    {
        for snapshot in snapshots {
            snapshot
                .as_object_mut()
                .ok_or_else(|| s3_error!(InvalidRequest, "snapshot must be an object"))?
                .entry("sequence-number".to_string())
                .or_insert_with(|| serde_json::Value::from(0));
        }
    }
    metadata_object_mut(metadata)?.insert("format-version".to_string(), serde_json::Value::from(version));
    Ok(())
}

fn apply_upgrade_view_format_version_update(update: &serde_json::Value) -> S3Result<()> {
    let version = update
        .get("format-version")
        .and_then(serde_json::Value::as_i64)
        .ok_or_else(|| s3_error!(InvalidRequest, "upgrade-format-version requires format-version"))?;
    if version != ICEBERG_VIEW_FORMAT_VERSION {
        return Err(iceberg_rest_error(
            ICEBERG_ERROR_UNSUPPORTED_OPERATION,
            StatusCode::NOT_ACCEPTABLE,
            format!("unsupported Iceberg view format-version: {version}"),
        ));
    }
    Ok(())
}

fn catalog_assigned_schema(update: &serde_json::Value, schema_id: i64) -> S3Result<serde_json::Value> {
    let mut schema = update
        .get("schema")
        .cloned()
        .ok_or_else(|| s3_error!(InvalidRequest, "add-schema requires schema"))?;
    let schema_object = schema
        .as_object_mut()
        .ok_or_else(|| s3_error!(InvalidRequest, "add-schema schema must be a JSON object"))?;
    schema_object.insert("schema-id".to_string(), serde_json::Value::from(schema_id));
    Ok(schema)
}

fn update_table_last_column_id(metadata: &mut serde_json::Value, last_column_id: i64) -> S3Result<()> {
    let object = metadata_object_mut(metadata)?;
    let current_last = object
        .get("last-column-id")
        .and_then(serde_json::Value::as_i64)
        .ok_or_else(|| s3_error!(InvalidRequest, "current table metadata is missing last-column-id"))?;
    object.insert("last-column-id".to_string(), serde_json::Value::from(current_last.max(last_column_id)));
    Ok(())
}

fn apply_reuse_table_schema_update(metadata: &mut serde_json::Value, schema: &serde_json::Value) -> S3Result<()> {
    update_table_last_column_id(metadata, max_field_id(schema))
}

fn apply_add_table_schema_update(metadata: &mut serde_json::Value, update: &serde_json::Value, schema_id: i64) -> S3Result<()> {
    let schema = catalog_assigned_schema(update, schema_id)?;
    let last_column_id = max_field_id(&schema);
    ensure_array_field(metadata, "schemas")?.push(schema);
    update_table_last_column_id(metadata, last_column_id)
}

fn apply_add_view_schema_update(metadata: &mut serde_json::Value, update: &serde_json::Value, schema_id: i64) -> S3Result<()> {
    let schema = catalog_assigned_schema(update, schema_id)?;
    ensure_array_field(metadata, "schemas")?.push(schema);
    Ok(())
}

fn apply_set_current_schema_update(
    metadata: &mut serde_json::Value,
    update: &serde_json::Value,
    last_added_schema_id: Option<i64>,
) -> S3Result<()> {
    let requested_id = update
        .get("schema-id")
        .and_then(serde_json::Value::as_i64)
        .ok_or_else(|| s3_error!(InvalidRequest, "set-current-schema requires schema-id"))?;
    let schema_id = resolve_last_added_update_id(requested_id, last_added_schema_id, "set-current-schema", "add-schema")?;
    metadata_object_mut(metadata)?.insert("current-schema-id".to_string(), serde_json::Value::from(schema_id));
    Ok(())
}

fn apply_add_spec_update(
    metadata: &mut serde_json::Value,
    update: &serde_json::Value,
    spec_id: i64,
    create_fallback_schema_id: Option<i64>,
) -> S3Result<()> {
    let mut spec = update
        .get("spec")
        .cloned()
        .ok_or_else(|| s3_error!(InvalidRequest, "add-spec requires spec"))?;
    let spec_object = spec
        .as_object_mut()
        .ok_or_else(|| s3_error!(InvalidRequest, "add-spec spec must be a JSON object"))?;
    spec_object.insert("spec-id".to_string(), serde_json::Value::from(spec_id));
    let current_last = metadata
        .get("last-partition-id")
        .and_then(serde_json::Value::as_i64)
        .unwrap_or(999);
    let existing_fields = existing_partition_field_ids(metadata)?;
    let last_partition_id = assign_partition_field_ids(&mut spec, current_last, &existing_fields)?;
    crate::table_catalog::validate_partition_spec_sources_against_target_schema(metadata, &spec, create_fallback_schema_id)
        .map_err(catalog_store_error)?;
    ensure_array_field(metadata, "partition-specs")?.push(spec);
    let object = metadata_object_mut(metadata)?;
    object.insert("last-partition-id".to_string(), serde_json::Value::from(last_partition_id));
    Ok(())
}

fn existing_partition_field_ids(metadata: &serde_json::Value) -> S3Result<BTreeMap<(i64, String), i64>> {
    let mut existing = BTreeMap::new();
    for spec in metadata
        .get("partition-specs")
        .and_then(serde_json::Value::as_array)
        .into_iter()
        .flatten()
    {
        for field in spec.get("fields").and_then(serde_json::Value::as_array).into_iter().flatten() {
            let source_id = field
                .get("source-id")
                .and_then(serde_json::Value::as_i64)
                .ok_or_else(|| s3_error!(InvalidRequest, "partition source-id must be an integer"))?;
            let transform = field
                .get("transform")
                .and_then(serde_json::Value::as_str)
                .ok_or_else(|| s3_error!(InvalidRequest, "partition transform must be a string"))?;
            let field_id = field
                .get("field-id")
                .and_then(serde_json::Value::as_i64)
                .ok_or_else(|| s3_error!(InvalidRequest, "partition field-id must be an integer"))?;
            match existing.insert((source_id, transform.to_string()), field_id) {
                Some(previous) if previous != field_id => {
                    return Err(s3_error!(InvalidRequest, "equivalent partition fields must reuse the same field-id"));
                }
                _ => {}
            }
        }
    }
    Ok(existing)
}

fn assign_partition_field_ids(
    spec: &mut serde_json::Value,
    current_last: i64,
    existing_fields: &BTreeMap<(i64, String), i64>,
) -> S3Result<i64> {
    let fields = spec
        .get_mut("fields")
        .and_then(serde_json::Value::as_array_mut)
        .ok_or_else(|| s3_error!(InvalidRequest, "partition spec fields must be an array"))?;
    let mut assigned_ids = BTreeSet::new();
    let mut last_partition_id = current_last;
    for field in fields.iter() {
        let field = field
            .as_object()
            .ok_or_else(|| s3_error!(InvalidRequest, "partition spec fields must be JSON objects"))?;
        let Some(field_id) = field.get("field-id") else {
            continue;
        };
        let field_id = field_id
            .as_i64()
            .ok_or_else(|| s3_error!(InvalidRequest, "partition field-id must be an integer"))?;
        if i32::try_from(field_id).is_err() || !assigned_ids.insert(field_id) {
            return Err(s3_error!(InvalidRequest, "partition field-id must be a unique signed 32-bit integer"));
        }
        let source_id = field
            .get("source-id")
            .and_then(serde_json::Value::as_i64)
            .ok_or_else(|| s3_error!(InvalidRequest, "partition source-id must be an integer"))?;
        let transform = field
            .get("transform")
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| s3_error!(InvalidRequest, "partition transform must be a string"))?;
        if existing_fields
            .get(&(source_id, transform.to_string()))
            .is_some_and(|existing_id| *existing_id != field_id)
        {
            return Err(s3_error!(InvalidRequest, "equivalent partition fields must reuse the same field-id"));
        }
        last_partition_id = last_partition_id.max(field_id);
    }
    for field in fields.iter_mut().filter(|field| field.get("field-id").is_none()) {
        let source_id = field
            .get("source-id")
            .and_then(serde_json::Value::as_i64)
            .ok_or_else(|| s3_error!(InvalidRequest, "partition source-id must be an integer"))?;
        let transform = field
            .get("transform")
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| s3_error!(InvalidRequest, "partition transform must be a string"))?;
        let field_id = match existing_fields.get(&(source_id, transform.to_string())) {
            Some(field_id) => *field_id,
            None => {
                last_partition_id = last_partition_id
                    .checked_add(1)
                    .filter(|field_id| i32::try_from(*field_id).is_ok())
                    .ok_or_else(|| s3_error!(InvalidRequest, "partition field-id exceeds the signed 32-bit range"))?;
                last_partition_id
            }
        };
        if !assigned_ids.insert(field_id) {
            return Err(s3_error!(InvalidRequest, "partition field-id must be unique within a partition spec"));
        }
        field
            .as_object_mut()
            .ok_or_else(|| s3_error!(InvalidRequest, "partition spec fields must be JSON objects"))?
            .insert("field-id".to_string(), serde_json::Value::from(field_id));
    }
    Ok(last_partition_id)
}

fn apply_set_default_spec_update(
    metadata: &mut serde_json::Value,
    update: &serde_json::Value,
    last_added_spec_id: Option<i64>,
) -> S3Result<()> {
    let requested_id = update
        .get("spec-id")
        .and_then(serde_json::Value::as_i64)
        .ok_or_else(|| s3_error!(InvalidRequest, "set-default-spec requires spec-id"))?;
    let spec_id = resolve_last_added_update_id(requested_id, last_added_spec_id, "set-default-spec", "add-spec")?;
    metadata_object_mut(metadata)?.insert("default-spec-id".to_string(), serde_json::Value::from(spec_id));
    Ok(())
}

fn apply_add_sort_order_update(
    metadata: &mut serde_json::Value,
    update: &serde_json::Value,
    sort_order_id: i64,
    create_fallback_schema_id: Option<i64>,
) -> S3Result<i64> {
    let mut sort_order = update
        .get("sort-order")
        .cloned()
        .ok_or_else(|| s3_error!(InvalidRequest, "add-sort-order requires sort-order"))?;
    let sort_order_object = sort_order
        .as_object_mut()
        .ok_or_else(|| s3_error!(InvalidRequest, "add-sort-order sort-order must be a JSON object"))?;
    let fields_are_empty = sort_order_object
        .get("fields")
        .and_then(serde_json::Value::as_array)
        .ok_or_else(|| s3_error!(InvalidRequest, "sort-order fields must be an array"))?
        .is_empty();
    let assigned_id = if fields_are_empty { 0 } else { sort_order_id };
    sort_order_object.insert("order-id".to_string(), serde_json::Value::from(assigned_id));
    crate::table_catalog::validate_sort_order_sources_against_target_schema(metadata, &sort_order, create_fallback_schema_id)
        .map_err(catalog_store_error)?;
    let sort_orders = ensure_array_field(metadata, "sort-orders")?;
    if assigned_id == 0 {
        sort_orders.retain(|order| order.get("order-id").and_then(serde_json::Value::as_i64) != Some(0));
    }
    sort_orders.push(sort_order);
    Ok(assigned_id)
}

fn apply_set_default_sort_order_update(
    metadata: &mut serde_json::Value,
    update: &serde_json::Value,
    last_added_sort_order_id: Option<i64>,
) -> S3Result<()> {
    let requested_id = update
        .get("sort-order-id")
        .and_then(serde_json::Value::as_i64)
        .ok_or_else(|| s3_error!(InvalidRequest, "set-default-sort-order requires sort-order-id"))?;
    let sort_order_id =
        resolve_last_added_update_id(requested_id, last_added_sort_order_id, "set-default-sort-order", "add-sort-order")?;
    metadata_object_mut(metadata)?.insert("default-sort-order-id".to_string(), serde_json::Value::from(sort_order_id));
    Ok(())
}

fn apply_add_snapshot_update(metadata: &mut serde_json::Value, update: &serde_json::Value) -> S3Result<i64> {
    let snapshot = update
        .get("snapshot")
        .cloned()
        .ok_or_else(|| s3_error!(InvalidRequest, "add-snapshot requires snapshot"))?;
    let format_version = metadata
        .get("format-version")
        .and_then(serde_json::Value::as_i64)
        .ok_or_else(|| s3_error!(InvalidRequest, "current table metadata is missing format-version"))?;
    if format_version == 2 && snapshot.get("manifests").is_some() {
        return Err(s3_error!(InvalidRequest, "Iceberg v2 snapshots require manifest-list"));
    }
    let snapshot_id = snapshot
        .get("snapshot-id")
        .and_then(serde_json::Value::as_i64)
        .ok_or_else(|| s3_error!(InvalidRequest, "snapshot-id must be an integer"))?;
    let sequence_number = snapshot_sequence_number(&snapshot, format_version)?;
    snapshot
        .get("timestamp-ms")
        .and_then(serde_json::Value::as_i64)
        .ok_or_else(|| s3_error!(InvalidRequest, "snapshot timestamp-ms must be an integer"))?;
    validate_added_snapshot(metadata, &snapshot, snapshot_id, sequence_number, format_version)?;
    ensure_array_field(metadata, "snapshots")?.push(snapshot);
    if format_version > 1 {
        metadata_object_mut(metadata)?.insert("last-sequence-number".to_string(), serde_json::Value::from(sequence_number));
    }
    Ok(snapshot_id)
}

fn snapshot_sequence_number(snapshot: &serde_json::Value, format_version: i64) -> S3Result<i64> {
    let sequence_number = match snapshot.get("sequence-number") {
        Some(sequence_number) => sequence_number
            .as_i64()
            .ok_or_else(|| s3_error!(InvalidRequest, "snapshot sequence-number must be an integer")),
        None if format_version == 1 => Ok(0),
        None => Err(s3_error!(InvalidRequest, "Iceberg v2 snapshot sequence-number is required")),
    }?;
    if format_version == 1 && sequence_number != 0 {
        return Err(s3_error!(InvalidRequest, "Iceberg v1 snapshot sequence-number must be zero"));
    }
    Ok(sequence_number)
}

fn snapshot_parent_id(snapshot: &serde_json::Value) -> S3Result<Option<i64>> {
    snapshot
        .get("parent-snapshot-id")
        .map(|parent_snapshot_id| {
            parent_snapshot_id
                .as_i64()
                .ok_or_else(|| s3_error!(InvalidRequest, "snapshot parent-snapshot-id must be an integer"))
        })
        .transpose()
}

fn validate_added_snapshot(
    metadata: &serde_json::Value,
    snapshot: &serde_json::Value,
    snapshot_id: i64,
    sequence_number: i64,
    format_version: i64,
) -> S3Result<()> {
    if metadata
        .get("snapshots")
        .and_then(serde_json::Value::as_array)
        .is_some_and(|snapshots| {
            snapshots
                .iter()
                .any(|snapshot| snapshot.get("snapshot-id").and_then(serde_json::Value::as_i64) == Some(snapshot_id))
        })
    {
        return Err(commit_requirement_failed("snapshot id already exists"));
    }

    let parent_snapshot_id = snapshot_parent_id(snapshot)?;
    if let Some(parent_snapshot_id) = parent_snapshot_id
        && !metadata
            .get("snapshots")
            .and_then(serde_json::Value::as_array)
            .is_some_and(|snapshots| {
                snapshots
                    .iter()
                    .any(|snapshot| snapshot.get("snapshot-id").and_then(serde_json::Value::as_i64) == Some(parent_snapshot_id))
            })
    {
        return Err(commit_requirement_failed("snapshot parent does not exist"));
    }

    if format_version > 1 {
        let current_sequence_number = metadata
            .get("last-sequence-number")
            .and_then(serde_json::Value::as_i64)
            .ok_or_else(|| s3_error!(InvalidRequest, "current Iceberg v2 metadata is missing last-sequence-number"))?;
        if sequence_number <= current_sequence_number {
            return Err(commit_requirement_failed("snapshot sequence number must advance"));
        }
    }

    if !snapshot_has_manifest_references(snapshot) {
        return Err(s3_error!(InvalidRequest, "snapshot manifest-list or manifests are required"));
    }

    let operation = snapshot
        .get("summary")
        .and_then(|summary| summary.get("operation"))
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| s3_error!(InvalidRequest, "snapshot summary.operation is required"))?;
    if !matches!(operation, "append" | "overwrite" | "delete" | "replace") {
        return Err(s3_error!(InvalidRequest, "unsupported snapshot operation: {operation}"));
    }

    Ok(())
}

fn snapshot_has_manifest_references(snapshot: &serde_json::Value) -> bool {
    if snapshot
        .get("manifest-list")
        .and_then(serde_json::Value::as_str)
        .is_some_and(|manifest_list| !manifest_list.is_empty())
    {
        return true;
    }
    snapshot
        .get("manifests")
        .and_then(serde_json::Value::as_array)
        .is_some_and(|manifests| {
            manifests
                .iter()
                .all(|manifest| manifest.as_str().is_some_and(|manifest| !manifest.is_empty()))
        })
}

#[derive(Default)]
struct SnapshotLiveFiles {
    data_files: BTreeMap<String, SnapshotFileIdentity>,
    delete_files: BTreeMap<String, SnapshotFileIdentity>,
    manifest_files: BTreeMap<String, SnapshotManifestIdentity>,
}

impl SnapshotLiveFiles {
    fn contains(&self, location: &str) -> bool {
        self.data_files.contains_key(location) || self.delete_files.contains_key(location)
    }

    fn live_file_count(&self) -> usize {
        self.data_files.len() + self.delete_files.len()
    }

    fn live_identity(&self, location: &str) -> Option<&SnapshotFileIdentity> {
        self.data_files.get(location).or_else(|| self.delete_files.get(location))
    }

    fn identity(
        &self,
        location: &str,
        object_kind: &crate::table_catalog::TableMetadataMaintenanceObjectKind,
    ) -> Option<&SnapshotFileIdentity> {
        match object_kind {
            crate::table_catalog::TableMetadataMaintenanceObjectKind::DataFile => self.data_files.get(location),
            crate::table_catalog::TableMetadataMaintenanceObjectKind::DeleteFile => self.delete_files.get(location),
            _ => None,
        }
    }
}

#[derive(Default)]
struct SnapshotFileChanges {
    added_data_files: BTreeSet<String>,
    added_delete_files: BTreeSet<String>,
    deleted_data_files: BTreeSet<String>,
    deleted_delete_files: BTreeSet<String>,
    existing_files: BTreeSet<String>,
    invalid_existing_files: bool,
    min_live_data_sequence_number: Option<i64>,
}

impl SnapshotFileChanges {
    fn record_existing_file(
        &mut self,
        reference: crate::table_catalog::ManifestDataFileReference,
        current_live_files: &SnapshotLiveFiles,
        partition_spec_id: i32,
    ) {
        if reference.object_kind == crate::table_catalog::TableMetadataMaintenanceObjectKind::DataFile {
            self.record_live_data_sequence(reference.sequence_number.unwrap_or(0));
        }
        self.invalid_existing_files |= !current_live_files
            .identity(&reference.location, &reference.object_kind)
            .is_some_and(|identity| identity.matches_existing_reference(&reference, partition_spec_id));
        self.invalid_existing_files |= !self.existing_files.insert(reference.location);
    }

    fn record_live_data_sequence(&mut self, sequence_number: i64) {
        self.min_live_data_sequence_number = Some(
            self.min_live_data_sequence_number
                .map_or(sequence_number, |current| current.min(sequence_number)),
        );
    }

    fn accounts_for_parent_files(&self, parent: &SnapshotLiveFiles) -> bool {
        // Existing and deleted entries are unique, disjoint, and checked against the parent.
        self.existing_files.len() + self.deleted_data_files.len() + self.deleted_delete_files.len() == parent.live_file_count()
    }

    fn has_any_change(&self) -> bool {
        !self.added_data_files.is_empty() || !self.added_delete_files.is_empty() || self.has_deleted_files()
    }

    fn has_deleted_files(&self) -> bool {
        !self.deleted_data_files.is_empty() || !self.deleted_delete_files.is_empty()
    }
}

struct SnapshotChangeContext<'a> {
    current_live_files: &'a SnapshotLiveFiles,
    snapshot_id: i64,
    sequence_number: i64,
}

#[derive(PartialEq, Eq)]
struct SnapshotManifestIdentity {
    sequence_number: Option<i64>,
    added_snapshot_id: Option<i64>,
}

struct SnapshotFileIdentity {
    content: crate::table_catalog::ManifestDataFileContent,
    snapshot_id: Option<i64>,
    partition_spec_id: i32,
    data_file_metadata: crate::table_catalog::ManifestDataFileMetadata,
    sequence_number: Option<i64>,
    file_sequence_number: Option<i64>,
}

impl SnapshotFileIdentity {
    fn matches_existing_reference(
        &self,
        reference: &crate::table_catalog::ManifestDataFileReference,
        partition_spec_id: i32,
    ) -> bool {
        // Iceberg v1 files have implicit sequence zero when carried into v2 manifests.
        self.content == reference.content
            && self.snapshot_id == reference.snapshot_id
            && self.partition_spec_id == partition_spec_id
            && self.data_file_metadata == reference.data_file_metadata
            && self.sequence_number.unwrap_or(0) == reference.sequence_number.unwrap_or(0)
            && self.file_sequence_number.unwrap_or(0) == reference.file_sequence_number.unwrap_or(0)
    }
}

fn validate_table_snapshot_commit_conflicts<'a, B>(
    metadata_backend: &'a B,
    bucket: &'a str,
    entry: &'a crate::table_catalog::TableEntry,
    current_metadata: &'a serde_json::Value,
    updates: &'a [serde_json::Value],
) -> BoxFuture<'a, S3Result<()>>
where
    B: crate::table_catalog::TableCatalogObjectBackend,
{
    Box::pin(async move {
        let mut snapshot_state = current_metadata.clone();
        for update in updates {
            match update.get("action").and_then(serde_json::Value::as_str) {
                Some("add-snapshot") => {
                    let snapshot = update
                        .get("snapshot")
                        .ok_or_else(|| s3_error!(InvalidRequest, "add-snapshot requires snapshot"))?;
                    validate_snapshot_file_conflicts(metadata_backend, bucket, entry, &snapshot_state, snapshot).await?;
                    apply_add_snapshot_update(&mut snapshot_state, update)?;
                }
                Some("remove-snapshots") => apply_remove_snapshots_update(&mut snapshot_state, update)?,
                _ => {}
            }
        }
        Ok(())
    })
}

fn validate_snapshot_file_conflicts<'a, B>(
    metadata_backend: &'a B,
    bucket: &'a str,
    entry: &'a crate::table_catalog::TableEntry,
    snapshot_state: &'a serde_json::Value,
    snapshot: &'a serde_json::Value,
) -> BoxFuture<'a, S3Result<()>>
where
    B: crate::table_catalog::TableCatalogObjectBackend,
{
    Box::pin(async move {
        let snapshot_id = snapshot
            .get("snapshot-id")
            .and_then(serde_json::Value::as_i64)
            .ok_or_else(|| s3_error!(InvalidRequest, "snapshot-id must be an integer"))?;
        let format_version = snapshot_state
            .get("format-version")
            .and_then(serde_json::Value::as_i64)
            .ok_or_else(|| s3_error!(InvalidRequest, "current table metadata is missing format-version"))?;
        let sequence_number = snapshot_sequence_number(snapshot, format_version)?;
        let operation = snapshot
            .get("summary")
            .and_then(|summary| summary.get("operation"))
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| s3_error!(InvalidRequest, "snapshot summary.operation is required"))?;
        let parent_snapshot_id = snapshot_parent_id(snapshot)?;
        let parent_live_files =
            load_snapshot_live_files(metadata_backend, bucket, entry, snapshot_state, parent_snapshot_id).await?;
        let changes = load_snapshot_file_changes(
            metadata_backend,
            bucket,
            entry,
            snapshot,
            SnapshotChangeContext {
                current_live_files: &parent_live_files,
                snapshot_id,
                sequence_number,
            },
        )
        .await?;

        for location in changes.added_data_files.iter().chain(changes.added_delete_files.iter()) {
            if parent_live_files.contains(location) {
                return Err(commit_requirement_failed(
                    "commit requirement failed: added file already exists in parent snapshot",
                ));
            }
        }
        match operation {
            "append" if !changes.deleted_data_files.is_empty() || !changes.added_delete_files.is_empty() => {
                return Err(s3_error!(InvalidRequest, "append snapshot cannot delete data files or add delete files"));
            }
            "replace" if changes.has_any_change() && !changes.has_deleted_files() => {
                return Err(s3_error!(InvalidRequest, "replace snapshot operation requires deleted files"));
            }
            "delete" if !changes.added_data_files.is_empty() => {
                return Err(s3_error!(InvalidRequest, "delete snapshot cannot add data files"));
            }
            "append" | "overwrite" | "delete" | "replace" => {}
            _ => return Err(s3_error!(InvalidRequest, "unsupported snapshot operation: {operation}")),
        }

        for location in changes.deleted_data_files.iter().chain(changes.deleted_delete_files.iter()) {
            if changes.existing_files.contains(location) {
                return Err(s3_error!(InvalidRequest, "snapshot cannot mark the same file as existing and deleted"));
            }
            let Some(identity) = parent_live_files.live_identity(location) else {
                return Err(commit_requirement_failed(
                    "commit requirement failed: deleted file is not in the parent snapshot",
                ));
            };
            if operation == "append"
                && changes
                    .min_live_data_sequence_number
                    .is_some_and(|min_data_seq| identity.sequence_number.unwrap_or(0) >= min_data_seq)
            {
                return Err(s3_error!(InvalidRequest, "append snapshot cannot delete active delete files"));
            }
        }

        if changes.invalid_existing_files || !changes.accounts_for_parent_files(&parent_live_files) {
            let message = match operation {
                "append" => "append snapshot must preserve the parent snapshot's live files",
                "replace" if !changes.has_any_change() => "manifest rewrite must preserve the parent snapshot's live files",
                _ if !changes.has_any_change() => "no-op snapshot must preserve the parent snapshot's live files",
                _ if changes.invalid_existing_files => "existing manifest entry must match a live file in the parent snapshot",
                _ => "snapshot must retain or explicitly delete each live file in the parent snapshot",
            };
            return Err(s3_error!(InvalidRequest, "{message}"));
        }
        Ok(())
    })
}

fn load_snapshot_live_files<'a, B>(
    metadata_backend: &'a B,
    bucket: &'a str,
    entry: &'a crate::table_catalog::TableEntry,
    current_metadata: &'a serde_json::Value,
    snapshot_id: Option<i64>,
) -> BoxFuture<'a, S3Result<SnapshotLiveFiles>>
where
    B: crate::table_catalog::TableCatalogObjectBackend,
{
    Box::pin(async move {
        let Some(snapshot_id) = snapshot_id else {
            return Ok(SnapshotLiveFiles::default());
        };
        let snapshot = current_metadata
            .get("snapshots")
            .and_then(serde_json::Value::as_array)
            .and_then(|snapshots| {
                snapshots
                    .iter()
                    .find(|snapshot| snapshot.get("snapshot-id").and_then(serde_json::Value::as_i64) == Some(snapshot_id))
            })
            .ok_or_else(|| commit_requirement_failed("commit requirement failed: parent snapshot no longer exists"))?;

        let mut live_files = SnapshotLiveFiles::default();
        for manifest in read_snapshot_manifest_references(metadata_backend, bucket, entry, snapshot).await? {
            let SnapshotManifestLocation {
                manifest_path,
                sequence_number,
                added_snapshot_id,
                partition_spec_id,
            } = manifest.location;
            live_files.manifest_files.insert(
                manifest_path,
                SnapshotManifestIdentity {
                    sequence_number,
                    added_snapshot_id,
                },
            );
            for reference in manifest.references {
                let status = reference
                    .entry_status
                    .ok_or_else(|| s3_error!(InvalidRequest, "manifest entry status is required"))?;
                match status {
                    0 | 1 => {
                        let identity = SnapshotFileIdentity {
                            content: reference.content,
                            snapshot_id: reference.snapshot_id,
                            partition_spec_id: partition_spec_id.unwrap_or(0),
                            data_file_metadata: reference.data_file_metadata,
                            sequence_number: reference.sequence_number,
                            file_sequence_number: reference.file_sequence_number,
                        };
                        match reference.object_kind {
                            crate::table_catalog::TableMetadataMaintenanceObjectKind::DataFile => {
                                live_files.data_files.insert(reference.location, identity);
                            }
                            crate::table_catalog::TableMetadataMaintenanceObjectKind::DeleteFile => {
                                live_files.delete_files.insert(reference.location, identity);
                            }
                            _ => {}
                        }
                    }
                    2 => {}
                    _ => return Err(s3_error!(InvalidRequest, "manifest entry status is unsupported")),
                }
            }
        }
        Ok(live_files)
    })
}

fn load_snapshot_file_changes<'a, B>(
    metadata_backend: &'a B,
    bucket: &'a str,
    entry: &'a crate::table_catalog::TableEntry,
    snapshot: &'a serde_json::Value,
    context: SnapshotChangeContext<'a>,
) -> BoxFuture<'a, S3Result<SnapshotFileChanges>>
where
    B: crate::table_catalog::TableCatalogObjectBackend,
{
    Box::pin(async move {
        let mut changes = SnapshotFileChanges::default();
        for manifest in read_snapshot_manifest_references(metadata_backend, bucket, entry, snapshot).await? {
            let inherited_identity = context
                .current_live_files
                .manifest_files
                .get(&manifest.location.manifest_path);
            if let Some(inherited_identity) = inherited_identity {
                let candidate_identity = SnapshotManifestIdentity {
                    sequence_number: manifest.location.sequence_number,
                    added_snapshot_id: manifest.location.added_snapshot_id,
                };
                if inherited_identity
                    .sequence_number
                    .is_some_and(|sequence_number| candidate_identity.sequence_number != Some(sequence_number))
                    || inherited_identity
                        .added_snapshot_id
                        .is_some_and(|snapshot_id| candidate_identity.added_snapshot_id != Some(snapshot_id))
                {
                    return Err(s3_error!(InvalidRequest, "inherited manifest must preserve its manifest-list identity"));
                }
                for reference in manifest
                    .references
                    .into_iter()
                    .filter(|reference| matches!(reference.entry_status, Some(0 | 1)))
                {
                    changes.record_existing_file(
                        reference,
                        context.current_live_files,
                        manifest.location.partition_spec_id.unwrap_or(0),
                    );
                }
                continue;
            }
            if manifest
                .location
                .added_snapshot_id
                .is_some_and(|added_snapshot_id| added_snapshot_id != context.snapshot_id)
            {
                return Err(s3_error!(InvalidRequest, "new manifest must belong to the committed snapshot"));
            }
            if manifest
                .location
                .sequence_number
                .is_some_and(|sequence_number| sequence_number != context.sequence_number)
            {
                return Err(s3_error!(InvalidRequest, "new manifest sequence must match the committed snapshot"));
            }

            for reference in manifest.references {
                let status = reference
                    .entry_status
                    .ok_or_else(|| s3_error!(InvalidRequest, "manifest entry status is required"))?;
                if matches!(status, 1 | 2) && reference.snapshot_id != Some(context.snapshot_id) {
                    return Err(s3_error!(
                        InvalidRequest,
                        "manifest changed entries must belong to the committed snapshot"
                    ));
                }
                // Rewritten files may preserve an older data sequence number.
                if status == 1
                    && manifest
                        .location
                        .sequence_number
                        .is_some_and(|sequence_number| reference.file_sequence_number != Some(sequence_number))
                {
                    return Err(s3_error!(InvalidRequest, "added manifest entry file sequence must match its manifest"));
                }
                if status == 2
                    && let Some(current_identity) = context.current_live_files.live_identity(&reference.location)
                {
                    if current_identity.content != reference.content {
                        return Err(s3_error!(InvalidRequest, "deleted manifest entry content must match the parent snapshot"));
                    }
                    if current_identity.sequence_number.unwrap_or(0) != reference.sequence_number.unwrap_or(0)
                        || current_identity.file_sequence_number.unwrap_or(0) != reference.file_sequence_number.unwrap_or(0)
                    {
                        return Err(s3_error!(
                            InvalidRequest,
                            "deleted manifest entry must preserve the current file sequence"
                        ));
                    }
                }

                match (status, &reference.object_kind) {
                    (0, _) => {
                        changes.record_existing_file(
                            reference,
                            context.current_live_files,
                            manifest.location.partition_spec_id.unwrap_or(0),
                        );
                    }
                    (1, crate::table_catalog::TableMetadataMaintenanceObjectKind::DataFile) => {
                        changes.record_live_data_sequence(reference.sequence_number.unwrap_or(context.sequence_number));
                        if changes.added_delete_files.contains(&reference.location)
                            || !changes.added_data_files.insert(reference.location)
                        {
                            return Err(s3_error!(InvalidRequest, "snapshot contains a duplicate file reference"));
                        }
                    }
                    (1, crate::table_catalog::TableMetadataMaintenanceObjectKind::DeleteFile) => {
                        if changes.added_data_files.contains(&reference.location)
                            || !changes.added_delete_files.insert(reference.location)
                        {
                            return Err(s3_error!(InvalidRequest, "snapshot contains a duplicate file reference"));
                        }
                    }
                    (2, crate::table_catalog::TableMetadataMaintenanceObjectKind::DataFile) => {
                        if changes.deleted_delete_files.contains(&reference.location)
                            || !changes.deleted_data_files.insert(reference.location)
                        {
                            return Err(s3_error!(InvalidRequest, "snapshot contains a duplicate file reference"));
                        }
                    }
                    (2, crate::table_catalog::TableMetadataMaintenanceObjectKind::DeleteFile) => {
                        if changes.deleted_data_files.contains(&reference.location)
                            || !changes.deleted_delete_files.insert(reference.location)
                        {
                            return Err(s3_error!(InvalidRequest, "snapshot contains a duplicate file reference"));
                        }
                    }
                    _ => return Err(s3_error!(InvalidRequest, "manifest entry status is unsupported")),
                }
            }
        }
        Ok(changes)
    })
}

struct SnapshotManifestReferences {
    location: SnapshotManifestLocation,
    references: Vec<crate::table_catalog::ManifestDataFileReference>,
}

fn read_snapshot_manifest_references<'a, B>(
    metadata_backend: &'a B,
    bucket: &'a str,
    entry: &'a crate::table_catalog::TableEntry,
    snapshot: &'a serde_json::Value,
) -> BoxFuture<'a, S3Result<Vec<SnapshotManifestReferences>>>
where
    B: crate::table_catalog::TableCatalogObjectBackend,
{
    Box::pin(async move {
        let manifest_locations = snapshot_manifest_locations(metadata_backend, bucket, entry, snapshot).await?;
        let mut manifests = Vec::new();
        for mut manifest_location in manifest_locations {
            let manifest_key = table_commit_object_key(
                bucket,
                entry,
                &manifest_location.manifest_path,
                crate::table_catalog::TableMetadataMaintenanceObjectKind::ManifestFile,
            )?;
            let manifest_object = metadata_backend
                .read_object_limited(bucket, &manifest_key, crate::table_catalog::TABLE_MANIFEST_AVRO_MAX_SIZE)
                .await
                .map_err(catalog_store_error)?
                .ok_or_else(|| s3_error!(InvalidRequest, "snapshot manifest object is missing"))?;
            let decoded_manifest = crate::table_catalog::decode_manifest_avro_async(manifest_object.data)
                .await
                .map_err(catalog_store_error)?;
            manifest_location.partition_spec_id = manifest_location.partition_spec_id.or(decoded_manifest.partition_spec_id);
            let file_references = decoded_manifest.references;
            let mut references = Vec::with_capacity(file_references.len());
            for mut reference in file_references {
                if reference.snapshot_id.is_none() {
                    reference.snapshot_id = manifest_location.added_snapshot_id;
                }
                if reference.sequence_number.is_none() {
                    reference.sequence_number = manifest_location.sequence_number;
                }
                if reference.file_sequence_number.is_none() {
                    reference.file_sequence_number = manifest_location.sequence_number;
                }
                validate_manifest_data_file_reference(metadata_backend, bucket, entry, &reference).await?;
                references.push(reference);
            }
            manifests.push(SnapshotManifestReferences {
                location: manifest_location,
                references,
            });
        }
        Ok(manifests)
    })
}

#[derive(Debug)]
struct SnapshotManifestLocation {
    manifest_path: String,
    partition_spec_id: Option<i32>,
    sequence_number: Option<i64>,
    added_snapshot_id: Option<i64>,
}

fn snapshot_manifest_locations<'a, B>(
    metadata_backend: &'a B,
    bucket: &'a str,
    entry: &'a crate::table_catalog::TableEntry,
    snapshot: &'a serde_json::Value,
) -> BoxFuture<'a, S3Result<Vec<SnapshotManifestLocation>>>
where
    B: crate::table_catalog::TableCatalogObjectBackend,
{
    Box::pin(async move {
        if let Some(manifest_list_location) = snapshot.get("manifest-list").and_then(serde_json::Value::as_str) {
            let manifest_list_key = table_commit_object_key(
                bucket,
                entry,
                manifest_list_location,
                crate::table_catalog::TableMetadataMaintenanceObjectKind::ManifestList,
            )?;
            let manifest_list_object = metadata_backend
                .read_object_limited(bucket, &manifest_list_key, crate::table_catalog::TABLE_MANIFEST_AVRO_MAX_SIZE)
                .await
                .map_err(catalog_store_error)?
                .ok_or_else(|| s3_error!(InvalidRequest, "snapshot manifest-list object is missing"))?;
            let references = crate::table_catalog::decode_manifest_list_avro_async(manifest_list_object.data)
                .await
                .map_err(catalog_store_error)?
                .references;
            return Ok(references
                .into_iter()
                .map(|reference| SnapshotManifestLocation {
                    manifest_path: reference.manifest_path,
                    partition_spec_id: reference.partition_spec_id,
                    sequence_number: reference.sequence_number,
                    added_snapshot_id: reference.added_snapshot_id,
                })
                .collect());
        }

        let Some(manifests) = snapshot.get("manifests").and_then(serde_json::Value::as_array) else {
            return Err(s3_error!(InvalidRequest, "snapshot manifest-list is required"));
        };
        manifests
            .iter()
            .map(|manifest| {
                manifest
                    .as_str()
                    .filter(|manifest| !manifest.is_empty())
                    .map(|manifest| SnapshotManifestLocation {
                        manifest_path: manifest.to_string(),
                        partition_spec_id: None,
                        sequence_number: None,
                        added_snapshot_id: None,
                    })
                    .ok_or_else(|| s3_error!(InvalidRequest, "snapshot manifest location must be a string"))
            })
            .collect()
    })
}

fn validate_manifest_data_file_reference<'a, B>(
    metadata_backend: &'a B,
    bucket: &'a str,
    entry: &'a crate::table_catalog::TableEntry,
    reference: &'a crate::table_catalog::ManifestDataFileReference,
) -> BoxFuture<'a, S3Result<()>>
where
    B: crate::table_catalog::TableCatalogObjectBackend,
{
    Box::pin(async move {
        let object_key = table_commit_object_key(bucket, entry, &reference.location, reference.object_kind.clone())?;
        match reference.entry_status {
            Some(0 | 1) => {}
            Some(2) => return Ok(()),
            Some(_) => return Err(s3_error!(InvalidRequest, "manifest entry status is unsupported")),
            None => return Err(s3_error!(InvalidRequest, "manifest entry status is required")),
        }
        if !metadata_backend
            .object_exists(bucket, &object_key)
            .await
            .map_err(catalog_store_error)?
        {
            return Err(s3_error!(InvalidRequest, "manifest referenced data file is missing"));
        }
        Ok(())
    })
}

fn table_commit_object_key(
    bucket: &str,
    entry: &crate::table_catalog::TableEntry,
    location: &str,
    expected_kind: crate::table_catalog::TableMetadataMaintenanceObjectKind,
) -> S3Result<String> {
    let object_key = crate::table_catalog::table_catalog_object_key_from_location(bucket, location)
        .ok_or_else(|| s3_error!(InvalidRequest, "snapshot object location is invalid"))?;
    let warehouse_object_prefix = crate::table_catalog::table_warehouse_object_prefix(entry).map_err(catalog_store_error)?;
    let object_kind =
        crate::table_catalog::table_maintenance_object_kind_for_entry(entry, Some(&warehouse_object_prefix), &object_key)
            .ok_or_else(|| s3_error!(InvalidRequest, "snapshot object is outside the table warehouse"))?;
    if !crate::table_catalog::table_maintenance_object_kind_matches_reference(&object_kind, &expected_kind) {
        return Err(s3_error!(InvalidRequest, "snapshot object kind does not match manifest metadata"));
    }
    Ok(object_key)
}

#[derive(Clone, Copy, Default)]
struct SnapshotHistory {
    root: Option<i64>,
    // Sequence of the root or the oldest retained snapshot before an expired parent.
    first_sequence: i64,
}

impl SnapshotHistory {
    fn is_separate_from(self, other: Self, added: &BTreeSet<i64>) -> bool {
        let (root, root_sequence, oldest_retained) = match (self.root, other.root) {
            (Some(left), Some(right)) => return left != right,
            (Some(root), None) => (root, self.first_sequence, other.first_sequence),
            (None, Some(root)) => (root, other.first_sequence, self.first_sequence),
            (None, None) => return false,
        };
        // An expired ancestor predates its retained child. V1 has no sequence numbers.
        added.contains(&root) || (oldest_retained > 0 && root_sequence >= oldest_retained)
    }
}

#[derive(Default)]
struct SnapshotCommitRoots {
    by_snapshot: BTreeMap<i64, SnapshotHistory>,
    by_branch: BTreeMap<String, i64>,
    added: BTreeSet<i64>,
    // Branch targets assigned in this commit. A parentless snapshot may be staged with no ref.
    // Once a branch points at that new history, or a tag names it, the final metadata must still
    // have a branch on the same history. Removing or retargeting the only branch would leave the
    // root detached on a populated table.
    published_branch_snapshots: BTreeSet<i64>,
}

impl SnapshotCommitRoots {
    fn new(metadata: &serde_json::Value) -> Self {
        let mut roots = Self::default();
        let mut parents: BTreeMap<_, _> = metadata["snapshots"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|snapshot| {
                Some((
                    snapshot["snapshot-id"].as_i64()?,
                    (snapshot["parent-snapshot-id"].as_i64(), snapshot["sequence-number"].as_i64().unwrap_or(0)),
                ))
            })
            .collect();
        // Imported snapshots can appear in any order. Resolve each retained parent link once.
        let mut path = Vec::new();
        while let Some((&start, _)) = parents.first_key_value() {
            let mut id = start;
            let mut history = SnapshotHistory::default();
            while let Some((parent, sequence)) = parents.remove(&id) {
                path.push(id);
                history.first_sequence = sequence;
                let Some(parent) = parent else {
                    history.root = Some(id);
                    break;
                };
                id = parent;
            }
            let history = roots.by_snapshot.get(&id).copied().unwrap_or(history);
            roots.by_snapshot.extend(path.drain(..).map(|id| (id, history)));
        }

        roots.by_branch = metadata["refs"]
            .as_object()
            .into_iter()
            .flatten()
            .filter(|(_, reference)| reference["type"] == "branch")
            .filter_map(|(name, reference)| Some((name.clone(), reference["snapshot-id"].as_i64()?)))
            .collect();
        if let Some(id) = crate::table_catalog::table_snapshot_ref_id(metadata, "main") {
            roots.by_branch.insert("main".to_owned(), id);
        }
        roots
    }

    fn add(&mut self, id: i64, snapshot: &serde_json::Value) {
        let history = match snapshot["parent-snapshot-id"].as_i64() {
            Some(parent) => self.by_snapshot.get(&parent).copied().unwrap_or_default(),
            None => SnapshotHistory {
                root: Some(id),
                first_sequence: snapshot["sequence-number"].as_i64().unwrap_or(0),
            },
        };
        self.by_snapshot.insert(id, history);
        self.added.insert(id);
    }

    fn set_ref(&mut self, metadata: &serde_json::Value, name: &str, is_branch: bool, id: i64) -> S3Result<()> {
        let current = self.by_branch.get(name).copied().or_else(|| {
            // Setting a branch can also replace an existing tag.
            crate::table_catalog::table_snapshot_ref_id(metadata, name).filter(|_| is_branch)
        });
        if let Some(previous) = current
            && let (Some(target), Some(source)) = (self.by_snapshot.get(&id), self.by_snapshot.get(&previous))
            && target.is_separate_from(*source, &self.added)
        {
            return Err(s3_error!(InvalidRequest, "cannot publish a new snapshot history over an existing branch"));
        }
        if is_branch || current.is_some() {
            self.by_branch.insert(name.to_owned(), id);
        }
        if is_branch {
            self.published_branch_snapshots.insert(id);
        }
        Ok(())
    }

    fn added_history_root(&self, snapshot_id: i64) -> Option<i64> {
        let root = self.by_snapshot.get(&snapshot_id)?.root?;
        self.added.contains(&root).then_some(root)
    }

    fn validate_publication(&self, metadata: &serde_json::Value) -> S3Result<()> {
        let retained = metadata
            .get("snapshots")
            .and_then(serde_json::Value::as_array)
            .map(|snapshots| {
                snapshots
                    .iter()
                    .filter_map(|snapshot| snapshot.get("snapshot-id").and_then(serde_json::Value::as_i64))
                    .collect::<BTreeSet<_>>()
            })
            .unwrap_or_default();
        let history_retained = |root: i64| {
            self.by_snapshot
                .iter()
                .any(|(id, history)| history.root == Some(root) && self.added.contains(id) && retained.contains(id))
        };
        let mut surviving_branch_roots = BTreeSet::new();
        let mut required_roots = BTreeSet::new();
        if let Some(refs) = metadata.get("refs").and_then(serde_json::Value::as_object) {
            for reference in refs.values() {
                let Some(snapshot_id) = reference.get("snapshot-id").and_then(serde_json::Value::as_i64) else {
                    continue;
                };
                let Some(root) = self.added_history_root(snapshot_id) else {
                    continue;
                };
                match reference.get("type").and_then(serde_json::Value::as_str) {
                    Some("branch") => {
                        surviving_branch_roots.insert(root);
                    }
                    Some("tag") => {
                        required_roots.insert(root);
                    }
                    _ => {}
                }
            }
        }
        for snapshot_id in &self.published_branch_snapshots {
            let Some(root) = self.added_history_root(*snapshot_id) else {
                continue;
            };
            if history_retained(root) {
                required_roots.insert(root);
            }
        }
        if required_roots.iter().any(|root| !surviving_branch_roots.contains(root)) {
            return Err(s3_error!(InvalidRequest, "cannot publish a snapshot history without a surviving branch"));
        }
        Ok(())
    }
}

fn apply_set_snapshot_ref_update(
    metadata: &mut serde_json::Value,
    update: &serde_json::Value,
    roots: &mut SnapshotCommitRoots,
    commit_timestamp_ms: i64,
) -> S3Result<()> {
    let ref_name = update
        .get("ref-name")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| s3_error!(InvalidRequest, "set-snapshot-ref requires ref-name"))?;
    let snapshot_id = update
        .get("snapshot-id")
        .and_then(serde_json::Value::as_i64)
        .ok_or_else(|| s3_error!(InvalidRequest, "set-snapshot-ref requires snapshot-id"))?;
    let reference = update
        .as_object()
        .ok_or_else(|| s3_error!(InvalidRequest, "set-snapshot-ref must be a JSON object"))?
        .iter()
        .filter(|(key, _)| key.as_str() != "action" && key.as_str() != "ref-name")
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect::<serde_json::Map<_, _>>();
    let snapshot = metadata
        .get("snapshots")
        .and_then(serde_json::Value::as_array)
        .and_then(|snapshots| {
            snapshots
                .iter()
                .find(|snapshot| snapshot.get("snapshot-id").and_then(serde_json::Value::as_i64) == Some(snapshot_id))
        })
        .ok_or_else(|| s3_error!(InvalidRequest, "set-snapshot-ref targets an unknown snapshot"))?;
    let new_snapshot = roots.added.contains(&snapshot_id);
    roots.set_ref(
        metadata,
        ref_name,
        reference.get("type").and_then(serde_json::Value::as_str) == Some("branch"),
        snapshot_id,
    )?;
    let next_reference = serde_json::Value::Object(reference);
    let unchanged = metadata
        .get("refs")
        .and_then(serde_json::Value::as_object)
        .and_then(|refs| refs.get(ref_name))
        == Some(&next_reference);
    let timestamp_ms = if ref_name == "main" && !unchanged && new_snapshot {
        snapshot
            .get("timestamp-ms")
            .and_then(serde_json::Value::as_i64)
            .ok_or_else(|| s3_error!(InvalidRequest, "snapshot timestamp-ms must be an integer"))?
    } else {
        commit_timestamp_ms
    };
    ensure_object_field(metadata, "refs")?.insert(ref_name.to_string(), next_reference);
    if ref_name == "main" {
        metadata_object_mut(metadata)?.insert("current-snapshot-id".to_string(), serde_json::Value::from(snapshot_id));
        if !unchanged {
            ensure_array_field(metadata, "snapshot-log")?.push(serde_json::json!({
                "timestamp-ms": timestamp_ms,
                "snapshot-id": snapshot_id
            }));
        }
    }
    Ok(())
}

fn apply_remove_snapshots_update(metadata: &mut serde_json::Value, update: &serde_json::Value) -> S3Result<()> {
    let ids = update
        .get("snapshot-ids")
        .and_then(serde_json::Value::as_array)
        .ok_or_else(|| s3_error!(InvalidRequest, "remove-snapshots requires snapshot-ids"))?
        .iter()
        .map(|snapshot_id| {
            snapshot_id
                .as_i64()
                .ok_or_else(|| s3_error!(InvalidRequest, "snapshot-ids must contain integers"))
        })
        .collect::<S3Result<BTreeSet<_>>>()?;
    let snapshots = ensure_array_field(metadata, "snapshots")?;
    let snapshot_count = snapshots.len();
    snapshots.retain(|snapshot| {
        snapshot
            .get("snapshot-id")
            .and_then(serde_json::Value::as_i64)
            .is_none_or(|snapshot_id| !ids.contains(&snapshot_id))
    });
    let removed_snapshot = snapshots.len() != snapshot_count;
    if removed_snapshot {
        let remaining_snapshot_ids = snapshots
            .iter()
            .filter_map(|snapshot| snapshot.get("snapshot-id").and_then(serde_json::Value::as_i64))
            .collect::<BTreeSet<_>>();
        let snapshot_log = ensure_array_field(metadata, "snapshot-log")?;
        let previous_log = std::mem::take(snapshot_log);
        for log in previous_log {
            let snapshot_id = log
                .get("snapshot-id")
                .and_then(serde_json::Value::as_i64)
                .ok_or_else(|| s3_error!(InvalidRequest, "snapshot-log snapshot-id must be an integer"))?;
            if remaining_snapshot_ids.contains(&snapshot_id) {
                snapshot_log.push(log);
            } else {
                snapshot_log.clear();
            }
        }
    }
    let dangling_refs = metadata
        .get("refs")
        .and_then(serde_json::Value::as_object)
        .into_iter()
        .flat_map(|refs| refs.iter())
        .filter_map(|(name, reference)| {
            reference
                .get("snapshot-id")
                .and_then(serde_json::Value::as_i64)
                .filter(|snapshot_id| ids.contains(snapshot_id))
                .map(|_| name.clone())
        })
        .collect::<Vec<_>>();
    let removed_main = dangling_refs.iter().any(|name| name == "main")
        || metadata
            .get("current-snapshot-id")
            .and_then(serde_json::Value::as_i64)
            .is_some_and(|snapshot_id| ids.contains(&snapshot_id));
    let refs = ensure_object_field(metadata, "refs")?;
    for name in dangling_refs {
        refs.remove(&name);
    }
    if removed_main {
        metadata_object_mut(metadata)?.insert("current-snapshot-id".to_string(), serde_json::Value::from(-1));
    }
    for field in ["statistics", "partition-statistics"] {
        if let Some(values) = metadata.get_mut(field).and_then(serde_json::Value::as_array_mut) {
            values.retain(|value| {
                value
                    .get("snapshot-id")
                    .and_then(serde_json::Value::as_i64)
                    .is_none_or(|snapshot_id| !ids.contains(&snapshot_id))
            });
        }
    }
    Ok(())
}

fn apply_remove_snapshot_ref_update(
    metadata: &mut serde_json::Value,
    update: &serde_json::Value,
    roots: &mut SnapshotCommitRoots,
) -> S3Result<()> {
    let ref_name = update
        .get("ref-name")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| s3_error!(InvalidRequest, "remove-snapshot-ref requires ref-name"))?;
    let clears_current = ref_name == "main" && crate::table_catalog::table_snapshot_ref_id(metadata, ref_name).is_some();
    ensure_object_field(metadata, "refs")?.remove(ref_name);
    // Only explicit ref removal permits a new history. Snapshot expiration may also remove a ref from metadata.
    roots.by_branch.remove(ref_name);
    if clears_current {
        metadata_object_mut(metadata)?.insert("current-snapshot-id".to_string(), serde_json::Value::from(-1));
    }
    Ok(())
}

fn apply_set_location_update(metadata: &mut serde_json::Value, update: &serde_json::Value) -> S3Result<()> {
    let location = update
        .get("location")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| s3_error!(InvalidRequest, "set-location requires location"))?;
    metadata_object_mut(metadata)?.insert("location".to_string(), serde_json::Value::String(location.to_string()));
    Ok(())
}

fn apply_set_properties_update(metadata: &mut serde_json::Value, update: &serde_json::Value) -> S3Result<()> {
    let updates = update
        .get("updates")
        .and_then(serde_json::Value::as_object)
        .ok_or_else(|| s3_error!(InvalidRequest, "set-properties requires updates"))?;
    let properties = ensure_object_field(metadata, "properties")?;
    for (key, value) in updates {
        let value = value
            .as_str()
            .ok_or_else(|| s3_error!(InvalidRequest, "table property values must be strings"))?;
        properties.insert(key.clone(), serde_json::Value::String(value.to_string()));
    }
    Ok(())
}

fn apply_remove_properties_update(metadata: &mut serde_json::Value, update: &serde_json::Value) -> S3Result<()> {
    let removals = update
        .get("removals")
        .and_then(serde_json::Value::as_array)
        .ok_or_else(|| s3_error!(InvalidRequest, "remove-properties requires removals"))?;
    let properties = ensure_object_field(metadata, "properties")?;
    for removal in removals {
        let key = removal
            .as_str()
            .ok_or_else(|| s3_error!(InvalidRequest, "property removals must be strings"))?;
        properties.remove(key);
    }
    Ok(())
}

fn append_previous_metadata_log(metadata: &mut serde_json::Value, previous_metadata_location: &str) -> S3Result<()> {
    let previous_metadata_timestamp = metadata
        .get("last-updated-ms")
        .and_then(serde_json::Value::as_i64)
        .ok_or_else(|| s3_error!(InvalidRequest, "current table metadata is missing last-updated-ms"))?;
    ensure_array_field(metadata, "metadata-log")?.push(serde_json::json!({
        "timestamp-ms": previous_metadata_timestamp,
        "metadata-file": previous_metadata_location
    }));
    Ok(())
}

fn metadata_object_mut(metadata: &mut serde_json::Value) -> S3Result<&mut serde_json::Map<String, serde_json::Value>> {
    metadata
        .as_object_mut()
        .ok_or_else(|| s3_error!(InvalidRequest, "table metadata must be a JSON object"))
}

fn ensure_array_field<'a>(metadata: &'a mut serde_json::Value, key: &str) -> S3Result<&'a mut Vec<serde_json::Value>> {
    let object = metadata_object_mut(metadata)?;
    object
        .entry(key.to_string())
        .or_insert_with(|| serde_json::Value::Array(Vec::new()));
    object
        .get_mut(key)
        .and_then(serde_json::Value::as_array_mut)
        .ok_or_else(|| s3_error!(InvalidRequest, "metadata field {key} must be an array"))
}

fn ensure_object_field<'a>(
    metadata: &'a mut serde_json::Value,
    key: &str,
) -> S3Result<&'a mut serde_json::Map<String, serde_json::Value>> {
    let object = metadata_object_mut(metadata)?;
    object
        .entry(key.to_string())
        .or_insert_with(|| serde_json::Value::Object(serde_json::Map::new()));
    object
        .get_mut(key)
        .and_then(serde_json::Value::as_object_mut)
        .ok_or_else(|| s3_error!(InvalidRequest, "metadata field {key} must be an object"))
}

fn validate_commit_item_count(label: &str, count: usize, max_count: usize) -> S3Result<()> {
    if count > max_count {
        return Err(s3_error!(InvalidRequest, "{label} exceeds the maximum count of {max_count}"));
    }
    Ok(())
}

fn validate_rest_commit_item_counts(requirements: &[serde_json::Value], updates: &[serde_json::Value]) -> S3Result<()> {
    validate_commit_item_count("commit requirements", requirements.len(), TABLE_CATALOG_COMMIT_REQUIREMENT_MAX_COUNT)?;
    validate_commit_item_count("commit updates", updates.len(), TABLE_CATALOG_COMMIT_UPDATE_MAX_COUNT)
}

fn next_catalog_id_for_updates(
    metadata: &serde_json::Value,
    updates: &[serde_json::Value],
    action: &str,
    array_key: &str,
    id_key: &str,
    initial_id: Option<i64>,
) -> S3Result<Option<i64>> {
    updates
        .iter()
        .any(|update| update.get("action").and_then(serde_json::Value::as_str) == Some(action))
        .then(|| next_array_object_i64(metadata, array_key, id_key, initial_id))
        .transpose()
}

fn take_catalog_assigned_id(next_id: &mut Option<i64>, label: &str) -> S3Result<i64> {
    let next_id = next_id
        .as_mut()
        .ok_or_else(|| s3_error!(InternalError, "catalog-assigned {label} state is missing"))?;
    let assigned_id = *next_id;
    *next_id = next_id
        .checked_add(1)
        .ok_or_else(|| s3_error!(InvalidRequest, "catalog-assigned {label} exceeds the signed 64-bit range"))?;
    Ok(assigned_id)
}

fn next_array_object_i64(metadata: &serde_json::Value, array_key: &str, id_key: &str, initial_id: Option<i64>) -> S3Result<i64> {
    match last_array_object_i64(metadata, array_key, id_key) {
        Ok(last_id) => last_id
            .checked_add(1)
            .ok_or_else(|| s3_error!(InvalidRequest, "metadata field {array_key} {id_key} exceeds the signed 64-bit range")),
        Err(_)
            if metadata
                .get(array_key)
                .and_then(serde_json::Value::as_array)
                .is_some_and(Vec::is_empty) =>
        {
            initial_id
                .ok_or_else(|| S3Error::from(ApiError::invalid_request(format!("metadata field {array_key} has no {id_key}"))))
        }
        Err(err) => Err(err),
    }
}

fn last_array_object_i64(metadata: &serde_json::Value, array_key: &str, id_key: &str) -> S3Result<i64> {
    let values = metadata
        .get(array_key)
        .and_then(serde_json::Value::as_array)
        .ok_or_else(|| s3_error!(InvalidRequest, "metadata field {array_key} must be an array"))?;
    values
        .iter()
        .filter_map(|value| value.get(id_key).and_then(serde_json::Value::as_i64))
        .max()
        .ok_or_else(|| s3_error!(InvalidRequest, "metadata field {array_key} has no {id_key}"))
}

fn resolve_last_added_update_id(
    requested_id: i64,
    last_added_id: Option<i64>,
    update_action: &str,
    required_action: &str,
) -> S3Result<i64> {
    if requested_id != -1 {
        return Ok(requested_id);
    }
    last_added_id.ok_or_else(|| s3_error!(InvalidRequest, "{update_action} id -1 requires a preceding {required_action} update"))
}

fn table_commit_operation(metadata: &serde_json::Value) -> String {
    metadata
        .get("snapshots")
        .and_then(serde_json::Value::as_array)
        .and_then(|snapshots| snapshots.last())
        .and_then(|snapshot| snapshot.get("summary"))
        .and_then(|summary| summary.get("operation"))
        .and_then(serde_json::Value::as_str)
        .unwrap_or("commit")
        .to_string()
}

fn namespace_entry_from_create_request(
    bucket: &str,
    request: CreateNamespaceRequest,
) -> S3Result<crate::table_catalog::NamespaceEntry> {
    let namespace = namespace_from_segments(&request.namespace)?;
    crate::table_catalog::validate_namespace_properties(&request.properties).map_err(catalog_store_error)?;
    Ok(crate::table_catalog::NamespaceEntry {
        version: crate::table_catalog::TABLE_CATALOG_ENTRY_VERSION,
        table_bucket: bucket.to_string(),
        namespace: namespace.public_name(),
        namespace_id: namespace.storage_id(),
        state: crate::table_catalog::TableCatalogEntryState::Active,
        properties: request.properties,
        created_at: None,
        updated_at: None,
    })
}

fn iceberg_rest_error(error_type: &'static str, status: StatusCode, message: impl Into<String>) -> S3Error {
    let mut err = S3Error::with_message(S3ErrorCode::Custom(error_type.into()), message.into());
    err.set_status_code(status);
    err
}

fn commit_requirement_failed(message: impl Into<String>) -> S3Error {
    iceberg_rest_error(ICEBERG_ERROR_COMMIT_FAILED, StatusCode::CONFLICT, message)
}

fn persisted_metadata_error(entity: &str) -> S3Error {
    iceberg_rest_error(
        ICEBERG_ERROR_REST,
        StatusCode::INTERNAL_SERVER_ERROR,
        format!("persisted {entity} metadata is invalid"),
    )
}

fn catalog_store_error(err: crate::table_catalog::TableCatalogStoreError) -> S3Error {
    match err {
        err @ crate::table_catalog::TableCatalogStoreError::Io { classification, .. } => {
            use crate::table_catalog::CatalogIoErrorKind;
            let (error_type, status, message) = match classification {
                CatalogIoErrorKind::Denied => (ICEBERG_ERROR_REST, StatusCode::FORBIDDEN, "catalog object access denied"),
                CatalogIoErrorKind::Conflict => (ICEBERG_ERROR_COMMIT_FAILED, StatusCode::CONFLICT, "catalog object changed"),
                CatalogIoErrorKind::Unavailable => (
                    ICEBERG_ERROR_REST,
                    StatusCode::SERVICE_UNAVAILABLE,
                    "catalog storage is temporarily unavailable",
                ),
                CatalogIoErrorKind::Internal => {
                    (ICEBERG_ERROR_REST, StatusCode::INTERNAL_SERVER_ERROR, "catalog storage operation failed")
                }
            };
            let mut response = iceberg_rest_error(error_type, status, message);
            response.set_source(Box::new(err));
            response
        }
        crate::table_catalog::TableCatalogStoreError::NotFound(message) => {
            iceberg_rest_error(ICEBERG_ERROR_NO_SUCH_RESOURCE, StatusCode::NOT_FOUND, message)
        }
        crate::table_catalog::TableCatalogStoreError::NamespaceNotFound(message) => {
            iceberg_rest_error(ICEBERG_ERROR_NO_SUCH_NAMESPACE, StatusCode::NOT_FOUND, message)
        }
        crate::table_catalog::TableCatalogStoreError::TableNotFound(message) => {
            iceberg_rest_error(ICEBERG_ERROR_NO_SUCH_TABLE, StatusCode::NOT_FOUND, message)
        }
        crate::table_catalog::TableCatalogStoreError::AlreadyExists(message) => {
            iceberg_rest_error(ICEBERG_ERROR_ALREADY_EXISTS, StatusCode::CONFLICT, message)
        }
        crate::table_catalog::TableCatalogStoreError::Conflict(message) => {
            iceberg_rest_error(ICEBERG_ERROR_COMMIT_FAILED, StatusCode::CONFLICT, message)
        }
        crate::table_catalog::TableCatalogStoreError::Invalid(message) => {
            iceberg_rest_error(ICEBERG_ERROR_BAD_REQUEST, StatusCode::BAD_REQUEST, message)
        }
        crate::table_catalog::TableCatalogStoreError::Unsupported(message) => {
            iceberg_rest_error(ICEBERG_ERROR_UNSUPPORTED_OPERATION, StatusCode::NOT_ACCEPTABLE, message)
        }
        crate::table_catalog::TableCatalogStoreError::Unavailable(_)
        | crate::table_catalog::TableCatalogStoreError::LockUnavailable { .. } => iceberg_rest_error(
            ICEBERG_ERROR_REST,
            StatusCode::SERVICE_UNAVAILABLE,
            "table catalog is temporarily unavailable",
        ),
        crate::table_catalog::TableCatalogStoreError::Internal(message) => {
            iceberg_rest_error(ICEBERG_ERROR_REST, StatusCode::INTERNAL_SERVER_ERROR, message)
        }
    }
}

fn table_identifier_from_request(
    identifier: RestTableIdentifier,
) -> S3Result<(crate::table_catalog::Namespace, crate::table_catalog::IdentifierSegment)> {
    let namespace = namespace_from_segments(&identifier.namespace)?;
    let table = crate::table_catalog::IdentifierSegment::parse(identifier.name)
        .map_err(|err| s3_error!(InvalidRequest, "invalid table name: {}", err))?;
    Ok((namespace, table))
}

fn catalog_store_conflict_error(err: crate::table_catalog::TableCatalogStoreError, conflict_type: &'static str) -> S3Error {
    match err {
        crate::table_catalog::TableCatalogStoreError::Conflict(message) => {
            iceberg_rest_error(conflict_type, StatusCode::CONFLICT, message)
        }
        err => catalog_store_error(err),
    }
}

fn catalog_store_already_exists_error(err: crate::table_catalog::TableCatalogStoreError) -> S3Error {
    catalog_store_conflict_error(err, ICEBERG_ERROR_ALREADY_EXISTS)
}

fn catalog_store_namespace_drop_error(err: crate::table_catalog::TableCatalogStoreError) -> S3Error {
    match err {
        crate::table_catalog::TableCatalogStoreError::NotFound(message) => {
            iceberg_rest_error(ICEBERG_ERROR_NO_SUCH_NAMESPACE, StatusCode::NOT_FOUND, message)
        }
        err => catalog_store_conflict_error(err, ICEBERG_ERROR_NAMESPACE_NOT_EMPTY),
    }
}

fn create_namespace_response<'a, S>(
    store: &'a S,
    bucket: &'a str,
    request: CreateNamespaceRequest,
    table_bucket_enabled: bool,
) -> BoxFuture<'a, S3Result<RestNamespaceResponse>>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
{
    Box::pin(async move {
        let entry = namespace_entry_from_create_request(bucket, request)?;
        ensure_table_bucket_entry(store, bucket, table_bucket_enabled).await?;
        store
            .create_namespace(entry.clone())
            .await
            .map_err(catalog_store_already_exists_error)?;
        namespace_response_from_entry(entry)
    })
}

fn list_namespaces_response<'a, S>(
    store: &'a S,
    bucket: &'a str,
    parent: Option<&'a crate::table_catalog::Namespace>,
    uri: &'a http::Uri,
) -> BoxFuture<'a, S3Result<RestListNamespacesResponse>>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
{
    Box::pin(async move {
        let parent_name = parent.map(crate::table_catalog::Namespace::public_name);
        let context = RestPageContext {
            resource: TABLE_CATALOG_NAMESPACE_RESOURCE_ROOT,
            warehouse: bucket,
            namespace: parent_name.as_deref(),
        };
        let pagination = rest_pagination_from_query(uri, context)?;
        let map_list_error = |err| match err {
            crate::table_catalog::TableCatalogStoreError::NotFound(message) => {
                iceberg_rest_error(ICEBERG_ERROR_NO_SUCH_NAMESPACE, StatusCode::NOT_FOUND, message)
            }
            err => catalog_store_error(err),
        };
        let page = match pagination.page_request() {
            Some((cursor, limit)) => store
                .list_namespace_children_page(bucket, parent_name.as_deref(), cursor, limit)
                .await
                .map_err(map_list_error)?,
            None => crate::table_catalog::TableCatalogListPage {
                entries: store
                    .list_namespace_children(bucket, parent_name.as_deref())
                    .await
                    .map_err(map_list_error)?,
                next_cursor: None,
            },
        };
        let next_page_token = pagination.next_page_token(page.next_cursor)?;
        let namespaces = page
            .entries
            .into_iter()
            .map(|entry| {
                crate::table_catalog::Namespace::parse(&entry.namespace)
                    .map(|namespace| namespace_segments(&namespace))
                    .map_err(|err| {
                        iceberg_rest_error(
                            ICEBERG_ERROR_REST,
                            StatusCode::INTERNAL_SERVER_ERROR,
                            format!("catalog namespace is invalid: {err}"),
                        )
                    })
            })
            .collect::<S3Result<Vec<_>>>()?;
        Ok(RestListNamespacesResponse {
            namespaces,
            next_page_token,
        })
    })
}

fn get_namespace_response<'a, S>(
    store: &'a S,
    bucket: &'a str,
    namespace: &'a crate::table_catalog::Namespace,
) -> BoxFuture<'a, S3Result<RestNamespaceResponse>>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
{
    Box::pin(async move {
        let Some(entry) = store
            .get_namespace(bucket, &namespace.public_name())
            .await
            .map_err(catalog_store_error)?
            .filter(|entry| entry.state == crate::table_catalog::TableCatalogEntryState::Active)
        else {
            return Err(iceberg_rest_error(
                ICEBERG_ERROR_NO_SUCH_NAMESPACE,
                StatusCode::NOT_FOUND,
                "namespace not found",
            ));
        };
        namespace_response_from_entry(entry)
    })
}

fn namespace_properties_update_from_request(
    request: UpdateNamespacePropertiesRequest,
) -> S3Result<crate::table_catalog::NamespacePropertiesUpdate> {
    crate::table_catalog::NamespacePropertiesUpdate::try_new(request.removals, request.updates).map_err(|err| match err {
        crate::table_catalog::NamespacePropertiesUpdateError::DuplicateRemoval(key) => iceberg_rest_error(
            ICEBERG_ERROR_BAD_REQUEST,
            StatusCode::BAD_REQUEST,
            format!("namespace property removal is repeated: {key}"),
        ),
        crate::table_catalog::NamespacePropertiesUpdateError::Overlap(key) => iceberg_rest_error(
            ICEBERG_ERROR_UNPROCESSABLE_ENTITY,
            StatusCode::UNPROCESSABLE_ENTITY,
            format!("namespace property cannot be removed and updated in the same request: {key}"),
        ),
    })
}

fn update_namespace_properties_response<'a, S>(
    store: &'a S,
    bucket: &'a str,
    namespace: &'a crate::table_catalog::Namespace,
    request: UpdateNamespacePropertiesRequest,
) -> BoxFuture<'a, S3Result<crate::table_catalog::NamespacePropertiesUpdateResult>>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
{
    Box::pin(async move {
        let update = namespace_properties_update_from_request(request)?;
        store
            .update_namespace_properties(bucket, &namespace.public_name(), update)
            .await
            .map_err(|err| match err {
                crate::table_catalog::TableCatalogStoreError::NotFound(message) => {
                    iceberg_rest_error(ICEBERG_ERROR_NO_SUCH_NAMESPACE, StatusCode::NOT_FOUND, message)
                }
                err => catalog_store_error(err),
            })
    })
}

fn namespace_exists_status<'a, S>(
    store: &'a S,
    bucket: &'a str,
    namespace: &'a crate::table_catalog::Namespace,
) -> BoxFuture<'a, S3Result<StatusCode>>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
{
    Box::pin(async move {
        let exists = store
            .get_namespace(bucket, &namespace.public_name())
            .await
            .map_err(catalog_store_error)?
            .is_some_and(|entry| entry.state == crate::table_catalog::TableCatalogEntryState::Active);
        Ok(exists_status(exists))
    })
}

fn drop_namespace_in_store<'a, S>(store: &'a S, bucket: &'a str, namespace: &'a str) -> BoxFuture<'a, S3Result<()>>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
{
    Box::pin(async move {
        store
            .drop_namespace(bucket, namespace)
            .await
            .map_err(catalog_store_namespace_drop_error)
    })
}

fn register_table_response<'a, S>(
    store: &'a S,
    metadata_backend: &'a impl crate::table_catalog::TableCatalogObjectBackend,
    bucket: &'a str,
    namespace: &'a crate::table_catalog::Namespace,
    request: RegisterTableRequest,
    table_bucket_enabled: bool,
) -> BoxFuture<'a, S3Result<RestLoadTableResponse>>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
{
    Box::pin(async move {
        let mut entry = table_entry_from_register_request(bucket, namespace, request)?;
        ensure_table_bucket_entry(store, bucket, table_bucket_enabled).await?;
        let metadata = read_table_metadata_json(metadata_backend, bucket, &entry.metadata_location).await?;
        validate_metadata_table_location_in_bucket(bucket, &metadata)?;
        adopt_registered_metadata_identity(&mut entry, &metadata)?;
        metadata_backend
            .authorize_table_warehouse_location(bucket, &entry.warehouse_location)
            .await
            .map_err(catalog_store_error)?;
        validate_table_metadata_snapshot_graph(metadata_backend, bucket, &entry, None, &metadata).await?;
        store
            .register_table_with_publication(entry.clone(), metadata_backend)
            .await
            .map_err(catalog_store_already_exists_error)?;
        Ok(load_table_response_from_entry(entry, metadata))
    })
}

fn create_table_response<'a, S>(
    store: &'a S,
    metadata_backend: &'a impl crate::table_catalog::TableCatalogObjectBackend,
    bucket: &'a str,
    namespace: &'a crate::table_catalog::Namespace,
    request: CreateTableRequest,
    table_bucket_enabled: bool,
) -> BoxFuture<'a, S3Result<RestCreateTableResponse>>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
{
    Box::pin(async move {
        let staged = request.stage_create;
        let (entry, metadata) = table_entry_from_create_table_request(bucket, namespace, request)?;
        if staged {
            if !table_bucket_enabled {
                return Err(S3Error::from(ApiError::invalid_request(format!("bucket {bucket} is not table-enabled"))));
            }
            get_namespace_response(store, bucket, namespace).await?;
            if store
                .load_table(bucket, &namespace.public_name(), &entry.table)
                .await
                .map_err(catalog_store_error)?
                .is_some()
                || store
                    .load_view(bucket, &namespace.public_name(), &entry.table)
                    .await
                    .map_err(catalog_store_error)?
                    .is_some()
            {
                return Err(iceberg_rest_error(
                    ICEBERG_ERROR_ALREADY_EXISTS,
                    StatusCode::CONFLICT,
                    format!("catalog object already exists: {}/{}/{}", bucket, namespace.public_name(), entry.table),
                ));
            }
            store
                .ensure_table_warehouse_location_available(&entry)
                .await
                .map_err(catalog_store_already_exists_error)?;
            return Ok(create_table_response_from_entry(entry, metadata, true));
        }
        ensure_table_bucket_entry(store, bucket, table_bucket_enabled).await?;
        crate::table_catalog::TableCommitPublication::begin_table_bucket(metadata_backend, bucket)
            .await
            .map_err(catalog_store_error)?;
        if !crate::table_catalog::TableCommitPublication::holds_table_bucket(metadata_backend, bucket) {
            return Err(catalog_store_error(crate::table_catalog::TableCatalogStoreError::Internal(
                "table creation requires a table-bucket publication fence".to_string(),
            )));
        }
        let _publication_completion = crate::table_catalog::TableCommitPublicationCompletion::new(metadata_backend);
        require_table_bucket_for_publication(store, bucket, metadata_backend).await?;
        let metadata_data = serde_json::to_vec(&metadata)
            .map_err(|err| s3_error!(InternalError, "failed to serialize initial table metadata: {}", err))?;
        metadata_backend
            .put_object_before_publication(
                bucket,
                &entry.metadata_location,
                metadata_data,
                crate::table_catalog::TableCatalogPutPrecondition::IfAbsent,
            )
            .await
            .map_err(catalog_store_already_exists_error)?;
        if let Err(err) = store.register_table_with_publication(entry.clone(), metadata_backend).await {
            remove_unpublished_initial_metadata(metadata_backend, bucket, &entry.metadata_location).await;
            return Err(catalog_store_already_exists_error(err));
        }
        Ok(create_table_response_from_entry(entry, metadata, false))
    })
}

fn create_view_response<'a, S>(
    store: &'a S,
    metadata_backend: &'a impl crate::table_catalog::TableCatalogObjectBackend,
    bucket: &'a str,
    namespace: &'a crate::table_catalog::Namespace,
    request: CreateViewRequest,
    table_bucket_enabled: bool,
) -> BoxFuture<'a, S3Result<RestLoadViewResponse>>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
{
    Box::pin(async move {
        let (entry, metadata) = view_entry_from_create_view_request(bucket, namespace, request)?;
        ensure_table_bucket_entry(store, bucket, table_bucket_enabled).await?;
        crate::table_catalog::TableCommitPublication::begin_table_bucket(metadata_backend, bucket)
            .await
            .map_err(catalog_store_error)?;
        if !crate::table_catalog::TableCommitPublication::holds_table_bucket(metadata_backend, bucket) {
            return Err(catalog_store_error(crate::table_catalog::TableCatalogStoreError::Internal(
                "view creation requires a table-bucket publication fence".to_string(),
            )));
        }
        let _publication_completion = crate::table_catalog::TableCommitPublicationCompletion::new(metadata_backend);
        require_table_bucket_for_publication(store, bucket, metadata_backend).await?;
        let metadata_data = serde_json::to_vec(&metadata)
            .map_err(|err| s3_error!(InternalError, "failed to serialize initial view metadata: {}", err))?;
        metadata_backend
            .put_object_before_publication(
                bucket,
                &entry.metadata_location,
                metadata_data,
                crate::table_catalog::TableCatalogPutPrecondition::IfAbsent,
            )
            .await
            .map_err(catalog_store_already_exists_error)?;
        if let Err(err) = store.create_view_with_publication(entry.clone(), metadata_backend).await {
            remove_unpublished_initial_metadata(metadata_backend, bucket, &entry.metadata_location).await;
            return Err(catalog_store_already_exists_error(err));
        }
        Ok(load_view_response_from_entry(entry, metadata))
    })
}

fn read_table_metadata_json<'a>(
    metadata_backend: &'a impl crate::table_catalog::TableCatalogObjectBackend,
    bucket: &'a str,
    metadata_location: &'a str,
) -> BoxFuture<'a, S3Result<serde_json::Value>> {
    Box::pin(async move {
        let Some(metadata) = crate::table_catalog::read_table_metadata_value(metadata_backend, bucket, metadata_location)
            .await
            .map_err(catalog_store_error)?
        else {
            return Err(s3_error!(InvalidRequest, "table metadata object not found: {metadata_location}"));
        };
        Ok(metadata)
    })
}

fn read_persisted_metadata_json<'a>(
    metadata_backend: &'a impl crate::table_catalog::TableCatalogObjectBackend,
    bucket: &'a str,
    metadata_location: &'a str,
    entity: &'a str,
) -> BoxFuture<'a, S3Result<serde_json::Value>> {
    Box::pin(async move {
        read_table_metadata_json(metadata_backend, bucket, metadata_location)
            .await
            .map_err(|_| persisted_metadata_error(entity))
    })
}

fn read_generated_table_metadata_json<'a>(
    metadata_backend: &'a impl crate::table_catalog::TableCatalogObjectBackend,
    bucket: &'a str,
    metadata_location: &'a str,
) -> BoxFuture<'a, S3Result<serde_json::Value>> {
    Box::pin(async move {
        let Some(metadata) = crate::table_catalog::read_table_metadata_value(metadata_backend, bucket, metadata_location)
            .await
            .map_err(generated_metadata_error)?
        else {
            return Err(iceberg_rest_error(
                ICEBERG_ERROR_REST,
                StatusCode::INTERNAL_SERVER_ERROR,
                "generated metadata object is missing",
            ));
        };
        Ok(metadata)
    })
}

fn validate_table_metadata_snapshot_graph<'a, B>(
    metadata_backend: &'a B,
    bucket: &'a str,
    entry: &'a crate::table_catalog::TableEntry,
    current_metadata: Option<&'a serde_json::Value>,
    metadata: &'a serde_json::Value,
) -> BoxFuture<'a, S3Result<()>>
where
    B: crate::table_catalog::TableCatalogObjectBackend,
{
    Box::pin(async move {
        validate_table_metadata_snapshot_graph_result(metadata_backend, bucket, entry, current_metadata, metadata)
            .await
            .map_err(catalog_store_error)
    })
}

fn validate_table_metadata_snapshot_graph_result<'a, B>(
    metadata_backend: &'a B,
    bucket: &'a str,
    entry: &'a crate::table_catalog::TableEntry,
    current_metadata: Option<&'a serde_json::Value>,
    metadata: &'a serde_json::Value,
) -> BoxFuture<'a, crate::table_catalog::TableCatalogStoreResult<()>>
where
    B: crate::table_catalog::TableCatalogObjectBackend,
{
    Box::pin(async move {
        let mut target_entry = entry.clone();
        target_entry.warehouse_location = crate::table_catalog::table_metadata_location(metadata)?.to_string();
        if crate::table_catalog::table_warehouse_object_prefix(&target_entry)?
            != crate::table_catalog::table_warehouse_object_prefix(entry)?
        {
            metadata_backend
                .authorize_table_warehouse_location(bucket, &target_entry.warehouse_location)
                .await?;
        }
        let context = crate::table_catalog::TableSnapshotGraphValidationContext::new(metadata_backend, bucket, &target_entry);
        crate::table_catalog::validate_table_snapshot_changes(&context, current_metadata, metadata).await
    })
}

fn validate_table_metadata_snapshot_graph_proof<'a, B>(
    metadata_backend: &'a B,
    bucket: &'a str,
    entry: &'a crate::table_catalog::TableEntry,
    current_metadata: Option<&'a serde_json::Value>,
    metadata: &'a serde_json::Value,
) -> BoxFuture<'a, crate::table_catalog::TableCatalogStoreResult<crate::table_catalog::ValidatedIcebergSnapshotGraph>>
where
    B: crate::table_catalog::TableCatalogObjectBackend + IcebergGraphPublication,
{
    Box::pin(async move {
        let mut target_entry = entry.clone();
        target_entry.warehouse_location = crate::table_catalog::table_metadata_location(metadata)?.to_owned();
        if crate::table_catalog::table_warehouse_object_prefix(&target_entry)?
            != crate::table_catalog::table_warehouse_object_prefix(entry)?
        {
            metadata_backend
                .authorize_table_warehouse_location(bucket, &target_entry.warehouse_location)
                .await?;
        }
        let context = crate::table_catalog::TableSnapshotGraphValidationContext::new(metadata_backend, bucket, &target_entry);
        crate::table_catalog::validate_table_snapshot_changes_with_publication(&context, current_metadata, metadata).await
    })
}

fn list_tables_response<'a, S>(
    store: &'a S,
    bucket: &'a str,
    namespace: &'a crate::table_catalog::Namespace,
    uri: &'a http::Uri,
) -> BoxFuture<'a, S3Result<RestListTablesResponse>>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
{
    Box::pin(async move {
        let namespace = namespace.public_name();
        let context = RestPageContext {
            resource: TABLE_CATALOG_TABLE_RESOURCE_ROOT,
            warehouse: bucket,
            namespace: Some(&namespace),
        };
        let pagination = rest_pagination_from_query(uri, context)?;
        let page = match pagination.page_request() {
            Some((cursor, limit)) => store
                .list_tables_page(bucket, &namespace, cursor, limit)
                .await
                .map_err(catalog_store_error)?,
            None => crate::table_catalog::TableCatalogListPage {
                entries: store.list_tables(bucket, &namespace).await.map_err(catalog_store_error)?,
                next_cursor: None,
            },
        };
        let next_page_token = pagination.next_page_token(page.next_cursor)?;
        list_tables_response_from_entries(page.entries, next_page_token)
    })
}

fn load_table_response<'a, S>(
    store: &'a S,
    metadata_backend: &'a impl crate::table_catalog::TableCatalogObjectBackend,
    bucket: &'a str,
    namespace: &'a crate::table_catalog::Namespace,
    table: &'a str,
) -> BoxFuture<'a, S3Result<RestLoadTableResponse>>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
{
    Box::pin(async move {
        let (entry, metadata) = load_table_entry_and_metadata(store, metadata_backend, bucket, namespace, table).await?;
        Ok(load_table_response_from_entry(entry, metadata))
    })
}

fn load_table_response_with_credentials<'a, S>(
    store: &'a S,
    metadata_backend: &'a impl crate::table_catalog::TableCatalogObjectBackend,
    bucket: &'a str,
    namespace: &'a crate::table_catalog::Namespace,
    table: &'a str,
    issuer: &'a dyn TableCredentialIssuer,
    principal: Option<&'a rustfs_credentials::Credentials>,
) -> BoxFuture<'a, S3Result<RestLoadTableResponse>>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
{
    Box::pin(async move {
        let (entry, metadata) = load_table_entry_and_metadata(store, metadata_backend, bucket, namespace, table).await?;
        let response = load_table_response_from_entry(entry.clone(), metadata);
        enrich_load_table_response_with_credentials(response, &entry, issuer, principal).await
    })
}

fn load_table_entry_and_metadata<'a, S>(
    store: &'a S,
    metadata_backend: &'a impl crate::table_catalog::TableCatalogObjectBackend,
    bucket: &'a str,
    namespace: &'a crate::table_catalog::Namespace,
    table: &'a str,
) -> BoxFuture<'a, S3Result<(crate::table_catalog::TableEntry, serde_json::Value)>>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
{
    Box::pin(async move {
        let Some(entry) = store
            .load_table(bucket, &namespace.public_name(), table)
            .await
            .map_err(catalog_store_error)?
        else {
            return Err(iceberg_rest_error(ICEBERG_ERROR_NO_SUCH_TABLE, StatusCode::NOT_FOUND, "table not found"));
        };
        let metadata = read_persisted_table_metadata_for_entry(metadata_backend, &entry, &entry.metadata_location, true).await?;
        Ok((entry, metadata))
    })
}

fn list_views_response<'a, S>(
    store: &'a S,
    bucket: &'a str,
    namespace: &'a crate::table_catalog::Namespace,
    uri: &'a http::Uri,
) -> BoxFuture<'a, S3Result<RestListViewsResponse>>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
{
    Box::pin(async move {
        let namespace = namespace.public_name();
        let context = RestPageContext {
            resource: TABLE_CATALOG_VIEW_RESOURCE_ROOT,
            warehouse: bucket,
            namespace: Some(&namespace),
        };
        let pagination = rest_pagination_from_query(uri, context)?;
        let page = match pagination.page_request() {
            Some((cursor, limit)) => store
                .list_views_page(bucket, &namespace, cursor, limit)
                .await
                .map_err(catalog_store_error)?,
            None => crate::table_catalog::TableCatalogListPage {
                entries: store.list_views(bucket, &namespace).await.map_err(catalog_store_error)?,
                next_cursor: None,
            },
        };
        let next_page_token = pagination.next_page_token(page.next_cursor)?;
        list_views_response_from_entries(page.entries, next_page_token)
    })
}

fn load_view_response<'a, S>(
    store: &'a S,
    metadata_backend: &'a impl crate::table_catalog::TableCatalogObjectBackend,
    bucket: &'a str,
    namespace: &'a crate::table_catalog::Namespace,
    view: &'a str,
) -> BoxFuture<'a, S3Result<RestLoadViewResponse>>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
{
    Box::pin(async move {
        let Some(entry) = store
            .load_view(bucket, &namespace.public_name(), view)
            .await
            .map_err(catalog_store_error)?
        else {
            return Err(iceberg_rest_error(ICEBERG_ERROR_NO_SUCH_VIEW, StatusCode::NOT_FOUND, "view not found"));
        };
        let view_name =
            crate::table_catalog::IdentifierSegment::parse(view.to_string()).map_err(|_| persisted_metadata_error("view"))?;
        if !crate::table_catalog::is_valid_view_metadata_location(namespace, &view_name, &entry.metadata_location) {
            return Err(persisted_metadata_error("view"));
        }
        let metadata = read_persisted_metadata_json(metadata_backend, bucket, &entry.metadata_location, "view").await?;
        validate_persisted_view_metadata(&entry, &metadata)?;
        Ok(load_view_response_from_entry(entry, metadata))
    })
}

fn view_exists_status<'a, S>(
    store: &'a S,
    bucket: &'a str,
    namespace: &'a crate::table_catalog::Namespace,
    view: &'a str,
) -> BoxFuture<'a, S3Result<StatusCode>>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
{
    Box::pin(async move {
        let exists = store
            .load_view(bucket, &namespace.public_name(), view)
            .await
            .map_err(catalog_store_error)?
            .is_some();
        Ok(exists_status(exists))
    })
}

fn replace_view_response<'a, S>(
    store: &'a S,
    metadata_backend: &'a impl crate::table_catalog::TableCatalogObjectBackend,
    bucket: &'a str,
    namespace: &'a crate::table_catalog::Namespace,
    view: &'a str,
    request: RestCommitViewRequest,
) -> BoxFuture<'a, S3Result<RestLoadViewResponse>>
where
    S: crate::table_catalog::TableCatalogStore + crate::table_catalog::IcebergCatalogCommit + ?Sized,
{
    Box::pin(async move {
        validate_rest_commit_item_counts(&request.requirements, &request.updates)?;
        validate_rest_commit_identifier(request.identifier.as_ref(), namespace, view)?;
        let Some(current) = store
            .load_view(bucket, &namespace.public_name(), view)
            .await
            .map_err(catalog_store_error)?
        else {
            return Err(iceberg_rest_error(ICEBERG_ERROR_NO_SUCH_VIEW, StatusCode::NOT_FOUND, "view not found"));
        };
        let view_name = crate::table_catalog::IdentifierSegment::parse(view.to_string())
            .map_err(|err| s3_error!(InvalidRequest, "invalid view name: {}", err))?;
        if !crate::table_catalog::is_valid_view_metadata_location(namespace, &view_name, &current.metadata_location) {
            return Err(persisted_metadata_error("view"));
        }
        let current_metadata = read_persisted_metadata_json(metadata_backend, bucket, &current.metadata_location, "view").await?;
        if request.new_metadata_location.is_some() {
            validate_persisted_view_metadata_identity(&current, &current_metadata)?;
        } else {
            validate_persisted_view_metadata(&current, &current_metadata)?;
        }
        validate_view_commit_requirements(&current_metadata, &request.requirements)?;
        let (next_metadata_location, next_metadata) = if let Some(new_metadata_location) = request.new_metadata_location {
            let new_metadata_location = table_metadata_location_for_catalog(bucket, &new_metadata_location)?;
            if !crate::table_catalog::is_valid_view_metadata_location(namespace, &view_name, &new_metadata_location) {
                return Err(s3_error!(InvalidRequest, "metadata location must be inside the view metadata directory"));
            }
            let target_metadata = read_table_metadata_json(metadata_backend, bucket, &new_metadata_location).await?;
            validate_supported_view_metadata(&target_metadata)?;
            validate_metadata_view_location_in_bucket(bucket, &target_metadata)?;
            validate_metadata_matches_current_view_metadata(&current_metadata, &target_metadata)?;
            (new_metadata_location, target_metadata)
        } else {
            let next_metadata = apply_view_commit_updates_at(current_metadata.clone(), &request.updates, current_time_millis())?;
            validate_metadata_view_location_in_bucket(bucket, &next_metadata)?;
            validate_metadata_matches_current_view_metadata(&current_metadata, &next_metadata)?;
            let (_, metadata_file_token) = standard_commit_ids(None);
            let next_generation = current.generation.saturating_add(1);
            let next_metadata_location = crate::table_catalog::default_view_metadata_file_path(
                namespace,
                &view_name,
                &next_metadata_file_name(next_generation, &metadata_file_token),
            );
            let next_metadata_data = serde_json::to_vec(&next_metadata)
                .map_err(|err| s3_error!(InternalError, "failed to serialize view metadata update: {}", err))?;
            metadata_backend
                .put_object(
                    bucket,
                    &next_metadata_location,
                    next_metadata_data,
                    crate::table_catalog::TableCatalogPutPrecondition::IfAbsent,
                )
                .await
                .map_err(catalog_store_error)?;
            (next_metadata_location, next_metadata)
        };

        let expected_metadata_location = request
            .expected_metadata_location
            .as_deref()
            .map(|location| table_metadata_location_for_catalog(bucket, location))
            .transpose()?
            .unwrap_or_else(|| current.metadata_location.clone());
        let table_bucket_fence_required = metadata_table_location(&next_metadata)? != current.warehouse_location;

        let result = store
            .replace_view_with_publication(
                crate::table_catalog::ViewCommitRequest {
                    table_bucket: bucket.to_string(),
                    namespace: namespace.public_name(),
                    view: view.to_string(),
                    expected_version_token: request
                        .expected_version_token
                        .unwrap_or_else(|| current.version_token.clone()),
                    expected_metadata_location,
                    new_metadata_location: next_metadata_location,
                },
                table_bucket_fence_required,
                metadata_backend,
            )
            .await
            .map_err(catalog_store_error)?;
        Ok(load_view_response_from_entry(result.view, next_metadata))
    })
}

fn table_exists_status<'a, S>(
    store: &'a S,
    bucket: &'a str,
    namespace: &'a crate::table_catalog::Namespace,
    table: &'a str,
) -> BoxFuture<'a, S3Result<StatusCode>>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
{
    Box::pin(async move {
        let exists = store
            .load_table(bucket, &namespace.public_name(), table)
            .await
            .map_err(catalog_store_error)?
            .is_some();
        Ok(exists_status(exists))
    })
}

fn load_credentials_response<'a, S>(
    store: &'a S,
    metadata_backend: &'a impl crate::table_catalog::TableCatalogObjectBackend,
    bucket: &'a str,
    namespace: &'a crate::table_catalog::Namespace,
    table: &'a str,
    issuer: &'a dyn TableCredentialIssuer,
    principal: Option<&'a rustfs_credentials::Credentials>,
) -> BoxFuture<'a, S3Result<RestLoadCredentialsResponse>>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
{
    Box::pin(async move {
        let Some(entry) = store
            .load_table(bucket, &namespace.public_name(), table)
            .await
            .map_err(catalog_store_error)?
        else {
            return Err(iceberg_rest_error(ICEBERG_ERROR_NO_SUCH_TABLE, StatusCode::NOT_FOUND, "table not found"));
        };
        let metadata = if issuer.enabled() {
            read_persisted_table_metadata_for_entry(metadata_backend, &entry, &entry.metadata_location, true).await?
        } else {
            serde_json::Value::Null
        };
        load_credentials_response_from_entry(&entry, &metadata, issuer, principal).await
    })
}

fn get_table_metadata_location_response<'a, S>(
    store: &'a S,
    bucket: &'a str,
    namespace: &'a crate::table_catalog::Namespace,
    table: &'a str,
) -> BoxFuture<'a, S3Result<TableMetadataLocationResponse>>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
{
    Box::pin(async move {
        let Some(entry) = store
            .load_table(bucket, &namespace.public_name(), table)
            .await
            .map_err(catalog_store_error)?
        else {
            return Err(iceberg_rest_error(ICEBERG_ERROR_NO_SUCH_TABLE, StatusCode::NOT_FOUND, "table not found"));
        };
        Ok(table_metadata_location_response_from_entry(entry))
    })
}

fn publish_table_commit<'a, S>(
    store: &'a S,
    metadata_backend: &'a (impl crate::table_catalog::TableCatalogObjectBackend + IcebergGraphPublication),
    table_bucket_fence_required: bool,
    request: crate::table_catalog::TableCommitRequest,
    graph: Option<crate::table_catalog::ValidatedIcebergSnapshotGraph>,
) -> BoxFuture<'a, S3Result<crate::table_catalog::TableCommitResult>>
where
    S: crate::table_catalog::TableCatalogStore + crate::table_catalog::IcebergCatalogCommit + ?Sized,
{
    Box::pin(async move {
        // Real request backends acquire the migration permit here, before the store chooses its
        // inline/child route. Nested publication reuses that same permit and preparation budget.
        let _bucket_publication_completion =
            if table_bucket_fence_required || metadata_backend.acquires_catalog_migration_read_permit() {
                metadata_backend
                    .begin_table_bucket_commit_publication(&request.table_bucket)
                    .await
                    .map_err(catalog_store_error)?;
                Some(crate::table_catalog::TableCommitPublicationCompletion::new(metadata_backend))
            } else {
                None
            };
        match graph {
            Some(graph) => {
                store
                    .commit_table_with_validated_graph(request, graph, metadata_backend)
                    .await
            }
            None => store.commit_table_with_publication(request, metadata_backend).await,
        }
        .map_err(catalog_store_error)
    })
}

fn update_table_metadata_location_response<'a, S>(
    store: &'a S,
    metadata_backend: &'a (impl crate::table_catalog::TableCatalogObjectBackend + IcebergGraphPublication),
    bucket: &'a str,
    namespace: &'a crate::table_catalog::Namespace,
    table: &'a str,
    request: UpdateTableMetadataLocationRequest,
) -> BoxFuture<'a, S3Result<TableMetadataLocationResponse>>
where
    S: crate::table_catalog::TableCatalogStore + crate::table_catalog::IcebergCatalogCommit + ?Sized,
{
    Box::pin(async move {
        let Some(current) = store
            .load_table(bucket, &namespace.public_name(), table)
            .await
            .map_err(catalog_store_error)?
        else {
            return Err(iceberg_rest_error(ICEBERG_ERROR_NO_SUCH_TABLE, StatusCode::NOT_FOUND, "table not found"));
        };
        let metadata_location = table_metadata_location_for_catalog(bucket, &request.metadata_location)?;
        if !crate::table_catalog::is_valid_table_metadata_location_for_entry(&current, &metadata_location) {
            return Err(s3_error!(InvalidRequest, "metadata location must be inside the table metadata directory"));
        }
        let existing_commit = table_commit_for_retry_ids(
            store,
            bucket,
            &current.table_id,
            request.commit_id.as_deref(),
            request.idempotency_key.as_deref(),
        )
        .await?;
        let previous_metadata_location = existing_commit
            .as_ref()
            .map_or_else(|| current.metadata_location.clone(), |commit| commit.previous_metadata_location.clone());
        let require_current_warehouse = existing_commit.is_none();
        let previous_metadata = read_persisted_table_metadata_for_entry(
            metadata_backend,
            &current,
            &previous_metadata_location,
            require_current_warehouse,
        )
        .await?;
        let target_metadata = read_table_metadata_json(metadata_backend, bucket, &metadata_location).await?;
        validate_metadata_table_location_in_bucket(bucket, &target_metadata)?;
        let table_bucket_fence_required = table_warehouse_location_changes(&current, &target_metadata)?;
        validate_metadata_matches_current_metadata(&previous_metadata, &target_metadata)?;
        let graph = validate_table_metadata_snapshot_graph_proof(
            metadata_backend,
            bucket,
            &current,
            Some(&previous_metadata),
            &target_metadata,
        )
        .await
        .map_err(catalog_store_error)?;
        let requirements = match existing_commit.as_ref() {
            Some(existing_commit) => replay_commit_requirements(existing_commit, &[], &target_metadata)?,
            None => Vec::new(),
        };
        let commit_id = existing_commit
            .as_ref()
            .map(|commit| commit.commit_id.clone())
            .or(request.commit_id)
            .or_else(|| request.idempotency_key.clone())
            .unwrap_or_else(|| Uuid::new_v4().to_string());
        let commit_request = crate::table_catalog::TableCommitRequest {
            table_bucket: bucket.to_string(),
            namespace: namespace.public_name(),
            table: table.to_string(),
            commit_id,
            idempotency_key: request.idempotency_key,
            operation: "update-metadata-location".to_string(),
            expected_version_token: request.version_token,
            expected_metadata_location: previous_metadata_location,
            new_metadata_location: metadata_location,
            requirements,
            writer: Some("rustfs-metadata-location-api".to_string()),
        };
        if let Some(existing_commit) = existing_commit.as_ref()
            && !crate::table_catalog::commit_log_matches_request(existing_commit, &commit_request, &current.table_id)
        {
            return Err(iceberg_rest_error(
                ICEBERG_ERROR_COMMIT_FAILED,
                StatusCode::CONFLICT,
                "commit retry does not match the original request",
            ));
        }
        let result =
            publish_table_commit(store, metadata_backend, table_bucket_fence_required, commit_request, Some(graph)).await?;
        Ok(table_metadata_location_response_from_entry(result.table))
    })
}

fn commit_table_response<'a, S>(
    store: &'a S,
    metadata_backend: &'a (impl crate::table_catalog::TableCatalogObjectBackend + IcebergGraphPublication),
    bucket: &'a str,
    namespace: &'a crate::table_catalog::Namespace,
    table: &'a str,
    mut request: RestCommitTableRequest,
) -> BoxFuture<'a, S3Result<RestCommitTableResponse>>
where
    S: crate::table_catalog::TableCatalogStore + crate::table_catalog::IcebergCatalogCommit + ?Sized,
{
    Box::pin(async move {
        validate_rest_commit_item_counts(&request.requirements, &request.updates)?;
        validate_rest_commit_identifier(request.identifier.as_ref(), namespace, table)?;
        if request.new_metadata_location.is_none() {
            return standard_commit_table_response(store, metadata_backend, bucket, namespace, table, request).await;
        }

        let Some(current) = store
            .load_table(bucket, &namespace.public_name(), table)
            .await
            .map_err(catalog_store_error)?
        else {
            return Err(iceberg_rest_error(ICEBERG_ERROR_NO_SUCH_TABLE, StatusCode::NOT_FOUND, "table not found"));
        };
        let existing_commit = table_commit_for_retry(store, bucket, &current.table_id, &request).await?;
        if request.commit_id.is_none()
            && let Some(existing_commit) = existing_commit.as_ref()
        {
            request.commit_id = Some(existing_commit.commit_id.clone());
        }
        let client_requirements = request.requirements.clone();
        let mut request = table_commit_request_from_rest_request(bucket, namespace, table, request)?;
        if !crate::table_catalog::is_valid_table_metadata_location_for_entry(&current, &request.new_metadata_location) {
            return Err(s3_error!(InvalidRequest, "metadata location must be inside the table metadata directory"));
        }
        let current_metadata =
            read_persisted_table_metadata_for_entry(metadata_backend, &current, &current.metadata_location, true).await?;
        let target_metadata = read_table_metadata_json(metadata_backend, bucket, &request.new_metadata_location).await?;
        validate_metadata_table_location_in_bucket(bucket, &target_metadata)?;
        let table_bucket_fence_required = table_warehouse_location_changes(&current, &target_metadata)?;
        if let Some(existing_commit) = existing_commit {
            request.requirements = replay_commit_requirements(&existing_commit, &client_requirements, &target_metadata)?;
            if !crate::table_catalog::commit_log_matches_request(&existing_commit, &request, &current.table_id) {
                return Err(iceberg_rest_error(
                    ICEBERG_ERROR_COMMIT_FAILED,
                    StatusCode::CONFLICT,
                    "commit retry does not match the original request",
                ));
            }
            let previous_metadata = read_persisted_table_metadata_for_entry(
                metadata_backend,
                &current,
                &existing_commit.previous_metadata_location,
                false,
            )
            .await?;
            validate_table_commit_requirements(&previous_metadata, &client_requirements)?;
            validate_metadata_matches_current_metadata(&previous_metadata, &target_metadata)?;
            let graph = validate_table_metadata_snapshot_graph_proof(
                metadata_backend,
                bucket,
                &current,
                Some(&previous_metadata),
                &target_metadata,
            )
            .await
            .map_err(catalog_store_error)?;
            let committed_metadata_location = request.new_metadata_location.clone();
            let result = publish_table_commit(store, metadata_backend, table_bucket_fence_required, request, Some(graph)).await?;
            return commit_table_replay_response(metadata_backend, bucket, result, &committed_metadata_location, target_metadata)
                .await;
        }
        validate_metadata_matches_current_metadata(&current_metadata, &target_metadata)?;
        validate_table_commit_requirements(&current_metadata, &client_requirements)?;
        let graph = validate_table_metadata_snapshot_graph_proof(
            metadata_backend,
            bucket,
            &current,
            Some(&current_metadata),
            &target_metadata,
        )
        .await
        .map_err(catalog_store_error)?;
        let result = publish_table_commit(store, metadata_backend, table_bucket_fence_required, request, Some(graph)).await?;
        Ok(commit_table_response_from_result(result, target_metadata))
    })
}

fn standard_commit_table_response<'a, S>(
    store: &'a S,
    metadata_backend: &'a (impl crate::table_catalog::TableCatalogObjectBackend + IcebergGraphPublication),
    bucket: &'a str,
    namespace: &'a crate::table_catalog::Namespace,
    table: &'a str,
    request: RestCommitTableRequest,
) -> BoxFuture<'a, S3Result<RestCommitTableResponse>>
where
    S: crate::table_catalog::TableCatalogStore + crate::table_catalog::IcebergCatalogCommit + ?Sized,
{
    Box::pin(async move {
        let current = store
            .load_table(bucket, &namespace.public_name(), table)
            .await
            .map_err(catalog_store_error)?;
        let Some(current) = current else {
            if request_has_assert_create_requirement(&request) {
                return commit_staged_table_create_response(store, metadata_backend, bucket, namespace, table, request).await;
            }
            return Err(iceberg_rest_error(ICEBERG_ERROR_NO_SUCH_TABLE, StatusCode::NOT_FOUND, "table not found"));
        };
        if let Some(response) =
            replay_standard_table_commit(store, metadata_backend, bucket, namespace, table, &current, &request).await?
        {
            return Ok(response);
        }
        let current_metadata =
            read_persisted_table_metadata_for_entry(metadata_backend, &current, &current.metadata_location, true).await?;
        validate_table_commit_requirements(&current_metadata, &request.requirements)?;
        let expected_metadata = current_metadata.clone();
        let previous_metadata_location = table_metadata_location_for_client(bucket, &current.metadata_location);
        let commit_timestamp_ms = current_time_millis();
        let mut next_metadata =
            apply_table_commit_updates_at(current_metadata, &request.updates, &previous_metadata_location, commit_timestamp_ms)?;
        validate_metadata_table_location_in_bucket(bucket, &next_metadata)?;
        validate_metadata_identity_matches_current_metadata(&expected_metadata, &next_metadata)?;
        let mut graph = validate_table_metadata_snapshot_graph_proof(
            metadata_backend,
            bucket,
            &current,
            Some(&expected_metadata),
            &next_metadata,
        )
        .await
        .map_err(|err| match err {
            crate::table_catalog::TableCatalogStoreError::Invalid(message) => s3_error!(InvalidRequest, "{}", message),
            err => catalog_store_error(err),
        })?;
        validate_table_snapshot_commit_conflicts(metadata_backend, bucket, &current, &expected_metadata, &request.updates)
            .await?;
        validate_metadata_matches_current_metadata(&expected_metadata, &next_metadata)?;
        let (commit_id, metadata_file_token) = standard_commit_ids(request.commit_id.or_else(|| request.idempotency_key.clone()));
        let next_generation = current.generation.saturating_add(1);
        let mut next_metadata_location = crate::table_catalog::table_metadata_file_path_for_entry(
            &current,
            &next_metadata_file_name(next_generation, &metadata_file_token),
        )
        .map_err(catalog_store_error)?;
        let mut using_table_scoped_location = false;
        loop {
            let metadata_data = serde_json::to_vec(&next_metadata)
                .map_err(|err| s3_error!(InternalError, "failed to serialize table metadata update: {}", err))?;
            match metadata_backend
                .put_object(
                    bucket,
                    &next_metadata_location,
                    metadata_data,
                    crate::table_catalog::TableCatalogPutPrecondition::IfAbsent,
                )
                .await
            {
                Ok(()) => {
                    let persisted_metadata =
                        read_generated_table_metadata_json(metadata_backend, bucket, &next_metadata_location).await?;
                    if persisted_metadata != next_metadata {
                        return Err(iceberg_rest_error(
                            ICEBERG_ERROR_COMMIT_FAILED,
                            StatusCode::CONFLICT,
                            "generated metadata changed before catalog publication",
                        ));
                    }
                    break;
                }
                Err(crate::table_catalog::TableCatalogStoreError::Conflict(_)) => {
                    let persisted_metadata =
                        read_generated_table_metadata_json(metadata_backend, bucket, &next_metadata_location).await?;
                    match compare_generated_metadata_with_standard_commit(
                        &persisted_metadata,
                        &expected_metadata,
                        &request.updates,
                        &previous_metadata_location,
                    )? {
                        GeneratedMetadataComparison::MatchingCommit => {
                            graph = graph
                                .rebind_after_matching_commit(&persisted_metadata)
                                .map_err(catalog_store_error)?;
                            next_metadata = persisted_metadata;
                            break;
                        }
                        GeneratedMetadataComparison::DifferentTable if using_table_scoped_location => {
                            return Err(iceberg_rest_error(
                                ICEBERG_ERROR_REST,
                                StatusCode::INTERNAL_SERVER_ERROR,
                                "table-scoped metadata location contains another table",
                            ));
                        }
                        GeneratedMetadataComparison::DifferentTable => {
                            next_metadata_location = crate::table_catalog::table_metadata_file_path_for_entry(
                                &current,
                                &table_scoped_metadata_file_name(next_generation, &current.table_id, &metadata_file_token),
                            )
                            .map_err(catalog_store_error)?;
                            using_table_scoped_location = true;
                        }
                    }
                }
                Err(err) => return Err(catalog_store_error(err)),
            }
        }
        let table_bucket_fence_required = table_warehouse_location_changes(&current, &next_metadata)?;

        let commit_request = crate::table_catalog::TableCommitRequest {
            table_bucket: bucket.to_string(),
            namespace: namespace.public_name(),
            table: table.to_string(),
            commit_id,
            idempotency_key: request.idempotency_key,
            operation: request.operation.unwrap_or_else(|| table_commit_operation(&next_metadata)),
            expected_version_token: current.version_token,
            expected_metadata_location: current.metadata_location,
            new_metadata_location: next_metadata_location,
            requirements: request.requirements,
            writer: request.writer,
        };
        let result =
            publish_table_commit(store, metadata_backend, table_bucket_fence_required, commit_request, Some(graph)).await?;
        Ok(commit_table_response_from_result(result, next_metadata))
    })
}

fn commit_staged_table_create_response<'a, S>(
    store: &'a S,
    metadata_backend: &'a impl crate::table_catalog::TableCatalogObjectBackend,
    bucket: &'a str,
    namespace: &'a crate::table_catalog::Namespace,
    table: &'a str,
    request: RestCommitTableRequest,
) -> BoxFuture<'a, S3Result<RestCommitTableResponse>>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
{
    Box::pin(async move {
        validate_create_table_commit_requirements(&request.requirements)?;
        get_namespace_response(store, bucket, namespace).await?;
        if store
            .load_view(bucket, &namespace.public_name(), table)
            .await
            .map_err(catalog_store_error)?
            .is_some()
        {
            return Err(iceberg_rest_error(
                ICEBERG_ERROR_ALREADY_EXISTS,
                StatusCode::CONFLICT,
                format!("catalog object already exists: {}/{}/{}", bucket, namespace.public_name(), table),
            ));
        }
        let commit_timestamp_ms = current_time_millis();
        let metadata = apply_table_create_updates_at(&request.updates, commit_timestamp_ms)?;
        validate_metadata_table_location_in_bucket(bucket, &metadata)?;

        let table = crate::table_catalog::IdentifierSegment::parse(table.to_string())
            .map_err(|err| S3Error::from(ApiError::invalid_request(format!("invalid table name: {err}"))))?;
        let (commit_id, _) = standard_commit_ids(request.commit_id.or(request.idempotency_key));
        let table_id = Uuid::new_v4().to_string();
        let metadata_location =
            crate::table_catalog::default_table_metadata_file_path(namespace, &table, &next_metadata_file_name(1, &table_id));
        let properties = serde_json::from_value::<BTreeMap<String, String>>(
            metadata
                .get("properties")
                .cloned()
                .unwrap_or_else(|| serde_json::Value::Object(serde_json::Map::new())),
        )
        .map_err(|_| S3Error::from(ApiError::invalid_request("table property values must be strings")))?;
        let mut entry = crate::table_catalog::TableEntry {
            vector_head_binding: None,
            vector_index_definition: None,
            vector_maintenance_binding: None,
            version: crate::table_catalog::TABLE_CATALOG_ENTRY_VERSION,
            table_bucket: bucket.to_string(),
            namespace: namespace.public_name(),
            table: table.as_str().to_string(),
            table_id,
            table_uuid: Uuid::new_v4().to_string(),
            format: "ICEBERG".to_string(),
            format_version: 1,
            warehouse_location: metadata_table_location(&metadata)?.to_string(),
            metadata_location,
            version_token: format!("token-{}", Uuid::new_v4()),
            generation: 1,
            state: crate::table_catalog::TableCatalogEntryState::Active,
            properties,
            created_at: None,
            updated_at: None,
        };
        adopt_registered_metadata_identity(&mut entry, &metadata)?;
        metadata_backend
            .authorize_table_warehouse_location(bucket, &entry.warehouse_location)
            .await
            .map_err(catalog_store_error)?;
        validate_table_metadata_snapshot_graph(metadata_backend, bucket, &entry, None, &metadata).await?;

        ensure_table_bucket_entry(store, bucket, true).await?;
        crate::table_catalog::TableCommitPublication::begin_table_bucket(metadata_backend, bucket)
            .await
            .map_err(catalog_store_error)?;
        if !crate::table_catalog::TableCommitPublication::holds_table_bucket(metadata_backend, bucket) {
            return Err(catalog_store_error(crate::table_catalog::TableCatalogStoreError::Internal(
                "staged table creation requires a table-bucket publication fence".to_string(),
            )));
        }
        let _publication_completion = crate::table_catalog::TableCommitPublicationCompletion::new(metadata_backend);
        require_table_bucket_for_publication(store, bucket, metadata_backend).await?;
        let metadata_data = serde_json::to_vec(&metadata).map_err(|err| {
            S3Error::with_message(S3ErrorCode::InternalError, format!("failed to serialize initial table metadata: {err}"))
        })?;
        metadata_backend
            .put_object_before_publication(
                bucket,
                &entry.metadata_location,
                metadata_data,
                crate::table_catalog::TableCatalogPutPrecondition::IfAbsent,
            )
            .await
            .map_err(catalog_store_already_exists_error)?;
        if let Err(err) = store.register_table_with_publication(entry.clone(), metadata_backend).await {
            remove_unpublished_initial_metadata(metadata_backend, bucket, &entry.metadata_location).await;
            return Err(catalog_store_already_exists_error(err));
        }

        Ok(RestCommitTableResponse {
            metadata_location: table_metadata_location_for_client(bucket, &entry.metadata_location),
            metadata: table_metadata_for_client(bucket, metadata),
            version_token: entry.version_token,
            generation: entry.generation,
            commit_id,
        })
    })
}

fn table_commit_for_retry<'a, S>(
    store: &'a S,
    bucket: &'a str,
    table_id: &'a str,
    request: &'a RestCommitTableRequest,
) -> BoxFuture<'a, S3Result<Option<crate::table_catalog::CommitLogEntry>>>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
{
    Box::pin(async move {
        table_commit_for_retry_ids(store, bucket, table_id, request.commit_id.as_deref(), request.idempotency_key.as_deref())
            .await
    })
}

fn table_commit_for_retry_ids<'a, S>(
    store: &'a S,
    bucket: &'a str,
    table_id: &'a str,
    commit_id: Option<&'a str>,
    idempotency_key: Option<&'a str>,
) -> BoxFuture<'a, S3Result<Option<crate::table_catalog::CommitLogEntry>>>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
{
    Box::pin(async move {
        let by_commit_id = match commit_id {
            Some(commit_id) => store
                .get_commit_by_id(bucket, table_id, commit_id)
                .await
                .map_err(catalog_store_error)?,
            None => None,
        };
        let by_idempotency_key = match idempotency_key {
            Some(idempotency_key) => store
                .get_commit_by_idempotency_key(bucket, table_id, idempotency_key)
                .await
                .map_err(catalog_store_error)?,
            None => None,
        };
        if let (Some(by_commit_id), Some(by_idempotency_key)) = (&by_commit_id, &by_idempotency_key)
            && !crate::table_catalog::commit_logs_share_recovery_payload(by_commit_id, by_idempotency_key)
        {
            return Err(iceberg_rest_error(
                ICEBERG_ERROR_COMMIT_FAILED,
                StatusCode::CONFLICT,
                "commit id and idempotency key identify different commit payloads",
            ));
        }
        Ok(by_commit_id.or(by_idempotency_key))
    })
}

fn replay_commit_requirements(
    commit: &crate::table_catalog::CommitLogEntry,
    client_requirements: &[serde_json::Value],
    target_metadata: &serde_json::Value,
) -> S3Result<Vec<serde_json::Value>> {
    if commit.requirements == client_requirements {
        return Ok(client_requirements.to_vec());
    }
    let mut requirements = client_requirements.to_vec();
    requirements.push(metadata_digest_requirement(target_metadata)?);
    if commit.requirements != requirements {
        return Err(iceberg_rest_error(
            ICEBERG_ERROR_COMMIT_FAILED,
            StatusCode::CONFLICT,
            "commit retry requirements do not match the original commit",
        ));
    }
    Ok(requirements)
}

fn commit_table_replay_response<'a>(
    metadata_backend: &'a impl crate::table_catalog::TableCatalogObjectBackend,
    bucket: &'a str,
    result: crate::table_catalog::TableCommitResult,
    committed_metadata_location: &'a str,
    committed_metadata: serde_json::Value,
) -> BoxFuture<'a, S3Result<RestCommitTableResponse>> {
    Box::pin(async move {
        let metadata = if result.table.metadata_location == committed_metadata_location {
            committed_metadata
        } else {
            if !crate::table_catalog::is_valid_table_metadata_location_for_entry(&result.table, &result.table.metadata_location) {
                return Err(iceberg_rest_error(
                    ICEBERG_ERROR_REST,
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "persisted table metadata location is outside the protected table metadata directory",
                ));
            }
            read_table_metadata_json(metadata_backend, bucket, &result.table.metadata_location).await?
        };
        validate_persisted_table_metadata(&result.table, &metadata, true)?;
        Ok(commit_table_response_from_result(result, metadata))
    })
}

fn replay_standard_table_commit<'a, S>(
    store: &'a S,
    metadata_backend: &'a (impl crate::table_catalog::TableCatalogObjectBackend + IcebergGraphPublication),
    bucket: &'a str,
    namespace: &'a crate::table_catalog::Namespace,
    table: &'a str,
    current: &'a crate::table_catalog::TableEntry,
    request: &'a RestCommitTableRequest,
) -> BoxFuture<'a, S3Result<Option<RestCommitTableResponse>>>
where
    S: crate::table_catalog::TableCatalogStore + crate::table_catalog::IcebergCatalogCommit + ?Sized,
{
    Box::pin(async move {
        let Some(commit) = table_commit_for_retry(store, bucket, &current.table_id, request).await? else {
            return Ok(None);
        };
        if request
            .commit_id
            .as_deref()
            .is_some_and(|commit_id| commit_id != commit.commit_id)
            || request.idempotency_key != commit.idempotency_key
            || request.writer != commit.writer
        {
            return Err(iceberg_rest_error(
                ICEBERG_ERROR_COMMIT_FAILED,
                StatusCode::CONFLICT,
                "commit retry does not match the original request",
            ));
        }

        let previous_metadata =
            read_persisted_table_metadata_for_entry(metadata_backend, current, &commit.previous_metadata_location, false).await?;
        validate_table_commit_requirements(&previous_metadata, &request.requirements)?;
        let target_metadata = read_table_metadata_json(metadata_backend, bucket, &commit.new_metadata_location).await?;
        validate_metadata_table_location_in_bucket(bucket, &target_metadata)?;
        let commit_timestamp_ms = target_metadata
            .get("last-updated-ms")
            .and_then(serde_json::Value::as_i64)
            .ok_or_else(|| s3_error!(InvalidRequest, "committed metadata is missing last-updated-ms"))?;
        let previous_metadata_location = table_metadata_location_for_client(bucket, &commit.previous_metadata_location);
        let rebuilt_metadata = apply_table_commit_updates_at(
            previous_metadata.clone(),
            &request.updates,
            &previous_metadata_location,
            commit_timestamp_ms,
        )?;
        if rebuilt_metadata != target_metadata {
            return Err(iceberg_rest_error(
                ICEBERG_ERROR_COMMIT_FAILED,
                StatusCode::CONFLICT,
                "commit retry updates do not match the original commit",
            ));
        }
        let operation = request
            .operation
            .clone()
            .unwrap_or_else(|| table_commit_operation(&target_metadata));
        if operation != commit.operation {
            return Err(iceberg_rest_error(
                ICEBERG_ERROR_COMMIT_FAILED,
                StatusCode::CONFLICT,
                "commit retry operation does not match the original commit",
            ));
        }
        let graph = if crate::table_catalog::table_matches_staged_base(current, &commit) {
            let graph = validate_table_metadata_snapshot_graph_proof(
                metadata_backend,
                bucket,
                current,
                Some(&previous_metadata),
                &target_metadata,
            )
            .await
            .map_err(|err| match err {
                crate::table_catalog::TableCatalogStoreError::Invalid(message) => s3_error!(InvalidRequest, "{}", message),
                err => catalog_store_error(err),
            })?;
            validate_table_snapshot_commit_conflicts(metadata_backend, bucket, current, &previous_metadata, &request.updates)
                .await?;
            Some(graph)
        } else {
            None
        };
        let requirements = replay_commit_requirements(&commit, &request.requirements, &target_metadata)?;
        let committed_metadata_location = commit.new_metadata_location.clone();
        let table_bucket_fence_required = table_warehouse_location_changes(current, &target_metadata)?;
        let result = publish_table_commit(
            store,
            metadata_backend,
            table_bucket_fence_required,
            crate::table_catalog::TableCommitRequest {
                table_bucket: bucket.to_string(),
                namespace: namespace.public_name(),
                table: table.to_string(),
                commit_id: commit.commit_id,
                idempotency_key: request.idempotency_key.clone(),
                operation,
                expected_version_token: commit.expected_version_token,
                expected_metadata_location: commit.previous_metadata_location,
                new_metadata_location: commit.new_metadata_location,
                requirements,
                writer: request.writer.clone(),
            },
            graph,
        )
        .await?;
        Ok(Some(
            commit_table_replay_response(metadata_backend, bucket, result, &committed_metadata_location, target_metadata).await?,
        ))
    })
}

fn drop_table_in_store<'a, S>(
    store: &'a S,
    bucket: &'a str,
    namespace: &'a crate::table_catalog::Namespace,
    table: &'a str,
) -> BoxFuture<'a, S3Result<()>>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
{
    Box::pin(async move {
        store
            .drop_table(bucket, &namespace.public_name(), table)
            .await
            .map_err(catalog_store_error)
    })
}

fn drop_view_in_store<'a, S>(
    store: &'a S,
    bucket: &'a str,
    namespace: &'a crate::table_catalog::Namespace,
    view: &'a str,
) -> BoxFuture<'a, S3Result<()>>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
{
    Box::pin(async move {
        store
            .drop_view(bucket, &namespace.public_name(), view)
            .await
            .map_err(catalog_store_error)
    })
}

fn table_metadata_maintenance_response<'a, B>(
    store: &'a crate::table_catalog::ObjectTableCatalogStore<B>,
    metadata_backend: &'a B,
    bucket: &'a str,
    namespace: &'a crate::table_catalog::Namespace,
    table: &'a str,
    request: TableMetadataMaintenanceRequest,
) -> BoxFuture<'a, S3Result<crate::table_catalog::TableMetadataMaintenanceReport>>
where
    B: crate::table_catalog::TableCatalogObjectBackend + Clone,
{
    Box::pin(async move {
        if request.delete && request.commit_snapshot_expiration {
            return Err(s3_error!(
                InvalidRequest,
                "snapshot expiration commit cannot be combined with metadata deletion"
            ));
        }
        if request.delete && request.commit_compaction {
            return Err(s3_error!(InvalidRequest, "compaction commit cannot be combined with metadata deletion"));
        }
        if request.commit_snapshot_expiration && request.commit_compaction {
            return Err(s3_error!(
                InvalidRequest,
                "compaction commit cannot be combined with snapshot expiration commit"
            ));
        }
        if request.commit_compaction && request.compaction.is_none() {
            return Err(s3_error!(InvalidRequest, "commit-compaction requires a compaction request"));
        }

        let snapshot_expiration_request = request.snapshot_expiration;
        let commit_snapshot_expiration = request.commit_snapshot_expiration;
        let compaction_request = request.compaction;
        let commit_compaction = request.commit_compaction;
        let compaction = match compaction_request {
            Some(config) if commit_compaction => {
                let publication_backend = TableCommitObjectBackend::preauthorized(metadata_backend.clone());
                Some(
                    store
                        .commit_table_compaction_with_publication(
                            &publication_backend,
                            &publication_backend,
                            bucket,
                            &namespace.public_name(),
                            table,
                            config,
                        )
                        .await
                        .map_err(catalog_store_error)?,
                )
            }
            Some(config) => Some(
                store
                    .plan_table_compaction(bucket, &namespace.public_name(), table, config)
                    .await
                    .map_err(catalog_store_error)?,
            ),
            None => None,
        };
        let (snapshot_expiration_plan, snapshot_publication_backend) = match snapshot_expiration_request {
            Some(config) if commit_snapshot_expiration => {
                let publication_backend = TableCommitObjectBackend::preauthorized(metadata_backend.clone());
                let plan = store
                    .plan_table_snapshot_expiration_with_backend(
                        &publication_backend,
                        bucket,
                        &namespace.public_name(),
                        table,
                        config,
                    )
                    .await
                    .map_err(catalog_store_error)?;
                (Some(plan), Some(publication_backend))
            }
            Some(config) => (
                Some(
                    store
                        .plan_table_snapshot_expiration(bucket, &namespace.public_name(), table, config)
                        .await
                        .map_err(catalog_store_error)?,
                ),
                None,
            ),
            None => (None, None),
        };
        let mut report = store
            .run_table_metadata_maintenance_with_retention(
                bucket,
                &namespace.public_name(),
                table,
                request.delete,
                Some("rustfs-admin".to_string()),
                request.retain_recent_metadata_files,
            )
            .await
            .map_err(catalog_store_error)?;
        let snapshot_expiration = match (snapshot_expiration_plan, snapshot_publication_backend) {
            (Some(plan), Some(publication_backend)) => Some(
                commit_table_snapshot_expiration_response(store, &publication_backend, bucket, namespace, table, plan).await?,
            ),
            (Some(plan), None) => Some(plan),
            (None, None) => None,
            (None, Some(_)) => {
                return Err(s3_error!(InternalError, "snapshot expiration publication state is missing its plan"));
            }
        };
        report.snapshot_expiration = snapshot_expiration;
        report.compaction = compaction;
        if report.snapshot_expiration.is_some() || report.compaction.is_some() {
            let committed_snapshot_expiration = report
                .snapshot_expiration
                .as_ref()
                .is_some_and(|snapshot_expiration| snapshot_expiration.committed_metadata_location.is_some());
            let committed_compaction = report
                .compaction
                .as_ref()
                .is_some_and(|compaction| compaction.committed_metadata_location.is_some());
            match store.put_table_metadata_maintenance_report(&report).await {
                Ok(()) => {}
                Err(err) if committed_snapshot_expiration || committed_compaction => {
                    tracing::warn!(
                        error = %err,
                        warehouse = bucket,
                        namespace = namespace.public_name(),
                        table,
                        "failed to persist table maintenance report after catalog maintenance commit"
                    );
                }
                Err(err) => return Err(catalog_store_error(err)),
            }
        }
        Ok(report)
    })
}

fn commit_table_snapshot_expiration_response<'a, B, M>(
    store: &'a crate::table_catalog::ObjectTableCatalogStore<B>,
    metadata_backend: &'a M,
    bucket: &'a str,
    namespace: &'a crate::table_catalog::Namespace,
    table: &'a str,
    mut report: crate::table_catalog::TableSnapshotExpirationReport,
) -> BoxFuture<'a, S3Result<crate::table_catalog::TableSnapshotExpirationReport>>
where
    B: crate::table_catalog::TableCatalogObjectBackend,
    M: crate::table_catalog::TableCatalogObjectBackend + IcebergGraphPublication,
{
    Box::pin(async move {
        let Some(current) = store
            .load_table(bucket, &namespace.public_name(), table)
            .await
            .map_err(catalog_store_error)?
        else {
            return Err(iceberg_rest_error(ICEBERG_ERROR_NO_SUCH_TABLE, StatusCode::NOT_FOUND, "table not found"));
        };
        if report.table_id != current.table_id || report.current_metadata_location != current.metadata_location {
            return Err(s3_error!(PreconditionFailed, "snapshot expiration plan is stale"));
        }
        if report.manual_review_count > 0 {
            return Err(s3_error!(InvalidRequest, "snapshot expiration plan requires manual review before commit"));
        }
        let expired_snapshot_ids = report
            .snapshot_reports
            .iter()
            .filter(|snapshot| snapshot.state == crate::table_catalog::TableSnapshotExpirationSnapshotState::ExpirationCandidate)
            .filter_map(|snapshot| snapshot.snapshot_id)
            .collect::<Vec<_>>();
        if expired_snapshot_ids.is_empty() {
            return Ok(report);
        }

        let current_metadata =
            read_persisted_table_metadata_for_entry(metadata_backend, &current, &current.metadata_location, true).await?;
        let updates = [serde_json::json!({
            "action": "remove-snapshots",
            "snapshot-ids": expired_snapshot_ids.clone()
        })];
        let previous_metadata_location = table_metadata_location_for_client(bucket, &current.metadata_location);
        let next_metadata = apply_table_commit_updates(current_metadata.clone(), &updates, &previous_metadata_location)?;
        validate_metadata_matches_current_metadata(&current_metadata, &next_metadata)?;
        validate_metadata_table_location_in_bucket(bucket, &next_metadata)?;
        let graph = validate_table_metadata_snapshot_graph_proof(
            metadata_backend,
            bucket,
            &current,
            Some(&current_metadata),
            &next_metadata,
        )
        .await
        .map_err(catalog_store_error)?;
        let (commit_id, metadata_file_token) = standard_commit_ids(None);
        let next_generation = current.generation.saturating_add(1);
        let next_metadata_location = crate::table_catalog::table_metadata_file_path_for_entry(
            &current,
            &next_metadata_file_name(next_generation, &metadata_file_token),
        )
        .map_err(catalog_store_error)?;
        let next_metadata_data = serde_json::to_vec(&next_metadata)
            .map_err(|err| s3_error!(InternalError, "failed to serialize snapshot expiration metadata: {}", err))?;
        metadata_backend
            .put_object(
                bucket,
                &next_metadata_location,
                next_metadata_data,
                crate::table_catalog::TableCatalogPutPrecondition::IfAbsent,
            )
            .await
            .map_err(catalog_store_error)?;
        let table_bucket_fence_required = table_warehouse_location_changes(&current, &next_metadata)?;

        let commit_request = crate::table_catalog::TableCommitRequest {
            table_bucket: bucket.to_string(),
            namespace: namespace.public_name(),
            table: table.to_string(),
            commit_id,
            idempotency_key: None,
            operation: "expire-snapshots".to_string(),
            expected_version_token: current.version_token,
            expected_metadata_location: current.metadata_location,
            new_metadata_location: next_metadata_location,
            requirements: Vec::new(),
            writer: Some("rustfs-maintenance".to_string()),
        };
        let result =
            publish_table_commit(store, metadata_backend, table_bucket_fence_required, commit_request, Some(graph)).await?;
        report.expired_snapshot_ids = expired_snapshot_ids;
        report.committed_metadata_location = Some(result.table.metadata_location);
        Ok(report)
    })
}

fn table_refs_response<'a, S>(
    store: &'a S,
    metadata_backend: &'a impl crate::table_catalog::TableCatalogObjectBackend,
    bucket: &'a str,
    namespace: &'a crate::table_catalog::Namespace,
    table: &'a str,
) -> BoxFuture<'a, S3Result<TableRefsResponse>>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
{
    Box::pin(async move {
        let Some(entry) = store
            .load_table(bucket, &namespace.public_name(), table)
            .await
            .map_err(catalog_store_error)?
        else {
            return Err(iceberg_rest_error(ICEBERG_ERROR_NO_SUCH_TABLE, StatusCode::NOT_FOUND, "table not found"));
        };
        let metadata = read_persisted_table_metadata_for_entry(metadata_backend, &entry, &entry.metadata_location, true).await?;
        let current_snapshot_id = metadata.get("current-snapshot-id").and_then(serde_json::Value::as_i64);
        let refs = metadata
            .get("refs")
            .and_then(serde_json::Value::as_object)
            .cloned()
            .unwrap_or_default()
            .into_iter()
            .collect::<BTreeMap<_, _>>();
        let protected_ref_count = refs
            .values()
            .filter(|reference| {
                reference
                    .get("snapshot-id")
                    .and_then(serde_json::Value::as_i64)
                    .is_some_and(|snapshot_id| Some(snapshot_id) != current_snapshot_id)
            })
            .count();
        let user_defined_ref_count = refs.keys().filter(|name| name.as_str() != "main").count();

        Ok(TableRefsResponse {
            table_bucket: bucket.to_string(),
            namespace: namespace.public_name(),
            table: table.to_string(),
            current_metadata_location: entry.metadata_location,
            current_snapshot_id,
            protected_ref_count,
            user_defined_ref_count,
            refs,
        })
    })
}

fn put_table_ref_response<'a, S>(
    store: &'a S,
    metadata_backend: &'a (impl crate::table_catalog::TableCatalogObjectBackend + IcebergGraphPublication),
    bucket: &'a str,
    namespace: &'a crate::table_catalog::Namespace,
    table: &'a str,
    ref_name: &'a str,
    request: PutTableRefRequest,
) -> BoxFuture<'a, S3Result<RestCommitTableResponse>>
where
    S: crate::table_catalog::TableCatalogStore + crate::table_catalog::IcebergCatalogCommit + ?Sized,
{
    Box::pin(async move {
        if !matches!(request.ref_type.as_str(), "branch" | "tag") {
            return Err(s3_error!(InvalidRequest, "snapshot ref type must be branch or tag"));
        }
        let mut update = serde_json::json!({
            "action": "set-snapshot-ref",
            "ref-name": ref_name,
            "type": request.ref_type,
            "snapshot-id": request.snapshot_id
        });
        if let Some(value) = request.min_snapshots_to_keep {
            update["min-snapshots-to-keep"] = serde_json::Value::from(value);
        }
        if let Some(value) = request.max_snapshot_age_ms {
            update["max-snapshot-age-ms"] = serde_json::Value::from(value);
        }
        if let Some(value) = request.max_ref_age_ms {
            update["max-ref-age-ms"] = serde_json::Value::from(value);
        }
        let mut requirements = Vec::new();
        if let Some(expected_snapshot_id) = request.expected_snapshot_id {
            requirements.push(serde_json::json!({
                "type": "assert-ref-snapshot-id",
                "ref": ref_name,
                "snapshot-id": expected_snapshot_id
            }));
        }
        standard_commit_table_response(
            store,
            metadata_backend,
            bucket,
            namespace,
            table,
            RestCommitTableRequest {
                identifier: None,
                commit_id: request.commit_id,
                idempotency_key: request.idempotency_key,
                operation: Some("set-snapshot-ref".to_string()),
                expected_version_token: None,
                expected_metadata_location: None,
                new_metadata_location: None,
                requirements,
                updates: vec![update],
                writer: request.writer.or_else(|| Some("rustfs-ref-api".to_string())),
            },
        )
        .await
    })
}

fn delete_table_ref_response<'a, S>(
    store: &'a S,
    metadata_backend: &'a (impl crate::table_catalog::TableCatalogObjectBackend + IcebergGraphPublication),
    bucket: &'a str,
    namespace: &'a crate::table_catalog::Namespace,
    table: &'a str,
    ref_name: &'a str,
    request: DeleteTableRefRequest,
) -> BoxFuture<'a, S3Result<RestCommitTableResponse>>
where
    S: crate::table_catalog::TableCatalogStore + crate::table_catalog::IcebergCatalogCommit + ?Sized,
{
    Box::pin(async move {
        if ref_name == "main" {
            return Err(s3_error!(InvalidRequest, "main snapshot ref cannot be deleted"));
        }
        let Some(entry) = store
            .load_table(bucket, &namespace.public_name(), table)
            .await
            .map_err(catalog_store_error)?
        else {
            return Err(iceberg_rest_error(ICEBERG_ERROR_NO_SUCH_TABLE, StatusCode::NOT_FOUND, "table not found"));
        };
        let metadata = read_persisted_table_metadata_for_entry(metadata_backend, &entry, &entry.metadata_location, true).await?;
        let reference = metadata
            .get("refs")
            .and_then(serde_json::Value::as_object)
            .and_then(|refs| refs.get(ref_name));
        if reference.is_some_and(snapshot_ref_has_explicit_retention) && !request.force {
            return Err(s3_error!(InvalidRequest, "snapshot ref has retention policy; force is required"));
        }
        let mut requirements = Vec::new();
        if let Some(expected_snapshot_id) = request.expected_snapshot_id {
            requirements.push(serde_json::json!({
                "type": "assert-ref-snapshot-id",
                "ref": ref_name,
                "snapshot-id": expected_snapshot_id
            }));
        }
        standard_commit_table_response(
            store,
            metadata_backend,
            bucket,
            namespace,
            table,
            RestCommitTableRequest {
                identifier: None,
                commit_id: request.commit_id,
                idempotency_key: request.idempotency_key,
                operation: Some("remove-snapshot-ref".to_string()),
                expected_version_token: None,
                expected_metadata_location: None,
                new_metadata_location: None,
                requirements,
                updates: vec![serde_json::json!({
                    "action": "remove-snapshot-ref",
                    "ref-name": ref_name
                })],
                writer: request.writer.or_else(|| Some("rustfs-ref-api".to_string())),
            },
        )
        .await
    })
}

fn snapshot_ref_has_explicit_retention(reference: &serde_json::Value) -> bool {
    reference.get("min-snapshots-to-keep").is_some()
        || reference.get("max-snapshot-age-ms").is_some()
        || reference.get("max-ref-age-ms").is_some()
}

fn external_catalog_bridge_response<'a, B>(
    store: &'a crate::table_catalog::ObjectTableCatalogStore<B>,
    bucket: &'a str,
    namespace: &'a crate::table_catalog::Namespace,
    table: &'a str,
) -> BoxFuture<'a, S3Result<ExternalCatalogBridgeResponse>>
where
    B: crate::table_catalog::TableCatalogObjectBackend,
{
    Box::pin(async move {
        let bridge = store
            .get_external_catalog_bridge(bucket, &namespace.public_name(), table)
            .await
            .map_err(catalog_store_error)?;
        Ok(external_catalog_bridge_response_from_entry(bucket, namespace, table, bridge))
    })
}

fn external_catalog_bridge_response_from_entry(
    bucket: &str,
    namespace: &crate::table_catalog::Namespace,
    table: &str,
    bridge: Option<crate::table_catalog::ExternalCatalogBridgeEntry>,
) -> ExternalCatalogBridgeResponse {
    let status = if bridge.is_some() {
        EXTERNAL_CATALOG_BRIDGE_STATUS_CONFIGURED
    } else {
        EXTERNAL_CATALOG_BRIDGE_STATUS_UNCONFIGURED
    };
    ExternalCatalogBridgeResponse {
        table_bucket: bucket.to_string(),
        namespace: namespace.public_name(),
        table: table.to_string(),
        status: status.to_string(),
        supported_import:
            "register/import an existing Iceberg metadata location into the RustFS catalog; operator-supplied external metadata sync is supported"
                .to_string(),
        capabilities: external_catalog_bridge_capabilities(),
        unsupported_bridges: Vec::new(),
        bridge: bridge.map(external_catalog_bridge_state_response),
    }
}

fn read_persisted_table_metadata_for_entry<'a>(
    metadata_backend: &'a impl crate::table_catalog::TableCatalogObjectBackend,
    entry: &'a crate::table_catalog::TableEntry,
    metadata_location: &'a str,
    require_current_warehouse: bool,
) -> BoxFuture<'a, S3Result<serde_json::Value>> {
    Box::pin(async move {
        validate_persisted_table_metadata_location(entry, metadata_location)?;
        let metadata = read_persisted_metadata_json(metadata_backend, &entry.table_bucket, metadata_location, "table").await?;
        validate_persisted_table_metadata(entry, &metadata, require_current_warehouse)?;
        Ok(metadata)
    })
}

fn external_catalog_bridge_capabilities() -> Vec<ExternalCatalogBridgeCapability> {
    EXTERNAL_CATALOG_BRIDGE_CAPABILITIES
        .iter()
        .map(|catalog| ExternalCatalogBridgeCapability {
            catalog: (*catalog).to_string(),
            status: EXTERNAL_CATALOG_BRIDGE_SUPPORTED_STATUS.to_string(),
            reason: EXTERNAL_CATALOG_BRIDGE_SUPPORTED_REASON.to_string(),
        })
        .collect()
}

fn external_catalog_bridge_state_response(
    entry: crate::table_catalog::ExternalCatalogBridgeEntry,
) -> ExternalCatalogBridgeStateResponse {
    ExternalCatalogBridgeStateResponse {
        catalog: entry.catalog,
        external_catalog_id: entry.external_catalog_id,
        external_namespace: entry.external_namespace,
        external_table: entry.external_table,
        external_table_uuid: entry.external_table_uuid,
        metadata_location: entry.metadata_location,
        external_version_token: entry.external_version_token,
        policy_mode: entry.policy_mode,
        credential_mode: entry.credential_mode,
        sync_mode: entry.sync_mode,
        rollback_strategy: entry.rollback_strategy,
        last_sync_status: entry.last_sync_status,
        last_synced_metadata_location: entry.last_synced_metadata_location,
        properties: entry.properties,
    }
}

fn validate_external_catalog_name(catalog: String) -> S3Result<String> {
    let catalog = catalog.trim().to_ascii_lowercase();
    if EXTERNAL_CATALOG_BRIDGE_CAPABILITIES.contains(&catalog.as_str()) {
        return Ok(catalog);
    }
    Err(s3_error!(InvalidRequest, "unsupported external catalog bridge: {catalog}"))
}

fn validate_external_catalog_field(field_name: &str, value: String) -> S3Result<String> {
    let value = value.trim().to_string();
    if value.is_empty() {
        return Err(s3_error!(InvalidRequest, "{} must not be empty", field_name));
    }
    if value.len() > 512 || value.chars().any(|ch| ch.is_control() || ch == '/' || ch == '\\') {
        return Err(s3_error!(InvalidRequest, "{} contains unsupported characters", field_name));
    }
    Ok(value)
}

fn validate_external_catalog_optional_field(field_name: &str, value: Option<String>) -> S3Result<Option<String>> {
    value
        .map(|value| validate_external_catalog_field(field_name, value))
        .transpose()
}

fn validate_external_catalog_mode(field_name: &str, value: Option<String>, default_value: &str) -> S3Result<String> {
    match value {
        Some(value) if value == default_value => Ok(value),
        Some(_) => Err(s3_error!(
            InvalidRequest,
            "{} must be {} until additional external catalog modes are implemented",
            field_name,
            default_value
        )),
        None => Ok(default_value.to_string()),
    }
}

fn validate_external_catalog_metadata_location(
    namespace: &crate::table_catalog::Namespace,
    table: &str,
    metadata_location: &str,
) -> S3Result<()> {
    let table = crate::table_catalog::IdentifierSegment::parse(table.to_string())
        .map_err(|err| s3_error!(InvalidRequest, "invalid table name: {}", err))?;
    if !crate::table_catalog::is_valid_table_metadata_location(namespace, &table, metadata_location) {
        return Err(s3_error!(InvalidRequest, "metadata location must be inside the table metadata directory"));
    }
    Ok(())
}

fn validate_external_catalog_metadata_uuid(
    request_table_uuid: Option<&str>,
    metadata: &serde_json::Value,
) -> S3Result<Option<String>> {
    let metadata_table_uuid = metadata_table_uuid(metadata)?;
    if let Some(request_table_uuid) = request_table_uuid
        && request_table_uuid != metadata_table_uuid
    {
        return Err(s3_error!(InvalidRequest, "external table uuid does not match table metadata table-uuid"));
    }
    Ok(Some(metadata_table_uuid.to_string()))
}

fn external_catalog_bridge_entry_from_request(
    bucket: &str,
    namespace: &crate::table_catalog::Namespace,
    table: &str,
    request: ExternalCatalogBridgeRequest,
) -> S3Result<crate::table_catalog::ExternalCatalogBridgeEntry> {
    let catalog = validate_external_catalog_name(request.catalog)?;
    let external_catalog_id = validate_external_catalog_optional_field("external catalog id", request.external_catalog_id)?;
    let external_namespace = validate_external_catalog_field("external namespace", request.external_namespace)?;
    let external_table = validate_external_catalog_field("external table", request.external_table)?;
    let external_table_uuid = validate_external_catalog_optional_field("external table uuid", request.external_table_uuid)?;
    let metadata_location = request
        .metadata_location
        .map(|metadata_location| table_metadata_location_for_catalog(bucket, &metadata_location))
        .transpose()?;
    if let Some(metadata_location) = metadata_location.as_deref() {
        validate_external_catalog_metadata_location(namespace, table, metadata_location)?;
    }
    Ok(crate::table_catalog::ExternalCatalogBridgeEntry {
        version: crate::table_catalog::TABLE_EXTERNAL_CATALOG_BRIDGE_VERSION,
        table_bucket: bucket.to_string(),
        namespace: namespace.public_name(),
        table: table.to_string(),
        catalog,
        external_catalog_id,
        external_namespace,
        external_table,
        external_table_uuid,
        metadata_location,
        external_version_token: validate_external_catalog_optional_field(
            "external version token",
            request.external_version_token,
        )?,
        policy_mode: validate_external_catalog_mode("policy mode", request.policy_mode, EXTERNAL_CATALOG_POLICY_MODE_RUSTFS)?,
        credential_mode: validate_external_catalog_mode(
            "credential mode",
            request.credential_mode,
            EXTERNAL_CATALOG_CREDENTIAL_MODE_RUSTFS,
        )?,
        sync_mode: validate_external_catalog_mode("sync mode", request.sync_mode, EXTERNAL_CATALOG_SYNC_MODE_MANUAL)?,
        rollback_strategy: EXTERNAL_CATALOG_ROLLBACK_RETAIN_CURRENT.to_string(),
        last_sync_status: None,
        last_synced_metadata_location: None,
        properties: request.properties,
        created_at: None,
        updated_at: None,
    })
}

fn external_catalog_bridge_entry_from_sync_request(
    bucket: &str,
    namespace: &crate::table_catalog::Namespace,
    table: &str,
    request: &ExternalCatalogBridgeSyncRequest,
    external_table_uuid: Option<String>,
) -> S3Result<crate::table_catalog::ExternalCatalogBridgeEntry> {
    let catalog = validate_external_catalog_name(request.catalog.clone())?;
    let external_catalog_id =
        validate_external_catalog_optional_field("external catalog id", request.external_catalog_id.clone())?;
    let external_namespace = validate_external_catalog_field("external namespace", request.external_namespace.clone())?;
    let external_table = validate_external_catalog_field("external table", request.external_table.clone())?;
    let external_version_token =
        validate_external_catalog_optional_field("external version token", request.external_version_token.clone())?;
    let rollback_strategy = validate_external_catalog_mode(
        "rollback strategy",
        request.rollback_strategy.clone(),
        EXTERNAL_CATALOG_ROLLBACK_RETAIN_CURRENT,
    )?;
    Ok(crate::table_catalog::ExternalCatalogBridgeEntry {
        version: crate::table_catalog::TABLE_EXTERNAL_CATALOG_BRIDGE_VERSION,
        table_bucket: bucket.to_string(),
        namespace: namespace.public_name(),
        table: table.to_string(),
        catalog,
        external_catalog_id,
        external_namespace,
        external_table,
        external_table_uuid,
        metadata_location: Some(request.metadata_location.clone()),
        external_version_token,
        policy_mode: validate_external_catalog_mode(
            "policy mode",
            request.policy_mode.clone(),
            EXTERNAL_CATALOG_POLICY_MODE_RUSTFS,
        )?,
        credential_mode: validate_external_catalog_mode(
            "credential mode",
            request.credential_mode.clone(),
            EXTERNAL_CATALOG_CREDENTIAL_MODE_RUSTFS,
        )?,
        sync_mode: EXTERNAL_CATALOG_SYNC_MODE_MANUAL.to_string(),
        rollback_strategy,
        last_sync_status: Some(EXTERNAL_CATALOG_BRIDGE_SYNC_STATUS.to_string()),
        last_synced_metadata_location: Some(request.metadata_location.clone()),
        properties: request.properties.clone(),
        created_at: None,
        updated_at: None,
    })
}

fn put_external_catalog_bridge_response<'a, B>(
    store: &'a crate::table_catalog::ObjectTableCatalogStore<B>,
    bucket: &'a str,
    namespace: &'a crate::table_catalog::Namespace,
    table: &'a str,
    request: ExternalCatalogBridgeRequest,
) -> BoxFuture<'a, S3Result<ExternalCatalogBridgeResponse>>
where
    B: crate::table_catalog::TableCatalogObjectBackend,
{
    Box::pin(async move {
        let entry = external_catalog_bridge_entry_from_request(bucket, namespace, table, request)?;
        let entry = store.put_external_catalog_bridge(entry).await.map_err(catalog_store_error)?;
        Ok(external_catalog_bridge_response_from_entry(bucket, namespace, table, Some(entry)))
    })
}

fn sync_external_catalog_bridge_response<'a, B, M>(
    store: &'a crate::table_catalog::ObjectTableCatalogStore<B>,
    metadata_backend: &'a M,
    bucket: &'a str,
    namespace: &'a crate::table_catalog::Namespace,
    table: &'a str,
    request: ExternalCatalogBridgeSyncRequest,
    table_bucket_enabled: bool,
) -> BoxFuture<'a, S3Result<ExternalCatalogBridgeSyncResponse>>
where
    B: crate::table_catalog::TableCatalogObjectBackend,
    M: crate::table_catalog::TableCatalogObjectBackend + IcebergGraphPublication,
{
    Box::pin(async move {
        let mut request = request;
        request.metadata_location = table_metadata_location_for_catalog(bucket, &request.metadata_location)?;
        request.expected_metadata_location = request
            .expected_metadata_location
            .map(|metadata_location| table_metadata_location_for_catalog(bucket, &metadata_location))
            .transpose()?;
        ensure_table_bucket_entry(store, bucket, table_bucket_enabled).await?;
        validate_external_catalog_metadata_location(namespace, table, &request.metadata_location)?;
        let target_metadata = read_table_metadata_json(metadata_backend, bucket, &request.metadata_location).await?;
        validate_metadata_table_location_in_bucket(bucket, &target_metadata)?;
        let external_table_uuid =
            validate_external_catalog_metadata_uuid(request.external_table_uuid.as_deref(), &target_metadata)?;
        let (action, table_response) = if let Some(current) = store
            .load_table(bucket, &namespace.public_name(), table)
            .await
            .map_err(catalog_store_error)?
        {
            let expected_version_token = request
                .expected_version_token
                .clone()
                .ok_or_else(|| s3_error!(InvalidRequest, "external catalog sync requires expected-version-token"))?;
            let expected_metadata_location = request
                .expected_metadata_location
                .clone()
                .ok_or_else(|| s3_error!(InvalidRequest, "external catalog sync requires expected-metadata-location"))?;
            let current_metadata =
                read_persisted_table_metadata_for_entry(metadata_backend, &current, &current.metadata_location, true).await?;
            validate_metadata_matches_current_metadata(&current_metadata, &target_metadata)?;
            let graph = validate_table_metadata_snapshot_graph_proof(
                metadata_backend,
                bucket,
                &current,
                Some(&current_metadata),
                &target_metadata,
            )
            .await
            .map_err(catalog_store_error)?;
            let table_bucket_fence_required = table_warehouse_location_changes(&current, &target_metadata)?;
            let result = publish_table_commit(
                store,
                metadata_backend,
                table_bucket_fence_required,
                crate::table_catalog::TableCommitRequest {
                    table_bucket: bucket.to_string(),
                    namespace: namespace.public_name(),
                    table: table.to_string(),
                    commit_id: request.commit_id.clone().unwrap_or_else(|| Uuid::new_v4().to_string()),
                    idempotency_key: request.idempotency_key.clone(),
                    operation: EXTERNAL_CATALOG_SYNC_OPERATION.to_string(),
                    expected_version_token,
                    expected_metadata_location,
                    new_metadata_location: request.metadata_location.clone(),
                    requirements: Vec::new(),
                    writer: Some(EXTERNAL_CATALOG_SYNC_WRITER.to_string()),
                },
                Some(graph),
            )
            .await?;
            (
                EXTERNAL_CATALOG_ACTION_COMMITTED.to_string(),
                load_table_response_from_entry(result.table, target_metadata),
            )
        } else {
            if request.expected_version_token.is_some() || request.expected_metadata_location.is_some() {
                return Err(s3_error!(
                    InvalidRequest,
                    "external catalog sync cannot use expected table state when registering a missing table"
                ));
            }
            let mut entry = table_entry_from_import_request(
                bucket,
                namespace,
                table,
                CatalogImportRequest {
                    metadata_location: request.metadata_location.clone(),
                    properties: request.properties.clone(),
                },
            )?;
            adopt_registered_metadata_identity(&mut entry, &target_metadata)?;
            metadata_backend
                .authorize_table_warehouse_location(bucket, &entry.warehouse_location)
                .await
                .map_err(catalog_store_error)?;
            validate_table_metadata_snapshot_graph(metadata_backend, bucket, &entry, None, &target_metadata).await?;
            store
                .register_table_with_publication(entry.clone(), metadata_backend)
                .await
                .map_err(catalog_store_error)?;
            (
                EXTERNAL_CATALOG_ACTION_REGISTERED.to_string(),
                load_table_response_from_entry(entry, target_metadata),
            )
        };

        let bridge_entry =
            external_catalog_bridge_entry_from_sync_request(bucket, namespace, table, &request, external_table_uuid)?;
        let bridge_entry = store
            .put_external_catalog_bridge(bridge_entry)
            .await
            .map_err(catalog_store_error)?;
        Ok(ExternalCatalogBridgeSyncResponse {
            action,
            table: table_response,
            bridge: external_catalog_bridge_response_from_entry(bucket, namespace, table, Some(bridge_entry)),
        })
    })
}

fn catalog_import_response<'a, S, B>(
    store: &'a S,
    metadata_backend: &'a B,
    bucket: &'a str,
    namespace: &'a crate::table_catalog::Namespace,
    table: &'a str,
    request: CatalogImportRequest,
    table_bucket_enabled: bool,
) -> BoxFuture<'a, S3Result<RestLoadTableResponse>>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
    B: crate::table_catalog::TableCatalogObjectBackend,
{
    Box::pin(async move {
        let started = Instant::now();
        let result = async {
            ensure_table_bucket_entry(store, bucket, table_bucket_enabled).await?;
            let mut entry = table_entry_from_import_request(bucket, namespace, table, request)?;
            let metadata = read_table_metadata_json(metadata_backend, bucket, &entry.metadata_location).await?;
            validate_metadata_table_location_in_bucket(bucket, &metadata)?;
            adopt_registered_metadata_identity(&mut entry, &metadata)?;
            metadata_backend
                .authorize_table_warehouse_location(bucket, &entry.warehouse_location)
                .await
                .map_err(catalog_store_error)?;
            validate_table_metadata_snapshot_graph(metadata_backend, bucket, &entry, None, &metadata).await?;
            if let Some(existing) = store
                .load_table(bucket, &namespace.public_name(), table)
                .await
                .map_err(catalog_store_error)?
            {
                if existing.table_uuid == entry.table_uuid
                    && existing.metadata_location == entry.metadata_location
                    && existing.warehouse_location == entry.warehouse_location
                {
                    return Ok(load_table_response_from_entry(existing, metadata));
                }
                return Err(s3_error!(
                    PreconditionFailed,
                    "catalog import target already exists with different table identity or metadata pointer"
                ));
            }
            store
                .register_table_with_publication(entry.clone(), metadata_backend)
                .await
                .map_err(catalog_store_error)?;
            Ok(load_table_response_from_entry(entry, metadata))
        }
        .await;
        record_table_catalog_admin_operation_result("import", bucket, &namespace.public_name(), table, started, &result);
        result
    })
}

fn rollback_table_response<'a, S>(
    store: &'a S,
    metadata_backend: &'a (impl crate::table_catalog::TableCatalogObjectBackend + IcebergGraphPublication),
    bucket: &'a str,
    namespace: &'a crate::table_catalog::Namespace,
    table: &'a str,
    request: RollbackTableRequest,
) -> BoxFuture<'a, S3Result<RestCommitTableResponse>>
where
    S: crate::table_catalog::TableCatalogStore + crate::table_catalog::IcebergCatalogCommit + ?Sized,
{
    Box::pin(async move {
        let started = Instant::now();
        let result = async {
            let Some(current) = store
                .load_table(bucket, &namespace.public_name(), table)
                .await
                .map_err(catalog_store_error)?
            else {
                return Err(iceberg_rest_error(ICEBERG_ERROR_NO_SUCH_TABLE, StatusCode::NOT_FOUND, "table not found"));
            };
            let metadata_location = table_metadata_location_for_catalog(bucket, &request.metadata_location)?;
            if !crate::table_catalog::is_valid_table_metadata_location_for_entry(&current, &metadata_location) {
                return Err(s3_error!(InvalidRequest, "metadata location must be inside the table metadata directory"));
            }
            let current_metadata =
                read_persisted_table_metadata_for_entry(metadata_backend, &current, &current.metadata_location, true).await?;
            let target_metadata = read_table_metadata_json(metadata_backend, bucket, &metadata_location).await?;
            validate_metadata_table_location_in_bucket(bucket, &target_metadata)?;
            validate_metadata_matches_current_metadata(&current_metadata, &target_metadata)?;
            let graph = validate_table_metadata_snapshot_graph_proof(metadata_backend, bucket, &current, None, &target_metadata)
                .await
                .map_err(catalog_store_error)?;
            let table_bucket_fence_required = table_warehouse_location_changes(&current, &target_metadata)?;
            let commit_request = crate::table_catalog::TableCommitRequest {
                table_bucket: bucket.to_string(),
                namespace: namespace.public_name(),
                table: table.to_string(),
                commit_id: request.commit_id.unwrap_or_else(|| Uuid::new_v4().to_string()),
                idempotency_key: request.idempotency_key,
                operation: "rollback".to_string(),
                expected_version_token: request.version_token,
                expected_metadata_location: current.metadata_location,
                new_metadata_location: metadata_location,
                requirements: Vec::new(),
                writer: Some("rustfs-catalog-rollback-api".to_string()),
            };
            let result =
                publish_table_commit(store, metadata_backend, table_bucket_fence_required, commit_request, Some(graph)).await?;
            Ok(commit_table_response_from_result(result, target_metadata))
        }
        .await;
        record_table_catalog_admin_operation_result("rollback", bucket, &namespace.public_name(), table, started, &result);
        result
    })
}

#[cfg(test)]
mod tests;
