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

//! Thin HTTP / `AdminOperation` routing and authentication adapters for S3 Tables & Iceberg REST.
//! All business orchestration, metadata validation, STS credential vending, and commit publication
//! fencing live in [`crate::app::table_usecase`].

use crate::admin::operation::{AdminRequest, AdminResponse};
use crate::admin::runtime_sources;
use crate::admin::utils::owned_empty_response;
use crate::admin::{
    auth::{AdminResourceScope, check_admin_key_valid_with_context, validate_admin_action_with_bucket_object_for_iam},
    router::{AdminOperation, S3Router},
};
use crate::app::table_usecase::*;
use crate::auth::get_session_token;
use crate::error::ApiError;
use crate::table_catalog::{IcebergConfiguredCatalogBackupExt, IcebergConfiguredTableMaintenanceExt, TableCatalogStore};
use futures::future::BoxFuture;
use http::header::CONTENT_TYPE;
use http::{HeaderMap, HeaderValue, StatusCode};
use hyper::Method;
use matchit::Params;
use rustfs_policy::policy::action::{Action, AdminAction, S3Action};
use rustfs_s3_types::{Body, S3Error, S3ErrorCode, S3Result, s3_error};
use serde::Serialize;
use std::sync::Arc;
use std::time::Instant;

mod config;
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

impl IamTableCredentialIssuer {
    pub(super) fn from_request(req: &AdminRequest) -> S3Result<Self> {
        Self::from_envelope(req.envelope())
    }
}

impl TableCommitRequestAuthorizer for AdminRequest {
    fn authorize_s3_actions<'a>(
        &'a mut self,
        bucket: &'a str,
        object: &'a str,
        actions: &'a [S3Action],
    ) -> BoxFuture<'a, S3Result<()>> {
        authorize_table_catalog_s3_actions(self, bucket, object, actions)
    }

    fn authorize_warehouse_location<'a>(&'a self, table_bucket: &'a str, location: &'a str) -> BoxFuture<'a, S3Result<()>> {
        authorize_table_warehouse_location_request(self, table_bucket, location)
    }

    fn authorize_view_warehouse_location<'a>(&'a self, table_bucket: &'a str, location: &'a str) -> BoxFuture<'a, S3Result<()>> {
        authorize_view_warehouse_location_request(self, table_bucket, location)
    }
}

impl<B> TableCommitObjectBackend<B>
where
    B: crate::table_catalog::TableCatalogObjectBackend,
{
    pub(super) fn for_request(backend: B, req: AdminRequest) -> Self {
        Self::for_authorizer(backend, req)
    }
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

fn payload_into_admin_response(payload: RestMutationResponsePayload) -> S3Result<AdminResponse> {
    match payload {
        RestMutationResponsePayload::Json(body) if payload_contains_sensitive_storage_credentials(&body) => {
            build_sensitive_json_response(StatusCode::OK, &body)
        }
        RestMutationResponsePayload::Json(body) => build_json_response(StatusCode::OK, &body),
        RestMutationResponsePayload::EmptyNoContent => Ok(owned_empty_response(StatusCode::NO_CONTENT)),
    }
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
    let payload = execute_rest_catalog_mutation_payload(store, descriptor, mutate).await?;
    payload_into_admin_response(payload)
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

fn authorize_view_warehouse_location_request<'a>(
    req: &'a AdminRequest,
    bucket: &'a str,
    location: &'a str,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        let principal = table_catalog_request_principal(req).await?;
        authorize_view_warehouse_location_for_principal(req, &principal, bucket, location).await
    })
}

fn authorize_view_warehouse_location_for_principal<'a>(
    req: &'a AdminRequest,
    principal: &'a TableCatalogRequestPrincipal,
    bucket: &'a str,
    location: &'a str,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        let prefix =
            crate::table_catalog::view_warehouse_object_prefix_from_location(bucket, location).map_err(catalog_store_error)?;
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
        compute_principal_idempotency_scope(&self.credentials, self.owner)
    }
}

fn install_table_catalog_s3_request_info(req: &mut AdminRequest, principal: &TableCatalogRequestPrincipal) -> S3Result<()> {
    install_s3_request_info_on_envelope(req.envelope_mut(), &principal.credentials, principal.owner)
}

fn authorize_table_catalog_s3_actions<'a>(
    req: &'a mut AdminRequest,
    bucket: &'a str,
    object: &'a str,
    actions: &'a [S3Action],
) -> BoxFuture<'a, S3Result<()>> {
    authorize_s3_actions_on_envelope(req.envelope_mut(), bucket, object, actions)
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

fn warehouse_from_params(params: &Params<'_, '_>) -> S3Result<String> {
    validate_warehouse_bucket_name(params.get("warehouse").unwrap_or(""))
}

fn namespace_path_from_params(params: &Params<'_, '_>) -> S3Result<(String, crate::table_catalog::Namespace)> {
    let warehouse = warehouse_from_params(params)?;
    let namespace = namespace_from_path_value(params.get("namespace").unwrap_or(""))?;
    Ok((warehouse, namespace))
}

fn table_path_from_params(params: &Params<'_, '_>) -> S3Result<(String, crate::table_catalog::Namespace, String)> {
    let (warehouse, namespace) = namespace_path_from_params(params)?;
    let table = params.get("table").unwrap_or("");
    crate::table_catalog::IdentifierSegment::parse(table.to_string())
        .map_err(|err| s3_error!(InvalidRequest, "invalid table name: {}", err))?;
    Ok((warehouse, namespace, table.to_string()))
}

fn view_path_from_params(params: &Params<'_, '_>) -> S3Result<(String, crate::table_catalog::Namespace, String)> {
    let (warehouse, namespace) = namespace_path_from_params(params)?;
    let view = params.get("view").unwrap_or("");
    crate::table_catalog::IdentifierSegment::parse(view.to_string())
        .map_err(|err| s3_error!(InvalidRequest, "invalid view name: {}", err))?;
    Ok((warehouse, namespace, view.to_string()))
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

#[cfg(test)]
mod tests;
