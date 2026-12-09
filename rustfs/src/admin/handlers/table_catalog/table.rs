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
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};

pub struct RestListTablesHandler {}

#[async_trait::async_trait]
impl Operation for RestListTablesHandler {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let warehouse = warehouse_from_params(&params)?;
        let namespace = namespace_from_params(&params)?;
        let resource = TableCatalogResource::namespace(&warehouse, &namespace);
        authorize_table_catalog_resource_request(&req, &resource, AdminAction::GetTableAction).await?;
        ensure_table_bucket_enabled_from_envelope(req.envelope(), &warehouse).await?;
        let store = table_catalog_store_from_envelope(req.envelope())?;
        let response = list_tables_response(&store, &warehouse, &namespace, req.uri()).await?;
        build_json_response(StatusCode::OK, &response)
    }
}

pub struct RestRenameTableHandler {}

#[async_trait::async_trait]
impl Operation for RestRenameTableHandler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let warehouse = warehouse_from_params(&params)?;
        let principal = table_catalog_request_principal(&req).await?;
        let body = req.take_body();
        let raw_body = read_bounded_json_body::<serde_json::Value>(
            req.headers(),
            body,
            RENAME_TABLE_BODY_MAX_SIZE,
            RENAME_TABLE_BODY_TIMEOUT,
            "rename table",
        )
        .await?;
        let request = serde_json::from_value::<RenameTableRequest>(raw_body.clone())
            .map_err(|err| S3Error::from(ApiError::invalid_request(format!("invalid JSON: {err}"))))?;
        let (source_namespace, source_table) = table_identifier_from_request(request.source)?;
        let (destination_namespace, destination_table) = table_identifier_from_request(request.destination)?;

        let source_resource = TableCatalogResource::table(&warehouse, &source_namespace, source_table.as_str());
        authorize_table_catalog_resource_for_principal(&req, &principal, &source_resource, AdminAction::SetTableAction).await?;
        let destination_resource = TableCatalogResource::table(&warehouse, &destination_namespace, destination_table.as_str());
        authorize_table_catalog_resource_for_principal(&req, &principal, &destination_resource, AdminAction::SetTableAction)
            .await?;
        let idempotency_key = extract_rest_idempotency_key(req.headers())?;
        ensure_table_bucket_enabled_from_envelope(req.envelope(), &warehouse).await?;
        let principal_scope = principal.idempotency_principal_scope();

        let store = table_catalog_store_from_envelope(req.envelope())?;
        let descriptor = RestMutationRequestDescriptor {
            operation_label: "table rename",
            idempotency_key,
            warehouse: warehouse.clone(),
            principal_scope,
            method: "POST",
            canonical_operation_path: "/tables/rename".to_string(),
            canonical_query: String::new(),
            body_for_fingerprint: Some(raw_body),
            supervise_without_idempotency: false,
        };
        execute_rest_catalog_mutation(store, descriptor, move |store| async move {
            rename_table_response(store, warehouse, source_namespace, source_table, destination_namespace, destination_table)
                .await?;
            Ok(RestMutationResponsePayload::EmptyNoContent)
        })
        .await
    }
}

// Authorization has completed before ownership moves to the mutation task. A
// disconnected request must not strand the persisted bucket-wide rename fence.
pub(super) fn rename_table_response<S>(
    store: S,
    warehouse: String,
    source_namespace: crate::table_catalog::Namespace,
    source_table: crate::table_catalog::IdentifierSegment,
    destination_namespace: crate::table_catalog::Namespace,
    destination_table: crate::table_catalog::IdentifierSegment,
) -> BoxFuture<'static, S3Result<()>>
where
    S: crate::table_catalog::TableCatalogStore + Send + 'static,
{
    Box::pin(async move {
        crate::admin::handlers::supervise_admin_mutation("table rename", async move {
            store
                .rename_table(
                    &warehouse,
                    &source_namespace.public_name(),
                    source_table.as_str(),
                    &destination_namespace.public_name(),
                    destination_table.as_str(),
                )
                .await
                .map_err(catalog_store_error)
        })
        .await
    })
}

pub struct RestCreateTableHandler {}

#[async_trait::async_trait]
impl Operation for RestCreateTableHandler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let warehouse = warehouse_from_params(&params)?;
        let namespace = namespace_from_params(&params)?;
        let resource = TableCatalogResource::namespace(&warehouse, &namespace);
        let principal = authorize_table_catalog_resource_request(&req, &resource, AdminAction::CreateTableAction).await?;
        let idempotency_key = extract_rest_idempotency_key(req.headers())?;
        let (request, raw_body) = read_json_body_with_value::<CreateTableRequest>(req.take_body()).await?;
        if let Some(location) = request.location.as_deref() {
            authorize_table_warehouse_location_for_principal(&req, &principal, &warehouse, location).await?;
        }
        let principal_scope = principal.idempotency_principal_scope();
        let metadata_backend = table_catalog_backend_from_envelope(req.envelope())?;
        let store = table_catalog_store_from_backend(metadata_backend.clone())?;
        let table_bucket_enabled = table_bucket_enabled_from_envelope(req.envelope(), &warehouse).await?;
        let supervise_without_idempotency = !request.stage_create;
        let descriptor = RestMutationRequestDescriptor {
            operation_label: "table creation",
            idempotency_key,
            warehouse: warehouse.clone(),
            principal_scope,
            method: "POST",
            canonical_operation_path: format!("/namespaces/{}/tables", namespace.public_name()),
            canonical_query: String::new(),
            body_for_fingerprint: Some(raw_body),
            supervise_without_idempotency,
        };
        execute_rest_catalog_mutation(store, descriptor, move |store| async move {
            let commit_backend = TableCommitObjectBackend::preauthorized(metadata_backend);
            let response =
                create_table_response(&store, &commit_backend, &warehouse, &namespace, request, table_bucket_enabled).await?;
            RestMutationResponsePayload::from_serializable(&response)
        })
        .await
    }
}

pub struct RestRegisterTableHandler {}

#[async_trait::async_trait]
impl Operation for RestRegisterTableHandler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let warehouse = warehouse_from_params(&params)?;
        let namespace = namespace_from_params(&params)?;
        let resource = TableCatalogResource::namespace(&warehouse, &namespace);
        let principal = authorize_table_catalog_resource_request(&req, &resource, AdminAction::RegisterTableAction).await?;
        let principal_scope = principal.idempotency_principal_scope();
        install_table_catalog_s3_request_info(&mut req, &principal)?;
        let idempotency_key = extract_rest_idempotency_key(req.headers())?;
        let (request, raw_body) = read_json_body_with_value::<RegisterTableRequest>(req.take_body()).await?;
        let metadata_backend = table_catalog_backend_from_envelope(req.envelope())?;
        let store = table_catalog_store_from_backend(metadata_backend.clone())?;
        let table_bucket_enabled = table_bucket_enabled_from_envelope(req.envelope(), &warehouse).await?;
        let descriptor = RestMutationRequestDescriptor {
            operation_label: "table registration",
            idempotency_key,
            warehouse: warehouse.clone(),
            principal_scope,
            method: "POST",
            canonical_operation_path: format!("/namespaces/{}/register", namespace.public_name()),
            canonical_query: String::new(),
            body_for_fingerprint: Some(raw_body),
            supervise_without_idempotency: false,
        };
        execute_rest_catalog_mutation(store, descriptor, move |store| async move {
            let commit_backend = TableCommitObjectBackend::for_request(metadata_backend, req);
            let result =
                register_table_response(&store, &commit_backend, &warehouse, &namespace, request, table_bucket_enabled).await;
            let response = commit_backend.finish(result).await?;
            RestMutationResponsePayload::from_serializable(&response)
        })
        .await
    }
}

pub struct RestLoadTableHandler {}

#[async_trait::async_trait]
impl Operation for RestLoadTableHandler {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let warehouse = warehouse_from_params(&params)?;
        let namespace = namespace_from_params(&params)?;
        let table = table_name_from_params(&params)?;
        let resource = TableCatalogResource::table(&warehouse, &namespace, &table);
        let principal = authorize_table_catalog_resource_request(&req, &resource, AdminAction::GetTableMetadataAction).await?;
        ensure_table_bucket_enabled_from_envelope(req.envelope(), &warehouse).await?;
        let metadata_backend = table_catalog_backend_from_envelope(req.envelope())?;
        let store = table_catalog_store_from_backend(metadata_backend.clone())?;
        let snapshot_selection = rest_table_snapshot_selection_from_query(req.uri())?;
        let vended_credentials_requested = requests_vended_credentials(req.headers());
        let mut response = if !vended_credentials_requested {
            load_table_response(&store, &metadata_backend, &warehouse, &namespace, &table).await?
        } else {
            let issuer = IamTableCredentialIssuer::from_request(&req)?;
            let credential_permission = if issuer.enabled() {
                authorize_table_catalog_resource_for_principal(
                    &req,
                    &principal,
                    &resource,
                    AdminAction::GetTableCredentialsAction,
                )
                .await
            } else {
                Ok(())
            };
            match credential_permission {
                Ok(()) => {
                    load_table_response_with_credentials(
                        &store,
                        &metadata_backend,
                        &warehouse,
                        &namespace,
                        &table,
                        &issuer,
                        Some(&principal.credentials),
                    )
                    .await?
                }
                Err(err) if err.code() == &S3ErrorCode::AccessDenied => {
                    let response = load_table_response(&store, &metadata_backend, &warehouse, &namespace, &table).await?;
                    apply_credentials_to_load_table_response(
                        response,
                        client_provided_credentials_response(CREDENTIAL_VENDING_NOT_AUTHORIZED_REASON),
                    )
                }
                Err(err) => return Err(err),
            }
        };
        apply_rest_table_snapshot_selection(&mut response.metadata, snapshot_selection);
        if vended_credentials_requested {
            build_sensitive_json_response(StatusCode::OK, &response)
        } else {
            build_json_response(StatusCode::OK, &response)
        }
    }
}

pub struct RestTableExistsHandler {}

#[async_trait::async_trait]
impl Operation for RestTableExistsHandler {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let warehouse = warehouse_from_params(&params)?;
        let namespace = namespace_from_params(&params)?;
        let table = table_name_from_params(&params)?;
        let resource = TableCatalogResource::table(&warehouse, &namespace, &table);
        authorize_table_catalog_resource_request(&req, &resource, AdminAction::GetTableAction).await?;
        ensure_table_bucket_enabled_from_envelope(req.envelope(), &warehouse).await?;
        let store = table_catalog_store_from_envelope(req.envelope())?;
        Ok(owned_empty_response(table_exists_status(&store, &warehouse, &namespace, &table).await?))
    }
}

pub struct RestCommitTableHandler {}

#[async_trait::async_trait]
impl Operation for RestCommitTableHandler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let warehouse = warehouse_from_params(&params)?;
        let namespace = namespace_from_params(&params)?;
        let table = table_name_from_params(&params)?;
        let resource = TableCatalogResource::table(&warehouse, &namespace, &table);
        let principal = authorize_table_catalog_resource_request(&req, &resource, AdminAction::CommitTableAction).await?;
        install_table_catalog_s3_request_info(&mut req, &principal)?;
        let idempotency_key = extract_rest_idempotency_key(req.headers())?;
        ensure_table_bucket_enabled_from_envelope(req.envelope(), &warehouse).await?;
        let (mut request, mut raw_body) = read_rest_commit_table_request_with_value(req.take_body()).await?;
        if request_has_assert_create_requirement(&request) {
            let namespace_resource = TableCatalogResource::namespace(&warehouse, &namespace);
            authorize_table_catalog_resource_for_principal(&req, &principal, &namespace_resource, AdminAction::CreateTableAction)
                .await?;
        }
        let principal_scope = principal.idempotency_principal_scope();
        reconcile_header_and_body_idempotency_key(idempotency_key.as_deref(), &mut request.idempotency_key, Some(&mut raw_body))?;
        let metadata_backend = table_catalog_backend_from_envelope(req.envelope())?;
        let store = table_catalog_store_from_backend(metadata_backend.clone())?;
        let descriptor = RestMutationRequestDescriptor {
            operation_label: "table commit",
            idempotency_key,
            warehouse: warehouse.clone(),
            principal_scope,
            method: "POST",
            canonical_operation_path: format!("/namespaces/{}/tables/{table}", namespace.public_name()),
            canonical_query: String::new(),
            body_for_fingerprint: Some(raw_body),
            supervise_without_idempotency: false,
        };
        execute_rest_catalog_mutation(store, descriptor, move |store| async move {
            let commit_backend = TableCommitObjectBackend::for_request(metadata_backend, req);
            let result = commit_table_response(&store, &commit_backend, &warehouse, &namespace, &table, request).await;
            let response = commit_backend.finish(result).await?;
            RestMutationResponsePayload::from_serializable(&response)
        })
        .await
    }
}

pub struct RestDropTableHandler {}

#[async_trait::async_trait]
impl Operation for RestDropTableHandler {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let warehouse = warehouse_from_params(&params)?;
        let namespace = namespace_from_params(&params)?;
        let table = table_name_from_params(&params)?;
        let resource = TableCatalogResource::table(&warehouse, &namespace, &table);
        let principal = authorize_table_catalog_resource_request(&req, &resource, AdminAction::DeleteTableAction).await?;
        let principal_scope = principal.idempotency_principal_scope();
        let idempotency_key = extract_rest_idempotency_key(req.headers())?;
        let purge_requested = rest_purge_requested_from_query(req.uri())?;
        ensure_table_bucket_enabled_from_envelope(req.envelope(), &warehouse).await?;
        let store = table_catalog_store_from_envelope(req.envelope())?;
        let descriptor = RestMutationRequestDescriptor {
            operation_label: "table drop",
            idempotency_key,
            warehouse: warehouse.clone(),
            principal_scope,
            method: "DELETE",
            canonical_operation_path: format!("/namespaces/{}/tables/{table}", namespace.public_name()),
            canonical_query: format!("purgeRequested={purge_requested}"),
            body_for_fingerprint: None,
            supervise_without_idempotency: false,
        };
        execute_rest_catalog_mutation(store, descriptor, move |store| async move {
            if purge_requested {
                return Err(iceberg_rest_error(
                    ICEBERG_ERROR_UNSUPPORTED_OPERATION,
                    StatusCode::NOT_ACCEPTABLE,
                    "purgeRequested=true is not supported",
                ));
            }
            drop_table_in_store(&store, &warehouse, &namespace, &table).await?;
            Ok(RestMutationResponsePayload::EmptyNoContent)
        })
        .await
    }
}

pub struct GetTableMetadataLocationHandler {}

#[async_trait::async_trait]
impl Operation for GetTableMetadataLocationHandler {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let warehouse = warehouse_from_params(&params)?;
        let namespace = namespace_from_params(&params)?;
        let table = table_name_from_params(&params)?;
        let resource = TableCatalogResource::table(&warehouse, &namespace, &table);
        authorize_table_catalog_resource_request(&req, &resource, AdminAction::GetTableMetadataLocationAction).await?;
        ensure_table_bucket_enabled_from_envelope(req.envelope(), &warehouse).await?;
        let store = table_catalog_store_from_envelope(req.envelope())?;
        let response = get_table_metadata_location_response(&store, &warehouse, &namespace, &table).await?;
        build_json_response(StatusCode::OK, &response)
    }
}

pub struct UpdateTableMetadataLocationHandler {}

#[async_trait::async_trait]
impl Operation for UpdateTableMetadataLocationHandler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let warehouse = warehouse_from_params(&params)?;
        let namespace = namespace_from_params(&params)?;
        let table = table_name_from_params(&params)?;
        let resource = TableCatalogResource::table(&warehouse, &namespace, &table);
        let principal =
            authorize_table_catalog_resource_request(&req, &resource, AdminAction::SetTableMetadataLocationAction).await?;
        let principal_scope = principal.idempotency_principal_scope();
        install_table_catalog_s3_request_info(&mut req, &principal)?;
        let idempotency_key = extract_rest_idempotency_key(req.headers())?;
        ensure_table_bucket_enabled_from_envelope(req.envelope(), &warehouse).await?;
        let (mut request, mut raw_body) =
            read_json_body_with_value::<UpdateTableMetadataLocationRequest>(req.take_body()).await?;
        reconcile_header_and_body_idempotency_key(idempotency_key.as_deref(), &mut request.idempotency_key, Some(&mut raw_body))?;
        let metadata_backend = table_catalog_backend_from_envelope(req.envelope())?;
        let store = table_catalog_store_from_backend(metadata_backend.clone())?;
        let descriptor = RestMutationRequestDescriptor {
            operation_label: "table metadata-location update",
            idempotency_key,
            warehouse: warehouse.clone(),
            principal_scope,
            method: "PUT",
            canonical_operation_path: format!("/namespaces/{}/tables/{table}/metadata-location", namespace.public_name()),
            canonical_query: String::new(),
            body_for_fingerprint: Some(raw_body),
            supervise_without_idempotency: false,
        };
        execute_rest_catalog_mutation(store, descriptor, move |store| async move {
            let commit_backend = TableCommitObjectBackend::for_request(metadata_backend, req);
            let result =
                update_table_metadata_location_response(&store, &commit_backend, &warehouse, &namespace, &table, request).await;
            let response = commit_backend.finish(result).await?;
            RestMutationResponsePayload::from_serializable(&response)
        })
        .await
    }
}

pub struct ExportTableCatalogHandler {}

#[async_trait::async_trait]
impl Operation for ExportTableCatalogHandler {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let warehouse = warehouse_from_params(&params)?;
        let namespace = namespace_from_params(&params)?;
        let table = table_name_from_params(&params)?;
        let resource = TableCatalogResource::table(&warehouse, &namespace, &table);
        authorize_table_catalog_resource_request(&req, &resource, AdminAction::GetTableMetadataAction).await?;
        ensure_table_bucket_enabled_from_envelope(req.envelope(), &warehouse).await?;
        let store = table_catalog_store_from_envelope(req.envelope())?;
        let started = Instant::now();
        let result = store
            .export_table_catalog_entry(&warehouse, &namespace.public_name(), &table)
            .await
            .map_err(catalog_store_error);
        record_table_catalog_admin_operation_result("export", &warehouse, &namespace.public_name(), &table, started, &result);
        let response = result?;
        build_json_response(StatusCode::OK, &response)
    }
}

pub struct ImportTableCatalogHandler {}

#[async_trait::async_trait]
impl Operation for ImportTableCatalogHandler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let warehouse = warehouse_from_params(&params)?;
        let namespace = namespace_from_params(&params)?;
        let table = table_name_from_params(&params)?;
        let resource = TableCatalogResource::table(&warehouse, &namespace, &table);
        let principal = authorize_table_catalog_resource_request(&req, &resource, AdminAction::RegisterTableAction).await?;
        install_table_catalog_s3_request_info(&mut req, &principal)?;
        let request = read_json_body::<CatalogImportRequest>(req.take_body()).await?;
        let metadata_backend = table_catalog_backend_from_envelope(req.envelope())?;
        let store = table_catalog_store_from_backend(metadata_backend.clone())?;
        let table_bucket_enabled = table_bucket_enabled_from_envelope(req.envelope(), &warehouse).await?;
        let commit_backend = TableCommitObjectBackend::for_request(metadata_backend, req);
        let result =
            catalog_import_response(&store, &commit_backend, &warehouse, &namespace, &table, request, table_bucket_enabled).await;
        let response = commit_backend.finish(result).await?;
        build_json_response(StatusCode::OK, &response)
    }
}

pub struct GetTableCatalogDiagnosticsHandler {}

#[async_trait::async_trait]
impl Operation for GetTableCatalogDiagnosticsHandler {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let warehouse = warehouse_from_params(&params)?;
        let namespace = namespace_from_params(&params)?;
        let table = table_name_from_params(&params)?;
        let resource = TableCatalogResource::table(&warehouse, &namespace, &table);
        authorize_table_catalog_resource_request(&req, &resource, AdminAction::GetTableMetadataAction).await?;
        ensure_table_bucket_enabled_from_envelope(req.envelope(), &warehouse).await?;
        let store = table_catalog_store_from_envelope(req.envelope())?;
        let retain_recent_metadata_files = store
            .get_table_catalog_diagnostics_retention(&warehouse, &namespace.public_name(), &table)
            .await
            .map_err(catalog_store_error)?;
        let started = Instant::now();
        let result = store
            .diagnose_table_catalog(&warehouse, &namespace.public_name(), &table, retain_recent_metadata_files)
            .await
            .map_err(catalog_store_error);
        record_table_catalog_admin_operation_result(
            "diagnostics",
            &warehouse,
            &namespace.public_name(),
            &table,
            started,
            &result,
        );
        let response = result?;
        build_json_response(StatusCode::OK, &response)
    }
}

pub struct RecoverTableCatalogHandler {}

#[async_trait::async_trait]
impl Operation for RecoverTableCatalogHandler {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let warehouse = warehouse_from_params(&params)?;
        let namespace = namespace_from_params(&params)?;
        let table = table_name_from_params(&params)?;
        let resource = TableCatalogResource::table(&warehouse, &namespace, &table);
        authorize_table_catalog_resource_request(&req, &resource, AdminAction::CommitTableAction).await?;
        ensure_table_bucket_enabled_from_envelope(req.envelope(), &warehouse).await?;
        let store = table_catalog_store_from_envelope(req.envelope())?;
        let started = Instant::now();
        let result = store
            .recover_table_commits(&warehouse, &namespace.public_name(), &table)
            .await
            .map_err(catalog_store_error);
        record_table_catalog_admin_operation_result("recovery", &warehouse, &namespace.public_name(), &table, started, &result);
        let response = result?;
        build_json_response(StatusCode::OK, &response)
    }
}

pub struct RollbackTableCatalogHandler {}

#[async_trait::async_trait]
impl Operation for RollbackTableCatalogHandler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let warehouse = warehouse_from_params(&params)?;
        let namespace = namespace_from_params(&params)?;
        let table = table_name_from_params(&params)?;
        let resource = TableCatalogResource::table(&warehouse, &namespace, &table);
        let principal = authorize_table_catalog_resource_request(&req, &resource, AdminAction::CommitTableAction).await?;
        install_table_catalog_s3_request_info(&mut req, &principal)?;
        ensure_table_bucket_enabled_from_envelope(req.envelope(), &warehouse).await?;
        let request = read_json_body::<RollbackTableRequest>(req.take_body()).await?;
        let metadata_backend = table_catalog_backend_from_envelope(req.envelope())?;
        let store = table_catalog_store_from_backend(metadata_backend.clone())?;
        let commit_backend = TableCommitObjectBackend::for_request(metadata_backend, req);
        let result = rollback_table_response(&store, &commit_backend, &warehouse, &namespace, &table, request).await;
        let response = commit_backend.finish(result).await?;
        build_json_response(StatusCode::OK, &response)
    }
}
