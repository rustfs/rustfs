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

pub struct RestListViewsHandler {}

#[async_trait::async_trait]
impl Operation for RestListViewsHandler {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let warehouse = warehouse_from_params(&params)?;
        let namespace = namespace_from_params(&params)?;
        let resource = TableCatalogResource::namespace(&warehouse, &namespace);
        authorize_table_catalog_resource_request(&req, &resource, AdminAction::GetTableMetadataAction).await?;
        ensure_table_bucket_enabled_from_envelope(req.envelope(), &warehouse).await?;
        let store = table_catalog_store_from_envelope(req.envelope())?;
        let response = list_views_response(&store, &warehouse, &namespace, req.uri()).await?;
        build_json_response(StatusCode::OK, &response)
    }
}

pub struct RestCreateViewHandler {}

#[async_trait::async_trait]
impl Operation for RestCreateViewHandler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let warehouse = warehouse_from_params(&params)?;
        let namespace = namespace_from_params(&params)?;
        let resource = TableCatalogResource::namespace(&warehouse, &namespace);
        let principal = authorize_table_catalog_resource_request(&req, &resource, AdminAction::CreateTableAction).await?;
        let principal_scope = principal.idempotency_principal_scope();
        let idempotency_key = extract_rest_idempotency_key(req.headers())?;
        let (request, raw_body) = read_json_body_with_value::<CreateViewRequest>(req.take_body()).await?;
        if let Some(location) = request.location.as_deref() {
            authorize_table_warehouse_location_for_principal(&req, &principal, &warehouse, location).await?;
        }
        let metadata_backend = table_catalog_backend_from_envelope(req.envelope())?;
        let store = table_catalog_store_from_backend(metadata_backend.clone())?;
        let table_bucket_enabled = table_bucket_enabled_from_envelope(req.envelope(), &warehouse).await?;
        let descriptor = RestMutationRequestDescriptor {
            operation_label: "view creation",
            idempotency_key,
            warehouse: warehouse.clone(),
            principal_scope,
            method: "POST",
            canonical_operation_path: format!("/namespaces/{}/views", namespace.public_name()),
            canonical_query: String::new(),
            body_for_fingerprint: Some(raw_body),
            supervise_without_idempotency: true,
        };
        execute_rest_catalog_mutation(store, descriptor, move |store| async move {
            let publication_backend = TableCommitObjectBackend::preauthorized(metadata_backend);
            let response =
                create_view_response(&store, &publication_backend, &warehouse, &namespace, request, table_bucket_enabled).await?;
            RestMutationResponsePayload::from_serializable(&response)
        })
        .await
    }
}

pub struct RestLoadViewHandler {}

#[async_trait::async_trait]
impl Operation for RestLoadViewHandler {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let warehouse = warehouse_from_params(&params)?;
        let namespace = namespace_from_params(&params)?;
        let view = view_name_from_params(&params)?;
        let resource = TableCatalogResource::view(&warehouse, &namespace, &view);
        authorize_table_catalog_resource_request(&req, &resource, AdminAction::GetTableMetadataAction).await?;
        ensure_table_bucket_enabled_from_envelope(req.envelope(), &warehouse).await?;
        let metadata_backend = table_catalog_backend_from_envelope(req.envelope())?;
        let store = table_catalog_store_from_backend(metadata_backend.clone())?;
        let response = load_view_response(&store, &metadata_backend, &warehouse, &namespace, &view).await?;
        build_json_response(StatusCode::OK, &response)
    }
}

pub struct RestViewExistsHandler {}

#[async_trait::async_trait]
impl Operation for RestViewExistsHandler {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let warehouse = warehouse_from_params(&params)?;
        let namespace = namespace_from_params(&params)?;
        let view = view_name_from_params(&params)?;
        let resource = TableCatalogResource::view(&warehouse, &namespace, &view);
        authorize_table_catalog_resource_request(&req, &resource, AdminAction::GetTableAction).await?;
        ensure_table_bucket_enabled_from_envelope(req.envelope(), &warehouse).await?;
        let store = table_catalog_store_from_envelope(req.envelope())?;
        Ok(owned_empty_response(view_exists_status(&store, &warehouse, &namespace, &view).await?))
    }
}

pub struct RestReplaceViewHandler {}

#[async_trait::async_trait]
impl Operation for RestReplaceViewHandler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let warehouse = warehouse_from_params(&params)?;
        let namespace = namespace_from_params(&params)?;
        let view = view_name_from_params(&params)?;
        let resource = TableCatalogResource::view(&warehouse, &namespace, &view);
        let principal = authorize_table_catalog_resource_request(&req, &resource, AdminAction::CommitTableAction).await?;
        let principal_scope = principal.idempotency_principal_scope();
        install_table_catalog_s3_request_info(&mut req, &principal)?;
        let idempotency_key = extract_rest_idempotency_key(req.headers())?;
        ensure_table_bucket_enabled_from_envelope(req.envelope(), &warehouse).await?;
        let (request, raw_body) = read_rest_commit_view_request_with_value(req.take_body()).await?;
        let metadata_backend = table_catalog_backend_from_envelope(req.envelope())?;
        let store = table_catalog_store_from_backend(metadata_backend.clone())?;
        let descriptor = RestMutationRequestDescriptor {
            operation_label: "view replace",
            idempotency_key,
            warehouse: warehouse.clone(),
            principal_scope,
            method: "POST",
            canonical_operation_path: format!("/namespaces/{}/views/{view}", namespace.public_name()),
            canonical_query: String::new(),
            body_for_fingerprint: Some(raw_body),
            supervise_without_idempotency: false,
        };
        execute_rest_catalog_mutation(store, descriptor, move |store| async move {
            let commit_backend = TableCommitObjectBackend::for_request(metadata_backend, req);
            let result = replace_view_response(&store, &commit_backend, &warehouse, &namespace, &view, request).await;
            let response = commit_backend.finish(result).await?;
            RestMutationResponsePayload::from_serializable(&response)
        })
        .await
    }
}

pub struct RestDropViewHandler {}

#[async_trait::async_trait]
impl Operation for RestDropViewHandler {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let warehouse = warehouse_from_params(&params)?;
        let namespace = namespace_from_params(&params)?;
        let view = view_name_from_params(&params)?;
        let resource = TableCatalogResource::view(&warehouse, &namespace, &view);
        let principal = authorize_table_catalog_resource_request(&req, &resource, AdminAction::DeleteTableAction).await?;
        let principal_scope = principal.idempotency_principal_scope();
        let idempotency_key = extract_rest_idempotency_key(req.headers())?;
        ensure_table_bucket_enabled_from_envelope(req.envelope(), &warehouse).await?;
        let store = table_catalog_store_from_envelope(req.envelope())?;
        let descriptor = RestMutationRequestDescriptor {
            operation_label: "view drop",
            idempotency_key,
            warehouse: warehouse.clone(),
            principal_scope,
            method: "DELETE",
            canonical_operation_path: format!("/namespaces/{}/views/{view}", namespace.public_name()),
            canonical_query: String::new(),
            body_for_fingerprint: None,
            supervise_without_idempotency: false,
        };
        execute_rest_catalog_mutation(store, descriptor, move |store| async move {
            drop_view_in_store(&store, &warehouse, &namespace, &view).await?;
            Ok(RestMutationResponsePayload::EmptyNoContent)
        })
        .await
    }
}
