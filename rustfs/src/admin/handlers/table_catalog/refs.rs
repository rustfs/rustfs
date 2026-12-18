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

pub struct ListTableRefsHandler {}

#[async_trait::async_trait]
impl Operation for ListTableRefsHandler {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let warehouse = warehouse_from_params(&params)?;
        let namespace = namespace_from_params(&params)?;
        let table = table_name_from_params(&params)?;
        let resource = TableCatalogResource::table(&warehouse, &namespace, &table);
        authorize_table_catalog_resource_request(&req, &resource, AdminAction::GetTableMetadataAction).await?;
        ensure_table_bucket_enabled_from_envelope(req.envelope(), &warehouse).await?;
        let metadata_backend = table_catalog_backend_from_envelope(req.envelope())?;
        let store = table_catalog_store_from_backend(metadata_backend.clone())?;
        let response = table_refs_response(&store, &metadata_backend, &warehouse, &namespace, &table).await?;
        build_json_response(StatusCode::OK, &response)
    }
}

pub struct PutTableRefHandler {}

#[async_trait::async_trait]
impl Operation for PutTableRefHandler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let warehouse = warehouse_from_params(&params)?;
        let namespace = namespace_from_params(&params)?;
        let table = table_name_from_params(&params)?;
        let ref_name = ref_name_from_params(&params)?;
        let resource = TableCatalogResource::table(&warehouse, &namespace, &table);
        let principal = authorize_table_catalog_resource_request(&req, &resource, AdminAction::CommitTableAction).await?;
        let principal_scope = principal.idempotency_principal_scope();
        install_table_catalog_s3_request_info(&mut req, &principal)?;
        let idempotency_key = extract_rest_idempotency_key(req.headers())?;
        ensure_table_bucket_enabled_from_envelope(req.envelope(), &warehouse).await?;
        let (mut request, mut raw_body) = read_json_body_with_value::<PutTableRefRequest>(req.take_body()).await?;
        reconcile_header_and_body_idempotency_key(idempotency_key.as_deref(), &mut request.idempotency_key, Some(&mut raw_body))?;
        let metadata_backend = table_catalog_backend_from_envelope(req.envelope())?;
        let store = table_catalog_store_from_backend(metadata_backend.clone())?;
        let descriptor = RestMutationRequestDescriptor {
            operation_label: "table ref put",
            idempotency_key,
            warehouse: warehouse.clone(),
            principal_scope,
            method: "PUT",
            canonical_operation_path: format!("/namespaces/{}/tables/{table}/refs/{ref_name}", namespace.public_name()),
            canonical_query: String::new(),
            body_for_fingerprint: Some(raw_body),
            supervise_without_idempotency: false,
        };
        execute_rest_catalog_mutation(store, descriptor, move |store| async move {
            let commit_backend = TableCommitObjectBackend::for_request(metadata_backend, req);
            let result =
                put_table_ref_response(&store, &commit_backend, &warehouse, &namespace, &table, &ref_name, request).await;
            let response = commit_backend.finish(result).await?;
            RestMutationResponsePayload::from_serializable(&response)
        })
        .await
    }
}

pub struct DeleteTableRefHandler {}

#[async_trait::async_trait]
impl Operation for DeleteTableRefHandler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let warehouse = warehouse_from_params(&params)?;
        let namespace = namespace_from_params(&params)?;
        let table = table_name_from_params(&params)?;
        let ref_name = ref_name_from_params(&params)?;
        let resource = TableCatalogResource::table(&warehouse, &namespace, &table);
        let principal = authorize_table_catalog_resource_request(&req, &resource, AdminAction::CommitTableAction).await?;
        let principal_scope = principal.idempotency_principal_scope();
        install_table_catalog_s3_request_info(&mut req, &principal)?;
        let idempotency_key = extract_rest_idempotency_key(req.headers())?;
        ensure_table_bucket_enabled_from_envelope(req.envelope(), &warehouse).await?;
        let (mut request, mut raw_body) = read_json_body_or_default_with_value::<DeleteTableRefRequest>(req.take_body()).await?;
        reconcile_header_and_body_idempotency_key(idempotency_key.as_deref(), &mut request.idempotency_key, raw_body.as_mut())?;
        if raw_body
            .as_ref()
            .and_then(serde_json::Value::as_object)
            .is_some_and(serde_json::Map::is_empty)
        {
            raw_body = None;
        }
        let metadata_backend = table_catalog_backend_from_envelope(req.envelope())?;
        let store = table_catalog_store_from_backend(metadata_backend.clone())?;
        let descriptor = RestMutationRequestDescriptor {
            operation_label: "table ref delete",
            idempotency_key,
            warehouse: warehouse.clone(),
            principal_scope,
            method: "DELETE",
            canonical_operation_path: format!("/namespaces/{}/tables/{table}/refs/{ref_name}", namespace.public_name()),
            canonical_query: String::new(),
            body_for_fingerprint: raw_body,
            supervise_without_idempotency: false,
        };
        execute_rest_catalog_mutation(store, descriptor, move |store| async move {
            let commit_backend = TableCommitObjectBackend::for_request(metadata_backend, req);
            let result =
                delete_table_ref_response(&store, &commit_backend, &warehouse, &namespace, &table, &ref_name, request).await;
            let response = commit_backend.finish(result).await?;
            RestMutationResponsePayload::from_serializable(&response)
        })
        .await
    }
}
