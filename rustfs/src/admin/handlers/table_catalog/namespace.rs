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

pub struct RestListNamespacesHandler {}

#[async_trait::async_trait]
impl Operation for RestListNamespacesHandler {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let warehouse = warehouse_from_params(&params)?;
        let parent = rest_namespace_parent_from_query(req.uri())?;
        let resource = match &parent {
            Some(parent) => TableCatalogResource::namespace(&warehouse, parent),
            None => TableCatalogResource::warehouse(&warehouse),
        };
        authorize_table_catalog_resource_request(&req, &resource, AdminAction::GetTableNamespaceAction).await?;
        ensure_table_bucket_enabled_from_envelope(req.envelope(), &warehouse).await?;
        let store = table_catalog_store_from_envelope(req.envelope())?;
        let response = list_namespaces_response(&store, &warehouse, parent.as_ref(), req.uri()).await?;
        build_json_response(StatusCode::OK, &response)
    }
}

pub struct RestCreateNamespaceHandler {}

#[async_trait::async_trait]
impl Operation for RestCreateNamespaceHandler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let warehouse = warehouse_from_params(&params)?;
        let resource = TableCatalogResource::warehouse(&warehouse);
        let principal = authorize_table_catalog_resource_request(&req, &resource, AdminAction::SetTableNamespaceAction).await?;
        let principal_scope = principal.idempotency_principal_scope();
        let idempotency_key = extract_rest_idempotency_key(req.headers())?;
        let body = req.take_body();
        let raw_body = read_bounded_json_body::<serde_json::Value>(
            req.headers(),
            body,
            NAMESPACE_REQUEST_BODY_MAX_SIZE,
            NAMESPACE_REQUEST_BODY_TIMEOUT,
            "namespace creation",
        )
        .await?;
        let request = serde_json::from_value::<CreateNamespaceRequest>(raw_body.clone())
            .map_err(|err| S3Error::from(ApiError::invalid_request(format!("invalid JSON: {err}"))))?;
        let store = table_catalog_store_from_envelope(req.envelope())?;
        let table_bucket_enabled = table_bucket_enabled_from_envelope(req.envelope(), &warehouse).await?;
        let descriptor = RestMutationRequestDescriptor {
            operation_label: "namespace creation",
            idempotency_key,
            warehouse: warehouse.clone(),
            principal_scope,
            method: "POST",
            canonical_operation_path: "/namespaces".to_string(),
            canonical_query: String::new(),
            body_for_fingerprint: Some(raw_body),
            supervise_without_idempotency: false,
        };
        execute_rest_catalog_mutation(store, descriptor, move |store| async move {
            let response = create_namespace_response(&store, &warehouse, request, table_bucket_enabled).await?;
            RestMutationResponsePayload::from_serializable(&response)
        })
        .await
    }
}

pub struct RestGetNamespaceHandler {}

#[async_trait::async_trait]
impl Operation for RestGetNamespaceHandler {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let warehouse = warehouse_from_params(&params)?;
        let namespace = namespace_from_params(&params)?;
        let resource = TableCatalogResource::namespace(&warehouse, &namespace);
        authorize_table_catalog_resource_request(&req, &resource, AdminAction::GetTableNamespaceAction).await?;
        ensure_table_bucket_enabled_from_envelope(req.envelope(), &warehouse).await?;
        let store = table_catalog_store_from_envelope(req.envelope())?;
        let response = get_namespace_response(&store, &warehouse, &namespace).await?;
        build_json_response(StatusCode::OK, &response)
    }
}

pub struct RestDropNamespaceHandler {}

#[async_trait::async_trait]
impl Operation for RestDropNamespaceHandler {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let warehouse = warehouse_from_params(&params)?;
        let namespace = namespace_from_params(&params)?;
        let resource = TableCatalogResource::namespace(&warehouse, &namespace);
        let principal =
            authorize_table_catalog_resource_request(&req, &resource, AdminAction::DeleteTableNamespaceAction).await?;
        let principal_scope = principal.idempotency_principal_scope();
        let idempotency_key = extract_rest_idempotency_key(req.headers())?;
        ensure_table_bucket_enabled_from_envelope(req.envelope(), &warehouse).await?;
        let store = table_catalog_store_from_envelope(req.envelope())?;
        let namespace_name = namespace.public_name();
        let descriptor = RestMutationRequestDescriptor {
            operation_label: "namespace drop",
            idempotency_key,
            warehouse: warehouse.clone(),
            principal_scope,
            method: "DELETE",
            canonical_operation_path: format!("/namespaces/{namespace_name}"),
            canonical_query: String::new(),
            body_for_fingerprint: None,
            supervise_without_idempotency: false,
        };
        execute_rest_catalog_mutation(store, descriptor, move |store| async move {
            drop_namespace_in_store(&store, &warehouse, &namespace_name).await?;
            Ok(RestMutationResponsePayload::EmptyNoContent)
        })
        .await
    }
}

pub struct RestUpdateNamespacePropertiesHandler {}

#[async_trait::async_trait]
impl Operation for RestUpdateNamespacePropertiesHandler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let warehouse = warehouse_from_params(&params)?;
        let namespace = namespace_from_params(&params)?;
        let resource = TableCatalogResource::namespace(&warehouse, &namespace);
        let principal =
            authorize_table_catalog_resource_request(&req, &resource, AdminAction::UpdateTableNamespacePropertiesAction).await?;
        let principal_scope = principal.idempotency_principal_scope();
        let idempotency_key = extract_rest_idempotency_key(req.headers())?;
        ensure_table_bucket_enabled_from_envelope(req.envelope(), &warehouse).await?;
        let body = req.take_body();
        let raw_body = read_bounded_json_body::<serde_json::Value>(
            req.headers(),
            body,
            NAMESPACE_REQUEST_BODY_MAX_SIZE,
            NAMESPACE_REQUEST_BODY_TIMEOUT,
            "namespace properties",
        )
        .await?;
        let request = serde_json::from_value::<UpdateNamespacePropertiesRequest>(raw_body.clone())
            .map_err(|err| S3Error::from(ApiError::invalid_request(format!("invalid JSON: {err}"))))?;
        let store = table_catalog_store_from_envelope(req.envelope())?;
        let descriptor = RestMutationRequestDescriptor {
            operation_label: "namespace properties update",
            idempotency_key,
            warehouse: warehouse.clone(),
            principal_scope,
            method: "POST",
            canonical_operation_path: format!("/namespaces/{}/properties", namespace.public_name()),
            canonical_query: String::new(),
            body_for_fingerprint: Some(raw_body),
            supervise_without_idempotency: false,
        };
        execute_rest_catalog_mutation(store, descriptor, move |store| async move {
            let response = update_namespace_properties_response(&store, &warehouse, &namespace, request).await?;
            RestMutationResponsePayload::from_serializable(&response)
        })
        .await
    }
}

pub struct RestNamespaceExistsHandler {}

#[async_trait::async_trait]
impl Operation for RestNamespaceExistsHandler {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let warehouse = warehouse_from_params(&params)?;
        let namespace = namespace_from_params(&params)?;
        let resource = TableCatalogResource::namespace(&warehouse, &namespace);
        authorize_table_catalog_resource_request(&req, &resource, AdminAction::GetTableNamespaceAction).await?;
        ensure_table_bucket_enabled_from_envelope(req.envelope(), &warehouse).await?;
        let store = table_catalog_store_from_envelope(req.envelope())?;
        Ok(owned_empty_response(namespace_exists_status(&store, &warehouse, &namespace).await?))
    }
}
