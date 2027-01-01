// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Conditional changes to built-in target instances in the local server configuration.

mod commit;
mod request;
pub(in crate::admin::handlers) mod targets;
#[cfg(test)]
mod tests;

use super::reads_v5::{require_action, require_target, revision_key};
use super::{KeyValue, ResolvedPluginInstanceTarget, supervise_admin_mutation};
use crate::admin::handlers::mutation_v5::{DeleteQuery, UpdateQuery};
use crate::admin::handlers::{
    admin_v5::{can_write_local_settings, read_json_body_with_validated_query},
    bucket_settings_v5::authenticate_settings_request,
    mutation_receipt_v5::Request,
    operation_claims_v5::caller_digest,
    pagination_v5::parse_query,
};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::runtime_sources::{AppContext, app_context_from_envelope};
use crate::admin::service::config::with_runtime_config_reload_lock;
use crate::admin::utils::owned_json_response;
use crate::server::refresh_persisted_module_switches_from;
use http::{Method, StatusCode};
use matchit::Params;
use request::{CreateBody, CreateQuery, UpdateBody};
use rustfs_config::MAX_ADMIN_REQUEST_BODY_SIZE;
use rustfs_policy::policy::action::AdminAction;
use rustfs_s3_types::{S3Error, S3ErrorCode, S3Result, s3_error};
use serde_json::Value;
use std::sync::Arc;

pub(in crate::admin::handlers) struct CreatePluginInstanceV5Handler;
pub(in crate::admin::handlers) struct UpdatePluginInstanceV5Handler;
pub(in crate::admin::handlers) struct DeletePluginInstanceV5Handler;

fn invalid() -> S3Error {
    s3_error!(InvalidArgument)
}

fn unavailable() -> S3Error {
    s3_error!(ServiceUnavailable)
}

fn blocked() -> S3Error {
    s3_error!(PreconditionFailed)
}

struct Target {
    id: String,
    resolved: ResolvedPluginInstanceTarget,
    resource: Option<targets::Resource>,
}

enum Edit {
    Create(Vec<KeyValue>),
    Update(String, Vec<KeyValue>),
    Delete(String),
}

async fn authorize(req: &mut AdminRequest) -> S3Result<Arc<AppContext>> {
    let store = authenticate_settings_request(req).await?;
    require_action(req, "", AdminAction::SetBucketTargetAction).await?;
    let app = app_context_from_envelope(req.envelope()).ok_or_else(unavailable)?;
    if !Arc::ptr_eq(&store, &app.object_store()) || !can_write_local_settings(&store) {
        return Err(unavailable());
    }
    Ok(app)
}

async fn confirm(req: &mut AdminRequest, app: &Arc<AppContext>, id: &str, caller: [u8; 32]) -> S3Result<()> {
    let current = authorize(req).await?;
    if !Arc::ptr_eq(&current, app) || caller_digest(req)? != caller {
        return Err(unavailable());
    }
    require_action(req, id, AdminAction::SetBucketTargetAction).await
}

async fn may_read(req: &AdminRequest, id: &str) -> S3Result<bool> {
    for resource in ["", id] {
        match require_target(req, resource).await {
            Err(error) if error.code() == &S3ErrorCode::AccessDenied => return Ok(false),
            result => result?,
        }
    }
    Ok(true)
}

fn restrict(value: &mut Value, allowed: bool) {
    if !allowed && value.get("keyValues").is_some() {
        value["keyValues"] = Value::Array(Vec::new());
    }
}

async fn execute(
    mut req: AdminRequest,
    app: Arc<AppContext>,
    target: Target,
    edit: Edit,
    request_id: Option<String>,
) -> S3Result<AdminResponse> {
    let caller = caller_digest(&req)?;
    let (name, method) = match &target.resource {
        Some(resource) => (resource.name.as_str(), resource.method(&edit)),
        None => (target.id.as_str(), edit.method()),
    };
    let intent = edit.binding(name, &revision_key(&app)?)?;
    let receipt = Request::new(&req, method, request_id.as_deref(), &intent)?;
    let response = supervise_admin_mutation("plugin instance mutation", async move {
        crate::pool_reload::wait_or_fence_s3_write_during_cutover(req.envelope().server_context())
            .await
            .map_err(|_| unavailable())?;
        let store = app.object_store();
        refresh_persisted_module_switches_from(store.clone())
            .await
            .map_err(|_| unavailable())?;
        target.enabled()?;
        let cached = receipt.lookup(&store).await?;
        let prepared = if cached.is_some() {
            None
        } else {
            Some(commit::prepare(&app, &target, edit).await)
        };
        // Preflight may overlap an identical request committing the same ID.
        // Check its receipt again before returning even a preflight failure.
        with_runtime_config_reload_lock(async move {
            let _topology = store.try_pin_topology().ok_or_else(unavailable)?;
            confirm(&mut req, &app, &target.id, caller).await?;
            let mut value = match prepared {
                None => cached.ok_or_else(unavailable)?,
                Some(Err(error)) => receipt.lookup(&store).await?.ok_or(error)?,
                Some(Ok(plan)) => commit::apply(&mut req, &app, &target, plan, receipt, caller).await?,
            };
            confirm(&mut req, &app, &target.id, caller).await?;
            if value.get("incomplete").is_some() {
                return Err(unavailable());
            }
            restrict(&mut value, may_read(&req, &target.id).await?);
            Ok(value)
        })
        .await
    })
    .await?;
    owned_json_response(StatusCode::OK, &response)
}

#[async_trait::async_trait]
impl Operation for CreatePluginInstanceV5Handler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let app = authorize(&mut req).await?;
        let query: CreateQuery = parse_query(req.uri().query())?;
        let target = Target::authorized(&req, query.instance_id).await?;
        let body: CreateBody = read_json_body_with_validated_query(&mut req, MAX_ADMIN_REQUEST_BODY_SIZE).await?;
        let edit = target.create(body)?;
        execute(req, app, target, edit, query.request_id).await
    }
}

#[async_trait::async_trait]
impl Operation for UpdatePluginInstanceV5Handler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let app = authorize(&mut req).await?;
        let query: UpdateQuery = parse_query(req.uri().query())?;
        let target = Target::authorized(&req, request::path_id(req.uri().path())?).await?;
        let body: UpdateBody = read_json_body_with_validated_query(&mut req, MAX_ADMIN_REQUEST_BODY_SIZE).await?;
        let edit = target.update(&query.update_mask, body)?;
        execute(req, app, target, edit, query.request_id).await
    }
}

#[async_trait::async_trait]
impl Operation for DeletePluginInstanceV5Handler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let app = authorize(&mut req).await?;
        if req.method() != Method::DELETE || !req.body_is_known_empty() {
            return Err(s3_error!(InvalidRequest));
        }
        let query: DeleteQuery = parse_query(req.uri().query())?;
        let target = Target::authorized(&req, request::path_id(req.uri().path())?).await?;
        let edit = Edit::delete(query.etag)?;
        execute(req, app, target, edit, query.request_id).await
    }
}
