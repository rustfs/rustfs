// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Conditional edits to local IAM policies. A write response never includes
//! the current policy document: reading that document requires GetPolicy.

mod document;

use self::document::Document;
use crate::admin::handlers::admin_v5::{etag_mismatch, read_json_body_with_validated_query, valid_etag};
use crate::admin::handlers::bucket_settings_v5::{authenticate_settings_request, present_request_id};
use crate::admin::handlers::groups_v5::batch;
use crate::admin::handlers::iam_directory_v5::IamWrite;
use crate::admin::handlers::iam_directory_v5::{DirectoryRequest, MAX_IAM_PATH_SEGMENT_BYTES, authorize, name, policy_target_id};
use crate::admin::handlers::iam_error::iam_error_to_s3_error;
use crate::admin::handlers::mutation_receipt_v5::{Admission, Request};
use crate::admin::handlers::pagination_v5::{parse_query, valid_id};
use crate::admin::handlers::policies_v5::policy_etag;
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::storage_api::runtime::ECStore;
use crate::admin::utils::owned_json_response;
use crate::app::express_usecase::revoke_express_iam_policy_cluster_wide;
use http::{Method, StatusCode};
use matchit::Params;
use rustfs_config::MAX_ADMIN_REQUEST_BODY_SIZE;
use rustfs_iam::error::Error as IamError;
use rustfs_iam::sys::PolicyChange;
use rustfs_policy::policy::{action::AdminAction, default::DEFAULT_POLICIES};
use rustfs_protos::IamCacheRevision;
use rustfs_s3_types::{S3Error, S3ErrorCode, S3Result, s3_error};
use serde::Deserialize;
use serde_json::{Value, json};
use std::sync::Arc;

pub(in crate::admin::handlers) struct CreatePolicyV5Handler;
pub(in crate::admin::handlers) struct UpdatePolicyV5Handler;
pub(in crate::admin::handlers) struct DeletePolicyV5Handler;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct CreateQuery {
    policy_id: String,
    #[serde(default, deserialize_with = "present_request_id")]
    request_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct UpdateQuery {
    update_mask: String,
    #[serde(default, deserialize_with = "present_request_id")]
    request_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct DeleteQuery {
    etag: String,
    #[serde(default, deserialize_with = "present_request_id")]
    request_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateBody {
    document: Document,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct UpdateBody {
    name: String,
    etag: String,
    document: Document,
}

struct Mutation {
    id: String,
    request_id: Option<String>,
    etag: Option<String>,
    document: Option<Document>,
}

fn policy_id(id: String) -> S3Result<String> {
    if !valid_id(&id)
        || id.contains(',')
        || id.len() > MAX_IAM_PATH_SEGMENT_BYTES
        || id.ends_with(rustfs_utils::path::GLOBAL_DIR_SUFFIX)
    {
        return Err(s3_error!(InvalidArgument));
    }
    if DEFAULT_POLICIES.iter().any(|(reserved, _)| *reserved == id) {
        return Err(s3_error!(AccessDenied));
    }
    Ok(id)
}

async fn parse_create(req: &mut AdminRequest) -> S3Result<Mutation> {
    if req.method() != Method::POST {
        return Err(s3_error!(InvalidRequest));
    }
    let query: CreateQuery = parse_query(req.uri().query())?;
    let id = policy_id(query.policy_id)?;
    let body: CreateBody = read_json_body_with_validated_query(req, MAX_ADMIN_REQUEST_BODY_SIZE).await?;
    Ok(Mutation {
        id,
        request_id: query.request_id,
        etag: None,
        document: Some(body.document),
    })
}

async fn parse_update(req: &mut AdminRequest) -> S3Result<Mutation> {
    if req.method() != Method::PATCH {
        return Err(s3_error!(InvalidRequest));
    }
    let query: UpdateQuery = parse_query(req.uri().query())?;
    let id = policy_id(policy_target_id(req.uri().path())?)?;
    let body: UpdateBody = read_json_body_with_validated_query(req, MAX_ADMIN_REQUEST_BODY_SIZE).await?;
    if query.update_mask != "document" || body.name != name("policies", &id) || !valid_etag(&body.etag) {
        return Err(s3_error!(InvalidArgument));
    }
    Ok(Mutation {
        id,
        request_id: query.request_id,
        etag: Some(body.etag),
        document: Some(body.document),
    })
}

fn parse_delete(req: &AdminRequest) -> S3Result<Mutation> {
    if req.method() != Method::DELETE || !req.body_is_known_empty() {
        return Err(s3_error!(InvalidRequest));
    }
    let query: DeleteQuery = parse_query(req.uri().query())?;
    let id = policy_id(policy_target_id(req.uri().path())?)?;
    if !valid_etag(&query.etag) {
        return Err(s3_error!(InvalidArgument));
    }
    Ok(Mutation {
        id,
        request_id: query.request_id,
        etag: Some(query.etag),
        document: None,
    })
}

fn write_error(error: IamError) -> S3Error {
    let (status, code) = match error {
        IamError::PolicyRevisionMismatch => return etag_mismatch(),
        IamError::PolicyAlreadyExists => (StatusCode::CONFLICT, "PolicyAlreadyExists"),
        IamError::PolicyInUse => (StatusCode::PRECONDITION_FAILED, "PolicyInUse"),
        IamError::InvalidArgument | IamError::NoSuchPolicy => return iam_error_to_s3_error(error),
        _ => return s3_error!(ServiceUnavailable),
    };
    let mut error = S3Error::new(S3ErrorCode::Custom(code.into()));
    error.set_status_code(status);
    error
}

fn reply(id: &str, deleting: bool, receipt: &Value) -> S3Result<AdminResponse> {
    let fields = receipt.as_object().ok_or_else(|| s3_error!(ServiceUnavailable))?;
    if deleting && fields.is_empty() {
        return owned_json_response(StatusCode::OK, receipt);
    }
    if deleting || fields.len() != 1 {
        return Err(s3_error!(ServiceUnavailable));
    }
    let etag = receipt
        .get("etag")
        .and_then(Value::as_str)
        .filter(|value| valid_etag(value))
        .ok_or_else(|| s3_error!(ServiceUnavailable))?;
    owned_json_response(StatusCode::OK, &json!({"name":name("policies", id),"builtIn":false,"etag":etag}))
}

async fn mutate(
    mut req: AdminRequest,
    store: Arc<ECStore>,
    operation: &'static str,
    action: AdminAction,
    mutation: Mutation,
) -> S3Result<AdminResponse> {
    let Mutation {
        id,
        request_id,
        etag,
        document,
    } = mutation;
    let change = match (&document, &etag) {
        (Some(doc), None) => PolicyChange::Create(doc.parse()?),
        (Some(doc), Some(_)) => PolicyChange::Update(doc.parse()?),
        (None, Some(_)) => PolicyChange::Delete,
        (None, None) => return Err(s3_error!(InvalidRequest)),
    };
    let mut guards = IamWrite::acquire(&req, &store, operation, document.is_some()).await?;
    let current = authenticate_settings_request(&mut req).await?;
    guards.check(&current)?;
    let directory = DirectoryRequest::resolve(&req).await?;
    directory.require(action, None).await?;
    let app = directory.shared_context()?;
    let iam = app.iam().handle();
    let owner = if request_id.is_some() {
        Some(batch::owner(&req).await?)
    } else {
        None
    };
    let deleting = document.is_none();
    let replay = Request::for_owner(&req, operation, request_id.as_deref(), &(&id, &etag, document.map(|doc| doc.0)), || {
        owner.ok_or_else(|| s3_error!(AccessDenied))
    })?;
    if let Some(value) = guards.lookup(&replay, &app, &id).await? {
        return reply(&id, deleting, &value);
    }

    // An HTTP disconnect must not cancel a durable change between admission,
    // cache publication and completion of the original receipt.
    tokio::spawn(async move {
        let edit = iam
            .prepare_policy_change(&id, change, |revision| {
                etag.as_ref().is_some_and(|tag| policy_etag(store.id, &id, revision) == *tag)
            })
            .await
            .map_err(write_error)?;
        guards.prepare_replication().await?;
        let permit = match replay.begin(&store).await? {
            Admission::Replay(value) => return reply(&id, deleting, &value),
            Admission::Fresh(permit) => permit,
        };
        let mut changed = false;
        let committed = guards
            .confirm(
                match guards.site() {
                    Some(site) => edit.commit_fenced(&mut changed, site).await,
                    None => edit.commit_tracked(&mut changed).await,
                }
                .map_err(write_error),
                changed,
                revoke_express_iam_policy_cluster_wide(Some(&app)),
            )
            .await?;
        let receipt = match committed {
            Some(revision) => json!({"etag":policy_etag(store.id, &id, revision)}),
            None => json!({}),
        };
        if let Some(revision) = committed {
            guards
                .finish(permit, &app, &id, IamCacheRevision::Policy(revision), &receipt, changed)
                .await?;
        } else {
            permit.finish(&receipt).await?;
        }
        reply(&id, deleting, &receipt)
    })
    .await
    .map_err(|_| s3_error!(ServiceUnavailable))?
}

#[async_trait::async_trait]
impl Operation for CreatePolicyV5Handler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let action = AdminAction::CreatePolicyAdminAction;
        let store = authenticate_settings_request(&mut req).await?;
        authorize(&req, action).await?;
        let mutation = parse_create(&mut req).await?;
        mutate(req, store, "CreatePolicy", action, mutation).await
    }
}

#[async_trait::async_trait]
impl Operation for UpdatePolicyV5Handler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let action = AdminAction::CreatePolicyAdminAction;
        let store = authenticate_settings_request(&mut req).await?;
        authorize(&req, action).await?;
        let mutation = parse_update(&mut req).await?;
        mutate(req, store, "UpdatePolicy", action, mutation).await
    }
}

#[async_trait::async_trait]
impl Operation for DeletePolicyV5Handler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let action = AdminAction::DeletePolicyAdminAction;
        let store = authenticate_settings_request(&mut req).await?;
        authorize(&req, action).await?;
        let mutation = parse_delete(&req)?;
        mutate(req, store, "DeletePolicy", action, mutation).await
    }
}

#[cfg(test)]
mod tests;
