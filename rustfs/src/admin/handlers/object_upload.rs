// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Caller-owned resumable object uploads. The administration API owns the
//! durable session, while writes and aborts use the caller's native S3 paths.

mod native;
mod protocol;
mod receipt;
mod settlement;
mod staging;
#[cfg(test)]
mod tests;

use super::admin_v5::{UPLOAD_STATE_CHANGED, read_limited_json_body};
use super::bucket_settings_v5::{authenticate_settings_request, named_fields, present_value};
use super::groups_v5::batch::owner;
use super::inspection_v5::Inspect;
use super::pagination_v5::{PageScope, page_size, parse_query};
use super::upload_v5::{canonical_id, request_id_reused};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::runtime_sources::app_context_from_envelope;
use crate::admin::storage_api::bucket::utils::check_valid_bucket_name_strict;
use crate::admin::utils::owned_json_response;
use crate::app::RequestEnvelope;
use crate::storage::storage_api::{
    ECStore, StorageObjectInfo, StorageObjectOptions, contract::object::HTTPPreconditions, ecstore_config::com,
    ecstore_error::Error as StorageError, ecstore_object::WriteCommitGuard, with_config_object_write_lock,
};
use http::{HeaderMap, HeaderValue, Method, StatusCode, header};
use matchit::Params;
use protocol::{Cancel, Complete, Create, Get, Plan, View, WritePolicy, content_digest, part_number};
use receipt::{Claim, Key, Session, State};
pub(super) use receipt::{list_ids, sweep, visible};
use rustfs_s3_types::{S3Error, S3ErrorCode, S3Result, s3_error};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::sync::Arc;
use time::{Duration, OffsetDateTime, format_description::well_known::Rfc3339};
use uuid::Uuid;

pub(crate) struct CreateObjectUploadHandler;
pub(crate) struct GetObjectUploadHandler;
pub(crate) struct WriteObjectUploadPartHandler;
pub(crate) struct CompleteObjectUploadHandler;
pub(crate) struct DeleteObjectUploadHandler;

const MAX_CREATE_BODY: usize = 64 * 1024;
const MAX_COMPLETE_BODY: usize = 4096;

fn unavailable() -> S3Error {
    s3_error!(ServiceUnavailable)
}

fn invalid() -> S3Error {
    s3_error!(InvalidArgument)
}

fn conflict() -> S3Error {
    let mut error = S3Error::new(S3ErrorCode::Custom(UPLOAD_STATE_CHANGED.into()));
    error.set_status_code(StatusCode::CONFLICT);
    error
}

fn upload_id(params: &Params<'_, '_>) -> S3Result<Uuid> {
    params.get("upload").and_then(canonical_id).ok_or_else(invalid)
}

fn no_body(req: &AdminRequest) -> S3Result<()> {
    if !req.body_is_known_empty() {
        return Err(s3_error!(InvalidRequest));
    }
    Ok(())
}

fn cancel_view(req: &AdminRequest) -> S3Result<bool> {
    let mut values = req.headers().get_all("x-rustfs-admin-features").iter();
    let Some(value) = values.next() else { return Ok(false) };
    if values.next().is_some() {
        return Err(invalid());
    }
    match value.to_str().map_err(|_| invalid())? {
        "UPLOAD_CANCEL_VIEW" => Ok(true),
        "RECOVERY_DETAILS" | "RECOVERY_DETAILS,UPLOAD_RECOVERY_REASON" => Ok(false),
        _ => Err(invalid()),
    }
}

#[async_trait::async_trait]
impl Operation for CreateObjectUploadHandler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let store = authenticate_settings_request(&mut req).await?;
        let bucket = params.get("bucket").ok_or_else(invalid)?.to_owned();
        let input: Create = read_limited_json_body(&mut req, MAX_CREATE_BODY).await?;
        let id = canonical_id(&input.request_id).ok_or_else(invalid)?;
        let plan = Plan::new(bucket, input)?;
        let key = Key::new(&req, &store, id).await?;
        plan.authorize_create(&req).await?;
        let result = with_config_object_write_lock(store.clone(), key.lock(), move |guard| async move {
            key.reauthorize(&mut req, &store).await?;
            let start = plan.authorize_create(&req).await?;
            let incarnation = plan.generation(&start)?;
            plan.check_bucket(&store, incarnation).await?;
            let mut claim = Claim::acquire(store, guard, key).await?;
            if let Some(existing) = &claim.row {
                if existing.plan != plan {
                    return Err(request_id_reused());
                }
                if existing.incarnation != incarnation {
                    return Err(s3_error!(PreconditionFailed));
                }
            } else {
                claim.row = Some(Session::new(key, plan, incarnation));
                claim.save().await?;
            }
            claim.open(&mut req).await
        })
        .await
        .map_err(|_| unavailable())??;
        owned_json_response(StatusCode::OK, &result)
    }
}

#[async_trait::async_trait]
impl Operation for GetObjectUploadHandler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let store = authenticate_settings_request(&mut req).await?;
        no_body(&req)?;
        let query: Get = parse_query(req.uri().query())?;
        query.validate(cancel_view(&req)?)?;
        let key = Key::new(&req, &store, upload_id(&params)?).await?;
        let (session, _) = key.read(&store).await?.ok_or_else(|| s3_error!(NoSuchUpload))?;
        // Recovery from history has the original ID, but no client-side
        // copy of the creation parameters. Only continue an already admitted
        // installation on an explicit, unpaged session recovery request.
        let resume = query.view == View::Session
            && query.page_token.is_none()
            && query.parts_revision.is_none()
            && req
                .headers()
                .get("x-rustfs-admin-features")
                .is_some_and(|v| v == "RECOVERY_DETAILS,UPLOAD_RECOVERY_REASON")
            && matches!(session.state, State::Reserved | State::Prepared | State::Installing)
            && !session.expired();
        if resume {
            page_size(query.page_size.as_deref())?;
            session.authorize_write(&req, &store).await?;
        }
        // Polling only continues a previously admitted command. A fresh
        // cancellation still requires DELETE and the original condition.
        if resume
            || (query.view == View::Session && session.settlement_pending())
            || (query.view == View::CancelResult && matches!(session.state, State::Aborting | State::CleanupPending))
        {
            let result = with_config_object_write_lock(store.clone(), key.lock(), move |guard| async move {
                key.reauthorize(&mut req, &store).await?;
                let mut claim = Claim::acquire(store, guard, key).await?;
                if query.view == View::CancelResult {
                    let row = claim.session()?;
                    row.authorize_abort(&req, &claim.store).await?;
                    row.cancel_result(query.cancel_request_id.as_deref())?;
                    let input = row.cancellation.clone().ok_or_else(unavailable)?;
                    return claim.cancel(&mut req, input, true).await;
                }
                if resume
                    && matches!(claim.session()?.state, State::Reserved | State::Prepared | State::Installing)
                    && super::admin_v5::object_writes_available(&req, &claim.store, "CreateObjectUpload").await
                {
                    claim.session()?.authorize_write(&req, &claim.store).await?;
                    claim.open(&mut req).await?;
                } else if claim.session()?.settlement_pending() {
                    claim.settle().await?;
                }
                let row = claim.session()?;
                row.authorize_write(&req, &claim.store).await?;
                row.page(&req, query).await
            })
            .await
            .map_err(|_| unavailable())??;
            return owned_json_response(StatusCode::OK, &result);
        }
        let result = match query.view {
            View::Session => {
                session.authorize_write(&req, &store).await?;
                session.page(&req, query).await?
            }
            View::CancelCondition => {
                session.authorize_abort(&req, &store).await?;
                session.cancel_condition()?
            }
            View::CancelResult => {
                session.authorize_abort(&req, &store).await?;
                session.cancel_result(query.cancel_request_id.as_deref())?
            }
        };
        owned_json_response(StatusCode::OK, &result)
    }
}

#[async_trait::async_trait]
impl Operation for WriteObjectUploadPartHandler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let store = authenticate_settings_request(&mut req).await?;
        if req.uri().query().is_some() {
            return Err(s3_error!(InvalidRequest));
        }
        let key = Key::new(&req, &store, upload_id(&params)?).await?;
        let number = part_number(params.get("partNumber").ok_or_else(invalid)?)?;
        let digest = content_digest(req.headers())?;
        // Reading the stream is intentionally deferred until after authorization
        // against the persisted target, generation and declared part boundaries.
        let body = req.take_body();
        let result = with_config_object_write_lock(store.clone(), key.lock(), move |guard| async move {
            key.reauthorize(&mut req, &store).await?;
            let mut claim = Claim::acquire(store, guard, key).await?;
            claim.write(&mut req, body, number, digest).await
        })
        .await
        .map_err(|_| unavailable())??;
        owned_json_response(StatusCode::OK, &result)
    }
}

#[async_trait::async_trait]
impl Operation for CompleteObjectUploadHandler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let store = authenticate_settings_request(&mut req).await?;
        let input: Complete = read_limited_json_body(&mut req, MAX_COMPLETE_BODY).await?;
        input.validate()?;
        let key = Key::new(&req, &store, upload_id(&params)?).await?;
        let result = with_config_object_write_lock(store.clone(), key.lock(), move |guard| async move {
            key.reauthorize(&mut req, &store).await?;
            let mut claim = Claim::acquire(store, guard, key).await?;
            claim.complete(&mut req, input).await
        })
        .await
        .map_err(|_| unavailable())??;
        owned_json_response(StatusCode::OK, &result)
    }
}

#[async_trait::async_trait]
impl Operation for DeleteObjectUploadHandler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let store = authenticate_settings_request(&mut req).await?;
        no_body(&req)?;
        let input: Cancel = parse_query(req.uri().query())?;
        input.validate()?;
        let minimal = cancel_view(&req)?;
        let key = Key::new(&req, &store, upload_id(&params)?).await?;
        let result = with_config_object_write_lock(store.clone(), key.lock(), move |guard| async move {
            key.reauthorize(&mut req, &store).await?;
            let mut claim = Claim::acquire(store, guard, key).await?;
            claim.cancel(&mut req, input, minimal).await
        })
        .await
        .map_err(|_| unavailable())??;
        owned_json_response(StatusCode::OK, &result)
    }
}
