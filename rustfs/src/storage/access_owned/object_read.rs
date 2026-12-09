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

//! Authorization shapes that only migration batch C (rustfs/backlog#2765) uses: GetObject, HeadObject and GetObjectAttributes.
//!
//! Responsible for: the owned authorization function of each such operation, generic over
//! `AuthorizationRequest`, so the legacy `S3Access` hook and `Served::authorize` call the same code.
//! Not responsible for: shapes more than one batch shares (those stay in `storage/access.rs`), the
//! policy evaluation itself (`authorize_request`), or the operation's use case.
//! Upstream: the legacy hook in `storage/access.rs` and the batch's `server/gateway_handlers/object_read.rs`.
//! Downstream: the shared shapes in `storage/access.rs`.

pub(crate) use crate::storage::authorization::capture_odm_read_generation;
use crate::storage::authorization::{
    AuthorizationRequest, OdmReadGenerationGuard, authorize_object_request, authorize_request, req_info_mut,
};
use crate::storage::authorization_actions::versioned_read_action;
use crate::storage::storage_api::runtime_sources_consumer::ServerContextSlot;
use futures::future::BoxFuture;
use rustfs_policy::policy::action::{Action, S3Action};
use rustfs_s3_types::S3Result;
use rustfs_utils::http::{SUFFIX_SOURCE_REPLICATION_CHECK, get_header};

/// GET uses the same versioned read decision and ODM snapshot on both edges.
pub(crate) fn authorize_get_object<'a, R: AuthorizationRequest + ?Sized>(
    server_ctx: &'a ServerContextSlot,
    req: &'a mut R,
    bucket: &'a str,
    key: &'a str,
    version_id: Option<&'a str>,
) -> BoxFuture<'a, S3Result<()>> {
    authorize_get_object_erased(server_ctx, req.as_dyn_mut(), bucket, key, version_id)
}

fn authorize_get_object_erased<'a>(
    server_ctx: &'a ServerContextSlot,
    req: &'a mut dyn AuthorizationRequest,
    bucket: &'a str,
    key: &'a str,
    version_id: Option<&'a str>,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        let source_generation = capture_odm_read_generation(server_ctx, req, bucket).await;
        authorize_object_request(req, bucket, key, version_id, versioned_read_action(version_id)).await?;
        req.install_odm_read_generation(source_generation);
        Ok(())
    })
}

/// Applies handler-side read guards (signed query hoisting, `ReqInfo` target binding, and the
/// `OdmReadGenerationGuard` captured before early policy evaluation) after the gateway's early
/// gate already approved the exact same versioned read policy check.
pub(crate) fn finish_early_authorized_read<R: AuthorizationRequest + ?Sized>(
    req: &mut R,
    bucket: &str,
    key: &str,
    version_id: Option<&str>,
    source_generation: OdmReadGenerationGuard,
) -> S3Result<()> {
    if let Some(query) = req
        .uri()
        .query()
        .filter(|q| crate::auth::query_may_carry_hoistable_amz_param(q))
        .map(str::to_owned)
    {
        crate::auth::hoist_signed_query_params(req.headers_mut(), Some(query.as_str()))?;
    }
    let info = req_info_mut(req)?;
    info.bucket = Some(bucket.to_owned());
    info.object = Some(key.to_owned());
    info.version_id = version_id.map(str::to_owned);
    req.install_odm_read_generation(source_generation);
    Ok(())
}

/// Both HEAD edges retain the captured ODM generation and the additional replication decision.
pub(crate) fn authorize_head_object<'a, R: AuthorizationRequest + ?Sized>(
    server_ctx: &'a ServerContextSlot,
    req: &'a mut R,
    bucket: &'a str,
    key: &'a str,
    version_id: Option<&'a str>,
) -> BoxFuture<'a, S3Result<()>> {
    authorize_head_object_erased(server_ctx, req.as_dyn_mut(), bucket, key, version_id)
}

fn authorize_head_object_erased<'a>(
    server_ctx: &'a ServerContextSlot,
    req: &'a mut dyn AuthorizationRequest,
    bucket: &'a str,
    key: &'a str,
    version_id: Option<&'a str>,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        let source_generation = capture_odm_read_generation(server_ctx, req, bucket).await;
        let info = req_info_mut(req)?;
        info.bucket = Some(bucket.to_owned());
        info.object = Some(key.to_owned());
        info.version_id = version_id.map(str::to_owned);
        authorize_request(req, versioned_read_action(version_id)).await?;
        if get_header(req.headers(), SUFFIX_SOURCE_REPLICATION_CHECK).as_deref() == Some("true") {
            authorize_request(req, Action::S3Action(S3Action::ReplicateObjectAction)).await?;
            req_info_mut(req)?.replication_request_authorized = true;
        }
        req.install_odm_read_generation(source_generation);
        Ok(())
    })
}

/// Attributes require two IAM decisions on the same resource and original version.
pub(crate) fn authorize_get_object_attributes<'a, R: AuthorizationRequest + ?Sized>(
    req: &'a mut R,
    bucket: &'a str,
    key: &'a str,
    version_id: Option<&'a str>,
) -> BoxFuture<'a, S3Result<()>> {
    authorize_get_object_attributes_erased(req.as_dyn_mut(), bucket, key, version_id)
}

fn authorize_get_object_attributes_erased<'a>(
    req: &'a mut dyn AuthorizationRequest,
    bucket: &'a str,
    key: &'a str,
    version_id: Option<&'a str>,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        let attributes = if version_id.is_some() {
            S3Action::GetObjectVersionAttributesAction
        } else {
            S3Action::GetObjectAttributesAction
        };
        authorize_object_request(req, bucket, key, version_id, Action::S3Action(attributes)).await?;
        authorize_request(req, versioned_read_action(version_id)).await
    })
}
