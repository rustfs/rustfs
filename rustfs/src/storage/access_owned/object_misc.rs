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

//! Authorization shapes that only migration batch E2 (rustfs/backlog#2765) uses: DeleteObject, DeleteObjects, RestoreObject and SelectObjectContent.
//!
//! Responsible for: the owned authorization function of each such operation, generic over
//! `AuthorizationRequest`, so the legacy `S3Access` hook and `Served::authorize` call the same code.
//! Not responsible for: shapes more than one batch shares (those stay in `storage/access.rs`), the
//! policy evaluation itself (`authorize_request`), or the operation's use case.
//! Upstream: the legacy hook in `storage/access.rs` and the batch's `server/gateway_handlers/object_misc.rs`.
//! Downstream: the shared shapes in `storage/access.rs`.
//!
//! DeleteObject: the decisions its use case adds afterwards (`ReplicateDelete`, every descendant of
//! a recursive force delete) are not here.

use crate::storage::ReplicationStatusType;
#[cfg(test)]
use crate::storage::authorization::wait_for_object_generation_test_hook;
use crate::storage::authorization::{
    AuthorizationRequest, BucketGenerationGuard, PendingDeleteBucketGenerationGuard, audit_request_denial, authorize_request,
    has_bypass_governance_header, invalid_force_delete_header, load_bucket_generation, missing_req_info_error,
    recursive_force_delete_has_authenticated_caller, req_info_mut,
};
use crate::storage::authorization_actions::delete_object_authorize_action;
use crate::storage::denial_audit::DenialAuditor;
use crate::storage::options::{destination_version_id, replica_delete_marker_create};
use crate::storage::storage_api::runtime_sources_consumer::ServerContextSlot;
use futures::future::BoxFuture;
use rustfs_policy::policy::action::{Action, S3Action};
use rustfs_s3_types::{S3Error, S3ErrorCode, S3Result, s3_error};
use rustfs_utils::http::{AMZ_BUCKET_REPLICATION_STATUS, force_delete_header};

/// The bulk engine authorizes each entry after this request-level target setup.
pub(crate) fn authorize_delete_objects<R: AuthorizationRequest + ?Sized>(req: &mut R, bucket: &str) -> S3Result<()> {
    let info = req_info_mut(req)?;
    info.bucket = Some(bucket.to_owned());
    info.object = None;
    info.version_id = None;
    Ok(())
}

/// Both RestoreObject edges retain the bucket generation read before policy evaluation.
pub(crate) fn authorize_restore_object<'a, R: AuthorizationRequest + ?Sized>(
    server_ctx: &'a ServerContextSlot,
    req: &'a mut R,
    bucket: &'a str,
    key: &'a str,
    version_id: Option<&'a str>,
) -> BoxFuture<'a, S3Result<()>> {
    authorize_restore_object_erased(server_ctx, req.as_dyn_mut(), bucket, key, version_id)
}

fn authorize_restore_object_erased<'a>(
    server_ctx: &'a ServerContextSlot,
    req: &'a mut dyn AuthorizationRequest,
    bucket: &'a str,
    key: &'a str,
    version_id: Option<&'a str>,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        let bucket_generation = load_bucket_generation(server_ctx, req, bucket).await;
        #[cfg(test)]
        wait_for_object_generation_test_hook(bucket).await;
        let req_info = req_info_mut(req)?;
        req_info.bucket = Some(bucket.to_owned());
        req_info.object = Some(key.to_owned());
        req_info.version_id = version_id.map(str::to_owned);

        authorize_request(req, Action::S3Action(S3Action::RestoreObjectAction)).await?;
        req.install_bucket_generation(bucket_generation?);
        Ok(())
    })
}

/// DeleteObject's authorization on either edge: the bucket generation is loaded before the
/// decision, and the guard it becomes is installed for the use case after an allow.
pub(crate) fn authorize_delete_object<'a, R: AuthorizationRequest + ?Sized>(
    server_ctx: &'a ServerContextSlot,
    req: &'a mut R,
    bucket: &'a str,
    key: &'a str,
    version_id: Option<&'a str>,
) -> BoxFuture<'a, S3Result<()>> {
    authorize_delete_object_erased(server_ctx, req.as_dyn_mut(), bucket, key, version_id)
}

fn authorize_delete_object_erased<'a>(
    server_ctx: &'a ServerContextSlot,
    req: &'a mut dyn AuthorizationRequest,
    bucket: &'a str,
    key: &'a str,
    version_id: Option<&'a str>,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        let bucket_generation = load_bucket_generation(server_ctx, req, bucket).await;
        #[cfg(test)]
        wait_for_object_generation_test_hook(bucket).await;
        let guard = decide_delete_object_erased(req, bucket, key, version_id, bucket_generation).await?;
        req.install_pending_delete_bucket_generation(guard);
        Ok(())
    })
}

/// DeleteObject's decision, in the legacy order: `NoSuchBucket` before policy, then
/// `DeleteObject` for marker creation or `DeleteObjectVersion` for a version removal,
/// `ForceDeleteObject` for a force delete, the authenticated-caller rule
/// for a recursive force delete, and `BypassGovernanceRetention` when the header asks for it.
/// Returns the guard `bucket_generation` becomes.
pub(crate) fn decide_delete_object<'a, R: AuthorizationRequest + ?Sized>(
    req: &'a mut R,
    bucket: &'a str,
    key: &'a str,
    version_id: Option<&'a str>,
    bucket_generation: S3Result<BucketGenerationGuard>,
) -> BoxFuture<'a, S3Result<PendingDeleteBucketGenerationGuard>> {
    decide_delete_object_erased(req.as_dyn_mut(), bucket, key, version_id, bucket_generation)
}

fn decide_delete_object_erased<'a>(
    req: &'a mut dyn AuthorizationRequest,
    bucket: &'a str,
    key: &'a str,
    version_id: Option<&'a str>,
    bucket_generation: S3Result<BucketGenerationGuard>,
) -> BoxFuture<'a, S3Result<PendingDeleteBucketGenerationGuard>> {
    Box::pin(async move {
        if let Err(err) = &bucket_generation
            && err.code() == &S3ErrorCode::NoSuchBucket
        {
            return Err(S3Error::with_message(
                S3ErrorCode::NoSuchBucket,
                err.message().unwrap_or("The specified bucket does not exist").to_string(),
            ));
        }

        let replica_request = req
            .headers()
            .get(AMZ_BUCKET_REPLICATION_STATUS)
            .and_then(|value| value.to_str().ok())
            .is_some_and(|value| value == ReplicationStatusType::Replica.as_str());
        // Keep the destination ID visible to version-scoped policies. For a marker
        // creation it identifies the new marker and grants no authority to remove data.
        let creates_marker = replica_request && replica_delete_marker_create(version_id, req.headers());
        let version_id = if replica_request {
            destination_version_id(version_id, req.headers())
        } else {
            version_id.map(str::to_owned)
        };
        let req_info = req.req_info_mut().ok_or_else(missing_req_info_error)?;
        req_info.bucket = Some(bucket.to_owned());
        req_info.object = Some(key.to_owned());
        req_info.version_id = version_id;
        let authenticated = req_info.is_owner || req_info.cred.is_some();
        let action = if creates_marker {
            Action::S3Action(S3Action::DeleteObjectAction)
        } else {
            delete_object_authorize_action(req_info.version_id.as_deref())
        };

        authorize_request(req, action).await?;

        let force_delete = match force_delete_header(req.headers()) {
            Ok(value) => value.unwrap_or(false),
            Err(_) => return Err(invalid_force_delete_header()),
        };
        // The REPLICA header is caller-supplied, so it does not skip this check; `s3:*` does not
        // grant `s3:ForceDeleteObject`.
        if force_delete {
            authorize_request(req, Action::S3Action(S3Action::ForceDeleteObjectAction)).await?;
        }
        if !recursive_force_delete_has_authenticated_caller(req.headers(), authenticated, replica_request) {
            audit_request_denial(
                req,
                DenialAuditor::global(),
                "recursive_force_delete_requires_authenticated_caller",
                Action::S3Action(S3Action::ForceDeleteObjectAction),
            );
            return Err(s3_error!(AccessDenied, "Recursive force-delete requires an authenticated caller"));
        }

        if has_bypass_governance_header(req.headers()) {
            authorize_request(req, Action::S3Action(S3Action::BypassGovernanceRetentionAction)).await?;
        }

        Ok(PendingDeleteBucketGenerationGuard::from_result(bucket_generation))
    })
}

/// Select reads the current object and needs the same GetObject permission on either edge.
pub(crate) fn authorize_select_object_content<'a, R: AuthorizationRequest + ?Sized>(
    req: &'a mut R,
    bucket: &'a str,
    key: &'a str,
) -> BoxFuture<'a, S3Result<()>> {
    authorize_select_object_content_erased(req.as_dyn_mut(), bucket, key)
}

fn authorize_select_object_content_erased<'a>(
    req: &'a mut dyn AuthorizationRequest,
    bucket: &'a str,
    key: &'a str,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        let req_info = req_info_mut(req)?;
        req_info.bucket = Some(bucket.to_owned());
        req_info.object = Some(key.to_owned());
        authorize_request(req, Action::S3Action(S3Action::GetObjectAction)).await
    })
}
