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

//! Authorization shapes that only migration batch B1 (rustfs/backlog#2765) uses: object ACL, tagging, legal hold, retention and torrent.
//!
//! Responsible for: the owned authorization function of each such operation, generic over
//! `AuthorizationRequest`, so the legacy `S3Access` hook and `Served::authorize` call the same code.
//! Not responsible for: shapes more than one batch shares (those stay in `storage/access.rs`), the
//! policy evaluation itself (`authorize_request`), or the operation's use case.
//! Upstream: the legacy hook in `storage/access.rs` and the batch's `server/gateway_handlers/object_meta.rs`.
//! Downstream: the shared shapes in `storage/access.rs`.

use crate::error::ApiError;
use crate::storage::authorization::{
    AuthorizationRequest, authorize_object_request, authorize_request, has_bypass_governance_header, load_bucket_generation,
    req_info_mut, set_requested_object_lock_retain_until,
};
use crate::storage::authorization_actions::versioned_tagging_action;
pub(crate) use crate::storage::request_markers::{RequestedObjectLegalHold, RequestedObjectLockRetention, RequestedObjectTags};
use crate::storage::storage_api::runtime_sources_consumer::ServerContextSlot;
use futures::future::BoxFuture;
use rustfs_policy::policy::action::{Action, S3Action};
use rustfs_s3_types::S3Result;

/// GetObjectTagging and DeleteObjectTagging: the plain object shape, with the tagging action
/// swapped for its version action when the request names a version.
pub(crate) fn authorize_object_tagging_request<'a, R: AuthorizationRequest + ?Sized>(
    req: &'a mut R,
    bucket: &'a str,
    key: &'a str,
    version_id: Option<&'a str>,
    action: S3Action,
) -> BoxFuture<'a, S3Result<()>> {
    authorize_object_tagging_request_erased(req.as_dyn_mut(), bucket, key, version_id, action)
}

fn authorize_object_tagging_request_erased<'a>(
    req: &'a mut dyn AuthorizationRequest,
    bucket: &'a str,
    key: &'a str,
    version_id: Option<&'a str>,
    action: S3Action,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(
        async move { authorize_object_request(req, bucket, key, version_id, versioned_tagging_action(action, version_id)).await },
    )
}

fn authorize_metadata_mutation<'a>(
    req: &'a mut dyn AuthorizationRequest,
    server: &'a ServerContextSlot,
    bucket: &'a str,
    key: &'a str,
    version_id: Option<&'a str>,
    action: Action,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        let generation = load_bucket_generation(server, req, bucket).await;
        authorize_object_request(req, bucket, key, version_id, action).await?;
        // Preserve native argument errors before returning a failed lookup. Successful
        // captures keep the use case's existing version/header/key validation order.
        if generation.is_err() {
            crate::storage::storage_api::access_consumer::check_object_args(bucket, key).map_err(ApiError::from)?;
        }
        req.install_bucket_generation(generation?);
        Ok(())
    })
}

pub(crate) fn authorize_put_object_acl<'a, R: AuthorizationRequest + ?Sized>(
    req: &'a mut R,
    server: &'a ServerContextSlot,
    bucket: &'a str,
    key: &'a str,
    version_id: Option<&'a str>,
) -> BoxFuture<'a, S3Result<()>> {
    authorize_put_object_acl_erased(req.as_dyn_mut(), server, bucket, key, version_id)
}

fn authorize_put_object_acl_erased<'a>(
    req: &'a mut dyn AuthorizationRequest,
    server: &'a ServerContextSlot,
    bucket: &'a str,
    key: &'a str,
    version_id: Option<&'a str>,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        authorize_metadata_mutation(req, server, bucket, key, version_id, Action::S3Action(S3Action::PutObjectAclAction)).await
    })
}

pub(crate) fn authorize_delete_object_tagging<'a, R: AuthorizationRequest + ?Sized>(
    req: &'a mut R,
    server: &'a ServerContextSlot,
    bucket: &'a str,
    key: &'a str,
    version_id: Option<&'a str>,
) -> BoxFuture<'a, S3Result<()>> {
    authorize_delete_object_tagging_erased(req.as_dyn_mut(), server, bucket, key, version_id)
}

fn authorize_delete_object_tagging_erased<'a>(
    req: &'a mut dyn AuthorizationRequest,
    server: &'a ServerContextSlot,
    bucket: &'a str,
    key: &'a str,
    version_id: Option<&'a str>,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        authorize_metadata_mutation(
            req,
            server,
            bucket,
            key,
            version_id,
            versioned_tagging_action(S3Action::DeleteObjectTaggingAction, version_id),
        )
        .await
    })
}

/// Authorize the version and tag conditions using the original query and XML tag set.
pub(crate) fn authorize_put_object_tagging<'a, R: AuthorizationRequest + ?Sized>(
    req: &'a mut R,
    server: &'a ServerContextSlot,
    bucket: &'a str,
    key: &'a str,
    version_id: Option<&'a str>,
    tags: RequestedObjectTags,
) -> BoxFuture<'a, S3Result<()>> {
    authorize_put_object_tagging_erased(req.as_dyn_mut(), server, bucket, key, version_id, tags)
}

fn authorize_put_object_tagging_erased<'a>(
    req: &'a mut dyn AuthorizationRequest,
    server: &'a ServerContextSlot,
    bucket: &'a str,
    key: &'a str,
    version_id: Option<&'a str>,
    tags: RequestedObjectTags,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        req.install_requested_object_tags(tags);
        authorize_metadata_mutation(
            req,
            server,
            bucket,
            key,
            version_id,
            versioned_tagging_action(S3Action::PutObjectTaggingAction, version_id),
        )
        .await
    })
}

pub(crate) fn authorize_replica_tag_repair<'a, R: AuthorizationRequest + ?Sized>(
    req: &'a mut R,
    server: &'a ServerContextSlot,
    bucket: &'a str,
    key: &'a str,
    version_id: &'a str,
    tags: RequestedObjectTags,
) -> BoxFuture<'a, S3Result<()>> {
    authorize_replica_tag_repair_erased(req.as_dyn_mut(), server, bucket, key, version_id, tags)
}

fn authorize_replica_tag_repair_erased<'a>(
    req: &'a mut dyn AuthorizationRequest,
    server: &'a ServerContextSlot,
    bucket: &'a str,
    key: &'a str,
    version_id: &'a str,
    tags: RequestedObjectTags,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        req.install_requested_object_tags(tags);
        authorize_metadata_mutation(
            req,
            server,
            bucket,
            key,
            Some(version_id),
            Action::S3Action(S3Action::ReplicateTagsAction),
        )
        .await
    })
}

pub(crate) fn authorize_replica_checksum_repair<'a, R: AuthorizationRequest + ?Sized>(
    req: &'a mut R,
    server: &'a ServerContextSlot,
    bucket: &'a str,
    key: &'a str,
    version_id: &'a str,
) -> BoxFuture<'a, S3Result<()>> {
    authorize_replica_checksum_repair_erased(req.as_dyn_mut(), server, bucket, key, version_id)
}

fn authorize_replica_checksum_repair_erased<'a>(
    req: &'a mut dyn AuthorizationRequest,
    server: &'a ServerContextSlot,
    bucket: &'a str,
    key: &'a str,
    version_id: &'a str,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        authorize_metadata_mutation(
            req,
            server,
            bucket,
            key,
            Some(version_id),
            Action::S3Action(S3Action::ReplicateObjectAction),
        )
        .await
    })
}

/// Authorize the hold from the decoded XML for the exact version the request names.
pub(crate) fn authorize_put_object_legal_hold<'a, R: AuthorizationRequest + ?Sized>(
    req: &'a mut R,
    server: &'a ServerContextSlot,
    bucket: &'a str,
    key: &'a str,
    version_id: Option<&'a str>,
    legal_hold: RequestedObjectLegalHold,
) -> BoxFuture<'a, S3Result<()>> {
    authorize_put_object_legal_hold_erased(req.as_dyn_mut(), server, bucket, key, version_id, legal_hold)
}

fn authorize_put_object_legal_hold_erased<'a>(
    req: &'a mut dyn AuthorizationRequest,
    server: &'a ServerContextSlot,
    bucket: &'a str,
    key: &'a str,
    version_id: Option<&'a str>,
    legal_hold: RequestedObjectLegalHold,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        req.install_requested_legal_hold(legal_hold);
        let info = req_info_mut(req)?;
        info.bucket = Some(bucket.to_owned());
        info.object = Some(key.to_owned());
        info.version_id = version_id.map(str::to_owned);

        let generation = load_bucket_generation(server, req, bucket).await;
        authorize_request(req, Action::S3Action(S3Action::PutObjectLegalHoldAction)).await?;
        req.install_bucket_generation(generation?);
        Ok(())
    })
}

/// Authorize the requested retention, then separately authorize a true governance bypass.
pub(crate) fn authorize_put_object_retention<'a, R: AuthorizationRequest + ?Sized>(
    req: &'a mut R,
    server: &'a ServerContextSlot,
    bucket: &'a str,
    key: &'a str,
    version_id: Option<&'a str>,
    retention: RequestedObjectLockRetention,
) -> BoxFuture<'a, S3Result<()>> {
    authorize_put_object_retention_erased(req.as_dyn_mut(), server, bucket, key, version_id, retention)
}

fn authorize_put_object_retention_erased<'a>(
    req: &'a mut dyn AuthorizationRequest,
    server: &'a ServerContextSlot,
    bucket: &'a str,
    key: &'a str,
    version_id: Option<&'a str>,
    retention: RequestedObjectLockRetention,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        let info = req_info_mut(req)?;
        info.bucket = Some(bucket.to_owned());
        info.object = Some(key.to_owned());
        info.version_id = version_id.map(str::to_owned);

        let generation = load_bucket_generation(server, req, bucket).await;
        set_requested_object_lock_retain_until(req, retention.retain_until);
        req.install_requested_retention(retention);
        authorize_request(req, Action::S3Action(S3Action::PutObjectRetentionAction)).await?;
        if has_bypass_governance_header(req.headers()) {
            authorize_request(req, Action::S3Action(S3Action::BypassGovernanceRetentionAction)).await?;
        }
        req.install_bucket_generation(generation?);
        Ok(())
    })
}
