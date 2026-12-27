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

//! The gateway operations of migration batch B1 (rustfs/backlog#2766): object ACL, tagging, legal
//! hold, retention and torrent. Tagging and the three body-driven writes are appended here.

use super::{OpRow, Served, row};
use crate::app::RequestEnvelope;
use crate::app::object_meta::ObjectMetaUsecase;
use crate::app::object_meta::torrent::execute_get_object_torrent;
use crate::runtime_sources::AppContext;
use crate::storage_api::server::http::access::access_owned::object_meta::{
    RequestedObjectLegalHold, RequestedObjectLockRetention, RequestedObjectTags, authorize_delete_object_tagging,
    authorize_object_tagging_request, authorize_put_object_acl, authorize_put_object_legal_hold, authorize_put_object_retention,
    authorize_put_object_tagging,
};
use crate::storage_api::server::http::access::{authorize_object_request, versioned_acl_action};
use futures::future::BoxFuture;
use rustfs_gateway::{Req, Resp, dto};
use rustfs_gateway_types::{BucketName, ObjectKey};
use rustfs_policy::policy::action::{Action, S3Action};
use rustfs_s3_ops::S3Operation;
use rustfs_s3_types::{S3Error, S3ErrorCode, S3Result};
use std::sync::Arc;

pub(super) const ROWS: &[OpRow] = &[
    row::<dto::GetObjectTorrent>(),
    row::<dto::GetObjectAcl>(),
    row::<dto::PutObjectAcl>(),
    row::<dto::GetObjectLegalHold>(),
    row::<dto::GetObjectRetention>(),
    row::<dto::PutObjectLegalHold>(),
    row::<dto::PutObjectRetention>(),
    row::<dto::GetObjectTagging>(),
    row::<dto::DeleteObjectTagging>(),
    row::<dto::PutObjectTagging>(),
];

/// What the legacy hooks of the ACL, legal-hold and retention reads make: the decoded object, its
/// named version, and the selected action.
fn authorize_object<'a>(
    envelope: &'a mut RequestEnvelope,
    (bucket, key, version_id): (&'a BucketName, &'a ObjectKey, Option<&'a str>),
    action: Action,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move { authorize_object_request(envelope, bucket.as_str(), key.as_str(), version_id, action).await })
}

impl Served for dto::GetObjectTorrent {
    const METRIC: S3Operation = S3Operation::GetObjectTorrent;

    /// Every caller receives the same `NoSuchKey` answer.
    fn authorize<'a>(_envelope: &'a mut RequestEnvelope, _request: &'a Req<Self>) -> BoxFuture<'a, S3Result<()>> {
        Box::pin(async { Ok(()) })
    }

    fn execute(
        _context: Option<Arc<AppContext>>,
        _envelope: RequestEnvelope,
        request: Req<Self>,
    ) -> BoxFuture<'static, S3Result<Resp<Self>>> {
        Box::pin(async move { execute_get_object_torrent(request.into_input()).map(Resp::new) })
    }
}

impl Served for dto::GetObjectAcl {
    const METRIC: S3Operation = S3Operation::GetObjectAcl;

    fn authorize<'a>(envelope: &'a mut RequestEnvelope, request: &'a Req<Self>) -> BoxFuture<'a, S3Result<()>> {
        Box::pin(async move {
            let input = request.input();
            let object = (&input.bucket, &input.key, input.version_id.as_deref());
            authorize_object(envelope, object, versioned_acl_action(input.version_id.as_deref())).await
        })
    }

    fn execute(
        context: Option<Arc<AppContext>>,
        envelope: RequestEnvelope,
        request: Req<Self>,
    ) -> BoxFuture<'static, S3Result<Resp<Self>>> {
        Box::pin(async move {
            let usecase = ObjectMetaUsecase::with_context(context);
            usecase
                .execute_get_object_acl(envelope, request.into_input())
                .await
                .map(Resp::new)
        })
    }
}

impl Served for dto::PutObjectAcl {
    const METRIC: S3Operation = S3Operation::PutObjectAcl;

    fn authorize<'a>(envelope: &'a mut RequestEnvelope, request: &'a Req<Self>) -> BoxFuture<'a, S3Result<()>> {
        Box::pin(async move {
            let input = request.input();
            let server = envelope
                .server_context()
                .cloned()
                .ok_or_else(|| S3Error::with_message(S3ErrorCode::InternalError, "server context is not initialized"))?;
            authorize_put_object_acl(envelope, &server, input.bucket.as_str(), input.key.as_str(), input.version_id.as_deref())
                .await
        })
    }

    fn execute(
        context: Option<Arc<AppContext>>,
        envelope: RequestEnvelope,
        request: Req<Self>,
    ) -> BoxFuture<'static, S3Result<Resp<Self>>> {
        Box::pin(async move {
            let usecase = ObjectMetaUsecase::with_context(context);
            usecase
                .execute_put_object_acl(envelope, request.into_input())
                .await
                .map(Resp::new)
        })
    }
}

// The Gateway retention and legal-hold fixtures share this exact 404 body text.
// Keep the legacy message table and any explicit storage error intact.
fn object_lock_read_error(mut error: S3Error) -> S3Error {
    if error.code() == &S3ErrorCode::NoSuchObjectLockConfiguration && error.message().is_none() {
        error.set_message("The specified object does not have an ObjectLock configuration");
    }
    error
}

impl Served for dto::GetObjectLegalHold {
    const METRIC: S3Operation = S3Operation::GetObjectLegalHold;

    fn authorize<'a>(envelope: &'a mut RequestEnvelope, request: &'a Req<Self>) -> BoxFuture<'a, S3Result<()>> {
        Box::pin(async move {
            let input = request.input();
            let object = (&input.bucket, &input.key, input.version_id.as_deref());
            authorize_object(envelope, object, Action::S3Action(S3Action::GetObjectLegalHoldAction)).await
        })
    }

    fn execute(
        context: Option<Arc<AppContext>>,
        envelope: RequestEnvelope,
        request: Req<Self>,
    ) -> BoxFuture<'static, S3Result<Resp<Self>>> {
        Box::pin(async move {
            let usecase = ObjectMetaUsecase::with_context(context);
            usecase
                .execute_get_object_legal_hold(envelope, request.into_input())
                .await
                .map(Resp::new)
                .map_err(object_lock_read_error)
        })
    }
}

impl Served for dto::GetObjectRetention {
    const METRIC: S3Operation = S3Operation::GetObjectRetention;

    fn authorize<'a>(envelope: &'a mut RequestEnvelope, request: &'a Req<Self>) -> BoxFuture<'a, S3Result<()>> {
        Box::pin(async move {
            let input = request.input();
            let object = (&input.bucket, &input.key, input.version_id.as_deref());
            authorize_object(envelope, object, Action::S3Action(S3Action::GetObjectRetentionAction)).await
        })
    }

    fn execute(
        context: Option<Arc<AppContext>>,
        envelope: RequestEnvelope,
        request: Req<Self>,
    ) -> BoxFuture<'static, S3Result<Resp<Self>>> {
        Box::pin(async move {
            let usecase = ObjectMetaUsecase::with_context(context);
            usecase
                .execute_get_object_retention(envelope, request.into_input())
                .await
                .map(Resp::new)
                .map_err(object_lock_read_error)
        })
    }
}

impl Served for dto::GetObjectTagging {
    const METRIC: S3Operation = S3Operation::GetObjectTagging;

    fn authorize<'a>(envelope: &'a mut RequestEnvelope, request: &'a Req<Self>) -> BoxFuture<'a, S3Result<()>> {
        Box::pin(async move {
            let input = request.input();
            let (bucket, key, version_id) = (input.bucket.as_str(), input.key.as_str(), input.version_id.as_deref());
            authorize_object_tagging_request(envelope, bucket, key, version_id, S3Action::GetObjectTaggingAction).await
        })
    }

    fn execute(
        context: Option<Arc<AppContext>>,
        envelope: RequestEnvelope,
        request: Req<Self>,
    ) -> BoxFuture<'static, S3Result<Resp<Self>>> {
        Box::pin(async move {
            let usecase = ObjectMetaUsecase::with_context(context);
            usecase
                .execute_get_object_tagging(envelope, request.into_input())
                .await
                .map(Resp::new)
        })
    }
}

impl Served for dto::DeleteObjectTagging {
    const METRIC: S3Operation = S3Operation::DeleteObjectTagging;

    fn authorize<'a>(envelope: &'a mut RequestEnvelope, request: &'a Req<Self>) -> BoxFuture<'a, S3Result<()>> {
        Box::pin(async move {
            let input = request.input();
            let (bucket, key, version_id) = (input.bucket.as_str(), input.key.as_str(), input.version_id.as_deref());
            let server = envelope
                .server_context()
                .cloned()
                .ok_or_else(|| S3Error::with_message(S3ErrorCode::InternalError, "server context is not initialized"))?;
            authorize_delete_object_tagging(envelope, &server, bucket, key, version_id).await
        })
    }

    fn execute(
        context: Option<Arc<AppContext>>,
        envelope: RequestEnvelope,
        request: Req<Self>,
    ) -> BoxFuture<'static, S3Result<Resp<Self>>> {
        Box::pin(async move {
            let usecase = ObjectMetaUsecase::with_context(context);
            usecase
                .execute_delete_object_tagging(envelope, request.into_input())
                .await
                .map(Resp::new)
        })
    }
}

impl Served for dto::PutObjectTagging {
    const METRIC: S3Operation = S3Operation::PutObjectTagging;

    fn authorize<'a>(envelope: &'a mut RequestEnvelope, request: &'a Req<Self>) -> BoxFuture<'a, S3Result<()>> {
        Box::pin(async move {
            let input = request.input();
            let tags = RequestedObjectTags(
                input
                    .tagging
                    .tag_set
                    .iter()
                    .filter_map(|tag| Some((tag.key.clone()?, tag.value.clone()?)))
                    .collect(),
            );
            let server = envelope
                .server_context()
                .cloned()
                .ok_or_else(|| S3Error::with_message(S3ErrorCode::InternalError, "server context is not initialized"))?;
            authorize_put_object_tagging(
                envelope,
                &server,
                input.bucket.as_str(),
                input.key.as_str(),
                input.version_id.as_deref(),
                tags,
            )
            .await
        })
    }

    fn execute(
        context: Option<Arc<AppContext>>,
        envelope: RequestEnvelope,
        request: Req<Self>,
    ) -> BoxFuture<'static, S3Result<Resp<Self>>> {
        Box::pin(async move {
            let usecase = ObjectMetaUsecase::with_context(context);
            usecase
                .execute_put_object_tagging(envelope, request.into_input())
                .await
                .map(Resp::new)
        })
    }
}

impl Served for dto::PutObjectLegalHold {
    const METRIC: S3Operation = S3Operation::PutObjectLegalHold;

    fn authorize<'a>(envelope: &'a mut RequestEnvelope, request: &'a Req<Self>) -> BoxFuture<'a, S3Result<()>> {
        Box::pin(async move {
            let input = request.input();
            let server = envelope
                .server_context()
                .cloned()
                .ok_or_else(|| S3Error::with_message(S3ErrorCode::InternalError, "server context is not initialized"))?;
            let legal_hold = RequestedObjectLegalHold(input.legal_hold.status.as_ref().map(|status| status.as_str().to_owned()));
            authorize_put_object_legal_hold(
                envelope,
                &server,
                input.bucket.as_str(),
                input.key.as_str(),
                input.version_id.as_deref(),
                legal_hold,
            )
            .await
        })
    }

    fn execute(
        context: Option<Arc<AppContext>>,
        envelope: RequestEnvelope,
        request: Req<Self>,
    ) -> BoxFuture<'static, S3Result<Resp<Self>>> {
        Box::pin(async move {
            let input = request.into_input();
            ObjectMetaUsecase::with_context(context)
                .put_object_legal_hold_fields(
                    envelope,
                    input.bucket.as_str(),
                    input.key.as_str(),
                    input.version_id,
                    Some(RequestedObjectLegalHold(input.legal_hold.status.map(|status| status.as_str().to_owned()))),
                )
                .await
                .map(Resp::new)
        })
    }
}

fn retention_fields(request: &Req<dto::PutObjectRetention>) -> S3Result<RequestedObjectLockRetention> {
    let retention = &request.input().retention;
    Ok(RequestedObjectLockRetention {
        mode: retention.mode.as_ref().map(|mode| mode.as_str().to_owned()),
        retain_until: super::object_write::retain_until_with_offset(
            retention.retain_until_date.as_ref(),
            request.context().object_lock_retain_until_offset_seconds(),
        )?,
    })
}

impl Served for dto::PutObjectRetention {
    const METRIC: S3Operation = S3Operation::PutObjectRetention;

    fn authorize<'a>(envelope: &'a mut RequestEnvelope, request: &'a Req<Self>) -> BoxFuture<'a, S3Result<()>> {
        Box::pin(async move {
            let input = request.input();
            let server = envelope
                .server_context()
                .cloned()
                .ok_or_else(|| S3Error::with_message(S3ErrorCode::InternalError, "server context is not initialized"))?;
            authorize_put_object_retention(
                envelope,
                &server,
                input.bucket.as_str(),
                input.key.as_str(),
                input.version_id.as_deref(),
                retention_fields(request)?,
            )
            .await
        })
    }

    fn execute(
        context: Option<Arc<AppContext>>,
        envelope: RequestEnvelope,
        request: Req<Self>,
    ) -> BoxFuture<'static, S3Result<Resp<Self>>> {
        Box::pin(async move {
            let retention = retention_fields(&request)?;
            let input = request.into_input();
            ObjectMetaUsecase::with_context(context)
                .put_object_retention_fields(
                    envelope,
                    input.bucket.as_str(),
                    input.key.as_str(),
                    input.version_id,
                    Some(retention),
                )
                .await
                .map(Resp::new)
        })
    }
}
