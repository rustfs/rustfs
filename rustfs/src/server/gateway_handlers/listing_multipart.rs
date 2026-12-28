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

//! The gateway operations of migration batch B2 (rustfs/backlog#2766): object listings, multipart
//! listings, and multipart create and abort.

use super::{
    OpRow, Served, bucket_engine,
    object_write::{request_version_id, retain_until_with_offset},
    resp, row,
};
use crate::app::RequestEnvelope;
use crate::app::bucket_usecase::DefaultBucketUsecase;
use crate::app::dto_values;
use crate::app::multipart_usecase::{
    AbortMultipartUploadTarget, CreateMultipartUploadFields, DefaultMultipartUsecase, ListPartsFields, ListPartsInfo,
    ListPartsTarget, reject_abort_capabilities,
};
use crate::app::storage_api::storage_class::effective_class;
use crate::bucket_engine::dispatch::bound_bucket;
use crate::runtime_sources::{AppContext, ServerContextSlot};
use crate::storage_api::server::http::access::access_owned::listing_multipart::{
    CreateMultipartAuthorization, authorize_abort_multipart_upload, authorize_bucket_listing, authorize_create_multipart_upload,
    authorize_get_part, authorize_list_multipart_uploads, authorize_list_objects_v2, authorize_list_parts,
};
use futures::future::BoxFuture;
use http::HeaderMap;
use rustfs_gateway::{Req, Resp, dto};
use rustfs_policy::policy::action::S3Action;
use rustfs_s3_ops::S3Operation;
use rustfs_s3_types::{S3Result, s3_error};
use std::sync::Arc;
use uuid::Uuid;

#[cfg(test)]
mod list_parts_tests;

pub(super) const ROWS: &[OpRow] = &[
    row::<dto::ListObjectsV2>(),
    row::<dto::ListObjects>(),
    row::<dto::ListObjectVersions>(),
    row::<dto::ListMultipartUploads>(),
    row::<dto::ListParts>(),
    row::<dto::GetPart>(),
    row::<dto::CreateMultipartUpload>(),
    row::<dto::AbortMultipartUpload>(),
];

impl Served for dto::ListObjectsV2 {
    const METRIC: S3Operation = S3Operation::ListObjectsV2;

    fn authorize<'a>(envelope: &'a mut RequestEnvelope, request: &'a Req<Self>) -> BoxFuture<'a, S3Result<()>> {
        Box::pin(async move {
            let server_ctx = server_context(envelope)?;
            authorize_list_objects_v2(&server_ctx, envelope, request.input().bucket.as_str()).await
        })
    }

    fn execute(
        context: Option<Arc<AppContext>>,
        envelope: RequestEnvelope,
        request: Req<Self>,
    ) -> BoxFuture<'static, S3Result<Resp<Self>>> {
        Box::pin(async move {
            if let Some(target) = super::resolve_directory_target(context.as_deref(), request.input().bucket.as_str()).await? {
                return super::s3_express::execute_list_objects_v2(context.as_deref(), &target, request.into_input()).await;
            }
            if let Some(bound) = bound_bucket(request.input().bucket.as_str())? {
                return bucket_engine::list_objects_v2(&bound, request.into_input()).await;
            }
            let output = DefaultBucketUsecase::with_context(context)
                .execute_list_objects_v2(envelope, request.into_input())
                .await?;
            Ok(Resp::new(output))
        })
    }
}

impl Served for dto::ListObjects {
    const METRIC: S3Operation = S3Operation::ListObjects;

    fn authorize<'a>(envelope: &'a mut RequestEnvelope, request: &'a Req<Self>) -> BoxFuture<'a, S3Result<()>> {
        Box::pin(
            async move { authorize_bucket_listing(envelope, request.input().bucket.as_str(), S3Action::ListBucketAction).await },
        )
    }

    fn execute(
        context: Option<Arc<AppContext>>,
        envelope: RequestEnvelope,
        request: Req<Self>,
    ) -> BoxFuture<'static, S3Result<Resp<Self>>> {
        Box::pin(async move {
            if let Some(bound) = bound_bucket(request.input().bucket.as_str())? {
                return bucket_engine::list_objects(&bound, request.into_input()).await;
            }
            let output = DefaultBucketUsecase::with_context(context)
                .execute_list_objects(envelope, request.into_input())
                .await?;
            Ok(Resp::new(output))
        })
    }
}

impl Served for dto::ListObjectVersions {
    const METRIC: S3Operation = S3Operation::ListObjectVersions;

    fn authorize<'a>(envelope: &'a mut RequestEnvelope, request: &'a Req<Self>) -> BoxFuture<'a, S3Result<()>> {
        Box::pin(async move {
            authorize_bucket_listing(envelope, request.input().bucket.as_str(), S3Action::ListBucketVersionsAction).await
        })
    }

    fn execute(
        context: Option<Arc<AppContext>>,
        envelope: RequestEnvelope,
        request: Req<Self>,
    ) -> BoxFuture<'static, S3Result<Resp<Self>>> {
        Box::pin(async move {
            let headers = listing_deployment_headers(envelope.headers(), || {
                context.as_ref().and_then(|context| context.deployment_id().get())
            })?;
            let (output, positions) = DefaultBucketUsecase::with_context(context)
                .execute_ordered_list_object_versions(envelope, request.into_input())
                .await?;
            Ok(Resp::new(output)
                .with_extra_headers(headers)
                .with_delete_marker_positions(positions))
        })
    }
}

pub(super) use rustfs_site_replication::admin_endpoint::EXPECTED_DEPLOYMENT_ID;
use rustfs_site_replication::admin_endpoint::SOURCE_DEPLOYMENT_ID;

pub(super) fn listing_deployment_headers(
    headers: &HeaderMap,
    deployment_id: impl FnOnce() -> Option<String>,
) -> S3Result<HeaderMap> {
    let mut expected = headers.get_all(EXPECTED_DEPLOYMENT_ID).iter();
    let mut response = HeaderMap::new();
    let Some(value) = expected.next() else {
        return Ok(response);
    };
    let id = value
        .to_str()
        .ok()
        .and_then(|text| Uuid::parse_str(text).ok())
        .filter(|id| !id.is_nil())
        .ok_or_else(|| s3_error!(InvalidArgument, "expected deployment ID must be a non-null UUID"))?;
    if expected.next().is_some() {
        return Err(s3_error!(InvalidArgument, "expected deployment ID must occur once"));
    }
    let actual = deployment_id()
        .and_then(|value| Uuid::parse_str(&value).ok())
        .filter(|id| !id.is_nil())
        .ok_or_else(|| s3_error!(ServiceUnavailable, "source deployment ID is unavailable"))?;
    if actual != id {
        return Err(s3_error!(PreconditionFailed, "source deployment ID does not match"));
    }
    response.insert(SOURCE_DEPLOYMENT_ID, value.clone());
    Ok(response)
}

impl Served for dto::ListMultipartUploads {
    const METRIC: S3Operation = S3Operation::ListMultipartUploads;

    fn authorize<'a>(envelope: &'a mut RequestEnvelope, request: &'a Req<Self>) -> BoxFuture<'a, S3Result<()>> {
        Box::pin(async move {
            let server_ctx = server_context(envelope)?;
            authorize_list_multipart_uploads(&server_ctx, envelope, request.input().bucket.as_str()).await
        })
    }

    fn execute(
        context: Option<Arc<AppContext>>,
        envelope: RequestEnvelope,
        request: Req<Self>,
    ) -> BoxFuture<'static, S3Result<Resp<Self>>> {
        Box::pin(async move {
            if let Some(target) = super::resolve_directory_target(context.as_deref(), request.input().bucket.as_str()).await? {
                return super::s3_express::execute_list_multipart_uploads(context.as_deref(), &target, request.into_input())
                    .await;
            }
            let output = DefaultMultipartUsecase::with_context(context)
                .execute_list_multipart_uploads(envelope, request.into_input())
                .await?;
            Ok(Resp::new(output))
        })
    }
}

impl Served for dto::ListParts {
    const METRIC: S3Operation = S3Operation::ListParts;

    fn authorize<'a>(envelope: &'a mut RequestEnvelope, request: &'a Req<Self>) -> BoxFuture<'a, S3Result<()>> {
        Box::pin(async move {
            let server_ctx = server_context(envelope)?;
            let input = request.input();
            authorize_list_parts(&server_ctx, envelope, input.bucket.as_str(), input.key.as_str()).await
        })
    }

    fn execute(
        context: Option<Arc<AppContext>>,
        envelope: RequestEnvelope,
        request: Req<Self>,
    ) -> BoxFuture<'static, S3Result<Resp<Self>>> {
        Box::pin(async move {
            let input = request.into_input();
            if let Some(target) = super::resolve_directory_target(context.as_deref(), input.bucket.as_str()).await? {
                return super::s3_express::execute_list_parts(context.as_deref(), &target, input).await;
            }
            let fields = ListPartsFields {
                target: ListPartsTarget::Gateway {
                    bucket: input.bucket,
                    key: input.key,
                    upload_id: input.upload_id,
                },
                part_number_marker: input.part_number_marker,
                max_parts: input.max_parts,
            };
            let page = DefaultMultipartUsecase::with_context(context)
                .execute_list_parts(envelope, fields)
                .await?;
            Ok(Resp::new(list_parts_output(page)?))
        })
    }
}

fn list_parts_output(page: ListPartsInfo) -> S3Result<dto::ListPartsOutput> {
    let owner = dto_values::owner();
    let initiator = dto::Initiator {
        id: owner.id.clone(),
        display_name: owner.display_name.clone(),
    };
    let transformed_parts = rustfs_utils::http::contains_key_str(&page.user_defined, rustfs_utils::http::SUFFIX_COMPRESSION)
        || page
            .user_defined
            .keys()
            .any(|key| rustfs_utils::http::is_object_encryption_marker(key));
    // The upload's checksum contract, recorded at CreateMultipartUpload, is echoed here so a
    // client resuming from ListParts sees the same algorithm and type.
    let checksum_algorithm = (!page.checksum_algorithm.is_empty())
        .then_some(page.checksum_algorithm)
        .map(dto::ChecksumAlgorithm::custom);
    let checksum_type = (!page.checksum_type.is_empty())
        .then_some(page.checksum_type)
        .map(dto::ChecksumType::custom);
    let parts = page
        .parts
        .into_iter()
        .map(|part| {
            let tag = part
                .etag
                .as_deref()
                .ok_or_else(|| s3_error!(InternalError, "a stored part is missing its ETag"))?;
            let part_number = i32::try_from(part.part_num)
                .map_err(|_| s3_error!(InternalError, "a stored part number is outside the ListParts response range"))?;
            let size = if part.actual_size > 0 || (transformed_parts && part.actual_size == 0) {
                part.actual_size
            } else {
                i64::try_from(part.size)
                    .map_err(|_| s3_error!(InternalError, "a stored part size is outside the ListParts response range"))?
            };
            let checksums = part.checksums.unwrap_or_default();
            let checksum = |algorithm: &str| checksums.get(algorithm).cloned();
            Ok(dto::Part {
                e_tag: dto_values::stored_etag(tag),
                last_modified: part.last_mod.map(dto_values::timestamp),
                part_number,
                size,
                checksum_crc32: checksum("CRC32"),
                checksum_crc32c: checksum("CRC32C"),
                checksum_crc64nvme: checksum("CRC64NVME"),
                checksum_sha1: checksum("SHA1"),
                checksum_sha256: checksum("SHA256"),
                checksum_sha512: checksum("SHA512"),
                checksum_md5: checksum("MD5"),
                checksum_xxhash3: checksum("XXHASH3"),
                checksum_xxhash64: checksum("XXHASH64"),
                checksum_xxhash128: checksum("XXHASH128"),
            })
        })
        .collect::<S3Result<_>>()?;
    Ok(dto::ListPartsOutput {
        bucket: dto_values::stored_bucket_name(&page.bucket)?,
        key: dto_values::stored_object_key(&page.object)?,
        upload_id: page.upload_id,
        parts,
        owner: Some(owner),
        initiator: Some(initiator),
        is_truncated: page.is_truncated,
        next_part_number_marker: page.next_part_number_marker.map(|marker| marker.to_string()),
        max_parts: i32::try_from(page.max_parts)
            .map_err(|_| s3_error!(InternalError, "the ListParts page size is outside the response range"))?,
        part_number_marker: Some(page.part_number_marker.to_string()),
        storage_class: Some(dto::StorageClass::custom(
            effective_class(Some(page.storage_class.as_str()), None).to_owned(),
        )),
        checksum_algorithm,
        checksum_type,
        ..Default::default()
    })
}

impl Served for dto::GetPart {
    const METRIC: S3Operation = S3Operation::GetPart;

    fn authorize<'a>(envelope: &'a mut RequestEnvelope, request: &'a Req<Self>) -> BoxFuture<'a, S3Result<()>> {
        Box::pin(async move {
            let server_ctx = server_context(envelope)?;
            let input = request.input();
            authorize_get_part(&server_ctx, envelope, input.bucket.as_str(), input.key.as_str()).await
        })
    }

    fn execute(
        context: Option<Arc<AppContext>>,
        envelope: RequestEnvelope,
        request: Req<Self>,
    ) -> BoxFuture<'static, S3Result<Resp<Self>>> {
        Box::pin(async move {
            let answered = DefaultMultipartUsecase::with_context(context)
                .execute_get_part(envelope, request.into_input())
                .await?;
            Ok(resp::<Self>(answered))
        })
    }
}

impl Served for dto::CreateMultipartUpload {
    const METRIC: S3Operation = S3Operation::CreateMultipartUpload;

    fn authorize<'a>(envelope: &'a mut RequestEnvelope, request: &'a Req<Self>) -> BoxFuture<'a, S3Result<()>> {
        Box::pin(async move {
            let server = server_context(envelope)?;
            let input = request.input();
            let version = request_version_id(envelope);
            let facts = CreateMultipartAuthorization {
                bucket: input.bucket.as_str(),
                key: input.key.as_str(),
                query_version: version.as_deref(),
                retain_until: retain_until_with_offset(
                    input.object_lock_retain_until_date.as_ref(),
                    request.context().object_lock_retain_until_offset_seconds(),
                )?,
                legal_hold_present: input.object_lock_legal_hold_status.is_some(),
                retention_present: input.object_lock_mode.is_some() || input.object_lock_retain_until_date.is_some(),
            };
            authorize_create_multipart_upload(&server, envelope, facts).await
        })
    }

    fn execute(
        context: Option<Arc<AppContext>>,
        envelope: RequestEnvelope,
        request: Req<Self>,
    ) -> BoxFuture<'static, S3Result<Resp<Self>>> {
        Box::pin(async move {
            if let Some(target) = super::resolve_directory_target(context.as_deref(), request.input().bucket.as_str()).await? {
                return super::s3_express::execute_create_multipart_upload(
                    context.as_deref(),
                    envelope,
                    &target,
                    request.into_input(),
                )
                .await;
            }
            let version = request_version_id(&envelope);
            let retain_until_offset = request.context().object_lock_retain_until_offset_seconds();
            let input = request.into_input();
            let fields = CreateMultipartUploadFields {
                bucket: input.bucket.as_str().to_owned(),
                key: input.key.as_str().to_owned(),
                metadata: Some(input.metadata.into_iter().collect()),
                tagging: input.tagging,
                storage_class: input.storage_class.map(|value| value.as_str().to_owned()),
                server_side_encryption: input.server_side_encryption.map(|value| value.as_str().to_owned()),
                sse_customer_algorithm: input.sse_customer_algorithm,
                sse_customer_key: input.sse_customer_key.map(|value| value.expose_secret().to_owned()),
                sse_customer_key_md5: input.sse_customer_key_md5,
                ssekms_key_id: input.ssekms_key_id,
                bucket_key_enabled: input.bucket_key_enabled,
                object_lock_legal_hold_status: input.object_lock_legal_hold_status.map(|value| value.as_str().to_owned()),
                object_lock_mode: input.object_lock_mode.map(|value| value.as_str().to_owned()),
                object_lock_retain_until_date: retain_until_with_offset(
                    input.object_lock_retain_until_date.as_ref(),
                    retain_until_offset,
                )?,
            };
            let output = DefaultMultipartUsecase::with_context(context)
                .execute_create_multipart_upload(envelope, fields, version)
                .await?;
            let response = Resp::new(dto::CreateMultipartUploadOutput {
                bucket: input.bucket,
                key: input.key,
                upload_id: output.upload_id,
                version_id: output.version_id,
                server_side_encryption: output.server_side_encryption.map(dto::ServerSideEncryption::custom),
                sse_customer_algorithm: output.sse_customer_algorithm,
                sse_customer_key_md5: output.sse_customer_key_md5,
                ssekms_key_id: output.ssekms_key_id,
                checksum_algorithm: output.checksum_algorithm.map(dto::ChecksumAlgorithm::custom),
                checksum_type: output.checksum_type.map(dto::ChecksumType::custom),
                ..Default::default()
            });
            Ok(response.with_extra_headers(output.response_headers))
        })
    }
}

impl Served for dto::AbortMultipartUpload {
    const METRIC: S3Operation = S3Operation::AbortMultipartUpload;

    fn authorize<'a>(envelope: &'a mut RequestEnvelope, request: &'a Req<Self>) -> BoxFuture<'a, S3Result<()>> {
        Box::pin(async move {
            let server = server_context(envelope)?;
            let input = request.input();
            authorize_abort_multipart_upload(&server, envelope, input.bucket.as_str(), input.key.as_str()).await
        })
    }

    fn execute(
        context: Option<Arc<AppContext>>,
        envelope: RequestEnvelope,
        request: Req<Self>,
    ) -> BoxFuture<'static, S3Result<Resp<Self>>> {
        Box::pin(async move {
            let input = request.into_input();
            if let Some(target) = super::resolve_directory_target(context.as_deref(), input.bucket.as_str()).await? {
                return super::s3_express::execute_abort_multipart_upload(context.as_deref(), &target, input).await;
            }
            let target = reject_abort_capabilities(&envelope).map(|()| AbortMultipartUploadTarget::Gateway {
                bucket: input.bucket,
                key: input.key,
                upload_id: input.upload_id,
            });
            DefaultMultipartUsecase::with_context(context)
                .execute_abort_multipart_upload(envelope, target)
                .await?;
            Ok(Resp::new(dto::AbortMultipartUploadOutput::default()))
        })
    }
}

/// The server context a generation guard is read through; the gateway envelope always has one.
fn server_context(envelope: &RequestEnvelope) -> S3Result<Arc<ServerContextSlot>> {
    envelope
        .server_context()
        .cloned()
        .ok_or_else(|| s3_error!(InternalError, "the gateway envelope carries no server context"))
}

#[cfg(test)]
mod version_listing_deployment_tests {
    use super::*;
    use http::HeaderValue;
    use rustfs_s3_types::S3ErrorCode;

    #[test]
    fn deployment_confirmation_is_opt_in_and_only_echoes_equal_ids() {
        let id = "00000000-0000-0000-0000-000000000011";
        let mut headers = HeaderMap::new();
        let unbound =
            listing_deployment_headers(&headers, || panic!("legacy requests do not resolve identity")).expect("unbound request");
        assert!(unbound.is_empty());
        headers.insert(EXPECTED_DEPLOYMENT_ID, HeaderValue::from_static(id));
        let confirmed = listing_deployment_headers(&headers, || Some(id.to_owned())).expect("matching ID");
        assert_eq!(confirmed[SOURCE_DEPLOYMENT_ID], id);
        let mismatch =
            listing_deployment_headers(&headers, || Some(Uuid::from_u128(34).to_string())).expect_err("different deployment");
        assert_eq!(mismatch.code(), &S3ErrorCode::PreconditionFailed);
        let unavailable = listing_deployment_headers(&headers, || None).expect_err("missing deployment");
        assert_eq!(unavailable.code(), &S3ErrorCode::ServiceUnavailable);
        headers.append(EXPECTED_DEPLOYMENT_ID, HeaderValue::from_static(id));
        let duplicate = listing_deployment_headers(&headers, || panic!("invalid requests do not resolve identity"))
            .expect_err("duplicate deployment");
        assert_eq!(duplicate.code(), &S3ErrorCode::InvalidArgument);
    }
}
