// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Keep multipart bytes on the data plane. A restart stages the same part
//! numbers on the recorded upload, never parts from a different source body.

use super::*;
use crate::app::dto_values::stored_etag;
use crate::app::multipart_usecase::{
    AbortMultipartUploadTarget, CreateMultipartUploadFields, DefaultMultipartUsecase, MultipartOrigin, UploadPartCopyWriteInput,
    UploadPartTarget,
};
use crate::storage::access_owned::{
    listing_multipart::{CreateMultipartAuthorization, authorize_abort_multipart_upload, authorize_create_multipart_upload},
    object_commit::{authorize_complete_multipart_upload, authorize_upload_part_copy},
};
use crate::storage::options::collect_object_metadata_btree;
use crate::storage::storage_api::contract::multipart::MAX_MULTIPART_PART_NUMBER;
use rustfs_gateway_types::{BucketName, ObjectKey, UploadIdClaim, dto};
use rustfs_s3_types::s3_error;

const MIB: u64 = 1024 * 1024;

pub(super) fn part_size(size: u64) -> S3Result<u64> {
    let mib = size.div_ceil(MAX_MULTIPART_PART_NUMBER as u64).div_ceil(MIB).max(32);
    if mib > 5 * 1024 {
        return Err(s3_error!(EntityTooLarge));
    }
    Ok(mib * MIB)
}

impl ObjectRef {
    fn multipart_target(&self) -> S3Result<(BucketName, ObjectKey)> {
        Ok((
            BucketName::new(self.bucket.as_str()).map_err(|_| s3_error!(InvalidBucketName))?,
            ObjectKey::new(self.object.as_str()).map_err(|_| s3_error!(InvalidArgument))?,
        ))
    }
}

fn creation_headers(info: &StorageObjectInfo) -> S3Result<HeaderMap> {
    let mut headers = HeaderMap::new();
    for name in [
        "content-type",
        "content-language",
        "content-encoding",
        "content-disposition",
        "cache-control",
        "expires",
        "x-amz-website-redirect-location",
    ] {
        let value = info.user_defined.get(name).or(match name {
            "content-type" => info.content_type.as_ref(),
            "content-encoding" => info.content_encoding.as_ref(),
            _ => None,
        });
        if let Some(value) = value {
            headers.insert(name, HeaderValue::from_str(value).map_err(|_| s3_error!(InvalidArgument))?);
        }
    }
    if !info.user_tags.is_empty() {
        headers.insert(
            "x-amz-tagging",
            HeaderValue::from_str(&info.user_tags).map_err(|_| s3_error!(InvalidTag))?,
        );
    }
    Ok(headers)
}

impl Receipt {
    pub(super) async fn abort_request(&self, req: &AdminRequest) -> S3Result<RequestEnvelope> {
        let dest = &self.plan.destination;
        let suffix = self
            .upload_id
            .as_deref()
            .map(|id| format!("?uploadId={}", urlencoding::encode(id)))
            .unwrap_or_default();
        let mut abort = dest.request(req, Method::DELETE, &suffix, HeaderMap::new())?;
        authorize_abort_multipart_upload(
            req.envelope().server_context().ok_or_else(unavailable)?,
            &mut abort,
            &dest.bucket,
            &dest.object,
        )
        .await?;
        self.check_destination_generation(&abort)?;
        Ok(abort)
    }

    pub(super) async fn abort(&self, req: &AdminRequest) -> S3Result<()> {
        let Some(id) = &self.upload_id else { return Ok(()) };
        let abort = self.abort_request(req).await?;
        let (bucket, key) = self.plan.destination.multipart_target()?;
        let target = AbortMultipartUploadTarget::Gateway {
            bucket,
            key,
            upload_id: UploadIdClaim::from_wire(id),
        };
        match DefaultMultipartUsecase::with_context(app_context_from_envelope(req.envelope()))
            .execute_abort_multipart_upload(abort, Ok(target))
            .await
        {
            Err(error) if error.code() == &S3ErrorCode::NoSuchUpload => Ok(()),
            result => result,
        }
    }

    async fn initiate(&self, req: &AdminRequest, info: &StorageObjectInfo, app: &DefaultMultipartUsecase) -> S3Result<String> {
        let dest = &self.plan.destination;
        let mut start = dest.request(req, Method::POST, "?uploads", creation_headers(info)?)?;
        let facts = CreateMultipartAuthorization {
            bucket: &dest.bucket,
            key: &dest.object,
            query_version: None,
            retain_until: None,
            legal_hold_present: false,
            retention_present: false,
        };
        authorize_create_multipart_upload(req.envelope().server_context().ok_or_else(unavailable)?, &mut start, facts).await?;
        self.check_destination_generation(&start)?;
        // Only S3-visible user metadata crosses the boundary. Destination
        // encryption, retention and quota are selected by its own bucket.
        let metadata = collect_object_metadata_btree(info.user_defined.clone()).into_iter().collect();
        let fields = CreateMultipartUploadFields {
            bucket: dest.bucket.clone(),
            key: dest.object.clone(),
            metadata: Some(metadata),
            tagging: (!info.user_tags.is_empty()).then(|| info.user_tags.to_string()),
            storage_class: info.storage_class.clone(),
            server_side_encryption: None,
            sse_customer_algorithm: None,
            sse_customer_key: None,
            sse_customer_key_md5: None,
            ssekms_key_id: None,
            bucket_key_enabled: None,
            object_lock_legal_hold_status: None,
            object_lock_mode: None,
            object_lock_retain_until_date: None,
        };
        Ok(app.execute_create_multipart_upload(start, fields, None).await?.upload_id)
    }

    async fn stage_part(
        &self,
        req: &AdminRequest,
        app: &DefaultMultipartUsecase,
        id: &str,
        number: i32,
        range: String,
    ) -> S3Result<dto::CompletedPart> {
        let dest = &self.plan.destination;
        let suffix = format!("?partNumber={number}&uploadId={}", urlencoding::encode(id));
        let mut headers = self.plan.source.copy_headers()?;
        headers.insert(
            "x-amz-copy-source-range",
            HeaderValue::from_str(&range).map_err(|_| s3_error!(InvalidRange))?,
        );
        let mut copy = dest.request(req, Method::PUT, &suffix, headers)?;
        authorize_upload_part_copy(
            &mut copy,
            req.envelope().server_context().ok_or_else(unavailable)?,
            &dest.bucket,
            &dest.object,
            Some(self.plan.source.source_facts()),
        )
        .await?;
        self.check_generation(&copy)?;
        copy.transfer_source_revision = Some(self.source_revision);
        let (bucket, key) = dest.multipart_target()?;
        let input = UploadPartCopyWriteInput {
            target: UploadPartTarget::Gateway {
                bucket,
                key,
                upload_id: UploadIdClaim::from_wire(id),
            },
            part_number: number,
            copy_source: self.plan.source.copy_source(),
            copy_source_range: Some(range),
            copy_source_if_match: None,
            copy_source_if_none_match: None,
            copy_source_dates: Default::default(),
            sse_customer_algorithm: None,
            sse_customer_key: None,
            sse_customer_key_md5: None,
            copy_source_sse_customer_algorithm: None,
            copy_source_sse_customer_key: None,
            copy_source_sse_customer_key_md5: None,
        };
        let part = app.execute_upload_part_copy_with_audit(copy, input).await?;
        Ok(dto::CompletedPart {
            part_number: number,
            e_tag: Some(stored_etag(part.e_tag.as_deref().ok_or_else(unavailable)?)),
            ..Default::default()
        })
    }

    pub(super) async fn multipart(
        &mut self,
        req: &AdminRequest,
        store: &Arc<ECStore>,
        guard: &WriteCommitGuard,
        revision: &mut String,
        info: &StorageObjectInfo,
    ) -> S3Result<(Option<String>, Option<Uuid>)> {
        let chunk = part_size(self.size)?;
        let app = DefaultMultipartUsecase::with_context(app_context_from_envelope(req.envelope()));
        if self.upload_id.is_none() {
            let id = self.initiate(req, info, &app).await?;
            self.upload_id = Some(id);
            match self.save(store, guard, Some(revision.clone())).await {
                Ok(saved) => *revision = saved,
                Err(error) => {
                    // If even the upload ID cannot be recorded, a later worker
                    // may not be able to discover this session for cleanup.
                    if !guard.is_lock_lost() {
                        self.abort(req).await?;
                        self.upload_id = None;
                    }
                    return Err(error);
                }
            }
        }
        let id = self.upload_id.as_deref().ok_or_else(unavailable)?;
        let mut parts = Vec::new();
        for number in 1..=self.size.div_ceil(chunk) {
            if guard.is_lock_lost() {
                return Err(unavailable());
            }
            let start = (number - 1) * chunk;
            let end = (start + chunk).min(self.size) - 1;
            parts.push(
                self.stage_part(req, &app, id, number as i32, format!("bytes={start}-{end}"))
                    .await?,
            );
        }
        let dest = &self.plan.destination;
        let mut headers = HeaderMap::new();
        headers.insert(http::header::IF_NONE_MATCH, HeaderValue::from_static("*"));
        let mut complete = dest.request(req, Method::POST, &format!("?uploadId={}", urlencoding::encode(id)), headers)?;
        authorize_complete_multipart_upload(
            &mut complete,
            req.envelope().server_context().ok_or_else(unavailable)?,
            &dest.bucket,
            &dest.object,
            false,
        )
        .await?;
        self.check_destination_generation(&complete)?;
        let (bucket, key) = dest.multipart_target()?;
        let input = dto::CompleteMultipartUploadInput {
            bucket,
            key,
            upload_id: UploadIdClaim::from_wire(id),
            if_none_match: Some("*".to_owned()),
            ..Default::default()
        };
        self.mark_publishing(store, guard, revision).await?;
        let (output, object) = app
            .complete_multipart_with_origin(
                complete,
                input,
                Some(dto::CompletedMultipartUpload { parts }),
                MultipartOrigin::Request,
            )
            .await?;
        Ok((output.version_id, object.logical_body_revision()))
    }
}
