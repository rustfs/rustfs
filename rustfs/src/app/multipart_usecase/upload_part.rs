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

//! UploadPart.

use super::*;
use crate::app::RequestEnvelope;
use crate::app::object::request_body::{DemandReader, UploadChunks, guard_native_upload_progress};
use crate::app::object::{BodyChunks, upload_frame_reader};
use crate::app::storage_api::multipart_usecase::access::AuthorizationRequest;
use crate::app::storage_api::multipart_usecase::contract::multipart::MultipartInfo;
use crate::app::storage_api::multipart_usecase::contract::multipart::MultipartOwner;
use futures::{FutureExt as _, future::BoxFuture};
use http_body::Body as _;
use rustfs_gateway_stream::Body;
use rustfs_gateway_types::{RecordedUpload, resolve_upload_async};
use rustfs_rio::{ChecksumMismatch, ChecksumType, direct_content_checksum_algorithm};
use rustfs_s3_types::{S3Error, S3ErrorCode, S3Result, s3_error};

fn validate_upload_part_checksum(
    reader: &HashReader,
    metadata: &HashMap<String, String>,
    declared_sdk_algorithm: bool,
) -> S3Result<()> {
    use rustfs_rio::RUSTFS_MULTIPART_CHECKSUM;

    let supplied = reader.content_crc_type();
    if let Some(algorithm) = metadata
        .get(RUSTFS_MULTIPART_CHECKSUM)
        .filter(|algorithm| !algorithm.is_empty())
    {
        let required = ChecksumType::from_string(algorithm);
        let header = required
            .key()
            .ok_or_else(|| S3Error::with_message(S3ErrorCode::InternalError, "Invalid stored multipart checksum algorithm"))?;
        if supplied.map(ChecksumType::base) != Some(required.base()) {
            return Err(S3Error::with_message(
                S3ErrorCode::InvalidRequest,
                format!("This multipart upload requires a checksum in {header}."),
            ));
        }
    }
    if declared_sdk_algorithm && supplied.is_none() {
        return Err(S3Error::with_message(
            S3ErrorCode::InvalidRequest,
            "A part checksum or trailer is required",
        ));
    }
    Ok(())
}

pub(super) struct PartUpload {
    pub(super) owner: MultipartOwner,
    pub(super) info: MultipartInfo,
}

impl RecordedUpload for PartUpload {
    fn bucket(&self) -> &str {
        &self.owner.bucket
    }

    fn key(&self) -> &str {
        &self.owner.object
    }
}

fn lookup_part_upload<'a>(
    store: &'a ECStore,
    bucket: &'a str,
    key: &'a str,
    id: &'a str,
    opts: &'a ObjectOptions,
) -> BoxFuture<'a, S3Result<MultipartInfo>> {
    async move {
        let result = store.get_multipart_info(bucket, key, id, opts).await;
        result.map_err(multipart_upload_api_error)
    }
    .boxed()
}

pub(super) fn lookup_recorded_part_upload<'a>(
    store: &'a ECStore,
    bucket: &'a str,
    key: &'a str,
    id: &'a str,
    opts: &'a ObjectOptions,
) -> BoxFuture<'a, S3Result<Option<PartUpload>>> {
    async move {
        let result = store.lookup_multipart_part_binding(bucket, key, id, opts).await;
        #[cfg(test)]
        let result = tests::observe_lookup(result);
        match result.map_err(multipart_upload_api_error) {
            Ok((info, owner)) => Ok(owner.map(|owner| PartUpload { owner, info })),
            Err(error) if error.code() == &S3ErrorCode::NoSuchUpload => Ok(None),
            Err(error) => Err(error),
        }
    }
    .boxed()
}

enum UploadPartChecksumStage<'a> {
    Header(&'a HeaderMap),
    Body(Option<ChecksumType>),
}

fn upload_part_checksum_error<E>(error: E, stage: UploadPartChecksumStage<'_>) -> ApiError
where
    E: std::error::Error + 'static,
    ApiError: From<E>,
{
    let mismatch = crate::error::error_chain_find(&error, |cause| cause.is::<ChecksumMismatch>().then_some(())).is_some();
    let mut api_error = ApiError::from(error);
    if mismatch && api_error.code == S3ErrorCode::BadDigest {
        api_error.message = match stage {
            UploadPartChecksumStage::Header(headers) => match direct_content_checksum_algorithm(headers) {
                Some(algorithm) => format!("The {algorithm} checksum you specified is invalid."),
                None => "The checksum you specified is invalid.".to_string(),
            },
            UploadPartChecksumStage::Body(Some(algorithm)) => {
                format!("The {algorithm} you specified did not match the calculated checksum.")
            }
            UploadPartChecksumStage::Body(None) => {
                "The checksum you specified did not match the calculated checksum.".to_string()
            }
        };
    }
    api_error
}

fn resolve_upload_part_size(content_length: Option<i64>, body: Option<&Body>) -> rustfs_s3_types::S3Result<Option<i64>> {
    if let Some(length) = content_length {
        return Ok(Some(length));
    }
    body.and_then(|body| body.size_hint().exact())
        .map(i64::try_from)
        .transpose()
        .map_err(|_| rustfs_s3_types::s3_error!(UnexpectedContent))
}

fn require_upload_part_size(size: Option<i64>, capped: bool) -> rustfs_s3_types::S3Result<i64> {
    match size {
        Some(size) if size >= 0 => Ok(size),
        Some(_) => Err(rustfs_s3_types::s3_error!(UnexpectedContent)),
        None if capped => Err(rustfs_s3_types::s3_error!(UnexpectedContent)),
        None => Err(rustfs_s3_types::S3Error::new(rustfs_s3_types::S3ErrorCode::MissingContentLength)),
    }
}

fn upload_part_body_read_timeout(configured: Duration, capped: bool) -> Duration {
    if capped {
        configured.max(Duration::from_secs(rustfs_config::DEFAULT_HTTP_REQUEST_BODY_READ_TIMEOUT))
    } else {
        configured
    }
}

/// Plaintext length of one SSE-C passthrough part, declared by the sender on
/// UploadPart (backlog#2363).
fn passthrough_part_actual_size(headers: &HeaderMap) -> Option<i64> {
    get_header(headers, rustfs_utils::http::SUFFIX_REPLICATION_PART_ACTUAL_SIZE)?
        .parse::<i64>()
        .ok()
        .filter(|size| *size > 0)
}

// Hoisted values are signed query parameters, not HTTP headers. Normalize only
// after access control has verified the presigned request.
fn normalize_presigned_part_checksums(req: &mut RequestEnvelope, input: &mut UploadPartWriteInput) -> S3Result<()> {
    if req.verified_presigned().is_none() {
        return Ok(());
    }
    let uri = req.uri().clone();
    let Some(query) = uri.query() else {
        return Ok(());
    };
    let mut seen = std::collections::HashSet::new();
    for (name, value) in url::form_urlencoded::parse(query.as_bytes()) {
        let field = match name.as_ref() {
            "x-amz-checksum-crc32" => Some(&mut input.checksum_crc32),
            "x-amz-checksum-crc32c" => Some(&mut input.checksum_crc32c),
            "x-amz-checksum-crc64nvme" => Some(&mut input.checksum_crc64nvme),
            "x-amz-checksum-sha1" => Some(&mut input.checksum_sha1),
            "x-amz-checksum-sha256" => Some(&mut input.checksum_sha256),
            "x-amz-sdk-checksum-algorithm" => None,
            _ => continue,
        };
        if !seen.insert(name.clone()) {
            return Err(S3Error::with_message(S3ErrorCode::InvalidRequest, "Duplicate checksum query parameter"));
        }
        if let Some(header) = req.headers().get(name.as_ref())
            && header.as_bytes() != value.as_bytes()
        {
            return Err(S3Error::with_message(
                S3ErrorCode::InvalidRequest,
                "Conflicting checksum header and query parameter",
            ));
        }
        let header = http::HeaderValue::from_str(&value)
            .map_err(|_| S3Error::with_message(S3ErrorCode::InvalidArgument, "Invalid checksum query parameter"))?;
        req.headers_mut().insert(
            http::header::HeaderName::from_bytes(name.as_bytes())
                .map_err(|_| S3Error::with_message(S3ErrorCode::InvalidArgument, "Invalid checksum query parameter"))?,
            header,
        );
        if let Some(field) = field {
            *field = Some(value.into_owned());
        } else {
            input.checksum_algorithm = Some(value.into_owned());
        }
    }
    Ok(())
}

impl DefaultMultipartUsecase {
    /// Records the gateway audit. The protocol client records its own projected response.
    pub(crate) fn execute_upload_part_with_audit<'a>(
        &'a self,
        envelope: RequestEnvelope,
        input: UploadPartWriteInput,
    ) -> BoxFuture<'a, S3Result<UploadPartWriteOutput>> {
        let (bucket, key) = input.target.resource();
        let (bucket, key) = (bucket.to_owned(), key.to_owned());
        async move {
            let helper = OperationHelper::from_view(
                &envelope.audit_view(),
                EventName::MultipartUploadPartUploaded,
                S3Operation::UploadPart,
            );
            let result = self.execute_upload_part_owned(envelope, input).await;
            let helper = match &result {
                Ok(output) => {
                    let object = StorageObjectInfo {
                        bucket,
                        name: key,
                        size: output.size,
                        etag: output.e_tag.clone(),
                        ..Default::default()
                    };
                    let helper = helper
                        .object(object)
                        .multipart_upload_event_data(rustfs_notify::MultipartUploadEventData {
                            upload_id: output.upload_id.clone(),
                            part_number: Some(output.part_number),
                            part_size: Some(output.size),
                            part_etag: output.e_tag.clone(),
                        });
                    match output.version_id.clone() {
                        Some(version_id) => helper.version_id(version_id),
                        None => helper,
                    }
                }
                Err(_) => helper,
            };
            let headers = result.as_ref().map(|output| output.headers.clone()).unwrap_or_default();
            let _ = helper.complete_owned(&result, http::StatusCode::OK, &headers);
            result
        }
        .boxed()
    }

    pub(crate) fn execute_upload_part_owned<'a>(
        &'a self,
        req: RequestEnvelope,
        input: UploadPartWriteInput,
    ) -> BoxFuture<'a, S3Result<UploadPartWriteOutput>> {
        #[hotpath::measure(impl_type = "MultipartUsecase")]
        async fn execute_upload_part_owned(
            usecase: &DefaultMultipartUsecase,
            req: RequestEnvelope,
            input: UploadPartWriteInput,
        ) -> S3Result<UploadPartWriteOutput> {
            usecase
                .execute_upload_part_with_origin(req, input, MultipartOrigin::Request)
                .await
                .map(|(output, _)| output)
        }

        tracing::Instrument::instrument(
            async move { execute_upload_part_owned(self, req, input).await },
            tracing::debug_span!("execute_upload_part"),
        )
        .boxed()
    }

    pub(crate) fn execute_upload_part_with_origin<'a>(
        &'a self,
        req: RequestEnvelope,
        input: UploadPartWriteInput,
        mut origin: MultipartOrigin,
    ) -> BoxFuture<'a, S3Result<(UploadPartWriteOutput, CompletePart)>> {
        if origin.is_managed() {
            let owner = self.clone();
            return run_owned_mutation(async move {
                let helper = origin.take_completion();
                let result = owner.execute_upload_part_with_origin_inner(req, input, origin).await;
                if let Some(helper) = helper {
                    let _ = helper.complete_owned(&result, http::StatusCode::OK, &HeaderMap::new());
                }
                result
            })
            .boxed();
        }
        self.execute_upload_part_with_origin_inner(req, input, origin)
    }

    fn execute_upload_part_with_origin_inner<'a>(
        &'a self,
        mut req: RequestEnvelope,
        mut input: UploadPartWriteInput,
        origin: MultipartOrigin,
    ) -> BoxFuture<'a, S3Result<(UploadPartWriteOutput, CompletePart)>> {
        async move {
            if origin.is_managed() {
                req.headers_mut().clear();
            } else {
                reject_presigned_multipart_max_total_object_size_for_other_operation(
                    req.headers(),
                    req.uri().query(),
                    req.verified_sigv4().is_some(),
                )?;
                reject_presigned_put_max_content_length_for_other_operation(
                    req.headers(),
                    req.uri().query(),
                    req.verified_presigned().is_some(),
                )?;
                normalize_presigned_part_checksums(&mut req, &mut input)?;
            }
            let (bucket, key) = input.target.resource();
            let mut opts = ObjectOptions::default();
            origin.apply_bucket_guard(&req, bucket, &mut opts)?;
            let part_principal = origin.principal(&req);
            let UploadPartWriteInput {
                body,
                frame_trailers,
                trailing_headers,
                part_number,
                content_length,
                sse_customer_algorithm,
                sse_customer_key,
                sse_customer_key_md5,
                ..
            } = input;

            let part_id = parse_upload_part_number(part_number)?;

            if !origin.is_managed() {
                reject_veeam_sosapi_mutation(|| self.object_store(), bucket, key).await?;
                validate_table_catalog_object_mutation(bucket, key).await?;
            }

            // cuObject S3-over-RDMA UploadPart: an empty HTTP body plus
            // `x-amz-rdma-token` means the part bytes are read from the client's
            // registered buffer (see `object::cuobject::rdma_put_body`).
            #[cfg(all(any(feature = "cuobject", feature = "nixl"), target_os = "linux"))]
            let (body, content_length, rdma_put) = match crate::app::object::cuobject::rdma_token_for_request(req.headers()) {
                Some(token) if content_length.unwrap_or(0) == 0 => {
                    let (body, total) = crate::app::object::cuobject::rdma_put_body(bucket, key, &token)?;
                    let total = i64::try_from(total).map_err(|_| S3Error::new(S3ErrorCode::EntityTooLarge))?;
                    (Some(body), Some(total), Some(total))
                }
                _ => (body, content_length, None),
            };
            #[cfg(not(all(any(feature = "cuobject", feature = "nixl"), target_os = "linux")))]
            let rdma_put: Option<i64> = None;
            let size = resolve_upload_part_size(content_length, body.as_ref())?;
            if let Some(size) = size {
                reject_oversize_single_upload(size)?;
            }
            let body_stream = body.ok_or_else(|| s3_error!(IncompleteBody))?;
            let Some(store) = self.object_store() else {
                return Err(S3Error::with_message(S3ErrorCode::InternalError, "Not init".to_string()));
            };
            let record_s3_metrics = !origin.is_managed();
            let multipart_info_started = record_s3_metrics.then(rustfs_io_metrics::put_stage_timer).flatten();
            let (upload_id, fi) = match &input.target {
                UploadPartTarget::Legacy { upload_id, .. } => {
                    let info = lookup_part_upload(&store, bucket, key, upload_id, &opts).await?;
                    (upload_id.clone(), info)
                }
                UploadPartTarget::Gateway {
                    bucket: bucket_name,
                    key: object_key,
                    upload_id,
                } => {
                    let lookup_store = &store;
                    let lookup_opts = &opts;
                    let (id, upload) = resolve_upload_async(upload_id, bucket_name, object_key, |id| async move {
                        lookup_recorded_part_upload(lookup_store, bucket, key, id, lookup_opts).await
                    })
                    .await?
                    .map_err(|rejection| S3Error::with_message(S3ErrorCode::NoSuchUpload, rejection.reason()))?;
                    (id.id().to_owned(), upload.info)
                }
            };
            rustfs_io_metrics::record_put_object_stage_duration_from("multipart_get_info", multipart_info_started);
            origin
                .validate_encryption(key, &fi.user_defined, part_principal.as_ref())
                .await?;
            authorize_sse_kms_multipart_write(part_principal.as_ref(), &fi.user_defined).await?;
            let max_total_object_size = multipart_max_total_object_size(&fi.user_defined)?;
            let mut size = require_upload_part_size(size, max_total_object_size.is_some())?;
            if let Some(limit) = max_total_object_size
                && u64::try_from(size).is_ok_and(|size| size > limit)
            {
                return Err(S3Error::new(S3ErrorCode::EntityTooLarge));
            }
            let admission_wait_started = record_s3_metrics.then(rustfs_io_metrics::put_stage_timer).flatten();
            let admission = self.concurrency_manager().admit_multipart_part(size).await;
            rustfs_io_metrics::record_put_object_stage_duration_from("multipart_admission_wait", admission_wait_started);
            let upload_part_admission = match admission
                .map_err(|_| S3Error::with_message(S3ErrorCode::InternalError, "foreground write admission closed"))?
            {
                ForegroundWriteAdmission::Disabled => None,
                ForegroundWriteAdmission::Admitted(permit) => {
                    if record_s3_metrics {
                        counter!("rustfs.upload_part.foreground_admission.total", "result" => "admitted").increment(1);
                    }
                    Some(permit)
                }
                ForegroundWriteAdmission::Rejected(reason) => {
                    if record_s3_metrics {
                        counter!(
                            "rustfs.upload_part.foreground_admission.total",
                            "result" => "rejected",
                            "reason" => reason.as_str()
                        )
                        .increment(1);
                        rustfs_io_metrics::record_foreground_write_rejected(
                            rustfs_io_metrics::ForegroundWriteOp::UploadPart,
                            reason.is_queue_full(),
                        );
                    }
                    return Err(crate::error::foreground_write_slowdown_error(
                        crate::error::ForegroundWriteAdmissionOp::MultipartPart,
                        reason,
                    ));
                }
            };
            let upload_part_stage_guard = record_s3_metrics
                .then(|| rustfs_io_metrics::record_foreground_write_admitted(rustfs_io_metrics::ForegroundWriteOp::UploadPart));
            let mut completed_part_bytes: u64 = 0;
            let post_admission_result: S3Result<(UploadPartWriteOutput, CompletePart)> = async {
                let (chunks, _) = BodyChunks::with_trailers(body_stream, frame_trailers);
                let body_stream: UploadChunks = Box::new(chunks);
                let request_id = req.request_context().map(|ctx| ctx.request_id.as_str()).unwrap_or_default();
                let timeout = upload_part_body_read_timeout(put_object_body_read_timeout(), max_total_object_size.is_some());
                let (body_stream, progress_control) = if let Some(control) = req.body_read_control() {
                    control.activate_upload(timeout, bucket, key, request_id, size.max(0) as u64);
                    (body_stream, control.clone())
                } else {
                    guard_native_upload_progress(body_stream, timeout, bucket, key, request_id, size.max(0) as u64)
                };

                let ingress_stage_start =
                    (record_s3_metrics && rustfs_io_metrics::put_stage_metrics_enabled()).then(std::time::Instant::now);

                // Stream directly from the chunked HTTP body stream; adaptive buffering is
                // applied below only when disk compression is enabled.
                let body = upload_frame_reader(body_stream.map(|f| f.map_err(s3s_body_error_to_io)));

                // An SSE-C passthrough session stores ciphertext parts verbatim: a
                // compression key restored on the session describes those stored
                // bytes and must not add a second compression layer, and each part's
                // plaintext length comes from the sender (backlog#2363).
                let preserve_ciphertext = contains_key_str(&fi.user_defined, SUFFIX_REPLICATION_PRESERVE_CIPHERTEXT);
                let is_disk_compressed = !preserve_ciphertext
                    && rustfs_utils::http::contains_key_str(&fi.user_defined, rustfs_utils::http::SUFFIX_COMPRESSION);

                let actual_size = if preserve_ciphertext {
                    passthrough_part_actual_size(req.headers()).unwrap_or(size)
                } else {
                    size
                };

                let mut md5hex = if let Some(base64_md5) = input.content_md5 {
                    let md5 = base64_simd::STANDARD
                        .decode_to_vec(base64_md5.as_bytes())
                        .map_err(|e| ApiError::from(StorageError::other(format!("Invalid content MD5: {e}"))))?;
                    Some(hex_simd::encode_to_string(&md5, hex_simd::AsciiCase::Lower))
                } else {
                    None
                };

                let mut sha256hex = get_content_sha256_with_query(req.headers(), req.uri().query());

                let mut write_plan = WritePlan::new();
                let etag_algorithm = multipart_etag_algorithm(&fi.user_defined);
                let mut reader = if is_disk_compressed {
                    let buffer_size = get_buffer_size_opt_in(size);
                    let body = tokio::io::BufReader::with_capacity(buffer_size, body);
                    let algorithm = CompressionAlgorithm::default();
                    let mut hrd = HashReader::from_stream_with_etag(
                        body,
                        size,
                        actual_size,
                        md5hex.take(),
                        sha256hex.take(),
                        false,
                        etag_algorithm,
                    )
                    .map_err(ApiError::from)?;

                    hrd.add_checksum(req.headers(), trailing_headers.clone(), false)
                        .map_err(|error| upload_part_checksum_error(error, UploadPartChecksumStage::Header(req.headers())))?;

                    size = HashReader::SIZE_PRESERVE_LAYER;
                    write_plan = write_plan.with_compression(algorithm);
                    hrd
                } else {
                    HashReader::from_stream_with_etag(body, size, actual_size, md5hex, sha256hex, false, etag_algorithm)
                        .map_err(ApiError::from)?
                };

                reader
                    .add_checksum(req.headers(), trailing_headers.clone(), size < 0)
                    .map_err(|error| upload_part_checksum_error(error, UploadPartChecksumStage::Header(req.headers())))?;
                if !preserve_ciphertext {
                    validate_upload_part_checksum(
                        &reader,
                        &fi.user_defined,
                        req.headers().contains_key("x-amz-sdk-checksum-algorithm"),
                    )?;
                }
                opts.want_checksum = reader.checksum();

                // An SSE-C passthrough session stores ciphertext parts verbatim: no
                // material recovery, no validation against the (absent) customer key.
                let has_ssec = !preserve_ciphertext
                    && fi
                        .user_defined
                        .contains_key("x-amz-server-side-encryption-customer-algorithm");
                let (server_side_encryption, ssekms_key_id) = if has_ssec || preserve_ciphertext {
                    (None, None)
                } else {
                    let sse = fi.user_defined.get("x-amz-server-side-encryption").cloned();
                    let key_id = match sse.as_ref() {
                        Some(sse) if sse.as_str() == "aws:kms" => fi
                            .user_defined
                            .get("x-amz-server-side-encryption-aws-kms-key-id")
                            .map(|s| s.to_string()),
                        _ => None,
                    };
                    (sse, key_id)
                };
                if !preserve_ciphertext {
                    EncryptionRequest {
                        bucket,
                        key,
                        server_side_encryption: server_side_encryption.clone(),
                        ssekms_key_id: ssekms_key_id.clone(),
                        ssekms_context: None,
                        sse_customer_algorithm: sse_customer_algorithm.clone(),
                        sse_customer_key: sse_customer_key.clone(),
                        sse_customer_key_md5: sse_customer_key_md5.clone(),
                        content_size: actual_size,
                        principal: if origin.is_managed() { part_principal.as_ref() } else { None },
                    }
                    .validate_multipart_ssec(&fi.user_defined)
                    .map_err(ApiError::from)?;
                }
                let (requested_sse, requested_kms_key_id) = if has_ssec {
                    let ssec_material = sse_decryption(DecryptionRequest {
                        bucket,
                        key,
                        metadata: &fi.user_defined,
                        sse_customer_key: sse_customer_key.as_ref(),
                        sse_customer_key_md5: sse_customer_key_md5.as_ref(),
                        principal: if origin.is_managed() { part_principal.as_ref() } else { None },
                    })
                    .await?
                    .ok_or_else(|| ApiError::from(StorageError::other("Missing SSE-C session material")))?;
                    let ssec_write = match ssec_material.key_kind {
                        EncryptionKeyKind::Object => {
                            WriteEncryption::multipart_object_key(ssec_material.key_bytes, part_id as u32)
                        }
                        EncryptionKeyKind::Direct => {
                            WriteEncryption::multipart(ssec_material.key_bytes, ssec_material.base_nonce, part_id)
                        }
                    };
                    write_plan = write_plan.with_encryption(ssec_write);
                    // An SSE-C part answers with its customer-key headers only.
                    (None, None)
                } else if let Some(server_side_encryption) = server_side_encryption {
                    // Reuse the stored envelope after authorizing this caller against its
                    // pinned destination key above.
                    let managed_material = sse_decryption(DecryptionRequest {
                        bucket,
                        key,
                        metadata: &fi.user_defined,
                        sse_customer_key: None,
                        sse_customer_key_md5: None,
                        principal: if origin.is_managed() { part_principal.as_ref() } else { None },
                    })
                    .await?
                    .ok_or_else(|| ApiError::from(StorageError::other("Missing managed SSE session material")))?;
                    let managed_write = match managed_material.key_kind {
                        EncryptionKeyKind::Object => {
                            WriteEncryption::multipart_object_key(managed_material.key_bytes, part_id as u32)
                        }
                        EncryptionKeyKind::Direct => {
                            WriteEncryption::multipart(managed_material.key_bytes, managed_material.base_nonce, part_id)
                        }
                    };
                    write_plan = write_plan.with_encryption(managed_write.for_sse_type(managed_material.sse_type));
                    (Some(server_side_encryption), ssekms_key_id)
                } else {
                    (None, None)
                };

                reader = write_plan.apply(reader, actual_size).map_err(ApiError::from)?;

                {
                    use rustfs_rio::HashReaderMut;
                    let inner = reader.take_inner();
                    reader.inner = rustfs_rio::boxed_reader(DemandReader::new(inner, progress_control));
                }

                let mut reader = PutObjReader::new(reader);

                if let Some(stage_start) = ingress_stage_start {
                    rustfs_io_metrics::record_put_object_stage_duration(
                        "multipart_ingress_prepare",
                        stage_start.elapsed().as_secs_f64() * 1000.0,
                    );
                }

                let _upload_part_admission = upload_part_admission;
                let store_write_started = record_s3_metrics.then(rustfs_io_metrics::put_stage_timer).flatten();
                let result = store
                    .put_object_part(bucket, key, &upload_id, part_id, &mut reader, &opts)
                    .await;
                rustfs_io_metrics::record_put_object_stage_duration_from("multipart_store_write", store_write_started);
                drop(_upload_part_admission);
                let info = result.map_err(|error| {
                    let algorithm = opts.want_checksum.as_ref().map(|checksum| checksum.checksum_type);
                    upload_part_checksum_error(error, UploadPartChecksumStage::Body(algorithm))
                })?;
                completed_part_bytes = u64::try_from(actual_size.max(0)).unwrap_or(info.size as u64);

                let mut checksum_crc32 = input.checksum_crc32;
                let mut checksum_crc32c = input.checksum_crc32c;
                let mut checksum_sha1 = input.checksum_sha1;
                let mut checksum_sha256 = input.checksum_sha256;
                let mut checksum_crc64nvme = input.checksum_crc64nvme;

                if let (Some(algorithm), Some(trailers)) = (input.checksum_algorithm.as_deref(), trailing_headers) {
                    let echo = match algorithm {
                        "CRC32" => Some(("x-amz-checksum-crc32", &mut checksum_crc32)),
                        "CRC32C" => Some(("x-amz-checksum-crc32c", &mut checksum_crc32c)),
                        "SHA1" => Some(("x-amz-checksum-sha1", &mut checksum_sha1)),
                        "SHA256" => Some(("x-amz-checksum-sha256", &mut checksum_sha256)),
                        "CRC64NVME" => Some(("x-amz-checksum-crc64nvme", &mut checksum_crc64nvme)),
                        _ => None,
                    };
                    if let Some((name, field)) = echo {
                        match trailers.lookup(name) {
                            rustfs_rio::TrailerValue::Present(value) => *field = Some(value),
                            rustfs_rio::TrailerValue::Missing => *field = None,
                            rustfs_rio::TrailerValue::Pending => {}
                        }
                    }
                }

                // XXHash3/64/128 and SHA-512 have no typed UploadPartOutput field; echo the
                // server-computed part checksum as a raw response header (#1261).
                #[cfg_attr(
                    not(all(any(feature = "cuobject", feature = "nixl"), target_os = "linux")),
                    allow(unused_mut, reason = "mutated only by the cuObject RDMA branch")
                )]
                let mut upload_part_extra_checksum_headers =
                    crate::app::object_usecase::additional_checksum_echo_pairs(&opts.want_checksum);
                #[cfg(not(all(any(feature = "cuobject", feature = "nixl"), target_os = "linux")))]
                let _ = rdma_put;
                #[cfg(all(any(feature = "cuobject", feature = "nixl"), target_os = "linux"))]
                if let Some(moved) = rdma_put {
                    upload_part_extra_checksum_headers.push((crate::app::object::cuobject::RDMA_REPLY_HEADER, "200".to_owned()));
                    upload_part_extra_checksum_headers
                        .push((crate::app::object::cuobject::RDMA_BYTES_TRANSFERRED_HEADER, moved.to_string()));
                }

                let mut headers = HeaderMap::new();
                if rustfs_sse::stored_bucket_key_enabled(&fi.user_defined) == Some(true) {
                    headers.insert(rustfs_sse::BUCKET_KEY_HEADER, http::HeaderValue::from_static("true"));
                }
                crate::app::object_usecase::inject_additional_checksum_headers(&mut headers, &upload_part_extra_checksum_headers);
                // Only Managed multipart callers inspect the returned CompletePart; Request callers discard it.
                let completed_part = CompletePart {
                    part_num: info.part_num,
                    etag: origin.is_managed().then(|| info.etag.clone()).flatten(),
                    ..Default::default()
                };
                Ok((
                    UploadPartWriteOutput {
                        server_side_encryption: requested_sse,
                        ssekms_key_id: requested_kms_key_id,
                        sse_customer_algorithm,
                        sse_customer_key_md5,
                        checksum_crc32,
                        checksum_crc32c,
                        checksum_sha1,
                        checksum_sha256,
                        checksum_crc64nvme,
                        e_tag: info.etag,
                        size: info.actual_size,
                        version_id: fi.version_id.clone(),
                        upload_id: upload_id.clone(),
                        part_number,
                        headers,
                    },
                    completed_part,
                ))
            }
            .await;
            match post_admission_result {
                Ok(output) => {
                    if let Some(guard) = upload_part_stage_guard {
                        guard.complete_ok(completed_part_bytes);
                    }
                    Ok(output)
                }
                Err(err) => {
                    if let Some(guard) = upload_part_stage_guard {
                        guard.fail(crate::error::classify_post_admission_write_failure(&err));
                    }
                    Err(err)
                }
            }
        }
        .boxed()
    }
}

#[cfg(test)]
mod tests {

    #[tokio::test]
    async fn upload_part_checksum_requires_the_session_algorithm_and_verifies_the_body() {
        use rustfs_rio::RUSTFS_MULTIPART_CHECKSUM;
        use tokio::io::AsyncReadExt as _;

        let new_reader = || {
            HashReader::from_stream(std::io::Cursor::new(b"part one payload"), 16, 16, None, None, false).expect("part reader")
        };
        let metadata = HashMap::from([(RUSTFS_MULTIPART_CHECKSUM.to_owned(), "CRC32".to_owned())]);
        let plain = new_reader();
        validate_upload_part_checksum(&plain, &HashMap::new(), false).expect("upload with no requested checksum");
        let error = validate_upload_part_checksum(&plain, &HashMap::new(), true).expect_err("SDK declaration without value");
        assert_eq!(error.code(), &S3ErrorCode::InvalidRequest);
        let missing = validate_upload_part_checksum(&plain, &metadata, false).expect_err("session checksum is required");
        assert_eq!(missing.code(), &S3ErrorCode::InvalidRequest);
        assert!(missing.to_string().contains("x-amz-checksum-crc32"));

        let mut checked = new_reader();
        let mut headers = HeaderMap::new();
        headers.insert("x-amz-checksum-crc32", http::HeaderValue::from_static("AAAAAA=="));
        checked.add_checksum(&headers, None, false).expect("valid encoded CRC32");
        validate_upload_part_checksum(&checked, &metadata, true).expect("keep caller checksum");
        assert!(checked.read_to_end(&mut Vec::new()).await.is_err());

        let mut other = new_reader();
        other
            .add_calculated_checksum(ChecksumType::SHA256)
            .expect("different algorithm");
        let error = validate_upload_part_checksum(&other, &metadata, false).expect_err("different part algorithm");
        assert_eq!(error.code(), &S3ErrorCode::InvalidRequest);
        assert!(error.to_string().contains("x-amz-checksum-crc32"));
    }

    #[test]
    fn upload_part_checksum_errors_name_the_correct_stage_and_digest() {
        use super::{UploadPartChecksumStage, upload_part_checksum_error};
        use http::HeaderMap;
        use rustfs_rio::{BadDigest, ChecksumMismatch, ChecksumType, get_content_checksum};
        use rustfs_s3_types::S3ErrorCode;

        let mut headers = HeaderMap::new();
        headers.insert("x-amz-checksum-crc32", "AAAA".parse().unwrap());
        let header = upload_part_checksum_error(
            get_content_checksum(&headers).expect_err("CRC32 is four bytes"),
            UploadPartChecksumStage::Header(&headers),
        );
        assert_eq!(header.code, S3ErrorCode::BadDigest);
        assert_eq!(header.message, "The CRC32 checksum you specified is invalid.");

        let body = upload_part_checksum_error(
            std::io::Error::other(ChecksumMismatch {
                want: "bad".into(),
                got: "good".into(),
            }),
            UploadPartChecksumStage::Body(Some(ChecksumType::SHA256)),
        );
        assert_eq!(body.code, S3ErrorCode::BadDigest);
        assert_eq!(body.message, "The SHA256 you specified did not match the calculated checksum.");

        let md5 = upload_part_checksum_error(
            std::io::Error::other(BadDigest {
                expected_md5: "bad".into(),
                calculated_md5: "good".into(),
            }),
            UploadPartChecksumStage::Body(Some(ChecksumType::SHA256)),
        );
        assert_eq!(md5.code, S3ErrorCode::BadDigest);
        assert_eq!(md5.message, "The Content-Md5 you specified did not match what we received.");
    }
    use super::super::test_support::*;
    use super::*;
    use http::HeaderValue;

    struct HttpBodyPayload<B> {
        body: B,
        ended: bool,
    }

    impl<B> rustfs_gateway_stream::PayloadStream for HttpBodyPayload<B>
    where
        B: http_body::Body<Data = Bytes> + Unpin,
        B::Error: Into<rustfs_s3_types::StdError>,
    {
        fn poll_read(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Result<rustfs_gateway_stream::PayloadRead, rustfs_gateway_stream::StreamError>> {
            use rustfs_gateway_stream::{PayloadRead, StreamError, TrailingHeaders};
            use std::pin::Pin;
            use std::task::Poll;

            if self.ended {
                return Poll::Ready(Err(StreamError::polled_after_eof()));
            }
            for _ in 0..32 {
                match Pin::new(&mut self.body).poll_frame(cx) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(Some(Ok(frame))) => match frame.into_data() {
                        Ok(bytes) if bytes.is_empty() => continue,
                        Ok(bytes) => return Poll::Ready(Ok(PayloadRead::Chunk(bytes))),
                        Err(frame) => {
                            self.ended = true;
                            let trailers = frame
                                .into_trailers()
                                .map(TrailingHeaders::from_header_map)
                                .unwrap_or_else(|_| TrailingHeaders::empty());
                            return Poll::Ready(Ok(PayloadRead::Eof { trailers }));
                        }
                    },
                    Poll::Ready(Some(Err(error))) => {
                        self.ended = true;
                        return Poll::Ready(Err(StreamError::upstream(error.into())));
                    }
                    Poll::Ready(None) => {
                        self.ended = true;
                        return Poll::Ready(Ok(PayloadRead::Eof {
                            trailers: TrailingHeaders::empty(),
                        }));
                    }
                }
            }
            cx.waker().wake_by_ref();
            Poll::Pending
        }

        fn caps(&self) -> rustfs_gateway_stream::PayloadCaps {
            let mut caps = rustfs_gateway_stream::PayloadCaps::PUSH;
            caps.set(rustfs_gateway_stream::PayloadCaps::KNOWN_LENGTH, self.len_hint().is_some());
            caps
        }

        fn len_hint(&self) -> Option<u64> {
            self.body.size_hint().exact()
        }
    }

    pub(super) fn http_body_stream<B>(body: B) -> Body
    where
        B: http_body::Body<Data = Bytes> + Send + Unpin + 'static,
        B::Error: Into<rustfs_s3_types::StdError>,
    {
        Body::from_stream(HttpBodyPayload { body, ended: false }).expect("http_body caps match size_hint")
    }

    pub(super) fn pending_body() -> Body {
        http_body_stream(rustfs_s3_types::Body::from_stream(futures::stream::pending::<
            Result<Bytes, std::io::Error>,
        >()))
    }

    fn poll_counting_body() -> (Body, Arc<std::sync::atomic::AtomicUsize>) {
        let polls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let stream = crate::app::object::PollCountingBody {
            polls: Arc::clone(&polls),
        };
        (http_body_stream(rustfs_s3_types::Body::from_stream(stream)), polls)
    }

    fn presigned_part_envelope(uri: http::Uri, verified: bool) -> RequestEnvelope {
        let mut extensions = Extensions::new();
        if verified {
            extensions.insert(VerifiedPresignedRequest);
        }
        RequestEnvelope::from_parts(
            crate::app::RequestHead {
                method: Method::PUT,
                uri,
                headers: HeaderMap::new(),
                credentials: None,
                region: None,
                service: None,
            },
            extensions,
        )
    }

    fn presigned_checksum_request(query: &str) -> (RequestEnvelope, UploadPartWriteInput) {
        let uri = format!("/bucket/object?{query}").parse().unwrap();
        (presigned_part_envelope(uri, true), admission_part_input(0, None, None))
    }

    #[tokio::test]
    async fn normalize_presigned_part_checksums_validates_body() {
        // SHA256("abc"), including percent-encoded base64 punctuation.
        let checksum = "ungWv48Bz+pBQUDeXa4iI7ADYaOWF3qctBD/YfIAFa0=";
        let query =
            "x-amz-checksum-sha256=ungWv48Bz%2BpBQUDeXa4iI7ADYaOWF3qctBD%2FYfIAFa0%3D&x-amz-sdk-checksum-algorithm=SHA256";
        for payload in [b"abc", b"abd"] {
            let (mut req, mut input) = presigned_checksum_request(query);
            normalize_presigned_part_checksums(&mut req, &mut input).unwrap();
            assert_eq!(input.checksum_sha256.as_deref(), Some(checksum));
            assert_eq!(input.checksum_algorithm.as_deref(), Some("SHA256"));
            let mut reader = HashReader::from_stream(Cursor::new(payload), 3, 3, None, None, false).unwrap();
            reader.add_checksum(req.headers(), None, false).unwrap();
            assert_eq!(reader.content_crc_type(), Some(rustfs_rio::ChecksumType::SHA256));
            let mut bytes = Vec::new();
            let result = reader.read_to_end(&mut bytes).await;
            if payload == b"abc" {
                result.unwrap();
                assert_eq!(bytes, payload);
                assert_eq!(reader.content_crc().get("SHA256").map(String::as_str), Some(checksum));
            } else {
                let err = S3Error::from(ApiError::from(result.unwrap_err()));
                assert_eq!(*err.code(), S3ErrorCode::BadDigest);
            }
        }
    }

    #[tokio::test]
    async fn normalize_presigned_part_checksums_accepts_sdk_crc32_default() {
        let (mut req, mut input) =
            presigned_checksum_request("x-amz-checksum-crc32=y%2FQ5Jg%3D%3D&x-amz-sdk-checksum-algorithm=CRC32");
        normalize_presigned_part_checksums(&mut req, &mut input).unwrap();
        assert_eq!(input.checksum_crc32.as_deref(), Some("y/Q5Jg=="));
        let mut reader = HashReader::from_stream(Cursor::new(b"123456789"), 9, 9, None, None, false).unwrap();
        reader.add_checksum(req.headers(), None, false).unwrap();
        let mut bytes = Vec::new();
        reader.read_to_end(&mut bytes).await.unwrap();
        assert_eq!(bytes, b"123456789");
        assert_eq!(reader.content_crc().get("CRC32").map(String::as_str), Some("y/Q5Jg=="));
    }

    #[test]
    fn normalize_presigned_part_checksums_rejects_ambiguous_values() {
        for query in [
            "x-amz-checksum-sha256=one&x-amz-checksum-sha256=two",
            "x-amz-sdk-checksum-algorithm=SHA256&x-amz-sdk-checksum-algorithm=CRC32",
        ] {
            let (mut req, mut input) = presigned_checksum_request(query);
            assert_eq!(
                *normalize_presigned_part_checksums(&mut req, &mut input).unwrap_err().code(),
                S3ErrorCode::InvalidRequest
            );
        }
        let (mut req, mut input) = presigned_checksum_request("x-amz-checksum-sha256=one");
        req.headers_mut()
            .insert("x-amz-checksum-sha256", HeaderValue::from_static("two"));
        assert_eq!(
            *normalize_presigned_part_checksums(&mut req, &mut input).unwrap_err().code(),
            S3ErrorCode::InvalidRequest
        );
    }

    #[test]
    fn normalize_presigned_part_checksums_preserves_headers_and_rejects_invalid_values() {
        let (mut req, mut input) = presigned_checksum_request("partNumber=1&uploadId=test");
        input.checksum_sha256 = Some("existing".to_owned());
        req.headers_mut()
            .insert("x-amz-checksum-sha256", HeaderValue::from_static("existing"));
        normalize_presigned_part_checksums(&mut req, &mut input).unwrap();
        assert_eq!(input.checksum_sha256.as_deref(), Some("existing"));
        assert_eq!(req.headers()["x-amz-checksum-sha256"], "existing");

        let (mut req, mut input) = presigned_checksum_request("x-amz-checksum-sha256=%0D%0A");
        assert_eq!(
            *normalize_presigned_part_checksums(&mut req, &mut input).unwrap_err().code(),
            S3ErrorCode::InvalidArgument
        );
    }

    #[test]
    fn normalize_presigned_part_checksums_requires_verified_presign() {
        let mut req = presigned_part_envelope("/bucket/object?x-amz-checksum-sha256=one".parse().unwrap(), false);
        let mut input = admission_part_input(0, None, None);
        normalize_presigned_part_checksums(&mut req, &mut input).unwrap();
        assert!(input.checksum_sha256.is_none());
        assert!(req.headers().is_empty());
    }

    #[test]
    fn resolve_upload_part_size_uses_normalized_logical_length() {
        let result: rustfs_s3_types::S3Result<Option<i64>> = resolve_upload_part_size(Some(5242880), None);
        assert_eq!(result.expect("DTO length"), Some(5242880));
        assert_eq!(resolve_upload_part_size(None, None).expect("unknown length"), None);
        let body = Body::from(Bytes::from_static(b"abc"));
        assert_eq!(resolve_upload_part_size(None, Some(&body)).expect("exact bytes"), Some(3));
        assert_eq!(resolve_upload_part_size(Some(0), Some(&body)).expect("explicit length wins"), Some(0));
        let stream = futures::stream::iter([Ok::<_, std::io::Error>(Bytes::from_static(b"abc"))]);
        assert_eq!(futures::Stream::size_hint(&stream), (1, Some(1)), "the stream knows its item count");
        let body = http_body_stream(rustfs_s3_types::Body::from_stream(stream));
        assert_eq!(resolve_upload_part_size(None, Some(&body)).expect("unknown byte length"), None);
    }

    #[test]
    fn upload_part_length_contract_rejects_unknown_and_all_negative_lengths() {
        let result: rustfs_s3_types::S3Result<i64> = require_upload_part_size(None, false);
        assert_eq!(
            result.expect_err("ordinary unknown").code(),
            &rustfs_s3_types::S3ErrorCode::MissingContentLength
        );
        assert_eq!(
            require_upload_part_size(None, true).expect_err("capped unknown").code(),
            &rustfs_s3_types::S3ErrorCode::UnexpectedContent
        );
        for capped in [false, true] {
            for size in [-1, -2, i64::MIN] {
                assert_eq!(
                    require_upload_part_size(Some(size), capped).expect_err("negative").code(),
                    &rustfs_s3_types::S3ErrorCode::UnexpectedContent
                );
            }
            assert_eq!(require_upload_part_size(Some(0), capped).expect("zero is valid"), 0);
        }
    }

    #[test]
    fn upload_part_timeout_policy_preserves_disabled_and_capped_floor() {
        for seconds in [0, 1, 299, 300, 601] {
            let configured = Duration::from_secs(seconds);
            assert_eq!(upload_part_body_read_timeout(configured, false), configured);
            assert_eq!(upload_part_body_read_timeout(configured, true), Duration::from_secs(seconds.max(300)));
        }
    }

    /// Bucket `bucket`, key `object`, upload `upload-id`. Checksums, SSE, and trailers stay absent.
    fn admission_part_input(part_number: i32, content_length: Option<i64>, body: Option<Body>) -> UploadPartWriteInput {
        UploadPartWriteInput {
            target: UploadPartTarget::Legacy {
                bucket: "bucket".to_owned(),
                key: "object".to_owned(),
                upload_id: "upload-id".to_owned(),
            },
            part_number,
            content_length,
            body,
            trailing_headers: None,
            frame_trailers: None,
            content_md5: None,
            checksum_algorithm: None,
            checksum_crc32: None,
            checksum_crc32c: None,
            checksum_crc64nvme: None,
            checksum_sha1: None,
            checksum_sha256: None,
            sse_customer_algorithm: None,
            sse_customer_key: None,
            sse_customer_key_md5: None,
        }
    }

    #[tokio::test]
    async fn execute_upload_part_rejects_missing_body() {
        let err = match make_usecase()
            .execute_upload_part_with_audit(owned_envelope(Method::PUT), admission_part_input(1, None, None))
            .await
        {
            Err(error) => error,
            Ok(_) => panic!("missing body must be rejected"),
        };
        assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::IncompleteBody);
    }

    /// issue #7596: a part whose declared length exceeds the 5 GiB
    /// single-request ceiling is rejected before the body is polled or the
    /// store is consulted. Exact-cap and zero-length parts pass admission.
    #[tokio::test]
    async fn execute_upload_part_rejects_oversize_declared_part_before_reading_the_body() {
        let ceiling = i64::try_from(rustfs_config::MAX_SINGLE_PUT_OBJECT_SIZE).expect("ceiling fits i64");

        for (declared, expect_too_large) in [(ceiling + 1, true), (ceiling, false), (0, false)] {
            let (body, polls) = poll_counting_body();
            let err = match make_usecase()
                .execute_upload_part_with_audit(owned_envelope(Method::PUT), admission_part_input(1, Some(declared), Some(body)))
                .await
            {
                Err(error) => error,
                Ok(_) => panic!("declared part must be rejected"),
            };
            if expect_too_large {
                assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::EntityTooLarge, "declared {declared}");
                assert_eq!(polls.load(std::sync::atomic::Ordering::SeqCst), 0, "body must not be polled");
            } else {
                assert_ne!(
                    err.code(),
                    &rustfs_s3_types::S3ErrorCode::EntityTooLarge,
                    "declared {declared} must pass admission"
                );
            }
        }
    }

    #[tokio::test]
    async fn execute_upload_part_rejects_invalid_part_number_before_body_lookup() {
        for part_number in [-1, 0, 10001] {
            let err = match make_usecase()
                .execute_upload_part_with_audit(owned_envelope(Method::PUT), admission_part_input(part_number, None, None))
                .await
            {
                Err(error) => error,
                Ok(_) => panic!("invalid part number must be rejected"),
            };
            assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::InvalidArgument);
            assert_eq!(err.message(), Some("partNumber must be between 1 and 10000"));
        }
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn execute_upload_part_rejects_unknown_length_before_admission_or_body_polling() {
        use crate::app::storage_api::test::contract::bucket::{BucketOperations, MakeBucketOptions};

        let store = crate::app::gating_test_env::shared_gating_ecstore().await;
        let ambient = crate::app::gating_test_env::shared_gating_ambient().await;
        let context = Arc::new(AppContext::new(Arc::clone(&store), ambient.iam(), ambient.kms()));
        let bucket = format!("upload-part-length-{}", Uuid::new_v4().simple());
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("bucket");
        let concurrency_manager = Arc::new(ConcurrencyManager::with_large_put_admission_for_test(
            true,
            1,
            rustfs_config::DEFAULT_PUT_LARGE_FOREGROUND_ADMISSION_MIN_SIZE_BYTES,
            Duration::ZERO,
        ));
        let held = concurrency_manager
            .admit_multipart_part(1024)
            .await
            .expect("hold the only permit");
        let usecase = DefaultMultipartUsecase::with_context_and_concurrency_manager(Some(context), concurrency_manager);

        for capped in [false, true] {
            let mut options = ObjectOptions::default();
            if capped {
                insert_str(&mut options.user_defined, SUFFIX_MAX_TOTAL_OBJECT_SIZE, "1024".to_owned());
            }
            let upload = store
                .new_multipart_upload(&bucket, "object", &options)
                .await
                .expect("upload session");
            for content_length in [None, Some(-1)] {
                for declared_chunk_encoding in [false, true] {
                    let (body, polls) = poll_counting_body();
                    let input = UploadPartWriteInput {
                        target: UploadPartTarget::Legacy {
                            bucket: bucket.clone(),
                            key: "object".to_owned(),
                            upload_id: upload.upload_id.clone(),
                        },
                        part_number: 1,
                        content_length,
                        body: Some(body),
                        trailing_headers: None,
                        frame_trailers: None,
                        content_md5: None,
                        checksum_algorithm: None,
                        checksum_crc32: None,
                        checksum_crc32c: None,
                        checksum_crc64nvme: None,
                        checksum_sha1: None,
                        checksum_sha256: None,
                        sse_customer_algorithm: None,
                        sse_customer_key: None,
                        sse_customer_key_md5: None,
                    };
                    let mut headers = http::HeaderMap::new();
                    headers.insert("x-amz-decoded-content-length", HeaderValue::from_static("1024"));
                    if declared_chunk_encoding {
                        headers.insert("content-encoding", HeaderValue::from_static("aws-chunked"));
                    }
                    let envelope = RequestEnvelope::from_parts(
                        crate::app::RequestHead {
                            method: Method::PUT,
                            uri: http::Uri::from_static("/"),
                            headers,
                            credentials: None,
                            region: None,
                            service: None,
                        },
                        http::Extensions::new(),
                    );
                    let error = usecase
                        .execute_upload_part_with_audit(envelope, input)
                        .await
                        .err()
                        .expect("unknown or negative logical size");
                    assert_eq!(
                        error.code(),
                        &if capped || content_length.is_some() {
                            S3ErrorCode::UnexpectedContent
                        } else {
                            S3ErrorCode::MissingContentLength
                        }
                    );
                    assert_eq!(polls.load(std::sync::atomic::Ordering::Relaxed), 0);
                }
            }
            let parts = store
                .list_object_parts(&bucket, "object", &upload.upload_id, None, 1000, &ObjectOptions::default())
                .await
                .expect("list rejected session");
            assert!(parts.parts.is_empty());
        }
        drop(held);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn execute_upload_part_progress_timeout_releases_admission_and_leaves_no_part() {
        use crate::app::object::request_body::{BodyReadControl, ObservedBody};
        use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};
        use http_body::Frame;
        use http_body_util::StreamBody;
        use tokio_stream::wrappers::UnboundedReceiverStream;
        let store = crate::app::gating_test_env::shared_gating_ecstore().await;
        crate::app::runtime_sources::install_test_app_context(Arc::clone(&store)).await;
        let ambient = crate::app::runtime_sources::current_app_context().expect("test app context");
        let context = Arc::new(AppContext::new(Arc::clone(&store), ambient.iam(), ambient.kms()));
        let bucket = format!("part-progress-{}", Uuid::new_v4().simple());
        store.make_bucket(&bucket, &MakeBucketOptions::default()).await.unwrap();
        let manager = Arc::new(ConcurrencyManager::with_put_admission_for_test(true, 1, Duration::ZERO));
        let usecase = DefaultMultipartUsecase::with_context_and_concurrency_manager(Some(context), Arc::clone(&manager));
        let upload = store
            .new_multipart_upload(&bucket, "object", &ObjectOptions::default())
            .await
            .unwrap();
        let (sender, receiver) = tokio::sync::mpsc::unbounded_channel::<Result<Frame<Bytes>, std::io::Error>>();
        let control = BodyReadControl::default();
        let body = http_body_stream(ObservedBody::new(
            StreamBody::new(UnboundedReceiverStream::new(receiver)),
            control.clone(),
        ));
        let input = UploadPartWriteInput {
            target: UploadPartTarget::Legacy {
                bucket: bucket.clone(),
                key: "object".to_owned(),
                upload_id: upload.upload_id.clone(),
            },
            part_number: 1,
            content_length: Some(65536),
            body: Some(body),
            trailing_headers: None,
            frame_trailers: None,
            content_md5: None,
            checksum_algorithm: None,
            checksum_crc32: None,
            checksum_crc32c: None,
            checksum_crc64nvme: None,
            checksum_sha1: None,
            checksum_sha256: None,
            sse_customer_algorithm: None,
            sse_customer_key: None,
            sse_customer_key_md5: None,
        };
        let mut extensions = http::Extensions::new();
        extensions.insert(control.clone());
        let envelope = RequestEnvelope::from_parts(
            crate::app::RequestHead {
                method: Method::PUT,
                uri: http::Uri::from_static("/"),
                headers: http::HeaderMap::new(),
                credentials: None,
                region: None,
                service: None,
            },
            extensions,
        );
        let owner = tokio::spawn(async move { usecase.execute_upload_part_with_audit(envelope, input).await });
        control.wait_until_pending_for_test().await;
        assert!(matches!(
            manager.admit_put_object(65536).await.unwrap(),
            ForegroundWriteAdmission::Rejected(_)
        ));
        control.advance_wait_for_test(Duration::from_secs(60));
        sender.send(Ok(Frame::data(Bytes::from_static(b"x")))).unwrap();
        let error = owner.await.unwrap().err().expect("stalled part must fail");
        assert_eq!(error.code(), &S3ErrorCode::RequestTimeout);
        assert!(matches!(
            manager.admit_put_object(65536).await.unwrap(),
            ForegroundWriteAdmission::Admitted(_)
        ));
        let parts = store
            .list_object_parts(&bucket, "object", &upload.upload_id, None, 1000, &ObjectOptions::default())
            .await
            .unwrap();
        assert!(parts.parts.is_empty());
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn execute_upload_part_rejects_when_foreground_write_admission_is_full() {
        use crate::app::storage_api::test::contract::bucket::{BucketOperations, MakeBucketOptions};

        let store = crate::app::gating_test_env::shared_gating_ecstore().await;
        let ambient = crate::app::gating_test_env::shared_gating_ambient().await;
        let context = Arc::new(AppContext::new(Arc::clone(&store), ambient.iam(), ambient.kms()));
        let bucket = format!("upload-part-admission-{}", Uuid::new_v4().simple());
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("create upload part admission test bucket");
        let upload = store
            .new_multipart_upload(&bucket, "object", &ObjectOptions::default())
            .await
            .expect("create multipart upload");
        let concurrency_manager = Arc::new(ConcurrencyManager::with_large_put_admission_for_test(
            true,
            1,
            rustfs_config::DEFAULT_PUT_LARGE_FOREGROUND_ADMISSION_MIN_SIZE_BYTES,
            Duration::ZERO,
        ));
        let held = concurrency_manager
            .admit_multipart_part(1024)
            .await
            .expect("first multipart part should acquire the only permit");
        let usecase =
            DefaultMultipartUsecase::with_context_and_concurrency_manager(Some(context), Arc::clone(&concurrency_manager));
        let input = UploadPartWriteInput {
            target: UploadPartTarget::Legacy {
                bucket,
                key: "object".to_owned(),
                upload_id: upload.upload_id,
            },
            part_number: 1,
            content_length: Some(1024),
            body: Some(pending_body()),
            trailing_headers: None,
            frame_trailers: None,
            content_md5: None,
            checksum_algorithm: None,
            checksum_crc32: None,
            checksum_crc32c: None,
            checksum_crc64nvme: None,
            checksum_sha1: None,
            checksum_sha256: None,
            sse_customer_algorithm: None,
            sse_customer_key: None,
            sse_customer_key_md5: None,
        };

        let err = match usecase
            .execute_upload_part_with_audit(owned_envelope(Method::PUT), input)
            .await
        {
            Err(error) => error,
            Ok(_) => panic!("full foreground write admission should reject before body ingest"),
        };
        assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::SlowDown);
        drop(held);
    }

    mod body_read_tests;
    mod claim_tests;
    pub(super) use claim_tests::observe_lookup;
}
