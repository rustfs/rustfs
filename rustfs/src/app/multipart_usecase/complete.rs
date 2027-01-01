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

//! CompleteMultipartUpload.

use super::*;
use crate::app::RequestEnvelope;
use crate::app::dto_values::stored_etag;
use crate::app::object::quota_accounting_object_size;
use crate::app::storage_api::multipart_usecase::{EC_BLOCK_SIZE_RESPONSE_HEADER, StorageObjectInfo};
use futures::FutureExt as _;
use http::HeaderValue;
use http::StatusCode;
use rustfs_gateway_types::dto::{
    ChecksumType, CompleteMultipartUploadInput, CompleteMultipartUploadOutput, CompletedPart, ServerSideEncryption,
};
use rustfs_gateway_types::{ETag, RecordedUpload, resolve_upload_async};
use rustfs_s3_client::constants::{X_AMZ_OBJECT_LOCK_LEGAL_HOLD, X_AMZ_OBJECT_LOCK_MODE, X_AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE};
use rustfs_s3_types::{S3Error, S3ErrorCode, S3Result, s3_error};
use rustfs_utils::http::headers::{SSEC_ALGORITHM_HEADER, SSEC_KEY_MD5_HEADER};

fn validate_complete_multipart_parts(parts: &[CompletePart]) -> S3Result<()> {
    if parts.iter().any(|part| part.part_num == 0) {
        return Err(S3Error::with_message(S3ErrorCode::InvalidArgument, "PartNumber must be >= 1".to_string()));
    }

    if parts.iter().any(|part| part.part_num > MAX_MULTIPART_PART_NUMBER as usize) {
        return Err(S3Error::with_message(
            S3ErrorCode::InvalidPart,
            "One or more of the specified parts could not be found.  The part may not have been uploaded, or the specified entity tag may not match the part's entity tag.".to_string(),
        ));
    }

    if parts.windows(2).any(|window| window[0].part_num >= window[1].part_num) {
        return Err(S3Error::with_message(
            S3ErrorCode::InvalidPartOrder,
            "The list of parts was not in ascending order. Parts must be ordered by part number.".to_string(),
        ));
    }

    Ok(())
}

/// A part as storage completes it: a number outside `usize` is part `0`, which the range check
/// refuses, and the entity tag is the opaque tag the request named.
fn complete_part(value: CompletedPart) -> CompletePart {
    CompletePart {
        part_num: usize::try_from(value.part_number).unwrap_or_default(),
        etag: value.e_tag.map(|etag| etag.opaque_tag().to_owned()),
        checksum_crc32: value.checksum_crc32,
        checksum_crc32c: value.checksum_crc32c,
        checksum_sha1: value.checksum_sha1,
        checksum_sha256: value.checksum_sha256,
        checksum_crc64nvme: value.checksum_crc64nvme,
    }
}

fn has_complete_multipart_object_lock_headers(headers: &HeaderMap) -> bool {
    headers.contains_key(X_AMZ_OBJECT_LOCK_MODE)
        || headers.contains_key(X_AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE)
        || headers.contains_key(X_AMZ_OBJECT_LOCK_LEGAL_HOLD)
        || has_bypass_governance_header(headers)
}

/// Reject a CompleteMultipartUpload whose `x-amz-checksum-type` contradicts the
/// type the upload was created with, the way AWS does (`InvalidRequest`).
///
/// The storage layer already refuses the combination -- `complete_multipart_upload`
/// compares `opts.want_checksum` against the algorithm/type pair recorded under
/// `x-rustfs-multipart-checksum*` at CreateMultipartUpload -- but it refuses with a
/// generic error that reaches the caller as `500 InternalError`, telling them to
/// retry a request that can only ever fail. The recorded type is already in hand
/// here, so the contradiction is answered as the client error it is.
///
/// Uploads created without a checksum algorithm record no type. There is nothing
/// to contradict in that case, so the header is left alone rather than newly
/// rejected.
fn validate_complete_multipart_checksum_type(headers: &HeaderMap, upload_metadata: &HashMap<String, String>) -> S3Result<()> {
    let Some(requested) = headers
        .get(AMZ_CHECKSUM_TYPE)
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|value| !value.is_empty())
    else {
        return Ok(());
    };

    let Some(recorded) = upload_metadata
        .get(rustfs_rio::RUSTFS_MULTIPART_CHECKSUM_TYPE)
        .map(|value| value.trim())
        .filter(|value| !value.is_empty())
    else {
        return Ok(());
    };

    if requested != recorded {
        // Routed through `ApiError` rather than the s3s error macro so this
        // validation does not widen the direct s3s surface the s3gate migration
        // is shrinking (scripts/check_s3s_footprint.sh); the response is identical.
        return Err(ApiError::invalid_request(format!(
            "The upload was created with checksum type {recorded}. The complete request must use the same checksum type, got {requested}."
        ))
        .into());
    }

    Ok(())
}

fn validate_complete_multipart_part_checksums(parts: &[CompletePart], upload_metadata: &HashMap<String, String>) -> S3Result<()> {
    let Some(algorithm) = upload_metadata
        .get(rustfs_rio::RUSTFS_MULTIPART_CHECKSUM)
        .map(|value| value.trim())
        .filter(|value| !value.is_empty())
    else {
        return Ok(());
    };
    let checksum_type = rustfs_rio::ChecksumType::from_string_with_obj_type(
        algorithm,
        upload_metadata
            .get(rustfs_rio::RUSTFS_MULTIPART_CHECKSUM_TYPE)
            .map(String::as_str)
            .unwrap_or(""),
    );
    if checksum_type.full_object_requested() {
        return Ok(());
    }
    let Some(part) = parts.iter().find(|part| !part_carries_checksum(part, checksum_type)) else {
        return Ok(());
    };
    Err(S3Error::with_message(
        S3ErrorCode::InvalidRequest,
        format!(
            "The upload was created using a {} checksum. The complete request must include the checksum for each part. It was missing for part {} in the request.",
            checksum_type.base().to_string().to_ascii_lowercase(),
            part.part_num
        ),
    ))
}

fn part_carries_checksum(part: &CompletePart, checksum_type: rustfs_rio::ChecksumType) -> bool {
    let value = match checksum_type.base() {
        rustfs_rio::ChecksumType::CRC32 => &part.checksum_crc32,
        rustfs_rio::ChecksumType::CRC32C => &part.checksum_crc32c,
        rustfs_rio::ChecksumType::SHA1 => &part.checksum_sha1,
        rustfs_rio::ChecksumType::SHA256 => &part.checksum_sha256,
        rustfs_rio::ChecksumType::CRC64_NVME => &part.checksum_crc64nvme,
        _ => return true,
    };
    value.as_deref().is_some_and(|checksum| !checksum.trim().is_empty())
}

fn append_encoded_s3_path(out: &mut String, path: &str) {
    for (idx, part) in path.split('/').enumerate() {
        if idx > 0 {
            out.push('/');
        }
        out.push_str(&encode(part));
    }
}

fn extract_request_host<'a>(
    headers: &'a HeaderMap,
    uri: &'a Uri,
    client_info: Option<&'a rustfs_trusted_proxies::ClientInfo>,
) -> Option<&'a str> {
    client_info
        .and_then(|info| info.trusted_forwarded_host())
        .or_else(|| {
            headers
                .get(http::header::HOST)
                .and_then(|value| value.to_str().ok())
                .map(str::trim)
                .filter(|value| !value.is_empty())
        })
        .or_else(|| uri.authority().map(|authority| authority.as_str()))
}

fn build_complete_multipart_location(headers: &HeaderMap, envelope: &RequestEnvelope, bucket: &str, key: &str) -> String {
    let uri = envelope.uri();
    let client_info = envelope.client_info();
    let host = extract_request_host(headers, uri, client_info);
    let mut out = String::with_capacity(host.map_or(0, str::len) + bucket.len() + key.len() + "https://".len() + 2);
    if let Some(host) = host {
        let forwarded = client_info
            .and_then(|info| info.trusted_forwarded_proto())
            .and_then(|value| value.split(',').next())
            .map(str::trim);
        let scheme = [forwarded, uri.scheme_str()]
            .into_iter()
            .flatten()
            .find(|value| value.eq_ignore_ascii_case("http") || value.eq_ignore_ascii_case("https"));
        let https = scheme.map_or(envelope.native_tls_transport() == Some(true), |value| value.eq_ignore_ascii_case("https"));
        out.push_str(if https { "https://" } else { "http://" });
        out.push_str(host);
    }
    out.push('/');
    if host.is_none() || !envelope.virtual_hosted_location {
        out.push_str(&encode(bucket));
        out.push('/');
    }
    append_encoded_s3_path(&mut out, key);
    out
}

/// Whether `If-Match`, as the header spells it, admits the current object tagged `stored`: `*`
/// always, a strong tag only when it is the stored one, a weak or unreadable tag never.
fn if_match_admits(condition: &str, stored: Option<&str>) -> bool {
    match ETag::parse_http_header(condition) {
        Ok(tag) if tag.is_any() => true,
        Ok(tag) if !tag.is_weak() => stored == Some(tag.opaque_tag()),
        _ => false,
    }
}

/// The value of the request's `x-amz-checksum-<algorithm>` header, as the legacy decoder read it
/// into its per-algorithm input member: what the answer echoes when storage records no checksum.
fn requested_checksum(headers: &HeaderMap, algorithm: rustfs_rio::ChecksumType) -> Option<String> {
    let name = algorithm.key()?;
    headers.get(name).and_then(|value| value.to_str().ok()).map(str::to_owned)
}

/// Storage-observed ownership and optional live metadata; never publication authority.
struct CompletionUpload {
    bucket: String,
    key: String,
    user_defined: Option<HashMap<String, String>>,
    recorded_completion: bool,
}

impl RecordedUpload for CompletionUpload {
    fn bucket(&self) -> &str {
        &self.bucket
    }
    fn key(&self) -> &str {
        &self.key
    }
}

impl DefaultMultipartUsecase {
    /// Completes a multipart upload using owned request facts.
    ///
    /// Callers must finish shared request authorization before invoking this method.
    /// Once the owned task starts, dropping the caller's future does not cancel it.
    /// Storage rechecks the upload under its commit locks and determines whether a retry can replay a retained completion.
    ///
    /// # Errors
    ///
    /// Returns the S3 error from request, encryption, quota, object-lock, or storage checks when completion is rejected.
    pub fn execute_complete_multipart_upload<'a>(
        &'a self,
        envelope: RequestEnvelope,
        input: CompleteMultipartUploadInput,
    ) -> futures::future::BoxFuture<'a, S3Result<CompleteMultipartUploadOutput>> {
        #[hotpath::measure(impl_type = "MultipartUsecase")]
        async fn execute_complete_multipart_upload(
            usecase: &DefaultMultipartUsecase,
            envelope: RequestEnvelope,
            mut input: CompleteMultipartUploadInput,
        ) -> S3Result<CompleteMultipartUploadOutput> {
            let multipart_upload = Some(std::mem::take(&mut input.multipart_upload));
            usecase
                .execute_complete_multipart_upload_parts(envelope, input, multipart_upload)
                .await
        }

        tracing::Instrument::instrument(
            async move { execute_complete_multipart_upload(self, envelope, input).await },
            tracing::debug_span!("execute_complete_multipart_upload"),
        )
        .boxed()
    }

    pub(crate) fn execute_complete_multipart_upload_parts(
        &self,
        envelope: RequestEnvelope,
        input: CompleteMultipartUploadInput,
        multipart_upload: Option<rustfs_gateway_types::dto::CompletedMultipartUpload>,
    ) -> futures::future::BoxFuture<'static, S3Result<CompleteMultipartUploadOutput>> {
        let owner = self.clone();
        async move {
            owner
                .complete_multipart_with_origin(envelope, input, multipart_upload, MultipartOrigin::Request)
                .await
                .map(|(output, _)| output)
        }
        .boxed()
    }

    pub(crate) fn complete_multipart_with_origin(
        &self,
        envelope: RequestEnvelope,
        input: CompleteMultipartUploadInput,
        multipart_upload: Option<rustfs_gateway_types::dto::CompletedMultipartUpload>,
        origin: MultipartOrigin,
    ) -> futures::future::BoxFuture<'static, S3Result<(CompleteMultipartUploadOutput, StorageObjectInfo)>> {
        let owner = self.clone();
        async move {
            run_owned_mutation(async move {
                let complete_stage_guard = rustfs_io_metrics::record_foreground_write_admitted(
                    rustfs_io_metrics::ForegroundWriteOp::CompleteMultipartUpload,
                );
                match owner
                    .execute_complete_multipart_upload_owned(envelope, input, multipart_upload, origin)
                    .await
                {
                    Ok((output, obj_info)) => {
                        let committed_bytes = if obj_info.multipart_completion_replayed {
                            0
                        } else {
                            u64::try_from(obj_info.get_actual_size().unwrap_or(obj_info.size).max(0)).unwrap_or(0)
                        };
                        complete_stage_guard.complete_ok(committed_bytes);
                        Ok((output, obj_info))
                    }
                    Err(err) => {
                        complete_stage_guard.fail(crate::error::classify_post_admission_write_failure(&err));
                        Err(err)
                    }
                }
            })
            .await
        }
        .boxed()
    }

    fn execute_complete_multipart_upload_owned(
        &self,
        envelope: RequestEnvelope,
        input: CompleteMultipartUploadInput,
        multipart_upload: Option<rustfs_gateway_types::dto::CompletedMultipartUpload>,
        mut origin: MultipartOrigin,
    ) -> futures::future::BoxFuture<'_, S3Result<(CompleteMultipartUploadOutput, StorageObjectInfo)>> {
        async move {
        static MANAGED_COMPLETE_HEADERS: std::sync::LazyLock<HeaderMap> = std::sync::LazyLock::new(|| {
            let mut h = HeaderMap::with_capacity(1);
            h.insert(http::header::IF_NONE_MATCH, HeaderValue::from_static("*"));
            h
        });
        let headers = if origin.is_managed() {
            &*MANAGED_COMPLETE_HEADERS
        } else {
            envelope.headers()
        };
        validate_new_object_key(input.key.as_str(), "CompleteMultipartUpload")?;
        if !origin.is_managed() {
            reject_presigned_multipart_max_total_object_size_for_other_operation(
                headers,
                envelope.uri().query(),
                envelope.verified_sigv4().is_some(),
            )?;
            reject_presigned_put_max_content_length_for_other_operation(
                headers,
                envelope.uri().query(),
                envelope.verified_presigned().is_some(),
            )?;
        }
        let mut helper = origin.take_completion().unwrap_or_else(|| {
            OperationHelper::from_view(
                &envelope.audit_view(),
                EventName::ObjectCreatedCompleteMultipartUpload,
                S3Operation::CompleteMultipartUpload,
            )
        });
        let replication_authorized = !origin.is_managed() && replication_request_authorized(&envelope);
        let CompleteMultipartUploadInput {
            bucket: bucket_name,
            key: object_key,
            upload_id,
            checksum_type: requested_checksum_type,
            mpu_object_size,
            if_match,
            if_none_match,
            sse_customer_algorithm,
            sse_customer_key,
            sse_customer_key_md5,
            ..
        } = input;
        let bucket = bucket_name.as_str().to_owned();
        let key = object_key.as_str().to_owned();
        let sse_customer_key = sse_customer_key.map(|key| key.expose_secret().to_owned());

        let customer_key_provided = sse_customer_key.is_some();
        if !origin.is_managed() {
            reject_veeam_sosapi_mutation(|| self.object_store(), &bucket, &key).await?;
        }
        // The input member and the header are one value on the wire; both are checked, as the
        // legacy guard checks both.
        let specific_if_none_match = if_none_match.as_deref().is_some_and(|condition| condition.trim() != "*");
        reject_non_wildcard_write_if_none_match(specific_if_none_match, headers)?;
        if !origin.is_managed() {
            validate_table_catalog_object_mutation(&bucket, &key).await?;
        }

        let Some(multipart_upload) = multipart_upload else { return Err(s3_error!(InvalidPart)) };
        if multipart_upload.parts.is_empty() {
            return Err(S3Error::with_message(
                S3ErrorCode::MalformedXML,
                "The XML you provided was not well-formed or did not validate against our published schema".to_string(),
            ));
        }

        let mut opts = get_complete_multipart_upload_opts_with_replication_authorization(headers, replication_authorized)
            .map_err(ApiError::from)?;
        opts.expected_multipart_object_size = mpu_object_size;
        opts.expected_multipart_checksum_type = requested_checksum_type.as_ref().map(|kind| kind.as_str().to_owned());
        origin.apply_bucket_guard(&envelope, &bucket, &mut opts)?;
        if origin.is_managed() {
            opts.preserve_delete_marker = true;
            opts.write_completion = crate::app::storage_api::object_usecase::WriteCompletion::TailDrained;
        }
        let (versioned, version_suspended) = if origin.is_managed() {
            (false, false)
        } else {
            BucketVersioningSys::write_state(&bucket, &key)
                .await
                .map_err(ApiError::from)?
        };
        opts.versioned = versioned;
        opts.version_suspended = version_suspended;
        let capacity_scope_token = Uuid::new_v4();
        opts.capacity_scope_token = Some(capacity_scope_token);

        let uploaded_parts = multipart_upload.parts.into_iter().map(complete_part).collect::<Vec<_>>();

        validate_complete_multipart_parts(&uploaded_parts)?;

        if has_complete_multipart_object_lock_headers(headers) {
            return Err(S3Error::with_message(
                S3ErrorCode::InvalidRequest,
                "CompleteMultipartUpload does not accept object lock or governance bypass headers.".to_string(),
            ));
        }

        let Some(store) = self.object_store() else {
            return Err(S3Error::with_message(S3ErrorCode::InternalError, "Not init".to_string()));
        };

        let lookup_store = &store;
        let lookup_opts = &opts;
        let (bucket_ref, key_ref) = (bucket.as_str(), key.as_str());
        let mut absent_upload_id = None;
        let absent = &mut absent_upload_id;
        let resolved = resolve_upload_async(&upload_id, &bucket_name, &object_key, |id| async move {
            let binding = lookup_store
                .lookup_multipart_completion_binding(bucket_ref, key_ref, id, lookup_opts)
                .await
                .map_err(multipart_upload_api_error)?;
            Ok::<_, S3Error>(match binding {
                Some(binding) => {
                    let user_defined = binding.active_info().map(|info| info.user_defined.clone());
                    let recorded_completion = user_defined.is_none();
                    Some(CompletionUpload {
                        bucket: binding.bucket().to_owned(),
                        key: binding.object().to_owned(),
                        user_defined,
                        recorded_completion,
                    })
                }
                None => {
                    // Preserve quota and object-lock refusal order without claiming ownership.
                    // Final storage completion still resolves and checks the original request.
                    *absent = Some(id.to_owned());
                    None
                }
            })
        })
        .await?;
        let (upload_id, upload_user_defined, recorded_completion) = match resolved {
            Ok((id, upload)) => (id.id().to_owned(), upload.user_defined, upload.recorded_completion),
            Err(_) => match absent_upload_id {
                Some(id) => (id, None, false),
                None => {
                    return Err(S3Error::with_message(
                        S3ErrorCode::NoSuchUpload,
                        "The specified multipart upload does not exist. The upload ID might be invalid, or the multipart upload might have been aborted or completed.",
                    ));
                }
            },
        };

        let effective_if_match = if_match.or_else(|| {
            opts.http_preconditions
                .as_ref()
                .and_then(|preconditions| preconditions.if_match_value().map(str::to_owned))
        });
        let effective_if_none_match = if_none_match.or_else(|| {
            opts.http_preconditions
                .as_ref()
                .and_then(|preconditions| preconditions.if_none_match_value().map(str::to_owned))
        });
        if recorded_completion {
            // Replaying an already-completed multipart upload must reach storage's
            // idempotent replay path rather than tripping If-None-Match/If-Match on
            // the object this upload itself already published.
            opts.http_preconditions = None;
        } else if !origin.is_managed() && (effective_if_match.is_some() || effective_if_none_match.is_some()) {
            let mut commit_if_match = effective_if_match.clone();
            match store.get_object_info(&bucket, &key, &ObjectOptions::default()).boxed().await {
                Ok(info) => {
                    if info.delete_marker {
                        if effective_if_match.is_some() {
                            return Err(ApiError::from(StorageError::ObjectNotFound(bucket.clone(), key.clone())).into());
                        }
                    } else {
                        if let Some(condition) = effective_if_match.as_deref() {
                            let response_etag = crate::storage::sse::read_response_etag(
                                &bucket,
                                &key,
                                &info.user_defined,
                                info.etag.as_deref(),
                            )
                            .await
                            .or_else(|| info.etag.clone());
                            if !if_match_admits(condition, response_etag.as_deref()) {
                                return Err(s3_error!(PreconditionFailed));
                            }
                            if condition.trim() != "*" {
                                // Forward the matched object's stored ETag so storage's atomic
                                // write-lock check succeeds for KMS-sealed ETags while still
                                // rejecting concurrent overwrites.
                                commit_if_match = info.etag.clone();
                            }
                        }
                        // The request guard permits only the wildcard here.
                        if effective_if_none_match.is_some() {
                            return Err(s3_error!(PreconditionFailed));
                        }
                    }
                }
                Err(err) => {
                    if !is_err_object_not_found(&err) && !is_err_version_not_found(&err) {
                        return Err(ApiError::from(err).into());
                    }

                    if effective_if_match.is_some() && (is_err_object_not_found(&err) || is_err_version_not_found(&err)) {
                        return Err(ApiError::from(err).into());
                    }
                }
            }
            let preconditions = opts.http_preconditions.get_or_insert_with(Default::default);
            if commit_if_match.is_some() {
                preconditions.if_match = commit_if_match;
            }
            if effective_if_none_match.is_some() {
                preconditions.if_none_match = effective_if_none_match;
            }
        }

        let completion_principal = origin.principal(&envelope);
        let completion_authorization = multipart_completion_authorization(
            EncryptionRequest {
                bucket: &bucket,
                key: &key,
                server_side_encryption: None,
                ssekms_key_id: None,
                ssekms_context: None,
                sse_customer_algorithm: sse_customer_algorithm.clone(),
                sse_customer_key: sse_customer_key.clone(),
                sse_customer_key_md5: sse_customer_key_md5.clone(),
                content_size: 0,
                principal: completion_principal.as_ref(),
            },
            replication_authorized,
        );
        opts.multipart_completion_authorization = Some(completion_authorization.clone());
        if let Some(user_defined) = upload_user_defined.as_ref() {
            origin
                .validate_encryption(&key, user_defined, completion_principal.as_ref())
                .await?;
            completion_authorization
                .authorize(user_defined)
                .await
                .map_err(map_get_object_reader_error)?;
            validate_complete_multipart_checksum_type(headers, user_defined)?;
            validate_complete_multipart_part_checksums(&uploaded_parts, user_defined)?;
        }

        let quota_metadata_sys = self.bucket_metadata_sys();
        let quota_tracking = quota_metadata_sys.is_some();
        let mut quota_enabled = false;
        if let Some(metadata_sys) = quota_metadata_sys.as_ref() {
            let quota_checker = QuotaChecker::new(metadata_sys.clone());
            let check_result = map_quota_check_outcome(
                &bucket,
                quota_checker.check_quota_at_write_ingress(&bucket, QuotaOperation::PutObject, 0).await,
            )?;
            quota_enabled = check_result.quota_limit.is_some();
            apply_quota_admission(&mut opts, &check_result)?;
        }

        let object_lock_config_state = if origin.is_managed() {
            metadata_sys::ObjectLockConfigState::ConfirmedAbsent
        } else {
            load_bucket_object_lock_config_state(&bucket).boxed().await?
        };
        let prelookup_required = quota_enabled
            || (!super::super::object::shared::put_like_write_creates_new_version(&opts)
                && super::super::object::shared::object_lock_checks_required_for_state(&object_lock_config_state));
        let prelookup_previous_current_size: Option<Option<u64>> = if prelookup_required {
            let mut current_opts = if origin.is_managed() {
                ObjectOptions::default()
            } else {
                internal_object_info_lookup_opts(get_opts(&bucket, &key, None, None, headers).await.map_err(ApiError::from)?)
            };
            origin.apply_bucket_guard(&envelope, &bucket, &mut current_opts)?;
            match store.get_object_info(&bucket, &key, &current_opts).boxed().await {
                Ok(existing_obj_info) => {
                    validate_existing_object_lock_for_write(&object_lock_config_state, &existing_obj_info, &current_opts)?;
                    Some(Some(if quota_enabled {
                        quota_object_size(&existing_obj_info).map_err(ApiError::from)?
                    } else {
                        existing_obj_info.size.max(0) as u64
                    }))
                }
                Err(err) => {
                    if !is_err_object_not_found(&err) && !is_err_version_not_found(&err) {
                        return Err(ApiError::from(err).into());
                    }
                    Some(None)
                }
            }
        } else {
            None
        };

        let cache_adapter = self.object_data_cache();
        let _ = invalidate_object_data_cache_before_mutation(&cache_adapter, &bucket, &key).await;

        let table_data_plane_publication_guards = retained_table_data_plane_publication_guards(&envelope);

        // Replication admission is decided at the object-creation commit, not
        // at multipart-session creation. Configuration and matching targets
        // can change while parts are uploaded, so persist the exact decision's
        // generation and PENDING set atomically with the completed object and
        // reuse the same decision for scheduling below. A retry whose upload
        // is already gone must not re-evaluate or rewrite that decision.
        let completion_replication_decision =
            if let Some(user_defined) = upload_user_defined.as_ref().filter(|_| !origin.is_managed()) {
                let completion_replication_decision = must_replicate_object(
                    &bucket,
                    &key,
                    user_defined,
                    "".to_string(),
                    opts.delete_marker_replication_status(),
                    opts.replication_request,
                )
                .boxed()
                .await;
                let mut completion_replication_metadata = HashMap::new();
                if completion_replication_decision.replicate_any() {
                    insert_str(
                        &mut completion_replication_metadata,
                        SUFFIX_REPLICATION_GENERATION,
                        Uuid::new_v4().to_string(),
                    );
                    insert_str(
                        &mut completion_replication_metadata,
                        SUFFIX_REPLICATION_TIMESTAMP,
                        jiff::ZonedDateTime::now().to_string(),
                    );
                    insert_str(
                        &mut completion_replication_metadata,
                        SUFFIX_REPLICATION_STATUS,
                        completion_replication_decision.pending_status().unwrap_or_default(),
                    );
                }
                // `Some(empty)` deliberately means that completion re-evaluated the
                // session as not admitted; storage removes stale Create-MPU admission
                // metadata in the same final-object commit.
                opts.eval_metadata = Some(completion_replication_metadata);
                Some(completion_replication_decision)
            } else {
                None
            };

        if envelope.admin_publication_id.is_some() {
            envelope.apply_admin_publication(opts.eval_metadata.get_or_insert_with(HashMap::new));
            opts.admin_publication_id = envelope.admin_publication_id;
            if envelope.admin_upload_settlement {
                // The upload receipt owns this event. Retain request auditing.
                helper = helper.suppress_event();
            }
        }
        let requested_part_number = opts.part_number.unwrap_or(0);
        let complete_commit = spawn_detached_mutation_owner({
            let store = Arc::clone(&store);
            let bucket = bucket.clone();
            let key = key.clone();
            let table_data_plane_publication_guards = table_data_plane_publication_guards;
            Box::pin(async move {
                let _origin = origin;
                let _table_data_plane_publication_guards = table_data_plane_publication_guards;
                let obj_info = store
                    .clone()
                    .complete_multipart_upload(&bucket, &key, &upload_id, uploaded_parts, &opts)
                    .boxed()
                    .await
                    .map_err(map_get_object_reader_error)?;
                let _ = invalidate_object_data_cache_after_complete_multipart_success(&cache_adapter, &bucket, &key).await;
                // Staging reclaim on a replay can free bytes; the dirty mark is
                // not a usage counter. Quota, replication, lifecycle, and the
                // object-created scanner signal belong to the commit that
                // published the object.
                record_capacity_write(Some(capacity_scope_token)).await;

                if !obj_info.multipart_completion_replayed {
                    if quota_tracking {
                        let committed_size = quota_accounting_object_size(&obj_info, quota_enabled)?;
                        super::super::object::record_committed_usage(
                            &bucket,
                            &obj_info,
                            prelookup_previous_current_size,
                            obj_info.backfilled_old_current_size,
                            committed_size,
                            versioned,
                        )
                        .await;
                    }

                    enqueue_transition_immediate(
                        &obj_info,
                        LcEventSrc::S3CompleteMultipartUpload,
                        opts.expected_bucket_incarnation_id,
                    )
                    .await;

                    if let Some(decision) = completion_replication_decision
                        && decision.replicate_any()
                    {
                        warn!("need multipart replication");
                        schedule_object_replication(obj_info.clone(), store, decision, opts.expected_bucket_incarnation_id)
                            .boxed()
                            .await;
                    }

                    rustfs_scanner::record_dirty_usage_object_from_producer(
                        &bucket,
                        &key,
                        rustfs_scanner::SegmentInvalidationProducerIdentity::CompleteMultipartUpload,
                    );
                }
                Ok::<_, S3Error>(obj_info)
            })
        });
        let obj_info = complete_commit.await.map_err(|err| {
            S3Error::with_message(
                S3ErrorCode::InternalError,
                format!("complete multipart upload commit owner task failed: {err}"),
            )
        })??;

        #[cfg(test)]
        super::super::storage_api::multipart_usecase::helper::pause_committed_mutation_for_test(&bucket).await;

        // Storage has authorized the actual source or committed replay candidate
        // before comparing checksums/parts, recovery publication or replay effects.
        let encryption_metadata = upload_user_defined.as_ref().unwrap_or(obj_info.user_defined.as_ref());
        let ssec_algorithm = encryption_metadata
            .get("x-amz-server-side-encryption-customer-algorithm")
            .cloned();
        // SSE-C metadata also records `x-amz-server-side-encryption: AES256`, but
        // that header names a managed algorithm; an SSE-C upload answers with its
        // customer-key headers only.
        let server_side_encryption = encryption_metadata
            .get("x-amz-server-side-encryption")
            .filter(|_| ssec_algorithm.is_none())
            .map(|s| ServerSideEncryption::custom(s.clone()));
        let ssekms_key_id = match server_side_encryption.as_ref() {
            Some(sse) if sse.as_str() == ServerSideEncryption::AWS_KMS.as_str() => encryption_metadata
                .get("x-amz-server-side-encryption-aws-kms-key-id")
                .cloned(),
            _ => None,
        };
        let ssec_key_md5 = encryption_metadata
            .get("x-amz-server-side-encryption-customer-key-md5")
            .cloned();
        let replayed = obj_info.multipart_completion_replayed;

        let mpu_version = if versioned {
            obj_info.version_id.map(|v| v.to_string())
        } else {
            None
        };
        let mpu_version_for_event = (!replayed && helper.wants_object_info())
            .then(|| mpu_version.clone())
            .flatten();
        // checksum: stored (decrypted) values take precedence over the request's;
        // additional algorithms (XXHash3/64/128, SHA-512, MD5) are echoed as
        // response headers, not as body members (#1261).
        // Keyless completion remains supported, but plaintext checksums are
        // returned only after verifying that key (backlog#3050). The customer-key
        // MD5 is a fingerprint of the key, not of the plaintext, and the S3
        // conformance suite expects it on a keyless completion, so it is echoed
        // unconditionally. Apply this equally to a new commit and a replay.
        let disclose_checksums = (ssec_algorithm.is_none() && ssec_key_md5.is_none()) || customer_key_provided;
        let classified = if disclose_checksums {
            let (checksums, is_multipart) = obj_info
                .decrypt_checksums(requested_part_number, headers)
                .map_err(ApiError::from)?;
            crate::app::object_usecase::classify_response_checksums(checksums, is_multipart)
        } else {
            Default::default()
        };
        let checksum_crc32 = if disclose_checksums {
            classified
                .crc32
                .or_else(|| requested_checksum(headers, rustfs_rio::ChecksumType::CRC32))
        } else {
            None
        };
        let checksum_crc32c = if disclose_checksums {
            classified
                .crc32c
                .or_else(|| requested_checksum(headers, rustfs_rio::ChecksumType::CRC32C))
        } else {
            None
        };
        let checksum_sha1 = if disclose_checksums {
            classified
                .sha1
                .or_else(|| requested_checksum(headers, rustfs_rio::ChecksumType::SHA1))
        } else {
            None
        };
        let checksum_sha256 = if disclose_checksums {
            classified
                .sha256
                .or_else(|| requested_checksum(headers, rustfs_rio::ChecksumType::SHA256))
        } else {
            None
        };
        let checksum_crc64nvme = if disclose_checksums {
            classified
                .crc64nvme
                .or_else(|| requested_checksum(headers, rustfs_rio::ChecksumType::CRC64_NVME))
        } else {
            None
        };
        let checksum_type = if disclose_checksums {
            classified.checksum_type.map(ChecksumType::custom).or(requested_checksum_type)
        } else {
            None
        };
        let complete_extra_checksum_headers = classified.extra;

        let effective_ec_block_size = obj_info.effective_ec_block_size();
        let mut answer_headers = HeaderMap::new();
        crate::app::object_usecase::inject_additional_checksum_headers(&mut answer_headers, &complete_extra_checksum_headers);
        if let Some(block_size) = effective_ec_block_size
            && let Ok(value) = HeaderValue::from_str(&block_size.to_string())
        {
            answer_headers.insert(EC_BLOCK_SIZE_RESPONSE_HEADER, value);
        }
        if let Some(algorithm) = ssec_algorithm.as_deref() {
            let value = HeaderValue::from_str(algorithm)
                .map_err(|_| s3_error!(InternalError, "Invalid stored SSE-C algorithm metadata"))?;
            answer_headers.insert(SSEC_ALGORITHM_HEADER, value);
        }
        if let Some(key_md5) = ssec_key_md5.as_deref() {
            let value =
                HeaderValue::from_str(key_md5).map_err(|_| s3_error!(InternalError, "Invalid stored SSE-C key metadata"))?;
            answer_headers.insert(SSEC_KEY_MD5_HEADER, value);
        }
        let header = |name: &str| {
            answer_headers
                .get(name)
                .and_then(|value| value.to_str().ok())
                .map(str::to_owned)
        };
        let location = build_complete_multipart_location(headers, &envelope, &bucket, &key);
        let output = CompleteMultipartUploadOutput {
            bucket_key_enabled: rustfs_sse::stored_bucket_key_enabled(&obj_info.user_defined),
            bucket: Some(bucket_name),
            key: Some(object_key),
            e_tag: obj_info.etag.as_deref().map(stored_etag),
            location: Some(location),
            server_side_encryption,
            ssekms_key_id,
            checksum_crc32,
            checksum_crc32c,
            checksum_sha1,
            checksum_sha256,
            checksum_crc64nvme,
            checksum_type,
            version_id: mpu_version,
            sse_customer_algorithm: header(SSEC_ALGORITHM_HEADER),
            sse_customer_key_md5: header(SSEC_KEY_MD5_HEADER),
            checksum_header_md5: header("x-amz-checksum-md5"),
            checksum_header_sha512: header("x-amz-checksum-sha512"),
            checksum_header_xxhash3: header("x-amz-checksum-xxhash3"),
            checksum_header_xxhash64: header("x-amz-checksum-xxhash64"),
            checksum_header_xxhash128: header("x-amz-checksum-xxhash128"),
            ..Default::default()
        };
        // Set object info for event notification only when an event will be emitted.
        if replayed {
            // The object-created event was emitted by the commit that published
            // the version. The retry is still a successful API call.
            helper = helper.suppress_event();
        } else if helper.wants_object_info() {
            helper = helper.object(obj_info.clone());
            if let Some(version_id) = mpu_version_for_event {
                helper = helper.version_id(version_id);
            }
        }
        let result = Ok(output);
        let _ = helper.complete_owned(&result, StatusCode::OK, &answer_headers);
        result.map(|output| (output, obj_info))
        }
        .boxed()
    }
}

#[cfg(test)]
mod tests {
    use super::super::test_support::*;
    use super::*;
    use crate::app::object::DefaultObjectUsecase;
    use crate::app::storage_api::object_usecase::StorageObjectInfo as ObjectInfo;
    use rustfs_gateway_stream::Body;
    use rustfs_gateway_types::dto::HeadObjectInput;
    use rustfs_gateway_types::{BucketName, ObjectKey, SseCustomerKey};
    fn completion_with_header(name: impl http::header::IntoHeaderName, value: HeaderValue) -> RequestEnvelope {
        let mut headers = HeaderMap::new();
        headers.insert(name, value);
        completion_with_headers(headers)
    }

    fn completion_with_headers(headers: HeaderMap) -> RequestEnvelope {
        completion_request(headers, Uri::from_static("/"), Extensions::new())
    }

    fn completion_request(headers: HeaderMap, uri: Uri, extensions: Extensions) -> RequestEnvelope {
        RequestEnvelope::from_parts(
            crate::app::RequestHead {
                method: Method::POST,
                uri,
                headers,
                credentials: None,
                region: None,
                service: None,
            },
            extensions,
        )
    }

    /// PUT `/` with only the part checksum header. Credentials, region, and service stay absent.
    fn put_part_checksum_envelope(checksum_sha256: &str) -> RequestEnvelope {
        let mut headers = HeaderMap::new();
        headers.insert("x-amz-checksum-sha256", HeaderValue::from_str(checksum_sha256).expect("checksum header"));
        RequestEnvelope::from_parts(
            crate::app::RequestHead {
                method: Method::PUT,
                uri: Uri::from_static("/"),
                headers,
                credentials: None,
                region: None,
                service: None,
            },
            Extensions::new(),
        )
    }

    fn upload_metadata_with_checksum_type(recorded: &str) -> HashMap<String, String> {
        HashMap::from([(rustfs_rio::RUSTFS_MULTIPART_CHECKSUM_TYPE.to_string(), recorded.to_string())])
    }

    fn headers_with_checksum_type(requested: &str) -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert(AMZ_CHECKSUM_TYPE, HeaderValue::from_str(requested).expect("header value"));
        headers
    }

    /// A CompleteMultipartUpload that restates the type the upload was created
    /// with is the normal AWS SDK request shape and must pass through.
    #[test]
    fn complete_multipart_checksum_type_matching_the_upload_is_accepted() {
        for kind in ["FULL_OBJECT", "COMPOSITE"] {
            validate_complete_multipart_checksum_type(
                &headers_with_checksum_type(kind),
                &upload_metadata_with_checksum_type(kind),
            )
            .unwrap_or_else(|err| panic!("{kind} must be accepted, got {err:?}"));
        }
    }

    /// Contradicting the recorded type is a client error, not an internal one:
    /// before this check the storage layer refused it as a generic error and the
    /// caller saw `500 InternalError`.
    #[test]
    fn complete_multipart_checksum_type_contradicting_the_upload_is_rejected() {
        for (requested, recorded) in [("COMPOSITE", "FULL_OBJECT"), ("FULL_OBJECT", "COMPOSITE")] {
            let err = validate_complete_multipart_checksum_type(
                &headers_with_checksum_type(requested),
                &upload_metadata_with_checksum_type(recorded),
            )
            .expect_err("contradicting checksum type must be rejected");
            assert_eq!(*err.code(), S3ErrorCode::InvalidRequest, "must be a client error");
            let message = err.message().unwrap_or_default().to_string();
            assert!(
                message.contains(requested) && message.contains(recorded),
                "message must name both types, got {message}"
            );
        }
    }

    /// No header, an empty header, and an upload that recorded no checksum type
    /// all leave the request untouched -- the check only resolves contradictions.
    #[test]
    fn complete_multipart_checksum_type_without_both_sides_is_accepted() {
        validate_complete_multipart_checksum_type(&HeaderMap::new(), &upload_metadata_with_checksum_type("FULL_OBJECT"))
            .expect("absent header is not a contradiction");
        validate_complete_multipart_checksum_type(
            &headers_with_checksum_type(""),
            &upload_metadata_with_checksum_type("FULL_OBJECT"),
        )
        .expect("empty header is not a contradiction");
        validate_complete_multipart_checksum_type(&headers_with_checksum_type("FULL_OBJECT"), &HashMap::new())
            .expect("upload without a recorded checksum type is not a contradiction");
    }

    #[test]
    fn quota_accounting_uses_logical_size_when_available() {
        let mut metadata = HashMap::new();
        insert_str(&mut metadata, rustfs_utils::http::SUFFIX_COMPRESSION, "S2".to_string());
        insert_str(&mut metadata, rustfs_utils::http::SUFFIX_ACTUAL_SIZE, "8192".to_string());
        let info = ObjectInfo {
            size: 128,
            user_defined: Arc::new(metadata),
            ..Default::default()
        };

        assert_eq!(quota_accounting_object_size(&info, true).expect("logical size should resolve"), 8192);
        assert_eq!(quota_accounting_object_size(&info, false).expect("logical size should resolve"), 8192);

        let mut poisoned_metadata = HashMap::new();
        insert_str(&mut poisoned_metadata, rustfs_utils::http::SUFFIX_COMPRESSION, "S2".to_string());
        insert_str(&mut poisoned_metadata, rustfs_utils::http::SUFFIX_ACTUAL_SIZE, "1".to_string());
        let poisoned = ObjectInfo {
            size: 17,
            parts: Arc::new(vec![rustfs_filemeta::ObjectPartInfo {
                size: 4096,
                actual_size: 4096,
                ..Default::default()
            }]),
            user_defined: Arc::new(poisoned_metadata),
            ..Default::default()
        };
        assert_eq!(
            quota_accounting_object_size(&poisoned, true).expect("persisted part size must be charged"),
            4096
        );
    }

    #[test]
    fn quota_accounting_fails_closed_only_when_quota_is_configured() {
        let mut metadata = HashMap::new();
        insert_str(&mut metadata, rustfs_utils::http::SUFFIX_COMPRESSION, "S2".to_string());
        insert_str(&mut metadata, rustfs_utils::http::SUFFIX_ACTUAL_SIZE, "-1".to_string());
        let info = ObjectInfo {
            size: 128,
            user_defined: Arc::new(metadata),
            ..Default::default()
        };

        let err = quota_accounting_object_size(&info, true).expect_err("invalid logical size must fail closed");
        assert_eq!(err.code(), &S3ErrorCode::InternalError);
        assert_eq!(err.status_code(), Some(StatusCode::INTERNAL_SERVER_ERROR));
        assert_eq!(err.message(), Some("part missing or corrupt"));
        assert!(matches!(
            err.source().and_then(|source| source.downcast_ref::<StorageError>()),
            Some(StorageError::PartMissingOrCorrupt)
        ));
        assert_eq!(quota_accounting_object_size(&info, false).expect("physical fallback should resolve"), 128);
    }

    #[test]
    fn test_build_complete_multipart_location_ignores_untrusted_forwarded_headers_and_encodes_key() {
        let mut headers = HeaderMap::new();
        headers.insert(http::header::HOST, HeaderValue::from_static("bucket.example.com:9000"));
        headers.insert("x-forwarded-proto", HeaderValue::from_static("https"));
        headers.insert("x-forwarded-host", HeaderValue::from_static("attacker.example.com"));

        let envelope = completion_with_headers(headers);
        let location = build_complete_multipart_location(envelope.headers(), &envelope, "bucket", "dir/file name.txt");

        assert_eq!(location, "http://bucket.example.com:9000/bucket/dir/file%20name.txt");
    }

    #[test]
    fn test_build_complete_multipart_location_uses_trusted_forwarded_proto_and_host() {
        use rustfs_trusted_proxies::{ClientInfo, ValidationMode};

        let trusted = ClientInfo::from_trusted_proxy(
            "203.0.113.7".parse().expect("client IP"),
            Some("storage.example.com:9000".to_string()),
            Some(" HTTPS , http".to_string()),
            "10.0.0.2".parse().expect("proxy IP"),
            1,
            ValidationMode::Lenient,
            Vec::new(),
        );
        let mut headers = HeaderMap::new();
        headers.insert(http::header::HOST, HeaderValue::from_static("internal.example.com"));
        headers.insert("x-forwarded-proto", HeaderValue::from_static("http"));

        let mut extensions = Extensions::new();
        extensions.insert(trusted);
        let envelope = completion_request(headers, Uri::from_static("/bucket/object?uploadId=1"), extensions);
        let location = build_complete_multipart_location(envelope.headers(), &envelope, "bucket", "dir/file name.txt");
        assert_eq!(location, "https://storage.example.com:9000/bucket/dir/file%20name.txt");
    }

    #[test]
    fn test_build_complete_multipart_location_falls_back_to_uri_authority_and_scheme() {
        let uri = Uri::from_static("https://gateway.example.com:9443/complete");
        let envelope = completion_request(HeaderMap::new(), uri, Extensions::new());
        let location = build_complete_multipart_location(envelope.headers(), &envelope, "bucket", "object.txt");

        assert_eq!(location, "https://gateway.example.com:9443/bucket/object.txt");
    }

    #[test]
    fn test_build_complete_multipart_location_returns_path_without_host() {
        let envelope = completion_with_headers(HeaderMap::new());
        let location = build_complete_multipart_location(envelope.headers(), &envelope, "bucket", "nested/object");

        assert_eq!(location, "/bucket/nested/object");
    }

    #[test]
    fn test_build_complete_multipart_location_virtual_host_over_native_tls() {
        let mut headers = HeaderMap::new();
        headers.insert(http::header::HOST, HeaderValue::from_static("survey-address.store.test:9443"));
        let mut extensions = Extensions::new();
        extensions.insert(crate::shared_types::NativeTlsTransport(true));
        let mut envelope = completion_request(
            headers,
            Uri::from_static("/data/Jan%20%2B%20%2520%20%E6%B5%8B.txt?uploadId=1"),
            extensions,
        );
        envelope.virtual_hosted_location = true;

        let location =
            build_complete_multipart_location(envelope.headers(), &envelope, "survey-address", "data/Jan + %20 测.txt");

        assert_eq!(location, "https://survey-address.store.test:9443/data/Jan%20%2B%20%2520%20%E6%B5%8B.txt");
    }

    #[tokio::test]
    async fn execute_complete_multipart_upload_rejects_missing_parts_payload() {
        let input = completion_input("bucket", "object", "upload-id", vec![]);
        let err = Box::pin(make_usecase().execute_complete_multipart_upload_parts(owned_envelope(Method::POST), input, None))
            .await
            .expect_err("missing completion payload");
        assert_eq!(err.code(), &S3ErrorCode::InvalidPart);
    }

    #[tokio::test]
    async fn execute_complete_multipart_upload_rejects_missing_parts_list() {
        use rustfs_gateway::{Limits, MetaView, OperationCodec, RequestBody, TargetKind, WireRequest, dto};

        let request = http::Request::builder()
            .method("POST")
            .uri("http://localhost/bucket/object?uploadId=upload-id")
            .header("host", "localhost")
            .body(Bytes::new())
            .expect("wire request");
        let wire = WireRequest::accept(request, &Limits::default()).expect("accepted wire request");
        let view = MetaView::of(&wire, TargetKind::Object).expect("object view");
        let input =
            dto::CompleteMultipartUpload::decode(&view, RequestBody::Buffered(Bytes::from_static(b"<CompleteMultipartUpload/>")))
                .expect("empty multipart XML should decode");
        assert!(input.multipart_upload.parts.is_empty());

        let err = Box::pin(make_usecase().execute_complete_multipart_upload(owned_envelope(Method::POST), input))
            .await
            .expect_err("empty part list");
        assert_eq!(err.code(), &S3ErrorCode::MalformedXML);
        assert_eq!(
            err.message(),
            Some("The XML you provided was not well-formed or did not validate against our published schema")
        );
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn compressed_complete_records_logical_quota_usage_and_overwrite_delta() {
        let (store, bucket) = crate::app::gating_test_env::durable_quota_test_bucket("compressed-complete-quota", 16_384).await;
        let object = "object";

        let usecase = DefaultMultipartUsecase::from_global();
        let metadata_sys = usecase
            .bucket_metadata_sys()
            .expect("test app context should expose bucket metadata");
        let quota_checker = QuotaChecker::new(metadata_sys);

        for (actual_size, payload_byte) in [(8192_i64, 0x61), (4096_i64, 0x62)] {
            let mut create_opts = ObjectOptions::default();
            insert_str(&mut create_opts.user_defined, rustfs_utils::http::SUFFIX_COMPRESSION, "S2".to_string());
            let upload = store
                .new_multipart_upload(&bucket, object, &create_opts)
                .await
                .expect("create compressed multipart upload");
            let payload = vec![payload_byte; 128];
            let mut part_reader = PutObjReader::new(
                HashReader::from_stream(Cursor::new(payload), 128, actual_size, None, None, false)
                    .expect("construct compressed part reader"),
            );
            let staged_part = store
                .put_object_part(&bucket, object, &upload.upload_id, 1, &mut part_reader, &ObjectOptions::default())
                .await
                .expect("write compressed multipart part");
            let staged_etag = staged_part.etag.expect("staged compressed part should have an ETag");
            let complete = |size| {
                let mut input =
                    completion_input(&bucket, object, &upload.upload_id, vec![completion_part(1, Some(&staged_etag))]);
                input.mpu_object_size = Some(size);
                Box::pin(usecase.execute_complete_multipart_upload(owned_envelope(Method::POST), input))
            };
            let err = complete(128).await.expect_err("stored size is not the logical object size");
            assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);
            complete(actual_size)
                .await
                .expect("compressed multipart completion should succeed");

            let quota = quota_checker
                .check_quota(&bucket, QuotaOperation::PutObject, 0)
                .await
                .expect("read live quota usage");
            assert_eq!(quota.current_usage, Some(actual_size as u64));
        }
    }

    #[test]
    #[serial_test::serial]
    fn authorized_replica_only_multipart_complete_preserves_persisted_anti_cascade_state() {
        crate::app::gating_test_env::run_large_stack_test(
            "authorized-replica-only-multipart-complete",
            authorized_replica_only_multipart_complete_preserves_persisted_anti_cascade_state_inner,
        );
    }

    async fn authorized_replica_only_multipart_complete_preserves_persisted_anti_cascade_state_inner() {
        let (store, bucket) = crate::app::gating_test_env::durable_quota_test_bucket("replica-only-complete", 16_384).await;
        let object = "object";
        let usecase = DefaultMultipartUsecase::from_global();

        // Metadata, tagging, storage class, request SSE, and object lock stay absent.
        let create = super::super::CreateMultipartUploadFields {
            bucket: bucket.clone(),
            key: object.to_owned(),
            metadata: None,
            tagging: None,
            storage_class: None,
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
        // Credentials, region, and service stay absent.
        let mut create_envelope = completion_with_header(AMZ_BUCKET_REPLICATION_STATUS, HeaderValue::from_static("REPLICA"));
        create_envelope.install_req_info(crate::storage::req_info::ReqInfo {
            replication_request_authorized: true,
            ..Default::default()
        });
        let upload_id = usecase
            .execute_create_multipart_upload(create_envelope, create, None)
            .await
            .expect("authorized REPLICA-only create should succeed")
            .upload_id;
        assert!(!upload_id.is_empty(), "create response should contain upload id");

        let mut reader = PutObjReader::from_vec(b"authorized replica-only multipart body".to_vec());
        let part = store
            .put_object_part(&bucket, object, &upload_id, 1, &mut reader, &ObjectOptions::default())
            .await
            .expect("replica part should be staged");
        let input = completion_input(&bucket, object, &upload_id, vec![completion_part(1, part.etag.as_deref())]);
        let mut envelope = completion_with_header(AMZ_BUCKET_REPLICATION_STATUS, HeaderValue::from_static("REPLICA"));
        envelope.install_req_info(crate::storage::req_info::ReqInfo {
            replication_request_authorized: true,
            ..Default::default()
        });
        usecase
            .execute_complete_multipart_upload(envelope, input)
            .await
            .expect("authorized REPLICA-only completion should succeed without the source-request marker");

        let persisted = store
            .get_object_info(&bucket, object, &ObjectOptions::default())
            .await
            .expect("completed replica should be readable from storage");
        assert_eq!(
            persisted
                .user_defined
                .iter()
                .find(|(key, _)| key.eq_ignore_ascii_case(AMZ_BUCKET_REPLICATION_STATUS))
                .map(|(_, value)| value.as_str()),
            Some("REPLICA"),
            "the committed xl.meta must retain REPLICA to prevent scanner cascades"
        );
    }

    #[test]
    #[serial_test::serial]
    fn ssec_completion_and_replay_require_key_before_disclosing_plaintext_checksums() {
        crate::app::gating_test_env::run_large_stack_test("ssec-completion-checksums", || async {
            let (_store, bucket) =
                crate::app::gating_test_env::durable_quota_test_bucket("ssec-completion-checksums", 16_384).await;
            crate::app::bucket_usecase::DefaultBucketUsecase::from_global()
                .execute_put_bucket_versioning(
                    super::super::test_support::owned_envelope(Method::PUT),
                    &bucket,
                    Ok(rustfs_gateway_types::persistence::PersistedVersioningConfiguration {
                        status: Some("Enabled".to_owned()),
                        ..Default::default()
                    }),
                )
                .await
                .expect("enable versioning for encrypted multipart listing");
            let usecase = DefaultMultipartUsecase::from_global();
            let key = "customer-encrypted";
            let customer_key = "KioqKioqKioqKioqKioqKioqKioqKioqKioqKioqKio=";
            let customer_md5 = "SaaDheEjzuynJH8eW6AEpQ==";
            let plaintext_sha256 = "ungWv48Bz+pBQUDeXa4iI7ADYaOWF3qctBD/YfIAFa0=";
            // Metadata, tagging, storage class, managed SSE, and object lock stay absent.
            let create = super::super::CreateMultipartUploadFields {
                bucket: bucket.clone(),
                key: key.to_owned(),
                metadata: None,
                tagging: None,
                storage_class: None,
                server_side_encryption: None,
                sse_customer_algorithm: Some("AES256".to_owned()),
                sse_customer_key: Some(customer_key.to_owned()),
                sse_customer_key_md5: Some(customer_md5.to_owned()),
                ssekms_key_id: None,
                bucket_key_enabled: None,
                object_lock_legal_hold_status: None,
                object_lock_mode: None,
                object_lock_retain_until_date: None,
            };
            let mut headers = HeaderMap::new();
            headers.insert("x-amz-checksum-algorithm", HeaderValue::from_static("SHA256"));
            headers.insert("x-amz-checksum-type", HeaderValue::from_static("COMPOSITE"));
            let upload_id = usecase
                .execute_create_multipart_upload(completion_with_headers(headers), create, None)
                .await
                .expect("SSE-C create")
                .upload_id;
            // Content MD5, non-SHA256 checksums, and trailers stay absent.
            let part_input = super::super::UploadPartWriteInput {
                target: super::super::UploadPartTarget::Legacy {
                    bucket: bucket.clone(),
                    key: key.to_owned(),
                    upload_id: upload_id.clone(),
                },
                part_number: 1,
                content_length: Some(3),
                body: Some(Body::from(Bytes::from_static(b"abc"))),
                trailing_headers: None,
                frame_trailers: None,
                content_md5: None,
                checksum_algorithm: Some("SHA256".to_owned()),
                checksum_crc32: None,
                checksum_crc32c: None,
                checksum_crc64nvme: None,
                checksum_sha1: None,
                checksum_sha256: Some(plaintext_sha256.to_owned()),
                sse_customer_algorithm: Some("AES256".to_owned()),
                sse_customer_key: Some(customer_key.to_owned()),
                sse_customer_key_md5: Some(customer_md5.to_owned()),
            };
            let part = usecase
                .execute_upload_part_with_audit(put_part_checksum_envelope(plaintext_sha256), part_input)
                .await
                .expect("SSE-C part");
            // Reject keyless completion before checksum comparison, then enforce
            // the same key boundary on a successful commit and its replay.
            for (attempt, keyed) in [false, true, false, true].into_iter().enumerate() {
                let mut completed_part = completion_part(1, part.e_tag.as_deref());
                completed_part.checksum_sha256 = Some(plaintext_sha256.to_owned());
                if attempt == 2 {
                    completed_part.e_tag = Some(rustfs_gateway_types::ETag::from_stored("guessed-etag".to_owned()));
                    completed_part.checksum_sha256 = Some("AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=".to_owned());
                }
                let mut input = completion_input(&bucket, key, &upload_id, vec![completed_part]);
                if keyed {
                    input.sse_customer_algorithm = Some("AES256".to_owned());
                    input.sse_customer_key = Some(SseCustomerKey::new(customer_key.to_owned()));
                    input.sse_customer_key_md5 = Some(customer_md5.to_owned());
                }
                let result = Box::pin(usecase.execute_complete_multipart_upload(owned_envelope(Method::POST), input)).await;
                if keyed {
                    let response = result.expect("verified key completes and replays");
                    assert!(response.checksum_sha256.is_some(), "verified key retains checksum response");
                    assert_eq!(response.sse_customer_key_md5.as_deref(), Some(customer_md5));
                    {
                        use rustfs_gateway::{Limits, MetaView, OperationCodec, TargetKind, WireRequest};
                        let request = http::Request::builder()
                            .method("POST")
                            .uri("http://localhost/bucket/object")
                            .header("host", "localhost")
                            .body(bytes::Bytes::new())
                            .expect("wire request");
                        let wire = WireRequest::accept(request, &Limits::default()).expect("accepted wire request");
                        let view = MetaView::of(&wire, TargetKind::Object)
                            .expect("object view")
                            .with_rustfs_response_layout();
                        let encoded = rustfs_gateway::dto::CompleteMultipartUpload::encode(response.clone(), &view, 200)
                            .expect("completed output encodes");
                        assert_eq!(encoded.status.as_u16(), 200);
                        assert_eq!(encoded.headers.get(SSEC_ALGORITHM_HEADER).and_then(|v| v.to_str().ok()), Some("AES256"));
                        assert!(
                            encoded
                                .headers
                                .get(SSEC_KEY_MD5_HEADER)
                                .is_some_and(|v| v.as_bytes() == customer_md5.as_bytes())
                        );
                        let rustfs_gateway::ResponseBody::Complete(body) = encoded.body else {
                            panic!("completion must encode a complete XML document");
                        };
                        let xml = std::str::from_utf8(&body).expect("UTF-8 completion XML");
                        assert!(xml.contains(&format!(
                            "<ChecksumSHA256>{}</ChecksumSHA256>",
                            response.checksum_sha256.as_deref().expect("completed checksum")
                        )));
                    }
                    let etag = response.e_tag.expect("completed encrypted object ETag");
                    let version_id = response.version_id.expect("completed object version");
                    assert_ne!(version_id, "null");
                    assert_multipart_etag_listings(&bucket, key, &etag, &version_id).await;
                    let head = crate::app::test_seams::head_object_gateway(
                        &DefaultObjectUsecase::from_global(),
                        owned_envelope(Method::HEAD),
                        HeadObjectInput {
                            bucket: BucketName::new(bucket.clone()).expect("test bucket name"),
                            key: ObjectKey::new(key).expect("test object key"),
                            version_id: Some(version_id.clone()),
                            sse_customer_algorithm: Some("AES256".to_owned()),
                            sse_customer_key: Some(SseCustomerKey::new(customer_key.to_string())),
                            sse_customer_key_md5: Some(customer_md5.to_string()),
                            ..Default::default()
                        },
                    )
                    .await
                    .expect("authorized HEAD of completed encrypted version")
                    .output;
                    let head_etag = head.etag.expect("completed version has an ETag");
                    assert_eq!(head_etag.opaque, etag.opaque_tag());
                    assert_eq!(head_etag.weak, etag.is_weak());
                    assert_eq!(head.dto.version_id, Some(version_id));
                } else {
                    assert_eq!(
                        result
                            .expect_err("keyless checksum completion must fail before disclosure")
                            .code(),
                        &S3ErrorCode::InvalidRequest
                    );
                }
            }
        });
    }

    async fn assert_multipart_etag_listings(bucket: &str, key: &str, etag: &rustfs_gateway_types::ETag, version_id: &str) {
        use rustfs_gateway::{Limits, MetaView, OperationCodec, ResponseBody, TargetKind, WireRequest, dto};

        fn assert_xml_etag<O: OperationCodec>(output: O::Output, target: &str, etag: &ETag) {
            let request = http::Request::get(target)
                .header("host", "localhost")
                .body(())
                .expect("listing request");
            let wire = WireRequest::accept(request, &Limits::default()).expect("accepted listing");
            let view = MetaView::of(&wire, TargetKind::Bucket)
                .expect("bucket view")
                .with_rustfs_response_layout();
            let encoded = O::encode(output, &view, 200).expect("encode listing");
            let ResponseBody::Complete(bytes) = encoded.body else { panic!("expected listing XML") };
            let xml = std::str::from_utf8(&bytes).expect("listing XML is UTF-8");
            assert!(
                xml.contains(&format!("<ETag>\"{}\"</ETag>", etag.opaque_tag())),
                "listing must include the completed ETag: {xml}"
            );
        }

        let usecase = crate::app::bucket_usecase::DefaultBucketUsecase::from_global();
        // Listings carry neither the SSE-C key nor a per-object decryption request.
        let name = BucketName::new(bucket).expect("test bucket");
        let versions = usecase
            .execute_list_object_versions(
                owned_envelope(Method::GET),
                dto::ListObjectVersionsInput {
                    bucket: name.clone(),
                    prefix: Some(key.to_owned()),
                    ..Default::default()
                },
            )
            .await
            .expect("keyless version listing");
        assert_eq!(versions.versions.len(), 1, "completion replay must preserve a single version");
        assert_eq!(versions.versions[0].key.as_str(), key);
        assert_eq!(versions.versions[0].version_id.as_str(), version_id);
        assert_eq!(versions.versions[0].e_tag.as_ref(), Some(etag));
        assert_xml_etag::<dto::ListObjectVersions>(versions, &format!("/{bucket}?versions"), etag);

        let v1 = usecase
            .execute_list_objects(
                owned_envelope(Method::GET),
                dto::ListObjectsInput {
                    bucket: name.clone(),
                    prefix: Some(key.to_owned()),
                    ..Default::default()
                },
            )
            .await
            .expect("keyless V1 listing");
        let v2 = crate::app::test_seams::list_objects_v2_owned(
            &usecase,
            owned_envelope(Method::GET),
            dto::ListObjectsV2Input {
                bucket: name,
                prefix: Some(key.to_owned()),
                ..Default::default()
            },
        )
        .await
        .expect("keyless V2 listing");
        for contents in [&v1.contents, &v2.contents] {
            assert_eq!(contents.len(), 1);
            assert_eq!(contents[0].key.as_str(), key);
            assert_eq!(contents[0].e_tag.as_ref(), Some(etag));
        }
        assert_xml_etag::<dto::ListObjects>(v1, &format!("/{bucket}"), etag);
        assert_xml_etag::<dto::ListObjectsV2>(v2, &format!("/{bucket}?list-type=2"), etag);
    }

    #[test]
    #[serial_test::serial]
    fn kms_multipart_completion_and_replay_preserve_etag_in_versioned_listings() {
        crate::app::gating_test_env::run_large_stack_test("kms-multipart-listing-etag", || async {
            use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};
            use rustfs_gateway_types::dto as gateway_dto;
            use rustfs_kms::types::{CreateKeyRequest, KeyUsage};

            let ambient = crate::app::gating_test_env::shared_gating_ambient().await;
            let store = ambient.object_store();
            let key_dir = tempfile::TempDir::new().expect("local KMS key directory");
            let manager = ambient.kms().handle();
            manager
                .reconfigure(rustfs_kms::KmsConfig::local(key_dir.path().to_path_buf()).with_insecure_development_defaults())
                .await
                .expect("configure local KMS");
            let kms_key = manager
                .get_encryption_service()
                .await
                .expect("local KMS encryption service")
                .create_key(CreateKeyRequest {
                    key_name: Some("multipart-listing-key".to_string()),
                    key_usage: KeyUsage::EncryptDecrypt,
                    description: None,
                    policy: None,
                    tags: HashMap::new(),
                    origin: None,
                })
                .await
                .expect("create multipart KMS key");
            let bucket = format!("kms-mpu-etag-{}", Uuid::new_v4().simple());
            store
                .make_bucket(
                    &bucket,
                    &MakeBucketOptions {
                        versioning_enabled: true,
                        lock_enabled: true,
                        ..Default::default()
                    },
                )
                .await
                .expect("create versioned Object Lock bucket");
            let key = "kms-encrypted";
            let enc_cfg = gateway_dto::ServerSideEncryptionConfiguration {
                rules: vec![gateway_dto::ServerSideEncryptionRule {
                    apply_server_side_encryption_by_default: Some(gateway_dto::ServerSideEncryptionByDefault {
                        sse_algorithm: gateway_dto::SseAlgorithm::AWS_KMS,
                        kms_master_key_id: Some(kms_key.key_id.clone()),
                    }),
                    ..Default::default()
                }],
            };
            let xml =
                rustfs_gateway_types::persistence::serialize_bucket_encryption_dto(&enc_cfg).expect("encode bucket SSE-KMS");
            let prepared = rustfs_gateway_types::persistence::parse_bucket_encryption(&xml).expect("parse bucket SSE-KMS");
            crate::app::bucket_usecase::DefaultBucketUsecase::from_global()
                .execute_put_bucket_encryption(owned_envelope(Method::PUT), &bucket, Ok(prepared))
                .await
                .expect("configure bucket-default SSE-KMS");
            let usecase = DefaultMultipartUsecase::from_global();
            // Metadata, tagging, storage class, request SSE, and object lock stay absent.
            let create = super::super::CreateMultipartUploadFields {
                bucket: bucket.clone(),
                key: key.to_owned(),
                metadata: None,
                tagging: None,
                storage_class: None,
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
            let created = usecase
                .execute_create_multipart_upload(owned_envelope(Method::POST), create, None)
                .await
                .expect("create KMS multipart upload");
            let upload_id = created.upload_id;
            assert!(!upload_id.is_empty(), "KMS upload id");
            // Checksums, request SSE, content MD5, and trailers stay absent.
            let input = super::super::UploadPartWriteInput {
                target: super::super::UploadPartTarget::Legacy {
                    bucket: bucket.clone(),
                    key: key.to_owned(),
                    upload_id: upload_id.clone(),
                },
                part_number: 1,
                content_length: Some(3),
                body: Some(Body::from(Bytes::from_static(b"abc"))),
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
            let output = usecase
                .execute_upload_part_with_audit(owned_envelope(Method::PUT), input)
                .await
                .expect("upload encrypted KMS part");
            for _ in 0..2 {
                let complete = completion_input(&bucket, key, &upload_id, vec![completion_part(1, output.e_tag.as_deref())]);
                let response = Box::pin(usecase.execute_complete_multipart_upload(owned_envelope(Method::POST), complete))
                    .await
                    .expect("complete and replay KMS multipart upload");
                let etag = response.e_tag.expect("KMS completed ETag");
                let version_id = response.version_id.expect("KMS completed version");
                assert_ne!(version_id, "null");
                assert_multipart_etag_listings(&bucket, key, &etag, &version_id).await;
                let head = crate::app::test_seams::head_object_gateway(
                    &DefaultObjectUsecase::from_global(),
                    owned_envelope(Method::HEAD),
                    HeadObjectInput {
                        bucket: BucketName::new(bucket.clone()).expect("test bucket name"),
                        key: ObjectKey::new(key).expect("test object key"),
                        version_id: Some(version_id.clone()),
                        ..Default::default()
                    },
                )
                .await
                .expect("HEAD of completed KMS version")
                .output;
                let head_etag = head.etag.expect("completed version has an ETag");
                assert_eq!(head_etag.opaque, etag.opaque_tag());
                assert_eq!(head_etag.weak, etag.is_weak());
                assert_eq!(head.dto.version_id, Some(version_id));
                assert_eq!(head.dto.server_side_encryption.as_ref().map(|value| value.as_str()), Some("aws:kms"));
                assert_eq!(head.dto.ssekms_key_id.as_deref(), Some(kms_key.key_id.as_str()));
            }
            manager.stop().await.expect("stop local KMS");
        });
    }

    #[test]
    #[serial_test::serial]
    fn conditional_multipart_upload_if_none_match_returns_precondition_failed_when_object_exists() {
        crate::app::gating_test_env::run_large_stack_test(
            "conditional-mpu-if-none-match",
            conditional_multipart_upload_if_none_match_returns_precondition_failed_when_object_exists_inner,
        );
    }

    async fn conditional_multipart_upload_if_none_match_returns_precondition_failed_when_object_exists_inner() {
        use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};
        use crate::app::storage_api::test::contract::object::ObjectOperations as _;

        let (store, bucket) =
            crate::app::gating_test_env::durable_quota_test_bucket("conditional-mpu-if-none-match", 16_384).await;
        let object = "conditional-object";
        let usecase = DefaultMultipartUsecase::from_global();
        let initial_body = b"initial multipart body";

        let create_input = |bucket: &str| super::super::CreateMultipartUploadFields {
            bucket: bucket.to_owned(),
            key: object.to_owned(),
            metadata: None,
            tagging: None,
            storage_class: None,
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
        // Same If-None-Match header the s3s create request carried. Credentials, region, and service stay absent.
        let first_created = usecase
            .execute_create_multipart_upload(
                completion_with_header(http::header::IF_NONE_MATCH, HeaderValue::from_static("*")),
                create_input(&bucket),
                None,
            )
            .await
            .expect("initial conditional create multipart upload should succeed");
        let first_upload_id = first_created.upload_id;
        assert!(!first_upload_id.is_empty(), "create response should contain upload id");

        let mut reader = PutObjReader::from_vec(initial_body.to_vec());
        let first_part = store
            .put_object_part(&bucket, object, &first_upload_id, 1, &mut reader, &ObjectOptions::default())
            .await
            .expect("initial multipart part should be staged");
        let mut input = completion_input(&bucket, object, &first_upload_id, vec![completion_part(1, first_part.etag.as_deref())]);
        input.if_none_match = Some("*".to_owned());
        usecase
            .execute_complete_multipart_upload(
                completion_with_header(http::header::IF_NONE_MATCH, HeaderValue::from_static("*")),
                input,
            )
            .await
            .expect("initial conditional complete multipart upload should succeed");

        let committed_info = store
            .get_object_info(&bucket, object, &ObjectOptions::default())
            .await
            .expect("committed object info should be readable");
        let committed_etag = committed_info.etag.clone().expect("committed object should have an ETag");
        assert_eq!(committed_info.size, initial_body.len() as i64);

        let create_err = match usecase
            .execute_create_multipart_upload(
                completion_with_header(http::header::IF_NONE_MATCH, HeaderValue::from_static("*")),
                create_input(&bucket),
                None,
            )
            .await
        {
            Err(error) => error,
            Ok(_) => panic!("create multipart upload with If-None-Match: * on existing key must fail"),
        };
        assert_eq!(create_err.code(), &S3ErrorCode::PreconditionFailed);

        let second_created = usecase
            .execute_create_multipart_upload(owned_envelope(Method::POST), create_input(&bucket), None)
            .await
            .expect("unconditional create multipart upload should succeed");
        let second_upload_id = second_created.upload_id;
        assert!(!second_upload_id.is_empty(), "second create response should contain upload id");
        let mut second_reader = PutObjReader::from_vec(b"replacement multipart body".to_vec());
        let second_part = store
            .put_object_part(&bucket, object, &second_upload_id, 1, &mut second_reader, &ObjectOptions::default())
            .await
            .expect("second multipart part should be staged");
        let second_completion =
            || completion_input(&bucket, object, &second_upload_id, vec![completion_part(1, second_part.etag.as_deref())]);

        // DTO-only If-None-Match: * exercises the early precheck in execute_complete_multipart_upload.
        let mut input = second_completion();
        input.if_none_match = Some("*".to_owned());
        let rejected = Box::pin(usecase.execute_complete_multipart_upload(owned_envelope(Method::POST), input)).await;
        let dto_complete_err = rejected.expect_err("DTO-only If-None-Match: * on existing key must fail");
        assert_eq!(dto_complete_err.code(), &S3ErrorCode::PreconditionFailed);

        for condition in [format!("W/\"{committed_etag}\""), "\"different-etag\"".to_owned()] {
            let mut input = second_completion();
            input.if_match = Some(condition);
            let rejected = Box::pin(usecase.execute_complete_multipart_upload(owned_envelope(Method::POST), input)).await;
            let err = rejected.expect_err("weak or nonmatching If-Match must reject the overwrite");
            assert_eq!(err.code(), &S3ErrorCode::PreconditionFailed);
        }

        // Write requests reject ETag-valued If-None-Match before checking object state.
        let mut input = second_completion();
        input.if_none_match = Some(format!("W/\"{committed_etag}\""));
        let rejected = Box::pin(usecase.execute_complete_multipart_upload(owned_envelope(Method::POST), input)).await;
        let weak_complete_err = rejected.expect_err("weak If-None-Match ETag must be rejected as unsupported");
        assert_eq!(weak_complete_err.code(), &S3ErrorCode::NotImplemented);

        let mut input = second_completion();
        input.if_none_match = Some("*".to_owned());
        let complete_err = usecase
            .execute_complete_multipart_upload(
                completion_with_header(http::header::IF_NONE_MATCH, HeaderValue::from_static("*")),
                input,
            )
            .await
            .expect_err("complete multipart upload with If-None-Match: * on existing key must fail");
        assert_eq!(complete_err.code(), &S3ErrorCode::PreconditionFailed);

        let after_info = store
            .get_object_info(&bucket, object, &ObjectOptions::default())
            .await
            .expect("original object must remain readable after rejected conditional completions");
        assert_eq!(after_info.etag.as_deref(), Some(committed_etag.as_str()));
        assert_eq!(after_info.size, initial_body.len() as i64);

        // Two-pool regression: when Pool 0 holds an incomplete multipart upload and Pool 1
        // holds the committed object, conditional new_multipart_upload and complete_multipart_upload
        // must still reject If-None-Match: * with PreconditionFailed.
        let (_multi_temp_dir, _pool_paths, multi_store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
        let multi_bucket = format!("multi-pool-cond-mpu-{}", Uuid::new_v4().simple());
        multi_store
            .make_bucket(&multi_bucket, &MakeBucketOptions::default())
            .await
            .expect("create multi-pool test bucket");
        let multi_object = "cross-pool-conditional-object";
        let staged_pool_0 = multi_store.pools[0]
            .new_multipart_upload(&multi_bucket, multi_object, &ObjectOptions::default())
            .await
            .expect("stage incomplete upload in pool 0");
        let mut pool0_part_reader = PutObjReader::from_vec(b"pool-0-staged-part".to_vec());
        let pool0_part = multi_store.pools[0]
            .put_object_part(
                &multi_bucket,
                multi_object,
                &staged_pool_0.upload_id,
                1,
                &mut pool0_part_reader,
                &ObjectOptions::default(),
            )
            .await
            .expect("write staged part in pool 0");
        let mut pool1_reader = PutObjReader::from_vec(b"pool-1-committed-object".to_vec());
        multi_store.pools[1]
            .put_object(&multi_bucket, multi_object, &mut pool1_reader, &ObjectOptions::default())
            .await
            .expect("commit object in pool 1");

        let multi_cond_opts = ObjectOptions {
            http_preconditions: Some(HTTPPreconditions {
                if_none_match: Some("*".to_string()),
                ..Default::default()
            }),
            ..Default::default()
        };
        let multi_create_err = multi_store
            .new_multipart_upload(&multi_bucket, multi_object, &multi_cond_opts)
            .await
            .expect_err("multi-pool new_multipart_upload with If-None-Match: * must fail when object is in pool 1");
        assert_eq!(multi_create_err, StorageError::PreconditionFailed);

        let multi_complete_err = Arc::clone(&multi_store)
            .complete_multipart_upload(
                &multi_bucket,
                multi_object,
                &staged_pool_0.upload_id,
                vec![CompletePart {
                    part_num: 1,
                    etag: pool0_part.etag,
                    ..Default::default()
                }],
                &multi_cond_opts,
            )
            .await
            .expect_err("multi-pool complete_multipart_upload with If-None-Match: * must fail when object is in pool 1");
        assert_eq!(multi_complete_err, StorageError::PreconditionFailed);
        metadata_sys::init_bucket_metadata_sys(Arc::clone(&store), Vec::new()).await;

        // Delete-marker regression: when the current version in a versioned bucket is a delete
        // marker, If-Match must fail with NoSuchKey while If-None-Match: * succeeds.
        let versioned_bucket = format!("versioned-cond-mpu-{}", Uuid::new_v4().simple());
        store
            .make_bucket(
                &versioned_bucket,
                &MakeBucketOptions {
                    versioning_enabled: true,
                    ..Default::default()
                },
            )
            .await
            .expect("create versioned bucket");
        let mut v_reader = PutObjReader::from_vec(b"v1-body".to_vec());
        store
            .put_object(
                &versioned_bucket,
                object,
                &mut v_reader,
                &ObjectOptions {
                    versioned: true,
                    ..Default::default()
                },
            )
            .await
            .expect("write initial versioned object");
        let marker = store
            .delete_object(
                &versioned_bucket,
                object,
                ObjectOptions {
                    versioned: true,
                    ..Default::default()
                },
            )
            .await
            .expect("delete versioned object to create delete marker");
        assert!(marker.delete_marker);

        let dm_created = usecase
            .execute_create_multipart_upload(
                completion_with_header(http::header::IF_NONE_MATCH, HeaderValue::from_static("*")),
                create_input(&versioned_bucket),
                None,
            )
            .await
            .expect("If-None-Match: * create must succeed past a delete marker");
        let dm_upload_id = dm_created.upload_id;
        assert!(!dm_upload_id.is_empty(), "upload id");
        let mut dm_part_reader = PutObjReader::from_vec(b"after-delete-marker".to_vec());
        let dm_part = store
            .put_object_part(
                &versioned_bucket,
                object,
                &dm_upload_id,
                1,
                &mut dm_part_reader,
                &ObjectOptions::default(),
            )
            .await
            .expect("stage part past delete marker");
        let marker_completion = || {
            completion_input(
                &versioned_bucket,
                object,
                &dm_upload_id,
                vec![completion_part(1, dm_part.etag.as_deref())],
            )
        };
        let mut input = marker_completion();
        input.if_match = Some("*".to_owned());
        let dm_if_match_err = usecase
            .execute_complete_multipart_upload(
                completion_with_header(http::header::IF_MATCH, HeaderValue::from_static("*")),
                input,
            )
            .await
            .expect_err("If-Match against a current delete marker must fail with NoSuchKey");
        assert_eq!(dm_if_match_err.code(), &S3ErrorCode::NoSuchKey);

        let mut input = marker_completion();
        input.if_none_match = Some("*".to_owned());
        usecase
            .execute_complete_multipart_upload(
                completion_with_header(http::header::IF_NONE_MATCH, HeaderValue::from_static("*")),
                input,
            )
            .await
            .expect("If-None-Match: * completion must succeed past a delete marker");
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn concurrent_completions_share_durable_bucket_quota_reservations() {
        let (store, bucket) = crate::app::gating_test_env::durable_quota_test_bucket("concurrent-complete-quota", 6000).await;

        let usecase = DefaultMultipartUsecase::from_global();
        let mut seed_reader = PutObjReader::from_vec(vec![0x70; 2000]);
        store
            .put_object(&bucket, "seed", &mut seed_reader, &ObjectOptions::default())
            .await
            .expect("seed committed quota usage");

        let mut inputs = Vec::new();
        for object in ["first", "second"] {
            let upload = store
                .new_multipart_upload(&bucket, object, &ObjectOptions::default())
                .await
                .expect("create concurrent multipart upload");
            let mut reader = PutObjReader::from_vec(vec![0x71; 3000]);
            let part = store
                .put_object_part(&bucket, object, &upload.upload_id, 1, &mut reader, &ObjectOptions::default())
                .await
                .expect("stage concurrent multipart part");
            inputs.push(completion_input(
                &bucket,
                object,
                &upload.upload_id,
                vec![completion_part(1, part.etag.as_deref())],
            ));
        }

        let first = Box::pin(usecase.execute_complete_multipart_upload(owned_envelope(Method::POST), inputs.remove(0)));
        let second = Box::pin(usecase.execute_complete_multipart_upload(owned_envelope(Method::POST), inputs.remove(0)));
        let (first, second) = tokio::join!(first, second);

        assert_eq!(usize::from(first.is_ok()) + usize::from(second.is_ok()), 1);
        let denied = first.err().or_else(|| second.err()).expect("one completion must be denied");
        assert_eq!(denied.code(), &S3ErrorCode::InvalidRequest);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn multipart_completion_commits_after_quota_fleet_proof_loss_before_rename() {
        use crate::app::storage_api::test::set_disk::{MultipartCommitBarrier, MultipartCommitPause};

        let (store, bucket) = crate::app::gating_test_env::durable_quota_test_bucket("rotated-proof-mpu-quota", 4096).await;
        let object = "object";
        let upload = store
            .new_multipart_upload(&bucket, object, &ObjectOptions::default())
            .await
            .expect("create multipart upload");
        let mut reader = PutObjReader::from_vec(vec![0x78; 4096]);
        let part = store
            .put_object_part(&bucket, object, &upload.upload_id, 1, &mut reader, &ObjectOptions::default())
            .await
            .expect("stage multipart part");
        let barrier = MultipartCommitBarrier::install(&bucket, object, MultipartCommitPause::BeforeQuotaRename);
        let complete_store = Arc::clone(&store);
        let complete_bucket = bucket.clone();
        let upload_id = upload.upload_id.clone();
        let complete = tokio::spawn(async move {
            complete_store
                .complete_multipart_upload(
                    &complete_bucket,
                    object,
                    &upload_id,
                    vec![CompletePart {
                        part_num: 1,
                        etag: part.etag,
                        ..Default::default()
                    }],
                    &ObjectOptions::default(),
                )
                .await
        });
        barrier.wait_until_paused().await;
        let _without_proof = crate::storage::storage_api::ecstore_notification::without_cross_pool_fence_fleet_proof_for_test();
        assert!(crate::storage::storage_api::ecstore_notification::acquire_cross_pool_fence_fleet_proof().is_none());
        barrier.release();

        complete
            .await
            .expect("completion task should not panic")
            .expect("fleet proof loss must not invalidate multipart quota reservation and disk fences");
        let stored = store
            .get_object_info(&bucket, object, &ObjectOptions::default())
            .await
            .expect("completed multipart object must remain readable after fleet proof loss");
        assert_eq!(stored.size, 4096);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn data_movement_multipart_completion_has_zero_quota_growth() {
        let (store, bucket) = crate::app::gating_test_env::durable_quota_test_bucket("data-movement-mpu-quota", 0).await;
        let object = "object";
        let mut movement_opts = ObjectOptions {
            data_movement: true,
            ..Default::default()
        };
        let upload = store
            .new_multipart_upload(&bucket, object, &movement_opts)
            .await
            .expect("create data-movement multipart upload");
        let mut reader = PutObjReader::from_vec(vec![0x7a; 4096]);
        let part = store
            .put_object_part(&bucket, object, &upload.upload_id, 1, &mut reader, &movement_opts)
            .await
            .expect("stage data-movement multipart part");
        movement_opts.preserve_etag = Some("movement-etag".to_string());
        let completed = store
            .complete_multipart_upload(
                &bucket,
                object,
                &upload.upload_id,
                vec![CompletePart {
                    part_num: 1,
                    etag: part.etag,
                    ..Default::default()
                }],
                &movement_opts,
            )
            .await
            .expect("moving an already-accounted multipart object between pools must have zero quota growth");
        assert_eq!(completed.size, 4096);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn cancelled_multipart_completion_emits_once_and_replay_does_not_emit() {
        use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};
        let store = crate::app::gating_test_env::shared_gating_ecstore().await;
        crate::app::runtime_sources::install_test_app_context(Arc::clone(&store)).await;
        let bucket = format!("mpu-owned-event-{}", Uuid::new_v4());
        let object = "object";
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("bucket");
        let upload = store
            .new_multipart_upload(&bucket, object, &ObjectOptions::default())
            .await
            .expect("upload");
        let mut reader = PutObjReader::from_vec(b"part".to_vec());
        let part = store
            .put_object_part(&bucket, object, &upload.upload_id, 1, &mut reader, &ObjectOptions::default())
            .await
            .expect("part");
        let request = || {
            let mut envelope = owned_envelope(Method::POST);
            *envelope.uri_mut() = format!("/{bucket}/{object}").parse().expect("complete URI");
            let input = completion_input(&bucket, object, &upload.upload_id, vec![completion_part(1, part.etag.as_deref())]);
            (envelope, input)
        };
        let probe = crate::app::storage_api::multipart_usecase::helper::MutationCompletionProbe::install(&bucket);
        let (entered, resume) = probe.pause_after_commit();
        let (envelope, input) = request();
        let completion = tokio::spawn(async move {
            DefaultMultipartUsecase::from_global()
                .execute_complete_multipart_upload(envelope, input)
                .await
        });
        tokio::time::timeout(std::time::Duration::from_secs(10), entered.wait())
            .await
            .expect("committed MPU");
        completion.abort();
        assert!(completion.await.expect_err("cancel waiter").is_cancelled());
        resume.wait().await;
        probe.wait_for(1, 1).await;
        assert_eq!(
            store
                .get_object_info(&bucket, object, &ObjectOptions::default())
                .await
                .expect("committed object")
                .size,
            4
        );
        let (envelope, input) = request();
        DefaultMultipartUsecase::from_global()
            .execute_complete_multipart_upload(envelope, input)
            .await
            .expect("idempotent replay");
        let audits = probe.audits.lock().expect("audits");
        assert_eq!(audits.len(), 2);
        assert!(audits.iter().all(|entry| entry.api.status.as_deref() == Some("success")));
        let events = probe.events.lock().expect("events");
        assert_eq!(events.len(), 1, "replay must not emit another creation event");
        assert_eq!(events[0].event_name, EventName::ObjectCreatedCompleteMultipartUpload);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn rejected_empty_parts_preserve_existing_object_and_staging() {
        use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};

        let store = crate::app::gating_test_env::shared_gating_ecstore().await;
        crate::app::runtime_sources::install_test_app_context(Arc::clone(&store)).await;

        let bucket = format!("empty-complete-{}", Uuid::new_v4());
        let object = "existing-object";
        let existing_payload = b"existing object must survive";
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("create multipart regression bucket");

        let mut existing_reader = PutObjReader::from_vec(existing_payload.to_vec());
        let existing_info = store
            .put_object(&bucket, object, &mut existing_reader, &ObjectOptions::default())
            .await
            .expect("write existing object");

        let upload = store
            .new_multipart_upload(&bucket, object, &ObjectOptions::default())
            .await
            .expect("create multipart staging upload");
        let mut part_reader = PutObjReader::from_vec(b"staged part".to_vec());
        let staged_part = store
            .put_object_part(&bucket, object, &upload.upload_id, 1, &mut part_reader, &ObjectOptions::default())
            .await
            .expect("write staged multipart part");

        let usecase = DefaultMultipartUsecase::from_global();
        let input = completion_input(&bucket, object, &upload.upload_id, vec![]);
        let rejected = Box::pin(usecase.execute_complete_multipart_upload(owned_envelope(Method::POST), input)).await;
        let err = rejected.expect_err("empty parts list must be rejected");
        assert_eq!(err.code(), &S3ErrorCode::MalformedXML);

        let current_info = store
            .get_object_info(&bucket, object, &ObjectOptions::default())
            .await
            .expect("existing object should remain readable");
        assert_eq!(current_info.size, existing_info.size);
        assert_eq!(current_info.etag, existing_info.etag);

        let staged = store
            .list_object_parts(&bucket, object, &upload.upload_id, None, 1000, &ObjectOptions::default())
            .await
            .expect("multipart staging should remain available");
        assert_eq!(staged.parts.len(), 1);
        assert_eq!(staged.parts[0].part_num, 1);
        assert_eq!(staged.parts[0].etag, staged_part.etag);

        let staged_etag = staged_part.etag.expect("staged part should have an ETag");
        let input = completion_input(&bucket, object, &upload.upload_id, vec![completion_part(1, Some(&staged_etag))]);
        let usecase = DefaultMultipartUsecase::from_global();
        let completed = Box::pin(usecase.execute_complete_multipart_upload(owned_envelope(Method::POST), input)).await;
        let completed = completed.expect("staged part should remain completable after empty request rejection");
        assert!(completed.e_tag.is_some());
        let completed_info = store
            .get_object_info(
                completed
                    .bucket
                    .as_ref()
                    .expect("complete response should include bucket")
                    .as_str(),
                object,
                &ObjectOptions::default(),
            )
            .await
            .expect("completed object should be readable");
        assert_eq!(completed_info.size, b"staged part".len() as i64);
    }

    #[tokio::test]
    async fn execute_complete_multipart_upload_rejects_duplicate_part_numbers() {
        let input = completion_input("bucket", "object", "upload-id", vec![completion_part(1, None), completion_part(1, None)]);
        let err = Box::pin(make_usecase().execute_complete_multipart_upload(owned_envelope(Method::POST), input))
            .await
            .expect_err("request rejected");
        assert_eq!(err.code(), &S3ErrorCode::InvalidPartOrder);
        assert_eq!(
            err.message(),
            Some("The list of parts was not in ascending order. Parts must be ordered by part number.")
        );
    }

    #[tokio::test]
    async fn execute_complete_multipart_upload_rejects_out_of_order_parts() {
        let input = completion_input("bucket", "object", "upload-id", vec![completion_part(2, None), completion_part(1, None)]);
        let err = Box::pin(make_usecase().execute_complete_multipart_upload(owned_envelope(Method::POST), input))
            .await
            .expect_err("request rejected");
        assert_eq!(err.code(), &S3ErrorCode::InvalidPartOrder);
        assert_eq!(
            err.message(),
            Some("The list of parts was not in ascending order. Parts must be ordered by part number.")
        );
    }

    #[test]
    fn validate_complete_multipart_parts_matches_aws_part_number_bounds() {
        let result: rustfs_s3_types::S3Result<()> = validate_complete_multipart_parts(&[CompletePart {
            part_num: MAX_MULTIPART_PART_NUMBER as usize,
            ..Default::default()
        }]);
        result.expect("part number 10000 must remain valid");

        let err = validate_complete_multipart_parts(&[CompletePart {
            part_num: 0,
            ..Default::default()
        }])
        .expect_err("part number zero must be rejected");
        assert_eq!(err.code(), &S3ErrorCode::InvalidArgument);
        assert_eq!(err.message(), Some("PartNumber must be >= 1"));

        let err = validate_complete_multipart_parts(&[CompletePart {
            part_num: MAX_MULTIPART_PART_NUMBER as usize + 1,
            ..Default::default()
        }])
        .expect_err("a part above the upload range must be rejected");
        assert_eq!(err.code(), &S3ErrorCode::InvalidPart);
        assert_eq!(
            err.message(),
            Some(
                "One or more of the specified parts could not be found.  The part may not have been uploaded, or the specified entity tag may not match the part's entity tag."
            )
        );
    }

    #[test]
    fn complete_multipart_requires_declared_part_checksums() {
        let metadata =
            |algorithm: &str| HashMap::from([(rustfs_rio::RUSTFS_MULTIPART_CHECKSUM.to_string(), algorithm.to_string())]);
        let complete_crc32 = CompletePart {
            part_num: 1,
            checksum_crc32: Some("AAAAAA==".to_string()),
            ..Default::default()
        };
        validate_complete_multipart_part_checksums(&[complete_crc32], &metadata("CRC32"))
            .expect("a declared CRC32 checksum satisfies completion");

        let missing_part = [
            CompletePart {
                part_num: 1,
                checksum_crc32: Some("AAAAAA==".to_string()),
                ..Default::default()
            },
            CompletePart {
                part_num: 2,
                ..Default::default()
            },
        ];
        let err = validate_complete_multipart_part_checksums(&missing_part, &metadata("CRC32"))
            .expect_err("missing CRC32 part checksum must be rejected");
        assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);
        assert_eq!(
            err.message(),
            Some(
                "The upload was created using a crc32 checksum. The complete request must include the checksum for each part. It was missing for part 2 in the request."
            )
        );

        let missing_sha256 = [CompletePart {
            part_num: 1,
            checksum_crc32: Some("AAAAAA==".to_string()),
            ..Default::default()
        }];
        let err = validate_complete_multipart_part_checksums(&missing_sha256, &metadata("SHA256"))
            .expect_err("wrong-algorithm part checksum does not satisfy completion");
        assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);
        assert_eq!(
            err.message(),
            Some(
                "The upload was created using a sha256 checksum. The complete request must include the checksum for each part. It was missing for part 1 in the request."
            )
        );

        validate_complete_multipart_part_checksums(&missing_sha256, &HashMap::new())
            .expect("an upload without a declared checksum needs none");

        let full_object = |algorithm: &str| {
            HashMap::from([
                (rustfs_rio::RUSTFS_MULTIPART_CHECKSUM.to_string(), algorithm.to_string()),
                (rustfs_rio::RUSTFS_MULTIPART_CHECKSUM_TYPE.to_string(), "FULL_OBJECT".to_string()),
            ])
        };
        validate_complete_multipart_part_checksums(&missing_part, &full_object("CRC32"))
            .expect("FULL_OBJECT CRC32 uploads do not require per-part completion checksums");
        validate_complete_multipart_part_checksums(&missing_sha256, &full_object("CRC32C"))
            .expect("FULL_OBJECT CRC32C uploads do not require per-part completion checksums");
        validate_complete_multipart_part_checksums(
            &missing_part,
            &HashMap::from([(rustfs_rio::RUSTFS_MULTIPART_CHECKSUM.to_string(), "CRC64NVME".to_string())]),
        )
        .expect("CRC64NVME uploads are full-object and do not require per-part completion checksums");
    }

    #[tokio::test]
    async fn execute_complete_multipart_upload_rejects_object_lock_headers() {
        for (header_name, header_value) in [
            (AMZ_OBJECT_LOCK_MODE_LOWER, "GOVERNANCE"),
            (AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE_LOWER, "2030-01-01T00:00:00Z"),
            (AMZ_OBJECT_LOCK_LEGAL_HOLD_LOWER, "ON"),
            ("x-amz-bypass-governance-retention", "true"),
        ] {
            // Same facts `RequestEnvelope::from_s3s` copies. Credentials, region, and service stay absent.
            let envelope = completion_with_header(header_name, HeaderValue::from_str(header_value).unwrap());
            let input = completion_input("bucket", "object", "upload-id", vec![completion_part(1, None)]);
            let err = Box::pin(make_usecase().execute_complete_multipart_upload(envelope, input))
                .await
                .unwrap_err();
            assert_eq!(err.code(), &S3ErrorCode::InvalidRequest, "header {header_name} should be rejected");
        }
    }

    #[test]
    #[serial_test::serial]
    fn completion_absent_binding_refusal_order_baseline() {
        crate::app::gating_test_env::run_large_stack_test(
            "completion-absent-binding-refusal-order",
            completion_absent_binding_refusal_order_baseline_inner,
        );
    }

    async fn completion_absent_binding_refusal_order_baseline_inner() {
        use crate::app::storage_api::test::bucket::quota::BucketQuota;
        use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};

        let store = crate::app::gating_test_env::shared_gating_ecstore().await;
        crate::app::runtime_sources::install_test_app_context(Arc::clone(&store)).await;
        for (shape, raw_id) in [("absent", None), ("dot", Some("a/../b")), ("absolute", Some("/upload"))] {
            for (label, full_quota, locked) in [
                ("absent-quota", true, false),
                ("absent", false, false),
                ("absent-lock", false, true),
                ("absent-quota-lock", true, true),
            ] {
                let bucket = format!("{shape}-{label}-{}", Uuid::new_v4().simple());
                let key = "object";
                store
                    .make_bucket(&bucket, &MakeBucketOptions::default())
                    .await
                    .expect("create bucket");
                let upload = store
                    .new_multipart_upload(&bucket, key, &ObjectOptions::default())
                    .await
                    .expect("mint upload");
                store
                    .abort_multipart_upload(&bucket, key, &upload.upload_id, &ObjectOptions::default())
                    .await
                    .expect("abort upload");
                assert!(
                    store
                        .lookup_multipart_completion_binding(&bucket, key, &upload.upload_id, &ObjectOptions::default())
                        .await
                        .expect("observe binding")
                        .is_none()
                );
                if locked {
                    metadata_sys::update(
                        &bucket,
                        crate::app::storage_api::test::bucket::metadata::OBJECT_LOCK_CONFIG,
                        b"<ObjectLockConfiguration><ObjectLockEnabled>Enabled</ObjectLockEnabled></ObjectLockConfiguration>"
                            .to_vec(),
                    )
                    .await
                    .expect("configure object lock");
                    let mut opts = ObjectOptions::default();
                    opts.user_defined
                        .insert(AMZ_OBJECT_LOCK_LEGAL_HOLD_LOWER.to_owned(), "ON".to_owned());
                    let mut reader = PutObjReader::from_vec(b"existing".to_vec());
                    store
                        .clone()
                        .put_object(&bucket, key, &mut reader, &opts)
                        .await
                        .expect("write held object");
                }
                crate::app::storage_api::test::data_usage::seed_bucket_usage_memory_for_test(&bucket, 2).await;
                if full_quota {
                    let metadata = DefaultMultipartUsecase::from_global()
                        .bucket_metadata_sys()
                        .expect("metadata context");
                    QuotaChecker::new(metadata)
                        .set_quota_config(
                            &bucket,
                            BucketQuota {
                                quota: Some(1),
                                ..Default::default()
                            },
                        )
                        .await
                        .expect("set legacy quota");
                }
                let probe = crate::app::storage_api::multipart_usecase::helper::MutationCompletionProbe::install(&bucket);
                let request_id = raw_id.unwrap_or(&upload.upload_id).to_owned();
                let usecase = DefaultMultipartUsecase::from_global();
                let input = completion_input(&bucket, key, &request_id, vec![completion_part(1, Some("part"))]);
                let rejected = Box::pin(usecase.execute_complete_multipart_upload(owned_envelope(Method::POST), input)).await;
                let error = rejected.expect_err("absent upload cannot complete");
                assert_eq!(probe.audits.lock().expect("audits").len(), 0, "{shape}/{label}");
                assert_eq!(probe.events.lock().expect("events").len(), 0, "{shape}/{label}");
                let (code, status, message, storage_cause) = if raw_id.is_some() {
                    (
                        S3ErrorCode::NoSuchUpload,
                        404,
                        "The specified multipart upload does not exist. The upload ID might be invalid, or the multipart upload might have been aborted or completed.",
                        false,
                    )
                } else if full_quota {
                    (
                        S3ErrorCode::InvalidRequest,
                        400,
                        "Bucket quota exceeded. Current usage: 2 bytes, limit: 1 bytes",
                        true,
                    )
                } else if locked {
                    (
                        S3ErrorCode::AccessDenied,
                        403,
                        "Object has a legal hold and cannot be overwritten. Remove the legal hold first.",
                        false,
                    )
                } else {
                    (
                        S3ErrorCode::NoSuchUpload,
                        404,
                        "The specified multipart upload does not exist. The upload ID may be invalid, or the upload may have been aborted or completed.",
                        true,
                    )
                };
                assert_eq!(error.source().is_some(), storage_cause, "{shape}/{label}");
                assert_eq!(error.code(), &code, "{shape}/{label}");
                assert_eq!(error.status_code().map(|status| status.as_u16()), Some(status), "{label}");
                assert_eq!(error.message(), Some(message), "{label}");
                assert_eq!(
                    error
                        .source()
                        .is_some_and(|cause| cause.downcast_ref::<StorageError>().is_some()),
                    storage_cause,
                    "{label}"
                );
                let quota_cause = error
                    .source()
                    .and_then(|cause| cause.downcast_ref::<StorageError>())
                    .and_then(|cause| match cause {
                        StorageError::QuotaExceeded { current, limit } => Some((*current, *limit)),
                        _ => None,
                    });
                assert_eq!(quota_cause, (raw_id.is_none() && full_quota).then_some((2, 1)), "{shape}/{label}");
            }
        }
    }
    #[tokio::test]
    #[serial_test::serial]
    async fn live_completion_checks_recorded_checksum_type_before_parts() {
        use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};
        let store = crate::app::gating_test_env::shared_gating_ecstore().await;
        crate::app::runtime_sources::install_test_app_context(Arc::clone(&store)).await;
        let bucket = format!("complete-type-{}", Uuid::new_v4().simple());
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("bucket");
        let mut opts = ObjectOptions::default();
        opts.user_defined
            .insert(rustfs_rio::RUSTFS_MULTIPART_CHECKSUM_TYPE.to_owned(), "COMPOSITE".to_owned());
        let upload = store
            .new_multipart_upload(&bucket, "object", &opts)
            .await
            .expect("active upload");
        let binding = store
            .lookup_multipart_completion_binding(&bucket, "object", &upload.upload_id, &opts)
            .await
            .expect("binding lookup")
            .expect("active binding");
        assert!(binding.active_info().is_some());
        let input = completion_input(&bucket, "object", &upload.upload_id, vec![completion_part(1, Some("not-uploaded"))]);
        let envelope = completion_with_header(AMZ_CHECKSUM_TYPE, HeaderValue::from_static("FULL_OBJECT"));
        let error = Box::pin(DefaultMultipartUsecase::from_global().execute_complete_multipart_upload(envelope, input))
            .await
            .expect_err("recorded checksum type is checked first");
        assert_eq!(error.code(), &S3ErrorCode::InvalidRequest);
        assert_eq!(
            error.message(),
            Some(
                "The upload was created with checksum type COMPOSITE. The complete request must use the same checksum type, got FULL_OBJECT."
            )
        );
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn complete_multipart_upload_maps_checksum_mismatch_to_bad_digest_issue_9272() {
        use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};
        use crate::app::storage_api::test::contract::object::ObjectOperations as _;

        let store = crate::app::gating_test_env::shared_gating_ecstore().await;
        crate::app::runtime_sources::install_test_app_context(Arc::clone(&store)).await;
        let bucket = format!("complete-checksum-9272-{}", Uuid::new_v4().simple());
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("bucket");

        let usecase = DefaultMultipartUsecase::from_global();
        let key = "object-9272";
        // Metadata, tagging, storage class, request SSE, and object lock stay absent.
        let create = super::super::CreateMultipartUploadFields {
            bucket: bucket.clone(),
            key: key.to_owned(),
            metadata: None,
            tagging: None,
            storage_class: None,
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
        let upload_id = usecase
            .execute_create_multipart_upload(
                completion_with_header("x-amz-checksum-algorithm", HeaderValue::from_static("SHA256")),
                create,
                None,
            )
            .await
            .expect("create sha256 multipart upload")
            .upload_id;

        let part1_bytes = vec![b'a'; 5 * 1024 * 1024];
        let part2_bytes = b"part-two".to_vec();
        let whole_bytes: Vec<u8> = part1_bytes.iter().chain(part2_bytes.iter()).copied().collect();
        let whole_sha256 = rustfs_rio::Checksum::new_from_data(rustfs_rio::ChecksumType::SHA256, &whole_bytes)
            .expect("whole sha256")
            .encoded;

        let mut combined_part_digests = Vec::new();
        let mut completed_parts = Vec::new();
        for (part_number, bytes) in [(1_i32, part1_bytes), (2_i32, part2_bytes)] {
            let part_checksum =
                rustfs_rio::Checksum::new_from_data(rustfs_rio::ChecksumType::SHA256, &bytes).expect("part sha256");
            combined_part_digests.extend_from_slice(&part_checksum.raw);

            let len = i64::try_from(bytes.len()).expect("part length fits i64");
            // Content MD5, non-SHA256 checksums, request SSE, and trailers stay absent.
            let part_input = super::super::UploadPartWriteInput {
                target: super::super::UploadPartTarget::Legacy {
                    bucket: bucket.clone(),
                    key: key.to_owned(),
                    upload_id: upload_id.clone(),
                },
                part_number,
                content_length: Some(len),
                body: Some(Body::from(Bytes::from(bytes))),
                trailing_headers: None,
                frame_trailers: None,
                content_md5: None,
                checksum_algorithm: Some("SHA256".to_owned()),
                checksum_crc32: None,
                checksum_crc32c: None,
                checksum_crc64nvme: None,
                checksum_sha1: None,
                checksum_sha256: Some(part_checksum.encoded.clone()),
                sse_customer_algorithm: None,
                sse_customer_key: None,
                sse_customer_key_md5: None,
            };

            let uploaded = usecase
                .execute_upload_part_with_audit(put_part_checksum_envelope(&part_checksum.encoded), part_input)
                .await
                .expect("upload part");
            let mut part = completion_part(part_number, uploaded.e_tag.as_deref());
            part.checksum_sha256 = Some(part_checksum.encoded);
            completed_parts.push(part);
        }

        let composite_base = rustfs_rio::Checksum::new_from_data(rustfs_rio::ChecksumType::SHA256, &combined_part_digests)
            .expect("composite sha256");
        let composite_sha256 = format!("{}-2", composite_base.encoded);

        let input = || completion_input(&bucket, key, &upload_id, completed_parts.clone());
        let mismatch = completion_with_header(
            "x-amz-checksum-sha256",
            HeaderValue::from_str(&whole_sha256).expect("whole sha256 header"),
        );
        let error = usecase
            .execute_complete_multipart_upload(mismatch, input())
            .await
            .expect_err("mismatched completion checksum must fail");
        assert_eq!(error.code(), &S3ErrorCode::BadDigest);
        assert_eq!(error.status_code(), Some(StatusCode::BAD_REQUEST));
        assert_eq!(error.message(), Some("The Content-Md5 you specified did not match what we received."));
        let info_err = store
            .get_object_info(&bucket, key, &ObjectOptions::default())
            .await
            .expect_err("object must not exist after rejected completion");
        assert!(is_err_object_not_found(&info_err), "unexpected lookup error: {info_err:?}");

        let retry = completion_with_header(
            "x-amz-checksum-sha256",
            HeaderValue::from_str(&composite_sha256).expect("composite sha256 header"),
        );
        let output = usecase
            .execute_complete_multipart_upload(retry, input())
            .await
            .expect("matching composite checksum should complete");
        assert_eq!(output.checksum_sha256.as_deref(), Some(composite_sha256.as_str()));

        for digest in [whole_sha256, format!("{}-1", composite_base.encoded)] {
            let replay =
                completion_with_header("x-amz-checksum-sha256", HeaderValue::from_str(&digest).expect("replay checksum"));
            let error = usecase
                .execute_complete_multipart_upload(replay, input())
                .await
                .expect_err("wrong digest or part count");
            assert_eq!(error.code(), &S3ErrorCode::BadDigest);
        }
        let replay = completion_with_header(
            "x-amz-checksum-sha256",
            HeaderValue::from_str(&composite_sha256).expect("matching replay checksum"),
        );
        let replayed = usecase
            .execute_complete_multipart_upload(replay, input())
            .await
            .expect("matching replay");
        assert_eq!(replayed.e_tag, output.e_tag);
    }

    #[test]
    #[serial_test::serial]
    fn conditional_complete_multipart_replays_idempotently_and_validates_parts_before_preconditions() {
        crate::app::gating_test_env::run_large_stack_test("conditional-mpu-replay-and-parts", || async {
            let (store, bucket) = crate::app::gating_test_env::durable_quota_test_bucket("cond-mpu-replay", 16_384).await;
            let key = "conditional-replay-key";
            let usecase = DefaultMultipartUsecase::from_global();

            let created = usecase
                .execute_create_multipart_upload(
                    completion_with_header(http::header::IF_NONE_MATCH, HeaderValue::from_static("*")),
                    super::super::CreateMultipartUploadFields {
                        bucket: bucket.clone(),
                        key: key.to_owned(),
                        metadata: None,
                        tagging: None,
                        storage_class: None,
                        server_side_encryption: None,
                        sse_customer_algorithm: None,
                        sse_customer_key: None,
                        sse_customer_key_md5: None,
                        ssekms_key_id: None,
                        bucket_key_enabled: None,
                        object_lock_legal_hold_status: None,
                        object_lock_mode: None,
                        object_lock_retain_until_date: None,
                    },
                    None,
                )
                .await
                .expect("create conditional upload");
            let upload_id = created.upload_id;
            let mut reader = PutObjReader::from_vec(b"idempotent-body".to_vec());
            let part1 = store
                .put_object_part(&bucket, key, &upload_id, 1, &mut reader, &ObjectOptions::default())
                .await
                .expect("stage part 1");

            let make_input = || {
                let mut input = completion_input(&bucket, key, &upload_id, vec![completion_part(1, part1.etag.as_deref())]);
                input.if_none_match = Some("*".to_owned());
                input
            };

            let first = usecase
                .execute_complete_multipart_upload(
                    completion_with_header(http::header::IF_NONE_MATCH, HeaderValue::from_static("*")),
                    make_input(),
                )
                .await
                .expect("first conditional complete must succeed");

            // Invalid part list must be rejected before If-None-Match: * precondition check.
            let mut bad_parts = completion_input(
                &bucket,
                key,
                &upload_id,
                vec![
                    completion_part(2, part1.etag.as_deref()),
                    completion_part(1, part1.etag.as_deref()),
                ],
            );
            bad_parts.if_none_match = Some("*".to_owned());
            let bad_err = usecase
                .execute_complete_multipart_upload(
                    completion_with_header(http::header::IF_NONE_MATCH, HeaderValue::from_static("*")),
                    bad_parts,
                )
                .await
                .expect_err("unordered parts must fail with InvalidPartOrder before 412");
            assert_eq!(bad_err.code(), &S3ErrorCode::InvalidPartOrder);

            // Idempotent retry of the same completed upload with If-None-Match: * must succeed with replay.
            let replayed = usecase
                .execute_complete_multipart_upload(
                    completion_with_header(http::header::IF_NONE_MATCH, HeaderValue::from_static("*")),
                    make_input(),
                )
                .await
                .expect("idempotent retry of completed conditional upload must replay instead of 412");
            assert_eq!(replayed.e_tag, first.e_tag);
        });
    }
}
