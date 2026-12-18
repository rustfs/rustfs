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

//! GetPart: reads one part of an active or completed multipart upload.

use super::*;
use crate::app::Answered;
use crate::app::RequestEnvelope;
use crate::app::dto_values;
use crate::app::object_usecase::{response_storage_class_name, s3_response_version_id};
use crate::app::storage_api::multipart_usecase::contract::multipart::{MultipartInfo, MultipartOwner};
use crate::app::storage_api::multipart_usecase::sse::{classify_sse_read_response, managed_read_encryption_resolver};
use crate::app::storage_api::multipart_usecase::storage_class::effective_class;
use crate::app::storage_api::multipart_usecase::{
    ActiveMultipartPart, CompletedMultipartObject, GetObjectReader, authorize_get_part_active, authorize_get_part_version,
    validate_bucket_exists, validate_object_key, validate_sse_headers_for_read, validate_ssec_for_read,
};
use bytes::Bytes;
use futures::{FutureExt as _, future::BoxFuture};
use http::{HeaderMap, HeaderValue, StatusCode};
use rustfs_gateway_stream::{ByteStream, PayloadCaps, PayloadRead, PayloadStream, StreamError, TrailingHeaders};
use rustfs_gateway_types::dto as gateway_dto;
use rustfs_gateway_types::{ByteRange, RangeParse, RangeSpec, RecordedUpload, resolve_upload_async};
use rustfs_s3_types::{S3Error, S3ErrorCode, S3Result, s3_error};
use rustfs_utils::http::headers::{SSEC_ALGORITHM_HEADER, SSEC_KEY_MD5_HEADER};
use rustfs_utils::http::project_ssec_transport_headers;
use std::collections::HashMap;
use std::pin::Pin;
use std::task::{Context, Poll};

fn no_such_upload() -> S3Error {
    S3Error::with_message(
        S3ErrorCode::NoSuchUpload,
        "The specified upload does not exist. The upload ID may be invalid, or the upload may have been aborted or deleted.",
    )
}

fn no_such_part() -> S3Error {
    let mut error = S3Error::with_message(S3ErrorCode::Custom("NoSuchPart".into()), "The specified part does not exist.");
    error.set_status_code(StatusCode::NOT_FOUND);
    error
}

fn invalid_range() -> S3Error {
    S3Error::with_message(S3ErrorCode::InvalidRange, "The requested range is not satisfiable")
}

fn internal_part_error() -> S3Error {
    S3Error::with_message(S3ErrorCode::InternalError, "Stored multipart part metadata is inconsistent")
}

pub(super) fn map_active_part_error(error: StorageError) -> S3Error {
    match error {
        StorageError::PartMissingOrCorrupt => ApiError::from(error).into(),
        StorageError::FileNotFound | StorageError::ObjectNotFound(_, _) => no_such_part(),
        error => map_get_object_reader_error(error).into(),
    }
}

/// Normalizes a version id from upload metadata to the selector the policy
/// tag lookup parses: the S3 `"null"` spelling selects the stored nil UUID.
fn storage_version_selector(version_id: Option<&str>) -> Option<String> {
    version_id.map(|version_id| {
        if version_id.eq_ignore_ascii_case("null") {
            Uuid::nil().to_string()
        } else {
            version_id.to_owned()
        }
    })
}

fn invalid_part_number() -> S3Error {
    S3Error::with_message(
        S3ErrorCode::InvalidArgument,
        format!("Part number must be an integer between 1 and {MAX_MULTIPART_PART_NUMBER}, inclusive"),
    )
}

/// Converts the decoded wire range to the storage spec. Malformed or multi-range
/// headers are ignored, matching GetObject; unsatisfiable syntax such as a zero
/// suffix fails with `InvalidRange`.
fn request_range_spec(range: Option<&RangeSpec>) -> S3Result<Option<HTTPRangeSpec>> {
    let Some(range) = range else {
        return Ok(None);
    };
    let invalid = || invalid_range();
    Ok(match range.parsed() {
        RangeParse::One(ByteRange::FromTo { first, last }) => Some(HTTPRangeSpec {
            is_suffix_length: false,
            start: i64::try_from(first).map_err(|_| invalid())?,
            end: i64::try_from(last).map_err(|_| invalid())?,
        }),
        RangeParse::One(ByteRange::From { first }) => Some(HTTPRangeSpec {
            is_suffix_length: false,
            start: i64::try_from(first).map_err(|_| invalid())?,
            end: -1,
        }),
        RangeParse::One(ByteRange::Suffix { length: 0 }) => return Err(invalid()),
        RangeParse::One(ByteRange::Suffix { length }) => Some(HTTPRangeSpec {
            is_suffix_length: true,
            start: i64::try_from(length.min(i64::MAX as u64)).map_err(|_| invalid())?,
            end: -1,
        }),
        RangeParse::Absent | RangeParse::Ignore | RangeParse::MultiRange => None,
    })
}

/// Resolves a range against a part's logical size into the selected slice and
/// the `Content-Range` value the answer carries.
fn resolve_part_range(spec: Option<&HTTPRangeSpec>, part_size: i64) -> S3Result<(i64, Option<String>, i64, i64)> {
    if part_size < 0 {
        return Err(internal_part_error());
    }
    let Some(spec) = spec else {
        return Ok((part_size, None, 0, part_size));
    };
    let (offset, length) = spec.get_offset_length(part_size).map_err(|_| invalid_range())?;
    let offset = i64::try_from(offset).map_err(|_| internal_part_error())?;
    if length <= 0 {
        return Err(invalid_range());
    }
    let end = offset
        .checked_add(length)
        .and_then(|end| end.checked_sub(1))
        .ok_or_else(invalid_range)?;
    Ok((length, Some(format!("bytes {offset}-{end}/{part_size}")), offset, length))
}

fn part_logical_size(info: &StorageObjectInfo, part: &rustfs_filemeta::ObjectPartInfo) -> S3Result<i64> {
    let transformed = info.is_compressed() || info.is_encrypted();
    let logical = if transformed || part.actual_size > 0 {
        part.actual_size
    } else {
        i64::try_from(part.size).map_err(|_| internal_part_error())?
    };
    if logical < 0 {
        return Err(internal_part_error());
    }
    Ok(logical)
}

fn apply_part_checksums(output: &mut gateway_dto::GetPartOutput, checksums: Option<&HashMap<String, String>>) {
    let Some(checksums) = checksums else {
        return;
    };
    let value = |name: &str| checksums.get(name).filter(|value| !value.is_empty()).cloned();
    output.checksum_crc32 = value("CRC32");
    output.checksum_crc32c = value("CRC32C");
    output.checksum_crc64nvme = value("CRC64NVME");
    output.checksum_sha1 = value("SHA1");
    output.checksum_sha256 = value("SHA256");
    output.checksum_sha512 = value("SHA512");
    output.checksum_md5 = value("MD5");
    output.checksum_xxhash64 = value("XXHASH64");
    output.checksum_xxhash3 = value("XXHASH3");
    output.checksum_xxhash128 = value("XXHASH128");
}

const PART_STREAM_CHUNK: usize = 64 * 1024;

struct PartReaderPayload {
    reader: Box<dyn tokio::io::AsyncRead + Unpin + Send + Sync>,
    remaining: u64,
    ended: bool,
}

impl PayloadStream for PartReaderPayload {
    fn poll_read(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<PayloadRead, StreamError>> {
        let this = self.get_mut();
        if this.ended {
            return Poll::Ready(Err(StreamError::polled_after_eof()));
        }
        if this.remaining == 0 {
            let mut probe = [0_u8; 1];
            let mut read_buf = tokio::io::ReadBuf::new(&mut probe);
            return match Pin::new(&mut *this.reader).poll_read(cx, &mut read_buf) {
                Poll::Pending => Poll::Pending,
                Poll::Ready(Err(error)) => {
                    this.ended = true;
                    Poll::Ready(Err(StreamError::upstream(Box::new(error))))
                }
                Poll::Ready(Ok(())) if read_buf.filled().is_empty() => {
                    this.ended = true;
                    Poll::Ready(Ok(PayloadRead::Eof {
                        trailers: TrailingHeaders::empty(),
                    }))
                }
                Poll::Ready(Ok(())) => {
                    this.ended = true;
                    Poll::Ready(Err(StreamError::upstream(Box::new(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "part body is longer than its declared length",
                    )))))
                }
            };
        }
        let want = usize::try_from(this.remaining.min(PART_STREAM_CHUNK as u64)).unwrap_or(PART_STREAM_CHUNK);
        let mut buf = vec![0_u8; want];
        let mut read_buf = tokio::io::ReadBuf::new(&mut buf);
        match Pin::new(&mut *this.reader).poll_read(cx, &mut read_buf) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Err(error)) => {
                this.ended = true;
                Poll::Ready(Err(StreamError::upstream(Box::new(error))))
            }
            Poll::Ready(Ok(())) => {
                let filled = read_buf.filled().len();
                if filled == 0 {
                    this.ended = true;
                    Poll::Ready(Err(StreamError::upstream(Box::new(std::io::Error::new(
                        std::io::ErrorKind::UnexpectedEof,
                        "part body ended before its declared length",
                    )))))
                } else {
                    buf.truncate(filled);
                    this.remaining -= filled as u64;
                    Poll::Ready(Ok(PayloadRead::Chunk(Bytes::from(buf))))
                }
            }
        }
    }

    fn caps(&self) -> PayloadCaps {
        let mut caps = PayloadCaps::PUSH;
        caps.set(PayloadCaps::KNOWN_LENGTH, true);
        caps
    }

    fn len_hint(&self) -> Option<u64> {
        Some(self.remaining)
    }
}

fn part_body_stream(reader: GetObjectReader, expected_length: i64) -> S3Result<ByteStream> {
    if let Some(bytes) = reader.buffered_body {
        if i64::try_from(bytes.len()).ok() != Some(expected_length) {
            return Err(S3Error::with_message(
                S3ErrorCode::InternalError,
                "Stored part body length does not match its metadata",
            ));
        }
        return Ok(ByteStream::from_bytes(bytes));
    }
    let expected_length = u64::try_from(expected_length).map_err(|_| internal_part_error())?;
    let payload = PartReaderPayload {
        reader: reader.stream,
        remaining: expected_length,
        ended: false,
    };
    ByteStream::new(Box::pin(payload)).map_err(|_| s3_error!(InternalError, "Invalid multipart part body capabilities"))
}

struct PartAnswerParts {
    bucket: String,
    key: String,
    metadata: HashMap<String, String>,
    etag: Option<String>,
    checksums: Option<HashMap<String, String>>,
    storage_class: String,
    version_id: Option<String>,
    status: gateway_dto::MultipartUploadStatus,
    content_length: i64,
    content_range: Option<String>,
    checksum_requested: bool,
    body: ByteStream,
}

async fn build_part_answer(
    envelope: &RequestEnvelope,
    principal: Option<&SseKmsPrincipal>,
    parts: PartAnswerParts,
) -> S3Result<Answered<gateway_dto::GetPartOutput>> {
    let PartAnswerParts {
        bucket,
        key,
        metadata,
        etag,
        checksums,
        storage_class,
        version_id,
        status,
        content_length,
        content_range,
        checksum_requested,
        body,
    } = parts;

    validate_sse_headers_for_read(&metadata, envelope.headers())?;
    let (_, sse_customer_key, sse_customer_key_md5) = extract_ssec_params_from_headers(envelope.headers())?;
    let sse = classify_sse_read_response(DecryptionRequest {
        bucket: &bucket,
        key: &key,
        metadata: &metadata,
        sse_customer_key: sse_customer_key.as_ref(),
        sse_customer_key_md5: sse_customer_key_md5.as_ref(),
        principal,
    })
    .await?;
    let (managed_sse, sse_customer_algorithm, response_key_md5, ssekms_key_id) = match sse {
        Some(headers) => (
            headers
                .sse_customer_algorithm
                .is_none()
                .then_some(headers.server_side_encryption),
            headers.sse_customer_algorithm,
            headers.sse_customer_key_md5,
            headers.ssekms_key_id,
        ),
        None => (None, None, None, None),
    };

    let mut output = gateway_dto::GetPartOutput {
        body: Some(body),
        accept_ranges: Some("bytes".to_owned()),
        content_length: Some(content_length),
        e_tag: etag.as_deref().map(dto_values::stored_etag),
        multipart_upload_status: Some(status),
        version_id,
        content_range: content_range.clone(),
        server_side_encryption: managed_sse.map(gateway_dto::ServerSideEncryption::custom),
        ssekms_key_id,
        bucket_key_enabled: rustfs_sse::stored_bucket_key_enabled(&metadata),
        storage_class: Some(gateway_dto::StorageClass::custom(storage_class)),
        ..Default::default()
    };
    // Full-part responses carry checksums only when the caller opted in with
    // `x-amz-checksum-mode: ENABLED`; partial responses never do.
    if checksum_requested && content_range.is_none() {
        apply_part_checksums(&mut output, checksums.as_ref());
    }

    let mut answer = Answered::new(output);
    if envelope.headers().contains_key(http::header::ORIGIN)
        && let Some(cors) =
            crate::app::storage_api::object_usecase::head_cors_headers(&bucket, envelope.method(), envelope.headers()).await
    {
        answer.headers = cors;
    }
    if let Some(algorithm) = sse_customer_algorithm {
        answer.headers.insert(
            SSEC_ALGORITHM_HEADER,
            HeaderValue::from_str(&algorithm).map_err(|_| s3_error!(InternalError, "Invalid stored SSE-C algorithm header"))?,
        );
    }
    if let Some(key_md5) = response_key_md5 {
        answer.headers.insert(
            SSEC_KEY_MD5_HEADER,
            HeaderValue::from_str(&key_md5).map_err(|_| s3_error!(InternalError, "Invalid stored SSE-C key MD5 header"))?,
        );
    }
    if content_range.is_some() {
        answer.status = Some(StatusCode::PARTIAL_CONTENT);
    }
    Ok(answer)
}

enum GetPartUploadRecord {
    Active {
        owner: MultipartOwner,
        info: MultipartInfo,
    },
    Completed {
        bucket: String,
        key: String,
        object: Box<CompletedMultipartObject>,
    },
}

impl RecordedUpload for GetPartUploadRecord {
    fn bucket(&self) -> &str {
        match self {
            Self::Active { owner, .. } => &owner.bucket,
            Self::Completed { bucket, .. } => bucket,
        }
    }

    fn key(&self) -> &str {
        match self {
            Self::Active { owner, .. } => &owner.object,
            Self::Completed { key, .. } => key,
        }
    }
}

struct CompletedPartSelection {
    part_size: i64,
    part_start: i64,
    etag: String,
    checksums: Option<HashMap<String, String>>,
}

fn select_completed_part(info: &StorageObjectInfo, part_number: usize) -> S3Result<CompletedPartSelection> {
    let selected = info
        .parts
        .iter()
        .find(|part| part.number == part_number)
        .ok_or_else(no_such_part)?;
    let part_size = part_logical_size(info, selected)?;
    let mut part_start = 0_i64;
    for part in info.parts.iter().filter(|part| part.number < part_number) {
        let size = part_logical_size(info, part)?;
        part_start = part_start.checked_add(size).ok_or_else(internal_part_error)?;
    }
    let checksums = match selected.checksums.clone() {
        Some(checksums) => Some(checksums),
        None => {
            let (checksums, _) = info
                .decrypt_checksums(part_number, &HeaderMap::new())
                .map_err(ApiError::from)?;
            (!checksums.is_empty()).then_some(checksums)
        }
    };
    Ok(CompletedPartSelection {
        part_size,
        part_start,
        etag: selected.etag.clone(),
        checksums,
    })
}

impl DefaultMultipartUsecase {
    /// Reads a part of an active upload (`IN_PROGRESS`) or of the object version
    /// that a completed upload published (`COMPLETED`).
    pub(crate) fn execute_get_part<'a>(
        &'a self,
        mut envelope: RequestEnvelope,
        input: gateway_dto::GetPartInput,
    ) -> BoxFuture<'a, S3Result<Answered<gateway_dto::GetPartOutput>>> {
        async move {
            let bucket = input.bucket.as_str();
            let key = input.key.as_str();
            validate_object_key(key, "GET")?;
            let part_number = if (1..=MAX_MULTIPART_PART_NUMBER).contains(&input.part_number) {
                usize::try_from(input.part_number).map_err(|_| invalid_part_number())?
            } else {
                return Err(invalid_part_number());
            };
            let request_range = request_range_spec(input.range.as_ref())?;
            let checksum_requested = input.checksum_mode.as_ref().is_some_and(|mode| mode.as_str() == "ENABLED");

            let Some(store) = self.object_store() else {
                return Err(s3_error!(InternalError, "Not init"));
            };
            validate_bucket_exists(&store, bucket).await?;

            let mut opts = ObjectOptions::default();
            apply_bucket_generation_guard(&envelope, bucket, &mut opts)?;

            let lookup_store = &store;
            let lookup_opts = &opts;
            let (resolved, record) = resolve_upload_async(&input.upload_id, &input.bucket, &input.key, |id| async move {
                match lookup_store.lookup_multipart_part_binding(bucket, key, id, lookup_opts).await {
                    Ok((info, Some(owner))) => Ok(Some(GetPartUploadRecord::Active { owner, info })),
                    Ok((_, None)) | Err(StorageError::MalformedUploadID(..)) => Ok(None),
                    Err(StorageError::InvalidUploadID(..)) => {
                        lookup_completed_record(lookup_store, bucket, key, id, lookup_opts).await
                    }
                    Err(error) => Err(multipart_upload_api_error(error)),
                }
            })
            .await?
            .map_err(|_rejection| no_such_upload())?;
            let upload_id = resolved.id().to_owned();

            let principal = SseKmsPrincipal::from_request(&envelope);
            let store_headers = project_ssec_transport_headers(envelope.headers());

            let info = match record {
                GetPartUploadRecord::Active { info, .. } => info,
                GetPartUploadRecord::Completed { object, .. } => {
                    return self
                        .answer_completed_get_part(
                            &mut envelope,
                            &store,
                            bucket,
                            key,
                            part_number,
                            request_range.as_ref(),
                            principal.as_ref(),
                            store_headers,
                            checksum_requested,
                            *object,
                        )
                        .await;
                }
            };
            let active_version = storage_version_selector(info.version_id.as_deref());
            authorize_get_part_active(&mut envelope, bucket, key, active_version.as_deref()).await?;
            validate_sse_headers_for_read(&info.user_defined, envelope.headers())?;
            let (_, sse_customer_key, sse_customer_key_md5) = extract_ssec_params_from_headers(envelope.headers())?;
            validate_ssec_for_read(&info.user_defined, sse_customer_key.as_ref(), sse_customer_key_md5.as_ref())?;
            authorize_sse_kms_object_read(principal.as_ref(), &info.user_defined).await?;
            let mut active_opts = opts.clone();
            if let Some(principal) = principal.as_ref()
                && rustfs_sse::stored_bucket_key_enabled(&info.user_defined) == Some(true)
            {
                active_opts.read_encryption_resolver =
                    Some(managed_read_encryption_resolver(bucket.to_owned(), key.to_owned(), principal.clone()));
            }
            let active_result = store
                .get_active_multipart_part(
                    bucket,
                    key,
                    &upload_id,
                    part_number,
                    request_range.clone(),
                    &store_headers,
                    &active_opts,
                )
                .await;
            match active_result {
                Ok(Some(part)) => {
                    answer_active_part(
                        &envelope,
                        bucket,
                        key,
                        part,
                        request_range.as_ref(),
                        principal.as_ref(),
                        checksum_requested,
                    )
                    .await
                }
                Ok(None) => Err(no_such_part()),
                Err(StorageError::InvalidUploadID(..)) => {
                    let Some(object) = lookup_store
                        .lookup_completed_multipart_object(bucket, key, &upload_id, lookup_opts)
                        .await
                        .map_err(multipart_upload_api_error)?
                    else {
                        return Err(no_such_upload());
                    };
                    self.answer_completed_get_part(
                        &mut envelope,
                        &store,
                        bucket,
                        key,
                        part_number,
                        request_range.as_ref(),
                        principal.as_ref(),
                        store_headers,
                        checksum_requested,
                        object,
                    )
                    .await
                }
                Err(error) => Err(map_active_part_error(error)),
            }
        }
        .boxed()
    }

    #[allow(clippy::too_many_arguments)]
    async fn answer_completed_get_part(
        &self,
        envelope: &mut RequestEnvelope,
        store: &Arc<ECStore>,
        bucket: &str,
        key: &str,
        part_number: usize,
        request_range: Option<&HTTPRangeSpec>,
        principal: Option<&SseKmsPrincipal>,
        store_headers: HeaderMap,
        checksum_requested: bool,
        completed: CompletedMultipartObject,
    ) -> S3Result<Answered<gateway_dto::GetPartOutput>> {
        let info = completed.info;
        let version_selector = info.version_id.map(|version_id| version_id.to_string());
        authorize_get_part_version(envelope, bucket, key, version_selector.as_deref()).await?;
        validate_sse_headers_for_read(info.user_defined.as_ref(), envelope.headers())?;
        let (_, sse_customer_key, sse_customer_key_md5) = extract_ssec_params_from_headers(envelope.headers())?;
        validate_ssec_for_read(info.user_defined.as_ref(), sse_customer_key.as_ref(), sse_customer_key_md5.as_ref())?;
        authorize_sse_kms_object_read(principal, info.user_defined.as_ref()).await?;
        let selection = select_completed_part(&info, part_number)?;
        let (content_length, content_range, range_offset, range_length) = resolve_part_range(request_range, selection.part_size)?;

        let mut read_opts = get_opts(bucket, key, version_selector, None, envelope.headers())
            .await
            .map_err(ApiError::from)?;
        read_opts.http_preconditions = None;
        apply_bucket_generation_guard(envelope, bucket, &mut read_opts)?;

        let (metadata, response_version_id, storage_class, body) = if selection.part_size == 0 {
            let metadata = info.user_defined.as_ref().clone();
            let version_id = s3_response_version_id(info.version_id);
            let storage_class = response_storage_class_name(&info, &info.user_defined).unwrap_or_else(|| "STANDARD".to_owned());
            (metadata, version_id, storage_class, ByteStream::from_bytes(Bytes::new()))
        } else {
            let object_total = info.get_actual_size().map_err(|_| internal_part_error())?;
            let object_offset = selection
                .part_start
                .checked_add(range_offset)
                .ok_or_else(internal_part_error)?;
            let object_end = object_offset.checked_add(range_length).ok_or_else(internal_part_error)?;
            if object_end > object_total {
                return Err(internal_part_error());
            }
            let object_range = if object_offset == 0 && range_length == object_total {
                None
            } else {
                Some(HTTPRangeSpec {
                    is_suffix_length: false,
                    start: object_offset,
                    end: object_end - 1,
                })
            };

            let prepared = store
                .prepare_get_object_reader(bucket, key, object_range, HeaderMap::new(), &read_opts)
                .await
                .map_err(|error| {
                    if is_err_object_not_found(&error) || is_err_version_not_found(&error) {
                        no_such_upload()
                    } else {
                        map_get_object_reader_error(error).into()
                    }
                })?;
            let prepared_info = prepared.object_info();
            // The upload-id metadata is internal and stripped from ObjectInfo, so
            // the prepared snapshot must still name the version completion found.
            let normalized_version = |version: Option<Uuid>| version.unwrap_or_else(Uuid::nil);
            if normalized_version(prepared_info.version_id) != normalized_version(info.version_id)
                || prepared_info.data_dir != info.data_dir
                || prepared_info.etag != info.etag
            {
                return Err(no_such_upload());
            }
            let prepared_metadata = prepared_info.user_defined.as_ref().clone();
            validate_sse_headers_for_read(&prepared_metadata, envelope.headers())?;
            authorize_sse_kms_object_read(principal, &prepared_metadata).await?;
            let mut prepared = prepared;
            if let Some(principal) = principal
                && rustfs_sse::stored_bucket_key_enabled(&prepared_metadata) == Some(true)
            {
                prepared = prepared.with_encryption_resolver(managed_read_encryption_resolver(
                    bucket.to_owned(),
                    key.to_owned(),
                    principal.clone(),
                ));
            }
            let reader = match prepared.with_headers(store_headers).into_reader().await {
                Ok(reader) => reader,
                Err(error) if is_err_object_not_found(&error) || is_err_version_not_found(&error) => {
                    return Err(no_such_upload());
                }
                Err(error) => return Err(map_get_object_reader_error(error).into()),
            };
            let response_version_id = s3_response_version_id(reader.object_info.version_id);
            let storage_class = response_storage_class_name(&reader.object_info, &reader.object_info.user_defined)
                .unwrap_or_else(|| "STANDARD".to_owned());
            let body = part_body_stream(reader, content_length)?;
            (prepared_metadata, response_version_id, storage_class, body)
        };

        build_part_answer(
            envelope,
            principal,
            PartAnswerParts {
                bucket: bucket.to_owned(),
                key: key.to_owned(),
                metadata,
                etag: Some(selection.etag),
                checksums: selection.checksums,
                storage_class,
                version_id: response_version_id,
                status: gateway_dto::MultipartUploadStatus::COMPLETED,
                content_length,
                content_range,
                checksum_requested,
                body,
            },
        )
        .await
    }
}

fn completed_part_record(bucket: &str, key: &str, object: CompletedMultipartObject) -> GetPartUploadRecord {
    GetPartUploadRecord::Completed {
        bucket: bucket.to_owned(),
        key: key.to_owned(),
        object: Box::new(object),
    }
}

async fn lookup_completed_record(
    store: &ECStore,
    bucket: &str,
    key: &str,
    id: &str,
    opts: &ObjectOptions,
) -> S3Result<Option<GetPartUploadRecord>> {
    let completed = match store.lookup_completed_multipart_object(bucket, key, id, opts).await {
        Ok(completed) => completed,
        Err(StorageError::MalformedUploadID(_)) => None,
        Err(error) => return Err(multipart_upload_api_error(error)),
    };
    Ok(completed.map(|object| completed_part_record(bucket, key, object)))
}

async fn answer_active_part(
    envelope: &RequestEnvelope,
    bucket: &str,
    key: &str,
    part: ActiveMultipartPart,
    request_range: Option<&HTTPRangeSpec>,
    principal: Option<&SseKmsPrincipal>,
    checksum_requested: bool,
) -> S3Result<Answered<gateway_dto::GetPartOutput>> {
    let active: ActiveMultipartPart = part;
    let part_size = active.part.actual_size;
    let (content_length, content_range, _, _) = resolve_part_range(request_range, part_size)?;
    let storage_class = effective_class(active.user_defined.get(AMZ_STORAGE_CLASS).map(String::as_str), None).to_owned();
    let etag = active.part.etag.clone();
    let checksums = active.part.checksums.clone();
    let body = part_body_stream(active.reader, content_length)?;
    build_part_answer(
        envelope,
        principal,
        PartAnswerParts {
            bucket: bucket.to_owned(),
            key: key.to_owned(),
            metadata: active.user_defined,
            etag,
            checksums,
            storage_class,
            version_id: active.version_id,
            status: gateway_dto::MultipartUploadStatus::IN_PROGRESS,
            content_length,
            content_range,
            checksum_requested,
            body,
        },
    )
    .await
}
