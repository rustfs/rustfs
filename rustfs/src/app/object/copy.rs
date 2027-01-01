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

//! CopyObject path.

use super::copy_input::{CopyObjectWriteInput, CopyObjectWriteOutput};
use super::*;
use crate::app::RequestEnvelope;
use crate::app::storage_api::object_usecase::access::CopySourceObject;
use futures::FutureExt;
use rustfs_gateway_types::CopySourceValue;
use rustfs_s3_types::{S3Error, S3ErrorCode, S3Result, s3_error};
use rustfs_utils::path::fold_object_name_path_separators;
use tracing::Instrument;

use crate::auth::reject_presigned_put_max_content_length_for_other_operation;
use crate::error::ServerSideSourceReadError;

struct CopySourceReadStream<R> {
    inner: R,
    remaining: i64,
}

impl<R> CopySourceReadStream<R> {
    fn new(inner: R, expected_size: i64) -> Self {
        Self {
            inner,
            remaining: expected_size.max(0),
        }
    }
}

fn copy_source_read_stream<R>(inner: R, expected_size: i64) -> CopySourceReadStream<R> {
    CopySourceReadStream::new(inner, expected_size)
}

fn copy_source_read_error(source: std::io::Error) -> std::io::Error {
    let kind = source.kind();
    std::io::Error::new(kind, ServerSideSourceReadError::new("CopyObject", source))
}

fn copy_source_incomplete_body_error(remaining: i64) -> std::io::Error {
    copy_source_read_error(std::io::Error::new(
        std::io::ErrorKind::UnexpectedEof,
        rustfs_rio::IncompleteBody { remaining },
    ))
}

impl<R> AsyncRead for CopySourceReadStream<R>
where
    R: AsyncRead + Unpin,
{
    fn poll_read(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
        let this = self.get_mut();
        let before = buf.filled().len();
        match Pin::new(&mut this.inner).poll_read(cx, buf) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Err(err)) => Poll::Ready(Err(copy_source_read_error(err))),
            Poll::Ready(Ok(())) => {
                let read = buf.filled().len() - before;
                if read == 0 {
                    if this.remaining > 0 {
                        return Poll::Ready(Err(copy_source_incomplete_body_error(this.remaining)));
                    }
                    return Poll::Ready(Ok(()));
                }

                let read = match i64::try_from(read) {
                    Ok(read) => read,
                    Err(_) => {
                        return Poll::Ready(Err(copy_source_read_error(std::io::Error::other(
                            "copy source read count exceeds i64::MAX",
                        ))));
                    }
                };
                this.remaining = this.remaining.saturating_sub(read);
                Poll::Ready(Ok(()))
            }
        }
    }
}

fn copy_namespace_lock_error(bucket: &str, object: &str, mode: &'static str, err: rustfs_lock::LockError) -> StorageError {
    match err {
        rustfs_lock::LockError::QuorumNotReached { required, achieved } => StorageError::NamespaceLockQuorumUnavailable {
            mode,
            bucket: bucket.to_owned(),
            object: object.to_owned(),
            required,
            achieved,
        },
        other => StorageError::Lock(other),
    }
}

/// Object name the namespace lock of a copy endpoint is keyed by: the disk
/// identity of the stored name. On Windows that folds spellings
/// `path_join_buf` keeps apart (`a\b\` vs `a/b`), so a copy that is not a
/// same-object copy can still have its source read guard and destination
/// write lock on one lock, and must take the self-copy lock to not wait on
/// itself.
fn copy_namespace_lock_object(key: &str, backslash_is_separator: bool) -> String {
    fold_object_name_path_separators(&encode_dir_object(key), backslash_is_separator).into_owned()
}

fn acquire_self_copy_namespace_lock<'a, S>(
    store: &'a S,
    bucket: &'a str,
    object: &'a str,
) -> futures::future::BoxFuture<'a, S3Result<crate::app::storage_api::object_usecase::WriteCommitGuard>>
where
    S: NamespaceLocking<Error = EcstoreError, NamespaceLock = rustfs_lock::NamespaceLockWrapper> + Sync + ?Sized,
{
    async move {
        let object = encode_dir_object(object);
        let lock = store.new_ns_lock(bucket, &object).await.map_err(ApiError::from)?;
        crate::app::storage_api::object_usecase::WriteCommitGuard::acquire(&lock, get_lock_acquire_timeout())
            .await
            .map_err(|err| ApiError::from(copy_namespace_lock_error(bucket, &object, "write", err)).into())
    }
    .boxed()
}

#[inline(never)]
/// CopyObject copies a whole object: S3 refuses a range rather than ignore it.
/// A part of an object is copied with UploadPartCopy.
fn reject_copy_object_range(headers: &HeaderMap) -> S3Result<()> {
    if headers.contains_key(http::header::RANGE) {
        return Err(s3_error!(InvalidArgument, "RANGE is not supported in Copy!"));
    }
    if headers.contains_key("x-amz-copy-source-range") {
        return Err(s3_error!(InvalidArgument, "Illegal copy header"));
    }
    Ok(())
}

fn apply_hoisted_copy_headers(input: &mut CopyObjectWriteInput, headers: &HeaderMap) -> S3Result<()> {
    if input.server_side_encryption.is_none() {
        input.server_side_encryption = extract_server_side_encryption_from_headers(headers)?;
    }
    if input.ssekms_key_id.is_none() {
        input.ssekms_key_id = super::shared::optional_header_string(headers, "x-amz-server-side-encryption-aws-kms-key-id")?;
    }
    if input.bucket_key_enabled.is_none() {
        input.bucket_key_enabled = super::shared::optional_header_bool(headers, rustfs_sse::BUCKET_KEY_HEADER)?;
    }
    if input.metadata_directive.is_none() {
        input.metadata_directive = super::shared::optional_header_string(headers, "x-amz-metadata-directive")?;
    }
    if input.tagging.is_none() {
        input.tagging = super::shared::optional_header_string(headers, "x-amz-tagging")?;
    }
    if input.tagging_directive.is_none() {
        input.tagging_directive = super::shared::optional_header_string(headers, "x-amz-tagging-directive")?;
    }
    input.copy_source_if_match =
        CopySourceCondition::with_header(input.copy_source_if_match.take(), headers, "x-amz-copy-source-if-match")?;
    input.copy_source_if_none_match =
        CopySourceCondition::with_header(input.copy_source_if_none_match.take(), headers, "x-amz-copy-source-if-none-match")?;
    input.copy_source_dates.merge_headers(headers)?;
    if input.website_redirect_location.is_none() {
        input.website_redirect_location = super::shared::optional_header_string(headers, "x-amz-website-redirect-location")?;
    }
    if input.storage_class.is_none() {
        input.storage_class = super::shared::optional_header_string(headers, "x-amz-storage-class")?;
    }
    if input.object_lock_legal_hold_status.is_none() {
        input.object_lock_legal_hold_status = super::shared::optional_header_string(headers, AMZ_OBJECT_LOCK_LEGAL_HOLD_LOWER)?;
    }
    if input.object_lock_mode.is_none() {
        input.object_lock_mode = super::shared::optional_header_string(headers, AMZ_OBJECT_LOCK_MODE_LOWER)?;
    }
    if input.object_lock_retain_until_date.is_none() {
        input.object_lock_retain_until_date = super::shared::optional_object_lock_retain_until_from_headers(headers)?;
    }
    if input.checksum_algorithm.is_none() {
        input.checksum_algorithm = match super::shared::optional_header_string(headers, "x-amz-checksum-algorithm")? {
            Some(value) => Some(value),
            None => super::shared::optional_header_string(headers, "x-amz-sdk-checksum-algorithm")?,
        };
    }
    Ok(())
}

struct CopySourceOpenParams<'a> {
    store: &'a Arc<ECStore>,
    src_bucket: &'a str,
    src_key: &'a str,
    requested_src_version_id: Option<&'a str>,
    src_get_opts: &'a ObjectOptions,
    src_headers: HeaderMap,
    replacement_tags: Option<String>,
    copy_source_if_match: Option<&'a super::copy_input::CopySourceCondition>,
    copy_source_if_none_match: Option<&'a super::copy_input::CopySourceCondition>,
    copy_source_dates: &'a super::copy_input::CopySourceDates,
    copy_principal: Option<&'a SseKmsPrincipal>,
}

type BoxedFuture<'a, T> = Pin<Box<dyn std::future::Future<Output = T> + Send + 'a>>;
type OpenedCopySource = (GetObjectReader, tokio_util::sync::DropGuard, String);

#[inline(never)]
fn make_boxed_future<'a, Fut, T>(make: impl FnOnce() -> Fut) -> BoxedFuture<'a, T>
where
    Fut: std::future::Future<Output = T> + Send + 'a,
{
    Box::pin(make())
}

#[inline(never)]
fn open_copy_source<'a>(
    envelope: &'a mut RequestEnvelope,
    params: CopySourceOpenParams<'a>,
) -> BoxedFuture<'a, S3Result<OpenedCopySource>> {
    async move {
        let CopySourceOpenParams {
            store,
            src_bucket,
            src_key,
            requested_src_version_id,
            src_get_opts,
            src_headers,
            replacement_tags,
            copy_source_if_match,
            copy_source_if_none_match,
            copy_source_dates,
            copy_principal,
        } = params;

        let prepared_source =
            make_boxed_future(|| store.prepare_get_object_reader(src_bucket, src_key, None, src_headers, src_get_opts))
                .await
                .map_err(map_get_object_reader_error)?;

        let effective_tags = {
            let prepared_info = prepared_source.object_info();
            if prepared_info.delete_marker {
                let error = if src_get_opts.version_id.is_none() {
                    StorageError::ObjectNotFound(src_bucket.to_owned(), src_key.to_owned())
                } else {
                    StorageError::MethodNotAllowed
                };
                return Err(map_get_object_reader_error(error).into());
            }

            let copies_tags = replacement_tags.is_none();
            let effective_tags = replacement_tags.unwrap_or_else(|| (*prepared_info.user_tags).clone());
            make_boxed_future(|| {
                crate::app::storage_api::object_usecase::access::authorize_copy_object_tags(
                    envelope,
                    CopySourceObject {
                        bucket: src_bucket,
                        key: src_key,
                        version_id: requested_src_version_id,
                    },
                    copies_tags,
                    &prepared_info.user_tags,
                    &effective_tags,
                )
            })
            .await?;

            // A copy reads the source plaintext, so it needs the source key's decrypt permission
            // before opening the source reader (which resolves/unwraps the DEK inside ecstore
            // without a request principal). Matching UploadPartCopy and SelectObjectContent, run
            // this against the prepared metadata snapshot before `into_reader_for_copy`.
            make_boxed_future(|| authorize_sse_kms_object_read(copy_principal, &prepared_info.user_defined)).await?;

            // Compare the same ETag that HEAD returned, after authorizing the source key.
            let response_etag = if copy_source_if_match.is_some() || copy_source_if_none_match.is_some() {
                make_boxed_future(|| {
                    crate::storage::sse::read_response_etag(
                        src_bucket,
                        src_key,
                        &prepared_info.user_defined,
                        prepared_info.etag.as_deref(),
                    )
                })
                .await
            } else {
                None
            };
            if !copy_source_dates.permits_copy(
                copy_source_if_match,
                copy_source_if_none_match,
                response_etag.as_deref().or(prepared_info.etag.as_deref()),
                prepared_info.mod_time,
            ) {
                return Err(s3_error!(PreconditionFailed));
            }
            effective_tags
        };

        let prepared_source = crate::storage::sse::bind_bucket_key_reader(prepared_source, copy_principal);
        let (gr, source_cancellation_guard) = open_prepared_copy_reader(move || prepared_source.into_reader_for_copy()).await?;
        Ok((gr, source_cancellation_guard, effective_tags))
    }
    .boxed()
}

type CopyReader = (GetObjectReader, tokio_util::sync::DropGuard);

/// Open the source on a fresh task so the deep EC reader does not share the
/// request's polling stack. Dropping the request also cancels a pending open.
pub(crate) fn open_prepared_copy_reader<F>(make: impl FnOnce() -> F) -> BoxedFuture<'static, S3Result<CopyReader>>
where
    F: std::future::Future<Output = Result<CopyReader, StorageError>> + Send + 'static,
{
    let handle = spawn_traced_join(make_boxed_future(make));
    async move {
        let reader = tokio_util::task::AbortOnDropHandle::new(handle)
            .await
            .map_err(|err| S3Error::with_message(S3ErrorCode::InternalError, format!("copy source reader task failed: {err}")))?
            .map_err(map_get_object_reader_error)?;
        Ok(reader)
    }
    .boxed()
}

impl DefaultObjectUsecase {
    pub(crate) fn execute_copy_object_owned(
        &self,
        envelope: RequestEnvelope,
        input: CopyObjectWriteInput,
    ) -> impl std::future::Future<Output = S3Result<CopyObjectWriteOutput>> + Send + Unpin + '_ {
        Box::pin(
            futures::future::lazy(move |_| {
                self.execute_copy_object_body_boxed(envelope, input)
                    .instrument(tracing::debug_span!("execute_copy_object"))
            })
            .flatten(),
        )
    }

    // Construct the large business future outside its caller's polling frame.
    #[inline(never)]
    fn execute_copy_object_body_boxed(
        &self,
        envelope: RequestEnvelope,
        input: CopyObjectWriteInput,
    ) -> futures::future::BoxFuture<'_, S3Result<CopyObjectWriteOutput>> {
        self.execute_copy_object_body(envelope, input, None)
            .map(|result| result.map(|(output, _)| output))
            .boxed()
    }

    /// The transfer receipt needs the generation actually published by the copy.
    pub(crate) fn execute_transfer_copy(
        &self,
        envelope: RequestEnvelope,
        input: CopyObjectWriteInput,
    ) -> futures::future::BoxFuture<'_, S3Result<(CopyObjectWriteOutput, Option<Uuid>)>> {
        self.execute_copy_object_body(envelope, input, None)
    }

    #[cfg(feature = "ftps")]
    pub(crate) async fn execute_rename_object(
        &self,
        copy: RequestEnvelope,
        input: CopyObjectWriteInput,
        delete: RequestEnvelope,
    ) -> S3Result<()> {
        let Some(CopySourceValue::Bucket {
            bucket,
            key,
            version_id: None,
        }) = &input.copy_source
        else {
            return Err(s3_error!(InvalidRequest, "Rename requires a current source object"));
        };
        let (bucket, key) = (bucket.clone(), key.clone());
        let mut observed = None;
        self.execute_copy_object_body(copy, input, Some(&mut observed)).await?;
        let source = observed.ok_or_else(|| s3_error!(PreconditionFailed))?;
        // Release the copy's source reader and bucket fences before acquiring
        // delete locks. The snapshot is revalidated under the write lock.
        let owner = self.clone();
        rustfs_io_metrics::record_s3_op(rustfs_s3_ops::S3Operation::DeleteObject);
        run_owned_mutation(async move {
            owner
                .execute_delete_object_owned(delete, bucket, key, None, Some(source))
                .await
        })
        .await?;
        Ok(())
    }

    #[inline(never)]
    fn execute_copy_object_body<'a>(
        &'a self,
        mut envelope: RequestEnvelope,
        mut input: CopyObjectWriteInput,
        rename_source: Option<&'a mut Option<RenameSource>>,
    ) -> futures::future::BoxFuture<'a, S3Result<(CopyObjectWriteOutput, Option<Uuid>)>> {
        async move {
        reject_presigned_put_max_content_length_for_other_operation(
            envelope.headers(),
            envelope.uri().query(),
            envelope.verified_presigned().is_some(),
        )?;
        reject_non_wildcard_write_if_none_match(input.specific_if_none_match, envelope.headers())?;
        reject_copy_object_range(envelope.headers())?;
        apply_hoisted_copy_headers(&mut input, envelope.headers())?;
        let mut helper =
            OperationHelper::from_view(&envelope.audit_view(), EventName::ObjectCreatedCopy, S3Operation::CopyObject);
        let CopyObjectWriteInput {
            copy_source,
            bucket,
            key,
            version_id: dest_version_id,
            server_side_encryption: requested_sse,
            ssekms_key_id: requested_kms_key_id,
            bucket_key_enabled,
            sse_customer_algorithm,
            sse_customer_key,
            sse_customer_key_md5,
            copy_source_sse_customer_algorithm,
            copy_source_sse_customer_key,
            copy_source_sse_customer_key_md5,
            metadata_directive,
            metadata,
            tagging,
            tagging_directive,
            copy_source_if_match,
            copy_source_if_none_match,
            copy_source_dates,
            cache_control,
            content_disposition,
            content_encoding,
            content_language,
            content_type,
            expires,
            website_redirect_location,
            object_lock_legal_hold_status,
            object_lock_mode,
            object_lock_retain_until_date,
            storage_class,
            checksum_algorithm,
            ..
        } = input;
        let requested_checksum_type = checksum_algorithm
            .as_ref()
            .map(|algorithm| rustfs_rio::ChecksumType::from_string(algorithm.as_str()));
        if requested_checksum_type.is_some_and(|checksum_type| !checksum_type.is_set()) {
            return Err(s3_error!(InvalidArgument, "Unsupported checksum algorithm"));
        }
        let Some(CopySourceValue::Bucket {
            bucket: src_bucket,
            key: src_key,
            version_id: requested_src_version_id,
        }) = copy_source
        else {
            return Err(s3_error!(NotImplemented));
        };

        // Normalize the copy-source version id like GET/HEAD do: trim, treat "null" as the
        // nil UUID, and reject malformed ids up front (issue #4238).
        let version_id = match requested_src_version_id.as_deref() {
            Some(version) => {
                let trimmed = version.trim();
                if trimmed.eq_ignore_ascii_case("null") {
                    Some(Uuid::nil().to_string())
                } else if Uuid::parse_str(trimmed).is_ok() {
                    Some(trimmed.to_string())
                } else {
                    return Err(s3_error!(InvalidArgument, "Invalid version id specified in copy source"));
                }
            }
            None => None,
        };

        if let Some(ref sc) = storage_class
            && !is_valid_storage_class(sc.as_str())
        {
            return Err(s3_error!(InvalidStorageClass));
        }
        let ssekms_context = extract_ssekms_context_from_headers(envelope.headers())?;
        validate_sse_headers_for_write(
            requested_sse.as_deref(),
            requested_kms_key_id.as_ref(),
            ssekms_context.as_ref(),
            sse_customer_algorithm.as_ref(),
            sse_customer_key.as_ref(),
            sse_customer_key_md5.as_ref(),
            true,
            bucket_key_enabled,
        )?;
        let has_explicit_ssec = sse_customer_algorithm.is_some() || sse_customer_key.is_some() || sse_customer_key_md5.is_some();

        // Validate both source and destination keys
        validate_object_key(&src_key, "COPY (source)")?;
        validate_new_object_key(&key, "COPY (dest)")?;
        reject_veeam_sosapi_mutation(|| self.object_store(), &bucket, &key).await?;
        validate_table_catalog_object_mutation(&bucket, &key).await?;
        let replaces_metadata = match metadata_directive.as_deref() {
            None | Some("COPY") => false,
            Some("REPLACE") => true,
            Some(_) => {
                return Err(S3Error::with_message(
                    S3ErrorCode::InvalidArgument,
                    "The MetadataDirective header is invalid".to_string(),
                ));
            }
        };
        let expires_timestamp = parse_expires_header(expires.as_deref())?;
        let replacement_metadata = if replaces_metadata {
            validate_archive_content_encoding(&key, content_type.as_deref(), content_encoding.as_deref())?;
            let mut replacement_metadata = metadata.unwrap_or_default();
            namespace_reserved_user_metadata(&mut replacement_metadata);
            // s3s parsed `input.metadata` before the query hoist ran, so a
            // hoisted `x-amz-meta-*` is only visible on the headers now.
            super::super::storage_api::object_usecase::options::extract_metadata_from_mime(
                envelope.headers(),
                &mut replacement_metadata,
            );
            apply_standard_object_metadata(
                &mut replacement_metadata,
                cache_control.as_deref(),
                content_disposition.as_deref(),
                content_encoding.as_deref(),
                content_language.as_deref(),
                content_type.as_deref(),
                expires_timestamp.as_ref(),
                website_redirect_location.as_deref(),
            )?;
            Some(replacement_metadata)
        } else {
            None
        };

        // AWS S3 allows self-copy when metadata directive is REPLACE (used to update metadata in-place),
        // when an explicit storage class change is requested, or when restoring a specific historical
        // version onto the current key (source carries a versionId). Reject only a true no-op self-copy
        // where none of these apply (issue #4238).
        let replacement_tags = crate::app::storage_api::object_usecase::s3_api::tagging::resolve_copy_object_tags(
            tagging.as_deref(),
            tagging_directive.as_deref(),
        )?;

        if !replaces_metadata
            && tagging_directive.as_deref() != Some("REPLACE")
            && storage_class.is_none()
            && version_id.is_none()
            && src_bucket == bucket
            && src_key == key
        {
            error!(bucket, key, "Rejected self-copy operation");
            return Err(s3_error!(
                InvalidRequest,
                "Cannot copy an object to itself. Source and destination must be different."
            ));
        }

        // warn!("copy_object {}/{}, to {}/{}", &src_bucket, &src_key, &bucket, &key);

        let src_versioned_enabled = BucketVersioningSys::prefix_enabled(&src_bucket, &src_key).await;
        let src_version_suspended = BucketVersioningSys::prefix_suspended(&src_bucket, &src_key).await;
        let mut src_opts = copy_src_opts(&src_bucket, &src_key, envelope.headers()).map_err(ApiError::from)?;

        src_opts.version_id = version_id.clone();
        src_opts.versioned = src_versioned_enabled;
        src_opts.version_suspended = src_version_suspended;

        let mut src_get_opts = ObjectOptions {
            version_id: src_opts.version_id.clone(),
            versioned: src_opts.versioned,
            version_suspended: src_opts.version_suspended,
            ..Default::default()
        };
        apply_copy_source_bucket_generation_guard(&envelope, &src_bucket, &mut src_get_opts)?;

        let mut dst_opts = copy_dst_opts_with_replication_authorization(
            &bucket,
            &key,
            dest_version_id.clone(),
            envelope.headers(),
            HashMap::new(),
            replication_request_authorized(&envelope),
        )
        .boxed()
        .await
        .map_err(ApiError::from)?;
        apply_bucket_generation_guard(&envelope, &bucket, &mut dst_opts)?;
        // Same rule as the replication PUT: an inbound replication copy may
        // weaken active GOVERNANCE retention only when the caller itself
        // holds `s3:BypassGovernanceRetention`, probed quietly.
        let replication_governance_bypass = (dst_opts.replication_request
            && dst_opts.replication_retention_timestamp.is_some()
            && Self::replication_put_may_bypass_governance(&mut envelope).boxed().await?)
            .then_some(crate::app::storage_api::object_meta_usecase::contract::ObjectLockRetentionOptions {
                mode: None,
                retain_until: None,
                bypass_governance: true,
            });

        let cp_src_dst_same = path_join_buf(&[&src_bucket, &src_key]) == path_join_buf(&[&bucket, &key]);
        let backslash_is_separator = cfg!(target_os = "windows");
        let dst_lock_object = copy_namespace_lock_object(&key, backslash_is_separator);
        let self_copy_lock = cp_src_dst_same
            || (src_bucket == bucket && copy_namespace_lock_object(&src_key, backslash_is_separator) == dst_lock_object);
        if rename_source.is_some() && self_copy_lock {
            return Err(s3_error!(InvalidRequest, "Rename requires distinct objects"));
        }
        let expected_current_version_id = expected_current_version_id(envelope.headers())?;
        if expected_current_version_id.is_some()
            && (!cp_src_dst_same || version_id.is_none() || dest_version_id.is_some() || !dst_opts.versioned)
        {
            return Err(s3_error!(
                InvalidRequest,
                "Expected current version precondition requires a versioned same-object historical copy that creates a new version"
            ));
        }

        let Some(store) = self.object_store() else {
            return Err(S3Error::with_message(S3ErrorCode::InternalError, "Not init".to_string()));
        };
        self.recover_quota_before_copy_locks(&bucket).boxed().await?;
        let (
            source_bucket_lifecycle_guard,
            current_source_incarnation_id,
            destination_bucket_lifecycle_guard_storage,
            current_destination_incarnation_id,
        ) = store
            .acquire_copy_bucket_incarnation_fences(
                &src_bucket,
                src_get_opts.expected_bucket_incarnation_id,
                &bucket,
                dst_opts.expected_bucket_incarnation_id,
            )
            .boxed()
            .await
            .map_err(ApiError::from)?;
        let destination_bucket_lifecycle_guard = destination_bucket_lifecycle_guard_storage
            .as_ref()
            .unwrap_or(&source_bucket_lifecycle_guard);
        if source_bucket_lifecycle_guard.is_lock_lost() || destination_bucket_lifecycle_guard.is_lock_lost() {
            return Err(ApiError::from(StorageError::NamespaceLockQuorumUnavailable {
                mode: "copy_bucket_generation",
                bucket: bucket.clone(),
                object: key.clone(),
                required: 1,
                achieved: 0,
            })
            .into());
        }
        src_get_opts.expected_bucket_incarnation_id = Some(current_source_incarnation_id);
        dst_opts.expected_bucket_incarnation_id = Some(current_destination_incarnation_id);
        if src_bucket != bucket {
            source_bucket_lifecycle_guard.attach_to_object_options(&mut dst_opts);
        }
        destination_bucket_lifecycle_guard.attach_to_object_options(&mut dst_opts);

        // Bucket metadata uses the bucket name as its namespace-lock key. Load
        // every copy-time bucket snapshot before a same-object key can collide
        // with that key (for example, copying `bucket/bucket` onto itself).
        let bucket_sse_config = load_bucket_default_sse_config(&bucket).boxed().await?;
        let object_lock_config_state = load_bucket_object_lock_config_state(&bucket).boxed().await?;
        if self_copy_lock && dst_lock_object == bucket {
            dst_opts.object_lock_config_snapshot = Some(
                store
                    .object_lock_config_snapshot(&bucket)
                    .boxed()
                    .await
                    .map_err(ApiError::from)?,
            );
        }
        // Hold the self-copy namespace write lock before opening the source reader, including
        // expected-current historical copies. With lock optimization disabled, the source
        // stream retains its read guard until EOF; taking the write lock later in ECStore
        // would self-deadlock before the copy can consume that stream.
        let _self_copy_lock_guard = if self_copy_lock {
            let guard = acquire_self_copy_namespace_lock(store.as_ref(), &bucket, &key).await?;
            src_opts.no_lock = true;
            src_get_opts.no_lock = true;
            dst_opts.no_lock = true;
            Some(guard)
        } else {
            None
        };
        if let Some(guard) = _self_copy_lock_guard.as_ref() {
            dst_opts.add_write_commit_guard(guard);
            dst_opts.write_completion = crate::app::storage_api::object_usecase::WriteCompletion::TailDrained;
        }
        dst_opts.expected_current_version_id = expected_current_version_id.clone();
        if let Some(expected) = envelope.transfer_destination_revision {
            // Historical restores may replace a delete marker or a suspended
            // bucket's null head. Check the actual head under the same write
            // lock that remains held through the destination commit.
            if src_bucket != bucket || src_key != key || version_id.is_none() || dest_version_id.is_some() {
                return Err(s3_error!(InvalidRequest));
            }
            let guard = _self_copy_lock_guard.as_ref().ok_or_else(|| s3_error!(InvalidRequest))?;
            let mut head_opts = ObjectOptions {
                expected_bucket_incarnation_id: Some(current_destination_incarnation_id),
                versioned: dst_opts.versioned,
                version_suspended: dst_opts.version_suspended,
                ..Default::default()
            };
            head_opts.add_write_commit_guard(guard);
            let head = match store.get_object_info_for_delete(&bucket, &key, &head_opts).await {
                Ok(head) => head,
                Err(err) if is_err_object_not_found(&err) || is_err_version_not_found(&err) => return Err(s3_error!(PreconditionFailed)),
                Err(err) => return Err(ApiError::from(err).into()),
            };
            if head.deletion_revision(current_destination_incarnation_id) != Some(expected) {
                return Err(s3_error!(PreconditionFailed));
            }
        }

        let copy_prelookup_required = self_copy_lock
            || expected_current_version_id.is_some()
            || dest_version_id.is_some()
            || (!super::shared::put_like_write_creates_new_version(&dst_opts)
                && object_lock_checks_required_for_state(&object_lock_config_state));
        let previous_current_sizes: Option<Option<(u64, Result<u64, StorageError>)>> = if copy_prelookup_required {
            let mut current_opts: ObjectOptions = internal_object_info_lookup_opts(
                get_opts(&bucket, &key, dest_version_id.clone(), None, envelope.headers())
                    .boxed()
                    .await
                    .map_err(ApiError::from)?,
            );
            if _self_copy_lock_guard.is_some() {
                current_opts.no_lock = true;
            }
            Some(match make_boxed_future(|| store.get_object_info(&bucket, &key, &current_opts)).await {
                Ok(existing_obj_info) => {
                    if dst_opts.replication_request {
                        // An inbound replication copy carries the source's lock
                        // state in its Object Lock headers. The WORM gate must
                        // judge that state, as it does for the replication PUT,
                        // instead of reading the copy as a write that clears
                        // every lock.
                        let gate_opts = ObjectOptions {
                            eval_metadata: build_put_like_object_lock_metadata_native(
                                &bucket,
                                &object_lock_config_state,
                                object_lock_legal_hold_status.clone(),
                                object_lock_mode.clone(),
                                object_lock_retain_until_date,
                            )?,
                            object_lock_retention: replication_governance_bypass.clone(),
                            ..dst_opts.clone()
                        };
                        validate_existing_object_lock_for_write(&object_lock_config_state, &existing_obj_info, &gate_opts)?;
                    } else {
                        validate_existing_object_lock_for_write(&object_lock_config_state, &existing_obj_info, &dst_opts)?;
                    }
                    if let Some(expected) = expected_current_version_id.as_deref()
                        && existing_obj_info.version_id.unwrap_or_default().to_string() != expected
                    {
                        return Err(s3_error!(PreconditionFailed));
                    }
                    Some((existing_obj_info.size.max(0) as u64, quota_object_size(&existing_obj_info)))
                }
                Err(err) => {
                    if expected_current_version_id.is_some() {
                        return Err(s3_error!(PreconditionFailed));
                    }
                    if !is_err_object_not_found(&err) && !is_err_version_not_found(&err) {
                        return Err(ApiError::from(err).into());
                    }
                    None
                }
            })
        } else {
            None
        };

        let (mut effective_sse, mut effective_kms_key_id) = resolve_bucket_default_sse(
            bucket_sse_config.as_ref().map(|(config, _)| config),
            requested_sse,
            requested_kms_key_id,
            has_explicit_ssec,
        );

        let h = build_ssec_read_headers(
            copy_source_sse_customer_algorithm.as_ref(),
            copy_source_sse_customer_key.as_ref(),
            copy_source_sse_customer_key_md5.as_ref(),
        );

        let copy_principal = SseKmsPrincipal::from_request(&envelope);

        if source_bucket_lifecycle_guard.is_lock_lost() {
            return Err(ApiError::from(StorageError::NamespaceLockQuorumUnavailable {
                mode: "copy_source_bucket_generation",
                bucket: src_bucket.clone(),
                object: src_key.clone(),
                required: 1,
                achieved: 0,
            })
            .into());
        }

        let (gr, _source_cancellation_guard, effective_tags) = open_copy_source(
            &mut envelope,
            CopySourceOpenParams {
                store: &store,
                src_bucket: &src_bucket,
                src_key: &src_key,
                requested_src_version_id: requested_src_version_id.as_deref(),
                src_get_opts: &src_get_opts,
                src_headers: h,
                replacement_tags,
                copy_source_if_match: copy_source_if_match.as_ref(),
                copy_source_if_none_match: copy_source_if_none_match.as_ref(),
                copy_source_dates: &copy_source_dates,
                copy_principal: copy_principal.as_ref(),
            },
        )
        .await?;

        let mut src_info = gr.object_info;
        // Check the exact opened generation, even for a same-content rewrite.
        if envelope.transfer_source_revision.is_some_and(|expected| {
            src_info.deletion_revision(current_source_incarnation_id) != Some(expected)
        }) {
            return Err(s3_error!(PreconditionFailed));
        }
        if let Some(receipt) = rename_source {
            *receipt = Some(RenameSource {
                bucket_incarnation: current_source_incarnation_id,
                snapshot: store.capture_rename_source(&src_info).map_err(ApiError::from)?,
            });
        }

        // Capture the version actually read from the source before src_info is mutated/consumed
        // below. This is the exact source version copied (issue #4976): the response must echo it
        // via x-amz-copy-source-version-id, distinct from the destination version_id.
        let src_resolved_version_id = src_info.version_id;

        // Source object's existing checksum, if any. When the copy does not request a new
        // algorithm, AWS preserves the source object's checksum on the destination (#4996); the
        // copy does not transform the plaintext, so we carry the stored value over unchanged
        // rather than re-hashing every byte.
        let src_checksum = src_info.checksum.as_ref().and_then(|bytes| {
            let (pairs, _) = rustfs_rio::read_checksums(bytes.as_ref(), 0);
            pairs
                .into_iter()
                .find_map(|(k, v)| rustfs_rio::Checksum::new_from_string(&k, &v))
        });

        // A same-name copy is normally serviced as a metadata-only update: the store layer
        // rewrites xl.meta in place and leaves the data blocks alone. That shortcut is only sound
        // when the destination's physical bytes are identical to the source's, and encryption
        // breaks exactly that. The destination metadata is rebuilt from scratch below —
        // `strip_managed_encryption_metadata` drops the source DEK and `sse_encryption` mints a
        // fresh one — so reusing the stored ciphertext would leave a new DEK sitting beside bytes
        // it cannot decrypt, permanently destroying the object (GET fails with an AEAD tag
        // mismatch). The mirror case is worse because it is silent: an encrypted source copied
        // without any destination SSE keeps its ciphertext while losing the key metadata, so GET
        // hands back raw ciphertext as if it were plaintext. So whenever either side is
        // encrypted, leave metadata_only = false and let the store layer do a full read/write
        // rewrite through put_object, the same resolution the versioned historical-restore path
        // uses (issue #4238, crates/ecstore/src/store/object.rs).
        //
        // This mirrors MinIO's `isSourceEncrypted || isTargetEncrypted -> metadataOnly = false`
        // in CopyObjectHandler, with one deliberate difference: MinIO decides "target encrypted"
        // from request headers alone, while `effective_sse` here also resolves the bucket default
        // encryption rule. `sse_encryption` mints a DEK from that resolved value, so a
        // header-only check would miss a self-copy under a bucket default rule. The source half
        // deliberately reuses `ObjectInfo::is_encrypted` rather than naming individual headers,
        // so a future encryption flavour is covered here the moment it is recognised there.
        //
        // The zero-copy shortcut is only recoverable for encrypted objects by *preserving* the
        // DEK that sealed the bytes and re-wrapping it under a new master key (MinIO's
        // `rotateKey` + `keyRotation` flag, which is why it may keep metadataOnly = true). RustFS
        // has no such rewrap primitive today; adding one is backlog#1637, and it would enter here
        // as an explicit exception rather than by relaxing this guard.
        let copy_changes_encryption = src_info.is_encrypted() || effective_sse.is_some() || has_explicit_ssec;
        // The in-place metadata-only shortcut rewrites the version the source read resolved.
        // When the destination is not versioned (versioning suspended, or a key under
        // ExcludedPrefixes / ExcludeFolders), writes must create or replace the `null` version
        // rather than mutating a preserved non-nil UUID version in place; leave
        // `metadata_only = false` so the store layer writes a new `null` version through
        // `put_object`, matching PutObject.
        let same_explicit_version = src_opts.version_id.is_some() && src_opts.version_id == dst_opts.version_id;
        let rewrites_preserved_version =
            !dst_opts.versioned && !same_explicit_version && src_info.version_id.is_some_and(|version_id| !version_id.is_nil());
        if cp_src_dst_same
            && envelope.transfer_destination_revision.is_none()
            && src_info.transitioned_object.tier.is_empty()
            && !copy_changes_encryption
            && !rewrites_preserved_version
        {
            src_info.metadata_only = true;
            // The set layer judges a metadata-only replication copy against
            // the lock state assembled below. A copy that rewrites the object
            // is refused on a locked version there, so it never carries the
            // bypass.
            if replication_governance_bypass.is_some() {
                dst_opts.object_lock_retention = replication_governance_bypass;
            }
        }

        // Extract user_defined from Arc for mutation; it will be re-wrapped after all edits.
        let mut user_defined = (*src_info.user_defined).clone();
        if !replaces_metadata {
            insert_expires_metadata(&mut user_defined, src_info.expires.as_ref())?;
        }

        strip_managed_encryption_metadata(&mut user_defined);
        remove_str(&mut user_defined, SUFFIX_PLAINTEXT_CHECKSUM);

        let destination_storage_class = storage_class.as_deref().unwrap_or(storageclass::STANDARD);
        src_info.storage_class = Some(destination_storage_class.to_string());

        let actual_size = src_info.get_actual_size().map_err(ApiError::from)?;

        let length = actual_size;

        let mut compress_metadata = HashMap::new();

        let should_compress = is_disk_compressible(envelope.headers(), &key) && actual_size > MIN_DISK_COMPRESSIBLE_SIZE as i64;

        if should_compress {
            insert_str(
                &mut compress_metadata,
                SUFFIX_COMPRESSION,
                compression_metadata_value(CompressionAlgorithm::default()),
            );
            insert_str(&mut compress_metadata, SUFFIX_ACTUAL_SIZE, actual_size.to_string());
        } else {
            remove_str(&mut user_defined, SUFFIX_COMPRESSION);
            remove_str(&mut user_defined, SUFFIX_ACTUAL_SIZE);
            remove_str(&mut user_defined, SUFFIX_COMPRESSION_SIZE);
        }

        // Handle MetadataDirective REPLACE: replace user metadata while preserving system metadata.
        // System metadata (compression, encryption) is added after this block to ensure
        // it's not cleared by the REPLACE operation.
        if let Some(mut replacement_metadata) = replacement_metadata {
            // S3 defaults an object's content type to `binary/octet-stream` when none is
            // supplied. REPLACE must apply that same default instead of leaving
            // content-type unset.
            if !replacement_metadata.contains_key("content-type") {
                replacement_metadata.insert("content-type".to_string(), "binary/octet-stream".to_string());
            }
            let effective_content_type = replacement_metadata.get("content-type").cloned();
            user_defined = replacement_metadata;
            src_info.content_type = effective_content_type;
            src_info.content_encoding = content_encoding.as_deref().and_then(normalize_content_encoding_for_storage);
            src_info.expires = expires_timestamp;
        } else if metadata_directive.is_some() || website_redirect_location.is_some() {
            user_defined.retain(|key, _| !key.eq_ignore_ascii_case(AMZ_WEBSITE_REDIRECT_LOCATION));
            if let Some(website_redirect_location) = website_redirect_location {
                user_defined.insert(AMZ_WEBSITE_REDIRECT_LOCATION.to_string(), website_redirect_location);
            }
        }

        user_defined.retain(|key, _| !key.eq_ignore_ascii_case(AMZ_STORAGE_CLASS));
        if destination_storage_class != storageclass::STANDARD {
            user_defined.insert(AMZ_STORAGE_CLASS.to_string(), destination_storage_class.to_string());
        }

        let replaces_tags = tagging_directive.as_deref() == Some("REPLACE");
        user_defined.retain(|key, _| !key.eq_ignore_ascii_case(AMZ_OBJECT_TAGGING));
        if !effective_tags.is_empty() {
            user_defined.insert(AMZ_OBJECT_TAGGING.to_string(), effective_tags.clone());
        }
        src_info.user_tags = Arc::new(effective_tags);
        envelope.apply_admin_publication(&mut user_defined);
        dst_opts.admin_publication_id = envelope.admin_publication_id;
        if replaces_tags {
            src_info.explicit_tag_clear = false;
            dst_opts.replace_object_tags = true;
        }

        // As on the replication PUT, a source retention timestamp is the
        // source's retention decision even when it carries no retention (a
        // clear): bucket default retention must not stand in for it.
        let has_explicit_object_lock_retention = object_lock_mode.is_some()
            || object_lock_retain_until_date.is_some()
            || has_replication_retention_update(envelope.headers(), dst_opts.replication_request);
        remove_object_lock_metadata_for_copy(&mut user_defined);
        if let Some(object_lock_metadata) = build_put_like_object_lock_metadata_native(
            &bucket,
            &object_lock_config_state,
            object_lock_legal_hold_status,
            object_lock_mode,
            object_lock_retain_until_date,
        )? {
            user_defined.extend(object_lock_metadata);
        }
        apply_bucket_default_lock_retention(
            &bucket,
            &object_lock_config_state,
            &mut user_defined,
            has_explicit_object_lock_retention,
        )?;

        let mut write_plan = WritePlan::new();
        let mut reader = if should_compress {
            let algorithm = CompressionAlgorithm::default();
            let hrd = HashReader::from_stream(copy_source_read_stream(gr.stream, length), length, actual_size, None, None, false)
                .map_err(ApiError::from)?;
            write_plan = write_plan.with_compression(algorithm);
            hrd
        } else {
            HashReader::from_stream(copy_source_read_stream(gr.stream, length), length, actual_size, None, None, false)
                .map_err(ApiError::from)?
        };

        // Give the destination object a checksum so CopyObject returns it and a later checksum-mode
        // HEAD/GET matches (#4996). When the caller requests an algorithm, compute it fresh over the
        // copied plaintext (the hasher sits on the innermost reader so it digests plaintext). When
        // none is requested, carry the source object's stored checksum over unchanged — the copy
        // does not alter the plaintext, so re-hashing would be wasted work and would flatten a
        // multipart composite value.
        let destination_has_checksum = requested_checksum_type.is_some() || src_checksum.is_some();
        match requested_checksum_type {
            Some(checksum_type) => {
                reader.add_calculated_checksum(checksum_type).map_err(ApiError::from)?;
            }
            None => {
                if let Some(cs) = src_checksum {
                    reader.add_non_trailing_checksum(Some(cs), true).map_err(ApiError::from)?;
                }
            }
        }

        let encryption_request = EncryptionRequest {
            bucket: &bucket,
            key: &key,
            server_side_encryption: effective_sse.clone(),
            ssekms_key_id: effective_kms_key_id.clone(),
            ssekms_context,
            sse_customer_algorithm: sse_customer_algorithm.clone(),
            sse_customer_key,
            sse_customer_key_md5: sse_customer_key_md5.clone(),
            content_size: actual_size,
            principal: copy_principal.as_ref(),
        };

        if let Some(material) = make_boxed_future(|| crate::storage::sse::sse_encryption_with_bucket_key(encryption_request, bucket_key_enabled)).await? {
            effective_sse = Some(material.server_side_encryption.clone());
            effective_kms_key_id = material.response_kms_key_id();

            write_plan = write_plan.with_encryption(material.write_encryption(None));

            user_defined.extend(encryption_material_to_metadata(&material)?);
            if destination_has_checksum {
                insert_str(&mut user_defined, SUFFIX_PLAINTEXT_CHECKSUM, "true".to_string());
            }
        }

        reader = write_plan.apply(reader, actual_size).map_err(ApiError::from)?;

        src_info.put_object_reader = Some(PutObjReader::new(reader));

        // check quota

        for (k, v) in compress_metadata {
            user_defined.insert(k, v);
        }

        // The source object's replication bookkeeping (internal status/timestamp,
        // replica state, per-target records, and the surfaced
        // x-amz-replication-status) describes the SOURCE's replication history;
        // carried onto the destination it fakes a COMPLETED/REPLICA state for an
        // object that never replicated. Inbound replica writes are
        // exempt: the authorized replication request owns these keys (see
        // copy_dst_opts_with_replication_authorization above).
        if !dst_opts.replication_request {
            remove_source_replication_bookkeeping(&mut user_defined);
        }

        // Compute the replication decision exactly once per copy. The same
        // immutable `dsc` drives both the pending metadata written below and the
        // post-commit schedule (see the reuse site after copy_object), so a
        // replication-config hot update cannot split the two phases — same
        // contract as the PUT path (https://github.com/rustfs/backlog/issues/1320).
        // `must_replicate_object` itself declines inbound replica writes
        // (replication_request / REPLICA status), so replicas are never
        // re-scheduled outbound.
        let dsc = make_boxed_future(|| {
            must_replicate_object(
                &bucket,
                &key,
                &user_defined,
                "".to_string(),
                dst_opts.delete_marker_replication_status(),
                dst_opts.replication_request,
            )
        })
        .await;
        if dsc.replicate_any() {
            insert_str(&mut user_defined, SUFFIX_REPLICATION_GENERATION, Uuid::new_v4().to_string());
            insert_str(&mut user_defined, SUFFIX_REPLICATION_TIMESTAMP, jiff::ZonedDateTime::now().to_string());
            insert_str(&mut user_defined, SUFFIX_REPLICATION_STATUS, dsc.pending_status().unwrap_or_default());
        }

        src_info.user_defined = Arc::new(user_defined);

        let quota_check = self
            .check_bucket_quota(
                &bucket,
                QuotaOperation::CopyObject,
                u64::try_from(actual_size).map_err(|_| S3Error::new(S3ErrorCode::UnexpectedContent))?,
            )
            .boxed()
            .await?;
        let quota_enabled = quota_check.as_ref().is_some_and(|result| result.quota_limit.is_some());
        if let Some(quota_check) = quota_check.as_ref() {
            apply_quota_admission(&mut dst_opts, quota_check)?;
        }
        let prelookup_previous_current_size: Option<Option<u64>> = match previous_current_sizes {
            Some(Some((_, Ok(logical_size)))) if quota_enabled => Some(Some(logical_size)),
            Some(Some((_, Err(err)))) if quota_enabled => return Err(ApiError::from(err).into()),
            Some(Some((physical_size, _))) => Some(Some(physical_size)),
            Some(None) => Some(None),
            None => None,
        };
        if let Some(quota_check) = quota_check.as_ref() {
            ensure_object_size_within_quota(
                quota_check,
                u64::try_from(actual_size).map_err(|_| S3Error::new(S3ErrorCode::UnexpectedContent))?,
            )?;
        }
        let has_bucket_metadata = self.bucket_metadata_sys().is_some();
        let cache_adapter = self.object_data_cache();
        let _ = invalidate_object_data_cache_before_mutation(&cache_adapter, &bucket, &key).await;
        let table_data_plane_publication_guards = retained_table_data_plane_publication_guards(&envelope);
        helper = helper.with_detached_mutation_owner(DetachedMutationOwnerGuard::acquire());
        #[cfg(test)]
        let pause_bucket = bucket.clone();

        let copy_commit = spawn_detached_mutation_owner({
            let store = Arc::clone(&store);
            let table_data_plane_publication_guards = table_data_plane_publication_guards;
            Box::pin(async move {
                let _source_bucket_lifecycle_guard = source_bucket_lifecycle_guard;
                let _destination_bucket_lifecycle_guard_storage = destination_bucket_lifecycle_guard_storage;
                let _self_copy_lock_guard = _self_copy_lock_guard;
                let _table_data_plane_publication_guards = table_data_plane_publication_guards;

                let (oi, backfilled_old_current_size) = make_boxed_future(|| {
                    store.copy_object_with_old_current_size(
                        &src_bucket,
                        &src_key,
                        &bucket,
                        &key,
                        &mut src_info,
                        &src_opts,
                        &dst_opts,
                    )
                })
                .await
                .map_err(ApiError::from)?;

                // Reuse the single pre-commit replication decision (see `dsc` above) so
                // the persisted pending marker and the schedule always agree, mirroring
                // the PUT path.
                if dsc.replicate_any() {
                    make_boxed_future(|| {
                        schedule_object_replication(oi.clone(), Arc::clone(&store), dsc, dst_opts.expected_bucket_incarnation_id)
                    })
                    .await;
                }

                maybe_enqueue_transition_immediate(
                    &oi,
                    LcEventSrc::S3CopyObject,
                    dst_opts.expected_bucket_incarnation_id,
                )
                .boxed()
                .await;
                let _ = invalidate_object_data_cache_after_copy_success(&cache_adapter, &bucket, &key).await;

                let dest_versioned = dst_opts.versioned;
                if has_bucket_metadata {
                    let committed_size = quota_accounting_object_size(&oi, quota_enabled)?;
                    record_committed_usage(
                        &bucket,
                        &oi,
                        prelookup_previous_current_size,
                        backfilled_old_current_size,
                        committed_size,
                        dest_versioned,
                    )
                    .await;
                }

                rustfs_scanner::record_dirty_usage_object_from_producer(
                    &bucket,
                    &key,
                    rustfs_scanner::SegmentInvalidationProducerIdentity::PutObject,
                );
                Ok::<_, S3Error>((oi, dest_versioned))
            })
        });
        let (oi, dest_versioned) = copy_commit.await.map_err(|err| {
            S3Error::with_message(S3ErrorCode::InternalError, format!("copy object commit owner task failed: {err}"))
        })??;

        #[cfg(test)]
        super::super::storage_api::object_usecase::helper::pause_committed_mutation_for_test(&pause_bucket).await;

        let raw_dest_version = s3_response_version_id(oi.version_id);
        let dest_version = if dest_versioned { raw_dest_version } else { None };

        // Echo the source version that was copied via x-amz-copy-source-version-id (issue #4976).
        // AWS/MinIO return this whenever the source bucket carries versioning (enabled or
        // suspended); render the null version as "null" like GET/HEAD do. This is the exact source
        // version, kept distinct from the destination version_id above.
        let src_versioned = src_versioned_enabled || src_version_suspended;
        let copy_source_version_id = if src_versioned {
            Some(match src_resolved_version_id {
                Some(vid) if vid != Uuid::nil() => vid.to_string(),
                _ => "null".to_string(),
            })
        } else {
            None
        };

        // Report the destination object's checksum in the response, decoded the same way GetObject
        // / HeadObject do so the value is identical to a later checksum-mode HEAD/GET (#4996).
        let response_checksums = oi
            .decrypt_checksums(0, envelope.headers())
            .map(|(pairs, is_multipart)| classify_response_checksums(pairs, is_multipart))
            .unwrap_or_default();

        // warn!("copy_object oi {:?}", &oi);
        let event_info = helper.wants_object_info().then(|| oi.clone());
        let mut checksum_md5 = None;
        let mut checksum_sha512 = None;
        let mut checksum_xxhash3 = None;
        let mut checksum_xxhash64 = None;
        let mut checksum_xxhash128 = None;
        for (name, value) in response_checksums.extra {
            match name {
                "x-amz-checksum-md5" => checksum_md5 = Some(value),
                "x-amz-checksum-sha512" => checksum_sha512 = Some(value),
                "x-amz-checksum-xxhash3" => checksum_xxhash3 = Some(value),
                "x-amz-checksum-xxhash64" => checksum_xxhash64 = Some(value),
                "x-amz-checksum-xxhash128" => checksum_xxhash128 = Some(value),
                _ => {}
            }
        }
        let committed_body = oi.logical_body_revision();
        let output = CopyObjectWriteOutput {
            bucket_key_enabled: rustfs_sse::stored_bucket_key_enabled(&oi.user_defined),
            e_tag: oi.etag,
            last_modified: oi.mod_time,
            copy_source_version_id,
            version_id: dest_version,
            // `x-amz-server-side-encryption` names a managed algorithm; an SSE-C
            // destination answers with its customer-key headers only.
            server_side_encryption: effective_sse.filter(|_| sse_customer_algorithm.is_none()),
            ssekms_key_id: effective_kms_key_id,
            sse_customer_algorithm,
            sse_customer_key_md5,
            checksum_crc32: response_checksums.crc32,
            checksum_crc32c: response_checksums.crc32c,
            checksum_sha1: response_checksums.sha1,
            checksum_sha256: response_checksums.sha256,
            checksum_crc64nvme: response_checksums.crc64nvme,
            checksum_md5,
            checksum_sha512,
            checksum_xxhash3,
            checksum_xxhash64,
            checksum_xxhash128,
            checksum_type: response_checksums.checksum_type,
        };

        if let Some(object_info) = event_info {
            helper = helper.object(object_info).version_id(dest_version_id.unwrap_or_default());
        }
        let result = Ok(output);
        let _ = helper.complete_owned(&result, StatusCode::OK, &HeaderMap::new());
        result.map(|output| (output, committed_body))
        }
        .boxed()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn copy_input(bucket: &str, source: &str, destination: &str, source_version: Option<String>) -> CopyObjectWriteInput {
        CopyObjectWriteInput {
            bucket: bucket.to_owned(),
            key: destination.to_owned(),
            copy_source: Some(CopySourceValue::Bucket {
                bucket: bucket.to_owned(),
                key: source.to_owned(),
                version_id: source_version,
            }),
            ..Default::default()
        }
    }

    fn copy_envelope(headers: HeaderMap) -> crate::app::RequestEnvelope {
        crate::app::RequestEnvelope::from_parts(
            crate::app::RequestHead {
                method: Method::PUT,
                uri: http::Uri::from_static("/"),
                headers,
                credentials: None,
                region: None,
                service: None,
            },
            http::Extensions::new(),
        )
    }

    use http::{HeaderValue, Method};
    use rustfs_gateway_types::persistence::{
        PersistedBucketEncryptionConfiguration as ServerSideEncryptionConfiguration,
        PersistedBucketEncryptionRule as ServerSideEncryptionRule, PersistedEncryptionByDefault as ServerSideEncryptionByDefault,
    };
    use rustfs_utils::http::headers::{AMZ_ENCRYPTION_AES, AMZ_ENCRYPTION_KMS};
    use std::sync::Arc;
    use tokio::io::AsyncReadExt;

    #[test]
    fn copy_namespace_lock_object_folds_backslash_spellings_only_as_separators() {
        // `a\b\` is not a same-object copy of `a/b` by `path_join_buf` (the
        // trailing separator survives), yet on Windows both are the xl.meta
        // of `a/b` and share one namespace lock.
        assert_eq!(copy_namespace_lock_object("a\\b\\", true), copy_namespace_lock_object("a/b", true));
        assert_eq!(copy_namespace_lock_object("\\a\\b", true), "a/b");
        assert_ne!(copy_namespace_lock_object("a\\b\\", false), copy_namespace_lock_object("a/b", false));
        // Directory objects keep their encoded identity.
        assert_eq!(copy_namespace_lock_object("a/b/", true), "a/b__XLDIR__");
        assert_ne!(copy_namespace_lock_object("a/b/", true), copy_namespace_lock_object("a/b", true));
        assert_eq!(copy_namespace_lock_object("bucket", true), "bucket");
        assert_eq!(copy_namespace_lock_object("\\bucket", true), "bucket");
    }

    // A malformed bucket-default algorithm reaches this resolution only through
    // corrupt or hand-edited bucket metadata (PutBucketEncryption validates the
    // value), so the invariant is pinned here rather than end-to-end: the copy
    // path must resolve managed AES256 exactly like PUT/extract. With an
    // unencrypted same-name source and no SSE-C, the resolved default alone
    // keeps `copy_changes_encryption` true, so the metadata-only shortcut stays
    // off while `sse_encryption` mints a fresh DEK (backlog#1826).
    #[test]
    fn copy_bucket_default_unknown_sse_algorithm_falls_back_to_aes256() {
        let config = ServerSideEncryptionConfiguration {
            rules: vec![ServerSideEncryptionRule {
                apply_server_side_encryption_by_default: Some(ServerSideEncryptionByDefault {
                    sse_algorithm: "garbage".to_owned(),
                    kms_master_key_id: None,
                }),
                blocked_encryption_types: None,
                bucket_key_enabled: None,
            }],
        };

        let effective_sse = config
            .rules
            .first()
            .and_then(|rule| rule.apply_server_side_encryption_by_default.as_ref())
            .map(bucket_default_write_sse);

        assert_eq!(effective_sse.as_deref(), Some(AMZ_ENCRYPTION_AES));

        // Valid algorithms map to themselves, byte-identical to the PUT path.
        for (configured, expected) in [
            (AMZ_ENCRYPTION_AES, AMZ_ENCRYPTION_AES),
            (AMZ_ENCRYPTION_KMS, AMZ_ENCRYPTION_KMS),
        ] {
            let sse = ServerSideEncryptionByDefault {
                sse_algorithm: configured.to_owned(),
                kms_master_key_id: None,
            };
            assert_eq!(bucket_default_write_sse(&sse).as_str(), expected);
        }
    }

    #[tokio::test]
    async fn copy_source_read_stream_maps_short_eof_to_service_unavailable() {
        let source = std::io::Cursor::new(b"abc".to_vec());
        let mut reader = HashReader::from_stream(copy_source_read_stream(source, 4), 4, 4, None, None, false)
            .expect("copy source hash reader should build");

        let mut output = Vec::new();
        let err = reader
            .read_to_end(&mut output)
            .await
            .expect_err("short copy source must fail before destination write succeeds");
        let api_error = ApiError::from(err);

        assert_eq!(api_error.code, rustfs_s3_types::S3ErrorCode::ServiceUnavailable);
        assert_ne!(api_error.code, rustfs_s3_types::S3ErrorCode::IncompleteBody);
    }

    #[tokio::test]
    async fn execute_copy_object_rejects_self_copy_without_replace_directive() {
        // Same facts `from_legacy` carried. Metadata directive, storage class, SSE, and tagging stay absent.
        let input = copy_input("test-bucket", "test-key", "test-key", None);
        let usecase = DefaultObjectUsecase::without_context();

        let err = Box::pin(usecase.execute_copy_object_owned(copy_envelope(HeaderMap::new()), input))
            .await
            .unwrap_err();
        assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);
    }

    #[tokio::test]
    async fn copy_object_refuses_a_range_before_store_lookup() {
        for (header, message) in [
            ("range", "RANGE is not supported in Copy!"),
            ("x-amz-copy-source-range", "Illegal copy header"),
        ] {
            let mut headers = HeaderMap::new();
            headers.insert(header, HeaderValue::from_static("bytes=0-3"));
            let usecase = DefaultObjectUsecase::without_context();
            let error = Box::pin(
                usecase.execute_copy_object_owned(copy_envelope(headers), copy_input("dst-bucket", "src-key", "dst-key", None)),
            )
            .await
            .expect_err("CopyObject must refuse a range");
            assert_eq!(error.code(), &S3ErrorCode::InvalidArgument, "{header}");
            assert_eq!(error.message(), Some(message), "{header}");
        }
    }

    #[tokio::test]
    async fn copy_object_rejects_reserved_catalog_destination_before_store_lookup() {
        // Same facts `from_legacy` carried. Metadata directive, storage class, SSE, and tagging stay absent.
        let input = CopyObjectWriteInput {
            bucket: format!("missing-{}", Uuid::new_v4()),
            key: ".rustfs-table/metadata/current.json".to_owned(),
            copy_source: Some(CopySourceValue::Bucket {
                bucket: "source-bucket".to_owned(),
                key: "source-key".to_owned(),
                version_id: None,
            }),
            ..Default::default()
        };
        let usecase = DefaultObjectUsecase::without_context();
        let error = Box::pin(usecase.execute_copy_object_owned(copy_envelope(HeaderMap::new()), input))
            .await
            .expect_err("reserved catalog destination must fail closed without bucket metadata");
        assert_eq!(error.code(), &S3ErrorCode::InvalidRequest);
        assert_eq!(error.message(), Some(crate::table_catalog::RESERVED_CATALOG_OBJECT_MESSAGE));
    }

    #[tokio::test]
    async fn execute_copy_object_rejects_invalid_storage_class() {
        // Same facts `from_legacy` carried. Metadata directive, SSE, and tagging stay absent.
        let input = CopyObjectWriteInput {
            bucket: "dst-bucket".to_owned(),
            key: "dst-key".to_owned(),
            copy_source: Some(CopySourceValue::Bucket {
                bucket: "src-bucket".to_owned(),
                key: "src-key".to_owned(),
                version_id: None,
            }),
            storage_class: Some("INVALID".to_owned()),
            ..Default::default()
        };
        let usecase = DefaultObjectUsecase::without_context();

        let err = Box::pin(usecase.execute_copy_object_owned(copy_envelope(HeaderMap::new()), input))
            .await
            .unwrap_err();
        assert_eq!(err.code(), &S3ErrorCode::InvalidStorageClass);
    }

    #[tokio::test]
    async fn execute_copy_object_allows_self_copy_with_storage_class_change() {
        // Same facts the legacy builder carried: only the storage class is set.
        let input = CopyObjectWriteInput {
            storage_class: Some(storageclass::RRS.to_owned()),
            ..copy_input("test-bucket", "test-key", "test-key", None)
        };

        let usecase = DefaultObjectUsecase::without_context();

        let err = Box::pin(usecase.execute_copy_object_owned(copy_envelope(HeaderMap::new()), input))
            .await
            .unwrap_err();
        // Self-copy with explicit storage class change must pass the self-copy guard.
        assert_ne!(err.code(), &rustfs_s3_types::S3ErrorCode::InvalidRequest);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn execute_self_copy_when_object_name_equals_bucket_observes_lock_order() {
        use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, DeleteBucketOptions, MakeBucketOptions};
        use crate::storage_api::server::http::access::access_owned::object_commit::{
            CopyObjectAuthorization, CopySourceObject, authorize_copy_object,
        };

        let store = crate::app::gating_test_env::shared_gating_ecstore().await;
        if current_app_context().is_none() {
            crate::app::runtime_sources::install_test_app_context(Arc::clone(&store)).await;
        }
        let ambient = current_app_context().expect("self-copy lock-order test requires an AppContext");
        let context = Arc::new(AppContext::new(Arc::clone(&store), ambient.iam(), ambient.kms()));
        let server_ctx = crate::app::runtime_sources::ServerContextSlot::new();
        assert!(server_ctx.install(Arc::clone(&context)));

        let bucket = format!("self-copy-lock-order-{}", Uuid::new_v4());
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("create self-copy test bucket");
        let payload = b"object whose key equals its bucket".to_vec();
        let mut reader = PutObjReader::from_vec(payload.clone());
        let setup_opts = ObjectOptions {
            write_completion: crate::app::storage_api::object_usecase::WriteCompletion::TailDrained,
            ..Default::default()
        };
        store
            .put_object(&bucket, &bucket, &mut reader, &setup_opts)
            .await
            .expect("put object whose key equals its bucket");

        let policy_json = format!(
            r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"Allow","Principal":{{"AWS":"*"}},"Action":["s3:GetObject","s3:PutObject"],"Resource":["arn:aws:s3:::{bucket}/*"]}}]}}"#
        );
        let mut bucket_metadata = (*crate::storage::get_bucket_metadata(&bucket)
            .await
            .expect("self-copy bucket metadata should be cached"))
        .clone();
        bucket_metadata.policy_config = Some(serde_json::from_str(&policy_json).expect("self-copy policy should parse"));
        bucket_metadata.policy_config_json = policy_json.into_bytes();
        crate::storage::storage_api::set_bucket_metadata(bucket.clone(), bucket_metadata)
            .await
            .expect("publish self-copy test policy");

        let input = CopyObjectWriteInput {
            metadata_directive: Some("REPLACE".to_owned()),
            metadata: Some(HashMap::from([("lock-order".to_owned(), "verified".to_owned())])),
            ..copy_input(&bucket, &bucket, &bucket, None)
        };
        let mut envelope = copy_envelope(HeaderMap::new());
        envelope.install_req_info(crate::storage::req_info::ReqInfo::default());
        let facts = CopyObjectAuthorization {
            bucket: &bucket,
            key: &bucket,
            source: Some(CopySourceObject {
                bucket: &bucket,
                key: &bucket,
                version_id: None,
            }),
            query_version: None,
            tagging: None,
            tagging_directive: None,
            retain_until: None,
            legal_hold: false,
            retention: false,
        };
        authorize_copy_object(&mut envelope, &server_ctx, facts)
            .await
            .expect("authorize self-copy whose object key equals its bucket");

        let usecase = DefaultObjectUsecase::with_context(Some(context));
        let response =
            tokio::time::timeout(std::time::Duration::from_secs(30), usecase.execute_copy_object_owned(envelope, input))
                .await
                .expect("lifecycle, authority, and exact object locks must not deadlock")
                .expect("self-copy whose object key equals its bucket should succeed");
        assert!(response.e_tag.is_some());
        let info = store
            .get_object_info(&bucket, &bucket, &ObjectOptions::default())
            .await
            .expect("self-copied object should remain readable");
        assert_eq!(info.size, payload.len() as i64);

        store
            .delete_bucket(
                &bucket,
                &DeleteBucketOptions {
                    force: true,
                    ..Default::default()
                },
            )
            .await
            .expect("clean up self-copy test bucket");
    }

    #[tokio::test]
    async fn execute_copy_object_allows_tiered_self_copy_with_storage_class_change() {
        // Same facts the legacy builder carried: STANDARD storage class and REPLACE directive.
        let input = CopyObjectWriteInput {
            storage_class: Some(storageclass::STANDARD.to_owned()),
            metadata_directive: Some("REPLACE".to_owned()),
            ..copy_input("test-bucket", "test-key", "test-key", None)
        };

        let usecase = DefaultObjectUsecase::without_context();

        let err = Box::pin(usecase.execute_copy_object_owned(copy_envelope(HeaderMap::new()), input))
            .await
            .unwrap_err();
        // Tiered self-copy with STANDARD storage class must pass all validation checks.
        // The call fails at store init (no store in unit tests), not at validation.
        assert_ne!(err.code(), &rustfs_s3_types::S3ErrorCode::InvalidRequest);
        assert_ne!(err.code(), &rustfs_s3_types::S3ErrorCode::NotImplemented);
    }

    #[tokio::test]
    async fn execute_copy_object_allows_self_copy_of_historical_version() {
        // Restoring a specific historical version onto the current key (same bucket/key with a
        // source versionId, default COPY directive) must pass the self-copy guard (issue #4238).
        let input = copy_input(
            "test-bucket",
            "test-key",
            "test-key",
            Some("11111111-1111-1111-1111-111111111111".to_owned()),
        );

        let usecase = DefaultObjectUsecase::without_context();

        let err = Box::pin(usecase.execute_copy_object_owned(copy_envelope(HeaderMap::new()), input))
            .await
            .unwrap_err();
        // Must not be rejected by the self-copy guard; it fails later at store init instead.
        assert_ne!(err.code(), &rustfs_s3_types::S3ErrorCode::InvalidRequest);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn execute_copy_object_expected_current_historical_self_copy_releases_reader_before_write() {
        use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, DeleteBucketOptions, MakeBucketOptions};

        let store = crate::app::gating_test_env::shared_gating_ecstore().await;
        if current_app_context().is_none() {
            crate::app::runtime_sources::install_test_app_context(Arc::clone(&store)).await;
        }
        let ambient = current_app_context().expect("expected-current copy test requires an AppContext");
        let context = Arc::new(AppContext::new(Arc::clone(&store), ambient.iam(), ambient.kms()));
        let bucket = format!("copy-current-lock-{}", Uuid::new_v4());
        let object = "object.bin";
        store
            .make_bucket(
                &bucket,
                &MakeBucketOptions {
                    versioning_enabled: true,
                    ..Default::default()
                },
            )
            .await
            .expect("versioned copy test bucket should be created");

        const STREAMING_TEST_BODY_SIZE: usize = 256 * 1024;
        let historical_body = vec![b'h'; STREAMING_TEST_BODY_SIZE];
        let current_body = vec![b'c'; STREAMING_TEST_BODY_SIZE];
        let mut old_reader = PutObjReader::from_vec(historical_body.clone());
        let old = store
            .put_object(
                &bucket,
                object,
                &mut old_reader,
                &ObjectOptions {
                    versioned: true,
                    ..Default::default()
                },
            )
            .await
            .expect("historical source version should be written");
        assert!(!old.is_inline_fast_path_eligible(), "historical source must use the streaming path");
        let mut current_reader = PutObjReader::from_vec(current_body);
        let current = store
            .put_object(
                &bucket,
                object,
                &mut current_reader,
                &ObjectOptions {
                    versioned: true,
                    ..Default::default()
                },
            )
            .await
            .expect("current destination version should be written");
        let source_version_id = old.version_id.expect("historical source should have a version id");
        let current_version_id = current.version_id.expect("current destination should have a version id");

        let input = copy_input(&bucket, object, object, Some(source_version_id.to_string()));
        let mut headers = HeaderMap::new();
        headers.insert(
            RUSTFS_EXPECTED_CURRENT_VERSION_ID,
            HeaderValue::from_str(&current_version_id.to_string()).expect("current version header should be valid"),
        );
        let envelope = copy_envelope(headers);
        let response = temp_env::async_with_vars(
            [(rustfs_config::ENV_OBJECT_LOCK_OPTIMIZATION_ENABLE, Some("false"))],
            tokio::time::timeout(
                Duration::from_secs(10),
                DefaultObjectUsecase::with_context(Some(context)).execute_copy_object_owned(envelope, input),
            ),
        )
        .await
        .expect("nonbuffered source reader must not deadlock behind the self-copy write lock")
        .expect("expected-current historical self-copy should succeed");
        assert!(response.e_tag.is_some());
        let source_version_id_text = source_version_id.to_string();
        assert_eq!(response.copy_source_version_id.as_deref(), Some(source_version_id_text.as_str()));
        let destination_version_id = response
            .version_id
            .clone()
            .expect("versioned self-copy should return its destination version");
        assert_ne!(destination_version_id, source_version_id_text);
        assert_ne!(destination_version_id, current_version_id.to_string());
        use tokio::io::AsyncReadExt;
        let verify_opts = ObjectOptions {
            version_id: Some(destination_version_id.clone()),
            versioned: true,
            ..Default::default()
        };
        let mut verified = store
            .get_object_reader(&bucket, object, None, HeaderMap::new(), &verify_opts)
            .await
            .expect("copied destination version should be readable");
        let mut copied_body = Vec::new();
        verified
            .stream
            .read_to_end(&mut copied_body)
            .await
            .expect("copied destination body should be readable");
        assert_eq!(copied_body, historical_body);
        assert_eq!(verified.object_info.version_id.map(|id| id.to_string()), Some(destination_version_id));

        store
            .delete_bucket(
                &bucket,
                &DeleteBucketOptions {
                    force: true,
                    ..Default::default()
                },
            )
            .await
            .expect("expected-current copy test bucket should be removed");
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn copy_commit_guard_keeps_shutdown_waiting_until_delivery_is_enqueued() {
        use crate::app::storage_api::object_usecase::helper::MutationCompletionProbe;
        use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, DeleteBucketOptions, MakeBucketOptions};
        use crate::storage_api::startup::shutdown::{drain_background_deliveries, wait_for_detached_mutations};

        assert!(
            drain_background_deliveries(Duration::from_secs(5)).await,
            "prior serial deliveries must drain before the test starts"
        );
        assert!(
            wait_for_detached_mutations(Duration::from_secs(5)).await,
            "prior serial mutation owners must drain before the test starts"
        );

        let store = crate::app::gating_test_env::shared_gating_ecstore().await;
        if current_app_context().is_none() {
            crate::app::runtime_sources::install_test_app_context(Arc::clone(&store)).await;
        }
        let ambient = current_app_context().expect("copy shutdown test requires an AppContext");
        let context = Arc::new(AppContext::new(Arc::clone(&store), ambient.iam(), ambient.kms()));
        let bucket = format!("copy-shutdown-drain-{}", Uuid::new_v4());
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("copy shutdown test bucket should be created");
        let mut source = PutObjReader::from_vec(b"committed copy payload".to_vec());
        store
            .put_object(&bucket, "source.bin", &mut source, &ObjectOptions::default())
            .await
            .expect("copy shutdown source object should be written");

        let probe = MutationCompletionProbe::install(&bucket);
        let (entered, resume) = probe.pause_after_commit();
        let usecase = DefaultObjectUsecase::with_context(Some(context));
        let mut envelope = copy_envelope(HeaderMap::new());
        *envelope.uri_mut() = format!("/{bucket}/destination.bin")
            .parse()
            .expect("copy destination URI should parse");
        envelope.install_req_info(crate::storage::req_info::ReqInfo {
            bucket: Some(bucket.clone()),
            object: Some("destination.bin".to_owned()),
            ..Default::default()
        });
        let input = copy_input(&bucket, "source.bin", "destination.bin", None);
        let copy = tokio::spawn(async move { usecase.execute_copy_object_owned(envelope, input).await });
        tokio::time::timeout(Duration::from_secs(10), entered.wait())
            .await
            .expect("copy storage commit should reach the post-commit pause");
        assert!(
            !wait_for_detached_mutations(Duration::from_millis(50)).await,
            "shutdown must wait while the committed copy can still enqueue its completion delivery"
        );

        let mut shutdown = tokio::spawn(async move {
            let mutations = wait_for_detached_mutations(Duration::from_secs(5)).await;
            let deliveries = drain_background_deliveries(Duration::from_secs(5)).await;
            (mutations, deliveries)
        });
        assert!(
            tokio::time::timeout(Duration::from_millis(50), &mut shutdown).await.is_err(),
            "shutdown must wait for the paused copy owner"
        );
        resume.wait().await;
        let output = copy.await.expect("copy task should join").expect("copy should succeed");
        assert!(output.e_tag.is_some());
        let (mutations, deliveries) = tokio::time::timeout(Duration::from_secs(5), shutdown)
            .await
            .expect("shutdown waiter should finish after the copy completes")
            .expect("shutdown waiter should not panic");
        assert!(mutations, "the detached mutation drain must complete before targets close");
        assert!(deliveries, "the completion delivery must drain after the mutation enqueues it");
        probe.wait_for(1, 1).await;

        store
            .delete_bucket(
                &bucket,
                &DeleteBucketOptions {
                    force: true,
                    ..Default::default()
                },
            )
            .await
            .expect("copy shutdown test bucket should be removed");
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn execute_copy_object_renders_null_directory_destination_version() {
        use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, DeleteBucketOptions, MakeBucketOptions};

        let store = crate::app::gating_test_env::shared_gating_ecstore().await;
        if current_app_context().is_none() {
            crate::app::runtime_sources::install_test_app_context(Arc::clone(&store)).await;
        }
        let ambient = current_app_context().expect("directory copy test requires an AppContext");
        let context = Arc::new(AppContext::new(Arc::clone(&store), ambient.iam(), ambient.kms()));
        let bucket = format!("copy-null-dir-version-{}", Uuid::new_v4());
        let source = "source.bin";
        let destination = "directory/";
        store
            .make_bucket(
                &bucket,
                &MakeBucketOptions {
                    versioning_enabled: true,
                    ..Default::default()
                },
            )
            .await
            .expect("versioned directory copy test bucket should be created");

        let mut source_reader = PutObjReader::from_vec(b"copy source".to_vec());
        store
            .put_object(
                &bucket,
                source,
                &mut source_reader,
                &ObjectOptions {
                    versioned: true,
                    ..Default::default()
                },
            )
            .await
            .expect("copy source should be written");

        let input = copy_input(&bucket, source, destination, None);
        let response = DefaultObjectUsecase::with_context(Some(context))
            .execute_copy_object_owned(copy_envelope(HeaderMap::new()), input)
            .await
            .expect("copying to a directory marker should succeed");

        assert_eq!(
            response.version_id.as_deref(),
            Some(NULL_VERSION_ID),
            "CopyObject must expose the null destination version without leaking the internal nil UUID"
        );

        store
            .delete_bucket(
                &bucket,
                &DeleteBucketOptions {
                    force: true,
                    ..Default::default()
                },
            )
            .await
            .expect("directory copy test bucket should be removed");
    }

    // `x-amz-server-side-encryption` names a managed algorithm. A copy to an SSE-C destination
    // answers with its customer-key headers only, as PutObject does.
    #[tokio::test]
    #[serial_test::serial]
    async fn copy_object_to_ssec_destination_answers_with_the_customer_key_headers_only() {
        use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, DeleteBucketOptions, MakeBucketOptions};

        let store = crate::app::gating_test_env::shared_gating_ecstore().await;
        if current_app_context().is_none() {
            crate::app::runtime_sources::install_test_app_context(Arc::clone(&store)).await;
        }
        let ambient = current_app_context().expect("SSE-C copy test requires an AppContext");
        let context = Arc::new(AppContext::new(Arc::clone(&store), ambient.iam(), ambient.kms()));
        let bucket = format!("copy-ssec-response-{}", Uuid::new_v4());
        let customer_key_md5 = "SaaDheEjzuynJH8eW6AEpQ==";
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("SSE-C copy test bucket should be created");
        store
            .put_object(
                &bucket,
                "source.bin",
                &mut PutObjReader::from_vec(b"copy source".to_vec()),
                &ObjectOptions::default(),
            )
            .await
            .expect("plaintext copy source should be written");

        let input = CopyObjectWriteInput {
            sse_customer_algorithm: Some("AES256".to_owned()),
            sse_customer_key: Some("KioqKioqKioqKioqKioqKioqKioqKioqKioqKioqKio=".to_owned()),
            sse_customer_key_md5: Some(customer_key_md5.to_owned()),
            ..copy_input(&bucket, "source.bin", "customer-encrypted.bin", None)
        };
        let response = DefaultObjectUsecase::with_context(Some(context))
            .execute_copy_object_owned(copy_envelope(HeaderMap::new()), input)
            .await
            .expect("copying to an SSE-C destination should succeed");

        assert_eq!(
            (
                response.server_side_encryption.as_deref(),
                response.ssekms_key_id.as_deref(),
                response.sse_customer_algorithm.as_deref(),
                response.sse_customer_key_md5.as_deref(),
            ),
            (None, None, Some("AES256"), Some(customer_key_md5))
        );

        store
            .delete_bucket(
                &bucket,
                &DeleteBucketOptions {
                    force: true,
                    ..Default::default()
                },
            )
            .await
            .expect("SSE-C copy test bucket should be removed");
    }

    #[tokio::test]
    async fn execute_copy_object_allows_self_copy_of_null_version() {
        // A "null" source version id is a restore of the null version, not a no-op self-copy.
        let input = copy_input("test-bucket", "test-key", "test-key", Some("null".to_owned()));

        let usecase = DefaultObjectUsecase::without_context();

        let err = Box::pin(usecase.execute_copy_object_owned(copy_envelope(HeaderMap::new()), input))
            .await
            .unwrap_err();
        assert_ne!(err.code(), &rustfs_s3_types::S3ErrorCode::InvalidRequest);
    }

    #[tokio::test]
    async fn execute_copy_object_rejects_malformed_copy_source_version_id() {
        // A malformed (non-null, non-UUID) source version id is rejected up front.
        // Same facts `from_legacy` carried. Metadata directive, storage class, SSE, and tagging stay absent.
        let input = CopyObjectWriteInput {
            bucket: "dst-bucket".to_owned(),
            key: "dst-key".to_owned(),
            copy_source: Some(CopySourceValue::Bucket {
                bucket: "src-bucket".to_owned(),
                key: "src-key".to_owned(),
                version_id: Some("not-a-uuid".to_owned()),
            }),
            ..Default::default()
        };
        let usecase = DefaultObjectUsecase::without_context();
        let err = Box::pin(usecase.execute_copy_object_owned(copy_envelope(HeaderMap::new()), input))
            .await
            .unwrap_err();
        assert_eq!(err.code(), &S3ErrorCode::InvalidArgument);
    }

    #[tokio::test]
    async fn execute_copy_object_rejects_expected_version_for_different_destination() {
        let input = copy_input("test-bucket", "source-key", "destination-key", Some(Uuid::new_v4().to_string()));
        let mut headers = HeaderMap::new();
        headers.insert(
            RUSTFS_EXPECTED_CURRENT_VERSION_ID,
            HeaderValue::from_str(&Uuid::new_v4().to_string()).unwrap(),
        );
        let envelope = copy_envelope(headers);

        let err = Box::pin(DefaultObjectUsecase::without_context().execute_copy_object_owned(envelope, input))
            .await
            .unwrap_err();
        assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::InvalidRequest);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn metadata_only_copy_escapes_legacy_etags_in_xml() {
        use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};
        use http_body_util::BodyExt as _;
        let (store, context) = real_store_test_context().await;
        let bucket = format!("copy-legacy-etag-{}", Uuid::new_v4());
        let key = "owned.txt";
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("create bucket");
        let etag = "</ETag><Injected>victim</Injected><ETag>&amp;";
        let mut reader = PutObjReader::from_vec(b"legacy object".to_vec());
        store
            .put_object(
                &bucket,
                key,
                &mut reader,
                &ObjectOptions {
                    preserve_etag: Some(etag.to_string()),
                    ..Default::default()
                },
            )
            .await
            .expect("seed legacy ETag directly in storage");
        let before = store
            .get_object_info(&bucket, key, &ObjectOptions::default())
            .await
            .expect("legacy object");
        assert_eq!(before.etag.as_deref(), Some(etag));
        // The use case hands the stored ETag on verbatim; the gateway's encoder escapes it.
        let slot = crate::app::runtime_sources::ServerContextSlot::new();
        assert!(slot.install(Arc::clone(&context)));
        let gateway = crate::server::TestGateway::over(&context, slot);
        let response = gateway
            .signed(
                Method::PUT,
                &format!("/{bucket}/{key}"),
                vec![
                    ("x-amz-copy-source", format!("/{bucket}/{key}")),
                    ("x-amz-metadata-directive", "REPLACE".to_owned()),
                ],
                Bytes::new(),
            )
            .await
            .expect("metadata-only self-copy");
        assert_eq!(response.status(), http::StatusCode::OK);
        let body = response.into_body().collect().await.expect("copy result body").to_bytes();
        let xml = String::from_utf8(body.to_vec()).expect("XML UTF-8");
        assert!(!xml.contains("<Injected>"), "{xml}");
        assert!(xml.contains("&lt;Injected&gt;victim&lt;/Injected&gt;"), "{xml}");
        let stored = store
            .get_object_info(&bucket, key, &ObjectOptions::default())
            .await
            .expect("copied object");
        assert_eq!(stored.etag.as_deref(), Some(etag), "escaping belongs only to the wire response");
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn execute_copy_object_refuses_a_bucket_whose_encryption_config_is_unreadable() {
        use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};

        let (store, context) = real_store_test_context().await;
        let bucket = format!("copy-sse-unreadable-{}", Uuid::new_v4());
        let source = "source.bin";
        let destination = "destination.bin";
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("unreadable-encryption copy bucket must be created");
        let mut reader = PutObjReader::from_vec(b"copied while the bucket still had a readable configuration".to_vec());
        store
            .put_object(&bucket, source, &mut reader, &ObjectOptions::default())
            .await
            .expect("copy source object must be written");
        install_unreadable_bucket_sse_config(&bucket).await;

        let input = copy_input(&bucket, source, destination, None);
        let usecase = DefaultObjectUsecase::with_context(Some(Arc::clone(&context)));

        let err = Box::pin(usecase.execute_copy_object_owned(copy_envelope(HeaderMap::new()), input))
            .await
            .expect_err("an unreadable bucket encryption configuration must refuse the copy");

        assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::ServiceUnavailable);
        let lookup_err = store
            .get_object_info(&bucket, destination, &ObjectOptions::default())
            .await
            .expect_err("a refused copy must not leave a destination object behind");
        assert!(is_err_object_not_found(&lookup_err), "{lookup_err}");
    }

    async fn read_store_object_bytes(store: &ECStore, bucket: &str, key: &str, opts: &ObjectOptions) -> Vec<u8> {
        let mut reader = store
            .get_object_reader(bucket, key, None, HeaderMap::new(), opts)
            .await
            .expect("object reader should open");
        let mut bytes = Vec::new();
        reader
            .stream
            .read_to_end(&mut bytes)
            .await
            .expect("object body should be readable");
        bytes
    }

    async fn publish_bucket_versioning_xml(store: &ECStore, bucket: &str, xml: &[u8]) {
        store
            .update_bucket_metadata_config(
                bucket,
                crate::app::storage_api::test::bucket::metadata::BUCKET_VERSIONING_CONFIG,
                xml.to_vec(),
            )
            .await
            .expect("update bucket versioning config");
        let metadata = store.get_bucket_metadata(bucket).await.expect("reload bucket metadata");
        crate::app::storage_api::test::set_bucket_metadata(bucket.to_owned(), (*metadata).clone())
            .await
            .expect("publish updated bucket versioning metadata");
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn execute_copy_object_suspended_self_copy_preserves_pre_suspension_uuid_version() {
        use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, DeleteBucketOptions, MakeBucketOptions};

        let (store, context) = real_store_test_context().await;
        let slot = crate::app::runtime_sources::ServerContextSlot::new();
        assert!(slot.install(Arc::clone(&context)));
        let gateway = crate::server::TestGateway::over(&context, slot);

        let bucket = format!("copy-suspended-self-{}", Uuid::new_v4());
        let original_mod_time = OffsetDateTime::now_utc() - time::Duration::seconds(300);

        store
            .make_bucket(
                &bucket,
                &MakeBucketOptions {
                    versioning_enabled: true,
                    ..Default::default()
                },
            )
            .await
            .expect("create versioned copy test bucket");

        let seed_key = |key: &'static str, payload: Vec<u8>| {
            let store = Arc::clone(&store);
            let bucket = bucket.clone();
            async move {
                store
                    .put_object(
                        &bucket,
                        key,
                        &mut PutObjReader::from_vec(payload),
                        &ObjectOptions {
                            versioned: true,
                            mod_time: Some(original_mod_time),
                            user_defined: HashMap::from([
                                ("content-type".to_owned(), "text/plain".to_owned()),
                                ("author".to_owned(), "alice".to_owned()),
                                (AMZ_OBJECT_TAGGING.to_owned(), "class=secret".to_owned()),
                            ]),
                            write_completion: crate::app::storage_api::object_usecase::WriteCompletion::TailDrained,
                            ..Default::default()
                        },
                    )
                    .await
                    .expect("seed enabled-era UUID version")
            }
        };

        let meta_payload = b"metadata replace body".to_vec();
        let tag_payload = b"tag replace body".to_vec();
        let sc_payload = b"storage class body".to_vec();

        let meta_seeded = seed_key("meta-replace.txt", meta_payload.clone()).await;
        let tag_seeded = seed_key("tag-replace.txt", tag_payload.clone()).await;
        let sc_seeded = seed_key("storage-class.txt", sc_payload.clone()).await;

        let meta_vid = meta_seeded.version_id.expect("meta-replace seed must have UUID");
        let tag_vid = tag_seeded.version_id.expect("tag-replace seed must have UUID");
        let sc_vid = sc_seeded.version_id.expect("storage-class seed must have UUID");
        assert!(!meta_vid.is_nil() && !tag_vid.is_nil() && !sc_vid.is_nil());

        // Suspend versioning: every existing UUID version must now stay immutable on writes.
        publish_bucket_versioning_xml(
            &store,
            &bucket,
            b"<VersioningConfiguration><Status>Suspended</Status></VersioningConfiguration>",
        )
        .await;
        assert!(!BucketVersioningSys::prefix_enabled(&bucket, "meta-replace.txt").await);
        assert!(BucketVersioningSys::prefix_suspended(&bucket, "meta-replace.txt").await);

        // 1. Metadata-replace self-copy must create a new `null` version and leave the UUID intact.
        let meta_resp = gateway
            .signed(
                Method::PUT,
                &format!("/{bucket}/meta-replace.txt"),
                vec![
                    ("x-amz-copy-source", format!("/{bucket}/meta-replace.txt")),
                    ("x-amz-metadata-directive", "REPLACE".to_owned()),
                    ("content-type", "text/html".to_owned()),
                    ("x-amz-meta-author", "mallory".to_owned()),
                ],
                Bytes::new(),
            )
            .await
            .expect("metadata-replace self-copy HTTP response");
        assert_eq!(meta_resp.status(), http::StatusCode::OK);
        assert!(
            meta_resp.headers().get("x-amz-version-id").is_none(),
            "suspended destination returns no x-amz-version-id"
        );
        assert_eq!(
            meta_resp
                .headers()
                .get("x-amz-copy-source-version-id")
                .and_then(|v| v.to_str().ok()),
            Some(meta_vid.to_string().as_str())
        );

        let meta_versions = Arc::clone(&store)
            .list_object_versions(&bucket, "meta-replace.txt", None, None, None, 10)
            .await
            .expect("list meta-replace versions");
        assert_eq!(meta_versions.objects.len(), 2, "must contain both null and preserved UUID");
        assert!(
            meta_versions
                .objects
                .iter()
                .any(|o| o.is_latest && o.version_id.is_none_or(|v| v.is_nil()))
        );
        assert!(
            meta_versions
                .objects
                .iter()
                .any(|o| !o.is_latest && o.version_id == Some(meta_vid))
        );

        let meta_preserved = store
            .get_object_info(
                &bucket,
                "meta-replace.txt",
                &ObjectOptions {
                    version_id: Some(meta_vid.to_string()),
                    version_suspended: true,
                    ..Default::default()
                },
            )
            .await
            .expect("preserved meta-replace UUID version must remain readable");
        assert_eq!(meta_preserved.content_type.as_deref(), Some("text/plain"));
        assert_eq!(visible_user_metadata(&meta_preserved.user_defined, "author").as_deref(), Some("alice"));
        assert_eq!(meta_preserved.user_tags.as_str(), "class=secret");
        assert_eq!(meta_preserved.mod_time, Some(original_mod_time));
        assert_eq!(meta_preserved.data_dir, meta_seeded.data_dir);

        let meta_current = store
            .get_object_info(&bucket, "meta-replace.txt", &ObjectOptions::default())
            .await
            .expect("current null version should be readable");
        assert!(meta_current.version_id.is_none_or(|v| v.is_nil()));
        assert_ne!(meta_current.data_dir, meta_seeded.data_dir);
        assert_eq!(meta_current.content_type.as_deref(), Some("text/html"));
        assert_eq!(visible_user_metadata(&meta_current.user_defined, "author").as_deref(), Some("mallory"));
        assert_eq!(meta_current.user_tags.as_str(), "class=secret");
        assert!(meta_current.mod_time > Some(original_mod_time));
        assert_eq!(
            read_store_object_bytes(&store, &bucket, "meta-replace.txt", &ObjectOptions::default()).await,
            meta_payload
        );

        // Once the current version is already `null`, a subsequent self-copy updates `null`
        // in place (keeping `null`'s data_dir) while the preserved UUID stays unchanged.
        let null_data_dir = meta_current.data_dir;
        let meta_resp_2 = gateway
            .signed(
                Method::PUT,
                &format!("/{bucket}/meta-replace.txt"),
                vec![
                    ("x-amz-copy-source", format!("/{bucket}/meta-replace.txt")),
                    ("x-amz-metadata-directive", "REPLACE".to_owned()),
                    ("content-type", "application/json".to_owned()),
                    ("x-amz-meta-author", "null-v2".to_owned()),
                ],
                Bytes::new(),
            )
            .await
            .expect("second self-copy on existing null version");
        assert_eq!(meta_resp_2.status(), http::StatusCode::OK);
        assert_eq!(
            meta_resp_2
                .headers()
                .get("x-amz-copy-source-version-id")
                .and_then(|v| v.to_str().ok()),
            Some(NULL_VERSION_ID)
        );
        let meta_current_2 = store
            .get_object_info(&bucket, "meta-replace.txt", &ObjectOptions::default())
            .await
            .expect("updated null version should be readable");
        assert_eq!(meta_current_2.data_dir, null_data_dir, "null-to-null self-copy remains zero-copy");
        assert_eq!(meta_current_2.content_type.as_deref(), Some("application/json"));
        assert_eq!(visible_user_metadata(&meta_current_2.user_defined, "author").as_deref(), Some("null-v2"));

        // 2. Tag-replace-only self-copy (no MetadataDirective) must preserve UUID tags & metadata.
        let tag_resp = gateway
            .signed(
                Method::PUT,
                &format!("/{bucket}/tag-replace.txt"),
                vec![
                    ("x-amz-copy-source", format!("/{bucket}/tag-replace.txt")),
                    ("x-amz-tagging-directive", "REPLACE".to_owned()),
                    ("x-amz-tagging", "class=public".to_owned()),
                ],
                Bytes::new(),
            )
            .await
            .expect("tag-replace-only self-copy on suspended bucket");
        assert_eq!(tag_resp.status(), http::StatusCode::OK);
        assert!(tag_resp.headers().get("x-amz-version-id").is_none());
        assert_eq!(
            tag_resp
                .headers()
                .get("x-amz-copy-source-version-id")
                .and_then(|v| v.to_str().ok()),
            Some(tag_vid.to_string().as_str())
        );

        let tag_versions = Arc::clone(&store)
            .list_object_versions(&bucket, "tag-replace.txt", None, None, None, 10)
            .await
            .expect("list tag-replace versions");
        assert_eq!(tag_versions.objects.len(), 2);

        let tag_preserved = store
            .get_object_info(
                &bucket,
                "tag-replace.txt",
                &ObjectOptions {
                    version_id: Some(tag_vid.to_string()),
                    version_suspended: true,
                    ..Default::default()
                },
            )
            .await
            .expect("preserved tag-replace UUID version must remain readable");
        assert_eq!(tag_preserved.user_tags.as_str(), "class=secret");
        assert_eq!(tag_preserved.content_type.as_deref(), Some("text/plain"));
        assert_eq!(visible_user_metadata(&tag_preserved.user_defined, "author").as_deref(), Some("alice"));
        assert_eq!(tag_preserved.mod_time, Some(original_mod_time));
        assert_eq!(tag_preserved.data_dir, tag_seeded.data_dir);

        let tag_current = store
            .get_object_info(&bucket, "tag-replace.txt", &ObjectOptions::default())
            .await
            .expect("current null version for tag-replace should be readable");
        assert!(tag_current.version_id.is_none_or(|v| v.is_nil()));
        assert_eq!(tag_current.user_tags.as_str(), "class=public");
        assert_eq!(tag_current.content_type.as_deref(), Some("text/plain"));
        assert_eq!(visible_user_metadata(&tag_current.user_defined, "author").as_deref(), Some("alice"));
        assert!(tag_current.mod_time > Some(original_mod_time));
        assert_eq!(
            read_store_object_bytes(&store, &bucket, "tag-replace.txt", &ObjectOptions::default()).await,
            tag_payload
        );

        // 3. Storage-class-only self-copy must preserve UUID LastModified & storage class.
        let sc_resp = gateway
            .signed(
                Method::PUT,
                &format!("/{bucket}/storage-class.txt"),
                vec![
                    ("x-amz-copy-source", format!("/{bucket}/storage-class.txt")),
                    ("x-amz-storage-class", storageclass::RRS.to_owned()),
                ],
                Bytes::new(),
            )
            .await
            .expect("storage-class-only self-copy on suspended bucket");
        assert_eq!(sc_resp.status(), http::StatusCode::OK);
        assert!(sc_resp.headers().get("x-amz-version-id").is_none());
        assert_eq!(
            sc_resp
                .headers()
                .get("x-amz-copy-source-version-id")
                .and_then(|v| v.to_str().ok()),
            Some(sc_vid.to_string().as_str())
        );

        let sc_versions = Arc::clone(&store)
            .list_object_versions(&bucket, "storage-class.txt", None, None, None, 10)
            .await
            .expect("list storage-class versions");
        assert_eq!(sc_versions.objects.len(), 2);

        let sc_preserved = store
            .get_object_info(
                &bucket,
                "storage-class.txt",
                &ObjectOptions {
                    version_id: Some(sc_vid.to_string()),
                    version_suspended: true,
                    ..Default::default()
                },
            )
            .await
            .expect("preserved storage-class UUID version must remain readable");
        assert_eq!(sc_preserved.storage_class.as_deref(), Some(storageclass::STANDARD));
        assert_eq!(sc_preserved.mod_time, Some(original_mod_time));
        assert_eq!(sc_preserved.data_dir, sc_seeded.data_dir);
        assert_eq!(sc_preserved.user_tags.as_str(), "class=secret");

        let sc_current = store
            .get_object_info(&bucket, "storage-class.txt", &ObjectOptions::default())
            .await
            .expect("current null version for storage-class should be readable");
        assert!(sc_current.version_id.is_none_or(|v| v.is_nil()));
        assert_eq!(sc_current.storage_class.as_deref(), Some(storageclass::RRS));
        assert_eq!(sc_current.content_type.as_deref(), Some("text/plain"));
        assert_eq!(visible_user_metadata(&sc_current.user_defined, "author").as_deref(), Some("alice"));
        assert_eq!(sc_current.user_tags.as_str(), "class=secret");
        assert!(sc_current.mod_time > Some(original_mod_time));
        assert_eq!(
            read_store_object_bytes(&store, &bucket, "storage-class.txt", &ObjectOptions::default()).await,
            sc_payload
        );

        // 4. Control: normal never-versioned bucket self-copy keeps zero-copy in-place behavior.
        let unversioned_bucket = format!("copy-unversioned-self-{}", Uuid::new_v4());
        store
            .make_bucket(&unversioned_bucket, &MakeBucketOptions::default())
            .await
            .expect("create unversioned copy test bucket");
        let unversioned_payload = b"plain unversioned object".to_vec();
        let unversioned_seeded = store
            .put_object(
                &unversioned_bucket,
                "plain.txt",
                &mut PutObjReader::from_vec(unversioned_payload.clone()),
                &ObjectOptions {
                    user_defined: HashMap::from([
                        ("content-type".to_owned(), "text/plain".to_owned()),
                        ("author".to_owned(), "alice".to_owned()),
                    ]),
                    write_completion: crate::app::storage_api::object_usecase::WriteCompletion::TailDrained,
                    ..Default::default()
                },
            )
            .await
            .expect("seed unversioned object");

        let unversioned_resp = gateway
            .signed(
                Method::PUT,
                &format!("/{unversioned_bucket}/plain.txt"),
                vec![
                    ("x-amz-copy-source", format!("/{unversioned_bucket}/plain.txt")),
                    ("x-amz-metadata-directive", "REPLACE".to_owned()),
                    ("content-type", "text/markdown".to_owned()),
                    ("x-amz-meta-author", "bob".to_owned()),
                ],
                Bytes::new(),
            )
            .await
            .expect("unversioned metadata-replace self-copy");
        assert_eq!(unversioned_resp.status(), http::StatusCode::OK);
        assert!(unversioned_resp.headers().get("x-amz-version-id").is_none());
        assert!(unversioned_resp.headers().get("x-amz-copy-source-version-id").is_none());

        let unversioned_after = store
            .get_object_info(&unversioned_bucket, "plain.txt", &ObjectOptions::default())
            .await
            .expect("read updated unversioned object");
        assert_eq!(unversioned_after.data_dir, unversioned_seeded.data_dir);
        assert_eq!(unversioned_after.content_type.as_deref(), Some("text/markdown"));
        assert_eq!(visible_user_metadata(&unversioned_after.user_defined, "author").as_deref(), Some("bob"));
        assert_eq!(
            read_store_object_bytes(&store, &unversioned_bucket, "plain.txt", &ObjectOptions::default()).await,
            unversioned_payload
        );

        for b in [&bucket, &unversioned_bucket] {
            store
                .delete_bucket(
                    b,
                    &DeleteBucketOptions {
                        force: true,
                        ..Default::default()
                    },
                )
                .await
                .expect("clean up copy test bucket");
        }
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn execute_copy_object_excluded_prefix_self_copy_preserves_pre_exclusion_uuid_version() {
        use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, DeleteBucketOptions, MakeBucketOptions};

        let (store, context) = real_store_test_context().await;
        let slot = crate::app::runtime_sources::ServerContextSlot::new();
        assert!(slot.install(Arc::clone(&context)));
        let gateway = crate::server::TestGateway::over(&context, slot);

        let bucket = format!("copy-excluded-prefix-{}", Uuid::new_v4());
        let key = "archive/victim.txt";
        let payload = b"excluded prefix payload".to_vec();
        let original_mod_time = OffsetDateTime::now_utc() - time::Duration::seconds(300);

        store
            .make_bucket(
                &bucket,
                &MakeBucketOptions {
                    versioning_enabled: true,
                    ..Default::default()
                },
            )
            .await
            .expect("create versioned bucket for excluded-prefix test");

        let seeded = store
            .put_object(
                &bucket,
                key,
                &mut PutObjReader::from_vec(payload.clone()),
                &ObjectOptions {
                    versioned: true,
                    mod_time: Some(original_mod_time),
                    user_defined: HashMap::from([
                        ("content-type".to_owned(), "text/plain".to_owned()),
                        ("author".to_owned(), "alice".to_owned()),
                    ]),
                    write_completion: crate::app::storage_api::object_usecase::WriteCompletion::TailDrained,
                    ..Default::default()
                },
            )
            .await
            .expect("seed pre-exclusion UUID version");
        let preserved_vid = seeded.version_id.expect("seeded object must carry a UUID version");
        assert!(!preserved_vid.is_nil());

        publish_bucket_versioning_xml(
            &store,
            &bucket,
            b"<VersioningConfiguration><ExcludedPrefixes><Prefix>archive/</Prefix></ExcludedPrefixes><Status>Enabled</Status></VersioningConfiguration>",
        )
        .await;
        assert!(!BucketVersioningSys::prefix_enabled(&bucket, key).await);
        assert!(BucketVersioningSys::prefix_suspended(&bucket, key).await);

        let resp = gateway
            .signed(
                Method::PUT,
                &format!("/{bucket}/{key}"),
                vec![
                    ("x-amz-copy-source", format!("/{bucket}/{key}")),
                    ("x-amz-metadata-directive", "REPLACE".to_owned()),
                    ("content-type", "text/html".to_owned()),
                    ("x-amz-meta-author", "mallory".to_owned()),
                ],
                Bytes::new(),
            )
            .await
            .expect("metadata-replace self-copy under ExcludedPrefixes");
        assert_eq!(resp.status(), http::StatusCode::OK);
        assert!(resp.headers().get("x-amz-version-id").is_none());
        assert_eq!(
            resp.headers()
                .get("x-amz-copy-source-version-id")
                .and_then(|v| v.to_str().ok()),
            Some(preserved_vid.to_string().as_str())
        );

        let versions = Arc::clone(&store)
            .list_object_versions(&bucket, key, None, None, None, 10)
            .await
            .expect("list versions under excluded prefix");
        assert_eq!(versions.objects.len(), 2, "must list both null and pre-exclusion UUID versions");

        let preserved = store
            .get_object_info(
                &bucket,
                key,
                &ObjectOptions {
                    version_id: Some(preserved_vid.to_string()),
                    version_suspended: true,
                    ..Default::default()
                },
            )
            .await
            .expect("pre-exclusion UUID version must remain readable");
        assert_eq!(preserved.content_type.as_deref(), Some("text/plain"));
        assert_eq!(visible_user_metadata(&preserved.user_defined, "author").as_deref(), Some("alice"));
        assert_eq!(preserved.mod_time, Some(original_mod_time));
        assert_eq!(preserved.data_dir, seeded.data_dir);

        let current = store
            .get_object_info(&bucket, key, &ObjectOptions::default())
            .await
            .expect("new null version under excluded prefix should be readable");
        assert!(current.version_id.is_none_or(|v| v.is_nil()));
        assert_eq!(current.content_type.as_deref(), Some("text/html"));
        assert_eq!(visible_user_metadata(&current.user_defined, "author").as_deref(), Some("mallory"));
        assert!(current.mod_time > Some(original_mod_time));
        assert_eq!(read_store_object_bytes(&store, &bucket, key, &ObjectOptions::default()).await, payload);

        store
            .delete_bucket(
                &bucket,
                &DeleteBucketOptions {
                    force: true,
                    ..Default::default()
                },
            )
            .await
            .expect("clean up excluded-prefix test bucket");
    }

    #[test]
    #[serial_test::serial]
    fn execute_copy_object_owned_future_is_heap_boxed_and_fits_2mib_stack() {
        std::thread::Builder::new()
            .name("copy-2mib-stack-regression".to_owned())
            .stack_size(2 * 1024 * 1024)
            .spawn(|| {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .expect("build current-thread runtime on 2 MiB stack");
                runtime.block_on(async {
                    use crate::app::storage_api::test::contract::bucket::{
                        BucketOperations as _, DeleteBucketOptions, MakeBucketOptions,
                    };

                    let (store, context) = real_store_test_context().await;
                    let usecase = DefaultObjectUsecase::with_context(Some(Arc::clone(&context)));
                    let probe_fut = usecase.execute_copy_object_owned(
                        copy_envelope(HeaderMap::new()),
                        copy_input("probe-bucket", "src.txt", "dst.txt", None),
                    );
                    assert_eq!(
                        std::mem::size_of_val(&probe_fut),
                        std::mem::size_of::<usize>(),
                        "execute_copy_object_owned must return a single-pointer heap-boxed future"
                    );
                    drop(probe_fut);

                    let slot = crate::app::runtime_sources::ServerContextSlot::new();
                    assert!(slot.install(Arc::clone(&context)));
                    let gateway = crate::server::TestGateway::over(&context, slot);
                    let bucket = format!("copy-2mib-stack-{}", Uuid::new_v4());
                    let key = "self-copy-2mib.txt";
                    let payload = b"bounded 2 MiB stack self-copy".to_vec();

                    store
                        .make_bucket(
                            &bucket,
                            &MakeBucketOptions {
                                versioning_enabled: true,
                                ..Default::default()
                            },
                        )
                        .await
                        .expect("create versioned bucket on 2 MiB stack");
                    let seeded = store
                        .put_object(
                            &bucket,
                            key,
                            &mut PutObjReader::from_vec(payload.clone()),
                            &ObjectOptions {
                                versioned: true,
                                user_defined: HashMap::from([("content-type".to_owned(), "text/plain".to_owned())]),
                                write_completion: crate::app::storage_api::object_usecase::WriteCompletion::TailDrained,
                                ..Default::default()
                            },
                        )
                        .await
                        .expect("seed UUID version on 2 MiB stack");
                    let preserved_vid = seeded.version_id.expect("seeded UUID version");
                    publish_bucket_versioning_xml(
                        &store,
                        &bucket,
                        b"<VersioningConfiguration><Status>Suspended</Status></VersioningConfiguration>",
                    )
                    .await;

                    let resp = gateway
                        .signed(
                            Method::PUT,
                            &format!("/{bucket}/{key}"),
                            vec![
                                ("x-amz-copy-source", format!("/{bucket}/{key}")),
                                ("x-amz-metadata-directive", "REPLACE".to_owned()),
                                ("content-type", "application/octet-stream".to_owned()),
                            ],
                            Bytes::new(),
                        )
                        .await
                        .expect("materialized self-copy via TestGateway on 2 MiB stack");
                    assert_eq!(resp.status(), http::StatusCode::OK);
                    assert_eq!(
                        resp.headers()
                            .get("x-amz-copy-source-version-id")
                            .and_then(|v| v.to_str().ok()),
                        Some(preserved_vid.to_string().as_str())
                    );
                    assert_eq!(read_store_object_bytes(&store, &bucket, key, &ObjectOptions::default()).await, payload);

                    store
                        .delete_bucket(
                            &bucket,
                            &DeleteBucketOptions {
                                force: true,
                                ..Default::default()
                            },
                        )
                        .await
                        .expect("cleanup 2 MiB stack test bucket");
                });
            })
            .expect("spawn 2 MiB stack regression thread")
            .join()
            .expect("2 MiB stack self-copy thread must not overflow");
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn copy_object_denies_unauthorized_sse_kms_before_dek_unwrap() {
        use crate::app::storage_api::test::ReqInfo;
        use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, DeleteBucketOptions, MakeBucketOptions};
        use crate::app::storage_api::test::sse::{
            RecordingKmsKeyAuthorizer, SseDekProvider, SseError, TestAuthorizationHooks, reset_sse_dek_provider,
            set_sse_dek_provider_for_test,
        };
        use rustfs_kms::DataKey;
        use rustfs_kms::types::ObjectEncryptionContext;
        use rustfs_policy::policy::action::KmsAction;
        use std::sync::atomic::{AtomicUsize, Ordering};

        struct ProviderResetGuard;
        impl Drop for ProviderResetGuard {
            fn drop(&mut self) {
                reset_sse_dek_provider();
            }
        }

        #[derive(Clone, Copy)]
        enum DecryptOutcome {
            Ok,
            KeyNotFound,
            ServiceUnavailable,
        }

        struct CountingKmsProvider {
            decrypt_calls: Arc<AtomicUsize>,
            outcome: Arc<std::sync::Mutex<DecryptOutcome>>,
            plaintext_dek: [u8; 32],
        }

        #[async_trait::async_trait]
        impl SseDekProvider for CountingKmsProvider {
            async fn generate_sse_dek(
                &self,
                context: &ObjectEncryptionContext,
                kms_key_id: &str,
            ) -> Result<(DataKey, Vec<u8>), SseError> {
                let nonce = [0x11u8; 12];
                let wrapped = serde_json::to_vec(&serde_json::json!({
                    "key_id": "dek-test-copy",
                    "master_key_id": kms_key_id,
                    "key_spec": "AES_256",
                    "encrypted_key": self.plaintext_dek.to_vec(),
                    "nonce": nonce.to_vec(),
                    "encryption_context": context.encryption_context,
                    "created_at": "2026-01-01T00:00:00Z[UTC]",
                    "master_key_version": 1,
                }))
                .expect("serialize envelope");
                Ok((
                    DataKey {
                        plaintext_key: self.plaintext_dek,
                        nonce,
                    },
                    wrapped,
                ))
            }

            async fn decrypt_sse_dek(
                &self,
                _encrypted_dek: &[u8],
                kms_key_id: &str,
                _context: &ObjectEncryptionContext,
            ) -> Result<[u8; 32], SseError> {
                self.decrypt_calls.fetch_add(1, Ordering::SeqCst);
                let outcome = *self.outcome.lock().expect("outcome lock");
                match outcome {
                    DecryptOutcome::Ok => Ok(self.plaintext_dek),
                    DecryptOutcome::KeyNotFound => Err(SseError::internal(rustfs_kms::KmsError::key_not_found(kms_key_id))),
                    DecryptOutcome::ServiceUnavailable => Err(SseError::internal(rustfs_kms::KmsUnavailableError)),
                }
            }
        }

        let _reset = ProviderResetGuard;
        let decrypt_calls = Arc::new(AtomicUsize::new(0));
        let outcome = Arc::new(std::sync::Mutex::new(DecryptOutcome::Ok));
        let plaintext_dek = [0x5A; 32];
        set_sse_dek_provider_for_test(Arc::new(CountingKmsProvider {
            decrypt_calls: Arc::clone(&decrypt_calls),
            outcome: Arc::clone(&outcome),
            plaintext_dek,
        }));

        let store = crate::app::gating_test_env::shared_gating_ecstore().await;
        if current_app_context().is_none() {
            crate::app::runtime_sources::install_test_app_context(Arc::clone(&store)).await;
        }
        let ambient = current_app_context().expect("CopyObject KMS test requires an AppContext");
        let context = Arc::new(AppContext::new(Arc::clone(&store), ambient.iam(), ambient.kms()));
        let usecase = DefaultObjectUsecase::with_context(Some(context));
        let bucket = format!("copy-kms-preauth-{}", Uuid::new_v4());
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("create KMS copy test bucket");

        let source_key = "secret.bin";
        let payload = b"top-secret-copy-payload";
        let allowed_write_authorizer = RecordingKmsKeyAuthorizer::new(true);
        let write_principal = SseKmsPrincipal::new("writer".to_string(), None, false, HashMap::new(), HashMap::new())
            .with_test_hooks(Some(TestAuthorizationHooks {
                enforced: true,
                authorizer: allowed_write_authorizer,
            }));
        let material = sse_encryption(EncryptionRequest {
            bucket: &bucket,
            key: source_key,
            server_side_encryption: Some("aws:kms".to_string()),
            ssekms_key_id: Some("finance-key".to_string()),
            ssekms_context: None,
            sse_customer_algorithm: None,
            sse_customer_key: None,
            sse_customer_key_md5: None,
            content_size: payload.len() as i64,
            principal: Some(&write_principal),
        })
        .await
        .expect("encrypt test object")
        .expect("SSE-KMS material");
        let mut encrypted_meta = encryption_material_to_metadata(&material).expect("encryption metadata");
        let write_plan = WritePlan::new().with_encryption(material.write_encryption(None));
        let reader = HashReader::from_stream(
            std::io::Cursor::new(payload.to_vec()),
            payload.len() as i64,
            payload.len() as i64,
            None,
            None,
            false,
        )
        .expect("hash reader");
        let reader = write_plan.apply(reader, payload.len() as i64).expect("apply write plan");
        let mut src_reader = PutObjReader::new(reader);
        let src_opts = ObjectOptions {
            user_defined: encrypted_meta.clone(),
            ..Default::default()
        };
        make_boxed_future(|| store.put_object(&bucket, source_key, &mut src_reader, &src_opts))
            .await
            .expect("store encrypted source");

        // Also seed a corrupt-envelope SSE-KMS object to prove denied callers still get 403 with 0 KMS calls.
        let corrupt_key = "corrupt.bin";
        encrypted_meta.insert(
            rustfs_utils::http::object_encryption_keys::INTERNAL_ENCRYPTION_KEY_HEADER.to_string(),
            "not-valid-base64-envelope".to_string(),
        );
        let mut corrupt_reader = PutObjReader::from_vec(b"ciphertext-stub".to_vec());
        let corrupt_opts = ObjectOptions {
            user_defined: encrypted_meta,
            ..Default::default()
        };
        make_boxed_future(|| store.put_object(&bucket, corrupt_key, &mut corrupt_reader, &corrupt_opts))
            .await
            .expect("store corrupt SSE-KMS object");

        let envelope_for = |allowed: bool| -> (RequestEnvelope, Arc<RecordingKmsKeyAuthorizer>) {
            let authorizer = RecordingKmsKeyAuthorizer::new(allowed);
            let mut extensions = http::Extensions::new();
            extensions.insert(ReqInfo::default());
            extensions.insert(TestAuthorizationHooks {
                enforced: true,
                authorizer: Arc::clone(&authorizer) as _,
            });
            let head = crate::app::RequestHead {
                method: http::Method::PUT,
                uri: http::Uri::from_static("/bucket/dst"),
                headers: HeaderMap::new(),
                credentials: None,
                region: None,
                service: None,
            };
            (RequestEnvelope::from_parts(head, extensions), authorizer)
        };

        // 1. Unauthorized caller gets 403 AccessDenied with 0 KMS decrypt calls across healthy, deleted, unavailable, and corrupt states.
        for (label, src_key, mode) in [
            ("healthy", source_key, DecryptOutcome::Ok),
            ("key-deleted", source_key, DecryptOutcome::KeyNotFound),
            ("kms-unavailable", source_key, DecryptOutcome::ServiceUnavailable),
            ("corrupt-envelope", corrupt_key, DecryptOutcome::Ok),
        ] {
            *outcome.lock().expect("outcome lock") = mode;
            decrypt_calls.store(0, Ordering::SeqCst);
            let (envelope, authorizer) = envelope_for(false);
            let err = usecase
                .execute_copy_object_owned(envelope, copy_input(&bucket, src_key, "denied-dst.bin", None))
                .await
                .expect_err("unauthorized CopyObject must be denied before DEK unwrap");
            assert_eq!(err.code(), &S3ErrorCode::AccessDenied, "{label}: unexpected error {err:?}");
            assert_eq!(
                decrypt_calls.load(Ordering::SeqCst),
                0,
                "{label}: unauthorized CopyObject must never invoke KMS decrypt"
            );
            assert_eq!(
                authorizer.calls(),
                vec![(KmsAction::DecryptAction, "finance-key".to_string())],
                "{label}: must authorize kms:Decrypt on source key"
            );
        }

        // 2. Authorized caller reaches KMS decrypt and copies decrypted plaintext to destination.
        *outcome.lock().expect("outcome lock") = DecryptOutcome::Ok;
        decrypt_calls.store(0, Ordering::SeqCst);
        let (envelope, authorizer) = envelope_for(true);
        usecase
            .execute_copy_object_owned(envelope, copy_input(&bucket, source_key, "allowed-dst.bin", None))
            .await
            .expect("authorized CopyObject should succeed");
        assert_eq!(decrypt_calls.load(Ordering::SeqCst), 1, "authorized copy must unwrap DEK once");
        assert_eq!(authorizer.calls(), vec![(KmsAction::DecryptAction, "finance-key".to_string())]);
        assert_eq!(
            read_store_object_bytes(&store, &bucket, "allowed-dst.bin", &ObjectOptions::default()).await,
            payload
        );

        // 3. Authorized caller on deleted KMS key still observes KMS.NotFoundException (proving KMS was reached).
        *outcome.lock().expect("outcome lock") = DecryptOutcome::KeyNotFound;
        decrypt_calls.store(0, Ordering::SeqCst);
        let (envelope, _) = envelope_for(true);
        let err = usecase
            .execute_copy_object_owned(envelope, copy_input(&bucket, source_key, "missing-key-dst.bin", None))
            .await
            .expect_err("authorized CopyObject against deleted key must fail in KMS");
        assert_eq!(err.code(), &S3ErrorCode::Custom("KMS.NotFoundException".into()));
        assert_eq!(decrypt_calls.load(Ordering::SeqCst), 1);

        store
            .delete_bucket(
                &bucket,
                &DeleteBucketOptions {
                    force: true,
                    ..Default::default()
                },
            )
            .await
            .expect("clean up KMS copy test bucket");
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn copy_object_enforces_hoisted_preconditions_and_checksum_algorithm() {
        use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, DeleteBucketOptions, MakeBucketOptions};

        let (store, context) = real_store_test_context().await;
        let usecase = DefaultObjectUsecase::with_context(Some(context));
        let bucket = format!("copy-hoisted-cond-{}", Uuid::new_v4());
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("create bucket");

        let source_key = "src.txt";
        let payload = b"hoisted-copy-precondition-body";
        let mut reader = PutObjReader::from_vec(payload.to_vec());
        let seed_opts = ObjectOptions::default();
        let seeded = make_boxed_future(|| store.put_object(&bucket, source_key, &mut reader, &seed_opts))
            .await
            .expect("seed source object");
        let source_etag = seeded.etag.clone().expect("source etag");

        // 1. Hoisted x-amz-copy-source-if-match mismatch fails with 412 PreconditionFailed without creating dst.
        let mut mismatch_headers = HeaderMap::new();
        mismatch_headers.insert(
            "x-amz-copy-source-if-match",
            HeaderValue::from_static("\"00000000000000000000000000000000\""),
        );
        let err = usecase
            .execute_copy_object_owned(
                copy_envelope(mismatch_headers),
                copy_input(&bucket, source_key, "blocked-if-match.txt", None),
            )
            .await
            .expect_err("hoisted if-match mismatch must return 412");
        assert_eq!(err.code(), &S3ErrorCode::PreconditionFailed);

        // 2. Hoisted x-amz-copy-source-if-none-match matching ETag fails with 412.
        let mut none_match_headers = HeaderMap::new();
        none_match_headers.insert(
            "x-amz-copy-source-if-none-match",
            HeaderValue::from_str(&format!("\"{source_etag}\"")).expect("etag header"),
        );
        let err = usecase
            .execute_copy_object_owned(
                copy_envelope(none_match_headers),
                copy_input(&bucket, source_key, "blocked-if-none-match.txt", None),
            )
            .await
            .expect_err("hoisted if-none-match matching ETag must return 412");
        assert_eq!(err.code(), &S3ErrorCode::PreconditionFailed);

        // 3. Hoisted wildcard ETag conditions compare against the existing source.
        let mut match_star_headers = HeaderMap::new();
        match_star_headers.insert("x-amz-copy-source-if-match", HeaderValue::from_static("*"));
        usecase
            .execute_copy_object_owned(
                copy_envelope(match_star_headers),
                copy_input(&bucket, source_key, "allowed-if-match-star.txt", None),
            )
            .await
            .expect("wildcard if-match must match the existing source");
        let mut none_match_star_headers = HeaderMap::new();
        none_match_star_headers.insert("x-amz-copy-source-if-none-match", HeaderValue::from_static("*"));
        let err = usecase
            .execute_copy_object_owned(
                copy_envelope(none_match_star_headers),
                copy_input(&bucket, source_key, "blocked-if-none-match-star.txt", None),
            )
            .await
            .expect_err("wildcard if-none-match must match the existing source");
        assert_eq!(err.code(), &S3ErrorCode::PreconditionFailed);

        // 4. A future x-amz-copy-source-if-modified-since is ignored.
        let mut future_mod_headers = HeaderMap::new();
        future_mod_headers.insert(
            "x-amz-copy-source-if-modified-since",
            HeaderValue::from_static("Wed, 01 Jan 2098 00:00:00 GMT"),
        );
        usecase
            .execute_copy_object_owned(
                copy_envelope(future_mod_headers),
                copy_input(&bucket, source_key, "allowed-if-modified.txt", None),
            )
            .await
            .expect("future if-modified-since must be ignored");

        // 5. Hoisted x-amz-copy-source-if-unmodified-since in the past fails with 412.
        let mut past_unmod_headers = HeaderMap::new();
        past_unmod_headers.insert(
            "x-amz-copy-source-if-unmodified-since",
            HeaderValue::from_static("Mon, 01 Jan 2001 00:00:00 GMT"),
        );
        let err = usecase
            .execute_copy_object_owned(
                copy_envelope(past_unmod_headers),
                copy_input(&bucket, source_key, "blocked-if-unmodified.txt", None),
            )
            .await
            .expect_err("hoisted past if-unmodified-since must return 412");
        assert_eq!(err.code(), &S3ErrorCode::PreconditionFailed);

        // 6. Hoisted matching x-amz-copy-source-if-match + x-amz-checksum-algorithm succeeds and echoes checksum.
        let mut matching_headers = HeaderMap::new();
        matching_headers.insert(
            "x-amz-copy-source-if-match",
            HeaderValue::from_str(&format!("\"{source_etag}\"")).expect("etag header"),
        );
        matching_headers.insert("x-amz-checksum-algorithm", HeaderValue::from_static("SHA256"));
        let output = usecase
            .execute_copy_object_owned(copy_envelope(matching_headers), copy_input(&bucket, source_key, "allowed-dst.txt", None))
            .await
            .expect("hoisted matching precondition + checksum algorithm should succeed");
        let expected_sha256 = {
            use sha2::{Digest, Sha256};
            base64_simd::STANDARD.encode_to_string(Sha256::digest(payload))
        };
        assert_eq!(output.checksum_sha256.as_deref(), Some(expected_sha256.as_str()));

        store
            .delete_bucket(
                &bucket,
                &DeleteBucketOptions {
                    force: true,
                    ..Default::default()
                },
            )
            .await
            .expect("clean up hoisted copy precondition bucket");
    }

    /// Every record below describes deliveries of the seeded version. A local
    /// copy is a version no target has seen, on the same key or another one;
    /// an inbound replication copy updates the stored version, which keeps them.
    #[test]
    #[serial_test::serial]
    fn copy_object_carries_target_records_only_for_inbound_replication() {
        crate::app::gating_test_env::run_large_stack_test("copy-target-records", || async {
            use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};

            const ARN: &str = "arn:rustfs:replication::Target-1:bucket";

            let (store, context) = real_store_test_context().await;
            let bucket = format!("copy-target-records-{}", Uuid::new_v4().simple());
            store
                .make_bucket(
                    &bucket,
                    &MakeBucketOptions {
                        versioning_enabled: true,
                        ..Default::default()
                    },
                )
                .await
                .expect("create versioned bucket");
            let usecase = DefaultObjectUsecase::with_context(Some(Arc::clone(&context)));

            let record_suffixes = [
                format!("{}{ARN}", rustfs_utils::http::SUFFIX_REPLICATION_TARGET_VERSION_ARN_PREFIX),
                format!(
                    "{}{}-{ARN}",
                    rustfs_utils::http::SUFFIX_REPLICATION_TARGET_BEFORE_WRITE_PREFIX,
                    Uuid::new_v4()
                ),
                format!("{}{ARN}", rustfs_utils::http::SUFFIX_REPLICATION_RESET_ARN_PREFIX),
                format!("{}{ARN}", rustfs_utils::http::SUFFIX_REPLICATION_EXPIRED_RETENTION_ARN_PREFIX),
            ];
            let mut user_defined = HashMap::from([("x-amz-meta-owner".to_owned(), "source".to_owned())]);
            for suffix in &record_suffixes {
                insert_str(&mut user_defined, suffix, "recorded".to_owned());
            }
            let key = "source.bin";
            let seeded = store
                .put_object(
                    &bucket,
                    key,
                    &mut PutObjReader::from_vec(b"replicated generation".to_vec()),
                    &ObjectOptions {
                        versioned: true,
                        user_defined,
                        ..Default::default()
                    },
                )
                .await
                .expect("seed replicated version");
            let seeded_version = seeded.version_id.expect("seeded version id").to_string();
            let recorded = |info: &ObjectInfo| {
                record_suffixes
                    .iter()
                    .filter(|suffix| rustfs_utils::http::contains_key_str(&info.user_defined, suffix))
                    .cloned()
                    .collect::<Vec<_>>()
            };
            assert_eq!(
                recorded(&locked_replica_info(&store, &bucket, key, &seeded_version).await),
                record_suffixes
            );

            for destination in [key, "elsewhere.bin"] {
                let copied = Box::pin(usecase.execute_copy_object_owned(
                    copy_envelope(HeaderMap::new()),
                    copy_input(&bucket, key, destination, Some(seeded_version.clone())),
                ))
                .await
                .expect("copy the replicated version");
                let copied_version = copied.version_id.expect("copied version id");
                assert_ne!(copied_version, seeded_version);
                let copied = locked_replica_info(&store, &bucket, destination, &copied_version).await;
                assert_eq!(copied.user_defined.get("x-amz-meta-owner").map(String::as_str), Some("source"));
                assert_eq!(recorded(&copied), Vec::<String>::new(), "{destination} inherited target records");
            }

            set_policy(&bucket, ALLOW_ALL).await;
            replication_copy(
                &usecase,
                &bucket,
                ReplicationCopy {
                    key,
                    version_id: &seeded_version,
                    authorized: true,
                    headers: source_headers(true, None, None),
                    retention: None,
                    legal_hold: None,
                    rewrites_object: false,
                },
            )
            .await
            .expect("inbound replication copy");
            assert_eq!(
                recorded(&locked_replica_info(&store, &bucket, key, &seeded_version).await),
                record_suffixes,
                "an inbound replication copy must keep the version's own records"
            );
        });
    }

    const LOCK_T_OLD: &str = "2026-01-01T00:00:00Z";
    const LOCK_T_NEW: &str = "2099-01-01T00:00:00Z";

    async fn seed_locked_replica(store: &ECStore, bucket: &str, key: &str, payload: &[u8], lock: &[(&str, &str)]) -> ObjectInfo {
        seed_replica_at(store, bucket, key, payload, lock, None).await
    }

    /// `mod_time` backdates the version past any bucket default retention
    /// period, so only its own lock metadata can lock it.
    async fn seed_replica_at(
        store: &ECStore,
        bucket: &str,
        key: &str,
        payload: &[u8],
        lock: &[(&str, &str)],
        mod_time: Option<OffsetDateTime>,
    ) -> ObjectInfo {
        use rustfs_utils::http::metadata_compat::{SUFFIX_OBJECTLOCK_LEGALHOLD_TIMESTAMP, SUFFIX_OBJECTLOCK_RETENTION_TIMESTAMP};

        let mut user_defined: HashMap<String, String> = lock
            .iter()
            .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
            .collect();
        user_defined.insert("content-type".to_owned(), "text/plain".to_owned());
        insert_str(&mut user_defined, SUFFIX_OBJECTLOCK_RETENTION_TIMESTAMP, LOCK_T_OLD.to_owned());
        insert_str(&mut user_defined, SUFFIX_OBJECTLOCK_LEGALHOLD_TIMESTAMP, LOCK_T_OLD.to_owned());
        store
            .put_object(
                bucket,
                key,
                &mut PutObjReader::from_vec(payload.to_vec()),
                &ObjectOptions {
                    versioned: true,
                    user_defined,
                    mod_time,
                    ..Default::default()
                },
            )
            .await
            .expect("seed locked replica version")
    }

    async fn locked_replica_info(store: &ECStore, bucket: &str, key: &str, version_id: &str) -> ObjectInfo {
        store
            .get_object_info(
                bucket,
                key,
                &ObjectOptions {
                    versioned: true,
                    version_id: Some(version_id.to_owned()),
                    ..Default::default()
                },
            )
            .await
            .expect("load replica version")
    }

    fn lock_value<'a>(info: &'a ObjectInfo, name: &str) -> Option<&'a str> {
        info.user_defined.get(name).map(String::as_str)
    }

    const ALLOW_ALL: &str =
        r#"{"Effect":"Allow","Principal":{"AWS":"*"},"Action":["s3:*"],"Resource":["arn:aws:s3:::BUCKET/*"]}"#;
    const DENY_BYPASS: &str = r#"{"Effect":"Deny","Principal":{"AWS":"*"},"Action":["s3:BypassGovernanceRetention"],"Resource":["arn:aws:s3:::BUCKET/*"]}"#;

    async fn set_policy(bucket: &str, statements: &str) {
        let policy_json = format!(r#"{{"Version":"2012-10-17","Statement":[{statements}]}}"#).replace("BUCKET", bucket);
        let mut metadata = (*crate::storage::get_bucket_metadata(bucket)
            .await
            .expect("load bucket metadata"))
        .clone();
        metadata.policy_config = Some(serde_json::from_str(&policy_json).expect("parse bucket policy"));
        metadata.policy_config_json = policy_json.into_bytes();
        crate::storage::storage_api::set_bucket_metadata(bucket.to_owned(), metadata)
            .await
            .expect("publish bucket policy");
    }

    // The headers a MinIO source sends with a metadata-only replication copy.
    fn source_headers(replication_request: bool, retention_timestamp: Option<&str>, hold_timestamp: Option<&str>) -> HeaderMap {
        let mut headers = HeaderMap::new();
        if replication_request {
            headers.insert("x-minio-source-replication-request", HeaderValue::from_static("true"));
        }
        headers.insert("x-amz-bucket-replication-status", HeaderValue::from_static("REPLICA"));
        headers.insert("x-minio-source-mtime", HeaderValue::from_static("2001-01-01T00:00:00Z"));
        for (name, timestamp) in [
            ("x-minio-source-replication-retention-timestamp", retention_timestamp),
            ("x-minio-source-replication-legalhold-timestamp", hold_timestamp),
        ] {
            if let Some(timestamp) = timestamp {
                headers.insert(name, HeaderValue::from_str(timestamp).expect("timestamp header"));
            }
        }
        headers
    }

    struct ReplicationCopy<'a> {
        key: &'a str,
        version_id: &'a str,
        authorized: bool,
        headers: HeaderMap,
        retention: Option<(&'a str, &'a str)>,
        legal_hold: Option<&'a str>,
        // An SSE-C destination forces a full rewrite instead of the
        // metadata-only commit.
        rewrites_object: bool,
    }

    async fn replication_copy(
        usecase: &DefaultObjectUsecase,
        bucket: &str,
        request: ReplicationCopy<'_>,
    ) -> S3Result<CopyObjectWriteOutput> {
        let mut envelope = copy_envelope(request.headers);
        envelope.install_req_info(crate::storage::req_info::ReqInfo {
            bucket: Some(bucket.to_owned()),
            object: Some(request.key.to_owned()),
            version_id: Some(request.version_id.to_owned()),
            replication_request_authorized: request.authorized,
            ..Default::default()
        });
        let mut input = copy_input(bucket, request.key, request.key, Some(request.version_id.to_owned()));
        input.version_id = Some(request.version_id.to_owned());
        input.tagging_directive = Some("REPLACE".to_owned());
        if let Some((mode, retain_until)) = request.retention {
            input.object_lock_mode = Some(mode.to_owned());
            input.object_lock_retain_until_date = Some(
                OffsetDateTime::parse(retain_until, &time::format_description::well_known::Rfc3339).expect("valid RFC3339 date"),
            );
        }
        input.object_lock_legal_hold_status = request.legal_hold.map(str::to_owned);
        if request.rewrites_object {
            input.sse_customer_algorithm = Some("AES256".to_owned());
            input.sse_customer_key = Some("KioqKioqKioqKioqKioqKioqKioqKioqKioqKioqKio=".to_owned());
            input.sse_customer_key_md5 = Some("SaaDheEjzuynJH8eW6AEpQ==".to_owned());
        }
        Box::pin(usecase.execute_copy_object_owned(envelope, input)).await
    }

    /// A MinIO source replicates a retention or legal-hold change as a
    /// metadata-only self-copy of the version. A locked replica takes it under
    /// the rules of the replication PUT; each rejected request below differs
    /// from an admitted one in a single respect.
    #[test]
    #[serial_test::serial]
    fn replication_copy_updates_locked_replica_only_with_valid_source_lock_decision() {
        crate::app::gating_test_env::run_large_stack_test("replication-copy-worm", || async {
            use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};
            use rustfs_utils::http::metadata_compat::{
                SUFFIX_OBJECTLOCK_LEGALHOLD_TIMESTAMP, SUFFIX_OBJECTLOCK_RETENTION_TIMESTAMP, get_str,
            };

            let (store, context) = real_store_test_context().await;
            let bucket = format!("repl-copy-worm-{}", Uuid::new_v4().simple());
            store
                .make_bucket(
                    &bucket,
                    &MakeBucketOptions {
                        lock_enabled: true,
                        ..Default::default()
                    },
                )
                .await
                .expect("create Object Lock bucket");
            let usecase = DefaultObjectUsecase::with_context(Some(Arc::clone(&context)));
            set_policy(&bucket, ALLOW_ALL).await;

            let compliance_key = "compliance-evidence.bin";
            let compliance_payload = b"original compliance evidence";
            let seeded_compliance = seed_locked_replica(
                &store,
                &bucket,
                compliance_key,
                compliance_payload,
                &[
                    (AMZ_OBJECT_LOCK_MODE_LOWER, "COMPLIANCE"),
                    (AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE_LOWER, "2099-01-01T00:00:00Z"),
                    (AMZ_OBJECT_LOCK_LEGAL_HOLD_LOWER, "ON"),
                ],
            )
            .await;
            let compliance_vid = seeded_compliance.version_id.expect("compliance version id").to_string();
            let compliance_extension = Some(("COMPLIANCE", "2100-01-01T00:00:00Z"));
            let both_timestamps = || source_headers(true, Some(LOCK_T_NEW), Some(LOCK_T_NEW));

            // 1. Rejected: the admitted request of step 2 with one thing changed.
            let rejected = [
                (
                    "replication headers the caller is not authorized to send",
                    false,
                    both_timestamps(),
                    compliance_extension,
                    Some("OFF"),
                ),
                (
                    "no replication request marker",
                    true,
                    source_headers(false, Some(LOCK_T_NEW), Some(LOCK_T_NEW)),
                    compliance_extension,
                    Some("OFF"),
                ),
                (
                    "no source retention timestamp",
                    true,
                    source_headers(true, None, Some(LOCK_T_NEW)),
                    compliance_extension,
                    Some("OFF"),
                ),
                (
                    "no source legal-hold timestamp",
                    true,
                    source_headers(true, Some(LOCK_T_NEW), None),
                    compliance_extension,
                    Some("OFF"),
                ),
                (
                    "shortened COMPLIANCE retention",
                    true,
                    both_timestamps(),
                    Some(("COMPLIANCE", "2098-01-01T00:00:00Z")),
                    Some("ON"),
                ),
                (
                    "COMPLIANCE downgraded to GOVERNANCE",
                    true,
                    both_timestamps(),
                    Some(("GOVERNANCE", "2100-01-01T00:00:00Z")),
                    Some("ON"),
                ),
                ("removed COMPLIANCE retention", true, both_timestamps(), None, Some("ON")),
                ("legal hold dropped without a status", true, both_timestamps(), compliance_extension, None),
            ];
            for (case, authorized, headers, retention, legal_hold) in rejected {
                let err = replication_copy(
                    &usecase,
                    &bucket,
                    ReplicationCopy {
                        key: compliance_key,
                        version_id: &compliance_vid,
                        authorized,
                        headers,
                        retention,
                        legal_hold,
                        rewrites_object: false,
                    },
                )
                .await
                .expect_err(case);
                // Without replication authorization the request may not even
                // address the destination version.
                let expected = if authorized {
                    S3ErrorCode::AccessDenied
                } else {
                    S3ErrorCode::InvalidArgument
                };
                assert_eq!(err.code(), &expected, "{case}");
            }
            let untouched = locked_replica_info(&store, &bucket, compliance_key, &compliance_vid).await;
            assert_eq!(
                untouched.user_defined, seeded_compliance.user_defined,
                "rejected copies must not change the replica"
            );
            assert_eq!(untouched.mod_time, seeded_compliance.mod_time);

            // 2. Admitted: COMPLIANCE extension with a legal-hold release.
            replication_copy(
                &usecase,
                &bucket,
                ReplicationCopy {
                    key: compliance_key,
                    version_id: &compliance_vid,
                    authorized: true,
                    headers: both_timestamps(),
                    retention: compliance_extension,
                    legal_hold: Some("OFF"),
                    rewrites_object: false,
                },
            )
            .await
            .expect("a COMPLIANCE extension with a legal-hold release reaches the locked replica");
            let updated = locked_replica_info(&store, &bucket, compliance_key, &compliance_vid).await;
            assert_eq!(lock_value(&updated, AMZ_OBJECT_LOCK_MODE_LOWER), Some("COMPLIANCE"));
            assert_eq!(
                lock_value(&updated, AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE_LOWER),
                Some("2100-01-01T00:00:00Z")
            );
            assert_eq!(lock_value(&updated, AMZ_OBJECT_LOCK_LEGAL_HOLD_LOWER), Some("OFF"));
            assert_eq!(
                get_str(&updated.user_defined, SUFFIX_OBJECTLOCK_RETENTION_TIMESTAMP).as_deref(),
                Some(LOCK_T_NEW)
            );
            assert_eq!(
                get_str(&updated.user_defined, SUFFIX_OBJECTLOCK_LEGALHOLD_TIMESTAMP).as_deref(),
                Some(LOCK_T_NEW)
            );
            assert_eq!(updated.etag, seeded_compliance.etag);
            assert_eq!(updated.mod_time, seeded_compliance.mod_time, "a locked version keeps its mod_time");
            assert_eq!(updated.size, seeded_compliance.size);
            assert_eq!(
                read_store_object_bytes(
                    &store,
                    &bucket,
                    compliance_key,
                    &ObjectOptions {
                        versioned: true,
                        version_id: Some(compliance_vid.clone()),
                        ..Default::default()
                    },
                )
                .await,
                compliance_payload,
                "a locked version keeps its payload"
            );

            // 3. GOVERNANCE: extending needs no bypass; shortening needs the
            //    caller's own s3:BypassGovernanceRetention.
            let governance_key = "governance-evidence.bin";
            let seeded_governance = seed_locked_replica(
                &store,
                &bucket,
                governance_key,
                b"original governance evidence",
                &[
                    (AMZ_OBJECT_LOCK_MODE_LOWER, "GOVERNANCE"),
                    (AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE_LOWER, "2099-01-01T00:00:00Z"),
                ],
            )
            .await;
            let governance_vid = seeded_governance.version_id.expect("governance version id").to_string();
            let governance_copy = |retain_until: &'static str| ReplicationCopy {
                key: governance_key,
                version_id: &governance_vid,
                authorized: true,
                headers: source_headers(true, Some(LOCK_T_NEW), None),
                retention: Some(("GOVERNANCE", retain_until)),
                legal_hold: None,
                rewrites_object: false,
            };

            set_policy(&bucket, &format!("{ALLOW_ALL},{DENY_BYPASS}")).await;
            let err = replication_copy(&usecase, &bucket, governance_copy("2098-01-01T00:00:00Z"))
                .await
                .expect_err("shortening GOVERNANCE without BypassGovernanceRetention must be denied");
            assert_eq!(err.code(), &S3ErrorCode::AccessDenied);
            replication_copy(&usecase, &bucket, governance_copy("2100-01-01T00:00:00Z"))
                .await
                .expect("a GOVERNANCE extension reaches the locked replica without bypass");
            let extended = locked_replica_info(&store, &bucket, governance_key, &governance_vid).await;
            assert_eq!(
                lock_value(&extended, AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE_LOWER),
                Some("2100-01-01T00:00:00Z")
            );
            assert_eq!(extended.mod_time, seeded_governance.mod_time);

            set_policy(&bucket, ALLOW_ALL).await;
            replication_copy(&usecase, &bucket, governance_copy("2098-01-01T00:00:00Z"))
                .await
                .expect("shortening GOVERNANCE with BypassGovernanceRetention updates the replica");
            let shortened = locked_replica_info(&store, &bucket, governance_key, &governance_vid).await;
            assert_eq!(lock_value(&shortened, AMZ_OBJECT_LOCK_MODE_LOWER), Some("GOVERNANCE"));
            assert_eq!(
                lock_value(&shortened, AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE_LOWER),
                Some("2098-01-01T00:00:00Z")
            );
            assert_eq!(shortened.etag, seeded_governance.etag);
            assert_eq!(shortened.mod_time, seeded_governance.mod_time);

            // 4. A copy that rewrites the object commits without the request's
            //    lock state. The caller's bypass permission must not turn it
            //    into a retention clear: the locked version stays as it is.
            let err = replication_copy(
                &usecase,
                &bucket,
                ReplicationCopy {
                    rewrites_object: true,
                    ..governance_copy("2100-01-01T00:00:00Z")
                },
            )
            .await
            .expect_err("a rewriting replication copy onto a locked version must be denied");
            assert_eq!(err.code(), &S3ErrorCode::AccessDenied);
            let kept = locked_replica_info(&store, &bucket, governance_key, &governance_vid).await;
            assert_eq!(kept.user_defined, shortened.user_defined, "a denied rewrite must not change the replica");
            assert_eq!(kept.etag, seeded_governance.etag);

            // 5. A version locked only by a legal hold: the request keeps the
            //    hold ON, so the handler admits it, but the rewrite must not
            //    commit a version that silently drops the hold.
            let held_key = "held-evidence.bin";
            let seeded_held = seed_locked_replica(
                &store,
                &bucket,
                held_key,
                b"original held evidence",
                &[(AMZ_OBJECT_LOCK_LEGAL_HOLD_LOWER, "ON")],
            )
            .await;
            let held_vid = seeded_held.version_id.expect("held version id").to_string();
            let err = replication_copy(
                &usecase,
                &bucket,
                ReplicationCopy {
                    key: held_key,
                    version_id: &held_vid,
                    authorized: true,
                    headers: both_timestamps(),
                    retention: None,
                    legal_hold: Some("ON"),
                    rewrites_object: true,
                },
            )
            .await
            .expect_err("a rewriting replication copy onto a held version must be denied");
            assert_eq!(err.code(), &S3ErrorCode::AccessDenied);
            let still_held = locked_replica_info(&store, &bucket, held_key, &held_vid).await;
            assert_eq!(lock_value(&still_held, AMZ_OBJECT_LOCK_LEGAL_HOLD_LOWER), Some("ON"));
            assert_eq!(still_held.user_defined, seeded_held.user_defined);
            assert_eq!(still_held.etag, seeded_held.etag);
        });
    }

    /// Bucket default retention is applied when a version is created. A
    /// replication copy that carries the source's retention decision updates
    /// an existing version and must not mint a fresh default retention the
    /// source never had.
    #[test]
    #[serial_test::serial]
    fn replication_copy_with_retention_decision_does_not_apply_bucket_default_retention() {
        crate::app::gating_test_env::run_large_stack_test("replication-copy-default-retention", || async {
            use crate::app::storage_api::test::bucket::metadata::OBJECT_LOCK_CONFIG;
            use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};

            let (store, context) = real_store_test_context().await;
            let bucket = format!("repl-copy-default-{}", Uuid::new_v4().simple());
            store
                .make_bucket(
                    &bucket,
                    &MakeBucketOptions {
                        lock_enabled: true,
                        ..Default::default()
                    },
                )
                .await
                .expect("create Object Lock bucket");
            metadata_sys::update(
                &bucket,
                OBJECT_LOCK_CONFIG,
                b"<ObjectLockConfiguration><ObjectLockEnabled>Enabled</ObjectLockEnabled><Rule><DefaultRetention><Mode>COMPLIANCE</Mode><Days>1</Days></DefaultRetention></Rule></ObjectLockConfiguration>".to_vec(),
            )
            .await
            .expect("install bucket default retention");
            set_policy(&bucket, ALLOW_ALL).await;
            let usecase = DefaultObjectUsecase::with_context(Some(Arc::clone(&context)));
            // Older than the default retention period: only the version's own
            // lock metadata can lock it.
            let created = Some(
                OffsetDateTime::parse("2020-01-01T00:00:00Z", &time::format_description::well_known::Rfc3339)
                    .expect("valid RFC3339 date"),
            );

            // (key, seeded lock, request legal hold, request headers)
            let cases = [
                // The source cleared its retention; nothing locks the replica.
                ("cleared.bin", None, None, source_headers(true, Some(LOCK_T_NEW), None)),
                // A legal-hold-only change; the hold locks the replica.
                (
                    "held.bin",
                    Some((AMZ_OBJECT_LOCK_LEGAL_HOLD_LOWER, "ON")),
                    Some("ON"),
                    source_headers(true, Some(LOCK_T_NEW), Some(LOCK_T_NEW)),
                ),
            ];
            for (key, seeded_lock, legal_hold, headers) in cases {
                let lock: Vec<(&str, &str)> = seeded_lock.into_iter().collect();
                let seeded = seed_replica_at(&store, &bucket, key, b"replica body", &lock, created).await;
                let version_id = seeded.version_id.expect("replica version id").to_string();
                replication_copy(
                    &usecase,
                    &bucket,
                    ReplicationCopy {
                        key,
                        version_id: &version_id,
                        authorized: true,
                        headers,
                        retention: None,
                        legal_hold,
                        rewrites_object: false,
                    },
                )
                .await
                .unwrap_or_else(|err| panic!("{key}: replication copy should be admitted: {err}"));

                let info = locked_replica_info(&store, &bucket, key, &version_id).await;
                assert_eq!(lock_value(&info, AMZ_OBJECT_LOCK_MODE_LOWER), None, "{key}: no retention mode");
                assert_eq!(
                    lock_value(&info, AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE_LOWER),
                    None,
                    "{key}: no retain-until date"
                );
                assert_eq!(lock_value(&info, AMZ_OBJECT_LOCK_LEGAL_HOLD_LOWER), legal_hold, "{key}: legal hold");
            }
        });
    }

    /// The request a MinIO source sends for a metadata-only replication copy,
    /// through the whole request path: signed headers, authorization, handler.
    #[tokio::test]
    #[serial_test::serial]
    async fn minio_replication_copy_request_updates_locked_replica_through_the_gateway() {
        use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};

        let (store, context) = real_store_test_context().await;
        let slot = crate::app::runtime_sources::ServerContextSlot::new();
        assert!(slot.install(Arc::clone(&context)));
        let gateway = crate::server::TestGateway::over(&context, slot);
        let bucket = format!("repl-copy-wire-{}", Uuid::new_v4().simple());
        store
            .make_bucket(
                &bucket,
                &MakeBucketOptions {
                    lock_enabled: true,
                    ..Default::default()
                },
            )
            .await
            .expect("create Object Lock bucket");

        let retained_key = "retained.txt";
        let seeded_retained = seed_locked_replica(
            &store,
            &bucket,
            retained_key,
            b"retained replica",
            &[
                (AMZ_OBJECT_LOCK_MODE_LOWER, "GOVERNANCE"),
                (AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE_LOWER, "2099-01-01T00:00:00Z"),
            ],
        )
        .await;
        let retained_vid = seeded_retained.version_id.expect("retained version id").to_string();
        let held_key = "held.txt";
        let seeded_held =
            seed_locked_replica(&store, &bucket, held_key, b"held replica", &[(AMZ_OBJECT_LOCK_LEGAL_HOLD_LOWER, "ON")]).await;
        let held_vid = seeded_held.version_id.expect("held version id").to_string();

        let send = |key: &'static str, version_id: String, replication_request: bool, lock: Vec<(&'static str, &'static str)>| {
            let mut headers = vec![
                ("x-amz-copy-source", format!("{bucket}/{key}?versionId={version_id}")),
                ("x-amz-tagging-directive", "REPLACE".to_owned()),
                ("x-amz-bucket-replication-status", "REPLICA".to_owned()),
                ("x-minio-source-mtime", "2001-01-01T00:00:00.123456789Z".to_owned()),
                ("content-type", "text/plain".to_owned()),
            ];
            if replication_request {
                headers.push(("x-minio-source-replication-request", "true".to_owned()));
            }
            headers.extend(lock.into_iter().map(|(name, value)| (name, value.to_owned())));
            let target = format!("/{bucket}/{key}?versionId={version_id}");
            let gateway = &gateway;
            async move { gateway.signed(Method::PUT, &target, headers, Bytes::new()).await }
        };
        let extension = vec![
            ("x-amz-object-lock-mode", "GOVERNANCE"),
            ("x-amz-object-lock-retain-until-date", "2100-01-01T00:00:00.000Z"),
            ("x-minio-source-replication-retention-timestamp", "2099-01-01T00:00:00.123456789Z"),
        ];

        // Without the replication request marker the same headers are an
        // ordinary overwrite of a retained version.
        let refused = send(retained_key, retained_vid.clone(), false, extension.clone())
            .await
            .expect("unmarked copy response");
        assert_eq!(refused.status(), http::StatusCode::FORBIDDEN);
        let untouched = locked_replica_info(&store, &bucket, retained_key, &retained_vid).await;
        assert_eq!(
            lock_value(&untouched, AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE_LOWER),
            Some("2099-01-01T00:00:00Z")
        );

        let extended = send(retained_key, retained_vid.clone(), true, extension)
            .await
            .expect("retention extension response");
        assert_eq!(extended.status(), http::StatusCode::OK);
        let info = locked_replica_info(&store, &bucket, retained_key, &retained_vid).await;
        assert_eq!(lock_value(&info, AMZ_OBJECT_LOCK_MODE_LOWER), Some("GOVERNANCE"));
        assert_eq!(lock_value(&info, AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE_LOWER), Some("2100-01-01T00:00:00Z"));
        assert_eq!(info.etag, seeded_retained.etag);
        assert_eq!(info.mod_time, seeded_retained.mod_time, "a locked version keeps its mod_time");

        let released = send(
            held_key,
            held_vid.clone(),
            true,
            vec![
                ("x-amz-object-lock-legal-hold", "OFF"),
                ("x-minio-source-replication-legalhold-timestamp", "2099-01-01T00:00:00.123456789Z"),
            ],
        )
        .await
        .expect("legal-hold release response");
        assert_eq!(released.status(), http::StatusCode::OK);
        let info = locked_replica_info(&store, &bucket, held_key, &held_vid).await;
        assert_eq!(lock_value(&info, AMZ_OBJECT_LOCK_LEGAL_HOLD_LOWER), Some("OFF"));
        assert_eq!(info.mod_time, seeded_held.mod_time);
    }

    #[test]
    fn hoisted_bucket_key_enabled_header_reaches_copy_input() {
        let mut headers = HeaderMap::new();
        headers.insert(rustfs_sse::BUCKET_KEY_HEADER, HeaderValue::from_static("true"));
        let mut input = CopyObjectWriteInput::default();
        apply_hoisted_copy_headers(&mut input, &headers).expect("hoisted bucket-key-enabled header must apply");
        assert_eq!(input.bucket_key_enabled, Some(true));

        let mut decoded = CopyObjectWriteInput {
            bucket_key_enabled: Some(false),
            ..Default::default()
        };
        apply_hoisted_copy_headers(&mut decoded, &headers).expect("decoded DTO values take precedence");
        assert_eq!(decoded.bucket_key_enabled, Some(false));

        let mut invalid = HeaderMap::new();
        invalid.insert(rustfs_sse::BUCKET_KEY_HEADER, HeaderValue::from_static("on"));
        let err = apply_hoisted_copy_headers(&mut CopyObjectWriteInput::default(), &invalid)
            .expect_err("an invalid boolean header must be rejected");
        assert_eq!(err.code(), &S3ErrorCode::InvalidArgument);
    }

    #[test]
    #[serial_test::serial]
    fn copy_object_tagging_directives_preserve_or_rotate_tag_revision_and_clear_explicit_tag_clear() {
        crate::app::gating_test_env::run_large_stack_test("copy-object-tag-revision-directives", || async {
            use crate::app::storage_api::test::contract::bucket::{
                BucketOperations as _, DeleteBucketOptions, MakeBucketOptions,
            };

            let (store, context) = real_store_test_context().await;
            let bucket = format!("copy-tag-rev-{}", Uuid::new_v4().simple());
            store
                .make_bucket(&bucket, &MakeBucketOptions::default())
                .await
                .expect("create bucket");
            set_policy(&bucket, ALLOW_ALL).await;
            let usecase = DefaultObjectUsecase::with_context(Some(Arc::clone(&context)));
            let incarnation = Uuid::new_v4();
            let plain = ObjectOptions::default();

            let mut reader = PutObjReader::from_vec(b"hello-tags".to_vec());
            store.put_object(&bucket, "src", &mut reader, &plain).await.expect("put src");
            // Two tag writes ensure TAG_REVISION_SUFFIX is present on disk.
            store.put_object_tags(&bucket, "src", "a=1", &plain).await.unwrap();
            let tagged = store.put_object_tags(&bucket, "src", "a=1", &plain).await.unwrap();
            let rev_before = tagged.tag_revision(incarnation).unwrap();

            let env_for = |dst_key: &str| {
                let mut env = copy_envelope(HeaderMap::new());
                env.install_req_info(crate::storage::req_info::ReqInfo {
                    bucket: Some(bucket.clone()),
                    object: Some(dst_key.to_owned()),
                    ..Default::default()
                });
                env
            };

            // 1. MetadataDirective=REPLACE + TaggingDirective=COPY preserves tag_revision.
            let meta_replace_input = CopyObjectWriteInput {
                metadata_directive: Some("REPLACE".to_owned()),
                metadata: Some(HashMap::from([("note".to_owned(), "updated".to_owned())])),
                tagging_directive: Some("COPY".to_owned()),
                ..copy_input(&bucket, "src", "src", None)
            };
            usecase
                .execute_copy_object_owned(env_for("src"), meta_replace_input)
                .await
                .expect("metadata replace with tag copy");
            let after_meta_replace = store.get_object_info(&bucket, "src", &plain).await.unwrap();
            assert_eq!(after_meta_replace.user_tags.as_str(), "a=1");
            assert_eq!(after_meta_replace.tag_revision(incarnation), Some(rev_before));

            // 2. TaggingDirective=REPLACE with identical tags rotates tag_revision.
            let replace_same_input = CopyObjectWriteInput {
                tagging_directive: Some("REPLACE".to_owned()),
                tagging: Some("a=1".to_owned()),
                ..copy_input(&bucket, "src", "src", None)
            };
            usecase
                .execute_copy_object_owned(env_for("src"), replace_same_input)
                .await
                .expect("tagging replace with identical tags");
            let after_replace_same = store.get_object_info(&bucket, "src", &plain).await.unwrap();
            let rev_after_same = after_replace_same.tag_revision(incarnation).unwrap();
            assert_eq!(after_replace_same.user_tags.as_str(), "a=1");
            assert_ne!(rev_after_same, rev_before);

            // 3. DeleteObjectTagging sets explicit_tag_clear=true; copying to a new key with
            //    TaggingDirective=REPLACE and empty tagging clears explicit_tag_clear so
            //    AMZ_OBJECT_TAGGING="" is not leaked onto the destination.
            let cleared = store.delete_object_tags(&bucket, "src", &plain).await.unwrap();
            assert!(cleared.explicit_tag_clear);
            let cleared_rev = cleared.tag_revision(incarnation).unwrap();

            let copy_to_new = CopyObjectWriteInput {
                tagging_directive: Some("REPLACE".to_owned()),
                tagging: Some(String::new()),
                ..copy_input(&bucket, "src", "dst", None)
            };
            usecase
                .execute_copy_object_owned(env_for("dst"), copy_to_new)
                .await
                .expect("copy cleared object to new key with REPLACE empty tags");
            let dst_info = store.get_object_info(&bucket, "dst", &plain).await.unwrap();
            assert!(!dst_info.explicit_tag_clear, "new key must not inherit explicit_tag_clear");
            assert!(!dst_info.user_defined.contains_key(AMZ_OBJECT_TAGGING));

            // 4. In-place TaggingDirective=REPLACE with empty tags on a cleared object rotates tag_revision.
            let clear_inplace = CopyObjectWriteInput {
                tagging_directive: Some("REPLACE".to_owned()),
                tagging: Some(String::new()),
                ..copy_input(&bucket, "src", "src", None)
            };
            usecase
                .execute_copy_object_owned(env_for("src"), clear_inplace)
                .await
                .expect("in-place clear with REPLACE empty tags");
            let src_after_clear = store.get_object_info(&bucket, "src", &plain).await.unwrap();
            assert!(!src_after_clear.explicit_tag_clear);
            assert_ne!(src_after_clear.tag_revision(incarnation).unwrap(), cleared_rev);

            store
                .delete_bucket(
                    &bucket,
                    &DeleteBucketOptions {
                        force: true,
                        ..Default::default()
                    },
                )
                .await
                .expect("clean up bucket");
        });
    }
}
