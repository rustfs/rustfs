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

//! Cross-cutting helpers shared by the object use-case modules.

use super::*;
use crate::app::RequestEnvelope;
use crate::app::storage_api::object_usecase::access::authorize_missing_object_disclosure;
use crate::app::storage_api::object_usecase::bucket::replication::{
    ProxyTargetClient, ReplicateDecision, get_proxy_write_targets, get_read_proxy_targets,
};
use crate::on_demand_migration::{OdmStateError, PolicyConfig, SourceErrorPolicy, SourceHead};
use rustfs_gateway_types::ChecksumAlgorithm;
use rustfs_s3_client::constants::{X_AMZ_DELETE_MARKER, X_AMZ_VERSION_ID};
use rustfs_s3_types::{S3Error, S3ErrorCode, S3Result, StdError, s3_error};
use rustfs_utils::http::headers::AMZ_ENCRYPTION_KMS;

pub(super) const RUSTFS_EXPECTED_CURRENT_VERSION_ID: &str = "x-rustfs-expected-current-version-id";

pub(super) type S3StdError = Box<dyn std::error::Error + Send + Sync + 'static>;

pub(super) async fn object_metadata_action_allowed(req: &RequestEnvelope, action: S3Action) -> S3Result<bool> {
    // Metadata permissions still bind the owner when a policy explicitly denies them.
    let mut probe = req.fork_for_authorization();
    let Some(info) = probe.req_info_mut() else {
        return Ok(false);
    };
    info.suppress_denial_log = true;
    info.suppress_denial_audit = true;
    match authorize_request(&mut probe, Action::S3Action(action)).await {
        Ok(()) => Ok(true),
        Err(err) if err.code() == &S3ErrorCode::AccessDenied => Ok(false),
        Err(err) => Err(err),
    }
}

pub(super) async fn readable_object_tag_count(
    req: &RequestEnvelope,
    user_tags: &str,
    version_requested: bool,
    replication_check: bool,
) -> S3Result<Option<i32>> {
    if user_tags.is_empty() {
        return Ok(None);
    }
    let count = decode_tags(user_tags).len();
    let action = if version_requested {
        S3Action::GetObjectVersionTaggingAction
    } else {
        S3Action::GetObjectTaggingAction
    };
    if count == 0 || !(replication_check || object_metadata_action_allowed(req, action).await?) {
        return Ok(None);
    }
    i32::try_from(count)
        .map(Some)
        .map_err(|_| s3_error!(InternalError, "Stored object tag count exceeds the response limit"))
}

pub(super) async fn read_answer<T>(
    bucket: &str,
    method: &http::Method,
    headers: &HeaderMap,
    output: T,
) -> crate::app::Answered<T> {
    let mut answer = crate::app::Answered::new(output);
    if headers.contains_key(http::header::ORIGIN)
        && let Some(cors) = crate::app::storage_api::object_usecase::head_cors_headers(bucket, method, headers).await
    {
        answer.headers = cors;
    }
    answer
}

/// Resolve missing-object disclosure before the caller audits the final read result.
pub(super) async fn finish_object_read_error<T>(
    req: &mut RequestEnvelope,
    error: rustfs_s3_types::S3Error,
) -> rustfs_s3_types::S3Result<crate::app::Answered<T>> {
    // A current delete marker carries its own documented 404 and version headers.
    let error = if req.check_list_bucket_on_missing_key
        && error.code() == &rustfs_s3_types::S3ErrorCode::NoSuchKey
        && error.status_code() == Some(StatusCode::NOT_FOUND)
        && !error
            .headers()
            .is_some_and(|headers| headers.contains_key(X_AMZ_DELETE_MARKER))
    {
        match authorize_missing_object_disclosure(req).await {
            Ok(()) => error,
            Err(denial) => denial,
        }
    } else {
        error
    };
    Err(error)
}

pub(super) fn complete_read<T>(
    helper: OperationHelper,
    result: &rustfs_s3_types::S3Result<crate::app::Answered<T>>,
    implicit_status: impl FnOnce(&T) -> Option<StatusCode>,
) {
    let headers = HeaderMap::new();
    let (status, headers) = match result {
        Ok(answer) => (
            answer
                .status
                .or_else(|| implicit_status(&answer.output))
                .unwrap_or(StatusCode::OK),
            &answer.headers,
        ),
        Err(_) => (StatusCode::OK, &headers),
    };
    let _ = helper.complete_owned(result, status, headers);
}

pub(crate) fn s3s_body_error_to_io(err: StdError) -> io::Error {
    io::Error::other(err)
}

pub(super) const ACCEPT_RANGES_BYTES: &str = "bytes";

pub(super) const LOG_COMPONENT_APP: &str = "app";

pub(super) const LOG_SUBSYSTEM_OBJECT: &str = "object";

/// Encode a resolved object version identity for an S3 response. Storage
/// distinguishes a null version from an unversioned object by returning a nil
/// UUID instead of None.
pub(crate) fn s3_response_version_id(version_id: Option<Uuid>) -> Option<String> {
    version_id.map(|id| {
        if id.is_nil() {
            NULL_VERSION_ID.to_owned()
        } else {
            id.to_string()
        }
    })
}

fn is_delete_marker_read_error(err: &S3Error, version_id: Option<&str>) -> bool {
    let code = if version_id.is_some() {
        S3ErrorCode::MethodNotAllowed
    } else {
        S3ErrorCode::NoSuchKey
    };
    err.code() == &code && err.status_code() == code.status_code()
}

/// A delete marker is an error response, but its identity is still part of the
/// S3 read contract. Never attach the identity of a different explicit version
/// or turn an unrelated failure into a marker response.
pub(super) fn with_delete_marker_read_headers(mut err: S3Error, info: &ObjectInfo, version_id: Option<&str>) -> S3Error {
    if !info.delete_marker || !info.version_purge_status.is_empty() || !is_delete_marker_read_error(&err, version_id) {
        return err;
    }
    let marker_version = info.version_id.unwrap_or_else(Uuid::nil);
    if let Some(requested) = version_id {
        let requested = if requested.eq_ignore_ascii_case(NULL_VERSION_ID) {
            Ok(Uuid::nil())
        } else {
            Uuid::parse_str(requested)
        };
        if requested.ok() != Some(marker_version) {
            return err;
        }
    }
    let version = if marker_version.is_nil() {
        HeaderValue::from_static(NULL_VERSION_ID)
    } else {
        let Ok(version) = HeaderValue::from_str(&marker_version.to_string()) else {
            return err;
        };
        version
    };
    let mut headers = err.headers().cloned().unwrap_or_default();
    // s3s replaces, rather than extends, the serialized error's header map.
    // Keep its XML content type when adding our custom error headers.
    headers
        .entry(http::header::CONTENT_TYPE)
        .or_insert(HeaderValue::from_static("application/xml"));
    headers.insert(X_AMZ_DELETE_MARKER, HeaderValue::from_static("true"));
    headers.insert(X_AMZ_VERSION_ID, version);
    if version_id.is_some()
        && let Some(mod_time) = info.mod_time
        && let Ok(date) = mod_time.to_offset(time::UtcOffset::UTC).format(&RFC1123)
        && let Ok(value) = HeaderValue::from_str(&date)
    {
        headers.insert(http::header::LAST_MODIFIED, value);
    }
    err.set_headers(headers);
    err
}

/// A replicated version purge is represented as deleted in the metadata
/// projection, but the requested data version is gone, not a delete marker.
pub(crate) fn local_replication_delete_code(info: &ObjectInfo, version_requested: bool) -> Option<S3ErrorCode> {
    if !info.version_purge_status.is_empty() {
        return Some(if version_requested {
            S3ErrorCode::NoSuchVersion
        } else {
            S3ErrorCode::NoSuchKey
        });
    }
    info.delete_marker.then_some(if version_requested {
        S3ErrorCode::MethodNotAllowed
    } else {
        S3ErrorCode::NoSuchKey
    })
}

pub(super) fn local_replication_delete_error(info: &ObjectInfo, version_id: Option<&str>) -> Option<S3Error> {
    if let Some(error) = info.replication_purge_read_error(version_id.is_some()) {
        return Some(ApiError::from(error).into());
    }
    let error = S3Error::with_default_message(local_replication_delete_code(info, version_id.is_some())?);
    Some(with_delete_marker_read_headers(error, info, version_id))
}

pub(super) fn is_local_purge_read_error(error: &S3Error) -> bool {
    matches!(
        error.source().and_then(|source| source.downcast_ref::<StorageError>()),
        Some(StorageError::ObjectVersionPurged { .. })
    )
}

pub(crate) enum ReplicationProxyBlocked {
    LocalDeletion(S3Error),
    LocalError(S3Error),
    /// A change was sent to a target that did not confirm it, so it may have been applied.
    Unconfirmed(S3Error),
    ObjectAppeared,
}

impl ReplicationProxyBlocked {
    pub(crate) fn into_error(self, original: impl FnOnce() -> S3Error) -> S3Error {
        match self {
            Self::LocalDeletion(error) | Self::LocalError(error) | Self::Unconfirmed(error) => error,
            Self::ObjectAppeared => original(),
        }
    }

    pub(crate) fn into_tagging_error(self, original: impl FnOnce() -> S3Error) -> S3Error {
        match self {
            Self::LocalDeletion(error) => S3Error::with_default_message(error.code().clone()),
            blocked => blocked.into_error(original),
        }
    }
}

/// Select a remote only after confirming local absence. Version/deletion
/// authority comes from the source store, even while target replication lags.
pub(crate) async fn replication_proxy_targets_for_miss(
    store: &ECStore,
    bucket: &str,
    key: &str,
    opts: &ObjectOptions,
) -> Result<Vec<Arc<ProxyTargetClient>>, ReplicationProxyBlocked> {
    let targets = get_read_proxy_targets(bucket, key, opts).await;
    confirm_local_absence(store, bucket, key, opts, targets).await
}

/// [`replication_proxy_targets_for_miss`] for a request that changes the object, see
/// [`get_proxy_write_targets`].
pub(crate) async fn replication_proxy_write_targets_for_miss(
    store: &ECStore,
    bucket: &str,
    key: &str,
    opts: &ObjectOptions,
) -> Result<Vec<Arc<ProxyTargetClient>>, ReplicationProxyBlocked> {
    let targets = get_proxy_write_targets(bucket, key, opts).await;
    confirm_local_absence(store, bucket, key, opts, targets).await
}

async fn confirm_local_absence(
    store: &ECStore,
    bucket: &str,
    key: &str,
    opts: &ObjectOptions,
    targets: Vec<Arc<ProxyTargetClient>>,
) -> Result<Vec<Arc<ProxyTargetClient>>, ReplicationProxyBlocked> {
    if targets.is_empty() {
        return Ok(targets);
    }
    match store.get_object_info_for_replication_proxy(bucket, key, opts).await {
        Ok(info) => match local_replication_delete_error(&info, opts.version_id.as_deref()) {
            Some(error) => Err(ReplicationProxyBlocked::LocalDeletion(error)),
            None => Err(ReplicationProxyBlocked::ObjectAppeared),
        },
        Err(error @ StorageError::ObjectVersionPurged { .. }) => {
            Err(ReplicationProxyBlocked::LocalDeletion(ApiError::from(error).into()))
        }
        Err(error) if is_err_object_not_found(&error) || is_err_version_not_found(&error) => Ok(targets),
        Err(error) => Err(ReplicationProxyBlocked::LocalError(ApiError::from(error).into())),
    }
}

/// Recover marker metadata only after a local read and its existing fallbacks
/// have failed. Successful reads, unversioned misses and other error classes
/// do not pay for another lookup. A racing PUT/purge or failed metadata lookup
/// must keep the original failure, never resurrect an object or invent an ID.
pub(super) async fn enrich_delete_marker_read_error(
    store: &ECStore,
    bucket: &str,
    key: &str,
    opts: &ObjectOptions,
    err: S3Error,
) -> S3Error {
    if !(opts.versioned || opts.version_suspended || opts.version_id.is_some())
        || !is_delete_marker_read_error(&err, opts.version_id.as_deref())
        || is_local_purge_read_error(&err)
        || err.headers().is_some_and(|headers| headers.contains_key(X_AMZ_DELETE_MARKER))
    {
        return err;
    }
    let mut metadata_opts = opts.clone();
    // The read already chose its error. This lookup supplies identity only;
    // object-body conditions cannot replace that error or hide its marker.
    metadata_opts.http_preconditions = None;
    metadata_opts.part_number = None;
    match store.get_object_info_for_delete(bucket, key, &metadata_opts).await {
        Ok(info) => with_delete_marker_read_headers(err, &info, opts.version_id.as_deref()),
        Err(_) => err,
    }
}

pub(super) fn decoded_content_length_from_headers(headers: &HeaderMap) -> S3Result<Option<i64>> {
    let Some(val) = headers.get(AMZ_DECODED_CONTENT_LENGTH) else {
        return Ok(None);
    };

    match atoi::atoi::<i64>(val.as_bytes()) {
        Some(x) => Ok(Some(x)),
        None => Err(S3Error::with_default_message(S3ErrorCode::UnexpectedContent)),
    }
}

/// Report the size of the same representation used for range selection. A second
/// metadata lookup could instead see a concurrent overwrite or a delete marker.
pub(super) fn read_range_offsets(range: &HTTPRangeSpec, size: i64) -> S3Result<(usize, i64)> {
    range
        .get_offset_length(size)
        .map_err(|error| with_unsatisfied_range_size(ApiError::from(error).into(), Some(size)))
}

pub(super) fn with_unsatisfied_range_size(mut error: S3Error, size: Option<i64>) -> S3Error {
    if error.code() == &S3ErrorCode::InvalidRange
        && let Some(size) = size.filter(|size| *size >= 0)
        && let Ok(value) = HeaderValue::from_str(&format!("bytes */{size}"))
    {
        let mut headers = error.headers().cloned().unwrap_or_default();
        headers.insert(http::header::CONTENT_RANGE, value);
        error.set_headers(headers);
    }
    error
}

/// A positive suffix of an empty representation returns the full empty object.
/// Keep zero suffixes and ordinary byte ranges on the unsatisfiable path.
pub(super) fn is_positive_suffix(range: Option<&HTTPRangeSpec>) -> bool {
    range.is_some_and(|spec| spec.is_suffix_length && spec.start > 0)
}

/// Converts a native range to storage's signed range representation.
/// Zero suffixes are unsatisfiable; suffixes larger than `i64::MAX` cover the whole object.
pub(super) fn byte_range_to_http_range_spec(range: rustfs_gateway_types::ByteRange) -> rustfs_s3_types::S3Result<HTTPRangeSpec> {
    use rustfs_gateway_types::ByteRange;
    let (start, end, suffix) = match range {
        ByteRange::FromTo { first, last } => (first, Some(last), false),
        ByteRange::From { first } => (first, None, false),
        ByteRange::Suffix { length: 0 } => {
            return Err(rustfs_s3_types::s3_error!(InvalidRange, "The requested range is not satisfiable"));
        }
        ByteRange::Suffix { length } => (length.min(i64::MAX as u64), None, true),
    };
    let invalid = || rustfs_s3_types::s3_error!(InvalidRange, "The requested range is not satisfiable");
    Ok(HTTPRangeSpec {
        is_suffix_length: suffix,
        start: i64::try_from(start).map_err(|_| invalid())?,
        end: end.map(i64::try_from).transpose().map_err(|_| invalid())?.unwrap_or(-1),
    })
}

/// True when the request body actually arrived chunk-framed on the wire, i.e. the payload was
/// signed as a SigV4 streaming upload (`x-amz-content-sha256: STREAMING-*`). This is the only
/// case in which the auth layer de-frames the body; `Content-Encoding: aws-chunked` without a
/// streaming payload is just a declared encoding over an unframed body.
pub(super) fn request_body_is_aws_chunked_framed(headers: &HeaderMap) -> bool {
    headers
        .get(AMZ_CONTENT_SHA256)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.len() >= 10 && value[..10].eq_ignore_ascii_case("STREAMING-"))
}

/// Map a bucket-quota checker outcome onto the S3 admission result.
///
/// Hard is the only supported quota type, so a checker fault (bucket-config read, config parse, or usage lookup) must fail closed rather than admit the write: allowing it would silently bypass a configured hard quota. The no-quota happy path never reaches the error arm — `QuotaChecker::check_quota` returns `Ok(allowed)` via the zero-extra-I/O fast path when no quota is configured, so failing closed here cannot penalise buckets without a quota. A bucket admitted by the durable reservation ledger never reaches it for an unavailable usage lookup either: the checker reports that usage as absent (`current_usage = None`) and the ledger settles admission at commit (rustfs/backlog#2904); only the snapshot protocol still fails closed on it. A fault surfaces as a retryable `ServiceUnavailable` and is counted; the client-facing message stays generic so internal config/usage details are not leaked.
pub(crate) fn map_quota_check_outcome(
    bucket: &str,
    outcome: Result<QuotaCheckResult, QuotaError>,
) -> rustfs_s3_types::S3Result<QuotaCheckResult> {
    match outcome {
        Ok(result) if !result.allowed => {
            let current = result.current_usage.unwrap_or(0);
            let limit = result.quota_limit.unwrap_or(0);
            let mut error = S3Error::with_message(
                S3ErrorCode::InvalidRequest,
                format!("Bucket quota exceeded. Current usage: {current} bytes, limit: {limit} bytes"),
            );
            error.set_source(Box::new(StorageError::QuotaExceeded { current, limit }));
            Err(error)
        }
        Err(e) => {
            counter!("rustfs_bucket_quota_check_failed_total").increment(1);
            if matches!(&e, QuotaError::UsageUnavailable { .. }) {
                debug!(bucket, error = %e, state = "usage_pending", "Bucket quota check waiting for authoritative usage");
            } else {
                warn!(bucket, error = %e, state = "checker_failed", "Bucket quota check failed closed");
            }
            Err(S3Error::with_message(
                S3ErrorCode::ServiceUnavailable,
                "Bucket quota check temporarily unavailable, please retry".to_string(),
            ))
        }
        Ok(result) => Ok(result),
    }
}

pub(crate) fn apply_quota_admission(opts: &mut ObjectOptions, result: &QuotaCheckResult) -> S3Result<()> {
    if result.uses_durable_reservations {
        return Ok(());
    }
    let Some(quota_limit) = result.quota_limit else {
        return Ok(());
    };
    let Some(current_usage) = result.current_usage else {
        return Err(s3_error!(ServiceUnavailable, "Bucket quota check temporarily unavailable, please retry"));
    };
    if current_usage > quota_limit {
        let mut error = S3Error::with_message(
            S3ErrorCode::InvalidRequest,
            format!("Bucket quota exceeded. Current usage: {current_usage} bytes, limit: {quota_limit} bytes"),
        );
        error.set_source(Box::new(StorageError::QuotaExceeded {
            current: current_usage,
            limit: quota_limit,
        }));
        return Err(error);
    }
    let _ = opts.set_quota_admission(current_usage, quota_limit);
    Ok(())
}

pub(super) fn ensure_object_size_within_quota(result: &QuotaCheckResult, new_size: u64) -> S3Result<()> {
    let (Some(current_usage), Some(quota_limit)) = (result.current_usage, result.quota_limit) else {
        return Ok(());
    };
    if new_size > quota_limit {
        let mut error = S3Error::with_message(
            S3ErrorCode::InvalidRequest,
            format!("Bucket quota exceeded. Current usage: {current_usage} bytes, limit: {quota_limit} bytes"),
        );
        error.set_source(Box::new(StorageError::QuotaExceeded {
            current: current_usage,
            limit: quota_limit,
        }));
        return Err(error);
    }
    Ok(())
}

pub(crate) fn quota_accounting_object_size(info: &ObjectInfo, fail_closed: bool) -> S3Result<u64> {
    match quota_object_size(info) {
        Ok(size) => Ok(size),
        Err(err) if fail_closed => Err(ApiError::from(err).into()),
        Err(_) => Ok(info.size.max(0) as u64),
    }
}

pub(super) fn request_uses_aws_chunked(headers: &HeaderMap) -> bool {
    let has_aws_chunked = |header_name: &str| {
        headers
            .get(header_name)
            .and_then(|value| value.to_str().ok())
            .is_some_and(|value| value.split(',').any(|part| part.trim().eq_ignore_ascii_case("aws-chunked")))
    };

    has_aws_chunked("content-encoding") || has_aws_chunked("transfer-encoding")
}

pub(crate) async fn validate_table_catalog_object_mutation(bucket: &str, key: &str) -> S3Result<()> {
    table_catalog::validate_bucket_object_mutation(bucket, key)
        .await
        .map_err(|_| s3_error!(InvalidRequest, "{}", table_catalog::RESERVED_CATALOG_OBJECT_MESSAGE))
}

pub(super) struct DeadlockRequestGuard {
    deadlock_detector: Arc<deadlock_detector::DeadlockDetector>,
    request_id: String,
}

impl DeadlockRequestGuard {
    fn new(deadlock_detector: Arc<deadlock_detector::DeadlockDetector>, request_id: String) -> Self {
        Self {
            deadlock_detector,
            request_id,
        }
    }

    pub(super) fn register_if_enabled<F>(
        deadlock_detector: Arc<deadlock_detector::DeadlockDetector>,
        request_id: &str,
        description: F,
    ) -> Option<Self>
    where
        F: FnOnce() -> String,
    {
        if !deadlock_detector.is_enabled() {
            return None;
        }

        let request_id = request_id.to_string();
        deadlock_detector.register_request(&request_id, description());
        Some(Self::new(deadlock_detector, request_id))
    }
}

impl Drop for DeadlockRequestGuard {
    fn drop(&mut self) {
        self.deadlock_detector.unregister_request(&self.request_id);
    }
}

pub(super) fn has_put_sse_request_headers(headers: &HeaderMap) -> bool {
    headers.get(AMZ_SERVER_SIDE_ENCRYPTION).is_some()
        || headers.get(AMZ_SERVER_SIDE_ENCRYPTION_CUSTOMER_ALGORITHM).is_some()
        || headers.get(AMZ_SERVER_SIDE_ENCRYPTION_KMS_ID).is_some()
}

/// Resolve the effective server-side encryption for a write against the bucket's
/// default encryption configuration.
///
/// A request-level value always wins; the bucket default only fills a gap, and
/// the unknown-algorithm fallback lives once in [`bucket_default_write_sse`].
///
/// `has_explicit_ssec` suppresses the default entirely: an SSE-C destination
/// must not also be given managed encryption.
///
/// Callers layering further overrides (PUT's `ciphertext_passthrough`) apply
/// them to the returned pair.
///
/// A requested key id is returned as the key it names: `arn:aws:kms:<name>` comes
/// back as `<name>` (see [`requested_sse_kms_key_id`] for the rule and its limits).
/// This is the one place PutObject, CopyObject and archive extraction still hold the
/// request's value apart from the bucket default, and it runs before the KMS
/// authorization check, so the write is authorized, sealed and recorded under one key
/// id. The bucket default's key id is returned as configured, never reduced.
pub(super) fn resolve_bucket_default_sse(
    bucket_sse_config: Option<&ServerSideEncryptionConfiguration>,
    requested_sse: Option<String>,
    requested_kms_key_id: Option<String>,
    has_explicit_ssec: bool,
) -> (Option<String>, Option<String>) {
    let requested_kms_key_id = requested_kms_key_id.map(requested_sse_kms_key_id);
    let bucket_default = || {
        if has_explicit_ssec {
            return None;
        }
        bucket_sse_config
            .and_then(|config| config.rules.first())
            .and_then(|rule| rule.apply_server_side_encryption_by_default.as_ref())
    };

    let effective_sse = requested_sse.or_else(|| bucket_default().map(bucket_default_write_sse));
    let effective_kms_key_id = if effective_sse.as_deref() == Some(AMZ_ENCRYPTION_KMS) {
        requested_kms_key_id.or_else(|| bucket_default().and_then(|sse| sse.kms_master_key_id.clone()))
    } else {
        requested_kms_key_id
    };
    (effective_sse, effective_kms_key_id)
}

/// The bucket's default encryption configuration for a write path.
///
/// `Ok(None)` carries one meaning only — this bucket has no default encryption
/// — and the write proceeds in plaintext exactly as before. Every other
/// outcome refuses the write rather than collapsing onto that same value: an
/// encryption blob that exists but cannot be read fails closed in
/// `get_sse_config` since rustfs/rustfs#7172, and swallowing that error here
/// stores plaintext into a bucket whose operator mandated encryption, with
/// nothing returned to the client and nothing in the object to tell it apart
/// afterwards (rustfs/backlog#2287).
///
/// The states the lookup can report, and what each one does:
///
/// * configured and readable — apply the bucket default;
/// * no encryption blob at all, including a bucket that does not exist and a
///   bucket whose metadata document is absent — `ConfigNotFound`, so a cold
///   cache and a missing bucket are never turned into a refusal, and the write
///   still fails later with its own `NoSuchBucket`;
/// * blob present but unparseable — the typed unreadable-config refusal,
///   surfaced as `ServiceUnavailable` naming the bucket and config until an
///   operator repairs or removes it (rustfs/backlog#1734);
/// * the metadata read itself failed (namespace lock, quorum, disk, an
///   uninitialized metadata system) — transient, and the typed error maps to
///   the retryable `ServiceUnavailable`.
///
/// The last two are distinguished by the typed error the accessor returns, not
/// re-derived here: [`ApiError`] already separates them. This mirrors
/// `prepare_sse_configuration` in `storage::sse`, the resolver the multipart
/// writer uses, which has always failed closed on the same lookup.
pub(super) async fn load_bucket_default_sse_config(
    bucket: &str,
) -> S3Result<Option<(ServerSideEncryptionConfiguration, OffsetDateTime)>> {
    classify_bucket_default_sse_lookup(bucket, metadata_sys::get_sse_config(bucket).await)
}

pub(super) fn classify_bucket_default_sse_lookup(
    bucket: &str,
    lookup: Result<(ServerSideEncryptionConfiguration, OffsetDateTime), StorageError>,
) -> S3Result<Option<(ServerSideEncryptionConfiguration, OffsetDateTime)>> {
    match lookup {
        Ok(config) => Ok(Some(config)),
        Err(StorageError::ConfigNotFound) => Ok(None),
        Err(err) => {
            let api_error = ApiError::from(err);
            error!(
                event = "bucket_sse_config_lookup_failed",
                component = LOG_COMPONENT_APP,
                subsystem = LOG_SUBSYSTEM_OBJECT,
                result = "write_refused",
                bucket = %bucket,
                code = %api_error.code.as_str(),
                error = %api_error,
                "Bucket default encryption is unreadable; refusing the write instead of storing plaintext"
            );
            Err(api_error.into())
        }
    }
}

#[cfg(test)]
mod bucket_default_sse_lookup_tests {
    use super::*;
    use rustfs_gateway_types::persistence::{
        PersistedBucketEncryptionRule as ServerSideEncryptionRule, PersistedEncryptionByDefault as ServerSideEncryptionByDefault,
    };
    use time::OffsetDateTime;

    fn sse_config() -> ServerSideEncryptionConfiguration {
        ServerSideEncryptionConfiguration {
            rules: vec![ServerSideEncryptionRule {
                apply_server_side_encryption_by_default: Some(ServerSideEncryptionByDefault {
                    sse_algorithm: "AES256".to_owned(),
                    kms_master_key_id: None,
                }),
                blocked_encryption_types: None,
                bucket_key_enabled: None,
            }],
        }
    }

    #[test]
    fn an_absent_configuration_still_writes_plaintext() {
        let resolved = classify_bucket_default_sse_lookup("bucket", Err(StorageError::ConfigNotFound))
            .expect("a bucket without default encryption must keep writing plaintext");

        assert!(resolved.is_none());
        assert_eq!(resolve_bucket_default_sse(None, None, None, false), (None, None));
    }

    #[test]
    fn a_readable_configuration_is_returned() {
        let resolved = classify_bucket_default_sse_lookup("bucket", Ok((sse_config(), OffsetDateTime::UNIX_EPOCH)))
            .expect("a readable configuration must not refuse the write")
            .expect("a readable configuration must be applied");

        assert_eq!(resolved.0.rules.len(), 1);
    }

    #[test]
    fn an_unreadable_configuration_refuses_the_write() {
        let err = classify_bucket_default_sse_lookup(
            "bucket",
            Err(StorageError::other("persisted bucket encryption configuration is invalid")),
        )
        .expect_err("a corrupt encryption blob must never degrade to plaintext");

        assert_eq!(err.code(), &S3ErrorCode::InternalError);
    }

    #[test]
    fn an_unavailable_metadata_read_refuses_the_write_as_retryable() {
        let err = classify_bucket_default_sse_lookup("bucket", Err(StorageError::ErasureReadQuorum))
            .expect_err("an unreadable metadata subsystem must never degrade to plaintext");

        // Write path: retryable ServiceUnavailable, not the GET-only SlowDownRead.
        assert_eq!(err.code(), &S3ErrorCode::ServiceUnavailable);
    }

    #[test]
    fn a_missing_bucket_keeps_its_own_error() {
        let err = classify_bucket_default_sse_lookup("bucket", Err(StorageError::BucketNotFound("bucket".to_string())))
            .expect_err("a bucket-not-found lookup must not be reported as an encryption failure");

        assert_eq!(err.code(), &S3ErrorCode::NoSuchBucket);
    }
}

#[cfg(test)]
mod deadlock_request_guard_tests {
    use super::DeadlockRequestGuard;
    use crate::app::storage_api::object_usecase::deadlock_detector::{DeadlockDetector, RequestHangDetectionPolicy};
    use std::cell::Cell;
    use std::rc::Rc;
    use std::sync::Arc;

    #[test]
    fn deadlock_request_guard_unregisters_on_drop() {
        let detector = Arc::new(DeadlockDetector::new(RequestHangDetectionPolicy {
            enabled: true,
            ..RequestHangDetectionPolicy::default()
        }));
        let request_id = "test-request-id".to_string();

        detector.register_request(&request_id, "test request");
        assert_eq!(detector.tracked_count(), 1);

        {
            let _guard = DeadlockRequestGuard::new(Arc::clone(&detector), request_id);
            // `_guard` is dropped at the end of this scope, which should unregister the request.
        }

        assert_eq!(detector.tracked_count(), 0);
    }

    #[test]
    fn deadlock_request_guard_skips_disabled_detector() {
        let detector = Arc::new(DeadlockDetector::new(RequestHangDetectionPolicy {
            enabled: false,
            ..RequestHangDetectionPolicy::default()
        }));
        let description_built = Rc::new(Cell::new(false));
        let description_built_for_closure = Rc::clone(&description_built);

        let guard = DeadlockRequestGuard::register_if_enabled(detector, "test-request-id", || {
            description_built_for_closure.set(true);
            "test request".to_string()
        });

        assert!(guard.is_none());
        assert!(!description_built.get());
    }
}

pub(super) async fn maybe_enqueue_transition_immediate(obj_info: &ObjectInfo, src: LcEventSrc, incarnation: Option<uuid::Uuid>) {
    enqueue_transition_immediate(obj_info, src, incarnation).await;
}

/// Inject additional-checksum response headers (XXHash3/64/128, SHA-512) that s3s
/// cannot carry on its typed `*Output` structs. Centralized so that when s3s gains
/// typed fields for these algorithms, only this one function changes (fill the typed
/// field, drop the header insert) — and there is exactly one place that could ever
/// emit a duplicate header. Header names come from `ChecksumType::key()`, so they are
/// known-valid static strings.
pub(crate) fn inject_additional_checksum_headers(headers: &mut HeaderMap, pairs: &[(&'static str, String)]) {
    for (name, value) in pairs {
        match HeaderValue::from_str(value) {
            Ok(header_value) => {
                headers.insert(http::HeaderName::from_static(name), header_value);
            }
            Err(_) => warn!("Failed to parse {name} checksum header value; skipping"),
        }
    }
}

pub(super) fn inject_accept_ranges_header(headers: &mut HeaderMap) {
    headers.insert(http::header::ACCEPT_RANGES, HeaderValue::from_static(ACCEPT_RANGES_BYTES));
}

/// Reject a mutation of a Veeam SOSAPI key while the feature is enabled.
///
/// The store closure runs only after the key matches, so ordinary object
/// writes pay two string compares. Bucket existence is checked first so a
/// missing bucket stays `NoSuchBucket`.
pub(crate) async fn reject_veeam_sosapi_mutation(
    store: impl FnOnce() -> Option<Arc<ECStore>>,
    bucket: &str,
    key: &str,
) -> S3Result<()> {
    if !super::veeam_sosapi::mutation_blocked(key) {
        return Ok(());
    }
    let Some(store) = store() else {
        return Err(S3Error::with_message(S3ErrorCode::InternalError, "Not init".to_string()));
    };
    validate_bucket_exists(&store, bucket).await?;
    Err(S3Error::with_message(
        S3ErrorCode::MethodNotAllowed,
        "Veeam SOSAPI system objects are read-only",
    ))
}

/// Derive the response-header echo pairs for an additional-checksum algorithm
/// (XXHash3/64/128, SHA-512) from the server-computed content checksum, for
/// PutObject to echo back (#1256). Returns empty for the five s3s-typed algorithms
/// (they are echoed via typed fields) and when the value is not yet materialized
/// (e.g. a trailing checksum, whose value lands after the body — covered by e2e).
pub(crate) fn additional_checksum_echo_pairs(want: &Option<rustfs_rio::Checksum>) -> Vec<(&'static str, String)> {
    let mut out = Vec::new();
    if let Some(cs) = want
        && !cs.checksum_type.is_s3s_typed()
        && !cs.encoded.is_empty()
        && let Some(name) = cs.checksum_type.key()
    {
        out.push((name, cs.encoded.clone()));
    }
    out
}

/// Extract trailing-header checksum values, overriding the corresponding input fields.
pub(super) fn apply_trailing_checksums_native(
    algorithm: Option<&str>,
    trailing_headers: &Option<rustfs_rio::SharedTrailerSource>,
    checksums: &mut PutObjectChecksums,
) {
    let (Some(name), Some(trailer)) = (algorithm, trailing_headers.as_ref()) else {
        return;
    };
    let Some(algorithm) = ChecksumAlgorithm::ALL.iter().find(|algorithm| algorithm.wire_name() == name) else {
        return;
    };
    let slot = match algorithm {
        ChecksumAlgorithm::Crc32 => &mut checksums.crc32,
        ChecksumAlgorithm::Crc32c => &mut checksums.crc32c,
        ChecksumAlgorithm::Sha1 => &mut checksums.sha1,
        ChecksumAlgorithm::Sha256 => &mut checksums.sha256,
        ChecksumAlgorithm::Crc64Nvme => &mut checksums.crc64nvme,
        _ => return,
    };
    match trailer.lookup(algorithm.header_name()) {
        rustfs_rio::TrailerValue::Pending => {}
        rustfs_rio::TrailerValue::Missing => *slot = None,
        rustfs_rio::TrailerValue::Present(value) => *slot = Some(value),
    }
}

/// Checksums resolved from stored (decrypted) metadata for a response. The five
/// legacy algorithms fill named fields; the additional algorithms land in `extra`
/// for raw-header response paths and DTOs that expose their newer typed fields.
#[derive(Default)]
pub(crate) struct ResponseChecksums {
    pub(crate) crc32: Option<String>,
    pub(crate) crc32c: Option<String>,
    pub(crate) sha1: Option<String>,
    pub(crate) sha256: Option<String>,
    pub(crate) crc64nvme: Option<String>,
    pub(crate) checksum_type: Option<String>,
    pub(crate) extra: Vec<(&'static str, String)>,
}

/// Split decrypted checksum pairs into the five legacy fields and the additional
/// algorithm values. Single source of truth for every response
/// path (GetObject / HeadObject / GetObjectAttributes / CompleteMultipartUpload),
/// replacing what used to be five copies of this match loop.
pub(crate) fn classify_response_checksums<I>(pairs: I, is_multipart: bool) -> ResponseChecksums
where
    I: IntoIterator<Item = (String, String)>,
{
    let mut c = ResponseChecksums::default();
    for (key, checksum) in pairs {
        if key == AMZ_CHECKSUM_TYPE {
            c.checksum_type = Some(checksum);
            continue;
        }
        let ct = rustfs_rio::ChecksumType::from_string(key.as_str());
        let Some(header_name) = ct.key() else { continue };
        if !is_multipart && !checksum.is_empty() && c.checksum_type.is_none() {
            c.checksum_type = Some("FULL_OBJECT".to_owned());
        }
        match ct.base() {
            rustfs_rio::ChecksumType::CRC32 => c.crc32 = Some(checksum),
            rustfs_rio::ChecksumType::CRC32C => c.crc32c = Some(checksum),
            rustfs_rio::ChecksumType::SHA1 => c.sha1 = Some(checksum),
            rustfs_rio::ChecksumType::SHA256 => c.sha256 = Some(checksum),
            rustfs_rio::ChecksumType::CRC64_NVME => c.crc64nvme = Some(checksum),
            _ => c.extra.push((header_name, checksum)),
        }
    }
    if is_multipart && c.checksum_type.is_none() {
        c.checksum_type = Some("COMPOSITE".to_string());
    }
    c
}

fn build_put_object_expiration_header(event: &lifecycle::Event) -> Option<String> {
    if !event.action.delete() {
        return None;
    }

    let expire_time = event.due?;

    if event.rule_id.is_empty() || expire_time == OffsetDateTime::UNIX_EPOCH {
        return None;
    }

    // `x-amz-expiration` is a date-valued S3 response header and therefore uses
    // HTTP-date, not ISO-8601: the AWS SDKs hand this value to an RFC 822
    // parser, which rejects `2026-10-02T00:00:00Z` and drops the metadata.
    let expiry_date = format_http_date(&expire_time).ok()?;
    let value = format!("expiry-date=\"{}\", rule-id=\"{}\"", expiry_date, event.rule_id);
    http::HeaderValue::from_bytes(value.as_bytes()).is_ok().then_some(value)
}

pub(super) fn internal_object_info_lookup_opts(mut opts: ObjectOptions) -> ObjectOptions {
    opts.http_preconditions = None;
    opts
}

pub(super) fn expected_current_version_id(headers: &HeaderMap) -> S3Result<Option<String>> {
    headers
        .get(RUSTFS_EXPECTED_CURRENT_VERSION_ID)
        .map(|value| {
            let value = value
                .to_str()
                .map(str::trim)
                .map_err(|_| s3_error!(InvalidArgument, "Invalid expected current version ID header"))?;
            if value.eq_ignore_ascii_case("null") {
                return Ok(Uuid::nil().to_string());
            }
            Uuid::parse_str(value)
                .map(|version| version.to_string())
                .map_err(|_| s3_error!(InvalidArgument, "Invalid expected current version ID header"))
        })
        .transpose()
}

pub(super) fn parse_expires_header(expires: Option<&str>) -> S3Result<Option<OffsetDateTime>> {
    expires
        .map(|expires| {
            time::PrimitiveDateTime::parse(expires, RFC1123)
                .map(time::PrimitiveDateTime::assume_utc)
                .map_err(|_| s3_error!(InvalidArgument, "Invalid Expires header"))
        })
        .transpose()
}

/// Render a date-valued S3 response header (`Expires`, `x-amz-expiration`) as
/// HTTP-date: RFC 1123 with a literal `GMT` zone, e.g.
/// `Fri, 23 Dec 2012 00:00:00 GMT`.
///
/// Interoperability depends on this shape. `x-amz-expiration` in particular is
/// parsed with an RFC 822 parser by the AWS SDKs, which rejects an RFC 3339
/// value such as `2026-10-02T00:00:00Z` and then discards the whole header.
/// Stored dates retain their local clock fields even when they carry an offset.
fn format_http_date(timestamp: &OffsetDateTime) -> S3Result<String> {
    let formatted = if (0..=9999).contains(&timestamp.year()) {
        timestamp.format(RFC1123)
    } else {
        Err(time::error::Format::InvalidComponent("year"))
    };
    formatted.map_err(|error| ApiError::from(StorageError::other(format!("Invalid HTTP-date timestamp: time: {error}"))).into())
}

/// Persist the admission before commit so the scanner can recover a missed enqueue.
pub(in crate::app) fn insert_pending_replication(metadata: &mut HashMap<String, String>, decision: &ReplicateDecision) {
    insert_str(metadata, SUFFIX_REPLICATION_GENERATION, Uuid::new_v4().to_string());
    insert_str(metadata, SUFFIX_REPLICATION_TIMESTAMP, jiff::ZonedDateTime::now().to_string());
    insert_str(metadata, SUFFIX_REPLICATION_STATUS, decision.pending_status().unwrap_or_default());
}

pub(super) fn insert_expires_metadata(metadata: &mut HashMap<String, String>, expires: Option<&OffsetDateTime>) -> S3Result<()> {
    if let Some(expires) = expires {
        metadata.insert("expires".to_string(), format_http_date(expires)?);
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(super) fn apply_standard_object_metadata(
    metadata: &mut HashMap<String, String>,
    cache_control: Option<&str>,
    content_disposition: Option<&str>,
    content_encoding: Option<&str>,
    content_language: Option<&str>,
    content_type: Option<&str>,
    expires: Option<&OffsetDateTime>,
    website_redirect_location: Option<&str>,
) -> S3Result<()> {
    if let Some(cache_control) = cache_control {
        metadata.insert("cache-control".to_string(), cache_control.to_string());
    }
    if let Some(content_disposition) = content_disposition {
        metadata.insert("content-disposition".to_string(), content_disposition.to_string());
    }
    if let Some(content_encoding) = content_encoding
        && let Some(normalized_content_encoding) = normalize_content_encoding_for_storage(content_encoding)
    {
        metadata.insert("content-encoding".to_string(), normalized_content_encoding);
    }
    if let Some(content_language) = content_language {
        metadata.insert("content-language".to_string(), content_language.to_string());
    }
    if let Some(content_type) = content_type {
        metadata.insert("content-type".to_string(), content_type.to_string());
    }
    insert_expires_metadata(metadata, expires)?;
    if let Some(website_redirect_location) = website_redirect_location {
        metadata.insert(AMZ_WEBSITE_REDIRECT_LOCATION.to_string(), website_redirect_location.to_string());
    }
    Ok(())
}

pub(crate) fn response_storage_class_name(info: &ObjectInfo, metadata: &HashMap<String, String>) -> Option<String> {
    let stored_class = info
        .storage_class
        .as_deref()
        .or_else(|| metadata.get(AMZ_STORAGE_CLASS).map(String::as_str));
    let transitioned_tier = (info.transitioned_object.status == rustfs_filemeta::TRANSITION_COMPLETE
        && !info.transitioned_object.tier.is_empty())
    .then_some(info.transitioned_object.tier.as_str());
    let effective_class = storageclass::effective_class(stored_class, transitioned_tier);

    (effective_class != storageclass::STANDARD).then(|| effective_class.to_string())
}

pub(super) fn response_storage_class_for_object_attributes(
    info: &ObjectInfo,
    metadata: &HashMap<String, String>,
    requested: bool,
) -> Option<String> {
    if !requested {
        return None;
    }

    let stored_class = info
        .storage_class
        .as_deref()
        .or_else(|| metadata.get(AMZ_STORAGE_CLASS).map(String::as_str));
    let transitioned_tier = (info.transitioned_object.status == rustfs_filemeta::TRANSITION_COMPLETE
        && !info.transitioned_object.tier.is_empty())
    .then_some(info.transitioned_object.tier.as_str());

    Some(storageclass::effective_class(stored_class, transitioned_tier).to_string())
}

// Shared across Object Lock validation paths to keep the client-facing
// InvalidRequest message consistent.
pub(crate) const ERR_OBJECT_LOCK_RETENTION_HEADERS_MUST_BE_PAIRED: &str =
    "x-amz-object-lock-retain-until-date and x-amz-object-lock-mode must both be supplied";

/// Returns a request header as UTF-8 text when present, rejecting non-UTF-8
/// values with `InvalidArgument` so hoisted SigV4 query properties match wire
/// header validation (rustfs/backlog#3143).
pub(crate) fn optional_header_string(headers: &HeaderMap, name: &str) -> S3Result<Option<String>> {
    headers
        .get(name)
        .map(|value| {
            value
                .to_str()
                .map(str::to_owned)
                .map_err(|_| S3Error::with_message(S3ErrorCode::InvalidArgument, format!("Invalid header value for {name}")))
        })
        .transpose()
}

/// Reads a boolean request header with the gateway codec's case-insensitive
/// `true`/`false` spelling when present and not already decoded from the DTO.
pub(crate) fn optional_header_bool(headers: &HeaderMap, name: &str) -> S3Result<Option<bool>> {
    headers
        .get(name)
        .map(|value| match value.to_str() {
            Ok(raw) if raw.eq_ignore_ascii_case("true") => Ok(true),
            Ok(raw) if raw.eq_ignore_ascii_case("false") => Ok(false),
            _ => Err(S3Error::with_message(
                S3ErrorCode::InvalidArgument,
                format!("Invalid header value for {name}"),
            )),
        })
        .transpose()
}

/// Parses `x-amz-object-lock-retain-until-date` from `headers` as RFC3339 when
/// present and not already decoded from the DTO.
pub(crate) fn optional_object_lock_retain_until_from_headers(headers: &HeaderMap) -> S3Result<Option<time::OffsetDateTime>> {
    let Some(raw) = optional_header_string(headers, AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE_LOWER)? else {
        return Ok(None);
    };
    time::OffsetDateTime::parse(raw.trim(), &time::format_description::well_known::Rfc3339)
        .map(Some)
        .map_err(|_| S3Error::with_message(S3ErrorCode::InvalidArgument, "Invalid retain-until date"))
}

pub(crate) fn build_put_like_object_lock_metadata_native(
    bucket: &str,
    object_lock_config_state: &metadata_sys::ObjectLockConfigState,
    object_lock_legal_hold_status: Option<String>,
    object_lock_mode: Option<String>,
    object_lock_retain_until_date: Option<time::OffsetDateTime>,
) -> S3Result<Option<HashMap<String, String>>> {
    if object_lock_legal_hold_status.is_none() && object_lock_mode.is_none() && object_lock_retain_until_date.is_none() {
        return Ok(None);
    }

    let retention = match (object_lock_mode, object_lock_retain_until_date) {
        (Some(mode), Some(retain_until_date)) => {
            Some(crate::app::storage_api::object_usecase::access::RequestedObjectLockRetention {
                mode: Some(mode),
                retain_until: Some(retain_until_date),
            })
        }
        (Some(_), None) | (None, Some(_)) => {
            return Err(S3Error::with_message(
                S3ErrorCode::InvalidRequest,
                ERR_OBJECT_LOCK_RETENTION_HEADERS_MUST_BE_PAIRED.to_string(),
            ));
        }
        (None, None) => None,
    };

    validate_bucket_object_lock_enabled_state(bucket, object_lock_config_state)?;

    // The same parsers serve XML subresources. Here the values came from headers or form fields.
    let argument_error = |err: S3Error| {
        if err.code() == &S3ErrorCode::MalformedXML {
            S3Error::with_message(S3ErrorCode::InvalidArgument, "Invalid object lock mode or legal hold status")
        } else {
            err
        }
    };
    let mut eval_metadata = parse_object_lock_retention_native(retention).map_err(argument_error)?;
    let legal_hold = object_lock_legal_hold_status
        .map(|status| crate::app::storage_api::object_usecase::access::RequestedObjectLegalHold(Some(status)));
    eval_metadata.extend(parse_object_lock_legal_hold_native(legal_hold).map_err(argument_error)?);

    if eval_metadata.is_empty() {
        return Ok(None);
    }

    Ok(Some(eval_metadata))
}

pub(in crate::app) fn put_like_write_creates_new_version(opts: &ObjectOptions) -> bool {
    opts.version_id.is_none() && opts.versioned && !opts.version_suspended
}

pub(crate) fn validate_existing_object_lock_for_write(
    object_lock_config_state: &metadata_sys::ObjectLockConfigState,
    existing_obj_info: &ObjectInfo,
    opts: &ObjectOptions,
) -> S3Result<()> {
    // A suspended PUT replaces only the null version. The locked commit checks
    // that slot when the visible head is a named version.
    let preserves_named_version =
        opts.version_suspended && opts.version_id.is_none() && existing_obj_info.version_id.is_some_and(|id| !id.is_nil());
    if put_like_write_creates_new_version(opts) || preserves_named_version || existing_obj_info.delete_marker {
        return Ok(());
    }
    // An authorized replication write may update metadata on a locked version
    // only when every locking category has a valid LWW decision judged against
    // the bucket's authoritative lock state (default retention included)
    // without weakening active COMPLIANCE retention, stripping active legal
    // hold without an explicit ON|OFF status, or weakening active GOVERNANCE
    // retention without authorized bypass. The set layer re-checks the same
    // rule under the object write lock and commits metadata-only so payload
    // bytes, ETag, and `mod_time` stay immutable.
    if opts.replication_request {
        let may_pass = replication_write_may_pass_worm_gate(object_lock_config_state, existing_obj_info, opts).map_err(|_| {
            S3Error::with_message(S3ErrorCode::AccessDenied, "Object Lock state could not be verified.".to_string())
        })?;
        return if may_pass {
            Ok(())
        } else {
            Err(S3Error::with_message(
                S3ErrorCode::AccessDenied,
                "Object is locked and the replication write carries no valid source lock decision for it.".to_string(),
            ))
        };
    }

    let legal_hold = get_object_legalhold_meta(&existing_obj_info.user_defined);
    if legal_hold.is_on() {
        return Err(S3Error::with_message(
            S3ErrorCode::AccessDenied,
            "Object has a legal hold and cannot be overwritten. Remove the legal hold first.".to_string(),
        ));
    }

    let retention = get_object_retention_meta(&existing_obj_info.user_defined);
    if let Some(mode) = retention.mode
        && mode == RetentionMode::Compliance
        && is_retention_active(mode, retention.retain_until_date)
    {
        return Err(S3Error::with_message(
            S3ErrorCode::AccessDenied,
            "Object is under COMPLIANCE retention and cannot be overwritten.".to_string(),
        ));
    }

    if let Some(block_reason) = crate::app::storage_api::object_meta_usecase::check_retention_for_modification(
        object_lock_config_state,
        existing_obj_info,
        None,
        None,
        false,
    )
    .map_err(|_| S3Error::with_message(S3ErrorCode::AccessDenied, "Object Lock state could not be verified.".to_string()))?
    {
        return Err(S3Error::with_message(S3ErrorCode::AccessDenied, block_reason.error_message()));
    }

    Ok(())
}

pub(super) async fn resolve_put_object_expiration(bucket: &str, obj_info: &ObjectInfo) -> Option<String> {
    let (standard, hourly) = metadata_sys::get_expiration_lifecycle_configs(bucket).await.ok()?;
    if standard.is_none() && hourly.is_none() {
        return None;
    }
    let mut obj_opts = lifecycle::object_opts_from_object_info(obj_info);
    if hourly.as_ref().is_some_and(|config| !config.rules.is_empty()) {
        obj_opts.hourly_logical_size = obj_info.get_actual_size().ok();
    }
    let event = match standard {
        Some(config) => predict_lifecycle_expiration(&config, &obj_opts).await,
        None => lifecycle::Event::default(),
    };
    let event = match hourly {
        Some(config) => config.predict_expiration(&obj_opts, event),
        None => event,
    };
    debug!(
        bucket,
        action = ?event.action,
        rule_id = %event.rule_id,
        due = ?event.due,
        "PUT object expiration resolved"
    );
    build_put_object_expiration_header(&event)
}

pub(super) static IO_QUEUE_CONGESTION_WARN_THROTTLE: rustfs_utils::LogThrottle = rustfs_utils::LogThrottle::new(5_000);

pub(super) async fn track_object_read_setup<F>(health: Option<&ObjectTrafficHealth>, future: F) -> F::Output
where
    F: std::future::Future,
{
    let _progress = health.and_then(ObjectTrafficHealth::track_read_storage);
    future.await
}

impl DefaultObjectUsecase {
    /// Headers a proxied read forwards verbatim to the replication target:
    /// only the client's SSE-C key family, so the target performs the real
    /// SSE-C decryption (never the replication-check exemption). HTTP
    /// conditional headers (If-Match & co.) are deliberately NOT forwarded —
    /// MinIO does not forward them either, and a remote 304/412 would leak a
    /// conditional evaluation against a replica the local site never saw.
    /// Range and part-number travel as typed SDK parameters instead.
    pub(super) fn proxy_read_passthrough_headers(headers: &HeaderMap) -> HeaderMap {
        const FORWARDED: &[&str] = &[
            "x-amz-server-side-encryption-customer-algorithm",
            "x-amz-server-side-encryption-customer-key",
            "x-amz-server-side-encryption-customer-key-md5",
        ];
        let mut forwarded = HeaderMap::new();
        for name in FORWARDED {
            if let Ok(header_name) = http::HeaderName::from_str(name)
                && let Some(value) = headers.get(&header_name)
            {
                forwarded.insert(header_name, value.clone());
            }
        }
        forwarded
    }

    /// True when a proxied SDK call failed because the target does not have
    /// the object either (service-level not-found or a raw 404, which also
    /// covers NoSuchVersion): the caller tries the next target silently.
    pub(super) fn proxy_sdk_error_is_not_found<E>(err: &aws_sdk_s3::error::SdkError<E>) -> bool {
        err.raw_response().is_some_and(|resp| resp.status().as_u16() == 404)
    }
}

/// Fail closed when deciding whether an object-lock-sensitive operation may
/// skip its existing-object lookup.
pub(crate) async fn object_lock_checks_required(bucket: &str) -> bool {
    get_bucket_metadata(bucket)
        .await
        .map_or(true, |metadata| metadata.object_lock_checks_required())
}

pub(in crate::app) fn object_lock_checks_required_for_state(state: &metadata_sys::ObjectLockConfigState) -> bool {
    match state {
        metadata_sys::ObjectLockConfigState::Configured { .. } | metadata_sys::ObjectLockConfigState::Fabricated => true,
        metadata_sys::ObjectLockConfigState::ConfirmedAbsent => false,
    }
}

/// Response header marking a HEAD/GET answered by the on-demand migration
/// source instead of local storage (rustfs/backlog#2155).
pub(crate) const ON_DEMAND_MIGRATION_HEADER: http::HeaderName = http::HeaderName::from_static("x-rustfs-on-demand-migration");
pub(crate) const ON_DEMAND_MIGRATION_SOURCE: HeaderValue = HeaderValue::from_static("source");

/// Custom S3 error code for a source failure surfaced under
/// `policy.source_error = propagate`; carried on HTTP 424.
pub(crate) const ODM_SOURCE_UNAVAILABLE_CODE: &str = "SourceUnavailable";

/// How the local lookup missed, as seen by the on-demand migration gate.
///
/// Only a versioned bucket can report `DeleteMarker`: an unversioned bucket
/// keeps nothing after a delete, so its lookup reports `NotFound` and
/// `policy.respect_local_delete_marker` cannot hold the source back there.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum OdmLocalMiss {
    NotFound,
    DeleteMarker,
}

/// Classifies a local `get_object_info` result for the on-demand migration
/// gate. `None` means the object is present or the lookup failed for a
/// reason the source cannot answer (permissions, quorum, corruption).
pub(crate) fn odm_local_miss(lookup: Result<&ObjectInfo, &EcstoreError>) -> Option<OdmLocalMiss> {
    match lookup {
        Ok(info) if info.delete_marker => Some(OdmLocalMiss::DeleteMarker),
        Ok(_) => None,
        Err(err) if is_err_object_not_found(err) || is_err_version_not_found(err) => Some(OdmLocalMiss::NotFound),
        Err(_) => None,
    }
}

/// Request-level gate shared by HEAD (ODM-08) and GET (ODM-09): a read of a
/// specific version can only be answered locally, and a request carrying the
/// `source-proxy-request` anti-loop marker (whatever its value) comes from a
/// peer that must be answered locally, never bounced to the source.
pub(crate) fn odm_request_may_consult_source(opts: &ObjectOptions) -> bool {
    opts.version_id.is_none() && !opts.proxy_header_set
}

/// Bucket-policy gate for a local miss: a delete marker is honored as the
/// final answer while `respect_local_delete_marker` is set.
pub(crate) fn odm_policy_admits_miss(policy: &PolicyConfig, miss: OdmLocalMiss) -> bool {
    match miss {
        OdmLocalMiss::NotFound => true,
        OdmLocalMiss::DeleteMarker => !policy.respect_local_delete_marker,
    }
}

/// HTTP 424 with the `SourceUnavailable` code. The message carries only the
/// error class: a source message may echo endpoint or key details.
pub(crate) fn odm_source_unavailable_error(class: &'static str) -> S3Error {
    let mut err = S3Error::with_message(S3ErrorCode::Custom(ODM_SOURCE_UNAVAILABLE_CODE.into()), class);
    err.set_status_code(StatusCode::FAILED_DEPENDENCY);
    err
}

/// Client-facing error for a source failure other than not-found, under
/// `policy.source_error`.
pub(crate) fn odm_source_error_response(policy: &PolicyConfig, class: &'static str) -> S3Error {
    match policy.source_error {
        SourceErrorPolicy::Propagate => odm_source_unavailable_error(class),
        SourceErrorPolicy::NotFound => S3Error::with_default_message(S3ErrorCode::NoSuchKey),
    }
}

/// Metrics/message label for a bucket whose source client could not be built.
pub(crate) fn odm_state_error_class(error: &OdmStateError) -> &'static str {
    match error {
        OdmStateError::AnonymousUnsupported | OdmStateError::BackendNotCompiled(_) => "unsupported",
        OdmStateError::ClientBuild(_) => "client_build",
    }
}

pub(crate) fn mark_on_demand_migration_response(headers: &mut HeaderMap) {
    headers.insert(ON_DEMAND_MIGRATION_HEADER, ON_DEMAND_MIGRATION_SOURCE);
}

/// Evaluates the request's conditional headers (`If-Match`, `If-None-Match`,
/// `If-Modified-Since`, `If-Unmodified-Since`) against the source's view of
/// the object, with the same S3 semantics the local path applies to
/// `ObjectInfo` (rustfs/backlog#2156). Conditional headers are never
/// forwarded to the source: a 304/412 answered by the source would be
/// indistinguishable from a source failure.
pub(crate) fn odm_check_source_preconditions(headers: &HeaderMap, head: &SourceHead) -> S3Result<()> {
    let if_match = headers
        .get(http::header::IF_MATCH)
        .and_then(|value| value.to_str().ok())
        .map(str::trim);
    let if_none_match = headers
        .get(http::header::IF_NONE_MATCH)
        .and_then(|value| value.to_str().ok())
        .map(str::trim);
    let needs_etag = if_match.is_some_and(|value| value != "*") || if_none_match.is_some_and(|value| value != "*");
    let needs_mtime = (!headers.contains_key(http::header::IF_MATCH) && headers.contains_key(http::header::IF_UNMODIFIED_SINCE))
        || (!headers.contains_key(http::header::IF_NONE_MATCH) && headers.contains_key(http::header::IF_MODIFIED_SINCE));
    if (needs_etag && head.etag.is_none()) || (needs_mtime && head.last_modified.is_none()) {
        return Err(odm_source_unavailable_error("missing_source_validator"));
    }
    let mut metadata = HashMap::new();
    for (name, value) in [("cache-control", &head.cache_control), ("expires", &head.expires)] {
        if let Some(value) = value {
            metadata.insert(name.to_owned(), value.clone());
        }
    }
    let info = ObjectInfo {
        etag: head.etag.clone(),
        mod_time: head.last_modified.map(OffsetDateTime::from),
        user_defined: metadata.into(),
        ..Default::default()
    };
    check_preconditions(headers, &info).map_err(|mut error| {
        // The source-read response exposed the code's S3 message when the evaluator supplied none.
        if error.message().is_none()
            && let Some(message) = error.code().default_message()
        {
            error.set_message(message);
        }
        error
    })
}

/// S3 documents write-side `If-None-Match` only as `*` (create-only).
/// Reject unsupported ETag comparisons with 501 NotImplemented.
/// Treating it as an ETag comparison would let a write overwrite an existing key
/// while still satisfying a policy that requires `s3:if-none-match`.
pub(crate) fn reject_non_wildcard_write_if_none_match(specific_if_none_match: bool, headers: &HeaderMap) -> S3Result<()> {
    // POST parses conditional DTO fields from the form, so HTTP headers also need validation.
    if specific_if_none_match
        || headers.get_all(http::header::IF_NONE_MATCH).iter().any(|value| {
            value.to_str().map_or(true, |value| {
                let value = value.trim();
                !value.is_empty() && value != "*"
            })
        })
    {
        return Err(S3Error::with_default_message(S3ErrorCode::NotImplemented));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use http::{HeaderMap, HeaderValue};
    use rustfs_gateway_types::persistence::{
        PersistedBucketEncryptionRule as ServerSideEncryptionRule, PersistedEncryptionByDefault as ServerSideEncryptionByDefault,
    };
    use rustfs_utils::http::headers::AMZ_ENCRYPTION_AES;
    use std::sync::Arc;

    #[test]
    fn decoded_content_length_has_the_original_error_message() {
        let mut headers = HeaderMap::new();
        headers.insert("x-amz-decoded-content-length", HeaderValue::from_static("invalid"));
        let error = decoded_content_length_from_headers(&headers).unwrap_err();
        assert_eq!(error.code(), &S3ErrorCode::UnexpectedContent);
        assert_eq!(error.status_code(), Some(StatusCode::BAD_REQUEST));
        assert_eq!(error.message(), Some("This request does not support content."));
    }

    #[test]
    fn reject_non_wildcard_write_if_none_match_allows_only_wildcard() {
        let headers = HeaderMap::new();
        assert!(reject_non_wildcard_write_if_none_match(false, &headers).is_ok());
        let err = reject_non_wildcard_write_if_none_match(true, &headers).expect_err("an ETag If-None-Match must be rejected");
        assert_eq!(*err.code(), S3ErrorCode::NotImplemented);
        assert_eq!(
            err.message(),
            Some("A header you provided implies functionality that is not implemented.")
        );
        assert_eq!(err.status_code(), Some(http::StatusCode::NOT_IMPLEMENTED));
        assert_eq!(
            err.message(),
            Some("A header you provided implies functionality that is not implemented.")
        );
    }

    #[test]
    fn optional_header_bool_accepts_only_boolean_spellings() {
        let name = "x-amz-test-flag";
        assert_eq!(optional_header_bool(&HeaderMap::new(), name).expect("absent header"), None);
        for (raw, expected) in [("true", true), ("TRUE", true), ("false", false), ("False", false)] {
            let mut headers = HeaderMap::new();
            headers.insert(name, HeaderValue::from_static(raw));
            assert_eq!(optional_header_bool(&headers, name).expect("boolean header"), Some(expected), "{raw}");
        }
        for raw in ["1", "on", "yes", ""] {
            let mut headers = HeaderMap::new();
            headers.insert(name, HeaderValue::from_static(raw));
            let err = optional_header_bool(&headers, name).expect_err("non-boolean spelling must be rejected");
            assert_eq!(err.code(), &S3ErrorCode::InvalidArgument, "{raw}");
        }
    }

    #[test]
    fn reject_non_wildcard_write_if_none_match_checks_header_without_dto() {
        for value in ["*", " * ", "", " "] {
            let mut headers = HeaderMap::new();
            headers.insert(http::header::IF_NONE_MATCH, http::HeaderValue::from_str(value).expect("valid header"));
            assert!(reject_non_wildcard_write_if_none_match(false, &headers).is_ok(), "{value:?}");
        }
        for value in ["\"different-etag\"", "W/\"weak-etag\"", "unquoted-etag"] {
            let mut headers = HeaderMap::new();
            headers.insert(http::header::IF_NONE_MATCH, http::HeaderValue::from_str(value).expect("valid header"));
            let err = reject_non_wildcard_write_if_none_match(false, &headers)
                .expect_err("header-only ETag precondition must be rejected");
            assert_eq!(err.code(), &S3ErrorCode::NotImplemented);
        }
    }

    #[test]
    fn reject_non_wildcard_write_if_none_match_rejects_conflicting_sources() {
        for value in [
            http::HeaderValue::from_static("\"different-etag\""),
            http::HeaderValue::from_bytes(b"\xff").expect("obs-text is a valid HTTP header"),
        ] {
            let mut headers = HeaderMap::new();
            headers.append(http::header::IF_NONE_MATCH, http::HeaderValue::from_static("*"));
            headers.append(http::header::IF_NONE_MATCH, value);
            let err = reject_non_wildcard_write_if_none_match(false, &headers)
                .expect_err("a form wildcard must not hide an unsupported raw HTTP precondition");
            assert_eq!(err.code(), &S3ErrorCode::NotImplemented);
        }
    }

    #[test]
    fn s3_response_version_id_distinguishes_absent_null_and_uuid_versions() {
        let version = Uuid::parse_str("9341ae04-d4ce-468c-a4e1-6501d58cd6b7").unwrap();

        assert_eq!(s3_response_version_id(None), None);
        assert_eq!(s3_response_version_id(Some(Uuid::nil())).as_deref(), Some(NULL_VERSION_ID));
        assert_eq!(s3_response_version_id(Some(version)), Some(version.to_string()));
    }

    #[test]
    fn delete_marker_read_headers_round_trip_uuid_and_null_errors() {
        let uuid = Uuid::parse_str("9341ae04-d4ce-468c-a4e1-6501d58cd6b7").unwrap();
        let modified = time::macros::datetime!(2026-09-09 12:30:45 +08:00);
        for stored_version in [Some(uuid), Some(Uuid::nil()), None] {
            let expected_version = stored_version
                .filter(|id| !id.is_nil())
                .map(|id| id.to_string())
                .unwrap_or_else(|| "null".to_string());
            let info = ObjectInfo {
                delete_marker: true,
                version_id: stored_version,
                mod_time: Some(modified),
                ..Default::default()
            };
            let explicit = stored_version.unwrap_or_else(Uuid::nil).to_string().to_uppercase();
            for requested in [None, Some(explicit.as_str()), Some(expected_version.as_str())] {
                let code = if requested.is_some() {
                    S3ErrorCode::MethodNotAllowed
                } else {
                    S3ErrorCode::NoSuchKey
                };
                let status = code.status_code().unwrap();
                let error = with_delete_marker_read_headers(S3Error::new(code), &info, requested);
                let response = error.to_http_response().expect("marker error must serialize");
                assert_eq!(response.status(), status);
                assert_eq!(response.headers()[http::header::CONTENT_TYPE], "application/xml");
                assert_eq!(response.headers()[X_AMZ_DELETE_MARKER], "true");
                assert_eq!(response.headers()[X_AMZ_VERSION_ID], expected_version);
                if requested.is_some() {
                    assert_eq!(response.headers()[http::header::LAST_MODIFIED], "Wed, 09 Sep 2026 04:30:45 GMT");
                } else {
                    assert!(!response.headers().contains_key(http::header::LAST_MODIFIED));
                }
            }
        }
    }

    #[test]
    fn delete_marker_read_headers_preserve_error_context() {
        let info = ObjectInfo {
            delete_marker: true,
            version_id: Some(Uuid::new_v4()),
            ..Default::default()
        };
        let mut bare = S3Error::new(S3ErrorCode::NoSuchKey);
        bare.set_source(Box::new(io::Error::other("bare storage failure")));
        let bare = with_delete_marker_read_headers(bare, &info, None);
        assert_eq!(bare.message(), None);
        assert!(bare.source().unwrap().is::<io::Error>());
        assert_eq!(bare.headers().unwrap()[X_AMZ_DELETE_MARKER], "true");

        let mut original = S3Error::with_message(S3ErrorCode::NoSuchKey, "original local read failure");
        original.set_source(Box::new(io::Error::other("original storage cause")));
        original.set_request_id("request-id");
        original.set_status_code(StatusCode::NOT_FOUND);
        let mut headers = HeaderMap::new();
        headers.insert("x-test-existing", HeaderValue::from_static("preserved"));
        headers.insert(http::header::CONTENT_TYPE, HeaderValue::from_static("application/custom+xml"));
        original.set_headers(headers);
        let error = with_delete_marker_read_headers(original, &info, None);
        assert_eq!(error.code(), &S3ErrorCode::NoSuchKey);
        assert_eq!(error.status_code(), Some(StatusCode::NOT_FOUND));
        assert_eq!(error.message(), Some("original local read failure"));
        assert_eq!(error.request_id(), Some("request-id"));
        assert_eq!(error.source().unwrap().to_string(), "original storage cause");
        assert_eq!(error.headers().unwrap()["x-test-existing"], "preserved");
        assert_eq!(error.headers().unwrap()[http::header::CONTENT_TYPE], "application/custom+xml");
        assert_eq!(error.headers().unwrap()[X_AMZ_DELETE_MARKER], "true");

        let explicit = info.version_id.unwrap().to_string();
        let error = with_delete_marker_read_headers(S3Error::new(S3ErrorCode::MethodNotAllowed), &info, Some(&explicit));
        assert!(
            !error.headers().unwrap().contains_key(http::header::LAST_MODIFIED),
            "missing metadata cannot invent a date"
        );
    }

    #[test]
    fn delete_marker_read_headers_reject_unrelated_failures_and_versions() {
        let marker_id = Uuid::new_v4();
        let version = marker_id.to_string();
        let mut info = ObjectInfo {
            delete_marker: true,
            version_id: Some(marker_id),
            ..Default::default()
        };
        for (requested, code) in [
            (None, S3ErrorCode::AccessDenied),
            (None, S3ErrorCode::InternalError),
            (None, S3ErrorCode::PreconditionFailed),
            (None, S3ErrorCode::NotModified),
            (None, S3ErrorCode::NoSuchVersion),
            (None, S3ErrorCode::MethodNotAllowed),
            (Some(version.as_str()), S3ErrorCode::NoSuchKey),
            (Some(version.as_str()), S3ErrorCode::AccessDenied),
        ] {
            let error = with_delete_marker_read_headers(S3Error::new(code), &info, requested);
            assert!(error.headers().is_none());
        }
        let wrong_version = Uuid::new_v4().to_string();
        for requested in [wrong_version.as_str(), "null", "", "not-a-version", "bad\r\nheader: injected"] {
            let error = with_delete_marker_read_headers(S3Error::new(S3ErrorCode::MethodNotAllowed), &info, Some(requested));
            assert!(error.headers().is_none());
        }
        let mut original = S3Error::new(S3ErrorCode::NoSuchKey);
        original.set_status_code(StatusCode::FORBIDDEN);
        let error = with_delete_marker_read_headers(original, &info, None);
        assert_eq!(error.status_code(), Some(StatusCode::FORBIDDEN));
        assert!(error.headers().is_none());

        info.delete_marker = false;
        let error = with_delete_marker_read_headers(S3Error::new(S3ErrorCode::NoSuchKey), &info, None);
        assert!(error.headers().is_none(), "a racing PUT is not a delete marker");
        let error = with_delete_marker_read_headers(S3Error::new(S3ErrorCode::MethodNotAllowed), &info, Some(&version));
        assert!(error.headers().is_none());
    }

    #[test]
    fn parse_expires_header_accepts_http_date() {
        let expires = parse_expires_header(Some("Wed, 21 Oct 2015 07:28:00 GMT"))
            .expect("valid Expires header should parse")
            .expect("header should be present");

        assert_eq!(format_http_date(&expires).unwrap(), "Wed, 21 Oct 2015 07:28:00 GMT");
        assert_eq!(expires.offset(), time::UtcOffset::UTC);
        assert!(parse_expires_header(None).expect("absent Expires is valid").is_none());
    }

    #[test]
    fn parse_expires_header_rejects_invalid_http_date() {
        let err = parse_expires_header(Some("not-a-date")).expect_err("invalid Expires header should fail");

        assert_eq!(err.code(), &S3ErrorCode::InvalidArgument);
        assert_eq!(err.status_code(), Some(StatusCode::BAD_REQUEST));
        assert_eq!(err.message(), Some("Invalid Expires header"));
        assert!(err.source().is_none());
    }

    #[test]
    fn http_date_keeps_stored_wall_time_and_four_digit_years() {
        for (timestamp, expected) in [
            (time::macros::datetime!(0000-01-01 00:00 UTC), "Sat, 01 Jan 0000 00:00:00 GMT"),
            (time::macros::datetime!(9999-12-31 23:59:59 UTC), "Fri, 31 Dec 9999 23:59:59 GMT"),
            (time::macros::datetime!(2015-10-21 00:30:45.123 +05:30), "Wed, 21 Oct 2015 00:30:45 GMT"),
        ] {
            assert_eq!(format_http_date(&timestamp).expect("valid HTTP date"), expected);
        }

        let error = format_http_date(&time::macros::datetime!(-0001-12-31 00:00 UTC)).expect_err("year needs four digits");
        assert_eq!(error.code(), &S3ErrorCode::InternalError);
        assert_eq!(error.status_code(), Some(StatusCode::INTERNAL_SERVER_ERROR));
        assert_eq!(error.message(), Some("We encountered an internal error, please try again."));
        let Some(StorageError::Io(source)) = error.source().and_then(|cause| cause.downcast_ref::<StorageError>()) else {
            panic!("invalid year must retain its storage I/O error");
        };
        assert_eq!(
            source.to_string(),
            "Invalid HTTP-date timestamp: time: The year component cannot be formatted into the requested format."
        );
    }

    // classify_response_checksums is the single point that splits decrypted checksum
    // pairs into the five named checksum fields and the additional-algorithm `extra`
    // headers, replacing five copies of the loop. Lock its behaviour (#1252).
    #[test]
    fn classify_response_checksums_splits_typed_and_extra() {
        // Typed algorithms fill named fields; nothing spills into extra.
        let c = classify_response_checksums(
            vec![
                ("CRC32".to_string(), "AAAAAA==".to_string()),
                ("SHA256".to_string(), "c2hhMjU2".to_string()),
                ("CRC64NVME".to_string(), "Zm9vYmFyCg==".to_string()),
            ],
            false,
        );
        assert_eq!(c.crc32.as_deref(), Some("AAAAAA=="));
        assert_eq!(c.sha256.as_deref(), Some("c2hhMjU2"));
        assert_eq!(c.crc64nvme.as_deref(), Some("Zm9vYmFyCg=="));
        assert!(c.extra.is_empty(), "typed algorithms must not land in extra");

        // Additional algorithms land in extra keyed by their response-header name.
        let c = classify_response_checksums(
            vec![
                ("XXHASH3".to_string(), "eHhoMw==".to_string()),
                ("XXHASH64".to_string(), "eHhoNjQ=".to_string()),
                ("XXHASH128".to_string(), "eHhoMTI4".to_string()),
                ("SHA512".to_string(), "c2hhNTEy".to_string()),
                ("MD5".to_string(), "bWQ1".to_string()),
            ],
            false,
        );
        assert!(c.crc32.is_none() && c.sha256.is_none() && c.crc64nvme.is_none());
        let names: Vec<&str> = c.extra.iter().map(|(n, _)| *n).collect();
        for expected in [
            "x-amz-checksum-xxhash3",
            "x-amz-checksum-xxhash64",
            "x-amz-checksum-xxhash128",
            "x-amz-checksum-sha512",
            "x-amz-checksum-md5",
        ] {
            assert!(names.contains(&expected), "extra missing {expected}: {names:?}");
        }
        assert_eq!(c.extra.len(), 5);

        // The checksum-type marker is captured as the type, not mistaken for an algorithm.
        let c = classify_response_checksums(vec![(AMZ_CHECKSUM_TYPE.to_string(), "COMPOSITE".to_string())], false);
        assert!(c.checksum_type.is_some());
        assert!(c.extra.is_empty() && c.crc32.is_none());

        let c = classify_response_checksums(vec![("CRC32".to_string(), "AAAAAA==-2".to_string())], true);
        assert_eq!(c.checksum_type.as_deref(), Some("COMPOSITE"));

        // Empty input yields an all-default result.
        let c = classify_response_checksums(Vec::<(String, String)>::new(), false);
        assert!(c.crc32.is_none() && c.extra.is_empty() && c.checksum_type.is_none());
    }

    #[test]
    fn checksum_scope_of_stored_single_part_reads() {
        for (algorithm, digest, scope) in [
            ("CRC32C", "yZRlqg==", Some("FULL_OBJECT")),
            ("SHA512", "c2hhNTEy", Some("FULL_OBJECT")),
            ("CRC32C", "", None),
            ("unknown-algorithm", "value", None),
        ] {
            let stored = classify_response_checksums([(algorithm.to_owned(), digest.to_owned())], false);
            assert_eq!(stored.checksum_type.as_deref(), scope, "{algorithm} {digest}");
        }
        for (pairs, multipart, expected) in [
            ([(AMZ_CHECKSUM_TYPE, "FULL_OBJECT"), ("CRC32C", "yZRlqg==")], true, "FULL_OBJECT"),
            ([("CRC32C", "yZRlqg==-2"), (AMZ_CHECKSUM_TYPE, "COMPOSITE")], true, "COMPOSITE"),
            ([(AMZ_CHECKSUM_TYPE, "LEGACY"), ("CRC32C", "yZRlqg==")], false, "LEGACY"),
            ([("CRC32C", "yZRlqg=="), (AMZ_CHECKSUM_TYPE, "LEGACY")], false, "LEGACY"),
        ] {
            let stored = classify_response_checksums(pairs.map(|(key, value)| (key.to_owned(), value.to_owned())), multipart);
            assert_eq!(stored.checksum_type.as_deref(), Some(expected));
        }
    }

    #[test]
    fn checksum_type_metadata_keeps_unknown_and_empty_values() {
        for (value, multipart) in [("UNKNOWN-TYPE", false), ("", true), (" mIxEd ", true)] {
            let classified = classify_response_checksums(vec![(AMZ_CHECKSUM_TYPE.to_owned(), value.to_owned())], multipart);
            assert_eq!(classified.checksum_type.as_deref(), Some(value));
        }
    }

    #[test]
    fn native_range_core_preserves_boundaries() {
        use rustfs_gateway_types::ByteRange;
        for (range, expected) in [
            (ByteRange::From { first: 0 }, (false, 0, -1)),
            (
                ByteRange::FromTo {
                    first: 0,
                    last: i64::MAX as u64,
                },
                (false, 0, i64::MAX),
            ),
            (ByteRange::Suffix { length: u64::MAX }, (true, i64::MAX, -1)),
        ] {
            let actual = byte_range_to_http_range_spec(range).unwrap();
            assert_eq!((actual.is_suffix_length, actual.start, actual.end), expected);
        }
        native_range_core_rejects_invalid_boundaries();
    }

    #[test]
    fn native_range_core_rejects_invalid_boundaries() {
        use rustfs_gateway_types::ByteRange;
        for range in [
            ByteRange::Suffix { length: 0 },
            ByteRange::From {
                first: i64::MAX as u64 + 1,
            },
            ByteRange::From { first: u64::MAX },
            ByteRange::FromTo {
                first: 0,
                last: i64::MAX as u64 + 1,
            },
            ByteRange::FromTo {
                first: 0,
                last: u64::MAX,
            },
        ] {
            assert_eq!(
                byte_range_to_http_range_spec(range).unwrap_err().code(),
                &rustfs_s3_types::S3ErrorCode::InvalidRange
            );
        }
    }

    #[test]
    fn trailing_checksums_select_the_exact_algorithm_and_preserve_trailer_state() {
        use rustfs_rio::{SharedTrailerSource, TrailerSource, TrailerValue};
        use std::sync::atomic::{AtomicUsize, Ordering};

        struct Trailer {
            header: Option<String>,
            value: TrailerValue,
            reads: AtomicUsize,
        }

        impl TrailerSource for Trailer {
            fn lookup(&self, name: &str) -> TrailerValue {
                assert_eq!(Some(name), self.header.as_deref());
                self.reads.fetch_add(1, Ordering::Relaxed);
                self.value.clone()
            }
        }

        let supported = ["CRC32", "CRC32C", "SHA1", "SHA256", "CRC64NVME"];
        let ignored = [
            "",
            "crc32",
            "Sha256",
            "UNKNOWN",
            "MD5",
            "SHA512",
            "XXHASH64",
            "XXHASH3",
            "XXHASH128",
        ];
        for name in supported.into_iter().chain(ignored).map(Some).chain([None]) {
            let target = supported.iter().position(|&algorithm| Some(algorithm) == name);
            for value in [
                TrailerValue::Pending,
                TrailerValue::Missing,
                TrailerValue::Present("trailer".into()),
                TrailerValue::Present(String::new()),
            ] {
                let trailer = Arc::new(Trailer {
                    header: target.map(|slot| format!("x-amz-checksum-{}", supported[slot].to_ascii_lowercase())),
                    value: value.clone(),
                    reads: AtomicUsize::new(0),
                });
                let source: SharedTrailerSource = trailer.clone();
                let mut sums = PutObjectChecksums {
                    crc32: Some("input".into()),
                    crc32c: Some("input".into()),
                    sha1: Some("input".into()),
                    sha256: Some("input".into()),
                    crc64nvme: Some("input".into()),
                };
                apply_trailing_checksums_native(name, &Some(source), &mut sums);
                assert_eq!(trailer.reads.load(Ordering::Relaxed), usize::from(target.is_some()), "{name:?}");

                let mut expected = [Some("input"); 5];
                if let Some(slot) = target {
                    expected[slot] = match &value {
                        TrailerValue::Pending => Some("input"),
                        TrailerValue::Missing => None,
                        TrailerValue::Present(value) => Some(value.as_str()),
                    };
                }
                assert_eq!(
                    [
                        sums.crc32.as_deref(),
                        sums.crc32c.as_deref(),
                        sums.sha1.as_deref(),
                        sums.sha256.as_deref(),
                        sums.crc64nvme.as_deref()
                    ],
                    expected,
                    "{name:?} {value:?}"
                );
            }
        }
    }

    // additional_checksum_echo_pairs derives the PutObject/UploadPart response echo for
    // additional algorithms from the server-computed checksum, and nothing for the
    // five typed ones (those go through typed output fields).
    #[test]
    fn additional_checksum_echo_pairs_only_for_new_algorithms() {
        // Typed algorithm → no echo pair.
        let sha256 = rustfs_rio::Checksum::new_from_data(rustfs_rio::ChecksumType::SHA256, b"data");
        assert!(additional_checksum_echo_pairs(&sha256).is_empty());

        // Additional algorithm → exactly one (header, value) pair matching the digest.
        let xxh3 = rustfs_rio::Checksum::new_from_data(rustfs_rio::ChecksumType::XXHASH3, b"data");
        let pairs = additional_checksum_echo_pairs(&xxh3);
        assert_eq!(pairs.len(), 1);
        assert_eq!(pairs[0].0, "x-amz-checksum-xxhash3");
        assert_eq!(pairs[0].1, xxh3.as_ref().unwrap().encoded);

        // MD5 additional checksum is echoed too.
        let md5 = rustfs_rio::Checksum::new_from_data(rustfs_rio::ChecksumType::MD5, b"data");
        let pairs = additional_checksum_echo_pairs(&md5);
        assert_eq!(pairs.len(), 1);
        assert_eq!(pairs[0].0, "x-amz-checksum-md5");

        // None → empty.
        assert!(additional_checksum_echo_pairs(&None).is_empty());
    }

    #[test]
    fn inject_additional_checksum_headers_writes_all_pairs() {
        let mut headers = HeaderMap::new();
        inject_additional_checksum_headers(
            &mut headers,
            &[
                ("x-amz-checksum-xxhash3", "eHhoMw==".to_string()),
                ("x-amz-checksum-md5", "bWQ1".to_string()),
            ],
        );
        assert_eq!(headers.get("x-amz-checksum-xxhash3").unwrap(), "eHhoMw==");
        assert_eq!(headers.get("x-amz-checksum-md5").unwrap(), "bWQ1");
        // Empty input is a no-op.
        let mut empty = HeaderMap::new();
        inject_additional_checksum_headers(&mut empty, &[]);
        assert!(empty.is_empty());
    }

    #[test]
    fn inject_accept_ranges_header_writes_static_bytes_value() {
        let mut headers = HeaderMap::new();
        inject_accept_ranges_header(&mut headers);

        assert_eq!(headers.get(http::header::ACCEPT_RANGES).unwrap(), ACCEPT_RANGES_BYTES);
    }

    #[test]
    fn internal_object_info_lookup_opts_drops_http_preconditions() {
        let version_id = Uuid::new_v4().to_string();
        let opts = ObjectOptions {
            version_id: Some(version_id.clone()),
            no_lock: true,
            http_preconditions: Some(HTTPPreconditions {
                if_none_match: Some("\"etag\"".to_string()),
                if_match: Some("\"other\"".to_string()),
                ..Default::default()
            }),
            ..Default::default()
        };

        let lookup_opts = internal_object_info_lookup_opts(opts);

        assert!(lookup_opts.http_preconditions.is_none());
        assert_eq!(lookup_opts.version_id.as_deref(), Some(version_id.as_str()));
        assert!(lookup_opts.no_lock);
    }

    fn bucket_sse_config_with(algorithm: &str, kms_key_id: Option<&str>) -> ServerSideEncryptionConfiguration {
        ServerSideEncryptionConfiguration {
            rules: vec![ServerSideEncryptionRule {
                apply_server_side_encryption_by_default: Some(ServerSideEncryptionByDefault {
                    sse_algorithm: algorithm.to_owned(),
                    kms_master_key_id: kms_key_id.map(str::to_owned),
                }),
                blocked_encryption_types: None,
                bucket_key_enabled: None,
            }],
        }
    }

    #[test]
    fn resolve_bucket_default_sse_prefers_the_request_over_the_bucket_default() {
        let config = bucket_sse_config_with(AMZ_ENCRYPTION_KMS, Some("bucket-key"));

        let (sse, kms_key_id) = resolve_bucket_default_sse(
            Some(&config),
            Some(String::from(AMZ_ENCRYPTION_AES)),
            Some("request-key".to_string()),
            false,
        );

        assert_eq!(sse.as_deref(), Some(AMZ_ENCRYPTION_AES));
        assert_eq!(kms_key_id.as_deref(), Some("request-key"));
    }

    #[test]
    fn resolve_bucket_default_sse_reduces_an_arn_prefixed_key_name_in_the_request() {
        let config = bucket_sse_config_with(AMZ_ENCRYPTION_KMS, Some("bucket-key"));
        let aws_key_arn = "arn:aws:kms:eu-north-1:111122223333:key/74e5921e-107a-4584-bfda-a5dadeb3e13e";

        for (requested, resolved) in [
            ("arn:aws:kms:request-key", "request-key"),
            ("request-key", "request-key"),
            (aws_key_arn, aws_key_arn),
        ] {
            for bucket_sse_config in [None, Some(&config)] {
                let (sse, kms_key_id) = resolve_bucket_default_sse(
                    bucket_sse_config,
                    Some(String::from(AMZ_ENCRYPTION_KMS)),
                    Some(requested.to_string()),
                    false,
                );

                assert_eq!(sse.as_deref(), Some(AMZ_ENCRYPTION_KMS));
                assert_eq!(kms_key_id.as_deref(), Some(resolved), "requested {requested}");
            }
        }
    }

    #[test]
    fn resolve_bucket_default_sse_returns_the_bucket_default_key_id_as_configured() {
        let config = bucket_sse_config_with(AMZ_ENCRYPTION_KMS, Some("arn:aws:kms:bucket-key"));

        let (sse, kms_key_id) = resolve_bucket_default_sse(Some(&config), None, None, false);

        assert_eq!(sse.as_deref(), Some(AMZ_ENCRYPTION_KMS));
        assert_eq!(kms_key_id.as_deref(), Some("arn:aws:kms:bucket-key"));
    }

    #[test]
    fn resolve_bucket_default_sse_does_not_inherit_a_kms_key_for_an_explicit_sse_s3_request() {
        let config = bucket_sse_config_with(AMZ_ENCRYPTION_KMS, Some("bucket-key"));

        let (sse, kms_key_id) = resolve_bucket_default_sse(Some(&config), Some(String::from(AMZ_ENCRYPTION_AES)), None, false);

        assert_eq!(sse.as_deref(), Some(AMZ_ENCRYPTION_AES));
        assert!(kms_key_id.is_none(), "an SSE-S3 request must not inherit the bucket KMS key");
    }

    #[test]
    fn resolve_bucket_default_sse_fills_gaps_from_the_bucket_default() {
        let config = bucket_sse_config_with(AMZ_ENCRYPTION_KMS, Some("bucket-key"));

        let (sse, kms_key_id) = resolve_bucket_default_sse(Some(&config), None, None, false);

        assert_eq!(sse.as_deref(), Some(AMZ_ENCRYPTION_KMS));
        assert_eq!(kms_key_id.as_deref(), Some("bucket-key"));
    }

    #[test]
    fn resolve_bucket_default_sse_falls_back_to_aes256_for_an_unknown_algorithm() {
        // PutBucketEncryption refuses unknown algorithms, so this is reachable
        // only through a configuration stored before that check or through
        // hand-edited bucket metadata. All three call sites share this single
        // decision (backlog#1826).
        let config = bucket_sse_config_with("garbage", None);

        let (sse, kms_key_id) = resolve_bucket_default_sse(Some(&config), None, None, false);

        assert_eq!(sse.as_deref(), Some(AMZ_ENCRYPTION_AES));
        assert!(kms_key_id.is_none());
    }

    #[test]
    fn resolve_bucket_default_sse_suppresses_the_default_for_explicit_ssec() {
        let config = bucket_sse_config_with(AMZ_ENCRYPTION_AES, Some("bucket-key"));

        let (sse, kms_key_id) = resolve_bucket_default_sse(Some(&config), None, None, true);

        assert!(sse.is_none(), "an SSE-C destination must not also get managed encryption");
        assert!(kms_key_id.is_none());
    }

    #[test]
    fn resolve_bucket_default_sse_returns_nothing_without_a_bucket_default() {
        let (sse, kms_key_id) = resolve_bucket_default_sse(None, None, None, false);

        assert!(sse.is_none());
        assert!(kms_key_id.is_none());
    }

    #[test]
    fn build_put_like_object_lock_metadata_rejects_mode_without_retain_until_date() {
        let err = build_put_like_object_lock_metadata_native(
            "test-bucket",
            &metadata_sys::ObjectLockConfigState::ConfirmedAbsent,
            None,
            Some("GOVERNANCE".to_owned()),
            None,
        )
        .unwrap_err();

        assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);
        assert_eq!(err.message(), Some(ERR_OBJECT_LOCK_RETENTION_HEADERS_MUST_BE_PAIRED));
    }

    #[test]
    fn object_lock_checks_required_reuses_authoritative_state() {
        assert!(!object_lock_checks_required_for_state(
            &metadata_sys::ObjectLockConfigState::ConfirmedAbsent
        ));

        let configured = metadata_sys::ObjectLockConfigState::Configured {
            config: rustfs_gateway_types::persistence::PersistedObjectLockConfiguration {
                object_lock_enabled: Some("Enabled".to_owned()),
                rule: None,
            },
            updated_at: OffsetDateTime::now_utc(),
        };
        assert!(object_lock_checks_required_for_state(&configured));
        assert!(object_lock_checks_required_for_state(&metadata_sys::ObjectLockConfigState::Fabricated));
    }

    #[test]
    fn build_put_like_object_lock_metadata_rejects_retain_until_date_without_mode() {
        let retain_until = OffsetDateTime::now_utc() + time::Duration::days(1);
        let err = build_put_like_object_lock_metadata_native(
            "test-bucket",
            &metadata_sys::ObjectLockConfigState::ConfirmedAbsent,
            None,
            None,
            Some(retain_until),
        )
        .unwrap_err();

        assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);
        assert_eq!(err.message(), Some(ERR_OBJECT_LOCK_RETENTION_HEADERS_MUST_BE_PAIRED));
    }

    #[test]
    fn put_like_lock_arguments_are_not_xml_documents() {
        let lock = bucket_default_retention_state("GOVERNANCE");
        let future = OffsetDateTime::now_utc() + time::Duration::days(1);
        for (hold, mode) in [
            (Some("on"), None),
            (Some("UNKNOWN"), None),
            (None, Some("governance")),
            (None, Some("ARCHIVE")),
            (Some("on"), Some("COMPLIANCE")),
        ] {
            let err = build_put_like_object_lock_metadata_native(
                "test-bucket",
                &lock,
                hold.map(str::to_owned),
                mode.map(str::to_owned),
                mode.map(|_| future),
            )
            .unwrap_err();
            assert_eq!(err.code(), &S3ErrorCode::InvalidArgument, "{hold:?} {mode:?}");
        }
    }

    const NO_BUCKET_LOCK: metadata_sys::ObjectLockConfigState = metadata_sys::ObjectLockConfigState::ConfirmedAbsent;

    fn bucket_default_retention_state(mode: &'static str) -> metadata_sys::ObjectLockConfigState {
        metadata_sys::ObjectLockConfigState::Configured {
            config: rustfs_gateway_types::persistence::PersistedObjectLockConfiguration {
                object_lock_enabled: Some("Enabled".to_owned()),
                rule: Some(rustfs_gateway_types::persistence::PersistedObjectLockRule {
                    default_retention: Some(rustfs_gateway_types::persistence::PersistedDefaultRetention {
                        mode: Some(mode.to_owned()),
                        days: Some(1),
                        years: None,
                    }),
                }),
            },
            updated_at: OffsetDateTime::now_utc(),
        }
    }

    fn object_info_with_lock_metadata(metadata: HashMap<String, String>) -> ObjectInfo {
        ObjectInfo {
            user_defined: Arc::new(metadata),
            mod_time: Some(OffsetDateTime::now_utc()),
            ..Default::default()
        }
    }

    fn compliance_retained_object_info() -> ObjectInfo {
        let mut metadata = HashMap::new();
        metadata.insert(AMZ_OBJECT_LOCK_MODE_LOWER.to_string(), "COMPLIANCE".to_string());
        metadata.insert(AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE_LOWER.to_string(), "2030-01-01T00:00:00Z".to_string());
        object_info_with_lock_metadata(metadata)
    }

    fn legal_hold_object_info() -> ObjectInfo {
        let mut metadata = HashMap::new();
        metadata.insert(AMZ_OBJECT_LOCK_LEGAL_HOLD_LOWER.to_string(), "ON".to_string());
        object_info_with_lock_metadata(metadata)
    }

    #[test]
    fn validate_existing_object_lock_allows_versioned_new_version_with_compliance_retention() {
        let opts = ObjectOptions {
            versioned: true,
            version_id: None,
            ..Default::default()
        };

        validate_existing_object_lock_for_write(&NO_BUCKET_LOCK, &compliance_retained_object_info(), &opts)
            .expect("versioned put should create a new version");
    }

    #[test]
    fn validate_existing_object_lock_allows_versioned_new_version_with_legal_hold() {
        let opts = ObjectOptions {
            versioned: true,
            version_id: None,
            ..Default::default()
        };

        validate_existing_object_lock_for_write(&NO_BUCKET_LOCK, &legal_hold_object_info(), &opts)
            .expect("versioned put should create a new version");
    }

    #[test]
    fn validate_existing_object_lock_blocks_unversioned_compliance_overwrite() {
        let err = validate_existing_object_lock_for_write(
            &NO_BUCKET_LOCK,
            &compliance_retained_object_info(),
            &ObjectOptions::default(),
        )
        .expect_err("unversioned overwrite should still be blocked");

        assert_eq!(err.code(), &S3ErrorCode::AccessDenied);
    }

    #[test]
    fn validate_existing_object_lock_blocks_suspended_version_compliance_overwrite() {
        let opts = ObjectOptions {
            versioned: true,
            version_suspended: true,
            version_id: None,
            ..Default::default()
        };
        let err = validate_existing_object_lock_for_write(&NO_BUCKET_LOCK, &compliance_retained_object_info(), &opts)
            .expect_err("suspended versioning overwrite should still be blocked");

        assert_eq!(err.code(), &S3ErrorCode::AccessDenied);
    }

    #[test]
    fn validate_existing_object_lock_preserves_named_version_on_suspended_put() {
        let mut current = compliance_retained_object_info();
        current.version_id = Some(Uuid::new_v4());
        let opts = ObjectOptions {
            version_suspended: true,
            ..Default::default()
        };
        validate_existing_object_lock_for_write(&NO_BUCKET_LOCK, &current, &opts)
            .expect("a suspended PUT keeps the named version and its retention");
    }

    #[test]
    fn validate_existing_object_lock_blocks_explicit_version_compliance_overwrite() {
        let opts = ObjectOptions {
            versioned: true,
            version_id: Some(Uuid::new_v4().to_string()),
            ..Default::default()
        };
        let err = validate_existing_object_lock_for_write(&NO_BUCKET_LOCK, &compliance_retained_object_info(), &opts)
            .expect_err("explicit version overwrite should still be blocked");

        assert_eq!(err.code(), &S3ErrorCode::AccessDenied);
    }

    /// The source's lock state governs the replica (rustfs/backlog#1953):
    /// an authorized replication write carrying the locking category's source
    /// timestamp and compatible lock metadata passes to the set layer's
    /// metadata-only LWW commit, while forged timestamps cannot clear or weaken
    /// active COMPLIANCE retention or strip LegalHold without explicit ON|OFF.
    #[test]
    fn validate_existing_object_lock_allows_authorized_replication_overwrite() {
        let mut preserved_lock = (*compliance_retained_object_info().user_defined).clone();
        preserved_lock.insert(AMZ_OBJECT_LOCK_LEGAL_HOLD_LOWER.to_string(), "OFF".to_string());
        let opts = ObjectOptions {
            versioned: true,
            version_id: Some(Uuid::new_v4().to_string()),
            replication_request: true,
            replication_retention_timestamp: Some(OffsetDateTime::UNIX_EPOCH),
            replication_legalhold_timestamp: Some(OffsetDateTime::UNIX_EPOCH),
            user_defined: preserved_lock,
            ..Default::default()
        };

        validate_existing_object_lock_for_write(&NO_BUCKET_LOCK, &compliance_retained_object_info(), &opts)
            .expect("replication write preserving COMPLIANCE retention must pass pre-check");
        validate_existing_object_lock_for_write(&NO_BUCKET_LOCK, &legal_hold_object_info(), &opts)
            .expect("replication write carrying explicit legal-hold OFF must pass pre-check");

        // Forged future timestamps with absent lock headers must never clear COMPLIANCE or legal hold.
        let forged = ObjectOptions {
            replication_retention_timestamp: Some(
                OffsetDateTime::parse("2099-01-01T00:00:00Z", &time::format_description::well_known::Rfc3339).expect("valid"),
            ),
            replication_legalhold_timestamp: Some(
                OffsetDateTime::parse("2099-01-01T00:00:00Z", &time::format_description::well_known::Rfc3339).expect("valid"),
            ),
            user_defined: HashMap::new(),
            ..opts
        };
        let err = validate_existing_object_lock_for_write(&NO_BUCKET_LOCK, &compliance_retained_object_info(), &forged)
            .expect_err("forged replication timestamps must not clear COMPLIANCE retention");
        assert_eq!(err.code(), &S3ErrorCode::AccessDenied);
        let err = validate_existing_object_lock_for_write(&NO_BUCKET_LOCK, &legal_hold_object_info(), &forged)
            .expect_err("forged replication timestamps without explicit legal-hold status must not strip hold");
        assert_eq!(err.code(), &S3ErrorCode::AccessDenied);
    }

    /// Without the locking category's source timestamp the LWW merge cannot
    /// judge it, so the write stays rejected instead of lifting the lock.
    #[test]
    fn validate_existing_object_lock_rejects_replication_overwrite_without_lock_timestamp() {
        let opts = ObjectOptions {
            versioned: true,
            version_id: Some(Uuid::new_v4().to_string()),
            replication_request: true,
            replication_tagging_timestamp: Some(OffsetDateTime::UNIX_EPOCH),
            ..Default::default()
        };

        let err = validate_existing_object_lock_for_write(&NO_BUCKET_LOCK, &compliance_retained_object_info(), &opts)
            .expect_err("COMPLIANCE lock must hold without a retention source timestamp");
        assert_eq!(err.code(), &S3ErrorCode::AccessDenied);
        let err = validate_existing_object_lock_for_write(&NO_BUCKET_LOCK, &legal_hold_object_info(), &opts)
            .expect_err("legal hold must hold without a legal-hold source timestamp");
        assert_eq!(err.code(), &S3ErrorCode::AccessDenied);
    }

    /// The bucket default retention locks a version without explicit
    /// retention keys; the pre-check judges the same authoritative state as
    /// the set-layer gate, so a tagging-only or lock-clearing replication
    /// write is rejected and only a compatible retention decision passes.
    #[test]
    fn validate_existing_object_lock_judges_bucket_default_retention_for_replication_overwrite() {
        let default_protected = object_info_with_lock_metadata(HashMap::new());
        let tagging_only = ObjectOptions {
            versioned: true,
            version_id: Some(Uuid::new_v4().to_string()),
            replication_request: true,
            replication_tagging_timestamp: Some(OffsetDateTime::UNIX_EPOCH),
            ..Default::default()
        };

        for mode in ["COMPLIANCE", "GOVERNANCE"] {
            let state = bucket_default_retention_state(mode);
            let err = validate_existing_object_lock_for_write(&state, &default_protected, &tagging_only)
                .expect_err("bucket default retention must hold without a retention source timestamp");
            assert_eq!(err.code(), &S3ErrorCode::AccessDenied, "{mode}");

            let forged_clear = ObjectOptions {
                replication_retention_timestamp: Some(OffsetDateTime::UNIX_EPOCH),
                ..tagging_only.clone()
            };
            let err = validate_existing_object_lock_for_write(&state, &default_protected, &forged_clear)
                .expect_err("bucket default retention must not be cleared without valid retention/bypass");
            assert_eq!(err.code(), &S3ErrorCode::AccessDenied, "{mode}");

            let with_preserving_retention = ObjectOptions {
                replication_retention_timestamp: Some(OffsetDateTime::UNIX_EPOCH),
                user_defined: HashMap::from([
                    (AMZ_OBJECT_LOCK_MODE_LOWER.to_string(), mode.to_string()),
                    (AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE_LOWER.to_string(), "2099-01-01T00:00:00Z".to_string()),
                ]),
                ..tagging_only.clone()
            };
            validate_existing_object_lock_for_write(&state, &default_protected, &with_preserving_retention)
                .expect("compatible retention metadata with source timestamp hands the default retention to LWW");
        }

        // Without a bucket default the same version is simply unlocked.
        validate_existing_object_lock_for_write(&NO_BUCKET_LOCK, &default_protected, &tagging_only)
            .expect("no bucket default, no lock");
    }

    #[test]
    fn aws_chunked_put_prefers_decoded_content_length() {
        let mut headers = HeaderMap::new();
        headers.insert("content-encoding", HeaderValue::from_static("aws-chunked"));
        headers.insert(AMZ_DECODED_CONTENT_LENGTH, HeaderValue::from_static("71680"));

        let decoded = decoded_content_length_from_headers(&headers).expect("decoded content length should parse");
        assert!(request_uses_aws_chunked(&headers));
        assert_eq!(decoded, Some(71680));

        let resolved = match (request_uses_aws_chunked(&headers), decoded, Some(99999)) {
            (true, Some(decoded), _) => decoded,
            (_, _, Some(c)) => c,
            (_, Some(decoded), None) => decoded,
            _ => unreachable!("test provides a valid size source"),
        };

        assert_eq!(resolved, 71680);
    }

    #[test]
    fn s3s_body_error_to_io_preserves_upload_stream_error_source() {
        let error = s3s_body_error_to_io(Box::new(rustfs_rio::IncompleteBody { remaining: 7 }));

        assert_eq!(
            error
                .get_ref()
                .and_then(|source| source.downcast_ref::<rustfs_rio::IncompleteBody>())
                .map(|err| err.remaining),
            Some(7)
        );
    }

    #[test]
    fn response_storage_class_reports_effective_layout_and_preserves_transition_tier() {
        let metadata = HashMap::new();
        let standard_info = ObjectInfo {
            storage_class: Some(storageclass::STANDARD.to_string()),
            user_defined: Arc::new(metadata.clone()),
            ..Default::default()
        };
        assert!(response_storage_class_name(&standard_info, &metadata).is_none());

        let mut metadata = HashMap::new();
        metadata.insert(AMZ_STORAGE_CLASS.to_string(), storageclass::STANDARD_IA.to_string());
        let label_only_info = ObjectInfo {
            storage_class: Some(storageclass::STANDARD_IA.to_string()),
            user_defined: Arc::new(metadata.clone()),
            ..Default::default()
        };
        assert!(
            response_storage_class_name(&label_only_info, &metadata).is_none(),
            "historical STANDARD_IA labels must report the effective implicit STANDARD layout"
        );

        let rrs_info = ObjectInfo {
            storage_class: Some(storageclass::RRS.to_string()),
            ..Default::default()
        };
        assert_eq!(
            response_storage_class_name(&rrs_info, &HashMap::new()).as_deref(),
            Some(storageclass::RRS)
        );

        let mut transitioned_info = label_only_info;
        transitioned_info.transitioned_object.tier = "WARM-TIER".to_string();
        assert!(
            response_storage_class_name(&transitioned_info, &metadata).is_none(),
            "a tier name without a completed transition must not override the effective local class"
        );
        transitioned_info.transitioned_object.status = rustfs_filemeta::TRANSITION_COMPLETE.to_string();
        assert_eq!(response_storage_class_name(&transitioned_info, &metadata).as_deref(), Some("WARM-TIER"));

        let mut metadata = HashMap::new();
        metadata.insert(AMZ_STORAGE_CLASS.to_string(), storageclass::STANDARD.to_string());
        let standard_metadata_info = ObjectInfo {
            storage_class: None,
            user_defined: Arc::new(metadata.clone()),
            ..Default::default()
        };
        assert!(
            response_storage_class_name(&standard_metadata_info, &metadata).is_none(),
            "STANDARD must be omitted even when it only arrives via metadata fallback"
        );
    }

    #[test]
    fn response_storage_class_for_object_attributes_defaults_to_standard_when_requested() {
        let metadata = HashMap::new();
        let info = ObjectInfo {
            storage_class: None,
            user_defined: Arc::new(metadata.clone()),
            ..Default::default()
        };

        assert_eq!(
            response_storage_class_for_object_attributes(&info, &metadata, true).as_deref(),
            Some(storageclass::STANDARD)
        );

        let legacy_info = ObjectInfo {
            storage_class: Some(storageclass::STANDARD_IA.to_string()),
            ..Default::default()
        };
        assert_eq!(
            response_storage_class_for_object_attributes(&legacy_info, &HashMap::new(), true).as_deref(),
            Some(storageclass::STANDARD)
        );
    }

    #[test]
    fn response_storage_class_for_object_attributes_skips_value_when_not_requested() {
        let metadata = HashMap::new();
        let info = ObjectInfo {
            storage_class: Some(storageclass::STANDARD_IA.to_string()),
            user_defined: Arc::new(metadata.clone()),
            ..Default::default()
        };

        assert!(
            response_storage_class_for_object_attributes(&info, &metadata, false).is_none(),
            "StorageClass must only be returned when explicitly requested"
        );
    }

    #[test]
    fn expected_current_version_header_normalizes_uuid_and_null() {
        let version = Uuid::new_v4();
        let mut headers = HeaderMap::new();
        headers.insert(
            RUSTFS_EXPECTED_CURRENT_VERSION_ID,
            HeaderValue::from_str(&version.to_string().to_uppercase()).unwrap(),
        );
        assert_eq!(expected_current_version_id(&headers).unwrap(), Some(version.to_string()));

        headers.insert(RUSTFS_EXPECTED_CURRENT_VERSION_ID, HeaderValue::from_static(" null "));
        assert_eq!(expected_current_version_id(&headers).unwrap(), Some(Uuid::nil().to_string()));
    }

    #[test]
    fn expected_current_version_header_rejects_empty_and_malformed_values() {
        for value in ["", "not-a-version"] {
            let mut headers = HeaderMap::new();
            headers.insert(RUSTFS_EXPECTED_CURRENT_VERSION_ID, HeaderValue::from_str(value).unwrap());
            assert_eq!(expected_current_version_id(&headers).unwrap_err().code(), &S3ErrorCode::InvalidArgument);
        }
    }

    #[test]
    fn build_put_object_expiration_header_returns_none_for_non_delete_events() {
        let event = lifecycle::Event {
            action: lifecycle::IlmAction::TransitionAction,
            rule_id: "rule-1".to_string(),
            due: Some(OffsetDateTime::from_unix_timestamp(1_700_000_000).unwrap()),
            noncurrent_days: 0,
            newer_noncurrent_versions: 0,
            storage_class: String::new(),
            expiry_policy: None,
        };

        assert!(build_put_object_expiration_header(&event).is_none());
    }

    #[test]
    fn expiration_header_ignores_unsafe_legacy_rule_ids() {
        let mut event = lifecycle::Event {
            action: lifecycle::IlmAction::DeleteAction,
            rule_id: String::new(),
            due: Some(OffsetDateTime::from_unix_timestamp(1_700_000_000).expect("valid expiry")),
            noncurrent_days: 0,
            newer_noncurrent_versions: 0,
            storage_class: String::new(),
            expiry_policy: None,
        };
        for id in ["rule\nname", "rule\rname", "rule\0name", "rule\u{7f}name"] {
            event.rule_id = id.to_owned();
            assert!(build_put_object_expiration_header(&event).is_none(), "{id:?}");
        }
        event.rule_id = "保留策略".to_owned();
        let header = build_put_object_expiration_header(&event).expect("valid UTF-8 IDs remain supported");
        assert!(http::HeaderValue::from_bytes(header.as_bytes()).is_ok());
        assert!(header.contains("保留策略"));
    }

    #[test]
    fn build_put_object_expiration_header_formats_expected_value() {
        let expire_time = OffsetDateTime::from_unix_timestamp(1_700_000_000).unwrap();
        let event = lifecycle::Event {
            action: lifecycle::IlmAction::DeleteAction,
            rule_id: "rule-1".to_string(),
            due: Some(expire_time),
            noncurrent_days: 0,
            newer_noncurrent_versions: 0,
            storage_class: String::new(),
            expiry_policy: None,
        };

        // HTTP-date, not RFC 3339: the AWS SDKs parse this field with an
        // RFC 822 parser, so `2026-10-02T00:00:00Z` loses the metadata.
        let expected = "expiry-date=\"Tue, 14 Nov 2023 22:13:20 GMT\", rule-id=\"rule-1\"";
        assert_eq!(build_put_object_expiration_header(&event), Some(expected.to_string()));
    }

    #[test]
    fn build_put_object_expiration_header_requires_rule_id_and_due_time() {
        let event = lifecycle::Event {
            action: lifecycle::IlmAction::DeleteAction,
            rule_id: String::new(),
            due: Some(OffsetDateTime::from_unix_timestamp(1_700_000_000).unwrap()),
            noncurrent_days: 0,
            newer_noncurrent_versions: 0,
            storage_class: String::new(),
            expiry_policy: None,
        };

        assert!(build_put_object_expiration_header(&event).is_none());

        let event = lifecycle::Event {
            action: lifecycle::IlmAction::DeleteAction,
            rule_id: "rule-1".to_string(),
            due: Some(OffsetDateTime::UNIX_EPOCH),
            noncurrent_days: 0,
            newer_noncurrent_versions: 0,
            storage_class: String::new(),
            expiry_policy: None,
        };

        assert!(build_put_object_expiration_header(&event).is_none());
    }

    // -- Range: u64 -> i64 lossless conversion (issue rustfs/backlog#1322) --

    const I64_MAX_AS_U64: u64 = i64::MAX as u64;

    #[test]
    fn unsatisfied_read_range_reports_only_known_representation_lengths() {
        let range = HTTPRangeSpec {
            is_suffix_length: false,
            start: 20,
            end: 25,
        };
        for size in [0, 12] {
            let err = read_range_offsets(&range, size).expect_err("unsatisfied range");
            assert_eq!(err.code(), &S3ErrorCode::InvalidRange);
            assert_eq!(
                err.headers()
                    .and_then(|headers| headers.get(http::header::CONTENT_RANGE))
                    .and_then(|value| value.to_str().ok()),
                Some(format!("bytes */{size}").as_str())
            );
        }
        let err = read_range_offsets(&range, -1).expect_err("unknown size");
        assert!(
            !err.headers()
                .is_some_and(|headers| headers.contains_key(http::header::CONTENT_RANGE))
        );
        assert_eq!(read_range_offsets(&range, 23).expect("clamped range"), (20, 3));
    }

    /// The conversion itself: native `ByteRange` (u64) -> internal `HTTPRangeSpec`
    /// (i64). This directly guards the suffix truncation fix. Reverting to
    /// `length as i64` regresses the zero-suffix, `i64::MAX + 1` and `u64::MAX`
    /// rows below.
    #[test]
    fn range_to_http_range_spec_is_lossless() {
        // Zero-length suffix (`bytes=-0`) is unsatisfiable -> InvalidRange (416),
        // never a 0-length 206.
        let zero_suffix = byte_range_to_http_range_spec(rustfs_gateway_types::ByteRange::Suffix { length: 0 });
        assert_eq!(
            zero_suffix.as_ref().err().map(|e| e.code()),
            Some(&rustfs_s3_types::S3ErrorCode::InvalidRange),
            "bytes=-0 must map to InvalidRange (416)"
        );

        // Suffix conversions: positive `start` holds the suffix length; values
        // above i64::MAX clamp to i64::MAX (they always cover the whole object).
        let suffix_cases = [
            (1_u64, 1_i64),
            (I64_MAX_AS_U64, i64::MAX),
            (I64_MAX_AS_U64 + 1, i64::MAX), // was i64::MIN under `as i64` -> checked_neg overflow
            (u64::MAX, i64::MAX),           // was -1 under `as i64` -> read as "last 1 byte"
        ];
        for (length, expected_start) in suffix_cases {
            let spec = byte_range_to_http_range_spec(rustfs_gateway_types::ByteRange::Suffix { length })
                .unwrap_or_else(|_| panic!("suffix {length} must convert losslessly"));
            assert!(spec.is_suffix_length, "suffix {length} must stay a suffix spec");
            assert_eq!(spec.start, expected_start, "suffix {length} start");
            assert_eq!(spec.end, -1, "suffix {length} end");
        }

        // Int ranges: s3s already rejects first/last > i64::MAX, so the checked
        // cast never truncates. first-last and open-ended must not regress.
        let int_first_last = byte_range_to_http_range_spec(rustfs_gateway_types::ByteRange::FromTo { first: 10, last: 20 })
            .expect("first-last converts");
        assert!(!int_first_last.is_suffix_length);
        assert_eq!((int_first_last.start, int_first_last.end), (10, 20));

        let int_open =
            byte_range_to_http_range_spec(rustfs_gateway_types::ByteRange::From { first: 5 }).expect("open-ended converts");
        assert_eq!((int_open.start, int_open.end), (5, -1));

        let int_max = byte_range_to_http_range_spec(rustfs_gateway_types::ByteRange::FromTo {
            first: I64_MAX_AS_U64,
            last: I64_MAX_AS_U64,
        })
        .expect("i64::MAX int converts");
        assert_eq!((int_max.start, int_max.end), (i64::MAX, i64::MAX));
    }

    /// Observable end-to-end effect the GET/HEAD handlers derive from a range
    /// spec: `HTTPRangeSpec::get_offset_length` yields the (offset, length)
    /// that becomes `Content-Length` and `Content-Range`, or an error that
    /// surfaces as 416. Covers empty / 1-byte / normal objects.
    #[test]
    fn range_suffix_offset_length_matches_s3_semantics() {
        // Expected outcome for a satisfiable range, or `None` for 416.
        #[derive(Debug, PartialEq)]
        enum Outcome {
            /// (offset, content_length, content_range)
            Partial(usize, i64, String),
            Unsatisfiable,
        }

        fn derive(range: rustfs_gateway_types::ByteRange, size: i64) -> Outcome {
            let spec = match byte_range_to_http_range_spec(range) {
                Ok(spec) => spec,
                Err(_) => return Outcome::Unsatisfiable,
            };
            match spec.get_offset_length(size) {
                Ok((offset, len)) => {
                    let content_range = format!("bytes {}-{}/{}", offset, offset as i64 + len - 1, size);
                    Outcome::Partial(offset, len, content_range)
                }
                Err(_) => Outcome::Unsatisfiable,
            }
        }

        let suffix = |length: u64| rustfs_gateway_types::ByteRange::Suffix { length };

        // size, range, expected
        let normal = 100_i64;
        let cases = [
            // Zero suffix is always 416, whatever the size.
            (0_i64, suffix(0), Outcome::Unsatisfiable),
            (1, suffix(0), Outcome::Unsatisfiable),
            (normal, suffix(0), Outcome::Unsatisfiable),
            // Suffix within the object returns the trailing bytes.
            (normal, suffix(1), Outcome::Partial(99, 1, "bytes 99-99/100".into())),
            (normal, suffix(normal as u64), Outcome::Partial(0, 100, "bytes 0-99/100".into())),
            // Suffix >= size returns the whole object (never a truncated tail).
            (normal, suffix(normal as u64 + 1), Outcome::Partial(0, 100, "bytes 0-99/100".into())),
            (normal, suffix(I64_MAX_AS_U64), Outcome::Partial(0, 100, "bytes 0-99/100".into())),
            (normal, suffix(I64_MAX_AS_U64 + 1), Outcome::Partial(0, 100, "bytes 0-99/100".into())),
            (normal, suffix(u64::MAX), Outcome::Partial(0, 100, "bytes 0-99/100".into())),
            // 1-byte object: any non-zero suffix returns that single byte.
            (1, suffix(1), Outcome::Partial(0, 1, "bytes 0-0/1".into())),
            (1, suffix(2), Outcome::Partial(0, 1, "bytes 0-0/1".into())),
            (1, suffix(I64_MAX_AS_U64 + 1), Outcome::Partial(0, 1, "bytes 0-0/1".into())),
            (1, suffix(u64::MAX), Outcome::Partial(0, 1, "bytes 0-0/1".into())),
            // Normal first-last and open-ended int ranges must not regress.
            (
                normal,
                rustfs_gateway_types::ByteRange::FromTo { first: 10, last: 19 },
                Outcome::Partial(10, 10, "bytes 10-19/100".into()),
            ),
            (
                normal,
                rustfs_gateway_types::ByteRange::From { first: 90 },
                Outcome::Partial(90, 10, "bytes 90-99/100".into()),
            ),
        ];

        for (size, range, expected) in cases {
            let got = derive(range, size);
            assert_eq!(got, expected, "size={size} range={range:?}");
        }
    }

    fn quota_result(allowed: bool) -> QuotaCheckResult {
        QuotaCheckResult {
            allowed,
            current_usage: Some(1024),
            quota_limit: Some(2048),
            operation_size: 512,
            remaining: Some(512),
            uses_durable_reservations: true,
        }
    }

    #[test]
    fn quota_admission_allows_within_limit() {
        let result = map_quota_check_outcome("bucket", Ok(quota_result(true))).expect("an allowed result admits the write");

        assert_eq!(result.current_usage, Some(1024));
        assert_eq!(result.quota_limit, Some(2048));
        assert_eq!(result.operation_size, 512);
        assert_eq!(result.remaining, Some(512));
    }

    #[test]
    fn quota_admission_rejects_over_limit() {
        let err = map_quota_check_outcome("bucket", Ok(quota_result(false))).expect_err("an over-limit result rejects the write");
        assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);
        assert_eq!(err.status_code(), Some(StatusCode::BAD_REQUEST));
        assert_eq!(err.message(), Some("Bucket quota exceeded. Current usage: 1024 bytes, limit: 2048 bytes"));
        assert!(matches!(
            err.source().and_then(|source| source.downcast_ref::<StorageError>()),
            Some(StorageError::QuotaExceeded {
                current: 1024,
                limit: 2048
            })
        ));
    }

    #[test]
    fn legacy_quota_admission_rejects_already_over_limit() {
        let result = QuotaCheckResult {
            allowed: true,
            current_usage: Some(6),
            quota_limit: Some(5),
            operation_size: 0,
            remaining: Some(0),
            uses_durable_reservations: false,
        };
        let mut opts = ObjectOptions::default();
        let err =
            apply_quota_admission(&mut opts, &result).expect_err("legacy completion must not bypass an already exceeded quota");
        assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);
        assert_eq!(err.status_code(), Some(StatusCode::BAD_REQUEST));
        assert_eq!(err.message(), Some("Bucket quota exceeded. Current usage: 6 bytes, limit: 5 bytes"));
        assert!(matches!(
            err.source().and_then(|source| source.downcast_ref::<StorageError>()),
            Some(StorageError::QuotaExceeded { current: 6, limit: 5 })
        ));
    }

    #[test]
    fn quota_admission_fails_closed_on_checker_error() {
        // A configured hard quota must never be bypassed by an internal fault: a checker error becomes a retryable ServiceUnavailable, not a silent allow.
        let err = map_quota_check_outcome(
            "bucket",
            Err(QuotaError::InvalidConfig {
                reason: "corrupt quota config".to_string(),
            }),
        )
        .expect_err("a checker fault must fail closed");
        assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::ServiceUnavailable);
        assert!(err.source().is_none());
        assert_eq!(err.message(), Some("Bucket quota check temporarily unavailable, please retry"));
    }

    #[test]
    fn early_quota_filter_rejects_only_an_individually_impossible_object() {
        let stale_full_usage = QuotaCheckResult {
            allowed: true,
            current_usage: Some(4096),
            quota_limit: Some(4096),
            operation_size: 0,
            remaining: Some(0),
            uses_durable_reservations: true,
        };

        ensure_object_size_within_quota(&stale_full_usage, 4096)
            .expect("commit-time ledger must decide whether stale usage was reclaimed");
        let err = ensure_object_size_within_quota(&stale_full_usage, 4097)
            .expect_err("an object larger than the whole quota can never fit");
        assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);
        assert_eq!(err.status_code(), Some(StatusCode::BAD_REQUEST));
        assert_eq!(err.message(), Some("Bucket quota exceeded. Current usage: 4096 bytes, limit: 4096 bytes"));
        assert!(matches!(
            err.source().and_then(|source| source.downcast_ref::<StorageError>()),
            Some(StorageError::QuotaExceeded {
                current: 4096,
                limit: 4096
            })
        ));
    }

    #[test]
    fn quota_admission_fails_closed_on_unknown_authoritative_usage() {
        // Only the snapshot protocol still surfaces this: the checker never
        // returns it for a bucket the durable reservation ledger admits.
        let err = map_quota_check_outcome(
            "bucket",
            Err(QuotaError::UsageUnavailable {
                bucket: "bucket".to_string(),
            }),
        )
        .expect_err("unknown authoritative usage must not admit a snapshot-protocol write");
        assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::ServiceUnavailable);
        assert!(err.source().is_none());
        assert_eq!(err.message(), Some("Bucket quota check temporarily unavailable, please retry"));

        let result = QuotaCheckResult {
            current_usage: None,
            uses_durable_reservations: false,
            ..quota_result(true)
        };
        let error = apply_quota_admission(&mut ObjectOptions::default(), &result).expect_err("snapshot admission needs usage");
        assert_eq!(error.code(), &rustfs_s3_types::S3ErrorCode::ServiceUnavailable);
        assert_eq!(error.status_code(), Some(http::StatusCode::SERVICE_UNAVAILABLE));
        assert_eq!(error.message(), Some("Bucket quota check temporarily unavailable, please retry"));
    }

    /// rustfs/backlog#2904: a durable-quota check whose scanner usage is
    /// unknown admits the write at the handler and leaves the decision to the
    /// ledger; nothing on the handler path treats the absent usage as zero.
    #[test]
    fn durable_quota_without_scanner_usage_admits_the_write() {
        let unknown_usage = QuotaCheckResult {
            allowed: true,
            current_usage: None,
            quota_limit: Some(2048),
            operation_size: 512,
            remaining: None,
            uses_durable_reservations: true,
        };
        let result = map_quota_check_outcome("bucket", Ok(unknown_usage)).expect("the ledger settles admission at commit");
        assert_eq!(result.current_usage, None);

        let mut opts = ObjectOptions::default();
        apply_quota_admission(&mut opts, &result).expect("durable admission carries no snapshot into the write");
        assert!(opts.quota_admission.is_none());
        ensure_object_size_within_quota(&result, 4096).expect("unknown usage cannot pre-reject an object");
    }
}

#[cfg(test)]
mod on_demand_migration_tests {
    use super::*;

    #[test]
    fn odm_local_miss_classifies_lookup_results() {
        let present = ObjectInfo::default();
        assert_eq!(odm_local_miss(Ok(&present)), None, "a present object is never a miss");

        let marker = ObjectInfo {
            delete_marker: true,
            ..Default::default()
        };
        assert_eq!(odm_local_miss(Ok(&marker)), Some(OdmLocalMiss::DeleteMarker));

        let not_found = EcstoreError::ObjectNotFound("b".to_string(), "k".to_string());
        assert_eq!(odm_local_miss(Err(&not_found)), Some(OdmLocalMiss::NotFound));
        let version_not_found = EcstoreError::VersionNotFound("b".to_string(), "k".to_string(), "v".to_string());
        assert_eq!(odm_local_miss(Err(&version_not_found)), Some(OdmLocalMiss::NotFound));

        let other = EcstoreError::MethodNotAllowed;
        assert_eq!(odm_local_miss(Err(&other)), None, "non-404 failures are not the source's to answer");
    }

    #[test]
    fn odm_request_gate_rejects_version_reads_and_anti_loop_marker() {
        let plain = ObjectOptions::default();
        assert!(odm_request_may_consult_source(&plain));

        let versioned_read = ObjectOptions {
            version_id: Some(Uuid::new_v4().to_string()),
            ..Default::default()
        };
        assert!(
            !odm_request_may_consult_source(&versioned_read),
            "HEAD ?versionId never consults the source"
        );

        // The marker disables the passthrough by presence alone, so a peer's
        // "false" convergence probe is answered locally too.
        let proxy_marked = ObjectOptions {
            proxy_header_set: true,
            proxy_request: false,
            ..Default::default()
        };
        assert!(!odm_request_may_consult_source(&proxy_marked));
    }

    #[test]
    fn odm_policy_gate_honors_delete_marker_only_when_configured() {
        let respecting = PolicyConfig::default();
        assert!(respecting.respect_local_delete_marker, "default policy respects local delete markers");
        assert!(odm_policy_admits_miss(&respecting, OdmLocalMiss::NotFound));
        assert!(!odm_policy_admits_miss(&respecting, OdmLocalMiss::DeleteMarker));

        let overriding = PolicyConfig {
            respect_local_delete_marker: false,
            ..Default::default()
        };
        assert!(odm_policy_admits_miss(&overriding, OdmLocalMiss::DeleteMarker));
    }

    #[test]
    fn odm_source_unavailable_error_is_424_with_class_only() {
        let err = odm_source_unavailable_error("server_error");
        assert_eq!(err.status_code(), Some(StatusCode::FAILED_DEPENDENCY));
        assert_eq!(err.code(), &S3ErrorCode::Custom(ODM_SOURCE_UNAVAILABLE_CODE.into()));
        assert_eq!(err.message(), Some("server_error"));
    }

    #[test]
    fn odm_source_error_response_follows_policy() {
        let propagate = PolicyConfig::default();
        assert_eq!(propagate.source_error, SourceErrorPolicy::Propagate);
        let err = odm_source_error_response(&propagate, "timeout");
        assert_eq!(err.status_code(), Some(StatusCode::FAILED_DEPENDENCY));
        assert_eq!(err.message(), Some("timeout"));

        let hide = PolicyConfig {
            source_error: SourceErrorPolicy::NotFound,
            ..Default::default()
        };
        let err = odm_source_error_response(&hide, "timeout");
        assert_eq!(err.message(), Some("The specified key does not exist."));
        assert_eq!(err.code(), &S3ErrorCode::NoSuchKey);
        assert_eq!(err.status_code(), Some(StatusCode::NOT_FOUND));
    }

    #[test]
    fn odm_state_error_class_is_stable() {
        assert_eq!(odm_state_error_class(&OdmStateError::AnonymousUnsupported), "unsupported");
        assert_eq!(odm_state_error_class(&OdmStateError::BackendNotCompiled("gcs_native")), "unsupported");
        assert_eq!(odm_state_error_class(&OdmStateError::ClientBuild("tls".to_string())), "client_build");
    }

    #[test]
    fn mark_on_demand_migration_response_sets_header() {
        let mut headers = HeaderMap::new();
        mark_on_demand_migration_response(&mut headers);
        assert_eq!(headers.get("x-rustfs-on-demand-migration").and_then(|v| v.to_str().ok()), Some("source"));
    }

    fn conditional_source_head() -> SourceHead {
        SourceHead {
            etag: Some("0123456789abcdef0123456789abcdef".to_string()),
            size: 7,
            // Thu, 01 Jan 2026 00:00:00 GMT
            last_modified: Some(std::time::SystemTime::UNIX_EPOCH + Duration::from_secs(1_767_225_600)),
            ..Default::default()
        }
    }

    fn headers_with(name: http::header::HeaderName, value: &'static str) -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert(name, HeaderValue::from_static(value));
        headers
    }

    #[test]
    fn odm_source_preconditions_follow_local_semantics() {
        let head = conditional_source_head();
        assert!(odm_check_source_preconditions(&HeaderMap::new(), &head).is_ok());

        // If-None-Match on the source ETag: 304 carrying the source ETag and Last-Modified.
        let err = odm_check_source_preconditions(
            &headers_with(http::header::IF_NONE_MATCH, "\"0123456789abcdef0123456789abcdef\""),
            &head,
        )
        .expect_err("matching If-None-Match is 304");
        assert_eq!(err.code(), &S3ErrorCode::NotModified);
        assert_eq!(err.message(), Some("Not Modified"));
        assert_eq!(err.status_code(), Some(StatusCode::NOT_MODIFIED));
        let echoed = err.headers().expect("304 echoes validators");
        assert_eq!(
            echoed.get("etag").and_then(|v| v.to_str().ok()),
            Some("\"0123456789abcdef0123456789abcdef\"")
        );
        assert_eq!(
            echoed.get("last-modified").and_then(|v| v.to_str().ok()),
            Some("Thu, 01 Jan 2026 00:00:00 GMT")
        );
        assert!(odm_check_source_preconditions(&headers_with(http::header::IF_NONE_MATCH, "\"other\""), &head).is_ok());

        // If-Match on another ETag: 412.
        let err = odm_check_source_preconditions(&headers_with(http::header::IF_MATCH, "\"other\""), &head)
            .expect_err("mismatching If-Match is 412");
        assert_eq!(err.code(), &S3ErrorCode::PreconditionFailed);
        assert_eq!(err.message(), Some("At least one of the preconditions you specified did not hold."));
        assert!(
            odm_check_source_preconditions(&headers_with(http::header::IF_MATCH, "\"0123456789abcdef0123456789abcdef\""), &head)
                .is_ok()
        );

        // Date validators compare against the source Last-Modified.
        let err = odm_check_source_preconditions(
            &headers_with(http::header::IF_MODIFIED_SINCE, "Fri, 02 Jan 2026 00:00:00 GMT"),
            &head,
        )
        .expect_err("not modified since a later date is 304");
        assert_eq!(err.code(), &S3ErrorCode::NotModified);
        let err = odm_check_source_preconditions(
            &headers_with(http::header::IF_UNMODIFIED_SINCE, "Wed, 31 Dec 2025 00:00:00 GMT"),
            &head,
        )
        .expect_err("modified since an earlier date is 412");
        assert_eq!(err.code(), &S3ErrorCode::PreconditionFailed);

        let bare = SourceHead::default();
        let err =
            odm_check_source_preconditions(&headers_with(http::header::IF_MATCH, "\"other\""), &bare).expect_err("missing ETag");
        assert_eq!(err.status_code(), Some(http::StatusCode::FAILED_DEPENDENCY));
        assert!(odm_check_source_preconditions(&headers_with(http::header::IF_MATCH, "*"), &bare).is_ok());
        let err =
            odm_check_source_preconditions(&headers_with(http::header::IF_NONE_MATCH, "*"), &bare).expect_err("source exists");
        assert_eq!(err.code(), &S3ErrorCode::NotModified);
        let dated = SourceHead {
            last_modified: head.last_modified,
            ..Default::default()
        };
        assert!(odm_check_source_preconditions(&headers_with(http::header::IF_MATCH, "*"), &dated).is_ok());
        let mut combined = headers_with(http::header::IF_NONE_MATCH, "*");
        combined.insert(http::header::IF_MATCH, HeaderValue::from_static("\"other\""));
        assert_eq!(
            odm_check_source_preconditions(&combined, &dated)
                .expect_err("specific ETag unavailable")
                .status_code(),
            Some(http::StatusCode::FAILED_DEPENDENCY)
        );
        combined.remove(http::header::IF_MATCH);
        combined.insert(
            http::header::IF_UNMODIFIED_SINCE,
            HeaderValue::from_static("Wed, 21 Oct 2015 07:28:00 GMT"),
        );
        assert_eq!(
            odm_check_source_preconditions(&combined, &dated)
                .expect_err("unmodified-since fails before none-match")
                .code(),
            &S3ErrorCode::PreconditionFailed
        );
        for header in [http::header::IF_MODIFIED_SINCE, http::header::IF_UNMODIFIED_SINCE] {
            let err = odm_check_source_preconditions(&headers_with(header, "Wed, 21 Oct 2015 07:28:00 GMT"), &bare)
                .expect_err("missing timestamp");
            assert_eq!(err.status_code(), Some(http::StatusCode::FAILED_DEPENDENCY));
        }
    }
}
