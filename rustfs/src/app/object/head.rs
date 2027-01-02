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

//! HeadObject path.

use super::get_response::if_range_matches;
use super::veeam_sosapi;
use super::*;
use tracing::Instrument as _;

use crate::app::dto_values::{stored_etag, timestamp};
use crate::app::{Answered, RequestEnvelope};
use rustfs_gateway_types::ByteRange;
use rustfs_gateway_types::RangeParse;
use rustfs_gateway_types::dto as gateway_dto;
use rustfs_s3_types::{S3Error, S3ErrorCode, S3Result, s3_error};
use rustfs_utils::http::headers::AMZ_RESTORE;

use crate::on_demand_migration::{
    BreakerProbe, BucketOdmState, HeadPolicy, OdmLookup, OdmOp, OdmOutcome, OnDemandMigrationSys, SourceClient, SourceError,
    SourceHead,
};

fn err_meta(message: &'static str) -> S3Error {
    let mut err = S3Error::with_message(S3ErrorCode::Custom("ErrMeta".into()), message);
    err.set_status_code(StatusCode::INTERNAL_SERVER_ERROR);
    err
}

fn invalid_part_number_error() -> S3Error {
    let mut err = S3Error::with_message(
        S3ErrorCode::Custom("InvalidPartNumber".into()),
        "The requested partnumber is not satisfiable",
    );
    err.set_status_code(StatusCode::RANGE_NOT_SATISFIABLE);
    err
}

/// The DTO holds ordinary fields; ETag remains a native fact until either edge encodes it.
#[derive(Debug)]
pub(crate) struct HeadObjectOutputFacts {
    pub(crate) dto: gateway_dto::HeadObjectOutput,
    pub(crate) etag: Option<ResponseEtag>,
}

type ReplicationHeadProxyResult = Result<Option<(HeadObjectOutputFacts, Option<i32>)>, ReplicationProxyBlocked>;

/// Stored spellings may be weak, empty, or unencodable as an HTTP header.
/// Neither normalization nor header validation may erase that fact before the response edge.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ResponseEtag {
    pub(crate) opaque: String,
    pub(crate) weak: bool,
}

impl ResponseEtag {
    pub(crate) fn to_http_header(&self) -> Result<http::HeaderValue, http::header::InvalidHeaderValue> {
        let prefix = if self.weak { b"W/".as_slice() } else { b"".as_slice() };
        let total = prefix.len() + 2 + self.opaque.len();
        if total <= 96 {
            let mut buf = [0u8; 96];
            buf[..prefix.len()].copy_from_slice(prefix);
            buf[prefix.len()] = b'"';
            buf[prefix.len() + 1..prefix.len() + 1 + self.opaque.len()].copy_from_slice(self.opaque.as_bytes());
            buf[total - 1] = b'"';
            http::HeaderValue::from_bytes(&buf[..total])
        } else {
            let prefix_str = if self.weak { "W/" } else { "" };
            http::HeaderValue::from_bytes(format!("{prefix_str}\"{}\"", self.opaque).as_bytes())
        }
    }

    pub(super) fn from_stored(value: &str) -> Self {
        let weak = value.starts_with("W/\"");
        let etag = stored_etag(value);
        Self {
            opaque: etag.opaque_tag().to_owned(),
            weak,
        }
    }

    pub(super) fn from_proxy(value: &str) -> Option<Self> {
        let (opaque, weak) = if let Some(rest) = value.strip_prefix("W/\"") {
            (rest.strip_suffix('"')?, true)
        } else if let Some(rest) = value.strip_prefix('"') {
            (rest.strip_suffix('"')?, false)
        } else {
            if value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_alphanumeric() || byte == b'-') {
                return None;
            }
            (value, false)
        };
        opaque
            .bytes()
            .all(|byte| byte == b'\t' || (b' '..=b'~').contains(&byte))
            .then(|| Self {
                opaque: opaque.to_owned(),
                weak,
            })
    }
}

/// Raw decoded fields preserve legacy validation order, including keys below the wire floor.
/// No Debug implementation: the customer key is bearer material.
#[derive(Clone)]
pub(crate) struct HeadObjectFields {
    pub(crate) bucket: String,
    pub(crate) key: String,
    pub(crate) version_id: Option<String>,
    pub(crate) part_number: Option<i32>,
    pub(crate) range: Option<ByteRange>,
    pub(crate) sse_customer_key: Option<String>,
    pub(crate) sse_customer_key_md5: Option<String>,
}

impl From<gateway_dto::HeadObjectInput> for HeadObjectFields {
    fn from(input: gateway_dto::HeadObjectInput) -> Self {
        Self {
            bucket: input.bucket.as_str().to_owned(),
            key: input.key.as_str().to_owned(),
            version_id: input.version_id,
            part_number: input.part_number,
            range: input.range.and_then(|range| match RangeParse::parse(range.as_str()) {
                RangeParse::One(range) => Some(range),
                _ => None,
            }),
            sse_customer_key: input.sse_customer_key.map(|key| key.expose_secret().to_owned()),
            sse_customer_key_md5: input.sse_customer_key_md5,
        }
    }
}

/// Whether the caller asked for the tag set itself (`x-amz-tagging-directive: ACCESS`).
fn tagging_directive_is_access(headers: &http::HeaderMap) -> bool {
    headers
        .get(rustfs_utils::http::AMZ_TAGGING_DIRECTIVE_LOWER)
        .is_some_and(|value| value.as_bytes().eq_ignore_ascii_case(b"ACCESS"))
}

fn maybe_insert_head_tag_count_header<'a>(
    req: &'a RequestEnvelope,
    headers: &'a mut HeaderMap,
    tag_count: usize,
    has_version_id: bool,
    replication_check: bool,
) -> futures::future::BoxFuture<'a, S3Result<bool>> {
    async move {
        if tag_count == 0 {
            return Ok(false);
        }
        let tagging_action = if has_version_id {
            S3Action::GetObjectVersionTaggingAction
        } else {
            S3Action::GetObjectTaggingAction
        };
        if !(replication_check || object_metadata_action_allowed(req, tagging_action).await?) {
            return Ok(false);
        }
        if let Ok(header_value) = tag_count.to_string().parse::<HeaderValue>() {
            headers.insert(http::HeaderName::from_static(AMZ_TAG_COUNT), header_value);
        } else {
            warn!("Failed to parse x-amz-tagging-count header; skipping");
        }
        Ok(true)
    }
    .boxed()
}

/// Source HEAD seam for the on-demand migration passthrough: production goes
/// through [`SourceClient`], tests script the answers.
pub(super) trait OdmHeadSource {
    async fn head_object(&self, key: &str) -> Result<SourceHead, SourceError>;
}

impl OdmHeadSource for SourceClient {
    async fn head_object(&self, key: &str) -> Result<SourceHead, SourceError> {
        SourceClient::head_object(self, key).await
    }
}

/// What the on-demand migration runtime decided for a HEAD miss before any
/// source traffic.
pub(super) enum OdmHeadVerdict {
    /// Fall through to the local 404.
    Ignore,
    /// Answer with this error without touching the source.
    Fail(S3Error),
    /// Consult the source through `client`; `probe` is the breaker admission
    /// for this request and releases its half-open slot if dropped.
    Consult {
        state: Arc<BucketOdmState>,
        client: Arc<SourceClient>,
        probe: BreakerProbe,
    },
}

/// Applies the bucket policy and the lookup verdict of
/// [`OnDemandMigrationSys::resolve`] to a HEAD miss, recording the outcome
/// for every request that stops here.
pub(super) fn odm_head_verdict(lookup: OdmLookup, miss: OdmLocalMiss) -> OdmHeadVerdict {
    let state = Arc::clone(lookup.state());
    let policy = &state.config().policy;
    if !odm_policy_admits_miss(policy, miss) {
        return OdmHeadVerdict::Ignore;
    }
    let stats = state.stats();
    let unavailable = |error| {
        stats.record_request(OdmOp::Head, OdmOutcome::SourceError);
        OdmHeadVerdict::Fail(odm_source_error_response(policy, odm_state_error_class(error)))
    };
    match lookup {
        OdmLookup::NegativeCached { .. } => {
            stats.record_request(OdmOp::Head, OdmOutcome::NegativeCached);
            OdmHeadVerdict::Fail(S3Error::new(S3ErrorCode::NoSuchKey))
        }
        OdmLookup::BreakerOpen { .. } => {
            stats.record_request(OdmOp::Head, OdmOutcome::BreakerOpen);
            OdmHeadVerdict::Fail(S3Error::new(S3ErrorCode::NoSuchKey))
        }
        OdmLookup::Unavailable { error, .. } => unavailable(&error),
        OdmLookup::Ready { probe, .. } => {
            if policy.head == HeadPolicy::LocalOnly {
                stats.record_request(OdmOp::Head, OdmOutcome::Filtered);
                return OdmHeadVerdict::Fail(S3Error::new(S3ErrorCode::NoSuchKey));
            }
            match state.client() {
                Ok(client) => OdmHeadVerdict::Consult {
                    client: Arc::clone(client),
                    state: Arc::clone(&state),
                    probe,
                },
                Err(error) => unavailable(error),
            }
        }
    }
}

/// Maps the source's HEAD onto the owned output. Only what the source can
/// vouch for is returned: the ETag and Last-Modified are the source's (the
/// object is not local yet), no version id, no SSE headers and no storage
/// class are reported.
pub(super) fn odm_head_output(head: SourceHead) -> S3Result<HeadObjectOutputFacts> {
    let content_length = i64::try_from(head.size)
        .map_err(|_| S3Error::with_message(S3ErrorCode::InternalError, "source object size exceeds the content-length range"))?;
    let dto = gateway_dto::HeadObjectOutput {
        content_length: Some(content_length),
        content_type: head.content_type,
        content_encoding: head.content_encoding,
        content_disposition: head.content_disposition,
        content_language: head.content_language,
        cache_control: head.cache_control,
        expires: head.expires.map(Into::into),
        accept_ranges: Some(ACCEPT_RANGES_BYTES.to_string()),
        last_modified: head.last_modified.map(OffsetDateTime::from).map(timestamp),
        metadata: head
            .user_metadata
            .into_iter()
            .map(|(key, value)| (key, response_user_metadata_value(value)))
            .collect(),
        website_redirect_location: head.website_redirect_location,
        ..Default::default()
    };
    Ok(HeadObjectOutputFacts {
        dto,
        etag: head.etag.as_deref().map(ResponseEtag::from_stored),
    })
}

/// One source HEAD: latency, breaker and negative cache go through
/// `observe_source_with_probe`; the outcome counter and the client-facing
/// error follow the bucket's `source_error` policy. Nothing is written
/// locally. `probe` is the breaker admission from the lookup when present.
pub(super) async fn odm_head_from_source_with_probe<S: OdmHeadSource>(
    state: &BucketOdmState,
    source: &S,
    key: &str,
    probe: Option<BreakerProbe>,
) -> S3Result<HeadObjectOutputFacts> {
    let started = Instant::now();
    let result = source.head_object(key).await;
    state.observe_source_with_probe(probe, started.elapsed(), key, result.as_ref().err());
    let stats = state.stats();
    match result {
        Ok(head) => {
            stats.record_request(OdmOp::Head, OdmOutcome::SourceHit);
            odm_head_output(head)
        }
        Err(SourceError::NotFound) => {
            stats.record_request(OdmOp::Head, OdmOutcome::SourceMiss);
            Err(S3Error::new(S3ErrorCode::NoSuchKey))
        }
        Err(err @ SourceError::Unsupported(_)) => {
            stats.record_request(OdmOp::Head, OdmOutcome::Unsupported);
            Err(odm_source_unavailable_error(err.class_label()))
        }
        Err(err) => {
            stats.record_request(OdmOp::Head, OdmOutcome::SourceError);
            Err(odm_source_error_response(&state.config().policy, err.class_label()))
        }
    }
}

#[cfg(test)]
pub(super) async fn odm_head_from_source<S: OdmHeadSource>(
    state: &BucketOdmState,
    source: &S,
    key: &str,
) -> S3Result<HeadObjectOutputFacts> {
    odm_head_from_source_with_probe(state, source, key, None).await
}

impl DefaultObjectUsecase {
    /// On-demand migration HEAD passthrough (rustfs/backlog#2155): consulted
    /// only after the local lookup and the replication proxy both missed.
    /// `None` means the runtime does not intervene and the caller keeps its
    /// original 404. The source answer is never written back or queued.
    fn on_demand_migration_head<'a>(
        req: &'a RequestEnvelope,
        store: &'a ECStore,
        bucket: &'a str,
        key: &'a str,
        opts: &'a ObjectOptions,
        miss: OdmLocalMiss,
    ) -> futures::future::BoxFuture<'a, Option<S3Result<HeadObjectOutputFacts>>> {
        async move {
            if !odm_request_may_consult_source(opts) {
                return None;
            }
            let sys = OnDemandMigrationSys::get();
            if !sys.is_module_enabled() {
                return None;
            }
            let state = sys.state(bucket).filter(|state| state.matches_prefix(key))?;
            let policy = &state.config().policy;
            if !odm_policy_admits_miss(policy, miss) {
                return None;
            }
            if policy.head == HeadPolicy::LocalOnly {
                state.stats().record_request(OdmOp::Head, OdmOutcome::Filtered);
                return None;
            }
            let expected_incarnation = match odm_read_generation(req, bucket) {
                Ok(Some(incarnation)) => incarnation,
                Ok(None) => return None,
                Err(err) => return Some(Err(err)),
            };
            match store.bucket_incarnation_id(bucket).await {
                Ok(current) if current == expected_incarnation => {}
                Ok(_) => return None,
                Err(err) => return Some(Err(ApiError::from(err).into())),
            }
            if !sys.is_module_enabled() {
                return None;
            }
            let lookup = state.filter_incarnation(expected_incarnation)?.resolve_key(key)?;
            match odm_head_verdict(lookup, miss) {
                OdmHeadVerdict::Ignore => None,
                OdmHeadVerdict::Fail(err) => Some(Err(err)),
                OdmHeadVerdict::Consult { state, client, probe } => {
                    Some(odm_head_from_source_with_probe(&state, client.as_ref(), key, Some(probe)).await)
                }
            }
        }
        .boxed()
    }

    fn finish_on_demand_migration_head<'a>(
        req: &'a mut RequestEnvelope,
        bucket: &'a str,
        output: S3Result<HeadObjectOutputFacts>,
    ) -> futures::future::BoxFuture<'a, S3Result<Answered<HeadObjectOutputFacts>>> {
        async move {
            let output = match output {
                Ok(output) => output,
                Err(error) => return finish_object_read_error(req, error).await,
            };
            let mut response = read_answer(bucket, req.method(), req.headers(), output).await;
            mark_on_demand_migration_response(&mut response.headers);
            Ok(response)
        }
        .boxed()
    }

    /// Serve a HEAD whose local lookup failed with not-found by proxying to
    /// the bucket's replication targets (MinIO `proxyHeadToRepTarget`).
    fn proxy_head_object_to_replication_targets<'a>(
        store: &'a ECStore,
        req: &'a RequestEnvelope,
        bucket: &'a str,
        key: &'a str,
        opts: &'a ObjectOptions,
        part_number: Option<i32>,
    ) -> futures::future::BoxFuture<'a, ReplicationHeadProxyResult> {
        async move {
            let targets = replication_proxy_targets_for_miss(store, bucket, key, opts).await?;
            if targets.is_empty() {
                return Ok(None);
            }
            let extra_headers = Self::proxy_read_passthrough_headers(req.headers());
            let range = req
                .headers()
                .get(http::header::RANGE)
                .and_then(|value| value.to_str().ok())
                .map(str::to_owned);

            for target in targets {
                match target
                    .head_object_for_proxy(
                        &target.bucket,
                        key,
                        opts.version_id.clone(),
                        range.clone(),
                        part_number,
                        extra_headers.clone(),
                    )
                    .await
                {
                    Ok(remote) => {
                        // MinIO-aligned accounting: one total per proxy attempt,
                        // one failed when no target served it.
                        record_replication_proxy(bucket, "HeadObject", false).await;
                        let remote_tag_count = remote.tag_count;
                        return Ok(Some((Self::proxy_sdk_head_output(remote), remote_tag_count)));
                    }
                    Err(err) if Self::proxy_sdk_error_is_not_found(&err) => {
                        debug!(bucket, key, arn = %target.arn, "read proxy: target does not have the object");
                    }
                    Err(err) => {
                        warn!(bucket, key, arn = %target.arn, error = %err, "read proxy: HEAD against replication target failed");
                    }
                }
            }
            record_replication_proxy(bucket, "HeadObject", true).await;
            Ok(None)
        }
        .boxed()
    }

    /// Translate a proxied SDK HEAD response into the owned output.
    ///
    /// Known gaps: the SDK's HeadObjectOutput does not model 206/Content-Range
    /// for a ranged HEAD (the SDK exposes no content_range member on HEAD),
    /// and the typed HeadObjectOutput has no tag_count field (the local path
    /// injects x-amz-tagging-count as a raw header) — both are dropped for
    /// proxied HEADs.
    fn proxy_sdk_head_output(remote: aws_sdk_s3::operation::head_object::HeadObjectOutput) -> HeadObjectOutputFacts {
        let dto = gateway_dto::HeadObjectOutput {
            content_length: remote.content_length,
            content_type: remote.content_type,
            content_encoding: remote.content_encoding,
            content_disposition: remote.content_disposition,
            content_language: remote.content_language,
            cache_control: remote.cache_control,
            accept_ranges: Some(ACCEPT_RANGES_BYTES.to_string()),
            last_modified: remote
                .last_modified
                .and_then(|dt| OffsetDateTime::from_unix_timestamp_nanos(dt.as_nanos()).ok())
                .map(timestamp),
            metadata: remote
                .metadata
                .unwrap_or_default()
                .into_iter()
                .map(|(key, value)| (key, response_user_metadata_value(value)))
                .collect(),
            version_id: remote.version_id,
            server_side_encryption: remote
                .server_side_encryption
                .map(|sse| gateway_dto::ServerSideEncryption::custom(sse.as_str().to_string())),
            sse_customer_algorithm: remote.sse_customer_algorithm,
            sse_customer_key_md5: remote.sse_customer_key_md5,
            ssekms_key_id: remote.ssekms_key_id,
            parts_count: remote.parts_count,
            storage_class: remote
                .storage_class
                .map(|sc| gateway_dto::StorageClass::custom(sc.as_str().to_string())),
            expiration: remote.expiration.map(Into::into),
            restore: remote.restore,
            website_redirect_location: remote.website_redirect_location,
            checksum_crc32: remote.checksum_crc32,
            checksum_crc32c: remote.checksum_crc32_c,
            checksum_crc64nvme: remote.checksum_crc64_nvme,
            checksum_sha1: remote.checksum_sha1,
            checksum_sha256: remote.checksum_sha256,
            checksum_type: remote
                .checksum_type
                .map(|ct| gateway_dto::ChecksumType::custom(ct.as_str().to_string())),
            ..Default::default()
        };
        HeadObjectOutputFacts {
            dto,
            etag: remote.e_tag.as_deref().and_then(ResponseEtag::from_proxy),
        }
    }

    fn serve_veeam_sosapi_head<'a>(
        &'a self,
        req: &'a RequestEnvelope,
        bucket: &'a str,
        store: &'a Arc<ECStore>,
        kind: veeam_sosapi::SosapiKind,
        part_number: Option<usize>,
        range: Option<&'a HTTPRangeSpec>,
    ) -> futures::future::BoxFuture<'a, S3Result<Answered<HeadObjectOutputFacts>>> {
        async move {
            let representation =
                veeam_sosapi::read_representation(store, bucket, kind, req.headers(), part_number, range).await?;
            let content_type = veeam_sosapi::CONTENT_TYPE.to_owned();
            let content_range = representation.content_range;
            let dto = gateway_dto::HeadObjectOutput {
                content_length: Some(representation.content_length),
                content_type: Some(content_type),
                accept_ranges: Some(ACCEPT_RANGES_BYTES.to_string()),
                last_modified: Some(timestamp(representation.last_modified)),
                ..Default::default()
            };
            let output = HeadObjectOutputFacts {
                dto,
                etag: Some(ResponseEtag::from_stored(&representation.etag_hex)),
            };
            let mut response = read_answer(bucket, req.method(), req.headers(), output).await;
            if let Some(content_range) = content_range {
                response.headers.insert(
                    http::header::CONTENT_RANGE,
                    HeaderValue::from_str(&content_range)
                        .map_err(|_| S3Error::with_message(S3ErrorCode::InternalError, "invalid content range"))?,
                );
                response.status = Some(StatusCode::PARTIAL_CONTENT);
            }
            Ok(response)
        }
        .boxed()
    }

    pub(crate) fn execute_head_object<'a>(
        &'a self,
        mut envelope: RequestEnvelope,
        input: gateway_dto::HeadObjectInput,
    ) -> futures::future::BoxFuture<'a, S3Result<Answered<HeadObjectOutputFacts>>> {
        envelope.check_list_bucket_on_missing_key = input.version_id.is_none();
        self.execute_head_object_fields(envelope, input.into())
    }

    pub(crate) fn execute_head_object_fields<'a>(
        &'a self,
        mut req: RequestEnvelope,
        input: HeadObjectFields,
    ) -> futures::future::BoxFuture<'a, S3Result<Answered<HeadObjectOutputFacts>>> {
        let span = tracing::debug_span!(target: "rustfs_diag_object_metadata", "head_object",
            request_id = req.request_context().map(|ctx| ctx.request_id.as_str()).unwrap_or_default());
        let execute_span = span.in_scope(|| tracing::debug_span!("execute_head_object_fields"));
        async move {
            tracing::debug!(target: "rustfs_diag_object_metadata", "HeadObject handler entered");
            let helper = OperationHelper::audit_only_from_view(&req.audit_view(), S3Operation::HeadObject);
            let result = async move {
                let HeadObjectFields {
                    bucket,
                    key,
                    version_id,
                    part_number: raw_part_number,
                    range,
                    sse_customer_key,
                    sse_customer_key_md5,
                } = input;
                // Validate object key
                validate_object_key(&key, "HEAD")?;
                // Parse part number from Option<i32> to Option<usize> with validation
                let part_number: Option<usize> = parse_part_number_i32_to_usize(raw_part_number, "HEAD")?;

                let mut rs = range.map(byte_range_to_http_range_spec).transpose()?;

                if rs.is_some() && part_number.is_some() {
                    return Err(s3_error!(InvalidArgument, "range and part_number invalid"));
                }

                // Establish bucket existence before any bucket-metadata work (matches
                // PUT/GET): nonexistent buckets fail here instead of paying the
                // versioning lookup in get_opts first. Resolve the store through the
                // request-bound server context (backlog#1052 S6), not the
                // process-global handle.
                let Some(store) = self.object_store() else {
                    return Err(S3Error::with_message(S3ErrorCode::InternalError, "Not init".to_string()));
                };
                validate_bucket_exists(&store, &bucket).await?;

                if version_id.is_none()
                    && let Some(kind) = veeam_sosapi::handled_kind(&key)
                {
                    return self
                        .serve_veeam_sosapi_head(&req, &bucket, &store, kind, part_number, rs.as_ref())
                        .await;
                }

                let has_version_id = version_id.is_some();
                let mut opts: ObjectOptions = get_opts(&bucket, &key, version_id, part_number, req.headers())
                    .await
                    .map_err(ApiError::from)?;
                if is_lockless_cache_bucket(&bucket) {
                    // See the GetObject path: cache objects never change once written.
                    opts.no_lock = true;
                    opts.metadata_cache_safe = true;
                }
                let mut opts = internal_object_info_lookup_opts(opts);
                // Keep `part_number` validation inside HEAD so SSE-C/KMS read checks,
                // HTTP preconditions, sparse part lookup, and 416 InvalidPartNumber
                // mapping run consistently for every missing part number.
                opts.part_number = None;

                prepare_odm_read_generation(&store, &mut req, &bucket).await;

                let lookup = store.get_object_info_for_head(&bucket, &key, &opts).await;
                // Single classification point for the on-demand migration gate
                // (rustfs/backlog#2155): a not-found error or a latest delete marker.
                let odm_miss = odm_local_miss(lookup.as_ref());
                let info = match lookup {
                    Ok(info) => info,
                    Err(err) => {
                        if is_err_object_not_found(&err) || is_err_version_not_found(&err) {
                            if is_dir_object(&key) {
                                let has_children = match probe_prefix_has_children(store, &bucket, &key, false).await {
                                    Ok(has_children) => has_children,
                                    Err(e) => {
                                        error!(bucket, key, error = %e, "Failed to probe children for prefix");
                                        false
                                    }
                                };
                                let msg = head_prefix_not_found_message(&bucket, &key, has_children);
                                return finish_object_read_error(&mut req, S3Error::with_message(S3ErrorCode::NoSuchKey, msg))
                                    .await;
                            }
                            // Active-active replication lag window: an object missing
                            // locally may still be served by proxying the HEAD to a
                            // replication target (backlog#1675 P1-5).
                            let proxy = if req.object_tag_conditions().is_none() {
                                Self::proxy_head_object_to_replication_targets(
                                    &store,
                                    &req,
                                    &bucket,
                                    &key,
                                    &opts,
                                    raw_part_number,
                                )
                                .boxed()
                                .await
                            } else {
                                Ok(None)
                            };
                            let marker_error = match proxy {
                                Ok(Some((output, remote_tag_count))) => {
                                    let mut response = read_answer(&bucket, req.method(), req.headers(), output).await;
                                    if let Some(tag_count) = remote_tag_count.and_then(|count| usize::try_from(count).ok()) {
                                        let replication_check = replication_request_authorized(&req)
                                            && get_header(req.headers(), SUFFIX_SOURCE_REPLICATION_CHECK).as_deref()
                                                == Some("true");
                                        maybe_insert_head_tag_count_header(
                                            &req,
                                            &mut response.headers,
                                            tag_count,
                                            has_version_id,
                                            replication_check,
                                        )
                                        .await?;
                                    }
                                    return Ok(response);
                                }
                                Ok(None) => None,
                                Err(ReplicationProxyBlocked::LocalDeletion(error)) if opts.version_id.is_none() => Some(error),
                                Err(blocked) => {
                                    return finish_object_read_error(&mut req, blocked.into_error(|| ApiError::from(err).into()))
                                        .await;
                                }
                            };
                            let odm_miss = if marker_error.is_some() {
                                Some(OdmLocalMiss::DeleteMarker)
                            } else {
                                odm_miss
                            };
                            if let Some(miss) = odm_miss
                                && let Some(result) = Self::on_demand_migration_head(&req, &store, &bucket, &key, &opts, miss)
                                    .boxed()
                                    .await
                            {
                                return Self::finish_on_demand_migration_head(&mut req, &bucket, result).await;
                            }
                            let error = match marker_error {
                                Some(error) => error,
                                None => {
                                    enrich_delete_marker_read_error(&store, &bucket, &key, &opts, ApiError::from(err).into())
                                        .await
                                }
                            };
                            return finish_object_read_error(&mut req, error).await;
                        }
                        // Other errors, such as insufficient permissions, still return the original error
                        let error =
                            enrich_delete_marker_read_error(&store, &bucket, &key, &opts, ApiError::from(err).into()).await;
                        return finish_object_read_error(&mut req, error).await;
                    }
                };
                if let Some(error) = local_replication_delete_error(&info, opts.version_id.as_deref()) {
                    if let Some(miss) = odm_miss
                        && let Some(result) = Self::on_demand_migration_head(&req, &store, &bucket, &key, &opts, miss)
                            .boxed()
                            .await
                    {
                        return Self::finish_on_demand_migration_head(&mut req, &bucket, result).await;
                    }
                    return finish_object_read_error(&mut req, error).await;
                }
                // An authorized replication convergence check only needs etag/size/mtime
                // to compare source and replica; it holds no customer key, so the SSE-C
                // read validation is skipped for it (and only it).
                let replication_check = replication_request_authorized(&req)
                    && get_header(req.headers(), SUFFIX_SOURCE_REPLICATION_CHECK).as_deref() == Some("true");
                if !replication_check {
                    validate_sse_headers_for_read(&info.user_defined, req.headers())?;

                    // Validate SSE-C: if the object was encrypted with a customer-provided key,
                    // the caller must supply the matching key even for HEAD requests (per S3 spec).
                    validate_ssec_for_read(&info.user_defined, sse_customer_key.as_ref(), sse_customer_key_md5.as_ref())?;
                }

                // The ETag this response carries is the one the conditions are compared
                // with: it is the only one a client has seen for this object.
                let response_etag =
                    crate::storage::sse::read_response_etag(&bucket, &key, &info.user_defined, info.etag.as_deref()).await;
                // A stale If-Range validator drops the range exactly as on GET: the response
                // must describe the representation the validator names, so a client never
                // splices a partial body from a different object.
                if rs.is_some()
                    && let Some(value) = req.headers().get(http::header::IF_RANGE)
                    && !if_range_matches(value.to_str().unwrap_or_default(), response_etag.as_deref(), info.mod_time)
                {
                    rs = None;
                }
                let part_slice = part_number
                    .map(|number| Self::resolve_object_part_slice(&info, number).ok_or_else(invalid_part_number_error));
                let conditions = check_preconditions_with_etag(req.headers(), &info, response_etag.as_deref());
                let part_failed = matches!(part_slice, Some(Err(_)));
                if (conditions.is_err() || part_failed) && !replication_check {
                    let principal = SseKmsPrincipal::from_request(&req);
                    crate::storage::sse::validate_conditional_read(
                        &bucket,
                        &key,
                        &info.user_defined,
                        req.headers(),
                        principal.as_ref(),
                    )
                    .await?;
                }
                conditions?;
                let mut empty_part = false;
                if let Some(part_slice) = part_slice {
                    match part_slice? {
                        PartSlice::Range(range) => rs = Some(range),
                        PartSlice::Empty => empty_part = true,
                    }
                }

                let expiration_header = resolve_put_object_expiration(&bucket, &info).await;
                let last_modified = info.mod_time.map(timestamp);

                let mut content_length = info.get_actual_size().map_err(|e| {
                    error!(error = %e, "Failed to resolve actual object size");
                    ApiError::from(e)
                })?;
                if content_length == 0 && is_positive_suffix(rs.as_ref()) {
                    rs = None;
                }
                let content_range = if empty_part {
                    content_length = 0;
                    None
                } else if let Some(rs) = &rs {
                    let total_size = content_length;
                    let (start, length) = read_range_offsets(rs, total_size)?;
                    content_length = length;
                    let start = start as i64;
                    Some(format!("bytes {}-{}/{}", start, start + length - 1, total_size))
                } else {
                    None
                };

                let metadata_map = &info.user_defined;
                let HeadSseResponseFields {
                    server_side_encryption,
                    sse_customer_algorithm,
                    sse_customer_key_md5,
                    sse_kms_key_id,
                } = head_sse_response_fields(metadata_map, sse_customer_key_md5.as_ref());
                let storage_class = response_storage_class_name(&info, metadata_map);
                // checksum: classify once; additional algorithms (XXHash3/64/128, SHA-512, MD5)
                // land in `extra` and are emitted as raw headers below (s3s has no typed field).
                let ResponseChecksums {
                    crc32: checksum_crc32,
                    crc32c: checksum_crc32c,
                    sha1: checksum_sha1,
                    sha256: checksum_sha256,
                    crc64nvme: checksum_crc64nvme,
                    checksum_type,
                    extra: extra_checksum_headers,
                } = if let Some(checksum_mode) = req.headers().get(AMZ_CHECKSUM_MODE)
                    && checksum_mode.to_str().unwrap_or_default() == "ENABLED"
                    && (rs.is_none() || part_number.is_some())
                {
                    let (checksums, is_multipart) = info
                        .decrypt_checksums(part_number.unwrap_or(0), req.headers())
                        .map_err(ApiError::from)?;
                    classify_response_checksums(checksums, is_multipart)
                } else {
                    ResponseChecksums::default()
                };
                let has_amz_meta = metadata_map.len() > 8
                    || metadata_map
                        .keys()
                        .any(|k| rustfs_utils::http::starts_with_ignore_ascii_case(k, "x-amz-"));
                let has_std_resp_meta = metadata_map.len() > 8
                    || metadata_map
                        .keys()
                        .any(|k| matches!(k.as_str(), "cache-control" | "content-disposition" | "content-language"));
                // Extract standard HTTP headers from user_defined metadata
                // Note: These headers are stored with lowercase keys by extract_metadata_from_mime
                let (cache_control, content_disposition, content_language) = if has_std_resp_meta {
                    (
                        metadata_map.get("cache-control").cloned(),
                        metadata_map.get("content-disposition").cloned(),
                        metadata_map.get("content-language").cloned(),
                    )
                } else {
                    (None, None, None)
                };
                let website_redirect_location = has_amz_meta
                    .then(|| metadata_map.get(AMZ_WEBSITE_REDIRECT_LOCATION).cloned())
                    .flatten();
                let expires = info
                    .expires
                    .map(|expires| expires.format(RFC1123).map_err(S3Error::internal_error))
                    .transpose()?;

                let effective_ec_block_size = info.effective_ec_block_size();
                let parts_count = Self::get_object_parts_count(part_number, &info);
                let dto = gateway_dto::HeadObjectOutput {
                    content_length: Some(content_length),
                    content_type: info.content_type,
                    content_encoding: info.content_encoding,
                    cache_control,
                    content_disposition,
                    content_language,
                    accept_ranges: Some(ACCEPT_RANGES_BYTES.to_string()),
                    website_redirect_location,
                    expires: expires.map(Into::into),
                    last_modified,
                    version_id: s3_response_version_id(info.version_id),
                    server_side_encryption,
                    sse_customer_algorithm,
                    sse_customer_key_md5,
                    ssekms_key_id: sse_kms_key_id,
                    bucket_key_enabled: rustfs_sse::stored_bucket_key_enabled(metadata_map),
                    checksum_crc32,
                    checksum_crc32c,
                    checksum_sha1,
                    checksum_sha256,
                    checksum_crc64nvme,
                    checksum_type: checksum_type.map(gateway_dto::ChecksumType::custom),
                    storage_class: storage_class.map(gateway_dto::StorageClass::custom),
                    // x-amz-restore from object metadata
                    restore: None,
                    // x-amz-expiration from lifecycle prediction
                    expiration: expiration_header.map(Into::into),
                    parts_count,
                    // metadata: object_metadata,
                    ..Default::default()
                };
                let output = HeadObjectOutputFacts {
                    dto,
                    etag: response_etag.as_deref().map(ResponseEtag::from_stored),
                };

                // NOTE ON CORS:
                // Bucket-level CORS headers are intentionally applied only for object retrieval
                // operations (GET/HEAD) via `read_answer`. Other S3 operations that
                // interact with objects (PUT/POST/DELETE/LIST, etc.) rely on the system-level
                // CORS layer instead. In case both are applicable, this bucket-level CORS logic
                // takes precedence for these read operations.
                let mut response = read_answer(&bucket, req.method(), req.headers(), output).await;
                if let Some(content_range) = content_range {
                    response.headers.insert(
                        http::header::CONTENT_RANGE,
                        HeaderValue::from_str(&content_range)
                            .map_err(|_| S3Error::with_message(S3ErrorCode::InternalError, "invalid content range"))?,
                    );
                    response.status = Some(StatusCode::PARTIAL_CONTENT);
                }

                // Emit additional-checksum headers (XXHash3/64/128, SHA-512) that s3s cannot
                // carry on the typed HeadObjectOutput (#1257).
                inject_additional_checksum_headers(&mut response.headers, &extra_checksum_headers);
                if let Some(block_size) = effective_ec_block_size
                    && let Ok(value) = HeaderValue::from_str(&block_size.to_string())
                {
                    response.headers.insert(EC_BLOCK_SIZE_RESPONSE_HEADER, value);
                }

                if let Some(tag_count) =
                    readable_object_tag_count(&req, &info.user_tags, has_version_id, replication_check).await?
                {
                    let header_name = http::HeaderName::from_static(AMZ_TAG_COUNT);
                    if let Ok(header_value) = tag_count.to_string().parse::<HeaderValue>() {
                        response.headers.insert(header_name, header_value);
                    } else {
                        warn!("Failed to parse x-amz-tagging-count header; skipping");
                    }
                    // MinIO `x-amz-tagging-directive: ACCESS`: a replication source
                    // compares the replica's tag set, which the count cannot express.
                    // Gated by the same authorization as the count above.
                    if tagging_directive_is_access(req.headers())
                        && let Ok(header_value) = HeaderValue::from_str(&info.user_tags)
                    {
                        response
                            .headers
                            .insert(http::HeaderName::from_static(rustfs_utils::http::AMZ_OBJECT_TAGGING_LOWER), header_value);
                    }
                }
                if has_amz_meta {
                    let retain_date = metadata_map
                        .get(AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE_LOWER)
                        .or_else(|| metadata_map.get(AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE));
                    let mode = metadata_map
                        .get(AMZ_OBJECT_LOCK_MODE_LOWER)
                        .or_else(|| metadata_map.get(AMZ_OBJECT_LOCK_MODE));
                    let retention_allowed = replication_check
                        || ((retain_date.is_some() || mode.is_some())
                            && object_metadata_action_allowed(&req, S3Action::GetObjectRetentionAction).await?);
                    if let Some(retain_date) = retain_date
                        && retention_allowed
                        && let Ok(header_value) = HeaderValue::from_str(retain_date)
                    {
                        response
                            .headers
                            .insert(http::HeaderName::from_static(AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE_LOWER), header_value);
                    }
                    if let Some(mode) = mode
                        && retention_allowed
                        && let Ok(header_value) = HeaderValue::from_str(mode)
                    {
                        response
                            .headers
                            .insert(http::HeaderName::from_static(AMZ_OBJECT_LOCK_MODE_LOWER), header_value);
                    }
                    if let Some(legal_hold) = metadata_map
                        .get(AMZ_OBJECT_LOCK_LEGAL_HOLD_LOWER)
                        .or_else(|| metadata_map.get(AMZ_OBJECT_LOCK_LEGAL_HOLD))
                        && (replication_check || object_metadata_action_allowed(&req, S3Action::GetObjectLegalHoldAction).await?)
                        && let Ok(header_value) = HeaderValue::from_str(legal_hold)
                    {
                        response
                            .headers
                            .insert(http::HeaderName::from_static(AMZ_OBJECT_LOCK_LEGAL_HOLD_LOWER), header_value);
                    }

                    if let Some(amz_restore) = metadata_map.get(AMZ_RESTORE) {
                        let Ok(restore_status) = parse_restore_obj_status(amz_restore) else {
                            return Err(err_meta("parse amz_restore failed."));
                        };
                        if let Ok(header_value) = HeaderValue::from_str(restore_status.to_string2().as_str()) {
                            response.headers.insert(AMZ_RESTORE, header_value);
                        }
                    }
                    if let Some(amz_restore_request_date) = metadata_map.get(AMZ_RESTORE_REQUEST_DATE)
                        && let Ok(header_name) = http::HeaderName::from_bytes(AMZ_RESTORE_REQUEST_DATE.as_bytes())
                    {
                        let Ok(amz_restore_request_date) = OffsetDateTime::parse(amz_restore_request_date, &Rfc3339) else {
                            return Err(err_meta("parse amz_restore_request_date failed."));
                        };
                        let Ok(amz_restore_request_date) = amz_restore_request_date.format(&RFC1123) else {
                            return Err(err_meta("format amz_restore_request_date failed."));
                        };
                        if let Ok(header_value) = HeaderValue::from_str(&amz_restore_request_date) {
                            response.headers.insert(header_name, header_value);
                        }
                    }
                    if let Some(amz_restore_expiry_days) = metadata_map.get(AMZ_RESTORE_EXPIRY_DAYS)
                        && let Ok(header_name) = http::HeaderName::from_bytes(AMZ_RESTORE_EXPIRY_DAYS.as_bytes())
                        && let Ok(header_value) = HeaderValue::from_str(amz_restore_expiry_days)
                    {
                        response.headers.insert(header_name, header_value);
                    }
                }
                if info.replication_status != ReplicationStatusType::Empty
                    && let Ok(header_name) = http::HeaderName::from_bytes(AMZ_BUCKET_REPLICATION_STATUS.as_bytes())
                    && let Ok(header_value) = HeaderValue::from_str(info.replication_status.as_str())
                {
                    response.headers.insert(header_name, header_value);
                }

                response.output.dto.metadata = collect_object_metadata_btree(info.user_defined);
                Ok(response)
            }
            .await;
            complete_read(helper, &result, |_| None);
            result
        }
        .instrument(execute_span)
        .instrument(span)
        .boxed()
    }
}

/// The SSE fields of a HeadObject answer.
struct HeadSseResponseFields {
    server_side_encryption: Option<gateway_dto::ServerSideEncryption>,
    sse_customer_algorithm: Option<String>,
    sse_customer_key_md5: Option<String>,
    sse_kms_key_id: Option<String>,
}

/// Derive the SSE fields of a HeadObject answer from stored metadata.
///
/// RustFS persists the public SSE headers with the object and they are answered
/// as stored. An object that persisted none of them — MinIO synthesizes them
/// onto each response instead — is classified from its sealed-key slot, with
/// the request's customer-key MD5 echoed for SSE-C because none is stored.
fn head_sse_response_fields(
    metadata: &HashMap<String, String>,
    request_sse_customer_key_md5: Option<&String>,
) -> HeadSseResponseFields {
    const MIN_HEAD_SSE_METADATA_KEY_LEN: usize = rustfs_utils::http::object_encryption_keys::INTERNAL_ENCRYPTION_KEY_HEADER.len();
    if metadata.is_empty()
        || (metadata.len() <= 8
            && !metadata.keys().any(|key| {
                key.len() >= MIN_HEAD_SSE_METADATA_KEY_LEN
                    && !key.starts_with("x-amz-meta-")
                    && key != "x-rustfs-internal-inline-data"
                    && key != "x-minio-internal-inline-data"
            }))
    {
        return HeadSseResponseFields {
            server_side_encryption: None,
            sse_customer_algorithm: None,
            sse_customer_key_md5: None,
            sse_kms_key_id: None,
        };
    }

    if let Some(headers) = crate::storage::sse::classify_unrecorded_sse_response(metadata, request_sse_customer_key_md5) {
        return HeadSseResponseFields {
            server_side_encryption: headers
                .sse_customer_algorithm
                .is_none()
                .then(|| gateway_dto::ServerSideEncryption::custom(headers.server_side_encryption)),
            sse_customer_algorithm: headers.sse_customer_algorithm,
            sse_customer_key_md5: headers.sse_customer_key_md5,
            sse_kms_key_id: headers.ssekms_key_id,
        };
    }

    let sse_customer_algorithm = metadata.get("x-amz-server-side-encryption-customer-algorithm").cloned();
    HeadSseResponseFields {
        server_side_encryption: metadata
            .get("x-amz-server-side-encryption")
            .filter(|_| sse_customer_algorithm.is_none())
            .map(|v| gateway_dto::ServerSideEncryption::custom(v.clone())),
        sse_customer_algorithm,
        sse_customer_key_md5: metadata.get("x-amz-server-side-encryption-customer-key-md5").cloned(),
        sse_kms_key_id: metadata.get("x-amz-server-side-encryption-aws-kms-key-id").cloned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::app::test_seams::{head_envelope, head_object_gateway, head_object_input};
    use crate::on_demand_migration::{
        BREAKER_FAILURE_THRESHOLD, BREAKER_OPEN_DURATION, BreakerState, FilterConfig, OdmStateError, OnDemandMigrationConfig,
        PathStyle, PolicyConfig, Provider, SourceConfig, SourceCredentials, SourceErrorPolicy, TlsConfig,
    };
    use http::HeaderMap;
    use rustfs_gateway_types::RangeSpec;
    use std::collections::VecDeque;
    use std::time::SystemTime;

    /// A configured, enabled bucket source pointing at an unreachable
    /// endpoint; the client is built (no network) and only the scripted
    /// source below is ever called.
    fn odm_config(policy: PolicyConfig) -> OnDemandMigrationConfig {
        OnDemandMigrationConfig {
            version: 1,
            enabled: true,
            source: SourceConfig {
                provider: Provider::Minio,
                endpoint: Some("https://source.example.invalid:9000".to_string()),
                region: "auto".to_string(),
                bucket: "legacy".to_string(),
                path_style: PathStyle::Auto,
                credentials: Some(SourceCredentials {
                    access_key: "AK".to_string(),
                    secret_key: "SK".to_string(),
                    session_token: None,
                }),
                tls: TlsConfig::default(),
                azure: None,
                gcs: None,
            },
            filter: FilterConfig {
                prefix: None,
                source_prefix: None,
            },
            policy,
        }
    }

    async fn odm_sys(bucket: &str, policy: PolicyConfig) -> OnDemandMigrationSys {
        let sys = OnDemandMigrationSys::new();
        sys.set_module_enabled(true);
        sys.apply(bucket, Some(&odm_config(policy))).await;
        sys
    }

    fn head_count(state: &BucketOdmState, outcome: OdmOutcome) -> u64 {
        state.stats().snapshot(state.breaker().state()).requests_total["head"][outcome.as_str()]
    }

    type SseFields<'a> = (Option<&'a str>, Option<&'a str>, Option<&'a str>, Option<&'a str>);

    /// `(scheme, customer algorithm, customer key MD5, KMS key id)` of a HEAD answer.
    fn sse_fields(fields: &HeadSseResponseFields) -> SseFields<'_> {
        (
            fields.server_side_encryption.as_ref().map(|scheme| scheme.as_str()),
            fields.sse_customer_algorithm.as_deref(),
            fields.sse_customer_key_md5.as_deref(),
            fields.sse_kms_key_id.as_deref(),
        )
    }

    fn stored_metadata(entries: &[(&str, &str)]) -> HashMap<String, String> {
        entries
            .iter()
            .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
            .collect()
    }

    #[test]
    fn head_answers_the_public_sse_headers_an_object_stores() {
        let request_md5 = "request-key-md5".to_owned();

        let fields = head_sse_response_fields(&stored_metadata(&[("content-type", "text/plain")]), None);
        assert_eq!(sse_fields(&fields), (None, None, None, None));

        let sse_s3 = stored_metadata(&[("x-amz-server-side-encryption", "AES256")]);
        assert_eq!(sse_fields(&head_sse_response_fields(&sse_s3, None)), (Some("AES256"), None, None, None));

        let sse_kms = stored_metadata(&[
            ("x-amz-server-side-encryption", "aws:kms"),
            ("x-amz-server-side-encryption-aws-kms-key-id", "finance-key"),
        ]);
        assert_eq!(
            sse_fields(&head_sse_response_fields(&sse_kms, None)),
            (Some("aws:kms"), None, None, Some("finance-key")),
            "a recorded key id is answered as recorded"
        );

        let sse_c = stored_metadata(&[
            ("x-amz-server-side-encryption", "AES256"),
            ("x-amz-server-side-encryption-customer-algorithm", "AES256"),
            ("x-amz-server-side-encryption-customer-key-md5", "stored-key-md5"),
        ]);
        assert_eq!(
            sse_fields(&head_sse_response_fields(&sse_c, Some(&request_md5))),
            (None, Some("AES256"), Some("stored-key-md5"), None),
            "SSE-C names no managed scheme and answers the stored key MD5"
        );
    }

    /// MinIO stores only its sealed-key slots and synthesizes the public headers
    /// per response; HEAD must report what GET already reports for such objects.
    #[cfg(feature = "m-compatible")]
    #[test]
    fn head_synthesizes_the_sse_headers_minio_never_stored() {
        use rustfs_utils::http::{
            MINIO_INTERNAL_ENCRYPTION_KMS_KEY_ID_HEADER, MINIO_INTERNAL_ENCRYPTION_KMS_SEALED_KEY_HEADER,
            MINIO_INTERNAL_ENCRYPTION_S3_SEALED_KEY_HEADER, MINIO_INTERNAL_ENCRYPTION_SSEC_SEALED_KEY_HEADER,
        };
        let request_md5 = "request-key-md5".to_owned();

        let sse_s3 = stored_metadata(&[
            (MINIO_INTERNAL_ENCRYPTION_S3_SEALED_KEY_HEADER, "sealed"),
            (MINIO_INTERNAL_ENCRYPTION_KMS_KEY_ID_HEADER, "compat-key"),
        ]);
        assert_eq!(sse_fields(&head_sse_response_fields(&sse_s3, None)), (Some("AES256"), None, None, None));

        let sse_kms = stored_metadata(&[
            (MINIO_INTERNAL_ENCRYPTION_KMS_SEALED_KEY_HEADER, "sealed"),
            (MINIO_INTERNAL_ENCRYPTION_KMS_KEY_ID_HEADER, "compat-key"),
        ]);
        assert_eq!(
            sse_fields(&head_sse_response_fields(&sse_kms, None)),
            (Some("aws:kms"), None, None, Some("arn:aws:kms:compat-key")),
            "the key id in the form MinIO answered with"
        );

        let sse_c = stored_metadata(&[(MINIO_INTERNAL_ENCRYPTION_SSEC_SEALED_KEY_HEADER, "sealed")]);
        assert_eq!(
            sse_fields(&head_sse_response_fields(&sse_c, Some(&request_md5))),
            (None, Some("AES256"), Some("request-key-md5"), None),
            "MinIO stores no customer-key MD5, so the validated request value is echoed"
        );
    }

    /// A build that cannot read MinIO's sealed layout does not claim a scheme for it.
    #[cfg(not(feature = "m-compatible"))]
    #[test]
    fn head_reports_no_sse_headers_for_a_minio_sealed_object_without_the_minio_read_path() {
        use rustfs_utils::http::{
            MINIO_INTERNAL_ENCRYPTION_KMS_KEY_ID_HEADER, MINIO_INTERNAL_ENCRYPTION_KMS_SEALED_KEY_HEADER,
            MINIO_INTERNAL_ENCRYPTION_S3_SEALED_KEY_HEADER,
        };

        for slot in [
            MINIO_INTERNAL_ENCRYPTION_S3_SEALED_KEY_HEADER,
            MINIO_INTERNAL_ENCRYPTION_KMS_SEALED_KEY_HEADER,
        ] {
            let metadata = stored_metadata(&[(slot, "sealed"), (MINIO_INTERNAL_ENCRYPTION_KMS_KEY_ID_HEADER, "compat-key")]);
            assert_eq!(sse_fields(&head_sse_response_fields(&metadata, None)), (None, None, None, None), "{slot}");
        }
    }

    fn assert_no_head_traffic(state: &BucketOdmState) {
        let snapshot = state.stats().snapshot(state.breaker().state());
        assert!(
            snapshot.requests_total["head"].values().all(|count| *count == 0),
            "HEAD must not have entered the runtime: {:?}",
            snapshot.requests_total["head"]
        );
    }

    struct ScriptedSource {
        responses: Mutex<VecDeque<Result<SourceHead, SourceError>>>,
        calls: AtomicUsize,
    }

    impl ScriptedSource {
        fn new(responses: Vec<Result<SourceHead, SourceError>>) -> Self {
            Self {
                responses: Mutex::new(responses.into_iter().collect()),
                calls: AtomicUsize::new(0),
            }
        }

        fn calls(&self) -> usize {
            self.calls.load(Ordering::SeqCst)
        }
    }

    impl OdmHeadSource for ScriptedSource {
        async fn head_object(&self, _key: &str) -> Result<SourceHead, SourceError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.responses
                .lock()
                .expect("scripted source lock should not be poisoned")
                .pop_front()
                .expect("test script must provide a response for every source HEAD")
        }
    }

    fn source_head() -> SourceHead {
        SourceHead {
            etag: Some("d41d8cd98f00b204e9800998ecf8427e-3".to_string()),
            size: 1234,
            last_modified: Some(SystemTime::UNIX_EPOCH + Duration::from_secs(1_445_412_480)),
            content_type: Some("text/plain".to_string()),
            content_encoding: Some("gzip".to_string()),
            content_disposition: Some("attachment; filename=\"a.txt\"".to_string()),
            content_language: Some("en".to_string()),
            cache_control: Some("max-age=60".to_string()),
            expires: Some("Thu, 01 Jan 2026 00:00:00 GMT".to_string()),
            website_redirect_location: None,
            user_metadata: HashMap::from([("owner".to_string(), "alice".to_string())]),
            version_id: Some("v1".to_string()),
            storage_class: Some("STANDARD_IA".to_string()),
            sse: Some(crate::on_demand_migration::source_client::SourceSse::Kms {
                key_id: Some("key-1".to_string()),
            }),
            is_multipart_etag: true,
            etag_is_opaque: false,
        }
    }

    fn consult(sys: &OnDemandMigrationSys, bucket: &str, key: &str) -> Arc<BucketOdmState> {
        match odm_head_verdict(sys.resolve(bucket, key).expect("bucket is configured"), OdmLocalMiss::NotFound) {
            OdmHeadVerdict::Consult { state, .. } => state,
            OdmHeadVerdict::Ignore => panic!("expected Consult, got Ignore"),
            OdmHeadVerdict::Fail(err) => panic!("expected Consult, got {err:?}"),
        }
    }

    fn fail(sys: &OnDemandMigrationSys, bucket: &str, key: &str, miss: OdmLocalMiss) -> S3Error {
        match odm_head_verdict(sys.resolve(bucket, key).expect("bucket is configured"), miss) {
            OdmHeadVerdict::Fail(err) => err,
            OdmHeadVerdict::Ignore => panic!("expected Fail, got Ignore"),
            OdmHeadVerdict::Consult { .. } => panic!("expected Fail, got Consult"),
        }
    }

    #[test]
    fn odm_head_output_maps_source_fields_and_hides_local_only_headers() {
        let output = odm_head_output(source_head()).expect("source HEAD maps");
        assert_eq!(output.dto.content_length, Some(1234));
        assert_eq!(output.dto.content_type.as_ref().map(|v| v.to_string()), Some("text/plain".to_string()));
        assert_eq!(output.dto.content_encoding.as_deref(), Some("gzip"));
        assert_eq!(output.dto.content_disposition.as_deref(), Some("attachment; filename=\"a.txt\""));
        assert_eq!(output.dto.content_language.as_deref(), Some("en"));
        assert_eq!(output.dto.cache_control.as_deref(), Some("max-age=60"));
        assert_eq!(
            output.dto.expires.as_ref().map(|value| value.as_str()),
            Some("Thu, 01 Jan 2026 00:00:00 GMT")
        );
        assert_eq!(output.dto.accept_ranges.as_deref(), Some("bytes"));
        assert_eq!(
            output.etag,
            Some(ResponseEtag {
                opaque: "d41d8cd98f00b204e9800998ecf8427e-3".to_owned(),
                weak: false
            }),
            "the source ETag is returned as-is"
        );
        let last_modified =
            OffsetDateTime::from_unix_timestamp(output.dto.last_modified.expect("source Last-Modified is returned").secs())
                .unwrap();
        assert_eq!(last_modified.unix_timestamp(), 1_445_412_480);
        assert_eq!(
            output.dto.metadata,
            std::collections::BTreeMap::from([("owner".to_string(), "alice".to_string())])
        );
        let mut encoded = source_head();
        encoded.user_metadata = HashMap::from([("name".to_string(), "=?UTF-8?B?w7xidW5nLnR4dA==?=".to_string())]);
        let encoded = odm_head_output(encoded).expect("source HEAD with encoded metadata maps");
        assert_eq!(encoded.dto.metadata.get("name").map(String::as_str), Some("übung.txt"));
        assert_eq!(output.dto.version_id, None, "no x-amz-version-id for a source answer");
        assert_eq!(output.dto.server_side_encryption, None);
        assert_eq!(output.dto.ssekms_key_id, None);
        assert_eq!(output.dto.sse_customer_algorithm, None);
        assert_eq!(output.dto.storage_class, None);
        assert_eq!(output.dto.replication_status, None);

        let bare = odm_head_output(SourceHead::default()).expect("empty source HEAD maps");
        assert_eq!(bare.dto.content_length, Some(0));
        assert_eq!(bare.etag, None);
        assert!(bare.dto.metadata.is_empty(), "no metadata header family for an empty map");
        assert_eq!(bare.dto.last_modified, None);
    }

    #[tokio::test]
    async fn odm_head_source_hit_returns_output_and_writes_nothing_back() {
        let sys = odm_sys("b", PolicyConfig::default()).await;
        let state = consult(&sys, "b", "k");
        let source = ScriptedSource::new(vec![Ok(source_head())]);

        let output = odm_head_from_source(&state, &source, "k").await.expect("source hit");
        assert_eq!(output.dto.content_length, Some(1234));
        assert_eq!(source.calls(), 1);
        assert_eq!(head_count(&state, OdmOutcome::SourceHit), 1);
        let snapshot = state.stats().snapshot(state.breaker().state());
        assert_eq!(snapshot.source_latency.count, 1, "source latency is observed once per HEAD");
        assert_eq!(snapshot.queue_depth, 0, "HEAD never queues a pull");
        assert_eq!(snapshot.inflight_pulls, 0);
        assert_eq!(state.inflight_keys(), 0);
        assert_eq!(snapshot.pulled_objects_total.values().sum::<u64>(), 0);
        assert!(
            matches!(sys.resolve("b", "k"), Some(OdmLookup::Ready { .. })),
            "a hit leaves the key consultable"
        );
    }

    #[tokio::test]
    async fn odm_head_source_not_found_is_404_and_negative_cached() {
        let sys = odm_sys("b", PolicyConfig::default()).await;
        let state = consult(&sys, "b", "gone");
        let source = ScriptedSource::new(vec![Err(SourceError::NotFound)]);

        let err = odm_head_from_source(&state, &source, "gone").await.expect_err("source 404");
        assert_eq!(err.code().as_str(), "NoSuchKey");
        assert_eq!(head_count(&state, OdmOutcome::SourceMiss), 1);

        // The second HEAD stops at the negative cache: no source call.
        let err = fail(&sys, "b", "gone", OdmLocalMiss::NotFound);
        assert_eq!(err.code().as_str(), "NoSuchKey");
        assert_eq!(head_count(&state, OdmOutcome::NegativeCached), 1);
        assert_eq!(source.calls(), 1);
        assert!(
            matches!(sys.resolve("b", "other"), Some(OdmLookup::Ready { .. })),
            "other keys stay consultable"
        );
    }

    #[tokio::test]
    async fn odm_head_source_errors_follow_policy_and_open_the_breaker() {
        let sys = odm_sys("b", PolicyConfig::default()).await;
        let state = consult(&sys, "b", "k");
        let source = ScriptedSource::new(vec![
            Err(SourceError::ServerError(503)),
            Err(SourceError::Timeout),
            Err(SourceError::AccessDenied),
            Err(SourceError::Other("boom".to_string())),
        ]);

        let err = odm_head_from_source(&state, &source, "k").await.expect_err("503 propagates");
        assert_eq!(err.status_code(), Some(StatusCode::FAILED_DEPENDENCY));
        assert_eq!(err.code(), &S3ErrorCode::Custom(ODM_SOURCE_UNAVAILABLE_CODE.into()));
        assert_eq!(err.message(), Some("server_error"), "message carries the class only");
        let err = odm_head_from_source(&state, &source, "k")
            .await
            .expect_err("timeout propagates");
        assert_eq!(err.message(), Some("timeout"));
        let err = odm_head_from_source(&state, &source, "k")
            .await
            .expect_err("access denied propagates");
        assert_eq!(err.message(), Some("access_denied"));
        let err = odm_head_from_source(&state, &source, "k")
            .await
            .expect_err("other propagates");
        assert_eq!(err.message(), Some("other"));
        assert_eq!(head_count(&state, OdmOutcome::SourceError), 4);
        assert_eq!(state.stats().last_source_error().map(|e| e.class), Some("other".to_string()));
        assert_eq!(state.breaker().state(), BreakerState::Closed, "neutral classes do not score");

        let hidden_sys = odm_sys(
            "h",
            PolicyConfig {
                source_error: SourceErrorPolicy::NotFound,
                ..Default::default()
            },
        )
        .await;
        let hidden = consult(&hidden_sys, "h", "k");
        let source = ScriptedSource::new(vec![Err(SourceError::ServerError(503))]);
        let err = odm_head_from_source(&hidden, &source, "k").await.expect_err("503 hidden");
        assert_eq!(err.code().as_str(), "NoSuchKey");
        assert_eq!(head_count(&hidden, OdmOutcome::SourceError), 1);

        // Consecutive scoring failures open the breaker; later HEADs stop
        // before the source.
        let breaker_sys = odm_sys("c", PolicyConfig::default()).await;
        let state = consult(&breaker_sys, "c", "k");
        let source = ScriptedSource::new(
            (0..BREAKER_FAILURE_THRESHOLD)
                .map(|_| Err(SourceError::ServerError(503)))
                .collect(),
        );
        for _ in 0..BREAKER_FAILURE_THRESHOLD {
            let state = consult(&breaker_sys, "c", "k");
            let err = odm_head_from_source(&state, &source, "k").await.expect_err("503");
            assert_eq!(err.status_code(), Some(StatusCode::FAILED_DEPENDENCY));
        }
        assert_eq!(state.breaker().state(), BreakerState::Open);
        let err = fail(&breaker_sys, "c", "k", OdmLocalMiss::NotFound);
        assert_eq!(err.code().as_str(), "NoSuchKey");
        assert_eq!(head_count(&state, OdmOutcome::BreakerOpen), 1);
        assert_eq!(
            source.calls(),
            BREAKER_FAILURE_THRESHOLD as usize,
            "an open breaker never reaches the source"
        );
    }

    #[tokio::test]
    async fn odm_head_unsupported_source_object_is_424_regardless_of_policy() {
        let sys = odm_sys(
            "b",
            PolicyConfig {
                source_error: SourceErrorPolicy::NotFound,
                ..Default::default()
            },
        )
        .await;
        let state = consult(&sys, "b", "k");
        let source = ScriptedSource::new(vec![Err(SourceError::Unsupported("SSE-C".to_string()))]);

        let err = odm_head_from_source(&state, &source, "k").await.expect_err("unsupported");
        assert_eq!(err.status_code(), Some(StatusCode::FAILED_DEPENDENCY));
        assert_eq!(err.message(), Some("unsupported"));
        assert_eq!(head_count(&state, OdmOutcome::Unsupported), 1);
        assert_eq!(head_count(&state, OdmOutcome::SourceError), 0);
        assert_eq!(state.breaker().state(), BreakerState::Closed);
    }

    #[tokio::test]
    async fn odm_head_local_only_policy_is_404_without_source_traffic() {
        let sys = odm_sys(
            "b",
            PolicyConfig {
                head: HeadPolicy::LocalOnly,
                ..Default::default()
            },
        )
        .await;
        let err = fail(&sys, "b", "k", OdmLocalMiss::NotFound);
        assert_eq!(err.code().as_str(), "NoSuchKey");
        let state = sys.state("b").expect("configured");
        assert_eq!(head_count(&state, OdmOutcome::Filtered), 1);
        assert_eq!(state.stats().snapshot(state.breaker().state()).source_latency.count, 0);
    }

    #[tokio::test]
    async fn odm_head_verdict_respects_local_delete_marker_by_policy() {
        let sys = odm_sys("b", PolicyConfig::default()).await;
        let lookup = sys.resolve("b", "k").expect("configured");
        assert!(matches!(odm_head_verdict(lookup, OdmLocalMiss::DeleteMarker), OdmHeadVerdict::Ignore));
        assert_no_head_traffic(&sys.state("b").expect("configured"));

        let sys = odm_sys(
            "o",
            PolicyConfig {
                respect_local_delete_marker: false,
                ..Default::default()
            },
        )
        .await;
        let lookup = sys.resolve("o", "k").expect("configured");
        assert!(matches!(
            odm_head_verdict(lookup, OdmLocalMiss::DeleteMarker),
            OdmHeadVerdict::Consult { .. }
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn dropped_half_open_head_admissions_release_the_probe_slot() {
        let sys = odm_sys("b", PolicyConfig::default()).await;
        let state = sys.state("b").expect("configured");
        for _ in 0..BREAKER_FAILURE_THRESHOLD {
            let _ = state.breaker().record_failure();
        }
        assert_eq!(state.breaker().state(), BreakerState::Open);
        tokio::time::advance(BREAKER_OPEN_DURATION).await;
        assert_eq!(state.breaker().state(), BreakerState::HalfOpen);

        let lookup = sys.resolve("b", "k").expect("configured");
        assert!(matches!(odm_head_verdict(lookup, OdmLocalMiss::DeleteMarker), OdmHeadVerdict::Ignore));
        let lookup = sys.resolve("b", "k").expect("configured");
        let consult = odm_head_verdict(lookup, OdmLocalMiss::NotFound);
        assert!(matches!(consult, OdmHeadVerdict::Consult { .. }));
        drop(consult);

        let next = sys.resolve("b", "k").expect("configured");
        match &next {
            OdmLookup::Ready { state, probe } => {
                assert_eq!(state.breaker().state(), BreakerState::HalfOpen);
                assert!(probe.is_granted(), "dropped admissions must release the half-open slot");
            }
            other => panic!("expected Ready after dropped admissions, got {other:?}"),
        }
        drop(next);
    }

    struct FailingHeadSource;

    impl OdmHeadSource for FailingHeadSource {
        async fn head_object(&self, _key: &str) -> Result<SourceHead, SourceError> {
            Err(SourceError::ServerError(503))
        }
    }

    #[tokio::test(start_paused = true)]
    async fn half_open_head_probe_failure_reopens_the_breaker() {
        let sys = odm_sys("b", PolicyConfig::default()).await;
        let state = sys.state("b").expect("configured");
        for _ in 0..BREAKER_FAILURE_THRESHOLD {
            let _ = state.breaker().record_failure();
        }
        tokio::time::advance(BREAKER_OPEN_DURATION).await;
        assert_eq!(state.breaker().state(), BreakerState::HalfOpen);
        let probe = match state.resolve_key("k") {
            Some(OdmLookup::Ready { probe, .. }) => probe,
            other => panic!("expected Ready, got {other:?}"),
        };
        assert!(
            odm_head_from_source_with_probe(&state, &FailingHeadSource, "k", Some(probe))
                .await
                .is_err(),
            "source failure must surface its policy error"
        );
        assert_eq!(
            state.breaker().state(),
            BreakerState::Open,
            "the scored probe failure must re-open the half-open breaker"
        );
    }

    #[tokio::test]
    async fn odm_head_unavailable_client_follows_source_error_policy() {
        let sys = OnDemandMigrationSys::new();
        sys.set_module_enabled(true);
        let mut cfg = odm_config(PolicyConfig::default());
        cfg.source.credentials = None;
        sys.apply("b", Some(&cfg)).await;
        let state = sys.state("b").expect("configured");
        assert_eq!(state.client().err(), Some(&OdmStateError::AnonymousUnsupported));

        let err = fail(&sys, "b", "k", OdmLocalMiss::NotFound);
        assert_eq!(err.status_code(), Some(StatusCode::FAILED_DEPENDENCY));
        assert_eq!(err.message(), Some("unsupported"));
        assert_eq!(head_count(&state, OdmOutcome::SourceError), 1);

        cfg.policy.source_error = SourceErrorPolicy::NotFound;
        sys.apply("b", Some(&cfg)).await;
        let err = fail(&sys, "b", "k", OdmLocalMiss::NotFound);
        assert_eq!(err.code().as_str(), "NoSuchKey");
    }

    #[test]
    #[serial_test::serial]
    fn head_response_filters_lock_and_tag_metadata_by_permission() {
        crate::app::gating_test_env::run_large_stack_test("head-metadata-permissions", || async {
            use crate::app::runtime_sources::{AppContext, ServerContextSlot};
            use crate::app::storage_api::test::ReqInfo;
            use crate::app::storage_api::test::authorize_head_object;
            use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};
            let ambient = crate::app::gating_test_env::shared_gating_ambient().await;
            let store = crate::app::gating_test_env::shared_gating_ecstore().await;
            let context = Arc::new(AppContext::new(store.clone(), ambient.iam(), ambient.kms()));
            let slot = ServerContextSlot::new();
            assert!(slot.install(context.clone()));
            let usecase = DefaultObjectUsecase::with_context(Some(context));
            let bucket = format!("head-metadata-{}", Uuid::new_v4().simple());
            store
                .make_bucket(
                    &bucket,
                    &MakeBucketOptions {
                        versioning_enabled: true,
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            let object = store
                .put_object(
                    &bucket,
                    "protected",
                    &mut PutObjReader::from_vec(b"body".to_vec()),
                    &ObjectOptions {
                        versioned: true,
                        user_defined: HashMap::from([
                            (AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE_LOWER.to_owned(), "2099-01-01T00:00:00Z".to_owned()),
                            (AMZ_OBJECT_LOCK_MODE_LOWER.to_owned(), "GOVERNANCE".to_owned()),
                            (AMZ_OBJECT_LOCK_LEGAL_HOLD_LOWER.to_owned(), "ON".to_owned()),
                            (AMZ_OBJECT_TAGGING.to_owned(), "classification=secret".to_owned()),
                        ]),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            for (grant, explicit_deny, replica) in [
                (false, false, false),
                (true, true, false),
                (true, false, false),
                (false, false, true),
            ] {
                let mut statements = vec![serde_json::json!({"Effect":"Allow","Principal":{"AWS":"*"},
                    "Action":["s3:GetObject","s3:GetObjectVersion","s3:ReplicateObject"],"Resource":format!("arn:aws:s3:::{bucket}/*")})];
                for (enabled, effect) in [(grant, "Allow"), (explicit_deny, "Deny")] {
                    if enabled {
                        statements.push(serde_json::json!({"Effect":effect,"Principal":{"AWS":"*"},
                        "Action":["s3:GetObjectRetention","s3:GetObjectLegalHold","s3:GetObjectTagging","s3:GetObjectVersionTagging"],
                        "Resource":format!("arn:aws:s3:::{bucket}/*")}));
                    }
                }
                store
                    .update_bucket_metadata_config(
                        &bucket,
                        crate::app::storage_api::object_usecase::bucket::metadata::BUCKET_POLICY_CONFIG,
                        serde_json::to_vec(&serde_json::json!({"Version":"2012-10-17","Statement":statements})).unwrap(),
                    )
                    .await
                    .unwrap();
                let version_id = object.version_id.map(|version| version.to_string());
                for (version, tagging_directive) in [(None, false), (None, true), (version_id, true)] {
                    let mut headers = HeaderMap::new();
                    let mut extensions = http::Extensions::new();
                    if tagging_directive {
                        headers.insert(rustfs_utils::http::AMZ_TAGGING_DIRECTIVE_LOWER, HeaderValue::from_static("ACCESS"));
                    }
                    extensions.insert(ReqInfo::default());
                    extensions.insert(slot.clone());
                    if replica {
                        headers.insert("x-rustfs-source-replication-check", HeaderValue::from_static("true"));
                    }
                    let mut envelope = head_envelope(headers, extensions);
                    authorize_head_object(&slot, &mut envelope, &bucket, "protected", version.as_deref())
                        .await
                        .expect("ordinary HEAD read is permitted");
                    // Proxied HEAD tag-count insertion must enforce the same
                    // version-aware tagging authorization and replication-check
                    // exception as local HEAD responses.
                    let mut proxied_headers = HeaderMap::new();
                    let proxied_replication_check = replication_request_authorized(&envelope)
                        && get_header(envelope.headers(), SUFFIX_SOURCE_REPLICATION_CHECK).as_deref() == Some("true");
                    let proxied_inserted = maybe_insert_head_tag_count_header(
                        &envelope,
                        &mut proxied_headers,
                        2,
                        version.is_some(),
                        proxied_replication_check,
                    )
                    .await
                    .expect("proxied HEAD tag-count check");
                    assert_eq!(proxied_inserted, replica || (grant && !explicit_deny));
                    assert_eq!(
                        proxied_headers.get(AMZ_TAG_COUNT).map(HeaderValue::as_bytes),
                        (replica || (grant && !explicit_deny)).then_some(b"2".as_slice()),
                        "proxied HEAD x-amz-tagging-count header"
                    );
                    let input = head_object_input(&bucket, "protected", version);
                    let response = Box::pin(usecase.execute_head_object_fields(envelope, input.into()))
                        .await
                        .expect("HEAD succeeds");
                    assert_eq!(response.output.dto.content_length, Some(4));
                    for header in [
                        AMZ_TAG_COUNT,
                        AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE_LOWER,
                        AMZ_OBJECT_LOCK_MODE_LOWER,
                        AMZ_OBJECT_LOCK_LEGAL_HOLD_LOWER,
                    ] {
                        assert_eq!(
                            response.headers.contains_key(header),
                            replica || (grant && !explicit_deny),
                            "header {header}"
                        );
                    }
                    // The tag set is returned only on request, under the same
                    // authorization as the tag count.
                    assert_eq!(
                        response
                            .headers
                            .get(rustfs_utils::http::AMZ_OBJECT_TAGGING_LOWER)
                            .map(HeaderValue::as_bytes),
                        (tagging_directive && (replica || (grant && !explicit_deny)))
                            .then_some(b"classification=secret".as_slice()),
                        "tag set header, directive {tagging_directive}"
                    );
                }
            }
        });
    }

    /// Drives `execute_head_object` against a real store with the global
    /// runtime configured as `head = local_only`: any HEAD that wrongly
    /// enters the runtime shows up as a `filtered` count, so a zero counter
    /// proves the gate held.
    #[test]
    #[serial_test::serial]
    fn execute_head_object_odm_gate_against_real_store() {
        crate::app::gating_test_env::run_large_stack_test(
            "execute-head-object-odm-gate",
            execute_head_object_odm_gate_against_real_store_inner,
        );
    }

    async fn execute_head_object_odm_gate_against_real_store_inner() {
        use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};

        let store = crate::app::gating_test_env::shared_gating_ecstore().await;
        if current_app_context().is_none() {
            crate::app::runtime_sources::install_test_app_context(Arc::clone(&store)).await;
        }
        let usecase = DefaultObjectUsecase::from_global();

        let bucket = format!("odm-head-{}", Uuid::new_v4().simple());
        store
            .make_bucket(
                &bucket,
                &MakeBucketOptions {
                    versioning_enabled: true,
                    ..Default::default()
                },
            )
            .await
            .expect("create versioned ODM test bucket");
        let mut reader = PutObjReader::from_vec(b"present".to_vec());
        store
            .put_object(
                &bucket,
                "present",
                &mut reader,
                &ObjectOptions {
                    versioned: true,
                    ..Default::default()
                },
            )
            .await
            .expect("put local object");

        let sys = OnDemandMigrationSys::get();
        sys.set_module_enabled(true);
        let mut cfg = odm_config(PolicyConfig {
            head: HeadPolicy::LocalOnly,
            ..Default::default()
        });
        sys.apply_for_incarnation(
            &bucket,
            store.bucket_incarnation_id(&bucket).await.expect("bucket incarnation"),
            Some(&cfg),
        )
        .await;
        let state = sys.state(&bucket).expect("bucket runtime installed");

        // Local hit: served locally, the runtime is never entered.
        let response = Box::pin(head_object_gateway(
            &usecase,
            head_envelope(HeaderMap::new(), http::Extensions::new()),
            head_object_input(&bucket, "present", None),
        ))
        .await
        .expect("local object is served");
        assert_eq!(response.output.dto.content_length, Some(7));
        assert!(response.headers.get(ON_DEMAND_MIGRATION_HEADER).is_none());
        assert_no_head_traffic(&state);

        // HEAD ?versionId on a missing object never consults the runtime.
        let err = Box::pin(head_object_gateway(
            &usecase,
            head_envelope(HeaderMap::new(), http::Extensions::new()),
            head_object_input(&bucket, "missing", Some(Uuid::new_v4().to_string())),
        ))
        .await
        .expect_err("missing version");
        assert_eq!(err.code().as_str(), "NoSuchVersion");
        assert_no_head_traffic(&state);

        // The anti-loop marker (any value) keeps the answer local.
        let mut headers = HeaderMap::new();
        headers.insert("x-minio-source-proxy-request", HeaderValue::from_static("false"));
        let err = Box::pin(head_object_gateway(
            &usecase,
            head_envelope(headers, http::Extensions::new()),
            head_object_input(&bucket, "missing", None),
        ))
        .await
        .expect_err("missing object");
        assert_eq!(err.code().as_str(), "NoSuchKey");
        assert_no_head_traffic(&state);

        // A plain miss reaches the runtime; local_only answers 404 there.
        let err = Box::pin(head_object_gateway(
            &usecase,
            head_envelope(HeaderMap::new(), http::Extensions::new()),
            head_object_input(&bucket, "missing", None),
        ))
        .await
        .expect_err("missing object");
        assert_eq!(err.code().as_str(), "NoSuchKey");
        assert_eq!(head_count(&state, OdmOutcome::Filtered), 1);

        // Latest delete marker: respected by default, a miss once overridden.
        store
            .delete_object(
                &bucket,
                "present",
                ObjectOptions {
                    versioned: true,
                    ..Default::default()
                },
            )
            .await
            .expect("write delete marker");
        let err = Box::pin(head_object_gateway(
            &usecase,
            head_envelope(HeaderMap::new(), http::Extensions::new()),
            head_object_input(&bucket, "present", None),
        ))
        .await
        .expect_err("delete marker hides the object");
        assert_eq!(err.code().as_str(), "NoSuchKey");
        assert_eq!(
            head_count(&state, OdmOutcome::Filtered),
            1,
            "respected delete marker never enters the runtime"
        );

        cfg.policy.respect_local_delete_marker = false;
        sys.apply_for_incarnation(
            &bucket,
            store.bucket_incarnation_id(&bucket).await.expect("bucket incarnation"),
            Some(&cfg),
        )
        .await;
        let err = Box::pin(head_object_gateway(
            &usecase,
            head_envelope(HeaderMap::new(), http::Extensions::new()),
            head_object_input(&bucket, "present", None),
        ))
        .await
        .expect_err("local_only still answers 404");
        assert_eq!(err.code().as_str(), "NoSuchKey");
        assert_eq!(head_count(&state, OdmOutcome::Filtered), 2, "overridden delete marker is a miss");

        // A bucket without a runtime keeps the plain 404.
        let plain = format!("odm-head-plain-{}", Uuid::new_v4().simple());
        store
            .make_bucket(&plain, &MakeBucketOptions::default())
            .await
            .expect("create plain bucket");
        assert!(sys.state(&plain).is_none());
        let err = Box::pin(head_object_gateway(
            &usecase,
            head_envelope(HeaderMap::new(), http::Extensions::new()),
            head_object_input(&plain, "missing", None),
        ))
        .await
        .expect_err("missing object");
        assert_eq!(err.code().as_str(), "NoSuchKey");

        sys.remove(&bucket);
    }

    #[tokio::test]
    async fn execute_head_object_rejects_range_with_part_number() {
        let input = gateway_dto::HeadObjectInput {
            part_number: Some(1),
            range: Some(RangeSpec::new("bytes=0-1")),
            ..head_object_input("test-bucket", "test-key", None)
        };

        let usecase = DefaultObjectUsecase::without_context();

        let err = Box::pin(head_object_gateway(
            &usecase,
            head_envelope(HeaderMap::new(), http::Extensions::new()),
            input,
        ))
        .await
        .unwrap_err();
        assert_eq!(err.code().as_str(), "InvalidArgument");
    }

    #[test]
    fn err_meta_sets_internal_server_error_status() {
        let err = err_meta("parse amz_restore failed.");
        assert_eq!(err.code(), &S3ErrorCode::Custom("ErrMeta".into()));
        assert_eq!(err.status_code(), Some(StatusCode::INTERNAL_SERVER_ERROR));
        assert_eq!(err.message(), Some("parse amz_restore failed."));
    }

    #[test]
    fn head_sse_response_fields_key_len_prefilter_covers_all_sse_metadata_keys() {
        use rustfs_utils::http::headers::{SSEC_ALGORITHM_HEADER, SSEC_KEY_MD5_HEADER};
        use rustfs_utils::http::object_encryption_keys::{
            INTERNAL_ENCRYPTION_KEY_HEADER, INTERNAL_ENCRYPTION_KEY_ID_HEADER, MINIO_INTERNAL_ENCRYPTION_KMS_DATA_KEY_HEADER,
            MINIO_INTERNAL_ENCRYPTION_KMS_KEY_ID_HEADER, MINIO_INTERNAL_ENCRYPTION_KMS_SEALED_KEY_HEADER,
            MINIO_INTERNAL_ENCRYPTION_MULTIPART_HEADER, MINIO_INTERNAL_ENCRYPTION_S3_SEALED_KEY_HEADER,
            MINIO_INTERNAL_ENCRYPTION_SSEC_SEALED_KEY_HEADER,
        };

        let min_len = INTERNAL_ENCRYPTION_KEY_HEADER.len();
        for key in [
            "x-amz-server-side-encryption",
            "x-amz-server-side-encryption-customer-algorithm",
            "x-amz-server-side-encryption-customer-key-md5",
            "x-amz-server-side-encryption-aws-kms-key-id",
            SSEC_ALGORITHM_HEADER,
            SSEC_KEY_MD5_HEADER,
            INTERNAL_ENCRYPTION_KEY_HEADER,
            INTERNAL_ENCRYPTION_KEY_ID_HEADER,
            MINIO_INTERNAL_ENCRYPTION_SSEC_SEALED_KEY_HEADER,
            MINIO_INTERNAL_ENCRYPTION_S3_SEALED_KEY_HEADER,
            MINIO_INTERNAL_ENCRYPTION_KMS_SEALED_KEY_HEADER,
            MINIO_INTERNAL_ENCRYPTION_KMS_DATA_KEY_HEADER,
            MINIO_INTERNAL_ENCRYPTION_KMS_KEY_ID_HEADER,
            MINIO_INTERNAL_ENCRYPTION_MULTIPART_HEADER,
        ] {
            assert!(
                key.len() >= min_len,
                "SSE metadata key {key:?} ({}) is shorter than prefilter {min_len}",
                key.len()
            );
        }

        let plain = HashMap::from([
            ("content-type".to_string(), "application/octet-stream".to_string()),
            ("etag".to_string(), "0123456789abcdef0123456789abcdef".to_string()),
            ("x-amz-meta-very-long-user-metadata-key".to_string(), "val".to_string()),
            ("x-rustfs-internal-inline-data".to_string(), "true".to_string()),
        ]);
        let plain_fields = head_sse_response_fields(&plain, None);
        assert!(plain_fields.server_side_encryption.is_none());
        assert!(plain_fields.sse_customer_algorithm.is_none());
        assert!(plain_fields.sse_customer_key_md5.is_none());
        assert!(plain_fields.sse_kms_key_id.is_none());

        let mut keyless = plain.clone();
        keyless.insert(INTERNAL_ENCRYPTION_KEY_HEADER.to_string(), "d3JhcHBlZA==".to_string());
        assert!(head_sse_response_fields(&keyless, None).server_side_encryption.is_none());

        let mut sse_s3 = plain;
        sse_s3.insert("x-amz-server-side-encryption".to_string(), "AES256".to_string());
        let sse_fields = head_sse_response_fields(&sse_s3, None);
        assert_eq!(sse_fields.server_side_encryption.as_ref().map(|v| v.as_str()), Some("AES256"));
    }

    #[test]
    #[serial_test::serial]
    fn head_object_handles_sparse_part_numbers_and_zero_byte_tail_part() {
        crate::app::gating_test_env::run_large_stack_test("head-sparse-part-number", || async {
            use crate::app::storage_api::multipart_usecase::contract::multipart::CompletePart;
            use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};
            use crate::app::storage_api::test::contract::multipart::MultipartOperations as _;

            let (store, bucket) =
                crate::app::gating_test_env::durable_quota_test_bucket("head-sparse-parts", 16 * 1024 * 1024).await;
            let _ = store.make_bucket(&bucket, &MakeBucketOptions::default()).await;
            let key = "sparse-head-key";
            let upload = store
                .new_multipart_upload(&bucket, key, &ObjectOptions::default())
                .await
                .expect("create multipart upload");

            let part2_data = vec![b'A'; 5 * 1024 * 1024];
            let mut part2_reader = PutObjReader::from_vec(part2_data.clone());
            let part2 = store
                .put_object_part(&bucket, key, &upload.upload_id, 2, &mut part2_reader, &ObjectOptions::default())
                .await
                .expect("upload sparse part 2");

            let mut part5_reader = PutObjReader::from_vec(Vec::new());
            let part5 = store
                .put_object_part(&bucket, key, &upload.upload_id, 5, &mut part5_reader, &ObjectOptions::default())
                .await
                .expect("upload 0-byte tail part 5");

            Arc::clone(&store)
                .complete_multipart_upload(
                    &bucket,
                    key,
                    &upload.upload_id,
                    vec![
                        CompletePart {
                            part_num: 2,
                            etag: part2.etag,
                            ..Default::default()
                        },
                        CompletePart {
                            part_num: 5,
                            etag: part5.etag,
                            ..Default::default()
                        },
                    ],
                    &ObjectOptions::default(),
                )
                .await
                .expect("complete sparse multipart upload");

            let usecase = DefaultObjectUsecase::from_global();

            // HEAD ?partNumber=2 -> 206 Partial Content + Content-Range + Content-Length + x-amz-mp-parts-count: 2
            let mut input2 = head_object_input(&bucket, key, None);
            input2.part_number = Some(2);
            let resp2 = Box::pin(head_object_gateway(
                &usecase,
                head_envelope(HeaderMap::new(), http::Extensions::new()),
                input2,
            ))
            .await
            .expect("HEAD ?partNumber=2 must succeed");
            assert_eq!(resp2.status, Some(StatusCode::PARTIAL_CONTENT));
            assert_eq!(resp2.output.dto.content_length, Some(part2_data.len() as i64));
            assert_eq!(resp2.output.dto.parts_count, Some(2));
            let expected_range = format!("bytes 0-{}/{}", part2_data.len() - 1, part2_data.len());
            assert_eq!(
                resp2.headers.get(http::header::CONTENT_RANGE).and_then(|v| v.to_str().ok()),
                Some(expected_range.as_str())
            );

            // HEAD ?partNumber=5 (0-byte tail part) -> 200 OK, Content-Length: 0, NO Content-Range, x-amz-mp-parts-count: 2
            let mut input5 = head_object_input(&bucket, key, None);
            input5.part_number = Some(5);
            let resp5 = Box::pin(head_object_gateway(
                &usecase,
                head_envelope(HeaderMap::new(), http::Extensions::new()),
                input5,
            ))
            .await
            .expect("HEAD ?partNumber=5 (0-byte tail part) must succeed");
            assert_eq!(resp5.status, None, "0-byte part must return 200 OK (default status)");
            assert_eq!(resp5.output.dto.content_length, Some(0));
            assert_eq!(resp5.output.dto.parts_count, Some(2));
            assert!(
                resp5.headers.get(http::header::CONTENT_RANGE).is_none(),
                "0-byte part must omit Content-Range"
            );

            // Missing sparse parts (1, 3, 6) -> 416 InvalidPartNumber
            for missing in [1, 3, 6] {
                let mut input = head_object_input(&bucket, key, None);
                input.part_number = Some(missing);
                let err = Box::pin(head_object_gateway(
                    &usecase,
                    head_envelope(HeaderMap::new(), http::Extensions::new()),
                    input,
                ))
                .await
                .expect_err("HEAD for missing sparse part must fail");
                assert_eq!(err.code().as_str(), "InvalidPartNumber", "missing part {missing}");
                assert_eq!(err.status_code(), Some(StatusCode::RANGE_NOT_SATISFIABLE), "missing part {missing}");
            }
        });
    }
}

#[cfg(test)]
#[path = "head_response_test.rs"]
mod response_tests;
