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

//! Bucket engines on the gateway stack.
//!
//! Responsible for: projecting an engine's answer to the S3 operations engines serve (GetObject,
//! HeadObject, PutObject, DeleteObject, ListObjects and ListObjectsV2) onto the gateway's DTOs, and
//! [`BucketEngineOperation`], the RustFS dialect row `POST /{Bucket}?x-rustfs-engine-op=<op>` with
//! its handler.
//! NOT responsible for: deciding whether a bucket is engine-bound or what an engine serves
//! (`bucket_engine::dispatch`), or an operation's S3 authorization (`Served::authorize`, which runs
//! before any function here).
//! Upstream: the `Served::execute` of the routed operations and the gateway's dispatch.
//! Downstream: `crate::bucket_engine`.

use super::{access, handler_error, object_read};
use crate::app::object_usecase::{GetObjectBody, GetObjectOutputFacts, HeadObjectOutputFacts, ResponseEtag};
use crate::app::{Answered, RequestEnvelope, dto_values};
use crate::bucket_engine::BoundBucket;
use crate::bucket_engine::binding::engine_error;
use crate::bucket_engine::dispatch::{self, ObjectRead};
use crate::bucket_engine::rdma::{RDMA_BYTES_TRANSFERRED_HEADER, RDMA_REPLY_HEADER};
use crate::runtime_sources::ServerContextSlot;
use crate::storage_api::server::http::access::{authorize_bucket_request, authorize_object_request};
use bytes::Bytes;
use http::{HeaderMap, HeaderName, HeaderValue, StatusCode};
use rustfs_bucket_engine::{
    BucketFeature, CustomOperationKeyFormat, CustomOperationSpec, CustomRequest, ENGINE_OPERATION_QUERY, EngineObjectInfo,
    ListPage, ListQuery, OperationAction, OperationName,
};
use rustfs_gateway::{Handler, HandlerResult, Operation, OperationFloor, Req, Resp, ServiceBuilder, dto};
use rustfs_gateway_core::codec::{
    CodecError, EncodedResponse, MetaView, OperationCodec, RequestBody, RequestBodyMode, ResponseBody,
};
use rustfs_gateway_core::dialect::{Dialect, DialectError, DialectOverlay, DialectRoute, OverlayRow};
use rustfs_gateway_core::op::{AuthRequirement, ResourceShape};
use rustfs_gateway_core::registry::{HandlerDeadlineClass, OperationSpec};
use rustfs_gateway_core::route::{Predicate, ShadowingDecl, TargetKind};
use rustfs_gateway_core::{DerivedResourceError, NoDerived};
use rustfs_gateway_dialect_rustfs_admin::admin::floor;
use rustfs_gateway_types::{BucketName, CopySourceValue};
use rustfs_policy::policy::action::{Action, S3Action};
use rustfs_s3_types::{S3Error, S3ErrorCode, S3Result, s3_error};
use std::sync::Arc;
use time::OffsetDateTime;

const ACCEPT_RANGES_BYTES: &str = "bytes";

/// Response headers an engine may set; everything else is dropped so an
/// engine cannot override framework or security headers.
const ENGINE_RESPONSE_HEADER_PREFIX: &str = "x-rustfs-engine-";

fn etag(info: &EngineObjectInfo) -> Option<ResponseEtag> {
    (!info.etag.is_empty()).then(|| ResponseEtag {
        opaque: info.etag.clone(),
        weak: false,
    })
}

fn last_modified(info: &EngineObjectInfo) -> rustfs_gateway_types::Timestamp {
    // An engine timestamp outside the representable range is answered as the epoch.
    dto_values::timestamp(OffsetDateTime::from_unix_timestamp(info.last_modified_unix_secs).unwrap_or(OffsetDateTime::UNIX_EPOCH))
}

fn size_i64(size: u64) -> i64 {
    i64::try_from(size).unwrap_or(i64::MAX)
}

fn rdma_reply_headers(headers: &mut HeaderMap, moved: u64, partial: bool) {
    let status = if partial { "206" } else { "200" };
    headers.insert(RDMA_REPLY_HEADER, HeaderValue::from_static(status));
    headers.insert(RDMA_BYTES_TRANSFERRED_HEADER, HeaderValue::from(moved));
}

/// The S3 operations that are never routed to an engine: an engine-bound bucket refuses them
/// instead of answering from the object layer, which holds none of its data.
const UNROUTED: &[&str] = &[
    dto::AbortMultipartUpload::NAME,
    dto::CompleteMultipartUpload::NAME,
    dto::CopyObject::NAME,
    dto::CreateMultipartUpload::NAME,
    dto::DeleteObjectTagging::NAME,
    dto::DeleteObjects::NAME,
    dto::GetObjectAcl::NAME,
    dto::GetObjectAttributes::NAME,
    dto::GetObjectLegalHold::NAME,
    dto::GetObjectRetention::NAME,
    dto::GetObjectTagging::NAME,
    dto::GetPart::NAME,
    dto::GetObjectTorrent::NAME,
    dto::ListMultipartUploads::NAME,
    dto::ListObjectVersions::NAME,
    dto::ListParts::NAME,
    dto::PutObjectAcl::NAME,
    dto::PutObjectLegalHold::NAME,
    dto::PutObjectRetention::NAME,
    dto::PutObjectTagging::NAME,
    dto::RestoreObject::NAME,
    dto::SelectObjectContent::NAME,
    dto::UploadPart::NAME,
    dto::UploadPartCopy::NAME,
];

/// The bucket feature an operation configures, when an engine may refuse it.
fn configured_feature(operation: &str) -> Option<BucketFeature> {
    Some(match operation {
        dto::PutBucketLifecycleConfiguration::NAME => BucketFeature::Lifecycle,
        dto::PutBucketNotificationConfiguration::NAME => BucketFeature::Notifications,
        dto::PutBucketReplication::NAME => BucketFeature::Replication,
        dto::PutBucketVersioning::NAME => BucketFeature::Versioning,
        dto::PutObjectLockConfiguration::NAME => BucketFeature::ObjectLock,
        _ => return None,
    })
}

/// The bucket engine gate of the served sequence: refuses an operation engines are never routed,
/// and the configuration of a feature the bound engine refuses, on an engine-bound bucket. The
/// operations engines serve (and the bucket operations they leave to the object layer) pass, and
/// route themselves in their `Served::execute`.
///
/// # Errors
///
/// `NotImplemented` or `InvalidRequest` for a refused operation, and `ServiceUnavailable` when the
/// bucket's engine is unavailable on this node.
pub(super) fn admit(operation: &'static str, bucket: Option<&str>) -> S3Result<()> {
    let Some(bucket) = bucket else {
        return Ok(());
    };
    if UNROUTED.contains(&operation) {
        return dispatch::refuse_unrouted(bucket, operation);
    }
    if operation == dto::PutBucketEncryption::NAME {
        return dispatch::refuse_bucket_encryption(bucket);
    }
    match configured_feature(operation) {
        Some(feature) => dispatch::refuse_feature(bucket, feature),
        None => Ok(()),
    }
}

/// Refuses a copy whose source bucket is bound to an engine: the object layer cannot read it.
pub(super) fn refuse_engine_copy_source(source: Option<&CopySourceValue>, operation: &'static str) -> S3Result<()> {
    match source {
        Some(CopySourceValue::Bucket { bucket, .. }) => dispatch::refuse_unrouted(bucket, operation),
        _ => Ok(()),
    }
}

/// GetObject on an engine-bound bucket.
pub(super) async fn get_object(
    bound: &BoundBucket,
    envelope: &RequestEnvelope,
    input: dto::GetObjectInput,
) -> S3Result<Resp<dto::GetObject>> {
    let read = ObjectRead {
        version_id: input.version_id.as_deref(),
        part_number: input.part_number,
        range: input.range.as_ref(),
    };
    let answer = dispatch::get_object(bound, input.key.as_str(), read, envelope.headers()).await?;
    let mut answered = Answered::new(GetObjectOutputFacts {
        dto: dto::GetObjectOutput {
            content_length: Some(i64::try_from(answer.body.len()).unwrap_or(i64::MAX)),
            content_range: answer.content_range,
            last_modified: Some(last_modified(&answer.info)),
            accept_ranges: Some(ACCEPT_RANGES_BYTES.to_owned()),
            ..Default::default()
        },
        etag: etag(&answer.info),
        body: Some(GetObjectBody::Bytes(answer.body)),
    });
    if let Some(moved) = answer.rdma_bytes {
        rdma_reply_headers(&mut answered.headers, moved, answer.partial);
    }
    answered.status = answer.partial.then_some(StatusCode::PARTIAL_CONTENT);
    object_read::get_response(answered)
}

/// HeadObject on an engine-bound bucket.
pub(super) async fn head_object(
    bound: &BoundBucket,
    envelope: &RequestEnvelope,
    input: dto::HeadObjectInput,
) -> S3Result<Resp<dto::HeadObject>> {
    let read = ObjectRead {
        version_id: input.version_id.as_deref(),
        part_number: input.part_number,
        range: input.range.as_ref(),
    };
    let answer = dispatch::head_object(bound, input.key.as_str(), read, envelope.headers()).await?;
    let mut answered = Answered::new(HeadObjectOutputFacts {
        dto: dto::HeadObjectOutput {
            content_length: Some(size_i64(answer.content_length)),
            last_modified: Some(last_modified(&answer.info)),
            accept_ranges: Some(ACCEPT_RANGES_BYTES.to_owned()),
            ..Default::default()
        },
        etag: etag(&answer.info),
    });
    answered.status = answer.content_range.is_some().then_some(StatusCode::PARTIAL_CONTENT);
    answered.output.dto.content_range = answer.content_range;
    object_read::head_response(answered)
}

/// PutObject on an engine-bound bucket.
pub(super) async fn put_object(
    bound: &BoundBucket,
    envelope: &RequestEnvelope,
    input: dto::PutObjectInput,
) -> S3Result<Resp<dto::PutObject>> {
    let answer = dispatch::put_object(bound, input.key.as_str(), input.content_length, input.body, envelope.headers()).await?;
    let mut headers = HeaderMap::new();
    if let Some(moved) = answer.rdma_bytes {
        rdma_reply_headers(&mut headers, moved, false);
    }
    let output = dto::PutObjectOutput {
        e_tag: dto_values::stored_etag(&answer.info.etag),
        size: Some(size_i64(answer.info.size)),
        ..Default::default()
    };
    Ok(Resp::new(output).with_extra_headers(headers))
}

/// DeleteObject on an engine-bound bucket.
pub(super) async fn delete_object(
    bound: &BoundBucket,
    input: dto::DeleteObjectInput,
    headers: &HeaderMap,
) -> S3Result<Resp<dto::DeleteObject>> {
    crate::app::object_usecase::reject_bypass_governance_on_engine_bucket(headers)?;
    dispatch::delete_object(bound, input.key.as_str(), input.version_id.as_deref()).await?;
    Ok(Resp::new(dto::DeleteObjectOutput::default()))
}

fn list_contents(page: &ListPage) -> S3Result<Vec<dto::Object>> {
    page.objects
        .iter()
        .map(|info| {
            Ok(dto::Object {
                key: dto_values::stored_object_key(&info.key)?,
                size: size_i64(info.size),
                e_tag: (!info.etag.is_empty()).then(|| dto_values::stored_etag(&info.etag)),
                last_modified: last_modified(info),
                ..Default::default()
            })
        })
        .collect()
}

/// S3 returns `CommonPrefixes` only for a request with a delimiter.
fn list_common_prefixes(delimiter: Option<&str>, page: &ListPage) -> Vec<dto::CommonPrefix> {
    if delimiter.is_none_or(str::is_empty) {
        return Vec::new();
    }
    page.common_prefixes
        .iter()
        .map(|prefix| dto::CommonPrefix { prefix: prefix.clone() })
        .collect()
}

fn listed_count(count: usize) -> i32 {
    i32::try_from(count).unwrap_or(i32::MAX)
}

/// ListObjectsV2 on an engine-bound bucket.
pub(super) async fn list_objects_v2(bound: &BoundBucket, input: dto::ListObjectsV2Input) -> S3Result<Resp<dto::ListObjectsV2>> {
    let max_keys = dispatch::max_keys(input.max_keys);
    let query = ListQuery {
        prefix: input.prefix.as_deref().unwrap_or_default(),
        delimiter: input.delimiter.as_deref(),
        // The continuation token is the last name (key or common prefix) of the previous page.
        start_after: input
            .continuation_token
            .as_ref()
            .map(|token| token.as_str())
            .or(input.start_after.as_deref()),
        max_keys,
    };
    let page = dispatch::list_page(bound, &query).await?;
    let contents = list_contents(&page)?;
    let common_prefixes = list_common_prefixes(input.delimiter.as_deref(), &page);
    let key_count = contents.len() + page.common_prefixes.len();
    Ok(Resp::new(dto::ListObjectsV2Output {
        name: input.bucket,
        prefix: input.prefix.unwrap_or_default(),
        delimiter: input.delimiter,
        common_prefixes,
        max_keys: listed_count(max_keys),
        key_count: listed_count(key_count),
        continuation_token: input.continuation_token,
        start_after: input.start_after,
        is_truncated: page.next_start_after.is_some(),
        next_continuation_token: page.next_start_after.map(Into::into),
        contents,
        ..Default::default()
    }))
}

/// ListObjects on an engine-bound bucket.
pub(super) async fn list_objects(bound: &BoundBucket, input: dto::ListObjectsInput) -> S3Result<Resp<dto::ListObjects>> {
    let max_keys = dispatch::max_keys(input.max_keys);
    let query = ListQuery {
        prefix: input.prefix.as_deref().unwrap_or_default(),
        delimiter: input.delimiter.as_deref(),
        start_after: input.marker.as_deref(),
        max_keys,
    };
    let page = dispatch::list_page(bound, &query).await?;
    let contents = list_contents(&page)?;
    let common_prefixes = list_common_prefixes(input.delimiter.as_deref(), &page);
    Ok(Resp::new(dto::ListObjectsOutput {
        name: input.bucket,
        prefix: input.prefix.unwrap_or_default(),
        delimiter: input.delimiter,
        common_prefixes,
        marker: input.marker.unwrap_or_default(),
        max_keys: listed_count(max_keys),
        is_truncated: page.next_start_after.is_some(),
        next_marker: page.next_start_after,
        contents,
        ..Default::default()
    }))
}

/// A bucket engine's custom operation: `POST /{Bucket}?x-rustfs-engine-op=<op>`.
///
/// The row stands in front of every standard `POST` of a bucket, so a request that names an engine
/// operation never reaches DeleteObjects or a browser upload. The gateway verifies a SigV4 header
/// signature (the operation is never anonymous and never presigned) and buffers the body; the
/// handler then authorizes the S3 action the engine declared for the operation, so an engine
/// operation is never weaker than the object operation it stands for, and bounds the body by the
/// operation's declared limit before the engine sees it.
pub(crate) struct BucketEngineOperation;

/// What [`BucketEngineOperation`] decodes: the bucket, the operation the query names and the body.
#[derive(Debug)]
pub(crate) struct EngineOperationInput {
    bucket: BucketName,
    operation: String,
    body: Bytes,
}

const EVIDENCE: &str = "https://github.com/rustfs/rustfs/blob/main/docs/architecture/bucket-engines.md";

impl BucketEngineOperation {
    const PRECEDENCE: u16 = 77;
    /// The gateway's early gate asks nothing for this row (`gateway_authorizer` leaves it to the
    /// handler): the action is the one the engine declares for the named operation.
    const AUTH: AuthRequirement = AuthRequirement::new("s3:GetObject", ResourceShape::Bucket);
    const ROUTE: DialectRoute = DialectRoute {
        precedence: Self::PRECEDENCE,
        path_shape: "/{Bucket}",
        selector: &[
            Predicate::Method(http::Method::POST),
            Predicate::Target(TargetKind::Bucket),
            Predicate::QueryPresent(ENGINE_OPERATION_QUERY),
        ],
        shadows: &[
            Self::shadows("CreateBucketMetadataConfiguration"),
            Self::shadows("CreateBucketMetadataTableConfiguration"),
            Self::shadows("DeleteObjects"),
            Self::shadows("PostObject"),
        ],
    };
    const OVERLAY: OverlayRow = OverlayRow {
        name: Self::NAME,
        precedence: Self::PRECEDENCE,
        selector: "Method(POST) ∧ Target(Bucket) ∧ QueryPresent(\"x-rustfs-engine-op\")",
        action: "s3:GetObject",
        resource: ResourceShape::Bucket,
        success_status: 200,
        anonymous: false,
        evidence: &[EVIDENCE],
    };

    const fn shadows(shadowed: &'static str) -> ShadowingDecl {
        ShadowingDecl {
            winner: Self::NAME,
            shadowed,
            reason: "A bucket POST that names an engine operation selects it ahead of every standard bucket POST.",
            evidence: &[EVIDENCE],
        }
    }
}

impl Operation for BucketEngineOperation {
    const NAME: &'static str = "rustfs:BucketEngineOperation";

    type Input = EngineOperationInput;
    type Output = Bytes;
    type DerivedResources = NoDerived;

    fn derive_resources(_input: &Self::Input) -> Result<Self::DerivedResources, DerivedResourceError> {
        Ok(NoDerived)
    }

    fn seal_derived_input(_input: &mut Self::Input) {}

    fn spec() -> &'static OperationSpec {
        static SPEC: OperationSpec = OperationSpec::builder(BucketEngineOperation::NAME, 200, None)
            .handler_deadline_class(HandlerDeadlineClass::Standard)
            .auth(BucketEngineOperation::AUTH)
            .build();
        &SPEC
    }

    fn floor() -> &'static OperationFloor {
        static FLOOR: OperationFloor = floor(BucketEngineOperation::NAME);
        &FLOOR
    }
}

impl OperationCodec for BucketEngineOperation {
    const REQUEST_BODY: RequestBodyMode = RequestBodyMode::Full;

    fn decode(request: &MetaView<'_>, body: RequestBody) -> Result<Self::Input, CodecError> {
        let bucket = request
            .bucket()
            .cloned()
            .ok_or_else(|| CodecError::invalid_request("engine operations need a bucket"))?;
        let operation = request
            .query(ENGINE_OPERATION_QUERY)?
            .ok_or_else(|| CodecError::invalid_request("engine operations need an operation name"))?
            .into_owned();
        Ok(EngineOperationInput {
            bucket,
            operation,
            body: body.into_buffered()?,
        })
    }

    fn encode(output: Self::Output, _request: &MetaView<'_>, status: u16) -> Result<EncodedResponse, CodecError> {
        let mut encoded = EncodedResponse::of(status);
        if !output.is_empty() {
            encoded.body = ResponseBody::Complete(output.into());
        }
        Ok(encoded)
    }
}

/// Parses the client-supplied operation name.
fn parse_operation(operation: &str) -> S3Result<OperationName> {
    OperationName::new(operation).map_err(|err| s3_error!(InvalidArgument, "invalid {}: {}", ENGINE_OPERATION_QUERY, err))
}

/// Resolves the bucket's engine and the declared operation.
fn resolve_operation(bucket: &str, operation: &OperationName) -> S3Result<(Arc<BoundBucket>, CustomOperationSpec)> {
    let bound = dispatch::bound_bucket(bucket)
        .map_err(|_| S3Error::with_message(S3ErrorCode::ServiceUnavailable, "the bucket engine is unavailable on this node"))?;
    let bound = bound.ok_or_else(|| {
        S3Error::with_message(S3ErrorCode::NotImplemented, "engine operations need a bucket bound to an engine")
    })?;
    let spec = bound
        .engine
        .descriptor()
        .capabilities
        .custom_operation(operation)
        .cloned()
        .ok_or_else(|| S3Error::with_message(S3ErrorCode::NotImplemented, "the bucket engine does not declare this operation"))?;
    Ok((bound, spec))
}

fn resolve(bucket: &str, operation: &str) -> S3Result<(Arc<BoundBucket>, CustomOperationSpec)> {
    let operation = parse_operation(operation)?;
    resolve_operation(bucket, &operation)
}

/// Masks engine-resolution failures for callers without bucket access so they
/// receive the same `AccessDenied` as an unauthorized declared operation and
/// cannot probe whether a bucket is engine-bound or which operations it has.
fn mask_resolution_error(
    is_owner: bool,
    result: S3Result<(Arc<BoundBucket>, CustomOperationSpec)>,
) -> S3Result<(Arc<BoundBucket>, CustomOperationSpec)> {
    match result {
        Ok(resolved) => Ok(resolved),
        Err(_) if !is_owner => Err(S3Error::with_message(S3ErrorCode::AccessDenied, "Access Denied")),
        Err(error) => Err(error),
    }
}

fn operation_action(action: OperationAction) -> Action {
    Action::S3Action(match action {
        OperationAction::GetObject => S3Action::GetObjectAction,
        OperationAction::PutObject => S3Action::PutObjectAction,
        OperationAction::DeleteObject => S3Action::DeleteObjectAction,
        OperationAction::ListBucket => S3Action::ListBucketAction,
    })
}

const MAX_ENGINE_OBJECT_KEY_BYTES: usize = 1024;
const MAX_ENGINE_CUSTOM_OPERATION_KEYS: usize = 4096;

#[derive(serde::Deserialize)]
struct JsonKeysBody {
    keys: Vec<String>,
}

#[derive(serde::Deserialize)]
struct HeaderItemsBody {
    items: Vec<HeaderItemKey>,
}

#[derive(serde::Deserialize)]
struct HeaderItemKey {
    key: String,
}

fn validate_operation_key(key: &str) -> S3Result<()> {
    crate::app::storage_api::object_usecase::validate_object_key(key, BucketEngineOperation::NAME)?;
    if key.starts_with('/') || key.len() > MAX_ENGINE_OBJECT_KEY_BYTES {
        return Err(s3_error!(InvalidArgument, "Invalid object key"));
    }
    Ok(())
}

/// Extracts and validates the object keys a custom operation acts on, so each
/// one can be authorized against its own object ARN.
fn operation_keys(format: CustomOperationKeyFormat, body: &Bytes) -> S3Result<Vec<String>> {
    let invalid = |what: &str| s3_error!(InvalidArgument, "malformed engine operation request: {what}");
    let keys = match format {
        CustomOperationKeyFormat::Bucket => return Ok(Vec::new()),
        CustomOperationKeyFormat::JsonKeys => serde_json::from_slice::<JsonKeysBody>(body)
            .map(|request| request.keys)
            .map_err(|_| invalid("expected a JSON object with a string keys array"))?,
        CustomOperationKeyFormat::HeaderItemKeys => {
            let Some(header_len) = body.get(..4).and_then(|bytes| bytes.try_into().ok()).map(u32::from_le_bytes) else {
                return Err(invalid("missing header length"));
            };
            let header_len = usize::try_from(header_len).map_err(|_| invalid("header length"))?;
            let header_end = 4usize.checked_add(header_len).ok_or_else(|| invalid("header length"))?;
            let header = body.get(4..header_end).ok_or_else(|| invalid("header length"))?;
            serde_json::from_slice::<HeaderItemsBody>(header)
                .map(|header| header.items.into_iter().map(|item| item.key).collect())
                .map_err(|_| invalid("expected a JSON header with an items array of keyed entries"))?
        }
    };
    if keys.len() > MAX_ENGINE_CUSTOM_OPERATION_KEYS {
        return Err(s3_error!(
            InvalidArgument,
            "engine operation exceeds maximum of {} keys",
            MAX_ENGINE_CUSTOM_OPERATION_KEYS
        ));
    }
    for key in &keys {
        validate_operation_key(key)?;
    }
    Ok(keys)
}

struct AuthorizedOperation {
    bound: Arc<BoundBucket>,
    spec: CustomOperationSpec,
}

impl std::fmt::Debug for AuthorizedOperation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AuthorizedOperation")
            .field("bucket", &self.bound.context.bucket)
            .field("spec", &self.spec)
            .finish()
    }
}

async fn authorize_operation(envelope: &mut RequestEnvelope, input: &EngineOperationInput) -> S3Result<AuthorizedOperation> {
    let operation = parse_operation(&input.operation)?;
    let is_owner = envelope.req_info().is_some_and(|info| info.is_owner);
    let (bound, spec) = mask_resolution_error(is_owner, resolve_operation(input.bucket.as_str(), &operation))?;
    let action = operation_action(spec.action);
    if u64::try_from(input.body.len()).unwrap_or(u64::MAX) > spec.max_request_bytes {
        return Err(s3_error!(
            EntityTooLarge,
            "engine operation body exceeds {} bytes",
            spec.max_request_bytes
        ));
    }
    if spec.key_format == CustomOperationKeyFormat::Bucket {
        authorize_bucket_request(envelope, input.bucket.as_str(), action).await?;
        return Ok(AuthorizedOperation { bound, spec });
    }
    let keys = operation_keys(spec.key_format, &input.body)?;
    if keys.is_empty() {
        // An empty key list still asks for the object action, so it needs
        // permission covering every key rather than only the bucket.
        authorize_object_request(envelope, input.bucket.as_str(), "*", None, action).await?;
        return Ok(AuthorizedOperation { bound, spec });
    }
    let mut authorized = std::collections::HashSet::with_capacity(keys.len());
    for key in &keys {
        if !authorized.insert(key.as_str()) {
            continue;
        }
        authorize_object_request(envelope, input.bucket.as_str(), key, None, action).await?;
    }
    Ok(AuthorizedOperation { bound, spec })
}

/// The Console can only ask the native key-authorized prefix query on
/// the generation selected by its KV overview.
#[cfg(feature = "bucket-engines")]
pub(crate) async fn console_prefix_query(
    envelope: &mut RequestEnvelope,
    bucket: BucketName,
    body: Bytes,
    expected: &Arc<BoundBucket>,
) -> S3Result<Bytes> {
    let input = EngineOperationInput {
        bucket,
        operation: "prefix-query".into(),
        body,
    };
    let authorized = authorize_operation(envelope, &input).await?;
    if !Arc::ptr_eq(expected, &authorized.bound) {
        return Err(s3_error!(PreconditionFailed));
    }
    call_operation_with_resolved(input, envelope.headers(), authorized)
        .await?
        .into_output()
        .ok_or_else(|| s3_error!(InternalError))
}

async fn call_operation_with_resolved(
    input: EngineOperationInput,
    headers: &HeaderMap,
    authorized: AuthorizedOperation,
) -> S3Result<Resp<BucketEngineOperation>> {
    // Re-check that the live bucket binding and declared operation spec still
    // match the exact pair authorized in `authorize_operation`.
    let (bound, spec) = resolve(input.bucket.as_str(), &input.operation)?;
    if !Arc::ptr_eq(&bound, &authorized.bound) || spec != authorized.spec {
        return Err(S3Error::with_message(
            S3ErrorCode::ServiceUnavailable,
            "the bucket engine binding changed during the request",
        ));
    }
    if spec.action == OperationAction::PutObject {
        dispatch::refuse_encrypted_write(&bound, headers).await?;
    }
    if u64::try_from(input.body.len()).unwrap_or(u64::MAX) > spec.max_request_bytes {
        return Err(s3_error!(
            EntityTooLarge,
            "engine operation body exceeds {} bytes",
            spec.max_request_bytes
        ));
    }
    let request = CustomRequest {
        operation: spec.name.clone(),
        body: input.body,
        rdma: None,
    };
    let response = bound
        .engine
        .custom_operation(&bound.context, request)
        .await
        .map_err(engine_error)?;

    let mut headers = HeaderMap::new();
    for (name, value) in response.headers {
        let Ok(name) = HeaderName::try_from(name.to_ascii_lowercase()) else {
            continue;
        };
        if !name.as_str().starts_with(ENGINE_RESPONSE_HEADER_PREFIX) {
            continue;
        }
        if let Ok(value) = HeaderValue::try_from(value) {
            headers.insert(name, value);
        }
    }
    Ok(Resp::new(response.body).with_extra_headers(headers))
}

#[cfg(test)]
async fn call_operation(input: EngineOperationInput, headers: &HeaderMap) -> S3Result<Resp<BucketEngineOperation>> {
    let (bound, spec) = resolve(input.bucket.as_str(), &input.operation)?;
    call_operation_with_resolved(input, headers, AuthorizedOperation { bound, spec }).await
}

struct EngineOperations {
    server_ctx: Arc<ServerContextSlot>,
}

impl Handler<BucketEngineOperation> for EngineOperations {
    /// The access phase every gateway operation runs, then the engine-declared action, the
    /// deferred SSE refusal, and the engine.
    async fn call(&self, request: Req<BucketEngineOperation>) -> HandlerResult<BucketEngineOperation> {
        let mut envelope = access::admit(&self.server_ctx, request.context())
            .await
            .map_err(handler_error)?;
        let authorized = authorize_operation(&mut envelope, request.input()).await;
        let deferred = request.sse().deferred_refusal().map(|refusal| refusal.error().clone());
        let headers = envelope.headers().clone();
        let authorized = authorized.map_err(handler_error)?;
        if let Some(refusal) = deferred {
            return Err(refusal);
        }
        call_operation_with_resolved(request.into_input(), &headers, authorized)
            .await
            .map_err(handler_error)
    }
}

/// The operation, as the gateway names it.
pub(crate) const NAMES: [&str; 1] = [BucketEngineOperation::NAME];

/// Registers the engine operation's handler on `builder`.
pub(crate) fn register(builder: ServiceBuilder, server_ctx: &Arc<ServerContextSlot>) -> ServiceBuilder {
    builder.register::<BucketEngineOperation, _>(Arc::new(EngineOperations {
        server_ctx: Arc::clone(server_ctx),
    }))
}

/// The dialect carrying the engine operation's row.
///
/// # Errors
///
/// What the gateway refuses in the record or the declaration.
pub(crate) fn dialect() -> Result<Dialect, Vec<DialectError>> {
    static OVERLAY: DialectOverlay = DialectOverlay {
        name: "rustfs-bucket-engine-operations",
        vendor: "rustfs",
        operations: &[BucketEngineOperation::OVERLAY],
        claims: &[],
    };

    Dialect::assemble(&OVERLAY)
        .declare::<BucketEngineOperation>(BucketEngineOperation::ROUTE)
        .build()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::app::RequestHead;
    use crate::bucket_engine::EngineRegistry;
    use crate::bucket_engine::dispatch::test_support::{memory_bucket, put};
    use crate::bucket_engine::memory::{MemoryEngine, PREFIX_QUERY_OPERATION, PrefixQueryResponse};
    use crate::runtime_sources::ServerContextSlot;
    use crate::storage_api::server::http::access::test_support::{
        BucketOperations as _, MakeBucketOptions, ReqInfo, get_bucket_metadata, set_bucket_metadata,
    };
    use rustfs_bucket_engine::{
        BucketContext, BucketEngineBinding, CustomResponse, EngineCapabilities, EngineDescriptor, EngineError, EngineName,
        EngineResult, ObjectWriteMeta,
    };
    use rustfs_gateway::Answer;

    /// Binds `bucket` to the memory engine in the process-wide registry the
    /// operation resolves through; each test uses its own bucket name.
    async fn bind_memory_bucket(bucket: &str) -> Arc<BoundBucket> {
        let registry = EngineRegistry::global();
        let _ = registry.register_engine(Arc::new(MemoryEngine::new()));
        if let Some(task) = registry.publish(bucket, Some((br#"{"engine":"memory","config_version":1}"#, 7))) {
            task.await.expect("reconcile task");
        }
        dispatch::bound_bucket(bucket).expect("route").expect("bound bucket")
    }

    fn code<T>(result: S3Result<T>) -> S3ErrorCode {
        result.err().expect("expected an error").code().clone()
    }

    fn bucket_name(name: &str) -> BucketName {
        dto_values::stored_bucket_name(name).expect("bucket name")
    }

    fn settled<O: OperationCodec>(response: Resp<O>) -> (O::Output, u16, HeaderMap) {
        let (answer, status, headers) = response.into_parts();
        let Answer::Settled(output) = answer else {
            panic!("an engine answer settles before the body is handed over");
        };
        (output, status, headers)
    }

    #[test]
    fn the_dialect_assembles_with_the_declared_row() {
        dialect().expect("the engine operation dialect assembles");
        assert_eq!(NAMES, ["rustfs:BucketEngineOperation"]);
    }

    #[tokio::test]
    async fn resolution_needs_a_bound_bucket_and_a_declared_operation() {
        bind_memory_bucket("gateway-resolve").await;

        let (_, spec) = resolve("gateway-resolve", PREFIX_QUERY_OPERATION).expect("declared operation");
        assert_eq!(spec.action, OperationAction::GetObject);
        assert_eq!(operation_action(spec.action), Action::S3Action(S3Action::GetObjectAction));

        let unknown = resolve("gateway-resolve", "batch-read").err().expect("undeclared operation");
        assert_eq!(unknown.code(), &S3ErrorCode::NotImplemented);
        assert!(
            !unknown.to_string().contains("memory") && !unknown.to_string().contains("batch-read"),
            "resolution error must not echo engine or operation names: {unknown}"
        );
        assert_eq!(code(resolve("gateway-resolve", "Bad Name")), S3ErrorCode::InvalidArgument);
        assert_eq!(code(resolve("gateway-unbound", PREFIX_QUERY_OPERATION)), S3ErrorCode::NotImplemented);
    }

    #[tokio::test]
    async fn non_owner_resolution_failures_are_masked_as_access_denied() {
        bind_memory_bucket("gateway-mask-bound").await;

        let unbound = resolve("gateway-mask-unbound", PREFIX_QUERY_OPERATION);
        assert_eq!(code(mask_resolution_error(false, unbound)), S3ErrorCode::AccessDenied);

        let declared = resolve("gateway-mask-bound", PREFIX_QUERY_OPERATION).expect("bound declared operation");
        assert!(mask_resolution_error(false, Ok(declared)).is_ok());

        let undeclared = resolve("gateway-mask-bound", "batch-read");
        assert_eq!(code(mask_resolution_error(false, undeclared)), S3ErrorCode::AccessDenied);

        let owner_unbound = resolve("gateway-mask-unbound", PREFIX_QUERY_OPERATION);
        assert_eq!(code(mask_resolution_error(true, owner_unbound)), S3ErrorCode::NotImplemented);
    }

    fn operation(bucket: &str, body: &'static str) -> EngineOperationInput {
        EngineOperationInput {
            bucket: bucket_name(bucket),
            operation: PREFIX_QUERY_OPERATION.to_owned(),
            body: Bytes::from_static(body.as_bytes()),
        }
    }

    #[test]
    fn operation_keys_extracts_each_declared_request_format_and_rejects_unsafe_keys() {
        assert_eq!(
            operation_keys(CustomOperationKeyFormat::Bucket, &Bytes::from_static(b"anything")).expect("bucket format"),
            Vec::<String>::new()
        );
        assert_eq!(
            operation_keys(CustomOperationKeyFormat::JsonKeys, &Bytes::from_static(br#"{"keys":["a","b"],"view":3}"#))
                .expect("json keys"),
            vec!["a".to_owned(), "b".to_owned()]
        );
        assert_eq!(
            code(operation_keys(
                CustomOperationKeyFormat::JsonKeys,
                &Bytes::from_static(br#"{"keys":"a"}"#)
            )),
            S3ErrorCode::InvalidArgument
        );
        assert_eq!(
            code(operation_keys(CustomOperationKeyFormat::JsonKeys, &Bytes::from_static(br#"{"view":1}"#))),
            S3ErrorCode::InvalidArgument
        );

        let header = br#"{"items":[{"key":"a","size":1},{"key":"secret/b","size":0}],"view":2}"#;
        let mut body = Vec::from((header.len() as u32).to_le_bytes());
        body.extend_from_slice(header);
        body.extend_from_slice(b"value");
        assert_eq!(
            operation_keys(CustomOperationKeyFormat::HeaderItemKeys, &Bytes::from(body)).expect("header item keys"),
            vec!["a".to_owned(), "secret/b".to_owned()]
        );

        for malformed in [
            Vec::new(),
            b"\x01\x00".to_vec(),
            u32::MAX.to_le_bytes().to_vec(),
            [1u32.to_le_bytes().as_slice(), b"x"].concat(),
            [6u32.to_le_bytes().as_slice(), b"notjsn"].concat(),
            [17u32.to_le_bytes().as_slice(), b"{\"items\":\"bad\"}"].concat(),
        ] {
            assert_eq!(
                code(operation_keys(CustomOperationKeyFormat::HeaderItemKeys, &Bytes::from(malformed))),
                S3ErrorCode::InvalidArgument
            );
        }

        let overlong = "k".repeat(MAX_ENGINE_OBJECT_KEY_BYTES + 1);
        for unsafe_key in [
            "",
            "/",
            "/secret/page",
            "secret//page",
            ".",
            "..",
            "secret/../public",
            "../other-bucket/public",
            "secret\\..\\public",
            "a\0b",
            "a\nb",
            "a\rb",
            "__XLDIR__",
            "dir/__XLDIR__/file",
            overlong.as_str(),
        ] {
            let json_body = Bytes::from(serde_json::to_vec(&serde_json::json!({"keys": ["ok", unsafe_key]})).expect("json"));
            assert_eq!(
                code(operation_keys(CustomOperationKeyFormat::JsonKeys, &json_body)),
                S3ErrorCode::InvalidArgument,
                "JsonKeys must reject unsafe key {unsafe_key:?}"
            );
            assert_eq!(
                code(operation_keys(
                    CustomOperationKeyFormat::HeaderItemKeys,
                    &header_item_body(&[("ok", 1), (unsafe_key, 1)])
                )),
                S3ErrorCode::InvalidArgument,
                "HeaderItemKeys must reject unsafe key {unsafe_key:?}"
            );
        }

        let too_many_keys: Vec<String> = (0..=MAX_ENGINE_CUSTOM_OPERATION_KEYS).map(|i| format!("k{i}")).collect();
        let too_many_json = Bytes::from(serde_json::to_vec(&serde_json::json!({"keys": too_many_keys})).expect("json"));
        assert_eq!(
            code(operation_keys(CustomOperationKeyFormat::JsonKeys, &too_many_json)),
            S3ErrorCode::InvalidArgument
        );
        let too_many_items: Vec<(&str, usize)> = too_many_keys.iter().map(|k| (k.as_str(), 0usize)).collect();
        assert_eq!(
            code(operation_keys(
                CustomOperationKeyFormat::HeaderItemKeys,
                &header_item_body(&too_many_items)
            )),
            S3ErrorCode::InvalidArgument
        );
    }

    struct KeyPutEngine {
        descriptor: EngineDescriptor,
    }

    impl KeyPutEngine {
        fn new() -> Self {
            Self {
                descriptor: EngineDescriptor {
                    name: EngineName::new("auth-test").expect("static engine name is valid"),
                    version: "1".to_owned(),
                    config_version: 1,
                    capabilities: EngineCapabilities {
                        custom_operations: vec![CustomOperationSpec {
                            name: OperationName::new("batch-write").expect("static operation name is valid"),
                            action: OperationAction::PutObject,
                            max_request_bytes: 256,
                            key_format: CustomOperationKeyFormat::HeaderItemKeys,
                        }],
                        ..Default::default()
                    },
                },
            }
        }
    }

    #[async_trait::async_trait]
    impl rustfs_bucket_engine::BucketEngine for KeyPutEngine {
        fn descriptor(&self) -> &EngineDescriptor {
            &self.descriptor
        }

        fn validate_config(&self, _binding: &BucketEngineBinding) -> EngineResult<()> {
            Ok(())
        }

        async fn bind(&self, _bucket: &BucketContext) -> EngineResult<()> {
            Ok(())
        }

        async fn attach(&self, _bucket: &BucketContext) -> EngineResult<()> {
            Ok(())
        }

        async fn reconfigure(&self, _bucket: &BucketContext, _previous: &BucketEngineBinding) -> EngineResult<()> {
            Ok(())
        }

        async fn holds_data(&self, _bucket: &BucketContext) -> EngineResult<bool> {
            Ok(false)
        }

        async fn purge(&self, _bucket: &BucketContext) -> EngineResult<()> {
            Ok(())
        }

        async fn custom_operation(&self, _bucket: &BucketContext, _request: CustomRequest) -> EngineResult<CustomResponse> {
            Err(EngineError::UnknownOperation {
                engine: self.descriptor.name.clone(),
                operation: OperationName::new("batch-write").expect("static operation name is valid"),
            })
        }
    }

    fn anonymous_envelope(server: &Arc<ServerContextSlot>, headers: HeaderMap) -> RequestEnvelope {
        let mut extensions = http::Extensions::new();
        extensions.insert(Arc::clone(server));
        extensions.insert(ReqInfo::default());
        RequestEnvelope::from_parts(
            RequestHead {
                method: http::Method::POST,
                uri: "/engine?x-rustfs-engine-op=prefix-query".parse().expect("valid URI"),
                headers,
                credentials: None,
                region: None,
                service: None,
            },
            extensions,
        )
    }

    fn header_item_body(items: &[(&str, usize)]) -> Bytes {
        let header = serde_json::json!({
            "items": items
                .iter()
                .map(|(key, size)| serde_json::json!({"key": key, "size": size}))
                .collect::<Vec<_>>()
        });
        let header = serde_json::to_vec(&header).expect("header serializes");
        let mut body = Vec::from((header.len() as u32).to_le_bytes());
        body.extend_from_slice(&header);
        body.resize(body.len() + items.iter().map(|(_, size)| *size).sum::<usize>(), b'x');
        Bytes::from(body)
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn ghsa_mrjp_bucket_allow_does_not_bypass_object_deny_for_engine_operation_keys() {
        let store = crate::app::gating_test_env::shared_gating_ecstore().await;
        let server = ServerContextSlot::new();
        assert!(server.install(crate::app::gating_test_env::shared_gating_ambient().await));
        let make_bucket = |prefix: &'static str| {
            let store = Arc::clone(&store);
            async move {
                let bucket = format!("gateway-engine-auth-{prefix}-{}", uuid::Uuid::new_v4().simple());
                store
                    .make_bucket(&bucket, &MakeBucketOptions::default())
                    .await
                    .expect("create bucket");
                let policy = serde_json::json!({
                    "Version": "2012-10-17",
                    "Statement": [
                        {
                            "Effect": "Allow",
                            "Principal": {"AWS": "*"},
                            "Action": ["s3:GetObject", "s3:PutObject"],
                            "Resource": format!("arn:aws:s3:::{bucket}/*"),
                        },
                        {
                            "Effect": "Deny",
                            "Principal": {"AWS": "*"},
                            "Action": ["s3:GetObject", "s3:PutObject"],
                            "Resource": format!("arn:aws:s3:::{bucket}/secret/*"),
                        },
                        {
                            "Effect": "Deny",
                            "Principal": {"AWS": "*"},
                            "Action": ["s3:PutObject"],
                            "Resource": format!("arn:aws:s3:::{bucket}/tagged/*"),
                            "Condition": {
                                "StringNotEquals": {
                                    "s3:RequestObjectTag/env": "prod",
                                },
                            },
                        },
                    ],
                });
                let mut metadata = (*get_bucket_metadata(&bucket).await.expect("bucket metadata")).clone();
                let policy_json = serde_json::to_vec(&policy).expect("policy json");
                metadata.policy_config = Some(serde_json::from_slice(&policy_json).expect("policy config"));
                metadata.policy_config_json = policy_json;
                set_bucket_metadata(bucket.clone(), metadata)
                    .await
                    .expect("store bucket policy");
                bucket
            }
        };

        let query_bucket = make_bucket("query").await;
        let _ = bind_memory_bucket(&query_bucket).await;
        let query = |keys: &[&str]| EngineOperationInput {
            bucket: bucket_name(&query_bucket),
            operation: PREFIX_QUERY_OPERATION.to_owned(),
            body: Bytes::from(serde_json::to_vec(&serde_json::json!({"keys": keys})).expect("query serializes")),
        };

        let mut envelope = anonymous_envelope(&server, HeaderMap::new());
        authorize_operation(&mut envelope, &query(&["page", "page"]))
            .await
            .expect("allowed duplicate bucket keys pass");

        let mut envelope = anonymous_envelope(&server, HeaderMap::new());
        authorize_operation(&mut envelope, &query(&[]))
            .await
            .expect("empty key batch passes under bucket-wide object allow");

        let mut envelope = anonymous_envelope(&server, HeaderMap::new());
        let error = authorize_operation(&mut envelope, &query(&["page", "secret/page"]))
            .await
            .expect_err("denied object key in the same batch must refuse the request");
        assert_eq!(error.code(), &S3ErrorCode::AccessDenied);

        let mut envelope = anonymous_envelope(&server, HeaderMap::new());
        let error = authorize_operation(&mut envelope, &query(&["secret/page"]))
            .await
            .expect_err("denied object key must refuse the request");
        assert_eq!(error.code(), &S3ErrorCode::AccessDenied);

        for unsafe_key in ["", "/", "secret/../page", "../other/page", "a\0b"] {
            let mut envelope = anonymous_envelope(&server, HeaderMap::new());
            let error = authorize_operation(&mut envelope, &query(&[unsafe_key]))
                .await
                .expect_err("unsafe key must fail closed before authorization grants access");
            assert_eq!(error.code(), &S3ErrorCode::InvalidArgument, "unsafe key {unsafe_key:?}");
        }

        let write_bucket = make_bucket("write").await;
        let registry = EngineRegistry::global();
        let _ = registry.register_engine(Arc::new(KeyPutEngine::new()));
        if let Some(task) = registry.publish(&write_bucket, Some((br#"{"engine":"auth-test","config_version":1}"#, 77))) {
            task.await.expect("reconcile task");
        }
        let write = |items: &[(&str, usize)]| EngineOperationInput {
            bucket: bucket_name(&write_bucket),
            operation: "batch-write".to_owned(),
            body: header_item_body(items),
        };
        let mut envelope = anonymous_envelope(&server, HeaderMap::new());
        authorize_operation(&mut envelope, &write(&[("page", 4), ("page", 4)]))
            .await
            .expect("allowed write key passes");

        let mut envelope = anonymous_envelope(&server, HeaderMap::new());
        let error = authorize_operation(&mut envelope, &write(&[("page", 4), ("secret/page", 4)]))
            .await
            .expect_err("denied write key in the same batch must refuse the request");
        assert_eq!(error.code(), &S3ErrorCode::AccessDenied);

        let mut envelope = anonymous_envelope(&server, HeaderMap::new());
        let error = authorize_operation(&mut envelope, &write(&[("tagged/page", 4)]))
            .await
            .expect_err("object-scoped PutObject condition must refuse untagged write");
        assert_eq!(error.code(), &S3ErrorCode::AccessDenied);

        let mut tagged_headers = HeaderMap::new();
        tagged_headers.insert("x-amz-tagging", HeaderValue::from_static("env=prod"));
        let mut envelope = anonymous_envelope(&server, tagged_headers);
        authorize_operation(&mut envelope, &write(&[("tagged/page", 4)]))
            .await
            .expect("matching object-scoped PutObject condition passes");

        // Body size cap must be enforced before parsing malformed header bytes.
        let oversized = EngineOperationInput {
            bucket: bucket_name(&write_bucket),
            operation: "batch-write".to_owned(),
            body: Bytes::from(vec![b'{'; 257]),
        };
        let mut envelope = anonymous_envelope(&server, HeaderMap::new());
        let error = authorize_operation(&mut envelope, &oversized)
            .await
            .expect_err("oversized body must be rejected before header parsing");
        assert_eq!(error.code(), &S3ErrorCode::EntityTooLarge);
    }

    #[tokio::test]
    async fn prefix_query_runs_through_the_engine_with_filtered_headers() {
        let bound = bind_memory_bucket("gateway-call").await;
        for key in ["p1", "p2"] {
            bound
                .engine
                .put_object(&bound.context, key, Bytes::from_static(b"page"), ObjectWriteMeta::default())
                .await
                .expect("put");
        }

        let response = call_operation(operation("gateway-call", r#"{"keys":["p1","p2","p3","p1"]}"#), &HeaderMap::new())
            .await
            .expect("prefix query");
        let (body, status, headers) = settled(response);
        assert_eq!(status, 200);
        assert_eq!(headers.get("x-rustfs-engine-hits").and_then(|value| value.to_str().ok()), Some("2"));
        let parsed: PrefixQueryResponse = serde_json::from_slice(&body).expect("json");
        assert_eq!(parsed, PrefixQueryResponse { hits: 2, bytes: 8 });

        assert_eq!(
            code(call_operation(operation("gateway-call", r#"{"keys":"p1"}"#), &HeaderMap::new()).await),
            S3ErrorCode::InvalidArgument
        );

        let (stale_bound, stale_spec) = resolve("gateway-call", PREFIX_QUERY_OPERATION).expect("resolved");
        if let Some(task) =
            EngineRegistry::global().publish("gateway-call", Some((br#"{"engine":"memory","config_version":1}"#, 8)))
        {
            task.await.expect("reconcile rebind");
        }
        assert_eq!(
            code(
                call_operation_with_resolved(
                    operation("gateway-call", r#"{"keys":["p1"]}"#),
                    &HeaderMap::new(),
                    AuthorizedOperation {
                        bound: stale_bound,
                        spec: stale_spec,
                    }
                )
                .await
            ),
            S3ErrorCode::ServiceUnavailable,
            "binding replacement between authorization and dispatch must fail closed"
        );
    }

    #[tokio::test]
    async fn delete_object_rejects_bypass_governance_header_on_engine_bucket() {
        let bound = bind_memory_bucket("gateway-delete-bypass").await;
        put(&bound, "page", b"engine page").await;
        let input = || dto::DeleteObjectInput {
            bucket: bucket_name("gateway-delete-bypass"),
            key: dto_values::stored_object_key("page").expect("key"),
            ..Default::default()
        };

        let mut bypass_headers = HeaderMap::new();
        bypass_headers.insert(rustfs_utils::http::AMZ_OBJECT_LOCK_BYPASS_GOVERNANCE, HeaderValue::from_static("true"));
        let error = delete_object(&bound, input(), &bypass_headers)
            .await
            .expect_err("bypass governance header must be rejected on an engine-bound bucket");
        assert_eq!(error.code(), &S3ErrorCode::InvalidArgument);
        assert!(
            dispatch::head_object(&bound, "page", ObjectRead::default(), &HeaderMap::new())
                .await
                .is_ok(),
            "rejected engine delete must leave the object in place"
        );

        let mut empty_headers = HeaderMap::new();
        empty_headers.insert(rustfs_utils::http::AMZ_OBJECT_LOCK_BYPASS_GOVERNANCE, HeaderValue::from_static(""));
        delete_object(&bound, input(), &empty_headers)
            .await
            .expect("a lone empty bypass header is absent and does not block the delete");
        assert!(
            dispatch::head_object(&bound, "page", ObjectRead::default(), &HeaderMap::new())
                .await
                .is_err(),
            "empty bypass header delete must remove the object"
        );
    }

    #[tokio::test]
    async fn object_answers_are_projected_onto_the_gateway_dtos() {
        let bound = memory_bucket().await;
        put(&bound, "page", b"0123456789").await;
        let head = RequestEnvelope::from_parts(
            crate::app::RequestHead {
                method: http::Method::GET,
                uri: "/kv/page".parse().expect("valid URI"),
                headers: HeaderMap::new(),
                credentials: None,
                region: None,
                service: None,
            },
            http::Extensions::new(),
        );

        let ranged = dto::GetObjectInput {
            bucket: bucket_name("engine-kv"),
            key: dto_values::stored_object_key("page").expect("key"),
            range: Some(rustfs_gateway_types::RangeSpec::new("bytes=2-4")),
            ..Default::default()
        };
        let (output, status, headers) = settled(get_object(&bound, &head, ranged).await.expect("ranged get"));
        assert_eq!(status, 206);
        assert_eq!(output.content_length, Some(3));
        assert_eq!(output.content_range.as_deref(), Some("bytes 2-4/10"));
        assert!(headers.contains_key(http::header::ETAG));

        let whole = dto::HeadObjectInput {
            bucket: bucket_name("engine-kv"),
            key: dto_values::stored_object_key("page").expect("key"),
            ..Default::default()
        };
        let (output, status, _) = settled(head_object(&bound, &head, whole).await.expect("head"));
        assert_eq!((status, output.content_length), (200, Some(10)));
    }

    #[tokio::test]
    async fn listings_page_with_common_prefixes_and_continuation_tokens() {
        let bound = memory_bucket().await;
        for key in ["a/1", "a/2", "a/3", "b/1"] {
            put(&bound, key, b"x").await;
        }
        let delimited = |token: Option<String>| dto::ListObjectsV2Input {
            bucket: bucket_name("engine-kv"),
            delimiter: Some("/".to_owned()),
            max_keys: Some(1),
            continuation_token: token.map(Into::into),
            ..Default::default()
        };
        // `ls s3://kv/`: folders are listed as common prefixes, and the
        // continuation token can be a common prefix.
        let (first, _, _) = settled(list_objects_v2(&bound, delimited(None)).await.expect("list"));
        let prefixes: Vec<_> = first.common_prefixes.iter().map(|prefix| prefix.prefix.as_str()).collect();
        assert_eq!(prefixes, ["a/"]);
        assert!(first.contents.is_empty());
        assert_eq!((first.key_count, first.is_truncated), (1, true));
        assert_eq!(first.delimiter.as_deref(), Some("/"));

        let token = first.next_continuation_token.map(|token| token.into_string());
        let (second, _, _) = settled(list_objects_v2(&bound, delimited(token)).await.expect("list"));
        let prefixes: Vec<_> = second.common_prefixes.iter().map(|prefix| prefix.prefix.as_str()).collect();
        assert_eq!(prefixes, ["b/"]);
        assert!(!second.is_truncated);

        // ListObjects (v1) with a delimiter below the prefix lists keys and no common prefix.
        let v1 = dto::ListObjectsInput {
            bucket: bucket_name("engine-kv"),
            prefix: Some("a/".to_owned()),
            delimiter: Some("/".to_owned()),
            ..Default::default()
        };
        let (listed, _, _) = settled(list_objects(&bound, v1).await.expect("list v1"));
        let keys: Vec<_> = listed.contents.iter().map(|object| object.key.as_str()).collect();
        assert_eq!(keys, ["a/1", "a/2", "a/3"]);
        assert!(listed.common_prefixes.is_empty());
    }
}
