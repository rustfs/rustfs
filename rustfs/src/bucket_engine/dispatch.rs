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

//! S3 dispatch for buckets bound to an engine.
//!
//! The gateway handlers call into this module after the gateway authenticated
//! the request and the operation's own authorization allowed it. Requests for
//! object-engine buckets return `None`/`Ok(())` and continue to the object
//! layer. Requests for an engine-bound bucket are served by the engine when
//! it declares the operation, and otherwise refused with a stable
//! `NotImplemented` error; they never reach the object layer.
//!
//! This module speaks in engine terms; projecting an answer onto the wire is
//! the gateway edge's (`server/gateway_handlers/bucket_engine.rs`).

use std::sync::Arc;

use bytes::{Bytes, BytesMut};
use http_body_util::BodyExt as _;
use rustfs_bucket_engine::{
    BucketFeature, EngineError, EngineObjectInfo, EngineObjectOperation, ListPage, ListQuery, ObjectWriteMeta,
};
use rustfs_gateway_stream::ByteStream;
use rustfs_gateway_types::{ByteRange as RequestedRange, RangeOutcome, RangeParse, RangeSpec};
use rustfs_s3_types::{S3Error, S3ErrorCode, S3Result, s3_error};

use super::binding::engine_error;
use super::rdma;
use super::storage_api::{StorageError, get_bucket_sse_config};
use super::{BoundBucket, EngineRegistry, EngineRoute};

/// Largest object body the framework buffers for an engine PutObject.
pub(crate) const MAX_INLINE_OBJECT_BYTES: u64 = 256 * 1024 * 1024;

const DEFAULT_MAX_KEYS: usize = 1000;

/// The engine serving `bucket`, or `None` for the object layer. A bucket
/// whose engine is unavailable on this node is refused.
pub(crate) fn bound_bucket(bucket: &str) -> S3Result<Option<Arc<BoundBucket>>> {
    match EngineRegistry::global().route(bucket) {
        EngineRoute::Object => Ok(None),
        EngineRoute::Engine(bound) => Ok(Some(bound)),
        EngineRoute::Unavailable { engine, reason } => Err(S3Error::with_message(
            S3ErrorCode::ServiceUnavailable,
            format!("bucket engine {engine} is unavailable: {reason}"),
        )),
    }
}

/// Refuses an S3 operation that is never routed to engines when `bucket` is
/// bound to one.
pub(crate) fn refuse_unrouted(bucket: &str, operation: &'static str) -> S3Result<()> {
    match bound_bucket(bucket)? {
        None => Ok(()),
        Some(bound) => Err(not_served(&bound, operation)),
    }
}

/// Refuses configuring a bucket feature the bound engine refuses.
pub(crate) fn refuse_feature(bucket: &str, feature: BucketFeature) -> S3Result<()> {
    match bound_bucket(bucket)? {
        Some(bound) if bound.engine.descriptor().capabilities.refuses(feature) => Err(S3Error::with_message(
            S3ErrorCode::InvalidRequest,
            format!(
                "{feature:?} cannot be configured on buckets bound to engine {}",
                bound.context.binding.engine.as_str()
            ),
        )),
        _ => Ok(()),
    }
}

/// Request headers that ask for server-side encryption (SSE-S3, SSE-KMS and
/// SSE-C all start with it).
const SSE_HEADER_PREFIX: &str = "x-amz-server-side-encryption";
/// Request headers that carry an SSE-C customer key.
const SSE_CUSTOMER_HEADER_PREFIX: &str = "x-amz-server-side-encryption-customer-";

fn has_header_prefix(headers: &http::HeaderMap, prefix: &str) -> bool {
    headers.keys().any(|name| name.as_str().starts_with(prefix))
}

fn encryption_refused(bound: &BoundBucket, reason: &str) -> S3Error {
    S3Error::with_message(
        S3ErrorCode::InvalidRequest,
        format!(
            "{reason}; buckets bound to engine {} do not support server-side encryption",
            bound.context.binding.engine.as_str()
        ),
    )
}

/// Engines store and return bytes as given: none implements server-side
/// encryption. A write that asks for it, or that the bucket's default
/// encryption would apply to, is refused before any byte is read or stored,
/// so plaintext is never stored where a client expects ciphertext. An
/// unreadable default-encryption config refuses the write as well.
pub(crate) async fn refuse_encrypted_write(bound: &BoundBucket, headers: &http::HeaderMap) -> S3Result<()> {
    if has_header_prefix(headers, SSE_HEADER_PREFIX) {
        return Err(encryption_refused(bound, "the request asks for server-side encryption"));
    }
    if bucket_default_encryption(&bound.context.bucket).await? {
        return Err(encryption_refused(bound, "the bucket has default encryption"));
    }
    Ok(())
}

/// Engine objects are never stored with a customer key, so a read that
/// supplies one is refused instead of returning the stored bytes as if they
/// had been decrypted with it.
fn refuse_customer_key_read(bound: &BoundBucket, headers: &http::HeaderMap) -> S3Result<()> {
    if has_header_prefix(headers, SSE_CUSTOMER_HEADER_PREFIX) {
        return Err(encryption_refused(bound, "the encryption parameters are not applicable to this object"));
    }
    Ok(())
}

/// Refuses PutBucketEncryption on a bucket bound to an engine.
pub(crate) fn refuse_bucket_encryption(bucket: &str) -> S3Result<()> {
    match bound_bucket(bucket)? {
        Some(bound) => Err(encryption_refused(&bound, "default encryption cannot be configured")),
        None => Ok(()),
    }
}

async fn bucket_default_encryption(bucket: &str) -> S3Result<bool> {
    #[cfg(test)]
    if let Some(answer) = test_default_encryption::get(bucket) {
        return answer;
    }
    classify_default_encryption(bucket, get_bucket_sse_config(bucket).await.map(|_| ()))
}

fn classify_default_encryption(bucket: &str, lookup: Result<(), StorageError>) -> S3Result<bool> {
    match lookup {
        Ok(()) => Ok(true),
        Err(StorageError::ConfigNotFound) => Ok(false),
        Err(err) => Err(S3Error::with_message(
            S3ErrorCode::ServiceUnavailable,
            format!("default encryption of bucket {bucket} is unreadable; refusing the write: {err}"),
        )),
    }
}

/// Per-bucket default-encryption answers for unit tests, which run without a
/// bucket metadata system; buckets without an answer have none.
#[cfg(test)]
pub(crate) mod test_default_encryption {
    use std::collections::HashMap;
    use std::sync::{Mutex, OnceLock};

    use rustfs_s3_types::S3Result;

    type Answer = fn() -> S3Result<bool>;

    static ANSWERS: OnceLock<Mutex<HashMap<String, Answer>>> = OnceLock::new();

    pub(crate) fn set(bucket: &str, answer: Answer) {
        ANSWERS
            .get_or_init(Default::default)
            .lock()
            .expect("test answers")
            .insert(bucket.to_owned(), answer);
    }

    pub(super) fn get(bucket: &str) -> Option<S3Result<bool>> {
        let answers = ANSWERS.get_or_init(Default::default).lock().expect("test answers");
        Some(answers.get(bucket).map_or(Ok(false), |answer| answer()))
    }
}

pub(crate) fn not_served(bound: &BoundBucket, operation: &str) -> S3Error {
    S3Error::with_message(
        S3ErrorCode::NotImplemented,
        format!(
            "{operation} is not supported on buckets bound to engine {}",
            bound.context.binding.engine.as_str()
        ),
    )
}

fn require(bound: &BoundBucket, operation: EngineObjectOperation, name: &str) -> S3Result<()> {
    if bound.engine.descriptor().capabilities.serves(operation) {
        Ok(())
    } else {
        Err(not_served(bound, name))
    }
}

fn refuse_version_id(version_id: Option<&str>) -> S3Result<()> {
    match version_id {
        None | Some("null") => Ok(()),
        Some(_) => Err(s3_error!(InvalidArgument, "engine buckets are unversioned")),
    }
}

fn object_error(err: EngineError) -> S3Error {
    match err {
        EngineError::NotFound => s3_error!(NoSuchKey),
        other => engine_error(other),
    }
}

/// The part of a read request an engine bucket looks at.
#[derive(Clone, Copy, Default)]
pub(crate) struct ObjectRead<'a> {
    pub(crate) version_id: Option<&'a str>,
    pub(crate) part_number: Option<i32>,
    pub(crate) range: Option<&'a RangeSpec>,
}

/// An engine's answer to GetObject.
#[derive(Debug)]
pub(crate) struct ObjectAnswer {
    pub(crate) info: EngineObjectInfo,
    /// The bytes answered over HTTP; empty when the engine moved them over RDMA.
    pub(crate) body: Bytes,
    pub(crate) content_range: Option<String>,
    /// Whether the request asked for one byte range, so the answer is `206`.
    pub(crate) partial: bool,
    /// Bytes the engine moved into the client's buffer over RDMA.
    pub(crate) rdma_bytes: Option<u64>,
}

/// An engine's answer to HeadObject.
#[derive(Debug)]
pub(crate) struct HeadAnswer {
    pub(crate) info: EngineObjectInfo,
    pub(crate) content_length: u64,
    pub(crate) content_range: Option<String>,
}

/// An engine's answer to PutObject.
#[derive(Debug)]
pub(crate) struct PutAnswer {
    pub(crate) info: EngineObjectInfo,
    /// Bytes the engine pulled from the client's buffer over RDMA.
    pub(crate) rdma_bytes: Option<u64>,
}

/// Resolves a `Range` header against an object size: the byte span to answer
/// and its `Content-Range`, or `None` for the whole object.
fn resolve_range(range: Option<&RangeSpec>, size: u64) -> S3Result<Option<(std::ops::Range<u64>, String)>> {
    let Some(range) = range else {
        return Ok(None);
    };
    match range.resolve(size) {
        RangeOutcome::Full => Ok(None),
        outcome @ RangeOutcome::Satisfied { start, end_inclusive } => {
            let content_range = outcome
                .content_range(size)
                .ok_or_else(|| s3_error!(InternalError, "a satisfied range has no Content-Range"))?;
            Ok(Some((start..end_inclusive.saturating_add(1), content_range)))
        }
        RangeOutcome::Unsatisfiable { .. } => Err(s3_error!(InvalidRange, "the requested range is not satisfiable")),
    }
}

/// The RDMA transfer a request asks for, when the engine moves data over
/// RDMA and the RDMA service runs.
fn rdma_transfer(bound: &BoundBucket, headers: &http::HeaderMap) -> Option<rustfs_bucket_engine::RdmaTransfer> {
    if !bound.engine.descriptor().capabilities.rdma {
        return None;
    }
    rdma::transfer_from_headers(headers)
}

/// The byte range an RDMA read moves, known before the object size is:
/// `Some(None)` for the whole entry, `None` when the read stays on HTTP.
fn rdma_read_range(range: Option<&RangeSpec>) -> Option<Option<rustfs_bucket_engine::ByteRange>> {
    match range.map_or(RangeParse::Absent, RangeSpec::parsed) {
        RangeParse::Absent | RangeParse::Ignore | RangeParse::MultiRange => Some(None),
        RangeParse::One(RequestedRange::FromTo { first, last }) => Some(Some(rustfs_bucket_engine::ByteRange {
            start: first,
            length: last.saturating_sub(first).saturating_add(1),
        })),
        RangeParse::One(RequestedRange::From { first }) => Some(Some(rustfs_bucket_engine::ByteRange {
            start: first,
            length: u64::MAX,
        })),
        // A suffix range needs the size first.
        RangeParse::One(RequestedRange::Suffix { .. }) => None,
    }
}

pub(crate) async fn get_object(
    bound: &BoundBucket,
    key: &str,
    read: ObjectRead<'_>,
    headers: &http::HeaderMap,
) -> S3Result<ObjectAnswer> {
    require(bound, EngineObjectOperation::GetObject, "GetObject")?;
    refuse_customer_key_read(bound, headers)?;
    refuse_version_id(read.version_id)?;
    if read.part_number.is_some() {
        return Err(not_served(bound, "GetObject with partNumber"));
    }
    // Ranged reads stay on HTTP; whole entries move over RDMA when asked.
    // Over RDMA the engine pushes the entry, or one byte range of it, into
    // the client's buffer. Suffix ranges need the size first and stay on HTTP.
    let rdma_range = rdma_read_range(read.range);
    let transfer = rdma_range.is_some().then(|| rdma_transfer(bound, headers)).flatten();
    let object = bound
        .engine
        .get_object(
            &bound.context,
            key,
            if transfer.is_some() { rdma_range.flatten() } else { None },
            transfer,
        )
        .await
        .map_err(object_error)?;
    if let Some(moved) = object.rdma_bytes {
        let requested = rdma_range.flatten();
        let content_range = requested
            .filter(|_| moved > 0)
            .map(|range| format!("bytes {}-{}/{}", range.start, range.start + moved - 1, object.info.size));
        return Ok(ObjectAnswer {
            info: object.info,
            body: Bytes::new(),
            content_range,
            partial: requested.is_some(),
            rdma_bytes: Some(moved),
        });
    }
    let size = u64::try_from(object.body.len()).map_err(|_| s3_error!(InternalError, "engine object size is out of range"))?;
    let (body, content_range) = match resolve_range(read.range, size)? {
        None => (object.body, None),
        Some((span, content_range)) => {
            let span = usize::try_from(span.start)
                .ok()
                .zip(usize::try_from(span.end).ok())
                .ok_or_else(|| s3_error!(InternalError, "engine object range is out of range"))?;
            (object.body.slice(span.0..span.1), Some(content_range))
        }
    };
    Ok(ObjectAnswer {
        info: object.info,
        body,
        partial: content_range.is_some(),
        content_range,
        rdma_bytes: None,
    })
}

pub(crate) async fn head_object(
    bound: &BoundBucket,
    key: &str,
    read: ObjectRead<'_>,
    headers: &http::HeaderMap,
) -> S3Result<HeadAnswer> {
    require(bound, EngineObjectOperation::HeadObject, "HeadObject")?;
    refuse_customer_key_read(bound, headers)?;
    refuse_version_id(read.version_id)?;
    if read.part_number.is_some() {
        return Err(not_served(bound, "HeadObject with partNumber"));
    }
    let info = bound.engine.head_object(&bound.context, key).await.map_err(object_error)?;
    let (content_length, content_range) = match resolve_range(read.range, info.size)? {
        None => (info.size, None),
        Some((span, content_range)) => (span.end - span.start, Some(content_range)),
    };
    Ok(HeadAnswer {
        info,
        content_length,
        content_range,
    })
}

async fn read_body(body: Option<ByteStream>, content_length: u64) -> S3Result<Bytes> {
    let Some(body) = body else {
        return if content_length == 0 {
            Ok(Bytes::new())
        } else {
            Err(s3_error!(IncompleteBody, "request body is shorter than Content-Length"))
        };
    };
    let capacity = usize::try_from(content_length).map_err(|_| s3_error!(EntityTooLarge, "request body is too large"))?;
    let mut buffer = BytesMut::with_capacity(capacity);
    let mut body = body.into_body();
    while let Some(frame) = body.frame().await {
        let frame = frame.map_err(|e| s3_error!(IncompleteBody, "failed to read request body: {}", e))?;
        let Ok(chunk) = frame.into_data() else {
            continue;
        };
        if buffer.len() + chunk.len() > capacity {
            return Err(s3_error!(IncompleteBody, "request body is longer than Content-Length"));
        }
        buffer.extend_from_slice(&chunk);
    }
    if buffer.len() != capacity {
        return Err(s3_error!(IncompleteBody, "request body is shorter than Content-Length"));
    }
    Ok(buffer.freeze())
}

fn refuse_oversize(size: u64) -> S3Result<()> {
    if size > MAX_INLINE_OBJECT_BYTES {
        return Err(s3_error!(
            EntityTooLarge,
            "engine buckets accept objects up to {} bytes",
            MAX_INLINE_OBJECT_BYTES
        ));
    }
    Ok(())
}

pub(crate) async fn put_object(
    bound: &BoundBucket,
    key: &str,
    content_length: i64,
    body: Option<ByteStream>,
    headers: &http::HeaderMap,
) -> S3Result<PutAnswer> {
    require(bound, EngineObjectOperation::PutObject, "PutObject")?;
    // Before the RDMA pull or the body read: nothing is stored unencrypted.
    refuse_encrypted_write(bound, headers).await?;
    let content_length =
        u64::try_from(content_length).map_err(|_| s3_error!(MissingContentLength, "engine buckets need a Content-Length"))?;
    // A bodiless PUT with a transfer descriptor: the owner pulls the value
    // from the client's buffer, whose length is the object size.
    if content_length == 0
        && let Some(transfer) = rdma_transfer(bound, headers)
    {
        let size = rdma::buffer_len(&transfer).ok_or_else(|| s3_error!(InvalidArgument, "invalid RDMA buffer"))?;
        refuse_oversize(size)?;
        let meta = ObjectWriteMeta {
            content_length: size,
            rdma: Some(transfer),
        };
        let info = bound
            .engine
            .put_object(&bound.context, key, Bytes::new(), meta)
            .await
            .map_err(object_error)?;
        return Ok(PutAnswer {
            info,
            rdma_bytes: Some(size),
        });
    }
    refuse_oversize(content_length)?;
    let body = read_body(body, content_length).await?;
    let meta = ObjectWriteMeta {
        content_length,
        rdma: None,
    };
    let info = bound
        .engine
        .put_object(&bound.context, key, body, meta)
        .await
        .map_err(object_error)?;
    Ok(PutAnswer { info, rdma_bytes: None })
}

pub(crate) async fn delete_object(bound: &BoundBucket, key: &str, version_id: Option<&str>) -> S3Result<()> {
    require(bound, EngineObjectOperation::DeleteObject, "DeleteObject")?;
    refuse_version_id(version_id)?;
    match bound.engine.delete_object(&bound.context, key).await {
        // S3 deletes are idempotent: a missing key is a successful delete.
        Ok(()) | Err(EngineError::NotFound) => Ok(()),
        Err(err) => Err(object_error(err)),
    }
}

/// The page size a listing answers with: the requested one, capped at the S3 default.
pub(crate) fn max_keys(requested: Option<i32>) -> usize {
    requested.map_or(DEFAULT_MAX_KEYS, |keys| usize::try_from(keys).unwrap_or(0).min(DEFAULT_MAX_KEYS))
}

pub(crate) async fn list_page(bound: &BoundBucket, query: &ListQuery<'_>) -> S3Result<ListPage> {
    require(bound, EngineObjectOperation::ListObjects, "ListObjects")?;
    if query.max_keys == 0 {
        return Ok(ListPage::default());
    }
    bound.engine.list_objects(&bound.context, query).await.map_err(object_error)
}

#[cfg(test)]
pub(crate) mod test_support {
    use super::*;
    use crate::bucket_engine::memory::MemoryEngine;
    use rustfs_bucket_engine::{BucketContext, BucketEngine, BucketEngineBinding, EngineName};

    /// A bucket `kv` attached to a fresh memory engine.
    pub(crate) async fn memory_bucket() -> BoundBucket {
        memory_bucket_named("kv").await
    }

    /// A bucket of the given name attached to a fresh memory engine.
    pub(crate) async fn memory_bucket_named(bucket: &str) -> BoundBucket {
        let engine = Arc::new(MemoryEngine::new());
        let context = BucketContext {
            bucket: bucket.to_owned(),
            incarnation: 7,
            binding: BucketEngineBinding {
                engine: EngineName::new("memory").expect("valid engine name"),
                config_version: 1,
                config: serde_json::Value::Null,
            },
        };
        engine.attach(&context).await.expect("attach");
        BoundBucket { context, engine }
    }

    pub(crate) async fn put(bound: &BoundBucket, key: &str, body: &'static [u8]) -> PutAnswer {
        let length = i64::try_from(body.len()).expect("test body length");
        put_object(
            bound,
            key,
            length,
            Some(ByteStream::from_bytes(Bytes::from_static(body))),
            &http::HeaderMap::new(),
        )
        .await
        .expect("put")
    }
}

#[cfg(test)]
mod tests {
    use super::test_support::{memory_bucket, memory_bucket_named, put};
    use super::*;
    use rustfs_bucket_engine::{
        BucketContext, BucketEngine, BucketEngineBinding, EngineCapabilities, EngineDescriptor, EngineName,
    };

    async fn get(bound: &BoundBucket, key: &str, range: Option<&str>) -> S3Result<ObjectAnswer> {
        let range = range.map(RangeSpec::new);
        let read = ObjectRead {
            range: range.as_ref(),
            ..ObjectRead::default()
        };
        get_object(bound, key, read, &http::HeaderMap::new()).await
    }

    fn code<T>(result: S3Result<T>) -> S3ErrorCode {
        result.err().expect("expected an error").code().clone()
    }

    #[tokio::test]
    async fn put_get_head_and_delete_round_trip_through_the_engine() {
        let bound = memory_bucket().await;
        let written = put(&bound, "page-1", b"kv page bytes").await;
        assert!(!written.info.etag.is_empty());
        assert_eq!(written.rdma_bytes, None);

        let answer = get(&bound, "page-1", None).await.expect("get");
        assert!(!answer.partial);
        assert_eq!(answer.content_range, None);
        assert_eq!(answer.info.etag, written.info.etag);
        assert_eq!(answer.body.as_ref(), b"kv page bytes");

        let head = head_object(&bound, "page-1", ObjectRead::default(), &http::HeaderMap::new())
            .await
            .expect("head");
        assert_eq!(head.content_length, 13);

        delete_object(&bound, "page-1", None).await.expect("delete");
        // Deleting a missing key succeeds, as in S3.
        delete_object(&bound, "page-1", None).await.expect("idempotent delete");
        assert_eq!(code(get(&bound, "page-1", None).await), S3ErrorCode::NoSuchKey);
    }

    #[tokio::test]
    async fn ranges_are_served_as_partial_content() {
        let bound = memory_bucket().await;
        put(&bound, "page", b"0123456789").await;

        let answer = get(&bound, "page", Some("bytes=2-4")).await.expect("range");
        assert!(answer.partial);
        assert_eq!(answer.content_range.as_deref(), Some("bytes 2-4/10"));
        assert_eq!(answer.body.as_ref(), b"234");

        let answer = get(&bound, "page", Some("bytes=-3")).await.expect("suffix");
        assert_eq!(answer.body.as_ref(), b"789");

        let answer = get(&bound, "page", Some("bytes=8-")).await.expect("open range");
        assert_eq!(answer.content_range.as_deref(), Some("bytes 8-9/10"));

        assert_eq!(code(get(&bound, "page", Some("bytes=10-")).await), S3ErrorCode::InvalidRange);

        // A header that is not one byte range is ignored and the whole object served.
        let answer = get(&bound, "page", Some("pages=1")).await.expect("ignored range");
        assert!(!answer.partial);
        assert_eq!(answer.body.as_ref(), b"0123456789");

        let range = RangeSpec::new("bytes=2-4");
        let read = ObjectRead {
            range: Some(&range),
            ..ObjectRead::default()
        };
        let head = head_object(&bound, "page", read, &http::HeaderMap::new())
            .await
            .expect("ranged head");
        assert_eq!((head.content_length, head.content_range.as_deref()), (3, Some("bytes 2-4/10")));
    }

    #[test]
    fn rdma_reads_move_whole_entries_and_ranges_known_before_the_size() {
        let range = |header: &str| rdma_read_range(Some(&RangeSpec::new(header)));
        assert_eq!(rdma_read_range(None), Some(None));
        assert_eq!(range("pages=1"), Some(None));
        let closed = range("bytes=2-4").flatten().expect("closed range");
        assert_eq!((closed.start, closed.length), (2, 3));
        let open = range("bytes=8-").flatten().expect("open range");
        assert_eq!((open.start, open.length), (8, u64::MAX));
        assert!(range("bytes=-3").is_none(), "a suffix range stays on HTTP");
    }

    #[tokio::test]
    async fn listing_pages_through_a_prefix() {
        let bound = memory_bucket().await;
        for key in ["a/1", "a/2", "a/3", "b/1"] {
            put(&bound, key, b"x").await;
        }
        let query = |start_after| ListQuery {
            prefix: "a/",
            delimiter: None,
            start_after,
            max_keys: max_keys(Some(2)),
        };
        let first = list_page(&bound, &query(None)).await.expect("list");
        let keys: Vec<_> = first.objects.iter().map(|object| object.key.as_str()).collect();
        assert_eq!(keys, ["a/1", "a/2"]);

        let second = list_page(&bound, &query(first.next_start_after.as_deref()))
            .await
            .expect("list");
        let keys: Vec<_> = second.objects.iter().map(|object| object.key.as_str()).collect();
        assert_eq!(keys, ["a/3"]);
        assert_eq!(second.next_start_after, None);

        let empty = ListQuery {
            max_keys: max_keys(Some(0)),
            ..query(None)
        };
        let page = list_page(&bound, &empty).await.expect("empty page");
        assert!(page.objects.is_empty() && page.next_start_after.is_none());
        assert_eq!(max_keys(None), DEFAULT_MAX_KEYS);
        assert_eq!(max_keys(Some(5000)), DEFAULT_MAX_KEYS);
        assert_eq!(max_keys(Some(-1)), 0);
    }

    #[tokio::test]
    async fn versions_parts_and_bad_lengths_are_refused() {
        let bound = memory_bucket().await;
        put(&bound, "page", b"x").await;
        let headers = http::HeaderMap::new();

        let versioned = ObjectRead {
            version_id: Some("3f1c"),
            ..ObjectRead::default()
        };
        assert_eq!(code(get_object(&bound, "page", versioned, &headers).await), S3ErrorCode::InvalidArgument);
        let null_version = ObjectRead {
            version_id: Some("null"),
            ..ObjectRead::default()
        };
        get_object(&bound, "page", null_version, &headers)
            .await
            .expect("the null version is the object");

        let part = ObjectRead {
            part_number: Some(1),
            ..ObjectRead::default()
        };
        assert_eq!(code(get_object(&bound, "page", part, &headers).await), S3ErrorCode::NotImplemented);
        assert_eq!(code(head_object(&bound, "page", part, &headers).await), S3ErrorCode::NotImplemented);

        let short = Some(ByteStream::from_bytes(Bytes::from_static(b"abc")));
        assert_eq!(code(put_object(&bound, "short", 10, short, &headers).await), S3ErrorCode::IncompleteBody);
        let long = Some(ByteStream::from_bytes(Bytes::from_static(b"abc")));
        assert_eq!(code(put_object(&bound, "long", 2, long, &headers).await), S3ErrorCode::IncompleteBody);
        assert_eq!(
            code(put_object(&bound, "missing", -1, None, &headers).await),
            S3ErrorCode::MissingContentLength
        );

        let oversize = i64::try_from(MAX_INLINE_OBJECT_BYTES + 1).expect("limit fits i64");
        assert_eq!(
            code(put_object(&bound, "huge", oversize, None, &headers).await),
            S3ErrorCode::EntityTooLarge
        );
    }

    fn headers(pairs: &[(&'static str, &'static str)]) -> http::HeaderMap {
        pairs
            .iter()
            .map(|(name, value)| (http::HeaderName::from_static(name), http::HeaderValue::from_static(value)))
            .collect()
    }

    async fn put_with(bound: &BoundBucket, key: &str, headers: &http::HeaderMap) -> S3Result<PutAnswer> {
        let body = Some(ByteStream::from_bytes(Bytes::from_static(b"plaintext")));
        put_object(bound, key, 9, body, headers).await
    }

    async fn stored(bound: &BoundBucket, key: &str) -> bool {
        get(bound, key, None).await.is_ok()
    }

    // The engine has no encryption: a PUT that asks for SSE-S3, SSE-KMS or
    // SSE-C is refused and nothing is stored, so a later plain GET cannot
    // return the body the client believed was encrypted.
    #[tokio::test]
    async fn sse_puts_are_refused_before_the_body_is_stored() {
        let bound = memory_bucket_named("kv-sse-request").await;
        let sse_requests: [&[(&str, &str)]; 3] = [
            &[("x-amz-server-side-encryption", "AES256")],
            &[
                ("x-amz-server-side-encryption", "aws:kms"),
                ("x-amz-server-side-encryption-aws-kms-key-id", "key-1"),
            ],
            &[
                ("x-amz-server-side-encryption-customer-algorithm", "AES256"),
                (
                    "x-amz-server-side-encryption-customer-key",
                    "MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY=",
                ),
                ("x-amz-server-side-encryption-customer-key-md5", "zZ5FnqcIqUjVwvWmyog4zw=="),
            ],
        ];
        for pairs in sse_requests {
            let err = put_with(&bound, "secret", &headers(pairs))
                .await
                .expect_err("SSE PUT must be refused");
            assert_eq!(*err.code(), S3ErrorCode::InvalidRequest);
            assert!(!stored(&bound, "secret").await, "{pairs:?} stored the body");
        }
        put_with(&bound, "plain", &http::HeaderMap::new())
            .await
            .expect("a plain PUT is served");
        assert!(stored(&bound, "plain").await);
    }

    #[tokio::test]
    async fn bucket_default_encryption_refuses_puts_and_unreadable_config_fails_closed() {
        test_default_encryption::set("kv-default-sse", || Ok(true));
        let bound = memory_bucket_named("kv-default-sse").await;
        let err = put_with(&bound, "k", &http::HeaderMap::new())
            .await
            .expect_err("default encryption must refuse the write");
        assert_eq!(*err.code(), S3ErrorCode::InvalidRequest);
        assert!(!stored(&bound, "k").await);

        test_default_encryption::set("kv-unreadable-sse", || Err(s3_error!(ServiceUnavailable, "unreadable")));
        let bound = memory_bucket_named("kv-unreadable-sse").await;
        let err = put_with(&bound, "k", &http::HeaderMap::new())
            .await
            .expect_err("an unreadable config must refuse the write");
        assert_eq!(*err.code(), S3ErrorCode::ServiceUnavailable);
        assert!(!stored(&bound, "k").await);
    }

    #[tokio::test]
    async fn reads_with_a_customer_key_are_refused() {
        let bound = memory_bucket_named("kv-sse-read").await;
        put_with(&bound, "k", &http::HeaderMap::new()).await.expect("put");
        let customer_key = headers(&[("x-amz-server-side-encryption-customer-algorithm", "AES256")]);
        assert_eq!(
            code(get_object(&bound, "k", ObjectRead::default(), &customer_key).await),
            S3ErrorCode::InvalidRequest
        );
        assert_eq!(
            code(head_object(&bound, "k", ObjectRead::default(), &customer_key).await),
            S3ErrorCode::InvalidRequest
        );
        head_object(&bound, "k", ObjectRead::default(), &http::HeaderMap::new())
            .await
            .expect("a plain HEAD is served");
    }

    #[test]
    fn default_encryption_lookup_fails_closed() {
        assert!(classify_default_encryption("b", Ok(())).expect("configured"));
        assert!(!classify_default_encryption("b", Err(StorageError::ConfigNotFound)).expect("absent"));
        let err = classify_default_encryption("b", Err(StorageError::other("disk unreadable"))).expect_err("unreadable");
        assert_eq!(*err.code(), S3ErrorCode::ServiceUnavailable);
    }

    struct ReadOnlyEngine(EngineDescriptor);

    #[async_trait::async_trait]
    impl BucketEngine for ReadOnlyEngine {
        fn descriptor(&self) -> &EngineDescriptor {
            &self.0
        }
        fn validate_config(&self, _binding: &BucketEngineBinding) -> rustfs_bucket_engine::EngineResult<()> {
            Ok(())
        }
        async fn bind(&self, _bucket: &BucketContext) -> rustfs_bucket_engine::EngineResult<()> {
            Ok(())
        }
        async fn attach(&self, _bucket: &BucketContext) -> rustfs_bucket_engine::EngineResult<()> {
            Ok(())
        }
        async fn reconfigure(
            &self,
            _bucket: &BucketContext,
            _previous: &BucketEngineBinding,
        ) -> rustfs_bucket_engine::EngineResult<()> {
            Ok(())
        }
        async fn holds_data(&self, _bucket: &BucketContext) -> rustfs_bucket_engine::EngineResult<bool> {
            Ok(false)
        }
        async fn purge(&self, _bucket: &BucketContext) -> rustfs_bucket_engine::EngineResult<()> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn undeclared_operations_are_refused_with_not_implemented() {
        let descriptor = EngineDescriptor {
            name: EngineName::new("read-only").expect("valid engine name"),
            version: "test".to_owned(),
            config_version: 1,
            capabilities: EngineCapabilities {
                object_operations: [EngineObjectOperation::HeadObject].into_iter().collect(),
                ..EngineCapabilities::default()
            },
        };
        let bound = BoundBucket {
            context: BucketContext {
                bucket: "kv".to_owned(),
                incarnation: 7,
                binding: BucketEngineBinding {
                    engine: descriptor.name.clone(),
                    config_version: 1,
                    config: serde_json::Value::Null,
                },
            },
            engine: Arc::new(ReadOnlyEngine(descriptor)),
        };
        let err = put_object(&bound, "page", 1, None, &http::HeaderMap::new())
            .await
            .expect_err("refused");
        assert_eq!(*err.code(), S3ErrorCode::NotImplemented);
        assert!(err.message().unwrap_or_default().contains("engine read-only"), "{err:?}");
    }
}
