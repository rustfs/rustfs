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

#![cfg(test)]
#![allow(dead_code)]

//! Storage-backend double for protocol driver unit tests.
//!
//! DummyBackend is a queue-driven StorageBackend implementation with
//! per-method response queues and per-call observation logs. Each
//! async method pops the next response from its queue; an empty queue
//! returns a default not-found or not-implemented error so a test
//! that forgets to configure a branch errors at the call site rather
//! than passing silently.
//!
//! Send + Sync behind a single Mutex. Tests share state between the
//! driver-held Arc and a cloned Arc kept for observation after the
//! driver is dropped. SessionContext fixtures live next to the
//! SessionContext type in common::session.

#[cfg(feature = "webdav")]
use crate::common::client::s3::SessionCapacityView;
use crate::common::client::s3::{MultipartRequest, StorageBackend};
use crate::common::session::SessionContext;
use async_trait::async_trait;
use bytes::Bytes;
use futures_util::stream::{self, Stream, StreamExt};
use rustfs_credentials::Credentials;
use rustfs_gateway_stream::{ByteStream, PayloadCaps, PayloadRead, PayloadStream, StreamError, TrailingHeaders};
use rustfs_gateway_types::dto::{
    AbortMultipartUploadInput, AbortMultipartUploadOutput, CompleteMultipartUploadInput, CompleteMultipartUploadOutput,
    CopyObjectInput, CopyObjectOutput, CreateBucketOutput, CreateMultipartUploadInput, CreateMultipartUploadOutput,
    DeleteBucketOutput, DeleteObjectOutput, GetObjectOutput, HeadBucketOutput, HeadObjectOutput, ListBucketsOutput,
    ListObjectsV2Input, ListObjectsV2Output, Object, PutObjectInput, PutObjectOutput, UploadPartCopyInput, UploadPartCopyOutput,
    UploadPartInput, UploadPartOutput,
};
use rustfs_gateway_types::{BucketName, CopySourceValue, ETag, ObjectKey, Timestamp};
use std::collections::{HashMap, VecDeque};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use thiserror::Error;
use tokio::sync::Notify;

const OPAQUE_UPLOAD_ID: &str = "<opaque>";

struct StreamPayload<S> {
    inner: Pin<Box<S>>,
}

impl<S> PayloadStream for StreamPayload<S>
where
    S: Stream<Item = Result<Bytes, std::io::Error>> + Send + 'static,
{
    fn poll_read(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<PayloadRead, StreamError>> {
        let this = self.get_mut();
        loop {
            match this.inner.as_mut().poll_next(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Some(Ok(bytes))) if bytes.is_empty() => continue,
                Poll::Ready(Some(Ok(bytes))) => return Poll::Ready(Ok(PayloadRead::Chunk(bytes))),
                Poll::Ready(Some(Err(error))) => return Poll::Ready(Err(StreamError::from(error))),
                Poll::Ready(None) => {
                    return Poll::Ready(Ok(PayloadRead::Eof {
                        trailers: TrailingHeaders::empty(),
                    }));
                }
            }
        }
    }

    fn caps(&self) -> PayloadCaps {
        PayloadCaps::PUSH
    }

    fn len_hint(&self) -> Option<u64> {
        None
    }
}

fn stream_body<S>(stream: S) -> ByteStream
where
    S: Stream<Item = Result<Bytes, std::io::Error>> + Send + 'static,
{
    ByteStream::new(Box::pin(StreamPayload { inner: Box::pin(stream) })).expect("unbounded test stream has valid capabilities")
}

/// Error type returned by DummyBackend. Variants model the backend error
/// categories that SFTP maps onto wire status codes.
#[derive(Debug, Error)]
pub enum DummyError {
    #[error("NoSuchKey: {0}")]
    NoSuchKey(String),
    #[error("NoSuchBucket: {0}")]
    NoSuchBucket(String),
    #[error("AccessDenied: {0}")]
    AccessDenied(String),
    #[error("BucketAlreadyExists: {0}")]
    BucketAlreadyExists(String),
    #[error("NoSuchUpload: {0}")]
    NoSuchUpload(String),
    /// Free-form backend failure pre-seeded by a test. SFTP status-code
    /// classification ignores this text; use a typed variant above when a test
    /// needs a specific wire status.
    #[error("{0}")]
    Injected(String),
    /// Default response when the per-method queue is empty and the method
    /// has no NotFound default. Any test reaching this path has forgotten
    /// to configure the branch.
    #[error("DummyBackend method not configured: {0}")]
    Unconfigured(&'static str),
}

/// Recorded invocation of abort_multipart_upload. Tests assert on these to
/// observe tombstone-driven abort-on-drop behaviour.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AbortCall {
    pub bucket: String,
    pub key: String,
    pub upload_id: String,
}

/// Recorded invocation of upload_part. Tests assert on these to observe
/// the sequence of parts a write path issues.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UploadPartCall {
    pub bucket: String,
    pub key: String,
    pub upload_id: String,
    pub part_number: i32,
    pub content_length: Option<i64>,
}

/// Recorded invocation of put_object.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PutObjectCall {
    pub bucket: String,
    pub key: String,
    pub if_none_match: Option<String>,
    pub metadata: Option<HashMap<String, String>>,
}

/// Recorded invocation of create_multipart_upload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreateMultipartCall {
    pub bucket: String,
    pub key: String,
    pub metadata: Option<HashMap<String, String>>,
}

/// Recorded invocation of complete_multipart_upload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompleteCall {
    pub bucket: String,
    pub key: String,
    pub upload_id: String,
    pub part_count: usize,
}

/// Recorded invocation of head_object.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeadObjectCall {
    pub bucket: String,
    pub key: String,
}

/// Recorded invocation of delete_object. Tests assert on these to observe
/// which objects a recursive delete path actually removed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeleteObjectCall {
    pub bucket: String,
    pub key: String,
}

/// Recorded invocation of copy_object.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CopyObjectCall {
    pub bucket: String,
    pub key: String,
    pub copy_source: CopySourceValue,
}

struct Inner {
    capture_upload_bodies: bool,
    upload_bodies: Vec<Vec<u8>>,
    // Response queues. Each method pops from its own queue. Empty queue
    // plus no default means a configured-miss error.
    get_object: VecDeque<Result<GetObjectOutput, DummyError>>,
    get_object_range: VecDeque<Result<GetObjectOutput, DummyError>>,
    put_object: VecDeque<Result<PutObjectOutput, DummyError>>,
    delete_object: VecDeque<Result<DeleteObjectOutput, DummyError>>,
    head_object: VecDeque<Result<HeadObjectOutput, DummyError>>,
    head_bucket: VecDeque<Result<HeadBucketOutput, DummyError>>,
    list_objects_v2: VecDeque<Result<ListObjectsV2Output, DummyError>>,
    list_buckets: VecDeque<Result<ListBucketsOutput, DummyError>>,
    session_list_buckets: VecDeque<rustfs_s3_types::S3Result<ListBucketsOutput>>,
    last_session_list_context: Option<(http::HeaderMap, bool)>,
    #[cfg(feature = "webdav")]
    session_capacity_view: VecDeque<rustfs_s3_types::S3Result<Option<SessionCapacityView>>>,
    create_bucket: VecDeque<Result<CreateBucketOutput, DummyError>>,
    delete_bucket: VecDeque<Result<DeleteBucketOutput, DummyError>>,
    copy_object: VecDeque<Result<CopyObjectOutput, DummyError>>,
    create_multipart_upload: VecDeque<Result<CreateMultipartUploadOutput, DummyError>>,
    upload_part: VecDeque<Result<UploadPartOutput, DummyError>>,
    complete_multipart_upload: VecDeque<Result<CompleteMultipartUploadOutput, DummyError>>,
    abort_multipart_upload: VecDeque<Result<AbortMultipartUploadOutput, DummyError>>,
    upload_part_copy: VecDeque<Result<UploadPartCopyOutput, DummyError>>,

    // Observation logs.
    list_authorizations: Vec<ListObjectsV2Input>,
    list_objects_calls: Vec<ListObjectsV2Input>,
    abort_multipart_calls: Vec<AbortCall>,
    put_object_calls: Vec<PutObjectCall>,
    create_multipart_calls: Vec<CreateMultipartCall>,
    upload_part_calls: Vec<UploadPartCall>,
    complete_multipart_calls: Vec<CompleteCall>,
    head_object_calls: Vec<HeadObjectCall>,
    delete_object_calls: Vec<DeleteObjectCall>,
    copy_object_calls: Vec<CopyObjectCall>,
    create_bucket_calls: Vec<String>,
    create_bucket_if_absent_calls: Vec<String>,
    delete_bucket_calls: Vec<String>,

    // Cancellation-test support. When stall_upload_part is true every
    // upload_part invocation signals upload_part_entered and then awaits
    // std::future::pending. The pending future is cancellable: the caller's
    // select or Drop cancels it without blocking the runtime.
    stall_upload_part: bool,
    upload_part_entered: Option<Arc<Notify>>,

    // When stall_put_object is true every put_object invocation signals
    // put_object_entered and then awaits std::future::pending. Used by
    // the run_backend timeout integration tests where the driver must
    // observe an Elapsed deadline rather than a backend Err.
    stall_put_object: bool,
    put_object_entered: Option<Arc<Notify>>,

    // When stall_list_objects_v2 is true every list_objects_v2
    // invocation signals list_objects_v2_entered and then awaits
    // std::future::pending. Used by the cursor-corruption regression
    // test that pins the un-advanced cursor after a cancelled READDIR
    // mid-await.
    stall_list_objects_v2: bool,
    list_objects_v2_entered: Option<Arc<Notify>>,
}

impl Inner {
    fn new() -> Self {
        Self {
            capture_upload_bodies: false,
            upload_bodies: Vec::new(),
            get_object: VecDeque::new(),
            get_object_range: VecDeque::new(),
            put_object: VecDeque::new(),
            delete_object: VecDeque::new(),
            head_object: VecDeque::new(),
            head_bucket: VecDeque::new(),
            list_objects_v2: VecDeque::new(),
            list_buckets: VecDeque::new(),
            session_list_buckets: VecDeque::new(),
            last_session_list_context: None,
            #[cfg(feature = "webdav")]
            session_capacity_view: VecDeque::new(),
            create_bucket: VecDeque::new(),
            delete_bucket: VecDeque::new(),
            copy_object: VecDeque::new(),
            create_multipart_upload: VecDeque::new(),
            upload_part: VecDeque::new(),
            complete_multipart_upload: VecDeque::new(),
            abort_multipart_upload: VecDeque::new(),
            upload_part_copy: VecDeque::new(),
            list_authorizations: Vec::new(),
            list_objects_calls: Vec::new(),
            abort_multipart_calls: Vec::new(),
            put_object_calls: Vec::new(),
            create_multipart_calls: Vec::new(),
            upload_part_calls: Vec::new(),
            complete_multipart_calls: Vec::new(),
            head_object_calls: Vec::new(),
            delete_object_calls: Vec::new(),
            copy_object_calls: Vec::new(),
            create_bucket_calls: Vec::new(),
            create_bucket_if_absent_calls: Vec::new(),
            delete_bucket_calls: Vec::new(),
            stall_upload_part: false,
            upload_part_entered: None,
            stall_put_object: false,
            put_object_entered: None,
            stall_list_objects_v2: false,
            list_objects_v2_entered: None,
        }
    }
}

/// Queue-driven StorageBackend test double. Holds internal state behind a
/// single Mutex. Tests configure response queues via queue_* methods,
/// wrap the backend in Arc, hand one clone to the protocol driver being
/// tested, and keep another clone for observation. Method calls are
/// fire-and-forget from the driver's perspective and synchronous on the
/// test side.
///
/// Cloning shares the same queues and observation logs, so a test can hand
/// one clone to a driver that takes its backend by value and keep another
/// for assertions.
#[derive(Clone)]
pub struct DummyBackend {
    inner: Arc<Mutex<Inner>>,
    deny_authorization: bool,
    stall_authorization: bool,
    #[cfg(any(feature = "webdav", feature = "sftp"))]
    stall_session_listing: bool,
}

// Drivers whose trait bounds require `Debug` (for example FtpsDriver) cannot be
// instantiated with this double otherwise. The queues themselves are not worth
// rendering, and locking to print them would risk deadlocking a failing test.
impl std::fmt::Debug for DummyBackend {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DummyBackend").finish_non_exhaustive()
    }
}

impl Default for DummyBackend {
    fn default() -> Self {
        Self::new()
    }
}

impl DummyBackend {
    /// Build an empty backend. Every method returns a default not-found or
    /// configured-miss error until a queue is populated.
    pub fn new() -> Self {
        Self {
            inner: Arc::new(Mutex::new(Inner::new())),
            deny_authorization: false,
            stall_authorization: false,
            #[cfg(any(feature = "webdav", feature = "sftp"))]
            stall_session_listing: false,
        }
    }

    pub fn list_authorizations(&self) -> Vec<ListObjectsV2Input> {
        self.inner.lock().expect("list authorization log").list_authorizations.clone()
    }

    pub fn list_objects_calls(&self) -> Vec<ListObjectsV2Input> {
        self.inner.lock().expect("list call log").list_objects_calls.clone()
    }

    pub fn deny_authorization(mut self) -> Self {
        self.deny_authorization = true;
        self
    }

    /// Make every authorize_operation await std::future::pending, so a
    /// caller's authorization deadline elapses instead of an allow or deny.
    pub fn stall_authorization(mut self) -> Self {
        self.stall_authorization = true;
        self
    }

    #[cfg(any(feature = "webdav", feature = "sftp"))]
    pub fn stall_session_listing(mut self) -> Self {
        self.stall_session_listing = true;
        self
    }

    /// Opt in to consuming upload bodies for byte-for-byte protocol tests.
    pub fn capture_upload_bodies(&self) {
        self.inner.lock().expect("lock").capture_upload_bodies = true;
    }

    pub fn upload_bodies(&self) -> Vec<Vec<u8>> {
        self.inner.lock().expect("lock").upload_bodies.clone()
    }

    async fn record_upload_body(&self, body: &mut Option<ByteStream>) -> Result<(), DummyError> {
        if !self.inner.lock().expect("lock").capture_upload_bodies {
            return Ok(());
        }
        let mut bytes = Vec::new();
        if let Some(mut stream) = body.take() {
            while let PayloadRead::Chunk(chunk) = futures_util::future::poll_fn(|cx| Pin::new(&mut stream).poll_read(cx))
                .await
                .map_err(|e| DummyError::Injected(e.to_string()))?
            {
                bytes.extend_from_slice(&chunk);
            }
        }
        self.inner.lock().expect("lock").upload_bodies.push(bytes);
        Ok(())
    }

    // Queue-configuration helpers. Each test stages the responses it
    // expects in order. The method pops in FIFO order.

    pub fn queue_head_bucket_err(&self, error: DummyError) {
        self.inner
            .lock()
            .expect("queue bucket error")
            .head_bucket
            .push_back(Err(error));
    }

    pub fn queue_head_bucket_ok(&self) {
        self.inner
            .lock()
            .expect("queue bucket metadata")
            .head_bucket
            .push_back(Ok(HeadBucketOutput::default()));
    }

    /// Queue a head_object Ok response with the given size and mtime.
    pub fn queue_head_object_ok(&self, size: u64, mtime: Option<Timestamp>) {
        let out = HeadObjectOutput {
            content_length: Some(size as i64),
            last_modified: mtime,
            ..Default::default()
        };
        self.inner.lock().expect("lock").head_object.push_back(Ok(out));
    }

    /// Queue a head_object NoSuchKey response for the next call.
    pub fn queue_head_object_not_found(&self) {
        self.inner
            .lock()
            .expect("lock")
            .head_object
            .push_back(Err(DummyError::NoSuchKey(String::from("head_object"))));
    }

    /// Queue a put_object Ok response (default PutObjectOutput).
    pub fn queue_put_object_ok(&self) {
        self.inner
            .lock()
            .expect("lock")
            .put_object
            .push_back(Ok(PutObjectOutput::default()));
    }

    /// Queue a copy_object Ok response (default CopyObjectOutput).
    pub fn queue_copy_object_ok(&self) {
        self.inner
            .lock()
            .expect("lock")
            .copy_object
            .push_back(Ok(CopyObjectOutput::default()));
    }

    /// Queue a successful create_bucket. Authorization tests use this to tell
    /// "denied before the backend" apart from "backend refused": an unqueued
    /// create_bucket returns `Unconfigured`, so only a queued success proves the
    /// driver reached the backend.
    pub fn queue_create_bucket_ok(&self) {
        self.inner
            .lock()
            .expect("lock")
            .create_bucket
            .push_back(Ok(CreateBucketOutput::default()));
    }

    /// Queue a create_bucket error response.
    pub fn queue_create_bucket_err(&self, error: DummyError) {
        self.inner.lock().expect("lock").create_bucket.push_back(Err(error));
    }

    /// Queue a legacy list_buckets response.
    pub fn queue_list_buckets_ok(&self, output: ListBucketsOutput) {
        self.inner.lock().expect("lock").list_buckets.push_back(Ok(output));
    }

    /// Queue a legacy list_buckets error.
    pub fn queue_list_buckets_err(&self, error: DummyError) {
        self.inner.lock().expect("lock").list_buckets.push_back(Err(error));
    }

    /// Queue a session-aware list_buckets response.
    pub fn queue_session_list_buckets_ok(&self, output: ListBucketsOutput) {
        self.inner.lock().expect("lock").session_list_buckets.push_back(Ok(output));
    }

    /// Queue a session-aware list_buckets error.
    pub fn queue_session_list_buckets_err(&self, error: rustfs_s3_types::S3Error) {
        self.inner.lock().expect("lock").session_list_buckets.push_back(Err(error));
    }

    /// Return the context from the last session-aware list_buckets request.
    pub fn last_session_list_context(&self) -> Option<(http::HeaderMap, bool)> {
        self.inner.lock().expect("lock").last_session_list_context.clone()
    }

    /// Queue a session_capacity_view response; `None` models a backend that
    /// cannot report capacity at all.
    #[cfg(feature = "webdav")]
    pub fn queue_session_capacity_view_ok(&self, view: Option<SessionCapacityView>) {
        self.inner.lock().expect("lock").session_capacity_view.push_back(Ok(view));
    }

    /// Queue a session_capacity_view error.
    #[cfg(feature = "webdav")]
    pub fn queue_session_capacity_view_err(&self, error: rustfs_s3_types::S3Error) {
        self.inner.lock().expect("lock").session_capacity_view.push_back(Err(error));
    }

    /// Queue a put_object error. Used by the commit_write retry tests
    /// to script SlowDown / AccessDenied sequences against the
    /// rustfs_utils::retry::is_s3code_in_message_retryable predicate.
    pub fn queue_put_object_err(&self, err: DummyError) {
        self.inner.lock().expect("lock").put_object.push_back(Err(err));
    }

    /// Number of unconsumed put_object responses left in the queue.
    /// Used to assert that a non-retryable error did not consume more
    /// than one queued response.
    pub fn put_object_queue_len(&self) -> usize {
        self.inner.lock().expect("lock").put_object.len()
    }

    /// Queue an arbitrary head_object error for the next call. Used by
    /// the run_backend_with_err pass-through test that verifies the
    /// backend Err reaches the caller unchanged when no timeout fires.
    pub fn queue_head_object_err(&self, err: DummyError) {
        self.inner.lock().expect("lock").head_object.push_back(Err(err));
    }

    /// Queue a create_multipart_upload Ok carrying the given upload_id.
    pub fn queue_create_multipart_upload_ok(&self, upload_id: impl Into<String>) {
        let out = CreateMultipartUploadOutput {
            upload_id: upload_id.into(),
            ..Default::default()
        };
        self.inner.lock().expect("lock").create_multipart_upload.push_back(Ok(out));
    }

    /// Queue an upload_part Ok response carrying the given ETag. The
    /// string is wrapped in a strong ETag.
    pub fn queue_upload_part_ok(&self, e_tag: impl Into<String>) {
        let out = UploadPartOutput {
            e_tag: ETag::new(e_tag.into()).expect("test ETag"),
            ..Default::default()
        };
        self.inner.lock().expect("lock").upload_part.push_back(Ok(out));
    }

    /// Queue an upload_part Ok response with the required ETag placeholder.
    pub fn queue_upload_part_ok_without_etag(&self) {
        let out = UploadPartOutput {
            e_tag: ETag::default(),
            ..Default::default()
        };
        self.inner.lock().expect("lock").upload_part.push_back(Ok(out));
    }

    /// Queue an upload_part error.
    pub fn queue_upload_part_err(&self, err: DummyError) {
        self.inner.lock().expect("lock").upload_part.push_back(Err(err));
    }

    /// Queue an upload_part_copy Ok response carrying the given ETag.
    pub fn queue_upload_part_copy_ok(&self, e_tag: impl Into<String>) {
        let out = UploadPartCopyOutput {
            e_tag: ETag::new(e_tag.into()).expect("test ETag"),
            ..Default::default()
        };
        self.inner.lock().expect("lock").upload_part_copy.push_back(Ok(out));
    }

    /// Queue a complete_multipart_upload Ok response.
    pub fn queue_complete_multipart_upload_ok(&self) {
        self.inner
            .lock()
            .expect("lock")
            .complete_multipart_upload
            .push_back(Ok(CompleteMultipartUploadOutput::default()));
    }

    /// Queue a complete_multipart_upload error.
    pub fn queue_complete_multipart_upload_err(&self, err: DummyError) {
        self.inner.lock().expect("lock").complete_multipart_upload.push_back(Err(err));
    }

    /// Queue an abort_multipart_upload error.
    pub fn queue_abort_multipart_err(&self, err: DummyError) {
        self.inner.lock().expect("lock").abort_multipart_upload.push_back(Err(err));
    }

    /// Queue a list_objects_v2 Ok response with no contents and no
    /// common prefixes. The directory-empty validate path treats this
    /// as "directory is empty".
    pub fn queue_list_objects_v2_ok_empty(&self) {
        self.inner
            .lock()
            .expect("lock")
            .list_objects_v2
            .push_back(Ok(ListObjectsV2Output::default()));
    }

    /// Queue a custom list_objects_v2 Ok response.
    pub fn queue_list_objects_v2_ok(&self, out: ListObjectsV2Output) {
        self.inner.lock().expect("lock").list_objects_v2.push_back(Ok(out));
    }

    /// Queue a list_objects_v2 Ok response listing the given keys as a
    /// single, non-truncated page. Recursive-delete tests use this to give
    /// the delete loop something to iterate over.
    pub fn queue_list_objects_v2_ok_with_keys(&self, keys: &[&str]) {
        let contents = keys
            .iter()
            .map(|key| Object {
                key: ObjectKey::new((*key).to_string()).expect("test object key"),
                ..Default::default()
            })
            .collect();
        let out = ListObjectsV2Output {
            contents,
            is_truncated: false,
            ..Default::default()
        };
        self.inner.lock().expect("lock").list_objects_v2.push_back(Ok(out));
    }

    /// Queue a delete_object Ok response.
    pub fn queue_delete_object_ok(&self) {
        self.inner
            .lock()
            .expect("lock")
            .delete_object
            .push_back(Ok(DeleteObjectOutput::default()));
    }

    /// Queue a delete_bucket Ok response.
    pub fn queue_delete_bucket_ok(&self) {
        self.inner
            .lock()
            .expect("lock")
            .delete_bucket
            .push_back(Ok(DeleteBucketOutput::default()));
    }

    /// Queue a list_objects_v2 error. Used to verify that callers do
    /// not fall through to a destructive operation when the empty-check
    /// itself fails.
    pub fn queue_list_objects_v2_err(&self, err: DummyError) {
        self.inner.lock().expect("lock").list_objects_v2.push_back(Err(err));
    }

    /// Queue a get_object_range error. Used to verify that the SFTP read
    /// handler surfaces a non-Eof backend failure as an error-level log
    /// event after the wire response has been mapped through
    /// s3_error_to_sftp.
    pub fn queue_get_object_range_err(&self, err: DummyError) {
        self.inner.lock().expect("lock").get_object_range.push_back(Err(err));
    }

    pub fn queue_get_object_bytes(&self, payload: Vec<u8>) {
        let output = GetObjectOutput {
            content_length: Some(i64::try_from(payload.len()).expect("test payload length")),
            body: Some(ByteStream::from_bytes(Bytes::from(payload))),
            ..Default::default()
        };
        self.inner.lock().expect("lock").get_object.push_back(Ok(output));
    }

    /// Queue a get_object Ok response whose body emits one initial chunk and
    /// then stalls indefinitely on the next poll.
    pub fn queue_get_object_stalling_after_chunk(&self, initial_chunk: Vec<u8>, reported_content_length: i64) {
        let head = Bytes::from(initial_chunk);
        let body_stream = stream::once(async move { Ok::<Bytes, std::io::Error>(head) })
            .chain(stream::pending::<Result<Bytes, std::io::Error>>());
        let out = GetObjectOutput {
            body: Some(stream_body(body_stream)),
            content_length: Some(reported_content_length),
            ..Default::default()
        };
        self.inner.lock().expect("lock").get_object.push_back(Ok(out));
    }

    /// Queue a get_object Ok response backed by a scripted sequence of chunk
    /// results (chunks and/or mid-stream I/O errors).
    pub fn queue_get_object_chunks(&self, chunks: Vec<Result<Vec<u8>, std::io::Error>>, reported_content_length: i64) {
        let items = chunks.into_iter().map(|chunk| chunk.map(Bytes::from));
        let out = GetObjectOutput {
            body: Some(stream_body(stream::iter(items))),
            content_length: Some(reported_content_length),
            ..Default::default()
        };
        self.inner.lock().expect("lock").get_object.push_back(Ok(out));
    }

    /// Queue a get_object_range Ok response carrying the given bytes as
    /// the streaming body. content_length is set to bytes.len().
    pub fn queue_get_object_range_bytes(&self, payload: Vec<u8>) {
        let size = payload.len() as i64;
        let body = Bytes::from(payload);
        let blob = stream_body(stream::once(async move { Ok::<Bytes, std::io::Error>(body) }));
        let out = GetObjectOutput {
            body: Some(blob),
            content_length: Some(size),
            ..Default::default()
        };
        self.inner.lock().expect("lock").get_object_range.push_back(Ok(out));
    }

    /// Queue a get_object_range Ok response whose body emits one
    /// initial chunk and then stalls forever on the next .next() poll.
    /// Used by the chunk-deadline regression test to verify that a
    /// stalled mid-stream backend is reaped by the per-chunk timeout
    /// rather than pinning the SFTP session task indefinitely.
    /// reported_content_length sets the GetObjectOutput.content_length
    /// field so the read handler is happy to keep iterating past the
    /// initial chunk.
    pub fn queue_get_object_range_stalling_after_chunk(&self, initial_chunk: Vec<u8>, reported_content_length: i64) {
        let head = Bytes::from(initial_chunk);
        let body_stream = stream::once(async move { Ok::<Bytes, std::io::Error>(head) })
            .chain(stream::pending::<Result<Bytes, std::io::Error>>());
        let blob = stream_body(body_stream);
        let out = GetObjectOutput {
            body: Some(blob),
            content_length: Some(reported_content_length),
            ..Default::default()
        };
        self.inner.lock().expect("lock").get_object_range.push_back(Ok(out));
    }

    /// Configure upload_part to stall indefinitely. Each call notifies the
    /// supplied Notify once, then awaits std::future::pending, which the
    /// caller cancels by dropping the future.
    pub fn stall_upload_part(&self, entered: Arc<Notify>) {
        let mut inner = self.inner.lock().expect("lock");
        inner.stall_upload_part = true;
        inner.upload_part_entered = Some(entered);
    }

    /// Configure put_object to stall indefinitely. Each call notifies
    /// the supplied Notify once, then awaits std::future::pending. The
    /// run_backend timeout integration test uses this to confirm the
    /// driver's deadline fires when the backend never returns.
    pub fn stall_put_object(&self, entered: Arc<Notify>) {
        let mut inner = self.inner.lock().expect("lock");
        inner.stall_put_object = true;
        inner.put_object_entered = Some(entered);
    }

    /// Configure list_objects_v2 to stall indefinitely. Each call
    /// notifies the supplied Notify once, then awaits
    /// std::future::pending. The cursor-corruption regression test
    /// uses this to cancel a READDIR mid-await and assert the
    /// un-advanced cursor reissues the same first page.
    pub fn stall_list_objects_v2(&self, entered: Arc<Notify>) {
        let mut inner = self.inner.lock().expect("lock");
        inner.stall_list_objects_v2 = true;
        inner.list_objects_v2_entered = Some(entered);
    }

    /// Turn the list_objects_v2 stall back off so subsequent calls
    /// pop from the queue normally. Used by the cursor-corruption
    /// regression test after the first READDIR has been cancelled
    /// mid-await, so the re-issued READDIR can complete against a
    /// queued Ok response.
    pub fn clear_stall_list_objects_v2(&self) {
        let mut inner = self.inner.lock().expect("lock");
        inner.stall_list_objects_v2 = false;
        inner.list_objects_v2_entered = None;
    }

    // Observers. Tests call these after the driver has run to verify the
    // backend received the expected calls.

    /// Snapshot the abort_multipart_upload call log.
    pub fn abort_multipart_calls(&self) -> Vec<AbortCall> {
        self.inner.lock().expect("lock").abort_multipart_calls.clone()
    }

    /// Snapshot the put_object call log.
    pub fn put_object_calls(&self) -> Vec<PutObjectCall> {
        self.inner.lock().expect("lock").put_object_calls.clone()
    }

    /// Snapshot the create_multipart_upload call log.
    pub fn create_multipart_calls(&self) -> Vec<CreateMultipartCall> {
        self.inner.lock().expect("lock").create_multipart_calls.clone()
    }

    /// Snapshot the upload_part call log.
    pub fn upload_part_calls(&self) -> Vec<UploadPartCall> {
        self.inner.lock().expect("lock").upload_part_calls.clone()
    }

    /// Snapshot the complete_multipart_upload call log.
    pub fn complete_multipart_calls(&self) -> Vec<CompleteCall> {
        self.inner.lock().expect("lock").complete_multipart_calls.clone()
    }

    /// Snapshot the head_object call log.
    /// Snapshot the recorded delete_object invocations.
    pub fn delete_object_calls(&self) -> Vec<DeleteObjectCall> {
        self.inner.lock().expect("lock").delete_object_calls.clone()
    }

    /// Snapshot the buckets passed to create_bucket.
    pub fn create_bucket_calls(&self) -> Vec<String> {
        self.inner.lock().expect("lock").create_bucket_calls.clone()
    }

    /// Snapshot the buckets passed to create_bucket_if_absent.
    pub fn create_bucket_if_absent_calls(&self) -> Vec<String> {
        self.inner.lock().expect("lock").create_bucket_if_absent_calls.clone()
    }

    /// Snapshot the buckets passed to delete_bucket.
    pub fn delete_bucket_calls(&self) -> Vec<String> {
        self.inner.lock().expect("lock").delete_bucket_calls.clone()
    }

    pub fn head_object_calls(&self) -> Vec<HeadObjectCall> {
        self.inner.lock().expect("lock").head_object_calls.clone()
    }

    /// Snapshot the recorded copy_object invocations.
    pub fn copy_object_calls(&self) -> Vec<CopyObjectCall> {
        self.inner.lock().expect("lock").copy_object_calls.clone()
    }
}

#[async_trait]
impl StorageBackend for DummyBackend {
    type Error = DummyError;

    async fn authorize_operation(
        &self,
        session: &crate::common::session::SessionContext,
        action: &crate::common::gateway::S3Action,
        bucket: &str,
        object: Option<&str>,
    ) -> Result<(), crate::common::gateway::AuthorizationError> {
        if self.deny_authorization {
            return Err(crate::common::gateway::AuthorizationError::AccessDenied);
        }
        if self.stall_authorization {
            std::future::pending::<()>().await;
        }
        crate::common::gateway::authorize_operation(session, action, bucket, object).await
    }

    async fn authorize_list_objects(
        &self,
        session: &crate::common::session::SessionContext,
        input: &ListObjectsV2Input,
    ) -> Result<(), crate::common::gateway::AuthorizationError> {
        self.inner
            .lock()
            .expect("record list authorization")
            .list_authorizations
            .push(input.clone());
        self.authorize_operation(
            session,
            &crate::common::gateway::S3Action::ListBucket,
            input.bucket.as_str(),
            input.prefix.as_deref(),
        )
        .await
    }

    async fn get_object(
        &self,
        bucket: &str,
        key: &str,
        _credentials: &Credentials,
        _start_pos: Option<u64>,
    ) -> Result<GetObjectOutput, Self::Error> {
        match self.inner.lock().expect("lock").get_object.pop_front() {
            Some(r) => r,
            None => Err(DummyError::NoSuchKey(format!("{bucket}/{key}"))),
        }
    }

    async fn get_object_range(
        &self,
        bucket: &str,
        key: &str,
        _credentials: &Credentials,
        _start_pos: u64,
        _length: u64,
    ) -> Result<GetObjectOutput, Self::Error> {
        match self.inner.lock().expect("lock").get_object_range.pop_front() {
            Some(r) => r,
            None => Err(DummyError::NoSuchKey(format!("{bucket}/{key}"))),
        }
    }

    async fn put_object(&self, mut input: PutObjectInput, _credentials: &Credentials) -> Result<PutObjectOutput, Self::Error> {
        self.record_upload_body(&mut input.body).await?;
        // Decide control flow while holding the lock. Release before
        // awaiting so the stall path does not hold the Mutex across
        // an await point.
        let (stall, entered, popped) = {
            let mut inner = self.inner.lock().expect("lock");
            inner.put_object_calls.push(PutObjectCall {
                bucket: input.bucket.as_str().to_owned(),
                key: input.key.as_str().to_owned(),
                if_none_match: input.if_none_match,
                metadata: (!input.metadata.is_empty()).then(|| input.metadata.into_iter().collect()),
            });
            let stall = inner.stall_put_object;
            let entered = inner.put_object_entered.clone();
            let popped = if stall { None } else { inner.put_object.pop_front() };
            (stall, entered, popped)
        };
        if stall {
            if let Some(n) = entered {
                n.notify_one();
            }
            std::future::pending::<Result<PutObjectOutput, Self::Error>>().await
        } else {
            match popped {
                Some(r) => r,
                None => Ok(PutObjectOutput::default()),
            }
        }
    }

    async fn delete_object(
        &self,
        bucket: &str,
        key: &str,
        _credentials: &Credentials,
    ) -> Result<DeleteObjectOutput, Self::Error> {
        let mut inner = self.inner.lock().expect("lock");
        inner.delete_object_calls.push(DeleteObjectCall {
            bucket: bucket.to_string(),
            key: key.to_string(),
        });
        match inner.delete_object.pop_front() {
            Some(r) => r,
            None => Err(DummyError::NoSuchKey(format!("{bucket}/{key}"))),
        }
    }

    async fn head_object(&self, bucket: &str, key: &str, _credentials: &Credentials) -> Result<HeadObjectOutput, Self::Error> {
        {
            let mut inner = self.inner.lock().expect("lock");
            inner.head_object_calls.push(HeadObjectCall {
                bucket: bucket.to_string(),
                key: key.to_string(),
            });
        }
        match self.inner.lock().expect("lock").head_object.pop_front() {
            Some(r) => r,
            None => Err(DummyError::NoSuchKey(format!("{bucket}/{key}"))),
        }
    }

    async fn head_bucket(&self, bucket: &str, _credentials: &Credentials) -> Result<HeadBucketOutput, Self::Error> {
        match self.inner.lock().expect("lock").head_bucket.pop_front() {
            Some(r) => r,
            None => Err(DummyError::NoSuchBucket(bucket.to_string())),
        }
    }

    async fn list_objects_v2(
        &self,
        _session: &SessionContext,
        input: ListObjectsV2Input,
    ) -> Result<ListObjectsV2Output, Self::Error> {
        // Decide control flow while holding the lock. Release before
        // awaiting so the stall path does not hold the Mutex across
        // an await point.
        let (stall, entered, popped) = {
            let mut inner = self.inner.lock().expect("lock");
            inner.list_objects_calls.push(input);
            let stall = inner.stall_list_objects_v2;
            let entered = inner.list_objects_v2_entered.clone();
            let popped = if stall { None } else { inner.list_objects_v2.pop_front() };
            (stall, entered, popped)
        };
        if stall {
            if let Some(n) = entered {
                n.notify_one();
            }
            std::future::pending::<Result<ListObjectsV2Output, Self::Error>>().await
        } else {
            match popped {
                Some(r) => r,
                None => Ok(ListObjectsV2Output::default()),
            }
        }
    }

    async fn list_buckets(&self, _credentials: &Credentials) -> Result<ListBucketsOutput, Self::Error> {
        match self.inner.lock().expect("lock").list_buckets.pop_front() {
            Some(r) => r,
            None => Ok(ListBucketsOutput::default()),
        }
    }

    #[cfg(any(feature = "webdav", feature = "sftp"))]
    async fn list_buckets_for_session(
        &self,
        session_context: &SessionContext,
        request_headers: &http::HeaderMap,
        secure_transport: bool,
    ) -> rustfs_s3_types::S3Result<ListBucketsOutput> {
        let _ = session_context;
        if self.stall_session_listing {
            std::future::pending::<()>().await;
        }
        let mut inner = self.inner.lock().expect("lock");
        inner.last_session_list_context = Some((request_headers.clone(), secure_transport));
        // Fail closed when nothing is queued, like the trait default for
        // backends without session-aware listing.
        inner.session_list_buckets.pop_front().unwrap_or_else(|| {
            Err(rustfs_s3_types::S3Error::with_message(
                rustfs_s3_types::S3ErrorCode::AccessDenied,
                "Session-aware bucket listing is not supported",
            ))
        })
    }

    /// Capacity reporting is opt-in; an empty queue models a backend without
    /// capacity support so unrelated tests keep omitting quota properties.
    #[cfg(feature = "webdav")]
    async fn session_capacity_view(
        &self,
        _session_context: &SessionContext,
        _request_headers: &http::HeaderMap,
        _secure_transport: bool,
    ) -> rustfs_s3_types::S3Result<Option<SessionCapacityView>> {
        self.inner
            .lock()
            .expect("lock")
            .session_capacity_view
            .pop_front()
            .unwrap_or(Ok(None))
    }

    async fn create_bucket(&self, bucket: &str, _credentials: &Credentials) -> Result<CreateBucketOutput, Self::Error> {
        let mut inner = self.inner.lock().expect("lock");
        inner.create_bucket_calls.push(bucket.to_string());
        match inner.create_bucket.pop_front() {
            Some(r) => r,
            None => Err(DummyError::Unconfigured("create_bucket")),
        }
    }

    async fn create_bucket_if_absent(&self, bucket: &str, _credentials: &Credentials) -> Result<CreateBucketOutput, Self::Error> {
        let mut inner = self.inner.lock().expect("lock");
        inner.create_bucket_if_absent_calls.push(bucket.to_string());
        match inner.create_bucket.pop_front() {
            Some(r) => r,
            None => Err(DummyError::Unconfigured("create_bucket_if_absent")),
        }
    }

    async fn delete_bucket(&self, bucket: &str, _credentials: &Credentials) -> Result<DeleteBucketOutput, Self::Error> {
        let mut inner = self.inner.lock().expect("lock");
        inner.delete_bucket_calls.push(bucket.to_string());
        match inner.delete_bucket.pop_front() {
            Some(r) => r,
            None => Err(DummyError::NoSuchBucket(bucket.to_string())),
        }
    }

    #[cfg(feature = "ftps")]
    async fn rename_object(&self, input: CopyObjectInput, credentials: &Credentials) -> rustfs_s3_types::S3Result<()> {
        let CopySourceValue::Bucket { bucket, key, .. } = input.copy_source.clone() else {
            return Err(rustfs_s3_types::s3_error!(NotImplemented));
        };
        self.copy_object(input, credentials)
            .await
            .map_err(|_| rustfs_s3_types::s3_error!(InternalError))?;
        self.delete_object(&bucket, &key, credentials)
            .await
            .map_err(|_| rustfs_s3_types::s3_error!(InternalError))?;
        Ok(())
    }

    async fn copy_object(&self, input: CopyObjectInput, _credentials: &Credentials) -> Result<CopyObjectOutput, Self::Error> {
        let mut inner = self.inner.lock().expect("lock");
        inner.copy_object_calls.push(CopyObjectCall {
            bucket: input.bucket.as_str().to_owned(),
            key: input.key.as_str().to_owned(),
            copy_source: input.copy_source,
        });
        match inner.copy_object.pop_front() {
            Some(r) => r,
            None => Err(DummyError::Unconfigured("copy_object")),
        }
    }

    async fn create_multipart_upload(
        &self,
        input: CreateMultipartUploadInput,
        _credentials: &Credentials,
    ) -> Result<CreateMultipartUploadOutput, Self::Error> {
        {
            let mut inner = self.inner.lock().expect("lock");
            inner.create_multipart_calls.push(CreateMultipartCall {
                bucket: input.bucket.as_str().to_owned(),
                key: input.key.as_str().to_owned(),
                metadata: (!input.metadata.is_empty()).then(|| input.metadata.into_iter().collect()),
            });
        }
        match self.inner.lock().expect("lock").create_multipart_upload.pop_front() {
            Some(r) => r,
            None => Err(DummyError::Unconfigured("create_multipart_upload")),
        }
    }

    async fn upload_part(
        &self,
        input: MultipartRequest<UploadPartInput>,
        _credentials: &Credentials,
    ) -> Result<UploadPartOutput, Self::Error> {
        let (mut input, _) = input.into_parts();
        self.record_upload_body(&mut input.body).await?;
        // Record the call and decide the control flow while holding the
        // lock. Release the lock before awaiting so the stall path does
        // not hold the Mutex across an await point.
        let (stall, entered, popped) = {
            let mut inner = self.inner.lock().expect("lock");
            inner.upload_part_calls.push(UploadPartCall {
                bucket: input.bucket.as_str().to_owned(),
                key: input.key.as_str().to_owned(),
                upload_id: OPAQUE_UPLOAD_ID.to_owned(),
                part_number: input.part_number,
                content_length: Some(input.content_length),
            });
            let stall = inner.stall_upload_part;
            let entered = inner.upload_part_entered.clone();
            let popped = if stall { None } else { inner.upload_part.pop_front() };
            (stall, entered, popped)
        };
        if stall {
            if let Some(n) = entered {
                n.notify_one();
            }
            std::future::pending::<Result<UploadPartOutput, Self::Error>>().await
        } else {
            match popped {
                Some(r) => r,
                None => Err(DummyError::Unconfigured("upload_part")),
            }
        }
    }

    async fn complete_multipart_upload(
        &self,
        input: MultipartRequest<CompleteMultipartUploadInput>,
        _credentials: &Credentials,
    ) -> Result<CompleteMultipartUploadOutput, Self::Error> {
        let input = input.input();
        let part_count = input.multipart_upload.parts.len();
        {
            let mut inner = self.inner.lock().expect("lock");
            inner.complete_multipart_calls.push(CompleteCall {
                bucket: input.bucket.as_str().to_owned(),
                key: input.key.as_str().to_owned(),
                upload_id: OPAQUE_UPLOAD_ID.to_owned(),
                part_count,
            });
        }
        match self.inner.lock().expect("lock").complete_multipart_upload.pop_front() {
            Some(r) => r,
            None => Err(DummyError::Unconfigured("complete_multipart_upload")),
        }
    }

    async fn abort_multipart_upload(
        &self,
        input: MultipartRequest<AbortMultipartUploadInput>,
        _credentials: &Credentials,
    ) -> Result<AbortMultipartUploadOutput, Self::Error> {
        {
            let input = input.input();
            let mut inner = self.inner.lock().expect("lock");
            inner.abort_multipart_calls.push(AbortCall {
                bucket: input.bucket.as_str().to_owned(),
                key: input.key.as_str().to_owned(),
                upload_id: OPAQUE_UPLOAD_ID.to_owned(),
            });
        }
        match self.inner.lock().expect("lock").abort_multipart_upload.pop_front() {
            Some(r) => r,
            None => Ok(AbortMultipartUploadOutput::default()),
        }
    }

    async fn upload_part_copy(
        &self,
        _input: MultipartRequest<UploadPartCopyInput>,
        _credentials: &Credentials,
    ) -> Result<UploadPartCopyOutput, Self::Error> {
        match self.inner.lock().expect("lock").upload_part_copy.pop_front() {
            Some(r) => r,
            None => Err(DummyError::Unconfigured("upload_part_copy")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn dummy_backend_reports_not_found_by_default() {
        let backend = DummyBackend::new();
        let credentials = Credentials::default();
        let result = backend.head_object("bucket", "k", &credentials).await;
        let Err(err) = result else {
            panic!("default head_object must return an error");
        };
        assert!(
            err.to_string().contains("NoSuchKey"),
            "default error must carry the NoSuchKey substring so drivers map it to not-found; got: {err}",
        );
    }

    #[tokio::test]
    async fn dummy_backend_returns_queued_head_object_response() {
        let backend = DummyBackend::new();
        let credentials = Credentials::default();
        backend.queue_head_object_ok(42, None);
        let out = backend.head_object("bucket", "k", &credentials).await.expect("queued Ok");
        assert_eq!(out.content_length, Some(42));
    }

    #[tokio::test]
    async fn dummy_backend_logs_abort_multipart_calls() {
        let backend = Arc::new(DummyBackend::new());
        let credentials = Credentials::default();
        let input = AbortMultipartUploadInput::builder()
            .bucket(BucketName::new("bucket").expect("bucket"))
            .key(ObjectKey::new("k").expect("key"))
            .upload_id(rustfs_gateway_types::UploadIdClaim::from_wire("UP-1"))
            .build();
        backend
            .abort_multipart_upload(MultipartRequest::abort(input, "UP-1"), &credentials)
            .await
            .expect("Ok");
        let calls = backend.abort_multipart_calls();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].upload_id, OPAQUE_UPLOAD_ID);
    }

    #[tokio::test]
    async fn dummy_backend_unconfigured_errors_loudly() {
        let backend = DummyBackend::new();
        let credentials = Credentials::default();
        let err = backend
            .create_multipart_upload(
                CreateMultipartUploadInput::builder()
                    .bucket(BucketName::new("bucket").expect("bucket"))
                    .key(ObjectKey::new("k").expect("key"))
                    .build(),
                &credentials,
            )
            .await
            .expect_err("default create_multipart_upload must error");
        assert!(err.to_string().contains("not configured"));
    }
}
